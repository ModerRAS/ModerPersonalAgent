//! Real-process integration tests for `OsProcessSupervisor` on Windows.
//!
//! Every child is a harmless, short-lived local command (`cmd.exe /C exit N`,
//! `powershell.exe ... Start-Sleep -Seconds 30`). Only process handles / Job
//! Objects owned by this test's supervisor are terminated; nothing else on the
//! machine is touched. Every wait is bounded and the whole file is designed to
//! finish in a few seconds.

#![cfg(windows)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use personal_agent_worker_v2::pb;
use personal_agent_worker_v2::process_supervisor::{IsolationMode, OsProcessSupervisor};
use personal_agent_worker_v2::worker_session::{
    AttemptTerminal, CancelOutcome, ProcessSpec, ProcessSupervisor, StartOutcome, SupervisorError,
    WorkerSession, WorkerSessionConfig,
};
use serde_json::{json, Value};
use windows_sys::Win32::Foundation::{CloseHandle, WAIT_OBJECT_0, WAIT_TIMEOUT};
use windows_sys::Win32::Storage::FileSystem::SYNCHRONIZE;
use windows_sys::Win32::System::Threading::{
    OpenProcess, WaitForSingleObject, PROCESS_QUERY_LIMITED_INFORMATION,
};

const WORKER: &str = "w-test";
const INSTANCE: &str = "instance-test";
const EPOCH: u64 = 9;

fn system32() -> PathBuf {
    std::env::var_os("SystemRoot")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(r"C:\Windows"))
        .join("System32")
}

fn cmd_exe() -> String {
    let path = system32().join("cmd.exe");
    if path.is_file() {
        path.to_string_lossy().into_owned()
    } else {
        "cmd.exe".to_string()
    }
}

fn powershell_exe() -> String {
    let path = system32()
        .join("WindowsPowerShell")
        .join("v1.0")
        .join("powershell.exe");
    if path.is_file() {
        path.to_string_lossy().into_owned()
    } else {
        "powershell.exe".to_string()
    }
}

/// `cmd.exe /D /C exit <code>`: starts and exits in a few milliseconds.
fn cmd_exit(code: i32) -> Value {
    json!({ "argv": [cmd_exe(), "/D", "/C", format!("exit {code}")] })
}

/// PowerShell running one script for `-Command` (no double quotes inside).
fn powershell_script(script: &str) -> Value {
    json!({
        "argv": [
            powershell_exe(),
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            script
        ]
    })
}

fn spec_with_json(job_id: &str, token: u64, arguments_json: &str) -> ProcessSpec {
    ProcessSpec {
        job_id: job_id.to_string(),
        attempt_id: format!("{job_id}#a1"),
        attempt_no: 1,
        fence_epoch: EPOCH,
        worker_id: WORKER.to_string(),
        start_token: token,
        tool_name: "local_shell".to_string(),
        arguments_json: arguments_json.to_string(),
        timeout_ms: 60_000,
        deadline_unix_ms: 0,
    }
}

fn spec(job_id: &str, token: u64, arguments: Value) -> ProcessSpec {
    spec_with_json(job_id, token, &arguments.to_string())
}

/// Fresh directory below the test temp directory used only by this test.
fn test_dir(label: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let index = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "pa-worker-v2-os-supervisor-{}-{label}-{index}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create per-test directory");
    dir
}

/// Poll for a non-empty file produced by the child (bounded).
fn wait_for_nonempty_file(path: &Path, timeout: Duration) -> String {
    let start = Instant::now();
    loop {
        if let Ok(text) = std::fs::read_to_string(path) {
            if !text.trim().is_empty() {
                return text;
            }
        }
        assert!(
            start.elapsed() < timeout,
            "timed out waiting for non-empty {path:?}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// `true` while `pid` refers to a live (not yet exited) process. Uses only
/// read-only kernel queries on an explicitly known pid; sends no signals.
fn process_alive(pid: u32) -> bool {
    assert_ne!(pid, 0, "pid 0 is not a test process");
    // SAFETY: OpenProcess only opens a query/synchronize handle to the given
    // pid; it changes no state. The returned handle is checked and closed below.
    let handle = unsafe { OpenProcess(SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if handle.is_null() {
        let error = std::io::Error::last_os_error();
        // ERROR_INVALID_PARAMETER == 87: the process does not exist (any more).
        assert_eq!(
            error.raw_os_error(),
            Some(87),
            "OpenProcess(pid {pid}) failed unexpectedly: {error}"
        );
        return false;
    }
    // SAFETY: `handle` is a valid, owned process handle; wait with timeout 0
    // only queries whether it is still running.
    let waited = unsafe { WaitForSingleObject(handle, 0) };
    // SAFETY: `handle` is valid and owned by this function; it is closed once.
    unsafe {
        CloseHandle(handle);
    }
    match waited {
        WAIT_OBJECT_0 => false,
        WAIT_TIMEOUT => true,
        other => panic!("WaitForSingleObject(pid {pid}) returned unexpected {other}"),
    }
}

fn assert_dead(pid: u32, what: &str) {
    let start = Instant::now();
    while process_alive(pid) {
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "{what}: pid {pid} is still alive 2s after confirmed cleanup"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn natural_exit_of_short_lived_process_is_evidenced_and_idempotent() {
    let mut supervisor = OsProcessSupervisor::new();
    let handle = supervisor
        .spawn(spec("natural", 1, cmd_exit(7)))
        .expect("cmd.exe /D /C exit 7 should spawn");
    assert_eq!(supervisor.tracked_process_count(), 1);
    assert!(supervisor.is_tracked(&handle));

    let evidence = supervisor
        .wait_for_exit(&handle, 10_000)
        .expect("waiting for natural exit must not error")
        .expect("cmd.exe /D /C exit 7 must exit on its own");
    assert!(evidence.confirmed);
    assert_eq!(evidence.pid, handle.pid);
    assert_eq!(evidence.exit_code, Some(7), "detail: {}", evidence.detail);
    assert!(
        evidence.detail.contains("active_processes=0"),
        "{}",
        evidence.detail
    );
    assert_dead(handle.pid, "natural exit");
    assert_eq!(supervisor.scope_process_count(&handle).unwrap(), 0);

    // Re-observing natural exit is stable and repeated termination is a no-op
    // that returns the same positive evidence while the handle is tracked.
    assert_eq!(
        supervisor.try_wait(&handle).unwrap(),
        Some(evidence.clone())
    );
    assert_eq!(
        supervisor.wait_for_exit(&handle, 0).unwrap(),
        Some(evidence.clone())
    );
    assert_eq!(
        supervisor.terminate_and_confirm(&handle, 1_000).unwrap(),
        evidence
    );
    assert_eq!(supervisor.tracked_process_count(), 1);

    // release forgets the handle; any later call reports UnknownProcess.
    supervisor.release(&handle);
    assert_eq!(supervisor.tracked_process_count(), 0);
    assert!(!supervisor.is_tracked(&handle));
    match supervisor.try_wait(&handle) {
        Err(SupervisorError::UnknownProcess { job_id, attempt_id }) => {
            assert_eq!(job_id, "natural");
            assert_eq!(attempt_id, handle.attempt_id);
        }
        other => panic!("expected UnknownProcess after release, got {other:?}"),
    }
    assert!(matches!(
        supervisor.terminate_and_confirm(&handle, 100),
        Err(SupervisorError::UnknownProcess { .. })
    ));
}

#[test]
fn terminate_and_confirm_kills_running_process_and_repeats_idempotently() {
    let mut supervisor = OsProcessSupervisor::new();
    let sleep = powershell_script("Start-Sleep -Seconds 30");
    let handle = supervisor
        .spawn(spec("terminate", 2, sleep))
        .expect("sleeping powershell should spawn");

    assert_eq!(
        supervisor.try_wait(&handle).unwrap(),
        None,
        "the 30s sleep must still be running right after spawn"
    );
    assert_eq!(
        supervisor.wait_for_exit(&handle, 30).unwrap(),
        None,
        "a short natural-exit wait must time out as Ok(None), not evidence"
    );

    let started = Instant::now();
    let evidence = supervisor
        .terminate_and_confirm(&handle, 5_000)
        .expect("TerminateJobObject should confirm");
    let elapsed = started.elapsed();
    assert!(evidence.confirmed);
    assert_eq!(evidence.pid, handle.pid);
    assert_eq!(evidence.exit_code, Some(137), "detail: {}", evidence.detail);
    assert!(
        evidence.detail.contains("active_processes=0"),
        "{}",
        evidence.detail
    );
    assert!(elapsed < Duration::from_secs(5), "took {elapsed:?}");
    assert_dead(handle.pid, "terminated root");
    assert_eq!(supervisor.scope_process_count(&handle).unwrap(), 0);

    // A second terminate_and_confirm on the still-tracked handle is idempotent.
    assert_eq!(
        supervisor.terminate_and_confirm(&handle, 1).unwrap(),
        evidence
    );
    assert_eq!(supervisor.try_wait(&handle).unwrap(), Some(evidence));
    assert_eq!(supervisor.tracked_process_count(), 1);

    supervisor.release(&handle);
    assert_eq!(supervisor.tracked_process_count(), 0);
    assert!(matches!(
        supervisor.terminate_and_confirm(&handle, 1_000),
        Err(SupervisorError::UnknownProcess { .. })
    ));
    assert!(matches!(
        supervisor.try_wait(&handle),
        Err(SupervisorError::UnknownProcess { .. })
    ));
}

#[test]
fn invalid_program_and_invalid_arguments_fail_spawn_without_tracking_anything() {
    let mut supervisor = OsProcessSupervisor::new();

    let missing = json!({
        "argv": ["pa-worker-v2-no-such-program-9f3c1b.exe", "--flag"]
    });
    let error = supervisor
        .spawn(spec("missing-program", 3, missing))
        .expect_err("a non-existent executable must not spawn");
    match &error {
        SupervisorError::SpawnFailed(message) => {
            assert!(message.contains("CreateProcessW"), "{message}");
        }
        other => panic!("expected SpawnFailed, got {other:?}"),
    }
    assert_eq!(supervisor.tracked_process_count(), 0);

    let missing_dir = format!("pa-worker-v2-no-such-dir-{}", std::process::id());
    let bad_cwd = json!({
        "argv": [cmd_exe(), "/D", "/C", "exit 0"],
        "cwd": missing_dir
    });
    let bad_env = json!({
        "program": cmd_exe(),
        "args": ["/D", "/C", "exit 0"],
        "env": { "BAD=NAME": "x" }
    });
    let cases = [
        "not json".to_string(),
        "{}".to_string(),
        r#"{"argv":[]}"#.to_string(),
        bad_cwd.to_string(),
        bad_env.to_string(),
        "[]".to_string(), // explicit spec below overrides tool_name to an empty program
    ];
    for (index, arguments_json) in cases.iter().enumerate() {
        let mut process_spec = spec_with_json(
            &format!("bad-arguments-{index}"),
            10 + index as u64,
            arguments_json,
        );
        if index == cases.len() - 1 {
            process_spec.tool_name = String::new();
        }
        let error = supervisor
            .spawn(process_spec)
            .expect_err("invalid arguments must be rejected before spawning");
        assert!(
            matches!(error, SupervisorError::SpawnFailed(_)),
            "arguments {arguments_json}: got {error:?}"
        );
        assert_eq!(supervisor.tracked_process_count(), 0);
    }
}

#[test]
fn forwards_working_directory_and_environment_overlay() {
    let dir = test_dir("env-cwd");
    let script = "Set-Content -LiteralPath 'env.txt' -Value ($env:PA_PROCESS_TEST + '|' + $env:SystemRoot); Set-Content -LiteralPath 'cwd.txt' -Value (Get-Location).Path";
    let mut arguments = powershell_script(script);
    arguments["cwd"] = json!(dir.to_string_lossy());
    arguments["env"] = json!({ "PA_PROCESS_TEST": "hello-from-parent-env" });

    let mut supervisor = OsProcessSupervisor::new();
    let handle = supervisor
        .spawn(spec("env-cwd", 4, arguments))
        .expect("powershell should spawn");
    let evidence = supervisor
        .wait_for_exit(&handle, 20_000)
        .expect("waiting must not error")
        .expect("powershell should finish");
    assert!(evidence.confirmed);
    assert_eq!(evidence.exit_code, Some(0), "detail: {}", evidence.detail);

    // Both files are relative: finding them in `dir` already proves the working
    // directory was forwarded; cwd.txt additionally checks what the child saw.
    let env_text = std::fs::read_to_string(dir.join("env.txt"))
        .expect("env.txt must be written inside the forwarded working directory")
        .trim()
        .to_string();
    let expected_root = std::env::var("SystemRoot").unwrap_or_default();
    assert_eq!(
        env_text,
        format!("hello-from-parent-env|{expected_root}"),
        "the explicit env entry must override and inherited variables must remain"
    );
    let cwd_text = std::fs::read_to_string(dir.join("cwd.txt"))
        .expect("cwd.txt must be written")
        .trim()
        .trim_end_matches('\\')
        .to_string();
    // A GitHub-hosted Windows runner's temp directory may be reached through
    // an 8.3 short alias (for example RUNNER~1), while PowerShell reports the
    // resolved long path (runneradmin). Both name the same directory: compare
    // canonical paths instead of raw short/long spellings.
    let actual_dir = std::fs::canonicalize(&cwd_text).expect("child reported cwd must resolve");
    let expected_dir = std::fs::canonicalize(&dir).expect("test temp dir must resolve");
    assert_eq!(
        actual_dir, expected_dir,
        "child reported cwd {cwd_text:?}, expected canonical {expected_dir:?}"
    );
    supervisor.release(&handle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn job_termination_kills_descendants_started_by_the_root() {
    let dir = test_dir("tree");
    let powershell = powershell_exe();
    let script = format!(
        "$psi = New-Object System.Diagnostics.ProcessStartInfo; $psi.FileName = '{powershell}'; $psi.Arguments = '-NoProfile -NonInteractive -Command Start-Sleep -Seconds 30'; $psi.UseShellExecute = $false; $psi.CreateNoWindow = $true; $p = [System.Diagnostics.Process]::Start($psi); Set-Content -LiteralPath 'child.pid' -Value $p.Id; Start-Sleep -Seconds 30"
    );
    let mut arguments = powershell_script(&script);
    arguments["cwd"] = json!(dir.to_string_lossy());

    let mut supervisor = OsProcessSupervisor::new();
    let handle = supervisor
        .spawn(spec("tree", 5, arguments))
        .expect("root powershell should spawn");
    let child_pid: u32 = wait_for_nonempty_file(&dir.join("child.pid"), Duration::from_secs(20))
        .trim()
        .parse()
        .expect("child.pid must contain the descendant pid");
    assert_ne!(child_pid, handle.pid);
    assert!(process_alive(handle.pid), "root should still be sleeping");
    assert!(
        process_alive(child_pid),
        "descendant should still be sleeping"
    );
    assert_eq!(supervisor.try_wait(&handle).unwrap(), None);
    let accounted = supervisor
        .scope_process_count(&handle)
        .expect("job accounting should be queryable");
    assert!(
        accounted >= 2,
        "job accounting should include root + descendant, got {accounted}"
    );

    let evidence = supervisor
        .terminate_and_confirm(&handle, 5_000)
        .expect("TerminateJobObject should confirm the whole tree");
    assert!(evidence.confirmed);
    assert_eq!(evidence.exit_code, Some(137));
    assert!(evidence.detail.contains("active_processes=0"));
    assert_dead(handle.pid, "tree root");
    assert_dead(child_pid, "descendant");
    assert_eq!(supervisor.scope_process_count(&handle).unwrap(), 0);
    supervisor.release(&handle);
    assert_eq!(supervisor.tracked_process_count(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn natural_root_exit_with_lingering_descendant_cleans_the_scope_before_evidence() {
    let dir = test_dir("lingering");
    let powershell = powershell_exe();
    let script = format!(
        "$psi = New-Object System.Diagnostics.ProcessStartInfo; $psi.FileName = '{powershell}'; $psi.Arguments = '-NoProfile -NonInteractive -Command Start-Sleep -Seconds 30'; $psi.UseShellExecute = $false; $psi.CreateNoWindow = $true; $p = [System.Diagnostics.Process]::Start($psi); Set-Content -LiteralPath 'child.pid' -Value $p.Id; exit 5"
    );
    let mut arguments = powershell_script(&script);
    arguments["cwd"] = json!(dir.to_string_lossy());

    let mut supervisor = OsProcessSupervisor::new();
    let handle = supervisor
        .spawn(spec("lingering", 6, arguments))
        .expect("root powershell should spawn");
    let child_pid: u32 = wait_for_nonempty_file(&dir.join("child.pid"), Duration::from_secs(20))
        .trim()
        .parse()
        .expect("child.pid must contain the descendant pid");
    assert_ne!(child_pid, handle.pid);

    // The root exits with code 5 while its descendant keeps sleeping for 30s.
    // Natural exit is only evidenced after the lingering descendant is gone.
    let evidence = supervisor
        .wait_for_exit(&handle, 15_000)
        .expect("waiting must not error")
        .expect("root exit must be reported once the scope is empty");
    assert!(evidence.confirmed);
    assert_eq!(evidence.exit_code, Some(5), "detail: {}", evidence.detail);
    assert!(
        evidence.detail.contains("active_processes=0"),
        "{}",
        evidence.detail
    );
    assert_dead(handle.pid, "root");
    assert_dead(child_pid, "lingering descendant");
    assert_eq!(supervisor.scope_process_count(&handle).unwrap(), 0);
    supervisor.release(&handle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn releasing_a_scope_whose_root_exited_with_live_descendants_still_kills_them() {
    let dir = test_dir("release-descendant");
    let powershell = powershell_exe();
    let script = format!(
        "$psi = New-Object System.Diagnostics.ProcessStartInfo; $psi.FileName = '{powershell}'; $psi.Arguments = '-NoProfile -NonInteractive -Command Start-Sleep -Seconds 30'; $psi.UseShellExecute = $false; $psi.CreateNoWindow = $true; $p = [System.Diagnostics.Process]::Start($psi); Set-Content -LiteralPath 'child.pid' -Value $p.Id; exit 0"
    );
    let mut arguments = powershell_script(&script);
    arguments["cwd"] = json!(dir.to_string_lossy());

    let mut supervisor = OsProcessSupervisor::new().with_release_wait_ms(5_000);
    let handle = supervisor
        .spawn(spec("release-descendant", 7, arguments))
        .expect("root powershell should spawn");
    let child_pid: u32 = wait_for_nonempty_file(&dir.join("child.pid"), Duration::from_secs(20))
        .trim()
        .parse()
        .expect("child.pid must contain the descendant pid");
    assert_ne!(child_pid, handle.pid);
    // Wait for the root itself to be signaled without asking the supervisor to
    // reap natural exit, so the lingering descendant is still alive here.
    let start = Instant::now();
    while process_alive(handle.pid) {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "root did not exit"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(process_alive(child_pid), "descendant should still be alive");

    // release is the only cleanup call: it must not leak the descendant.
    supervisor.release(&handle);
    assert_eq!(supervisor.tracked_process_count(), 0);
    assert_dead(child_pid, "descendant after release");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn worker_session_cancel_is_confirmed_by_real_job_object_and_releases_scope() {
    let mut session = WorkerSession::new(WorkerSessionConfig::new(WORKER, INSTANCE)).unwrap();
    let mut supervisor = OsProcessSupervisor::new();
    let conn = session.begin_connection().unwrap();
    let sleep = powershell_script("Start-Sleep -Seconds 30").to_string();
    let dispatch = pb::JobDispatch {
        job_id: "job-real-cancel".to_string(),
        attempt_id: "job-real-cancel#a1".to_string(),
        attempt_no: 1,
        fence_epoch: EPOCH,
        target_worker_id: WORKER.to_string(),
        tool_name: "local_shell".to_string(),
        arguments_json: sleep,
        timeout_ms: 60_000,
        deadline_unix_ms: 0,
    };
    let accepted = session.accept_dispatch(conn, &dispatch).unwrap();
    assert_eq!(accepted.job_id, dispatch.job_id);
    let start = pb::JobStart {
        job_id: dispatch.job_id.clone(),
        attempt_id: dispatch.attempt_id.clone(),
        attempt_no: dispatch.attempt_no,
        fence_epoch: dispatch.fence_epoch,
        target_worker_id: WORKER.to_string(),
        start_token: 1,
    };
    let StartOutcome::Started { frame, handle } = session
        .handle_job_start(conn, &start, 10_000, &mut supervisor)
        .expect("JobStart for the accepted attempt should be handled")
    else {
        panic!("the real supervisor should have spawned the sleep process");
    };
    assert_eq!(frame.job_id, dispatch.job_id);
    assert_eq!(frame.start_token, 1);
    assert_eq!(supervisor.tracked_process_count(), 1);
    assert!(process_alive(handle.pid));

    let cancel = pb::JobCancel {
        job_id: dispatch.job_id.clone(),
        attempt_id: dispatch.attempt_id.clone(),
        attempt_no: dispatch.attempt_no,
        fence_epoch: dispatch.fence_epoch,
        target_worker_id: WORKER.to_string(),
        reason: "test cancel".to_string(),
    };
    let outcome = session
        .handle_cancel(conn, &cancel, &mut supervisor)
        .expect("cancel handling should not error");
    let CancelOutcome::Confirmed {
        frame,
        evidence,
        terminal,
    } = outcome
    else {
        panic!("expected confirmed cancel, got {outcome:?}");
    };
    let frame = frame.expect("a running attempt must produce JobCancelled");
    assert!(frame.exit_confirmed);
    assert_eq!(frame.job_id, dispatch.job_id);
    assert_eq!(frame.worker_id, WORKER);
    let evidence = evidence.expect("confirmed cancel must carry exit evidence");
    assert!(evidence.confirmed);
    assert_eq!(evidence.pid, handle.pid);
    assert!(matches!(terminal, AttemptTerminal::Cancelled { .. }));
    assert_dead(handle.pid, "cancelled process");
    assert_eq!(
        supervisor.tracked_process_count(),
        0,
        "the session must release the handle after a confirmed cancel"
    );

    // A duplicate cancel keeps the real terminal and never calls the supervisor again.
    let late = session
        .handle_cancel(conn, &cancel, &mut supervisor)
        .unwrap();
    assert!(matches!(late, CancelOutcome::AlreadyTerminal { .. }));
    assert_eq!(supervisor.tracked_process_count(), 0);
}

#[test]
fn dropping_the_supervisor_kills_and_reaps_still_running_scopes() {
    let mut supervisor = OsProcessSupervisor::new();
    let first = supervisor
        .spawn(spec(
            "drop-1",
            8,
            powershell_script("Start-Sleep -Seconds 30"),
        ))
        .unwrap();
    let second = supervisor
        .spawn(spec(
            "drop-2",
            9,
            powershell_script("Start-Sleep -Seconds 30"),
        ))
        .unwrap();
    assert!(process_alive(first.pid));
    assert!(process_alive(second.pid));
    assert_eq!(supervisor.tracked_process_count(), 2);

    let started = Instant::now();
    drop(supervisor);
    let elapsed = started.elapsed();
    assert_dead(first.pid, "first scope after supervisor drop");
    assert_dead(second.pid, "second scope after supervisor drop");
    assert!(
        elapsed < Duration::from_secs(8),
        "dropping the supervisor should not hang: took {elapsed:?}"
    );
}

#[test]
fn zero_timeout_termination_only_reports_confirmed_exit_or_retryable_timeout() {
    // TerminateJobObject for ordinary processes usually completes within the
    // first zero-timeout poll. Both legal outcomes are accepted; an `Err` must
    // be a ConfirmationTimeout for the same handle, which stays tracked and can
    // be retried to a positive confirmation. No unconfirmed exit is ever Ok.
    for round in 0u64..5 {
        let mut supervisor = OsProcessSupervisor::new();
        let handle = supervisor
            .spawn(spec(
                &format!("zero-timeout-{round}"),
                20 + round,
                powershell_script("Start-Sleep -Seconds 30"),
            ))
            .unwrap();
        match supervisor.terminate_and_confirm(&handle, 0) {
            Ok(evidence) => {
                assert!(evidence.confirmed);
                assert_eq!(evidence.exit_code, Some(137));
                assert_eq!(supervisor.scope_process_count(&handle).unwrap(), 0);
                assert_dead(handle.pid, "zero-timeout confirmed exit");
                assert_eq!(
                    supervisor.terminate_and_confirm(&handle, 0).unwrap(),
                    evidence,
                    "a confirmed exit stays confirmed"
                );
            }
            Err(SupervisorError::ConfirmationTimeout {
                timeout_ms: 0,
                detail,
            }) => {
                assert!(detail.contains("NOT confirmed"), "{detail}");
                assert!(
                    supervisor.is_tracked(&handle),
                    "a timed-out termination must keep the handle tracked for retry"
                );
                let evidence = supervisor
                    .terminate_and_confirm(&handle, 5_000)
                    .expect("retry must confirm the termination");
                assert!(evidence.confirmed);
                assert_eq!(evidence.exit_code, Some(137));
                assert_eq!(supervisor.scope_process_count(&handle).unwrap(), 0);
                assert_dead(handle.pid, "retried termination");
            }
            Err(other) => panic!("unexpected zero-timeout result: {other:?}"),
        }
        supervisor.release(&handle);
        assert_eq!(supervisor.tracked_process_count(), 0);
    }
}

#[test]
fn windows_supervisor_reports_job_object_isolation_mode() {
    let supervisor = OsProcessSupervisor::new();
    assert_eq!(
        supervisor.isolation_mode(),
        IsolationMode::WindowsJobObject,
        "Windows must keep using Job Objects and say so"
    );
    assert_eq!(supervisor.isolation_mode().as_str(), "windows-job-object");
    assert!(!supervisor.isolation_mode().is_cgroup_v2());
    assert!(!supervisor.isolation_mode().is_process_group_fallback());
    assert_eq!(
        OsProcessSupervisor::default().isolation_mode(),
        IsolationMode::WindowsJobObject
    );
}
