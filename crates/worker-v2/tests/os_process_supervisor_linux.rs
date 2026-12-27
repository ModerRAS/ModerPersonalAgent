//! Real-process integration tests for `OsProcessSupervisor` on Linux in the
//! documented **process-group fallback** mode (`process_group(0)`,
//! `kill(-pgid, SIGKILL)`, `kill(-pgid, 0)` confirmation) — not cgroup v2.
//! Every test here explicitly requests `.with_process_group_fallback()` so it
//! keeps testing fallback behavior even when `PA_WORKER_CGROUP_ROOT` delegates a
//! usable cgroup v2 root (as the Linux CI job does). Real cgroup v2 behavior is
//! covered separately by `tests/os_process_supervisor_cgroup_linux.rs`.

#![cfg(target_os = "linux")]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use personal_agent_worker_v2::process_supervisor::{IsolationMode, OsProcessSupervisor};
use personal_agent_worker_v2::worker_session::{ProcessSpec, ProcessSupervisor, SupervisorError};
use serde_json::{json, Value};

const WORKER: &str = "w-test";

fn sh_script(script: &str) -> Value {
    json!({ "argv": ["sh", "-c", script] })
}

fn spec(job_id: &str, token: u64, arguments: Value) -> ProcessSpec {
    ProcessSpec {
        job_id: job_id.to_string(),
        attempt_id: format!("{job_id}#a1"),
        attempt_no: 1,
        fence_epoch: 9,
        worker_id: WORKER.to_string(),
        start_token: token,
        tool_name: "local_shell".to_string(),
        arguments_json: arguments.to_string(),
        timeout_ms: 60_000,
        deadline_unix_ms: 0,
    }
}

/// Explicitly force the documented process-group fallback and verify the
/// supervisor reports that mode honestly (never cgroup isolation).
fn fallback_supervisor() -> OsProcessSupervisor {
    let supervisor = OsProcessSupervisor::new().with_process_group_fallback();
    assert_eq!(
        supervisor.isolation_mode(),
        IsolationMode::ProcessGroupFallback
    );
    assert!(supervisor.cgroup_root().is_none());
    assert_eq!(
        supervisor.isolation_mode().as_str(),
        "unix-process-group-fallback"
    );
    supervisor
}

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

/// Linux-only read-only liveness probe: `/proc/<pid>` exists while the process
/// exists, including while it is a zombie waiting to be reaped.
fn process_alive(pid: u32) -> bool {
    assert_ne!(pid, 0, "pid 0 is not a test process");
    Path::new(&format!("/proc/{pid}")).exists()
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
    let mut supervisor = fallback_supervisor();
    let handle = supervisor
        .spawn(spec("linux-natural", 1, sh_script("exit 7")))
        .expect("sh -c 'exit 7' should spawn");
    let evidence = supervisor
        .wait_for_exit(&handle, 10_000)
        .expect("waiting must not error")
        .expect("sh should exit on its own");
    assert!(evidence.confirmed);
    assert_eq!(evidence.pid, handle.pid);
    assert_eq!(evidence.exit_code, Some(7), "detail: {}", evidence.detail);
    assert!(evidence.detail.contains("ESRCH"), "{}", evidence.detail);
    assert_dead(handle.pid, "natural exit");
    assert_eq!(supervisor.scope_process_count(&handle).unwrap(), 0);
    assert_eq!(
        supervisor.try_wait(&handle).unwrap(),
        Some(evidence.clone())
    );
    assert_eq!(
        supervisor.terminate_and_confirm(&handle, 1_000).unwrap(),
        evidence
    );
    supervisor.release(&handle);
    assert_eq!(supervisor.tracked_process_count(), 0);
    assert!(matches!(
        supervisor.try_wait(&handle),
        Err(SupervisorError::UnknownProcess { .. })
    ));
    assert!(matches!(
        supervisor.terminate_and_confirm(&handle, 100),
        Err(SupervisorError::UnknownProcess { .. })
    ));
}

#[test]
fn terminate_and_confirm_kills_the_whole_process_group() {
    let dir = test_dir("linux-tree");
    let mut arguments = sh_script("sleep 30 & echo $! > child.pid; wait");
    arguments["cwd"] = json!(dir.to_string_lossy());
    let mut supervisor = fallback_supervisor();
    let handle = supervisor
        .spawn(spec("linux-tree", 2, arguments))
        .expect("sh should spawn");
    let child_pid: u32 = wait_for_nonempty_file(&dir.join("child.pid"), Duration::from_secs(10))
        .trim()
        .parse()
        .expect("child.pid must contain the descendant pid");
    assert_ne!(child_pid, handle.pid);
    assert!(
        process_alive(handle.pid),
        "root should be waiting for the child"
    );
    assert!(process_alive(child_pid), "descendant should be sleeping");
    assert_eq!(supervisor.try_wait(&handle).unwrap(), None);
    assert_eq!(
        supervisor.scope_process_count(&handle).unwrap(),
        1,
        "Unix accounting only reports whether the group is non-empty"
    );

    let started = Instant::now();
    let evidence = supervisor
        .terminate_and_confirm(&handle, 5_000)
        .expect("SIGKILL to the group should confirm");
    assert!(evidence.confirmed);
    assert_eq!(evidence.pid, handle.pid);
    assert_eq!(
        evidence.exit_code, None,
        "the root was killed by a signal: {}",
        evidence.detail
    );
    assert!(evidence.detail.contains("signal 9"), "{}", evidence.detail);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_dead(handle.pid, "root");
    assert_dead(child_pid, "descendant");
    assert_eq!(supervisor.scope_process_count(&handle).unwrap(), 0);
    assert_eq!(
        supervisor.terminate_and_confirm(&handle, 0).unwrap(),
        evidence,
        "repeated confirmation is idempotent"
    );
    supervisor.release(&handle);
    assert_eq!(supervisor.tracked_process_count(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn natural_root_exit_terminates_lingering_descendants_before_evidence() {
    let dir = test_dir("linux-lingering");
    let mut arguments = sh_script("sleep 30 & echo $! > child.pid");
    arguments["cwd"] = json!(dir.to_string_lossy());
    let mut supervisor = fallback_supervisor();
    let handle = supervisor
        .spawn(spec("linux-lingering", 3, arguments))
        .expect("sh should spawn");
    let child_pid: u32 = wait_for_nonempty_file(&dir.join("child.pid"), Duration::from_secs(10))
        .trim()
        .parse()
        .expect("child.pid must contain the descendant pid");
    assert_ne!(child_pid, handle.pid);
    let evidence = supervisor
        .wait_for_exit(&handle, 10_000)
        .expect("waiting must not error")
        .expect("root exit must be reported once the group is empty");
    assert!(evidence.confirmed);
    assert_eq!(evidence.exit_code, Some(0), "detail: {}", evidence.detail);
    assert_dead(handle.pid, "root");
    assert_dead(child_pid, "lingering descendant");
    assert_eq!(supervisor.scope_process_count(&handle).unwrap(), 0);
    supervisor.release(&handle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn forwards_working_directory_and_environment_overlay() {
    let dir = test_dir("linux-env");
    let mut arguments = sh_script("printf '%s' \"$PA_PROCESS_TEST\" > env.txt; pwd -P > cwd.txt");
    arguments["cwd"] = json!(dir.to_string_lossy());
    arguments["env"] = json!({ "PA_PROCESS_TEST": "hello-from-parent-env" });
    let mut supervisor = fallback_supervisor();
    let handle = supervisor
        .spawn(spec("linux-env", 4, arguments))
        .expect("sh should spawn");
    let evidence = supervisor
        .wait_for_exit(&handle, 10_000)
        .expect("waiting must not error")
        .expect("sh should finish");
    assert!(evidence.confirmed);
    assert_eq!(evidence.exit_code, Some(0), "detail: {}", evidence.detail);
    let env_text = std::fs::read_to_string(dir.join("env.txt"))
        .expect("env.txt must be written inside the forwarded working directory");
    assert_eq!(env_text, "hello-from-parent-env");
    let cwd_text = std::fs::read_to_string(dir.join("cwd.txt")).expect("cwd.txt must be written");
    let reported = PathBuf::from(cwd_text.trim());
    let expected = std::fs::canonicalize(&dir).expect("canonical test directory");
    assert_eq!(
        reported, expected,
        "child reported a different working directory"
    );
    supervisor.release(&handle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn invalid_program_and_invalid_arguments_fail_spawn_without_tracking_anything() {
    let mut supervisor = fallback_supervisor();
    let missing = json!({ "argv": ["pa-worker-v2-no-such-program-9f3c1b"] });
    let error = supervisor
        .spawn(spec("linux-missing", 5, missing))
        .expect_err("a non-existent executable must not spawn");
    assert!(
        matches!(error, SupervisorError::SpawnFailed(_)),
        "got {error:?}"
    );
    assert_eq!(supervisor.tracked_process_count(), 0);
    let bad = ProcessSpec {
        arguments_json: "not json".to_string(),
        ..spec("linux-bad-arguments", 6, Value::Null)
    };
    let error = supervisor
        .spawn(bad)
        .expect_err("invalid JSON must not spawn");
    assert!(
        matches!(error, SupervisorError::SpawnFailed(_)),
        "got {error:?}"
    );
    assert_eq!(supervisor.tracked_process_count(), 0);
}

#[test]
fn dropping_the_supervisor_kills_still_running_process_groups() {
    let mut supervisor = fallback_supervisor();
    let first = supervisor
        .spawn(spec("linux-drop-1", 7, sh_script("sleep 30")))
        .unwrap();
    let second = supervisor
        .spawn(spec("linux-drop-2", 8, sh_script("sleep 30")))
        .unwrap();
    assert!(process_alive(first.pid));
    assert!(process_alive(second.pid));
    let started = Instant::now();
    drop(supervisor);
    assert_dead(first.pid, "first process group after drop");
    assert_dead(second.pid, "second process group after drop");
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "dropping the supervisor should not hang"
    );
}
