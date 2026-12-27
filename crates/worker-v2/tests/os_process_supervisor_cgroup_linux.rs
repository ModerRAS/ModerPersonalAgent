//! Real-process integration tests for the Linux **cgroup v2** mode of
//! `OsProcessSupervisor`.
//!
//! These tests require a pre-created delegated cgroup v2 root supplied through
//! `PA_WORKER_CGROUP_ROOT` (the Linux CI job prepares one under
//! `/sys/fs/cgroup` and grants the runner user the delegation permissions).
//! They cannot be executed on the Windows development host; they are compiled
//! and run by the Ubuntu CI job. When the environment genuinely has no usable
//! delegated cgroup v2 root, tests that need one print an explicit `SKIP`
//! diagnostic with the reported `IsolationMode` and return without claiming
//! cgroup isolation. The environment-independent fallback test always runs.

#![cfg(target_os = "linux")]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use personal_agent_worker_v2::process_supervisor::{
    IsolationMode, OsProcessSupervisor, CGROUP_ROOT_ENV_VAR,
};
use personal_agent_worker_v2::worker_session::{ProcessSpec, ProcessSupervisor, SupervisorError};
use serde_json::{json, Value};

const WORKER: &str = "w-test";
static NEXT_TEST_ID: AtomicU64 = AtomicU64::new(0);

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

fn test_dir(label: &str) -> PathBuf {
    let index = NEXT_TEST_ID.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "pa-worker-v2-cgroup-test-{}-{label}-{index}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create per-test temp directory");
    dir
}

/// A dedicated delegated child cgroup created under `PA_WORKER_CGROUP_ROOT`
/// for one test. Dropping it removes the (expected empty) directory.
struct DelegatedSubroot {
    path: PathBuf,
}

impl DelegatedSubroot {
    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for DelegatedSubroot {
    fn drop(&mut self) {
        let _ = fs::remove_dir(&self.path);
    }
}

/// Create an isolated delegated sub-root under the CI-provided cgroup v2 root.
/// Returns `None` with a clear `SKIP` diagnostic when the environment has no
/// usable delegated root; never fabricates cgroup mode.
fn delegated_subroot(label: &str) -> Option<DelegatedSubroot> {
    let Some(base) = std::env::var_os(CGROUP_ROOT_ENV_VAR).filter(|value| !value.is_empty()) else {
        eprintln!(
            "SKIP cgroup test {label}: {CGROUP_ROOT_ENV_VAR} is not set; no delegated cgroup v2 root in this environment (supervisor would report ProcessGroupFallback, which is NOT cgroup isolation)"
        );
        return None;
    };
    let base = PathBuf::from(base);
    let index = NEXT_TEST_ID.fetch_add(1, Ordering::Relaxed);
    let path = base.join(format!("pa-w-test-{}-{label}-{index}", std::process::id()));
    match fs::create_dir(&path) {
        Ok(()) => {
            let canonical = fs::canonicalize(&path).unwrap_or(path);
            Some(DelegatedSubroot { path: canonical })
        }
        Err(error) => {
            eprintln!(
                "SKIP cgroup test {label}: cannot create a delegated test sub-root under {}: {error}; not claiming cgroup isolation",
                base.display()
            );
            None
        }
    }
}

/// Build a supervisor for `root`; skip with a diagnostic if probing selects the
/// process-group fallback instead of real cgroup v2 isolation.
fn cgroup_supervisor(root: &Path, label: &str) -> Option<OsProcessSupervisor> {
    let supervisor = OsProcessSupervisor::new().with_cgroup_root(root);
    if supervisor.isolation_mode() != IsolationMode::CgroupV2 {
        eprintln!(
            "SKIP cgroup test {label}: delegated root {} was probed as isolation_mode={:?}; the supervisor honestly reports fallback, not cgroup isolation (see the one-time stderr warning for the probe reason)",
            root.display(),
            supervisor.isolation_mode()
        );
        assert!(supervisor.cgroup_root().is_none());
        return None;
    }
    assert_eq!(supervisor.isolation_mode().as_str(), "linux-cgroup-v2");
    assert_eq!(
        supervisor.cgroup_root(),
        Some(
            fs::canonicalize(root)
                .unwrap_or_else(|_| root.to_path_buf())
                .as_path()
        )
    );
    Some(supervisor)
}

fn wait_for_nonempty_file(path: &Path, timeout: Duration) -> String {
    let start = Instant::now();
    loop {
        if let Ok(text) = fs::read_to_string(path) {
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

fn worker_scope_dirs(root: &Path) -> Vec<PathBuf> {
    let mut scopes = Vec::new();
    let Ok(entries) = fs::read_dir(root) else {
        return scopes;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        // Include probe directories too: a failed probe must never leave one behind.
        if !name.starts_with("pa-w-") {
            continue;
        }
        if !entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false) {
            continue;
        }
        scopes.push(entry.path());
    }
    scopes.sort();
    scopes
}

fn scope_lists_pid(scope: &Path, pid: u32) -> bool {
    fs::read_to_string(scope.join("cgroup.procs"))
        .map(|text| {
            text.lines()
                .filter_map(|line| line.trim().parse::<u32>().ok())
                .any(|listed| listed == pid)
        })
        .unwrap_or(false)
}

fn wait_for_scope_containing(root: &Path, pid: u32, timeout: Duration) -> PathBuf {
    let start = Instant::now();
    loop {
        for scope in worker_scope_dirs(root) {
            if scope_lists_pid(&scope, pid) {
                return scope;
            }
        }
        assert!(
            start.elapsed() < timeout,
            "timed out waiting for root pid {pid} to appear in a cgroup scope under {} (found {:?})",
            root.display(),
            worker_scope_dirs(root)
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn assert_no_worker_scopes(root: &Path) {
    let start = Instant::now();
    loop {
        let remaining = worker_scope_dirs(root);
        if remaining.is_empty() {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "worker cgroup scope directories were not removed under {}: {:?}",
            root.display(),
            remaining
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn process_alive(pid: u32) -> bool {
    assert_ne!(pid, 0, "pid 0 is not a test process");
    Path::new(&format!("/proc/{pid}")).exists()
}

fn assert_dead(pid: u32, what: &str) {
    let start = Instant::now();
    while process_alive(pid) {
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "{what}: pid {pid} is still visible in /proc 3s after confirmed cgroup cleanup"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn unified_cgroup_line(pid: u32) -> String {
    let text = fs::read_to_string(format!("/proc/{pid}/cgroup"))
        .unwrap_or_else(|error| panic!("cannot read /proc/{pid}/cgroup: {error}"));
    text.lines()
        .find(|line| line.starts_with("0::"))
        .unwrap_or_else(|| panic!("/proc/{pid}/cgroup has no unified 0:: line: {text:?}"))
        .to_string()
}

/// Fields of `/proc/<pid>/stat` after the command name: state, ppid, pgrp, session.
fn proc_stat_tail(pid: u32) -> Vec<String> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat"))
        .unwrap_or_else(|error| panic!("cannot read /proc/{pid}/stat: {error}"));
    let close = text.rfind(')').expect("stat has a command terminator");
    text[close + 1..]
        .split_whitespace()
        .map(str::to_owned)
        .collect()
}

fn populated_flag(scope: &Path) -> bool {
    let text = fs::read_to_string(scope.join("cgroup.events")).expect("read cgroup.events");
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        if fields.next() == Some("populated") {
            return match fields.next() {
                Some("1") => true,
                Some("0") => false,
                other => panic!("unexpected populated value {other:?} in {text:?}"),
            };
        }
    }
    panic!("cgroup.events has no populated field: {text:?}");
}

/// Small guard so a failed assertion never leaves the helper `sleep` behind.
struct KillOnDrop(u32);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if self.0 != 0 && process_alive(self.0) {
            // SAFETY: test-only SIGKILL of the helper process this test started.
            let _ = unsafe { libc::kill(self.0 as i32, libc::SIGKILL) };
        }
    }
}

#[test]
fn auto_detection_uses_env_delegated_root_and_reports_cgroup_v2() {
    let Some(base) = std::env::var_os(CGROUP_ROOT_ENV_VAR).filter(|value| !value.is_empty()) else {
        eprintln!(
            "SKIP cgroup auto-detection test: {CGROUP_ROOT_ENV_VAR} is not set; no delegated cgroup v2 root in this environment (not claiming cgroup isolation)"
        );
        return;
    };
    let base = PathBuf::from(base);
    let mut supervisor = OsProcessSupervisor::new();
    assert_eq!(
        supervisor.isolation_mode(),
        IsolationMode::CgroupV2,
        "{CGROUP_ROOT_ENV_VAR}={} was provided but the supervisor honestly reported {:?} instead of cgroup v2; see the one-time stderr warning for the probe reason",
        base.display(),
        supervisor.isolation_mode()
    );
    assert!(supervisor.cgroup_root().is_some());
    assert_eq!(supervisor.isolation_mode().as_str(), "linux-cgroup-v2");
    let handle = supervisor
        .spawn(spec("cgroup-auto", 1, sh_script("exit 0")))
        .expect("auto-detected cgroup v2 supervisor should spawn");
    let evidence = supervisor
        .wait_for_exit(&handle, 10_000)
        .expect("waiting must not error")
        .expect("sh should exit on its own");
    assert!(evidence.confirmed);
    assert_eq!(evidence.exit_code, Some(0), "{}", evidence.detail);
    assert!(evidence.detail.contains("cgroup v2"), "{}", evidence.detail);
    assert!(
        evidence.detail.contains("populated 0"),
        "{}",
        evidence.detail
    );
    assert!(
        evidence.detail.contains("scope directory removed"),
        "{}",
        evidence.detail
    );
    supervisor.release(&handle);
    assert_eq!(supervisor.tracked_process_count(), 0);
}

#[test]
fn cancel_kills_setsid_and_double_fork_descendants_and_confirms_populated_zero() {
    let dir = test_dir("cancel");
    let Some(root) = delegated_subroot("cancel") else {
        return;
    };
    let Some(mut supervisor) = cgroup_supervisor(root.path(), "cancel") else {
        return;
    };
    let mut arguments = sh_script(
        "setsid sh -c 'echo $$ > child.pid; sleep 60 & echo $! > grand.pid; wait' & wait",
    );
    arguments["cwd"] = json!(dir.to_string_lossy());
    let handle = supervisor
        .spawn(spec("cgroup-cancel", 2, arguments))
        .expect("sh should spawn in cgroup mode");
    let scope = wait_for_scope_containing(root.path(), handle.pid, Duration::from_secs(10));
    let child_pid: u32 = wait_for_nonempty_file(&dir.join("child.pid"), Duration::from_secs(10))
        .trim()
        .parse()
        .expect("child.pid is a pid");
    let grand_pid: u32 = wait_for_nonempty_file(&dir.join("grand.pid"), Duration::from_secs(10))
        .trim()
        .parse()
        .expect("grand.pid is a pid");
    assert_ne!(handle.pid, child_pid);
    assert_ne!(child_pid, grand_pid);
    assert!(process_alive(handle.pid));
    assert!(process_alive(child_pid));
    assert!(process_alive(grand_pid));

    // The descendant called setsid (new session + process group) and started
    // a sleep that was double-forked/reparented; a process-group fallback
    // could not contain it. All of them still share the root's cgroup.
    let root_stat = proc_stat_tail(handle.pid);
    let child_stat = proc_stat_tail(child_pid);
    let grand_stat = proc_stat_tail(grand_pid);
    assert_eq!(root_stat[2], handle.pid.to_string(), "root pgrp");
    assert_ne!(
        child_stat[2], root_stat[2],
        "setsid child must leave root's process group"
    );
    assert_ne!(
        child_stat[3], root_stat[3],
        "setsid child must leave root's session"
    );
    assert_eq!(child_stat[2], child_pid.to_string(), "setsid child pgrp");
    assert_eq!(
        grand_stat[2],
        child_pid.to_string(),
        "sleep pgrp follows its setsid session leader"
    );
    assert_eq!(
        grand_stat[3],
        child_pid.to_string(),
        "sleep session is the new setsid session"
    );
    let root_cgroup = unified_cgroup_line(handle.pid);
    assert_eq!(root_cgroup, unified_cgroup_line(child_pid));
    assert_eq!(root_cgroup, unified_cgroup_line(grand_pid));
    let scope_name = scope
        .file_name()
        .and_then(|name| name.to_str())
        .expect("scope dir name");
    assert!(
        root_cgroup.contains(scope_name),
        "{root_cgroup} should contain {scope_name}"
    );

    // The scope lists the root and both kinds of descendant, and reports populated.
    let procs = fs::read_to_string(scope.join("cgroup.procs")).expect("read scope cgroup.procs");
    let listed: Vec<u32> = procs
        .lines()
        .filter_map(|line| line.trim().parse::<u32>().ok())
        .collect();
    for pid in [handle.pid, child_pid, grand_pid] {
        assert!(
            listed.contains(&pid),
            "cgroup.procs {listed:?} is missing {pid}"
        );
    }
    assert!(populated_flag(&scope));
    assert!(
        supervisor.scope_process_count(&handle).unwrap() >= 3,
        "cgroup accounting should see root + setsid child + sleep"
    );

    let started = Instant::now();
    let evidence = supervisor
        .terminate_and_confirm(&handle, 10_000)
        .expect("cgroup.kill should confirm populated 0");
    assert!(evidence.confirmed);
    assert_eq!(evidence.pid, handle.pid);
    assert_eq!(evidence.exit_code, None, "{}", evidence.detail);
    assert!(evidence.detail.contains("signal 9"), "{}", evidence.detail);
    assert!(
        evidence.detail.contains("Linux cgroup v2 scope"),
        "{}",
        evidence.detail
    );
    assert!(
        evidence.detail.contains("populated 0"),
        "{}",
        evidence.detail
    );
    assert!(
        evidence.detail.contains("scope directory removed"),
        "{}",
        evidence.detail
    );
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_dead(handle.pid, "root");
    assert_dead(child_pid, "setsid child");
    assert_dead(grand_pid, "double-forked sleep");
    assert!(
        !scope.exists(),
        "empty cgroup scope directory must be removed"
    );
    assert_no_worker_scopes(root.path());
    assert_eq!(supervisor.scope_process_count(&handle).unwrap(), 0);
    assert_eq!(
        supervisor.terminate_and_confirm(&handle, 0).unwrap(),
        evidence,
        "repeated confirmation is idempotent"
    );
    supervisor.release(&handle);
    assert_eq!(supervisor.tracked_process_count(), 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn natural_root_exit_kills_lingering_setsid_descendant_and_returns_real_code() {
    let dir = test_dir("natural-linger");
    let Some(root) = delegated_subroot("natural-linger") else {
        return;
    };
    let Some(mut supervisor) = cgroup_supervisor(root.path(), "natural-linger") else {
        return;
    };
    let mut arguments = sh_script(
        "setsid sh -c 'sleep 60 & echo $! > grand.pid; echo $$ > child.pid' & sleep 1; exit 7",
    );
    arguments["cwd"] = json!(dir.to_string_lossy());
    let handle = supervisor
        .spawn(spec("cgroup-natural-linger", 3, arguments))
        .expect("sh should spawn");
    let scope = wait_for_scope_containing(root.path(), handle.pid, Duration::from_secs(10));
    let grand_pid: u32 = wait_for_nonempty_file(&dir.join("grand.pid"), Duration::from_secs(10))
        .trim()
        .parse()
        .expect("grand.pid is a pid");
    assert!(
        process_alive(grand_pid),
        "setsid sleep should be alive before root exit"
    );
    assert_eq!(
        unified_cgroup_line(handle.pid),
        unified_cgroup_line(grand_pid),
        "the reparented sleep stays in the root's cgroup scope"
    );
    assert!(populated_flag(&scope));

    let evidence = supervisor
        .wait_for_exit(&handle, 10_000)
        .expect("waiting must not error")
        .expect("root exit must be reported once lingering descendants are reclaimed");
    assert!(evidence.confirmed);
    assert_eq!(evidence.pid, handle.pid);
    assert_eq!(
        evidence.exit_code,
        Some(7),
        "real root exit code must survive descendant cleanup: {}",
        evidence.detail
    );
    assert!(
        evidence.detail.contains("Linux cgroup v2 scope"),
        "{}",
        evidence.detail
    );
    assert!(
        evidence.detail.contains("populated 0"),
        "{}",
        evidence.detail
    );
    assert!(
        evidence.detail.contains("scope directory removed"),
        "{}",
        evidence.detail
    );
    assert_dead(handle.pid, "root");
    assert_dead(grand_pid, "lingering setsid sleep");
    assert!(
        !scope.exists(),
        "scope directory must be removed after confirmed cleanup"
    );
    assert_no_worker_scopes(root.path());
    assert_eq!(supervisor.scope_process_count(&handle).unwrap(), 0);
    supervisor.release(&handle);
    assert_eq!(supervisor.tracked_process_count(), 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn short_lived_natural_exit_is_confirmed_with_exit_code_and_scope_removed() {
    let Some(root) = delegated_subroot("short") else {
        return;
    };
    let Some(mut supervisor) = cgroup_supervisor(root.path(), "short") else {
        return;
    };
    let handle = supervisor
        .spawn(spec("cgroup-short", 4, sh_script("exit 7")))
        .expect("sh should spawn");
    let evidence = supervisor
        .wait_for_exit(&handle, 10_000)
        .expect("waiting must not error")
        .expect("sh should exit on its own");
    assert!(evidence.confirmed);
    assert_eq!(evidence.pid, handle.pid);
    assert_eq!(evidence.exit_code, Some(7), "{}", evidence.detail);
    assert!(
        evidence.detail.contains("Linux cgroup v2 scope"),
        "{}",
        evidence.detail
    );
    assert!(
        evidence.detail.contains("populated 0"),
        "{}",
        evidence.detail
    );
    assert!(
        evidence.detail.contains("scope directory removed"),
        "{}",
        evidence.detail
    );
    assert!(!evidence.detail.contains("ESRCH"), "{}", evidence.detail);
    assert_dead(handle.pid, "natural exit root");
    assert_no_worker_scopes(root.path());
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
}

#[test]
fn rapidly_exiting_roots_do_not_race_placement_verification() {
    let Some(root) = delegated_subroot("fast-exit-placement") else {
        return;
    };
    let Some(mut supervisor) = cgroup_supervisor(root.path(), "fast-exit-placement") else {
        return;
    };
    // Regression for Ubuntu CI: an exiting root leaves cgroup.procs before it
    // becomes waitable. Repeated very short commands make that window likely;
    // none of them may be misreported as an uncontained/failed spawn.
    for iteration in 0..96u64 {
        let handle = supervisor
            .spawn(spec(
                &format!("cgroup-fast-exit-{iteration}"),
                1_000 + iteration,
                sh_script("exit 0"),
            ))
            .unwrap_or_else(|error| {
                panic!("fast-exit root iteration {iteration} failed placement: {error}")
            });
        let evidence = supervisor
            .wait_for_exit(&handle, 10_000)
            .unwrap_or_else(|error| panic!("iteration {iteration}: {error}"))
            .expect("short root must finish on its own");
        assert!(
            evidence.confirmed,
            "iteration {iteration}: {}",
            evidence.detail
        );
        assert_eq!(evidence.pid, handle.pid);
        assert_eq!(
            evidence.exit_code,
            Some(0),
            "iteration {iteration}: {}",
            evidence.detail
        );
        assert!(
            !evidence.detail.contains("ESRCH"),
            "iteration {iteration}: {}",
            evidence.detail
        );
        supervisor.release(&handle);
        assert_eq!(supervisor.tracked_process_count(), 0);
        assert_no_worker_scopes(root.path());
    }
}

#[test]
fn failed_spawn_cleans_up_its_empty_scope_and_leaves_no_directory() {
    let dir = test_dir("spawn-failure");
    let Some(root) = delegated_subroot("spawn-failure") else {
        return;
    };
    let Some(mut supervisor) = cgroup_supervisor(root.path(), "spawn-failure") else {
        return;
    };
    let missing_program =
        json!({ "argv": ["/definitely/not/a/real/personal-agent-cgroup-test-program"] });
    let error = supervisor
        .spawn(spec("cgroup-missing-program", 5, missing_program))
        .expect_err("spawning a missing program must fail");
    assert!(
        matches!(error, SupervisorError::SpawnFailed(_)),
        "{error:?}"
    );
    assert_no_worker_scopes(root.path());
    assert_eq!(supervisor.tracked_process_count(), 0);

    // Invalid cwd is rejected before any scope directory is created.
    let mut bad_cwd = sh_script("exit 0");
    bad_cwd["cwd"] = json!(dir.join("does-not-exist").to_string_lossy());
    let error = supervisor
        .spawn(spec("cgroup-bad-cwd", 6, bad_cwd))
        .expect_err("spawning with a missing cwd must fail");
    assert!(
        matches!(error, SupervisorError::SpawnFailed(_)),
        "{error:?}"
    );
    assert_no_worker_scopes(root.path());
    assert_eq!(supervisor.isolation_mode(), IsolationMode::CgroupV2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn invalid_cgroup_roots_fall_back_honestly_and_still_supervise_processes() {
    let base = test_dir("invalid-roots");
    let plain_file = base.join("plain-file");
    fs::write(&plain_file, b"not a cgroup").expect("write plain file");
    let relative_root = PathBuf::from(format!(
        "pa-cgroup-relative-should-not-exist-{}/root",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&relative_root);
    let cases = [
        ("missing", base.join("missing")),
        ("relative", relative_root.clone()),
        ("not-cgroup", base.join("plain-dir")),
        ("plain-file", plain_file.clone()),
    ];
    fs::create_dir_all(base.join("plain-dir")).expect("create plain dir");
    for (index, (label, root)) in cases.into_iter().enumerate() {
        let mut supervisor = OsProcessSupervisor::new().with_cgroup_root(&root);
        assert_eq!(
            supervisor.isolation_mode(),
            IsolationMode::ProcessGroupFallback,
            "{label}: invalid root {} must degrade honestly",
            root.display()
        );
        assert!(supervisor.cgroup_root().is_none(), "{label}");
        assert!(supervisor.isolation_mode().is_process_group_fallback());
        assert!(!supervisor.isolation_mode().is_cgroup_v2());
        let handle = supervisor
            .spawn(spec(
                &format!("invalid-root-{label}"),
                10 + index as u64,
                sh_script("exit 6"),
            ))
            .expect("fallback supervisor must still spawn");
        let evidence = supervisor
            .wait_for_exit(&handle, 10_000)
            .expect("waiting must not error")
            .expect("sh should exit");
        assert_eq!(evidence.exit_code, Some(6), "{label}: {}", evidence.detail);
        assert!(
            evidence.detail.contains("ESRCH"),
            "{label}: {}",
            evidence.detail
        );
        assert!(
            !evidence.detail.contains("cgroup v2"),
            "{label}: {}",
            evidence.detail
        );
        supervisor.release(&handle);
        assert_eq!(supervisor.tracked_process_count(), 0);
    }
    assert!(!base.join("missing").exists());
    assert!(!relative_root.exists());
    assert_eq!(fs::read(&plain_file).unwrap(), b"not a cgroup");
    let mut plain_entries: Vec<String> = fs::read_dir(base.join("plain-dir"))
        .unwrap()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    plain_entries.sort();
    assert!(
        plain_entries.is_empty(),
        "invalid non-cgroup root must not be modified: {plain_entries:?}"
    );
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn startup_cleanup_reclaims_stale_dead_owner_scopes_but_keeps_live_owner_scopes() {
    let dir = test_dir("stale");
    let Some(root) = delegated_subroot("stale") else {
        return;
    };
    let self_pid = std::process::id();
    let dead_owner = 4_000_000_000u32;
    assert!(!Path::new(&format!("/proc/{dead_owner}")).exists());
    let dead_name = format!("pa-w-{dead_owner}-0-deadbeefdeadbeef-stale-job-a1");
    let live_name = format!("pa-w-{self_pid}-0-cafebabecafebabe-live-job-a1");
    let dead_scope = root.path().join(&dead_name);
    let live_scope = root.path().join(&live_name);
    fs::create_dir(&dead_scope).expect("create fake stale cgroup scope");
    fs::create_dir(&live_scope).expect("create fake live-owner cgroup scope");

    // Start a helper `sleep`, double-forked so it is reaped by init/pid 1 and
    // not by this test, then move it into the dead-owner scope.
    let status = Command::new("sh")
        .args(["-c", "sleep 60 & echo $! > sleeper.pid"])
        .current_dir(&dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("run orphan helper");
    assert!(status.success());
    let helper_pid: u32 = wait_for_nonempty_file(&dir.join("sleeper.pid"), Duration::from_secs(5))
        .trim()
        .parse()
        .expect("sleeper.pid is a pid");
    let _guard = KillOnDrop(helper_pid);
    assert!(
        process_alive(helper_pid),
        "orphan helper sleep should be alive"
    );
    assert_eq!(
        unified_cgroup_line(helper_pid),
        unified_cgroup_line(self_pid),
        "before the move the helper and this test share the parent cgroup"
    );
    if let Err(error) = fs::write(dead_scope.join("cgroup.procs"), helper_pid.to_string()) {
        let _ = fs::remove_dir(&live_scope);
        let _ = fs::remove_dir(&dead_scope);
        panic!("environment allowed cgroup probe but not moving the orphan helper into a child scope: {error}");
    }
    assert!(
        unified_cgroup_line(helper_pid).contains(&dead_name),
        "helper should now live in the fake stale scope {dead_name}: {}",
        unified_cgroup_line(helper_pid)
    );
    assert!(
        populated_flag(&dead_scope),
        "dead-owner scope should be populated"
    );

    // Constructing a supervisor probes the root and runs best-effort startup
    // cleanup: only the scope whose recorded owner pid is gone is killed and
    // removed; the scope owned by this live process is untouched.
    let supervisor = OsProcessSupervisor::new().with_cgroup_root(root.path());
    assert_eq!(supervisor.isolation_mode(), IsolationMode::CgroupV2);
    assert!(
        !dead_scope.exists(),
        "stale dead-owner scope must be cleaned up"
    );
    assert_dead(helper_pid, "stale scope helper sleep");
    assert!(
        live_scope.exists(),
        "live-owner scope must not be touched by startup cleanup"
    );
    // The live-owner fake scope is empty, so the test can remove it directly.
    fs::remove_dir(&live_scope).expect("remove empty live-owner fake scope");
    drop(supervisor);
    assert_no_worker_scopes(root.path());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dropping_supervisor_kills_cgroup_scope_and_removes_directory() {
    let Some(root) = delegated_subroot("drop") else {
        return;
    };
    let Some(mut supervisor) = cgroup_supervisor(root.path(), "drop") else {
        return;
    };
    let handle = supervisor
        .spawn(spec("cgroup-drop", 20, sh_script("sleep 60 & wait")))
        .expect("sh should spawn");
    let scope = wait_for_scope_containing(root.path(), handle.pid, Duration::from_secs(10));
    assert!(process_alive(handle.pid));
    drop(supervisor);
    assert_dead(handle.pid, "root after supervisor drop");
    assert_no_worker_scopes(root.path());
    assert!(!scope.exists());
}
