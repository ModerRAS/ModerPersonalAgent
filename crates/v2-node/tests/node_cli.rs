//! End-to-end tests for the standalone V2 node binaries.
//!
//! * Real Worker binary against an in-process durable Brain: pairing, real OS
//!   command execution (marker file), Brain restart with the Worker staying up
//!   and reconnecting with its retained credential, then a second real job.
//! * Real Brain binary + real Worker binary: durable SQLite, online/offline
//!   events, abrupt Brain kill, restart on the same database/address, automatic
//!   reconnect with the retained credential.
//! * Invalid configuration and rejected credentials: non-zero exit, no secret
//!   values in stdout/stderr.
//! * Library CLI entry points: requested shutdown returns Ok.
//!
//! On Windows the tests terminate child processes with `Child::kill` (abrupt);
//! graceful Ctrl-C handling is exercised through the same injectable shutdown
//! future the binaries pass to `tokio::signal::ctrl_c`.

mod common;

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use personal_agent_v2_node::{run_brain_cli, run_worker_cli};
use personal_agent_worker_v2::grpc::{BrainGrpcConfig, BrainGrpcHandle, BrainGrpcServer};
use personal_agent_worker_v2::routing::{AttemptState, JobSpec, TerminalOutcome};
use tokio::sync::oneshot;

const BRAIN_BIN: &str = env!("CARGO_BIN_EXE_personal-agent-v2-brain");
const WORKER_BIN: &str = env!("CARGO_BIN_EXE_personal-agent-v2-worker");
const PAIRING_CODE: &str = "e2e-pairing-code-0123456789-abcdef";
const WORKER_ID: &str = "worker-e2e-1";
const INSTANCE_ID: &str = "instance-e2e-1";

// ---------------------------------------------------------------------------
// Child process harness
// ---------------------------------------------------------------------------

struct NodeChild {
    label: &'static str,
    child: Option<Child>,
    stdout: Arc<Mutex<Vec<String>>>,
    stderr: Arc<Mutex<Vec<String>>>,
    stdout_reader: Option<std::thread::JoinHandle<()>>,
    stderr_reader: Option<std::thread::JoinHandle<()>>,
}

impl NodeChild {
    fn spawn(label: &'static str, exe: &str, args: &[&str], envs: &[(&str, &str)]) -> Self {
        let mut command = Command::new(exe);
        command.args(args);
        // Remove every variable the node binaries read so the host environment
        // cannot affect the test.
        for name in personal_agent_v2_node::NODE_ENV_VARS {
            command.env_remove(name);
        }
        for (name, value) in envs {
            command.env(name, value);
        }
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command
            .spawn()
            .unwrap_or_else(|error| panic!("failed to spawn {label}: {error}"));
        let (stdout, stdout_reader) = collect_lines(child.stdout.take().expect("stdout pipe"));
        let (stderr, stderr_reader) = collect_lines(child.stderr.take().expect("stderr pipe"));
        Self {
            label,
            child: Some(child),
            stdout,
            stderr,
            stdout_reader: Some(stdout_reader),
            stderr_reader: Some(stderr_reader),
        }
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().expect("child still owned").id()
    }

    fn stdout_lines(&self) -> Vec<String> {
        self.stdout
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn stderr_lines(&self) -> Vec<String> {
        self.stderr
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn stderr_text(&self) -> String {
        self.stderr_lines().join("\n")
    }

    fn try_wait_status(&mut self) -> Option<ExitStatus> {
        let child = self.child.as_mut()?;
        match child.try_wait().expect("try_wait failed") {
            Some(status) => {
                self.child = None;
                Some(status)
            }
            None => None,
        }
    }

    fn wait_exit(&mut self, timeout: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.try_wait_status() {
                if let Some(reader) = self.stdout_reader.take() {
                    let _ = reader.join();
                }
                if let Some(reader) = self.stderr_reader.take() {
                    let _ = reader.join();
                }
                return Some(status);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn kill_and_wait(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for NodeChild {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

fn collect_lines<R: Read + Send + 'static>(
    reader: R,
) -> (Arc<Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&lines);
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(reader).lines() {
            match line {
                Ok(line) => sink
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(line),
                Err(_) => break,
            }
        }
    });
    (lines, reader)
}

async fn wait_for_line(child: &NodeChild, needle: &str, timeout: Duration) -> Option<String> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(line) = child
            .stdout_lines()
            .into_iter()
            .find(|line| line.contains(needle))
        {
            return Some(line);
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn assert_no_secret(child: &NodeChild, secret: &str) {
    for line in child.stdout_lines() {
        assert!(
            !line.contains(secret),
            "{} leaked a secret on stdout: {line}",
            child.label
        );
    }
    for line in child.stderr_lines() {
        assert!(
            !line.contains(secret),
            "{} leaked a secret on stderr: {line}",
            child.label
        );
    }
}

fn stderr_does_not_contain(child: &NodeChild, forbidden: &str) {
    let stderr = child.stderr_text();
    assert!(
        !stderr.contains(forbidden),
        "{} stderr leaked a value: {stderr}",
        child.label
    );
    assert!(
        !child
            .stdout_lines()
            .iter()
            .any(|line| line.contains(forbidden)),
        "{} stdout leaked a value",
        child.label
    );
}

fn free_loopback_port() -> u16 {
    // Reserve fixed-rebind test addresses outside the host's ephemeral range
    // instead of releasing an OS ephemeral port or assuming 20000..32000 is safe.
    static NEXT_PORT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let (base, end) = common::test_loopback_port_range();
    let span = u32::from(end - base) + 1;
    for _ in 0..12_000 {
        let slot = NEXT_PORT.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % span;
        let port = base + slot as u16;
        if let Ok(listener) = std::net::TcpListener::bind(("127.0.0.1", port)) {
            drop(listener);
            return port;
        }
    }
    panic!("no free loopback port in the private {base}..={end} test range");
}

fn worker_url(addr: SocketAddr) -> String {
    format!("http://{addr}")
}

fn spawn_paired_worker(
    url: &str,
    pairing_code: &str,
    worker_id: &str,
    instance_id: &str,
) -> NodeChild {
    let envs = [
        ("PA_V2_WORKER_BRAIN_URL", url),
        ("PA_V2_WORKER_PAIRING_CODE", pairing_code),
        ("PA_V2_WORKER_ID", worker_id),
        ("PA_V2_WORKER_INSTANCE_ID", instance_id),
        ("PA_V2_WORKER_RECONNECT_INITIAL_MS", "50"),
        ("PA_V2_WORKER_RECONNECT_MAX_MS", "200"),
    ];
    NodeChild::spawn("worker", WORKER_BIN, &[], &envs)
}

fn online_event(worker_id: &str) -> String {
    format!("event=worker_online worker_id={worker_id:?}")
}

fn offline_event(worker_id: &str) -> String {
    format!("event=worker_offline worker_id={worker_id:?}")
}

// ---------------------------------------------------------------------------
// In-process durable Brain harness
// ---------------------------------------------------------------------------

struct InProcessBrain {
    addr: SocketAddr,
    handle: BrainGrpcHandle,
    stop: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
}

impl InProcessBrain {
    async fn start(db: &Path, addr: SocketAddr, config: BrainGrpcConfig) -> Self {
        let server = BrainGrpcServer::open_durable(db, config)
            .await
            .expect("open durable in-process brain");
        let handle = server.handle();
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .expect("bind in-process brain");
        let actual = listener.local_addr().expect("in-process brain address");
        let (stop, stop_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            let _ = server
                .serve_listener(listener, async move {
                    let _ = stop_rx.await;
                })
                .await;
        });
        Self {
            addr: actual,
            handle,
            stop: Some(stop),
            join: Some(join),
        }
    }

    async fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(join) = self.join.take() {
            match tokio::time::timeout(Duration::from_secs(10), join).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => panic!("in-process brain task failed: {error}"),
                Err(_) => panic!("in-process brain did not stop within timeout"),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Real job helper
// ---------------------------------------------------------------------------

fn marker_command(marker: &str, marker_file: &str, working_dir: &Path) -> String {
    let cwd = working_dir.to_string_lossy().into_owned();
    #[cfg(windows)]
    {
        let command = format!("echo {marker}> {marker_file}");
        serde_json::json!({ "argv": ["cmd.exe", "/D", "/C", command], "cwd": cwd }).to_string()
    }
    #[cfg(not(windows))]
    {
        let command = format!("printf '%s' '{}' > '{}'", marker, marker_file);
        serde_json::json!({ "argv": ["/bin/sh", "-c", command], "cwd": cwd }).to_string()
    }
}

/// Enqueue an `echo`-style OS command job, require a `Completed` terminal
/// outcome, and verify the command really ran by reading the marker file it
/// wrote.
async fn run_marker_job(
    handle: &BrainGrpcHandle,
    job_id: &str,
    worker_id: &str,
    marker: &str,
    working_dir: &Path,
    marker_file: &str,
) {
    let args = marker_command(marker, marker_file, working_dir);
    let marker_path = working_dir.join(marker_file);
    handle
        .enqueue_job(JobSpec::new(job_id, worker_id, "echo", args, 20_000))
        .await
        .unwrap_or_else(|error| panic!("enqueue {job_id}: {error}"));
    let terminal = handle
        .wait_for_terminal(job_id, Duration::from_secs(20))
        .await
        .unwrap_or_else(|error| panic!("job {job_id} did not finish: {error:?}"));
    assert_eq!(
        terminal.state,
        AttemptState::Terminal,
        "job {job_id} must be terminal"
    );
    assert!(
        matches!(terminal.terminal, Some(TerminalOutcome::Completed { .. })),
        "job {job_id} must complete successfully: {:?}",
        terminal.terminal
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(content) = std::fs::read_to_string(&marker_path) {
            if content.trim() == marker {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "job {job_id} finished but marker file {} does not contain the expected output",
            marker_path.display()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

// ---------------------------------------------------------------------------
// Tests: help, invalid environment, secret hygiene
// ---------------------------------------------------------------------------

#[test]
fn help_and_invalid_environment_exit_codes_never_leak_values() {
    // --help prints usage on stdout and exits 0.
    let mut brain_help = NodeChild::spawn("brain --help", BRAIN_BIN, &["--help"], &[]);
    let status = brain_help
        .wait_exit(Duration::from_secs(10))
        .expect("brain --help should exit");
    assert!(status.success(), "brain --help exit status: {status}");
    let stdout = brain_help.stdout_lines().join("\n");
    assert!(
        stdout.contains("USAGE:"),
        "brain help missing usage: {stdout}"
    );
    assert!(stdout.contains("PA_V2_BRAIN_BIND"));
    assert!(stdout.contains("PA_V2_BRAIN_PAIRING_CODE"));
    assert!(stdout.contains("PA_V2_BRAIN_DB"));
    assert!(brain_help.stderr_lines().is_empty());

    let mut worker_help = NodeChild::spawn("worker --help", WORKER_BIN, &["--help"], &[]);
    let status = worker_help
        .wait_exit(Duration::from_secs(10))
        .expect("worker --help should exit");
    assert!(status.success(), "worker --help exit status: {status}");
    let stdout = worker_help.stdout_lines().join("\n");
    assert!(
        stdout.contains("USAGE:"),
        "worker help missing usage: {stdout}"
    );
    assert!(stdout.contains("PA_V2_WORKER_BRAIN_URL"));
    assert!(stdout.contains("PA_V2_WORKER_PAIRING_CODE"));
    assert!(stdout.contains("PA_V2_WORKER_CREDENTIAL"));
    assert!(worker_help.stderr_lines().is_empty());

    // Invalid Brain address: non-zero exit, stderr names the variable, other
    // secret-looking environment values never appear.
    const BAD_BIND: &str = "not-an-address-secret-xyz";
    const BRAIN_CRED: &str = "brain-credential-secret-xyz";
    let brain_envs = [
        ("PA_V2_BRAIN_BIND", BAD_BIND),
        ("PA_V2_BRAIN_PAIRING_CODE", PAIRING_CODE),
        ("PA_V2_BRAIN_WORKER_ID", "worker-a"),
        ("PA_V2_BRAIN_WORKER_CREDENTIAL", BRAIN_CRED),
    ];
    let mut brain_invalid = NodeChild::spawn("brain invalid", BRAIN_BIN, &[], &brain_envs);
    let status = brain_invalid
        .wait_exit(Duration::from_secs(10))
        .expect("brain with invalid env should exit");
    assert!(!status.success(), "invalid brain env must fail: {status}");
    let stderr = brain_invalid.stderr_text();
    assert!(
        stderr.contains("PA_V2_BRAIN_BIND"),
        "error should name PA_V2_BRAIN_BIND: {stderr}"
    );
    assert!(!brain_invalid
        .stdout_lines()
        .iter()
        .any(|line| line.contains("ready")));
    for secret in [BAD_BIND, PAIRING_CODE, BRAIN_CRED] {
        stderr_does_not_contain(&brain_invalid, secret);
    }

    // Unknown CLI argument is rejected without echoing it.
    let mut brain_arg = NodeChild::spawn(
        "brain unknown arg",
        BRAIN_BIN,
        &["--pairing-code=argument-secret-xyz"],
        &[],
    );
    let status = brain_arg
        .wait_exit(Duration::from_secs(10))
        .expect("brain with unknown arg should exit");
    assert!(!status.success());
    assert!(brain_arg
        .stderr_text()
        .contains("unsupported command-line argument"));
    stderr_does_not_contain(&brain_arg, "argument-secret-xyz");

    // Missing Worker Brain URL: secret-looking pairing code is not echoed.
    const WORKER_PAIR: &str = "worker-pairing-secret-xyz";
    let mut missing_url = NodeChild::spawn(
        "worker missing url",
        WORKER_BIN,
        &[],
        &[("PA_V2_WORKER_PAIRING_CODE", WORKER_PAIR)],
    );
    let status = missing_url
        .wait_exit(Duration::from_secs(10))
        .expect("worker without URL should exit");
    assert!(!status.success());
    assert!(missing_url.stderr_text().contains("PA_V2_WORKER_BRAIN_URL"));
    stderr_does_not_contain(&missing_url, WORKER_PAIR);

    // Both Worker auth modes at once: non-zero exit, both variable names
    // mentioned, neither secret value echoed.
    const WORKER_CRED: &str = "worker-credential-secret-xyz";
    let mut conflict = NodeChild::spawn(
        "worker conflicting auth",
        WORKER_BIN,
        &[],
        &[
            ("PA_V2_WORKER_BRAIN_URL", "http://127.0.0.1:9"),
            ("PA_V2_WORKER_ID", "worker-conflict"),
            ("PA_V2_WORKER_PAIRING_CODE", WORKER_PAIR),
            ("PA_V2_WORKER_CREDENTIAL", WORKER_CRED),
        ],
    );
    let status = conflict
        .wait_exit(Duration::from_secs(10))
        .expect("worker with conflicting auth should exit");
    assert!(!status.success());
    let stderr = conflict.stderr_text();
    assert!(stderr.contains("PA_V2_WORKER_PAIRING_CODE"), "{stderr}");
    assert!(stderr.contains("PA_V2_WORKER_CREDENTIAL"), "{stderr}");
    stderr_does_not_contain(&conflict, WORKER_PAIR);
    stderr_does_not_contain(&conflict, WORKER_CRED);

    // HTTPS without a CA file is rejected before any network activity.
    let mut https_no_ca = NodeChild::spawn(
        "worker https without ca",
        WORKER_BIN,
        &[],
        &[
            ("PA_V2_WORKER_BRAIN_URL", "https://127.0.0.1:4443"),
            ("PA_V2_WORKER_PAIRING_CODE", WORKER_PAIR),
        ],
    );
    let status = https_no_ca
        .wait_exit(Duration::from_secs(10))
        .expect("worker without TLS CA should exit");
    assert!(!status.success());
    assert!(https_no_ca
        .stderr_text()
        .contains("PA_V2_WORKER_TLS_CA_FILE"));
    stderr_does_not_contain(&https_no_ca, WORKER_PAIR);
}

// ---------------------------------------------------------------------------
// Test: Worker binary + in-process Brain (real jobs, restart, retained credential)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_binary_executes_real_jobs_and_reconnects_after_brain_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");

    // First Brain: pairing enabled, durable SQLite, OS-assigned port.
    let first_config = BrainGrpcConfig::new().with_pairing_code(PAIRING_CODE, WORKER_ID);
    let mut brain =
        InProcessBrain::start(&db, "127.0.0.1:0".parse().expect("addr"), first_config).await;
    assert!(brain.handle.online_workers().await.is_empty());
    let url = worker_url(brain.addr);

    // Real Worker binary with the pairing code.
    let mut worker = spawn_paired_worker(&url, PAIRING_CODE, WORKER_ID, INSTANCE_ID);
    let online = brain
        .handle
        .wait_until_online(WORKER_ID, Duration::from_secs(15))
        .await;
    assert!(
        online,
        "worker binary did not register: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );
    assert!(
        wait_for_line(
            &worker,
            "personal-agent-v2-worker: starting",
            Duration::from_secs(5)
        )
        .await
        .is_some(),
        "worker binary did not print its starting line: stdout={:?}",
        worker.stdout_lines()
    );
    assert_no_secret(&worker, PAIRING_CODE);

    // Job 1: a real OS command whose marker file must contain the expected text.
    let marker1 = format!("v2-node-marker-{}-first", std::process::id());
    run_marker_job(
        &brain.handle,
        "job-e2e-first",
        WORKER_ID,
        &marker1,
        dir.path(),
        "marker-first.txt",
    )
    .await;
    assert_no_secret(&worker, PAIRING_CODE);

    // Stop the Brain. The Worker process must stay alive and keep retrying.
    brain.stop().await;
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(
        worker.try_wait_status().is_none(),
        "worker binary exited when the Brain went away: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );

    // Second Brain on the same address and database. It is configured WITHOUT
    // the pairing code: the Worker can only reconnect with the credential it
    // retained in memory from the first pairing.
    let mut brain2 = InProcessBrain::start(&db, brain.addr, BrainGrpcConfig::new()).await;
    let online_again = brain2
        .handle
        .wait_until_online(WORKER_ID, Duration::from_secs(20))
        .await;
    assert!(
        online_again,
        "worker binary did not reconnect with its retained credential: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );
    let presence = brain2
        .handle
        .worker_presence(WORKER_ID)
        .await
        .unwrap_or_else(|| panic!("no presence for reconnected worker {WORKER_ID}"));
    assert_eq!(presence.instance_id, INSTANCE_ID);

    // Job 2 over the reconnected session.
    let marker2 = format!("v2-node-marker-{}-second", std::process::id());
    run_marker_job(
        &brain2.handle,
        "job-e2e-second",
        WORKER_ID,
        &marker2,
        dir.path(),
        "marker-second.txt",
    )
    .await;
    assert_no_secret(&worker, PAIRING_CODE);

    // Abrupt termination on Windows; Drop also cleans up on panic.
    worker.kill_and_wait();
    brain2.stop().await;
}

// ---------------------------------------------------------------------------
// Test: real Brain binary + real Worker binary, durable restart
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_brain_and_worker_binaries_register_then_reconnect_after_brain_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain-node.sqlite3");
    let db_text = db.to_string_lossy().into_owned();
    let port = free_loopback_port();
    let bind = format!("127.0.0.1:{port}");
    let brain_envs = [
        ("PA_V2_BRAIN_BIND", bind.as_str()),
        ("PA_V2_BRAIN_DB", db_text.as_str()),
        ("PA_V2_BRAIN_PAIRING_CODE", PAIRING_CODE),
        ("PA_V2_BRAIN_PAIRING_WORKER", WORKER_ID),
    ];

    // Brain process #1: durable SQLite, pairing bound to WORKER_ID.
    let mut brain1 = NodeChild::spawn("brain-1", BRAIN_BIN, &[], &brain_envs);
    let ready1 = wait_for_line(
        &brain1,
        "personal-agent-v2-brain: ready",
        Duration::from_secs(10),
    )
    .await
    .unwrap_or_else(|| {
        panic!(
            "brain binary did not become ready: stdout={:?} stderr={:?}",
            brain1.stdout_lines(),
            brain1.stderr_text()
        )
    });
    assert!(
        ready1.contains(&format!("addr={bind}")),
        "ready line: {ready1}"
    );
    assert!(ready1.contains("mode=durable"), "ready line: {ready1}");
    assert!(ready1.contains("tls=none"), "ready line: {ready1}");
    assert!(ready1.contains("pairing=true"), "ready line: {ready1}");
    assert_no_secret(&brain1, PAIRING_CODE);

    // Real Worker binary pairs against the real Brain binary.
    let url = worker_url(bind.parse().expect("bind address"));
    let mut worker = spawn_paired_worker(&url, PAIRING_CODE, WORKER_ID, INSTANCE_ID);
    let worker_pid = worker.pid();
    let online1 = wait_for_line(&brain1, &online_event(WORKER_ID), Duration::from_secs(20)).await;
    assert!(
        online1.is_some(),
        "worker binary never came online at brain-1: brain stdout={:?} brain stderr={:?} worker stdout={:?} worker stderr={:?}",
        brain1.stdout_lines(),
        brain1.stderr_text(),
        worker.stdout_lines(),
        worker.stderr_text()
    );
    assert!(wait_for_line(
        &worker,
        "personal-agent-v2-worker: starting",
        Duration::from_secs(5)
    )
    .await
    .is_some());
    assert!(
        db.exists(),
        "durable Brain did not create its SQLite database"
    );
    assert_no_secret(&brain1, PAIRING_CODE);
    assert_no_secret(&worker, PAIRING_CODE);

    // Kill the Brain process abruptly (the Windows test analogue of a crash).
    brain1.kill_and_wait();
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(
        worker.try_wait_status().is_none(),
        "worker binary exited while the Brain was down: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );

    // Brain process #2 on the same address and durable database. The pairing
    // code was consumed by brain-1; the Worker is never restarted, so it must
    // reconnect with the credential it retained in memory.
    let mut brain2 = NodeChild::spawn("brain-2", BRAIN_BIN, &[], &brain_envs);
    let ready2 = wait_for_line(
        &brain2,
        "personal-agent-v2-brain: ready",
        Duration::from_secs(10),
    )
    .await
    .unwrap_or_else(|| {
        panic!(
            "restarted brain binary did not become ready: stdout={:?} stderr={:?}",
            brain2.stdout_lines(),
            brain2.stderr_text()
        )
    });
    assert!(
        ready2.contains(&format!("addr={bind}")),
        "ready line: {ready2}"
    );
    assert!(ready2.contains("mode=durable"), "ready line: {ready2}");
    let online2 = wait_for_line(&brain2, &online_event(WORKER_ID), Duration::from_secs(25)).await;
    assert!(
        online2.is_some(),
        "worker binary did not reconnect to restarted brain: brain stdout={:?} brain stderr={:?} worker stdout={:?} worker stderr={:?}",
        brain2.stdout_lines(),
        brain2.stderr_text(),
        worker.stdout_lines(),
        worker.stderr_text()
    );
    assert_eq!(
        worker.pid(),
        worker_pid,
        "the same worker process must have reconnected"
    );
    assert!(
        worker.try_wait_status().is_none(),
        "worker binary must still be running after reconnect: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );

    // Abruptly kill the Worker; the Brain reports the session loss.
    worker.kill_and_wait();
    let offline = wait_for_line(&brain2, &offline_event(WORKER_ID), Duration::from_secs(10)).await;
    assert!(
        offline.is_some(),
        "brain binary did not report the lost worker: stdout={:?} stderr={:?}",
        brain2.stdout_lines(),
        brain2.stderr_text()
    );

    // Secret hygiene over the whole lifetime of all three processes.
    assert_no_secret(&brain1, PAIRING_CODE);
    assert_no_secret(&brain2, PAIRING_CODE);
    assert_no_secret(&worker, PAIRING_CODE);
    brain2.kill_and_wait();
}

// ---------------------------------------------------------------------------
// Test: wrong credential is rejected, Worker exits non-zero, Brain stays up
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_credential_worker_exits_nonzero_without_leaking_and_brain_stays_up() {
    const WRONG_CREDENTIAL: &str = "wrong-credential-secret-xyz";
    let port = free_loopback_port();
    let bind = format!("127.0.0.1:{port}");
    let brain_envs = [
        ("PA_V2_BRAIN_BIND", bind.as_str()),
        ("PA_V2_BRAIN_PAIRING_CODE", PAIRING_CODE),
    ];
    let mut brain = NodeChild::spawn("brain-auth", BRAIN_BIN, &[], &brain_envs);
    let ready = wait_for_line(
        &brain,
        "personal-agent-v2-brain: ready",
        Duration::from_secs(10),
    )
    .await
    .unwrap_or_else(|| {
        panic!(
            "brain binary did not become ready: stdout={:?} stderr={:?}",
            brain.stdout_lines(),
            brain.stderr_text()
        )
    });
    assert!(ready.contains("mode=memory"), "ready line: {ready}");
    assert!(ready.contains("pairing=true"), "ready line: {ready}");
    assert!(
        ready.contains(&format!("addr={bind}")),
        "ready line: {ready}"
    );

    let url = worker_url(bind.parse().expect("bind address"));
    let worker_envs = [
        ("PA_V2_WORKER_BRAIN_URL", url.as_str()),
        ("PA_V2_WORKER_ID", "worker-intruder"),
        ("PA_V2_WORKER_CREDENTIAL", WRONG_CREDENTIAL),
        ("PA_V2_WORKER_INSTANCE_ID", "instance-intruder"),
        ("PA_V2_WORKER_RECONNECT_INITIAL_MS", "50"),
        ("PA_V2_WORKER_RECONNECT_MAX_MS", "200"),
    ];
    let mut worker = NodeChild::spawn("worker-wrong-auth", WORKER_BIN, &[], &worker_envs);
    let status = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(status) = worker.try_wait_status() {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "worker with wrong credential did not exit: stdout={:?} stderr={:?}",
            worker.stdout_lines(),
            worker.stderr_text()
        )
    });
    assert!(
        !status.success(),
        "authentication rejection must exit non-zero: {status}"
    );
    let stderr = worker.stderr_text();
    assert!(
        stderr.contains("brain rejected the request (UNAUTHENTICATED)"),
        "unexpected worker error: {stderr}"
    );
    stderr_does_not_contain(&worker, WRONG_CREDENTIAL);
    stderr_does_not_contain(&worker, PAIRING_CODE);
    assert_no_secret(&worker, WRONG_CREDENTIAL);
    assert_no_secret(&worker, PAIRING_CODE);

    // The Brain is still healthy after rejecting the bad credential.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        brain.try_wait_status().is_none(),
        "brain binary exited after rejecting a bad credential: stdout={:?} stderr={:?}",
        brain.stdout_lines(),
        brain.stderr_text()
    );
    assert_no_secret(&brain, PAIRING_CODE);
    assert_no_secret(&brain, WRONG_CREDENTIAL);
    brain.kill_and_wait();
}

// ---------------------------------------------------------------------------
// Test: requested shutdown through the library CLI entry points returns Ok
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_entry_points_return_ok_on_requested_shutdown() {
    let dir = tempfile::tempdir().expect("tempdir");

    // Brain CLI entry point (same function the binary calls with Ctrl-C).
    let brain_addr: SocketAddr = format!("127.0.0.1:{}", free_loopback_port())
        .parse()
        .expect("brain address");
    let brain_db = dir.path().join("cli-brain.sqlite3");
    let mut brain_env: HashMap<String, String> = HashMap::new();
    brain_env.insert("PA_V2_BRAIN_BIND".to_owned(), brain_addr.to_string());
    brain_env.insert(
        "PA_V2_BRAIN_DB".to_owned(),
        brain_db.to_string_lossy().into_owned(),
    );
    brain_env.insert(
        "PA_V2_BRAIN_PAIRING_CODE".to_owned(),
        PAIRING_CODE.to_owned(),
    );
    brain_env.insert(
        "PA_V2_BRAIN_PAIRING_WORKER".to_owned(),
        WORKER_ID.to_owned(),
    );
    let (brain_stop_tx, brain_stop_rx) = oneshot::channel::<()>();
    let brain_task = tokio::spawn(async move {
        run_brain_cli(&[], &brain_env, async move {
            let _ = brain_stop_rx.await;
        })
        .await
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match tokio::net::TcpStream::connect(brain_addr).await {
            Ok(stream) => {
                drop(stream);
                break;
            }
            Err(_) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "run_brain_cli did not start listening"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = brain_stop_tx.send(());
    let brain_result = tokio::time::timeout(Duration::from_secs(10), brain_task)
        .await
        .expect("run_brain_cli did not stop within timeout")
        .expect("brain task join");
    assert!(
        brain_result.is_ok(),
        "requested Brain shutdown must return Ok: {:?}",
        brain_result.err()
    );

    // Worker CLI entry point against a fresh in-process durable Brain.
    let worker_db = dir.path().join("cli-worker.sqlite3");
    let mut brain = InProcessBrain::start(
        &worker_db,
        "127.0.0.1:0".parse().expect("addr"),
        BrainGrpcConfig::new().with_pairing_code(PAIRING_CODE, WORKER_ID),
    )
    .await;
    let url = worker_url(brain.addr);
    let mut worker_env: HashMap<String, String> = HashMap::new();
    worker_env.insert("PA_V2_WORKER_BRAIN_URL".to_owned(), url);
    worker_env.insert(
        "PA_V2_WORKER_PAIRING_CODE".to_owned(),
        PAIRING_CODE.to_owned(),
    );
    worker_env.insert("PA_V2_WORKER_ID".to_owned(), WORKER_ID.to_owned());
    worker_env.insert(
        "PA_V2_WORKER_INSTANCE_ID".to_owned(),
        INSTANCE_ID.to_owned(),
    );
    worker_env.insert(
        "PA_V2_WORKER_RECONNECT_INITIAL_MS".to_owned(),
        "50".to_owned(),
    );
    worker_env.insert("PA_V2_WORKER_RECONNECT_MAX_MS".to_owned(), "200".to_owned());
    let (worker_stop_tx, worker_stop_rx) = oneshot::channel::<()>();
    let worker_task = tokio::spawn(async move {
        run_worker_cli(&[], &worker_env, async move {
            let _ = worker_stop_rx.await;
        })
        .await
    });
    let online = brain
        .handle
        .wait_until_online(WORKER_ID, Duration::from_secs(10))
        .await;
    assert!(online, "worker CLI task did not register with the Brain");
    let _ = worker_stop_tx.send(());
    let worker_result = tokio::time::timeout(Duration::from_secs(10), worker_task)
        .await
        .expect("run_worker_cli did not stop within timeout")
        .expect("worker task join");
    assert!(
        worker_result.is_ok(),
        "requested Worker shutdown must return Ok: {:?}",
        worker_result.err()
    );
    brain.stop().await;
}
