//! Real loopback restart/cancel end-to-end tests for the opt-in Worker
//! automatic reconnect loop ([`WorkerGrpcRunner::run_reconnecting`]).
//!
//! Every test uses a fixed loopback `SocketAddr`, a real durable SQLite Brain
//! file and real `WorkerGrpcRunner` processes running harmless `cmd.exe` /
//! `/bin/sh` marker commands. Brain restarts reuse the same address and the
//! same database path while the Worker reconnect loop stays alive.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use personal_agent_worker_v2::grpc::{
    BrainGrpcConfig, BrainGrpcHandle, BrainGrpcServer, ExitStatusHandler, WorkerGrpcError,
    WorkerGrpcRunner, WorkerGrpcRunnerConfig, WorkerReconnectCycleEnd, WorkerReconnectError,
    WorkerReconnectPolicy, WorkerReconnectReport,
};
use personal_agent_worker_v2::heartbeat::HeartbeatConfig;
use personal_agent_worker_v2::routing::{
    AttemptRecord, AttemptState, JobSpec, TerminalOutcome, UnknownReason,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::{timeout, Instant};

/// Bound how many reconnect tests run at once: each starts real child
/// processes and SQLite-backed Brain instances, and unbounded parallelism
/// makes handshake/drain timing flaky on small CI machines.
static TEST_GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(3);

async fn test_permit() -> tokio::sync::SemaphorePermit<'static> {
    TEST_GATE.acquire().await.expect("reconnect test gate")
}

const WAIT: Duration = Duration::from_secs(20);
const STOP: Duration = Duration::from_secs(10);
const PAIRING_CODE: &str = "pair-reconnect-r6";
const WORKER_ID: &str = "worker-reconnect-r6";
const PRE_CREDENTIAL: &str = "pre-shared-reconnect-credential-r6";

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

fn fast_heartbeat() -> HeartbeatConfig {
    HeartbeatConfig::new(1, 40, 400).expect("valid fast heartbeat config")
}

/// Durable Brain config: one single-use pairing code bound to `WORKER_ID`.
fn brain_config() -> BrainGrpcConfig {
    BrainGrpcConfig::new()
        .with_pairing_code(PAIRING_CODE, WORKER_ID)
        .with_heartbeat_config(fast_heartbeat())
}

/// Durable Brain config with only a pre-provisioned credential for `WORKER_ID`.
fn pre_credential_brain_config() -> BrainGrpcConfig {
    BrainGrpcConfig::new()
        .with_worker_credential(WORKER_ID, PRE_CREDENTIAL)
        .with_heartbeat_config(fast_heartbeat())
}

/// Small deterministic backoff for tests: 20 ms doubling to an 80 ms cap.
fn fast_policy() -> WorkerReconnectPolicy {
    WorkerReconnectPolicy::default()
        .with_initial_backoff(Duration::from_millis(20))
        .with_max_backoff(Duration::from_millis(80))
        .with_multiplier(2.0)
        .unlimited()
}

/// Worker config for the pairing-code flow with automatic reconnect enabled.
fn worker_config(addr: SocketAddr, instance_id: &str) -> WorkerGrpcRunnerConfig {
    WorkerGrpcRunnerConfig::new(format!("http://{addr}"), instance_id)
        .with_worker_id(WORKER_ID)
        .with_pairing_code(PAIRING_CODE)
        .with_reconnect(fast_policy())
}

struct TestBrain {
    addr: SocketAddr,
    handle: Option<BrainGrpcHandle>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<Result<(), WorkerGrpcError>>>,
}

impl TestBrain {
    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn handle(&self) -> &BrainGrpcHandle {
        self.handle.as_ref().expect("brain handle while running")
    }

    /// Gracefully stop the Brain: connected workers receive
    /// `SERVER_SHUTTING_DOWN`, sessions detach, and tonic drains.
    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            match timeout(STOP, join).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(error))) => panic!("brain server failed: {error:?}"),
                Ok(Err(join_error)) => panic!("brain task panicked: {join_error:?}"),
                Err(_) => panic!("brain server did not shut down within {STOP:?}"),
            }
        }
        self.handle = None;
    }
}

impl Drop for TestBrain {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

/// Bind a loopback listener with address reuse so a restarted Brain can come
/// back on the exact same fixed address after the previous server drained.
async fn bind_loopback(addr: SocketAddr) -> std::io::Result<TcpListener> {
    let socket = tokio::net::TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    socket.listen(1024)
}

/// A tiny non-Brain loopback endpoint that accepts every TCP dial, records
/// when it arrived and immediately closes the connection without speaking
/// HTTP/2 or gRPC. It makes connect failures deterministic and observable
/// without depending on how long an OS takes to refuse a closed loopback port.
struct RejectingListener {
    addr: SocketAddr,
    accepts: Arc<Mutex<Vec<Instant>>>,
    stop: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
}

impl RejectingListener {
    async fn bind_ephemeral() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind rejecting listener");
        let addr = listener
            .local_addr()
            .expect("rejecting listener local_addr");
        let accepts = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&accepts);
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => match accepted {
                        Ok((stream, _)) => {
                            recorded.lock().expect("accept log").push(Instant::now());
                            // Dropping the stream closes it immediately: the
                            // Worker's connect/Attach handshake fails fast.
                            drop(stream);
                        }
                        Err(_) => break,
                    },
                }
            }
        });
        Self {
            addr,
            accepts,
            stop: Some(stop_tx),
            join: Some(join),
        }
    }

    fn accepts(&self) -> usize {
        self.accepts.lock().expect("accept log").len()
    }

    /// Stop listening (freeing `addr`) and return the time of every dial.
    async fn stop(mut self) -> Vec<Instant> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = timeout(STOP, join).await;
        }
        self.accepts.lock().expect("accept log").clone()
    }
}
async fn start_durable(addr: SocketAddr, path: &Path, config: BrainGrpcConfig) -> TestBrain {
    let listener = match bind_loopback(addr).await {
        Ok(listener) => listener,
        Err(error) => panic!("bind loopback listener on {addr}: {error}"),
    };
    start_durable_with_listener(addr, listener, path, config).await
}

/// Initial Brain start: allocate from a private sequential block disjoint from
/// the host's ephemeral range and hold the bound listener until the durable
/// server adopts it. Restarts reuse the same non-ephemeral address via
/// `start_durable`, so unrelated `bind("127.0.0.1:0")` callers cannot steal
/// the port between Brain restarts.
async fn start_initial_durable(path: &Path, config: BrainGrpcConfig) -> TestBrain {
    static NEXT_PORT: AtomicU32 = AtomicU32::new(0);
    let (base, end) = test_loopback_port_range();
    let span = u32::from(end - base) + 1;
    let mut bound = None;
    for _ in 0..span {
        let slot = NEXT_PORT.fetch_add(1, Ordering::Relaxed) % span;
        let addr = SocketAddr::from(([127, 0, 0, 1], base + slot as u16));
        if let Ok(listener) = bind_loopback(addr).await {
            bound = Some((addr, listener));
            break;
        }
    }
    let (addr, listener) = bound.unwrap_or_else(|| {
        panic!("no free loopback port in the private {base}..={end} reconnect range")
    });
    start_durable_with_listener(addr, listener, path, config).await
}

/// Keep reconnect test ports out of the host's ephemeral range; otherwise a
/// restarted Brain can lose its recorded port to an unrelated `:0` bind.
fn test_loopback_port_range() -> (u16, u16) {
    const PREFERRED_LOW: u16 = 20_000;
    const PREFERRED_HIGH: u16 = 31_999;
    let ephemeral: Option<(u16, u16)> = {
        #[cfg(target_os = "linux")]
        {
            std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
                .ok()
                .and_then(|text| {
                    let mut fields = text.split_whitespace();
                    let low = fields.next()?.parse::<u16>().ok()?;
                    let high = fields.next()?.parse::<u16>().ok()?;
                    (low <= high).then_some((low, high))
                })
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    };
    let Some((low, high)) = ephemeral else {
        return (PREFERRED_LOW, PREFERRED_HIGH);
    };
    if high < PREFERRED_LOW || low > PREFERRED_HIGH {
        return (PREFERRED_LOW, PREFERRED_HIGH);
    }
    if low > PREFERRED_LOW {
        return (PREFERRED_LOW, low - 1);
    }
    if high < PREFERRED_HIGH {
        return (high + 1, PREFERRED_HIGH);
    }
    if low > 10_000 {
        return (10_000, low - 1);
    }
    if high < 65_535 {
        return (high + 1, 65_535);
    }
    (PREFERRED_LOW, PREFERRED_HIGH)
}

async fn start_durable_with_listener(
    addr: SocketAddr,
    listener: TcpListener,
    path: &Path,
    config: BrainGrpcConfig,
) -> TestBrain {
    let server = BrainGrpcServer::open(config.with_state_path(path))
        .await
        .expect("open durable Brain");
    let handle = server.handle();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let join = tokio::spawn(async move {
        server
            .serve_listener(listener, async move {
                let _ = shutdown_rx.await;
            })
            .await
    });
    TestBrain {
        addr,
        handle: Some(handle),
        shutdown_tx: Some(shutdown_tx),
        join: Some(join),
    }
}

type ReconnectJoin = tokio::task::JoinHandle<Result<WorkerReconnectReport, WorkerReconnectError>>;

struct ReconnectWorker {
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<ReconnectJoin>,
}

impl ReconnectWorker {
    fn spawn(config: WorkerGrpcRunnerConfig) -> Self {
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            WorkerGrpcRunner::run_reconnecting(config, ExitStatusHandler, async move {
                // `shutdown_tx` is kept alive by the test for as long as the
                // loop is expected to run, so this resolves only on a local
                // shutdown signal.
                let _ = shutdown_rx.await;
            })
            .await
        });
        Self {
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    /// Signal local shutdown and return the clean report.
    async fn shutdown(mut self) -> WorkerReconnectReport {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let join = self.join.take().expect("worker join handle");
        let result = timeout(WAIT, join)
            .await
            .expect("worker reconnect loop did not exit after local shutdown");
        result
            .expect("worker reconnect task panicked")
            .expect("worker reconnect loop returned an error")
    }

    /// Await the loop ending on its own with an error. The shutdown sender is
    /// deliberately held (not dropped) until the join completes so the loop
    /// cannot mistake it for a local shutdown signal.
    async fn finish_with_error(mut self) -> WorkerReconnectError {
        let join = self.join.take().expect("worker join handle");
        let result = timeout(WAIT, join)
            .await
            .expect("worker reconnect loop did not stop on its own");
        let error = result
            .expect("worker reconnect task panicked")
            .expect_err("worker reconnect loop was expected to fail");
        drop(self.shutdown_tx.take());
        error
    }
}

// ---------------------------------------------------------------------------
// Brain-state and marker helpers
// ---------------------------------------------------------------------------

async fn wait_until_online(handle: &BrainGrpcHandle, worker_id: &str) {
    let deadline = Instant::now() + WAIT;
    loop {
        if handle.online_workers().await.iter().any(|w| w == worker_id) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "worker {worker_id:?} did not come online within {WAIT:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_until_offline(handle: &BrainGrpcHandle, worker_id: &str) {
    let deadline = Instant::now() + WAIT;
    loop {
        if !handle.online_workers().await.iter().any(|w| w == worker_id) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "worker {worker_id:?} did not go offline within {WAIT:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_attempt(
    handle: &BrainGrpcHandle,
    job_id: &str,
    what: &str,
    predicate: impl Fn(&AttemptRecord) -> bool,
) -> AttemptRecord {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(record) = handle.attempt(job_id).await {
            if predicate(&record) {
                return record;
            }
        }
        assert!(
            Instant::now() < deadline,
            "attempt {job_id:?} never reached {what}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_until_terminal(handle: &BrainGrpcHandle, job_id: &str) -> AttemptRecord {
    wait_for_attempt(handle, job_id, "a terminal outcome", |record| {
        record.is_terminal()
    })
    .await
}

async fn wait_until_running(handle: &BrainGrpcHandle, job_id: &str) -> AttemptRecord {
    wait_for_attempt(handle, job_id, "Running", |record| {
        record.state == AttemptState::Running
    })
    .await
}

async fn enqueue_job(
    handle: &BrainGrpcHandle,
    job_id: &str,
    arguments_json: String,
    timeout_ms: u64,
) -> AttemptRecord {
    handle
        .enqueue_job(JobSpec::new(
            job_id,
            WORKER_ID,
            "marker",
            arguments_json,
            timeout_ms,
        ))
        .await
        .expect("enqueue job")
}

fn completed(record: &AttemptRecord) -> bool {
    record.state == AttemptState::Terminal
        && matches!(record.terminal, Some(TerminalOutcome::Completed { .. }))
}

fn marker_lines(marker: &Path) -> Vec<String> {
    match std::fs::read_to_string(marker) {
        Ok(text) => text
            .lines()
            .map(|line| line.trim().to_owned())
            .filter(|line| !line.is_empty())
            .collect(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("read marker {}: {error}", marker.display()),
    }
}

async fn wait_for_marker_line(marker: &Path, expected: &str) {
    let deadline = Instant::now() + WAIT;
    loop {
        if marker_lines(marker).iter().any(|line| line == expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "marker {} never contained {expected:?}: {:?}",
            marker.display(),
            marker_lines(marker)
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

/// Append `token` to `marker.txt` in the marker's directory and exit. The cwd
/// keeps the command free of path quoting and works through cmd.exe /C and
/// /bin/sh -c.
fn marker_command(token: &str, marker: &Path) -> String {
    let cwd = marker.parent().expect("marker has a parent directory");
    let cwd_json = serde_json::to_string(&cwd.to_string_lossy()).expect("encode cwd");
    if cfg!(windows) {
        format!(r#"{{"argv":["cmd.exe","/D","/C","echo {token}>> marker.txt"],"cwd":{cwd_json}}}"#)
    } else {
        format!(
            r#"{{"argv":["/bin/sh","-c","printf '%s\\n' {token} >> marker.txt"],"cwd":{cwd_json}}}"#
        )
    }
}

/// Append `token` to `marker.txt`, then keep running for about `seconds`: a
/// second line only appears if the job is re-dispatched after reconnect.
fn slow_marker_command(token: &str, marker: &Path, seconds: u32) -> String {
    let cwd = marker.parent().expect("marker has a parent directory");
    let cwd_json = serde_json::to_string(&cwd.to_string_lossy()).expect("encode cwd");
    if cfg!(windows) {
        format!(
            r#"{{"argv":["cmd.exe","/D","/C","echo {token}>> marker.txt & ping -n {seconds} 127.0.0.1 > nul"],"cwd":{cwd_json}}}"#
        )
    } else {
        format!(
            r#"{{"argv":["/bin/sh","-c","echo {token} >> marker.txt; sleep {seconds}"],"cwd":{cwd_json}}}"#
        )
    }
}

// ---------------------------------------------------------------------------
// (a) restart while the reconnect loop stays alive: saved credential only
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn credential_observer_receives_issued_credential_and_failure_stops_reconnect() {
    let _permit = test_permit().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let first = start_initial_durable(&db, brain_config()).await;
    let observed = Arc::new(Mutex::new(None));
    let sink = Arc::clone(&observed);
    let config = worker_config(first.addr, "instance-observer").with_credential_observer(
        move |worker_id, credential| {
            *sink.lock().expect("observer lock") =
                Some((worker_id.to_owned(), credential.to_owned()));
            Ok(())
        },
    );
    let worker = ReconnectWorker::spawn(config);
    wait_until_online(first.handle(), WORKER_ID).await;
    let deadline = Instant::now() + WAIT;
    let captured = loop {
        if let Some(value) = observed.lock().expect("observer lock").clone() {
            break value;
        }
        assert!(Instant::now() < deadline, "observer was not called");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(captured.0, WORKER_ID);
    assert!(!captured.1.is_empty());
    assert_ne!(captured.1, PAIRING_CODE);
    let report = worker.shutdown().await;
    assert!(report.credential_issued);
    first.stop().await;

    let failed_dir = tempfile::tempdir().expect("tempdir");
    let failed_db = failed_dir.path().join("brain.sqlite3");
    let failed = start_initial_durable(&failed_db, brain_config()).await;
    let config = worker_config(failed.addr, "instance-observer-fail")
        .with_credential_observer(|_, _| Err("disk full".to_owned()));
    let worker = ReconnectWorker::spawn(config);
    let error = worker.finish_with_error().await;
    let text = error.to_string();
    assert!(
        text.contains("failed to persist issued Worker credential"),
        "unexpected error: {text}"
    );
    assert!(text.contains("disk full"));
    assert!(!text.contains(PAIRING_CODE));
    failed.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnects_with_saved_credential_after_brain_restart_on_same_address() {
    let _permit = test_permit().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let marker = dir.path().join("marker.txt");
    let first = start_initial_durable(&db, brain_config()).await;
    let addr = first.addr;
    let worker = ReconnectWorker::spawn(worker_config(addr, "instance-r6-a"));
    wait_until_online(first.handle(), WORKER_ID).await;

    enqueue_job(
        first.handle(),
        "job-before-restart",
        marker_command("before", &marker),
        30_000,
    )
    .await;
    let attempt = wait_until_terminal(first.handle(), "job-before-restart").await;
    assert!(
        completed(&attempt),
        "unexpected terminal: {:?}",
        attempt.terminal
    );
    assert_eq!(marker_lines(&marker), vec!["before"]);

    // Graceful Brain stop while the reconnect loop is attached. The Worker
    // stays alive and keeps retrying on the same fixed address.
    first.stop().await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        marker_lines(&marker),
        vec!["before"],
        "no job may run while the Brain is down"
    );

    // Restart on the same address and the same durable file. The pairing code
    // is deliberately still configured: the durable store remembers it was
    // consumed, so replaying it would be rejected with UNAUTHENTICATED. Only
    // the retained credential can reconnect.
    let second = start_durable(addr, &db, brain_config()).await;
    wait_until_online(second.handle(), WORKER_ID).await;
    assert_eq!(marker_lines(&marker), vec!["before"]);

    enqueue_job(
        second.handle(),
        "job-after-restart",
        marker_command("after", &marker),
        30_000,
    )
    .await;
    let attempt = wait_until_terminal(second.handle(), "job-after-restart").await;
    assert!(
        completed(&attempt),
        "unexpected terminal: {:?}",
        attempt.terminal
    );
    assert_eq!(marker_lines(&marker), vec!["before", "after"]);

    let started = Instant::now();
    let report = worker.shutdown().await;
    assert!(started.elapsed() < Duration::from_secs(3));

    assert_eq!(report.worker_id.as_deref(), Some(WORKER_ID));
    assert!(
        report.credential_issued,
        "pairing issued the retained credential"
    );
    assert_eq!(report.connected_cycles, 2, "report: {report:?}");
    assert_eq!(report.cycles.len(), 2);
    assert_eq!(report.credential_reuses, 1);
    assert!(report.last_credential_reused);
    assert!(report.shutdown_requested);
    assert_eq!(report.jobs_started, 2);
    assert_eq!(report.jobs_completed, 2);
    assert_eq!(report.jobs_failed, 0);
    // The loop dialled again while the Brain was down. On this OS a pending
    // TCP connect can survive until the restarted Brain accepts it, so the
    // number of failed connect attempts may be zero; `reconnect_attempts` and
    // `connected_cycles` still prove the reconnect happened.
    assert_eq!(
        report.connection_attempts,
        report.connected_cycles + report.failed_connect_attempts
    );
    assert_eq!(report.reconnect_attempts, report.connection_attempts - 1);
    assert!(report.reconnect_attempts >= 1);
    assert!(report.connection_attempts >= 2);
    assert!(!report.cleanup_unconfirmed);

    assert_eq!(report.cycles[0].cycle, 1);
    assert_eq!(report.cycles[0].worker_id, WORKER_ID);
    assert!(!report.cycles[0].credential_reused);
    assert_eq!(report.cycles[0].end, WorkerReconnectCycleEnd::Error);
    assert_eq!(report.cycles[0].jobs_started, 1);
    assert_eq!(report.cycles[0].jobs_completed, 1);

    assert_eq!(report.cycles[1].cycle, 2);
    assert!(report.cycles[1].credential_reused);
    assert_eq!(report.cycles[1].end, WorkerReconnectCycleEnd::Shutdown);
    assert_eq!(report.cycles[1].jobs_started, 1);
    assert_eq!(report.cycles[1].jobs_completed, 1);

    wait_until_offline(second.handle(), WORKER_ID).await;
    second.stop().await;
}

// ---------------------------------------------------------------------------
// (b) initial connection fails while no Brain is serving, then succeeds
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retries_initial_connect_while_brain_is_down_without_busy_loop() {
    let _permit = test_permit().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let marker = dir.path().join("marker.txt");
    let policy = WorkerReconnectPolicy::default()
        .with_initial_backoff(Duration::from_millis(25))
        .with_max_backoff(Duration::from_millis(100))
        .with_multiplier(2.0)
        .unlimited();
    // No Brain exists yet. A closed loopback port can take seconds to refuse a
    // connect on Windows, so the address is first held by a tiny non-Brain TCP
    // endpoint that accepts each dial and immediately closes it without
    // speaking HTTP/2 or gRPC. Every dial fails fast and is counted externally,
    // which makes the backoff cadence observable.
    let rejecting = RejectingListener::bind_ephemeral().await;
    let addr = rejecting.addr;
    let config = worker_config(addr, "instance-r6-b").with_reconnect(policy);
    let worker = ReconnectWorker::spawn(config);

    // Wait for the first real dial, then keep rejecting for another 350 ms so
    // the 25 -> 50 -> 100 ms backoff sequence is exercised.
    let first_dial_deadline = Instant::now() + WAIT;
    while rejecting.accepts() == 0 {
        assert!(
            Instant::now() < first_dial_deadline,
            "the reconnect loop never dialled the configured address"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(
        marker_lines(&marker),
        Vec::<String>::new(),
        "no job may run while no Brain is serving"
    );
    let dial_times = rejecting.stop().await;
    let dials = dial_times.len();
    // 25 + 50 + 100 + 100 ... ms cadence over ~350 ms gives a handful of dials;
    // a busy loop without backoff would produce hundreds or thousands.
    assert!(
        dials >= 3,
        "expected several backed-off dials while the Brain was down, got {dials}: {dial_times:?}"
    );
    assert!(
        dials <= 16,
        "busy loop suspected: {dials} dials while the Brain was down"
    );
    let span = dial_times
        .last()
        .expect("at least one dial")
        .duration_since(dial_times[0]);
    assert!(
        span >= Duration::from_millis(55),
        "backoff should spread {dials} dials apart, span was only {span:?}"
    );

    // Now start the real durable Brain on the very same address. The loop's
    // next (or pending) attempt connects; a job only dispatches after that.
    let brain = start_durable(addr, &db, brain_config()).await;
    wait_until_online(brain.handle(), WORKER_ID).await;
    assert_eq!(marker_lines(&marker), Vec::<String>::new());

    enqueue_job(
        brain.handle(),
        "job-after-initial-retry",
        marker_command("down-first", &marker),
        30_000,
    )
    .await;
    let attempt = wait_until_terminal(brain.handle(), "job-after-initial-retry").await;
    assert!(
        completed(&attempt),
        "unexpected terminal: {:?}",
        attempt.terminal
    );
    assert_eq!(marker_lines(&marker), vec!["down-first"]);

    let report = worker.shutdown().await;
    assert_eq!(report.worker_id.as_deref(), Some(WORKER_ID));
    assert!(report.credential_issued);
    assert_eq!(report.connected_cycles, 1, "report: {report:?}");
    assert_eq!(report.cycles.len(), 1);
    assert_eq!(report.credential_reuses, 0);
    assert!(!report.last_credential_reused);
    assert!(report.shutdown_requested);
    assert!(!report.cycles[0].credential_reused);
    assert_eq!(report.cycles[0].end, WorkerReconnectCycleEnd::Shutdown);
    assert_eq!(report.jobs_started, 1);
    assert_eq!(report.jobs_completed, 1);
    assert_eq!(report.jobs_failed, 0);

    // Every rejected dial was a counted connect failure and the final attempt
    // succeeded. The small upper bound rules out a tight retry loop.
    assert!(
        report.failed_connect_attempts >= 2,
        "expected initial connect retries while the Brain was down: {report:?}"
    );
    assert!(
        report.failed_connect_attempts <= 20,
        "busy loop suspected: {} failed attempts",
        report.failed_connect_attempts
    );
    assert_eq!(
        report.connection_attempts,
        report.failed_connect_attempts + 1
    );
    assert_eq!(
        report.reconnect_attempts, report.failed_connect_attempts,
        "every attempt after the very first one is a retry/reconnect attempt"
    );

    wait_until_offline(brain.handle(), WORKER_ID).await;
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// (c) Running attempt across a Brain restart: recovered Unknown, never replayed
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_during_running_attempt_recovers_unknown_without_redispatch() {
    let _permit = test_permit().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let marker = dir.path().join("marker.txt");
    let first = start_initial_durable(&db, brain_config()).await;
    let addr = first.addr;
    let worker = ReconnectWorker::spawn(worker_config(addr, "instance-r6-c"));
    wait_until_online(first.handle(), WORKER_ID).await;

    // A real long-running command that appends `slow-start` before sleeping.
    enqueue_job(
        first.handle(),
        "job-slow-r6",
        slow_marker_command("slow-start", &marker, 30),
        60_000,
    )
    .await;
    let running = wait_until_running(first.handle(), "job-slow-r6").await;
    assert!(
        running.start_sent,
        "JobStart was really sent before the restart"
    );
    wait_for_marker_line(&marker, "slow-start").await;
    assert_eq!(marker_lines(&marker), vec!["slow-start"]);

    // Graceful Brain stop/restart on the same address/path while the attempt
    // is Running. The Brain records Unknown{DisconnectedAfterStart} when the
    // session detaches; the Worker terminates and confirms the real process.
    first.stop().await;
    let second = start_durable(addr, &db, brain_config()).await;
    assert_eq!(
        second.handle().fence_epoch().await,
        running.fence_epoch + 1,
        "the restarted Brain must be a new fence epoch"
    );
    assert_eq!(
        second
            .handle()
            .worker_snapshot(WORKER_ID)
            .await
            .in_flight_job,
        None
    );
    wait_until_online(second.handle(), WORKER_ID).await;

    let recovered = second
        .handle()
        .attempt("job-slow-r6")
        .await
        .expect("slow attempt persisted");
    assert_eq!(recovered.state, AttemptState::Terminal);
    match recovered.terminal {
        Some(TerminalOutcome::Unknown { reason }) => {
            assert!(
                matches!(
                    reason,
                    UnknownReason::DisconnectedAfterStart | UnknownReason::BrainEpochSuperseded
                ),
                "unexpected Unknown reason: {reason:?}"
            );
        }
        ref other => panic!("recovered attempt must be Unknown, got {other:?}"),
    }
    assert_eq!(
        recovered.attempt_id, running.attempt_id,
        "the recovered attempt keeps its identity; no new attempt was created"
    );
    assert_eq!(recovered.attempt_no, running.attempt_no);
    assert_eq!(
        second.handle().worker_snapshot(WORKER_ID).await.queued_jobs,
        Vec::<String>::new(),
        "a recovered Unknown attempt must not be queued for replay"
    );

    // The reconnected Worker received no re-dispatch: the marker still has a
    // single `slow-start` line and the attempt is untouched.
    tokio::time::sleep(Duration::from_millis(450)).await;
    assert_eq!(
        marker_lines(&marker),
        vec!["slow-start"],
        "Unknown attempt must never be re-dispatched after auto-reconnect"
    );
    let still = second
        .handle()
        .attempt("job-slow-r6")
        .await
        .expect("slow attempt still stored");
    assert_eq!(still.attempt_id, running.attempt_id);
    assert_eq!(still.terminal, recovered.terminal);

    // A fresh job on the reconnected Worker executes exactly once.
    enqueue_job(
        second.handle(),
        "job-fresh-r6",
        marker_command("fresh", &marker),
        30_000,
    )
    .await;
    let fresh = wait_until_terminal(second.handle(), "job-fresh-r6").await;
    assert!(
        completed(&fresh),
        "unexpected terminal: {:?}",
        fresh.terminal
    );
    assert_eq!(fresh.attempt_no, 1);
    assert_eq!(marker_lines(&marker), vec!["slow-start", "fresh"]);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(marker_lines(&marker), vec!["slow-start", "fresh"]);

    let report = worker.shutdown().await;
    assert!(report.shutdown_requested);
    assert!(report.credential_issued);
    assert_eq!(report.connected_cycles, 2, "report: {report:?}");
    assert_eq!(report.cycles.len(), 2);
    assert_eq!(report.credential_reuses, 1);
    assert!(report.last_credential_reused);
    assert_eq!(report.jobs_started, 2, "slow job once + fresh job once");
    assert_eq!(report.jobs_completed, 1, "only the fresh job completed");
    assert_eq!(report.jobs_failed, 0);
    assert!(!report.cleanup_unconfirmed);
    assert_eq!(report.cycles[0].end, WorkerReconnectCycleEnd::Error);
    assert_eq!(report.cycles[0].jobs_started, 1);
    assert_eq!(report.cycles[0].jobs_completed, 0);
    assert!(!report.cycles[0].cleanup_unconfirmed);
    assert_eq!(report.cycles[1].end, WorkerReconnectCycleEnd::Shutdown);
    assert!(report.cycles[1].credential_reused);
    assert_eq!(report.cycles[1].jobs_started, 1);
    assert_eq!(report.cycles[1].jobs_completed, 1);

    wait_until_offline(second.handle(), WORKER_ID).await;
    second.stop().await;
}

// ---------------------------------------------------------------------------
// (d) local shutdown: during backoff, during connect, and while attached
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_shutdown_during_backoff_is_prompt_and_stops_retrying() {
    let _permit = test_permit().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let marker = dir.path().join("marker.txt");
    let first = start_initial_durable(&db, brain_config()).await;
    let addr = first.addr;
    let policy = WorkerReconnectPolicy::default()
        .with_initial_backoff(Duration::from_secs(10))
        .with_max_backoff(Duration::from_secs(10))
        .with_multiplier(1.0)
        .unlimited();
    let config = worker_config(addr, "instance-r6-backoff").with_reconnect(policy);
    let worker = ReconnectWorker::spawn(config);
    wait_until_online(first.handle(), WORKER_ID).await;

    // Dropping the Brain ends cycle 1 with a retryable server-shutdown error,
    // after which the loop sleeps a full 10 s before its next connect attempt.
    first.stop().await;
    tokio::time::sleep(Duration::from_millis(450)).await;

    let started = Instant::now();
    let report = worker.shutdown().await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "local shutdown must interrupt the 10 s backoff sleep promptly, took {elapsed:?}"
    );
    assert!(report.shutdown_requested);
    assert_eq!(report.connected_cycles, 1, "report: {report:?}");
    assert_eq!(report.cycles.len(), 1);
    assert_eq!(report.cycles[0].end, WorkerReconnectCycleEnd::Error);
    assert_eq!(
        report.connection_attempts, 1,
        "no reconnect attempt may begin once shutdown interrupts the backoff"
    );
    assert_eq!(report.failed_connect_attempts, 0);
    assert_eq!(report.reconnect_attempts, 0);
    assert_eq!(report.jobs_started, 0);

    // Restarting the Brain later must not resurrect the stopped Worker loop.
    let second = start_durable(addr, &db, brain_config()).await;
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        second.handle().online_workers().await.is_empty(),
        "a locally shut-down reconnect loop must not dial again"
    );
    enqueue_job(
        second.handle(),
        "job-after-local-shutdown",
        marker_command("never", &marker),
        30_000,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        marker_lines(&marker),
        Vec::<String>::new(),
        "queued job must not execute: the Worker loop already stopped"
    );
    let queued = second
        .handle()
        .attempt("job-after-local-shutdown")
        .await
        .expect("queued record");
    assert_eq!(queued.state, AttemptState::Queued);
    second.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_shutdown_while_connecting_is_prompt_and_does_not_retry() {
    let _permit = test_permit().await;
    // A raw loopback listener that accepts TCP connections but never speaks
    // HTTP/2: the Worker's connect/Attach handshake stays pending indefinitely.
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind raw loopback listener");
    let addr = listener.local_addr().expect("raw listener local_addr");
    let holding = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    let policy = WorkerReconnectPolicy::default()
        .with_initial_backoff(Duration::from_millis(50))
        .with_max_backoff(Duration::from_millis(50))
        .with_multiplier(1.0)
        .unlimited();
    let config = worker_config(addr, "instance-r6-connecting").with_reconnect(policy);
    let worker = ReconnectWorker::spawn(config);
    // Give the loop time to enter the pending connect handshake.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let started = Instant::now();
    let report = worker.shutdown().await;
    let elapsed = started.elapsed();
    holding.abort();
    assert!(
        elapsed < Duration::from_secs(2),
        "local shutdown must cancel an in-flight connect promptly, took {elapsed:?}"
    );
    assert!(report.shutdown_requested);
    assert_eq!(report.connected_cycles, 0, "report: {report:?}");
    assert!(report.cycles.is_empty());
    assert!(report.worker_id.is_none());
    assert!(!report.credential_issued);
    assert!(report.connection_attempts >= 1);
    assert_eq!(
        report.connection_attempts,
        report.failed_connect_attempts + 1,
        "the last attempt was still in flight when shutdown cancelled it"
    );
    assert_eq!(report.reconnect_attempts, report.connection_attempts - 1);
    assert_eq!(report.jobs_started, 0);
}

// ---------------------------------------------------------------------------
// Accept-then-drop Brain: attached-cycle failures are backed off and bounded
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accept_then_drop_brain_is_backed_off_and_bounded_by_max_attempts() {
    let _permit = test_permit().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let backoff = Duration::from_millis(750);
    let policy = WorkerReconnectPolicy::default()
        .with_initial_backoff(backoff)
        .with_max_backoff(backoff)
        .with_multiplier(1.0)
        .with_max_attempts(3)
        .with_reset_after(Duration::from_secs(30));
    let mut current = start_initial_durable(&db, brain_config()).await;
    let addr = current.addr;
    let config = worker_config(addr, "instance-r6-flap").with_reconnect(policy);
    let started = Instant::now();
    let mut worker = ReconnectWorker::spawn(config);

    // Each Brain accepts the Worker and is stopped immediately after the
    // Worker comes online: every attached cycle is short-lived and ends with a
    // retryable server-shutdown error.
    wait_until_online(current.handle(), WORKER_ID).await;
    // Let the Worker finish receiving RegisterAck and enter its run loop before
    // the Brain is stopped: an accept-then-drop, not a half-open handshake.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (result, next) = loop {
        current.stop().await;
        let next = start_durable(addr, &db, brain_config()).await;
        let handle = next.handle().clone();
        let join = worker.join.as_mut().expect("worker join handle");
        tokio::select! {
            _ = wait_until_online(&handle, WORKER_ID) => {
                tokio::time::sleep(Duration::from_millis(100)).await;
                current = next;
            }
            result = join => {
                break (result, next);
            }
        }
    };
    next.stop().await;
    let elapsed = started.elapsed();
    let error = result
        .expect("worker task panicked")
        .expect_err("max_attempts must stop the accept-then-drop loop");
    let (report, cause, exhausted) = error
        .into_report_and_error()
        .expect("a Stopped reconnect error carries its partial report");

    assert!(exhausted, "report: {report:?}");
    assert!(!report.shutdown_requested);
    let failed_cycles = report
        .cycles
        .iter()
        .filter(|cycle| cycle.end == WorkerReconnectCycleEnd::Error)
        .count() as u32;
    assert_eq!(
        report.failed_connect_attempts + failed_cycles,
        3,
        "retryable attached-cycle failures must count toward max_attempts: {report:?}"
    );
    assert!(
        failed_cycles >= 1,
        "at least one attached cycle must have failed: {report:?}"
    );
    assert!(report.connected_cycles >= 1);
    assert_eq!(report.connected_cycles as usize, report.cycles.len());
    assert_eq!(report.credential_reuses, report.connected_cycles - 1);
    assert_eq!(report.last_credential_reused, report.credential_reuses > 0);
    assert_eq!(
        report.connection_attempts,
        report.connected_cycles + report.failed_connect_attempts
    );
    assert_eq!(report.reconnect_attempts, report.connection_attempts - 1);
    assert_eq!(report.jobs_started, 0);
    assert_eq!(report.jobs_completed, 0);
    assert!(
        matches!(
            cause,
            WorkerGrpcError::BrainRejected { .. }
                | WorkerGrpcError::StreamClosed
                | WorkerGrpcError::Status(_)
        ),
        "unexpected cause: {cause:?}"
    );

    // Three consecutive failures are separated by two 750 ms sleeps: the
    // attached-cycle failures really were backed off (no tight loop), and the
    // bound stopped the loop quickly.
    assert!(
        elapsed >= Duration::from_millis(1_400),
        "expected two 750 ms backoff sleeps between three failures, elapsed {elapsed:?}"
    );
    assert!(elapsed < STOP, "bounded run took too long: {elapsed:?}");
}

// ---------------------------------------------------------------------------
// Permanent rejections and attempt exhaustion
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_credential_stops_with_permanent_error_without_retry() {
    let _permit = test_permit().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    // The Brain only knows the pairing code, never this credential.
    let brain = start_initial_durable(&db, brain_config()).await;
    let policy = WorkerReconnectPolicy::default()
        .with_initial_backoff(Duration::from_millis(20))
        .with_max_backoff(Duration::from_millis(40))
        .unlimited();
    let config = WorkerGrpcRunnerConfig::new(brain.url(), "instance-r6-bad-credential")
        .with_worker_id(WORKER_ID)
        .with_credential("not-a-valid-credential-r6")
        .with_reconnect(policy);
    let started = Instant::now();
    let error = ReconnectWorker::spawn(config).finish_with_error().await;
    let elapsed = started.elapsed();

    let (report, cause, exhausted) = error
        .into_report_and_error()
        .expect("a Stopped reconnect error carries its partial report");
    assert!(
        !exhausted,
        "the permanent rejection, not max_attempts, must stop the loop"
    );
    match cause {
        WorkerGrpcError::BrainRejected { code, .. } => {
            assert_eq!(code, "UNAUTHENTICATED");
        }
        other => panic!("expected BrainRejected UNAUTHENTICATED, got {other:?}"),
    }
    assert!(
        elapsed < Duration::from_secs(5),
        "invalid credential must not be retried; elapsed {elapsed:?}"
    );
    assert_eq!(report.connection_attempts, 1);
    assert_eq!(report.failed_connect_attempts, 1);
    assert_eq!(report.reconnect_attempts, 0);
    assert_eq!(report.connected_cycles, 0);
    assert!(report.cycles.is_empty());
    assert!(report.worker_id.is_none());
    assert!(!report.credential_issued);
    assert_eq!(report.credential_reuses, 0);
    assert!(!report.shutdown_requested);
    assert!(brain.handle().online_workers().await.is_empty());
    brain.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_attempts_exhausts_unreachable_brain_with_bounded_backoff() {
    let _permit = test_permit().await;
    // No Brain: a tiny TCP endpoint rejects each dial immediately (see
    // `RejectingListener`), so the attempt count and backoff are deterministic.
    let rejecting = RejectingListener::bind_ephemeral().await;
    let addr = rejecting.addr;
    let policy = WorkerReconnectPolicy::default()
        .with_initial_backoff(Duration::from_millis(30))
        .with_max_backoff(Duration::from_millis(80))
        .with_multiplier(2.0)
        .with_max_attempts(3);
    let config = worker_config(addr, "instance-r6-unreachable").with_reconnect(policy);
    let started = Instant::now();
    let error = ReconnectWorker::spawn(config).finish_with_error().await;
    let elapsed = started.elapsed();
    let dials = rejecting.stop().await.len();

    let (report, cause, exhausted) = error
        .into_report_and_error()
        .expect("a Stopped reconnect error carries its partial report");
    assert!(exhausted, "report: {report:?}");
    assert!(!report.shutdown_requested);
    // hyper may transparently redial once for a request on a closed connection,
    // so count Worker-level attempts from the report; the TCP dial count only
    // needs to stay in the same small range (no retry storm).
    assert!(
        (3..=8).contains(&dials),
        "unexpected dial count {dials}: {report:?}"
    );
    assert_eq!(report.connection_attempts, 3, "report: {report:?}");
    assert_eq!(report.failed_connect_attempts, 3);
    assert_eq!(report.reconnect_attempts, 2);
    assert_eq!(report.connected_cycles, 0);
    assert!(report.cycles.is_empty());
    assert_eq!(report.worker_id, None);
    assert!(!report.credential_issued);
    assert_eq!(report.credential_reuses, 0);
    assert!(
        matches!(
            cause,
            WorkerGrpcError::Transport(_) | WorkerGrpcError::Status(_)
        ),
        "expected a connection error, got {cause:?}"
    );
    // Sleeps: 30 ms after failure 1, 60 ms after failure 2; failure 3 hits
    // max_attempts and stops without another sleep or attempt.
    assert!(
        elapsed >= Duration::from_millis(70),
        "expected backoff sleeps before the third attempt; elapsed {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "three bounded attempts must finish quickly; elapsed {elapsed:?}"
    );
}

// ---------------------------------------------------------------------------
// Pre-provisioned credential: reuse without pairing, online shutdown drains
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pre_provisioned_credential_is_reused_across_restart_and_online_shutdown_drains() {
    let _permit = test_permit().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let marker = dir.path().join("marker.txt");
    let first = start_initial_durable(&db, pre_credential_brain_config()).await;
    let addr = first.addr;
    let config = WorkerGrpcRunnerConfig::new(first.url(), "instance-r6-pre")
        .with_worker_id(WORKER_ID)
        .with_credential(PRE_CREDENTIAL)
        .with_reconnect(fast_policy());
    let worker = ReconnectWorker::spawn(config);
    wait_until_online(first.handle(), WORKER_ID).await;

    enqueue_job(
        first.handle(),
        "job-pre-before",
        marker_command("pre-before", &marker),
        30_000,
    )
    .await;
    let attempt = wait_until_terminal(first.handle(), "job-pre-before").await;
    assert!(
        completed(&attempt),
        "unexpected terminal: {:?}",
        attempt.terminal
    );

    first.stop().await;
    tokio::time::sleep(Duration::from_millis(180)).await;
    let second = start_durable(addr, &db, pre_credential_brain_config()).await;
    wait_until_online(second.handle(), WORKER_ID).await;
    enqueue_job(
        second.handle(),
        "job-pre-after",
        marker_command("pre-after", &marker),
        30_000,
    )
    .await;
    let attempt = wait_until_terminal(second.handle(), "job-pre-after").await;
    assert!(
        completed(&attempt),
        "unexpected terminal: {:?}",
        attempt.terminal
    );
    assert_eq!(marker_lines(&marker), vec!["pre-before", "pre-after"]);

    let started = Instant::now();
    let report = worker.shutdown().await;
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_secs(3));
    assert!(report.shutdown_requested);
    assert!(
        !report.credential_issued,
        "pre-provisioned credential was not issued by pairing"
    );
    assert_eq!(report.worker_id.as_deref(), Some(WORKER_ID));
    assert_eq!(report.connected_cycles, 2, "report: {report:?}");
    assert_eq!(report.credential_reuses, 1);
    assert!(report.last_credential_reused);
    assert!(!report.cycles[0].credential_reused);
    assert!(report.cycles[1].credential_reused);
    assert_eq!(report.cycles[1].end, WorkerReconnectCycleEnd::Shutdown);
    assert!(!report.cleanup_unconfirmed);
    assert_eq!(report.jobs_started, 2);
    assert_eq!(report.jobs_completed, 2);
    assert_eq!(report.jobs_failed, 0);

    wait_until_offline(second.handle(), WORKER_ID).await;
    second.stop().await;
}
