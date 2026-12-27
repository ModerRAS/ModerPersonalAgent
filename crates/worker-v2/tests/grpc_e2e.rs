//! Real TCP-loopback end-to-end tests for the Worker V2 gRPC runtime.
//!
//! Every test binds a `127.0.0.1:0` listener, serves the real tonic `WorkerV2`
//! service and talks to it through the real generated client stub. Worker-side
//! tests spawn real harmless OS processes through `OsProcessSupervisor`.
//! All waits are bounded so a regression fails the test instead of hanging;
//! shutdown channels plus `Drop` guards keep child processes from leaking.

use std::net::SocketAddr;
use std::time::Duration;

use personal_agent_worker_v2::artifact_upload::ArtifactLimits;
use personal_agent_worker_v2::grpc::{
    BrainGrpcConfig, BrainGrpcHandle, BrainGrpcServer, ExitStatusHandler, JobResultHandler,
    WorkerGrpcError, WorkerGrpcRunner, WorkerGrpcRunnerConfig, WorkerRunExit, WorkerRunReport,
};
use personal_agent_worker_v2::heartbeat::HeartbeatConfig;
use personal_agent_worker_v2::job_result_resolution::{
    ArtifactUploadProvenance, JobResultResolutionError, ResolvedJobResult,
};
use personal_agent_worker_v2::pb;
use personal_agent_worker_v2::routing::{
    AttemptState, BrainState, JobResultPayload, JobSpec, TerminalOutcome,
};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;

const WAIT: Duration = Duration::from_secs(20);
const STOP: Duration = Duration::from_secs(10);
const CRED_RAW: &str = "raw-credential-0123456789abcdef";

fn fast_heartbeat(version: u64) -> HeartbeatConfig {
    HeartbeatConfig::new(version, 40, 400).expect("valid test heartbeat config")
}

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

struct TestBrain {
    addr: SocketAddr,
    handle: BrainGrpcHandle,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<Result<(), WorkerGrpcError>>>,
}

impl TestBrain {
    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let join = self.join.take().expect("brain join handle");
        match timeout(STOP, join).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => panic!("brain server failed: {error:?}"),
            Ok(Err(join_error)) => panic!("brain task panicked: {join_error:?}"),
            Err(_) => panic!("brain server did not shut down within {STOP:?}"),
        }
    }
}

impl Drop for TestBrain {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

async fn start_brain(config: BrainGrpcConfig, fence_epoch: u64) -> TestBrain {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let addr = listener.local_addr().expect("listener local_addr");
    let server =
        BrainGrpcServer::new(BrainState::new(fence_epoch), config).expect("valid BrainGrpcConfig");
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
        handle,
        shutdown_tx: Some(shutdown_tx),
        join: Some(join),
    }
}

struct TestWorker {
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<Result<WorkerRunReport, WorkerGrpcError>>>,
}

impl TestWorker {
    fn spawn<H: JobResultHandler + 'static>(runner: WorkerGrpcRunner, handler: H) -> Self {
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            runner
                .run(handler, async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        Self {
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    async fn stop(mut self) -> WorkerRunReport {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let join = self.join.take().expect("worker join handle");
        match timeout(STOP, join).await {
            Ok(Ok(Ok(report))) => report,
            Ok(Ok(Err(error))) => panic!("worker run failed: {error:?}"),
            Ok(Err(join_error)) => panic!("worker task panicked: {join_error:?}"),
            Err(_) => panic!("worker did not stop within {STOP:?}"),
        }
    }
}

impl Drop for TestWorker {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

async fn connect_worker(config: WorkerGrpcRunnerConfig) -> WorkerGrpcRunner {
    timeout(WAIT, WorkerGrpcRunner::connect(config))
        .await
        .expect("WorkerGrpcRunner::connect timed out")
        .expect("WorkerGrpcRunner::connect failed")
}

// ---------------------------------------------------------------------------
// Harmless real commands (argv/cwd JSON understood by OsProcessSupervisor)
// ---------------------------------------------------------------------------

fn echo_ok_args() -> &'static str {
    if cfg!(windows) {
        r#"{"argv":["cmd.exe","/D","/C","echo hello-grpc"]}"#
    } else {
        r#"{"argv":["/bin/sh","-c","echo hello-grpc"]}"#
    }
}

fn exit_code_args(code: i32) -> String {
    if cfg!(windows) {
        format!(r#"{{"argv":["cmd.exe","/D","/C","exit {code}"]}}"#)
    } else {
        format!(r#"{{"argv":["/bin/sh","-c","exit {code}"]}}"#)
    }
}

fn missing_program_args() -> &'static str {
    if cfg!(windows) {
        r#"{"argv":["C:\\__pa_worker_v2_missing__\\no-such-program.exe"]}"#
    } else {
        r#"{"argv":["/definitely/not/a/real/pa-worker-v2-program"]}"#
    }
}

/// A command that runs for about a minute and only then writes `marker_name` in
/// the test temp directory. If cancellation really kills the process tree the
/// marker never appears.
fn long_running_args(marker_name: &str) -> String {
    let cwd = std::env::temp_dir();
    let cwd_json = serde_json::to_string(&cwd.to_string_lossy()).expect("encode cwd");
    if cfg!(windows) {
        format!(
            r#"{{"argv":["cmd.exe","/D","/C","ping -n 60 127.0.0.1 > nul & echo done> {marker_name}"],"cwd":{cwd_json}}}"#
        )
    } else {
        format!(
            r#"{{"argv":["/bin/sh","-c","sleep 60; echo done > {marker_name}"],"cwd":{cwd_json}}}"#
        )
    }
}

fn unique_marker_name(tag: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("pa-worker-v2-{tag}-{}-{nanos}.txt", std::process::id())
}

// ---------------------------------------------------------------------------
// Raw generated-client helpers (for protocol-level and negative tests)
// ---------------------------------------------------------------------------

use pb::brain_message::Body as BrainBody;
use pb::worker_message::Body as WorkerBody;

fn worker_msg(body: WorkerBody) -> pb::WorkerMessage {
    pb::WorkerMessage { body: Some(body) }
}

fn hello_with(worker_id: &str, instance_id: &str, auth: pb::hello::Auth) -> pb::WorkerMessage {
    worker_msg(WorkerBody::Hello(pb::Hello {
        protocol_version: 2,
        auth: Some(auth),
        worker_id: worker_id.to_owned(),
        instance_id: instance_id.to_owned(),
        name: "raw-test".to_owned(),
        platform: "test".to_owned(),
        version: "0.1-test".to_owned(),
        capabilities: vec!["raw".to_owned()],
    }))
}

fn raw_heartbeat(worker_id: &str, instance_id: &str) -> pb::WorkerMessage {
    worker_msg(WorkerBody::Heartbeat(pb::Heartbeat {
        worker_id: worker_id.to_owned(),
        instance_id: instance_id.to_owned(),
        sent_at_ms: 1_000,
        config_version: 0,
    }))
}

async fn raw_client(addr: SocketAddr) -> pb::worker_v2_client::WorkerV2Client<Channel> {
    timeout(
        WAIT,
        pb::worker_v2_client::WorkerV2Client::connect(format!("http://{addr}")),
    )
    .await
    .expect("raw client connect timed out")
    .expect("raw client connect failed")
}

async fn raw_attach(
    addr: SocketAddr,
) -> (
    mpsc::Sender<pb::WorkerMessage>,
    tonic::Streaming<pb::BrainMessage>,
) {
    let mut client = raw_client(addr).await;
    let (tx, rx) = mpsc::channel::<pb::WorkerMessage>(32);
    let response = timeout(WAIT, client.attach(ReceiverStream::new(rx)))
        .await
        .expect("raw attach timed out")
        .expect("raw attach failed");
    (tx, response.into_inner())
}

async fn next_body(stream: &mut tonic::Streaming<pb::BrainMessage>) -> BrainBody {
    match timeout(WAIT, stream.message()).await {
        Ok(Ok(Some(message))) => message.body.expect("BrainMessage without body"),
        Ok(Ok(None)) => panic!("Brain stream ended unexpectedly"),
        Ok(Err(status)) => panic!("Brain stream status error: {status}"),
        Err(_) => panic!("timed out waiting for a BrainMessage"),
    }
}

async fn expect_stream_closed(stream: &mut tonic::Streaming<pb::BrainMessage>) {
    let closed = timeout(WAIT, async {
        loop {
            match stream.message().await {
                Ok(None) => break,
                Ok(Some(_)) => continue,
                Err(status) => panic!("expected a clean stream end, got status {status}"),
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "Brain did not close the stream after a fatal rejection"
    );
}

/// Drive a raw `JobDispatch` through `JobAccepted -> JobStart -> JobStarted` and
/// return the `JobStart` frame.
async fn accept_and_start_raw(
    tx: &mpsc::Sender<pb::WorkerMessage>,
    stream: &mut tonic::Streaming<pb::BrainMessage>,
    worker_id: &str,
    dispatch: &pb::JobDispatch,
) -> pb::JobStart {
    tx.send(worker_msg(WorkerBody::JobAccepted(pb::JobAccepted {
        job_id: dispatch.job_id.clone(),
        attempt_id: dispatch.attempt_id.clone(),
        attempt_no: dispatch.attempt_no,
        fence_epoch: dispatch.fence_epoch,
        worker_id: worker_id.to_owned(),
    })))
    .await
    .expect("send JobAccepted");
    let start = match next_body(stream).await {
        BrainBody::JobStart(start) => start,
        _ => panic!("expected JobStart after JobAccepted"),
    };
    assert_eq!(start.job_id, dispatch.job_id);
    assert_eq!(start.attempt_id, dispatch.attempt_id);
    tx.send(worker_msg(WorkerBody::JobStarted(pb::JobStarted {
        job_id: start.job_id.clone(),
        attempt_id: start.attempt_id.clone(),
        attempt_no: start.attempt_no,
        fence_epoch: start.fence_epoch,
        worker_id: worker_id.to_owned(),
        start_token: start.start_token,
        started_at_ms: 1_000,
    })))
    .await
    .expect("send JobStarted");
    start
}

// ---------------------------------------------------------------------------
// 1. Pairing register -> real process -> Completed result
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pairing_register_dispatch_executes_real_process_and_reports_result() {
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_pairing_code("pair-code-1", "worker-alpha")
            .with_heartbeat_config(fast_heartbeat(1)),
        7,
    )
    .await;
    let runner = connect_worker(
        WorkerGrpcRunnerConfig::new(brain.url(), "instance-alpha-1")
            .with_pairing_code("pair-code-1")
            .with_identity("alpha", std::env::consts::OS, "0.1-test")
            .with_capabilities(["echo"]),
    )
    .await;
    assert_eq!(runner.worker_id(), "worker-alpha");
    assert!(runner.credential_was_issued());
    let credential = runner
        .credential()
        .expect("pairing issues a credential")
        .to_owned();
    assert_eq!(credential.len(), 64, "hex SHA-256 credential");
    assert_eq!(runner.heartbeat_config(), fast_heartbeat(1));
    let worker = TestWorker::spawn(runner, ExitStatusHandler);
    assert!(brain.handle.wait_until_online("worker-alpha", WAIT).await);
    let record = brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-echo-1",
            "worker-alpha",
            "echo",
            echo_ok_args(),
            10_000,
        ))
        .await
        .expect("enqueue");
    assert_eq!(record.target_worker_id, "worker-alpha");
    let terminal = brain
        .handle
        .wait_for_terminal("job-echo-1", WAIT)
        .await
        .expect("terminal result");
    assert_eq!(terminal.state, AttemptState::Terminal);
    assert_eq!(terminal.target_worker_id, "worker-alpha");
    let terminal_id = match &terminal.terminal {
        Some(TerminalOutcome::Completed { terminal_id }) => {
            assert!(!terminal_id.is_empty());
            terminal_id.clone()
        }
        other => panic!("expected Completed, got {other:?}"),
    };
    // The real Worker's ExitStatusHandler result is readable from the handle
    // and carries provenance matching the terminal attempt.
    let retained = brain
        .handle
        .job_result("job-echo-1")
        .await
        .expect("completed real Worker job must retain its result");
    assert_eq!(retained.job_id, "job-echo-1");
    assert_eq!(retained.attempt_id, terminal.attempt_id);
    assert_eq!(retained.attempt_no, terminal.attempt_no);
    assert_eq!(retained.fence_epoch, terminal.fence_epoch);
    assert_eq!(retained.target_worker_id, "worker-alpha");
    assert_eq!(Some(retained.start_token), terminal.start_token);
    assert_eq!(retained.terminal_id, terminal_id);
    assert_eq!(
        retained.payload,
        JobResultPayload::InlineJson {
            inline_json: "{\"exit_code\":0,\"success\":true}".to_owned()
        }
    );
    assert!(brain
        .handle
        .job_result("job-that-does-not-exist")
        .await
        .is_none());
    let report = worker.stop().await;
    assert_eq!(report.exit, WorkerRunExit::Shutdown);
    assert_eq!(report.worker_id, "worker-alpha");
    assert!(report.credential_issued);
    assert_eq!(report.credential.as_deref(), Some(credential.as_str()));
    assert_eq!(report.jobs_started, 1);
    assert_eq!(report.jobs_completed, 1);
    assert_eq!(report.jobs_failed, 0);
    assert_eq!(report.cancellations_confirmed, 0);
    assert!(report.config_acks_sent >= 1);
    assert!(
        report.drained_cleanly,
        "worker half-close should drain cleanly"
    );
    assert!(!report.cleanup_unconfirmed);
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 2. Credential reconnect -> real non-zero exit becomes JobFailed
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn credential_reconnect_reports_nonzero_exit_as_job_failed() {
    let credential = "beta-long-lived-credential-0123456789";
    let brain = start_brain(
        BrainGrpcConfig::new().with_worker_credential("worker-beta", credential),
        11,
    )
    .await;
    let runner = connect_worker(
        WorkerGrpcRunnerConfig::new(brain.url(), "instance-beta-1")
            .with_worker_id("worker-beta")
            .with_credential(credential),
    )
    .await;
    assert_eq!(runner.worker_id(), "worker-beta");
    assert!(!runner.credential_was_issued());
    assert_eq!(runner.credential(), Some(credential));
    let worker = TestWorker::spawn(runner, ExitStatusHandler);
    assert!(brain.handle.wait_until_online("worker-beta", WAIT).await);
    brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-fail-1",
            "worker-beta",
            "exit3",
            exit_code_args(3),
            10_000,
        ))
        .await
        .expect("enqueue");
    let terminal = brain
        .handle
        .wait_for_terminal("job-fail-1", WAIT)
        .await
        .expect("terminal failure");
    match terminal.terminal {
        Some(TerminalOutcome::Failed {
            code,
            message,
            retryable,
        }) => {
            assert_eq!(code, "PROCESS_EXIT_NONZERO");
            assert!(
                message.contains('3'),
                "failure message should carry the real exit code, got {message:?}"
            );
            assert!(!retryable);
        }
        other => panic!("expected Failed, got {other:?}"),
    }
    // The same connection stays usable for the next job.
    brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-ok-after-fail",
            "worker-beta",
            "echo",
            echo_ok_args(),
            10_000,
        ))
        .await
        .expect("enqueue follow-up");
    let terminal = brain
        .handle
        .wait_for_terminal("job-ok-after-fail", WAIT)
        .await
        .expect("follow-up terminal");
    assert!(matches!(
        terminal.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    let report = worker.stop().await;
    assert_eq!(report.jobs_started, 2);
    assert_eq!(report.jobs_completed, 1);
    assert_eq!(report.jobs_failed, 1);
    assert!(!report.credential_issued);
    assert!(!report.cleanup_unconfirmed);
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 3. Cancel a real long-running process; Cancelled only after confirmed exit
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_running_process_is_cancelled_only_after_confirmed_exit() {
    let brain = start_brain(
        BrainGrpcConfig::new().with_worker_credential("worker-gamma", "gamma-credential"),
        21,
    )
    .await;
    let runner = connect_worker(
        WorkerGrpcRunnerConfig::new(brain.url(), "instance-gamma-1")
            .with_worker_id("worker-gamma")
            .with_credential("gamma-credential")
            .with_cancel_confirm_timeout_ms(3_000),
    )
    .await;
    let worker = TestWorker::spawn(runner, ExitStatusHandler);
    assert!(brain.handle.wait_until_online("worker-gamma", WAIT).await);
    let marker_name = unique_marker_name("cancel");
    let marker_path = std::env::temp_dir().join(&marker_name);
    let _ = std::fs::remove_file(&marker_path);
    brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-cancel-1",
            "worker-gamma",
            "long-running",
            long_running_args(&marker_name),
            120_000,
        ))
        .await
        .expect("enqueue long-running job");
    let running = brain
        .handle
        .wait_for_state("job-cancel-1", AttemptState::Running, WAIT)
        .await
        .expect("job should reach Running");
    assert!(running.terminal.is_none());
    assert!(!running.cancel_requested);
    // Give the child a moment to start its long wait before cancelling.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        brain
            .handle
            .cancel_job("job-cancel-1", "test cancel")
            .await
            .expect("request cancel"),
        "JobCancel should be queued for the connected worker"
    );
    let after_request = brain.handle.attempt("job-cancel-1").await.expect("attempt");
    assert!(
        after_request.cancel_requested,
        "request_cancel marks the attempt; the terminal waits for the Worker"
    );
    let terminal = brain
        .handle
        .wait_for_terminal("job-cancel-1", WAIT)
        .await
        .expect("cancellation terminal");
    assert_eq!(terminal.terminal, Some(TerminalOutcome::Cancelled));
    assert_eq!(terminal.state, AttemptState::Terminal);
    // The command would have written this marker only after ~60 s. It must never
    // appear: the real process tree was terminated before it could finish.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !marker_path.exists(),
        "cancelled process ran to completion and wrote {}",
        marker_path.display()
    );
    let still = brain.handle.attempt("job-cancel-1").await.expect("attempt");
    assert_eq!(still.terminal, Some(TerminalOutcome::Cancelled));
    match brain.handle.cancel_job("job-cancel-1", "again").await {
        Err(WorkerGrpcError::Routing(_)) => {}
        other => panic!("expected routing rejection for a second cancel, got {other:?}"),
    }
    let report = worker.stop().await;
    assert_eq!(report.jobs_started, 1);
    assert_eq!(report.cancellations_confirmed, 1);
    assert_eq!(report.jobs_completed, 0);
    assert_eq!(report.jobs_failed, 0);
    assert!(!report.cleanup_unconfirmed);
    brain.stop().await;
    let _ = std::fs::remove_file(&marker_path);
}

// ---------------------------------------------------------------------------
// 4. Pairing credential reconnect, single-use pairing code, FIFO drain
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issued_credential_reconnects_and_queued_jobs_drain() {
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_pairing_code("pair-code-reconnect", "")
            .with_heartbeat_config(fast_heartbeat(1)),
        31,
    )
    .await;
    let first = connect_worker(
        WorkerGrpcRunnerConfig::new(brain.url(), "instance-delta-1")
            .with_pairing_code("pair-code-reconnect"),
    )
    .await;
    let worker_id = first.worker_id().to_owned();
    assert!(
        worker_id.starts_with("worker-"),
        "auto-assigned durable id, got {worker_id:?}"
    );
    let credential = first.credential().expect("issued credential").to_owned();
    assert!(first.credential_was_issued());
    let worker1 = TestWorker::spawn(first, ExitStatusHandler);
    assert!(brain.handle.wait_until_online(&worker_id, WAIT).await);
    brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-first-connection",
            &worker_id,
            "echo",
            echo_ok_args(),
            10_000,
        ))
        .await
        .expect("enqueue first");
    let terminal = brain
        .handle
        .wait_for_terminal("job-first-connection", WAIT)
        .await
        .expect("first terminal");
    assert!(matches!(
        terminal.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    // Let the fast test heartbeat interval elapse at least once before stopping.
    timeout(WAIT, async {
        loop {
            if let Some(presence) = brain.handle.worker_presence(&worker_id).await {
                if presence.heartbeats_received >= 1 {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the first connection should send at least one heartbeat");
    let first_report = worker1.stop().await;
    assert_eq!(first_report.exit, WorkerRunExit::Shutdown);
    assert!(first_report.drained_cleanly);
    assert!(first_report.heartbeats_sent >= 1);
    // The Brain must detach the worker once the stream half-closes.
    timeout(WAIT, async {
        loop {
            if brain.handle.online_workers().await.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("worker session should be removed after clean shutdown");
    // The pairing code is single-use: consuming it again fails authentication.
    let error = timeout(
        WAIT,
        WorkerGrpcRunner::connect(
            WorkerGrpcRunnerConfig::new(brain.url(), "instance-delta-2")
                .with_pairing_code("pair-code-reconnect"),
        ),
    )
    .await
    .expect("bounded reconnect attempt")
    .expect_err("used pairing code must be rejected");
    match error {
        WorkerGrpcError::BrainRejected { code, .. } => assert_eq!(code, "UNAUTHENTICATED"),
        other => panic!("expected BrainRejected UNAUTHENTICATED, got {other:?}"),
    }
    // Reconnect with the issued long-lived credential.
    let second = connect_worker(
        WorkerGrpcRunnerConfig::new(brain.url(), "instance-delta-2")
            .with_worker_id(&worker_id)
            .with_credential(&credential),
    )
    .await;
    assert_eq!(second.worker_id(), worker_id);
    assert!(!second.credential_was_issued());
    assert_eq!(second.credential(), Some(credential.as_str()));
    let worker2 = TestWorker::spawn(second, ExitStatusHandler);
    assert!(brain.handle.wait_until_online(&worker_id, WAIT).await);
    brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-fifo-1",
            &worker_id,
            "echo",
            echo_ok_args(),
            10_000,
        ))
        .await
        .expect("enqueue fifo 1");
    brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-fifo-2",
            &worker_id,
            "echo",
            echo_ok_args(),
            10_000,
        ))
        .await
        .expect("enqueue fifo 2");
    let t1 = brain
        .handle
        .wait_for_terminal("job-fifo-1", WAIT)
        .await
        .expect("fifo 1 terminal");
    let t2 = brain
        .handle
        .wait_for_terminal("job-fifo-2", WAIT)
        .await
        .expect("fifo 2 terminal");
    assert!(matches!(
        t1.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    assert!(matches!(
        t2.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    let snapshot = brain.handle.worker_snapshot(&worker_id).await;
    assert_eq!(snapshot.in_flight_job, None);
    assert!(snapshot.queued_jobs.is_empty());
    let second_report = worker2.stop().await;
    assert_eq!(second_report.jobs_started, 2);
    assert_eq!(second_report.jobs_completed, 2);
    assert_eq!(second_report.jobs_failed, 0);
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 5. Unauthenticated / malformed / unknown-worker frames are rejected
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unauthenticated_malformed_and_unknown_worker_frames_are_rejected_without_crashing() {
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_worker_credential("worker-raw", CRED_RAW)
            .with_worker_credential("worker-other", "other-credential-0123456789"),
        41,
    )
    .await;
    // (a) Bad credential: Error(UNAUTHENTICATED), then the stream closes.
    let (tx, mut stream) = raw_attach(brain.addr).await;
    tx.send(hello_with(
        "worker-raw",
        "raw-instance-1",
        pb::hello::Auth::Credential("not-the-credential".to_owned()),
    ))
    .await
    .expect("send bad Hello");
    match next_body(&mut stream).await {
        BrainBody::Error(error) => assert_eq!(error.code, "UNAUTHENTICATED"),
        _ => panic!("expected Error UNAUTHENTICATED"),
    }
    expect_stream_closed(&mut stream).await;
    drop(tx);
    // (b) A non-Hello frame before registration is rejected and closes.
    let (tx, mut stream) = raw_attach(brain.addr).await;
    tx.send(raw_heartbeat("worker-raw", "raw-instance-1"))
        .await
        .expect("send heartbeat before Hello");
    match next_body(&mut stream).await {
        BrainBody::Error(error) => assert_eq!(error.code, "NOT_REGISTERED"),
        _ => panic!("expected Error NOT_REGISTERED"),
    }
    expect_stream_closed(&mut stream).await;
    drop(tx);
    // (c) A malformed empty envelope is rejected with EMPTY_FRAME, no panic.
    let (tx, mut stream) = raw_attach(brain.addr).await;
    tx.send(pb::WorkerMessage { body: None })
        .await
        .expect("send empty frame");
    match next_body(&mut stream).await {
        BrainBody::Error(error) => assert_eq!(error.code, "EMPTY_FRAME"),
        _ => panic!("expected Error EMPTY_FRAME"),
    }
    // An empty frame before registration is rejected but not fatal by itself:
    // the stream still waits for a valid Hello. A bad credential then closes it.
    tx.send(hello_with(
        "worker-raw",
        "raw-instance-bad-auth",
        pb::hello::Auth::Credential("still-wrong".to_owned()),
    ))
    .await
    .expect("send bad Hello after empty frame");
    match next_body(&mut stream).await {
        BrainBody::Error(error) => assert_eq!(error.code, "UNAUTHENTICATED"),
        _ => panic!("expected Error UNAUTHENTICATED"),
    }
    expect_stream_closed(&mut stream).await;
    drop(tx);
    // (d) Incompatible protocol version is rejected at Hello.
    let (tx, mut stream) = raw_attach(brain.addr).await;
    tx.send(worker_msg(WorkerBody::Hello(pb::Hello {
        protocol_version: 99,
        auth: Some(pb::hello::Auth::Credential(CRED_RAW.to_owned())),
        worker_id: "worker-raw".to_owned(),
        instance_id: "raw-instance-bad-version".to_owned(),
        name: String::new(),
        platform: String::new(),
        version: String::new(),
        capabilities: Vec::new(),
    })))
    .await
    .expect("send incompatible Hello");
    match next_body(&mut stream).await {
        BrainBody::Error(error) => assert_eq!(error.code, "INCOMPATIBLE_PROTOCOL"),
        _ => panic!("expected Error INCOMPATIBLE_PROTOCOL"),
    }
    expect_stream_closed(&mut stream).await;
    drop(tx);
    // (e) Valid registration, then frames for unknown workers/jobs are rejected
    //     with Error frames while the stream remains usable.
    let (tx, mut stream) = raw_attach(brain.addr).await;
    tx.send(hello_with(
        "worker-raw",
        "raw-instance-2",
        pb::hello::Auth::Credential(CRED_RAW.to_owned()),
    ))
    .await
    .expect("send good Hello");
    match next_body(&mut stream).await {
        BrainBody::RegisterAck(ack) => {
            assert_eq!(ack.worker_id, "worker-raw");
            assert!(ack.credential.is_none());
            assert_eq!(ack.protocol_version, 2);
            assert_eq!(ack.fence_epoch, 41);
        }
        _ => panic!("expected RegisterAck"),
    }
    tx.send(worker_msg(WorkerBody::JobAccepted(pb::JobAccepted {
        job_id: "ghost-job".to_owned(),
        attempt_id: "ghost-attempt".to_owned(),
        attempt_no: 1,
        fence_epoch: 41,
        worker_id: "worker-unknown".to_owned(),
    })))
    .await
    .expect("send JobAccepted for unknown worker");
    match next_body(&mut stream).await {
        BrainBody::Error(error) => assert_eq!(error.code, "WORKER_MISMATCH"),
        _ => panic!("expected Error WORKER_MISMATCH"),
    }
    tx.send(worker_msg(WorkerBody::JobAccepted(pb::JobAccepted {
        job_id: "no-such-job".to_owned(),
        attempt_id: "no-such-attempt".to_owned(),
        attempt_no: 1,
        fence_epoch: 41,
        worker_id: "worker-raw".to_owned(),
    })))
    .await
    .expect("send JobAccepted for unknown job");
    match next_body(&mut stream).await {
        BrainBody::Error(error) => assert_eq!(error.code, "ROUTING_REJECTED"),
        _ => panic!("expected Error ROUTING_REJECTED"),
    }
    // Still alive: a heartbeat for the registered identity gets an ACK.
    tx.send(raw_heartbeat("worker-raw", "raw-instance-2"))
        .await
        .expect("send heartbeat after rejections");
    match next_body(&mut stream).await {
        BrainBody::HeartbeatAck(ack) => {
            assert_eq!(ack.fence_epoch, 41);
            assert_eq!(ack.config_version, 0);
            assert_eq!(ack.heartbeat_interval_ms, 15_000);
        }
        _ => panic!("expected HeartbeatAck on the still-open stream"),
    }
    // The server still accepts a real Worker runner and completes real work.
    let runner = connect_worker(
        WorkerGrpcRunnerConfig::new(brain.url(), "instance-other-1")
            .with_worker_id("worker-other")
            .with_credential("other-credential-0123456789"),
    )
    .await;
    let worker = TestWorker::spawn(runner, ExitStatusHandler);
    assert!(brain.handle.wait_until_online("worker-other", WAIT).await);
    brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-after-rejections",
            "worker-other",
            "echo",
            echo_ok_args(),
            10_000,
        ))
        .await
        .expect("enqueue after rejections");
    let terminal = brain
        .handle
        .wait_for_terminal("job-after-rejections", WAIT)
        .await
        .expect("terminal after rejections");
    assert!(matches!(
        terminal.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    let report = worker.stop().await;
    assert_eq!(report.jobs_completed, 1);
    drop(tx);
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 6. Heartbeat config is advertised, ACKed and applied
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn heartbeat_config_is_advertised_acked_and_heartbeats_keep_arriving() {
    let advertised = HeartbeatConfig::new(5, 30, 300).expect("valid heartbeat config");
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_worker_credential("worker-hb", "hb-credential-0123456789")
            .with_heartbeat_config(advertised),
        51,
    )
    .await;
    let runner = connect_worker(
        WorkerGrpcRunnerConfig::new(brain.url(), "instance-hb-1")
            .with_worker_id("worker-hb")
            .with_credential("hb-credential-0123456789"),
    )
    .await;
    assert_eq!(
        runner.heartbeat_config(),
        advertised,
        "the config advertised in RegisterAck must be applied by HeartbeatAgent"
    );
    let worker = TestWorker::spawn(runner, ExitStatusHandler);
    assert!(brain.handle.wait_until_online("worker-hb", WAIT).await);
    timeout(WAIT, async {
        loop {
            if let Some(presence) = brain.handle.worker_presence("worker-hb").await {
                if presence.heartbeat_config == advertised
                    && presence.pending_heartbeat_config.is_none()
                    && presence.config_acks_received >= 1
                    && presence.heartbeats_received >= 2
                {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Brain should see the config ACK and periodic heartbeats");
    let presence = brain
        .handle
        .worker_presence("worker-hb")
        .await
        .expect("worker-hb presence");
    assert_eq!(presence.worker_id, "worker-hb");
    assert_eq!(presence.instance_id, "instance-hb-1");
    assert_eq!(presence.heartbeat_config, advertised);
    assert_eq!(presence.pending_heartbeat_config, None);
    assert!(presence.last_seen_ms >= presence.registered_at_ms);
    assert!(presence.heartbeats_received >= 2);
    let report = worker.stop().await;
    assert!(report.config_acks_sent >= 1);
    assert!(
        report.heartbeats_sent >= 2,
        "expected periodic heartbeats, got {}",
        report.heartbeats_sent
    );
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 7. Artifact frames: bounded, verified, ack'd, and usable by JobResult
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn artifact_frames_are_acknowledged_verified_and_can_back_a_job_result() {
    let limits = ArtifactLimits {
        max_artifact_bytes: 1024,
        max_chunk_bytes: 64,
        max_inflight_uploads: 2,
    };
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_worker_credential("worker-art", "art-credential-0123456789")
            .with_artifact_limits(limits),
        91,
    )
    .await;
    let (tx, mut stream) = raw_attach(brain.addr).await;
    tx.send(hello_with(
        "worker-art",
        "art-instance-1",
        pb::hello::Auth::Credential("art-credential-0123456789".to_owned()),
    ))
    .await
    .expect("send Hello");
    match next_body(&mut stream).await {
        BrainBody::RegisterAck(ack) => {
            assert_eq!(ack.worker_id, "worker-art");
            assert!(ack.credential.is_none());
        }
        _ => panic!("expected RegisterAck"),
    }
    // ---- first job: upload while Running, then complete with an ArtifactRef --
    brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-art-1",
            "worker-art",
            "artifact",
            "{}",
            10_000,
        ))
        .await
        .expect("enqueue job-art-1");
    let dispatch = match next_body(&mut stream).await {
        BrainBody::JobDispatch(dispatch) => dispatch,
        _ => panic!("expected JobDispatch"),
    };
    assert_eq!(dispatch.job_id, "job-art-1");
    let start = accept_and_start_raw(&tx, &mut stream, "worker-art", &dispatch).await;
    brain
        .handle
        .wait_for_state("job-art-1", AttemptState::Running, WAIT)
        .await
        .expect("job-art-1 should be Running");
    assert_eq!(
        brain.handle.resolved_job_result("unknown-job").await,
        Err(JobResultResolutionError::UnknownJob {
            job_id: "unknown-job".to_owned(),
        })
    );
    assert_eq!(
        brain.handle.resolved_job_result("job-art-1").await,
        Err(JobResultResolutionError::ResultNotRetained {
            job_id: "job-art-1".to_owned(),
        }),
        "a still-running attempt has no completed result to resolve"
    );
    let data: &[u8] = b"0123456789abcdef0123456789abcdef";
    let sha256_hex = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(data));
    tx.send(worker_msg(WorkerBody::ArtifactUploadBegin(
        pb::ArtifactUploadBegin {
            upload_id: "upload-1".to_owned(),
            job_id: "job-art-1".to_owned(),
            attempt_id: dispatch.attempt_id.clone(),
            attempt_no: dispatch.attempt_no,
            fence_epoch: dispatch.fence_epoch,
            worker_id: "worker-art".to_owned(),
            artifact_id: "artifact-1".to_owned(),
            expected_size_bytes: 32,
            expected_sha256_hex: sha256_hex.clone(),
            content_type: "application/octet-stream".to_owned(),
        },
    )))
    .await
    .expect("send ArtifactUploadBegin");
    match next_body(&mut stream).await {
        BrainBody::ArtifactUploadAck(ack) => {
            assert_eq!(ack.upload_id, "upload-1");
            assert_eq!(ack.next_offset, 0);
            assert_eq!(ack.received_bytes, 0);
        }
        _ => panic!("expected ArtifactUploadAck for begin"),
    }
    // A gap is rejected but does not abort the upload: retry at offset 0 works.
    tx.send(worker_msg(WorkerBody::ArtifactUploadChunk(
        pb::ArtifactUploadChunk {
            upload_id: "upload-1".to_owned(),
            offset: 4,
            data: vec![0u8; 4],
        },
    )))
    .await
    .expect("send gapped chunk");
    match next_body(&mut stream).await {
        BrainBody::ArtifactUploadError(error) => {
            assert_eq!(error.upload_id, "upload-1");
            assert_eq!(error.code, "CHUNK_GAP");
            assert!(!error.upload_aborted);
        }
        _ => panic!("expected ArtifactUploadError CHUNK_GAP"),
    }
    tx.send(worker_msg(WorkerBody::ArtifactUploadChunk(
        pb::ArtifactUploadChunk {
            upload_id: "upload-1".to_owned(),
            offset: 0,
            data: data[..16].to_vec(),
        },
    )))
    .await
    .expect("send chunk 1");
    match next_body(&mut stream).await {
        BrainBody::ArtifactUploadAck(ack) => {
            assert_eq!(ack.next_offset, 16);
            assert_eq!(ack.received_bytes, 16);
        }
        _ => panic!("expected ArtifactUploadAck for chunk 1"),
    }
    tx.send(worker_msg(WorkerBody::ArtifactUploadChunk(
        pb::ArtifactUploadChunk {
            upload_id: "upload-1".to_owned(),
            offset: 16,
            data: data[16..].to_vec(),
        },
    )))
    .await
    .expect("send chunk 2");
    match next_body(&mut stream).await {
        BrainBody::ArtifactUploadAck(ack) => {
            assert_eq!(ack.next_offset, 32);
            assert_eq!(ack.received_bytes, 32);
        }
        _ => panic!("expected ArtifactUploadAck for chunk 2"),
    }
    tx.send(worker_msg(WorkerBody::ArtifactUploadEnd(
        pb::ArtifactUploadEnd {
            upload_id: "upload-1".to_owned(),
        },
    )))
    .await
    .expect("send ArtifactUploadEnd");
    let artifact = match next_body(&mut stream).await {
        BrainBody::ArtifactUploadComplete(complete) => {
            assert_eq!(complete.upload_id, "upload-1");
            complete
                .artifact
                .expect("ArtifactUploadComplete carries a ref")
        }
        _ => panic!("expected ArtifactUploadComplete"),
    };
    assert_eq!(artifact.artifact_id, "artifact-1");
    assert_eq!(artifact.size_bytes, 32);
    assert_eq!(artifact.sha256_hex, sha256_hex);
    let stored = brain
        .handle
        .stored_artifact("artifact-1")
        .await
        .expect("published artifact");
    assert_eq!(stored.bytes, data);
    assert_eq!(stored.worker_id, "worker-art");
    assert_eq!(stored.job_id, "job-art-1");
    assert_eq!(stored.attempt_id, dispatch.attempt_id);
    // A JobResult backed by that stored artifact is accepted.
    tx.send(worker_msg(WorkerBody::JobResult(pb::JobResult {
        job_id: start.job_id.clone(),
        attempt_id: start.attempt_id.clone(),
        attempt_no: start.attempt_no,
        fence_epoch: start.fence_epoch,
        worker_id: "worker-art".to_owned(),
        start_token: start.start_token,
        terminal_id: "terminal-art-1".to_owned(),
        payload: Some(pb::job_result::Payload::Artifact(artifact)),
    })))
    .await
    .expect("send artifact JobResult");
    let terminal = brain
        .handle
        .wait_for_terminal("job-art-1", WAIT)
        .await
        .expect("job-art-1 terminal");
    assert_eq!(
        terminal.terminal,
        Some(TerminalOutcome::Completed {
            terminal_id: "terminal-art-1".to_owned()
        })
    );
    let retained_art = brain
        .handle
        .job_result("job-art-1")
        .await
        .expect("accepted artifact JobResult must be retained");
    assert_eq!(retained_art.job_id, "job-art-1");
    assert_eq!(retained_art.attempt_id, dispatch.attempt_id);
    assert_eq!(retained_art.attempt_no, dispatch.attempt_no);
    assert_eq!(retained_art.fence_epoch, dispatch.fence_epoch);
    assert_eq!(retained_art.target_worker_id, "worker-art");
    assert_eq!(Some(retained_art.start_token), terminal.start_token);
    assert_eq!(retained_art.terminal_id, "terminal-art-1");
    assert_eq!(
        retained_art.payload,
        JobResultPayload::Artifact {
            artifact_id: "artifact-1".to_owned(),
            size_bytes: 32,
            sha256_hex: sha256_hex.clone(),
        }
    );
    assert_eq!(
        brain.handle.resolved_job_result("job-art-1").await,
        Ok(ResolvedJobResult::Artifact {
            record: retained_art.clone(),
            content_type: "application/octet-stream".to_owned(),
            bytes: data.to_vec(),
            upload: ArtifactUploadProvenance {
                upload_id: "upload-1".to_owned(),
                job_id: "job-art-1".to_owned(),
                attempt_id: dispatch.attempt_id.clone(),
                attempt_no: dispatch.attempt_no,
                fence_epoch: dispatch.fence_epoch,
            },
        }),
        "the retained artifact must resolve only to the finalized, integrity-checked bytes"
    );
    let resolved_art = brain.handle.resolved_job_result("job-art-1").await.unwrap();
    assert_eq!(resolved_art.record(), &retained_art);
    assert_eq!(resolved_art.inline_json(), None);
    assert_eq!(resolved_art.artifact_bytes(), Some(data));
    // ---- second job: an unknown artifact ref is rejected, then inline works --
    brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-art-2",
            "worker-art",
            "artifact",
            "{}",
            10_000,
        ))
        .await
        .expect("enqueue job-art-2");
    let dispatch2 = match next_body(&mut stream).await {
        BrainBody::JobDispatch(dispatch) => dispatch,
        _ => panic!("expected second JobDispatch"),
    };
    let start2 = accept_and_start_raw(&tx, &mut stream, "worker-art", &dispatch2).await;
    brain
        .handle
        .wait_for_state("job-art-2", AttemptState::Running, WAIT)
        .await
        .expect("job-art-2 should be Running");
    tx.send(worker_msg(WorkerBody::JobResult(pb::JobResult {
        job_id: start2.job_id.clone(),
        attempt_id: start2.attempt_id.clone(),
        attempt_no: start2.attempt_no,
        fence_epoch: start2.fence_epoch,
        worker_id: "worker-art".to_owned(),
        start_token: start2.start_token,
        terminal_id: "terminal-art-2".to_owned(),
        payload: Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
            artifact_id: "missing-artifact".to_owned(),
            size_bytes: 5,
            sha256_hex: "00".repeat(32),
        })),
    })))
    .await
    .expect("send JobResult with unknown artifact ref");
    match next_body(&mut stream).await {
        BrainBody::Error(error) => assert_eq!(error.code, "ARTIFACT_REF_REJECTED"),
        _ => panic!("expected Error ARTIFACT_REF_REJECTED"),
    }
    assert!(
        brain.handle.job_result("job-art-2").await.is_none(),
        "a rejected artifact reference must not retain a result"
    );
    // Still Running and the stream still works: finish with an inline result.
    tx.send(worker_msg(WorkerBody::JobResult(pb::JobResult {
        job_id: start2.job_id.clone(),
        attempt_id: start2.attempt_id.clone(),
        attempt_no: start2.attempt_no,
        fence_epoch: start2.fence_epoch,
        worker_id: "worker-art".to_owned(),
        start_token: start2.start_token,
        terminal_id: "terminal-art-2".to_owned(),
        payload: Some(pb::job_result::Payload::InlineJson(
            "{\"ok\":true}".to_owned(),
        )),
    })))
    .await
    .expect("send inline JobResult");
    let terminal2 = brain
        .handle
        .wait_for_terminal("job-art-2", WAIT)
        .await
        .expect("job-art-2 terminal");
    assert!(matches!(
        terminal2.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    let retained_inline = brain
        .handle
        .job_result("job-art-2")
        .await
        .expect("inline JobResult after the rejection must be retained");
    assert_eq!(retained_inline.job_id, "job-art-2");
    assert_eq!(retained_inline.attempt_id, dispatch2.attempt_id);
    assert_eq!(retained_inline.attempt_no, dispatch2.attempt_no);
    assert_eq!(retained_inline.fence_epoch, dispatch2.fence_epoch);
    assert_eq!(retained_inline.target_worker_id, "worker-art");
    assert_eq!(Some(retained_inline.start_token), terminal2.start_token);
    assert_eq!(retained_inline.terminal_id, "terminal-art-2");
    assert_eq!(
        retained_inline.payload,
        JobResultPayload::InlineJson {
            inline_json: "{\"ok\":true}".to_owned(),
        }
    );
    assert_eq!(
        brain.handle.resolved_job_result("job-art-2").await,
        Ok(ResolvedJobResult::InlineJson {
            record: retained_inline.clone(),
        })
    );
    let resolved_inline = brain.handle.resolved_job_result("job-art-2").await.unwrap();
    assert_eq!(resolved_inline.record(), &retained_inline);
    assert_eq!(resolved_inline.inline_json(), Some("{\"ok\":true}"));
    assert_eq!(resolved_inline.artifact_bytes(), None);
    drop(tx);
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 8. Spawn failure becomes JobFailed(SPAWN_FAILED); worker stays usable
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawn_failure_is_reported_as_job_failed_and_worker_stays_usable() {
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_worker_credential("worker-epsilon", "epsilon-credential-0123456789"),
        81,
    )
    .await;
    let runner = connect_worker(
        WorkerGrpcRunnerConfig::new(brain.url(), "instance-epsilon-1")
            .with_worker_id("worker-epsilon")
            .with_credential("epsilon-credential-0123456789"),
    )
    .await;
    let worker = TestWorker::spawn(runner, ExitStatusHandler);
    assert!(brain.handle.wait_until_online("worker-epsilon", WAIT).await);
    brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-spawn-fail",
            "worker-epsilon",
            "missing-program",
            missing_program_args(),
            10_000,
        ))
        .await
        .expect("enqueue spawn-failure job");
    let terminal = brain
        .handle
        .wait_for_terminal("job-spawn-fail", WAIT)
        .await
        .expect("spawn failure terminal");
    match terminal.terminal {
        Some(TerminalOutcome::Failed {
            code, retryable, ..
        }) => {
            assert_eq!(code, "SPAWN_FAILED");
            assert!(!retryable);
        }
        other => panic!("expected Failed SPAWN_FAILED, got {other:?}"),
    }
    brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-after-spawn-fail",
            "worker-epsilon",
            "echo",
            echo_ok_args(),
            10_000,
        ))
        .await
        .expect("enqueue after spawn failure");
    let terminal = brain
        .handle
        .wait_for_terminal("job-after-spawn-fail", WAIT)
        .await
        .expect("follow-up terminal");
    assert!(matches!(
        terminal.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    let report = worker.stop().await;
    assert_eq!(report.jobs_started, 1);
    assert_eq!(report.jobs_failed, 1);
    assert_eq!(report.jobs_completed, 1);
    assert!(!report.cleanup_unconfirmed);
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 9. Unary RPCs and duplicate live-session rejection
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unary_register_heartbeat_and_config_ack_work_and_duplicate_session_is_rejected() {
    let heartbeat_config = HeartbeatConfig::new(4, 50, 500).expect("valid heartbeat config");
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_pairing_code("unary-pair", "worker-unary")
            .with_heartbeat_config(heartbeat_config),
        71,
    )
    .await;
    let mut client = raw_client(brain.addr).await;
    let hello = |instance: &str, auth: pb::hello::Auth| pb::Hello {
        protocol_version: 2,
        auth: Some(auth),
        worker_id: String::new(),
        instance_id: instance.to_owned(),
        name: "raw-unary".to_owned(),
        platform: "test".to_owned(),
        version: "0.1-test".to_owned(),
        capabilities: Vec::new(),
    };
    let ack = timeout(
        WAIT,
        client.register(hello(
            "unary-instance-1",
            pb::hello::Auth::PairingCode("unary-pair".to_owned()),
        )),
    )
    .await
    .expect("unary register timed out")
    .expect("unary register failed")
    .into_inner();
    assert_eq!(ack.worker_id, "worker-unary");
    assert_eq!(ack.protocol_version, 2);
    assert_eq!(ack.fence_epoch, 71);
    assert_eq!(ack.config_version, 4);
    assert_eq!(ack.heartbeat_interval_ms, 50);
    assert_eq!(ack.offline_timeout_ms, 500);
    let credential = ack.credential.expect("unary pairing returns a credential");
    assert_eq!(credential.len(), 64);
    // Pairing code is single-use, also on the unary RPC.
    let error = client
        .register(hello(
            "unary-instance-retry",
            pb::hello::Auth::PairingCode("unary-pair".to_owned()),
        ))
        .await
        .expect_err("paired code must not be accepted twice");
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    // Bad credential is unauthenticated; no identity oracle beyond that.
    let error = client
        .register(hello(
            "unary-instance-bad",
            pb::hello::Auth::Credential("wrong-credential".to_owned()),
        ))
        .await
        .expect_err("bad credential must fail");
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    // Heartbeat with the wrong instance id is rejected.
    let error = client
        .send_heartbeat(pb::Heartbeat {
            worker_id: "worker-unary".to_owned(),
            instance_id: "wrong-instance".to_owned(),
            sent_at_ms: 1_000,
            config_version: 0,
        })
        .await
        .expect_err("unregistered instance must fail");
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    let heartbeat_ack = client
        .send_heartbeat(pb::Heartbeat {
            worker_id: "worker-unary".to_owned(),
            instance_id: "unary-instance-1".to_owned(),
            sent_at_ms: 1_000,
            config_version: 0,
        })
        .await
        .expect("unary heartbeat")
        .into_inner();
    assert_eq!(heartbeat_ack.config_version, 4);
    assert_eq!(heartbeat_ack.heartbeat_interval_ms, 50);
    assert_eq!(heartbeat_ack.offline_timeout_ms, 500);
    assert_eq!(heartbeat_ack.fence_epoch, 71);
    // Stale config ACK is rejected, the advertised version is accepted.
    let error = client
        .report_heartbeat_config_ack(pb::HeartbeatConfigAck {
            worker_id: "worker-unary".to_owned(),
            instance_id: "unary-instance-1".to_owned(),
            version: 3,
        })
        .await
        .expect_err("stale config ACK must be rejected");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let response = client
        .report_heartbeat_config_ack(pb::HeartbeatConfigAck {
            worker_id: "worker-unary".to_owned(),
            instance_id: "unary-instance-1".to_owned(),
            version: 4,
        })
        .await
        .expect("config ACK for advertised version")
        .into_inner();
    assert_eq!(response.version, 4);
    // Attach using the credential obtained above.
    let (tx, mut stream) = raw_attach(brain.addr).await;
    tx.send(hello_with(
        "worker-unary",
        "unary-instance-attach",
        pb::hello::Auth::Credential(credential.clone()),
    ))
    .await
    .expect("send Attach Hello");
    match next_body(&mut stream).await {
        BrainBody::RegisterAck(ack) => {
            assert_eq!(ack.worker_id, "worker-unary");
            assert!(ack.credential.is_none());
            assert_eq!(ack.config_version, 4);
            assert_eq!(ack.fence_epoch, 71);
        }
        _ => panic!("expected RegisterAck on Attach"),
    }
    // A second concurrent Attach for the same worker is rejected deterministically.
    let (tx2, mut stream2) = raw_attach(brain.addr).await;
    tx2.send(hello_with(
        "worker-unary",
        "unary-instance-attach-2",
        pb::hello::Auth::Credential(credential),
    ))
    .await
    .expect("send duplicate Attach Hello");
    match next_body(&mut stream2).await {
        BrainBody::Error(error) => assert_eq!(error.code, "ALREADY_CONNECTED"),
        _ => panic!("expected ALREADY_CONNECTED"),
    }
    expect_stream_closed(&mut stream2).await;
    drop(tx2);
    drop(tx);
    brain.stop().await;
}
