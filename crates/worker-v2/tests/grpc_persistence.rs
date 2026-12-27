//! Restart / crash-recovery end-to-end tests for the optional durable SQLite
//! Brain runtime.
//!
//! Every durable test uses a real temporary SQLite file, a real tonic
//! loopback server and (unless it drives the raw protocol directly) a real
//! WorkerGrpcRunner with harmless cmd.exe / /bin/sh marker commands. The
//! process-kill tests run their fixture in a child test process that is killed
//! with Task Manager-grade abruptness, so no in-process detach handler gets a
//! chance to persist anything; recovery truly comes from the SQLite WAL.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use personal_agent_worker_v2::artifact_upload::ArtifactLimits;
use personal_agent_worker_v2::grpc::{
    BrainGrpcConfig, BrainGrpcHandle, BrainGrpcServer, ExitStatusHandler, WorkerGrpcError,
    WorkerGrpcRunner, WorkerGrpcRunnerConfig, WorkerRunExit,
};
use personal_agent_worker_v2::heartbeat::HeartbeatConfig;
use personal_agent_worker_v2::job_result_resolution::{
    ArtifactUploadProvenance, ResolvedJobResult,
};
use personal_agent_worker_v2::pb;
use personal_agent_worker_v2::routing::{
    AttemptState, BrainState, JobResultPayload, JobSpec, TerminalOutcome, UnknownReason,
};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;

const WAIT: Duration = Duration::from_secs(20);
const STOP: Duration = Duration::from_secs(10);
const CRASH_PAIRING_CODE: &str = "pair-crash-fixture";
const PRE_CRED: &str = "pre-shared-credential-d-0123456789";

use pb::brain_message::Body as BrainBody;
use pb::worker_message::Body as WorkerBody;

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

fn fast_heartbeat() -> HeartbeatConfig {
    HeartbeatConfig::new(1, 40, 400).expect("valid fast heartbeat config")
}

fn artifact_limits() -> ArtifactLimits {
    ArtifactLimits {
        max_artifact_bytes: 1024,
        max_chunk_bytes: 64,
        max_inflight_uploads: 2,
    }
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
        self.handle
            .as_ref()
            .expect("brain handle while server is running")
    }

    async fn stop(&mut self) {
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
        // Dropping the handle releases the server shared state and its SQLite pool.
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

async fn start_durable(path: &Path, config: BrainGrpcConfig) -> TestBrain {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let addr = listener.local_addr().expect("listener local_addr");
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

struct TestWorker {
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<
        tokio::task::JoinHandle<
            Result<personal_agent_worker_v2::grpc::WorkerRunReport, WorkerGrpcError>,
        >,
    >,
}

impl TestWorker {
    fn spawn(runner: WorkerGrpcRunner) -> Self {
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            runner
                .run(ExitStatusHandler, async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        Self {
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    async fn stop(mut self) -> personal_agent_worker_v2::grpc::WorkerRunReport {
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

async fn wait_until_offline(handle: &BrainGrpcHandle, worker_id: &str) {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if !handle.online_workers().await.iter().any(|w| w == worker_id) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "worker {worker_id:?} did not go offline within {WAIT:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// ---------------------------------------------------------------------------
// Harmless real commands (argv/cwd JSON understood by OsProcessSupervisor)
// ---------------------------------------------------------------------------

/// Append token to marker.txt in the marker's directory. The cwd keeps the
/// command free of path quoting so it works through cmd.exe /C and /bin/sh -c.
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

// ---------------------------------------------------------------------------
// Raw gRPC helpers
// ---------------------------------------------------------------------------

fn worker_msg(body: WorkerBody) -> pb::WorkerMessage {
    pb::WorkerMessage { body: Some(body) }
}

fn hello_with(worker_id: &str, instance_id: &str, auth: pb::hello::Auth) -> pb::WorkerMessage {
    worker_msg(WorkerBody::Hello(pb::Hello {
        protocol_version: 2,
        auth: Some(auth),
        worker_id: worker_id.to_owned(),
        instance_id: instance_id.to_owned(),
        name: "raw-persistence-test".to_owned(),
        platform: "test".to_owned(),
        version: "0.1-test".to_owned(),
        capabilities: vec!["raw".to_owned()],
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
    match next_body(stream).await {
        BrainBody::JobStart(start) => start,
        _ => panic!("expected JobStart after JobAccepted"),
    }
}

async fn send_job_started(
    tx: &mpsc::Sender<pb::WorkerMessage>,
    worker_id: &str,
    start: &pb::JobStart,
) {
    tx.send(worker_msg(WorkerBody::JobStarted(pb::JobStarted {
        job_id: start.job_id.clone(),
        attempt_id: start.attempt_id.clone(),
        attempt_no: start.attempt_no,
        fence_epoch: start.fence_epoch,
        worker_id: worker_id.to_owned(),
        start_token: start.start_token,
        started_at_ms: 1_700_000_000_000,
    })))
    .await
    .expect("send JobStarted");
}

#[allow(clippy::too_many_arguments)]
async fn upload_artifact_raw(
    tx: &mpsc::Sender<pb::WorkerMessage>,
    stream: &mut tonic::Streaming<pb::BrainMessage>,
    worker_id: &str,
    job_id: &str,
    attempt_id: &str,
    attempt_no: u32,
    fence_epoch: u64,
    artifact_id: &str,
    data: &[u8],
) -> pb::ArtifactRef {
    assert!(!data.is_empty(), "test artifacts need at least one byte");
    let upload_id = format!("upload-{artifact_id}");
    let sha256_hex = hex::encode(Sha256::digest(data));
    tx.send(worker_msg(WorkerBody::ArtifactUploadBegin(
        pb::ArtifactUploadBegin {
            upload_id: upload_id.clone(),
            job_id: job_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            attempt_no,
            fence_epoch,
            worker_id: worker_id.to_owned(),
            artifact_id: artifact_id.to_owned(),
            expected_size_bytes: data.len() as u64,
            expected_sha256_hex: sha256_hex.clone(),
            content_type: "application/octet-stream".to_owned(),
        },
    )))
    .await
    .expect("send ArtifactUploadBegin");
    match next_body(stream).await {
        BrainBody::ArtifactUploadAck(ack) => {
            assert_eq!(ack.upload_id, upload_id);
            assert_eq!(ack.next_offset, 0);
        }
        _ => panic!("expected ArtifactUploadAck for begin"),
    }
    let split = data.len() / 2;
    tx.send(worker_msg(WorkerBody::ArtifactUploadChunk(
        pb::ArtifactUploadChunk {
            upload_id: upload_id.clone(),
            offset: 0,
            data: data[..split].to_vec(),
        },
    )))
    .await
    .expect("send chunk 1");
    match next_body(stream).await {
        BrainBody::ArtifactUploadAck(ack) => {
            assert_eq!(ack.next_offset, split as u64);
        }
        _ => panic!("expected ArtifactUploadAck for chunk 1"),
    }
    tx.send(worker_msg(WorkerBody::ArtifactUploadChunk(
        pb::ArtifactUploadChunk {
            upload_id: upload_id.clone(),
            offset: split as u64,
            data: data[split..].to_vec(),
        },
    )))
    .await
    .expect("send chunk 2");
    match next_body(stream).await {
        BrainBody::ArtifactUploadAck(ack) => {
            assert_eq!(ack.next_offset, data.len() as u64);
        }
        _ => panic!("expected ArtifactUploadAck for chunk 2"),
    }
    tx.send(worker_msg(WorkerBody::ArtifactUploadEnd(
        pb::ArtifactUploadEnd {
            upload_id: upload_id.clone(),
        },
    )))
    .await
    .expect("send ArtifactUploadEnd");
    match next_body(stream).await {
        BrainBody::ArtifactUploadComplete(complete) => {
            assert_eq!(complete.upload_id, upload_id);
            let artifact = complete
                .artifact
                .expect("ArtifactUploadComplete carries a ref");
            assert_eq!(artifact.artifact_id, artifact_id);
            assert_eq!(artifact.size_bytes, data.len() as u64);
            assert_eq!(artifact.sha256_hex, sha256_hex);
            artifact
        }
        _ => panic!("expected ArtifactUploadComplete"),
    }
}

async fn open_test_sqlite(path: &Path) -> sqlx::SqlitePool {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true),
        )
        .await
        .expect("open sqlite test pool")
}

fn assert_no_plaintext_in_db_files(dir: &Path, secrets: &[&str]) {
    let mut scanned = 0usize;
    for entry in std::fs::read_dir(dir).expect("read db directory") {
        let path = entry.expect("dir entry").path();
        // The *-shm file is only shared-memory index metadata, never database
        // content, and it is held locked for as long as any connection lives.
        // SQLite names it <database>-shm (not a .shm extension).
        if !path.is_file()
            || path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with("-shm"))
        {
            continue;
        }
        // SQLite takes byte-range locks on its files and removes -wal/-shm when
        // the last connection closes. On Windows a raw read can transiently hit
        // ERROR_LOCK_VIOLATION or the file can vanish while a closing connection
        // is still finishing. Retry briefly (or skip a vanished sidecar): after
        // the server stopped, the bytes to inspect are static.
        let mut attempts = 0;
        let bytes = loop {
            match std::fs::read(&path) {
                Ok(bytes) => break Some(bytes),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => break None,
                Err(_) if attempts < 250 => {
                    attempts += 1;
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(error) => panic!("read db file {}: {error}", path.display()),
            }
        };
        let Some(bytes) = bytes else {
            continue;
        };
        scanned += 1;
        for secret in secrets {
            assert!(
                !bytes.windows(secret.len()).any(|w| w == secret.as_bytes()),
                "plaintext secret {secret:?} leaked into {}",
                path.display()
            );
        }
    }
    assert!(
        scanned >= 1,
        "expected at least the SQLite database file to scan"
    );
}

// ---------------------------------------------------------------------------
// (a) completed job, terminal outcome and artifact survive reopen
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completed_job_and_artifact_survive_server_drop_and_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let limits = artifact_limits();
    let mut brain = start_durable(
        &db,
        BrainGrpcConfig::new()
            .with_pairing_code("pair-a", "worker-a")
            .with_artifact_limits(limits),
    )
    .await;
    let first_epoch = brain.handle().fence_epoch().await;
    assert_eq!(first_epoch, 1, "a fresh durable Brain starts at epoch 1");

    let (tx, mut stream) = raw_attach(brain.addr).await;
    tx.send(hello_with(
        "worker-a",
        "instance-a-1",
        pb::hello::Auth::PairingCode("pair-a".to_owned()),
    ))
    .await
    .expect("send Hello");
    let ack = match next_body(&mut stream).await {
        BrainBody::RegisterAck(ack) => ack,
        _ => panic!("expected RegisterAck"),
    };
    assert_eq!(ack.worker_id, "worker-a");
    assert_eq!(ack.fence_epoch, first_epoch);
    let credential = ack.credential.clone().expect("pairing issues a credential");

    brain
        .handle()
        .enqueue_job(JobSpec::new(
            "job-complete-a",
            "worker-a",
            "artifact",
            "{}",
            10_000,
        ))
        .await
        .expect("enqueue job-complete-a");
    let dispatch = match next_body(&mut stream).await {
        BrainBody::JobDispatch(dispatch) => dispatch,
        _ => panic!("expected JobDispatch"),
    };
    assert_eq!(dispatch.job_id, "job-complete-a");
    let start = accept_and_start_raw(&tx, &mut stream, "worker-a", &dispatch).await;
    send_job_started(&tx, "worker-a", &start).await;
    let running = brain
        .handle()
        .wait_for_state("job-complete-a", AttemptState::Running, WAIT)
        .await
        .expect("job-complete-a reaches Running");
    assert_eq!(running.state, AttemptState::Running);

    let data = b"persisted-artifact-bytes-0123456789abcdef".to_vec();
    let artifact = upload_artifact_raw(
        &tx,
        &mut stream,
        "worker-a",
        &start.job_id,
        &start.attempt_id,
        start.attempt_no,
        start.fence_epoch,
        "artifact-a",
        &data,
    )
    .await;
    let expected_payload = JobResultPayload::Artifact {
        artifact_id: artifact.artifact_id.clone(),
        size_bytes: artifact.size_bytes,
        sha256_hex: artifact.sha256_hex.clone(),
    };
    tx.send(worker_msg(WorkerBody::JobResult(pb::JobResult {
        job_id: start.job_id.clone(),
        attempt_id: start.attempt_id.clone(),
        attempt_no: start.attempt_no,
        fence_epoch: start.fence_epoch,
        worker_id: "worker-a".to_owned(),
        start_token: start.start_token,
        terminal_id: "terminal-a".to_owned(),
        payload: Some(pb::job_result::Payload::Artifact(artifact.clone())),
    })))
    .await
    .expect("send artifact-backed JobResult");
    let terminal = brain
        .handle()
        .wait_for_terminal("job-complete-a", WAIT)
        .await
        .expect("job-complete-a terminal");
    assert_eq!(
        terminal.terminal,
        Some(TerminalOutcome::Completed {
            terminal_id: "terminal-a".to_owned()
        })
    );
    assert_eq!(
        brain
            .handle()
            .stored_artifact("artifact-a")
            .await
            .expect("stored artifact before restart")
            .bytes,
        data
    );
    let live_result = brain
        .handle()
        .job_result("job-complete-a")
        .await
        .expect("accepted artifact result must be readable before restart");
    assert_eq!(live_result.job_id, "job-complete-a");
    assert_eq!(live_result.attempt_id, start.attempt_id);
    assert_eq!(live_result.attempt_no, start.attempt_no);
    assert_eq!(live_result.fence_epoch, start.fence_epoch);
    assert_eq!(live_result.target_worker_id, "worker-a");
    assert_eq!(live_result.start_token, start.start_token);
    assert_eq!(live_result.terminal_id, "terminal-a");
    assert_eq!(live_result.payload, expected_payload);
    let expected_upload = ArtifactUploadProvenance {
        upload_id: "upload-artifact-a".to_owned(),
        job_id: "job-complete-a".to_owned(),
        attempt_id: start.attempt_id.clone(),
        attempt_no: start.attempt_no,
        fence_epoch: start.fence_epoch,
    };
    assert_eq!(
        brain.handle().resolved_job_result("job-complete-a").await,
        Ok(ResolvedJobResult::Artifact {
            record: live_result.clone(),
            content_type: "application/octet-stream".to_owned(),
            bytes: data.clone(),
            upload: expected_upload.clone(),
        }),
        "the live Brain must verify and return artifact-backed result bytes"
    );

    drop(tx);
    drop(stream);
    wait_until_offline(brain.handle(), "worker-a").await;
    brain.stop().await;

    // Reopen the SAME path with a fresh config: no pairing codes and no
    // pre-provisioned credentials, only the persisted database.
    let mut reopened =
        start_durable(&db, BrainGrpcConfig::new().with_artifact_limits(limits)).await;
    let second_epoch = reopened.handle().fence_epoch().await;
    assert_eq!(
        second_epoch,
        first_epoch + 1,
        "fence epoch advances on open"
    );
    assert!(
        reopened.handle().online_workers().await.is_empty(),
        "workers are offline until they really reconnect"
    );
    let recovered = reopened
        .handle()
        .attempt("job-complete-a")
        .await
        .expect("persisted attempt after reopen");
    assert_eq!(recovered.state, AttemptState::Terminal);
    assert_eq!(recovered.attempt_id, terminal.attempt_id);
    assert_eq!(recovered.start_token, terminal.start_token);
    assert_eq!(
        recovered.terminal,
        Some(TerminalOutcome::Completed {
            terminal_id: "terminal-a".to_owned()
        })
    );
    let recovered_result = reopened
        .handle()
        .job_result("job-complete-a")
        .await
        .expect("retained artifact result must survive durable reopen");
    assert_eq!(recovered_result, live_result);
    assert_eq!(recovered_result.attempt_id, recovered.attempt_id);
    assert_eq!(Some(recovered_result.start_token), recovered.start_token);
    assert_eq!(recovered.result, Some(recovered_result.clone()));
    assert_eq!(
        reopened.handle().resolved_job_result("job-complete-a").await,
        Ok(ResolvedJobResult::Artifact {
            record: recovered_result.clone(),
            content_type: "application/octet-stream".to_owned(),
            bytes: data.clone(),
            upload: expected_upload.clone(),
        }),
        "after SQLite reopen the resolved value must match the accepted bytes, not just the reference shape"
    );
    let resolved_reopened = reopened
        .handle()
        .resolved_job_result("job-complete-a")
        .await
        .expect("resolved artifact result after reopen");
    assert_eq!(resolved_reopened.record(), &recovered_result);
    assert_eq!(resolved_reopened.artifact_bytes(), Some(data.as_slice()));
    assert_eq!(resolved_reopened.inline_json(), None);
    let stored = reopened
        .handle()
        .stored_artifact("artifact-a")
        .await
        .expect("persisted artifact after reopen");
    assert_eq!(stored.bytes, data);
    assert_eq!(stored.reference, artifact);
    assert_eq!(stored.worker_id, "worker-a");
    assert_eq!(stored.content_type, "application/octet-stream");
    let snapshot = reopened.handle().worker_snapshot("worker-a").await;
    assert_eq!(snapshot.in_flight_job, None);
    assert!(snapshot.queued_jobs.is_empty());

    // The persisted credential verifier (the config no longer supplies it)
    // authenticates the old worker again in the new epoch.
    let (tx2, mut stream2) = raw_attach(reopened.addr).await;
    tx2.send(hello_with(
        "worker-a",
        "instance-a-2",
        pb::hello::Auth::Credential(credential),
    ))
    .await
    .expect("send Hello with persisted credential");
    let ack2 = match next_body(&mut stream2).await {
        BrainBody::RegisterAck(ack) => ack,
        _ => panic!("expected RegisterAck after reopen"),
    };
    assert_eq!(ack2.worker_id, "worker-a");
    assert!(
        ack2.credential.is_none(),
        "reconnect with a credential must not mint a new one"
    );
    assert_eq!(ack2.fence_epoch, second_epoch);
    assert_eq!(
        reopened.handle().online_workers().await,
        vec!["worker-a".to_owned()]
    );
    // No duplicate JobStart or any other frame is sent for the completed job.
    match timeout(Duration::from_millis(400), stream2.message()).await {
        Err(_) => {}
        Ok(Ok(Some(message))) => panic!("unexpected frame after reconnect: {message:?}"),
        Ok(other) => panic!("unexpected stream end/status after reconnect: {other:?}"),
    }
    drop(tx2);
    drop(stream2);
    wait_until_offline(reopened.handle(), "worker-a").await;
    reopened.stop().await;
}

// ---------------------------------------------------------------------------
// (b) durably queued jobs execute exactly once after reopen + real reconnect
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_jobs_survive_restart_and_execute_exactly_once_after_reconnect() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let marker = dir.path().join("marker.txt");
    let mut first = start_durable(
        &db,
        BrainGrpcConfig::new()
            .with_pairing_code("pair-b", "worker-b")
            .with_heartbeat_config(fast_heartbeat()),
    )
    .await;
    let first_epoch = first.handle().fence_epoch().await;

    // Pair once to obtain a persistent credential, then take the worker offline.
    let runner1 = connect_worker(
        WorkerGrpcRunnerConfig::new(first.url(), "instance-b-1")
            .with_worker_id("worker-b")
            .with_pairing_code("pair-b"),
    )
    .await;
    assert_eq!(runner1.worker_id(), "worker-b");
    assert!(runner1.credential_was_issued());
    let credential = runner1
        .credential()
        .expect("pairing issued a credential")
        .to_owned();
    let worker1 = TestWorker::spawn(runner1);
    assert!(first.handle().wait_until_online("worker-b", WAIT).await);
    let report1 = worker1.stop().await;
    assert_eq!(report1.exit, WorkerRunExit::Shutdown);
    assert_eq!(report1.jobs_started, 0);
    wait_until_offline(first.handle(), "worker-b").await;

    // Enqueue two jobs while the worker is offline: both stay Queued on disk.
    let queued1 = first
        .handle()
        .enqueue_job(JobSpec::new(
            "job-once-1",
            "worker-b",
            "marker",
            marker_command("one", &marker),
            10_000,
        ))
        .await
        .expect("enqueue job-once-1 while offline");
    let queued2 = first
        .handle()
        .enqueue_job(JobSpec::new(
            "job-once-2",
            "worker-b",
            "marker",
            marker_command("two", &marker),
            10_000,
        ))
        .await
        .expect("enqueue job-once-2 while offline");
    assert_eq!(queued1.state, AttemptState::Queued);
    assert_eq!(queued2.state, AttemptState::Queued);
    assert_eq!(
        first.handle().worker_snapshot("worker-b").await.queued_jobs,
        vec!["job-once-1".to_owned(), "job-once-2".to_owned()]
    );
    assert!(first.handle().online_workers().await.is_empty());
    assert!(!marker.exists(), "queued jobs must not run before dispatch");
    first.stop().await;

    // Reopen: the pairing code is NOT supplied again, only the persisted DB.
    let mut second = start_durable(
        &db,
        BrainGrpcConfig::new()
            .with_pairing_code("pair-unused", "worker-unused")
            .with_heartbeat_config(fast_heartbeat()),
    )
    .await;
    let second_epoch = second.handle().fence_epoch().await;
    assert_eq!(second_epoch, first_epoch + 1);
    assert!(second.handle().online_workers().await.is_empty());
    let snapshot = second.handle().worker_snapshot("worker-b").await;
    assert_eq!(snapshot.in_flight_job, None);
    assert_eq!(
        snapshot.queued_jobs,
        vec!["job-once-1".to_owned(), "job-once-2".to_owned()],
        "durable Queued FIFO order survives restart"
    );
    for job_id in ["job-once-1", "job-once-2"] {
        let attempt = second
            .handle()
            .attempt(job_id)
            .await
            .expect("queued attempt persisted");
        assert_eq!(attempt.state, AttemptState::Queued);
        assert_eq!(
            attempt.fence_epoch, second_epoch,
            "queued attempts are re-keyed to the new epoch"
        );
        assert_eq!(attempt.attempt_no, 1);
        assert!(attempt.start_token.is_none());
        assert!(!attempt.start_sent);
    }
    assert!(!marker.exists());

    let runner2 = connect_worker(
        WorkerGrpcRunnerConfig::new(second.url(), "instance-b-2")
            .with_worker_id("worker-b")
            .with_credential(&credential),
    )
    .await;
    assert_eq!(runner2.worker_id(), "worker-b");
    assert!(
        !runner2.credential_was_issued(),
        "persisted credential must authenticate without pairing again"
    );
    assert_eq!(runner2.credential(), Some(credential.as_str()));
    let worker2 = TestWorker::spawn(runner2);
    let t1 = second
        .handle()
        .wait_for_terminal("job-once-1", WAIT)
        .await
        .expect("job-once-1 terminal");
    let t2 = second
        .handle()
        .wait_for_terminal("job-once-2", WAIT)
        .await
        .expect("job-once-2 terminal");
    assert!(matches!(
        t1.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    assert!(matches!(
        t2.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    for (job_id, attempt) in [("job-once-1", &t1), ("job-once-2", &t2)] {
        let Some(TerminalOutcome::Completed { terminal_id }) = &attempt.terminal else {
            panic!("{job_id} must have completed naturally");
        };
        let retained = second
            .handle()
            .job_result(job_id)
            .await
            .expect("a real Worker completion must retain its result");
        assert_eq!(retained.job_id, job_id);
        assert_eq!(retained.attempt_id, attempt.attempt_id);
        assert_eq!(retained.attempt_no, attempt.attempt_no);
        assert_eq!(retained.fence_epoch, attempt.fence_epoch);
        assert_eq!(retained.target_worker_id, "worker-b");
        assert_eq!(Some(retained.start_token), attempt.start_token);
        assert_eq!(retained.terminal_id, *terminal_id);
        assert_eq!(
            retained.payload,
            JobResultPayload::InlineJson {
                inline_json: "{\"exit_code\":0,\"success\":true}".to_owned()
            }
        );
    }
    let report2 = worker2.stop().await;
    assert_eq!(report2.exit, WorkerRunExit::Shutdown);
    assert_eq!(report2.worker_id, "worker-b");
    assert_eq!(
        report2.jobs_started, 2,
        "exactly the two durably queued jobs are dispatched"
    );
    assert_eq!(report2.jobs_completed, 2);
    assert_eq!(report2.jobs_failed, 0);
    let lines: Vec<String> = std::fs::read_to_string(&marker)
        .expect("marker file")
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        lines,
        vec!["one".to_owned(), "two".to_owned()],
        "each queued job executed exactly once, in FIFO order"
    );
    let snapshot = second.handle().worker_snapshot("worker-b").await;
    assert_eq!(snapshot.in_flight_job, None);
    assert!(snapshot.queued_jobs.is_empty());
    wait_until_offline(second.handle(), "worker-b").await;
    second.stop().await;

    // Reopen the same DB once more after the real Worker completions: the
    // retained inline results and their original terminal provenance persist.
    let mut third = start_durable(
        &db,
        BrainGrpcConfig::new().with_heartbeat_config(fast_heartbeat()),
    )
    .await;
    let third_epoch = third.handle().fence_epoch().await;
    assert_eq!(third_epoch, second_epoch + 1);
    for (job_id, attempt) in [("job-once-1", &t1), ("job-once-2", &t2)] {
        let Some(TerminalOutcome::Completed { terminal_id }) = &attempt.terminal else {
            panic!("{job_id} must have completed naturally");
        };
        let retained = third
            .handle()
            .job_result(job_id)
            .await
            .unwrap_or_else(|| panic!("{job_id} result must survive durable reopen"));
        assert_eq!(retained.job_id, job_id);
        assert_eq!(retained.attempt_id, attempt.attempt_id);
        assert_eq!(retained.attempt_no, attempt.attempt_no);
        assert_eq!(
            retained.fence_epoch, attempt.fence_epoch,
            "terminal attempts keep their original epoch"
        );
        assert_eq!(retained.target_worker_id, "worker-b");
        assert_eq!(Some(retained.start_token), attempt.start_token);
        assert_eq!(retained.terminal_id, *terminal_id);
        assert_eq!(
            retained.payload,
            JobResultPayload::InlineJson {
                inline_json: "{\"exit_code\":0,\"success\":true}".to_owned()
            }
        );
        let recovered = third
            .handle()
            .attempt(job_id)
            .await
            .expect("persisted attempt after second reopen");
        assert_eq!(recovered.terminal, attempt.terminal);
        assert_eq!(recovered.result, Some(retained));
    }
    third.stop().await;
}

// ---------------------------------------------------------------------------
// (c) crash recovery: Running / Start-sent attempt becomes Unknown and is
//     never replayed to a reconnecting worker. The fixture runs in a child
//     process that is killed, so no detach handler persists anything.
// ---------------------------------------------------------------------------

fn crash_log(message: &str) {
    if let Ok(path) = std::env::var("PA_GRPC_PERSIST_CRASH_LOG") {
        use std::io::Write;
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            let _ = writeln!(file, "{message}");
        }
    }
}

#[test]
#[ignore = "child-process crash fixture; spawned by the process-kill recovery tests"]
fn crash_fixture_child() {
    if std::env::var("PA_GRPC_PERSIST_CRASH_CHILD").as_deref() != Ok("1") {
        return;
    }
    crash_log("fixture started");
    let db = PathBuf::from(std::env::var("PA_GRPC_PERSIST_CRASH_DB").expect("crash fixture db"));
    let ready =
        PathBuf::from(std::env::var("PA_GRPC_PERSIST_CRASH_READY").expect("crash ready path"));
    let stage =
        std::env::var("PA_GRPC_PERSIST_CRASH_STAGE").unwrap_or_else(|_| "running".to_owned());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("crash fixture runtime");
    crash_log("runtime built");
    runtime.block_on(async move {
        let brain = start_durable(
            &db,
            BrainGrpcConfig::new().with_pairing_code(CRASH_PAIRING_CODE, "worker-crash"),
        )
        .await;
        crash_log("durable server open");
        let (tx, mut stream) = raw_attach(brain.addr).await;
        crash_log("raw attach opened");
        tx.send(hello_with(
            "worker-crash",
            "crash-instance",
            pb::hello::Auth::PairingCode(CRASH_PAIRING_CODE.to_owned()),
        ))
        .await
        .expect("send Hello");
        let ack = match next_body(&mut stream).await {
            BrainBody::RegisterAck(ack) => ack,
            _ => panic!("expected RegisterAck"),
        };
        crash_log("registered");
        let credential = ack.credential.clone().expect("pairing issues a credential");
        brain
            .handle()
            .enqueue_job(JobSpec::new(
                "job-crash-1",
                &ack.worker_id,
                "marker",
                "{}",
                60_000,
            ))
            .await
            .expect("enqueue crash job");
        let dispatch = match next_body(&mut stream).await {
            BrainBody::JobDispatch(dispatch) => dispatch,
            _ => panic!("expected JobDispatch"),
        };
        crash_log("dispatch received; accepting");
        let start = accept_and_start_raw(&tx, &mut stream, &ack.worker_id, &dispatch).await;
        crash_log("JobStart received");
        if stage == "running" {
            send_job_started(&tx, &ack.worker_id, &start).await;
            brain
                .handle()
                .wait_for_state("job-crash-1", AttemptState::Running, WAIT)
                .await
                .expect("crash job reaches Running");
        } else {
            // Receiving JobStart proves the server already committed the
            // StartCommitted / start_sent state before releasing the frame.
            let attempt = brain
                .handle()
                .attempt("job-crash-1")
                .await
                .expect("attempt after JobStart");
            assert_eq!(attempt.state, AttemptState::StartCommitted);
            assert!(attempt.start_sent, "Start was handed to the transport");
        }
        let ready_json = serde_json::json!({
            "credential": credential,
            "worker_id": ack.worker_id,
            "child_fence_epoch": ack.fence_epoch,
            "job_id": start.job_id,
            "attempt_id": start.attempt_id,
            "attempt_no": start.attempt_no,
        });
        std::fs::write(
            &ready,
            serde_json::to_vec(&ready_json).expect("serialize crash ready json"),
        )
        .expect("write crash fixture ready file");
        crash_log("ready file written");
        // Never shut the server down and never detach the stream: the parent
        // kills this process abruptly so only what reached SQLite survives.
        tokio::time::sleep(Duration::from_secs(120)).await;
    });
}

struct CrashReady {
    credential: String,
    worker_id: String,
    child_fence_epoch: u64,
    job_id: String,
    attempt_id: String,
    attempt_no: u32,
}

async fn run_killed_child_scenario(stage: &str) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let ready_path = dir.path().join("ready.json");
    let marker = dir.path().join("marker.txt");
    let fixture_log = dir.path().join("fixture.log");
    let child_output = dir.path().join("child-output.log");
    let output = std::fs::File::create(&child_output).expect("create child output log");
    let output_err = output.try_clone().expect("clone child output handle");
    let mut command =
        std::process::Command::new(std::env::current_exe().expect("current test executable"));
    command
        .args(["--exact", "crash_fixture_child", "--ignored", "--nocapture"])
        .env("PA_GRPC_PERSIST_CRASH_CHILD", "1")
        .env("PA_GRPC_PERSIST_CRASH_DB", &db)
        .env("PA_GRPC_PERSIST_CRASH_READY", &ready_path)
        .env("PA_GRPC_PERSIST_CRASH_LOG", &fixture_log)
        .env("PA_GRPC_PERSIST_CRASH_STAGE", stage)
        .stdout(std::process::Stdio::from(output))
        .stderr(std::process::Stdio::from(output_err));
    let mut child = command.spawn().expect("spawn crash fixture child process");
    let diagnostics = || {
        format!(
            "fixture progress log:\n{}\nchild output:\n{}",
            std::fs::read_to_string(&fixture_log).unwrap_or_else(|_| "<none>".to_owned()),
            std::fs::read_to_string(&child_output).unwrap_or_else(|_| "<none>".to_owned()),
        )
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        if ready_path.exists() {
            break;
        }
        if let Some(status) = child.try_wait().expect("poll crash fixture child") {
            panic!(
                "crash fixture child exited before reaching stage {stage}: {status}\n{}",
                diagnostics()
            );
        }
        if tokio::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "crash fixture did not reach stage {stage} within 120s\n{}",
                diagnostics()
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&ready_path).expect("read crash fixture ready json"))
            .expect("parse crash fixture ready json");
    let ready = CrashReady {
        credential: value["credential"]
            .as_str()
            .expect("ready credential")
            .to_owned(),
        worker_id: value["worker_id"]
            .as_str()
            .expect("ready worker_id")
            .to_owned(),
        child_fence_epoch: value["child_fence_epoch"]
            .as_u64()
            .expect("ready child_fence_epoch"),
        job_id: value["job_id"].as_str().expect("ready job_id").to_owned(),
        attempt_id: value["attempt_id"]
            .as_str()
            .expect("ready attempt_id")
            .to_owned(),
        attempt_no: u32::try_from(value["attempt_no"].as_u64().expect("ready attempt_no"))
            .expect("attempt_no fits u32"),
    };
    if stage == "running" {
        child.kill().expect("kill crash fixture child");
        let status = child.wait().expect("reap crash fixture child");
        assert!(
            !status.success(),
            "crash fixture must be killed, not exit cleanly"
        );
    } else {
        // The start_sent fixture is equally abrupt: SIGKILL/terminate.
        child.kill().expect("kill crash fixture child");
        let status = child.wait().expect("reap crash fixture child");
        assert!(
            !status.success(),
            "crash fixture must be killed, not exit cleanly"
        );
    }
    assert!(
        !marker.exists(),
        "fixture must not have executed the marker command before the crash"
    );
    assert_eq!(ready.worker_id, "worker-crash");

    // Reopen from the WAL-recovered database in the parent test process.
    let mut brain = start_durable(&db, BrainGrpcConfig::new()).await;
    let reopened_epoch = brain.handle().fence_epoch().await;
    assert_eq!(
        reopened_epoch,
        ready.child_fence_epoch + 1,
        "restart advances the persisted epoch"
    );
    assert!(brain.handle().online_workers().await.is_empty());
    let recovered = brain
        .handle()
        .attempt(&ready.job_id)
        .await
        .expect("attempt survives process kill");
    assert_eq!(recovered.state, AttemptState::Terminal);
    assert_eq!(
        recovered.terminal,
        Some(TerminalOutcome::Unknown {
            reason: UnknownReason::BrainEpochSuperseded
        }),
        "a {stage} attempt whose start may have been sent must recover as Unknown"
    );
    let snapshot = brain.handle().worker_snapshot(&ready.worker_id).await;
    assert_eq!(snapshot.in_flight_job, None);
    assert!(
        snapshot.queued_jobs.is_empty(),
        "an attempt whose start may have been sent is never requeued"
    );

    // Reconnect the real worker with the persisted credential. It must not be
    // sent a duplicate dispatch/start for the uncertain attempt.
    let runner = connect_worker(
        WorkerGrpcRunnerConfig::new(brain.url(), "reconnect-instance")
            .with_worker_id(&ready.worker_id)
            .with_credential(&ready.credential),
    )
    .await;
    assert_eq!(runner.worker_id(), ready.worker_id);
    assert!(!runner.credential_was_issued());
    assert_eq!(runner.credential(), Some(ready.credential.as_str()));
    let worker = TestWorker::spawn(runner);
    assert!(
        brain
            .handle()
            .wait_until_online(&ready.worker_id, WAIT)
            .await
    );
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(
        !marker.exists(),
        "reconnect must not replay the uncertain command"
    );
    let unchanged = brain
        .handle()
        .attempt(&ready.job_id)
        .await
        .expect("attempt after reconnect");
    assert_eq!(unchanged.state, AttemptState::Terminal);
    assert_eq!(
        unchanged.terminal,
        Some(TerminalOutcome::Unknown {
            reason: UnknownReason::BrainEpochSuperseded
        })
    );

    // A brand new job on the same reconnected worker still runs exactly once,
    // proving the channel is healthy and that only the uncertain job was fenced.
    brain
        .handle()
        .enqueue_job(JobSpec::new(
            "job-after-crash",
            &ready.worker_id,
            "marker",
            marker_command("ran", &marker),
            10_000,
        ))
        .await
        .expect("enqueue fresh job after crash recovery");
    let completed = brain
        .handle()
        .wait_for_terminal("job-after-crash", WAIT)
        .await
        .expect("fresh job terminal");
    assert!(matches!(
        completed.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    let report = worker.stop().await;
    assert_eq!(report.exit, WorkerRunExit::Shutdown);
    assert_eq!(
        report.jobs_started, 1,
        "only the fresh job may start; the crashed attempt is never re-dispatched"
    );
    assert_eq!(report.jobs_completed, 1);
    let contents = std::fs::read_to_string(&marker).expect("marker file after fresh job");
    assert_eq!(
        contents.lines().collect::<Vec<_>>(),
        vec!["ran"],
        "the uncertain command never ran and the fresh job ran exactly once"
    );
    wait_until_offline(brain.handle(), &ready.worker_id).await;

    // Frames from the old incarnation (old epoch / old attempt identity) are
    // rejected and cannot mutate the recovered terminal state.
    let (tx, mut stream) = raw_attach(brain.addr).await;
    tx.send(hello_with(
        &ready.worker_id,
        "stale-epoch-instance",
        pb::hello::Auth::Credential(ready.credential.clone()),
    ))
    .await
    .expect("send stale-epoch Hello");
    let ack = match next_body(&mut stream).await {
        BrainBody::RegisterAck(ack) => ack,
        _ => panic!("expected RegisterAck for stale-epoch probe"),
    };
    assert_eq!(ack.fence_epoch, reopened_epoch);
    tx.send(worker_msg(WorkerBody::JobAccepted(pb::JobAccepted {
        job_id: ready.job_id.clone(),
        attempt_id: ready.attempt_id.clone(),
        attempt_no: ready.attempt_no,
        fence_epoch: ready.child_fence_epoch,
        worker_id: ready.worker_id.clone(),
    })))
    .await
    .expect("send stale JobAccepted");
    match next_body(&mut stream).await {
        BrainBody::Error(error) => assert_eq!(error.code, "ROUTING_REJECTED"),
        _ => panic!("expected ROUTING_REJECTED for a stale-epoch JobAccepted"),
    }
    let final_attempt = brain
        .handle()
        .attempt(&ready.job_id)
        .await
        .expect("attempt after stale frame");
    assert_eq!(final_attempt.state, AttemptState::Terminal);
    assert_eq!(
        final_attempt.terminal,
        Some(TerminalOutcome::Unknown {
            reason: UnknownReason::BrainEpochSuperseded
        })
    );
    drop(tx);
    drop(stream);
    wait_until_offline(brain.handle(), &ready.worker_id).await;
    brain.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn running_attempt_recovers_unknown_after_process_kill_and_never_replays() {
    run_killed_child_scenario("running").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn start_sent_attempt_recovers_unknown_after_process_kill_and_never_replays() {
    run_killed_child_scenario("start_sent").await;
}

// ---------------------------------------------------------------------------
// (d) credential verifier / fence / pairing single-use / auto-id survive
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn credentials_fence_pairing_and_auto_ids_survive_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let mut first = start_durable(
        &db,
        BrainGrpcConfig::new()
            .with_pairing_code("pair-d", "")
            .with_worker_credential("worker-pre", PRE_CRED),
    )
    .await;
    let first_epoch = first.handle().fence_epoch().await;

    // Auto-assigned worker id: worker-1.
    let runner1 = connect_worker(
        WorkerGrpcRunnerConfig::new(first.url(), "instance-d-1").with_pairing_code("pair-d"),
    )
    .await;
    assert_eq!(runner1.worker_id(), "worker-1");
    let cred1 = runner1
        .credential()
        .expect("pairing issued credential 1")
        .to_owned();
    let worker1 = TestWorker::spawn(runner1);
    assert!(first.handle().wait_until_online("worker-1", WAIT).await);
    let report = worker1.stop().await;
    assert_eq!(report.jobs_started, 0);
    wait_until_offline(first.handle(), "worker-1").await;

    // Pre-provisioned credential also works before restart.
    let runner_pre = connect_worker(
        WorkerGrpcRunnerConfig::new(first.url(), "instance-pre-1")
            .with_worker_id("worker-pre")
            .with_credential(PRE_CRED),
    )
    .await;
    assert_eq!(runner_pre.worker_id(), "worker-pre");
    assert!(!runner_pre.credential_was_issued());
    let worker_pre = TestWorker::spawn(runner_pre);
    assert!(first.handle().wait_until_online("worker-pre", WAIT).await);
    let report = worker_pre.stop().await;
    assert_eq!(report.jobs_started, 0);
    wait_until_offline(first.handle(), "worker-pre").await;
    first.stop().await;

    // Reopen: the SAME consumed pairing code is supplied again plus a new one,
    // and the pre-provisioned credential is NOT supplied again.
    let mut second = start_durable(
        &db,
        BrainGrpcConfig::new()
            .with_pairing_code("pair-d", "")
            .with_pairing_code("pair-d-new", ""),
    )
    .await;
    assert_eq!(second.handle().fence_epoch().await, first_epoch + 1);

    // A consumed pairing code cannot be replayed after restart.
    let replay = timeout(
        WAIT,
        WorkerGrpcRunner::connect(
            WorkerGrpcRunnerConfig::new(second.url(), "instance-intruder")
                .with_pairing_code("pair-d"),
        ),
    )
    .await
    .expect("replayed pairing connect timed out");
    match replay {
        Err(WorkerGrpcError::BrainRejected { code, .. }) => {
            assert_eq!(code, "UNAUTHENTICATED");
        }
        Ok(runner) => panic!(
            "consumed pairing code must not authenticate after restart; got worker {:?}",
            runner.worker_id()
        ),
        Err(other) => panic!("expected BrainRejected UNAUTHENTICATED, got {other:?}"),
    }

    // A fresh auto pairing continues the persisted id counter (worker-2, not
    // a reused worker-1), even though the counter was only in-process state.
    let runner2 = connect_worker(
        WorkerGrpcRunnerConfig::new(second.url(), "instance-d-2").with_pairing_code("pair-d-new"),
    )
    .await;
    assert_eq!(
        runner2.worker_id(),
        "worker-2",
        "auto-assigned worker ids must not be reused after a restart"
    );
    let cred2 = runner2
        .credential()
        .expect("new pairing issued credential 2")
        .to_owned();
    let worker2 = TestWorker::spawn(runner2);
    assert!(second.handle().wait_until_online("worker-2", WAIT).await);
    let report = worker2.stop().await;
    assert_eq!(report.jobs_started, 0);
    wait_until_offline(second.handle(), "worker-2").await;

    // Issued credential for worker-1 still authenticates (config no longer
    // contains any credential entry for it).
    let runner_old = connect_worker(
        WorkerGrpcRunnerConfig::new(second.url(), "instance-d-3")
            .with_worker_id("worker-1")
            .with_credential(&cred1),
    )
    .await;
    assert_eq!(runner_old.worker_id(), "worker-1");
    assert!(!runner_old.credential_was_issued());
    assert_eq!(runner_old.credential(), Some(cred1.as_str()));
    let worker_old = TestWorker::spawn(runner_old);
    assert!(second.handle().wait_until_online("worker-1", WAIT).await);
    let report = worker_old.stop().await;
    assert_eq!(report.jobs_started, 0);
    wait_until_offline(second.handle(), "worker-1").await;

    // The same credential for a different worker id is not accepted.
    let wrong_worker = timeout(
        WAIT,
        WorkerGrpcRunner::connect(
            WorkerGrpcRunnerConfig::new(second.url(), "instance-wrong")
                .with_worker_id("worker-2")
                .with_credential(&cred1),
        ),
    )
    .await
    .expect("wrong-worker connect timed out");
    match wrong_worker {
        Err(WorkerGrpcError::BrainRejected { code, .. }) => assert_eq!(code, "UNAUTHENTICATED"),
        Ok(runner) => panic!(
            "credential must not authenticate another worker: {}",
            runner.worker_id()
        ),
        Err(other) => panic!("expected BrainRejected UNAUTHENTICATED, got {other:?}"),
    }

    // A random unknown credential is rejected.
    let unknown = timeout(
        WAIT,
        WorkerGrpcRunner::connect(
            WorkerGrpcRunnerConfig::new(second.url(), "instance-unknown")
                .with_worker_id("worker-1")
                .with_credential("not-a-credential-0123456789abcdef"),
        ),
    )
    .await
    .expect("unknown-credential connect timed out");
    match unknown {
        Err(WorkerGrpcError::BrainRejected { code, .. }) => assert_eq!(code, "UNAUTHENTICATED"),
        Ok(runner) => panic!("unknown credential accepted for {}", runner.worker_id()),
        Err(other) => panic!("expected BrainRejected UNAUTHENTICATED, got {other:?}"),
    }

    // The pre-provisioned credential persisted from the first open (not from
    // config2) still authenticates its original worker.
    let runner_pre2 = connect_worker(
        WorkerGrpcRunnerConfig::new(second.url(), "instance-pre-2")
            .with_worker_id("worker-pre")
            .with_credential(PRE_CRED),
    )
    .await;
    assert_eq!(runner_pre2.worker_id(), "worker-pre");
    assert!(!runner_pre2.credential_was_issued());
    let worker_pre2 = TestWorker::spawn(runner_pre2);
    assert!(second.handle().wait_until_online("worker-pre", WAIT).await);
    let report = worker_pre2.stop().await;
    assert_eq!(report.jobs_started, 0);
    wait_until_offline(second.handle(), "worker-pre").await;
    second.stop().await;

    // Neither pairing codes nor plaintext credentials ever reach the database.
    assert_no_plaintext_in_db_files(
        dir.path(),
        &[
            cred1.as_str(),
            cred2.as_str(),
            PRE_CRED,
            "pair-d",
            "pair-d-new",
        ],
    );
}

// ---------------------------------------------------------------------------
// (e) artifact uploaded before restart can back a JobResult after restart
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn artifact_uploaded_before_restart_backs_job_result_after_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("brain.sqlite3");
    let limits = artifact_limits();
    let mut first = start_durable(
        &db,
        BrainGrpcConfig::new()
            .with_pairing_code("pair-e", "worker-e")
            .with_artifact_limits(limits),
    )
    .await;
    let first_epoch = first.handle().fence_epoch().await;
    let (tx, mut stream) = raw_attach(first.addr).await;
    tx.send(hello_with(
        "worker-e",
        "instance-e-1",
        pb::hello::Auth::PairingCode("pair-e".to_owned()),
    ))
    .await
    .expect("send Hello");
    let ack = match next_body(&mut stream).await {
        BrainBody::RegisterAck(ack) => ack,
        _ => panic!("expected RegisterAck"),
    };
    assert_eq!(ack.worker_id, "worker-e");
    let credential = ack.credential.clone().expect("pairing issues a credential");

    first
        .handle()
        .enqueue_job(JobSpec::new(
            "job-art-upload",
            "worker-e",
            "artifact",
            "{}",
            10_000,
        ))
        .await
        .expect("enqueue artifact upload job");
    let dispatch = match next_body(&mut stream).await {
        BrainBody::JobDispatch(dispatch) => dispatch,
        _ => panic!("expected JobDispatch"),
    };
    let start = accept_and_start_raw(&tx, &mut stream, "worker-e", &dispatch).await;
    send_job_started(&tx, "worker-e", &start).await;
    first
        .handle()
        .wait_for_state("job-art-upload", AttemptState::Running, WAIT)
        .await
        .expect("job-art-upload Running");
    let data = b"artifact-that-outlives-the-brain-restart-0123456789".to_vec();
    let artifact = upload_artifact_raw(
        &tx,
        &mut stream,
        "worker-e",
        &start.job_id,
        &start.attempt_id,
        start.attempt_no,
        start.fence_epoch,
        "artifact-e",
        &data,
    )
    .await;
    // Deliberately never send a JobResult before the restart.
    drop(tx);
    drop(stream);
    wait_until_offline(first.handle(), "worker-e").await;
    first.stop().await;

    let mut second = start_durable(&db, BrainGrpcConfig::new().with_artifact_limits(limits)).await;
    let second_epoch = second.handle().fence_epoch().await;
    assert_eq!(second_epoch, first_epoch + 1);
    let old_attempt = second
        .handle()
        .attempt("job-art-upload")
        .await
        .expect("old attempt persisted");
    assert_eq!(old_attempt.state, AttemptState::Terminal);
    assert!(
        matches!(old_attempt.terminal, Some(TerminalOutcome::Unknown { .. })),
        "an attempt without a persisted terminal result must not be Completed/Queued"
    );
    let stored = second
        .handle()
        .stored_artifact("artifact-e")
        .await
        .expect("artifact survived restart");
    assert_eq!(stored.bytes, data);
    assert_eq!(stored.reference, artifact);
    assert_eq!(stored.worker_id, "worker-e");

    // A new-epoch attempt on the persisted worker may reference the artifact
    // uploaded before the restart.
    let (tx2, mut stream2) = raw_attach(second.addr).await;
    tx2.send(hello_with(
        "worker-e",
        "instance-e-2",
        pb::hello::Auth::Credential(credential.clone()),
    ))
    .await
    .expect("send Hello after restart");
    let ack2 = match next_body(&mut stream2).await {
        BrainBody::RegisterAck(ack) => ack,
        _ => panic!("expected RegisterAck after restart"),
    };
    assert_eq!(ack2.worker_id, "worker-e");
    assert!(ack2.credential.is_none());
    assert_eq!(ack2.fence_epoch, second_epoch);
    second
        .handle()
        .enqueue_job(JobSpec::new(
            "job-art-after-restart",
            "worker-e",
            "artifact",
            "{}",
            10_000,
        ))
        .await
        .expect("enqueue job-art-after-restart");
    let dispatch2 = match next_body(&mut stream2).await {
        BrainBody::JobDispatch(dispatch) => dispatch,
        _ => panic!("expected JobDispatch after restart"),
    };
    assert_eq!(dispatch2.job_id, "job-art-after-restart");
    assert_eq!(dispatch2.fence_epoch, second_epoch);
    let start2 = accept_and_start_raw(&tx2, &mut stream2, "worker-e", &dispatch2).await;
    send_job_started(&tx2, "worker-e", &start2).await;
    second
        .handle()
        .wait_for_state("job-art-after-restart", AttemptState::Running, WAIT)
        .await
        .expect("job-art-after-restart Running");
    tx2.send(worker_msg(WorkerBody::JobResult(pb::JobResult {
        job_id: start2.job_id.clone(),
        attempt_id: start2.attempt_id.clone(),
        attempt_no: start2.attempt_no,
        fence_epoch: start2.fence_epoch,
        worker_id: "worker-e".to_owned(),
        start_token: start2.start_token,
        terminal_id: "terminal-e-after".to_owned(),
        payload: Some(pb::job_result::Payload::Artifact(stored.reference.clone())),
    })))
    .await
    .expect("send artifact-backed JobResult after restart");
    let terminal = second
        .handle()
        .wait_for_terminal("job-art-after-restart", WAIT)
        .await
        .expect("job-art-after-restart terminal");
    assert_eq!(
        terminal.terminal,
        Some(TerminalOutcome::Completed {
            terminal_id: "terminal-e-after".to_owned()
        }),
        "a persisted artifact can back a JobResult in the new epoch"
    );
    assert_eq!(
        second
            .handle()
            .attempt("job-art-upload")
            .await
            .expect("old attempt still present")
            .terminal,
        old_attempt.terminal,
        "the old attempt stays Unknown; it is never revived by the new result"
    );
    assert_eq!(
        second
            .handle()
            .stored_artifact("artifact-e")
            .await
            .expect("artifact still stored")
            .bytes,
        data
    );
    drop(tx2);
    drop(stream2);
    wait_until_offline(second.handle(), "worker-e").await;
    second.stop().await;

    // The artifact-backed Completed outcome itself survives one more reopen.
    let mut third = start_durable(&db, BrainGrpcConfig::new().with_artifact_limits(limits)).await;
    assert_eq!(third.handle().fence_epoch().await, second_epoch + 1);
    let final_attempt = third
        .handle()
        .attempt("job-art-after-restart")
        .await
        .expect("artifact-backed outcome persisted");
    assert_eq!(
        final_attempt.terminal,
        Some(TerminalOutcome::Completed {
            terminal_id: "terminal-e-after".to_owned()
        })
    );
    assert_eq!(
        third
            .handle()
            .stored_artifact("artifact-e")
            .await
            .expect("artifact after third open")
            .bytes,
        data
    );
    let retained_cross_epoch = final_attempt
        .result
        .as_ref()
        .expect("the consuming new-epoch result was retained");
    assert_eq!(retained_cross_epoch.job_id, "job-art-after-restart");
    assert_eq!(retained_cross_epoch.attempt_id, start2.attempt_id);
    assert_eq!(retained_cross_epoch.fence_epoch, second_epoch);
    assert_eq!(
        third
            .handle()
            .resolved_job_result("job-art-after-restart")
            .await,
        Ok(ResolvedJobResult::Artifact {
            record: retained_cross_epoch.clone(),
            content_type: "application/octet-stream".to_owned(),
            bytes: data.clone(),
            upload: ArtifactUploadProvenance {
                upload_id: "upload-artifact-e".to_owned(),
                job_id: "job-art-upload".to_owned(),
                attempt_id: start.attempt_id.clone(),
                attempt_no: start.attempt_no,
                fence_epoch: start.fence_epoch,
            },
        }),
        "a legally reused persisted artifact resolves after another reopen; its upload provenance stays tied to the original superseded attempt, not the consuming new-epoch job"
    );
    third.stop().await;
}

// ---------------------------------------------------------------------------
// (f) fresh database compatibility and clean rejection of corrupt state
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incompatible_corrupt_and_foreign_schema_are_rejected_cleanly() {
    let dir = tempfile::tempdir().expect("tempdir");

    // In-memory constructor rejects a state path instead of silently dropping it.
    let never_created = dir.path().join("never-created.sqlite3");
    match BrainGrpcServer::new(
        BrainState::new(7),
        BrainGrpcConfig::new().with_state_path(&never_created),
    ) {
        Err(WorkerGrpcError::InvalidConfig(message)) => {
            assert!(
                message.contains("in-memory only"),
                "unexpected message: {message}"
            );
        }
        Ok(_) => panic!("BrainGrpcServer::new must reject a state_path config"),
        Err(other) => panic!("expected InvalidConfig, got {other:?}"),
    }
    assert!(
        !never_created.exists(),
        "a rejected in-memory construction must not create a durable file"
    );
    // Durable constructor requires an explicit state path.
    match BrainGrpcServer::open(BrainGrpcConfig::new()).await {
        Err(WorkerGrpcError::InvalidConfig(message)) => {
            assert!(
                message.contains("with_state_path"),
                "unexpected message: {message}"
            );
        }
        Ok(_) => panic!("BrainGrpcServer::open without a path must fail"),
        Err(other) => panic!("expected InvalidConfig, got {other:?}"),
    }
    // The default in-memory runtime is unchanged and still constructs.
    let memory = BrainGrpcServer::new(BrainState::new(7), BrainGrpcConfig::new())
        .expect("in-memory Brain still constructs");
    assert_eq!(memory.handle().fence_epoch().await, 7);

    // A fresh SQLite file starts at persisted epoch 0 and opens at epoch 1;
    // queued work survives a graceful restart in the same path.
    let fresh = dir.path().join("fresh.sqlite3");
    let mut first = start_durable(&fresh, BrainGrpcConfig::new()).await;
    assert_eq!(first.handle().fence_epoch().await, 1);
    first
        .handle()
        .enqueue_job(JobSpec::new(
            "job-fresh",
            "worker-nowhere",
            "echo",
            "{}",
            10_000,
        ))
        .await
        .expect("enqueue on fresh durable brain");
    assert_eq!(
        first
            .handle()
            .attempt("job-fresh")
            .await
            .expect("persisted fresh attempt")
            .state,
        AttemptState::Queued
    );
    first.stop().await;
    let mut second = start_durable(&fresh, BrainGrpcConfig::new()).await;
    assert_eq!(second.handle().fence_epoch().await, 2);
    assert_eq!(
        second
            .handle()
            .attempt("job-fresh")
            .await
            .expect("queued job survives reopen")
            .state,
        AttemptState::Queued
    );
    second.stop().await;

    // Garbage bytes in the database file are reported as a persistence error.
    let garbage = dir.path().join("garbage.sqlite3");
    std::fs::write(&garbage, vec![0xABu8; 4096]).expect("write garbage file");
    match BrainGrpcServer::open(BrainGrpcConfig::new().with_state_path(&garbage)).await {
        Err(WorkerGrpcError::Persistence(message)) => {
            assert!(!message.is_empty(), "persistence error must carry a reason");
        }
        Ok(_) => panic!("a garbage database must be rejected"),
        Err(other) => panic!("expected Persistence error for garbage, got {other:?}"),
    }

    // A foreign/newer PRAGMA user_version is rejected, never migrated or reset.
    let future = dir.path().join("future.sqlite3");
    {
        let pool = open_test_sqlite(&future).await;
        sqlx::query("PRAGMA user_version = 99")
            .execute(&pool)
            .await
            .expect("set future schema version");
        pool.close().await;
    }
    match BrainGrpcServer::open(BrainGrpcConfig::new().with_state_path(&future)).await {
        Err(WorkerGrpcError::Persistence(message)) => {
            assert!(
                message.contains("unsupported durable state schema version 99"),
                "unexpected message: {message}"
            );
        }
        Ok(_) => panic!("a future schema version must be rejected"),
        Err(other) => panic!("expected Persistence error for future schema, got {other:?}"),
    }

    // Version 1 without the required tables is an incomplete/corrupt schema.
    let incomplete = dir.path().join("incomplete.sqlite3");
    {
        let pool = open_test_sqlite(&incomplete).await;
        sqlx::query("PRAGMA user_version = 1")
            .execute(&pool)
            .await
            .expect("set schema version 1 without tables");
        pool.close().await;
    }
    match BrainGrpcServer::open(BrainGrpcConfig::new().with_state_path(&incomplete)).await {
        Err(WorkerGrpcError::Persistence(message)) => {
            assert!(
                message.contains("missing required table"),
                "unexpected message: {message}"
            );
        }
        Ok(_) => panic!("an incomplete schema must be rejected"),
        Err(other) => panic!("expected Persistence error for incomplete schema, got {other:?}"),
    }

    // A structurally valid database with a corrupted snapshot JSON is rejected.
    let corrupt_snapshot = dir.path().join("corrupt-snapshot.sqlite3");
    {
        let server = BrainGrpcServer::open_durable(&corrupt_snapshot, BrainGrpcConfig::new())
            .await
            .expect("create valid durable database");
        drop(server);
    }
    {
        let pool = open_test_sqlite(&corrupt_snapshot).await;
        sqlx::query("UPDATE brain_state SET snapshot = '{not valid snapshot json' WHERE id = 1")
            .execute(&pool)
            .await
            .expect("corrupt snapshot JSON");
        pool.close().await;
    }
    match BrainGrpcServer::open_durable(&corrupt_snapshot, BrainGrpcConfig::new()).await {
        Err(WorkerGrpcError::Persistence(message)) => {
            assert!(
                message.contains("parse durable brain_state snapshot"),
                "unexpected message: {message}"
            );
        }
        Ok(_) => panic!("a corrupt snapshot must be rejected"),
        Err(other) => panic!("expected Persistence error for corrupt snapshot, got {other:?}"),
    }
}
