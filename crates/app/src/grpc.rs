//! Worker 双向 gRPC。只接受已经通过环回地址检查的绑定。
#![allow(clippy::result_large_err)]

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;

use personal_agent_common::Uuid;
use personal_agent_runtime::{AgentRuntime, WorkerHello, WorkerJobView};
use tokio::sync::{mpsc, Mutex};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

pub mod worker_pb {
    tonic::include_proto!("personal_agent.worker.v1");
}

use worker_pb::worker_service_server::{WorkerService, WorkerServiceServer};
use worker_pb::{
    server_frame, worker_frame, ArtifactAck, Error, HeartbeatAck, JobCancel, JobDispatch,
    RegisterAck, ServerFrame, WorkerFrame,
};

pub struct WorkerTlsFiles {
    pub cert_path: String,
    pub key_path: String,
}

/// Serializes Worker Hello admission with session registration and assigns a
/// monotonic generation. The map keys are worker ids; values are generations.
#[derive(Debug, Default)]
struct WorkerSessions {
    next_generation: u64,
    current: HashMap<Uuid, u64>,
}

impl WorkerSessions {
    fn register(&mut self, worker_id: Uuid) -> u64 {
        self.next_generation = self.next_generation.wrapping_add(1);
        let generation = self.next_generation;
        self.current.insert(worker_id, generation);
        generation
    }
}

/// Only the newest admitted connection for a worker may mark it offline.
/// A stale stream that ends after a credential reconnect is ignored: its
/// delayed disconnect must not clobber the replacement session.
async fn retire_worker_session(
    runtime: &AgentRuntime,
    sessions: &Mutex<WorkerSessions>,
    worker_id: Uuid,
    generation: u64,
) {
    // Hold the admission lock across disconnect so a new Hello cannot register
    // between the generation check and the offline write.
    let mut current = sessions.lock().await;
    if current.current.get(&worker_id).copied() != Some(generation) {
        return;
    }
    let _ = runtime.worker_disconnected(worker_id).await;
    current.current.remove(&worker_id);
}

pub async fn serve(
    bind: SocketAddr,
    runtime: AgentRuntime,
    tls: Option<WorkerTlsFiles>,
) -> anyhow::Result<SocketAddr> {
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let local = listener.local_addr()?;
    if let Ok(path) = std::env::var("PA_WORKER_ADDR_FILE") {
        std::fs::write(path, local.to_string())?;
    }
    tracing::info!(address = %local, tls = tls.is_some(), "worker_grpc_listening");
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let mut builder = tonic::transport::Server::builder();
    if let Some(files) = tls {
        let cert = tokio::fs::read(&files.cert_path)
            .await
            .map_err(|_| anyhow::anyhow!("无法读取 Worker TLS 证书"))?;
        let key = tokio::fs::read(&files.key_path)
            .await
            .map_err(|_| anyhow::anyhow!("无法读取 Worker TLS 私钥"))?;
        let identity = tonic::transport::Identity::from_pem(cert, key);
        builder = builder
            .tls_config(tonic::transport::ServerTlsConfig::new().identity(identity))
            .map_err(|err| anyhow::anyhow!("Worker TLS 配置无效：{err}"))?;
    }
    let worker_sessions = Arc::new(Mutex::new(WorkerSessions::default()));
    tokio::spawn(async move {
        if let Err(err) = builder
            .add_service(WorkerServiceServer::new(WorkerGrpc {
                runtime,
                worker_sessions,
            }))
            .serve_with_incoming(incoming)
            .await
        {
            tracing::warn!(error = %err, "Worker gRPC 已退出");
        }
    });
    Ok(local)
}

struct WorkerGrpc {
    runtime: AgentRuntime,
    worker_sessions: Arc<Mutex<WorkerSessions>>,
}

#[tonic::async_trait]
impl WorkerService for WorkerGrpc {
    type AttachStream = ReceiverStream<Result<ServerFrame, Status>>;

    async fn attach(
        &self,
        request: Request<Streaming<WorkerFrame>>,
    ) -> Result<Response<Self::AttachStream>, Status> {
        let mut inbound = request.into_inner();
        let first = inbound
            .message()
            .await
            .map_err(|err| Status::internal(err.to_string()))?
            .ok_or_else(|| Status::unauthenticated("需要先发送 Hello"))?;
        let hello = match first.body {
            Some(worker_frame::Body::Hello(hello)) => hello,
            _ => return Err(Status::invalid_argument("第一帧必须是 Hello")),
        };
        let mut sessions = self.worker_sessions.lock().await;
        let session = self
            .runtime
            .accept_worker_hello(WorkerHello {
                pairing_code: hello.pairing_code,
                worker_id: hello.worker_id,
                credential: hello.credential,
                name: hello.name,
                platform: hello.platform,
                version: hello.version,
                capabilities: hello.capabilities,
            })
            .await
            .map_err(status_from_app)?;
        let generation = sessions.register(session.worker_id);
        drop(sessions);
        let (tx, rx) = mpsc::channel(32);
        let runtime = self.runtime.clone();
        let worker_sessions = Arc::clone(&self.worker_sessions);
        let worker_id = session.worker_id;
        let credential = session.credential;
        let credential_hash = session.credential_hash;
        tokio::spawn(async move {
            let ack = ServerFrame {
                body: Some(server_frame::Body::RegisterAck(RegisterAck {
                    worker_id: worker_id.to_string(),
                    credential,
                })),
            };
            if tx.send(Ok(ack)).await.is_err() {
                retire_worker_session(&runtime, &worker_sessions, worker_id, generation).await;
                return;
            }
            let notify = runtime.job_notify();
            // 通知未来要留着。循环里每次重新 `notified()` 再丢掉，会把已经到来的许可清掉。
            let mut job_notice = std::pin::pin!(notify.notified());
            let mut cancels_sent = HashSet::new();
            if let Err(err) = dispatch_updates(
                &runtime,
                worker_id,
                &credential_hash,
                &mut cancels_sent,
                &tx,
            )
            .await
            {
                if fatal_worker_error(&err) {
                    let _ = tx
                        .send(Ok(error_frame(status_from_app(err).message())))
                        .await;
                    retire_worker_session(&runtime, &worker_sessions, worker_id, generation).await;
                    return;
                }
                tracing::warn!(error = %err, "领取 Worker 任务失败");
            }
            loop {
                tokio::select! {
                    // 先读 Worker 的结果。通知一直处于就绪时，不能把回传的页面堵在半路上。
                    biased;
                    incoming = inbound.message() => {
                        match incoming {
                            Ok(Some(frame)) => {
                                if let Err(err) = handle_frame(&runtime, worker_id, &credential_hash, frame, &tx).await {
                                    let _ = tx.send(Ok(error_frame(&err.to_string()))).await;
                                    break;
                                }
                            }
                            _ => break,
                        }
                    }
                    _ = &mut job_notice => {
                        job_notice.set(notify.notified());
                        if let Err(err) = dispatch_updates(&runtime, worker_id, &credential_hash, &mut cancels_sent, &tx).await {
                            if fatal_worker_error(&err) {
                                let _ = tx.send(Ok(error_frame(&err.to_string()))).await;
                                break;
                            }
                            tracing::warn!(error = %err, "领取 Worker 任务失败");
                        }
                    }
                }
            }
            retire_worker_session(&runtime, &worker_sessions, worker_id, generation).await;
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

async fn handle_frame(
    runtime: &AgentRuntime,
    worker_id: personal_agent_common::Uuid,
    credential_hash: &str,
    frame: WorkerFrame,
    tx: &mpsc::Sender<Result<ServerFrame, Status>>,
) -> Result<(), personal_agent_common::AppError> {
    ensure_credential(runtime, worker_id, credential_hash).await?;
    match frame.body {
        Some(worker_frame::Body::Heartbeat(_)) => {
            runtime.worker_heartbeat(worker_id).await?;
            let _ = tx
                .send(Ok(ServerFrame {
                    body: Some(server_frame::Body::HeartbeatAck(HeartbeatAck {
                        server_time_ms: personal_agent_common::now_ms(),
                    })),
                }))
                .await;
        }
        Some(worker_frame::Body::JobAccepted(body)) => {
            let job_id = parse_job(&body.job_id)?;
            runtime.note_worker_job(worker_id, job_id, false).await?;
        }
        Some(worker_frame::Body::JobStarted(body)) => {
            let job_id = parse_job(&body.job_id)?;
            runtime.note_worker_job(worker_id, job_id, true).await?;
        }
        Some(worker_frame::Body::JobResult(body)) => {
            let job_id = parse_job(&body.job_id)?;
            runtime
                .complete_worker_job(worker_id, job_id, &body.result_json)
                .await?;
        }
        Some(worker_frame::Body::JobFailed(body)) => {
            let job_id = parse_job(&body.job_id)?;
            runtime
                .fail_worker_job(worker_id, job_id, &body.message)
                .await?;
        }
        Some(worker_frame::Body::JobCancelled(body)) => {
            let job_id = parse_job(&body.job_id)?;
            runtime.acknowledge_worker_cancel(worker_id, job_id).await?;
        }
        Some(worker_frame::Body::ArtifactUpload(body)) => {
            let job_id = parse_job(&body.job_id)?;
            if runtime.worker_job_status(worker_id, job_id).await? == "cancelled" {
                return Ok(());
            }
            let artifact = runtime
                .accept_worker_artifact(
                    worker_id,
                    job_id,
                    &body.filename,
                    &body.mime_type,
                    &body.content,
                )
                .await?;
            let _ = tx
                .send(Ok(ServerFrame {
                    body: Some(server_frame::Body::ArtifactAck(ArtifactAck {
                        job_id: body.job_id,
                        artifact_id: artifact.id.to_string(),
                        content_hash: artifact.content_hash,
                    })),
                }))
                .await;
        }
        _ => {
            return Err(personal_agent_common::AppError::Validation {
                message: "不支持的 Worker 帧".into(),
            });
        }
    }
    Ok(())
}

async fn dispatch_updates(
    runtime: &AgentRuntime,
    worker_id: personal_agent_common::Uuid,
    credential_hash: &str,
    cancels_sent: &mut HashSet<personal_agent_common::Uuid>,
    tx: &mpsc::Sender<Result<ServerFrame, Status>>,
) -> Result<(), personal_agent_common::AppError> {
    ensure_credential(runtime, worker_id, credential_hash).await?;
    let jobs = runtime.claim_worker_jobs(worker_id).await?;
    for job in jobs {
        if tx.send(Ok(dispatch_frame(&job))).await.is_err() {
            return Ok(());
        }
    }
    // 取消可能发生在 Worker 正在执行任务时；每次收到运行时通知都重新查一次，
    // 并用连接级集合去重，同一个任务只下发一次 JobCancel。
    for job in runtime.cancelled_worker_jobs(worker_id).await? {
        if !cancels_sent.insert(job.id) {
            continue;
        }
        let frame = ServerFrame {
            body: Some(server_frame::Body::JobCancel(JobCancel {
                job_id: job.id.to_string(),
            })),
        };
        if tx.send(Ok(frame)).await.is_err() {
            break;
        }
    }
    Ok(())
}

fn fatal_worker_error(err: &personal_agent_common::AppError) -> bool {
    err.code() == "PERMISSION_ERROR"
}

async fn ensure_credential(
    runtime: &AgentRuntime,
    worker_id: personal_agent_common::Uuid,
    credential_hash: &str,
) -> Result<(), personal_agent_common::AppError> {
    if runtime
        .credential_still_active(worker_id, credential_hash)
        .await?
    {
        Ok(())
    } else {
        Err(personal_agent_common::AppError::Permission {
            message: "Worker 凭据已经轮换，请用新凭据重连".into(),
        })
    }
}

fn dispatch_frame(job: &WorkerJobView) -> ServerFrame {
    ServerFrame {
        body: Some(server_frame::Body::JobDispatch(JobDispatch {
            job_id: job.id.to_string(),
            tool_name: job.tool_name.clone(),
            arguments_json: job.arguments_json.clone(),
            timeout_ms: job.timeout_ms,
        })),
    }
}

fn error_frame(message: &str) -> ServerFrame {
    ServerFrame {
        body: Some(server_frame::Body::Error(Error {
            message: message.to_string(),
        })),
    }
}

fn parse_job(value: &str) -> Result<personal_agent_common::Uuid, personal_agent_common::AppError> {
    personal_agent_common::parse_id(value)
}

fn status_from_app(err: personal_agent_common::AppError) -> Status {
    let code = err.code();
    let message = err.to_string();
    match code {
        "PERMISSION_ERROR" => Status::unauthenticated(message),
        "NOT_FOUND" => Status::not_found(message),
        "VALIDATION_ERROR" => Status::invalid_argument(message),
        "CONFLICT" => Status::already_exists(message),
        _ => Status::internal(message),
    }
}
