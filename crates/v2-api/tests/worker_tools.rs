//! Real Brain/Worker process integration for the injected Worker ToolBackend.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use futures::StreamExt;
use personal_agent_agent_loop::{
    CancelToken, ModelClient, ModelError, ModelIdentity, ModelRequest, ToolInvocation,
};
use personal_agent_engine::{
    sha256_json, ApprovalStatus, ContentPart, EffectAttempt, EffectKind, EffectStatus, Engine,
    EngineOptions, RunDriver, RunStatus, ToolBackend, ToolExecutionContext, ToolExecutionResult,
    WaitKind,
};
use personal_agent_pi_ai::{
    now_millis, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock,
    DoneReason, StopReason, ToolDefinition, Usage,
};
use personal_agent_v2_api::{
    router, V2Service, WorkerTool, WorkerToolBackend, WorkerToolEffectProbe,
};
use personal_agent_worker_v2::grpc::{
    BrainGrpcConfig, BrainGrpcServer, ExitStatusHandler, WorkerGrpcError, WorkerGrpcRunner,
    WorkerGrpcRunnerConfig, WorkerRunExit, WorkerRunReport,
};
use personal_agent_worker_v2::pb;
use personal_agent_worker_v2::pb::{
    brain_message::Body as RawBrainBody, worker_message::Body as RawWorkerBody,
};
use personal_agent_worker_v2::routing::{
    AttemptState, BrainState, JobResultPayload, TerminalOutcome,
};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tower::ServiceExt;

const WAIT: Duration = Duration::from_secs(10);

struct Brain {
    handle: personal_agent_worker_v2::grpc::BrainGrpcHandle,
    url: String,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<Result<(), WorkerGrpcError>>>,
}

impl Brain {
    async fn start(pairing_code: &str, worker_id: &str) -> Self {
        Self::start_with_state(None, pairing_code, worker_id).await
    }

    async fn start_durable(state_path: &Path, pairing_code: &str, worker_id: &str) -> Self {
        Self::start_with_state(Some(state_path), pairing_code, worker_id).await
    }

    /// In-memory Brain accepting a raw low-level gRPC Worker with a configured
    /// credential. Used to exercise protocol frames which the real OS-process
    /// runner does not currently produce (artifact-backed Completed results).
    async fn start_with_worker_credential(worker_id: &str, credential: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind raw-artifact Brain listener");
        let address = listener.local_addr().expect("Brain local address");
        let server = BrainGrpcServer::new(
            BrainState::new(23),
            BrainGrpcConfig::new().with_worker_credential(worker_id, credential),
        )
        .expect("valid raw-artifact Brain config");
        let handle = server.handle();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            server
                .serve_listener(listener, async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        Self {
            handle,
            url: format!("http://{address}"),
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    async fn start_with_state(
        state_path: Option<&Path>,
        pairing_code: &str,
        worker_id: &str,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind Brain listener");
        let address = listener.local_addr().expect("Brain local address");
        let mut config = BrainGrpcConfig::new().with_pairing_code(pairing_code, worker_id);
        let server = if let Some(path) = state_path {
            config = config.with_state_path(path);
            BrainGrpcServer::open(config)
                .await
                .expect("open durable Brain for real Worker approval test")
        } else {
            BrainGrpcServer::new(BrainState::new(23), config).expect("valid Brain config")
        };
        let handle = server.handle();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            server
                .serve_listener(listener, async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        Self {
            handle,
            url: format!("http://{address}"),
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let join = self.join.take().expect("Brain join handle");
        match timeout(WAIT, join).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => panic!("Brain stopped with error: {error:?}"),
            Ok(Err(error)) => panic!("Brain task failed: {error:?}"),
            Err(_) => panic!("Brain did not stop within {WAIT:?}"),
        }
    }
}

impl Drop for Brain {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            join.abort();
        }
    }
}

struct Worker {
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<Result<WorkerRunReport, WorkerGrpcError>>>,
}

impl Worker {
    async fn start(url: &str, pairing_code: &str, worker_id: &str) -> Self {
        let runner = timeout(
            WAIT,
            WorkerGrpcRunner::connect(
                WorkerGrpcRunnerConfig::new(url, "tools-instance-1")
                    .with_pairing_code(pairing_code)
                    .with_identity("tools-test", std::env::consts::OS, "0.1-test")
                    .with_capabilities(["echo"]),
            ),
        )
        .await
        .expect("Worker connect bounded")
        .expect("real Worker connects and pairs");
        assert_eq!(runner.worker_id(), worker_id);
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

    async fn reconnect(url: &str, worker_id: &str, credential: &str) -> Self {
        let runner = timeout(
            WAIT,
            WorkerGrpcRunner::connect(
                WorkerGrpcRunnerConfig::new(url, "tools-instance-2")
                    .with_worker_id(worker_id)
                    .with_credential(credential)
                    .with_identity("tools-test", std::env::consts::OS, "0.1-test")
                    .with_capabilities(["echo"]),
            ),
        )
        .await
        .expect("reconnecting Worker bounded")
        .expect("real Worker reconnects with its persisted issued credential");
        assert_eq!(runner.worker_id(), worker_id);
        assert!(!runner.credential_was_issued());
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

    async fn stop(mut self) -> WorkerRunReport {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let join = self.join.take().expect("Worker join handle");
        match timeout(WAIT, join).await {
            Ok(Ok(Ok(report))) => report,
            Ok(Ok(Err(error))) => panic!("Worker stopped with error: {error:?}"),
            Ok(Err(error)) => panic!("Worker task failed: {error:?}"),
            Err(_) => panic!("Worker did not stop within {WAIT:?}"),
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            join.abort();
        }
    }
}

fn definition(name: &str) -> ToolDefinition {
    ToolDefinition {
        name: name.to_owned(),
        description: "Run a harmless real OS process on one explicit Worker".to_owned(),
        parameters: json!({
            "type": "object",
            "required": ["argv"],
            "properties": {"argv": {"type": "array", "items": {"type": "string"}}}
        }),
    }
}

fn call(tool_name: &str, arguments: Value) -> ToolInvocation {
    ToolInvocation {
        turn: 1,
        tool_call_id: "worker-tool-call".to_owned(),
        tool_name: tool_name.to_owned(),
        arguments,
    }
}

fn exit_args(code: i32) -> Value {
    if cfg!(windows) {
        json!({"argv": ["cmd.exe", "/D", "/C", format!("exit {code}")]})
    } else {
        json!({"argv": ["/bin/sh", "-c", format!("exit {code}")]})
    }
}

fn long_running_args() -> Value {
    if cfg!(windows) {
        json!({"argv": ["cmd.exe", "/D", "/C", "ping -n 60 127.0.0.1 > nul"]})
    } else {
        json!({"argv": ["/bin/sh", "-c", "sleep 60"]})
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_worker_inline_success_failure_and_confirmed_cancel_reach_engine_outcomes() {
    let pairing = "pair-worker-tool-backend";
    let brain = Brain::start(pairing, "worker-tools").await;
    let worker = Worker::start(&brain.url, pairing, "worker-tools").await;
    assert!(brain.handle.wait_until_online("worker-tools", WAIT).await);

    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                "worker-tools",
                5_000,
                "policy-worker-tools-v1",
            )],
        )
        .expect("valid WorkerToolBackend"),
    );
    // This is the same coercible backend type accepted by V2Service::with_tools
    // and RunDriver::with_tools; no alternate mock ToolBackend is used here.
    let _injected: Arc<dyn ToolBackend> = backend.clone();

    // 1. A real OS process exits zero; ExitStatusHandler emits bounded inline JSON,
    //    the Brain persists it and the Engine-facing result is one text block.
    let success = backend
        .execute(&call("echo", exit_args(0)), &CancelToken::new())
        .await;
    let details = match success {
        ToolExecutionResult::Success { content, details } => {
            assert_eq!(
                content,
                vec![ContentBlock::Text {
                    text: r#"{"exit_code":0,"success":true}"#.to_owned()
                }]
            );
            details.expect("inline result metadata")
        }
        other => panic!("real Worker success mapped to {other:?}"),
    };
    assert_eq!(details["worker_id"], "worker-tools");
    assert_eq!(details["result_kind"], "inline_json");
    assert_eq!(details["content_delivered"], true);
    let success_job = details["job_id"].as_str().expect("success job id");
    let completed = brain
        .handle
        .attempt(success_job)
        .await
        .expect("success attempt");
    assert_eq!(completed.state, AttemptState::Terminal);
    assert!(matches!(
        completed.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    assert!(brain.handle.job_result(success_job).await.is_some());

    // 2. A real nonzero exit is a definitive tool failure, not Unknown/Success.
    let failed = backend
        .execute(&call("echo", exit_args(7)), &CancelToken::new())
        .await;
    match failed {
        ToolExecutionResult::Failed { message, details } => {
            assert!(message.contains("PROCESS_EXIT_NONZERO"), "{message}");
            assert!(message.contains("code 7"), "{message}");
            let details = details.expect("failure metadata");
            assert_eq!(details["worker_id"], "worker-tools");
            assert_eq!(details["failure_code"], "PROCESS_EXIT_NONZERO");
            assert_eq!(details["retryable"], false);
            let job_id = details["job_id"].as_str().expect("failed job id");
            assert_eq!(
                brain.handle.attempt(job_id).await.unwrap().terminal,
                Some(TerminalOutcome::Failed {
                    code: "PROCESS_EXIT_NONZERO".to_owned(),
                    message: "process exited with code 7".to_owned(),
                    retryable: false,
                })
            );
        }
        other => panic!("real Worker nonzero exit mapped to {other:?}"),
    }

    // 3. Cancellation is returned only after the Worker confirms the real process
    //    tree stopped; cancellation never fabricates a terminal outcome.
    let cancel = CancelToken::new();
    let signal = cancel.clone();
    let task_backend = backend.clone();
    let task = tokio::spawn(async move {
        task_backend
            .execute(&call("echo", long_running_args()), &cancel)
            .await
    });
    let deadline = Instant::now() + Duration::from_secs(6);
    let job_id = loop {
        if let Some(job_id) = brain
            .handle
            .worker_snapshot("worker-tools")
            .await
            .in_flight_job
        {
            break job_id;
        }
        assert!(
            Instant::now() < deadline,
            "real Worker did not accept the long-running job"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    brain
        .handle
        .wait_for_state(&job_id, AttemptState::Running, Duration::from_secs(6))
        .await
        .expect("real process is Running before cancel is requested");
    signal.cancel();
    let cancelled = timeout(Duration::from_secs(10), task)
        .await
        .expect("backend cancellation bounded")
        .expect("backend task joined");
    match cancelled {
        ToolExecutionResult::Cancelled { message, details } => {
            assert!(message.contains("confirmed termination"));
            let details = details.expect("cancel metadata");
            assert_eq!(details["worker_id"], "worker-tools");
            assert_eq!(details["job_id"], job_id);
        }
        other => panic!("real Worker confirmed cancel mapped to {other:?}"),
    }
    let terminal = brain
        .handle
        .attempt(&job_id)
        .await
        .expect("cancelled attempt");
    assert_eq!(terminal.state, AttemptState::Terminal);
    assert_eq!(terminal.terminal, Some(TerminalOutcome::Cancelled));
    assert!(terminal.cancel_requested);
    assert!(brain.handle.job_result(&job_id).await.is_none());

    drop(backend);
    let report = worker.stop().await;
    assert_eq!(
        report.jobs_started, 3,
        "the direct success, failure and cancelled jobs all reached the real Worker"
    );
    assert_eq!(report.jobs_completed, 1);
    assert_eq!(report.jobs_failed, 1);
    assert_eq!(report.cancellations_confirmed, 1);
    brain.stop().await;
}

// A scripted model only chooses the tool call; all approval decisions, effects,
// recovery, tool execution and results below belong to the real Engine and real
// Brain/Worker processes or their durable SQLite state.
#[derive(Debug)]
enum Script {
    Calls(Vec<ScriptedCall>),
    Text(String),
}

#[derive(Debug)]
struct ScriptedCall {
    id: String,
    name: String,
    arguments: Value,
}

struct FakeModel {
    scripts: Mutex<VecDeque<Script>>,
    requests: Mutex<Vec<ModelRequest>>,
    calls: AtomicUsize,
}

impl FakeModel {
    fn new(scripts: impl IntoIterator<Item = Script>) -> Self {
        Self {
            scripts: Mutex::new(scripts.into_iter().collect()),
            requests: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

fn base_message(stop_reason: StopReason) -> AssistantMessage {
    AssistantMessage {
        content: Vec::new(),
        api: "fake-api".into(),
        provider: "fake-provider".into(),
        model: "fake-model".into(),
        response_id: Some("resp-worker-approval".into()),
        usage: Usage {
            input_tokens: 5,
            output_tokens: 3,
            ..Usage::default()
        },
        stop_reason,
        error_message: None,
        timestamp: now_millis(),
        provider_meta: None,
    }
}

#[async_trait]
impl ModelClient for FakeModel {
    async fn stream(
        &self,
        request: ModelRequest,
        _cancel: CancelToken,
    ) -> Result<AssistantMessageEventStream, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        let script = self
            .scripts
            .lock()
            .unwrap()
            .pop_front()
            .expect("fake model script exhausted: unexpected model call");
        let start = base_message(StopReason::Stop);
        let events = match script {
            Script::Text(text) => {
                let mut done = base_message(StopReason::Stop);
                done.content.push(ContentBlock::Text { text });
                vec![
                    AssistantMessageEvent::Start { partial: start },
                    AssistantMessageEvent::Done {
                        reason: DoneReason::Stop,
                        message: done,
                    },
                ]
            }
            Script::Calls(calls) => {
                let mut done = base_message(StopReason::ToolUse);
                for call in calls {
                    done.content.push(ContentBlock::ToolCall {
                        id: call.id,
                        name: call.name,
                        arguments: call.arguments,
                    });
                }
                vec![
                    AssistantMessageEvent::Start { partial: start },
                    AssistantMessageEvent::Done {
                        reason: DoneReason::ToolUse,
                        message: done,
                    },
                ]
            }
        };
        Ok(futures::stream::iter(events).boxed())
    }

    fn model_identity(&self) -> ModelIdentity {
        ModelIdentity {
            api: "fake-api".into(),
            provider: "fake-provider".into(),
            model: "fake-model".into(),
        }
    }
}

fn tool_results(messages: &[personal_agent_engine::MessageEntry]) -> Vec<(String, bool, String)> {
    messages
        .iter()
        .filter_map(|entry| {
            entry.content.iter().find_map(|part| match part {
                ContentPart::ToolResult {
                    tool_call_id,
                    is_error,
                    content,
                    ..
                } => Some((
                    tool_call_id.clone(),
                    *is_error,
                    content
                        .iter()
                        .filter_map(|part| match part {
                            ContentPart::Text { text } => Some(text.clone()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join(""),
                )),
                _ => None,
            })
        })
        .collect()
}

fn count_effects(effects: &[EffectAttempt], kind: EffectKind, status: EffectStatus) -> usize {
    effects
        .iter()
        .filter(|effect| effect.kind == kind && effect.status == status)
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_worker_tool_approval_survives_full_restart_and_executes_once() {
    let dir = tempfile::tempdir().unwrap();
    let pairing = "pair-worker-approval-restart";
    let brain_state = dir.path().join("brain-state.sqlite3");
    let brain = Brain::start_durable(&brain_state, pairing, "worker-tools").await;
    let worker = Worker::start(&brain.url, pairing, "worker-tools").await;
    assert!(brain.handle.wait_until_online("worker-tools", WAIT).await);

    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                "worker-tools",
                10_000,
                "policy-worker-tools-v1",
            )],
        )
        .expect("valid approval-gated Worker backend"),
    );
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine
        .create_agent("worker-approval-restart-test")
        .await
        .unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let submitted = engine
        .submit_user_message(&thread.id, "run the approved worker tool once")
        .await
        .unwrap();
    let run_id = submitted.run_id;
    let thread_id = thread.id;
    let arguments = exit_args(0);
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![ScriptedCall {
            id: "call-worker-1".into(),
            name: "echo".into(),
            arguments: arguments.clone(),
        }]),
        Script::Text("approved worker done".into()),
    ]));
    let make_driver = |engine: &Engine, backend: &Arc<WorkerToolBackend>| {
        RunDriver::new(
            engine.clone(),
            model.clone(),
            Some("You are an approval-gated real Worker tool test."),
            "worker-approval-driver",
        )
        .with_tools(backend.clone())
    };
    let driver = make_driver(&engine, &backend);

    // The model asks for a real Worker tool. Engine must park on a durable
    // approval before calling the injected backend or queueing a Worker job.
    let waiting = driver
        .drive_next(&thread_id)
        .await
        .unwrap()
        .expect("model call with approval-gated tool must wait");
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    assert_eq!(waiting.run.wait_kind, Some(WaitKind::Approval));
    assert_eq!(waiting.model_calls, 1);
    assert_eq!(model.call_count(), 1);
    let approvals = engine.approvals_for_run(&run_id).await.unwrap();
    assert_eq!(approvals.len(), 1);
    let approval = approvals[0].clone();
    assert_eq!(approval.run_id, run_id);
    assert_eq!(approval.tool_call_id, "call-worker-1");
    assert_eq!(approval.tool_name, "echo");
    assert_eq!(approval.worker_id.as_deref(), Some("worker-tools"));
    assert_eq!(approval.policy_version, "policy-worker-tools-v1");
    assert_eq!(approval.status, ApprovalStatus::Pending);
    assert_eq!(waiting.run.wait_ref.as_deref(), Some(approval.id.as_str()));
    let expected_invocation = ToolInvocation {
        turn: 1,
        tool_call_id: "call-worker-1".into(),
        tool_name: "echo".into(),
        arguments: arguments.clone(),
    };
    assert_eq!(
        approval.payload_hash,
        sha256_json(&expected_invocation).unwrap()
    );
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        1
    );
    assert_eq!(
        effects
            .iter()
            .filter(|e| e.kind == EffectKind::Tool)
            .count(),
        0,
        "approval must be durable before any Worker tool effect is dispatched"
    );
    let before = brain.handle.worker_snapshot("worker-tools").await;
    assert_eq!(before.in_flight_job, None);
    assert!(
        before.queued_jobs.is_empty(),
        "no Worker job before approval"
    );
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(messages.len(), 2);
    assert!(tool_results(&messages).is_empty());
    assert!(driver.resume_waiting(&run_id).await.unwrap().is_none());
    assert!(brain.handle.worker_snapshot("worker-tools").await == before);

    let approved = engine
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();
    assert_eq!(approved.status, ApprovalStatus::Approved);

    // Full simulated application restart at the approved checkpoint: stop and
    // drop the Engine/driver/backend, gracefully stop the real Worker, shut
    // down Brain, then reopen Engine SQLite and durable Brain SQLite and
    // reconnect a real Worker using only its persisted issued credential.
    drop(driver);
    let stopped = worker.stop().await;
    assert_eq!(stopped.worker_id, "worker-tools");
    assert_eq!(stopped.exit, WorkerRunExit::Shutdown);
    assert!(stopped.credential_issued);
    assert_eq!(stopped.jobs_started, 0, "nothing started before approval");
    assert_eq!(stopped.jobs_completed, 0);
    let credential = stopped
        .credential
        .clone()
        .expect("pairing issued a Worker credential");
    drop(backend);
    brain.stop().await;
    drop(engine);

    let brain = Brain::start_durable(&brain_state, pairing, "worker-tools").await;
    let worker = Worker::reconnect(&brain.url, "worker-tools", &credential).await;
    assert!(brain.handle.wait_until_online("worker-tools", WAIT).await);
    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                "worker-tools",
                10_000,
                "policy-worker-tools-v1",
            )],
        )
        .expect("valid restarted Worker backend"),
    );
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let persisted = reopened.approvals_for_run(&run_id).await.unwrap();
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].id, approval.id);
    assert_eq!(persisted[0].status, ApprovalStatus::Approved);
    assert_eq!(persisted[0].payload_hash, approval.payload_hash);
    assert_eq!(persisted[0].worker_id.as_deref(), Some("worker-tools"));
    assert_eq!(persisted[0].policy_version, "policy-worker-tools-v1");
    let resumed_driver = make_driver(&reopened, &backend);

    // Resuming the persisted Approved decision dispatches exactly one real
    // Worker OS job. Its Completed inline JSON reaches the model transcript.
    let finished = resumed_driver
        .resume_waiting(&run_id)
        .await
        .unwrap()
        .expect("approved persisted wait must be actionable after full restart");
    assert_eq!(finished.run.status, RunStatus::Completed);
    assert_eq!(finished.run.wait_kind, None);
    assert_eq!(finished.run.wait_ref, None);
    assert_eq!(finished.model_calls, 1);
    assert_eq!(model.call_count(), 2);
    let effects = reopened.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        2
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        1
    );
    assert_eq!(
        effects
            .iter()
            .filter(|e| e.kind == EffectKind::Tool)
            .count(),
        1
    );
    let tool_effect = effects.iter().find(|e| e.kind == EffectKind::Tool).unwrap();
    assert_eq!(
        tool_effect.idempotency_key,
        format!("tool:{run_id}:1:call-worker-1")
    );
    assert_eq!(tool_effect.payload_hash, approval.payload_hash);
    let messages = reopened.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(messages.len(), 4);
    assert_eq!(
        tool_results(&messages),
        vec![(
            "call-worker-1".to_owned(),
            false,
            r#"{"exit_code":0,"success":true}"#.to_owned()
        )]
    );
    assert_eq!(messages[3].plain_text(), "approved worker done");
    // The approved Worker result's structured routing/diagnostics are durable
    // in canonical transcript, not only in the process-local ToolExecutionResult.
    // After the full restart an operator can correlate this Engine tool effect
    // with the real Brain job id and attempt without replaying the effect.
    let durable_details = match &messages[2].content[0] {
        ContentPart::ToolResult {
            details: Some(details),
            is_error: false,
            outcome: Some(outcome),
            ..
        } => {
            assert_eq!(outcome, "succeeded");
            details
        }
        other => panic!("expected successful canonical tool result with details, got {other:?}"),
    };
    assert_eq!(durable_details["worker_id"], "worker-tools");
    assert_eq!(durable_details["result_kind"], "inline_json");
    assert_eq!(durable_details["content_delivered"], true);
    assert_eq!(durable_details["attempt_no"], 1);
    assert_eq!(
        durable_details["job_id"]
            .as_str()
            .map(|id| id.starts_with("engine-worker-")),
        Some(true),
        "durable details carry the real Brain job identifier for reconciliation"
    );
    assert!(durable_details["attempt_id"].as_str().is_some());
    assert!(durable_details["terminal_id"].as_str().is_some());
    assert!(!durable_details.to_string().contains("exit_code"));
    let derived_from_durable_effect =
        WorkerToolBackend::job_id_for_effect(&tool_effect.idempotency_key)
            .expect("durable Engine effect key derives a Worker job id");
    assert_eq!(
        durable_details["job_id"], derived_from_durable_effect,
        "the Brain job id is reconstructible from the durable Engine effect alone"
    );

    assert!(
        matches!(
            backend.probe_effect(&tool_effect.idempotency_key).await,
            Some(WorkerToolEffectProbe::Settled { job_id, outcome })
                if job_id == derived_from_durable_effect
                    && outcome == ToolExecutionResult::Success {
                        content: vec![ContentBlock::Text {
                            text: r#"{"exit_code":0,"success":true}"#.into(),
                        }],
                        details: Some(durable_details.clone()),
                    }
        ),
        "read-only probe returns the same verified Completed inline evidence after restart"
    );
    // Probing is observational: the Brain terminal/result, model calls and
    // real Worker job count remain as before (one completed OS job at report).
    let probed_attempt = brain
        .handle
        .attempt(&derived_from_durable_effect)
        .await
        .expect("probed terminal attempt");
    assert_eq!(probed_attempt.state, AttemptState::Terminal);
    assert!(matches!(
        probed_attempt.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    assert!(brain
        .handle
        .job_result(&derived_from_durable_effect)
        .await
        .is_some());
    assert_eq!(model.call_count(), 2);

    // A completed persisted Run is inert, even when asked again after restart.
    assert!(resumed_driver
        .resume_waiting(&run_id)
        .await
        .unwrap()
        .is_none());
    assert!(resumed_driver
        .drive_next(&thread_id)
        .await
        .unwrap()
        .is_none());
    assert_eq!(model.call_count(), 2);
    let report = worker.stop().await;
    assert_eq!(report.worker_id, "worker-tools");
    assert_eq!(report.exit, WorkerRunExit::Shutdown);
    assert!(!report.credential_issued);
    assert_eq!(report.jobs_started, 1, "exactly one real OS job executed");
    assert_eq!(report.jobs_completed, 1);
    assert_eq!(report.jobs_failed, 0);
    assert_eq!(report.cancellations_confirmed, 0);
    drop(backend);
    drop(resumed_driver);
    drop(reopened);
    brain.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn denied_real_worker_tool_never_starts_a_job_or_process() {
    let dir = tempfile::tempdir().unwrap();
    let pairing = "pair-worker-tool-denial";
    let brain = Brain::start(pairing, "worker-tools").await;
    let worker = Worker::start(&brain.url, pairing, "worker-tools").await;
    assert!(brain.handle.wait_until_online("worker-tools", WAIT).await);
    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                "worker-tools",
                10_000,
                "policy-worker-tools-v1",
            )],
        )
        .expect("valid approval-gated Worker backend"),
    );
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine.create_agent("worker-denial-test").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let submitted = engine
        .submit_user_message(&thread.id, "try the denied worker tool")
        .await
        .unwrap();
    let run_id = submitted.run_id;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![ScriptedCall {
            id: "call-worker-denied".into(),
            name: "echo".into(),
            arguments: exit_args(0),
        }]),
        Script::Text("worker tool was denied".into()),
    ]));
    let driver = RunDriver::new(
        engine.clone(),
        model.clone(),
        Some("You are an approval-gated real Worker tool test."),
        "worker-approval-driver",
    )
    .with_tools(backend.clone());
    let waiting = driver
        .drive_next(&thread.id)
        .await
        .unwrap()
        .expect("approval wait");
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    assert_eq!(waiting.run.wait_kind, Some(WaitKind::Approval));
    let approvals = engine.approvals_for_run(&run_id).await.unwrap();
    assert_eq!(approvals.len(), 1);
    assert_eq!(approvals[0].worker_id.as_deref(), Some("worker-tools"));
    let denied = engine
        .decide_approval(&approvals[0].id, false, "operator")
        .await
        .unwrap();
    assert_eq!(denied.status, ApprovalStatus::Denied);
    let before = brain.handle.worker_snapshot("worker-tools").await;
    assert_eq!(before.in_flight_job, None);
    assert!(before.queued_jobs.is_empty());

    let finished = driver
        .resume_waiting(&run_id)
        .await
        .unwrap()
        .expect("denial is reported back to the model as a tool error");
    assert_eq!(finished.run.status, RunStatus::Completed);
    assert_eq!(model.call_count(), 2);
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        2
    );
    assert_eq!(
        effects
            .iter()
            .filter(|e| e.kind == EffectKind::Tool)
            .count(),
        0,
        "denied approval never creates a tool effect"
    );
    let messages = engine.read_thread_messages(&thread.id).await.unwrap();
    assert_eq!(messages.len(), 4);
    let results = tool_results(&messages);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "call-worker-denied");
    assert!(results[0].1, "denial is an error tool result");
    assert!(!results[0].2.is_empty());
    assert_eq!(messages[3].plain_text(), "worker tool was denied");
    let after = brain.handle.worker_snapshot("worker-tools").await;
    assert_eq!(after.in_flight_job, None);
    assert!(after.queued_jobs.is_empty());
    let report = worker.stop().await;
    assert_eq!(report.exit, WorkerRunExit::Shutdown);
    assert_eq!(
        report.jobs_started, 0,
        "denied Worker tool never dispatches"
    );
    assert_eq!(report.jobs_completed, 0);
    assert_eq!(report.jobs_failed, 0);
    assert_eq!(report.cancellations_confirmed, 0);
    drop(backend);
    brain.stop().await;
}

// Low-level gRPC client used only as an artifact-producing Worker peer. The
// real OS-process runner currently reports inline Result only; this peer uses
// the same public WorkerV2 wire protocol to upload verified artifact frames.
async fn raw_worker_attach(
    url: &str,
    worker_id: &str,
    credential: &str,
) -> (
    mpsc::Sender<pb::WorkerMessage>,
    tonic::Streaming<pb::BrainMessage>,
) {
    let mut client = timeout(
        WAIT,
        pb::worker_v2_client::WorkerV2Client::<Channel>::connect(url.to_owned()),
    )
    .await
    .expect("raw Worker connect bounded")
    .expect("raw Worker connects to Brain");
    let (tx, rx) = mpsc::channel::<pb::WorkerMessage>(32);
    let response = timeout(WAIT, client.attach(ReceiverStream::new(rx)))
        .await
        .expect("raw Worker attach bounded")
        .expect("raw Worker attaches");
    let mut stream = response.into_inner();
    tx.send(pb::WorkerMessage {
        body: Some(RawWorkerBody::Hello(pb::Hello {
            protocol_version: 2,
            auth: Some(pb::hello::Auth::Credential(credential.to_owned())),
            worker_id: worker_id.to_owned(),
            instance_id: "raw-artifact-instance-1".to_owned(),
            name: "raw-artifact-peer".to_owned(),
            platform: std::env::consts::OS.to_owned(),
            version: "0.1-test".to_owned(),
            capabilities: vec!["echo".to_owned()],
        })),
    })
    .await
    .expect("send raw Worker Hello");
    match raw_next(&mut stream).await {
        RawBrainBody::RegisterAck(ack) => assert_eq!(ack.worker_id, worker_id),
        other => panic!("raw Worker expected RegisterAck, got {other:?}"),
    }
    (tx, stream)
}

async fn raw_next(stream: &mut tonic::Streaming<pb::BrainMessage>) -> RawBrainBody {
    match timeout(WAIT, stream.message()).await {
        Ok(Ok(Some(message))) => message.body.expect("BrainMessage without body"),
        Ok(Ok(None)) => panic!("raw Worker Brain stream ended unexpectedly"),
        Ok(Err(status)) => panic!("raw Worker Brain stream error: {status}"),
        Err(_) => panic!("raw Worker timed out waiting for Brain frame"),
    }
}

async fn raw_send(tx: &mpsc::Sender<pb::WorkerMessage>, body: RawWorkerBody) {
    tx.send(pb::WorkerMessage { body: Some(body) })
        .await
        .expect("send raw Worker frame");
}

struct RawArtifactJob {
    job_id: String,
    artifact_id: String,
}

/// Serve one enqueued backend job as a Worker: accept/start, upload one
/// in-order chunk, finish the artifact, and report Completed with its verified
/// ArtifactRef. Heartbeat/config/result acknowledgements are skipped while
/// waiting for the next JobDispatch.
async fn raw_serve_one_artifact_job(
    tx: &mpsc::Sender<pb::WorkerMessage>,
    stream: &mut tonic::Streaming<pb::BrainMessage>,
    worker_id: &str,
    artifact_id: &str,
    upload_id: &str,
    content_type: &str,
    data: &[u8],
) -> RawArtifactJob {
    let dispatch = loop {
        match raw_next(stream).await {
            RawBrainBody::JobDispatch(dispatch) => break dispatch,
            _ => continue,
        }
    };
    let job_id = dispatch.job_id.clone();
    raw_send(
        tx,
        RawWorkerBody::JobAccepted(pb::JobAccepted {
            job_id: dispatch.job_id.clone(),
            attempt_id: dispatch.attempt_id.clone(),
            attempt_no: dispatch.attempt_no,
            fence_epoch: dispatch.fence_epoch,
            worker_id: worker_id.to_owned(),
        }),
    )
    .await;
    let start = match raw_next(stream).await {
        RawBrainBody::JobStart(start) => start,
        other => panic!("raw Worker expected JobStart, got {other:?}"),
    };
    assert_eq!(start.job_id, job_id);
    raw_send(
        tx,
        RawWorkerBody::JobStarted(pb::JobStarted {
            job_id: start.job_id.clone(),
            attempt_id: start.attempt_id.clone(),
            attempt_no: start.attempt_no,
            fence_epoch: start.fence_epoch,
            worker_id: worker_id.to_owned(),
            start_token: start.start_token,
            started_at_ms: 1_000,
        }),
    )
    .await;
    let sha256_hex = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(data));
    raw_send(
        tx,
        RawWorkerBody::ArtifactUploadBegin(pb::ArtifactUploadBegin {
            upload_id: upload_id.to_owned(),
            job_id: job_id.clone(),
            attempt_id: start.attempt_id.clone(),
            attempt_no: start.attempt_no,
            fence_epoch: start.fence_epoch,
            worker_id: worker_id.to_owned(),
            artifact_id: artifact_id.to_owned(),
            expected_size_bytes: data.len() as u64,
            expected_sha256_hex: sha256_hex.clone(),
            content_type: content_type.to_owned(),
        }),
    )
    .await;
    match raw_next(stream).await {
        RawBrainBody::ArtifactUploadAck(ack) => {
            assert_eq!(ack.upload_id, upload_id);
            assert_eq!(ack.next_offset, 0);
        }
        other => panic!("raw Worker expected begin ACK, got {other:?}"),
    }
    raw_send(
        tx,
        RawWorkerBody::ArtifactUploadChunk(pb::ArtifactUploadChunk {
            upload_id: upload_id.to_owned(),
            offset: 0,
            data: data.to_vec(),
        }),
    )
    .await;
    match raw_next(stream).await {
        RawBrainBody::ArtifactUploadAck(ack) => {
            assert_eq!(ack.upload_id, upload_id);
            assert_eq!(ack.next_offset, data.len() as u64);
        }
        other => panic!("raw Worker expected chunk ACK, got {other:?}"),
    }
    raw_send(
        tx,
        RawWorkerBody::ArtifactUploadEnd(pb::ArtifactUploadEnd {
            upload_id: upload_id.to_owned(),
        }),
    )
    .await;
    let artifact = match raw_next(stream).await {
        RawBrainBody::ArtifactUploadComplete(complete) => {
            assert_eq!(complete.upload_id, upload_id);
            complete.artifact.expect("upload complete ArtifactRef")
        }
        other => panic!("raw Worker expected upload completion, got {other:?}"),
    };
    assert_eq!(artifact.artifact_id, artifact_id);
    assert_eq!(artifact.size_bytes, data.len() as u64);
    assert_eq!(artifact.sha256_hex, sha256_hex);
    raw_send(
        tx,
        RawWorkerBody::JobResult(pb::JobResult {
            job_id: start.job_id.clone(),
            attempt_id: start.attempt_id.clone(),
            attempt_no: start.attempt_no,
            fence_epoch: start.fence_epoch,
            worker_id: worker_id.to_owned(),
            start_token: start.start_token,
            terminal_id: format!("terminal-{artifact_id}"),
            payload: Some(pb::job_result::Payload::Artifact(artifact)),
        }),
    )
    .await;
    RawArtifactJob {
        job_id,
        artifact_id: artifact_id.to_owned(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_grpc_verified_text_artifact_delivery_honors_policy_and_budget() {
    let worker_id = "worker-artifact-text";
    let credential = "raw-artifact-credential-0123456789";
    let brain = Brain::start_with_worker_credential(worker_id, credential).await;
    let (raw_tx, mut raw_stream) = raw_worker_attach(&brain.url, worker_id, credential).await;
    assert!(brain.handle.wait_until_online(worker_id, WAIT).await);

    let eligible_text = "SECRET_TEXT_BODY_π artifact line 1\nline 2 ✅";
    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                worker_id,
                10_000,
                "policy-worker-artifact-v1",
            )
            .with_utf8_text_artifacts(eligible_text.len() as u64)],
        )
        .expect("valid explicit UTF-8 artifact backend"),
    );
    let invoke = |backend: Arc<WorkerToolBackend>, key: &'static str| async move {
        let context = ToolExecutionContext {
            run_id: "run-raw-artifact",
            turn: 1,
            tool_call_id: key,
            effect_key: key,
        };
        backend
            .execute_for_effect(&context, &call("echo", exit_args(0)), &CancelToken::new())
            .await
    };

    // 1. Exact bytes at the configured budget boundary reach model content.
    let task = tokio::spawn(invoke(
        backend.clone(),
        "tool:run-raw-artifact:1:call-text-delivered",
    ));
    let first = raw_serve_one_artifact_job(
        &raw_tx,
        &mut raw_stream,
        worker_id,
        "artifact-text-1",
        "upload-text-1",
        "text/plain; charset=utf-8",
        eligible_text.as_bytes(),
    )
    .await;
    let executed = timeout(WAIT, task)
        .await
        .expect("backend artifact-delivery task bounded")
        .expect("backend artifact-delivery task joined");
    let first_delivery_key = "tool:run-raw-artifact:1:call-text-delivered";
    assert_eq!(
        first.job_id,
        WorkerToolBackend::job_id_for_effect(first_delivery_key).unwrap()
    );
    let first_expected_probe = executed.clone();
    match executed {
        ToolExecutionResult::Success { content, details } => {
            let details = details.expect("delivered metadata");
            assert_eq!(
                content,
                vec![ContentBlock::Text {
                    text: eligible_text.to_owned()
                }]
            );
            assert_eq!(details["content_delivered"], true);
            assert_eq!(details["artifact_delivery"], "utf8_text");
            assert_eq!(details["artifact"]["artifact_id"], "artifact-text-1");
            assert_eq!(
                details["artifact"]["size_bytes"],
                eligible_text.len() as u64
            );
            assert_eq!(
                details["artifact"]["content_type"],
                "text/plain; charset=utf-8"
            );
            assert_eq!(details["artifact"]["upload"]["job_id"], first.job_id);
            assert_eq!(details["artifact"]["upload"]["upload_id"], "upload-text-1");
            assert_eq!(details["job_id"], first.job_id);
            assert!(!details.to_string().contains("SECRET_TEXT_BODY"));
        }
        other => panic!("real gRPC verified text artifact mapped to {other:?}"),
    }
    // The public read-only probe re-verifies and applies this tool's explicit
    // UTF-8 policy to the retained artifact, producing exactly the same text
    // evidence without dispatching another job or changing Brain state.
    assert_eq!(
        backend.probe_effect(first_delivery_key).await,
        Some(WorkerToolEffectProbe::Settled {
            job_id: first.job_id.clone(),
            outcome: first_expected_probe,
        })
    );
    let retained = brain
        .handle
        .job_result(&first.job_id)
        .await
        .expect("Completed artifact result retained by real Brain");
    assert_eq!(
        retained.payload,
        JobResultPayload::Artifact {
            artifact_id: first.artifact_id.clone(),
            size_bytes: eligible_text.len() as u64,
            sha256_hex: hex::encode(<sha2::Sha256 as sha2::Digest>::digest(
                eligible_text.as_bytes()
            )),
        }
    );

    // 2. The same configured backend must not truncate or deliver one byte over
    //    the budget. A real uploaded, verified artifact remains metadata-only.
    let oversized = format!("{eligible_text}!");
    let task = tokio::spawn(invoke(
        backend.clone(),
        "tool:run-raw-artifact:1:call-text-oversize",
    ));
    let second = raw_serve_one_artifact_job(
        &raw_tx,
        &mut raw_stream,
        worker_id,
        "artifact-text-over",
        "upload-text-over",
        "text/plain",
        oversized.as_bytes(),
    )
    .await;
    let executed = timeout(WAIT, task)
        .await
        .expect("oversize artifact task bounded")
        .expect("oversize artifact task joined");
    let second_delivery_key = "tool:run-raw-artifact:1:call-text-oversize";
    let second_expected_probe = executed.clone();
    match executed {
        ToolExecutionResult::Success { content, details } => {
            let details = details.expect("fallback metadata");
            assert_eq!(details["content_delivered"], false);
            assert_eq!(details["artifact_delivery"], "metadata_only_fallback");
            assert_eq!(
                details["artifact_delivery_reason"],
                "exceeds_configured_limit"
            );
            assert_eq!(details["artifact"]["artifact_id"], second.artifact_id);
            assert_eq!(details["artifact"]["size_bytes"], oversized.len() as u64);
            match content.as_slice() {
                [ContentBlock::Text { text }] => {
                    assert!(text.contains("exceeds_configured_limit"));
                    assert!(text.contains("not truncated or inlined"));
                    assert!(!text.contains("SECRET_TEXT_BODY"));
                }
                other => panic!("oversize artifact output shape {other:?}"),
            }
        }
        other => panic!("real gRPC oversized verified artifact mapped to {other:?}"),
    }
    assert_eq!(
        backend.probe_effect(second_delivery_key).await,
        Some(WorkerToolEffectProbe::Settled {
            job_id: second.job_id.clone(),
            outcome: second_expected_probe,
        }),
        "probe honors the same no-truncation/fallback policy without a second job"
    );
    let stored = brain
        .handle
        .stored_artifact(&second.artifact_id)
        .await
        .expect("oversized-but-verified object remains stored intact");
    assert_eq!(stored.bytes, oversized.as_bytes());

    // 3. Default MetadataOnly stays default through real execute: even valid
    //    textual bytes are absent from content and details.
    let default_backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                worker_id,
                10_000,
                "policy-worker-artifact-v1",
            )],
        )
        .expect("valid default metadata-only backend"),
    );
    let task = tokio::spawn(invoke(
        default_backend.clone(),
        "tool:run-raw-artifact:1:call-text-default",
    ));
    let third = raw_serve_one_artifact_job(
        &raw_tx,
        &mut raw_stream,
        worker_id,
        "artifact-text-default",
        "upload-text-default",
        "text/plain",
        eligible_text.as_bytes(),
    )
    .await;
    let executed = timeout(WAIT, task)
        .await
        .expect("default metadata artifact task bounded")
        .expect("default metadata artifact task joined");
    let third_delivery_key = "tool:run-raw-artifact:1:call-text-default";
    let third_expected_probe = executed.clone();
    match executed {
        ToolExecutionResult::Success { content, details } => {
            let details = details.expect("default artifact metadata");
            assert_eq!(details["content_delivered"], false);
            assert_eq!(details["artifact_delivery"], "metadata_only");
            assert_eq!(details["artifact"]["artifact_id"], third.artifact_id);
            match content.as_slice() {
                [ContentBlock::Text { text }] => {
                    assert!(text.contains("not inlined"));
                    assert!(!text.contains("SECRET_TEXT_BODY"));
                }
                other => panic!("default real gRPC artifact output shape {other:?}"),
            }
            assert!(!details.to_string().contains("SECRET_TEXT_BODY"));
        }
        other => panic!("real gRPC default metadata artifact mapped to {other:?}"),
    }
    assert_eq!(
        default_backend.probe_effect(third_delivery_key).await,
        Some(WorkerToolEffectProbe::Settled {
            job_id: third.job_id.clone(),
            outcome: third_expected_probe,
        }),
        "probe uses MetadataOnly for a default backend and never returns bytes"
    );

    drop(raw_tx);
    drop(default_backend);
    drop(backend);
    brain.stop().await;
}

/// With only a durable Engine tool effect key (before any ToolResult exists),
/// an operator can already derive the exact Brain job id. This exercises the
/// real Engine -> ToolBackend context -> WorkerToolBackend -> Brain boundary
/// while the backend is still inside its bounded wait, then after restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_engine_effect_alone_identifies_the_real_brain_job_before_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let brain = Brain::start("pair-unused-offline-jobs", "worker-unused").await;
    let worker_id = "worker-offline";
    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                worker_id,
                2_500,
                "policy-worker-effect-v1",
            )
            .without_approval()],
        )
        .expect("valid pre-authorized offline Worker tool"),
    );
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine
        .create_agent("deterministic-job-id-test")
        .await
        .unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let submitted = engine
        .submit_user_message(&thread.id, "enqueue one offline worker job")
        .await
        .unwrap();
    let run_id = submitted.run_id;
    let thread_id = thread.id;
    let call_arguments = exit_args(0);
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![ScriptedCall {
            id: "call-effect-identity".into(),
            name: "echo".into(),
            arguments: call_arguments,
        }]),
        Script::Text("must never be requested after Unknown".into()),
    ]));
    let driver = RunDriver::new(
        engine.clone(),
        model.clone(),
        Some("You are a deterministic Worker effect identity test."),
        "deterministic-effect-driver",
    )
    .with_tools(backend.clone());
    let drive_thread = thread_id.clone();
    let drive =
        tokio::spawn(async move { driver.drive_next(&drive_thread).await.unwrap().unwrap() });

    // Observe the real in-flight boundary before the backend returns any
    // ToolExecutionResult and before a ToolResult message can exist.
    let deadline = Instant::now() + WAIT;
    let (effect_key, derived_job_id) = loop {
        let effects = engine.effects_for_run(&run_id).await.unwrap();
        if let Some(effect) = effects
            .iter()
            .find(|e| e.kind == EffectKind::Tool && e.status == EffectStatus::Dispatched)
        {
            let derived = WorkerToolBackend::job_id_for_effect(&effect.idempotency_key)
                .expect("dispatched Engine effect has a derivable Brain job id");
            if let Some(attempt) = brain.handle.attempt(&derived).await {
                assert_eq!(attempt.state, AttemptState::Queued);
                assert_eq!(attempt.target_worker_id, worker_id);
                assert_eq!(attempt.tool_name, "echo");
                assert!(attempt.terminal.is_none());
                assert!(brain.handle.job_result(&derived).await.is_none());
                break (effect.idempotency_key.clone(), derived);
            }
        }
        assert!(
            Instant::now() < deadline,
            "dispatched effect never reached Brain"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(
        brain.handle.worker_snapshot(worker_id).await.queued_jobs,
        vec![derived_job_id.clone()],
        "the queued offline job is identified solely by the durable Engine effect"
    );
    let during = engine.read_thread_messages(&thread_id).await.unwrap();
    assert!(
        tool_results(&during).is_empty(),
        "the job id is discoverable before any ToolResult or details are committed"
    );
    // Public read-only probe surfaces the same live mapping without touching
    // the Engine, Brain queue, or backend timeout.
    assert!(backend.probe_effect(" \t").await.is_none());
    let missing_key = "tool:never-enqueued-run:1:call-1";
    let missing_id = WorkerToolBackend::job_id_for_effect(missing_key).unwrap();
    assert_eq!(
        backend.probe_effect(missing_key).await,
        Some(WorkerToolEffectProbe::NotEnqueued {
            job_id: missing_id.clone()
        })
    );
    assert!(brain.handle.attempt(&missing_id).await.is_none());
    assert_eq!(
        backend.probe_effect(&effect_key).await,
        Some(WorkerToolEffectProbe::NonTerminal {
            job_id: derived_job_id.clone(),
            state: AttemptState::Queued,
        })
    );
    assert_eq!(
        brain.handle.worker_snapshot(worker_id).await.queued_jobs,
        vec![derived_job_id.clone()],
        "probing missing/current effects enqueues or cancels nothing"
    );

    let finished = timeout(WAIT, drive)
        .await
        .expect("bounded backend timeout completes the Engine drive")
        .expect("Engine drive task joined");
    assert_eq!(finished.run.status, RunStatus::Unknown);
    assert_eq!(
        model.call_count(),
        1,
        "Unknown is never retried or regressed"
    );
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    let tool_effect = effects.iter().find(|e| e.kind == EffectKind::Tool).unwrap();
    assert_eq!(tool_effect.status, EffectStatus::Unknown);
    assert_eq!(tool_effect.idempotency_key, effect_key);
    assert_eq!(
        WorkerToolBackend::job_id_for_effect(&tool_effect.idempotency_key).as_deref(),
        Some(derived_job_id.as_str())
    );
    assert_eq!(
        brain.handle.attempt(&derived_job_id).await.unwrap().state,
        AttemptState::Queued,
        "backend timeout does not rewrite the remote nonterminal job"
    );
    assert_eq!(
        backend.probe_effect(&effect_key).await,
        Some(WorkerToolEffectProbe::NonTerminal {
            job_id: derived_job_id.clone(),
            state: AttemptState::Queued,
        }),
        "probe reports the real remote nonterminal state, not the Engine's Unknown"
    );
    let after = engine.read_thread_messages(&thread_id).await.unwrap();
    let error_results = tool_results(&after);
    assert_eq!(error_results.len(), 1);
    assert_eq!(error_results[0].0, "call-effect-identity");
    assert!(error_results[0].1);
    let timeout_details = match &after[2].content[0] {
        ContentPart::ToolResult {
            details: Some(details),
            is_error: true,
            ..
        } => {
            assert_eq!(details["job_id"], derived_job_id);
            assert_eq!(details["backend_timeout_ms"], 2_500);
            details
        }
        other => panic!("expected Unknown timeout canonical details, got {other:?}"),
    };
    assert_eq!(timeout_details["worker_id"], worker_id);

    // The durable effect alone survives restart and still names the same
    // nonterminal Brain job; no automatic retry, cancellation or rewrite occurs.
    drop(engine);
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    assert_eq!(
        reopened.get_run(&run_id).await.unwrap().status,
        RunStatus::Unknown
    );
    let persisted_effects = reopened.effects_for_run(&run_id).await.unwrap();
    let persisted_tool = persisted_effects
        .iter()
        .find(|e| e.kind == EffectKind::Tool)
        .unwrap();
    assert_eq!(persisted_tool.idempotency_key, effect_key);
    assert_eq!(persisted_tool.status, EffectStatus::Unknown);
    assert_eq!(
        WorkerToolBackend::job_id_for_effect(&persisted_tool.idempotency_key).as_deref(),
        Some(derived_job_id.as_str())
    );
    let persisted = reopened.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(persisted[2].content[0], after[2].content[0]);
    let attempt = brain
        .handle
        .attempt(&derived_job_id)
        .await
        .expect("re-derived id still names the original Brain attempt");
    assert_eq!(attempt.state, AttemptState::Queued);
    assert!(attempt.terminal.is_none());
    assert!(brain.handle.job_result(&derived_job_id).await.is_none());
    assert_eq!(
        backend.probe_effect(&persisted_tool.idempotency_key).await,
        Some(WorkerToolEffectProbe::NonTerminal {
            job_id: derived_job_id.clone(),
            state: AttemptState::Queued,
        }),
        "after Engine restart the old worker backend still only reads the same queued job"
    );
    drop(backend);
    drop(reopened);
    brain.stop().await;
}

const HTTP_PROBE_TOKEN: &str = "http-worker-effect-probe-token";

fn worker_effect_uri(effect_key: &str) -> String {
    format!("/v2/worker-tool-effects?effect_key={effect_key}")
}

async fn get_worker_effect(app: &Router, uri: &str, token: Option<&str>) -> (StatusCode, Value) {
    let mut request = Request::builder().method("GET").uri(uri);
    if let Some(token) = token {
        request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).expect("HTTP request"))
        .await
        .expect("in-process router");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
        .await
        .expect("bounded response body");
    let body = serde_json::from_slice(&bytes).expect("JSON response body");
    (status, body)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_worker_effect_probe_is_opt_in_authenticated_and_read_only_for_missing_keys() {
    let brain = Brain::start("pair-http-probe-opt-in", "worker-http-opt-in").await;
    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                "worker-http-opt-in",
                5_000,
                "policy-worker-http-v1",
            )],
        )
        .expect("valid WorkerToolBackend"),
    );
    let dir = tempfile::tempdir().expect("temporary Engine directory");
    let engine = Engine::open(EngineOptions::new(dir.path()))
        .await
        .expect("open V2 Engine");
    let model = Arc::new(FakeModel::new(Vec::<Script>::new()));
    let configured = V2Service::with_worker_tools(
        engine.clone(),
        model.clone(),
        "Worker effect HTTP probe test",
        backend.clone(),
    )
    .with_api_token(HTTP_PROBE_TOKEN);
    let app = router(configured);

    let missing_key = "tool:run-http-missing:1:call-1";
    let missing_uri = worker_effect_uri(missing_key);
    let derived = WorkerToolBackend::job_id_for_effect(missing_key).expect("nonblank effect key");

    for credentials in [None, Some("wrong-probe-token")] {
        let (status, body) = get_worker_effect(&app, &missing_uri, credentials).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body["error"]["code"], "unauthorized");
    }
    for uri in [
        "/v2/worker-tool-effects".to_owned(),
        "/v2/worker-tool-effects?effect_key=".to_owned(),
        "/v2/worker-tool-effects?effect_key=%20%20".to_owned(),
        format!("{missing_uri}&unexpected=1"),
    ] {
        let (status, body) = get_worker_effect(&app, &uri, Some(HTTP_PROBE_TOKEN)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(body["error"]["code"], "invalid_query", "{uri}");
    }
    assert_eq!(brain.handle.attempt(&derived).await, None);

    let (status, body) = get_worker_effect(&app, &missing_uri, Some(HTTP_PROBE_TOKEN)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({
            "effect_key": missing_key,
            "status": "not_enqueued",
            "job_id": derived,
        })
    );
    assert_eq!(
        backend.probe_effect(missing_key).await,
        Some(WorkerToolEffectProbe::NotEnqueued {
            job_id: derived.clone(),
        })
    );
    assert_eq!(brain.handle.attempt(&derived).await, None);
    assert!(brain.handle.job_result(&derived).await.is_none());

    // Generic ToolBackend injection still drives tools, but does not expose
    // the concrete observation route. Only the explicit Worker builder does.
    let type_erased: Arc<dyn ToolBackend> = backend.clone();
    let generic = V2Service::with_tools(
        engine,
        model,
        "generic ToolBackend without observer",
        type_erased,
    )
    .with_api_token(HTTP_PROBE_TOKEN);
    let generic_app = router(generic);
    let (status, body) =
        get_worker_effect(&generic_app, &missing_uri, Some(HTTP_PROBE_TOKEN)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");
    assert_eq!(brain.handle.attempt(&derived).await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_worker_effect_probe_reports_real_queued_job_without_mutation() {
    let brain = Brain::start("pair-http-probe-queued", "worker-http-queued").await;
    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                "worker-http-queued",
                2_500,
                "policy-worker-http-v1",
            )],
        )
        .expect("valid WorkerToolBackend"),
    );
    let dir = tempfile::tempdir().expect("temporary Engine directory");
    let engine = Engine::open(EngineOptions::new(dir.path()))
        .await
        .expect("open V2 Engine");
    let service = V2Service::with_worker_tools(
        engine,
        Arc::new(FakeModel::new(Vec::<Script>::new())),
        "queued Worker effect HTTP probe test",
        backend.clone(),
    )
    .with_api_token(HTTP_PROBE_TOKEN);
    let app = router(service);

    let effect_key = "tool:run-http-queued:1:call-queued";
    let job_id = WorkerToolBackend::job_id_for_effect(effect_key).expect("nonblank effect key");
    let invocation = call("echo", exit_args(0));
    let cancelling = backend.clone();
    let pending = tokio::spawn(async move {
        cancelling
            .execute_for_effect(
                &ToolExecutionContext {
                    run_id: "run-http-queued",
                    turn: 1,
                    tool_call_id: "call-queued",
                    effect_key,
                },
                &invocation,
                &CancelToken::new(),
            )
            .await
    });
    let deadline = Instant::now() + WAIT;
    while brain.handle.attempt(&job_id).await.is_none() {
        assert!(
            Instant::now() < deadline,
            "direct execute_for_effect never enqueued the derived Brain job"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let expected = json!({
        "effect_key": effect_key,
        "status": "non_terminal",
        "job_id": job_id,
        "state": "queued",
    });
    let (status, body) =
        get_worker_effect(&app, &worker_effect_uri(effect_key), Some(HTTP_PROBE_TOKEN)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, expected);
    let queued = brain.handle.attempt(&job_id).await.expect("queued attempt");
    assert_eq!(queued.state, AttemptState::Queued);
    assert!(queued.terminal.is_none());

    let outcome = timeout(WAIT, pending)
        .await
        .expect("bounded Worker tool wait")
        .expect("join spawned execute_for_effect");
    assert!(
        matches!(outcome, ToolExecutionResult::Unknown { .. }),
        "offline Worker timeout is conservative Unknown, got {outcome:?}"
    );
    let (status, body) =
        get_worker_effect(&app, &worker_effect_uri(effect_key), Some(HTTP_PROBE_TOKEN)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, expected);
    let after = brain
        .handle
        .attempt(&job_id)
        .await
        .expect("timed-out attempt still exists");
    assert_eq!(after.state, AttemptState::Queued);
    assert!(after.terminal.is_none());
    assert!(brain.handle.job_result(&job_id).await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_worker_effect_probe_returns_verified_real_worker_settlement_without_mutation() {
    let pairing = "pair-http-probe-settled";
    let worker_id = "worker-http-settled";
    let brain = Brain::start(pairing, worker_id).await;
    let _worker = Worker::start(&brain.url, pairing, worker_id).await;
    assert!(brain.handle.wait_until_online(worker_id, WAIT).await);

    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                worker_id,
                5_000,
                "policy-worker-http-v1",
            )],
        )
        .expect("valid WorkerToolBackend"),
    );
    let dir = tempfile::tempdir().expect("temporary Engine directory");
    let engine = Engine::open(EngineOptions::new(dir.path()))
        .await
        .expect("open V2 Engine");
    let app = router(
        V2Service::with_worker_tools(
            engine,
            Arc::new(FakeModel::new(Vec::<Script>::new())),
            "real Worker effect HTTP probe test",
            backend.clone(),
        )
        .with_api_token(HTTP_PROBE_TOKEN),
    );

    let effect_key = "tool:run-http-settled:1:call-settled";
    let job_id = WorkerToolBackend::job_id_for_effect(effect_key).expect("nonblank effect key");
    let invocation = call("echo", exit_args(0));
    let executed = backend
        .execute_for_effect(
            &ToolExecutionContext {
                run_id: "run-http-settled",
                turn: 1,
                tool_call_id: "call-settled",
                effect_key,
            },
            &invocation,
            &CancelToken::new(),
        )
        .await;
    let (content, details) = match &executed {
        ToolExecutionResult::Success { content, details } => (content, details),
        other => panic!("real Worker completion mapped to {other:?}"),
    };
    let expected = json!({
        "effect_key": effect_key,
        "status": "settled",
        "job_id": job_id,
        "outcome": {
            "status": "success",
            "content": content,
            "details": details,
        },
    });
    let before_attempt = brain
        .handle
        .attempt(&job_id)
        .await
        .expect("completed attempt");
    assert_eq!(before_attempt.state, AttemptState::Terminal);
    let before_result = brain
        .handle
        .job_result(&job_id)
        .await
        .expect("durable completed result");
    let before_queue = brain.handle.worker_snapshot(worker_id).await;
    assert_eq!(before_queue.queued_jobs, Vec::<String>::new());
    assert!(before_queue.in_flight_job.is_none());

    let uri = worker_effect_uri(effect_key);
    for _ in 0..2 {
        let (status, body) = get_worker_effect(&app, &uri, Some(HTTP_PROBE_TOKEN)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, expected);
    }
    assert_eq!(brain.handle.attempt(&job_id).await, Some(before_attempt));
    assert_eq!(brain.handle.job_result(&job_id).await, Some(before_result));
    assert_eq!(brain.handle.worker_snapshot(worker_id).await, before_queue);
    assert_eq!(
        backend.probe_effect(effect_key).await,
        Some(WorkerToolEffectProbe::Settled {
            job_id,
            outcome: executed,
        })
    );
}

async fn send_worker_http(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let request = match body {
        Some(body) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .expect("HTTP request"),
        None => builder.body(Body::empty()).expect("HTTP request"),
    };
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("in-process router");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
        .await
        .expect("bounded response body");
    let body = serde_json::from_slice(&bytes).expect("JSON response body");
    (status, body)
}

async fn wait_for_http_run(
    app: &Router,
    run_id: &str,
    expected_status: &str,
    wait: Duration,
) -> Value {
    let deadline = Instant::now() + wait;
    loop {
        let (status, body) = send_worker_http(
            app,
            Method::GET,
            &format!("/v2/runs/{run_id}"),
            None,
            Some(HTTP_PROBE_TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "GET run failed: {body}");
        if body["status"] == expected_status {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "run {run_id} never reached status {expected_status:?}; last response: {body}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_model_approval_survives_full_restart_and_executes_real_worker_once() {
    let pairing = "pair-http-worker-e2e";
    let worker_id = "worker-http-e2e";
    let dir = tempfile::tempdir().expect("temporary application root");
    let brain_state = dir.path().join("brain-state.sqlite3");
    let brain = Brain::start_durable(&brain_state, pairing, worker_id).await;
    let worker = Worker::start(&brain.url, pairing, worker_id).await;
    assert!(brain.handle.wait_until_online(worker_id, WAIT).await);
    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                worker_id,
                10_000,
                "policy-http-worker-e2e-v1",
            )],
        )
        .expect("valid approval-gated Worker backend"),
    );
    let engine = Engine::open(EngineOptions::new(dir.path()))
        .await
        .expect("open V2 Engine");
    let arguments = exit_args(0);
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![ScriptedCall {
            id: "call-http-e2e-1".into(),
            name: "echo".into(),
            arguments,
        }]),
        Script::Text("HTTP approved worker done".into()),
    ]));
    let service = V2Service::with_worker_tools(
        engine.clone(),
        model.clone(),
        "You are an HTTP approval-gated real Worker tool test.",
        backend.clone(),
    )
    .with_api_token(HTTP_PROBE_TOKEN);
    // Make the real detached actor leave its idle wait quickly so the test can
    // drop all old-process tasks before reopening the durable stores.
    service
        .manager()
        .set_idle_timeout(Duration::from_millis(50));
    let actor_manager = service.manager().clone();
    let app = router(service);
    let token = Some(HTTP_PROBE_TOKEN);

    let (status, agent) = send_worker_http(
        &app,
        Method::POST,
        "/v2/agents",
        Some(json!({"name": "http-worker-e2e"})),
        token,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create agent: {agent}");
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();
    let (status, thread) = send_worker_http(
        &app,
        Method::POST,
        "/v2/threads",
        Some(json!({"owner_agent_id": agent_id, "purpose": "real worker approval over HTTP"})),
        token,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create thread: {thread}");
    let thread_id = thread["id"].as_str().expect("thread id").to_owned();
    let (status, submitted) = send_worker_http(
        &app,
        Method::POST,
        &format!("/v2/threads/{thread_id}/messages"),
        Some(json!({"text": "Execute echo once after approval"})),
        token,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "submit message: {submitted}");
    let run_id = submitted["run_id"].as_str().expect("run id").to_owned();

    let waiting = wait_for_http_run(&app, &run_id, "waiting", WAIT).await;
    assert_eq!(waiting["wait_kind"], "approval");
    assert_eq!(model.call_count(), 1);
    // The durable Waiting(state) is written when the gateway parks; the
    // auto-driven background task then finishes settling its model effect in
    // loop cleanup. Wait for that settled checkpoint while continuously
    // asserting that no tool effect has appeared yet.
    let effect_deadline = Instant::now() + WAIT;
    let effects = loop {
        let effects = engine.effects_for_run(&run_id).await.expect("effects");
        assert!(
            effects.iter().all(|effect| effect.kind != EffectKind::Tool),
            "approval must park before creating any tool effect or Worker job"
        );
        if count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded) == 1 {
            break effects;
        }
        assert!(
            Instant::now() < effect_deadline,
            "model effect never settled while Run waited for approval: {effects:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        1
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        0
    );
    assert!(brain
        .handle
        .worker_snapshot(worker_id)
        .await
        .in_flight_job
        .is_none());
    assert!(brain
        .handle
        .worker_snapshot(worker_id)
        .await
        .queued_jobs
        .is_empty());
    let messages_before = engine
        .read_thread_messages(&thread_id)
        .await
        .expect("messages");
    assert_eq!(messages_before.len(), 2);
    assert!(tool_results(&messages_before).is_empty());

    let (status, approvals) = send_worker_http(
        &app,
        Method::GET,
        &format!("/v2/runs/{run_id}/approvals"),
        None,
        token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "list approvals: {approvals}");
    assert_eq!(approvals["run_id"], run_id);
    let pending = approvals["approvals"].as_array().expect("approval list");
    assert_eq!(pending.len(), 1);
    let approval = &pending[0];
    assert_eq!(approval["status"], "pending");
    assert_eq!(approval["run_id"], run_id);
    assert_eq!(approval["tool_call_id"], "call-http-e2e-1");
    assert_eq!(approval["tool_name"], "echo");
    assert_eq!(approval["worker_id"], worker_id);
    assert_eq!(approval["policy_version"], "policy-http-worker-e2e-v1");
    let approval_id = approval["id"].as_str().expect("approval id").to_owned();
    let expected_invocation = ToolInvocation {
        turn: 1,
        tool_call_id: "call-http-e2e-1".into(),
        tool_name: "echo".into(),
        arguments: exit_args(0),
    };
    assert_eq!(
        approval["payload_hash"],
        sha256_json(&expected_invocation).expect("payload hash")
    );
    let expected_effect_key = format!("tool:{run_id}:1:call-http-e2e-1");
    let not_yet_job_id =
        WorkerToolBackend::job_id_for_effect(&expected_effect_key).expect("derived job id");
    assert!(
        brain.handle.attempt(&not_yet_job_id).await.is_none(),
        "no Brain job exists while approval is pending"
    );

    // Full application restart at the pending-approval checkpoint. Drop the
    // complete HTTP service/router graph and injected backend, wait for the
    // real idle actor task to unload, gracefully stop the real Worker, shut
    // down Brain, then reopen both durable stores and reconnect with only the
    // issued Worker credential.
    drop(app);
    drop(engine);
    drop(backend);
    let unload_deadline = Instant::now() + WAIT;
    while actor_manager.loaded_actor_count().await != 0 {
        assert!(
            Instant::now() < unload_deadline,
            "detached HTTP actor did not unload from its idle wait"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(actor_manager);
    tokio::task::yield_now().await;
    let stopped = worker.stop().await;
    assert_eq!(stopped.worker_id, worker_id);
    assert_eq!(stopped.exit, WorkerRunExit::Shutdown);
    assert!(stopped.credential_issued);
    assert_eq!(stopped.jobs_started, 0, "nothing executed before approval");
    assert_eq!(stopped.jobs_completed, 0);
    let credential = stopped
        .credential
        .clone()
        .expect("pairing issued a real Worker credential");
    brain.stop().await;

    let brain = Brain::start_durable(&brain_state, pairing, worker_id).await;
    let worker = Worker::reconnect(&brain.url, worker_id, &credential).await;
    assert!(brain.handle.wait_until_online(worker_id, WAIT).await);
    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                worker_id,
                10_000,
                "policy-http-worker-e2e-v1",
            )],
        )
        .expect("valid restarted approval-gated Worker backend"),
    );
    let reopened = Engine::open(EngineOptions::new(dir.path()))
        .await
        .expect("reopen durable V2 Engine");
    let service = V2Service::with_worker_tools(
        reopened.clone(),
        model.clone(),
        "You are an HTTP approval-gated real Worker tool test.",
        backend.clone(),
    )
    .with_api_token(HTTP_PROBE_TOKEN);
    service
        .manager()
        .set_idle_timeout(Duration::from_millis(50));
    let app = router(service);
    let engine = reopened;

    let persisted_waiting = wait_for_http_run(&app, &run_id, "waiting", WAIT).await;
    assert_eq!(persisted_waiting["wait_kind"], "approval");
    assert_eq!(
        model.call_count(),
        1,
        "restart did not repeat the model call"
    );
    let effects = engine
        .effects_for_run(&run_id)
        .await
        .expect("persisted waiting effects");
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        1
    );
    assert!(
        effects.iter().all(|effect| effect.kind != EffectKind::Tool),
        "restart preserved the pre-dispatch approval barrier"
    );
    assert!(brain.handle.attempt(&not_yet_job_id).await.is_none());
    let (status, persisted_approvals) = send_worker_http(
        &app,
        Method::GET,
        &format!("/v2/runs/{run_id}/approvals"),
        None,
        token,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "list approvals after restart: {persisted_approvals}"
    );
    let persisted_pending = persisted_approvals["approvals"]
        .as_array()
        .expect("persisted approval list");
    assert_eq!(persisted_pending.len(), 1);
    assert_eq!(persisted_pending[0]["id"], approval_id);
    assert_eq!(persisted_pending[0]["status"], "pending");
    assert_eq!(
        persisted_pending[0]["payload_hash"],
        approval["payload_hash"]
    );
    assert!(brain
        .handle
        .worker_snapshot(worker_id)
        .await
        .in_flight_job
        .is_none());
    assert!(brain
        .handle
        .worker_snapshot(worker_id)
        .await
        .queued_jobs
        .is_empty());

    let (status, decided) = send_worker_http(
        &app,
        Method::POST,
        &format!("/v2/approvals/{approval_id}/decide"),
        Some(json!({"approve": true, "decided_by": "http-operator"})),
        token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "decide approval: {decided}");
    assert_eq!(decided["status"], "approved");
    assert_eq!(decided["decided_by"], "http-operator");

    let completed = wait_for_http_run(&app, &run_id, "completed", Duration::from_secs(20)).await;
    assert_eq!(completed["wait_kind"], Value::Null);
    assert_eq!(model.call_count(), 2);
    let effects = engine
        .effects_for_run(&run_id)
        .await
        .expect("completed effects");
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        2
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        1
    );
    let tool_effects: Vec<_> = effects
        .iter()
        .filter(|effect| effect.kind == EffectKind::Tool)
        .collect();
    assert_eq!(tool_effects.len(), 1);
    let effect_key = tool_effects[0].idempotency_key.clone();
    assert_eq!(effect_key, format!("tool:{run_id}:1:call-http-e2e-1"));
    let job_id = WorkerToolBackend::job_id_for_effect(&effect_key).expect("derived job id");

    let (status, transcript) = send_worker_http(
        &app,
        Method::GET,
        &format!("/v2/threads/{thread_id}/messages"),
        None,
        token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "get messages: {transcript}");
    assert_eq!(transcript["thread_id"], thread_id);
    let messages = transcript["messages"].as_array().expect("messages");
    assert_eq!(messages.len(), 4);
    assert_eq!(messages[0]["role"], "user");
    assert_eq!(messages[1]["role"], "assistant");
    assert_eq!(messages[2]["role"], "tool_result");
    assert_eq!(messages[3]["role"], "assistant");
    let tool_part = &messages[2]["content"][0];
    assert_eq!(tool_part["type"], "tool_result");
    assert_eq!(tool_part["tool_call_id"], "call-http-e2e-1");
    assert_eq!(tool_part["tool_name"], "echo");
    assert_eq!(tool_part["is_error"], false);
    assert_eq!(tool_part["outcome"], "succeeded");
    assert_eq!(
        tool_part["content"],
        json!([{"type": "text", "text": r#"{"exit_code":0,"success":true}"#}])
    );
    let durable_details = &tool_part["details"];
    assert_eq!(durable_details["job_id"], job_id);
    assert_eq!(durable_details["worker_id"], worker_id);
    assert_eq!(durable_details["result_kind"], "inline_json");
    assert_eq!(durable_details["content_delivered"], true);
    assert_eq!(
        messages[3]["content"],
        json!([{"type": "text", "text": "HTTP approved worker done"}])
    );

    let (status, observed) = get_worker_effect(&app, &worker_effect_uri(&effect_key), token).await;
    assert_eq!(status, StatusCode::OK, "probe: {observed}");
    assert_eq!(
        observed,
        json!({
            "effect_key": effect_key,
            "status": "settled",
            "job_id": job_id,
            "outcome": {
                "status": "success",
                "content": [{"type": "text", "text": r#"{"exit_code":0,"success":true}"#}],
                "details": durable_details,
            },
        })
    );
    let attempt = brain
        .handle
        .attempt(&job_id)
        .await
        .expect("completed attempt");
    assert_eq!(attempt.state, AttemptState::Terminal);
    assert!(matches!(
        attempt.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    assert!(brain.handle.job_result(&job_id).await.is_some());
    let (status, repeated) = get_worker_effect(&app, &worker_effect_uri(&effect_key), token).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(repeated, observed, "read-only probe is stable across reads");
    assert_eq!(brain.handle.attempt(&job_id).await, Some(attempt));
    assert_eq!(model.call_count(), 2);

    let report = worker.stop().await;
    assert_eq!(
        report.jobs_started, 1,
        "approval resulted in exactly one real OS job"
    );
    assert_eq!(report.jobs_completed, 1);
    assert_eq!(report.jobs_failed, 0);
    assert_eq!(report.cancellations_confirmed, 0);
    brain.stop().await;
}
