//! Real Brain/Worker process integration for the injected Worker ToolBackend.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::StreamExt;
use personal_agent_agent_loop::{
    CancelToken, ModelClient, ModelError, ModelIdentity, ModelRequest, ToolInvocation,
};
use personal_agent_engine::{
    sha256_json, ApprovalStatus, ContentPart, EffectAttempt, EffectKind, EffectStatus, Engine,
    EngineOptions, RunDriver, RunStatus, ToolBackend, ToolExecutionResult, WaitKind,
};
use personal_agent_pi_ai::{
    now_millis, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock,
    DoneReason, StopReason, ToolDefinition, Usage,
};
use personal_agent_v2_api::{WorkerTool, WorkerToolBackend};
use personal_agent_worker_v2::grpc::{
    BrainGrpcConfig, BrainGrpcServer, ExitStatusHandler, WorkerGrpcError, WorkerGrpcRunner,
    WorkerGrpcRunnerConfig, WorkerRunExit, WorkerRunReport,
};
use personal_agent_worker_v2::routing::{AttemptState, BrainState, TerminalOutcome};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::timeout;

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
