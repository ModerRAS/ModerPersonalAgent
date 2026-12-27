use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use personal_agent_agent_loop::{
    CancelToken, ModelClient, ModelError, ModelIdentity, ModelRequest, ToolInvocation,
};
use personal_agent_engine::tools::{ApprovalRequirement, ToolBackend, ToolExecutionResult};
use personal_agent_engine::{
    ActorManager, ApprovalStatus, Engine, EngineError, EngineOptions, RunDriver, RunStatus,
    WaitKind,
};
use personal_agent_pi_ai::{
    now_millis, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock,
    DoneReason, StopReason, ToolDefinition, Usage,
};
use tokio::sync::Notify;

#[derive(Clone)]
struct ScriptedCall {
    id: &'static str,
    name: &'static str,
    arguments: serde_json::Value,
}

enum Script {
    Text(&'static str),
    Gated {
        text: &'static str,
        entered: Arc<Notify>,
        gate: Arc<Notify>,
    },
    Calls(Vec<ScriptedCall>),
}

struct FakeModel {
    scripts: Mutex<VecDeque<Script>>,
    calls: AtomicUsize,
}

impl FakeModel {
    fn new(scripts: impl IntoIterator<Item = Script>) -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(scripts.into_iter().collect()),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

fn base_message(stop_reason: StopReason) -> AssistantMessage {
    AssistantMessage {
        content: Vec::new(),
        api: "fake-api".into(),
        provider: "fake-provider".into(),
        model: "fake-model".into(),
        response_id: Some("resp-actor-idle".into()),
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

fn text_events(text: &str) -> Vec<AssistantMessageEvent> {
    let mut done = base_message(StopReason::Stop);
    done.content.push(ContentBlock::Text {
        text: text.to_string(),
    });
    vec![
        AssistantMessageEvent::Start {
            partial: base_message(StopReason::Stop),
        },
        AssistantMessageEvent::Done {
            reason: DoneReason::Stop,
            message: done,
        },
    ]
}

#[async_trait]
impl ModelClient for FakeModel {
    async fn stream(
        &self,
        _request: ModelRequest,
        _cancel: CancelToken,
    ) -> Result<AssistantMessageEventStream, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let script = self
            .scripts
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected extra model call");
        let events = match script {
            Script::Text(text) => text_events(text),
            Script::Gated {
                text,
                entered,
                gate,
            } => {
                entered.notify_one();
                gate.notified().await;
                text_events(text)
            }
            Script::Calls(calls) => {
                let mut done = base_message(StopReason::ToolUse);
                for call in calls {
                    done.content.push(ContentBlock::ToolCall {
                        id: call.id.into(),
                        name: call.name.into(),
                        arguments: call.arguments,
                    });
                }
                vec![
                    AssistantMessageEvent::Start {
                        partial: base_message(StopReason::Stop),
                    },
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

struct ApprovalBackend {
    calls: Mutex<Vec<ToolInvocation>>,
}

impl ApprovalBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
        })
    }

    fn call_count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

#[async_trait]
impl ToolBackend for ApprovalBackend {
    async fn definitions(
        &self,
        _run: &personal_agent_engine::Run,
    ) -> Result<Vec<ToolDefinition>, String> {
        Ok(vec![ToolDefinition {
            name: "risky".into(),
            description: "requires operator approval".into(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": { "text": { "type": "string" } },
                "required": ["text"]
            }),
        }])
    }

    async fn execute(&self, call: &ToolInvocation, _cancel: &CancelToken) -> ToolExecutionResult {
        self.calls.lock().unwrap().push(call.clone());
        ToolExecutionResult::Success {
            content: vec![ContentBlock::Text {
                text: "tool-output".into(),
            }],
            details: None,
        }
    }

    async fn approval_requirement(
        &self,
        _run: &personal_agent_engine::Run,
        call: &ToolInvocation,
    ) -> Result<Option<ApprovalRequirement>, String> {
        if call.tool_name == "risky" {
            Ok(Some(ApprovalRequirement {
                worker_id: Some("worker-a".into()),
                working_dir: Some("/workspace".into()),
                policy_version: "policy-v1".into(),
                expires_at: None,
            }))
        } else {
            Ok(None)
        }
    }
}

fn risky_call() -> Script {
    Script::Calls(vec![ScriptedCall {
        id: "call-risky",
        name: "risky",
        arguments: serde_json::json!({"text": "side effect"}),
    }])
}

async fn setup_engine() -> (tempfile::TempDir, Engine, String) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine.create_agent("actor-idle-test").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    (dir, engine, thread.id)
}

fn driver(
    engine: &Engine,
    model: Arc<FakeModel>,
    backend: Option<Arc<ApprovalBackend>>,
) -> RunDriver {
    let driver = RunDriver::new(
        engine.clone(),
        model,
        Some("actor idle unload test"),
        "actor-idle-test",
    );
    match backend {
        Some(backend) => driver.with_tools(backend),
        None => driver,
    }
}

/// Poll the loaded-actor count with a bounded deadline instead of assuming a
/// fixed sleep is enough for the actor task to observe its idle timeout.
async fn wait_for_loaded(manager: &ActorManager, expected: usize, limit: Duration) {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let loaded = manager.loaded_actor_count().await;
        if loaded == expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {expected} loaded actor(s); still {loaded}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn idle_manager_unloads_then_reload_preserves_messages_and_runs() {
    let (_dir, engine, thread_id) = setup_engine().await;
    let manager = ActorManager::new(engine.clone()).with_idle_timeout(Duration::from_millis(60));
    assert_eq!(manager.idle_timeout(), Duration::from_millis(60));

    let first = manager
        .submit_user_message(&thread_id, "first")
        .await
        .unwrap();
    assert_eq!(first.message.seq, 1);
    let first = first.message;
    assert_eq!(manager.loaded_actor_count().await, 1);
    wait_for_loaded(&manager, 0, Duration::from_secs(3)).await;

    // A read lazily rebuilds the actor from durable state, then unloads again.
    let stored = manager.read_messages(&thread_id).await.unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].plain_text(), "first");
    assert_eq!(manager.loaded_actor_count().await, 1);
    wait_for_loaded(&manager, 0, Duration::from_secs(3)).await;

    let second = manager
        .submit_user_message(&thread_id, "second")
        .await
        .unwrap();
    assert_eq!(second.message.seq, 2);
    assert_eq!(second.message.parent_id.as_deref(), Some(first.id.as_str()));
    wait_for_loaded(&manager, 0, Duration::from_secs(3)).await;

    let stored = manager.read_messages(&thread_id).await.unwrap();
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[1].plain_text(), "second");
    let runs = engine.list_runs(&thread_id).await.unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|run| run.status == RunStatus::Pending));
    wait_for_loaded(&manager, 0, Duration::from_secs(3)).await;
}

#[tokio::test]
async fn in_flight_driver_call_keeps_actor_loaded_until_completion() {
    let (_dir, engine, thread_id) = setup_engine().await;
    let entered = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let model = FakeModel::new([Script::Gated {
        text: "late reply",
        entered: entered.clone(),
        gate: gate.clone(),
    }]);
    let driver = driver(&engine, model.clone(), None);
    let manager = ActorManager::with_driver_and_idle_timeout(
        engine.clone(),
        driver,
        Duration::from_millis(30),
    );
    let submitted = manager
        .submit_user_message(&thread_id, "slow")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .expect("model was not entered");

    // Several idle timeouts elapse while the detached model task is in flight.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(manager.loaded_actor_count().await, 1);
    assert!(!engine
        .get_run(&submitted.run_id)
        .await
        .unwrap()
        .status
        .is_terminal());
    // The mailbox still serves reads while driving.
    let messages = tokio::time::timeout(
        Duration::from_millis(500),
        manager.read_messages(&thread_id),
    )
    .await
    .expect("read blocked behind model call")
    .unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(manager.loaded_actor_count().await, 1);

    gate.notify_one();
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread_id))
        .await
        .expect("driver did not finish")
        .unwrap();
    let done = engine.get_run(&submitted.run_id).await.unwrap();
    assert_eq!(done.status, RunStatus::Completed);
    let messages = manager.read_messages(&thread_id).await.unwrap();
    assert_eq!(messages.last().unwrap().plain_text(), "late reply");
    assert_eq!(model.calls(), 1);
    wait_for_loaded(&manager, 0, Duration::from_secs(3)).await;
}

#[tokio::test]
async fn waiting_approval_may_unload_then_fresh_actor_approval_resumes_run() {
    let (_dir, engine, thread_id) = setup_engine().await;
    let model = FakeModel::new([risky_call(), Script::Text("finished after approval")]);
    let backend = ApprovalBackend::new();
    let driver = driver(&engine, model.clone(), Some(backend.clone()));
    let manager = ActorManager::with_driver(engine.clone(), driver)
        .with_idle_timeout(Duration::from_millis(30));
    let submitted = manager
        .submit_user_message(&thread_id, "run risky")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread_id))
        .await
        .expect("driver did not settle on approval wait")
        .unwrap();
    let waiting = engine.get_run(&submitted.run_id).await.unwrap();
    assert_eq!(waiting.status, RunStatus::Waiting);
    assert_eq!(waiting.wait_kind, Some(WaitKind::Approval));
    let approvals = engine.approvals_for_run(&submitted.run_id).await.unwrap();
    assert_eq!(approvals.len(), 1);
    assert_eq!(approvals[0].status, ApprovalStatus::Pending);
    assert_eq!(backend.call_count(), 0);

    // A durable approval wait is scheduler-idle, so the actor unloads.
    wait_for_loaded(&manager, 0, Duration::from_secs(3)).await;
    assert_eq!(
        engine.get_run(&submitted.run_id).await.unwrap().status,
        RunStatus::Waiting
    );
    assert_eq!(
        engine.approvals_for_run(&submitted.run_id).await.unwrap()[0].status,
        ApprovalStatus::Pending
    );

    // The manager rebuilds the actor; deciding through it resumes the Run.
    let fresh = manager.actor(&thread_id).await.unwrap();
    assert_eq!(manager.loaded_actor_count().await, 1);
    let approved = fresh
        .decide_approval(&approvals[0].id, true, "operator")
        .await
        .unwrap();
    assert_eq!(approved.status, ApprovalStatus::Approved);
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread_id))
        .await
        .expect("fresh actor did not resume approved run")
        .unwrap();
    let done = engine.get_run(&submitted.run_id).await.unwrap();
    assert_eq!(done.status, RunStatus::Completed);
    assert_eq!(backend.call_count(), 1);
    assert_eq!(model.calls(), 2);
    let messages = manager.read_messages(&thread_id).await.unwrap();
    assert_eq!(
        messages.last().unwrap().plain_text(),
        "finished after approval"
    );
    wait_for_loaded(&manager, 0, Duration::from_secs(3)).await;
}

#[tokio::test]
async fn concurrent_commands_survive_tiny_idle_timeout_unload_races() {
    let (_dir, engine, thread_id) = setup_engine().await;
    let manager = ActorManager::new(engine.clone()).with_idle_timeout(Duration::from_millis(2));
    let total = 48usize;
    let mut submits = Vec::new();
    for index in 0..total {
        let manager = manager.clone();
        let thread_id = thread_id.clone();
        submits.push(tokio::spawn(async move {
            for _ in 0..(index % 5) {
                tokio::task::yield_now().await;
            }
            manager
                .submit_user_message(&thread_id, format!("stress-{index}"))
                .await
                .map(|message| (index, message))
        }));
    }
    let mut readers = Vec::new();
    for _ in 0..8 {
        let manager = manager.clone();
        let thread_id = thread_id.clone();
        readers.push(tokio::spawn(async move {
            let mut last_len = 0usize;
            for _ in 0..6 {
                let messages = manager.read_messages(&thread_id).await?;
                for (index, message) in messages.iter().enumerate() {
                    assert_eq!(message.seq, index as u64 + 1);
                }
                assert!(messages.len() >= last_len, "snapshot went backwards");
                last_len = messages.len();
                tokio::task::yield_now().await;
            }
            Ok::<(), EngineError>(())
        }));
    }

    let mut submitted = Vec::new();
    for (index, task) in submits.into_iter().enumerate() {
        let (index, message) = task
            .await
            .unwrap()
            .unwrap_or_else(|error| panic!("submit {index} failed: {error}"));
        assert_eq!(message.message.plain_text(), format!("stress-{index}"));
        submitted.push(message.message);
    }
    for task in readers {
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("reader task timed out")
            .unwrap()
            .expect("read failed during unload race");
    }
    assert_eq!(submitted.len(), total);
    submitted.sort_by_key(|message| message.seq);
    for (index, message) in submitted.iter().enumerate() {
        assert_eq!(message.seq, index as u64 + 1);
    }
    let mut ids = HashSet::new();
    for (index, message) in submitted.iter().enumerate() {
        assert!(ids.insert(message.id.clone()), "duplicate message id");
        assert_eq!(
            message.parent_id.as_deref(),
            if index == 0 {
                None
            } else {
                Some(submitted[index - 1].id.as_str())
            }
        );
    }
    let texts: HashSet<String> = submitted
        .iter()
        .map(|message| message.plain_text())
        .collect();
    assert_eq!(texts.len(), total);
    let stored = manager.read_messages(&thread_id).await.unwrap();
    assert_eq!(stored.len(), total);
    let runs = engine.list_runs(&thread_id).await.unwrap();
    assert_eq!(runs.len(), total);
    assert!(runs.iter().all(|run| run.status == RunStatus::Pending));
    wait_for_loaded(&manager, 0, Duration::from_secs(3)).await;
}

#[tokio::test]
async fn stale_thread_actor_handle_conflicts_promptly_while_manager_recreates() {
    let (_dir, _engine, thread_id) = setup_engine().await;
    let manager = ActorManager::new(_engine.clone()).with_idle_timeout(Duration::from_millis(30));
    let first = manager
        .submit_user_message(&thread_id, "before unload")
        .await
        .unwrap();
    let stale = manager.actor(&thread_id).await.unwrap();
    wait_for_loaded(&manager, 0, Duration::from_secs(3)).await;

    let error = tokio::time::timeout(
        Duration::from_millis(500),
        stale.submit_user_message("through stale handle"),
    )
    .await
    .expect("stale handle hung instead of failing")
    .expect_err("stale handle must not accept commands");
    assert!(
        matches!(&error, EngineError::Conflict(message) if message.contains("no longer loaded")),
        "unexpected stale error: {error}"
    );
    let error = tokio::time::timeout(Duration::from_millis(500), stale.read_messages())
        .await
        .expect("stale read hung")
        .expect_err("stale read must fail");
    assert!(
        matches!(error, EngineError::Conflict(_)),
        "unexpected: {error}"
    );
    // The failed stale command was never persisted.
    assert_eq!(manager.read_messages(&thread_id).await.unwrap().len(), 1);
    assert_eq!(manager.loaded_actor_count().await, 1);

    let fresh = manager
        .submit_user_message(&thread_id, "after unload")
        .await
        .unwrap();
    assert_eq!(fresh.message.seq, 2);
    assert_eq!(
        fresh.message.parent_id.as_deref(),
        Some(first.message.id.as_str())
    );
    // The recreated actor is a different generation and stays loaded.
    let fresh_handle = manager.actor(&thread_id).await.unwrap();
    assert_eq!(manager.loaded_actor_count().await, 1);
    let error = tokio::time::timeout(Duration::from_millis(500), stale.read_messages())
        .await
        .expect("stale handle hung after recreation")
        .expect_err("stale handle must not reach the recreated actor");
    assert!(
        matches!(error, EngineError::Conflict(_)),
        "unexpected: {error}"
    );
    assert_eq!(manager.loaded_actor_count().await, 1);
    assert_eq!(fresh_handle.read_messages().await.unwrap().len(), 2);
    wait_for_loaded(&manager, 0, Duration::from_secs(3)).await;
}

#[tokio::test]
async fn default_timeout_is_five_minutes_and_zero_disables_unloading() {
    let (_dir, engine, thread_id) = setup_engine().await;
    let default_manager = ActorManager::new(engine.clone());
    assert_eq!(
        default_manager.idle_timeout(),
        ActorManager::DEFAULT_IDLE_TIMEOUT
    );
    assert_eq!(ActorManager::DEFAULT_IDLE_TIMEOUT, Duration::from_secs(300));

    let manager = ActorManager::new(engine.clone()).with_idle_timeout(Duration::ZERO);
    assert_eq!(manager.idle_timeout(), Duration::ZERO);
    manager
        .submit_user_message(&thread_id, "keep loaded")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(manager.loaded_actor_count().await, 1);

    // A live setter takes effect when the actor next enters its idle wait.
    manager.set_idle_timeout(Duration::from_millis(10));
    assert_eq!(manager.idle_timeout(), Duration::from_millis(10));
    manager.read_messages(&thread_id).await.unwrap();
    wait_for_loaded(&manager, 0, Duration::from_secs(3)).await;
}
