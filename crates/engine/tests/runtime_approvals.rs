use std::collections::{HashMap, VecDeque};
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
    sha256_json, ActorManager, ApprovalStatus, ContentPart, EffectAttempt, EffectKind,
    EffectStatus, Engine, EngineError, EngineOptions, EntryStatus, Run, RunDriver, RunStatus,
    WaitKind,
};
use personal_agent_pi_ai::{
    now_millis, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock,
    DoneReason, Message, StopReason, ToolDefinition, Usage,
};

// ---------------------------------------------------------------------------
// Scripted fake model
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ScriptedCall {
    id: &'static str,
    name: &'static str,
    arguments: serde_json::Value,
}

#[derive(Debug, Clone)]
enum Script {
    Calls(Vec<ScriptedCall>),
    Text(&'static str),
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

    fn requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().unwrap().clone()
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
        response_id: Some("resp-approval".into()),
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
                done.content.push(ContentBlock::Text {
                    text: text.to_string(),
                });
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
                        id: call.id.into(),
                        name: call.name.into(),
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

// ---------------------------------------------------------------------------
// Approval-aware fake backend
// ---------------------------------------------------------------------------

struct ApprovalBackend {
    definitions: Vec<ToolDefinition>,
    requirements: Mutex<HashMap<String, ApprovalRequirement>>,
    calls: Mutex<Vec<ToolInvocation>>,
}

impl ApprovalBackend {
    fn new() -> Self {
        Self {
            definitions: vec![
                ToolDefinition {
                    name: "echo".into(),
                    description: "Pre-authorized echo.".into(),
                    parameters: serde_json::json!({
                        "type": "object",
                        "properties": { "text": { "type": "string" } },
                        "required": ["text"]
                    }),
                },
                ToolDefinition {
                    name: "risky".into(),
                    description: "Potentially needs approval.".into(),
                    parameters: serde_json::json!({
                        "type": "object",
                        "properties": { "text": { "type": "string" } },
                        "required": ["text"]
                    }),
                },
            ],
            requirements: Mutex::new(HashMap::new()),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn require(&self, tool_name: &str, requirement: ApprovalRequirement) {
        self.requirements
            .lock()
            .unwrap()
            .insert(tool_name.to_owned(), requirement);
    }

    fn calls(&self) -> Vec<ToolInvocation> {
        self.calls.lock().unwrap().clone()
    }

    fn call_count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

#[async_trait]
impl ToolBackend for ApprovalBackend {
    async fn definitions(&self, _run: &Run) -> Result<Vec<ToolDefinition>, String> {
        Ok(self.definitions.clone())
    }

    async fn execute(&self, call: &ToolInvocation, _cancel: &CancelToken) -> ToolExecutionResult {
        self.calls.lock().unwrap().push(call.clone());
        let text = call
            .arguments
            .get("text")
            .and_then(|value| value.as_str())
            .unwrap_or("");
        ToolExecutionResult::Success {
            content: vec![ContentBlock::Text {
                text: format!("{} ran: {text}", call.tool_name),
            }],
            details: None,
        }
    }

    async fn approval_requirement(
        &self,
        _run: &Run,
        call: &ToolInvocation,
    ) -> Result<Option<ApprovalRequirement>, String> {
        Ok(self
            .requirements
            .lock()
            .unwrap()
            .get(&call.tool_name)
            .cloned())
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn call(id: &'static str, name: &'static str, text: &str) -> ScriptedCall {
    ScriptedCall {
        id,
        name,
        arguments: serde_json::json!({ "text": text }),
    }
}

fn invocation(turn: u32, id: &str, name: &str, text: &str) -> ToolInvocation {
    ToolInvocation {
        turn,
        tool_call_id: id.into(),
        tool_name: name.into(),
        arguments: serde_json::json!({ "text": text }),
    }
}

async fn setup() -> (tempfile::TempDir, Engine, String, String) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine.create_agent("approval-driver-test").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let submitted = engine
        .submit_user_message(&thread.id, "please use the tools")
        .await
        .unwrap();
    (dir, engine, thread.id, submitted.run_id)
}

fn driver(engine: &Engine, model: Arc<FakeModel>, backend: Arc<ApprovalBackend>) -> RunDriver {
    RunDriver::new(
        engine.clone(),
        model,
        Some("You are an approval-gated tool test."),
        "approval-driver",
    )
    .with_tools(backend)
}

fn count_effects(effects: &[EffectAttempt], kind: EffectKind, status: EffectStatus) -> usize {
    effects
        .iter()
        .filter(|effect| effect.kind == kind && effect.status == status)
        .count()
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

fn policy() -> ApprovalRequirement {
    ApprovalRequirement::new("policy-v1")
        .with_worker("worker-a")
        .with_working_dir("/work")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn approval_parks_before_dispatch_and_restart_resumes_to_completion_once() {
    let (dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("approved and done"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());

    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    assert_eq!(waiting.run.wait_kind, Some(WaitKind::Approval));
    assert_eq!(waiting.model_calls, 1);
    assert_eq!(model.call_count(), 1);
    assert_eq!(
        backend.call_count(),
        0,
        "no tool may dispatch before approval"
    );

    let approvals = engine.approvals_for_run(&run_id).await.unwrap();
    assert_eq!(approvals.len(), 1);
    let approval = approvals[0].clone();
    assert_eq!(approval.run_id, run_id);
    assert_eq!(approval.tool_call_id, "call-1");
    assert_eq!(approval.tool_name, "risky");
    assert_eq!(approval.worker_id.as_deref(), Some("worker-a"));
    assert_eq!(approval.working_dir.as_deref(), Some("/work"));
    assert_eq!(approval.policy_version, "policy-v1");
    assert_eq!(approval.status, ApprovalStatus::Pending);
    assert_eq!(approval.expires_at, None);
    assert_eq!(waiting.run.wait_ref.as_deref(), Some(approval.id.as_str()));
    let expected_invocation = invocation(1, "call-1", "risky", "danger");
    let expected_hash = sha256_json(&expected_invocation).unwrap();
    assert_eq!(approval.payload_hash, expected_hash);

    // Durable control state: one model effect, zero tool effects, and the
    // transcript ends at the assistant tool call with no synthetic result.
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        1
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        0
    );
    let messages = engine.read_thread_messages(&thread).await.unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].role, personal_agent_engine::MessageRole::User);
    assert_eq!(
        messages[1].role,
        personal_agent_engine::MessageRole::Assistant
    );
    assert_eq!(messages[1].status, EntryStatus::Complete);
    assert!(tool_results(&messages).is_empty());

    // Still pending: nothing actionable and nothing dispatched.
    assert!(d.resume_waiting(&run_id).await.unwrap().is_none());
    assert_eq!(backend.call_count(), 0);
    assert_eq!(model.call_count(), 1);

    let approved = engine
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();
    assert_eq!(approved.status, ApprovalStatus::Approved);
    assert!(matches!(
        engine
            .decide_approval(&approval.id, false, "operator")
            .await,
        Err(EngineError::Conflict(_))
    ));

    // Simulated crash/restart: drop the driver and Engine, reopen the data dir.
    drop(d);
    drop(engine);
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let resumed_driver = driver(&reopened, model.clone(), backend.clone());
    let finished = resumed_driver
        .resume_waiting(&run_id)
        .await
        .unwrap()
        .expect("an approved wait must be actionable");
    assert_eq!(finished.run.status, RunStatus::Completed);
    assert_eq!(finished.model_calls, 1);
    assert_eq!(model.call_count(), 2);
    assert_eq!(backend.call_count(), 1);
    assert_eq!(backend.calls()[0], expected_invocation);
    assert_eq!(backend.calls()[0].turn, 1);

    let effects = reopened.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        2
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        1
    );
    let tool_effect = effects.iter().find(|e| e.kind == EffectKind::Tool).unwrap();
    assert_eq!(
        tool_effect.idempotency_key,
        format!("tool:{run_id}:1:call-1")
    );
    assert_eq!(tool_effect.payload_hash, approval.payload_hash);
    let messages = reopened.read_thread_messages(&thread).await.unwrap();
    assert_eq!(messages.len(), 4);
    assert_eq!(
        tool_results(&messages),
        vec![("call-1".to_owned(), false, "risky ran: danger".to_owned())]
    );
    assert_eq!(messages[3].plain_text(), "approved and done");

    // A completed Run never dispatches or asks the model again.
    assert!(resumed_driver
        .resume_waiting(&run_id)
        .await
        .unwrap()
        .is_none());
    assert!(resumed_driver.drive_next(&thread).await.unwrap().is_none());
    assert_eq!(backend.call_count(), 1);
    assert_eq!(model.call_count(), 2);
}

#[tokio::test]
async fn denied_approval_never_dispatches_and_its_error_result_lets_the_model_continue() {
    let (_dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("model recovered after denial"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());

    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    let approval = engine.approvals_for_run(&run_id).await.unwrap()[0].clone();
    let denied = engine
        .decide_approval(&approval.id, false, "operator")
        .await
        .unwrap();
    assert_eq!(denied.status, ApprovalStatus::Denied);
    // Conflicting explicit decision follows decide_approval semantics.
    assert!(matches!(
        engine.decide_approval(&approval.id, true, "operator").await,
        Err(EngineError::Conflict(_))
    ));
    assert_eq!(
        engine.get_approval(&approval.id).await.unwrap().status,
        ApprovalStatus::Denied
    );

    let finished = d.resume_waiting(&run_id).await.unwrap().unwrap();
    assert_eq!(finished.run.status, RunStatus::Completed);
    assert_eq!(
        backend.call_count(),
        0,
        "a denied call must never invoke the backend"
    );
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        0
    );
    assert_eq!(
        effects
            .iter()
            .filter(|e| e.kind == EffectKind::Tool)
            .count(),
        0
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        2
    );
    assert_eq!(model.call_count(), 2);
    let messages = engine.read_thread_messages(&thread).await.unwrap();
    assert_eq!(messages.len(), 4);
    let results = tool_results(&messages);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "call-1");
    assert!(
        results[0].1,
        "a denied approval must be a real error tool result"
    );
    assert!(
        results[0].2.contains("denied"),
        "unexpected text: {}",
        results[0].2
    );
    assert_eq!(messages[3].plain_text(), "model recovered after denial");

    let requests = model.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        requests[1].messages.iter().any(|message| matches!(
            message,
            Message::ToolResult(result)
                if result.tool_call_id == "call-1" && result.is_error
        )),
        "the next model turn must observe the denial as an error tool result"
    );
}

#[tokio::test]
async fn expired_deadline_is_enforced_without_a_decision_and_never_dispatches() {
    let (_dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("model recovered after expiry"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    // Generous slack so creating the Run/wait/approval under a loaded machine
    // (all workspace test binaries and real subprocess fixtures in parallel)
    // cannot accidentally cross the deadline before the preliminary assertions.
    // This 5s window is only test setup tolerance; expiry is still exercised by
    // the real wall clock crossing this durable deadline below.
    let deadline = now_millis() as i64 + 5_000;
    backend.require("risky", policy().with_expires_at(deadline));
    let d = driver(&engine, model.clone(), backend.clone());

    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    assert_eq!(waiting.run.wait_deadline_at, Some(deadline));
    let approval = engine.approvals_for_run(&run_id).await.unwrap()[0].clone();
    assert_eq!(approval.expires_at, Some(deadline));
    assert!(d.resume_waiting(&run_id).await.unwrap().is_none());

    // No explicit decide_approval call: the wall clock passes expires_at and
    // resume_waiting enforces the deadline itself.
    tokio::time::sleep(Duration::from_millis(5_100)).await;
    let finished = d.resume_waiting(&run_id).await.unwrap().unwrap();
    assert_eq!(finished.run.status, RunStatus::Completed);
    assert_eq!(
        backend.call_count(),
        0,
        "an expired approval must never dispatch"
    );
    assert_eq!(
        engine.get_approval(&approval.id).await.unwrap().status,
        ApprovalStatus::Expired
    );
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        effects
            .iter()
            .filter(|e| e.kind == EffectKind::Tool)
            .count(),
        0
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        2
    );
    let results = tool_results(&engine.read_thread_messages(&thread).await.unwrap());
    assert_eq!(results.len(), 1);
    assert!(results[0].1);
    assert!(
        results[0].2.contains("expired"),
        "unexpected text: {}",
        results[0].2
    );
    assert_eq!(model.call_count(), 2);
}

#[tokio::test]
async fn cancellation_while_waiting_cancels_pending_approvals_and_never_dispatches() {
    let (_dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("must never be requested"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());

    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    let approval = engine.approvals_for_run(&run_id).await.unwrap()[0].clone();

    let cancelled = engine.request_cancel(&run_id).await.unwrap();
    assert_eq!(cancelled.status, RunStatus::Cancelled);
    assert!(cancelled.cancel_requested);
    assert_eq!(
        engine.get_approval(&approval.id).await.unwrap().status,
        ApprovalStatus::Cancelled
    );
    assert!(matches!(
        engine.decide_approval(&approval.id, true, "operator").await,
        Err(EngineError::Conflict(_))
    ));

    // Cancelled/pending Runs cannot be resumed into a dispatch.
    assert!(d.resume_waiting(&run_id).await.unwrap().is_none());
    assert!(d.drive_next(&thread).await.unwrap().is_none());
    assert_eq!(backend.call_count(), 0);
    assert_eq!(model.call_count(), 1);
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        effects
            .iter()
            .filter(|e| e.kind == EffectKind::Tool)
            .count(),
        0
    );
    assert!(tool_results(&engine.read_thread_messages(&thread).await.unwrap()).is_empty());
}

#[tokio::test]
async fn turn_preflight_waits_for_all_calls_then_partial_decisions_produce_mixed_results() {
    let (_dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![
            call("call-a", "echo", "safe payload"),
            call("call-b", "risky", "first risky"),
            call("call-c", "risky", "second risky"),
        ]),
        Script::Text("all settled"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());

    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    assert_eq!(model.call_count(), 1);
    assert_eq!(
        backend.call_count(),
        0,
        "turn preflight must hold even the pre-authorized call until approvals exist"
    );
    let approvals = engine.approvals_for_run(&run_id).await.unwrap();
    assert_eq!(approvals.len(), 2);
    let approval_b = approvals
        .iter()
        .find(|a| a.tool_call_id == "call-b")
        .unwrap()
        .clone();
    let approval_c = approvals
        .iter()
        .find(|a| a.tool_call_id == "call-c")
        .unwrap()
        .clone();
    assert_eq!(approval_b.status, ApprovalStatus::Pending);
    assert_eq!(approval_c.status, ApprovalStatus::Pending);
    assert_eq!(
        waiting.run.wait_ref.as_deref(),
        Some(approval_b.id.as_str())
    );
    assert_eq!(
        approval_b.payload_hash,
        sha256_json(&invocation(1, "call-b", "risky", "first risky")).unwrap()
    );
    assert_eq!(
        approval_c.payload_hash,
        sha256_json(&invocation(1, "call-c", "risky", "second risky")).unwrap()
    );
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        effects
            .iter()
            .filter(|e| e.kind == EffectKind::Tool)
            .count(),
        0
    );
    assert!(tool_results(&engine.read_thread_messages(&thread).await.unwrap()).is_empty());

    // Approve only call-b: the pre-authorized call-a and approved call-b run,
    // call-c still waits, and the Run parks again on call-c's approval.
    engine
        .decide_approval(&approval_b.id, true, "operator")
        .await
        .unwrap();
    let partial = d.resume_waiting(&run_id).await.unwrap().unwrap();
    assert_eq!(partial.run.status, RunStatus::Waiting);
    assert_eq!(
        partial.run.wait_ref.as_deref(),
        Some(approval_c.id.as_str())
    );
    assert_eq!(
        partial.model_calls, 0,
        "no model turn until every call has a result"
    );
    assert_eq!(backend.call_count(), 2);
    let called: Vec<String> = backend
        .calls()
        .iter()
        .map(|c| c.tool_call_id.clone())
        .collect();
    assert_eq!(called, vec!["call-a", "call-b"]);
    let results = tool_results(&engine.read_thread_messages(&thread).await.unwrap());
    assert_eq!(results.len(), 2);
    assert_eq!(
        results[0],
        ("call-a".into(), false, "echo ran: safe payload".into())
    );
    assert_eq!(
        results[1],
        ("call-b".into(), false, "risky ran: first risky".into())
    );
    assert_eq!(model.call_count(), 1);

    // Deny call-c: it never reaches the backend, its committed result is a real
    // error tool result, and the next model turn sees all three results.
    engine
        .decide_approval(&approval_c.id, false, "operator")
        .await
        .unwrap();
    let finished = d.resume_waiting(&run_id).await.unwrap().unwrap();
    assert_eq!(finished.run.status, RunStatus::Completed);
    assert_eq!(model.call_count(), 2);
    assert_eq!(backend.call_count(), 2, "call-c must never be dispatched");
    let results = tool_results(&engine.read_thread_messages(&thread).await.unwrap());
    assert_eq!(results.len(), 3);
    assert_eq!(results[2].0, "call-c");
    assert!(results[2].1);
    assert!(
        results[2].2.contains("denied"),
        "unexpected text: {}",
        results[2].2
    );
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        2
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        2
    );
    let requests = model.requests();
    assert_eq!(requests.len(), 2);
    let flags: Vec<(String, bool)> = requests[1]
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::ToolResult(result) => Some((result.tool_call_id.clone(), result.is_error)),
            _ => None,
        })
        .collect();
    assert_eq!(
        flags,
        vec![
            ("call-a".into(), false),
            ("call-b".into(), false),
            ("call-c".into(), true),
        ]
    );
}

#[tokio::test]
async fn stale_approval_after_policy_change_is_rejected_without_dispatch() {
    let (_dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("model recovered from stale approval"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());

    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    let approval = engine.approvals_for_run(&run_id).await.unwrap()[0].clone();
    engine
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();

    // Policy changes after approval: a different policy version and target
    // Worker mean the old approval does not bind the invocation anymore.
    backend.require(
        "risky",
        ApprovalRequirement::new("policy-v2")
            .with_worker("worker-b")
            .with_working_dir("/work"),
    );
    let finished = d.resume_waiting(&run_id).await.unwrap().unwrap();
    assert_eq!(finished.run.status, RunStatus::Completed);
    assert_eq!(
        backend.call_count(),
        0,
        "a stale approval must never authorize dispatch"
    );
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        effects
            .iter()
            .filter(|e| e.kind == EffectKind::Tool)
            .count(),
        0
    );
    assert_eq!(
        engine.get_approval(&approval.id).await.unwrap().status,
        ApprovalStatus::Approved,
        "the decision row is kept, but it is not honored after the binding drift"
    );
    let results = tool_results(&engine.read_thread_messages(&thread).await.unwrap());
    assert_eq!(results.len(), 1);
    assert!(results[0].1);
    assert!(
        results[0].2.contains("stale"),
        "unexpected text: {}",
        results[0].2
    );
    assert_eq!(model.call_count(), 2);
}

#[tokio::test]
async fn prepared_effect_left_before_dispatch_is_completed_once_on_resume() {
    let (dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("done after prepared resume"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());

    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    let approval = engine.approvals_for_run(&run_id).await.unwrap()[0].clone();
    engine
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();

    // Simulate an older process that prepared the effect (no dispatch yet)
    // and died before crossing the dispatch boundary.
    let expected_invocation = invocation(1, "call-1", "risky", "danger");
    let hash = sha256_json(&expected_invocation).unwrap();
    assert_eq!(hash, approval.payload_hash);
    let prepared = engine
        .prepare_effect(
            &run_id,
            EffectKind::Tool,
            &format!("tool:{run_id}:1:call-1"),
            Some("risky"),
            &hash,
        )
        .await
        .unwrap();
    assert_eq!(prepared.status, EffectStatus::Prepared);
    assert_eq!(backend.call_count(), 0);

    drop(d);
    drop(engine);
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let replay = driver(&reopened, model.clone(), backend.clone());
    let finished = replay.resume_waiting(&run_id).await.unwrap().unwrap();
    assert_eq!(finished.run.status, RunStatus::Completed);
    assert_eq!(
        backend.call_count(),
        1,
        "a Prepared effect was never dispatched and may dispatch once"
    );
    assert_eq!(backend.calls()[0], expected_invocation);
    let effects = reopened.effects_for_run(&run_id).await.unwrap();
    let tool_effects: Vec<_> = effects
        .iter()
        .filter(|e| e.kind == EffectKind::Tool)
        .collect();
    assert_eq!(tool_effects.len(), 1);
    assert_eq!(tool_effects[0].id, prepared.id);
    assert_eq!(tool_effects[0].status, EffectStatus::Succeeded);
    assert_eq!(tool_effects[0].attempt_no, 1);
    let results = tool_results(&reopened.read_thread_messages(&thread).await.unwrap());
    assert_eq!(
        results,
        vec![("call-1".into(), false, "risky ran: danger".into())]
    );
    assert_eq!(model.call_count(), 2);
}

#[tokio::test]
async fn dispatched_effect_without_terminal_settles_unknown_and_is_never_redispatched() {
    let (dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("must never be requested"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());

    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    let approval = engine.approvals_for_run(&run_id).await.unwrap()[0].clone();
    engine
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();

    // Simulate a prior process that crossed the dispatch boundary and died
    // before observing a terminal tool outcome.
    let expected_invocation = invocation(1, "call-1", "risky", "danger");
    let hash = sha256_json(&expected_invocation).unwrap();
    let prepared = engine
        .prepare_effect(
            &run_id,
            EffectKind::Tool,
            &format!("tool:{run_id}:1:call-1"),
            Some("risky"),
            &hash,
        )
        .await
        .unwrap();
    let dispatched = engine
        .mark_effect_dispatched(&prepared.id, 0)
        .await
        .unwrap();
    assert_eq!(dispatched.status, EffectStatus::Dispatched);

    drop(d);
    drop(engine);
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let replay = driver(&reopened, model.clone(), backend.clone());
    let finished = replay.resume_waiting(&run_id).await.unwrap().unwrap();
    assert_eq!(finished.run.status, RunStatus::Unknown);
    assert_eq!(
        backend.call_count(),
        0,
        "a dispatched effect must never be re-dispatched"
    );
    assert_eq!(
        model.call_count(),
        1,
        "an unknown effect must stop the Run without a model call"
    );
    let effects = reopened.effects_for_run(&run_id).await.unwrap();
    let tool_effect = effects.iter().find(|e| e.kind == EffectKind::Tool).unwrap();
    assert_eq!(tool_effect.id, prepared.id);
    assert_eq!(tool_effect.status, EffectStatus::Unknown);
    assert_eq!(tool_effect.result_hash, None);
    assert_eq!(tool_effect.attempt_no, 1);
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        1
    );
    let messages = reopened.read_thread_messages(&thread).await.unwrap();
    let results = tool_results(&messages);
    assert_eq!(results.len(), 1);
    assert!(results[0].1);
    assert!(
        results[0].2.contains("unknown"),
        "unexpected text: {}",
        results[0].2
    );
    assert_eq!(
        messages.last().unwrap().role,
        personal_agent_engine::MessageRole::ToolResult
    );

    // Terminal Unknown Run: neither resume nor drive_next retries anything.
    assert!(replay.resume_waiting(&run_id).await.unwrap().is_none());
    assert!(replay.drive_next(&thread).await.unwrap().is_none());
    assert_eq!(backend.call_count(), 0);
    assert_eq!(model.call_count(), 1);
}

#[tokio::test]
async fn approvals_in_later_turns_keep_absolute_turn_binding_and_single_effects() {
    let (_dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-echo", "echo", "safe")]),
        Script::Calls(vec![call("call-risky-1", "risky", "first risky")]),
        Script::Calls(vec![call("call-risky-2", "risky", "second risky")]),
        Script::Text("both approved turns done"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());

    // Turn 1: pre-authorized echo executes. Turn 2: risky call parks the Run.
    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    assert_eq!(model.call_count(), 2);
    assert_eq!(backend.call_count(), 1);
    assert_eq!(backend.calls()[0].tool_call_id, "call-echo");
    assert_eq!(backend.calls()[0].turn, 1);
    let approvals = engine.approvals_for_run(&run_id).await.unwrap();
    assert_eq!(approvals.len(), 1);
    let first = approvals[0].clone();
    assert_eq!(first.tool_call_id, "call-risky-1");
    assert_eq!(
        first.payload_hash,
        sha256_json(&invocation(2, "call-risky-1", "risky", "first risky")).unwrap()
    );
    assert_eq!(waiting.run.wait_ref.as_deref(), Some(first.id.as_str()));

    // Resume after approval: the driver executes the approved call outside the
    // loop, then starts a fresh continuation. The next model turn asks for a
    // different risky call whose binding uses absolute turn 3 (not loop turn 1).
    engine
        .decide_approval(&first.id, true, "operator")
        .await
        .unwrap();
    let waiting_again = d.resume_waiting(&run_id).await.unwrap().unwrap();
    assert_eq!(waiting_again.run.status, RunStatus::Waiting);
    assert_eq!(model.call_count(), 3);
    assert_eq!(backend.call_count(), 2);
    assert_eq!(backend.calls()[1].tool_call_id, "call-risky-1");
    assert_eq!(backend.calls()[1].turn, 2);
    let approvals = engine.approvals_for_run(&run_id).await.unwrap();
    assert_eq!(approvals.len(), 2);
    let second = approvals
        .iter()
        .find(|a| a.tool_call_id == "call-risky-2")
        .unwrap()
        .clone();
    assert_eq!(second.status, ApprovalStatus::Pending);
    assert_eq!(
        second.payload_hash,
        sha256_json(&invocation(3, "call-risky-2", "risky", "second risky")).unwrap()
    );
    assert_eq!(
        waiting_again.run.wait_ref.as_deref(),
        Some(second.id.as_str())
    );

    engine
        .decide_approval(&second.id, true, "operator")
        .await
        .unwrap();
    let finished = d.resume_waiting(&run_id).await.unwrap().unwrap();
    assert_eq!(finished.run.status, RunStatus::Completed);
    assert_eq!(model.call_count(), 4);
    assert_eq!(backend.call_count(), 3);
    let called: Vec<String> = backend
        .calls()
        .iter()
        .map(|c| c.tool_call_id.clone())
        .collect();
    assert_eq!(called, vec!["call-echo", "call-risky-1", "call-risky-2"]);
    assert_eq!(backend.calls()[2].turn, 3);

    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        4
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        3
    );
    let mut keys: Vec<&str> = effects
        .iter()
        .filter(|e| e.kind == EffectKind::Tool)
        .map(|e| e.idempotency_key.as_str())
        .collect();
    keys.sort_unstable();
    let mut expected_keys = [
        format!("tool:{run_id}:1:call-echo"),
        format!("tool:{run_id}:2:call-risky-1"),
        format!("tool:{run_id}:3:call-risky-2"),
    ];
    expected_keys.sort();
    let expected_keys: Vec<&str> = expected_keys.iter().map(String::as_str).collect();
    assert_eq!(keys, expected_keys);
    let tool_effects: Vec<&EffectAttempt> = effects
        .iter()
        .filter(|e| e.kind == EffectKind::Tool)
        .collect();
    assert_eq!(tool_effects.len(), 3);
    assert!(tool_effects.iter().all(|e| e.attempt_no == 1));
    assert!(tool_effects
        .iter()
        .any(|e| e.payload_hash == first.payload_hash));
    assert!(tool_effects
        .iter()
        .any(|e| e.payload_hash == second.payload_hash));
    assert_eq!(engine.read_thread_messages(&thread).await.unwrap().len(), 8);
}

#[tokio::test]
async fn policy_deadline_already_in_the_past_returns_an_error_result_without_waiting() {
    let (_dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("recovered from expired request"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy().with_expires_at(1));
    let d = driver(&engine, model.clone(), backend.clone());

    let outcome = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(outcome.run.status, RunStatus::Completed);
    assert_eq!(outcome.model_calls, 2);
    assert_eq!(backend.call_count(), 0);
    assert!(engine.approvals_for_run(&run_id).await.unwrap().is_empty());
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert!(effects.iter().all(|e| e.kind != EffectKind::Tool));
    let results = tool_results(&engine.read_thread_messages(&thread).await.unwrap());
    assert_eq!(results.len(), 1);
    assert!(results[0].1);
    assert!(
        results[0].2.contains("expired"),
        "unexpected text: {}",
        results[0].2
    );
    assert_eq!(model.call_count(), 2);
}

#[tokio::test]
async fn approved_row_does_not_authorize_a_run_that_is_no_longer_waiting() {
    let (_dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("must never be requested"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());

    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    let approval = engine.approvals_for_run(&run_id).await.unwrap()[0].clone();
    engine
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();

    // Somebody claims the Run by generation and leaves it Running (not Waiting).
    // resume_waiting must refuse to drive an approval that is not attached to a
    // currently waiting claim, and no backend dispatch may follow.
    let claimed = engine
        .resume_waiting_run(&run_id, waiting.run.wait_generation, "other-driver", 10_000)
        .await
        .unwrap();
    assert_eq!(claimed.status, RunStatus::Running);
    assert!(d.resume_waiting(&run_id).await.unwrap().is_none());
    assert_eq!(backend.call_count(), 0);
    assert_eq!(model.call_count(), 1);
    assert!(engine
        .effects_for_run(&run_id)
        .await
        .unwrap()
        .iter()
        .all(|e| e.kind != EffectKind::Tool));
    assert!(tool_results(&engine.read_thread_messages(&thread).await.unwrap()).is_empty());
}
#[tokio::test]
async fn claimed_approval_resume_crash_before_dispatch_is_restored_and_auto_finishes_once() {
    let (dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("finished after recovered approval"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());
    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    let approval = engine.approvals_for_run(&run_id).await.unwrap()[0].clone();
    engine
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();
    // Simulate a hard crash after resume_waiting_run's CAS but before any tool
    // effect was prepared or dispatched. The durable state is Running + approved.
    let claimed = engine
        .resume_waiting_run(
            &run_id,
            waiting.run.wait_generation,
            "crashed-resume-driver",
            30_000,
        )
        .await
        .unwrap();
    assert_eq!(claimed.status, RunStatus::Running);
    assert_eq!(backend.call_count(), 0);
    assert_eq!(model.call_count(), 1);
    assert!(engine
        .effects_for_run(&run_id)
        .await
        .unwrap()
        .iter()
        .all(|e| e.kind != EffectKind::Tool));
    assert!(tool_results(&engine.read_thread_messages(&thread).await.unwrap()).is_empty());
    drop(d);
    drop(engine);

    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let restarted = driver(&engine, model.clone(), backend.clone());
    let recovered = restarted.recover_abandoned_runs(&thread).await.unwrap();
    assert_eq!(recovered.len(), 1);
    let restored = &recovered[0];
    assert_eq!(restored.id, run_id);
    assert_eq!(restored.status, RunStatus::Waiting);
    assert_eq!(restored.wait_kind, Some(WaitKind::Approval));
    assert_eq!(restored.wait_ref.as_deref(), Some(approval.id.as_str()));
    assert_eq!(restored.wait_generation, claimed.wait_generation + 1);
    assert_eq!(restored.lease_owner, None);
    // The abandoned claimant's generation is fenced out.
    assert!(matches!(
        engine
            .resume_waiting_run(&run_id, claimed.wait_generation, "stale-driver", 30_000)
            .await,
        Err(EngineError::Conflict(_))
    ));
    // Recovery itself never dispatches or calls the model.
    assert_eq!(backend.call_count(), 0);
    assert_eq!(model.call_count(), 1);
    assert!(engine
        .effects_for_run(&run_id)
        .await
        .unwrap()
        .iter()
        .all(|e| e.kind != EffectKind::Tool));
    assert!(tool_results(&engine.read_thread_messages(&thread).await.unwrap()).is_empty());

    // A fresh ActorManager's startup wake sees the restored actionable wait and
    // resumes it automatically without a new operator decision.
    let manager = ActorManager::with_driver(engine.clone(), restarted);
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread))
        .await
        .expect("startup auto-resume timed out")
        .unwrap();
    let done = engine.get_run(&run_id).await.unwrap();
    assert_eq!(done.status, RunStatus::Completed);
    assert_eq!(backend.call_count(), 1);
    assert_eq!(model.call_count(), 2);
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        1
    );
    let tool_effects: Vec<_> = effects
        .iter()
        .filter(|e| e.kind == EffectKind::Tool)
        .collect();
    assert_eq!(tool_effects[0].attempt_no, 1);
    let messages = engine.read_thread_messages(&thread).await.unwrap();
    assert_eq!(
        messages.last().unwrap().plain_text(),
        "finished after recovered approval"
    );
    assert!(manager.wait_for_idle(&thread).await.is_ok());
}

#[tokio::test]
async fn claimed_approval_resume_crash_with_prepared_effect_keeps_it_for_single_dispatch() {
    let (dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("finished prepared"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());
    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    let approval = engine.approvals_for_run(&run_id).await.unwrap()[0].clone();
    engine
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();
    let claimed = engine
        .resume_waiting_run(
            &run_id,
            waiting.run.wait_generation,
            "crashed-after-prepare",
            30_000,
        )
        .await
        .unwrap();
    // Crash after the driver durably prepared the tool effect but before the
    // dispatch linearization. This effect was never dispatched.
    let key = format!("tool:{run_id}:1:call-1");
    let prepared = engine
        .prepare_effect(
            &run_id,
            EffectKind::Tool,
            &key,
            Some("risky"),
            &approval.payload_hash,
        )
        .await
        .unwrap();
    assert_eq!(prepared.status, EffectStatus::Prepared);
    assert_eq!(backend.call_count(), 0);
    drop(d);
    drop(engine);

    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let restarted = driver(&engine, model.clone(), backend.clone());
    let recovered = restarted.recover_abandoned_runs(&thread).await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].status, RunStatus::Waiting);
    assert_eq!(recovered[0].wait_generation, claimed.wait_generation + 1);
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    let still_prepared: Vec<_> = effects
        .iter()
        .filter(|e| e.kind == EffectKind::Tool)
        .collect();
    assert_eq!(still_prepared.len(), 1);
    assert_eq!(still_prepared[0].id, prepared.id);
    assert_eq!(still_prepared[0].status, EffectStatus::Prepared);
    assert_eq!(still_prepared[0].attempt_no, 1);
    assert_eq!(backend.call_count(), 0);

    let manager = ActorManager::with_driver(engine.clone(), restarted);
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread))
        .await
        .expect("prepared-effect resume timed out")
        .unwrap();
    assert_eq!(
        engine.get_run(&run_id).await.unwrap().status,
        RunStatus::Completed
    );
    assert_eq!(backend.call_count(), 1);
    assert_eq!(model.call_count(), 2);
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    let tools: Vec<_> = effects
        .iter()
        .filter(|e| e.kind == EffectKind::Tool)
        .collect();
    assert_eq!(
        tools.len(),
        1,
        "the prepared effect id must be reused, not duplicated"
    );
    assert_eq!(tools[0].id, prepared.id);
    assert_eq!(tools[0].status, EffectStatus::Succeeded);
    assert_eq!(tools[0].attempt_no, 1);
}

#[tokio::test]
async fn claimed_approval_resume_crash_with_dispatched_effect_becomes_unknown_without_redispatch() {
    let (dir, engine, thread, run_id) = setup().await;
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "risky", "danger")]),
        Script::Text("must never be requested after unknown tool"),
    ]));
    let backend = Arc::new(ApprovalBackend::new());
    backend.require("risky", policy());
    let d = driver(&engine, model.clone(), backend.clone());
    let waiting = d.drive_next(&thread).await.unwrap().unwrap();
    let approval = engine.approvals_for_run(&run_id).await.unwrap()[0].clone();
    engine
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();
    engine
        .resume_waiting_run(
            &run_id,
            waiting.run.wait_generation,
            "crashed-after-dispatch",
            30_000,
        )
        .await
        .unwrap();
    let key = format!("tool:{run_id}:1:call-1");
    let prepared = engine
        .prepare_effect(
            &run_id,
            EffectKind::Tool,
            &key,
            Some("risky"),
            &approval.payload_hash,
        )
        .await
        .unwrap();
    let dispatched = engine
        .mark_effect_dispatched(&prepared.id, 0)
        .await
        .unwrap();
    assert_eq!(dispatched.status, EffectStatus::Dispatched);
    // No real backend invocation: the crash happened at the dispatch boundary,
    // so its outcome is unknowable and must never be replayed.
    assert_eq!(backend.call_count(), 0);
    drop(d);
    drop(engine);

    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let restarted = driver(&engine, model.clone(), backend.clone());
    let recovered = restarted.recover_abandoned_runs(&thread).await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].status, RunStatus::Unknown);
    assert_eq!(recovered[0].wait_kind, None);
    assert_ne!(recovered[0].status, RunStatus::Waiting);
    let effects = engine.effects_for_run(&run_id).await.unwrap();
    let tools: Vec<_> = effects
        .iter()
        .filter(|e| e.kind == EffectKind::Tool)
        .collect();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].id, prepared.id);
    assert_eq!(tools[0].status, EffectStatus::Unknown);
    assert_eq!(tools[0].attempt_no, 1);
    assert_eq!(tools[0].error_code.as_deref(), Some("recovered_in_flight"));
    assert!(restarted.resume_waiting(&run_id).await.unwrap().is_none());
    assert!(restarted
        .resume_ready_approvals(&thread)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(backend.call_count(), 0);
    assert_eq!(model.call_count(), 1);
}
