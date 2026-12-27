use std::collections::VecDeque;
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
    ActorManager, ApprovalStatus, ContentPart, EffectKind, EffectStatus, Engine, EngineOptions,
    MessageEntry, RunDriver, RunStatus, WaitKind,
};
use personal_agent_pi_ai::{
    now_millis, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock,
    DoneReason, StopReason, ToolDefinition, Usage,
};

#[derive(Clone)]
struct ScriptedCall {
    id: &'static str,
    name: &'static str,
    arguments: serde_json::Value,
}

enum Script {
    Calls(Vec<ScriptedCall>),
    Text(&'static str),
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
        response_id: Some("resp-actor-approval".into()),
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

async fn setup(
    scripts: Vec<Script>,
) -> (
    tempfile::TempDir,
    Engine,
    ActorManager,
    Arc<ApprovalBackend>,
    Arc<FakeModel>,
    String,
) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let model = FakeModel::new(scripts);
    let backend = ApprovalBackend::new();
    let driver = RunDriver::new(
        engine.clone(),
        model.clone(),
        Some("actor approval test"),
        "actor-approval-test",
    )
    .with_tools(backend.clone());
    let manager = ActorManager::with_driver(engine.clone(), driver);
    let agent = engine.create_agent("actor approval test").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    (dir, engine, manager, backend, model, thread.id)
}

#[tokio::test]
async fn approval_decision_through_actor_wakes_driver_and_executes_exactly_once() {
    let (_dir, engine, manager, backend, model, thread_id) =
        setup(vec![risky_call(), Script::Text("finished after approval")]).await;
    let submitted = manager
        .submit_user_message(&thread_id, "run risky")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread_id))
        .await
        .unwrap()
        .unwrap();
    let waiting = engine.get_run(&submitted.run_id).await.unwrap();
    assert_eq!(waiting.status, RunStatus::Waiting);
    assert_eq!(waiting.wait_kind, Some(WaitKind::Approval));
    assert_eq!(backend.call_count(), 0);
    assert_eq!(model.calls(), 1);
    let approvals = engine.approvals_for_run(&submitted.run_id).await.unwrap();
    assert_eq!(approvals.len(), 1);
    assert_eq!(approvals[0].status, ApprovalStatus::Pending);
    assert_eq!(approvals[0].tool_call_id, "call-risky");
    assert_eq!(approvals[0].worker_id.as_deref(), Some("worker-a"));
    assert_eq!(approvals[0].working_dir.as_deref(), Some("/workspace"));
    assert_eq!(approvals[0].policy_version, "policy-v1");
    assert_eq!(waiting.wait_ref.as_deref(), Some(approvals[0].id.as_str()));
    let before = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(
        before.len(),
        2,
        "assistant tool call committed, no synthetic tool result yet"
    );
    // Operator decision goes through the ThreadActor. The actor must reply to
    // the decision and then wake the detached driver for resume without an
    // explicit caller resume/wake.
    let actor = manager.actor(&thread_id).await.unwrap();
    let approved = actor
        .decide_approval(&approvals[0].id, true, "operator")
        .await
        .unwrap();
    assert_eq!(approved.status, ApprovalStatus::Approved);
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread_id))
        .await
        .unwrap()
        .unwrap();
    let done = engine.get_run(&submitted.run_id).await.unwrap();
    assert_eq!(done.status, RunStatus::Completed);
    assert_eq!(backend.call_count(), 1);
    assert_eq!(model.calls(), 2);
    let effects = engine.effects_for_run(&submitted.run_id).await.unwrap();
    assert_eq!(
        effects
            .iter()
            .filter(|e| e.kind == EffectKind::Tool && e.status == EffectStatus::Succeeded)
            .count(),
        1
    );
    let messages = manager.read_messages(&thread_id).await.unwrap();
    let results: Vec<(bool, String)> = messages.iter().flat_map(tool_results).collect();
    assert_eq!(results.len(), 1);
    assert!(!results[0].0);
    assert!(results[0].1.contains("tool-output"), "{:?}", results[0]);
    assert_eq!(
        messages.last().unwrap().plain_text(),
        "finished after approval"
    );
}

#[tokio::test]
async fn denial_through_actor_resumes_without_dispatch_and_model_continues() {
    let (_dir, engine, manager, backend, model, thread_id) =
        setup(vec![risky_call(), Script::Text("handled denial")]).await;
    let submitted = manager
        .submit_user_message(&thread_id, "do not approve")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread_id))
        .await
        .unwrap()
        .unwrap();
    let approval = engine
        .approvals_for_run(&submitted.run_id)
        .await
        .unwrap()
        .remove(0);
    let actor = manager.actor(&thread_id).await.unwrap();
    assert_eq!(
        actor
            .decide_approval(&approval.id, false, "operator")
            .await
            .unwrap()
            .status,
        ApprovalStatus::Denied
    );
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread_id))
        .await
        .unwrap()
        .unwrap();
    let run = engine.get_run(&submitted.run_id).await.unwrap();
    assert_eq!(run.status, RunStatus::Completed);
    assert_eq!(backend.call_count(), 0);
    assert_eq!(model.calls(), 2);
    let effects = engine.effects_for_run(&submitted.run_id).await.unwrap();
    assert_eq!(
        effects
            .iter()
            .filter(|e| e.kind == EffectKind::Tool)
            .count(),
        0
    );
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    let results: Vec<(bool, String)> = messages.iter().flat_map(tool_results).collect();
    assert_eq!(results.len(), 1, "one real denial tool result");
    assert!(results[0].0, "denial must be marked is_error");
    assert!(
        results[0].1.contains("denied") || results[0].1.contains("approval"),
        "unexpected denial text: {}",
        results[0].1
    );
    assert_eq!(messages.last().unwrap().plain_text(), "handled denial");
}

fn tool_results(entry: &MessageEntry) -> Vec<(bool, String)> {
    entry
        .content
        .iter()
        .filter_map(|part| match part {
            ContentPart::ToolResult {
                content, is_error, ..
            } => Some((
                *is_error,
                content
                    .iter()
                    .filter_map(ContentPart::text_content)
                    .collect::<Vec<_>>()
                    .join("\n"),
            )),
            _ => None,
        })
        .collect()
}
