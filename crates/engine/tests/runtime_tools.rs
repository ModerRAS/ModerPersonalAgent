use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::StreamExt;
use personal_agent_agent_loop::{
    CancelToken, ModelClient, ModelError, ModelIdentity, ModelRequest, ToolInvocation,
};
use personal_agent_engine::tools::{ToolBackend, ToolExecutionContext, ToolExecutionResult};
use personal_agent_engine::{
    ContentPart, EffectAttempt, EffectKind, EffectStatus, Engine, EngineOptions, EntryStatus,
    MessageRole, Run, RunDriver, RunStatus,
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
    /// One assistant turn that asks for zero or more tool calls.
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
        response_id: Some("resp-tool".into()),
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
// Scripted fake tool backend
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum Reply {
    Success(&'static str),
    /// Real side effect succeeds but the backend observes cancellation while
    /// running; the recorded effect must still be Succeeded.
    SuccessThenCancel(&'static str),
    Failed(&'static str),
    Unknown(&'static str),
}

struct FakeBackend {
    definitions: Vec<ToolDefinition>,
    definitions_calls: AtomicUsize,
    calls: Mutex<Vec<ToolInvocation>>,
    contexts: Mutex<Vec<(String, u32, String, String)>>,
    replies: Mutex<VecDeque<Reply>>,
}

impl FakeBackend {
    fn new(definitions: Vec<ToolDefinition>, replies: impl IntoIterator<Item = Reply>) -> Self {
        Self {
            definitions,
            definitions_calls: AtomicUsize::new(0),
            calls: Mutex::new(Vec::new()),
            contexts: Mutex::new(Vec::new()),
            replies: Mutex::new(replies.into_iter().collect()),
        }
    }

    fn calls(&self) -> Vec<ToolInvocation> {
        self.calls.lock().unwrap().clone()
    }

    fn call_count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }

    fn contexts(&self) -> Vec<(String, u32, String, String)> {
        self.contexts.lock().unwrap().clone()
    }
}

#[async_trait]
impl ToolBackend for FakeBackend {
    async fn definitions(&self, _run: &Run) -> Result<Vec<ToolDefinition>, String> {
        self.definitions_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.definitions.clone())
    }

    async fn execute_for_effect(
        &self,
        context: &ToolExecutionContext<'_>,
        call: &ToolInvocation,
        cancel: &CancelToken,
    ) -> ToolExecutionResult {
        self.contexts.lock().unwrap().push((
            context.run_id.to_owned(),
            context.turn,
            context.tool_call_id.to_owned(),
            context.effect_key.to_owned(),
        ));
        // Prove the default trait path used by other backends can delegate to
        // the existing execute implementation without changing its result.
        self.execute(call, cancel).await
    }

    async fn execute(&self, call: &ToolInvocation, cancel: &CancelToken) -> ToolExecutionResult {
        self.calls.lock().unwrap().push(call.clone());
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("fake backend replies exhausted: unexpected duplicate execution");
        match reply {
            Reply::Success(text) => ToolExecutionResult::Success {
                content: vec![ContentBlock::Text { text: text.into() }],
                details: Some(serde_json::json!({ "tool": call.tool_name })),
            },
            Reply::SuccessThenCancel(text) => {
                cancel.cancel();
                ToolExecutionResult::Success {
                    content: vec![ContentBlock::Text { text: text.into() }],
                    details: None,
                }
            }
            Reply::Failed(message) => ToolExecutionResult::Failed {
                message: message.into(),
                details: Some(serde_json::json!({ "kind": "definitive" })),
            },
            Reply::Unknown(message) => ToolExecutionResult::Unknown {
                message: message.into(),
                details: None,
            },
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn echo_definition() -> ToolDefinition {
    ToolDefinition {
        name: "echo".into(),
        description: "Echo the supplied text back to the model.".into(),
        parameters: serde_json::json!({
            "type": "object",
            "properties": { "text": { "type": "string" } },
            "required": ["text"]
        }),
    }
}

fn call(id: &'static str, name: &'static str, text: &str) -> ScriptedCall {
    ScriptedCall {
        id,
        name,
        arguments: serde_json::json!({ "text": text }),
    }
}

async fn setup() -> (tempfile::TempDir, Engine, String, String) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine.create_agent("tool-loop-test").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    (dir, engine, agent.id, thread.id)
}

fn driver(engine: &Engine, model: Arc<FakeModel>, backend: Arc<FakeBackend>) -> RunDriver {
    RunDriver::new(
        engine.clone(),
        model,
        Some("You are a tool-loop test system prompt."),
        "tool-loop-driver",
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

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn successful_tool_call_persists_result_and_feeds_next_model_turn() {
    let (dir, engine, _agent, thread_id) = setup().await;
    engine
        .submit_user_message(&thread_id, "please use the echo tool")
        .await
        .unwrap();
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-1", "echo", "hello tool")]),
        Script::Text("the tool said hello tool"),
    ]));
    let backend = Arc::new(FakeBackend::new(
        vec![echo_definition()],
        [Reply::Success("echo: hello tool")],
    ));
    let outcome = driver(&engine, model.clone(), backend.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(outcome.run.status, RunStatus::Completed);
    assert_eq!(outcome.run.terminal_reason, None);
    assert_eq!(outcome.model_calls, 2);
    assert_eq!(model.call_count(), 2);
    // The backend executed exactly once with the loop's decoded invocation.
    assert_eq!(backend.call_count(), 1);
    let invoked = backend.calls();
    assert_eq!(invoked[0].tool_call_id, "call-1");
    assert_eq!(invoked[0].tool_name, "echo");
    assert_eq!(
        invoked[0].arguments,
        serde_json::json!({ "text": "hello tool" })
    );
    assert_eq!(invoked[0].turn, 1);
    assert_eq!(
        backend.contexts(),
        vec![(
            outcome.run_id.clone(),
            1,
            "call-1".into(),
            format!("tool:{}:1:call-1", outcome.run_id),
        )],
        "the dispatched backend receives the persisted Run/turn/call/effect identity once"
    );

    // First model request exposes the definition; the second sees the real
    // persisted tool result as a tool-result message.
    let requests = model.requests();
    assert_eq!(requests[0].tools, vec![echo_definition()]);
    let second = &requests[1];
    assert!(second.tools.contains(&echo_definition()));
    let tool_message = second.messages.iter().find_map(|message| match message {
        Message::ToolResult(result) => Some(result),
        _ => None,
    });
    let tool_message = tool_message.expect("second model turn must see the tool result");
    assert_eq!(tool_message.tool_call_id, "call-1");
    assert_eq!(tool_message.tool_name, "echo");
    assert!(!tool_message.is_error);
    assert_eq!(
        tool_message.content,
        vec![ContentBlock::Text {
            text: "echo: hello tool".into()
        }]
    );
    assert_eq!(
        tool_message.details,
        Some(serde_json::json!({ "tool": "echo" })),
        "structured diagnostics survive the historical replay into the next model turn"
    );

    // Durable transcript: user, assistant tool call, tool result, final answer.
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(messages.len(), 4);
    assert_eq!(messages[0].role, MessageRole::User);
    assert_eq!(messages[1].role, MessageRole::Assistant);
    assert!(messages[1].content.iter().any(|part| matches!(
        part,
        ContentPart::ToolCall { id, name, arguments }
            if id == "call-1" && name == "echo" && arguments == &serde_json::json!({ "text": "hello tool" })
    )));
    let tool_entry = &messages[2];
    assert_eq!(tool_entry.role, MessageRole::ToolResult);
    assert_eq!(tool_entry.message_type, "tool_result");
    assert_eq!(tool_entry.source_type, "tool");
    assert_eq!(tool_entry.source_id.as_deref(), Some("call-1"));
    assert_eq!(tool_entry.status, EntryStatus::Complete);
    assert_eq!(tool_entry.run_id.as_deref(), Some(outcome.run_id.as_str()));
    assert!(tool_entry.metadata.is_none());
    assert_eq!(
        tool_entry.content,
        vec![ContentPart::ToolResult {
            tool_call_id: "call-1".into(),
            tool_name: "echo".into(),
            content: vec![ContentPart::Text {
                text: "echo: hello tool".into()
            }],
            is_error: false,
            outcome: Some("succeeded".into()),
            details: Some(serde_json::json!({ "tool": "echo" })),
        }]
    );
    assert_eq!(messages[3].role, MessageRole::Assistant);
    assert_eq!(messages[3].plain_text(), "the tool said hello tool");
    assert_eq!(messages[3].status, EntryStatus::Complete);

    // Two Model + one Tool effect, all Succeeded; the tool effect is keyed by
    // run and call id and recorded a result hash.
    let effects = engine.effects_for_run(&outcome.run_id).await.unwrap();
    assert_eq!(effects.len(), 3);
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        2
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        1
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Failed),
        0
    );
    let tool_effect = effects.iter().find(|e| e.kind == EffectKind::Tool).unwrap();
    assert_eq!(tool_effect.target_key.as_deref(), Some("echo"));
    assert_eq!(tool_effect.error_code, None);
    assert!(tool_effect
        .idempotency_key
        .contains(outcome.run_id.as_str()));
    assert!(tool_effect.idempotency_key.contains("call-1"));
    let result_hash = tool_effect
        .result_hash
        .as_deref()
        .expect("tool result hash");
    assert_eq!(result_hash.len(), 64);
    assert!(result_hash.bytes().all(|b| b.is_ascii_hexdigit()));
    assert!(tool_effect.dispatched_at.is_some());
    assert!(tool_effect.finished_at.is_some());

    // A completed Run is not claimed again; the backend is never replayed.
    assert!(driver(&engine, model.clone(), backend.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .is_none());
    assert_eq!(backend.call_count(), 1);
    assert_eq!(model.call_count(), 2);

    // Structured diagnostics are durable, not only an in-memory replay aid.
    // Reopening the Engine reads the same non-secret Worker correlation fields
    // (for example job_id/artifact provenance) through the canonical transcript.
    drop(engine);
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let reopened_messages = reopened.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(
        reopened_messages[2].content[0],
        ContentPart::ToolResult {
            tool_call_id: "call-1".into(),
            tool_name: "echo".into(),
            content: vec![ContentPart::Text {
                text: "echo: hello tool".into()
            }],
            is_error: false,
            outcome: Some("succeeded".into()),
            details: Some(serde_json::json!({ "tool": "echo" })),
        }
    );
    assert_eq!(backend.call_count(), 1);
}

#[tokio::test]
async fn failed_tool_result_is_an_error_entry_and_the_loop_still_completes() {
    let (_dir, engine, _agent, thread_id) = setup().await;
    engine
        .submit_user_message(&thread_id, "run a failing tool")
        .await
        .unwrap();
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-fail", "echo", "boom")]),
        Script::Text("the tool failed, here is my answer"),
    ]));
    let backend = Arc::new(FakeBackend::new(
        vec![echo_definition()],
        [Reply::Failed("echo exploded definitively")],
    ));
    let outcome = driver(&engine, model.clone(), backend.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(outcome.run.status, RunStatus::Completed);
    assert_eq!(model.call_count(), 2);
    assert_eq!(backend.call_count(), 1);

    let effects = engine.effects_for_run(&outcome.run_id).await.unwrap();
    assert_eq!(effects.len(), 3);
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        2
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Failed),
        1
    );
    let tool_effect = effects.iter().find(|e| e.kind == EffectKind::Tool).unwrap();
    assert_eq!(tool_effect.error_code.as_deref(), Some("tool_failed"));
    assert_eq!(tool_effect.result_hash, None);
    assert_eq!(tool_effect.target_key.as_deref(), Some("echo"));

    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(messages.len(), 4);
    let results = tool_results(&messages);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "call-fail");
    assert!(results[0].1, "failed tool result must be is_error=true");
    assert!(results[0].2.contains("echo exploded definitively"));
    let entry = &messages[2];
    assert_eq!(entry.role, MessageRole::ToolResult);
    assert_eq!(entry.source_id.as_deref(), Some("call-fail"));
    assert_eq!(entry.status, EntryStatus::Complete);
    assert!(entry.metadata.is_none());
    assert!(matches!(
        &entry.content[0],
        ContentPart::ToolResult { is_error: true, outcome: Some(outcome), details: Some(details), .. }
            if outcome == "failed" && details == &serde_json::json!({ "kind": "definitive" })
    ));

    // The next model turn received the error result, not a silent retry.
    let requests = model.requests();
    let seen = requests[1]
        .messages
        .iter()
        .find_map(|message| match message {
            Message::ToolResult(result) => Some(result),
            _ => None,
        });
    let seen = seen.expect("model must receive the failed tool result");
    assert_eq!(seen.tool_call_id, "call-fail");
    assert!(seen.is_error);
    assert_eq!(
        seen.details,
        Some(serde_json::json!({ "kind": "definitive" }))
    );
    assert_eq!(
        messages.last().unwrap().plain_text(),
        "the tool failed, here is my answer"
    );
}

#[tokio::test]
async fn unknown_tool_outcome_stops_the_run_without_model_retry_or_replay() {
    let (_dir, engine, _agent, thread_id) = setup().await;
    engine
        .submit_user_message(&thread_id, "run an unknown-outcome tool")
        .await
        .unwrap();
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-unknown", "echo", "side effect")]),
        Script::Text("must never be requested"),
    ]));
    let backend = Arc::new(FakeBackend::new(
        vec![echo_definition()],
        [Reply::Unknown("connection lost after dispatch")],
    ));
    let outcome = driver(&engine, model.clone(), backend.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(outcome.run.status, RunStatus::Unknown);
    assert_eq!(outcome.model_calls, 1);
    assert_eq!(model.call_count(), 1, "the model must not be called again");
    assert_eq!(backend.call_count(), 1, "the tool must be executed once");

    let effects = engine.effects_for_run(&outcome.run_id).await.unwrap();
    assert_eq!(effects.len(), 2);
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        1
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Unknown),
        1
    );
    let tool_effect = effects.iter().find(|e| e.kind == EffectKind::Tool).unwrap();
    assert_eq!(
        tool_effect.error_code.as_deref(),
        Some("tool_outcome_unknown")
    );
    assert_eq!(tool_effect.result_hash, None);

    // The loop committed an explanatory error result for the transcript.
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    let results = tool_results(&messages);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "call-unknown");
    assert!(results[0].1);
    assert!(results[0].2.contains("connection lost after dispatch"));
    assert_eq!(messages.last().unwrap().role, MessageRole::ToolResult);

    // Re-driving the same driver or a fresh driver neither re-claims the Run
    // nor replays the backend; the persisted Unknown run stays terminal.
    for _ in 0..2 {
        let d = driver(&engine, model.clone(), backend.clone());
        let outcome = d.drive_next(&thread_id).await.unwrap();
        assert!(
            outcome.is_none(),
            "terminal Unknown run must not be claimed again"
        );
    }
    assert_eq!(backend.call_count(), 1);
    assert_eq!(model.call_count(), 1);
    let stored = engine.get_run(&outcome.run_id).await.unwrap();
    assert_eq!(stored.status, RunStatus::Unknown);
    assert_eq!(
        count_effects(
            &engine.effects_for_run(&outcome.run_id).await.unwrap(),
            EffectKind::Tool,
            EffectStatus::Unknown
        ),
        1
    );
}

#[tokio::test]
async fn definitions_reach_the_model_and_unknown_tool_names_never_reach_the_backend() {
    let (_dir, engine, _agent, thread_id) = setup().await;
    engine
        .submit_user_message(&thread_id, "call an undeclared tool")
        .await
        .unwrap();
    let definitions = vec![echo_definition()];
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-undeclared", "delete_everything", "now")]),
        Script::Text("that tool is not available"),
    ]));
    let backend = Arc::new(FakeBackend::new(definitions.clone(), []));
    let outcome = driver(&engine, model.clone(), backend.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(outcome.run.status, RunStatus::Completed);
    let requests = model.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].tools, definitions);
    assert_eq!(requests[1].tools, definitions);
    assert_eq!(backend.definitions_calls.load(Ordering::SeqCst), 2);
    // The undeclared call was rejected by the loop without any backend call
    // and without creating a Tool effect.
    assert_eq!(backend.call_count(), 0);
    let effects = engine.effects_for_run(&outcome.run_id).await.unwrap();
    assert_eq!(effects.len(), 2);
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        2
    );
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
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    let results = tool_results(&messages);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "call-undeclared");
    assert!(results[0].1);
    assert!(results[0].2.contains("delete_everything"));
    let seen = requests[1]
        .messages
        .iter()
        .find_map(|message| match message {
            Message::ToolResult(result) => Some(result),
            _ => None,
        });
    assert!(seen.expect("error result reaches model").is_error);
}

#[tokio::test]
async fn two_tool_calls_in_one_turn_get_distinct_effects_and_results() {
    let (_dir, engine, _agent, thread_id) = setup().await;
    engine
        .submit_user_message(&thread_id, "echo two things")
        .await
        .unwrap();
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![
            call("call-a", "echo", "first payload"),
            call("call-b", "echo", "second payload"),
        ]),
        Script::Text("both tools answered"),
    ]));
    let backend = Arc::new(FakeBackend::new(
        vec![echo_definition()],
        [
            Reply::Success("first result"),
            Reply::Success("second result"),
        ],
    ));
    let outcome = driver(&engine, model.clone(), backend.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(outcome.run.status, RunStatus::Completed);
    assert_eq!(outcome.model_calls, 2);
    let invoked = backend.calls();
    assert_eq!(invoked.len(), 2);
    assert_eq!(invoked[0].tool_call_id, "call-a");
    assert_eq!(invoked[1].tool_call_id, "call-b");
    assert_eq!(
        invoked[0].arguments,
        serde_json::json!({ "text": "first payload" })
    );
    assert_eq!(
        invoked[1].arguments,
        serde_json::json!({ "text": "second payload" })
    );

    let effects = engine.effects_for_run(&outcome.run_id).await.unwrap();
    assert_eq!(effects.len(), 4);
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        2
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        2
    );
    let tool_effects: Vec<_> = effects
        .iter()
        .filter(|e| e.kind == EffectKind::Tool)
        .collect();
    assert_ne!(tool_effects[0].id, tool_effects[1].id);
    assert_ne!(
        tool_effects[0].idempotency_key,
        tool_effects[1].idempotency_key
    );
    assert_ne!(tool_effects[0].payload_hash, tool_effects[1].payload_hash);
    assert_ne!(tool_effects[0].result_hash, tool_effects[1].result_hash);
    assert!(tool_effects.iter().all(|e| e.result_hash.is_some()));
    let keys: Vec<_> = tool_effects
        .iter()
        .map(|e| e.idempotency_key.as_str())
        .collect();
    assert!(keys.iter().any(|k| k.contains("call-a")));
    assert!(keys.iter().any(|k| k.contains("call-b")));
    assert!(keys.iter().all(|k| k.contains(outcome.run_id.as_str())));

    // Transcript order preserves both results against their own call ids.
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(messages.len(), 5);
    let results = tool_results(&messages);
    assert_eq!(
        results,
        vec![
            ("call-a".to_string(), false, "first result".to_string()),
            ("call-b".to_string(), false, "second result".to_string()),
        ]
    );
    // The second model turn carries both tool results in call order.
    let requests = model.requests();
    let seen: Vec<_> = requests[1]
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::ToolResult(result) => {
                Some((result.tool_call_id.as_str(), result.content.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].0, "call-a");
    assert_eq!(seen[1].0, "call-b");
    assert_eq!(
        seen[0].1,
        vec![ContentBlock::Text {
            text: "first result".into()
        }]
    );
    assert_eq!(
        seen[1].1,
        vec![ContentBlock::Text {
            text: "second result".into()
        }]
    );
}

#[tokio::test]
async fn duplicate_tool_call_id_is_refused_without_replaying_the_backend() {
    let (_dir, engine, _agent, thread_id) = setup().await;
    engine
        .submit_user_message(&thread_id, "duplicate call id")
        .await
        .unwrap();
    // Two blocks with the same id in one assistant turn: the first prepares,
    // dispatches and succeeds; the second hits the already-Succeeded effect.
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![
            call("dup-call", "echo", "only once"),
            call("dup-call", "echo", "only once"),
        ]),
        Script::Text("must not be requested"),
    ]));
    let backend = Arc::new(FakeBackend::new(
        vec![echo_definition()],
        [Reply::Success("executed once")],
    ));
    let outcome = driver(&engine, model.clone(), backend.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        backend.call_count(),
        1,
        "the duplicate call must not re-execute"
    );
    assert_eq!(
        model.call_count(),
        1,
        "Unknown refusal stops before the next model turn"
    );
    assert_ne!(outcome.run.status, RunStatus::Completed);
    assert_eq!(outcome.run.status, RunStatus::Failed);
    let effects = engine.effects_for_run(&outcome.run_id).await.unwrap();
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        1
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
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    let results = tool_results(&messages);
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].0, "dup-call");
    assert!(!results[0].1);
    assert_eq!(results[1].0, "dup-call");
    assert!(results[1].1);
    assert!(results[1].2.contains("refusing to replay"));
    let stored = engine.get_run(&outcome.run_id).await.unwrap();
    assert_eq!(stored.status, RunStatus::Failed);
}

#[tokio::test]
async fn tool_success_that_races_cancellation_is_recorded_succeeded_and_run_is_cancelled() {
    let (_dir, engine, _agent, thread_id) = setup().await;
    engine
        .submit_user_message(&thread_id, "cancel while the tool is finishing")
        .await
        .unwrap();
    let model = Arc::new(FakeModel::new([
        Script::Calls(vec![call("call-cancel", "echo", "work")]),
        Script::Text("must not be requested after cancellation"),
    ]));
    let backend = Arc::new(FakeBackend::new(
        vec![echo_definition()],
        [Reply::SuccessThenCancel("side effect completed")],
    ));
    let outcome = driver(&engine, model.clone(), backend.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(outcome.run.status, RunStatus::Cancelled);
    assert_eq!(model.call_count(), 1);
    assert_eq!(backend.call_count(), 1);
    let effects = engine.effects_for_run(&outcome.run_id).await.unwrap();
    assert_eq!(effects.len(), 2);
    assert_eq!(
        count_effects(&effects, EffectKind::Model, EffectStatus::Succeeded),
        1
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Succeeded),
        1
    );
    assert_eq!(
        count_effects(&effects, EffectKind::Tool, EffectStatus::Cancelled),
        0
    );
    // The durable effect records the real backend result (Succeeded) even
    // though the loop had already settled its own transcript/synthetic result
    // as a cancelled-after-dispatch tool result and never called the model again.
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    let results = tool_results(&messages);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "call-cancel");
    assert!(results[0].1);
    assert!(results[0].2.contains("cancelled"));
    assert_eq!(messages.last().unwrap().role, MessageRole::ToolResult);
}
