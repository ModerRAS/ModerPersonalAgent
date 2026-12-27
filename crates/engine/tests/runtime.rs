use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::StreamExt;
use personal_agent_agent_loop::{
    CancelToken, ModelClient, ModelError, ModelIdentity, ModelRequest,
};
use personal_agent_engine::{
    sha256_json, ContentPart, EffectKind, EffectOutcome, EffectStatus, Engine, EngineOptions,
    EntryStatus, MessageDraft, MessageRole, RunDriver, RunStatus,
};
use personal_agent_pi_ai::{
    now_millis, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock,
    DoneReason, ErrorReason, Message, StopReason, Usage,
};

#[derive(Debug, Clone)]
enum Script {
    Text(&'static str),
    Error(&'static str),
    Aborted(&'static str),
    MissingTerminal,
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
    fn request_snapshots(&self) -> Vec<ModelRequest> {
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
        response_id: Some("resp-1".into()),
        usage: Usage {
            input_tokens: 3,
            output_tokens: 2,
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
            .expect("fake model script exhausted: unexpected retry");
        let start = base_message(StopReason::Stop);
        let events: Vec<AssistantMessageEvent> = match script {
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
            Script::Error(message) => {
                let mut error = base_message(StopReason::Error);
                error.error_message = Some(message.to_string());
                vec![
                    AssistantMessageEvent::Start { partial: start },
                    AssistantMessageEvent::Error {
                        reason: ErrorReason::Error,
                        error,
                    },
                ]
            }
            Script::Aborted(message) => {
                let mut error = base_message(StopReason::Aborted);
                error.error_message = Some(message.to_string());
                vec![
                    AssistantMessageEvent::Start { partial: start },
                    AssistantMessageEvent::Error {
                        reason: ErrorReason::Aborted,
                        error,
                    },
                ]
            }
            Script::MissingTerminal => vec![AssistantMessageEvent::Start { partial: start }],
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

async fn setup() -> (tempfile::TempDir, Engine, String, String) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine.create_agent("driver-test").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    (dir, engine, agent.id, thread.id)
}

fn driver(engine: &Engine, fake: Arc<FakeModel>) -> RunDriver {
    RunDriver::new(
        engine.clone(),
        fake,
        Some("You are a test system prompt."),
        "driver-test",
    )
}

#[tokio::test]
async fn text_turn_commits_messages_and_succeeds_model_effect_once() {
    let (_dir, engine, _agent, thread_id) = setup().await;
    engine
        .submit_user_message(&thread_id, "hello")
        .await
        .unwrap();
    let fake = Arc::new(FakeModel::new([Script::Text("world")]));
    let outcome = driver(&engine, fake.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Completed);
    assert_eq!(outcome.model_calls, 1);
    assert_eq!(fake.call_count(), 1);
    assert_eq!(
        fake.request_snapshots()[0].system_prompt.as_deref(),
        Some("You are a test system prompt.")
    );
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].role, MessageRole::User);
    assert_eq!(messages[1].role, MessageRole::Assistant);
    assert_eq!(messages[1].plain_text(), "world");
    assert_eq!(messages[1].run_id.as_deref(), Some(outcome.run_id.as_str()));
    assert_eq!(messages[1].status, EntryStatus::Complete);
    let meta = messages[1].metadata.as_ref().unwrap();
    assert_eq!(meta.provider.as_deref(), Some("fake-provider"));
    assert_eq!(meta.response_id.as_deref(), Some("resp-1"));
    assert_eq!(meta.usage.as_ref().unwrap().output_tokens, 2);
    let effects = engine.effects_for_run(&outcome.run_id).await.unwrap();
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0].kind, EffectKind::Model);
    assert_eq!(effects[0].status, EffectStatus::Succeeded);
    assert_eq!(
        effects[0].target_key.as_deref(),
        Some("fake-api/fake-provider/fake-model")
    );
    assert!(effects[0].result_hash.is_some());
    assert!(driver(&engine, fake.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .is_none());
    assert_eq!(fake.call_count(), 1);
}

#[tokio::test]
async fn provider_error_fails_effect_and_run_without_retry() {
    let (_dir, engine, _agent, thread_id) = setup().await;
    engine
        .submit_user_message(&thread_id, "hello")
        .await
        .unwrap();
    let fake = Arc::new(FakeModel::new([Script::Error("explicit provider failure")]));
    let outcome = driver(&engine, fake.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Failed);
    assert_eq!(outcome.model_calls, 1);
    assert!(outcome
        .error
        .as_deref()
        .unwrap_or("")
        .contains("explicit provider failure"));
    let effects = engine.effects_for_run(&outcome.run_id).await.unwrap();
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0].status, EffectStatus::Failed);
    assert_eq!(fake.call_count(), 1);
    assert!(driver(&engine, fake.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .is_none());
    assert_eq!(fake.call_count(), 1);
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(messages.last().unwrap().status, EntryStatus::Failed);
}

#[tokio::test]
async fn aborted_stream_is_cancelled_effect_and_not_replayed() {
    let (_dir, engine, _agent, thread_id) = setup().await;
    engine
        .submit_user_message(&thread_id, "hello")
        .await
        .unwrap();
    let fake = Arc::new(FakeModel::new([Script::Aborted("provider aborted")]));
    let outcome = driver(&engine, fake.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();
    // A provider-side abort without a caller cancellation is a terminal model
    // failure in the loop, while the effect records the aborted terminal outcome.
    assert_eq!(outcome.run.status, RunStatus::Failed);
    let effects = engine.effects_for_run(&outcome.run_id).await.unwrap();
    assert_eq!(effects[0].status, EffectStatus::Cancelled);
    assert_eq!(fake.call_count(), 1);
}

#[tokio::test]
async fn missing_terminal_after_dispatch_is_unknown_and_never_replayed() {
    let (dir, engine, _agent, thread_id) = setup().await;
    engine
        .submit_user_message(&thread_id, "hello")
        .await
        .unwrap();
    let fake = Arc::new(FakeModel::new([Script::MissingTerminal]));
    let outcome = driver(&engine, fake.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Unknown);
    assert_eq!(fake.call_count(), 1);
    let effects = engine.effects_for_run(&outcome.run_id).await.unwrap();
    assert_eq!(effects[0].status, EffectStatus::Unknown);
    assert!(driver(&engine, fake.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .is_none());
    assert_eq!(fake.call_count(), 1);
    // Reopening and running recovery does not change the terminal Run or resend.
    drop(engine);
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let second = Arc::new(FakeModel::new([]));
    let recovered = driver(&reopened, second.clone())
        .recover_abandoned_runs(&thread_id)
        .await
        .unwrap();
    assert!(recovered.is_empty());
    assert_eq!(second.call_count(), 0);
    assert_eq!(
        reopened.get_run(&outcome.run_id).await.unwrap().status,
        RunStatus::Unknown
    );
}

#[tokio::test]
async fn queued_prompts_are_excluded_from_prior_turn_and_reordered_after_it() {
    let (_dir, engine, _agent, thread_id) = setup().await;
    let first = engine
        .submit_user_message(&thread_id, "prompt-one")
        .await
        .unwrap();
    let second = engine
        .submit_user_message(&thread_id, "prompt-two")
        .await
        .unwrap();
    let fake = Arc::new(FakeModel::new([
        Script::Text("answer-one"),
        Script::Text("answer-two"),
    ]));
    let outcome1 = driver(&engine, fake.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome1.run.id, first.run_id);
    assert_eq!(
        outcome1.run.base_seq, 2,
        "claim pins the current head watermark"
    );
    assert_eq!(
        outcome1.run.prompt_entry_id.as_deref(),
        Some(first.message.id.as_str())
    );
    let snapshots = fake.request_snapshots();
    assert_eq!(
        snapshots[0].messages.len(),
        1,
        "later queued prompt must not leak into Run 1"
    );
    assert_eq!(message_text(&snapshots[0].messages[0]), "prompt-one");
    let outcome2 = driver(&engine, fake.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome2.run.id, second.run_id);
    assert_eq!(outcome2.run.status, RunStatus::Completed);
    assert_eq!(
        outcome2.run.prompt_entry_id.as_deref(),
        Some(second.message.id.as_str())
    );
    let snapshots = fake.request_snapshots();
    assert_eq!(snapshots[1].messages.len(), 3);
    assert_eq!(message_text(&snapshots[1].messages[0]), "prompt-one");
    assert_eq!(message_text(&snapshots[1].messages[1]), "answer-one");
    assert_eq!(message_text(&snapshots[1].messages[2]), "prompt-two");
    assert_eq!(outcome2.model_calls, 1);
    assert_eq!(fake.call_count(), 2);
}

fn message_text(message: &Message) -> String {
    let blocks = match message {
        Message::User(u) => &u.content,
        Message::Assistant(a) => &a.content,
        Message::ToolResult(t) => &t.content,
    };
    blocks
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn recovery_marks_dispatched_effect_unknown_without_model_call() {
    let (dir, engine, _agent, thread_id) = setup().await;
    let submitted = engine
        .submit_user_message(&thread_id, "crash me")
        .await
        .unwrap();
    let claimed = engine
        .begin_next_run(&thread_id, "dead-driver", 1_000)
        .await
        .unwrap()
        .unwrap();
    let hash = sha256_json(&serde_json::json!({"request":"was-sent"})).unwrap();
    let effect = engine
        .prepare_effect(&claimed.id, EffectKind::Model, "dead-call", None, &hash)
        .await
        .unwrap();
    let effect = engine.mark_effect_dispatched(&effect.id, 0).await.unwrap();
    assert_eq!(effect.status, EffectStatus::Dispatched);
    drop(engine);
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let fake = Arc::new(FakeModel::new([]));
    let recovered = driver(&reopened, fake.clone())
        .recover_abandoned_runs(&thread_id)
        .await
        .unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].id, submitted.run_id);
    assert_eq!(recovered[0].status, RunStatus::Unknown);
    assert_eq!(fake.call_count(), 0);
    assert_eq!(
        reopened.get_effect(&effect.id).await.unwrap().status,
        EffectStatus::Unknown
    );
    // Recovery is idempotent.
    assert!(driver(&reopened, fake.clone())
        .recover_abandoned_runs(&thread_id)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(fake.call_count(), 0);
}

#[tokio::test]
async fn recovery_finishes_completed_run_if_final_assistant_was_committed() {
    let (dir, engine, _agent, thread_id) = setup().await;
    let submitted = engine
        .submit_user_message(&thread_id, "already answered")
        .await
        .unwrap();
    let claimed = engine
        .begin_next_run(&thread_id, "dead-driver", 1_000)
        .await
        .unwrap()
        .unwrap();
    let hash = sha256_json(&serde_json::json!({"request":"done"})).unwrap();
    let effect = engine
        .prepare_effect(&claimed.id, EffectKind::Model, "dead-call", None, &hash)
        .await
        .unwrap();
    let effect = engine.mark_effect_dispatched(&effect.id, 0).await.unwrap();
    let message = AssistantMessage {
        content: vec![ContentBlock::Text {
            text: "committed before crash".into(),
        }],
        stop_reason: StopReason::Stop,
        ..base_message(StopReason::Stop)
    };
    let done_hash = sha256_json(&message).unwrap();
    engine
        .finish_effect(&effect.id, EffectOutcome::Succeeded, Some(&done_hash), None)
        .await
        .unwrap();
    let mut draft = MessageDraft::assistant(
        &claimed.id,
        vec![ContentPart::text("committed before crash")],
        EntryStatus::Complete,
    );
    draft.metadata = Some(personal_agent_engine::AssistantMetadata {
        api: Some("fake-api".into()),
        provider: Some("fake-provider".into()),
        model: Some("fake-model".into()),
        response_id: Some("resp-1".into()),
        usage: Some(Usage::default()),
        error_message: None,
        provider_meta: None,
    });
    let entry = engine.append_message(&thread_id, draft).await.unwrap();
    assert_eq!(entry.role, MessageRole::Assistant);
    // Simulate crash after committing the final assistant message, before finish_run.
    drop(engine);
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let fake = Arc::new(FakeModel::new([]));
    let recovered = driver(&reopened, fake.clone())
        .recover_abandoned_runs(&thread_id)
        .await
        .unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].id, submitted.run_id);
    assert_eq!(recovered[0].status, RunStatus::Completed);
    assert_eq!(fake.call_count(), 0);
    assert!(driver(&reopened, fake.clone())
        .drive_next(&thread_id)
        .await
        .unwrap()
        .is_none());
    assert_eq!(fake.call_count(), 0);
}

#[tokio::test]
async fn provider_model_client_exposes_provider_identity() {
    use personal_agent_agent_loop::ModelClient;
    use personal_agent_engine::ProviderModelClient;
    use personal_agent_pi_ai::{ApiKind, EnvCredentialResolver, MemoryEnv, ModelSpec, Provider};
    let model = ModelSpec::new(
        "custom",
        "m1",
        ApiKind::OpenAiCompletions,
        "https://example.invalid/v1",
    );
    let creds =
        EnvCredentialResolver::new(Arc::new(MemoryEnv::new().with("FAKE_KEY", "test-only")))
            .bind("custom", "FAKE_KEY");
    let provider = Provider::new(model, Arc::new(creds)).unwrap();
    let client = ProviderModelClient::new(provider);
    let identity = client.model_identity();
    assert_eq!(identity.api, "openai-completions");
    assert_eq!(identity.provider, "custom");
    assert_eq!(identity.model, "m1");
}
