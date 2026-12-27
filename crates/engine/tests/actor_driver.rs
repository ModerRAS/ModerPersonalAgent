use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use personal_agent_agent_loop::{
    CancelToken, ModelClient, ModelError, ModelIdentity, ModelRequest,
};
use personal_agent_engine::{ActorManager, Engine, EngineOptions, RunDriver, RunStatus};
use personal_agent_pi_ai::{
    now_millis, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock,
    DoneReason, Message, StopReason, Usage,
};
use tokio::sync::Notify;

enum Script {
    Text(&'static str),
    Gated {
        text: &'static str,
        entered: Arc<Notify>,
        gate: Arc<Notify>,
    },
}

struct FakeModel {
    scripts: Mutex<VecDeque<Script>>,
    requests: Mutex<Vec<ModelRequest>>,
    calls: AtomicUsize,
}

impl FakeModel {
    fn new(scripts: impl IntoIterator<Item = Script>) -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(scripts.into_iter().collect()),
            requests: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        })
    }
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
    fn requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().unwrap().clone()
    }
}

fn done_message(text: &str) -> AssistantMessage {
    AssistantMessage {
        content: vec![ContentBlock::Text {
            text: text.to_string(),
        }],
        api: "fake-api".into(),
        provider: "fake-provider".into(),
        model: "fake-model".into(),
        response_id: None,
        usage: Usage {
            input_tokens: 1,
            output_tokens: 1,
            ..Usage::default()
        },
        stop_reason: StopReason::Stop,
        error_message: None,
        timestamp: now_millis(),
        provider_meta: None,
    }
}

fn start_message() -> AssistantMessage {
    let mut message = done_message("");
    message.content.clear();
    message
}

#[async_trait]
impl ModelClient for FakeModel {
    async fn stream(
        &self,
        request: ModelRequest,
        _cancel: CancelToken,
    ) -> Result<AssistantMessageEventStream, ModelError> {
        self.requests.lock().unwrap().push(request);
        self.calls.fetch_add(1, Ordering::SeqCst);
        let script = self
            .scripts
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected extra model request");
        let text = match script {
            Script::Text(text) => text,
            Script::Gated {
                text,
                entered,
                gate,
            } => {
                entered.notify_one();
                gate.notified().await;
                text
            }
        };
        let done = done_message(text);
        let events = vec![
            AssistantMessageEvent::Start {
                partial: start_message(),
            },
            AssistantMessageEvent::Done {
                reason: DoneReason::Stop,
                message: done,
            },
        ];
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

fn driver(engine: &Engine, fake: Arc<FakeModel>) -> RunDriver {
    RunDriver::new(
        engine.clone(),
        fake,
        Some("actor auto-drive test"),
        "actor-driver-test",
    )
}

async fn setup(fake: Arc<FakeModel>) -> (tempfile::TempDir, Engine, ActorManager, String) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let manager = ActorManager::with_driver(engine.clone(), driver(&engine, fake));
    let agent = engine.create_agent("actor driver test").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    (dir, engine, manager, thread.id)
}

#[tokio::test]
async fn submit_wakes_detached_driver_and_wait_for_idle_observes_completion() {
    let fake = FakeModel::new([Script::Text("自动驱动完成")]);
    let (_dir, engine, manager, thread_id) = setup(fake.clone()).await;
    assert!(manager.has_driver());
    let submitted = manager
        .submit_user_message(&thread_id, "请回答")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread_id))
        .await
        .expect("wait_for_idle timed out")
        .unwrap();
    let runs = engine.list_runs(&thread_id).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].id, submitted.run_id);
    assert_eq!(runs[0].status, RunStatus::Completed);
    assert_eq!(fake.calls(), 1);
    let messages = manager.read_messages(&thread_id).await.unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].role, personal_agent_engine::MessageRole::User);
    assert_eq!(messages[1].plain_text(), "自动驱动完成");
}

#[tokio::test]
async fn queued_submissions_are_drained_fifo_without_extra_model_requests() {
    let fake = FakeModel::new([Script::Text("first reply"), Script::Text("second reply")]);
    let (_dir, engine, manager, thread_id) = setup(fake.clone()).await;
    manager
        .submit_user_message(&thread_id, "one")
        .await
        .unwrap();
    manager
        .submit_user_message(&thread_id, "two")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread_id))
        .await
        .expect("wait_for_idle timed out")
        .unwrap();
    let runs = engine.list_runs(&thread_id).await.unwrap();
    assert_eq!(runs.len(), 2);
    assert!(
        runs.iter().all(|run| run.status == RunStatus::Completed),
        "{runs:?}"
    );
    assert_eq!(fake.calls(), 2);
    let messages = manager.read_messages(&thread_id).await.unwrap();
    let texts: Vec<String> = messages.iter().map(|m| m.plain_text()).collect();
    // The second input is accepted durably while the first model call is in
    // flight, so JSONL append order is one, two, reply-one, reply-two. The
    // fixed input watermark still keeps "two" out of the first model request.
    assert_eq!(texts, vec!["one", "two", "first reply", "second reply"]);
    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    let first: Vec<String> = requests[0].messages.iter().map(message_text).collect();
    let second: Vec<String> = requests[1].messages.iter().map(message_text).collect();
    assert_eq!(first, vec!["one"]);
    assert_eq!(second, vec!["one", "first reply", "two"]);
}

fn message_text(message: &Message) -> String {
    match message {
        Message::User(user) => user
            .content
            .iter()
            .filter_map(|part| match part {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Message::Assistant(assistant) => assistant
            .content
            .iter()
            .filter_map(|part| match part {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Message::ToolResult(result) => result
            .content
            .iter()
            .filter_map(|part| match part {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

#[tokio::test]
async fn actor_keeps_serving_reads_and_cancel_while_model_call_is_in_flight() {
    let entered = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let fake = FakeModel::new([Script::Gated {
        text: "late reply",
        entered: entered.clone(),
        gate: gate.clone(),
    }]);
    let (_dir, engine, manager, thread_id) = setup(fake.clone()).await;
    let submitted = manager
        .submit_user_message(&thread_id, "slow")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .expect("model was not entered");
    // The model request is blocked in the detached task, yet the actor mailbox
    // still answers a durable read promptly.
    let messages = tokio::time::timeout(
        Duration::from_millis(500),
        manager.read_messages(&thread_id),
    )
    .await
    .expect("actor blocked behind model call")
    .unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].plain_text(), "slow");
    // It is not idle while the driver task is in flight.
    assert!(
        tokio::time::timeout(Duration::from_millis(50), manager.wait_for_idle(&thread_id))
            .await
            .is_err()
    );
    let outcome_run = engine.get_run(&submitted.run_id).await.unwrap();
    assert_eq!(outcome_run.status, RunStatus::Running);
    gate.notify_one();
    tokio::time::timeout(Duration::from_secs(5), manager.wait_for_idle(&thread_id))
        .await
        .expect("wait_for_idle timed out after releasing model")
        .unwrap();
    let run = engine.get_run(&submitted.run_id).await.unwrap();
    assert_eq!(run.status, RunStatus::Completed);
    assert_eq!(fake.calls(), 1);
    let messages = manager.read_messages(&thread_id).await.unwrap();
    assert_eq!(messages.last().unwrap().plain_text(), "late reply");
}
