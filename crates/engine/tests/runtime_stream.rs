//! Ephemeral in-flight model delta streaming on `RunDriver`.
//!
//! These tests exercise the real Provider event path (a fake `ModelClient`
//! emitting `AssistantMessageEvent`s through the agent loop) and assert that:
//! ordered deltas reach one or more in-memory subscribers, lagging subscribers
//! never block model completion, and delta content never reaches durable
//! JSONL/SQLite storage.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::StreamExt;
use personal_agent_agent_loop::{CancelToken, ModelClient, ModelError, ModelRequest};
mod common;
use common::TestStorage;

use personal_agent_engine::{
    DeltaKind, Engine, EngineOptions, EntryStatus, MessageRole, RunDriver, RunStatus,
    RunStreamEvent, RUN_STREAM_CAPACITY,
};
use personal_agent_pi_ai::{
    now_millis, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock,
    DoneReason, ErrorReason, StopReason, ToolCall, Usage,
};
use serde_json::{json, Value};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::TryRecvError;

struct StreamingModel {
    scripts: Mutex<VecDeque<Vec<AssistantMessageEvent>>>,
    calls: AtomicUsize,
}

impl StreamingModel {
    fn new(scripts: Vec<Vec<AssistantMessageEvent>>) -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(scripts.into_iter().collect()),
            calls: AtomicUsize::new(0),
        })
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ModelClient for StreamingModel {
    async fn stream(
        &self,
        _request: ModelRequest,
        _cancel: CancelToken,
    ) -> Result<AssistantMessageEventStream, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let events = self
            .scripts
            .lock()
            .unwrap()
            .pop_front()
            .expect("streaming fake model script exhausted");
        Ok(futures::stream::iter(events).boxed())
    }

    fn model_identity(&self) -> personal_agent_agent_loop::ModelIdentity {
        personal_agent_agent_loop::ModelIdentity {
            api: "stream-api".into(),
            provider: "stream-provider".into(),
            model: "stream-model".into(),
        }
    }
}

fn base_message(stop_reason: StopReason) -> AssistantMessage {
    AssistantMessage {
        content: Vec::new(),
        api: "stream-api".into(),
        provider: "stream-provider".into(),
        model: "stream-model".into(),
        response_id: Some("resp-stream".into()),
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

fn message_with(content: Vec<ContentBlock>, stop_reason: StopReason) -> AssistantMessage {
    let mut message = base_message(stop_reason);
    message.content = content;
    message
}

fn text_block(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

fn thinking_block(thinking: &str) -> ContentBlock {
    ContentBlock::Thinking {
        thinking: thinking.into(),
        signature: None,
        redacted: false,
    }
}

fn tool_call_block(arguments: Value) -> ContentBlock {
    ContentBlock::ToolCall {
        id: "call_1".into(),
        name: "echo".into(),
        arguments,
    }
}

/// Script for an incremental text turn; the final committed `Done` message
/// is authoritative and differs from the streamed draft on purpose.
fn text_delta_script(
    draft_chunks: &[&str],
    end_content: &str,
    final_text: &str,
) -> Vec<AssistantMessageEvent> {
    let start = base_message(StopReason::Stop);
    let mut events = vec![
        AssistantMessageEvent::Start {
            partial: start.clone(),
        },
        AssistantMessageEvent::TextStart {
            content_index: 0,
            partial: message_with(vec![text_block("")], StopReason::Stop),
        },
    ];
    let mut assembled = String::new();
    for chunk in draft_chunks {
        assembled.push_str(chunk);
        events.push(AssistantMessageEvent::TextDelta {
            content_index: 0,
            delta: (*chunk).into(),
            partial: message_with(vec![text_block(&assembled)], StopReason::Stop),
        });
    }
    events.push(AssistantMessageEvent::TextEnd {
        content_index: 0,
        content: end_content.into(),
        partial: message_with(vec![text_block(end_content)], StopReason::Stop),
    });
    events.push(AssistantMessageEvent::Done {
        reason: DoneReason::Stop,
        message: message_with(vec![text_block(final_text)], StopReason::Stop),
    });
    events
}

fn drain(receiver: &mut broadcast::Receiver<RunStreamEvent>) -> Vec<RunStreamEvent> {
    let mut events = Vec::new();
    loop {
        match receiver.try_recv() {
            Ok(event) => events.push(event),
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            Err(TryRecvError::Lagged(skipped)) => panic!("unexpected lag of {skipped} events"),
        }
    }
    events
}

fn files_under(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files
}

/// The sentinel text must not exist in any durable artifact: Thread JSONL,
/// SQLite database/WAL, object store or any other file under the data dir.
fn assert_not_persisted(dir: &Path, sentinel: &str) {
    let needle = sentinel.as_bytes();
    for file in files_under(dir) {
        let bytes = std::fs::read(&file).unwrap();
        assert!(
            !bytes.windows(needle.len()).any(|window| window == needle),
            "ephemeral delta sentinel {sentinel:?} leaked into {}",
            file.display()
        );
    }
}

fn assert_jsonl_has_no_delta_records(engine: &Engine, thread_id: &str) {
    let log = std::fs::read_to_string(engine.test_thread_path(thread_id)).unwrap();
    for line in log.lines() {
        let record: Value = serde_json::from_str(line).unwrap();
        let kind = record["type"].as_str().unwrap_or_default();
        assert!(
            kind == "header" || kind == "message",
            "unexpected thread record type {kind:?}"
        );
    }
    assert!(!log.contains("text_delta"));
    assert!(!log.contains("thinking_delta"));
    assert!(!log.contains("tool_call_delta"));
    assert!(!log.contains("\"sequence\""));
}

async fn setup(
    scripts: Vec<Vec<AssistantMessageEvent>>,
) -> (
    tempfile::TempDir,
    Engine,
    String,
    String,
    Arc<StreamingModel>,
) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine.create_agent("stream-agent").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    engine
        .submit_user_message(&thread.id, "hello stream")
        .await
        .unwrap();
    (
        dir,
        engine,
        agent.id,
        thread.id,
        StreamingModel::new(scripts),
    )
}

#[tokio::test]
async fn text_deltas_are_ordered_for_multiple_subscribers_and_never_persisted() {
    let events = text_delta_script(
        &["DRAFT-EPHEMERAL ", "Hel", "lo"],
        "DRAFT-EPHEMERAL Hello",
        "Hello",
    );
    let (dir, engine, _agent_id, thread_id, model) = setup(vec![events]).await;
    let driver = RunDriver::new(engine.clone(), model.clone(), Some("sys"), "stream-test");
    let mut first = driver.subscribe_stream();
    let mut second = driver.subscribe_stream();

    let outcome = driver.drive_next(&thread_id).await.unwrap().unwrap();
    assert_eq!(outcome.run.status, RunStatus::Completed);
    assert_eq!(model.call_count(), 1);

    let first_events = drain(&mut first);
    let second_events = drain(&mut second);
    // Every subscriber sees the exact same ordered events and sequence numbers.
    assert_eq!(first_events, second_events);
    assert_eq!(
        first_events
            .iter()
            .map(|event| event.kind)
            .collect::<Vec<_>>(),
        vec![
            DeltaKind::TextStart,
            DeltaKind::TextDelta,
            DeltaKind::TextDelta,
            DeltaKind::TextDelta,
            DeltaKind::TextEnd,
        ]
    );
    assert_eq!(
        first_events
            .iter()
            .map(|event| event.sequence)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );
    for event in &first_events {
        assert_eq!(event.run_id, outcome.run_id);
        assert_eq!(event.thread_id, thread_id);
        assert_eq!(event.content_index, 0);
        assert_eq!(event.turn, Some(1));
        assert_eq!(event.call, Some(0));
        assert!(event.tool_call_id.is_none() && event.tool_name.is_none());
    }
    let streamed_text: String = first_events
        .iter()
        .filter_map(|event| event.delta.as_deref())
        .collect();
    assert_eq!(streamed_text, "DRAFT-EPHEMERAL Hello");
    // TextStart / TextEnd carry no chunk; TextEnd reports the block's final text.
    assert!(first_events[0].delta.is_none());
    assert!(first_events[0].content.is_none());
    assert!(first_events[4].delta.is_none());
    assert_eq!(
        first_events[4].content.as_deref(),
        Some("DRAFT-EPHEMERAL Hello")
    );

    // Wire JSON: `type: delta`, sanitized payload, no provider internals.
    let wire = serde_json::to_value(&first_events[1]).unwrap();
    assert_eq!(wire["type"], "delta");
    assert_eq!(wire["run_id"], outcome.run_id.as_str());
    assert_eq!(wire["thread_id"], thread_id.as_str());
    assert_eq!(wire["sequence"], 2);
    assert_eq!(wire["kind"], "text_delta");
    assert_eq!(wire["content_index"], 0);
    assert_eq!(wire["delta"], "DRAFT-EPHEMERAL ");
    assert!(wire.get("content").is_none());
    assert!(wire.get("tool_call_id").is_none());
    assert!(wire.get("id").is_none());
    assert!(wire.get("partial").is_none());
    assert!(wire.get("response_id").is_none());
    let mut keys: Vec<&str> = wire
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        vec![
            "call",
            "content_index",
            "delta",
            "kind",
            "run_id",
            "sequence",
            "thread_id",
            "turn",
            "type"
        ]
    );

    // Durable truth: the committed full message is the authoritative final text,
    // never the draft deltas, and no delta record reached JSONL.
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].role, MessageRole::User);
    assert_eq!(messages[1].role, MessageRole::Assistant);
    assert_eq!(messages[1].status, EntryStatus::Complete);
    assert_eq!(messages[1].plain_text(), "Hello");
    assert_jsonl_has_no_delta_records(&engine, &thread_id);
    assert_not_persisted(dir.path(), "DRAFT-EPHEMERAL");
}

#[tokio::test]
async fn thinking_and_tool_call_deltas_map_with_turn_and_call_context() {
    let tool_use = StopReason::ToolUse;
    let draft_thinking = "DRAFT-THOUGHT weigh options";
    let final_args = json!({ "text": "hello" });
    let tool_start_partial = message_with(
        vec![thinking_block(draft_thinking), tool_call_block(Value::Null)],
        tool_use,
    );
    let tool_draft_partial = message_with(
        vec![thinking_block(draft_thinking), tool_call_block(Value::Null)],
        tool_use,
    );
    let tool_end_partial = message_with(
        vec![
            thinking_block("weigh options"),
            tool_call_block(final_args.clone()),
        ],
        tool_use,
    );
    let first_turn = vec![
        AssistantMessageEvent::Start {
            partial: base_message(tool_use),
        },
        AssistantMessageEvent::ThinkingStart {
            content_index: 0,
            partial: message_with(vec![thinking_block("")], tool_use),
        },
        AssistantMessageEvent::ThinkingDelta {
            content_index: 0,
            delta: "DRAFT-THOUGHT ".into(),
            partial: message_with(vec![thinking_block("DRAFT-THOUGHT ")], tool_use),
        },
        AssistantMessageEvent::ThinkingDelta {
            content_index: 0,
            delta: "weigh options".into(),
            partial: message_with(vec![thinking_block(draft_thinking)], tool_use),
        },
        AssistantMessageEvent::ThinkingEnd {
            content_index: 0,
            content: "weigh options".into(),
            partial: message_with(vec![thinking_block(draft_thinking)], tool_use),
        },
        AssistantMessageEvent::ToolCallStart {
            content_index: 1,
            partial: tool_start_partial,
        },
        AssistantMessageEvent::ToolCallDelta {
            content_index: 1,
            delta: "DRAFT-ARGS".into(),
            partial: tool_draft_partial.clone(),
        },
        AssistantMessageEvent::ToolCallDelta {
            content_index: 1,
            delta: "{\"text\":\"hello\"}".into(),
            partial: tool_draft_partial,
        },
        AssistantMessageEvent::ToolCallEnd {
            content_index: 1,
            tool_call: ToolCall {
                id: "call_1".into(),
                name: "echo".into(),
                arguments: final_args.clone(),
            },
            partial: tool_end_partial,
        },
        AssistantMessageEvent::Done {
            reason: DoneReason::ToolUse,
            message: message_with(
                vec![
                    thinking_block("weigh options"),
                    tool_call_block(final_args.clone()),
                ],
                tool_use,
            ),
        },
    ];
    let second_turn =
        text_delta_script(&["DRAFT-FINAL ", "fin", "al"], "DRAFT-FINAL final", "final");
    let (dir, engine, _agent_id, thread_id, model) = setup(vec![first_turn, second_turn]).await;
    let driver = RunDriver::new(engine.clone(), model.clone(), Some("sys"), "stream-test");
    let mut receiver = driver.subscribe_stream();

    let outcome = driver.drive_next(&thread_id).await.unwrap().unwrap();
    assert_eq!(outcome.run.status, RunStatus::Completed);
    assert_eq!(outcome.model_calls, 2);
    assert_eq!(model.call_count(), 2);

    let events = drain(&mut receiver);
    assert_eq!(
        events.iter().map(|event| event.kind).collect::<Vec<_>>(),
        vec![
            DeltaKind::ThinkingStart,
            DeltaKind::ThinkingDelta,
            DeltaKind::ThinkingDelta,
            DeltaKind::ThinkingEnd,
            DeltaKind::ToolCallStart,
            DeltaKind::ToolCallDelta,
            DeltaKind::ToolCallDelta,
            DeltaKind::ToolCallEnd,
            DeltaKind::TextStart,
            DeltaKind::TextDelta,
            DeltaKind::TextDelta,
            DeltaKind::TextDelta,
            DeltaKind::TextEnd,
        ]
    );
    // One strictly increasing per-Run sequence across both model calls.
    assert_eq!(
        events
            .iter()
            .map(|event| event.sequence)
            .collect::<Vec<_>>(),
        (1..=13).collect::<Vec<u64>>()
    );
    assert_eq!(
        events
            .iter()
            .map(|event| event.content_index)
            .collect::<Vec<_>>(),
        vec![0, 0, 0, 0, 1, 1, 1, 1, 0, 0, 0, 0, 0]
    );
    // First assistant turn is model call 0; the continuation after the tool
    // result is run-wide turn 2 and model call 1.
    for event in &events[..8] {
        assert_eq!(event.turn, Some(1));
        assert_eq!(event.call, Some(0));
    }
    for event in &events[8..] {
        assert_eq!(event.turn, Some(2));
        assert_eq!(event.call, Some(1));
    }
    assert_eq!(events[1].delta.as_deref(), Some("DRAFT-THOUGHT "));
    assert_eq!(events[3].content.as_deref(), Some("weigh options"));
    assert_eq!(events[4].tool_call_id.as_deref(), Some("call_1"));
    assert_eq!(events[4].tool_name.as_deref(), Some("echo"));
    assert!(events[4].delta.is_none());
    assert_eq!(events[5].delta.as_deref(), Some("DRAFT-ARGS"));
    assert_eq!(events[5].tool_call_id.as_deref(), Some("call_1"));
    assert_eq!(events[6].delta.as_deref(), Some("{\"text\":\"hello\"}"));
    assert!(events[7].delta.is_none());
    assert_eq!(events[7].tool_call_id.as_deref(), Some("call_1"));
    assert_eq!(events[7].arguments.as_deref(), Some("{\"text\":\"hello\"}"));
    let streamed_final: String = events[8..]
        .iter()
        .filter_map(|event| event.delta.as_deref())
        .collect();
    assert_eq!(streamed_final, "DRAFT-FINAL final");

    // Committed transcript: assistant tool call + tool result + final answer.
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(messages.len(), 4);
    assert_eq!(messages[0].role, MessageRole::User);
    assert_eq!(messages[1].role, MessageRole::Assistant);
    assert_eq!(messages[2].role, MessageRole::ToolResult);
    assert_eq!(messages[3].role, MessageRole::Assistant);
    assert_eq!(messages[3].plain_text(), "final");
    assert_jsonl_has_no_delta_records(&engine, &thread_id);
    assert_not_persisted(dir.path(), "DRAFT-THOUGHT");
    assert_not_persisted(dir.path(), "DRAFT-ARGS");
    assert_not_persisted(dir.path(), "DRAFT-FINAL");
}

#[tokio::test]
async fn lagging_subscriber_does_not_block_model_or_persist_deltas() {
    const DELTAS: usize = 3_000;
    let start = base_message(StopReason::Stop);
    let mut events = vec![
        AssistantMessageEvent::Start { partial: start },
        AssistantMessageEvent::TextStart {
            content_index: 0,
            partial: message_with(vec![text_block("")], StopReason::Stop),
        },
    ];
    let mut assembled = String::new();
    for index in 0..DELTAS {
        let chunk = format!("draft-{index:04} ");
        assembled.push_str(&chunk);
        events.push(AssistantMessageEvent::TextDelta {
            content_index: 0,
            delta: chunk,
            partial: message_with(vec![text_block(&assembled)], StopReason::Stop),
        });
    }
    events.push(AssistantMessageEvent::TextEnd {
        content_index: 0,
        content: "draft final text".into(),
        partial: message_with(vec![text_block("draft final text")], StopReason::Stop),
    });
    events.push(AssistantMessageEvent::Done {
        reason: DoneReason::Stop,
        message: message_with(
            vec![text_block("authoritative final answer")],
            StopReason::Stop,
        ),
    });
    let total_emitted = DELTAS as u64 + 2;
    assert!(total_emitted > RUN_STREAM_CAPACITY as u64);

    let (dir, engine, _agent_id, thread_id, model) = setup(vec![events]).await;
    let driver = RunDriver::new(engine.clone(), model.clone(), Some("sys"), "stream-test");
    // Subscribe but never read until the model has finished: the bounded ring
    // must overwrite old deltas instead of applying backpressure to the model.
    let mut slow = driver.subscribe_stream();

    let outcome = driver.drive_next(&thread_id).await.unwrap().unwrap();
    assert_eq!(outcome.run.status, RunStatus::Completed);
    assert_eq!(outcome.model_calls, 1);

    let mut received: Vec<RunStreamEvent> = Vec::new();
    let mut lagged: u64 = 0;
    loop {
        match slow.try_recv() {
            Ok(event) => received.push(event),
            Err(TryRecvError::Lagged(skipped)) => lagged += skipped,
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
        }
    }
    assert!(lagged > 0, "a subscriber that never read must observe lag");
    assert_eq!(received.len() as u64 + lagged, total_emitted);
    // After the lag the receiver resumes at the oldest retained delta; what it
    // does get is contiguous and ends at the last emitted sequence.
    assert_eq!(received.first().unwrap().sequence, lagged + 1);
    assert_eq!(received.last().unwrap().sequence, total_emitted);
    assert!(received
        .windows(2)
        .all(|pair| pair[1].sequence == pair[0].sequence + 1));
    assert!(received
        .iter()
        .all(|event| matches!(event.kind, DeltaKind::TextDelta | DeltaKind::TextEnd)));

    // The model still completed and only the authoritative final message is durable.
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[1].plain_text(), "authoritative final answer");
    assert_jsonl_has_no_delta_records(&engine, &thread_id);
    assert_not_persisted(dir.path(), "draft-");
    assert_not_persisted(dir.path(), "draft final text");
    assert_not_persisted(dir.path(), "draft-2999");
}

#[tokio::test]
async fn late_subscriber_sees_only_new_deltas_and_hub_closes_with_driver() {
    let first_events = text_delta_script(&["first-run-delta"], "first-run-delta", "first final");
    let second_events =
        text_delta_script(&["second-run-delta"], "second-run-delta", "second final");
    let (dir, engine, agent_id, first_thread, model) =
        setup(vec![first_events, second_events]).await;
    let second_thread = engine.create_thread(&agent_id, None).await.unwrap();
    engine
        .submit_user_message(&second_thread.id, "second")
        .await
        .unwrap();
    let driver = RunDriver::new(engine.clone(), model.clone(), Some("sys"), "stream-test");

    // First Run: nobody subscribed. Nothing is buffered or persisted for later.
    let first = driver.drive_next(&first_thread).await.unwrap().unwrap();
    assert_eq!(first.run.status, RunStatus::Completed);
    let mut late = driver.subscribe_stream();
    assert!(matches!(late.try_recv(), Err(TryRecvError::Empty)));
    assert_not_persisted(dir.path(), "first-run-delta");

    // Second Run: the late subscriber gets only this Run's new deltas, starting
    // at sequence 1 for the new Run, with no replay of the first Run.
    let second = driver.drive_next(&second_thread.id).await.unwrap().unwrap();
    assert_eq!(second.run.status, RunStatus::Completed);
    let events = drain(&mut late);
    assert_eq!(
        events.iter().map(|event| event.kind).collect::<Vec<_>>(),
        vec![
            DeltaKind::TextStart,
            DeltaKind::TextDelta,
            DeltaKind::TextEnd,
        ]
    );
    assert_eq!(
        events
            .iter()
            .map(|event| event.sequence)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    for event in &events {
        assert_eq!(event.run_id, second.run_id);
        assert_ne!(event.run_id, first.run_id);
        assert_eq!(event.thread_id, second_thread.id);
    }
    assert_eq!(events[1].delta.as_deref(), Some("second-run-delta"));
    assert_not_persisted(dir.path(), "second-run-delta");

    // Dropping every RunDriver clone closes the hub; receivers end, never replay.
    drop(driver);
    assert!(drain(&mut late).is_empty());
    assert!(matches!(late.try_recv(), Err(TryRecvError::Closed)));
}

#[tokio::test]
async fn provider_start_done_and_error_are_not_forwarded_as_deltas() {
    let failed = base_message(StopReason::Error);
    let mut error_message = base_message(StopReason::Error);
    error_message.error_message = Some("provider boom".into());
    let error_events = vec![
        AssistantMessageEvent::Start { partial: failed },
        AssistantMessageEvent::Error {
            reason: ErrorReason::Error,
            error: error_message,
        },
    ];
    // A non-streaming provider reply is still only Start + Done: no deltas.
    let plain = vec![
        AssistantMessageEvent::Start {
            partial: base_message(StopReason::Stop),
        },
        AssistantMessageEvent::Done {
            reason: DoneReason::Stop,
            message: message_with(vec![text_block("plain final")], StopReason::Stop),
        },
    ];
    let (_dir, engine, _agent_id, failed_thread, model) = setup(vec![error_events, plain]).await;
    let agent = engine.create_agent("stream-agent-2").await.unwrap();
    let succeeded_thread = engine.create_thread(&agent.id, None).await.unwrap();
    engine
        .submit_user_message(&succeeded_thread.id, "plain")
        .await
        .unwrap();
    let driver = RunDriver::new(engine.clone(), model.clone(), Some("sys"), "stream-test");
    let mut receiver = driver.subscribe_stream();

    let failed_outcome = driver.drive_next(&failed_thread).await.unwrap().unwrap();
    assert_eq!(failed_outcome.run.status, RunStatus::Failed);
    assert!(drain(&mut receiver).is_empty());

    let succeeded_outcome = driver
        .drive_next(&succeeded_thread.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(succeeded_outcome.run.status, RunStatus::Completed);
    assert_eq!(succeeded_outcome.model_calls, 1);
    assert!(drain(&mut receiver).is_empty());
    assert_eq!(model.call_count(), 2);
    let messages = engine
        .read_thread_messages(&succeeded_thread.id)
        .await
        .unwrap();
    assert_eq!(messages[1].plain_text(), "plain final");
}
