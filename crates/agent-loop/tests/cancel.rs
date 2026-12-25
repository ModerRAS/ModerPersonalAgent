//! Cancellation semantics: partial assistant content is preserved, already-sent
//! requests are never re-issued, tools are never retried, and in-flight/dispatched
//! work ends in a determinate cancelled outcome.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::*;
use futures::FutureExt;
use personal_agent_agent_loop::{
    AgentEvent, AgentLoop, CancelToken, ContextError, ContextInput, ContextSource, LoopConfig,
    ModelContext, RunStatus, ToolExecutionMode, ToolOutcome,
};
use personal_agent_pi_ai::{
    AssistantMessage, AssistantMessageEvent, ContentBlock, DoneReason, ErrorReason, Message,
    StopReason, ToolResultMessage, UserMessage,
};
use serde_json::{json, Value};
use tokio::sync::mpsc;

fn updates(events: &[AgentEvent]) -> Vec<AssistantMessageEvent> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::MessageUpdate { event } => Some(event.clone()),
            _ => None,
        })
        .collect()
}

fn tool_ends(events: &[AgentEvent]) -> Vec<(String, ToolOutcome)> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::ToolExecutionEnd {
                tool_call_id,
                outcome,
                ..
            } => Some((tool_call_id.clone(), outcome.clone())),
            _ => None,
        })
        .collect()
}

fn tool_results(messages: &[Message]) -> Vec<ToolResultMessage> {
    messages
        .iter()
        .filter_map(|message| match message {
            Message::ToolResult(result) => Some(result.clone()),
            _ => None,
        })
        .collect()
}

fn result_text(result: &ToolResultMessage) -> String {
    result
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Context source that records calls and returns the transcript unchanged. It can
/// optionally cancel the run right after preparing a context, which exercises the
/// window between context transformation and issuing the model request.
#[derive(Default)]
struct CountingContext {
    calls: AtomicUsize,
    cancel_after_build: Mutex<Option<CancelToken>>,
}

#[async_trait]
impl ContextSource for CountingContext {
    async fn build_context(
        &self,
        input: ContextInput,
        _cancel: CancelToken,
    ) -> Result<ModelContext, ContextError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(token) = self.cancel_after_build.lock().unwrap().clone() {
            token.cancel();
        }
        Ok(ModelContext::from_messages(input.messages))
    }
}

/// Context source that never finishes preparing.
#[derive(Default)]
struct PendingContext {
    calls: AtomicUsize,
}

#[async_trait]
impl ContextSource for PendingContext {
    async fn build_context(
        &self,
        _input: ContextInput,
        _cancel: CancelToken,
    ) -> Result<ModelContext, ContextError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        std::future::pending::<Result<ModelContext, ContextError>>().await
    }
}

#[tokio::test]
async fn cancelled_token_wakes_waiters_and_is_idempotent() {
    let token = CancelToken::new();
    assert!(!token.is_cancelled());
    let waiter = token.clone();
    let task = tokio::spawn(async move { waiter.cancelled().await });
    tokio::task::yield_now().await;
    assert!(!task.is_finished(), "not cancelled yet");
    token.cancel();
    token.cancel();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("cancellation must wake waiters")
        .expect("waiter task must not panic");
    assert!(token.is_cancelled());
    // Calling `cancelled` after the fact resolves immediately.
    tokio::time::timeout(Duration::from_secs(5), token.cancelled())
        .await
        .expect("already-cancelled token resolves immediately");
}

#[tokio::test]
async fn cancel_mid_stream_preserves_partial_text_thinking_and_tool_call_and_never_resends() {
    let history = vec![
        Message::User(UserMessage::text("earlier question")),
        Message::Assistant(AssistantMessage::empty(
            "old-api",
            "old-provider",
            "old-model",
        )),
    ];
    let history_before = history.clone();

    // Minimal partials: only the opening snapshot has metadata, and only the tool
    // call snapshot carries block metadata. Content must come from the deltas.
    let mut opening = empty_partial();
    opening.response_id = Some("resp_cancel".to_owned());
    opening.provider_meta = Some(json!({"opaque": "replay-token"}));
    let skeleton = opening.clone();
    let mut with_tool = opening.clone();
    with_tool.content = vec![
        ContentBlock::Thinking {
            thinking: "Let me think".to_owned(),
            signature: None,
            redacted: false,
        },
        ContentBlock::Text {
            text: "Partial answer".to_owned(),
        },
        ContentBlock::ToolCall {
            id: "call_write".to_owned(),
            name: "write_file".to_owned(),
            arguments: Value::Null,
        },
    ];
    let scripted = vec![
        AssistantMessageEvent::Start {
            partial: opening.clone(),
        },
        AssistantMessageEvent::ThinkingStart {
            content_index: 0,
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::ThinkingDelta {
            content_index: 0,
            delta: "Let me ".to_owned(),
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::ThinkingDelta {
            content_index: 0,
            delta: "think".to_owned(),
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::TextStart {
            content_index: 1,
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::TextDelta {
            content_index: 1,
            delta: "Partial ".to_owned(),
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::TextDelta {
            content_index: 1,
            delta: "answer".to_owned(),
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::ToolCallStart {
            content_index: 2,
            partial: with_tool.clone(),
        },
        AssistantMessageEvent::ToolCallDelta {
            content_index: 2,
            delta: "{\"path\":\"notes.txt\"}".to_owned(),
            partial: with_tool.clone(),
        },
    ];
    let (sender, receiver) = mpsc::unbounded_channel::<AssistantMessageEvent>();
    let model = FakeModel::new(vec![ModelPlan::Channel(receiver)]);
    let mut tools = FakeTools::new();
    tools.add(
        "write_file",
        ToolExecutionMode::Sequential,
        |_inv, _p, _c| async move { ToolOutcome::success("written") }.boxed(),
    );
    let tools = Arc::new(tools);
    let sink = RecordingSink::new();
    let agent = Arc::new(AgentLoop::new(model.clone(), tools.clone(), sink.clone()));

    let cancel = CancelToken::new();
    let run_cancel = cancel.clone();
    let prompt = UserMessage::text("do the thing");
    let expected_prompt = Message::User(prompt.clone());
    let handle = tokio::spawn({
        let agent = agent.clone();
        let history = history.clone();
        async move { agent.run(&history, prompt, run_cancel).await }
    });
    for event in scripted.iter().cloned() {
        sender.send(event).expect("the loop keeps the stream open");
    }
    sink.wait_for(|events| {
        matches!(
            events.last(),
            Some(AgentEvent::MessageUpdate {
                event: AssistantMessageEvent::ToolCallDelta {
                    content_index: 2,
                    ..
                }
            })
        )
    })
    .await;
    // The stream is still open (sender alive, no terminal event sent).
    assert_eq!(model.calls(), 1);
    cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("cancellation must stop the waiting run")
        .expect("the run task must not panic");

    assert_eq!(result.status, RunStatus::Cancelled);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, Some(StopReason::Aborted));
    assert_eq!(result.new_messages.len(), 2);
    assert_eq!(result.new_messages[0], expected_prompt);
    assert_eq!(result.messages.len(), history_before.len() + 2);
    assert_eq!(
        &result.messages[..history_before.len()],
        &history_before[..]
    );

    // The partial assistant turn was committed with everything accumulated so far.
    let Message::Assistant(assistant) = &result.new_messages[1] else {
        panic!("expected the partial assistant message");
    };
    assert_eq!(assistant.stop_reason, StopReason::Aborted);
    assert!(assistant
        .error_message
        .as_deref()
        .is_some_and(|text| text.contains("cancelled")));
    assert_eq!(assistant.api, API);
    assert_eq!(assistant.provider, PROVIDER);
    assert_eq!(assistant.model, MODEL);
    assert_eq!(assistant.response_id.as_deref(), Some("resp_cancel"));
    assert_eq!(
        assistant.provider_meta,
        Some(json!({"opaque": "replay-token"}))
    );
    assert_eq!(assistant.content.len(), 3);
    match &assistant.content[0] {
        ContentBlock::Thinking {
            thinking,
            signature,
            redacted,
        } => {
            assert_eq!(thinking, "Let me think");
            assert_eq!(signature, &None);
            assert!(!redacted);
        }
        other => panic!("expected accumulated thinking, got {other:?}"),
    }
    match &assistant.content[1] {
        ContentBlock::Text { text } => assert_eq!(text, "Partial answer"),
        other => panic!("expected accumulated text, got {other:?}"),
    }
    match &assistant.content[2] {
        ContentBlock::ToolCall {
            id,
            name,
            arguments,
        } => {
            assert_eq!(id, "call_write");
            assert_eq!(name, "write_file");
            // Salvaged from the accumulated argument deltas for observability only.
            assert_eq!(arguments, &json!({"path": "notes.txt"}));
        }
        other => panic!("expected the partial tool call, got {other:?}"),
    }
    assert_eq!(assistant.text(), "Partial answer");
    assert_eq!(assistant.tool_calls().len(), 1);

    // Nothing was dispatched and the request was not issued a second time.
    assert!(
        tools.invocations().is_empty(),
        "a cancelled partial must not run tools"
    );
    assert_eq!(model.calls(), 1);
    assert_eq!(tools.definitions_calls.load(Ordering::SeqCst), 1);

    let recorded = sink.events();
    let forwarded = updates(&recorded);
    assert_eq!(forwarded.len(), scripted.len() + 1);
    assert_eq!(&forwarded[..scripted.len()], &scripted[..]);
    assert!(matches!(
        forwarded.last(),
        Some(AssistantMessageEvent::Error {
            reason: ErrorReason::Aborted,
            error,
        }) if error == assistant
    ));
    // MessageStart carried the provider's opening snapshot (metadata, no content).
    let assistant_starts: Vec<&AssistantMessage> = recorded
        .iter()
        .filter_map(|event| match event {
            AgentEvent::MessageStart {
                message: Message::Assistant(message),
            } => Some(message),
            _ => None,
        })
        .collect();
    assert_eq!(assistant_starts, vec![&opening]);
    // The last four events close the message, turn and run in that order.
    assert!(matches!(
        &recorded[recorded.len() - 4],
        AgentEvent::MessageUpdate {
            event: AssistantMessageEvent::Error {
                reason: ErrorReason::Aborted,
                error,
            }
        } if error == assistant
    ));
    assert!(matches!(
        &recorded[recorded.len() - 3],
        AgentEvent::MessageEnd { message: Message::Assistant(message) } if message == assistant
    ));
    assert!(matches!(
        &recorded[recorded.len() - 2],
        AgentEvent::TurnEnd {
            turn: 1,
            stop_reason: Some(StopReason::Aborted),
            new_messages,
        } if new_messages == &vec![Message::Assistant(assistant.clone())]
    ));
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd {
            status: RunStatus::Cancelled,
            error: None,
            new_messages,
        }) if new_messages == &result.new_messages
    ));
    assert!(!recorded.iter().any(|event| matches!(
        event,
        AgentEvent::ToolExecutionStart { .. }
            | AgentEvent::ToolExecutionUpdate { .. }
            | AgentEvent::ToolExecutionEnd { .. }
    )));
    // The kernel dropped the stream: a late terminal event can no longer be delivered.
    assert!(sender
        .send(AssistantMessageEvent::Done {
            reason: DoneReason::Stop,
            message: opening.clone(),
        })
        .is_err());
    assert_eq!(model.calls(), 1);
}

#[tokio::test]
async fn cancel_before_run_stops_before_any_port_call() {
    let cancel = CancelToken::new();
    cancel.cancel();
    let model = FakeModel::new(vec![script(text_turn(&["never"]))]);
    let tools = Arc::new(FakeTools::new());
    let context: Arc<CountingContext> = Arc::new(CountingContext::default());
    let sink = RecordingSink::new();
    let agent =
        AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_context(context.clone());
    let history = vec![Message::Assistant(AssistantMessage::empty(
        "h-api",
        "h-provider",
        "h-model",
    ))];
    let prompt = UserMessage::text("hello");
    let expected_prompt = Message::User(prompt.clone());

    let result = agent.run(&history, prompt, cancel).await;

    assert_eq!(result.status, RunStatus::Cancelled);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 0);
    assert_eq!(result.stop_reason, None);
    assert_eq!(result.new_messages, vec![expected_prompt.clone()]);
    assert_eq!(result.messages.len(), 2);
    assert_eq!(result.messages[0], history[0]);
    assert_eq!(result.messages[1], expected_prompt);
    assert_eq!(model.calls(), 0);
    assert_eq!(context.calls.load(Ordering::SeqCst), 0);
    assert_eq!(tools.definitions_calls.load(Ordering::SeqCst), 0);
    assert!(tools.invocations().is_empty());

    let recorded = sink.events();
    assert_eq!(recorded.len(), 4);
    assert!(matches!(recorded[0], AgentEvent::AgentStart));
    assert!(
        matches!(&recorded[1], AgentEvent::MessageStart { message } if message == &expected_prompt)
    );
    assert!(
        matches!(&recorded[2], AgentEvent::MessageEnd { message } if message == &expected_prompt)
    );
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { status: RunStatus::Cancelled, error: None, new_messages })
            if *new_messages == result.new_messages
    ));
}

#[tokio::test]
async fn cancel_while_model_request_is_in_flight_does_not_resend_or_commit_a_message() {
    let cancel = CancelToken::new();
    let run_cancel = cancel.clone();
    let model = FakeModel::new(vec![ModelPlan::Pending]);
    let tools = Arc::new(FakeTools::new());
    let context: Arc<CountingContext> = Arc::new(CountingContext::default());
    let sink = RecordingSink::new();
    let agent = Arc::new(
        AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_context(context.clone()),
    );
    let prompt = UserMessage::text("hello");
    let expected_prompt = Message::User(prompt.clone());
    let handle = tokio::spawn(async move { agent.run(&[], prompt, run_cancel).await });
    model.wait_for_calls(1).await;
    assert_eq!(context.calls.load(Ordering::SeqCst), 1);
    assert_eq!(tools.definitions_calls.load(Ordering::SeqCst), 1);
    cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("cancelling a pending request must finish the run")
        .expect("the run task must not panic");

    assert_eq!(result.status, RunStatus::Cancelled);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 1);
    assert_eq!(
        result.stop_reason, None,
        "no assistant message was produced"
    );
    assert_eq!(result.new_messages, vec![expected_prompt]);
    assert_eq!(result.messages.len(), 1);
    // Exactly one request was ever started; nothing was re-sent after cancellation.
    assert_eq!(model.calls(), 1);
    assert_eq!(model.requests().len(), 1);
    assert!(tools.invocations().is_empty());

    let recorded = sink.events();
    assert!(!recorded.iter().any(|event| matches!(
        event,
        AgentEvent::MessageUpdate { .. }
            | AgentEvent::MessageStart {
                message: Message::Assistant(_)
            }
    )));
    assert!(matches!(
        &recorded[recorded.len() - 2],
        AgentEvent::TurnEnd { turn: 1, stop_reason: None, new_messages } if new_messages.is_empty()
    ));
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { status: RunStatus::Cancelled, error: None, new_messages })
            if new_messages.len() == 1
    ));
}

#[tokio::test]
async fn cancel_after_context_build_prevents_the_model_request() {
    let cancel = CancelToken::new();
    let context: Arc<CountingContext> = Arc::new(CountingContext::default());
    *context.cancel_after_build.lock().unwrap() = Some(cancel.clone());
    let model = FakeModel::new(vec![script(text_turn(&["never"]))]);
    let tools = Arc::new(FakeTools::new());
    let sink = RecordingSink::new();
    let agent =
        AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_context(context.clone());

    let result = agent
        .run(&[], UserMessage::text("hello"), cancel.clone())
        .await;

    assert!(cancel.is_cancelled());
    assert_eq!(result.status, RunStatus::Cancelled);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, None);
    assert_eq!(result.new_messages.len(), 1);
    // The context boundary was reached once, but no model request was issued.
    assert_eq!(context.calls.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls(), 0);
    assert_eq!(tools.definitions_calls.load(Ordering::SeqCst), 1);
    let recorded = sink.events();
    assert!(!recorded
        .iter()
        .any(|event| matches!(event, AgentEvent::MessageUpdate { .. })));
    assert!(matches!(
        &recorded[recorded.len() - 2],
        AgentEvent::TurnEnd { turn: 1, stop_reason: None, new_messages } if new_messages.is_empty()
    ));
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd {
            status: RunStatus::Cancelled,
            error: None,
            ..
        })
    ));
}

#[tokio::test]
async fn cancel_during_sequential_tool_marks_the_dispatched_call_unknown_and_skips_the_rest() {
    let mut tools = FakeTools::new();
    tools.add(
        "slow_write",
        ToolExecutionMode::Sequential,
        |_inv, _p, _c| async move { std::future::pending::<ToolOutcome>().await }.boxed(),
    );
    tools.add("second", ToolExecutionMode::Sequential, |_inv, _p, _c| {
        async move { ToolOutcome::success("second") }.boxed()
    });
    tools.add("third", ToolExecutionMode::Sequential, |_inv, _p, _c| {
        async move { ToolOutcome::success("third") }.boxed()
    });
    let tools = Arc::new(tools);
    let first_turn = ProviderScript::new()
        .start()
        .tool_call("call_w", "slow_write", &["{\"path\":\"x\"}"])
        .tool_call("call_s", "second", &["{}"])
        .tool_call("call_t", "third", &["{}"])
        .finish(DoneReason::ToolUse);
    let model = FakeModel::new(vec![
        script(first_turn),
        script(text_turn(&["must not run"])),
    ]);
    let sink = RecordingSink::new();
    let cancel = CancelToken::new();
    let run_cancel = cancel.clone();
    let agent = Arc::new(AgentLoop::new(model.clone(), tools.clone(), sink.clone()));
    let handle =
        tokio::spawn(async move { agent.run(&[], UserMessage::text("write"), run_cancel).await });
    tools.wait_for_invocations(1).await;
    cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("cancelling a running tool must finish the run")
        .expect("the run task must not panic");

    assert_eq!(result.status, RunStatus::Cancelled);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, Some(StopReason::ToolUse));
    assert_eq!(model.calls(), 1, "no next model turn after cancellation");
    let invocations = tools.invocations();
    assert_eq!(
        invocations.len(),
        1,
        "only the in-flight call was dispatched"
    );
    assert_eq!(invocations[0].tool_call_id, "call_w");
    assert_eq!(invocations[0].arguments, json!({"path": "x"}));

    assert_eq!(result.new_messages.len(), 5);
    let results = tool_results(&result.new_messages);
    assert_eq!(results.len(), 3);
    let ids: Vec<&str> = results.iter().map(|r| r.tool_call_id.as_str()).collect();
    assert_eq!(ids, vec!["call_w", "call_s", "call_t"]);
    assert!(results.iter().all(|r| r.is_error));
    // The dispatched call: cancelled after dispatch, outcome unknown, not retried.
    let dispatched = result_text(&results[0]);
    assert!(
        dispatched.contains("cancelled after dispatch"),
        "{dispatched}"
    );
    assert!(dispatched.contains("unknown"), "{dispatched}");
    assert!(dispatched.contains("not retried"), "{dispatched}");
    // Calls that never started are explicitly marked as not executed.
    for skipped in &results[1..] {
        let text = result_text(skipped);
        assert!(
            text.contains("was not executed because the run was cancelled"),
            "{text}"
        );
        assert!(!text.contains("after dispatch"), "{text}");
    }

    let recorded = sink.events();
    let ends = tool_ends(&recorded);
    assert_eq!(ends.len(), 3);
    assert_eq!(ends[0].0, "call_w");
    assert!(
        matches!(&ends[0].1, ToolOutcome::Cancelled { message, .. } if message.contains("cancelled after dispatch"))
    );
    for (_, outcome) in &ends[1..] {
        assert!(
            matches!(outcome, ToolOutcome::Cancelled { message, .. } if message.contains("was not executed because the run was cancelled"))
        );
    }
    assert!(matches!(
        &recorded[recorded.len() - 2],
        AgentEvent::TurnEnd { turn: 1, stop_reason: Some(StopReason::ToolUse), new_messages } if new_messages.len() == 4
    ));
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { status: RunStatus::Cancelled, error: None, new_messages })
            if new_messages == &result.new_messages
    ));
}

#[tokio::test]
async fn cancel_while_parallel_tools_run_drops_them_as_cancelled_and_never_retries() {
    let mut tools = FakeTools::new();
    tools.add("read_a", ToolExecutionMode::Parallel, |_inv, _p, _c| {
        async move { std::future::pending::<ToolOutcome>().await }.boxed()
    });
    tools.add("read_b", ToolExecutionMode::Parallel, |_inv, _p, _c| {
        async move { std::future::pending::<ToolOutcome>().await }.boxed()
    });
    let tools = Arc::new(tools);
    let first_turn = ProviderScript::new()
        .start()
        .tool_call("call_a", "read_a", &["{}"])
        .tool_call("call_b", "read_b", &["{}"])
        .finish(DoneReason::ToolUse);
    let model = FakeModel::new(vec![
        script(first_turn),
        script(text_turn(&["must not run"])),
    ]);
    let sink = RecordingSink::new();
    let config = LoopConfig::default().with_tool_execution(ToolExecutionMode::Parallel);
    let cancel = CancelToken::new();
    let run_cancel = cancel.clone();
    let agent =
        Arc::new(AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_config(config));
    let handle = tokio::spawn(async move {
        agent
            .run(&[], UserMessage::text("read both"), run_cancel)
            .await
    });
    tools.wait_for_invocations(2).await;
    cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("cancelling a parallel group must finish the run")
        .expect("the run task must not panic");

    assert_eq!(result.status, RunStatus::Cancelled);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, Some(StopReason::ToolUse));
    assert_eq!(model.calls(), 1);
    let invocations = tools.invocations();
    assert_eq!(
        invocations.len(),
        2,
        "each parallel call was dispatched exactly once"
    );
    assert_eq!(invocations[0].tool_call_id, "call_a");
    assert_eq!(invocations[1].tool_call_id, "call_b");

    assert_eq!(result.new_messages.len(), 4);
    let results = tool_results(&result.new_messages);
    assert_eq!(results.len(), 2);
    let ids: Vec<&str> = results.iter().map(|r| r.tool_call_id.as_str()).collect();
    assert_eq!(ids, vec!["call_a", "call_b"], "results stay in call order");
    for result in &results {
        assert!(result.is_error);
        let text = result_text(result);
        assert!(text.contains("cancelled after dispatch"), "{text}");
        assert!(text.contains("unknown"), "{text}");
        assert!(text.contains("not retried"), "{text}");
    }
    let recorded = sink.events();
    let ends = tool_ends(&recorded);
    assert_eq!(ends.len(), 2);
    for (id, outcome) in &ends {
        assert!(
            matches!(outcome, ToolOutcome::Cancelled { message, .. } if message.contains("cancelled after dispatch")),
            "{id}: {outcome:?}"
        );
    }
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { status: RunStatus::Cancelled, error: None, new_messages })
            if new_messages == &result.new_messages
    ));
}

#[tokio::test]
async fn tool_reported_cancellation_cancels_the_run_and_skips_later_calls() {
    let mut tools = FakeTools::new();
    tools.add(
        "cancel_tool",
        ToolExecutionMode::Sequential,
        |_inv, _p, _c| {
            async move {
                ToolOutcome::Cancelled {
                    message: "upstream refused; stopped".to_owned(),
                    details: Some(json!({"code": "cancelled"})),
                }
            }
            .boxed()
        },
    );
    tools.add("later", ToolExecutionMode::Sequential, |_inv, _p, _c| {
        async move { ToolOutcome::success("later ran") }.boxed()
    });
    let tools = Arc::new(tools);
    let first_turn = ProviderScript::new()
        .start()
        .tool_call("call_cancel", "cancel_tool", &["{}"])
        .tool_call("call_later", "later", &["{}"])
        .finish(DoneReason::ToolUse);
    let model = FakeModel::new(vec![
        script(first_turn),
        script(text_turn(&["must not run"])),
    ]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone());
    let cancel = CancelToken::new();

    let result = agent
        .run(&[], UserMessage::text("cancel me"), cancel.clone())
        .await;

    assert!(
        cancel.is_cancelled(),
        "a tool-reported cancellation cancels the shared token"
    );
    assert_eq!(result.status, RunStatus::Cancelled);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, Some(StopReason::ToolUse));
    assert_eq!(model.calls(), 1);
    let invocations = tools.invocations();
    assert_eq!(invocations.len(), 1);
    assert_eq!(invocations[0].tool_name, "cancel_tool");

    let results = tool_results(&result.new_messages);
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].tool_call_id, "call_cancel");
    assert!(results[0].is_error);
    assert_eq!(
        results[0].content,
        vec![ContentBlock::Text {
            text: "upstream refused; stopped".to_owned()
        }]
    );
    assert_eq!(results[0].details, Some(json!({"code": "cancelled"})));
    assert_eq!(results[1].tool_call_id, "call_later");
    assert!(results[1].is_error);
    assert!(result_text(&results[1]).contains("was not executed because the run was cancelled"));

    let recorded = sink.events();
    let ends = tool_ends(&recorded);
    assert_eq!(ends.len(), 2);
    assert_eq!(ends[0].0, "call_cancel");
    assert!(
        matches!(&ends[0].1, ToolOutcome::Cancelled { message, details } if message == "upstream refused; stopped" && details == &Some(json!({"code": "cancelled"})))
    );
    assert!(
        matches!(&ends[1].1, ToolOutcome::Cancelled { message, .. } if message.contains("was not executed"))
    );
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { status: RunStatus::Cancelled, error: None, new_messages })
            if new_messages == &result.new_messages
    ));
}

#[tokio::test]
async fn tool_reported_cancellation_in_a_parallel_group_drops_still_running_siblings() {
    let mut tools = FakeTools::new();
    tools.add("first", ToolExecutionMode::Parallel, |_inv, _p, _c| {
        async move { ToolOutcome::cancelled("first gave up") }.boxed()
    });
    tools.add("sibling", ToolExecutionMode::Parallel, |_inv, _p, _c| {
        async move { std::future::pending::<ToolOutcome>().await }.boxed()
    });
    let tools = Arc::new(tools);
    let first_turn = ProviderScript::new()
        .start()
        .tool_call("call_first", "first", &["{}"])
        .tool_call("call_sibling", "sibling", &["{}"])
        .finish(DoneReason::ToolUse);
    let model = FakeModel::new(vec![
        script(first_turn),
        script(text_turn(&["must not run"])),
    ]);
    let sink = RecordingSink::new();
    let config = LoopConfig::default().with_tool_execution(ToolExecutionMode::Parallel);
    let cancel = CancelToken::new();
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_config(config);

    let result = tokio::time::timeout(
        Duration::from_secs(5),
        agent.run(&[], UserMessage::text("parallel cancel"), cancel.clone()),
    )
    .await
    .expect("cancellation must stop waiting for the sibling");

    assert!(cancel.is_cancelled());
    assert_eq!(result.status, RunStatus::Cancelled);
    assert_eq!(result.error, None);
    assert_eq!(model.calls(), 1);
    let invocations = tools.invocations();
    assert_eq!(
        invocations.len(),
        2,
        "both parallel calls were dispatched once"
    );
    let results = tool_results(&result.new_messages);
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].tool_call_id, "call_first");
    assert!(result_text(&results[0]).contains("first gave up"));
    assert_eq!(results[1].tool_call_id, "call_sibling");
    assert!(result_text(&results[1]).contains("cancelled after dispatch"));
    let ends = tool_ends(&sink.events());
    assert_eq!(ends.len(), 2);
    assert!(
        matches!(&ends[0].1, ToolOutcome::Cancelled { message, .. } if message == "first gave up")
    );
    assert!(
        matches!(&ends[1].1, ToolOutcome::Cancelled { message, .. } if message.contains("cancelled after dispatch"))
    );
}

#[tokio::test]
async fn cancel_during_context_preparation_aborts_before_the_model_request() {
    let context: Arc<PendingContext> = Arc::new(PendingContext::default());
    let model = FakeModel::new(vec![script(text_turn(&["never"]))]);
    let tools = Arc::new(FakeTools::new());
    let sink = RecordingSink::new();
    let agent = Arc::new(
        AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_context(context.clone()),
    );
    let cancel = CancelToken::new();
    let run_cancel = cancel.clone();
    let handle =
        tokio::spawn(async move { agent.run(&[], UserMessage::text("hello"), run_cancel).await });
    while context.calls.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("cancelling context preparation must finish the run")
        .expect("the run task must not panic");

    assert_eq!(result.status, RunStatus::Cancelled);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, None);
    assert_eq!(result.new_messages.len(), 1);
    assert_eq!(context.calls.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls(), 0);
    assert_eq!(tools.definitions_calls.load(Ordering::SeqCst), 1);
    let recorded = sink.events();
    assert!(!recorded.iter().any(|event| matches!(
        event,
        AgentEvent::MessageUpdate { .. }
            | AgentEvent::MessageStart {
                message: Message::Assistant(_)
            }
    )));
    assert!(matches!(
        &recorded[recorded.len() - 2],
        AgentEvent::TurnEnd { turn: 1, stop_reason: None, new_messages } if new_messages.is_empty()
    ));
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { status: RunStatus::Cancelled, error: None, new_messages })
            if new_messages.len() == 1
    ));
}
