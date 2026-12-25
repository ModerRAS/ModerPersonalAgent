//! Run boundaries: step limit, context-source call counts and isolation, port
//! failures before the model request, transcript continuation and wire formats.

mod common;

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use common::*;
use futures::FutureExt;
use personal_agent_agent_loop::{
    AgentEvent, AgentLoop, CancelToken, ContextError, ContextInput, ContextSource, LoopConfig,
    LoopError, ModelContext, RunInput, RunStatus, ToolExecutionMode, ToolOutcome,
};
use personal_agent_pi_ai::{
    AssistantMessage, ContentBlock, DoneReason, Message, StopReason, UserMessage,
};
use serde_json::json;

fn text(content: &str) -> ContentBlock {
    ContentBlock::Text {
        text: content.to_owned(),
    }
}

fn assistant_of(message: &Message) -> &AssistantMessage {
    match message {
        Message::Assistant(assistant) => assistant,
        other => panic!("expected an assistant message, got {other:?}"),
    }
}

fn user_text(message: &Message) -> &str {
    match message {
        Message::User(user) => match user.content.first() {
            Some(ContentBlock::Text { text }) => text,
            other => panic!("expected a text block, got {other:?}"),
        },
        other => panic!("expected a user message, got {other:?}"),
    }
}

fn assistant_text(content: &str) -> Message {
    let mut message = AssistantMessage::empty(API, PROVIDER, MODEL);
    message.content = vec![text(content)];
    message.stop_reason = StopReason::Stop;
    Message::Assistant(message)
}

fn echo_tools() -> Arc<FakeTools> {
    let mut tools = FakeTools::new();
    tools.add("echo", ToolExecutionMode::Sequential, |inv, _p, _c| {
        async move { ToolOutcome::success(format!("echo:{}", inv.arguments)) }.boxed()
    });
    Arc::new(tools)
}

/// Records every context request; optionally fails on a 1-based call number.
#[derive(Default)]
struct CountingContext {
    inputs: Mutex<Vec<ContextInput>>,
    fail_on_call: Option<usize>,
}

impl CountingContext {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn failing_on(call: usize) -> Arc<Self> {
        Arc::new(Self {
            inputs: Mutex::new(Vec::new()),
            fail_on_call: Some(call),
        })
    }

    fn count(&self) -> usize {
        self.inputs.lock().unwrap().len()
    }

    fn inputs(&self) -> Vec<ContextInput> {
        self.inputs.lock().unwrap().clone()
    }
}

#[async_trait]
impl ContextSource for CountingContext {
    async fn build_context(
        &self,
        input: ContextInput,
        _cancel: CancelToken,
    ) -> Result<ModelContext, ContextError> {
        let call = {
            let mut inputs = self.inputs.lock().unwrap();
            inputs.push(input.clone());
            inputs.len()
        };
        if self.fail_on_call == Some(call) {
            return Err(ContextError {
                message: "memory index unavailable".to_owned(),
            });
        }
        Ok(ModelContext::from_messages(input.messages))
    }
}

/// A context source that materializes a model-only view: it injects a transient
/// summary, drops user messages that say "drop me" and redacts the text of the
/// remaining user messages. None of this may leak into the loop transcript.
struct RewritingContext {
    inputs: Mutex<Vec<ContextInput>>,
    /// Built once so every transformed view carries the same transient message.
    summary: Message,
}

impl RewritingContext {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inputs: Mutex::new(Vec::new()),
            summary: assistant_text("[transient summary for the model]"),
        })
    }

    fn inputs(&self) -> Vec<ContextInput> {
        self.inputs.lock().unwrap().clone()
    }
}

#[async_trait]
impl ContextSource for RewritingContext {
    async fn build_context(
        &self,
        input: ContextInput,
        _cancel: CancelToken,
    ) -> Result<ModelContext, ContextError> {
        self.inputs.lock().unwrap().push(input.clone());
        let mut visible = vec![self.summary.clone()];
        for message in &input.messages {
            match message {
                Message::User(user) => {
                    let raw = match user.content.first() {
                        Some(ContentBlock::Text { text }) => text.clone(),
                        _ => String::new(),
                    };
                    if raw.contains("drop me") {
                        continue;
                    }
                    let mut redacted = user.clone();
                    redacted.content = vec![text("[redacted user text]")];
                    visible.push(Message::User(redacted));
                }
                other => visible.push(other.clone()),
            }
        }
        Ok(ModelContext {
            system_prompt: Some("bounded test context".to_owned()),
            messages: visible,
        })
    }
}

#[tokio::test]
async fn max_steps_stops_an_infinite_tool_loop_with_an_explicit_error() {
    let model = FakeModel::new(vec![
        script(tool_call_turn("call_1", "echo", &json!({"i": 1}))),
        script(tool_call_turn("call_2", "echo", &json!({"i": 2}))),
        script(tool_call_turn("call_3", "echo", &json!({"i": 3}))),
        // Would be turn 4 if the loop kept going; it must never be consumed.
        script(tool_call_turn("call_4", "echo", &json!({"i": 4}))),
    ]);
    let tools = echo_tools();
    let context = CountingContext::new();
    let sink = RecordingSink::new();
    let config = LoopConfig::default().with_max_steps(3);
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone())
        .with_context(context.clone())
        .with_config(config);

    let result = agent
        .run(&[], UserMessage::text("loop forever"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Failed);
    assert_eq!(result.error, Some(LoopError::MaxSteps { max_steps: 3 }));
    assert_eq!(result.turns, 3);
    assert_eq!(result.stop_reason, Some(StopReason::ToolUse));
    assert_eq!(
        model.calls(),
        3,
        "a fourth model request must not be issued"
    );
    let requests = model.requests();
    let turns: Vec<u32> = requests.iter().map(|request| request.turn).collect();
    assert_eq!(turns, vec![1, 2, 3]);
    // Every request saw the results of all earlier tool turns, and nothing more.
    assert_eq!(requests[0].messages.len(), 1);
    assert_eq!(requests[1].messages.len(), 3);
    assert_eq!(requests[2].messages.len(), 5);
    // Context preparation runs once per model call, never for the refused 4th turn.
    assert_eq!(context.count(), 3);
    let context_turns: Vec<u32> = context.inputs().iter().map(|input| input.turn).collect();
    assert_eq!(context_turns, vec![1, 2, 3]);
    assert_eq!(tools.definitions_calls.load(Ordering::SeqCst), 3);
    let invocations = tools.invocations();
    let ids: Vec<&str> = invocations
        .iter()
        .map(|inv| inv.tool_call_id.as_str())
        .collect();
    assert_eq!(ids, vec!["call_1", "call_2", "call_3"]);

    // The third turn's tool result was committed before the limit was reported.
    assert_eq!(result.new_messages.len(), 7);
    assert_eq!(result.messages.len(), 7);
    let last = result.new_messages.last().expect("last message");
    match last {
        Message::ToolResult(tool_result) => {
            assert_eq!(tool_result.tool_call_id, "call_3");
            assert!(!tool_result.is_error);
            assert_eq!(tool_result.content, vec![text("echo:{\"i\":3}")]);
        }
        other => panic!("expected the third tool result last, got {other:?}"),
    }
    let first_assistant = assistant_of(&result.new_messages[1]);
    assert_eq!(first_assistant.tool_calls()[0].arguments, json!({"i": 1}));
    assert_eq!(first_assistant.stop_reason, StopReason::ToolUse);

    let recorded = sink.events();
    let turn_starts = recorded
        .iter()
        .filter(|event| matches!(event, AgentEvent::TurnStart { .. }))
        .count();
    let turn_ends = recorded
        .iter()
        .filter(|event| matches!(event, AgentEvent::TurnEnd { .. }))
        .count();
    assert_eq!((turn_starts, turn_ends), (3, 3));
    assert!(recorded.iter().any(|event| matches!(
        event,
        AgentEvent::TurnEnd { turn: 3, stop_reason: Some(StopReason::ToolUse), new_messages }
            if new_messages.len() == 2
    )));
    match recorded.last() {
        Some(AgentEvent::AgentEnd {
            status,
            error,
            new_messages,
        }) => {
            assert_eq!(*status, RunStatus::Failed);
            assert_eq!(error, &Some(LoopError::MaxSteps { max_steps: 3 }));
            assert_eq!(new_messages, &result.new_messages);
        }
        other => panic!("expected the final agent_end, got {other:?}"),
    }
}

#[tokio::test]
async fn max_steps_allows_a_run_that_finishes_exactly_at_the_limit() {
    let model = FakeModel::new(vec![
        script(tool_call_turn("call_1", "echo", &json!({"i": 1}))),
        script(text_turn(&["finished on turn two"])),
    ]);
    let context = CountingContext::new();
    let agent = AgentLoop::new(model.clone(), echo_tools(), RecordingSink::new())
        .with_context(context.clone())
        .with_config(LoopConfig::default().with_max_steps(2));
    let result = agent
        .run(&[], UserMessage::text("finish in time"), CancelToken::new())
        .await;
    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 2);
    assert_eq!(result.stop_reason, Some(StopReason::Stop));
    assert_eq!(model.calls(), 2);
    assert_eq!(context.count(), 2);
    // user + (assistant + tool result) + final assistant
    assert_eq!(result.new_messages.len(), 4);
    assert_eq!(
        assistant_of(result.new_messages.last().expect("final message")).text(),
        "finished on turn two"
    );

    // A single plain-answer turn is also fine when the limit is exactly one.
    let model = FakeModel::new(vec![script(text_turn(&["one turn"]))]);
    let agent = AgentLoop::new(model.clone(), echo_tools(), RecordingSink::new())
        .with_config(LoopConfig::default().with_max_steps(1));
    let result = agent
        .run(&[], UserMessage::text("say it"), CancelToken::new())
        .await;
    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.turns, 1);
    assert_eq!(model.calls(), 1);
}

#[tokio::test]
async fn zero_max_steps_fails_without_calling_any_port() {
    let model = FakeModel::new(vec![script(text_turn(&["never reached"]))]);
    let tools = echo_tools();
    let context = CountingContext::new();
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone())
        .with_context(context.clone())
        .with_config(LoopConfig::default().with_max_steps(0));
    let prompt = UserMessage::text("hello?");
    let result = agent.run(&[], prompt.clone(), CancelToken::new()).await;
    assert_eq!(result.status, RunStatus::Failed);
    assert_eq!(result.error, Some(LoopError::MaxSteps { max_steps: 0 }));
    assert_eq!(result.turns, 0);
    assert_eq!(result.stop_reason, None);
    assert_eq!(result.new_messages, vec![Message::User(prompt.clone())]);
    assert_eq!(model.calls(), 0);
    assert_eq!(context.count(), 0);
    assert_eq!(tools.definitions_calls.load(Ordering::SeqCst), 0);
    assert!(tools.invocations().is_empty());

    let recorded = sink.events();
    assert_eq!(recorded.len(), 4);
    assert!(matches!(recorded[0], AgentEvent::AgentStart));
    assert!(
        matches!(&recorded[1], AgentEvent::MessageStart { message } if message == &Message::User(prompt.clone()))
    );
    assert!(
        matches!(&recorded[2], AgentEvent::MessageEnd { message } if message == &Message::User(prompt.clone()))
    );
    assert!(matches!(
        &recorded[3],
        AgentEvent::AgentEnd { status: RunStatus::Failed, error, new_messages }
            if error == &Some(LoopError::MaxSteps { max_steps: 0 })
                && new_messages == &vec![Message::User(prompt)]
    ));
}

#[tokio::test]
async fn context_is_built_exactly_once_per_model_call() {
    let model = FakeModel::new(vec![
        script(tool_call_turn("call_1", "echo", &json!({"i": 1}))),
        script(tool_call_turn("call_2", "echo", &json!({"i": 2}))),
        script(text_turn(&["all three turns done"])),
    ]);
    let tools = echo_tools();
    let context = CountingContext::new();
    let sink = RecordingSink::new();
    let agent =
        AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_context(context.clone());

    let result = agent
        .run(
            &[],
            UserMessage::text("three turns please"),
            CancelToken::new(),
        )
        .await;
    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.turns, 3);
    assert_eq!(model.calls(), 3);
    assert_eq!(context.count(), 3, "one context build per model request");
    assert_eq!(tools.definitions_calls.load(Ordering::SeqCst), 3);

    let inputs = context.inputs();
    let seen_turns: Vec<u32> = inputs.iter().map(|input| input.turn).collect();
    assert_eq!(seen_turns, vec![1, 2, 3]);
    // Turn 1: [user]; turn 2: [user, assistant, result]; turn 3: +2 more messages.
    let seen_lengths: Vec<usize> = inputs.iter().map(|input| input.messages.len()).collect();
    assert_eq!(seen_lengths, vec![1, 3, 5]);
    let requests = model.requests();
    assert_eq!(requests.len(), 3);
    for (input, request) in inputs.iter().zip(&requests) {
        assert_eq!(&input.messages, &request.messages);
    }
    assert_eq!(inputs[1].messages[1], result.new_messages[1]);
    assert_eq!(inputs[1].messages[2], result.new_messages[2]);
    // 1 user + 2 * (assistant + tool result) + final assistant.
    assert_eq!(result.new_messages.len(), 6);
    assert_eq!(
        assistant_of(&result.new_messages[5]).text(),
        "all three turns done"
    );
}

#[tokio::test]
async fn context_transformation_applies_only_to_the_model_request_not_to_history() {
    let historical_user = UserMessage::text("drop me: old secret");
    let mut historical_assistant = AssistantMessage::empty(API, PROVIDER, MODEL);
    historical_assistant.content = vec![text("old answer")];
    historical_assistant.response_id = Some("resp_old".to_owned());
    historical_assistant.provider_meta = Some(json!({"replay": "opaque-1"}));
    let history = vec![
        Message::User(historical_user.clone()),
        Message::Assistant(historical_assistant.clone()),
    ];
    let prompt = UserMessage::text("keep me but redact");
    let original_history = history.clone();

    let first_turn = ProviderScript::new()
        .with_response_id("resp_new_1")
        .start()
        .tool_call("call_echo", "echo", &["{\"v\":1}"])
        .finish(DoneReason::ToolUse);
    let second_turn = ProviderScript::new()
        .with_response_id("resp_new_2")
        .start()
        .text(&["final visible answer"])
        .finish(DoneReason::Stop);
    let model = FakeModel::new(vec![script(first_turn), script(second_turn)]);
    let tools = echo_tools();
    let context = RewritingContext::new();
    let sink = RecordingSink::new();
    let agent =
        AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_context(context.clone());

    let result = agent
        .run(&history, prompt.clone(), CancelToken::new())
        .await;
    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(model.calls(), 2);
    assert_eq!(context.inputs().len(), 2);
    // The caller's history was only read by the loop (run takes a slice).
    assert_eq!(history, original_history);

    // The context source saw the untransformed transcript on both calls.
    let inputs = context.inputs();
    assert_eq!(inputs[0].messages.len(), 3);
    assert_eq!(
        inputs[0].messages[0],
        Message::User(historical_user.clone())
    );
    assert_eq!(inputs[0].messages[2], Message::User(prompt.clone()));
    assert_eq!(inputs[1].messages.len(), 5);
    assert_eq!(inputs[1].messages[2], Message::User(prompt.clone()));
    assert_eq!(inputs[1].messages[4], result.new_messages[2]);

    // The model saw only the transformed view on each request.
    let requests = model.requests();
    for request in &requests {
        assert_eq!(
            request.system_prompt.as_deref(),
            Some("bounded test context")
        );
        assert_eq!(
            assistant_of(&request.messages[0]).text(),
            "[transient summary for the model]"
        );
    }
    // summary + old assistant + redacted prompt (the "drop me" user message is gone)
    let first_view = &requests[0].messages;
    assert_eq!(first_view.len(), 3);
    // The old assistant message is kept verbatim, with its response id and opaque metadata.
    assert_eq!(
        first_view[1],
        Message::Assistant(historical_assistant.clone())
    );
    assert_eq!(user_text(&first_view[2]), "[redacted user text]");
    // The dropped historical user message is absent.
    assert!(first_view.iter().all(|message| match message {
        Message::User(user) => matches!(user.content.first(), Some(ContentBlock::Text { text }) if text != "drop me: old secret"),
        _ => true,
    }));
    // Second request: the first view plus the committed assistant/tool-result pair.
    let second_view = &requests[1].messages;
    assert_eq!(second_view.len(), 5);
    assert_eq!(&second_view[..3], first_view);
    assert_eq!(second_view[3], result.new_messages[1]);
    assert_eq!(second_view[4], result.new_messages[2]);

    // The loop transcript keeps the original user text, identities and provider metadata.
    assert_eq!(result.messages.len(), 6);
    assert_eq!(&result.messages[..2], original_history.as_slice());
    assert_eq!(result.messages[2], Message::User(prompt.clone()));
    assert_eq!(user_text(&result.messages[2]), "keep me but redact");
    let stored_assistant = assistant_of(&result.messages[1]);
    assert_eq!(stored_assistant, &historical_assistant);
    assert_eq!(stored_assistant.response_id.as_deref(), Some("resp_old"));
    assert_eq!(
        stored_assistant.provider_meta,
        Some(json!({"replay": "opaque-1"}))
    );
    // messages: [old user, old assistant, new prompt, assistant tool call, tool result, final assistant]
    assert_eq!(
        assistant_of(&result.messages[3]).tool_calls()[0].id,
        "call_echo"
    );
    let tool_result = match &result.messages[4] {
        Message::ToolResult(result) => result,
        other => panic!("expected the tool result, got {other:?}"),
    };
    assert_eq!(tool_result.tool_call_id, "call_echo");
    assert_eq!(tool_result.content, vec![text("echo:{\"v\":1}")]);
    assert_eq!(
        assistant_of(&result.messages[5]).text(),
        "final visible answer"
    );
    assert_eq!(result.new_messages.len(), 4);

    // No transformed text ever appears in an event; the user message event is the original.
    let recorded = sink.events();
    let rendered = serde_json::to_string(&recorded).expect("events serialize");
    assert!(!rendered.contains("transient summary"));
    assert!(!rendered.contains("[redacted user text]"));
    assert!(!rendered.contains("bounded test context"));
    assert!(recorded.iter().any(|event| matches!(
        event,
        AgentEvent::MessageEnd { message: Message::User(user) } if user == &prompt
    )));
    assert_eq!(
        recorded
            .iter()
            .filter(|event| matches!(event, AgentEvent::TurnStart { .. }))
            .count(),
        2
    );
}

#[tokio::test]
async fn context_failure_fails_the_run_before_the_model_request() {
    // Failure on the first call: nothing was sent to the model yet.
    let model = FakeModel::new(vec![script(text_turn(&["never requested"]))]);
    let tools = echo_tools();
    let context = CountingContext::failing_on(1);
    let sink = RecordingSink::new();
    let agent =
        AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_context(context.clone());
    let result = agent
        .run(&[], UserMessage::text("hello"), CancelToken::new())
        .await;
    let failure = LoopError::Context {
        message: "memory index unavailable".to_owned(),
    };
    assert_eq!(result.status, RunStatus::Failed);
    assert_eq!(result.error, Some(failure.clone()));
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, None);
    assert_eq!(model.calls(), 0);
    assert_eq!(context.count(), 1);
    assert_eq!(
        tools.definitions_calls.load(Ordering::SeqCst),
        1,
        "schemas are loaded at turn start, before context preparation"
    );
    assert!(tools.invocations().is_empty());
    assert_eq!(result.new_messages.len(), 1);
    assert!(matches!(result.new_messages[0], Message::User(_)));
    let recorded = sink.events();
    let expected = vec![
        "agent_start",
        "message_start:user",
        "message_end:user",
        "turn_start:1",
        "turn_end:1",
        "agent_end:Failed",
    ];
    let actual: Vec<String> = recorded
        .iter()
        .map(|event| match event {
            AgentEvent::AgentStart => "agent_start".to_owned(),
            AgentEvent::AgentEnd { status, .. } => format!("agent_end:{status:?}"),
            AgentEvent::TurnStart { turn } => format!("turn_start:{turn}"),
            AgentEvent::TurnEnd { turn, .. } => format!("turn_end:{turn}"),
            AgentEvent::MessageStart { message } => {
                format!(
                    "message_start:{}",
                    if matches!(message, Message::User(_)) {
                        "user"
                    } else {
                        "other"
                    }
                )
            }
            AgentEvent::MessageEnd { message } => {
                format!(
                    "message_end:{}",
                    if matches!(message, Message::User(_)) {
                        "user"
                    } else {
                        "other"
                    }
                )
            }
            AgentEvent::MessageUpdate { .. } => "message_update".to_owned(),
            AgentEvent::ToolExecutionStart { .. } => "tool_start".to_owned(),
            AgentEvent::ToolExecutionUpdate { .. } => "tool_update".to_owned(),
            AgentEvent::ToolExecutionEnd { .. } => "tool_end".to_owned(),
        })
        .collect();
    assert_eq!(actual, expected);
    assert!(matches!(
        &recorded[4],
        AgentEvent::TurnEnd { turn: 1, stop_reason: None, new_messages } if new_messages.is_empty()
    ));
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { status: RunStatus::Failed, error: Some(error), .. }) if error == &failure
    ));
    assert_eq!(result.error, Some(failure));

    // Failure on the second call: the first turn's assistant + tool result stay committed,
    // turn 2 ends without an assistant message, and no second request is sent.
    let model = FakeModel::new(vec![
        script(tool_call_turn("call_1", "echo", &json!({"i": 1}))),
        script(text_turn(&["unused"])),
    ]);
    let context = CountingContext::failing_on(2);
    let sink = RecordingSink::new();
    let agent =
        AgentLoop::new(model.clone(), echo_tools(), sink.clone()).with_context(context.clone());
    let result = agent
        .run(&[], UserMessage::text("one tool turn"), CancelToken::new())
        .await;
    let failure = LoopError::Context {
        message: "memory index unavailable".to_owned(),
    };
    assert_eq!(result.status, RunStatus::Failed);
    assert_eq!(result.error, Some(failure.clone()));
    assert_eq!(result.turns, 2);
    assert_eq!(result.stop_reason, Some(StopReason::ToolUse));
    assert_eq!(model.calls(), 1);
    assert_eq!(context.count(), 2);
    assert_eq!(result.new_messages.len(), 3);
    assert!(matches!(result.new_messages[1], Message::Assistant(_)));
    assert!(matches!(result.new_messages[2], Message::ToolResult(_)));
    let recorded = sink.events();
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { status: RunStatus::Failed, error: Some(error), new_messages })
            if error == &failure && new_messages == &result.new_messages
    ));
    assert!(recorded.iter().any(|event| matches!(
        event,
        AgentEvent::TurnEnd { turn: 2, stop_reason: None, new_messages } if new_messages.is_empty()
    )));
}

#[tokio::test]
async fn tool_definition_failure_fails_the_run_before_context_and_model() {
    let model = FakeModel::new(vec![script(text_turn(&["never requested"]))]);
    let tools = echo_tools();
    *tools.definitions_error.lock().unwrap() = Some("registry offline".to_owned());
    let context = CountingContext::new();
    let sink = RecordingSink::new();
    let agent =
        AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_context(context.clone());
    let result = agent
        .run(&[], UserMessage::text("hello"), CancelToken::new())
        .await;
    let failure = LoopError::Tools {
        message: "registry offline".to_owned(),
    };
    assert_eq!(result.status, RunStatus::Failed);
    assert_eq!(result.error, Some(failure.clone()));
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, None);
    assert_eq!(model.calls(), 0);
    assert_eq!(context.count(), 0);
    assert_eq!(tools.definitions_calls.load(Ordering::SeqCst), 1);
    assert_eq!(result.new_messages.len(), 1);
    let recorded = sink.events();
    assert_eq!(recorded.len(), 6);
    assert!(matches!(recorded[3], AgentEvent::TurnStart { turn: 1 }));
    assert!(matches!(
        &recorded[4],
        AgentEvent::TurnEnd { turn: 1, stop_reason: None, new_messages } if new_messages.is_empty()
    ));
    assert!(matches!(
        &recorded[5],
        AgentEvent::AgentEnd { status: RunStatus::Failed, error: Some(error), .. } if error == &failure
    ));
}

#[tokio::test]
async fn continue_run_appends_no_user_message_and_uses_committed_history() {
    let history = vec![
        Message::User(UserMessage::text("earlier question")),
        assistant_text("earlier answer"),
    ];
    let model = FakeModel::new(vec![script(text_turn(&["follow-up answer"]))]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), echo_tools(), sink.clone());
    let result = agent.continue_run(&history, CancelToken::new()).await;
    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 1);
    assert_eq!(result.new_messages.len(), 1);
    assert_eq!(
        assistant_of(&result.new_messages[0]).text(),
        "follow-up answer"
    );
    assert_eq!(result.messages.len(), 3);
    assert_eq!(&result.messages[..2], history.as_slice());
    assert_eq!(result.messages[2], result.new_messages[0]);
    let requests = model.requests();
    assert_eq!(requests[0].messages, history);
    let recorded = sink.events();
    assert!(matches!(recorded[0], AgentEvent::AgentStart));
    assert!(matches!(recorded[1], AgentEvent::TurnStart { turn: 1 }));
    assert!(!recorded.iter().any(|event| matches!(
        event,
        AgentEvent::MessageStart {
            message: Message::User(_)
        }
    )));

    // RunInput is the owned-history form of the same operation.
    let model = FakeModel::new(vec![script(text_turn(&["owned answer"]))]);
    let agent = AgentLoop::new(model.clone(), echo_tools(), RecordingSink::new());
    let prompt = UserMessage::text("second question");
    let input =
        RunInput::new(history.clone(), CancelToken::new()).with_user_message(prompt.clone());
    let result = agent.run_with(input).await;
    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.new_messages[0], Message::User(prompt.clone()));
    assert_eq!(result.new_messages.len(), 2);
    assert_eq!(assistant_of(&result.new_messages[1]).text(), "owned answer");
    let requests = model.requests();
    assert_eq!(requests[0].messages.len(), 3);
    assert_eq!(requests[0].messages[2], Message::User(prompt));
    assert_eq!(&requests[0].messages[..2], history.as_slice());
}

#[tokio::test]
async fn one_agent_instance_is_reusable_for_independent_runs() {
    let model = FakeModel::new(vec![
        script(text_turn(&["first answer"])),
        script(text_turn(&["second answer"])),
    ]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), echo_tools(), sink.clone());

    let first = agent
        .run(&[], UserMessage::text("first question"), CancelToken::new())
        .await;
    assert_eq!(first.status, RunStatus::Completed);
    assert_eq!(first.turns, 1);
    assert_eq!(first.new_messages.len(), 2);

    let second = agent
        .run(
            &first.messages,
            UserMessage::text("second question"),
            CancelToken::new(),
        )
        .await;
    assert_eq!(second.status, RunStatus::Completed);
    assert_eq!(second.turns, 1, "run counters do not leak between runs");
    assert_eq!(second.new_messages.len(), 2);
    assert_eq!(
        assistant_of(&second.new_messages[1]).text(),
        "second answer"
    );
    assert_eq!(second.messages.len(), first.messages.len() + 2);
    assert_eq!(
        &second.messages[..first.messages.len()],
        first.messages.as_slice()
    );
    let requests = model.requests();
    assert_eq!(requests[0].messages.len(), 1);
    assert_eq!(requests[1].turn, 1);
    assert_eq!(requests[1].messages.len(), 3);
    assert_eq!(requests[1].messages[1], first.new_messages[1]);
    assert_eq!(requests[1].messages[2], second.new_messages[0]);
    let recorded = sink.events();
    assert_eq!(
        recorded
            .iter()
            .filter(|event| matches!(event, AgentEvent::AgentStart))
            .count(),
        2
    );
    assert_eq!(
        recorded
            .iter()
            .filter(|event| matches!(event, AgentEvent::AgentEnd { .. }))
            .count(),
        2
    );
}

#[tokio::test]
async fn events_and_errors_serialize_with_stable_type_tags() {
    let model = FakeModel::new(vec![script(text_turn(&["serialize me"]))]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model, echo_tools(), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("hi"), CancelToken::new())
        .await;
    assert_eq!(result.status, RunStatus::Completed);
    let recorded = sink.events();
    let encoded: Vec<serde_json::Value> = recorded
        .iter()
        .map(|event| serde_json::to_value(event).expect("event serializes"))
        .collect();
    let types: Vec<&str> = encoded
        .iter()
        .map(|value| value["type"].as_str().expect("type tag"))
        .collect();
    assert_eq!(types.first().copied(), Some("agent_start"));
    assert_eq!(types.last().copied(), Some("agent_end"));
    assert!(types.contains(&"turn_start"));
    assert!(types.contains(&"turn_end"));
    assert!(types.contains(&"message_start"));
    assert!(types.contains(&"message_update"));
    assert!(types.contains(&"message_end"));
    let agent_end = encoded.last().expect("agent_end");
    assert_eq!(agent_end["status"], json!("completed"));
    assert_eq!(agent_end["error"], json!(null));
    assert!(agent_end["new_messages"]
        .as_array()
        .is_some_and(|m| m.len() == 2));
    // Message roles keep the shared pi-ai wire representation.
    let role_events: Vec<&serde_json::Value> = recorded
        .iter()
        .zip(&encoded)
        .filter_map(|(event, value)| match event {
            AgentEvent::MessageEnd { .. } => Some(value),
            _ => None,
        })
        .collect();
    assert_eq!(role_events[0]["message"]["role"], json!("user"));
    assert_eq!(role_events[1]["message"]["role"], json!("assistant"));
    // Assistant stream events keep the shared pi-ai tags and field names.
    let update_types: Vec<&str> = encoded
        .iter()
        .filter(|value| value["type"] == "message_update")
        .map(|value| {
            value["event"]["type"]
                .as_str()
                .expect("assistant event type")
        })
        .collect();
    assert_eq!(update_types.first().copied(), Some("start"));
    assert!(update_types.contains(&"text_delta"));
    assert_eq!(update_types.last().copied(), Some("done"));
    let delta = encoded
        .iter()
        .find(|value| value["event"]["type"] == "text_delta")
        .expect("a text delta event");
    assert!(delta["event"].get("contentIndex").is_some());
    assert_eq!(delta["event"]["delta"], json!("serialize me"));

    // The same wire form round-trips back into typed events.
    let decoded: Vec<AgentEvent> = encoded
        .iter()
        .map(|value| serde_json::from_value(value.clone()).expect("event deserializes"))
        .collect();
    assert_eq!(decoded, recorded);

    let error = LoopError::MaxSteps { max_steps: 5 };
    assert_eq!(
        serde_json::to_value(&error).expect("error serializes"),
        json!({"kind": "max_steps", "max_steps": 5})
    );
    let decoded: LoopError = serde_json::from_value(json!({
        "kind": "tool_outcome_unknown",
        "tool_call_id": "call_9",
        "tool_name": "charge",
        "message": "lost ack"
    }))
    .expect("error deserializes");
    assert_eq!(
        decoded,
        LoopError::ToolOutcomeUnknown {
            tool_call_id: "call_9".to_owned(),
            tool_name: "charge".to_owned(),
            message: "lost ack".to_owned(),
        }
    );
    assert_eq!(
        serde_json::to_value(RunStatus::Cancelled).expect("status serializes"),
        json!("cancelled")
    );
    assert_eq!(
        serde_json::to_value(ToolOutcome::success("ok")).expect("outcome serializes")["outcome"],
        json!("success")
    );
    assert_eq!(
        serde_json::to_value(ToolOutcome::unknown("lost")).expect("outcome serializes")["outcome"],
        json!("unknown")
    );
}
