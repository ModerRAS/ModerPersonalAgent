//! Model stream lifecycle: normal text, thinking metadata, error terminals and
//! protocol violations. All model behavior comes from `FakeModel` plans.

mod common;

use common::*;
use futures::FutureExt;
use personal_agent_agent_loop::{
    default_is_context_overflow, AgentEvent, AgentLoop, CancelToken, LoopError, RunStatus,
};
use personal_agent_pi_ai::{
    AssistantMessage, AssistantMessageEvent, ContentBlock, DoneReason, ErrorReason, Message,
    StopReason, UserMessage,
};
use serde_json::json;
use std::sync::atomic::Ordering;
use std::sync::Arc;

fn assistant_of(message: &Message) -> &AssistantMessage {
    match message {
        Message::Assistant(assistant) => assistant,
        other => panic!("expected an assistant message, got {other:?}"),
    }
}

fn updates(events: &[AgentEvent]) -> Vec<AssistantMessageEvent> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::MessageUpdate { event } => Some(event.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn text_stream_emits_full_lifecycle_and_preserves_history() {
    let events = ProviderScript::new()
        .with_response_id("resp_1")
        .start()
        .text(&["Hel", "lo, ", "world"])
        .with_usage(12, 7, 0)
        .finish(DoneReason::Stop);
    let provider_events = events.len();
    let model = FakeModel::new(vec![script(events)]);
    let tools = Arc::new(FakeTools::new());
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone());

    let earlier = Message::Assistant(AssistantMessage::empty(
        "old-api",
        "old-provider",
        "old-model",
    ));
    let history = vec![earlier.clone()];
    let prompt = UserMessage::text("Hi there");
    let result = agent
        .run(&history, prompt.clone(), CancelToken::new())
        .await;

    // Caller history is untouched; the result owns the complete transcript.
    assert_eq!(history, vec![earlier.clone()]);
    assert_eq!(result.status, RunStatus::Completed);
    assert!(result.is_ok());
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, Some(StopReason::Stop));
    assert_eq!(result.new_messages.len(), 2);
    assert_eq!(result.new_messages[0], Message::User(prompt.clone()));
    assert_eq!(result.messages.len(), 3);
    assert_eq!(result.messages[0], earlier);
    assert_eq!(result.messages[1], Message::User(prompt.clone()));
    assert_eq!(&result.messages[2..], &result.new_messages[1..]);

    let assistant = assistant_of(&result.new_messages[1]);
    assert_eq!(assistant.text(), "Hello, world");
    assert_eq!(assistant.api, API);
    assert_eq!(assistant.provider, PROVIDER);
    assert_eq!(assistant.model, MODEL);
    assert_eq!(assistant.response_id.as_deref(), Some("resp_1"));
    assert_eq!(assistant.stop_reason, StopReason::Stop);
    assert_eq!(assistant.error_message, None);
    assert_eq!(assistant.usage.input_tokens, 12);
    assert_eq!(assistant.usage.output_tokens, 7);
    assert_eq!(assistant.usage.reasoning_tokens, 0);
    assert_eq!(
        assistant.content,
        vec![ContentBlock::Text {
            text: "Hello, world".to_owned()
        }]
    );

    // Exactly one request, built from the transcript at the model boundary.
    assert_eq!(model.calls(), 1);
    let requests = model.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].turn, 1);
    assert_eq!(requests[0].system_prompt, None);
    assert!(requests[0].tools.is_empty());
    assert_eq!(
        requests[0].messages,
        vec![earlier, Message::User(prompt.clone())]
    );
    assert_eq!(tools.definitions_calls.load(Ordering::SeqCst), 1);

    // Event order: agent_start, user message, turn, assistant message, turn_end, agent_end.
    let recorded = sink.events();
    assert!(matches!(recorded.first(), Some(AgentEvent::AgentStart)));
    assert!(matches!(
        &recorded[1],
        AgentEvent::MessageStart { message: Message::User(user) } if user == &prompt
    ));
    assert!(matches!(
        &recorded[2],
        AgentEvent::MessageEnd { message: Message::User(user) } if user == &prompt
    ));
    assert!(matches!(&recorded[3], AgentEvent::TurnStart { turn: 1 }));
    let Some(AgentEvent::AgentEnd {
        status,
        error,
        new_messages,
    }) = recorded.last()
    else {
        panic!("missing AgentEnd");
    };
    assert_eq!(status, &RunStatus::Completed);
    assert_eq!(error, &None);
    assert_eq!(new_messages, &result.new_messages);
    assert!(matches!(
        &recorded[recorded.len() - 2],
        AgentEvent::TurnEnd { turn: 1, stop_reason: Some(StopReason::Stop), new_messages }
            if new_messages == &vec![Message::Assistant(assistant.clone())]
    ));

    // One assistant message start/end, and every provider event forwarded in order.
    let mut assistant_starts = 0;
    let mut assistant_ends = 0;
    for event in &recorded {
        match event {
            AgentEvent::MessageStart {
                message: Message::Assistant(started),
            } => {
                assistant_starts += 1;
                assert!(started.content.is_empty());
                assert_eq!(started.response_id.as_deref(), Some("resp_1"));
            }
            AgentEvent::MessageEnd {
                message: Message::Assistant(ended),
            } => {
                assert_eq!(ended, assistant);
                assistant_ends += 1;
            }
            _ => {}
        }
    }
    assert_eq!(assistant_starts, 1);
    assert_eq!(assistant_ends, 1);
    let forwarded = updates(&recorded);
    assert_eq!(forwarded.len(), provider_events);
    assert!(matches!(
        forwarded.first(),
        Some(AssistantMessageEvent::Start { .. })
    ));
    assert_eq!(
        forwarded.last(),
        Some(&AssistantMessageEvent::Done {
            reason: DoneReason::Stop,
            message: assistant.clone(),
        })
    );
    let deltas: Vec<&str> = forwarded
        .iter()
        .filter_map(|event| match event {
            AssistantMessageEvent::TextDelta {
                content_index: 0,
                delta,
                ..
            } => Some(delta.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(deltas, vec!["Hel", "lo, ", "world"]);
}

#[tokio::test]
async fn kernel_accumulates_deltas_from_minimal_partials_without_start() {
    // Every partial is a bare skeleton with empty content: only the deltas (and the
    // tool-call end event) carry information, so the kernel must assemble the message.
    let skeleton = empty_partial();
    let mut provider_events = vec![
        AssistantMessageEvent::ThinkingStart {
            content_index: 0,
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::ThinkingDelta {
            content_index: 0,
            delta: "plan ".to_owned(),
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::ThinkingDelta {
            content_index: 0,
            delta: "it".to_owned(),
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::ThinkingEnd {
            content_index: 0,
            content: "plan it".to_owned(),
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::TextStart {
            content_index: 1,
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::TextDelta {
            content_index: 1,
            delta: "alpha".to_owned(),
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::ToolCallStart {
            content_index: 2,
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::ToolCallDelta {
            content_index: 2,
            delta: "{\"path\":\"a.txt\",\"lines\":".to_owned(),
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::ToolCallDelta {
            content_index: 2,
            delta: "3}".to_owned(),
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::ToolCallEnd {
            content_index: 2,
            // No parsed arguments from the provider: the kernel salvage-parses its buffer.
            tool_call: personal_agent_pi_ai::ToolCall {
                id: "call_1".to_owned(),
                name: "read".to_owned(),
                arguments: serde_json::Value::Null,
            },
            partial: skeleton.clone(),
        },
    ];
    let mut terminal = skeleton.clone();
    terminal.stop_reason = StopReason::ToolUse;
    provider_events.push(AssistantMessageEvent::Done {
        reason: DoneReason::ToolUse,
        message: terminal,
    });
    let scripted_updates = provider_events.len();

    let model = FakeModel::new(vec![
        script(provider_events),
        script(text_turn(&["final answer"])),
    ]);
    let mut tools = FakeTools::new();
    tools.add(
        "read",
        personal_agent_agent_loop::ToolExecutionMode::Sequential,
        |call, _progress, _cancel| {
            async move {
                assert_eq!(call.tool_call_id, "call_1");
                assert_eq!(call.arguments, json!({"path": "a.txt", "lines": 3}));
                personal_agent_agent_loop::ToolOutcome::success("file body")
            }
            .boxed()
        },
    );
    let tools = Arc::new(tools);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("read the file"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.turns, 2);
    assert_eq!(model.calls(), 2);
    let Message::Assistant(first_turn) = &result.new_messages[1] else {
        panic!("expected the first assistant message");
    };
    assert_eq!(
        first_turn.content,
        vec![
            ContentBlock::Thinking {
                thinking: "plan it".to_owned(),
                signature: None,
                redacted: false
            },
            ContentBlock::Text {
                text: "alpha".to_owned()
            },
            ContentBlock::ToolCall {
                id: "call_1".to_owned(),
                name: "read".to_owned(),
                arguments: json!({"path": "a.txt", "lines": 3}),
            },
        ]
    );
    assert_eq!(first_turn.stop_reason, StopReason::ToolUse);
    assert_eq!(first_turn.api, API);
    assert_eq!(first_turn.provider, PROVIDER);
    assert_eq!(first_turn.model, MODEL);

    // The salvaged call really was dispatched with decoded arguments, and its result
    // came back to the model in the second request.
    let invocations = tools.invocations();
    assert_eq!(invocations.len(), 1);
    assert_eq!(invocations[0].turn, 1);
    assert_eq!(invocations[0].tool_name, "read");
    assert_eq!(
        invocations[0].arguments,
        json!({"path": "a.txt", "lines": 3})
    );
    let requests = model.requests();
    assert_eq!(requests[1].messages.len(), 3);
    let Message::User(echoed_prompt) = &requests[1].messages[0] else {
        panic!("expected the user message first");
    };
    assert_eq!(
        echoed_prompt.content,
        vec![ContentBlock::Text {
            text: "read the file".to_owned()
        }]
    );
    assert_eq!(
        requests[1].messages[1],
        Message::Assistant(first_turn.clone())
    );
    let Message::ToolResult(tool_result) = &requests[1].messages[2] else {
        panic!("expected a tool result");
    };
    assert_eq!(tool_result.tool_call_id, "call_1");
    assert_eq!(tool_result.tool_name, "read");
    assert!(!tool_result.is_error);
    assert_eq!(
        tool_result.content,
        vec![ContentBlock::Text {
            text: "file body".to_owned()
        }]
    );
    assert_eq!(assistant_of(&result.new_messages[3]).text(), "final answer");

    // Starts are emitted lazily from the first snapshot even though there was no Start.
    let recorded = sink.events();
    let first_turn_end = recorded
        .iter()
        .position(|event| matches!(event, AgentEvent::TurnEnd { turn: 1, .. }))
        .expect("first turn_end");
    let forwarded: Vec<AssistantMessageEvent> = updates(&recorded[..first_turn_end]);
    assert_eq!(forwarded.len(), scripted_updates);
    assert!(matches!(
        forwarded.first(),
        Some(AssistantMessageEvent::ThinkingStart { .. })
    ));
    assert!(matches!(
        forwarded.last(),
        Some(AssistantMessageEvent::Done { .. })
    ));
    let assistant_starts: Vec<&AssistantMessage> = recorded
        .iter()
        .filter_map(|event| match event {
            AgentEvent::MessageStart {
                message: Message::Assistant(assistant),
            } => Some(assistant),
            _ => None,
        })
        .collect();
    assert_eq!(assistant_starts.len(), 2);
    assert!(assistant_starts[0].content.is_empty());
    assert_eq!(assistant_starts[0].api, API);
    assert_eq!(assistant_starts[0].model, MODEL);
}

#[tokio::test]
async fn thinking_signature_text_and_opaque_metadata_are_preserved() {
    let opaque = json!({"encrypted_reasoning": ["abc", "def"], "cache_key": "opaque"});
    let events = ProviderScript::new()
        .with_response_id("resp_42")
        .with_provider_meta(opaque.clone())
        .with_usage(100, 40, 25)
        .start()
        .thinking(&["wait", "..."], Some("sig-xyz"))
        .text(&["answer"])
        .finish(DoneReason::Stop);
    let model = FakeModel::new(vec![script(events)]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model, Arc::new(FakeTools::new()), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("think"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Completed);
    let assistant = assistant_of(&result.new_messages[1]);
    assert_eq!(
        assistant.content,
        vec![
            ContentBlock::Thinking {
                thinking: "wait...".to_owned(),
                signature: Some("sig-xyz".to_owned()),
                redacted: false,
            },
            ContentBlock::Text {
                text: "answer".to_owned()
            },
        ]
    );
    assert_eq!(assistant.response_id.as_deref(), Some("resp_42"));
    assert_eq!(assistant.provider_meta, Some(opaque));
    assert_eq!(assistant.usage.input_tokens, 100);
    assert_eq!(assistant.usage.output_tokens, 40);
    assert_eq!(assistant.usage.reasoning_tokens, 25);
    assert_eq!(assistant.text(), "answer");
    let forwarded = updates(&sink.events());
    assert!(forwarded.iter().any(|event| matches!(event, AssistantMessageEvent::ThinkingDelta { delta, .. } if delta == "wait")));
    assert_eq!(
        forwarded.last(),
        Some(&AssistantMessageEvent::Done {
            reason: DoneReason::Stop,
            message: assistant.clone()
        })
    );
}

#[tokio::test]
async fn stream_error_keeps_partial_text_and_fails_run() {
    let builder = ProviderScript::new().start().text(&["partial ", "text"]);
    let mut error = builder.partial.clone();
    error.stop_reason = StopReason::Error;
    error.error_message = Some("upstream exploded".to_owned());
    let mut events = builder.open_events();
    events.push(AssistantMessageEvent::Error {
        reason: ErrorReason::Error,
        error: error.clone(),
    });
    let model = FakeModel::new(vec![
        script(events),
        script(text_turn(&["must not be requested"])),
    ]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), Arc::new(FakeTools::new()), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Failed);
    assert!(!result.is_ok());
    assert_eq!(
        result.error,
        Some(LoopError::Model {
            message: "upstream exploded".to_owned()
        })
    );
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, Some(StopReason::Error));
    assert_eq!(
        model.calls(),
        1,
        "a failed stream is never retried or followed by another turn"
    );
    let assistant = assistant_of(&result.new_messages[1]);
    assert_eq!(assistant.text(), "partial text");
    assert_eq!(assistant.stop_reason, StopReason::Error);
    assert_eq!(
        assistant.error_message.as_deref(),
        Some("upstream exploded")
    );

    let recorded = sink.events();
    assert_eq!(
        updates(&recorded).last(),
        Some(&AssistantMessageEvent::Error {
            reason: ErrorReason::Error,
            error: assistant.clone()
        })
    );
    assert!(recorded.contains(&AgentEvent::TurnEnd {
        turn: 1,
        stop_reason: Some(StopReason::Error),
        new_messages: vec![Message::Assistant(assistant.clone())],
    }));
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { status: RunStatus::Failed, error, .. })
            if *error == Some(LoopError::Model { message: "upstream exploded".to_owned() })
    ));
    // The Error assistant snapshot emitted as MessageEnd is exactly the recorded error.
    assert!(recorded.contains(&AgentEvent::MessageEnd {
        message: Message::Assistant(error)
    }));
}

#[tokio::test]
async fn stream_error_without_message_gets_explanatory_text() {
    let events = vec![AssistantMessageEvent::Error {
        reason: ErrorReason::Error,
        error: error_terminal(None),
    }];
    let model = FakeModel::new(vec![script(events)]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model, Arc::new(FakeTools::new()), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Failed);
    let assistant = assistant_of(&result.new_messages[1]);
    let text = assistant
        .error_message
        .clone()
        .expect("error message filled in");
    assert!(text.contains("failed without an error message"), "{text}");
    assert_eq!(result.error, Some(LoopError::Model { message: text }));
    assert_eq!(assistant.stop_reason, StopReason::Error);
    // Even without a leading Start, the message is announced before its terminal update.
    let recorded = sink.events();
    let start_index = recorded
        .iter()
        .position(|event| {
            matches!(
                event,
                AgentEvent::MessageStart {
                    message: Message::Assistant(_)
                }
            )
        })
        .expect("assistant message_start");
    assert!(matches!(
        recorded[start_index + 1],
        AgentEvent::MessageUpdate {
            event: AssistantMessageEvent::Error { .. }
        }
    ));
}

#[tokio::test]
async fn provider_abort_without_caller_cancel_is_a_failure() {
    let events = vec![AssistantMessageEvent::Error {
        reason: ErrorReason::Aborted,
        error: error_terminal(Some("upstream timeout")),
    }];
    let model = FakeModel::new(vec![script(events)]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model, Arc::new(FakeTools::new()), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Failed);
    assert_eq!(
        result.error,
        Some(LoopError::ModelAborted {
            message: "upstream timeout".to_owned()
        })
    );
    let assistant = assistant_of(&result.new_messages[1]);
    assert_eq!(assistant.stop_reason, StopReason::Aborted);
    assert_eq!(
        updates(&sink.events()).last(),
        Some(&AssistantMessageEvent::Error {
            reason: ErrorReason::Aborted,
            error: assistant.clone()
        })
    );
}

#[tokio::test]
async fn stream_without_terminal_event_fails_explicitly() {
    let builder = ProviderScript::new().start().text(&["par", "tial"]);
    let events = builder.open_events();
    let streamed = events.len();
    let model = FakeModel::new(vec![
        script(events),
        script(text_turn(&["must not be requested"])),
    ]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), Arc::new(FakeTools::new()), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;

    let expected = LoopError::ModelProtocol {
        message: "model stream ended without a terminal Done or Error event".to_owned(),
    };
    assert_eq!(result.status, RunStatus::Failed);
    assert_eq!(result.error, Some(expected.clone()));
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, Some(StopReason::Error));
    assert_eq!(model.calls(), 1);
    let assistant = assistant_of(&result.new_messages[1]);
    assert_eq!(assistant.text(), "partial");
    assert_eq!(assistant.stop_reason, StopReason::Error);
    assert_eq!(
        assistant.error_message.as_deref(),
        Some("model stream ended without a terminal Done or Error event")
    );

    let recorded = sink.events();
    let forwarded = updates(&recorded);
    assert_eq!(
        forwarded.len(),
        streamed + 1,
        "one synthetic terminal Error update is appended"
    );
    assert!(
        matches!(forwarded.last(), Some(AssistantMessageEvent::Error { reason: ErrorReason::Error, error }) if error == assistant)
    );
    assert!(recorded.contains(&AgentEvent::MessageEnd {
        message: Message::Assistant(assistant.clone())
    }));
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { status: RunStatus::Failed, error: Some(error), .. }) if error == &expected
    ));
}

#[tokio::test]
async fn empty_stream_is_a_protocol_error_not_a_silent_completion() {
    let model = FakeModel::new(vec![script(Vec::new())]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model, Arc::new(FakeTools::new()), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Failed);
    assert!(
        matches!(&result.error, Some(LoopError::ModelProtocol { message }) if message.contains("without a terminal"))
    );
    assert_eq!(result.turns, 1);
    let assistant = assistant_of(&result.new_messages[1]);
    assert!(assistant.content.is_empty());
    assert_eq!(assistant.stop_reason, StopReason::Error);
    assert_eq!(assistant.model, MODEL);
    let recorded = sink.events();
    let forwarded = updates(&recorded);
    assert_eq!(forwarded.len(), 1);
    assert!(
        matches!(&forwarded[0], AssistantMessageEvent::Error { reason: ErrorReason::Error, error } if error == assistant)
    );
    assert!(recorded.contains(&AgentEvent::MessageStart {
        message: Message::Assistant(assistant.clone())
    }));
    assert!(recorded.contains(&AgentEvent::MessageEnd {
        message: Message::Assistant(assistant.clone())
    }));
}

#[tokio::test]
async fn malformed_content_index_is_a_protocol_error() {
    let skeleton = empty_partial();
    let skipped = vec![
        AssistantMessageEvent::Start {
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::TextDelta {
            content_index: 2,
            delta: "x".to_owned(),
            partial: skeleton.clone(),
        },
    ];
    let mismatch = vec![
        AssistantMessageEvent::Start {
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::TextStart {
            content_index: 0,
            partial: skeleton.clone(),
        },
        AssistantMessageEvent::ThinkingDelta {
            content_index: 0,
            delta: "hmm".to_owned(),
            partial: skeleton.clone(),
        },
    ];
    for (events, needle) in [
        (skipped, "skips ahead"),
        (
            mismatch,
            "points at a text block, expected a thinking block",
        ),
    ] {
        let model = FakeModel::new(vec![script(events)]);
        let sink = RecordingSink::new();
        let agent = AgentLoop::new(model.clone(), Arc::new(FakeTools::new()), sink.clone());
        let result = agent
            .run(&[], UserMessage::text("go"), CancelToken::new())
            .await;

        assert_eq!(result.status, RunStatus::Failed);
        let Some(LoopError::ModelProtocol { message }) = &result.error else {
            panic!("expected a protocol error, got {:?}", result.error);
        };
        assert!(message.starts_with("malformed model stream: "), "{message}");
        assert!(message.contains(needle), "{message}");
        assert_eq!(model.calls(), 1);
        let assistant = assistant_of(&result.new_messages[1]);
        assert_eq!(assistant.stop_reason, StopReason::Error);
        assert_eq!(assistant.error_message.as_deref(), Some(message.as_str()));
        let recorded = sink.events();
        assert_eq!(
            updates(&recorded).last(),
            Some(&AssistantMessageEvent::Error {
                reason: ErrorReason::Error,
                error: assistant.clone()
            })
        );
        assert!(recorded.contains(&AgentEvent::MessageEnd {
            message: Message::Assistant(assistant.clone())
        }));
        assert!(matches!(
            recorded.last(),
            Some(AgentEvent::AgentEnd { status: RunStatus::Failed, error: Some(error), new_messages })
                if error == result.error.as_ref().unwrap() && new_messages == &result.new_messages
        ));
    }
}

#[tokio::test]
async fn events_after_the_first_terminal_are_ignored_and_the_stream_is_dropped() {
    let builder = ProviderScript::new().start().text(&["ok"]);
    let mut events = builder.events.clone();
    let mut final_message = builder.partial.clone();
    final_message.stop_reason = StopReason::Stop;
    let done = AssistantMessageEvent::Done {
        reason: DoneReason::Stop,
        message: final_message.clone(),
    };
    events.push(done.clone());
    // A non-compliant provider keeps going after its terminal event.
    events.push(AssistantMessageEvent::TextDelta {
        content_index: 0,
        delta: " trailing".to_owned(),
        partial: builder.partial.clone(),
    });
    events.push(AssistantMessageEvent::Done {
        reason: DoneReason::Length,
        message: error_terminal(Some("second terminal")),
    });
    let model = FakeModel::new(vec![script(events)]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model, Arc::new(FakeTools::new()), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.stop_reason, Some(StopReason::Stop));
    let assistant = assistant_of(&result.new_messages[1]);
    assert_eq!(assistant.text(), "ok");
    assert_eq!(assistant.error_message, None);
    let recorded = sink.events();
    let forwarded = updates(&recorded);
    assert_eq!(
        forwarded.last(),
        Some(&done),
        "the first terminal is the last forwarded update"
    );
    assert!(!forwarded.iter().any(|event| matches!(event, AssistantMessageEvent::TextDelta { delta, .. } if delta.contains("trailing"))));
    assert_eq!(
        recorded
            .iter()
            .filter(|event| matches!(
                event,
                AgentEvent::MessageEnd {
                    message: Message::Assistant(_)
                }
            ))
            .count(),
        1
    );
    assert_eq!(
        recorded
            .iter()
            .filter(|event| matches!(event, AgentEvent::TurnEnd { .. }))
            .count(),
        1
    );
}

#[tokio::test]
async fn length_stopped_text_completes_with_length_stop_reason() {
    let events = ProviderScript::new()
        .start()
        .text(&["cut off mid-", "sentence"])
        .finish(DoneReason::Length);
    let model = FakeModel::new(vec![script(events)]);
    let agent = AgentLoop::new(model, Arc::new(FakeTools::new()), RecordingSink::new());
    let result = agent
        .run(&[], UserMessage::text("write a lot"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.error, None);
    assert_eq!(result.stop_reason, Some(StopReason::Length));
    assert_eq!(
        assistant_of(&result.new_messages[1]).text(),
        "cut off mid-sentence"
    );
}

#[tokio::test]
async fn synchronous_model_error_commits_synthetic_error_message_once() {
    let model = FakeModel::new(vec![
        ModelPlan::Fail("invalid api key".to_owned()),
        script(text_turn(&["must not be requested"])),
    ]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), Arc::new(FakeTools::new()), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Failed);
    assert_eq!(
        result.error,
        Some(LoopError::Model {
            message: "invalid api key".to_owned()
        })
    );
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, Some(StopReason::Error));
    assert_eq!(model.calls(), 1, "no automatic retry");
    let assistant = assistant_of(&result.new_messages[1]);
    assert!(assistant.content.is_empty());
    assert_eq!(assistant.api, API);
    assert_eq!(assistant.provider, PROVIDER);
    assert_eq!(assistant.model, MODEL);
    assert_eq!(assistant.stop_reason, StopReason::Error);
    assert_eq!(assistant.error_message.as_deref(), Some("invalid api key"));
    let recorded = sink.events();
    assert_eq!(
        updates(&recorded),
        vec![AssistantMessageEvent::Error {
            reason: ErrorReason::Error,
            error: assistant.clone()
        }]
    );
    let start = recorded
        .iter()
        .position(|event| {
            matches!(
                event,
                AgentEvent::MessageStart {
                    message: Message::Assistant(_)
                }
            )
        })
        .expect("assistant message_start");
    let end = recorded
        .iter()
        .position(|event| {
            matches!(
                event,
                AgentEvent::MessageEnd {
                    message: Message::Assistant(_)
                }
            )
        })
        .expect("assistant message_end");
    assert!(start < end);
    assert!(matches!(
        recorded[end - 1],
        AgentEvent::MessageUpdate { .. }
    ));
    assert!(recorded.contains(&AgentEvent::MessageStart {
        message: Message::Assistant(assistant.clone())
    }));
    assert!(recorded.contains(&AgentEvent::MessageEnd {
        message: Message::Assistant(assistant.clone())
    }));
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd {
            status: RunStatus::Failed,
            ..
        })
    ));
}

#[tokio::test]
async fn empty_synchronous_error_message_gets_explanatory_text() {
    let model = FakeModel::new(vec![ModelPlan::Fail("   ".to_owned())]);
    let agent = AgentLoop::new(model, Arc::new(FakeTools::new()), RecordingSink::new());
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;
    assert_eq!(
        result.error,
        Some(LoopError::Model {
            message: "model request failed without an error message".to_owned()
        })
    );
}

#[tokio::test]
async fn context_overflow_is_classified_for_stream_and_sync_errors() {
    // Default heuristic: a stream Error terminal whose text reports an overflow.
    let overflow_text = "This model's maximum context length is 128000 tokens. However, your messages resulted in 200000 tokens.";
    let mut error = error_terminal(Some(overflow_text));
    error.stop_reason = StopReason::Error;
    let stream_events = vec![
        AssistantMessageEvent::Start {
            partial: error.clone(),
        },
        AssistantMessageEvent::Error {
            reason: ErrorReason::Error,
            error: error.clone(),
        },
    ];
    let model = FakeModel::new(vec![script(stream_events)]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model, Arc::new(FakeTools::new()), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;
    assert_eq!(result.status, RunStatus::Failed);
    assert_eq!(
        result.error,
        Some(LoopError::ContextOverflow {
            message: overflow_text.to_owned()
        })
    );
    // The assistant message still records the raw provider error text.
    assert_eq!(
        assistant_of(&result.new_messages[1])
            .error_message
            .as_deref(),
        Some(overflow_text)
    );

    // Synchronous failure classified by the same heuristic.
    let model = FakeModel::new(vec![ModelPlan::Fail(
        "prompt is too long: 210000 tokens > 200000 maximum".to_owned(),
    )]);
    let agent = AgentLoop::new(model, Arc::new(FakeTools::new()), RecordingSink::new());
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;
    assert!(matches!(
        result.error,
        Some(LoopError::ContextOverflow { .. })
    ));
    assert_eq!(result.status, RunStatus::Failed);

    // A caller-supplied detector replaces the default heuristic.
    let config = personal_agent_agent_loop::LoopConfig::default()
        .with_overflow_detector(|message| message.contains("OVERFLOW_CODE_42"));
    let model = FakeModel::new(vec![ModelPlan::Fail("OVERFLOW_CODE_42".to_owned())]);
    let agent =
        AgentLoop::new(model, Arc::new(FakeTools::new()), RecordingSink::new()).with_config(config);
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;
    assert_eq!(
        result.error,
        Some(LoopError::ContextOverflow {
            message: "OVERFLOW_CODE_42".to_owned()
        })
    );

    // With that detector, an overflow-looking text that does not match is a plain model error.
    let config = personal_agent_agent_loop::LoopConfig::default().with_overflow_detector(|_| false);
    let model = FakeModel::new(vec![ModelPlan::Fail(
        "maximum context length exceeded".to_owned(),
    )]);
    let agent =
        AgentLoop::new(model, Arc::new(FakeTools::new()), RecordingSink::new()).with_config(config);
    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;
    assert_eq!(
        result.error,
        Some(LoopError::Model {
            message: "maximum context length exceeded".to_owned()
        })
    );
}

#[test]
fn default_context_overflow_heuristic_recognizes_common_phrases_only() {
    for text in [
        "context_length_exceeded",
        "Input is too long for requested model",
        "prompt is too long: 210000 tokens > 200000 maximum",
        "Request too large for model",
        "This model's maximum context length is 8192 tokens",
        "reduce the length of the messages",
    ] {
        assert!(default_is_context_overflow(text), "{text}");
    }
    for text in [
        "connection reset by peer",
        "invalid api key",
        "rate limit exceeded, retry later",
        "upstream exploded",
        "",
    ] {
        assert!(!default_is_context_overflow(text), "{text}");
    }
}
