mod common;

use common::*;
use futures::StreamExt;
use personal_agent_pi_ai::{
    ApiKind, AssistantMessage, AssistantMessageEvent, CancelSignal, CompletionRequest,
    ContentBlock, ErrorReason, MaxTokensField, Message, ModelStream, StopReason, ThinkingLevel,
    ToolResultMessage, UserMessage,
};
use serde_json::json;

#[tokio::test]
async fn openai_streams_thinking_text_usage_and_cost() {
    let server = spawn_server(|_| {
        let mut body = String::from(": openai keepalive\n\n");
        for chunk in [
            json!({"id":"chatcmpl-1","choices":[{"index":0,"delta":{"role":"assistant","reasoning_content":"我先想","content":""}}]}),
            json!({"id":"chatcmpl-1","choices":[{"index":0,"delta":{"reasoning_content":"一下"}}]}),
            json!({"id":"chatcmpl-1","choices":[{"index":0,"delta":{"content":"Hello 😀 "}}]}),
            json!({"id":"chatcmpl-1","choices":[{"index":0,"delta":{"content":"世界"}}]}),
            json!({"id":"chatcmpl-1","choices":[{"index":0,"delta":{},"finish_reason":null}]}),
            json!({"id":"chatcmpl-1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":null}),
            json!({"id":"chatcmpl-1","choices":[],"usage":{"prompt_tokens":100,"completion_tokens":40,"total_tokens":140,"prompt_tokens_details":{"cached_tokens":20,"cache_write_tokens":5},"completion_tokens_details":{"reasoning_tokens":10}}}),
        ] {
            body.push_str(&sse_data(&chunk));
        }
        body.push_str("data: [DONE]\r\n\r\n");
        sse_text(body)
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model(
        ApiKind::OpenAiCompletions,
        &base,
        "fixture-model",
        Some(ThinkingLevel::all()),
    );
    let provider = fixture_provider(model);
    let request = CompletionRequest::new(vec![user_msg("Hi")])
        .with_system("Be terse")
        .with_temperature(0.25)
        .with_thinking(ThinkingLevel::High);
    let events = collect(provider.stream(request)).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, personal_agent_pi_ai::DoneReason::Stop);
    assert_eq!(message.stop_reason, StopReason::Stop);
    assert_eq!(message.response_id.as_deref(), Some("chatcmpl-1"));
    assert_eq!(message.api, "openai-completions");
    assert_eq!(message.provider, "local");
    assert_eq!(message.model, "fixture-model");
    assert_eq!(
        message.content,
        vec![
            ContentBlock::Thinking {
                thinking: "我先想一下".to_owned(),
                signature: None,
                redacted: false
            },
            ContentBlock::Text {
                text: "Hello 😀 世界".to_owned()
            },
        ]
    );
    assert_eq!(message.usage.input_tokens, 75);
    assert_eq!(message.usage.output_tokens, 40);
    assert_eq!(message.usage.cache_read_tokens, 20);
    assert_eq!(message.usage.cache_write_tokens, 5);
    assert_eq!(message.usage.reasoning_tokens, 10);
    assert_eq!(message.usage.total_tokens(), 140);
    let cost = message.usage.cost.as_ref().expect("cost is computed");
    assert_eq!(cost.input_micros, 150);
    assert_eq!(cost.output_micros, 160);
    assert_eq!(cost.cache_read_micros, 10);
    assert_eq!(cost.cache_write_micros, 5);
    assert_eq!(cost.total_micros, 325);
    assert_eq!(message.error_message, None);
    assert!(message.timestamp > 0);

    fn shape(event: &AssistantMessageEvent) -> &'static str {
        match event {
            AssistantMessageEvent::Start { .. } => "start",
            AssistantMessageEvent::TextStart { .. } => "text_start",
            AssistantMessageEvent::TextDelta { .. } => "text_delta",
            AssistantMessageEvent::TextEnd { .. } => "text_end",
            AssistantMessageEvent::ThinkingStart { .. } => "thinking_start",
            AssistantMessageEvent::ThinkingDelta { .. } => "thinking_delta",
            AssistantMessageEvent::ThinkingEnd { .. } => "thinking_end",
            AssistantMessageEvent::ToolCallStart { .. } => "tool_start",
            AssistantMessageEvent::ToolCallDelta { .. } => "tool_delta",
            AssistantMessageEvent::ToolCallEnd { .. } => "tool_end",
            AssistantMessageEvent::Done { .. } => "done",
            AssistantMessageEvent::Error { .. } => "error",
        }
    }
    let shapes: Vec<&str> = events.iter().map(shape).collect();
    assert_eq!(
        shapes,
        vec![
            "start",
            "thinking_start",
            "thinking_delta",
            "thinking_delta",
            "thinking_end",
            "text_start",
            "text_delta",
            "text_delta",
            "text_end",
            "done",
        ]
    );
    match &events[2] {
        AssistantMessageEvent::ThinkingDelta {
            content_index,
            delta,
            ..
        } => {
            assert_eq!((*content_index, delta.as_str()), (0, "我先想"));
        }
        other => panic!("unexpected event: {other:?}"),
    }
    match &events[7] {
        AssistantMessageEvent::TextDelta {
            content_index,
            delta,
            partial,
        } => {
            assert_eq!((*content_index, delta.as_str()), (1, "世界"));
            assert_eq!(partial.usage.input_tokens, 0);
        }
        other => panic!("unexpected event: {other:?}"),
    }
    match &events[8] {
        AssistantMessageEvent::TextEnd {
            content_index,
            content,
            partial,
        } => {
            assert_eq!((*content_index, content.as_str()), (1, "Hello 😀 世界"));
            assert_eq!(partial.usage.input_tokens, 75);
            assert_eq!(partial.stop_reason, StopReason::Stop);
        }
        other => panic!("unexpected event: {other:?}"),
    }

    let request = server.only_request();
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/v1/chat/completions");
    assert_eq!(request.query, None);
    assert_eq!(
        request.header("authorization"),
        Some(format!("Bearer {SECRET}").as_str())
    );
    assert_eq!(request.header("x-api-key"), None);
    assert!(request
        .header("content-type")
        .unwrap()
        .starts_with("application/json"));
    assert_eq!(request.header("accept"), Some("text/event-stream"));
    let body = request.json();
    assert_eq!(body["model"], "fixture-model");
    assert_eq!(body["stream"], true);
    assert_eq!(body["stream_options"], json!({"include_usage": true}));
    assert_eq!(body["max_completion_tokens"], 4096);
    assert!(body.get("max_tokens").is_none());
    assert_eq!(body["reasoning_effort"], "high");
    assert_eq!(body["temperature"], 0.25);
    assert!(body.get("tools").is_none());
    assert_eq!(
        body["messages"],
        json!([
            {"role": "system", "content": "Be terse"},
            {"role": "user", "content": "Hi"}
        ])
    );
    assert_events_redacted(&events);
    assert!(!String::from_utf8_lossy(&request.body).contains(SECRET));
}

#[tokio::test]
async fn openai_streams_fragmented_tool_calls_and_finalizes_in_order() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        for chunk in [
            json!({"id":"chatcmpl-tool","choices":[{"index":0,"delta":{"role":"assistant","content":null,"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"get_weather","arguments":""}}]}}]}),
            json!({"id":"chatcmpl-tool","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":\"北"}}]}}]}),
            json!({"id":"chatcmpl-tool","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"京\"}"}}]}}]}),
            json!({"id":"chatcmpl-tool","choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"call_b","type":"function","function":{"name":"lookup","arguments":"{\"id\":"}}]}}]}),
            json!({"id":"chatcmpl-tool","choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":"7}"}}]}}]}),
            json!({"id":"chatcmpl-tool","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}),
        ] {
            body.push_str(&sse_data(&chunk));
        }
        body.push_str("data: [DONE]\n\n");
        sse_text(body)
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model(ApiKind::OpenAiCompletions, &base, "fixture-tools", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Weather?")]))).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, personal_agent_pi_ai::DoneReason::ToolUse);
    assert_eq!(message.stop_reason, StopReason::ToolUse);
    assert_eq!(message.response_id.as_deref(), Some("chatcmpl-tool"));
    assert_eq!(
        message.content,
        vec![
            ContentBlock::ToolCall {
                id: "call_a".to_owned(),
                name: "get_weather".to_owned(),
                arguments: json!({"city": "北京"})
            },
            ContentBlock::ToolCall {
                id: "call_b".to_owned(),
                name: "lookup".to_owned(),
                arguments: json!({"id": 7})
            },
        ]
    );

    let mut deltas: Vec<(usize, String)> = Vec::new();
    let mut starts = Vec::new();
    let mut ends = Vec::new();
    for event in &events {
        match event {
            AssistantMessageEvent::ToolCallStart {
                content_index,
                partial,
            } => {
                starts.push(*content_index);
                if *content_index == 0 {
                    match &partial.content[0] {
                        ContentBlock::ToolCall {
                            id,
                            name,
                            arguments,
                        } => {
                            assert_eq!(id, "call_a");
                            assert_eq!(name, "get_weather");
                            assert_eq!(arguments, &json!({}));
                        }
                        other => panic!("unexpected block: {other:?}"),
                    }
                }
            }
            AssistantMessageEvent::ToolCallDelta {
                content_index,
                delta,
                partial,
            } => {
                deltas.push((*content_index, delta.clone()));
                if *content_index == 0 && delta.ends_with("京\"}") {
                    match &partial.content[0] {
                        ContentBlock::ToolCall { arguments, .. } => {
                            assert_eq!(arguments, &json!({"city": "北京"}));
                        }
                        other => panic!("unexpected block: {other:?}"),
                    }
                }
            }
            AssistantMessageEvent::ToolCallEnd {
                content_index,
                tool_call,
                ..
            } => {
                ends.push((*content_index, tool_call.id.clone(), tool_call.name.clone()));
            }
            _ => {}
        }
    }
    assert_eq!(starts, vec![0, 1]);
    assert_eq!(
        ends,
        vec![
            (0, "call_a".to_owned(), "get_weather".to_owned()),
            (1, "call_b".to_owned(), "lookup".to_owned()),
        ]
    );
    assert_eq!(deltas.len(), 4);
    assert_eq!(deltas[0].0, 0);
    assert_eq!(deltas[1].0, 0);
    assert_eq!(deltas[2].0, 1);
    assert_eq!(deltas[3].0, 1);
    let raw_a: String = deltas
        .iter()
        .filter(|(i, _)| *i == 0)
        .map(|(_, d)| d.as_str())
        .collect();
    let raw_b: String = deltas
        .iter()
        .filter(|(i, _)| *i == 1)
        .map(|(_, d)| d.as_str())
        .collect();
    assert_eq!(raw_a, "{\"city\":\"北京\"}");
    assert_eq!(raw_b, "{\"id\":7}");
    let request = server.only_request();
    assert_eq!(
        request.json()["messages"][0],
        json!({"role": "user", "content": "Weather?"})
    );
    assert_events_redacted(&events);
}

#[tokio::test]
async fn openai_request_serializes_messages_tools_images_and_legacy_max_tokens_field() {
    let server = spawn_server(|_| {
        let body = format!(
            "{}{}data: [DONE]\n\n",
            sse_data(&json!({"id":"chatcmpl-custom","choices":[{"index":0,"delta":{"content":"done"},"finish_reason":"stop"}]})),
            sse_data(&json!({"id":"chatcmpl-custom","choices":[],"usage":{"prompt_tokens":12,"completion_tokens":3}}))
        );
        sse_text(body)
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model_with(
        ApiKind::OpenAiCompletions,
        &base,
        "fixture-legacy",
        |spec| {
            spec.with_max_tokens_field(MaxTokensField::MaxTokens)
                .with_stream_usage(false)
        },
    );
    let provider = fixture_provider(model);

    let mut user_blocks = Message::User(UserMessage::text("Look"));
    if let Message::User(ref mut user) = user_blocks {
        user.content.push(ContentBlock::Image {
            data: "aGVsbG8=".to_owned(),
            mime_type: "image/png".to_owned(),
        });
    }
    let mut assistant = AssistantMessage::empty("openai-completions", "local", "fixture-legacy");
    assistant.content = vec![
        ContentBlock::Thinking {
            thinking: "private chain".to_owned(),
            signature: Some("sig".to_owned()),
            redacted: false,
        },
        ContentBlock::Text {
            text: "Checking".to_owned(),
        },
        ContentBlock::ToolCall {
            id: "call_1".to_owned(),
            name: "lookup".to_owned(),
            arguments: json!({"q": "x"}),
        },
    ];
    let tool_result = Message::ToolResult(ToolResultMessage::text(
        "call_1",
        "lookup",
        "result text",
        false,
    ));
    let request = CompletionRequest::new(vec![
        user_blocks,
        Message::Assistant(assistant),
        tool_result,
        user_msg("Continue"),
    ])
    .with_system("You are terse")
    .with_tools(vec![tool_def("lookup")])
    .with_max_tokens(1234)
    .with_temperature(0.4);

    let events = collect(provider.stream(request)).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, personal_agent_pi_ai::DoneReason::Stop);
    assert_eq!(text_of(message), "done");
    assert_eq!(message.usage.input_tokens, 12);
    assert_eq!(message.usage.output_tokens, 3);

    let captured = server.only_request();
    assert_eq!(captured.path, "/v1/chat/completions");
    assert_eq!(
        captured.header("authorization"),
        Some(format!("Bearer {SECRET}").as_str())
    );
    let body = captured.json();
    assert_eq!(body["model"], "fixture-legacy");
    assert_eq!(body["max_tokens"], 1234);
    assert!(body.get("max_completion_tokens").is_none());
    assert!(body.get("stream_options").is_none());
    assert!(body.get("reasoning_effort").is_none());
    assert_eq!(body["temperature"], 0.4);
    assert_eq!(body["stream"], true);
    assert_eq!(
        body["tools"],
        json!([{
            "type": "function",
            "function": {
                "name": "lookup",
                "description": "Look up a record",
                "parameters": {"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}
            }
        }])
    );
    let messages = body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 5);
    assert_eq!(
        messages[0],
        json!({"role":"system","content":"You are terse"})
    );
    assert_eq!(
        messages[1],
        json!({"role":"user","content":[
            {"type":"text","text":"Look"},
            {"type":"image_url","image_url":{"url":"data:image/png;base64,aGVsbG8="}}
        ]})
    );
    assert_eq!(messages[2]["role"], "assistant");
    assert_eq!(messages[2]["content"], "Checking");
    assert_eq!(
        messages[2]["tool_calls"],
        json!([{
            "id":"call_1",
            "type":"function",
            "function":{"name":"lookup","arguments":"{\"q\":\"x\"}"}
        }])
    );
    assert!(messages[2].get("reasoning_content").is_none());
    assert_eq!(
        messages[3],
        json!({"role":"tool","tool_call_id":"call_1","content":"result text"})
    );
    assert_eq!(messages[4], json!({"role":"user","content":"Continue"}));
    assert!(!serde_json::to_string(&body)
        .unwrap()
        .contains("private chain"));
    assert!(!serde_json::to_string(&body).unwrap().contains(SECRET));
}

#[tokio::test]
async fn openai_http_error_redacts_echoed_secret() {
    let server = spawn_server(|_| {
        json_response(
            401,
            json!({"error":{"message":format!("Incorrect API key provided: {SECRET}"),"type":"invalid_request_error","code":"invalid_api_key"}}).to_string(),
        )
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model(ApiKind::OpenAiCompletions, &base, "fixture-error", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    assert_eq!(error.stop_reason, StopReason::Error);
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("HTTP 401"), "{message}");
    assert!(message.contains("invalid_api_key"), "{message}");
    assert!(message.contains("invalid_request_error"), "{message}");
    assert!(message.contains(REDACTED_TOKEN), "{message}");
    assert!(!message.contains(SECRET), "{message}");
    assert!(error.content.is_empty());
    assert_events_redacted(&events);
    assert_eq!(server.requests().len(), 1);
}

const REDACTED_TOKEN: &str = "[REDACTED]";

#[tokio::test]
async fn openai_sse_error_event_redacts_and_keeps_partial_text() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&sse_data(&json!({"id":"chatcmpl-err","choices":[{"index":0,"delta":{"content":"partial answer"}}]})));
        body.push_str(&sse_data(&json!({"error":{"message":format!("upstream failed with key {SECRET}"),"type":"server_error","code":"boom_1"}})));
        body.push_str("data: [DONE]\n\n");
        sse_text(body)
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model(ApiKind::OpenAiCompletions, &base, "fixture-sse-error", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("server_error"), "{message}");
    assert!(message.contains("boom_1"), "{message}");
    assert!(message.contains(REDACTED_TOKEN), "{message}");
    assert!(!message.contains(SECRET), "{message}");
    assert_eq!(
        error.content,
        vec![ContentBlock::Text {
            text: "partial answer".to_owned()
        }]
    );
    assert_eq!(error.response_id.as_deref(), Some("chatcmpl-err"));
    // Exactly Start, TextStart, TextDelta, Error; the trailing [DONE] is never processed.
    assert_eq!(events.len(), 4);
    assert_events_redacted(&events);
}

#[tokio::test]
async fn openai_truncated_stream_without_terminal_is_error_with_partial() {
    let server = spawn_server(|_| {
        sse_text(sse_data(
            &json!({"id":"chatcmpl-cut","choices":[{"index":0,"delta":{"content":"halfway"}}]}),
        ))
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model(ApiKind::OpenAiCompletions, &base, "fixture-cut", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    assert_eq!(error.stop_reason, StopReason::Error);
    assert_eq!(text_of(error), "halfway");
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("ended before completion"), "{message}");
    assert_eq!(events.len(), 4);
    assert_events_redacted(&events);
}

#[tokio::test]
async fn openai_eof_after_finish_reason_is_done_without_done_marker() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&sse_data(&json!({"id":"chatcmpl-eof","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"length"}]})));
        sse_text(body)
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model(ApiKind::OpenAiCompletions, &base, "fixture-eof", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, personal_agent_pi_ai::DoneReason::Length);
    assert_eq!(message.stop_reason, StopReason::Length);
    assert_eq!(text_of(message), "ok");
    assert_eq!(message.usage.input_tokens, 0);
    assert_events_redacted(&events);
}

#[tokio::test]
async fn openai_content_filter_finish_reason_is_error_not_done() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&sse_data(&json!({"id":"chatcmpl-filter","choices":[{"index":0,"delta":{"content":"blocked text"}}]})));
        body.push_str(&sse_data(&json!({"id":"chatcmpl-filter","choices":[{"index":0,"delta":{},"finish_reason":"content_filter"}]})));
        body.push_str("data: [DONE]\n\n");
        sse_text(body)
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model(ApiKind::OpenAiCompletions, &base, "fixture-filter", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    assert_eq!(error.stop_reason, StopReason::Error);
    assert_eq!(text_of(error), "blocked text");
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("content_filter"), "{message}");
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AssistantMessageEvent::Done { .. }))
            .count(),
        0
    );
}

#[tokio::test]
async fn openai_cancellation_emits_aborted_and_preserves_partial() {
    let server = spawn_server(|_| {
        sse_chunks(vec![
            (0, sse_data(&json!({"id":"chatcmpl-cancel","choices":[{"index":0,"delta":{"content":"Hel"}}]})).into_bytes()),
            (3000, sse_data(&json!({"id":"chatcmpl-cancel","choices":[{"index":0,"delta":{"content":"lo"}}]})).into_bytes()),
        ])
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model(ApiKind::OpenAiCompletions, &base, "fixture-cancel", None);
    let provider = fixture_provider(model);
    let signal = CancelSignal::new();
    let request = CompletionRequest::new(vec![user_msg("Hi")]).with_cancel(signal.clone());
    let ModelStream {
        mut events,
        partial,
    } = provider.stream_with_snapshot(request);
    let mut collected = Vec::new();
    let outcome = tokio::time::timeout(tokio::time::Duration::from_millis(1500), async {
        while let Some(event) = events.next().await {
            let cancelled_here = matches!(event, AssistantMessageEvent::TextDelta { ref delta, .. } if delta == "Hel");
            collected.push(event);
            if cancelled_here {
                signal.cancel();
            }
        }
    })
    .await;
    assert!(
        outcome.is_ok(),
        "cancellation must interrupt a stalled stream promptly"
    );
    let (reason, error) = terminal_error(&collected);
    assert_eq!(reason, ErrorReason::Aborted);
    assert_eq!(error.stop_reason, StopReason::Aborted);
    assert_eq!(text_of(error), "Hel");
    assert_eq!(error.error_message.as_deref(), Some("request cancelled"));
    assert_eq!(
        collected
            .iter()
            .filter(|e| matches!(e, AssistantMessageEvent::Error { .. }))
            .count(),
        1
    );
    assert_eq!(
        collected
            .iter()
            .filter(|e| matches!(e, AssistantMessageEvent::Done { .. }))
            .count(),
        0
    );
    let snapshot = partial.snapshot();
    assert_eq!(text_of(&snapshot), "Hel");
    assert_eq!(snapshot.stop_reason, StopReason::Aborted);
    assert_eq!(snapshot, error.clone());
    assert_events_redacted(&collected);
}

#[tokio::test]
async fn openai_dropping_stream_keeps_partial_snapshot() {
    let server = spawn_server(|_| {
        sse_chunks(vec![
            (0, sse_data(&json!({"id":"chatcmpl-drop","choices":[{"index":0,"delta":{"content":"Saved fragment"}}]})).into_bytes()),
            (3000, sse_data(&json!({"id":"chatcmpl-drop","choices":[{"index":0,"delta":{"content":" never seen"}}]})).into_bytes()),
        ])
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model(ApiKind::OpenAiCompletions, &base, "fixture-drop", None);
    let provider = fixture_provider(model);
    let ModelStream {
        mut events,
        partial,
    } = provider.stream_with_snapshot(CompletionRequest::new(vec![user_msg("Hi")]));
    let first_delta = tokio::time::timeout(tokio::time::Duration::from_millis(1500), async {
        while let Some(event) = events.next().await {
            if let AssistantMessageEvent::TextDelta { ref delta, .. } = event {
                assert_eq!(delta, "Saved fragment");
                return;
            }
        }
    })
    .await;
    assert!(first_delta.is_ok());
    drop(events);
    let snapshot = partial.snapshot();
    assert_eq!(
        snapshot.content,
        vec![ContentBlock::Text {
            text: "Saved fragment".to_owned()
        }]
    );
    assert_eq!(text_of(&snapshot), "Saved fragment");
    assert!(snapshot.usage.cost.is_none());
    let serialized = serde_json::to_string(&snapshot).unwrap();
    assert!(!serialized.contains(SECRET));
}

#[tokio::test]
async fn openai_non_sse_json_error_body_is_reported_as_error() {
    let server = spawn_server(|_| {
        json_response(
            200,
            json!({"error":{"message":"gateway says no","type":"upstream_error"}}).to_string(),
        )
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model(
        ApiKind::OpenAiCompletions,
        &base,
        "fixture-json-error",
        None,
    );
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("gateway says no"), "{message}");
    assert!(message.contains("upstream_error"), "{message}");
    assert!(error.content.is_empty());
    assert_eq!(events.len(), 2);
}

#[tokio::test]
async fn openai_request_rejects_undeclared_tools_and_thinking_before_http() {
    let server = spawn_server(|_| {
        sse_text(format!(
            "{}data: [DONE]\n\n",
            sse_data(&json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}))
        ))
    })
    .await;
    let base = format!("{}/v1", server.base);
    let model = make_model_with(
        ApiKind::OpenAiCompletions,
        &base,
        "fixture-no-tools",
        |spec| spec.with_tools(false),
    );
    let provider = fixture_provider(model);
    let events =
        collect(provider.stream(
            CompletionRequest::new(vec![user_msg("Hi")]).with_tools(vec![tool_def("lookup")]),
        ))
        .await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    assert!(
        error.error_message.as_deref().unwrap().contains("tool"),
        "{:?}",
        error.error_message
    );
    assert!(server.requests().is_empty());

    let model = make_model(
        ApiKind::OpenAiCompletions,
        &base,
        "fixture-limited-thinking",
        Some(vec![ThinkingLevel::Low, ThinkingLevel::Medium]),
    );
    let provider = fixture_provider(model);
    let events =
        collect(provider.stream(
            CompletionRequest::new(vec![user_msg("Hi")]).with_thinking(ThinkingLevel::High),
        ))
        .await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("thinking level"), "{message}");
    assert!(message.contains("high"), "{message}");
    assert!(server.requests().is_empty());

    let model = make_model(
        ApiKind::OpenAiCompletions,
        &base,
        "fixture-not-reasoning",
        None,
    );
    let provider = fixture_provider(model);
    let events = collect(
        provider
            .stream(CompletionRequest::new(vec![user_msg("Hi")]).with_thinking(ThinkingLevel::Low)),
    )
    .await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    assert!(
        error
            .error_message
            .as_deref()
            .unwrap()
            .contains("reasoning"),
        "{:?}",
        error.error_message
    );
    assert!(server.requests().is_empty());
}
