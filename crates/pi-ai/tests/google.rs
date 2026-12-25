mod common;

use common::*;
use futures::StreamExt;
use personal_agent_pi_ai::{
    ApiKind, AssistantMessage, AssistantMessageEvent, CompletionRequest, ContentBlock, DoneReason,
    ErrorReason, Message, StopReason, ThinkingLevel, ToolResultMessage,
};
use serde_json::{json, Value};

fn data_crlf(value: &Value) -> String {
    format!("data: {}\r\n\r\n", serde_json::to_string(value).unwrap())
}

const REDACTED_TOKEN: &str = "[REDACTED]";

#[tokio::test]
async fn google_streams_thought_text_usage_cost_and_request_config() {
    let server = spawn_server(|_| {
        let mut body = String::from(": google keepalive\r\n\r\n");
        body.push_str(&data_crlf(&json!({
            "responseId": "resp_g1",
            "candidates": [{"content": {"role": "model", "parts": [
                {"text": "pondering", "thought": true, "thoughtSignature": "sig-think-1"}
            ]}}]
        })));
        body.push_str(&data_crlf(&json!({
            "responseId": "resp_g1",
            "candidates": [{"content": {"role": "model", "parts": [{"text": "Answer 😀"}]}}]
        })));
        body.push_str(&data_crlf(&json!({
            "responseId": "resp_g1",
            "candidates": [{"content": {"role": "model", "parts": []}, "finishReason": "STOP"}],
            "usageMetadata": {
                "promptTokenCount": 1000,
                "cachedContentTokenCount": 200,
                "candidatesTokenCount": 100,
                "thoughtsTokenCount": 40,
                "totalTokenCount": 1140
            }
        })));
        sse_text(body)
    })
    .await;
    let base = format!("{}/v1beta", server.base);
    let model = make_model(
        ApiKind::GoogleGenerativeAi,
        &base,
        "gemini-fixture",
        Some(ThinkingLevel::all()),
    );
    let provider = fixture_provider(model);
    let request = CompletionRequest::new(vec![user_msg("Hi")])
        .with_system("Be terse")
        .with_temperature(0.15)
        .with_thinking_budget(ThinkingLevel::High, 4096);
    let events = collect(provider.stream(request)).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, DoneReason::Stop);
    assert_eq!(message.stop_reason, StopReason::Stop);
    assert_eq!(message.response_id.as_deref(), Some("resp_g1"));
    assert_eq!(message.api, "google-generative-ai");
    assert_eq!(message.provider, "local");
    assert_eq!(message.model, "gemini-fixture");
    assert_eq!(
        message.content,
        vec![
            ContentBlock::Thinking {
                thinking: "pondering".to_owned(),
                signature: Some("sig-think-1".to_owned()),
                redacted: false
            },
            ContentBlock::Text {
                text: "Answer 😀".to_owned()
            },
        ]
    );
    assert_eq!(message.usage.input_tokens, 800);
    assert_eq!(message.usage.output_tokens, 140);
    assert_eq!(message.usage.cache_read_tokens, 200);
    assert_eq!(message.usage.cache_write_tokens, 0);
    assert_eq!(message.usage.reasoning_tokens, 40);
    let cost = message.usage.cost.as_ref().unwrap();
    assert_eq!(
        (
            cost.input_micros,
            cost.output_micros,
            cost.cache_read_micros,
            cost.total_micros
        ),
        (1600, 560, 100, 2260)
    );
    assert_eq!(message.error_message, None);

    let shapes: Vec<&str> = events
        .iter()
        .map(|event| match event {
            AssistantMessageEvent::Start { .. } => "start",
            AssistantMessageEvent::TextStart { .. } => "text_start",
            AssistantMessageEvent::TextDelta { .. } => "text_delta",
            AssistantMessageEvent::TextEnd { .. } => "text_end",
            AssistantMessageEvent::ThinkingStart { .. } => "thinking_start",
            AssistantMessageEvent::ThinkingDelta { .. } => "thinking_delta",
            AssistantMessageEvent::ThinkingEnd { .. } => "thinking_end",
            AssistantMessageEvent::Done { .. } => "done",
            _ => "other",
        })
        .collect();
    assert_eq!(
        shapes,
        vec![
            "start",
            "thinking_start",
            "thinking_delta",
            "thinking_end",
            "text_start",
            "text_delta",
            "text_end",
            "done"
        ]
    );
    match &events[2] {
        AssistantMessageEvent::ThinkingDelta {
            content_index,
            delta,
            partial,
        } => {
            assert_eq!((*content_index, delta.as_str()), (0, "pondering"));
            // Signature arrives on the same part after the text delta; the emitted
            // delta snapshot predates it, while the final assistant message carries it.
            assert_eq!(
                partial.content[0],
                ContentBlock::Thinking {
                    thinking: "pondering".to_owned(),
                    signature: None,
                    redacted: false
                }
            );
        }
        other => panic!("unexpected: {other:?}"),
    }

    let captured = server.only_request();
    assert_eq!(captured.method, "POST");
    assert_eq!(
        captured.path,
        "/v1beta/models/gemini-fixture:streamGenerateContent"
    );
    assert_eq!(captured.query.as_deref(), Some("alt=sse"));
    assert!(!captured.path.contains(SECRET));
    assert!(!captured.query.as_deref().unwrap().contains("key="));
    assert_eq!(captured.header("x-goog-api-key"), Some(SECRET));
    assert_eq!(captured.header("authorization"), None);
    assert!(captured
        .header("content-type")
        .unwrap()
        .starts_with("application/json"));
    assert_eq!(captured.header("accept"), Some("text/event-stream"));
    let body = captured.json();
    assert_eq!(
        body["contents"],
        json!([{"role":"user","parts":[{"text":"Hi"}]}])
    );
    assert_eq!(
        body["systemInstruction"],
        json!({"parts":[{"text":"Be terse"}]})
    );
    assert_eq!(
        body["generationConfig"],
        json!({
            "maxOutputTokens": 4096,
            "temperature": 0.15,
            "thinkingConfig": {"includeThoughts": true, "thinkingBudget": 4096}
        })
    );
    assert!(body.get("tools").is_none());
    assert!(!String::from_utf8_lossy(&captured.body).contains(SECRET));
    assert_events_redacted(&events);
}

#[tokio::test]
async fn google_streams_function_calls_with_synthesized_ids_and_signatures() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&data_crlf(&json!({
            "responseId": "resp_tools",
            "candidates": [{"content": {"role": "model", "parts": [
                {"text": "Let me check."},
                {"functionCall": {"name": "lookup", "args": {"q": "東京", "limit": 2}}, "thoughtSignature": "sig-fc-1"}
            ]}}]
        })));
        body.push_str(&data_crlf(&json!({
            "responseId": "resp_tools",
            "candidates": [{"content": {"role": "model", "parts": [
                {"functionCall": {"id": "call_provided", "name": "lookup", "args": {"q": "大阪"}}}
            ]}}]
        })));
        body.push_str(&data_crlf(&json!({
            "responseId": "resp_tools",
            "candidates": [{"content": {"role": "model", "parts": []}, "finishReason": "STOP"}],
            "usageMetadata": {"promptTokenCount": 10, "candidatesTokenCount": 8}
        })));
        sse_text(body)
    })
    .await;
    let base = format!("{}/v1beta", server.base);
    let model = make_model(ApiKind::GoogleGenerativeAi, &base, "gemini-tools", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Lookup?")]))).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, DoneReason::ToolUse);
    assert_eq!(message.stop_reason, StopReason::ToolUse);
    assert_eq!(message.response_id.as_deref(), Some("resp_tools"));
    assert_eq!(message.usage.input_tokens, 10);
    assert_eq!(message.usage.output_tokens, 8);
    assert_eq!(message.content.len(), 3);
    assert_eq!(
        message.content[0],
        ContentBlock::Text {
            text: "Let me check.".to_owned()
        }
    );
    let ContentBlock::ToolCall {
        id: first_id,
        name: first_name,
        arguments: first_args,
    } = &message.content[1]
    else {
        panic!("expected first tool call, got {:?}", message.content[1]);
    };
    assert!(
        first_id.starts_with("call_lookup_"),
        "generated id: {first_id}"
    );
    assert!(first_id.ends_with("_1"), "generated id counter: {first_id}");
    assert_eq!(first_name, "lookup");
    assert_eq!(first_args, &json!({"q": "東京", "limit": 2}));
    assert_eq!(
        message.content[2],
        ContentBlock::ToolCall {
            id: "call_provided".to_owned(),
            name: "lookup".to_owned(),
            arguments: json!({"q": "大阪"})
        }
    );
    assert_eq!(
        message.provider_meta,
        Some(json!({"googleThoughtSignatures": [{"blockIndex": 1, "signature": "sig-fc-1"}]}))
    );

    let mut deltas = Vec::new();
    let mut ends = Vec::new();
    for event in &events {
        match event {
            AssistantMessageEvent::ToolCallDelta {
                content_index,
                delta,
                ..
            } => {
                deltas.push((*content_index, delta.clone()));
            }
            AssistantMessageEvent::ToolCallEnd {
                content_index,
                tool_call,
                ..
            } => {
                ends.push((*content_index, tool_call.clone()));
            }
            _ => {}
        }
    }
    assert_eq!(deltas.len(), 2);
    assert_eq!(deltas[0].0, 1);
    assert_eq!(
        serde_json::from_str::<Value>(&deltas[0].1).unwrap(),
        json!({"q": "東京", "limit": 2})
    );
    assert_eq!(deltas[1].0, 2);
    assert_eq!(
        serde_json::from_str::<Value>(&deltas[1].1).unwrap(),
        json!({"q": "大阪"})
    );
    assert_eq!(ends.len(), 2);
    assert_eq!(ends[0].1.id, *first_id);
    assert_eq!(ends[1].1.id, "call_provided");
}

#[tokio::test]
async fn google_request_serializes_parts_system_tools_and_tool_results() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&data_crlf(&json!({
            "responseId": "resp_fmt",
            "candidates": [{"content": {"role": "model", "parts": [{"text": "ok"}]}, "finishReason": "STOP"}],
            "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 1}
        })));
        sse_text(body)
    })
    .await;
    let base = format!("{}/v1beta", server.base);
    let model = make_model(ApiKind::GoogleGenerativeAi, &base, "gemini-format", None);
    let provider = fixture_provider(model);

    let mut first_user = Message::User(personal_agent_pi_ai::UserMessage::text("Look"));
    if let Message::User(ref mut user) = first_user {
        user.content.push(ContentBlock::Image {
            data: "aGVsbG8=".to_owned(),
            mime_type: "image/png".to_owned(),
        });
    }
    let mut assistant = AssistantMessage::empty("google-generative-ai", "local", "gemini-format");
    assistant.content = vec![
        ContentBlock::Thinking {
            thinking: "hidden chain".to_owned(),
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
    let ok_result = ToolResultMessage::text("call_1", "lookup", "ok result", false);
    let error_result = ToolResultMessage::text("call_2", "lookup", "bad result", true);
    let request = CompletionRequest::new(vec![
        first_user,
        Message::Assistant(assistant),
        Message::ToolResult(ok_result),
        Message::ToolResult(error_result),
        user_msg("Next"),
    ])
    .with_system("System prompt")
    .with_tools(vec![tool_def("lookup")])
    .with_max_tokens(1234)
    .with_temperature(0.2);
    let events = collect(provider.stream(request)).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, DoneReason::Stop);
    assert_eq!(text_of(message), "ok");
    assert_eq!(message.usage.input_tokens, 3);
    assert_eq!(message.usage.output_tokens, 1);

    let captured = server.only_request();
    assert_eq!(
        captured.path,
        "/v1beta/models/gemini-format:streamGenerateContent"
    );
    assert_eq!(captured.header("x-goog-api-key"), Some(SECRET));
    assert_eq!(captured.header("authorization"), None);
    let body = captured.json();
    assert_eq!(
        body["contents"],
        json!([
            {"role": "user", "parts": [
                {"text": "Look"},
                {"inlineData": {"mimeType": "image/png", "data": "aGVsbG8="}}
            ]},
            {"role": "model", "parts": [
                {"text": "Checking"},
                {"functionCall": {"name": "lookup", "args": {"q": "x"}}}
            ]},
            {"role": "user", "parts": [
                {"functionResponse": {"name": "lookup", "response": {"output": "ok result"}}},
                {"functionResponse": {"name": "lookup", "response": {"error": "bad result"}}}
            ]},
            {"role": "user", "parts": [{"text": "Next"}]}
        ])
    );
    assert_eq!(
        body["systemInstruction"],
        json!({"parts":[{"text":"System prompt"}]})
    );
    assert_eq!(
        body["tools"],
        json!([{
            "functionDeclarations": [{
                "name": "lookup",
                "description": "Look up a record",
                "parameters": {"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}
            }]
        }])
    );
    assert_eq!(
        body["generationConfig"],
        json!({"maxOutputTokens": 1234, "temperature": 0.2})
    );
    assert!(body["generationConfig"].get("thinkingConfig").is_none());
    assert!(!serde_json::to_string(&body)
        .unwrap()
        .contains("hidden chain"));
    assert!(!serde_json::to_string(&body).unwrap().contains(SECRET));
}

#[tokio::test]
async fn google_http_error_redacts_echoed_secret() {
    let server = spawn_server(|_| {
        json_response(403, json!({"error":{"code":403,"message":format!("API key {SECRET} not allowed"),"status":"PERMISSION_DENIED"}}).to_string())
    })
    .await;
    let base = format!("{}/v1beta", server.base);
    let model = make_model(ApiKind::GoogleGenerativeAi, &base, "gemini-error", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("HTTP 403"), "{message}");
    assert!(message.contains("PERMISSION_DENIED"), "{message}");
    assert!(message.contains("not allowed"), "{message}");
    assert!(message.contains(REDACTED_TOKEN), "{message}");
    assert!(!message.contains(SECRET), "{message}");
    assert!(error.content.is_empty());
    assert_events_redacted(&events);
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn google_finish_reason_safety_and_prompt_block_are_errors() {
    let safety_server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&data_crlf(&json!({
            "responseId": "resp_safety",
            "candidates": [{"content": {"role": "model", "parts": [{"text": "unsafe partial"}]}}]
        })));
        body.push_str(&data_crlf(&json!({
            "responseId": "resp_safety",
            "candidates": [{"content": {"role": "model", "parts": []}, "finishReason": "SAFETY", "finishMessage": format!("blocked by filter {SECRET}")}],
            "usageMetadata": {"promptTokenCount": 7, "candidatesTokenCount": 4}
        })));
        sse_text(body)
    })
    .await;
    let base = format!("{}/v1beta", safety_server.base);
    let model = make_model(ApiKind::GoogleGenerativeAi, &base, "gemini-safety", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    assert_eq!(error.stop_reason, StopReason::Error);
    assert_eq!(text_of(error), "unsafe partial");
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("SAFETY"), "{message}");
    assert!(message.contains("blocked by filter"), "{message}");
    assert!(message.contains(REDACTED_TOKEN), "{message}");
    assert!(!message.contains(SECRET), "{message}");
    assert_eq!(error.usage.input_tokens, 7);
    assert_eq!(error.usage.output_tokens, 4);
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AssistantMessageEvent::Done { .. }))
            .count(),
        0
    );
    assert_events_redacted(&events);

    let blocked_server = spawn_server(|_| {
        sse_text(data_crlf(
            &json!({"promptFeedback": {"blockReason": "PROHIBITED_CONTENT"}}),
        ))
    })
    .await;
    let base = format!("{}/v1beta", blocked_server.base);
    let model = make_model(ApiKind::GoogleGenerativeAi, &base, "gemini-blocked", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("prompt blocked"), "{message}");
    assert!(message.contains("PROHIBITED_CONTENT"), "{message}");
    assert!(error.content.is_empty());
}

#[tokio::test]
async fn google_eof_without_finish_reason_is_error_with_partial() {
    let server = spawn_server(|_| {
        sse_text(data_crlf(&json!({
            "responseId": "resp_cut",
            "candidates": [{"content": {"role": "model", "parts": [{"text": "partial"}]}}]
        })))
    })
    .await;
    let base = format!("{}/v1beta", server.base);
    let model = make_model(ApiKind::GoogleGenerativeAi, &base, "gemini-cut", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    assert_eq!(error.stop_reason, StopReason::Error);
    assert_eq!(text_of(error), "partial");
    assert_eq!(error.response_id.as_deref(), Some("resp_cut"));
    assert!(
        error
            .error_message
            .as_deref()
            .unwrap()
            .contains("without finishReason"),
        "{:?}",
        error.error_message
    );
    assert_eq!(events.len(), 4); // Start, TextStart, TextDelta, Error
    assert_events_redacted(&events);
}

#[tokio::test]
async fn google_max_tokens_maps_to_length_done() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&data_crlf(&json!({
            "responseId": "resp_len",
            "candidates": [{"content": {"role": "model", "parts": [{"text": "truncated"}]}, "finishReason": "MAX_TOKENS"}],
            "usageMetadata": {"promptTokenCount": 5, "candidatesTokenCount": 2}
        })));
        sse_text(body)
    })
    .await;
    let base = format!("{}/v1beta", server.base);
    let model = make_model(ApiKind::GoogleGenerativeAi, &base, "gemini-length", None);
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, DoneReason::Length);
    assert_eq!(message.stop_reason, StopReason::Length);
    assert_eq!(text_of(message), "truncated");
    assert_eq!(message.usage.input_tokens, 5);
    assert_eq!(message.usage.output_tokens, 2);
}

#[tokio::test]
async fn google_rejects_image_blocks_in_tool_results_before_http() {
    let server = spawn_server(|_| sse_text("")).await;
    let base = format!("{}/v1beta", server.base);
    let model = make_model(ApiKind::GoogleGenerativeAi, &base, "gemini-images", None);
    let provider = fixture_provider(model);
    let mut assistant = AssistantMessage::empty("google-generative-ai", "local", "gemini-images");
    assistant.content = vec![ContentBlock::ToolCall {
        id: "call_1".to_owned(),
        name: "lookup".to_owned(),
        arguments: json!({"q":"x"}),
    }];
    let mut result = ToolResultMessage::text("call_1", "lookup", "result", false);
    result.content.push(ContentBlock::Image {
        data: "aGVsbG8=".to_owned(),
        mime_type: "image/png".to_owned(),
    });
    let request = CompletionRequest::new(vec![
        user_msg("Find"),
        Message::Assistant(assistant),
        Message::ToolResult(result),
    ]);
    let events = collect(provider.stream(request)).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("image"), "{message}");
    assert!(message.contains("tool result"), "{message}");
    assert!(error.content.is_empty());
    assert!(
        server.requests().is_empty(),
        "config errors must not reach the network"
    );
    assert_eq!(events.len(), 2);
}

#[tokio::test]
async fn google_cancel_during_stalled_stream_preserves_partial() {
    let server = spawn_server(|_| {
        sse_chunks(vec![
            (0, data_crlf(&json!({"candidates":[{"content":{"role":"model","parts":[{"text":"gem"}]}}]})).into_bytes()),
            (3000, data_crlf(&json!({"candidates":[{"content":{"role":"model","parts":[{"text":"ini"}]},"finishReason":"STOP"}]})).into_bytes()),
        ])
    })
    .await;
    let base = format!("{}/v1beta", server.base);
    let model = make_model(ApiKind::GoogleGenerativeAi, &base, "gemini-cancel", None);
    let provider = fixture_provider(model);
    let signal = personal_agent_pi_ai::CancelSignal::new();
    let request = CompletionRequest::new(vec![user_msg("Hi")]).with_cancel(signal.clone());
    let mut model_stream = provider.stream_with_snapshot(request);
    let collected = tokio::time::timeout(tokio::time::Duration::from_millis(1500), async {
        let mut events = Vec::new();
        while let Some(event) = model_stream.events.next().await {
            let cancel_now = matches!(event, AssistantMessageEvent::TextDelta { ref delta, .. } if delta == "gem");
            events.push(event);
            if cancel_now {
                signal.cancel();
            }
        }
        events
    })
    .await
    .expect("cancellation must not wait for the stalled server chunk");
    let (reason, error) = terminal_error(&collected);
    assert_eq!(reason, ErrorReason::Aborted);
    assert_eq!(error.stop_reason, StopReason::Aborted);
    assert_eq!(text_of(error), "gem");
    let snapshot = model_stream.snapshot();
    assert_eq!(text_of(&snapshot), "gem");
    assert_eq!(snapshot.stop_reason, StopReason::Aborted);
}
