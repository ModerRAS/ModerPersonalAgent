mod common;

use common::*;
use personal_agent_pi_ai::{
    ApiKind, AssistantMessage, AssistantMessageEvent, CompletionRequest, ContentBlock, DoneReason,
    ErrorReason, Message, StopReason, ThinkingLevel, ToolResultMessage, UserMessage,
};
use serde_json::{json, Value};

fn message_start(id: &str, usage: Value) -> String {
    sse_event(
        "message_start",
        &json!({"type":"message_start","message":{"id":id,"type":"message","role":"assistant","content":[],"model":"fixture-model","usage":usage}}),
    )
}

fn block_start(index: u64, block: Value) -> String {
    sse_event(
        "content_block_start",
        &json!({"type":"content_block_start","index":index,"content_block":block}),
    )
}

fn block_delta(index: u64, delta: Value) -> String {
    sse_event(
        "content_block_delta",
        &json!({"type":"content_block_delta","index":index,"delta":delta}),
    )
}

fn block_stop(index: u64) -> String {
    sse_event(
        "content_block_stop",
        &json!({"type":"content_block_stop","index":index}),
    )
}

fn message_delta(stop_reason: &str, usage: Value) -> String {
    sse_event(
        "message_delta",
        &json!({"type":"message_delta","delta":{"stop_reason":stop_reason,"stop_sequence":null},"usage":usage}),
    )
}

fn message_stop() -> String {
    sse_event("message_stop", &json!({"type":"message_stop"}))
}

fn simple_anthropic_ok() -> String {
    let mut body = String::new();
    body.push_str(&message_start(
        "msg_ok",
        json!({"input_tokens":5,"output_tokens":1}),
    ));
    body.push_str(&block_start(0, json!({"type":"text","text":""})));
    body.push_str(&block_delta(0, json!({"type":"text_delta","text":"ok"})));
    body.push_str(&block_stop(0));
    body.push_str(&message_delta("end_turn", json!({"output_tokens":7})));
    body.push_str(&message_stop());
    body
}

#[tokio::test]
async fn anthropic_streams_thinking_signature_text_usage_and_ignores_unknown_events() {
    let server = spawn_server(|_| {
        let mut body = String::from(": anthropic keepalive\r\n\r\n");
        body.push_str(&message_start("msg_1", json!({"input_tokens":100,"output_tokens":1,"cache_read_input_tokens":30,"cache_creation_input_tokens":10})));
        body.push_str(&sse_event("ping", &json!({"type":"ping"})));
        body.push_str(&block_start(0, json!({"type":"text","text":""})));
        body.push_str(&block_delta(0, json!({"type":"text_delta","text":"Hi 😀 "})));
        body.push_str(&block_delta(0, json!({"type":"text_delta","text":"世界"})));
        body.push_str(&block_delta(0, json!({"type":"citations_delta","citation":{"type":"char_location"}})));
        body.push_str(&block_stop(0));
        body.push_str(&sse_event("mystery_event", &json!({"type":"mystery_event","extra":true})));
        body.push_str(&block_start(1, json!({"type":"thinking","thinking":""})));
        body.push_str(&block_delta(1, json!({"type":"thinking_delta","thinking":"plan "})));
        body.push_str(&block_delta(1, json!({"type":"thinking_delta","thinking":"it"})));
        body.push_str(&block_delta(1, json!({"type":"signature_delta","signature":"sig-part1"})));
        body.push_str(&block_delta(1, json!({"type":"signature_delta","signature":"sig-part2"})));
        body.push_str(&block_stop(1));
        body.push_str(&message_delta("end_turn", json!({"output_tokens":50})));
        body.push_str(&message_stop());
        body.push_str(&sse_event("message_stop", &json!({"type":"late_ignored"})));
        sse_text(body)
    })
    .await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &server.base,
        "fixture-model",
        Some(ThinkingLevel::all()),
    );
    let provider = fixture_provider(model);
    let request = CompletionRequest::new(vec![user_msg("Hi")])
        .with_system("Be terse")
        .with_max_tokens(20_000)
        .with_temperature(0.5)
        .with_thinking(ThinkingLevel::High);
    let events = collect(provider.stream(request)).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, DoneReason::Stop);
    assert_eq!(message.stop_reason, StopReason::Stop);
    assert_eq!(message.response_id.as_deref(), Some("msg_1"));
    assert_eq!(message.api, "anthropic-messages");
    assert_eq!(message.provider, "local");
    assert_eq!(message.model, "fixture-model");
    assert_eq!(
        message.content,
        vec![
            ContentBlock::Text {
                text: "Hi 😀 世界".to_owned()
            },
            ContentBlock::Thinking {
                thinking: "plan it".to_owned(),
                signature: Some("sig-part1sig-part2".to_owned()),
                redacted: false
            },
        ]
    );
    assert_eq!(message.usage.input_tokens, 100);
    assert_eq!(message.usage.output_tokens, 50);
    assert_eq!(message.usage.cache_read_tokens, 30);
    assert_eq!(message.usage.cache_write_tokens, 10);
    assert_eq!(message.usage.reasoning_tokens, 0);
    let cost = message.usage.cost.as_ref().unwrap();
    assert_eq!(
        (
            cost.input_micros,
            cost.output_micros,
            cost.cache_read_micros,
            cost.cache_write_micros,
            cost.total_micros
        ),
        (200, 200, 15, 10, 425)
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
            AssistantMessageEvent::ToolCallStart { .. } => "tool_start",
            AssistantMessageEvent::ToolCallDelta { .. } => "tool_delta",
            AssistantMessageEvent::ToolCallEnd { .. } => "tool_end",
            AssistantMessageEvent::Done { .. } => "done",
            AssistantMessageEvent::Error { .. } => "error",
        })
        .collect();
    assert_eq!(
        shapes,
        vec![
            "start",
            "text_start",
            "text_delta",
            "text_delta",
            "text_end",
            "thinking_start",
            "thinking_delta",
            "thinking_delta",
            "thinking_end",
            "done",
        ]
    );
    match events.last().unwrap() {
        AssistantMessageEvent::Done { message, .. } => {
            assert_eq!(
                message.content[1],
                ContentBlock::Thinking {
                    thinking: "plan it".to_owned(),
                    signature: Some("sig-part1sig-part2".to_owned()),
                    redacted: false
                }
            );
        }
        other => panic!("unexpected: {other:?}"),
    }

    let captured = server.only_request();
    assert_eq!(captured.method, "POST");
    assert_eq!(captured.path, "/v1/messages");
    assert_eq!(captured.query, None);
    assert_eq!(captured.header("x-api-key"), Some(SECRET));
    assert_eq!(captured.header("authorization"), None);
    assert_eq!(captured.header("anthropic-version"), Some("2023-06-01"));
    assert!(captured
        .header("content-type")
        .unwrap()
        .starts_with("application/json"));
    assert_eq!(captured.header("accept"), Some("text/event-stream"));
    let body = captured.json();
    assert_eq!(body["model"], "fixture-model");
    assert_eq!(body["stream"], true);
    assert_eq!(body["max_tokens"], 20000); // fixture model maximum output
    assert_eq!(body["system"], "Be terse");
    assert_eq!(
        body["thinking"],
        json!({"type":"enabled","budget_tokens":16384})
    );
    assert!(
        body.get("temperature").is_none(),
        "temperature must be omitted when thinking is enabled"
    );
    assert_eq!(body.get("tools"), None);
    assert_eq!(
        body["messages"],
        json!([{"role":"user","content":[{"type":"text","text":"Hi"}]}])
    );
    assert_events_redacted(&events);
    assert!(!String::from_utf8_lossy(&captured.body).contains(SECRET));
}

#[tokio::test]
async fn anthropic_streams_fragmented_tool_use_blocks() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&message_start(
            "msg_tools",
            json!({"input_tokens":50,"output_tokens":1}),
        ));
        body.push_str(&block_start(
            0,
            json!({"type":"tool_use","id":"toolu_1","name":"get_weather","input":{}}),
        ));
        body.push_str(&block_delta(
            0,
            json!({"type":"input_json_delta","partial_json":"{\"city\":\"北"}),
        ));
        body.push_str(&block_delta(
            0,
            json!({"type":"input_json_delta","partial_json":"京\"}"}),
        ));
        body.push_str(&block_stop(0));
        body.push_str(&block_start(
            1,
            json!({"type":"tool_use","id":"toolu_2","name":"lookup","input":{}}),
        ));
        body.push_str(&block_delta(
            1,
            json!({"type":"input_json_delta","partial_json":"{\"preset\":"}),
        ));
        body.push_str(&block_delta(
            1,
            json!({"type":"input_json_delta","partial_json":"1,\"extra\":true}"}),
        ));
        body.push_str(&block_stop(1));
        body.push_str(&message_delta("tool_use", json!({"output_tokens":60})));
        body.push_str(&message_stop());
        sse_text(body)
    })
    .await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &server.base,
        "fixture-tools",
        None,
    );
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Weather?")]))).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, DoneReason::ToolUse);
    assert_eq!(message.stop_reason, StopReason::ToolUse);
    assert_eq!(message.response_id.as_deref(), Some("msg_tools"));
    assert_eq!(message.usage.input_tokens, 50);
    assert_eq!(message.usage.output_tokens, 60);
    assert_eq!(
        message.content,
        vec![
            ContentBlock::ToolCall {
                id: "toolu_1".to_owned(),
                name: "get_weather".to_owned(),
                arguments: json!({"city":"北京"})
            },
            ContentBlock::ToolCall {
                id: "toolu_2".to_owned(),
                name: "lookup".to_owned(),
                arguments: json!({"preset":1,"extra":true})
            },
        ]
    );
    let mut deltas = Vec::new();
    let mut ends = Vec::new();
    for event in &events {
        match event {
            AssistantMessageEvent::ToolCallDelta {
                content_index,
                delta,
                partial,
            } => {
                deltas.push((*content_index, delta.clone()));
                if *content_index == 0 && delta.ends_with("京\"}") {
                    assert_eq!(
                        partial.content[0],
                        ContentBlock::ToolCall {
                            id: "toolu_1".to_owned(),
                            name: "get_weather".to_owned(),
                            arguments: json!({"city":"北京"})
                        }
                    );
                }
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
    assert_eq!(deltas.len(), 4);
    assert_eq!(deltas[0], (0, "{\"city\":\"北".to_owned()));
    assert_eq!(deltas[1], (0, "京\"}".to_owned()));
    assert_eq!(deltas[2], (1, "{\"preset\":".to_owned()));
    assert_eq!(deltas[3], (1, "1,\"extra\":true}".to_owned()));
    assert_eq!(ends.len(), 2);
    assert_eq!(ends[0].0, 0);
    assert_eq!(ends[0].1.arguments, json!({"city":"北京"}));
    assert_eq!(ends[1].0, 1);
    assert_eq!(ends[1].1.arguments, json!({"preset":1,"extra":true}));
    let captured = server.only_request();
    assert_eq!(captured.header("x-api-key"), Some(SECRET));
    assert_eq!(captured.json()["max_tokens"], 4096);
    assert_events_redacted(&events);
}

#[tokio::test]
async fn anthropic_request_serializes_images_tool_replay_and_redacted_thinking() {
    let server = spawn_server(|_| sse_text(simple_anthropic_ok())).await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &server.base,
        "claude-format",
        None,
    );
    let provider = fixture_provider(model);

    let mut first_user = UserMessage::text("Look");
    first_user.content.push(ContentBlock::Image {
        data: "aGVsbG8=".to_owned(),
        mime_type: "image/png".to_owned(),
    });

    let mut assistant = AssistantMessage::empty("anthropic-messages", "local", "claude-format");
    assistant.content = vec![
        ContentBlock::Thinking {
            thinking: "plan".to_owned(),
            signature: Some("sig-abc".to_owned()),
            redacted: false,
        },
        ContentBlock::Text {
            text: "Answer part".to_owned(),
        },
        ContentBlock::ToolCall {
            id: "toolu_1".to_owned(),
            name: "lookup".to_owned(),
            arguments: json!({"q":"x"}),
        },
    ];
    let mut result_blocks = ToolResultMessage::text("toolu_1", "lookup", "result body", false);
    result_blocks.content.push(ContentBlock::Image {
        data: "d29ybGQ=".to_owned(),
        mime_type: "image/jpeg".to_owned(),
    });
    let second_result = ToolResultMessage::text("toolu_2", "lookup", "failed body", true);

    let mut redacted_assistant =
        AssistantMessage::empty("anthropic-messages", "local", "claude-format");
    redacted_assistant.content = vec![
        ContentBlock::Thinking {
            thinking: String::new(),
            signature: None,
            redacted: true,
        },
        ContentBlock::Text {
            text: "After redaction".to_owned(),
        },
    ];
    redacted_assistant.provider_meta =
        Some(json!({"anthropicRedactedThinking":[{"blockIndex":0,"data":"opaque-redacted=="}]}));

    let request = CompletionRequest::new(vec![
        Message::User(first_user),
        Message::Assistant(assistant),
        Message::ToolResult(result_blocks),
        Message::ToolResult(second_result),
        Message::Assistant(redacted_assistant),
        user_msg("Next"),
    ])
    .with_system("System prompt")
    .with_tools(vec![tool_def("lookup")])
    .with_max_tokens(2048)
    .with_temperature(0.3);
    let events = collect(provider.stream(request)).await;
    let (_, message) = terminal_done(&events);
    assert_eq!(text_of(message), "ok");
    assert_eq!(message.usage.input_tokens, 5);
    assert_eq!(message.usage.output_tokens, 7);

    let captured = server.only_request();
    let body = captured.json();
    assert_eq!(body["model"], "claude-format");
    assert_eq!(body["max_tokens"], 2048);
    assert_eq!(body["temperature"], 0.3);
    assert_eq!(body["system"], "System prompt");
    assert!(body.get("thinking").is_none());
    assert_eq!(
        body["tools"],
        json!([{
            "name": "lookup",
            "description": "Look up a record",
            "input_schema": {"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}
        }])
    );
    let messages = body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 5, "wire messages: {messages:#?}");
    assert_eq!(
        messages[0],
        json!({"role":"user","content":[
            {"type":"text","text":"Look"},
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":"aGVsbG8="}}
        ]})
    );
    assert_eq!(
        messages[1],
        json!({"role":"assistant","content":[
            {"type":"thinking","thinking":"plan","signature":"sig-abc"},
            {"type":"text","text":"Answer part"},
            {"type":"tool_use","id":"toolu_1","name":"lookup","input":{"q":"x"}}
        ]})
    );
    assert_eq!(
        messages[2],
        json!({"role":"user","content":[
            {"type":"tool_result","tool_use_id":"toolu_1","content":[
                {"type":"text","text":"result body"},
                {"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":"d29ybGQ="}}
            ]},
            {"type":"tool_result","tool_use_id":"toolu_2","content":[{"type":"text","text":"failed body"}],"is_error":true}
        ]})
    );
    assert_eq!(
        messages[3],
        json!({"role":"assistant","content":[
            {"type":"redacted_thinking","data":"opaque-redacted=="},
            {"type":"text","text":"After redaction"}
        ]})
    );
    assert_eq!(
        messages[4],
        json!({"role":"user","content":[{"type":"text","text":"Next"}]})
    );
    assert!(!serde_json::to_string(&body).unwrap().contains(SECRET));
}

#[tokio::test]
async fn anthropic_thinking_budget_override_and_validation() {
    let server = spawn_server(|_| sse_text(simple_anthropic_ok())).await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &server.base,
        "fixture-thinking",
        Some(ThinkingLevel::all()),
    );
    let provider = fixture_provider(model);
    let request = CompletionRequest::new(vec![user_msg("Hi")])
        .with_max_tokens(12_000)
        .with_temperature(0.4)
        .with_thinking_budget(ThinkingLevel::Medium, 5000);
    let events = collect(provider.stream(request)).await;
    let (_, message) = terminal_done(&events);
    assert_eq!(text_of(message), "ok");
    let body = server.only_request().json();
    assert_eq!(body["max_tokens"], 12_000);
    assert_eq!(
        body["thinking"],
        json!({"type":"enabled","budget_tokens":5000})
    );
    assert!(body.get("temperature").is_none());

    let too_small = CompletionRequest::new(vec![user_msg("Hi")])
        .with_max_tokens(12_000)
        .with_thinking_budget(ThinkingLevel::Medium, 512);
    let events = collect(provider.stream(too_small)).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    assert!(
        error
            .error_message
            .as_deref()
            .unwrap()
            .contains("at least 1024"),
        "{:?}",
        error.error_message
    );

    let budget_exceeds_output = CompletionRequest::new(vec![user_msg("Hi")])
        .with_max_tokens(2_000)
        .with_thinking(ThinkingLevel::High);
    let events = collect(provider.stream(budget_exceeds_output)).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    let text = error.error_message.as_deref().unwrap();
    assert!(text.contains("max_tokens (2000)"), "{text}");
    assert!(text.contains("16384"), "{text}");
    assert_eq!(
        server.requests().len(),
        1,
        "invalid requests must not reach the network"
    );

    let no_reasoning = make_model(
        ApiKind::AnthropicMessages,
        &server.base,
        "fixture-no-thinking",
        None,
    );
    let provider = fixture_provider(no_reasoning);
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
            .contains("does not support thinking"),
        "{:?}",
        error.error_message
    );
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn anthropic_http_error_redacts_echoed_secret() {
    let server = spawn_server(|_| {
        json_response(429, json!({"type":"error","error":{"type":"rate_limit_error","message":format!("slow down; saw key {SECRET}")},"request_id":"req_1"}).to_string())
    })
    .await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &server.base,
        "fixture-error",
        None,
    );
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("HTTP 429"), "{message}");
    assert!(message.contains("rate_limit_error"), "{message}");
    assert!(message.contains("slow down"), "{message}");
    assert!(message.contains(REDACTED_TOKEN), "{message}");
    assert!(!message.contains(SECRET), "{message}");
    assert!(error.content.is_empty());
    assert_events_redacted(&events);
    assert_eq!(server.requests().len(), 1);
}

const REDACTED_TOKEN: &str = "[REDACTED]";

#[tokio::test]
async fn anthropic_sse_error_event_redacts_and_keeps_partial_text() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&message_start("msg_err", json!({"input_tokens":20,"output_tokens":1})));
        body.push_str(&block_start(0, json!({"type":"text","text":""})));
        body.push_str(&block_delta(0, json!({"type":"text_delta","text":"partial"})));
        body.push_str(&sse_event("error", &json!({"type":"error","error":{"type":"overloaded_error","message":format!("upstream busy {SECRET}")}})));
        sse_text(body)
    })
    .await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &server.base,
        "fixture-sse-error",
        None,
    );
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("overloaded_error"), "{message}");
    assert!(message.contains("upstream busy"), "{message}");
    assert!(message.contains(REDACTED_TOKEN), "{message}");
    assert!(!message.contains(SECRET), "{message}");
    assert_eq!(
        error.content,
        vec![ContentBlock::Text {
            text: "partial".to_owned()
        }]
    );
    assert_eq!(error.response_id.as_deref(), Some("msg_err"));
    assert_eq!(error.usage.input_tokens, 20);
    assert_eq!(events.len(), 4);
    assert_events_redacted(&events);
}

#[tokio::test]
async fn anthropic_eof_before_message_stop_is_error_with_partial() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&message_start(
            "msg_cut",
            json!({"input_tokens":20,"output_tokens":1}),
        ));
        body.push_str(&block_start(0, json!({"type":"text","text":""})));
        body.push_str(&block_delta(0, json!({"type":"text_delta","text":"cut"})));
        body.push_str(&block_stop(0));
        body.push_str(&message_delta("end_turn", json!({"output_tokens":2})));
        sse_text(body)
    })
    .await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &server.base,
        "fixture-cut",
        None,
    );
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    assert_eq!(error.stop_reason, StopReason::Error);
    assert_eq!(text_of(error), "cut");
    assert_eq!(error.response_id.as_deref(), Some("msg_cut"));
    assert!(
        error
            .error_message
            .as_deref()
            .unwrap()
            .contains("before message_stop"),
        "{:?}",
        error.error_message
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AssistantMessageEvent::Done { .. }))
            .count(),
        0
    );
    assert_eq!(events.len(), 5); // Start, TextStart, TextDelta, TextEnd, Error
}

#[tokio::test]
async fn anthropic_message_stop_without_stop_reason_is_error() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&message_start(
            "msg_nostop",
            json!({"input_tokens":10,"output_tokens":1}),
        ));
        body.push_str(&block_start(0, json!({"type":"text","text":""})));
        body.push_str(&block_delta(
            0,
            json!({"type":"text_delta","text":"no stop reason"}),
        ));
        body.push_str(&block_stop(0));
        body.push_str(&message_stop());
        sse_text(body)
    })
    .await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &server.base,
        "fixture-no-stop",
        None,
    );
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    assert_eq!(text_of(error), "no stop reason");
    assert!(
        error
            .error_message
            .as_deref()
            .unwrap()
            .contains("without a stop_reason"),
        "{:?}",
        error.error_message
    );
    assert_eq!(events.len(), 5);
}

#[tokio::test]
async fn anthropic_stop_reason_mappings_length_and_refusal() {
    let length_server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&message_start(
            "msg_len",
            json!({"input_tokens":10,"output_tokens":1}),
        ));
        body.push_str(&block_start(0, json!({"type":"text","text":""})));
        body.push_str(&block_delta(
            0,
            json!({"type":"text_delta","text":"truncated"}),
        ));
        body.push_str(&block_stop(0));
        body.push_str(&message_delta("max_tokens", json!({"output_tokens":9})));
        body.push_str(&message_stop());
        sse_text(body)
    })
    .await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &length_server.base,
        "fixture-length",
        None,
    );
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, DoneReason::Length);
    assert_eq!(message.stop_reason, StopReason::Length);
    assert_eq!(text_of(message), "truncated");
    assert_eq!(message.usage.output_tokens, 9);

    let refusal_server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&message_start("msg_refusal", json!({"input_tokens":12,"output_tokens":0})));
        body.push_str(&block_start(0, json!({"type":"text","text":""})));
        body.push_str(&block_delta(0, json!({"type":"text_delta","text":"I cannot"})));
        body.push_str(&block_stop(0));
        body.push_str(&sse_event("message_delta", &json!({"type":"message_delta","delta":{"stop_reason":"refusal","stop_details":{"explanation":format!("policy says no {SECRET}")}},"usage":{"output_tokens":3}})));
        body.push_str(&message_stop());
        sse_text(body)
    })
    .await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &refusal_server.base,
        "fixture-refusal",
        None,
    );
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("policy says no"), "{message}");
    assert!(message.contains(REDACTED_TOKEN), "{message}");
    assert!(!message.contains(SECRET), "{message}");
    assert_eq!(text_of(error), "I cannot");
    assert_eq!(error.usage.input_tokens, 12);
    assert_eq!(error.usage.output_tokens, 3);
    assert_events_redacted(&events);
}

#[tokio::test]
async fn anthropic_invalid_tool_arguments_fail_at_block_stop() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&message_start(
            "msg_badargs",
            json!({"input_tokens":10,"output_tokens":1}),
        ));
        body.push_str(&block_start(
            0,
            json!({"type":"tool_use","id":"toolu_bad","name":"lookup","input":{}}),
        ));
        body.push_str(&block_delta(
            0,
            json!({"type":"input_json_delta","partial_json":"{\"q\":"}),
        ));
        body.push_str(&block_stop(0));
        body.push_str(&message_delta("tool_use", json!({"output_tokens":4})));
        body.push_str(&message_stop());
        sse_text(body)
    })
    .await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &server.base,
        "fixture-badargs",
        None,
    );
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, error) = terminal_error(&events);
    assert_eq!(reason, ErrorReason::Error);
    assert_eq!(error.stop_reason, StopReason::Error);
    let message = error.error_message.as_deref().unwrap();
    assert!(message.contains("invalid JSON arguments"), "{message}");
    assert!(message.contains("lookup"), "{message}");
    assert_eq!(
        error.content,
        vec![ContentBlock::ToolCall {
            id: "toolu_bad".to_owned(),
            name: "lookup".to_owned(),
            arguments: json!({})
        }]
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AssistantMessageEvent::ToolCallEnd { .. }))
            .count(),
        0
    );
}

#[tokio::test]
async fn anthropic_redacted_thinking_is_opaque_and_preserved_in_provider_meta() {
    let server = spawn_server(|_| {
        let mut body = String::new();
        body.push_str(&message_start(
            "msg_redacted",
            json!({"input_tokens":10,"output_tokens":1}),
        ));
        body.push_str(&block_start(
            0,
            json!({"type":"redacted_thinking","data":"opaque-payload=="}),
        ));
        body.push_str(&block_stop(0));
        body.push_str(&block_start(1, json!({"type":"text","text":""})));
        body.push_str(&block_delta(
            1,
            json!({"type":"text_delta","text":"visible"}),
        ));
        body.push_str(&block_stop(1));
        body.push_str(&message_delta("end_turn", json!({"output_tokens":5})));
        body.push_str(&message_stop());
        sse_text(body)
    })
    .await;
    let model = make_model(
        ApiKind::AnthropicMessages,
        &server.base,
        "fixture-redacted",
        None,
    );
    let provider = fixture_provider(model);
    let events = collect(provider.stream(CompletionRequest::new(vec![user_msg("Hi")]))).await;
    let (reason, message) = terminal_done(&events);
    assert_eq!(*reason, DoneReason::Stop);
    assert_eq!(
        message.content,
        vec![
            ContentBlock::Thinking {
                thinking: String::new(),
                signature: None,
                redacted: true
            },
            ContentBlock::Text {
                text: "visible".to_owned()
            },
        ]
    );
    assert_eq!(
        message.provider_meta,
        Some(json!({"anthropicRedactedThinking":[{"blockIndex":0,"data":"opaque-payload=="}]}))
    );
    assert!(!serde_json::to_string(&events).unwrap().contains(SECRET));
    let shapes: Vec<&str> = events
        .iter()
        .map(|event| match event {
            AssistantMessageEvent::Start { .. } => "start",
            AssistantMessageEvent::TextStart { .. } => "text_start",
            AssistantMessageEvent::TextDelta { .. } => "text_delta",
            AssistantMessageEvent::TextEnd { .. } => "text_end",
            AssistantMessageEvent::ThinkingStart { .. } => "thinking_start",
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
            "thinking_end",
            "text_start",
            "text_delta",
            "text_end",
            "done"
        ]
    );
}
