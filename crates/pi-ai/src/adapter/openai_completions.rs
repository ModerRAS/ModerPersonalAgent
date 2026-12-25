//! OpenAI Chat Completions streaming adapter.
//!
//! Supports SSE deltas for text, reasoning_content/reasoning, incremental
//! tool_calls, streamed usage, and the OpenAI-compatible finish reasons. See
//! crates/pi-ai/NOTICE.md for upstream behavior references and known limits.

use super::{
    content_block_error, ensure_tool_and_thinking_support, format_openai_error, json_body,
    model_max_tokens, system_prompt, temperature_value, trim_base, AuthScheme, PreparedRequest,
    ProtocolAction, SseProtocol,
};
use crate::accumulator::EventAccumulator;
use crate::catalog::{MaxTokensField, ModelSpec};
use crate::request::CompletionRequest;
use crate::sse::SseEvent;
use crate::types::{AssistantMessage, ContentBlock, Message, StopReason, ToolResultMessage, Usage};
use serde_json::{json, Map, Value};
use std::collections::HashMap;

const API: &str = "OpenAI chat completions";

fn kind_name(block: &ContentBlock) -> &'static str {
    match block {
        ContentBlock::Text { .. } => "text",
        ContentBlock::Thinking { .. } => "thinking",
        ContentBlock::Image { .. } => "image",
        ContentBlock::ToolCall { .. } => "tool call",
    }
}

pub(super) fn prepare(
    model: &ModelSpec,
    request: &CompletionRequest,
) -> Result<(PreparedRequest, OpenAiProtocol), String> {
    super::validate_base_url(model)?;
    let body = build_body(model, request)?;
    let prepared = PreparedRequest {
        url: format!("{}/chat/completions", trim_base(&model.base_url)),
        headers: Vec::new(),
        body: json_body(&body)?,
        auth: AuthScheme::OpenAiBearer,
    };
    Ok((
        prepared,
        OpenAiProtocol {
            pending_stop: None,
            tools: HashMap::new(),
        },
    ))
}

fn build_body(model: &ModelSpec, request: &CompletionRequest) -> Result<Value, String> {
    ensure_tool_and_thinking_support(model, request)?;
    let mut messages: Vec<Value> = Vec::new();
    if let Some(system) = system_prompt(request) {
        messages.push(json!({ "role": "system", "content": system }));
    }
    for message in &request.messages {
        match message {
            Message::User(user) => {
                messages.push(json!({
                    "role": "user",
                    "content": convert_user_content(&user.content)?,
                }));
            }
            Message::Assistant(assistant) => {
                messages.push(convert_assistant(assistant)?);
            }
            Message::ToolResult(result) => {
                messages.push(convert_tool_result(result)?);
            }
        }
    }

    let mut body = Map::new();
    body.insert("model".to_owned(), json!(model.id));
    body.insert("messages".to_owned(), Value::Array(messages));
    body.insert("stream".to_owned(), json!(true));
    if model.stream_usage {
        body.insert(
            "stream_options".to_owned(),
            json!({ "include_usage": true }),
        );
    }
    if !request.tools.is_empty() {
        let tools: Vec<Value> = request
            .tools
            .iter()
            .map(|tool| {
                json!({
                    "type": "function",
                    "function": {
                        "name": tool.name,
                        "description": tool.description,
                        "parameters": tool.parameters,
                    }
                })
            })
            .collect();
        body.insert("tools".to_owned(), Value::Array(tools));
    }
    let max_tokens = match request.max_tokens {
        Some(value) => value,
        None => model_max_tokens(model)?,
    };
    let field = model
        .max_tokens_field
        .unwrap_or(MaxTokensField::MaxCompletionTokens)
        .as_str();
    body.insert(field.to_owned(), json!(max_tokens));
    if let Some(temperature) = request.temperature {
        body.insert("temperature".to_owned(), temperature_value(temperature)?);
    }
    if let Some(thinking) = &request.thinking {
        body.insert(
            "reasoning_effort".to_owned(),
            json!(thinking.level.as_str()),
        );
    }
    Ok(Value::Object(body))
}

fn convert_user_content(content: &[ContentBlock]) -> Result<Value, String> {
    let has_image = content
        .iter()
        .any(|block| matches!(block, ContentBlock::Image { .. }));
    if !has_image {
        let mut text = String::new();
        for block in content {
            match block {
                ContentBlock::Text { text: part } => text.push_str(part),
                other => return Err(content_block_error(API, "a user message", kind_name(other))),
            }
        }
        return Ok(Value::String(text));
    }
    let mut parts = Vec::new();
    for block in content {
        match block {
            ContentBlock::Text { text } => {
                parts.push(json!({ "type": "text", "text": text }));
            }
            ContentBlock::Image { data, mime_type } => {
                parts.push(json!({
                    "type": "image_url",
                    "image_url": { "url": format!("data:{mime_type};base64,{data}") }
                }));
            }
            other => return Err(content_block_error(API, "a user message", kind_name(other))),
        }
    }
    Ok(Value::Array(parts))
}

fn convert_assistant(message: &AssistantMessage) -> Result<Value, String> {
    let mut text = String::new();
    let mut tool_calls = Vec::new();
    for block in &message.content {
        match block {
            ContentBlock::Text { text: part } => text.push_str(part),
            ContentBlock::Thinking { .. } => {
                // OpenAI Chat Completions does not accept reasoning replay;
                // the canonical Thinking block remains stored locally only.
            }
            ContentBlock::Image { .. } => {
                return Err(content_block_error(API, "an assistant message", "image"))
            }
            ContentBlock::ToolCall {
                id,
                name,
                arguments,
            } => {
                if id.is_empty() {
                    return Err(format!("{API}: tool call '{name}' is missing an id"));
                }
                let arguments = serde_json::to_string(arguments)
                    .map_err(|err| format!("{API}: failed to serialize tool arguments: {err}"))?;
                tool_calls.push(json!({
                    "id": id,
                    "type": "function",
                    "function": { "name": name, "arguments": arguments }
                }));
            }
        }
    }
    let mut object = Map::new();
    object.insert("role".to_owned(), json!("assistant"));
    if tool_calls.is_empty() {
        object.insert("content".to_owned(), Value::String(text));
    } else {
        object.insert(
            "content".to_owned(),
            if text.is_empty() {
                Value::Null
            } else {
                Value::String(text)
            },
        );
        object.insert("tool_calls".to_owned(), Value::Array(tool_calls));
    }
    Ok(Value::Object(object))
}

fn convert_tool_result(message: &ToolResultMessage) -> Result<Value, String> {
    if message.tool_call_id.is_empty() {
        return Err(format!("{API}: tool result is missing tool_call_id"));
    }
    let mut texts = Vec::new();
    for block in &message.content {
        match block {
            ContentBlock::Text { text } => texts.push(text.as_str()),
            other => {
                return Err(content_block_error(
                    API,
                    "a tool result (return images in a user message instead)",
                    kind_name(other),
                ))
            }
        }
    }
    Ok(json!({
        "role": "tool",
        "tool_call_id": message.tool_call_id,
        "content": texts.join("\n"),
    }))
}

/// Stateful parser for one OpenAI-compatible SSE response.
pub(super) struct OpenAiProtocol {
    pending_stop: Option<StopReason>,
    tools: HashMap<u64, usize>,
}

impl SseProtocol for OpenAiProtocol {
    fn on_event(&mut self, event: SseEvent, acc: &mut EventAccumulator) -> ProtocolAction {
        match self.handle_event(event, acc) {
            Ok(action) => action,
            Err(message) => ProtocolAction::Error(message),
        }
    }

    fn on_eof(&mut self, _acc: &mut EventAccumulator) -> ProtocolAction {
        match self.pending_stop {
            Some(stop) => ProtocolAction::Done(stop),
            None => ProtocolAction::Error(
                "OpenAI-compatible stream ended before completion (missing finish_reason)"
                    .to_owned(),
            ),
        }
    }
}

impl OpenAiProtocol {
    fn handle_event(
        &mut self,
        event: SseEvent,
        acc: &mut EventAccumulator,
    ) -> Result<ProtocolAction, String> {
        let data = event.data.trim();
        if data.is_empty() {
            return Ok(ProtocolAction::Continue);
        }
        if data == "[DONE]" {
            return Ok(match self.pending_stop {
                Some(stop) => ProtocolAction::Done(stop),
                None => ProtocolAction::Error(
                    "OpenAI-compatible stream sent [DONE] before finish_reason".to_owned(),
                ),
            });
        }
        let chunk: Value = serde_json::from_str(data)
            .map_err(|err| format!("OpenAI-compatible stream sent invalid JSON: {err}"))?;
        let object = chunk
            .as_object()
            .ok_or_else(|| "OpenAI-compatible stream chunk is not a JSON object".to_owned())?;
        if let Some(error) = object.get("error").filter(|value| !value.is_null()) {
            return Ok(ProtocolAction::Error(format_openai_error(error)));
        }
        if let Some(response_id) = object.get("id").and_then(Value::as_str) {
            acc.set_response_id(response_id);
        }
        if let Some(usage) = object.get("usage").filter(|value| value.is_object()) {
            acc.set_usage(normalize_openai_usage(usage));
            acc.apply_cost();
        }
        let Some(choices) = object.get("choices") else {
            return Ok(ProtocolAction::Continue);
        };
        if choices.is_null() {
            return Ok(ProtocolAction::Continue);
        }
        let choices = choices
            .as_array()
            .ok_or_else(|| "OpenAI-compatible stream 'choices' is not an array".to_owned())?;
        let Some(choice) = choices.first() else {
            return Ok(ProtocolAction::Continue);
        };
        let choice = choice
            .as_object()
            .ok_or_else(|| "OpenAI-compatible stream choice is not an object".to_owned())?;
        if let Some(finish) = choice
            .get("finish_reason")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|finish| !finish.is_empty())
        {
            self.pending_stop = Some(map_finish_reason(finish)?);
        }
        let Some(delta) = choice.get("delta").filter(|value| !value.is_null()) else {
            return Ok(ProtocolAction::Continue);
        };
        let delta = delta
            .as_object()
            .ok_or_else(|| "OpenAI-compatible stream delta is not an object".to_owned())?;

        let reasoning = delta
            .get("reasoning_content")
            .and_then(Value::as_str)
            .or_else(|| delta.get("reasoning").and_then(Value::as_str));
        if let Some(reasoning) = reasoning {
            let _ = acc.thinking(reasoning);
        }
        if let Some(content) = delta.get("content") {
            match content {
                Value::String(text) => {
                    let _ = acc.text(text);
                }
                Value::Array(parts) => {
                    for part in parts {
                        let part_type = part.get("type").and_then(Value::as_str);
                        if matches!(part_type, Some("text") | Some("output_text") | None) {
                            if let Some(text) = part.get("text").and_then(Value::as_str) {
                                let _ = acc.text(text);
                            }
                        } else {
                            tracing::debug!(
                                provider = "openai-completions",
                                part_type = part_type.unwrap_or("unknown"),
                                "ignoring unsupported delta content part"
                            );
                        }
                    }
                }
                Value::Null => {}
                _ => {
                    tracing::debug!(
                        provider = "openai-completions",
                        "ignoring non-text delta content"
                    );
                }
            }
        }
        if let Some(tool_calls) = delta.get("tool_calls").filter(|value| !value.is_null()) {
            let tool_calls = tool_calls.as_array().ok_or_else(|| {
                "OpenAI-compatible stream 'tool_calls' is not an array".to_owned()
            })?;
            for tool_call in tool_calls {
                handle_tool_call_delta(&mut self.tools, acc, tool_call)?;
            }
        }
        Ok(ProtocolAction::Continue)
    }
}

fn handle_tool_call_delta(
    tools: &mut HashMap<u64, usize>,
    acc: &mut EventAccumulator,
    raw: &Value,
) -> Result<(), String> {
    let object = raw
        .as_object()
        .ok_or_else(|| "OpenAI-compatible tool_calls entry is not an object".to_owned())?;
    let index = object.get("index").and_then(Value::as_u64).unwrap_or(0);
    let id = object.get("id").and_then(Value::as_str).unwrap_or("");
    let function = object.get("function");
    let name = function
        .and_then(|value| value.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let arguments = match function.and_then(|value| value.get("arguments")) {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(Value::Object(map)) => Some(Value::Object(map.clone()).to_string()),
        Some(_) => {
            return Err(
                "OpenAI-compatible tool_calls[].function.arguments must be a string or object"
                    .to_owned(),
            )
        }
    };
    let content_index = match tools.get(&index) {
        Some(content_index) => *content_index,
        None => {
            let content_index = acc.start_tool_call(id, name);
            tools.insert(index, content_index);
            content_index
        }
    };
    acc.set_tool_call_id(content_index, id);
    acc.set_tool_call_name(content_index, name);
    if let Some(fragment) = arguments {
        if !fragment.is_empty() && !acc.tool_call_delta(content_index, &fragment) {
            return Err(format!(
                "OpenAI-compatible tool call index {index} does not map to a tool block"
            ));
        }
    }
    Ok(())
}

fn map_finish_reason(reason: &str) -> Result<StopReason, String> {
    match reason {
        "stop" | "end" => Ok(StopReason::Stop),
        "length" => Ok(StopReason::Length),
        "function_call" | "tool_calls" => Ok(StopReason::ToolUse),
        "content_filter" => Err("Provider finish_reason: content_filter".to_owned()),
        "network_error" => Err("Provider finish_reason: network_error".to_owned()),
        other => Err(format!("Provider finish_reason: {other}")),
    }
}

pub(crate) fn normalize_openai_usage(raw: &Value) -> Usage {
    let prompt_tokens = raw
        .get("prompt_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let details = raw
        .get("prompt_tokens_details")
        .filter(|value| value.is_object());
    let cache_read = details
        .and_then(|value| value.get("cached_tokens"))
        .and_then(Value::as_u64)
        .or_else(|| raw.get("prompt_cache_hit_tokens").and_then(Value::as_u64))
        .or_else(|| raw.get("cached_tokens").and_then(Value::as_u64))
        .unwrap_or(0);
    let cache_write = details
        .and_then(|value| value.get("cache_write_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let reasoning = raw
        .get("completion_tokens_details")
        .and_then(|value| value.get("reasoning_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output_tokens = raw
        .get("completion_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let input_tokens = prompt_tokens
        .saturating_sub(cache_read)
        .saturating_sub(cache_write);
    Usage {
        input_tokens,
        output_tokens,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        reasoning_tokens: reasoning,
        cost: None,
    }
}
