//! Anthropic Messages streaming adapter.
//!
//! Implements the SSE event sequence (message_start, content_block_*,
//! message_delta, message_stop) with text, extended thinking + signature,
//! redacted-thinking preservation, incremental tool_use input_json_delta,
//! usage normalization, and Anthropic stop_reason mapping. Adaptive thinking,
//! beta headers, and OAuth beta headers are intentionally not implemented.

use super::{
    content_block_error, ensure_tool_and_thinking_support, format_anthropic_error, json_body,
    model_max_tokens, system_prompt, temperature_value, trim_base, validate_base_url, AuthScheme,
    PreparedRequest, ProtocolAction, SseProtocol,
};
use crate::accumulator::EventAccumulator;
use crate::catalog::{ModelSpec, ThinkingLevel};
use crate::request::CompletionRequest;
use crate::sse::SseEvent;
use crate::types::{AssistantMessage, ContentBlock, Message, StopReason, ToolResultMessage, Usage};
use serde_json::{json, Map, Value};
use std::collections::HashMap;

const API: &str = "Anthropic Messages";
const REDACTED_META_KEY: &str = "anthropicRedactedThinking";
const MIN_THINKING_BUDGET: u32 = 1024;

fn kind_name(block: &ContentBlock) -> &'static str {
    match block {
        ContentBlock::Text { .. } => "text",
        ContentBlock::Thinking { .. } => "thinking",
        ContentBlock::Image { .. } => "image",
        ContentBlock::ToolCall { .. } => "tool call",
    }
}

fn default_thinking_budget(level: ThinkingLevel) -> u32 {
    match level {
        ThinkingLevel::Minimal => 1024,
        ThinkingLevel::Low => 2048,
        ThinkingLevel::Medium => 8192,
        ThinkingLevel::High => 16384,
    }
}

pub(super) fn prepare(
    model: &ModelSpec,
    request: &CompletionRequest,
) -> Result<(PreparedRequest, AnthropicProtocol), String> {
    validate_base_url(model)?;
    let body = build_body(model, request)?;
    let prepared = PreparedRequest {
        url: format!("{}/v1/messages", trim_base(&model.base_url)),
        headers: vec![("anthropic-version", "2023-06-01")],
        body: json_body(&body)?,
        auth: AuthScheme::Anthropic,
    };
    Ok((
        prepared,
        AnthropicProtocol {
            blocks: HashMap::new(),
            pending_stop: None,
            usage: Usage::default(),
            message_stop_seen: false,
        },
    ))
}

fn build_body(model: &ModelSpec, request: &CompletionRequest) -> Result<Value, String> {
    ensure_tool_and_thinking_support(model, request)?;
    let mut wire_messages: Vec<Value> = Vec::new();
    for message in &request.messages {
        match message {
            Message::User(user) => {
                let blocks = convert_user_blocks(&user.content)?;
                push_user_blocks(&mut wire_messages, blocks);
            }
            Message::Assistant(assistant) => {
                let blocks = convert_assistant_blocks(assistant)?;
                if blocks.is_empty() {
                    continue;
                }
                wire_messages.push(json!({ "role": "assistant", "content": blocks }));
            }
            Message::ToolResult(result) => {
                let block = convert_tool_result(result)?;
                if let Some(last) = wire_messages.last_mut() {
                    let mergeable = last.get("role").and_then(Value::as_str) == Some("user")
                        && last
                            .get("content")
                            .and_then(Value::as_array)
                            .map(|blocks| {
                                blocks.iter().all(|block| {
                                    block.get("type").and_then(Value::as_str) == Some("tool_result")
                                })
                            })
                            .unwrap_or(false);
                    if mergeable {
                        if let Some(blocks) = last.get_mut("content").and_then(Value::as_array_mut)
                        {
                            blocks.push(block);
                            continue;
                        }
                    }
                }
                wire_messages.push(json!({ "role": "user", "content": [block] }));
            }
        }
    }
    if wire_messages.is_empty() {
        return Err(format!("{API}: request requires at least one message"));
    }

    let max_tokens = match request.max_tokens {
        Some(value) => value,
        None => model_max_tokens(model)?,
    };
    let thinking_budget = request.thinking.as_ref().map(|thinking| {
        thinking
            .budget_tokens
            .unwrap_or_else(|| default_thinking_budget(thinking.level))
    });
    if let Some(budget) = thinking_budget {
        if budget < MIN_THINKING_BUDGET {
            return Err(format!(
                "{API}: thinking budget_tokens must be at least {MIN_THINKING_BUDGET}"
            ));
        }
        if max_tokens <= budget {
            return Err(format!(
                "{API}: max_tokens ({max_tokens}) must be greater than thinking budget_tokens ({budget})"
            ));
        }
    }

    let mut body = Map::new();
    body.insert("model".to_owned(), json!(model.id));
    body.insert("max_tokens".to_owned(), json!(max_tokens));
    body.insert("stream".to_owned(), json!(true));
    if let Some(system) = system_prompt(request) {
        body.insert("system".to_owned(), json!(system));
    }
    body.insert("messages".to_owned(), Value::Array(wire_messages));
    if !request.tools.is_empty() {
        let tools: Vec<Value> = request
            .tools
            .iter()
            .map(|tool| {
                json!({
                    "name": tool.name,
                    "description": tool.description,
                    "input_schema": tool.parameters,
                })
            })
            .collect();
        body.insert("tools".to_owned(), Value::Array(tools));
    }
    if let Some(budget) = thinking_budget {
        body.insert(
            "thinking".to_owned(),
            json!({ "type": "enabled", "budget_tokens": budget }),
        );
        // Anthropic rejects non-default temperature while extended thinking is
        // enabled, so the temperature override is not forwarded in this mode.
    } else if let Some(temperature) = request.temperature {
        body.insert("temperature".to_owned(), temperature_value(temperature)?);
    }
    Ok(Value::Object(body))
}

fn push_user_blocks(wire_messages: &mut Vec<Value>, blocks: Vec<Value>) {
    if blocks.is_empty() {
        return;
    }
    if let Some(last) = wire_messages.last_mut() {
        if last.get("role").and_then(Value::as_str) == Some("user") {
            if let Some(content) = last.get_mut("content").and_then(Value::as_array_mut) {
                content.extend(blocks);
                return;
            }
        }
    }
    wire_messages.push(json!({ "role": "user", "content": blocks }));
}

fn convert_user_blocks(content: &[ContentBlock]) -> Result<Vec<Value>, String> {
    let mut blocks = Vec::new();
    for block in content {
        match block {
            ContentBlock::Text { text } => {
                blocks.push(json!({ "type": "text", "text": text }));
            }
            ContentBlock::Image { data, mime_type } => {
                blocks.push(json!({
                    "type": "image",
                    "source": { "type": "base64", "media_type": mime_type, "data": data }
                }));
            }
            other => return Err(content_block_error(API, "a user message", kind_name(other))),
        }
    }
    Ok(blocks)
}

fn redacted_thinking_data(message: &AssistantMessage, block_index: usize) -> Option<String> {
    let entries = message
        .provider_meta
        .as_ref()?
        .get(REDACTED_META_KEY)?
        .as_array()?;
    entries.iter().find_map(|entry| {
        let index = entry.get("blockIndex")?.as_u64()?;
        if index as usize != block_index {
            return None;
        }
        entry.get("data")?.as_str().map(str::to_owned)
    })
}

fn convert_assistant_blocks(message: &AssistantMessage) -> Result<Vec<Value>, String> {
    let mut blocks = Vec::new();
    for (block_index, block) in message.content.iter().enumerate() {
        match block {
            ContentBlock::Text { text } => {
                blocks.push(json!({ "type": "text", "text": text }));
            }
            ContentBlock::Image { .. } => {
                return Err(content_block_error(API, "an assistant message", "image"))
            }
            ContentBlock::Thinking {
                thinking,
                signature,
                redacted,
            } => {
                if *redacted {
                    let data = redacted_thinking_data(message, block_index).ok_or_else(|| {
                        format!(
                            "{API}: redacted thinking block {block_index} is missing its preserved data in providerMeta"
                        )
                    })?;
                    blocks.push(json!({ "type": "redacted_thinking", "data": data }));
                } else {
                    let mut object = Map::new();
                    object.insert("type".to_owned(), json!("thinking"));
                    object.insert("thinking".to_owned(), json!(thinking));
                    if let Some(signature) = signature {
                        if !signature.is_empty() {
                            object.insert("signature".to_owned(), json!(signature));
                        }
                    }
                    blocks.push(Value::Object(object));
                }
            }
            ContentBlock::ToolCall {
                id,
                name,
                arguments,
            } => {
                if id.is_empty() {
                    return Err(format!("{API}: tool call '{name}' is missing an id"));
                }
                if !arguments.is_object() {
                    return Err(format!(
                        "{API}: tool call '{name}' arguments must be a JSON object"
                    ));
                }
                blocks.push(json!({
                    "type": "tool_use",
                    "id": id,
                    "name": name,
                    "input": arguments,
                }));
            }
        }
    }
    Ok(blocks)
}

fn convert_tool_result(message: &ToolResultMessage) -> Result<Value, String> {
    if message.tool_call_id.is_empty() {
        return Err(format!("{API}: tool result is missing tool_use_id"));
    }
    let mut content = Vec::new();
    for block in &message.content {
        match block {
            ContentBlock::Text { text } => {
                content.push(json!({ "type": "text", "text": text }));
            }
            ContentBlock::Image { data, mime_type } => {
                content.push(json!({
                    "type": "image",
                    "source": { "type": "base64", "media_type": mime_type, "data": data }
                }));
            }
            other => return Err(content_block_error(API, "a tool result", kind_name(other))),
        }
    }
    let content = if content.is_empty() {
        Value::String(String::new())
    } else {
        Value::Array(content)
    };
    let mut object = Map::new();
    object.insert("type".to_owned(), json!("tool_result"));
    object.insert("tool_use_id".to_owned(), json!(message.tool_call_id));
    object.insert("content".to_owned(), content);
    if message.is_error {
        object.insert("is_error".to_owned(), json!(true));
    }
    Ok(Value::Object(object))
}

#[derive(Debug, Clone, Copy)]
enum BlockState {
    Text(usize),
    Thinking(usize),
    ToolUse(usize),
    Redacted,
    Unknown,
}

/// Stateful parser for one Anthropic Messages SSE response.
pub(super) struct AnthropicProtocol {
    blocks: HashMap<u64, BlockState>,
    pending_stop: Option<StopReason>,
    usage: Usage,
    message_stop_seen: bool,
}

impl SseProtocol for AnthropicProtocol {
    fn on_event(&mut self, event: SseEvent, acc: &mut EventAccumulator) -> ProtocolAction {
        match self.handle_event(event, acc) {
            Ok(action) => action,
            Err(message) => ProtocolAction::Error(message),
        }
    }

    fn on_eof(&mut self, _acc: &mut EventAccumulator) -> ProtocolAction {
        if !self.message_stop_seen {
            return ProtocolAction::Error("Anthropic stream ended before message_stop".to_owned());
        }
        match self.pending_stop {
            Some(stop) => ProtocolAction::Done(stop),
            None => {
                ProtocolAction::Error("Anthropic stream ended without a stop_reason".to_owned())
            }
        }
    }
}

impl AnthropicProtocol {
    fn handle_event(
        &mut self,
        event: SseEvent,
        acc: &mut EventAccumulator,
    ) -> Result<ProtocolAction, String> {
        let data = event.data.trim();
        if data.is_empty() {
            return Ok(ProtocolAction::Continue);
        }
        let payload: Value = serde_json::from_str(data)
            .map_err(|err| format!("Anthropic stream sent invalid JSON: {err}"))?;
        let object = payload
            .as_object()
            .ok_or_else(|| "Anthropic stream event is not a JSON object".to_owned())?;
        let kind = object
            .get("type")
            .and_then(Value::as_str)
            .or(event.event.as_deref())
            .ok_or_else(|| "Anthropic stream event is missing a type".to_owned())?;
        match kind {
            "ping" => Ok(ProtocolAction::Continue),
            "message_start" => {
                if let Some(message) = object.get("message").filter(|value| value.is_object()) {
                    if let Some(id) = message.get("id").and_then(Value::as_str) {
                        acc.set_response_id(id);
                    }
                    if let Some(usage) = message.get("usage").filter(|value| value.is_object()) {
                        apply_anthropic_usage(&mut self.usage, usage);
                        acc.set_usage(self.usage.clone());
                        acc.apply_cost();
                    }
                }
                Ok(ProtocolAction::Continue)
            }
            "content_block_start" => {
                let index = object
                    .get("index")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| "Anthropic content_block_start is missing index".to_owned())?;
                if self.blocks.contains_key(&index) {
                    return Err(format!(
                        "Anthropic content block index {index} started twice"
                    ));
                }
                let content_block = object
                    .get("content_block")
                    .filter(|value| value.is_object())
                    .ok_or_else(|| {
                        "Anthropic content_block_start is missing content_block".to_owned()
                    })?;
                let block_type = content_block
                    .get("type")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        "Anthropic content_block_start is missing content_block.type".to_owned()
                    })?;
                let state = match block_type {
                    "text" => {
                        let content_index = acc.start_text();
                        if let Some(text) = content_block.get("text").and_then(Value::as_str) {
                            if !acc.push_text_delta(content_index, text) {
                                return Err("Anthropic text block could not accept text".to_owned());
                            }
                        }
                        BlockState::Text(content_index)
                    }
                    "thinking" => {
                        let content_index = acc.start_thinking();
                        if let Some(thinking) =
                            content_block.get("thinking").and_then(Value::as_str)
                        {
                            if !acc.push_thinking_delta(content_index, thinking) {
                                return Err(
                                    "Anthropic thinking block could not accept thinking".to_owned()
                                );
                            }
                        }
                        if let Some(signature) =
                            content_block.get("signature").and_then(Value::as_str)
                        {
                            acc.append_thinking_signature(content_index, signature);
                        }
                        BlockState::Thinking(content_index)
                    }
                    "redacted_thinking" => {
                        let data = content_block
                            .get("data")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                "Anthropic redacted_thinking block is missing data".to_owned()
                            })?;
                        acc.redacted_thinking(data);
                        BlockState::Redacted
                    }
                    "tool_use" => {
                        let id = content_block
                            .get("id")
                            .and_then(Value::as_str)
                            .ok_or_else(|| "Anthropic tool_use block is missing id".to_owned())?;
                        let name = content_block
                            .get("name")
                            .and_then(Value::as_str)
                            .ok_or_else(|| "Anthropic tool_use block is missing name".to_owned())?;
                        let content_index = acc.start_tool_call(id, name);
                        if let Some(input) = content_block
                            .get("input")
                            .filter(|value| value.as_object().is_some_and(|map| !map.is_empty()))
                        {
                            let serialized = serde_json::to_string(input).map_err(|err| {
                                format!("Anthropic tool_use input could not be serialized: {err}")
                            })?;
                            acc.tool_call_delta(content_index, &serialized);
                        }
                        BlockState::ToolUse(content_index)
                    }
                    other => {
                        tracing::debug!(
                            provider = "anthropic-messages",
                            block_type = other,
                            "ignoring unsupported Anthropic content block type"
                        );
                        BlockState::Unknown
                    }
                };
                self.blocks.insert(index, state);
                Ok(ProtocolAction::Continue)
            }
            "content_block_delta" => {
                let index = object
                    .get("index")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| "Anthropic content_block_delta is missing index".to_owned())?;
                let delta = object
                    .get("delta")
                    .filter(|value| value.is_object())
                    .ok_or_else(|| "Anthropic content_block_delta is missing delta".to_owned())?;
                let delta_type = delta.get("type").and_then(Value::as_str).ok_or_else(|| {
                    "Anthropic content_block_delta is missing delta.type".to_owned()
                })?;
                let Some(state) = self.blocks.get(&index).copied() else {
                    return Err(format!(
                        "Anthropic delta received for unknown content block {index}"
                    ));
                };
                match (state, delta_type) {
                    (BlockState::Text(content_index), "text_delta") => {
                        let text = delta
                            .get("text")
                            .and_then(Value::as_str)
                            .ok_or_else(|| "Anthropic text_delta is missing text".to_owned())?;
                        if !acc.push_text_delta(content_index, text) {
                            return Err("Anthropic text block could not accept delta".to_owned());
                        }
                    }
                    (BlockState::Thinking(content_index), "thinking_delta") => {
                        let thinking =
                            delta
                                .get("thinking")
                                .and_then(Value::as_str)
                                .ok_or_else(|| {
                                    "Anthropic thinking_delta is missing thinking".to_owned()
                                })?;
                        if !acc.push_thinking_delta(content_index, thinking) {
                            return Err(
                                "Anthropic thinking block could not accept delta".to_owned()
                            );
                        }
                    }
                    (BlockState::Thinking(content_index), "signature_delta") => {
                        let signature =
                            delta
                                .get("signature")
                                .and_then(Value::as_str)
                                .ok_or_else(|| {
                                    "Anthropic signature_delta is missing signature".to_owned()
                                })?;
                        if !acc.append_thinking_signature(content_index, signature) {
                            return Err(
                                "Anthropic thinking block could not accept signature".to_owned()
                            );
                        }
                    }
                    (BlockState::ToolUse(content_index), "input_json_delta") => {
                        let partial = delta
                            .get("partial_json")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                "Anthropic input_json_delta is missing partial_json".to_owned()
                            })?;
                        if !acc.tool_call_delta(content_index, partial) {
                            return Err(
                                "Anthropic tool_use block could not accept delta".to_owned()
                            );
                        }
                    }
                    (_, "citations_delta") => {
                        tracing::debug!(
                            provider = "anthropic-messages",
                            "ignoring unsupported Anthropic citations_delta"
                        );
                    }
                    (_, other)
                        if matches!(
                            other,
                            "text_delta"
                                | "thinking_delta"
                                | "signature_delta"
                                | "input_json_delta"
                        ) =>
                    {
                        return Err(format!(
                            "Anthropic delta '{other}' does not match content block {index}"
                        ));
                    }
                    (_, other) => {
                        tracing::debug!(
                            provider = "anthropic-messages",
                            delta_type = other,
                            "ignoring unsupported Anthropic delta type"
                        );
                    }
                }
                Ok(ProtocolAction::Continue)
            }
            "content_block_stop" => {
                let index = object
                    .get("index")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| "Anthropic content_block_stop is missing index".to_owned())?;
                let state = self.blocks.remove(&index).ok_or_else(|| {
                    format!("Anthropic content_block_stop for unknown block {index}")
                })?;
                match state {
                    BlockState::Text(content_index) => acc.end_text(content_index)?,
                    BlockState::Thinking(content_index) => acc.end_thinking(content_index)?,
                    BlockState::ToolUse(content_index) => acc.finish_tool_call(content_index)?,
                    BlockState::Redacted | BlockState::Unknown => {}
                }
                Ok(ProtocolAction::Continue)
            }
            "message_delta" => {
                let mut mapped_stop = None;
                if let Some(delta) = object.get("delta").filter(|value| value.is_object()) {
                    if let Some(reason_value) =
                        delta.get("stop_reason").filter(|value| !value.is_null())
                    {
                        let reason = reason_value.as_str().ok_or_else(|| {
                            "Anthropic message_delta stop_reason is not a string".to_owned()
                        })?;
                        mapped_stop = Some(map_stop_reason(reason, delta.get("stop_details")));
                    }
                }
                // Final usage is applied even when the stop reason maps to a
                // terminal error (for example a refusal), so the preserved
                // assistant message carries accurate accounting.
                if let Some(usage) = object.get("usage").filter(|value| value.is_object()) {
                    apply_anthropic_usage(&mut self.usage, usage);
                    acc.set_usage(self.usage.clone());
                    acc.apply_cost();
                }
                match mapped_stop {
                    Some(Ok(stop)) => {
                        self.pending_stop = Some(stop);
                        Ok(ProtocolAction::Continue)
                    }
                    Some(Err(message)) => Ok(ProtocolAction::Error(message)),
                    None => Ok(ProtocolAction::Continue),
                }
            }
            "message_stop" => {
                self.message_stop_seen = true;
                match self.pending_stop {
                    Some(stop) => Ok(ProtocolAction::Done(stop)),
                    None => Ok(ProtocolAction::Error(
                        "Anthropic message_stop arrived without a stop_reason".to_owned(),
                    )),
                }
            }
            "error" => Ok(ProtocolAction::Error(format_anthropic_error(&payload))),
            other => {
                tracing::debug!(
                    provider = "anthropic-messages",
                    event = other,
                    "ignoring unknown Anthropic SSE event"
                );
                Ok(ProtocolAction::Continue)
            }
        }
    }
}

fn map_stop_reason(reason: &str, details: Option<&Value>) -> Result<StopReason, String> {
    match reason {
        "end_turn" | "stop_sequence" | "pause_turn" => Ok(StopReason::Stop),
        "max_tokens" => Ok(StopReason::Length),
        "tool_use" => Ok(StopReason::ToolUse),
        "refusal" => Err(details
            .and_then(|value| value.get("explanation"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| "The model refused to complete the request".to_owned())),
        "sensitive" => Err("Provider stopped with: sensitive".to_owned()),
        other => Err(format!("Provider stop_reason: {other}")),
    }
}

fn apply_anthropic_usage(usage: &mut Usage, raw: &Value) {
    if let Some(value) = raw.get("input_tokens").and_then(Value::as_u64) {
        usage.input_tokens = value;
    }
    if let Some(value) = raw.get("output_tokens").and_then(Value::as_u64) {
        usage.output_tokens = value;
    }
    if let Some(value) = raw.get("cache_read_input_tokens").and_then(Value::as_u64) {
        usage.cache_read_tokens = value;
    }
    if let Some(value) = raw
        .get("cache_creation_input_tokens")
        .and_then(Value::as_u64)
    {
        usage.cache_write_tokens = value;
    }
}
