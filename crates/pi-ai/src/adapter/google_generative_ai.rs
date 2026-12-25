//! Google Generative AI (Gemini) streaming adapter.
//!
//! Uses the REST endpoint:
//!   POST {baseUrl}/models/{model}:streamGenerateContent?alt=sse
//! with the API key in the x-goog-api-key header (never in the URL query).
//! Supports text, thought parts, whole functionCall parts, usageMetadata,
//! finishReason mapping, and preserves Google thought signatures as opaque
//! provider_meta for future replay. Automatic function-calling and thought
//! replay are not implemented.

use super::{
    content_block_error, ensure_tool_and_thinking_support, format_google_error, json_body,
    model_max_tokens, system_prompt, temperature_value, validate_base_url, AuthScheme,
    PreparedRequest, ProtocolAction, SseProtocol,
};
use crate::accumulator::EventAccumulator;
use crate::catalog::{ModelSpec, ThinkingLevel};
use crate::request::CompletionRequest;
use crate::sse::SseEvent;
use crate::types::{
    now_millis, AssistantMessage, ContentBlock, Message, StopReason, ToolResultMessage, Usage,
};
use serde_json::{json, Map, Value};

const API: &str = "Google Generative AI";
const SIGNATURES_META_KEY: &str = "googleThoughtSignatures";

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
        ThinkingLevel::Minimal => 512,
        ThinkingLevel::Low => 2048,
        ThinkingLevel::Medium => 8192,
        ThinkingLevel::High => 24576,
    }
}

pub(super) fn prepare(
    model: &ModelSpec,
    request: &CompletionRequest,
) -> Result<(PreparedRequest, GoogleProtocol), String> {
    validate_base_url(model)?;
    let body = build_body(model, request)?;
    let mut url = url::Url::parse(&model.base_url)
        .map_err(|err| format!("invalid baseUrl for Google Generative AI: {err}"))?;
    {
        let mut segments = url.path_segments_mut().map_err(|_| {
            "Google Generative AI baseUrl must be a hierarchical http(s) URL".to_owned()
        })?;
        segments.pop_if_empty();
        segments.push("models");
        segments.push(&format!("{}:streamGenerateContent", model.id));
    }
    url.query_pairs_mut().append_pair("alt", "sse");
    let prepared = PreparedRequest {
        url: url.to_string(),
        headers: Vec::new(),
        body: json_body(&body)?,
        auth: AuthScheme::Google,
    };
    Ok((
        prepared,
        GoogleProtocol {
            pending_stop: None,
            tool_counter: 0,
        },
    ))
}

fn build_body(model: &ModelSpec, request: &CompletionRequest) -> Result<Value, String> {
    ensure_tool_and_thinking_support(model, request)?;
    let mut contents: Vec<Value> = Vec::new();
    for message in &request.messages {
        match message {
            Message::User(user) => {
                let parts = convert_user_parts(&user.content)?;
                if !parts.is_empty() {
                    contents.push(json!({ "role": "user", "parts": parts }));
                }
            }
            Message::Assistant(assistant) => {
                let parts = convert_assistant_parts(assistant)?;
                if !parts.is_empty() {
                    contents.push(json!({ "role": "model", "parts": parts }));
                }
            }
            Message::ToolResult(result) => {
                let part = convert_tool_result(result)?;
                let mergeable = contents.last().is_some_and(|last| {
                    last.get("role").and_then(Value::as_str) == Some("user")
                        && last
                            .get("parts")
                            .and_then(Value::as_array)
                            .map(|parts| {
                                parts
                                    .iter()
                                    .all(|part| part.get("functionResponse").is_some())
                            })
                            .unwrap_or(false)
                });
                if mergeable {
                    if let Some(parts) = contents
                        .last_mut()
                        .and_then(|last| last.get_mut("parts"))
                        .and_then(Value::as_array_mut)
                    {
                        parts.push(part);
                    }
                } else {
                    contents.push(json!({ "role": "user", "parts": [part] }));
                }
            }
        }
    }

    let mut body = Map::new();
    body.insert("contents".to_owned(), Value::Array(contents));
    if let Some(system) = system_prompt(request) {
        body.insert(
            "systemInstruction".to_owned(),
            json!({ "parts": [{ "text": system }] }),
        );
    }
    if !request.tools.is_empty() {
        let declarations: Vec<Value> = request
            .tools
            .iter()
            .map(|tool| {
                json!({
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                })
            })
            .collect();
        body.insert(
            "tools".to_owned(),
            json!([{ "functionDeclarations": declarations }]),
        );
    }
    let mut generation = Map::new();
    let max_tokens = match request.max_tokens {
        Some(value) => value,
        None => model_max_tokens(model)?,
    };
    generation.insert("maxOutputTokens".to_owned(), json!(max_tokens));
    if let Some(temperature) = request.temperature {
        generation.insert("temperature".to_owned(), temperature_value(temperature)?);
    }
    if let Some(thinking) = &request.thinking {
        let budget = thinking
            .budget_tokens
            .unwrap_or_else(|| default_thinking_budget(thinking.level));
        generation.insert(
            "thinkingConfig".to_owned(),
            json!({ "includeThoughts": true, "thinkingBudget": budget }),
        );
    }
    body.insert("generationConfig".to_owned(), Value::Object(generation));
    Ok(Value::Object(body))
}

fn convert_user_parts(content: &[ContentBlock]) -> Result<Vec<Value>, String> {
    let mut parts = Vec::new();
    for block in content {
        match block {
            ContentBlock::Text { text } => {
                if !text.is_empty() {
                    parts.push(json!({ "text": text }));
                }
            }
            ContentBlock::Image { data, mime_type } => {
                parts.push(json!({
                    "inlineData": { "mimeType": mime_type, "data": data }
                }));
            }
            other => return Err(content_block_error(API, "a user message", kind_name(other))),
        }
    }
    Ok(parts)
}

fn convert_assistant_parts(message: &AssistantMessage) -> Result<Vec<Value>, String> {
    let mut parts = Vec::new();
    for block in &message.content {
        match block {
            ContentBlock::Text { text } => {
                if !text.trim().is_empty() {
                    parts.push(json!({ "text": text }));
                }
            }
            ContentBlock::Thinking { .. } => {
                // Google thought summaries are not replayed by this adapter.
            }
            ContentBlock::Image { .. } => {
                return Err(content_block_error(API, "an assistant message", "image"))
            }
            ContentBlock::ToolCall {
                id,
                name,
                arguments,
            } => {
                if name.is_empty() {
                    return Err(format!(
                        "{API}: tool call '{id}' is missing a function name"
                    ));
                }
                if !arguments.is_object() {
                    return Err(format!(
                        "{API}: functionCall '{name}' args must be a JSON object"
                    ));
                }
                parts.push(json!({
                    "functionCall": { "name": name, "args": arguments }
                }));
            }
        }
    }
    Ok(parts)
}

fn convert_tool_result(message: &ToolResultMessage) -> Result<Value, String> {
    if message.tool_name.is_empty() {
        return Err(format!("{API}: tool result is missing tool_name"));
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
    let value = texts.join("\n");
    let response = if message.is_error {
        json!({ "error": value })
    } else {
        json!({ "output": value })
    };
    Ok(json!({
        "functionResponse": { "name": message.tool_name, "response": response }
    }))
}

/// Stateful parser for one Gemini streamGenerateContent SSE response.
pub(super) struct GoogleProtocol {
    pending_stop: Option<StopReason>,
    tool_counter: u64,
}

impl SseProtocol for GoogleProtocol {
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
                "Google Generative AI stream ended without finishReason".to_owned(),
            ),
        }
    }
}

impl GoogleProtocol {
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
                    "Google Generative AI stream ended without finishReason".to_owned(),
                ),
            });
        }
        let chunk: Value = serde_json::from_str(data)
            .map_err(|err| format!("Google Generative AI stream sent invalid JSON: {err}"))?;
        let object = chunk
            .as_object()
            .ok_or_else(|| "Google Generative AI stream chunk is not a JSON object".to_owned())?;
        if let Some(error) = object.get("error").filter(|value| !value.is_null()) {
            return Ok(ProtocolAction::Error(format_google_error(error)));
        }
        if let Some(response_id) = object.get("responseId").and_then(Value::as_str) {
            acc.set_response_id(response_id);
        }
        if let Some(usage) = object
            .get("usageMetadata")
            .filter(|value| value.is_object())
        {
            acc.set_usage(normalize_google_usage(usage));
            acc.apply_cost();
        }
        if let Some(feedback) = object
            .get("promptFeedback")
            .filter(|value| value.is_object())
        {
            if let Some(reason) = feedback
                .get("blockReason")
                .and_then(Value::as_str)
                .filter(|reason| !reason.is_empty() && *reason != "BLOCK_REASON_UNSPECIFIED")
            {
                return Ok(ProtocolAction::Error(format!(
                    "Google Generative AI prompt blocked (blockReason: {reason})"
                )));
            }
        }
        let Some(candidates) = object.get("candidates").filter(|value| !value.is_null()) else {
            return Ok(ProtocolAction::Continue);
        };
        let candidates = candidates
            .as_array()
            .ok_or_else(|| "Google Generative AI 'candidates' is not an array".to_owned())?;
        let Some(candidate) = candidates.first() else {
            return Ok(ProtocolAction::Continue);
        };
        let candidate = candidate
            .as_object()
            .ok_or_else(|| "Google Generative AI candidate is not an object".to_owned())?;
        if let Some(parts) = candidate
            .get("content")
            .and_then(|content| content.get("parts"))
            .filter(|value| !value.is_null())
        {
            let parts = parts
                .as_array()
                .ok_or_else(|| "Google Generative AI content.parts is not an array".to_owned())?;
            for part in parts {
                self.handle_part(part, acc)?;
            }
        }
        if let Some(finish_reason) = candidate
            .get("finishReason")
            .and_then(Value::as_str)
            .filter(|reason| !reason.is_empty())
        {
            let mut mapped = map_finish_reason(finish_reason, candidate.get("finishMessage"))?;
            if mapped == StopReason::Stop
                && acc
                    .message()
                    .content
                    .iter()
                    .any(|block| matches!(block, ContentBlock::ToolCall { .. }))
            {
                mapped = StopReason::ToolUse;
            }
            self.pending_stop = Some(mapped);
        }
        Ok(ProtocolAction::Continue)
    }

    fn handle_part(&mut self, part: &Value, acc: &mut EventAccumulator) -> Result<(), String> {
        let part = part
            .as_object()
            .ok_or_else(|| "Google Generative AI part is not an object".to_owned())?;
        let mut signature = part
            .get("thoughtSignature")
            .and_then(Value::as_str)
            .filter(|signature| !signature.is_empty());
        let text_field = part.get("text").and_then(Value::as_str);
        if let Some(text) = text_field {
            let is_thought = part
                .get("thought")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if !text.is_empty() {
                if is_thought {
                    if let Some(index) = acc.thinking(text) {
                        if let Some(sig) = signature.take() {
                            acc.set_thinking_signature(index, sig);
                        }
                    }
                } else if let Some(index) = acc.text(text) {
                    if let Some(sig) = signature.take() {
                        record_signature(acc, index, sig);
                    }
                }
            }
        }
        if let Some(function_call) = part.get("functionCall").filter(|value| value.is_object()) {
            let name = function_call
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
                .ok_or_else(|| "Google Generative AI functionCall is missing name".to_owned())?;
            let args = function_call
                .get("args")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if !args.is_object() {
                return Err(format!(
                    "Google Generative AI functionCall '{name}' args must be a JSON object"
                ));
            }
            let id = match function_call
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
            {
                Some(id) => id.to_owned(),
                None => {
                    self.tool_counter += 1;
                    format!("call_{name}_{}_{}", now_millis(), self.tool_counter)
                }
            };
            let index = acc.start_tool_call(&id, name);
            let serialized = serde_json::to_string(&args)
                .map_err(|err| format!("failed to serialize Google functionCall args: {err}"))?;
            if !serialized.is_empty() {
                acc.tool_call_delta(index, &serialized);
            }
            acc.finish_tool_call(index)?;
            if let Some(sig) = signature.take() {
                record_signature(acc, index, sig);
            }
        }
        if text_field.is_none() && !part.contains_key("functionCall") {
            tracing::debug!(
                provider = "google-generative-ai",
                "ignoring unsupported Google Generative AI response part"
            );
        }
        Ok(())
    }
}

fn record_signature(acc: &mut EventAccumulator, block_index: usize, signature: &str) {
    acc.append_provider_meta_entry(
        SIGNATURES_META_KEY,
        json!({ "blockIndex": block_index, "signature": signature }),
    );
}

fn map_finish_reason(reason: &str, finish_message: Option<&Value>) -> Result<StopReason, String> {
    let detail = finish_message
        .and_then(Value::as_str)
        .filter(|message| !message.is_empty())
        .map(|message| format!(" ({message})"))
        .unwrap_or_default();
    match reason {
        "STOP" => Ok(StopReason::Stop),
        "MAX_TOKENS" => Ok(StopReason::Length),
        other => Err(format!(
            "Google Generative AI stopped with finishReason {other}{detail}"
        )),
    }
}

pub(crate) fn normalize_google_usage(raw: &Value) -> Usage {
    let prompt = raw
        .get("promptTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cached = raw
        .get("cachedContentTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let candidates = raw
        .get("candidatesTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let thoughts = raw
        .get("thoughtsTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    Usage {
        input_tokens: prompt.saturating_sub(cached),
        output_tokens: candidates.saturating_add(thoughts),
        cache_read_tokens: cached,
        cache_write_tokens: 0,
        reasoning_tokens: thoughts,
        cost: None,
    }
}
