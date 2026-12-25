//! Shared streaming accumulator for provider adapters.
//!
//! Every adapter feeds normalized deltas through [EventAccumulator], which
//! maintains the partial assistant message, emits assistant-message events, and
//! guarantees a single terminal Done or Error event.

use crate::catalog::Pricing;
use crate::events::{AssistantMessageEvent, DoneReason, ErrorReason};
use crate::types::{AssistantMessage, ContentBlock, StopReason, ToolCall, Usage};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};

/// Shared read handle over the message being accumulated by a provider stream.
///
/// The handle can be cloned before the stream is polled and read after the
/// stream is cancelled or dropped; it always reflects the latest delta the
/// adapter accepted.
#[derive(Clone)]
pub struct PartialMessageHandle {
    inner: Arc<Mutex<AssistantMessage>>,
}

impl PartialMessageHandle {
    fn new(message: AssistantMessage) -> Self {
        Self {
            inner: Arc::new(Mutex::new(message)),
        }
    }

    fn store(&self, message: &AssistantMessage) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = message.clone();
    }

    /// Clone the latest partial assistant message.
    pub fn snapshot(&self) -> AssistantMessage {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl fmt::Debug for PartialMessageHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartialMessageHandle")
            .field("snapshot", &self.snapshot())
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpenBlock {
    Text(usize),
    Thinking(usize),
}

pub(crate) struct EventAccumulator {
    message: AssistantMessage,
    handle: PartialMessageHandle,
    pending: Vec<AssistantMessageEvent>,
    open: Option<OpenBlock>,
    tool_args: HashMap<usize, String>,
    open_tools: Vec<usize>,
    pricing: Pricing,
    finished: bool,
}

impl EventAccumulator {
    pub(crate) fn new(api: &str, provider: &str, model: &str, pricing: Pricing) -> Self {
        let message = AssistantMessage::empty(api, provider, model);
        let handle = PartialMessageHandle::new(message.clone());
        Self {
            message,
            handle,
            pending: Vec::new(),
            open: None,
            tool_args: HashMap::new(),
            open_tools: Vec::new(),
            pricing,
            finished: false,
        }
    }

    pub(crate) fn handle(&self) -> PartialMessageHandle {
        self.handle.clone()
    }

    pub(crate) fn message(&self) -> &AssistantMessage {
        &self.message
    }

    pub(crate) fn take_pending(&mut self) -> Vec<AssistantMessageEvent> {
        std::mem::take(&mut self.pending)
    }

    fn sync(&self) -> AssistantMessage {
        self.handle.store(&self.message);
        self.message.clone()
    }

    /// Build the initial Start event and queue it.
    pub(crate) fn start(&mut self) -> Vec<AssistantMessageEvent> {
        let partial = self.sync();
        vec![AssistantMessageEvent::Start { partial }]
    }

    pub(crate) fn set_response_id(&mut self, response_id: &str) {
        if !response_id.is_empty() {
            self.message.response_id = Some(response_id.to_owned());
            self.sync();
        }
    }

    pub(crate) fn set_usage(&mut self, usage: Usage) {
        let mut usage = usage;
        usage.cost = None;
        self.message.usage = usage;
        self.sync();
    }

    pub(crate) fn apply_cost(&mut self) {
        let cost = self.pricing.cost_for(&self.message.usage);
        self.message.usage.cost = Some(cost);
        self.sync();
    }

    pub(crate) fn append_provider_meta_entry(&mut self, key: &str, entry: Value) {
        let mut map = match self.message.provider_meta.take() {
            Some(Value::Object(map)) => map,
            _ => serde_json::Map::new(),
        };
        match map.get_mut(key) {
            Some(Value::Array(entries)) => entries.push(entry),
            _ => {
                map.insert(key.to_owned(), Value::Array(vec![entry]));
            }
        }
        self.message.provider_meta = Some(Value::Object(map));
        self.sync();
    }

    fn close_open_blocks(&mut self) {
        match self.open.take() {
            Some(OpenBlock::Text(index)) => {
                let content = match self.message.content.get(index) {
                    Some(ContentBlock::Text { text }) => text.clone(),
                    _ => String::new(),
                };
                let partial = self.sync();
                self.pending.push(AssistantMessageEvent::TextEnd {
                    content_index: index,
                    content,
                    partial,
                });
            }
            Some(OpenBlock::Thinking(index)) => {
                let content = match self.message.content.get(index) {
                    Some(ContentBlock::Thinking { thinking, .. }) => thinking.clone(),
                    _ => String::new(),
                };
                let partial = self.sync();
                self.pending.push(AssistantMessageEvent::ThinkingEnd {
                    content_index: index,
                    content,
                    partial,
                });
            }
            None => {}
        }
    }

    /// Open a new text block and emit TextStart.
    pub(crate) fn start_text(&mut self) -> usize {
        self.close_open_blocks();
        let index = self.message.content.len();
        self.message.content.push(ContentBlock::Text {
            text: String::new(),
        });
        self.open = Some(OpenBlock::Text(index));
        let partial = self.sync();
        self.pending.push(AssistantMessageEvent::TextStart {
            content_index: index,
            partial,
        });
        index
    }

    /// Append a text delta, opening a text block when needed.
    pub(crate) fn text(&mut self, delta: &str) -> Option<usize> {
        if delta.is_empty() {
            return None;
        }
        let index = match self.open {
            Some(OpenBlock::Text(index)) => index,
            _ => self.start_text(),
        };
        self.push_text_delta(index, delta);
        Some(index)
    }

    pub(crate) fn push_text_delta(&mut self, index: usize, delta: &str) -> bool {
        let Some(ContentBlock::Text { text }) = self.message.content.get_mut(index) else {
            return false;
        };
        if delta.is_empty() {
            return true;
        }
        text.push_str(delta);
        let partial = self.sync();
        self.pending.push(AssistantMessageEvent::TextDelta {
            content_index: index,
            delta: delta.to_owned(),
            partial,
        });
        true
    }

    pub(crate) fn end_text(&mut self, index: usize) -> Result<(), String> {
        if self.open != Some(OpenBlock::Text(index)) {
            return Err(format!(
                "text block {index} ended while it was not the open block"
            ));
        }
        self.close_open_blocks();
        Ok(())
    }

    /// Open a new thinking block and emit ThinkingStart.
    pub(crate) fn start_thinking(&mut self) -> usize {
        self.close_open_blocks();
        let index = self.message.content.len();
        self.message.content.push(ContentBlock::Thinking {
            thinking: String::new(),
            signature: None,
            redacted: false,
        });
        self.open = Some(OpenBlock::Thinking(index));
        let partial = self.sync();
        self.pending.push(AssistantMessageEvent::ThinkingStart {
            content_index: index,
            partial,
        });
        index
    }

    /// Append a thinking delta, opening a thinking block when needed.
    pub(crate) fn thinking(&mut self, delta: &str) -> Option<usize> {
        if delta.is_empty() {
            return None;
        }
        let index = match self.open {
            Some(OpenBlock::Thinking(index)) => index,
            _ => self.start_thinking(),
        };
        self.push_thinking_delta(index, delta);
        Some(index)
    }

    pub(crate) fn push_thinking_delta(&mut self, index: usize, delta: &str) -> bool {
        let Some(ContentBlock::Thinking { thinking, .. }) = self.message.content.get_mut(index)
        else {
            return false;
        };
        if delta.is_empty() {
            return true;
        }
        thinking.push_str(delta);
        let partial = self.sync();
        self.pending.push(AssistantMessageEvent::ThinkingDelta {
            content_index: index,
            delta: delta.to_owned(),
            partial,
        });
        true
    }

    /// Append signature material to the thinking block at index.
    pub(crate) fn append_thinking_signature(&mut self, index: usize, fragment: &str) -> bool {
        let Some(ContentBlock::Thinking { signature, .. }) = self.message.content.get_mut(index)
        else {
            return false;
        };
        if fragment.is_empty() {
            return true;
        }
        signature.get_or_insert_with(String::new).push_str(fragment);
        self.sync();
        true
    }

    /// Set the thinking signature to its complete value (Google parts).
    pub(crate) fn set_thinking_signature(&mut self, index: usize, signature_value: &str) -> bool {
        let Some(ContentBlock::Thinking { signature, .. }) = self.message.content.get_mut(index)
        else {
            return false;
        };
        if signature_value.is_empty() {
            return true;
        }
        match signature {
            Some(existing) if existing == signature_value => {}
            Some(existing) if existing.is_empty() => *existing = signature_value.to_owned(),
            Some(_) => {}
            None => *signature = Some(signature_value.to_owned()),
        }
        self.sync();
        true
    }

    pub(crate) fn end_thinking(&mut self, index: usize) -> Result<(), String> {
        if self.open != Some(OpenBlock::Thinking(index)) {
            return Err(format!(
                "thinking block {index} ended while it was not the open block"
            ));
        }
        self.close_open_blocks();
        Ok(())
    }

    /// Append an Anthropic redacted thinking block: empty visible text,
    /// redacted=true, opaque payload preserved in provider_meta.
    pub(crate) fn redacted_thinking(&mut self, data: &str) -> usize {
        self.close_open_blocks();
        let index = self.message.content.len();
        self.message.content.push(ContentBlock::Thinking {
            thinking: String::new(),
            signature: None,
            redacted: true,
        });
        let partial = self.sync();
        self.pending.push(AssistantMessageEvent::ThinkingStart {
            content_index: index,
            partial,
        });
        self.append_provider_meta_entry(
            "anthropicRedactedThinking",
            json!({ "blockIndex": index, "data": data }),
        );
        let partial = self.sync();
        self.pending.push(AssistantMessageEvent::ThinkingEnd {
            content_index: index,
            content: String::new(),
            partial,
        });
        index
    }

    /// Open a tool call block and emit ToolCallStart.
    pub(crate) fn start_tool_call(&mut self, id: &str, name: &str) -> usize {
        self.close_open_blocks();
        let index = self.message.content.len();
        self.message.content.push(ContentBlock::ToolCall {
            id: id.to_owned(),
            name: name.to_owned(),
            arguments: json!({}),
        });
        self.tool_args.insert(index, String::new());
        self.open_tools.push(index);
        let partial = self.sync();
        self.pending.push(AssistantMessageEvent::ToolCallStart {
            content_index: index,
            partial,
        });
        index
    }

    pub(crate) fn set_tool_call_id(&mut self, index: usize, id: &str) {
        if id.is_empty() {
            return;
        }
        if let Some(ContentBlock::ToolCall { id: current, .. }) =
            self.message.content.get_mut(index)
        {
            if current.is_empty() {
                *current = id.to_owned();
                self.sync();
            }
        }
    }

    pub(crate) fn set_tool_call_name(&mut self, index: usize, name: &str) {
        if name.is_empty() {
            return;
        }
        if let Some(ContentBlock::ToolCall { name: current, .. }) =
            self.message.content.get_mut(index)
        {
            if current.is_empty() {
                *current = name.to_owned();
                self.sync();
            }
        }
    }

    pub(crate) fn tool_call_delta(&mut self, index: usize, fragment: &str) -> bool {
        let Some(ContentBlock::ToolCall { .. }) = self.message.content.get(index) else {
            return false;
        };
        if fragment.is_empty() {
            return true;
        }
        let raw = self.tool_args.entry(index).or_default();
        raw.push_str(fragment);
        if let Ok(parsed) = serde_json::from_str::<Value>(raw) {
            if let Some(ContentBlock::ToolCall { arguments, .. }) =
                self.message.content.get_mut(index)
            {
                *arguments = parsed;
            }
        }
        let partial = self.sync();
        self.pending.push(AssistantMessageEvent::ToolCallDelta {
            content_index: index,
            delta: fragment.to_owned(),
            partial,
        });
        true
    }

    /// Finalize a tool call block and emit ToolCallEnd.
    pub(crate) fn finish_tool_call(&mut self, index: usize) -> Result<(), String> {
        let (id, name) = match self.message.content.get(index) {
            Some(ContentBlock::ToolCall { id, name, .. }) => (id.clone(), name.clone()),
            _ => return Err(format!("tool call block {index} is missing")),
        };
        if name.is_empty() {
            return Err(format!(
                "tool call block {index} is missing a function name"
            ));
        }
        if id.is_empty() {
            return Err(format!("tool call '{name}' is missing a call id"));
        }
        let raw = self.tool_args.remove(&index).unwrap_or_default();
        let arguments = if raw.trim().is_empty() {
            json!({})
        } else {
            serde_json::from_str::<Value>(&raw)
                .map_err(|err| format!("tool call '{name}' has invalid JSON arguments: {err}"))?
        };
        if let Some(ContentBlock::ToolCall {
            arguments: current, ..
        }) = self.message.content.get_mut(index)
        {
            *current = arguments.clone();
        }
        self.open_tools.retain(|open| *open != index);
        let tool_call = ToolCall {
            id,
            name,
            arguments,
        };
        let partial = self.sync();
        self.pending.push(AssistantMessageEvent::ToolCallEnd {
            content_index: index,
            tool_call,
            partial,
        });
        Ok(())
    }

    fn finish_open_tools(&mut self) -> Result<(), String> {
        let open = self.open_tools.clone();
        for index in open {
            self.finish_tool_call(index)?;
        }
        Ok(())
    }

    /// Close blocks, finalize tool calls, apply cost, and emit terminal Done.
    pub(crate) fn finish(&mut self, stop: StopReason) -> Result<(), String> {
        let reason = match stop {
            StopReason::Stop => DoneReason::Stop,
            StopReason::Length => DoneReason::Length,
            StopReason::ToolUse => DoneReason::ToolUse,
            other => return Err(format!("cannot finish stream with stop reason {other:?}")),
        };
        self.close_open_blocks();
        self.finish_open_tools()?;
        self.message.stop_reason = stop;
        self.message.error_message = None;
        self.apply_cost();
        let message = self.sync();
        self.pending
            .push(AssistantMessageEvent::Done { reason, message });
        self.finished = true;
        Ok(())
    }

    /// Emit a terminal Error event, preserving accumulated content.
    pub(crate) fn fail(&mut self, reason: ErrorReason, message: impl Into<String>) {
        self.message.stop_reason = reason.into();
        self.message.error_message = Some(message.into());
        let error = self.sync();
        self.pending
            .push(AssistantMessageEvent::Error { reason, error });
        self.finished = true;
    }

    pub(crate) fn is_finished(&self) -> bool {
        self.finished
    }
}
