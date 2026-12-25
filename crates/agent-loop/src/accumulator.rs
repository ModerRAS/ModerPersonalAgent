//! Incremental assembly of an assistant message from provider stream events.
//!
//! The loop is the accumulator: `delta` fields grow text, thinking and raw tool-call
//! argument buffers, while `partial` snapshots are consulted for block metadata
//! (tool-call id/name/parsed arguments, thinking signature/redacted) and message
//! metadata (usage, response id, opaque provider state). Terminal snapshots are
//! authoritative for the final message. Keeping assembly here means a fake or
//! provider stream may use minimal partial snapshots; a provider that exposes its
//! own partially parsed tool arguments still matches what the kernel preserves.

use std::collections::BTreeMap;

use personal_agent_pi_ai::{
    AssistantMessage, AssistantMessageEvent, ContentBlock, DoneReason, ErrorReason, StopReason,
    Usage,
};
use serde_json::Value;

use crate::ports::ModelIdentity;

/// A stream event that cannot be applied to a well-formed assistant message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StreamProtocolError {
    pub(crate) message: String,
}

impl StreamProtocolError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockKind {
    Text,
    Thinking,
    ToolCall,
}

impl BlockKind {
    fn label(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Thinking => "thinking",
            Self::ToolCall => "toolCall",
        }
    }

    fn matches(self, block: &ContentBlock) -> bool {
        matches!(
            (self, block),
            (Self::Text, ContentBlock::Text { .. })
                | (Self::Thinking, ContentBlock::Thinking { .. })
                | (Self::ToolCall, ContentBlock::ToolCall { .. })
        )
    }

    fn empty(self) -> ContentBlock {
        match self {
            Self::Text => ContentBlock::Text {
                text: String::new(),
            },
            Self::Thinking => ContentBlock::Thinking {
                thinking: String::new(),
                signature: None,
                redacted: false,
            },
            Self::ToolCall => ContentBlock::ToolCall {
                id: String::new(),
                name: String::new(),
                arguments: Value::Null,
            },
        }
    }
}

fn block_kind_label(block: &ContentBlock) -> &'static str {
    match block {
        ContentBlock::Text { .. } => "text",
        ContentBlock::Thinking { .. } => "thinking",
        ContentBlock::Image { .. } => "image",
        ContentBlock::ToolCall { .. } => "toolCall",
    }
}

fn raw_arguments(arguments: &Value) -> Option<String> {
    match arguments {
        Value::Null => None,
        Value::String(raw) => Some(raw.clone()),
        other => Some(other.to_string()),
    }
}

/// Partial assistant message plus per-index raw tool-argument text.
pub(crate) struct StreamAccumulator {
    message: AssistantMessage,
    /// Raw argument JSON fragments received through `ToolCallDelta`, per block index.
    tool_argument_text: BTreeMap<usize, String>,
}

impl StreamAccumulator {
    pub(crate) fn new(identity: ModelIdentity) -> Self {
        Self {
            message: AssistantMessage::empty(identity.api, identity.provider, identity.model),
            tool_argument_text: BTreeMap::new(),
        }
    }

    /// The accumulated message so far (used for lazy `MessageStart` and cancellation).
    pub(crate) fn snapshot(&self) -> AssistantMessage {
        self.message.clone()
    }

    /// Apply the provider's opening snapshot.
    ///
    /// The snapshot supplies message metadata and any blocks already present. It is
    /// normally empty; deltas received afterwards grow the blocks.
    pub(crate) fn start(&mut self, snapshot: &AssistantMessage) {
        self.message = snapshot.clone();
        self.tool_argument_text.clear();
        for (index, block) in snapshot.content.iter().enumerate() {
            if let ContentBlock::ToolCall { arguments, .. } = block {
                self.tool_argument_text
                    .insert(index, raw_arguments(arguments).unwrap_or_default());
            }
        }
    }

    /// Refresh message metadata from a provider snapshot without touching content.
    pub(crate) fn adopt_metadata(&mut self, snapshot: &AssistantMessage) {
        if !snapshot.api.is_empty() {
            self.message.api = snapshot.api.clone();
        }
        if !snapshot.provider.is_empty() {
            self.message.provider = snapshot.provider.clone();
        }
        if !snapshot.model.is_empty() {
            self.message.model = snapshot.model.clone();
        }
        if snapshot.response_id.is_some() {
            self.message.response_id = snapshot.response_id.clone();
        }
        if snapshot.provider_meta.is_some() {
            self.message.provider_meta = snapshot.provider_meta.clone();
        }
        if snapshot.usage != Usage::default() {
            self.message.usage = snapshot.usage.clone();
        }
    }

    fn block_mut(
        &mut self,
        index: usize,
        kind: BlockKind,
        event: &str,
    ) -> Result<&mut ContentBlock, StreamProtocolError> {
        let len = self.message.content.len();
        if index > len {
            return Err(StreamProtocolError::new(format!(
                "{event}: content index {index} skips ahead of the {len} block(s) assembled so far"
            )));
        }
        if index == len {
            self.message.content.push(kind.empty());
        }
        let block = &mut self.message.content[index];
        if !kind.matches(block) {
            return Err(StreamProtocolError::new(format!(
                "{event}: content index {index} points at a {} block, expected a {} block",
                block_kind_label(block),
                kind.label()
            )));
        }
        Ok(block)
    }

    fn merge_tool_metadata(block: &mut ContentBlock, snapshot_block: Option<&ContentBlock>) {
        let (
            ContentBlock::ToolCall {
                id,
                name,
                arguments,
            },
            Some(ContentBlock::ToolCall {
                id: snapshot_id,
                name: snapshot_name,
                arguments: snapshot_arguments,
            }),
        ) = (block, snapshot_block)
        else {
            return;
        };
        if !snapshot_id.is_empty() {
            *id = snapshot_id.clone();
        }
        if !snapshot_name.is_empty() {
            *name = snapshot_name.clone();
        }
        if !snapshot_arguments.is_null() {
            *arguments = snapshot_arguments.clone();
        }
    }

    /// Apply one non-terminal event. `Start` is handled idempotently (metadata only).
    pub(crate) fn apply(
        &mut self,
        event: &AssistantMessageEvent,
    ) -> Result<(), StreamProtocolError> {
        match event {
            AssistantMessageEvent::Start { partial } => {
                self.adopt_metadata(partial);
            }
            AssistantMessageEvent::TextStart {
                content_index,
                partial,
            } => {
                self.adopt_metadata(partial);
                let index = *content_index;
                let snapshot_block = partial.content.get(index);
                let block = self.block_mut(index, BlockKind::Text, "text_start")?;
                if let ContentBlock::Text { text } = block {
                    if text.is_empty() {
                        if let Some(ContentBlock::Text {
                            text: snapshot_text,
                        }) = snapshot_block
                        {
                            *text = snapshot_text.clone();
                        }
                    }
                }
            }
            AssistantMessageEvent::TextDelta {
                content_index,
                delta,
                partial,
            } => {
                self.adopt_metadata(partial);
                let index = *content_index;
                let snapshot_block = partial.content.get(index);
                let block = self.block_mut(index, BlockKind::Text, "text_delta")?;
                if let ContentBlock::Text { text } = block {
                    if delta.is_empty() {
                        // The provider only published a snapshot; mirror its text.
                        if let Some(ContentBlock::Text {
                            text: snapshot_text,
                        }) = snapshot_block
                        {
                            *text = snapshot_text.clone();
                        }
                    } else {
                        text.push_str(delta);
                    }
                }
            }
            AssistantMessageEvent::TextEnd {
                content_index,
                content,
                partial,
            } => {
                self.adopt_metadata(partial);
                let index = *content_index;
                let snapshot_block = partial.content.get(index);
                let block = self.block_mut(index, BlockKind::Text, "text_end")?;
                if let ContentBlock::Text { text } = block {
                    if !content.is_empty() {
                        *text = content.clone();
                    } else if text.is_empty() {
                        if let Some(ContentBlock::Text {
                            text: snapshot_text,
                        }) = snapshot_block
                        {
                            *text = snapshot_text.clone();
                        }
                    }
                }
            }
            AssistantMessageEvent::ThinkingStart {
                content_index,
                partial,
            } => {
                self.adopt_metadata(partial);
                let index = *content_index;
                let snapshot_block = partial.content.get(index);
                let block = self.block_mut(index, BlockKind::Thinking, "thinking_start")?;
                if let ContentBlock::Thinking {
                    thinking,
                    signature,
                    redacted,
                } = block
                {
                    if thinking.is_empty() {
                        if let Some(ContentBlock::Thinking {
                            thinking: snapshot_thinking,
                            signature: snapshot_signature,
                            redacted: snapshot_redacted,
                        }) = snapshot_block
                        {
                            *thinking = snapshot_thinking.clone();
                            if snapshot_signature.is_some() {
                                *signature = snapshot_signature.clone();
                            }
                            if *snapshot_redacted {
                                *redacted = true;
                            }
                        }
                    }
                }
            }
            AssistantMessageEvent::ThinkingDelta {
                content_index,
                delta,
                partial,
            } => {
                self.adopt_metadata(partial);
                let index = *content_index;
                let snapshot_block = partial.content.get(index);
                let block = self.block_mut(index, BlockKind::Thinking, "thinking_delta")?;
                if let ContentBlock::Thinking {
                    thinking,
                    signature,
                    redacted,
                } = block
                {
                    if delta.is_empty() {
                        if let Some(ContentBlock::Thinking {
                            thinking: snapshot_thinking,
                            ..
                        }) = snapshot_block
                        {
                            *thinking = snapshot_thinking.clone();
                        }
                    } else {
                        thinking.push_str(delta);
                    }
                    if let Some(ContentBlock::Thinking {
                        signature: snapshot_signature,
                        redacted: snapshot_redacted,
                        ..
                    }) = snapshot_block
                    {
                        if snapshot_signature.is_some() {
                            *signature = snapshot_signature.clone();
                        }
                        if *snapshot_redacted {
                            *redacted = true;
                        }
                    }
                }
            }
            AssistantMessageEvent::ThinkingEnd {
                content_index,
                content,
                partial,
            } => {
                self.adopt_metadata(partial);
                let index = *content_index;
                let snapshot_block = partial.content.get(index);
                let block = self.block_mut(index, BlockKind::Thinking, "thinking_end")?;
                if let ContentBlock::Thinking {
                    thinking,
                    signature,
                    redacted,
                } = block
                {
                    if !content.is_empty() {
                        *thinking = content.clone();
                    } else if thinking.is_empty() {
                        if let Some(ContentBlock::Thinking {
                            thinking: snapshot_thinking,
                            ..
                        }) = snapshot_block
                        {
                            *thinking = snapshot_thinking.clone();
                        }
                    }
                    if let Some(ContentBlock::Thinking {
                        signature: snapshot_signature,
                        redacted: snapshot_redacted,
                        ..
                    }) = snapshot_block
                    {
                        if snapshot_signature.is_some() {
                            *signature = snapshot_signature.clone();
                        }
                        if *snapshot_redacted {
                            *redacted = true;
                        }
                    }
                }
            }
            AssistantMessageEvent::ToolCallStart {
                content_index,
                partial,
            } => {
                self.adopt_metadata(partial);
                let index = *content_index;
                let snapshot_block = partial.content.get(index);
                let block = self.block_mut(index, BlockKind::ToolCall, "toolcall_start")?;
                Self::merge_tool_metadata(block, snapshot_block);
                self.tool_argument_text.entry(index).or_insert_with(|| {
                    snapshot_block
                        .and_then(|block| match block {
                            ContentBlock::ToolCall { arguments, .. } => raw_arguments(arguments),
                            _ => None,
                        })
                        .unwrap_or_default()
                });
            }
            AssistantMessageEvent::ToolCallDelta {
                content_index,
                delta,
                partial,
            } => {
                self.adopt_metadata(partial);
                let index = *content_index;
                let snapshot_block = partial.content.get(index);
                {
                    let block = self.block_mut(index, BlockKind::ToolCall, "toolcall_delta")?;
                    Self::merge_tool_metadata(block, snapshot_block);
                }
                let buffer = self.tool_argument_text.entry(index).or_default();
                if delta.is_empty() {
                    if let Some(ContentBlock::ToolCall {
                        arguments: Value::String(raw),
                        ..
                    }) = snapshot_block
                    {
                        *buffer = raw.clone();
                    }
                } else {
                    buffer.push_str(delta);
                }
            }
            AssistantMessageEvent::ToolCallEnd {
                content_index,
                tool_call,
                partial,
            } => {
                self.adopt_metadata(partial);
                let index = *content_index;
                let mut arguments = tool_call.arguments.clone();
                if arguments.is_null() {
                    // The provider did not parse the arguments: use our own salvage parse.
                    if let Some(raw) = self.tool_argument_text.get(&index) {
                        if !raw.trim().is_empty() {
                            if let Ok(parsed) = serde_json::from_str::<Value>(raw) {
                                arguments = parsed;
                            }
                        }
                    }
                }
                let block = self.block_mut(index, BlockKind::ToolCall, "toolcall_end")?;
                if let ContentBlock::ToolCall {
                    id,
                    name,
                    arguments: block_arguments,
                } = block
                {
                    *id = tool_call.id.clone();
                    *name = tool_call.name.clone();
                    *block_arguments = arguments;
                }
            }
            AssistantMessageEvent::Done { .. } | AssistantMessageEvent::Error { .. } => {
                // Terminal events are handled by `finish_done` / `finish_error`.
            }
        }
        Ok(())
    }

    /// Fill fields the terminal snapshot left empty from the accumulated state.
    fn merge_missing(&self, message: &mut AssistantMessage) {
        if message.content.is_empty() && !self.message.content.is_empty() {
            message.content = self.message.content.clone();
        }
        if message.api.is_empty() {
            message.api = self.message.api.clone();
        }
        if message.provider.is_empty() {
            message.provider = self.message.provider.clone();
        }
        if message.model.is_empty() {
            message.model = self.message.model.clone();
        }
        if message.response_id.is_none() {
            message.response_id = self.message.response_id.clone();
        }
        if message.provider_meta.is_none() {
            message.provider_meta = self.message.provider_meta.clone();
        }
        if message.usage == Usage::default() && self.message.usage != Usage::default() {
            message.usage = self.message.usage.clone();
        }
    }

    /// Finalize a normal completion. The provider's terminal snapshot is authoritative;
    /// only missing metadata or missing content falls back to the accumulated state.
    pub(crate) fn finish_done(
        &mut self,
        reason: DoneReason,
        mut message: AssistantMessage,
    ) -> AssistantMessage {
        self.merge_missing(&mut message);
        message.stop_reason = StopReason::from(reason);
        message.error_message = None;
        message
    }

    /// Finalize a provider-reported error or abort.
    pub(crate) fn finish_error(
        &mut self,
        reason: ErrorReason,
        mut error: AssistantMessage,
    ) -> AssistantMessage {
        self.merge_missing(&mut error);
        error.stop_reason = StopReason::from(reason);
        let missing_message = error
            .error_message
            .as_deref()
            .is_none_or(|text| text.trim().is_empty());
        if missing_message {
            error.error_message = Some(
                match reason {
                    ErrorReason::Aborted => "model stream was aborted without an error message",
                    ErrorReason::Error => "model stream failed without an error message",
                }
                .to_owned(),
            );
        }
        error
    }

    fn aborted_snapshot(&self) -> AssistantMessage {
        let mut aborted = self.message.clone();
        for (index, raw) in &self.tool_argument_text {
            if let Some(ContentBlock::ToolCall { arguments, .. }) = aborted.content.get_mut(*index)
            {
                if arguments.is_null() && !raw.trim().is_empty() {
                    if let Ok(parsed) = serde_json::from_str::<Value>(raw) {
                        *arguments = parsed;
                    }
                }
            }
        }
        aborted
    }

    /// Materialize the accumulated partial message as an aborted assistant message.
    ///
    /// Text and thinking stay as accumulated; tool calls are kept as partial blocks
    /// and are never executed because the run ends as cancelled.
    pub(crate) fn abort(&mut self, message: impl Into<String>) -> AssistantMessage {
        let mut aborted = self.aborted_snapshot();
        aborted.stop_reason = StopReason::Aborted;
        aborted.error_message = Some(message.into());
        aborted
    }

    /// Materialize the accumulated state as a failed protocol message (missing or
    /// malformed stream).
    pub(crate) fn fail_protocol(&mut self, message: impl Into<String>) -> AssistantMessage {
        let mut failed = self.aborted_snapshot();
        failed.stop_reason = StopReason::Error;
        failed.error_message = Some(message.into());
        failed
    }
}
