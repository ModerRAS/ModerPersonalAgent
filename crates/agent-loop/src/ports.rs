//! Injected ports. The loop depends only on these traits and on `personal-agent-pi-ai`
//! model types; tests and embeddings provide their own implementations.

use std::sync::Arc;

use async_trait::async_trait;
use personal_agent_pi_ai::{
    now_millis, AssistantMessageEventStream, ContentBlock, Message, ToolCall, ToolDefinition,
    ToolResultMessage,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;

use crate::cancel::CancelToken;
use crate::events::AgentEvent;

// ---------------------------------------------------------------------------
// Model port
// ---------------------------------------------------------------------------

/// Identity stamped on synthetic assistant messages (request errors, cancellations)
/// that the loop creates before the provider sent its own `Start` snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelIdentity {
    pub api: String,
    pub provider: String,
    pub model: String,
}

/// One model request, assembled at the model-call boundary.
///
/// `messages` is the transcript *after* context transformation, not the outer
/// history; `tools` is the schema list loaded for this turn. The loop never adds
/// system text itself: everything the model sees comes from [`crate::ContextSource`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelRequest {
    /// 1-based turn number within the run.
    pub turn: u32,
    pub system_prompt: Option<String>,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolDefinition>,
}

/// A synchronous failure to start a model request (missing credentials, invalid
/// request, transport error before any stream event, ...).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{message}")]
pub struct ModelError {
    pub message: String,
}

impl ModelError {
    /// Create an error from a displayable message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

/// Starts one model stream per call.
///
/// Contract of the returned stream:
///
/// * It yields the provider events from `personal-agent-pi-ai`, normally starting
///   with `Start` and ending with exactly one `Done` or `Error`.
/// * `delta` fields are authoritative for content growth: the kernel appends them
///   to its own accumulator. `partial` snapshots supply block metadata (tool-call
///   id/name, thinking signature, redacted flag) and message metadata (usage,
///   `response_id`, `provider_meta`). A `Done`/`Error` terminal snapshot is
///   authoritative for the final message; if its content is empty the accumulated
///   content is used instead.
/// * The kernel stops polling after the first `Done`/`Error` and drops the stream.
///   A stream that ends without a terminal event is a protocol failure.
/// * `stream` is called at most once per turn, never retried. When the token is
///   cancelled the kernel stops polling and drops the future/stream; implementations
///   may observe `cancel` to abort upstream work on a best-effort basis.
/// * Panics in this port are not caught by the kernel; return `Err` instead.
#[async_trait]
pub trait ModelClient: Send + Sync {
    /// Start one model request.
    async fn stream(
        &self,
        request: ModelRequest,
        cancel: CancelToken,
    ) -> Result<AssistantMessageEventStream, ModelError>;

    /// Fallback identity for synthetic assistant messages. Implementations should
    /// return the configured model; the default is empty.
    fn model_identity(&self) -> ModelIdentity {
        ModelIdentity::default()
    }
}

// ---------------------------------------------------------------------------
// Tools port
// ---------------------------------------------------------------------------

/// How a tool may be executed relative to other calls in the same assistant message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExecutionMode {
    /// Run alone, in call order. This is the default for everything.
    #[default]
    Sequential,
    /// The tool is explicitly read-only and free of side effects; it may be batched
    /// concurrently with adjacent `Parallel` calls when the loop config allows it.
    Parallel,
}

/// Failure of the tool-schema/declaration port (not of a tool call).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{message}")]
pub struct ToolPortError {
    pub message: String,
}

/// One decoded tool invocation handed to the executor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolInvocation {
    pub turn: u32,
    pub tool_call_id: String,
    pub tool_name: String,
    pub arguments: Value,
}

/// Partial output a running tool may publish through its [`ToolProgressSink`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToolProgress {
    /// Partial content, mirroring the shape of a successful tool result.
    Partial {
        content: Vec<ContentBlock>,
        details: Option<Value>,
    },
    /// A free-form progress note for observers (not sent to the model).
    Status { message: String },
}

/// Progress callback handed to one tool execution. It is cheap to clone and
/// callable from any thread; updates are delivered to the event sink in order.
/// Sending is best-effort: updates sent after the loop stopped waiting (for example
/// after cancellation) are dropped.
pub type ToolProgressSink = Arc<dyn Fn(ToolProgress) + Send + Sync + 'static>;

/// Normalized result of one tool call.
///
/// `Success` and `Failed` are settled outcomes: the loop records a tool result
/// message (an error result for `Failed`) and continues with the next call and the
/// next model turn. `Unknown` and `Cancelled` are not settled: the outcome of a
/// dispatched side effect can no longer be established, so the loop records an
/// error result explaining that, never re-dispatches the call, and stops the run
/// (cancelled resp. failed).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ToolOutcome {
    /// The tool completed. `content` is returned to the model verbatim.
    Success {
        content: Vec<ContentBlock>,
        details: Option<Value>,
    },
    /// The tool ran and explicitly reported a failure. The message becomes an error
    /// tool result (`is_error = true`) handed back to the model; the run continues.
    Failed {
        message: String,
        details: Option<Value>,
    },
    /// The call was dispatched but its result is unknown (lost acknowledgement,
    /// timeout after dispatch, ...). Ends the run as `LoopError::ToolOutcomeUnknown`.
    Unknown {
        message: String,
        details: Option<Value>,
    },
    /// The tool was cancelled before or during execution. Ends the run as
    /// `RunStatus::Cancelled`; a dispatched call's effect may or may not have happened.
    Cancelled {
        message: String,
        details: Option<Value>,
    },
}

impl ToolOutcome {
    /// A plain-text successful result.
    pub fn success(text: impl Into<String>) -> Self {
        Self::Success {
            content: vec![ContentBlock::Text { text: text.into() }],
            details: None,
        }
    }

    /// An explicit, settled failure.
    pub fn failure(message: impl Into<String>) -> Self {
        Self::Failed {
            message: message.into(),
            details: None,
        }
    }

    /// The call was dispatched but its outcome can no longer be established.
    pub fn unknown(message: impl Into<String>) -> Self {
        Self::Unknown {
            message: message.into(),
            details: None,
        }
    }

    /// The call was cancelled; the effect may or may not have happened.
    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::Cancelled {
            message: message.into(),
            details: None,
        }
    }

    /// Whether this outcome becomes an error tool result.
    pub fn is_error(&self) -> bool {
        !matches!(self, Self::Success { .. })
    }

    /// Convert into the canonical tool result message for `call`.
    ///
    /// Success content is preserved as-is. Failed/Unknown/Cancelled outcomes become a
    /// single text block with `is_error = true`; `details` is passed through so a
    /// gateway can attach structured diagnostics.
    pub fn to_result_message(&self, call: &ToolCall) -> ToolResultMessage {
        match self {
            Self::Success { content, details } => ToolResultMessage {
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                content: content.clone(),
                details: details.clone(),
                is_error: false,
                timestamp: now_millis(),
                provider_meta: None,
            },
            Self::Failed { message, details }
            | Self::Unknown { message, details }
            | Self::Cancelled { message, details } => ToolResultMessage {
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                content: vec![ContentBlock::Text {
                    text: message.clone(),
                }],
                details: details.clone(),
                is_error: true,
                timestamp: now_millis(),
                provider_meta: None,
            },
        }
    }
}

/// Tool schema discovery, execution policy and execution.
///
/// * [`ToolExecutor::definitions`] is called once at the start of every turn, before
///   context preparation. An error fails the run with `LoopError::Tools`.
/// * [`ToolExecutor::execution_mode`] is consulted for each declared tool call.
///   Only tools that are declared in the returned definitions *and* report
///   `Parallel` may be batched, and only when the loop config also allows parallel
///   execution. Everything else — including unknown tool names — runs sequentially.
/// * [`ToolExecutor::execute`] is called at most once per tool call. The kernel
///   never retries. A call whose name was not declared is not dispatched; it gets an
///   error tool result. A panic inside `execute` is caught and becomes a `Failed`
///   outcome (an error tool result); it does not unwind the run.
#[async_trait]
pub trait ToolExecutor: Send + Sync {
    /// Tool schemas offered to the model for the upcoming turn.
    async fn definitions(&self, cancel: &CancelToken)
        -> Result<Vec<ToolDefinition>, ToolPortError>;

    /// Execution policy for a declared tool. Defaults to sequential (side-effecting).
    fn execution_mode(&self, tool_name: &str) -> ToolExecutionMode {
        let _ = tool_name;
        ToolExecutionMode::Sequential
    }

    /// Execute one call. `progress` publishes partial updates; `cancel` is the run's
    /// token. Implementations must not retry a side effect internally after it was
    /// dispatched: report `Unknown` instead when the outcome cannot be established.
    async fn execute(
        &self,
        call: ToolInvocation,
        progress: ToolProgressSink,
        cancel: CancelToken,
    ) -> ToolOutcome;
}

// ---------------------------------------------------------------------------
// Context port
// ---------------------------------------------------------------------------

/// What the model sees for one request. Produced by [`ContextSource`] and consumed
/// only by the loop's model call; it never replaces the outer transcript.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ModelContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
    pub messages: Vec<Message>,
}

impl ModelContext {
    /// Use `messages` unchanged with no system prompt.
    pub fn from_messages(messages: Vec<Message>) -> Self {
        Self {
            system_prompt: None,
            messages,
        }
    }
}

/// Input of [`ContextSource::build_context`].
#[derive(Debug, Clone, PartialEq)]
pub struct ContextInput {
    /// 1-based number of the model turn being prepared.
    pub turn: u32,
    /// The loop-owned transcript snapshot, in order: committed history from the
    /// caller, the new user message (if any), and every assistant/tool-result
    /// message committed by earlier turns or by this turn's tool phase.
    pub messages: Vec<Message>,
}

/// Failure to prepare the model context.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{message}")]
pub struct ContextError {
    pub message: String,
}

/// Source of the messages and system prompt for each model call.
///
/// `build_context` is called at most once per model turn, only after the turn's
/// tool definitions were loaded and only at the model-call boundary: never for
/// ordinary history appends. The returned [`ModelContext`] is used for that one
/// request and then dropped; it never replaces the run transcript. The input is a
/// detached snapshot, so transforming (compacting, redacting, injecting memory,
/// mapping provider-specific roles) cannot rewrite history owned by the loop or
/// the outer runtime.
///
/// The kernel awaits this call and stops waiting when the run is cancelled; keeping
/// the returned future cancel-safe is the implementation's responsibility. A panic
/// in this port is not caught (return `Err` instead).
#[async_trait]
pub trait ContextSource: Send + Sync {
    async fn build_context(
        &self,
        input: ContextInput,
        cancel: CancelToken,
    ) -> Result<ModelContext, ContextError>;
}

/// Default context source: the transcript becomes the model messages unchanged.
#[derive(Debug, Default, Clone, Copy)]
pub struct IdentityContext;

#[async_trait]
impl ContextSource for IdentityContext {
    async fn build_context(
        &self,
        input: ContextInput,
        _cancel: CancelToken,
    ) -> Result<ModelContext, ContextError> {
        Ok(ModelContext::from_messages(input.messages))
    }
}

// ---------------------------------------------------------------------------
// Event port
// ---------------------------------------------------------------------------

/// Observer of loop events. `emit` is awaited in order; it should not block for
/// long because the loop makes progress only between awaits. Panics in the sink
/// propagate out of the run (the sink is trusted infrastructure, not a tool).
#[async_trait]
pub trait EventSink: Send + Sync {
    async fn emit(&self, event: &AgentEvent);
}

/// Sink that discards every event.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopEventSink;

#[async_trait]
impl EventSink for NoopEventSink {
    async fn emit(&self, _event: &AgentEvent) {}
}

/// Sink that forwards each event to an unbounded Tokio channel without blocking
/// the loop. The receiver end may be read from another task or after the run.
#[derive(Debug, Clone)]
pub struct ChannelEventSink {
    sender: mpsc::UnboundedSender<AgentEvent>,
}

impl ChannelEventSink {
    /// Forward events into `sender`. If the receiver was dropped, events are ignored.
    pub fn new(sender: mpsc::UnboundedSender<AgentEvent>) -> Self {
        Self { sender }
    }

    /// Convenience constructor returning the sink and its receiver.
    pub fn channel() -> (Self, mpsc::UnboundedReceiver<AgentEvent>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        (Self { sender }, receiver)
    }
}

#[async_trait]
impl EventSink for ChannelEventSink {
    async fn emit(&self, event: &AgentEvent) {
        let _ = self.sender.send(event.clone());
    }
}
