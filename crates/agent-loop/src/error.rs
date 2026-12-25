//! Terminal outcomes of a run.

use serde::{Deserialize, Serialize};

/// Why a run ended without completing normally.
///
/// A completed run carries no error. `Failed` runs always carry one of these;
/// cancelled runs carry none (cancellation is expressed by [`RunStatus::Cancelled`]
/// and by the `Aborted` assistant message, if any).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LoopError {
    /// The model client rejected the request or the stream reported `ErrorReason::Error`.
    #[error("model request failed: {message}")]
    Model { message: String },
    /// The model client or stream reported a context overflow; the detector is configurable.
    #[error("model context overflow: {message}")]
    ContextOverflow { message: String },
    /// The provider stream reported `ErrorReason::Aborted` without the caller cancelling.
    #[error("model response was aborted: {message}")]
    ModelAborted { message: String },
    /// The stream violated the shared event contract (missing terminal event, bad content index).
    #[error("model stream protocol error: {message}")]
    ModelProtocol { message: String },
    /// The injected context source failed.
    #[error("context preparation failed: {message}")]
    Context { message: String },
    /// The injected tool executor could not declare its tools.
    #[error("tool definitions unavailable: {message}")]
    Tools { message: String },
    /// The run wanted another model turn after `max_steps` turns had been started.
    #[error("maximum number of model turns reached ({max_steps})")]
    MaxSteps { max_steps: usize },
    /// A dispatched tool could not establish whether its effect happened. The run stops here.
    #[error("outcome of tool call `{tool_call_id}` ({tool_name}) is unknown: {message}")]
    ToolOutcomeUnknown {
        tool_call_id: String,
        tool_name: String,
        message: String,
    },
}

/// How a run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    /// The last model turn finished without pending tool calls (or the run had no work to do).
    Completed,
    /// The run stopped because of an explicit [`LoopError`].
    Failed,
    /// The caller's cancellation token (or a tool reporting `Cancelled`) stopped the run.
    Cancelled,
}
