//! Tool execution port for the V2 Run driver.
//!
//! A [`ToolBackend`] exposes model-facing tool definitions and executes one
//! call. The driver treats every backend tool as pre-authorized by the caller:
//! there is no approval wait in this port. Durable effect preparation, dispatch
//! fencing and outcome recording happen in the driver's gateway executor around
//! [`ToolBackend::execute`]; a backend must never retry a dispatched side effect
//! and should report [`ToolExecutionResult::Unknown`] when its outcome cannot be
//! established.

use async_trait::async_trait;
use personal_agent_agent_loop::{CancelToken, ToolInvocation, ToolOutcome};
use personal_agent_pi_ai::{ContentBlock, ToolDefinition};
use serde_json::Value;

use crate::model::Run;
use crate::runtime::NoTools;

/// Result reported by a [`ToolBackend`] for one invocation.
#[derive(Debug, Clone, PartialEq)]
pub enum ToolExecutionResult {
    /// The tool completed and its content should be returned to the model.
    Success {
        content: Vec<ContentBlock>,
        details: Option<Value>,
    },
    /// The tool definitively failed; the loop records an error tool result and
    /// keeps going.
    Failed {
        message: String,
        details: Option<Value>,
    },
    /// The call was dispatched (or may have been) but its outcome cannot be
    /// established. The effect becomes `unknown` and the run stops.
    Unknown {
        message: String,
        details: Option<Value>,
    },
    /// The tool was cancelled. The effect becomes `cancelled` and the run stops
    /// without replaying the call.
    Cancelled {
        message: String,
        details: Option<Value>,
    },
}

impl ToolExecutionResult {
    /// Convert this backend result into the loop-facing outcome without losing
    /// content, diagnostics, or the failure/unknown/cancelled distinction.
    pub fn into_outcome(self) -> ToolOutcome {
        match self {
            Self::Success { content, details } => ToolOutcome::Success { content, details },
            Self::Failed { message, details } => ToolOutcome::Failed { message, details },
            Self::Unknown { message, details } => ToolOutcome::Unknown { message, details },
            Self::Cancelled { message, details } => ToolOutcome::Cancelled { message, details },
        }
    }
}

/// Port used by `RunDriver` to expose and execute tools.
///
/// All tools returned here are treated as already authorized by the caller.
/// The driver records at most one effect per `(run, turn, tool_call_id)` and
/// invokes [`ToolBackend::execute`] only after that effect was marked
/// dispatched, so an interrupted or replayed call is never executed twice.
#[async_trait]
pub trait ToolBackend: Send + Sync {
    /// Tool schemas offered to the model for the next turn of `run`.
    /// Returning `Err` fails the setup of that turn without executing a tool.
    async fn definitions(&self, run: &Run) -> Result<Vec<ToolDefinition>, String>;

    /// Execute one call at most once. `cancel` is advisory: a backend should
    /// observe it where possible, and the driver records the returned outcome
    /// as the authoritative side-effect result even if cancellation raced it.
    async fn execute(&self, call: &ToolInvocation, cancel: &CancelToken) -> ToolExecutionResult;
}

/// The default text-only backend: no definitions, and no tool is ever
/// dispatched by the loop because every call is undeclared.
#[async_trait]
impl ToolBackend for NoTools {
    async fn definitions(&self, _run: &Run) -> Result<Vec<ToolDefinition>, String> {
        Ok(Vec::new())
    }

    async fn execute(&self, call: &ToolInvocation, _cancel: &CancelToken) -> ToolExecutionResult {
        ToolExecutionResult::Failed {
            message: format!(
                "tool '{}' is not available in the text-only V2 runtime",
                call.tool_name
            ),
            details: None,
        }
    }
}
