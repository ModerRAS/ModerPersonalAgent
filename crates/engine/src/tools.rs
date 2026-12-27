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

/// A backend's declaration that one exact tool invocation requires operator
/// approval before it may be dispatched.
///
/// The driver adds the invocation-derived binding fields (`run_id`,
/// `tool_call_id`, `tool_name` and `payload_hash`) when it durably creates the
/// approval row. `payload_hash` is the SHA-256 of the canonical
/// [`ToolInvocation`](personal_agent_agent_loop::ToolInvocation) including the
/// per-Run absolute turn number (1-based assistant-message ordinal), so it
/// stays stable across driver restarts and approval pauses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovalRequirement {
    /// Optional Worker this call is bound to; approval never drifts to another.
    pub worker_id: Option<String>,
    /// Optional working directory this call is bound to.
    pub working_dir: Option<String>,
    /// Policy version that produced this requirement; a later policy bump
    /// makes the earlier approval stale.
    pub policy_version: String,
    /// Optional absolute deadline (Unix milliseconds). Once reached, a pending
    /// approval is expired without any explicit decision and is never dispatched.
    pub expires_at: Option<i64>,
}

impl ApprovalRequirement {
    /// A requirement bound only to `policy_version` (no Worker, directory or
    /// deadline).
    pub fn new(policy_version: impl Into<String>) -> Self {
        Self {
            worker_id: None,
            working_dir: None,
            policy_version: policy_version.into(),
            expires_at: None,
        }
    }

    pub fn with_worker(mut self, worker_id: impl Into<String>) -> Self {
        self.worker_id = Some(worker_id.into());
        self
    }

    pub fn with_working_dir(mut self, working_dir: impl Into<String>) -> Self {
        self.working_dir = Some(working_dir.into());
        self
    }

    pub fn with_expires_at(mut self, expires_at: i64) -> Self {
        self.expires_at = Some(expires_at);
        self
    }
}

/// Stable identity of the durable tool effect which is dispatching a call.
///
/// The Engine passes this only after the effect was marked `dispatched` and
/// only for a call that crossed that boundary. A backend may derive a
/// deterministic external idempotency key (for example a Worker job id) from
/// [`effect_key`](Self::effect_key), even if the process dies before any tool
/// result can be written. The key is stable across restart for the same
/// committed `(run_id, absolute turn, tool_call_id)` and unique across Runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToolExecutionContext<'a> {
    pub run_id: &'a str,
    pub turn: u32,
    pub tool_call_id: &'a str,
    pub effect_key: &'a str,
}

/// Port used by `RunDriver` to expose and execute tools.
///
/// Tools are pre-authorized by default. A backend that needs a durable
/// operator decision for a particular invocation overrides
/// [`ToolBackend::approval_requirement`]; the driver then creates the approval
/// before any call of that assistant turn is dispatched, parks the Run in
/// `Waiting/Approval`, and only calls [`ToolBackend::execute_for_effect`] after
/// the approval was granted and re-validated against this exact invocation.
/// The driver records at most one effect per `(run, turn, tool_call_id)` and
/// invokes [`ToolBackend::execute_for_effect`] only after that effect was marked
/// dispatched, so an interrupted or replayed call is never executed twice.
/// The default implementation forwards to [`ToolBackend::execute`].
#[async_trait]
pub trait ToolBackend: Send + Sync {
    /// Tool schemas offered to the model for the next turn of `run`.
    /// Returning `Err` fails the setup of that turn without executing a tool.
    async fn definitions(&self, run: &Run) -> Result<Vec<ToolDefinition>, String>;

    /// Execute one call at most once. `cancel` is advisory: a backend should
    /// observe it where possible, and the driver records the returned outcome
    /// as the authoritative side-effect result even if cancellation raced it.
    async fn execute(&self, call: &ToolInvocation, cancel: &CancelToken) -> ToolExecutionResult;

    /// Execute one call with its stable durable-effect identity.
    ///
    /// The default delegates to [`ToolBackend::execute`] unchanged, so existing
    /// backends keep their behavior. Backends with durable external identities
    /// (such as Worker jobs) may override this to derive an idempotency key from
    /// `context.effect_key`; the Engine calls this method only after marking
    /// the effect dispatched and invokes it at most once for that effect.
    async fn execute_for_effect(
        &self,
        _context: &ToolExecutionContext<'_>,
        call: &ToolInvocation,
        cancel: &CancelToken,
    ) -> ToolExecutionResult {
        self.execute(call, cancel).await
    }

    /// Return `Ok(Some(requirement))` when this exact invocation requires a
    /// durable approval before dispatch. The default, `Ok(None)`, keeps every
    /// existing backend on the pre-authorized path.
    ///
    /// The hook must be deterministic for a given committed invocation: the
    /// driver re-evaluates it after a restart to fence stale approvals. `Err`
    /// or a panic fails closed (the call is not dispatched and the model sees
    /// an error tool result).
    async fn approval_requirement(
        &self,
        _run: &Run,
        _call: &ToolInvocation,
    ) -> Result<Option<ApprovalRequirement>, String> {
        Ok(None)
    }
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
