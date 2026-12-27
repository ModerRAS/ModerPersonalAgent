//! Injected [ToolBackend] for explicitly targeted V2 Workers.
//!
//! This is a library adapter, not a default application configuration. A
//! caller declares a closed set of model-facing tool names; every declaration
//! names one Worker, one timeout and an approval policy. Tool arguments never
//! choose or change the Worker. The model cannot call an undeclared tool, and
//! the adapter passes only the declared tool name and JSON arguments to a real
//! BrainGrpcHandle.
//!
//! The Engine records a durable effect before calling
//! [ToolBackend::execute] and never calls it twice for that effect. This
//! adapter never retries an enqueued job. A definitive Worker Completed inline
//! result becomes one model text block. A verified artifact result becomes a
//! successful, bounded metadata descriptor by default: its bytes are checked by
//! BrainGrpcHandle::resolved_job_result but not inlined into model content.
//! A tool may explicitly opt in via `WorkerTool::with_utf8_text_artifacts`: only
//! a verified Completed artifact with a recognized textual media type, strict
//! UTF-8 bytes, and a length within the 1 MiB-capped budget becomes exact text;
//! all other artifacts keep metadata-only delivery with a stable reason and are
//! never truncated or decoded lossily. Locally observed failure to enqueue is a
//! definite tool failure; loss of a trustworthy terminal outcome, verification
//! failure, or expiry of the caller's timeout is conservative Unknown, never a
//! retry and never a fabricated cancellation.
//!
//! Engine dispatch comes through [`ToolBackend::execute_for_effect`] with the
//! durable effect key. `job_id_for_effect` derives a stable, domain-separated
//! `engine-worker-<sha256>` id from that key, so an operator can correlate a
//! persisted Engine effect with its Brain job even before any ToolResult or
//! details exist. [`WorkerToolBackend::probe_effect`] is the accompanying
//! read-only observation: `None` for an invalid key, otherwise `NotEnqueued`,
//! `NonTerminal` or `Settled` (reusing the same verification and configured
//! artifact policy). Neither operation queries automatically, cancels, retries
//! or cleans up a job; direct calls to `execute` keep fresh random ids.
//!
//! Security boundary: this adapter is an execution port, not an authorization
//! decision point of its own. The Engine calls approval_requirement before
//! dispatch and only invokes execute_for_effect (whose default forwards to
//! execute) for a pre-authorized or durably approved invocation. These tools should stay approval-required unless the operator
//! explicitly trusts the schema and target: arguments are forwarded as the
//! Worker job's arguments_json, which the real Worker process runner interprets
//! as OS command coordinates. The backend never adds an executable template or
//! interprets arguments itself; the configured declarations are the allowlist.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use personal_agent_agent_loop::{CancelToken, ToolInvocation};
use personal_agent_engine::{
    ApprovalRequirement, Run, ToolBackend, ToolExecutionContext, ToolExecutionResult,
};
use personal_agent_pi_ai::{ContentBlock, ToolDefinition};
use personal_agent_worker_v2::grpc::BrainGrpcHandle;
use personal_agent_worker_v2::job_result_resolution::{
    JobResultResolutionError, ResolvedJobResult,
};
use personal_agent_worker_v2::routing::{
    AttemptRecord, AttemptState, JobResultPayload, JobSpec, TerminalOutcome,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

/// Upper bound for a configured per-invocation Worker tool timeout (24 hours).
pub const MAX_WORKER_TOOL_TIMEOUT_MS: u64 = 24 * 60 * 60 * 1000;

/// Upper bound for an explicit UTF-8 text artifact delivery budget (1 MiB).
pub const MAX_WORKER_TEXT_ARTIFACT_BYTES: u64 = 1024 * 1024;

const WORKER_JOB_EFFECT_DOMAIN: &[u8] = b"personal-agent.worker-tool.effect.v1\0";

/// Whether an invocation of a configured Worker tool needs durable approval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerToolApproval {
    /// Require a durable operator approval bound to the configured Worker.
    Required,
    /// Explicitly pre-authorize this configured tool.
    NotRequired,
}

/// How a verified artifact result is exposed to the model.
///
/// The safe default is metadata only. Delivering text is an explicit per-tool
/// opt-in and still requires a verified Completed artifact, a recognized
/// textual media type, strict UTF-8 and a byte count within the configured
/// budget. Binary artifacts are never decoded or guessed into model text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerArtifactDelivery {
    /// Return a verified descriptor and provenance only. Bytes stay out of the
    /// model transcript and tool details.
    MetadataOnly,
    /// Deliver the exact bytes as one text block only when the Worker-declared
    /// media type is recognized textual, the bytes are strict UTF-8, and their
    /// length is at most `max_bytes` (configured in `1..=MAX_WORKER_TEXT_ARTIFACT_BYTES`).
    /// Otherwise return the same metadata-only success with a stable reason.
    Utf8Text { max_bytes: u64 },
}

/// Read-only observation of a Worker job mapped from a durable Engine effect.
///
/// Returned by [`WorkerToolBackend::probe_effect`]. None of these variants
/// enqueue, cancel, retry or settle an Engine effect. `Settled.outcome` uses the
/// same conservative classification as execution, so an unverified Completed
/// result is still `Unknown`; callers must not blindly turn it into a replay.
#[derive(Debug, Clone, PartialEq)]
pub enum WorkerToolEffectProbe {
    /// The derived job id does not exist in this Brain state. Absence is not a
    /// failure or proof that dispatch never happened: the handle may be a
    /// different/reopened state, and this probe deliberately creates nothing.
    NotEnqueued { job_id: String },
    /// The Brain still tracks a nonterminal attempt with no observed result.
    /// No cancellation is requested and no deadline is created by probing.
    NonTerminal { job_id: String, state: AttemptState },
    /// The attempt reached a Brain terminal outcome. The outcome text/content
    /// and details are verification evidence only; the Engine/remote job is
    /// not modified. Artifact bytes follow the configured tool's delivery
    /// policy (MetadataOnly when that tool is no longer configured here).
    Settled {
        job_id: String,
        outcome: ToolExecutionResult,
    },
}

/// One model-facing tool bound to exactly one Worker.
#[derive(Debug, Clone, PartialEq)]
pub struct WorkerTool {
    /// Name, description and parameter schema offered to the model.
    pub definition: ToolDefinition,
    /// Explicit Worker target. Model arguments never override this value.
    pub target_worker_id: String,
    /// Positive per-invocation timeout in milliseconds, at most
    /// [MAX_WORKER_TOOL_TIMEOUT_MS], used for the Brain job and the adapter's
    /// own bounded wait. The Worker protocol does not itself enforce this
    /// deadline once a process has started.
    pub timeout_ms: u64,
    /// Approval behavior.
    pub approval: WorkerToolApproval,
    /// Stable policy version bound into approval when approval is required.
    pub policy_version: String,
    /// Model delivery policy for a verified artifact result.
    pub artifact_delivery: WorkerArtifactDelivery,
}

impl WorkerTool {
    /// Declare an approval-required tool for one explicit Worker.
    pub fn requiring_approval(
        definition: ToolDefinition,
        target_worker_id: impl Into<String>,
        timeout_ms: u64,
        policy_version: impl Into<String>,
    ) -> Self {
        Self {
            definition,
            target_worker_id: target_worker_id.into(),
            timeout_ms,
            approval: WorkerToolApproval::Required,
            policy_version: policy_version.into(),
            artifact_delivery: WorkerArtifactDelivery::MetadataOnly,
        }
    }

    /// Explicitly make this particular configured tool pre-authorized.
    ///
    /// Use only when the model arguments are already constrained and trusted:
    /// model arguments are forwarded as Worker job arguments, not as a fixed
    /// command template.
    pub fn without_approval(mut self) -> Self {
        self.approval = WorkerToolApproval::NotRequired;
        self
    }

    /// Opt in to bounded, exact UTF-8 delivery of verified textual artifacts.
    ///
    /// `max_bytes` must be in `1..=MAX_WORKER_TEXT_ARTIFACT_BYTES`. Artifacts
    /// that are non-textual, invalid UTF-8, or larger than this budget are not
    /// truncated; they keep metadata-only delivery with a reason in `details`.
    pub fn with_utf8_text_artifacts(mut self, max_bytes: u64) -> Self {
        self.artifact_delivery = WorkerArtifactDelivery::Utf8Text { max_bytes };
        self
    }
}

/// Invalid static configuration of [WorkerToolBackend].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WorkerToolConfigError {
    #[error("at least one Worker tool must be configured")]
    NoTools,
    #[error("Worker tool name at index {index} is empty or whitespace")]
    EmptyToolName { index: usize },
    #[error("Worker tool {name:?} has an empty target Worker id")]
    EmptyWorkerId { name: String },
    #[error("Worker tool {name:?} has timeout_ms == 0")]
    ZeroTimeout { name: String },
    #[error("Worker tool {name:?} timeout_ms exceeds the supported maximum of {max_ms} ms")]
    TimeoutTooLarge { name: String, max_ms: u64 },
    #[error("Worker tool {name:?} has a zero UTF-8 text artifact delivery budget")]
    ZeroArtifactDeliveryLimit { name: String },
    #[error("Worker tool {name:?} UTF-8 text artifact delivery budget exceeds the supported maximum of {max_bytes} bytes")]
    ArtifactDeliveryLimitTooLarge { name: String, max_bytes: u64 },
    #[error("Worker tool {name:?} requires approval but has an empty policy version")]
    EmptyPolicyVersion { name: String },
    #[error("Worker tool name {name:?} is declared more than once")]
    DuplicateToolName { name: String },
}

/// Closed, statically configured set of Worker tools using one Brain handle.
///
/// The backend is cheap to share as Arc<dyn ToolBackend> through
/// V2Service::with_tools or a RunDriver. It performs no I/O in definitions or
/// approval_requirement; only execute talks to the Brain.
pub struct WorkerToolBackend {
    handle: BrainGrpcHandle,
    tools: BTreeMap<String, WorkerTool>,
}

impl fmt::Debug for WorkerToolBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WorkerToolBackend")
            .field("tool_names", &self.tools.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl WorkerToolBackend {
    /// Validate and install a non-empty closed set of tool declarations.
    pub fn new(
        handle: BrainGrpcHandle,
        tools: impl IntoIterator<Item = WorkerTool>,
    ) -> Result<Self, WorkerToolConfigError> {
        let mut configured = BTreeMap::new();
        for (index, tool) in tools.into_iter().enumerate() {
            let name = tool.definition.name.clone();
            if name.trim().is_empty() {
                return Err(WorkerToolConfigError::EmptyToolName { index });
            }
            if tool.target_worker_id.trim().is_empty() {
                return Err(WorkerToolConfigError::EmptyWorkerId { name });
            }
            if tool.timeout_ms == 0 {
                return Err(WorkerToolConfigError::ZeroTimeout { name });
            }
            if tool.timeout_ms > MAX_WORKER_TOOL_TIMEOUT_MS {
                return Err(WorkerToolConfigError::TimeoutTooLarge {
                    name,
                    max_ms: MAX_WORKER_TOOL_TIMEOUT_MS,
                });
            }
            if let WorkerArtifactDelivery::Utf8Text { max_bytes } = tool.artifact_delivery {
                if max_bytes == 0 {
                    return Err(WorkerToolConfigError::ZeroArtifactDeliveryLimit { name });
                }
                if max_bytes > MAX_WORKER_TEXT_ARTIFACT_BYTES {
                    return Err(WorkerToolConfigError::ArtifactDeliveryLimitTooLarge {
                        name,
                        max_bytes: MAX_WORKER_TEXT_ARTIFACT_BYTES,
                    });
                }
            }
            if tool.approval == WorkerToolApproval::Required
                && tool.policy_version.trim().is_empty()
            {
                return Err(WorkerToolConfigError::EmptyPolicyVersion { name });
            }
            if configured.contains_key(&name) {
                return Err(WorkerToolConfigError::DuplicateToolName { name });
            }
            configured.insert(name, tool);
        }
        if configured.is_empty() {
            return Err(WorkerToolConfigError::NoTools);
        }
        Ok(Self {
            handle,
            tools: configured,
        })
    }

    /// The immutable declaration for name, if configured.
    pub fn tool(&self, name: &str) -> Option<&WorkerTool> {
        self.tools.get(name)
    }

    /// Derive the deterministic Brain job id for a durable Engine tool effect.
    ///
    /// The Engine calls this backend through
    /// [`ToolBackend::execute_for_effect`] with the persisted effect key
    /// (`tool:<run_id>:<turn>:<tool_call_id>`). The SHA-256-derived id exists
    /// before `enqueue_job` is attempted, so an operator holding the durable
    /// effect can compute the same id after a crash even when no tool result or
    /// transcript details were written. It is read-only correlation guidance:
    /// this method does not query, cancel, retry or enqueue anything.
    ///
    /// Returns `None` for an empty/whitespace effect key. Distinct keys produce
    /// distinct ids with cryptographic collision resistance; callers must not
    /// reuse an effect key for a different job.
    pub fn job_id_for_effect(effect_key: &str) -> Option<String> {
        if effect_key.trim().is_empty() {
            return None;
        }
        let mut hasher = Sha256::new();
        hasher.update(WORKER_JOB_EFFECT_DOMAIN);
        hasher.update(effect_key.as_bytes());
        Some(format!("engine-worker-{}", hex::encode(hasher.finalize())))
    }

    /// Read-only reconciliation of a Brain job derived from a durable Engine
    /// effect key. Returns `None` only for an empty/whitespace effect key.
    ///
    /// This performs no `enqueue_job`, `cancel_job`, Engine write or retry. It
    /// reads the Brain attempt, and only for a terminal attempt runs the same
    /// verification/classification used by `execute` (including configured
    /// artifact delivery policy). A missing job is reported as `NotEnqueued`
    /// without creating it; absence can also mean a different Brain state.
    pub async fn probe_effect(&self, effect_key: &str) -> Option<WorkerToolEffectProbe> {
        let job_id = Self::job_id_for_effect(effect_key)?;
        let Some(attempt) = self.handle.attempt(&job_id).await else {
            return Some(WorkerToolEffectProbe::NotEnqueued { job_id });
        };
        let Some(terminal) = attempt.terminal.clone() else {
            return Some(WorkerToolEffectProbe::NonTerminal {
                job_id,
                state: attempt.state,
            });
        };
        let delivery = self
            .tools
            .get(&attempt.tool_name)
            .map(|tool| tool.artifact_delivery)
            .unwrap_or(WorkerArtifactDelivery::MetadataOnly);
        let outcome = self.classify_terminal(attempt, terminal, delivery).await;
        Some(WorkerToolEffectProbe::Settled { job_id, outcome })
    }

    async fn await_terminal(
        &self,
        worker_id: &str,
        job_id: &str,
        timeout_ms: u64,
        artifact_delivery: WorkerArtifactDelivery,
        cancel: &CancelToken,
    ) -> ToolExecutionResult {
        let started = Instant::now();
        let deadline = started + Duration::from_millis(timeout_ms);
        let mut cancel_accepted = false;
        loop {
            if let Some(attempt) = self.handle.attempt(job_id).await {
                if let Some(terminal) = attempt.terminal.clone() {
                    return self
                        .classify_terminal(attempt, terminal, artifact_delivery)
                        .await;
                }
            }
            if cancel.is_cancelled() && !cancel_accepted {
                // The Brain accepts cancellation for a running attempt. Before
                // that it may return Ok(false); retry while waiting so a queued
                // job is not executed uncancelled merely because it started late.
                if matches!(
                    self.handle
                        .cancel_job(job_id, "engine tool cancelled")
                        .await,
                    Ok(true)
                ) {
                    cancel_accepted = true;
                }
            }
            if Instant::now() >= deadline {
                // Best effort only. The eventual Worker terminal frame remains
                // authoritative and no outcome is invented at this deadline.
                let _ = self.handle.cancel_job(job_id, "engine tool timeout").await;
                let details = json!({
                    "worker_id": worker_id,
                    "job_id": job_id,
                    "cancel_requested": cancel.is_cancelled(),
                    "cancel_frame_accepted_before_timeout": cancel_accepted,
                    "backend_timeout_ms": timeout_ms,
                    "elapsed_ms": started.elapsed().as_millis() as u64,
                });
                return ToolExecutionResult::Unknown {
                    message: format!(
                        "worker job {job_id:?} on {worker_id:?} did not reach a trusted terminal outcome within {timeout_ms} ms; it was not retried"
                    ),
                    details: Some(details),
                };
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn classify_terminal(
        &self,
        attempt: AttemptRecord,
        terminal: TerminalOutcome,
        artifact_delivery: WorkerArtifactDelivery,
    ) -> ToolExecutionResult {
        let base = json!({
            "worker_id": attempt.target_worker_id,
            "job_id": attempt.job_id,
            "attempt_id": attempt.attempt_id,
            "attempt_no": attempt.attempt_no,
            "fence_epoch": attempt.fence_epoch,
        });
        match terminal {
            TerminalOutcome::Completed { terminal_id } => {
                let resolved = self.handle.resolved_job_result(&attempt.job_id).await;
                completed_tool_result(&attempt, terminal_id, resolved, artifact_delivery)
            }
            TerminalOutcome::Failed {
                code,
                message,
                retryable,
            } => {
                let mut details = base;
                details["failure_code"] = json!(code);
                details["retryable"] = json!(retryable);
                ToolExecutionResult::Failed {
                    message: format!("worker job {} failed ({code}): {message}", attempt.job_id),
                    details: Some(details),
                }
            }
            TerminalOutcome::Cancelled => ToolExecutionResult::Cancelled {
                message: format!(
                    "worker job {:?} was cancelled with confirmed termination",
                    attempt.job_id
                ),
                details: Some(base),
            },
            TerminalOutcome::Unknown { reason } => ToolExecutionResult::Unknown {
                message: format!(
                    "worker job {:?} on {:?} has an unknown outcome ({reason:?}); it was not retried",
                    attempt.job_id, attempt.target_worker_id
                ),
                details: Some(base),
            },
        }
    }
}

enum ArtifactContent {
    MetadataOnly,
    Text(String),
    MetadataFallback(&'static str),
}

/// Decide whether already verified artifact bytes may be exposed to the model.
/// This does not validate integrity or trust; the resolver must already have
/// checked the stored object and its binding. It never truncates or lossily
/// decodes: every non-eligible artifact keeps metadata-only delivery.
fn classify_artifact_content(
    content_type: &str,
    bytes: &[u8],
    delivery: WorkerArtifactDelivery,
) -> ArtifactContent {
    let WorkerArtifactDelivery::Utf8Text { max_bytes } = delivery else {
        return ArtifactContent::MetadataOnly;
    };
    if !is_textual_artifact_media_type(content_type) {
        return ArtifactContent::MetadataFallback("content_type_not_textual");
    }
    if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > max_bytes {
        return ArtifactContent::MetadataFallback("exceeds_configured_limit");
    }
    match std::str::from_utf8(bytes) {
        Ok(text) => ArtifactContent::Text(text.to_owned()),
        Err(_) => ArtifactContent::MetadataFallback("invalid_utf8"),
    }
}

/// Conservative allowlist of Worker-declared textual media types. The media
/// type is only a gate, never an encoding or integrity authority: the stored
/// bytes have already been verified by the resolver and must still be strict
/// UTF-8 within the configured byte budget.
fn is_textual_artifact_media_type(content_type: &str) -> bool {
    let essence = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if essence.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return false;
    }
    let Some((kind, subtype)) = essence.split_once('/') else {
        return false;
    };
    if kind.is_empty() || subtype.is_empty() || subtype.contains('/') {
        return false;
    }
    match kind {
        "text" => true,
        "image" => subtype == "svg+xml",
        "application" => {
            subtype == "json"
                || subtype.ends_with("+json")
                || subtype == "xml"
                || subtype.ends_with("+xml")
        }
        _ => false,
    }
}

/// Pure mapping from an already verified completed payload to Engine output.
fn completed_tool_result(
    attempt: &AttemptRecord,
    terminal_id: String,
    resolved: Result<ResolvedJobResult, JobResultResolutionError>,
    artifact_delivery: WorkerArtifactDelivery,
) -> ToolExecutionResult {
    let mut details = json!({
        "worker_id": attempt.target_worker_id,
        "job_id": attempt.job_id,
        "attempt_id": attempt.attempt_id,
        "attempt_no": attempt.attempt_no,
        "fence_epoch": attempt.fence_epoch,
        "terminal_id": terminal_id,
    });
    match resolved {
        Ok(ResolvedJobResult::InlineJson { record }) => {
            let JobResultPayload::InlineJson { inline_json } = record.payload else {
                unreachable!("inline resolved record carries an inline payload")
            };
            details["result_kind"] = json!("inline_json");
            details["content_delivered"] = json!(true);
            ToolExecutionResult::Success {
                content: vec![ContentBlock::Text { text: inline_json }],
                details: Some(details),
            }
        }
        Ok(ResolvedJobResult::Artifact {
            record,
            content_type,
            bytes,
            upload,
        }) => {
            let JobResultPayload::Artifact {
                artifact_id,
                size_bytes,
                sha256_hex,
            } = record.payload
            else {
                unreachable!("artifact resolved record carries an artifact payload")
            };
            details["result_kind"] = json!("artifact");
            let content = classify_artifact_content(&content_type, &bytes, artifact_delivery);
            let delivered = matches!(content, ArtifactContent::Text(_));
            details["content_delivered"] = json!(delivered);
            details["artifact_delivery"] = json!(match content {
                ArtifactContent::MetadataOnly => "metadata_only",
                ArtifactContent::Text(_) => "utf8_text",
                ArtifactContent::MetadataFallback(_) => "metadata_only_fallback",
            });
            if let ArtifactContent::MetadataFallback(reason) = &content {
                details["artifact_delivery_reason"] = json!(reason);
            }
            details["artifact"] = json!({
                "artifact_id": artifact_id,
                "size_bytes": size_bytes,
                "sha256_hex": sha256_hex,
                "content_type": content_type,
                "upload": {
                    "upload_id": upload.upload_id,
                    "job_id": upload.job_id,
                    "attempt_id": upload.attempt_id,
                    "attempt_no": upload.attempt_no,
                    "fence_epoch": upload.fence_epoch,
                },
            });
            let text = match content {
                ArtifactContent::Text(text) => text,
                ArtifactContent::MetadataOnly => format!(
                    "Worker completed job {:?} with verified artifact {:?} ({} bytes, {}, content_type {:?}). The verified bytes are not inlined in model content; retrieve them through the Brain handle using this job id.",
                    attempt.job_id, artifact_id, bytes.len(), sha256_hex, content_type
                ),
                ArtifactContent::MetadataFallback(reason) => format!(
                    "Worker completed job {:?} with verified artifact {:?} ({} bytes, {}, content_type {:?}), but it was not delivered as UTF-8 text ({reason}). The verified bytes were not truncated or inlined; retrieve them through the Brain handle using this job id.",
                    attempt.job_id, artifact_id, bytes.len(), sha256_hex, content_type
                ),
            };
            ToolExecutionResult::Success {
                content: vec![ContentBlock::Text { text }],
                details: Some(details),
            }
        }
        Err(error) => ToolExecutionResult::Unknown {
            message: format!(
                "worker job {:?} completed but its terminal result could not be verified: {error}",
                attempt.job_id
            ),
            details: Some(details),
        },
    }
}

#[async_trait]
impl ToolBackend for WorkerToolBackend {
    async fn definitions(&self, _run: &Run) -> Result<Vec<ToolDefinition>, String> {
        Ok(self
            .tools
            .values()
            .map(|tool| tool.definition.clone())
            .collect())
    }

    async fn approval_requirement(
        &self,
        _run: &Run,
        call: &ToolInvocation,
    ) -> Result<Option<ApprovalRequirement>, String> {
        let tool = self
            .tools
            .get(&call.tool_name)
            .ok_or_else(|| format!("worker tool {:?} is not configured", call.tool_name))?;
        Ok(match tool.approval {
            WorkerToolApproval::Required => Some(
                ApprovalRequirement::new(&tool.policy_version).with_worker(&tool.target_worker_id),
            ),
            WorkerToolApproval::NotRequired => None,
        })
    }

    async fn execute(&self, call: &ToolInvocation, cancel: &CancelToken) -> ToolExecutionResult {
        let job_id = format!("engine-worker-{}", Uuid::now_v7());
        self.execute_with_job_id(call, cancel, job_id).await
    }

    async fn execute_for_effect(
        &self,
        context: &ToolExecutionContext<'_>,
        call: &ToolInvocation,
        cancel: &CancelToken,
    ) -> ToolExecutionResult {
        let Some(job_id) = Self::job_id_for_effect(context.effect_key) else {
            return ToolExecutionResult::Failed {
                message: format!(
                    "worker tool {:?} has no valid durable effect key; nothing was dispatched",
                    call.tool_name
                ),
                details: Some(json!({"enqueued": false})),
            };
        };
        self.execute_with_job_id(call, cancel, job_id).await
    }
}

impl WorkerToolBackend {
    async fn execute_with_job_id(
        &self,
        call: &ToolInvocation,
        cancel: &CancelToken,
        job_id: String,
    ) -> ToolExecutionResult {
        let Some(tool) = self.tools.get(&call.tool_name) else {
            return ToolExecutionResult::Failed {
                message: format!(
                    "worker tool {:?} is not configured; nothing was dispatched",
                    call.tool_name
                ),
                details: Some(json!({"enqueued": false})),
            };
        };
        if !call.arguments.is_object() {
            return ToolExecutionResult::Failed {
                message: format!(
                    "worker tool {:?} arguments must be a JSON object; nothing was dispatched",
                    call.tool_name
                ),
                details: Some(json!({"worker_id": tool.target_worker_id, "enqueued": false})),
            };
        }
        if cancel.is_cancelled() {
            return ToolExecutionResult::Cancelled {
                message: format!(
                    "worker tool {:?} was cancelled before enqueue; nothing was dispatched",
                    call.tool_name
                ),
                details: Some(json!({"worker_id": tool.target_worker_id, "enqueued": false})),
            };
        }
        let arguments_json = match serde_json::to_string(&call.arguments) {
            Ok(value) => value,
            Err(error) => {
                return ToolExecutionResult::Failed {
                    message: format!("worker tool arguments could not be serialized: {error}"),
                    details: Some(json!({"worker_id": tool.target_worker_id})),
                };
            }
        };
        let record = match self
            .handle
            .enqueue_job(JobSpec::new(
                &job_id,
                &tool.target_worker_id,
                &call.tool_name,
                arguments_json,
                tool.timeout_ms,
            ))
            .await
        {
            Ok(record) => record,
            Err(error) => {
                return ToolExecutionResult::Failed {
                    message: format!(
                        "worker job was not enqueued for {:?}: {error}",
                        tool.target_worker_id
                    ),
                    details: Some(json!({
                        "worker_id": tool.target_worker_id,
                        "job_id": job_id,
                        "enqueued": false,
                    })),
                };
            }
        };
        self.await_terminal(
            &record.target_worker_id,
            &record.job_id,
            tool.timeout_ms,
            tool.artifact_delivery,
            cancel,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use personal_agent_engine::RunStatus;
    use personal_agent_worker_v2::grpc::{BrainGrpcConfig, BrainGrpcServer};
    use personal_agent_worker_v2::job_result_resolution::ArtifactUploadProvenance;
    use personal_agent_worker_v2::routing::{
        AttemptState, BrainState, JobResultRecord, TerminalOutcome,
    };
    use serde_json::Value;
    use std::sync::Arc;

    fn handle() -> BrainGrpcHandle {
        BrainGrpcServer::new(BrainState::new(7), BrainGrpcConfig::new())
            .expect("dummy in-memory Brain")
            .handle()
    }

    fn definition(name: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.to_owned(),
            description: format!("test tool {name}"),
            parameters: json!({"type": "object", "properties": {"argv": {"type": "array"}}}),
        }
    }

    fn tool(name: &str, worker: &str, timeout_ms: u64, policy: &str) -> WorkerTool {
        WorkerTool::requiring_approval(definition(name), worker, timeout_ms, policy)
    }

    fn run() -> Run {
        Run {
            id: "run-1".into(),
            thread_id: "thread-1".into(),
            status: RunStatus::Running,
            trigger_type: "user".into(),
            prompt_entry_id: None,
            base_entry_id: None,
            base_seq: 0,
            lease_owner: None,
            lease_expires_at: None,
            wait_kind: None,
            wait_ref: None,
            wait_generation: 0,
            wait_deadline_at: None,
            cancel_requested: false,
            terminal_reason: None,
            terminal_entry_id: None,
            created_at: 1,
            updated_at: 1,
            started_at: Some(1),
            finished_at: None,
        }
    }

    fn invocation(name: &str, arguments: Value) -> ToolInvocation {
        ToolInvocation {
            turn: 1,
            tool_call_id: "call-1".into(),
            tool_name: name.into(),
            arguments,
        }
    }

    fn attempt(result: Option<JobResultRecord>) -> AttemptRecord {
        AttemptRecord {
            job_id: "engine-worker-job".into(),
            attempt_id: "engine-worker-job#e7#a1".into(),
            attempt_no: 1,
            fence_epoch: 7,
            target_worker_id: "worker-alpha".into(),
            tool_name: "echo".into(),
            arguments_json: "{}".into(),
            timeout_ms: 5000,
            state: AttemptState::Terminal,
            start_token: Some(9),
            start_sent: true,
            cancel_requested: false,
            deadline_unix_ms: None,
            terminal: Some(TerminalOutcome::Completed {
                terminal_id: "terminal-1".into(),
            }),
            result,
        }
    }

    #[test]
    fn invalid_static_configurations_are_rejected() {
        assert_eq!(
            WorkerToolBackend::new(handle(), Vec::new()).unwrap_err(),
            WorkerToolConfigError::NoTools
        );
        let empty_name = WorkerTool {
            definition: definition("   "),
            ..tool("ignored", "worker-a", 1, "policy")
        };
        assert_eq!(
            WorkerToolBackend::new(handle(), [empty_name]).unwrap_err(),
            WorkerToolConfigError::EmptyToolName { index: 0 }
        );
        assert_eq!(
            WorkerToolBackend::new(handle(), [tool("echo", " ", 1, "policy")]).unwrap_err(),
            WorkerToolConfigError::EmptyWorkerId {
                name: "echo".into()
            }
        );
        assert_eq!(
            WorkerToolBackend::new(handle(), [tool("echo", "worker-a", 0, "policy")]).unwrap_err(),
            WorkerToolConfigError::ZeroTimeout {
                name: "echo".into()
            }
        );
        assert_eq!(
            WorkerToolBackend::new(handle(), [tool("echo", "worker-a", u64::MAX, "policy")])
                .unwrap_err(),
            WorkerToolConfigError::TimeoutTooLarge {
                name: "echo".into(),
                max_ms: MAX_WORKER_TOOL_TIMEOUT_MS,
            }
        );
        assert!(WorkerToolBackend::new(
            handle(),
            [tool(
                "echo",
                "worker-a",
                MAX_WORKER_TOOL_TIMEOUT_MS + 1,
                "policy"
            )]
        )
        .is_err());
        assert!(WorkerToolBackend::new(
            handle(),
            [tool(
                "echo",
                "worker-a",
                MAX_WORKER_TOOL_TIMEOUT_MS,
                "policy"
            )]
        )
        .is_ok());
        assert_eq!(
            WorkerToolBackend::new(handle(), [tool("echo", "worker-a", 1, " ")]).unwrap_err(),
            WorkerToolConfigError::EmptyPolicyVersion {
                name: "echo".into()
            }
        );
        let duplicate = [
            tool("echo", "worker-a", 1, "policy"),
            tool("echo", "worker-b", 1, "policy"),
        ];
        assert_eq!(
            WorkerToolBackend::new(handle(), duplicate).unwrap_err(),
            WorkerToolConfigError::DuplicateToolName {
                name: "echo".into()
            }
        );
        // A pre-authorized tool has no policy to bind; empty policy is fine.
        assert!(WorkerToolBackend::new(
            handle(),
            [tool("echo", "worker-a", 1, "").without_approval()]
        )
        .is_ok());
        assert_eq!(
            WorkerToolBackend::new(
                handle(),
                [tool("echo", "worker-a", 1, "policy").with_utf8_text_artifacts(0)]
            )
            .unwrap_err(),
            WorkerToolConfigError::ZeroArtifactDeliveryLimit {
                name: "echo".into()
            }
        );
        assert_eq!(
            WorkerToolBackend::new(
                handle(),
                [tool("echo", "worker-a", 1, "policy")
                    .with_utf8_text_artifacts(MAX_WORKER_TEXT_ARTIFACT_BYTES + 1)]
            )
            .unwrap_err(),
            WorkerToolConfigError::ArtifactDeliveryLimitTooLarge {
                name: "echo".into(),
                max_bytes: MAX_WORKER_TEXT_ARTIFACT_BYTES,
            }
        );
        let delivered = WorkerToolBackend::new(
            handle(),
            [tool("echo", "worker-a", 1, "policy")
                .with_utf8_text_artifacts(MAX_WORKER_TEXT_ARTIFACT_BYTES)],
        )
        .unwrap();
        assert_eq!(
            delivered.tool("echo").unwrap().artifact_delivery,
            WorkerArtifactDelivery::Utf8Text {
                max_bytes: MAX_WORKER_TEXT_ARTIFACT_BYTES
            }
        );
        assert_eq!(
            delivered.tool("echo").unwrap().approval,
            WorkerToolApproval::Required,
            "artifact delivery opt-in never disables approval"
        );
    }

    #[tokio::test]
    async fn declarations_are_closed_sorted_and_approval_binds_the_configured_worker() {
        let backend = WorkerToolBackend::new(
            handle(),
            [
                tool("zeta", "worker-z", 5000, "policy-z").without_approval(),
                tool("alpha", "worker-a", 6000, "policy-a"),
            ],
        )
        .unwrap();
        let definitions = backend.definitions(&run()).await.unwrap();
        let names: Vec<_> = definitions.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(names, vec!["alpha", "zeta"]);
        assert_eq!(backend.tool("alpha").unwrap().target_worker_id, "worker-a");
        let required = backend
            .approval_requirement(&run(), &invocation("alpha", json!({})))
            .await
            .unwrap()
            .expect("alpha requires approval");
        assert_eq!(required.worker_id.as_deref(), Some("worker-a"));
        assert_eq!(required.policy_version, "policy-a");
        assert_eq!(required.working_dir, None);
        assert_eq!(required.expires_at, None);
        assert_eq!(
            backend
                .approval_requirement(&run(), &invocation("zeta", json!({})))
                .await
                .unwrap(),
            None
        );
        assert!(backend
            .approval_requirement(&run(), &invocation("not-declared", json!({})))
            .await
            .unwrap_err()
            .contains("not configured"));
    }

    #[tokio::test]
    async fn execute_refuses_undeclared_malformed_and_pre_cancelled_calls_locally() {
        let backend =
            WorkerToolBackend::new(handle(), [tool("echo", "worker-a", 1000, "policy")]).unwrap();
        let cancel = CancelToken::new();
        match backend
            .execute(&invocation("not-declared", json!({})), &cancel)
            .await
        {
            ToolExecutionResult::Failed { message, details } => {
                assert!(message.contains("not configured"));
                assert_eq!(details.unwrap()["enqueued"], false);
            }
            other => panic!("undeclared call returned {other:?}"),
        }
        match backend
            .execute(&invocation("echo", json!(["not-an-object"])), &cancel)
            .await
        {
            ToolExecutionResult::Failed { message, details } => {
                assert!(message.contains("JSON object"));
                assert_eq!(details.unwrap()["enqueued"], false);
            }
            other => panic!("malformed arguments returned {other:?}"),
        }
        cancel.cancel();
        match backend
            .execute(&invocation("echo", json!({})), &cancel)
            .await
        {
            ToolExecutionResult::Cancelled { message, details } => {
                assert!(message.contains("before enqueue"));
                assert_eq!(details.unwrap()["worker_id"], "worker-a");
            }
            other => panic!("pre-cancelled call returned {other:?}"),
        }
    }

    #[tokio::test]
    async fn queued_job_timeout_is_unknown_and_leaves_the_remote_job_nonterminal() {
        let handle = handle();
        let backend = WorkerToolBackend::new(
            handle.clone(),
            [tool("echo", "worker-offline", 90, "policy")],
        )
        .unwrap();
        let result = backend
            .execute(
                &invocation("echo", json!({"argv": ["echo", "hi"]})),
                &CancelToken::new(),
            )
            .await;
        let details = match result {
            ToolExecutionResult::Unknown { message, details } => {
                assert!(message.contains("did not reach a trusted terminal outcome"));
                assert!(message.contains("not retried"));
                details.expect("unknown details")
            }
            other => panic!("queued timeout returned {other:?}"),
        };
        assert_eq!(details["worker_id"], "worker-offline");
        assert_eq!(details["backend_timeout_ms"], 90);
        assert_eq!(details["cancel_requested"], false);
        let job_id = details["job_id"].as_str().expect("job id");
        assert!(job_id.starts_with("engine-worker-"));
        let attempt = handle
            .attempt(job_id)
            .await
            .expect("job was really enqueued");
        assert_eq!(attempt.state, AttemptState::Queued);
        assert!(attempt.terminal.is_none());
        assert!(handle.job_result(job_id).await.is_none());
    }

    #[tokio::test]
    async fn cancellation_of_a_queued_offline_job_does_not_fabricate_cancelled() {
        let handle = handle();
        let backend = Arc::new(
            WorkerToolBackend::new(
                handle.clone(),
                [tool("echo", "worker-offline", 250, "policy")],
            )
            .unwrap(),
        );
        let cancel = CancelToken::new();
        let signal = cancel.clone();
        let worker_backend = backend.clone();
        let task = tokio::spawn(async move {
            worker_backend
                .execute(
                    &invocation("echo", json!({"argv": ["echo", "hi"]})),
                    &cancel,
                )
                .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        signal.cancel();
        let result = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("bounded backend wait")
            .expect("backend task joined");
        let details = match result {
            ToolExecutionResult::Unknown { message, details } => {
                assert!(message.contains("not retried"));
                details.expect("unknown details")
            }
            other => panic!("cancelled queued job returned {other:?}, not confirmed Cancelled"),
        };
        assert_eq!(details["cancel_requested"], true);
        assert_eq!(details["cancel_frame_accepted_before_timeout"], false);
        let job_id = details["job_id"].as_str().expect("job id");
        let attempt = handle
            .attempt(job_id)
            .await
            .expect("queued attempt remains");
        assert_eq!(attempt.state, AttemptState::Queued);
        assert!(!attempt.cancel_requested);
    }

    #[test]
    fn completed_inline_result_becomes_model_text_without_leaking_into_details() {
        let inline_json = "{\"secret_marker\":\"from-inline\",\"ok\":true}";
        let record = JobResultRecord {
            job_id: "engine-worker-job".into(),
            attempt_id: "engine-worker-job#e7#a1".into(),
            attempt_no: 1,
            fence_epoch: 7,
            target_worker_id: "worker-alpha".into(),
            start_token: 9,
            terminal_id: "terminal-1".into(),
            payload: JobResultPayload::InlineJson {
                inline_json: inline_json.into(),
            },
        };
        let out = completed_tool_result(
            &attempt(Some(record.clone())),
            "terminal-1".into(),
            Ok(ResolvedJobResult::InlineJson { record }),
            WorkerArtifactDelivery::MetadataOnly,
        );
        match out {
            ToolExecutionResult::Success { content, details } => {
                assert_eq!(
                    content,
                    vec![ContentBlock::Text {
                        text: inline_json.into()
                    }]
                );
                let details = details.expect("metadata");
                assert_eq!(details["result_kind"], "inline_json");
                assert_eq!(details["content_delivered"], true);
                assert_eq!(details["terminal_id"], "terminal-1");
                assert_eq!(details["worker_id"], "worker-alpha");
                assert!(!details.to_string().contains("secret_marker"));
            }
            other => panic!("inline completed result mapped to {other:?}"),
        }
    }

    #[test]
    fn completed_artifact_result_exposes_verified_metadata_but_never_inlines_bytes() {
        let secret = b"DO_NOT_INLINE_THIS_BINARY_PAYLOAD";
        let record = JobResultRecord {
            job_id: "engine-worker-job".into(),
            attempt_id: "engine-worker-job#e7#a1".into(),
            attempt_no: 1,
            fence_epoch: 7,
            target_worker_id: "worker-alpha".into(),
            start_token: 9,
            terminal_id: "terminal-1".into(),
            payload: JobResultPayload::Artifact {
                artifact_id: "artifact-output".into(),
                size_bytes: secret.len() as u64,
                sha256_hex: "ab".repeat(32),
            },
        };
        let out = completed_tool_result(
            &attempt(Some(record.clone())),
            "terminal-1".into(),
            Ok(ResolvedJobResult::Artifact {
                record,
                content_type: "application/octet-stream".into(),
                bytes: secret.to_vec(),
                upload: ArtifactUploadProvenance {
                    upload_id: "upload-origin".into(),
                    job_id: "older-job".into(),
                    attempt_id: "older-job#e3#a1".into(),
                    attempt_no: 1,
                    fence_epoch: 3,
                },
            }),
            WorkerArtifactDelivery::MetadataOnly,
        );
        match out {
            ToolExecutionResult::Success { content, details } => {
                let [ContentBlock::Text { text }] = content.as_slice() else {
                    panic!("expected one text summary");
                };
                assert!(text.contains("artifact-output"));
                assert!(text.contains("not inlined"));
                assert!(!text.contains("DO_NOT_INLINE"));
                let details = details.expect("metadata");
                assert_eq!(details["result_kind"], "artifact");
                assert_eq!(details["content_delivered"], false);
                assert_eq!(details["artifact"]["artifact_id"], "artifact-output");
                assert_eq!(details["artifact"]["size_bytes"], secret.len());
                assert_eq!(
                    details["artifact"]["content_type"],
                    "application/octet-stream"
                );
                assert_eq!(details["artifact"]["upload"]["job_id"], "older-job");
                assert_eq!(details["artifact"]["upload"]["fence_epoch"], 3);
                assert!(!details.to_string().contains("DO_NOT_INLINE"));
            }
            other => panic!("artifact completed result mapped to {other:?}"),
        }
    }

    #[test]
    fn completed_result_that_cannot_be_verified_is_unknown_not_success() {
        let error = JobResultResolutionError::ArtifactUnavailable {
            job_id: "engine-worker-job".into(),
            artifact_id: "missing".into(),
        };
        let out = completed_tool_result(
            &attempt(None),
            "terminal-1".into(),
            Err(error),
            WorkerArtifactDelivery::Utf8Text { max_bytes: 1024 },
        );
        match out {
            ToolExecutionResult::Unknown { message, details } => {
                assert!(message.contains("could not be verified"));
                assert!(message.contains("missing"));
                assert_eq!(details.unwrap()["terminal_id"], "terminal-1");
            }
            other => panic!("unverifiable result mapped to {other:?}"),
        }
        // Even an explicit text policy cannot turn an unverified Completed
        // result into model content.
    }

    fn resolved_artifact(content_type: &str, bytes: &[u8]) -> ResolvedJobResult {
        let record = JobResultRecord {
            job_id: "engine-worker-job".into(),
            attempt_id: "engine-worker-job#e7#a1".into(),
            attempt_no: 1,
            fence_epoch: 7,
            target_worker_id: "worker-alpha".into(),
            start_token: 9,
            terminal_id: "terminal-1".into(),
            payload: JobResultPayload::Artifact {
                artifact_id: "artifact-text".into(),
                size_bytes: bytes.len() as u64,
                sha256_hex: "ab".repeat(32),
            },
        };
        ResolvedJobResult::Artifact {
            record,
            content_type: content_type.into(),
            bytes: bytes.to_vec(),
            upload: ArtifactUploadProvenance {
                upload_id: "upload-text".into(),
                job_id: "engine-worker-job".into(),
                attempt_id: "engine-worker-job#e7#a1".into(),
                attempt_no: 1,
                fence_epoch: 7,
            },
        }
    }

    fn artifact_output(
        delivery: WorkerArtifactDelivery,
        content_type: &str,
        bytes: &[u8],
    ) -> (Vec<ContentBlock>, Value) {
        match completed_tool_result(
            &attempt(None),
            "terminal-1".into(),
            Ok(resolved_artifact(content_type, bytes)),
            delivery,
        ) {
            ToolExecutionResult::Success { content, details } => {
                (content, details.expect("artifact metadata"))
            }
            other => panic!("verified artifact mapped to {other:?}"),
        }
    }

    fn delivered_text(content: &[ContentBlock], details: &Value) -> String {
        assert_eq!(details["result_kind"], "artifact");
        assert_eq!(details["content_delivered"], true);
        assert_eq!(details["artifact_delivery"], "utf8_text");
        assert!(details.get("artifact_delivery_reason").is_none());
        match content {
            [ContentBlock::Text { text }] => text.clone(),
            other => panic!("delivered artifact must be exactly one text block: {other:?}"),
        }
    }

    #[test]
    fn explicit_utf8_policy_delivers_exact_verified_text_while_default_stays_metadata_only() {
        let body = "SECRET_BODY_MARKER_π\n{\"ok\":true}\n";
        let bytes = body.as_bytes();
        for content_type in [
            "text/plain",
            "text/plain; charset=utf-8",
            "TEXT/CSV; charset=UTF-8",
            "application/json",
            "application/problem+json; charset=utf-8",
            "application/xml",
            "image/svg+xml",
        ] {
            let (content, details) = artifact_output(
                WorkerArtifactDelivery::Utf8Text {
                    max_bytes: bytes.len() as u64,
                },
                content_type,
                bytes,
            );
            assert_eq!(
                content,
                vec![ContentBlock::Text { text: body.into() }],
                "configured UTF-8 delivery is exact for {content_type}"
            );
            assert_eq!(delivered_text(&content, &details), body);
            assert_eq!(details["artifact"]["content_type"], content_type);
            assert_eq!(details["artifact"]["size_bytes"], bytes.len());
            assert_eq!(details["artifact"]["upload"]["upload_id"], "upload-text");
            assert_eq!(details["artifact"]["upload"]["job_id"], "engine-worker-job");
            assert_eq!(details["artifact"]["upload"]["fence_epoch"], 7);
            assert!(
                !details.to_string().contains("SECRET_BODY_MARKER"),
                "delivered bytes stay in model content, never in details"
            );
        }

        // The default and pre-existing constructor meaning is metadata only,
        // even when the verified artifact would be eligible for text delivery.
        let (content, details) =
            artifact_output(WorkerArtifactDelivery::MetadataOnly, "text/plain", bytes);
        assert_eq!(details["content_delivered"], false);
        assert_eq!(details["artifact_delivery"], "metadata_only");
        assert!(details.get("artifact_delivery_reason").is_none());
        match content.as_slice() {
            [ContentBlock::Text { text }] => {
                assert!(text.contains("not inlined"));
                assert!(text.contains("artifact-text"));
                assert!(!text.contains("SECRET_BODY_MARKER"));
            }
            other => panic!("default artifact output changed shape: {other:?}"),
        }
        assert!(
            WorkerTool::requiring_approval(definition("echo"), "worker-alpha", 1, "policy")
                .artifact_delivery
                == WorkerArtifactDelivery::MetadataOnly
        );
    }

    #[test]
    fn text_policy_falls_back_without_truncating_nontext_oversize_or_invalid_utf8() {
        let invalid_utf8 = [b'a', 0xff, b'b'];
        let cases: [(&str, &[u8], u64, &str); 9] = [
            ("text/plain", b"four", 3, "exceeds_configured_limit"),
            (
                "application/octet-stream",
                b"SECRET_BODY_MARKER text-like but not textual",
                1024,
                "content_type_not_textual",
            ),
            (
                "image/png",
                b"SECRET_BODY_MARKER ascii is not an image text policy",
                1024,
                "content_type_not_textual",
            ),
            ("text/plain", &invalid_utf8, 1024, "invalid_utf8"),
            ("application/json", &[0xff], 1024, "invalid_utf8"),
            ("text/", b"text", 1024, "content_type_not_textual"),
            ("+json", b"{}", 1024, "content_type_not_textual"),
            (
                "text/plain extra",
                b"text",
                1024,
                "content_type_not_textual",
            ),
            ("image/foo+xml", b"<x/>", 1024, "content_type_not_textual"),
        ];
        for (content_type, bytes, max_bytes, reason) in cases {
            let (content, details) = artifact_output(
                WorkerArtifactDelivery::Utf8Text { max_bytes },
                content_type,
                bytes,
            );
            assert_eq!(
                details["content_delivered"], false,
                "{content_type}: {reason}"
            );
            assert_eq!(details["artifact_delivery"], "metadata_only_fallback");
            assert_eq!(details["artifact_delivery_reason"], reason);
            assert_eq!(details["artifact"]["size_bytes"], bytes.len());
            match content.as_slice() {
                [ContentBlock::Text { text }] => {
                    assert!(text.contains(reason), "{text}");
                    assert!(text.contains("not truncated or inlined"), "{text}");
                    assert!(!text.contains("SECRET_BODY_MARKER"), "{text}");
                    assert!(
                        !text.contains('\u{fffd}'),
                        "must never decode lossily: {text}"
                    );
                }
                other => panic!("fallback artifact output changed shape: {other:?}"),
            }
            assert!(!details.to_string().contains("SECRET_BODY_MARKER"));
        }
    }

    #[test]
    fn effect_derived_job_ids_are_stable_unique_and_domain_separated() {
        let key = "tool:run-a:1:call-1";
        let expected =
            "engine-worker-5f185b80bff33e5eb8caf39531662df7a6b34bfb3ffd82ad159f68c5abfa15c8";
        let id = WorkerToolBackend::job_id_for_effect(key).expect("non-empty effect key");
        assert_eq!(
            id, expected,
            "stable golden vector for external reconciliation"
        );
        assert_eq!(id.len(), "engine-worker-".len() + 64);
        assert_eq!(
            WorkerToolBackend::job_id_for_effect(key).as_deref(),
            Some(expected)
        );
        assert_ne!(
            WorkerToolBackend::job_id_for_effect("tool:run-a:1:call-2").unwrap(),
            id
        );
        assert_ne!(
            WorkerToolBackend::job_id_for_effect("tool:run-b:1:call-1").unwrap(),
            id
        );
        assert_ne!(
            WorkerToolBackend::job_id_for_effect("tool:run-a:2:call-1").unwrap(),
            id
        );
        assert_ne!(WorkerToolBackend::job_id_for_effect(key).unwrap(), key);
        assert_eq!(WorkerToolBackend::job_id_for_effect(""), None);
        assert_eq!(WorkerToolBackend::job_id_for_effect("  \t\n"), None);
    }

    #[tokio::test]
    async fn execute_for_effect_enqueues_its_derived_id_while_direct_execute_stays_random() {
        let handle = handle();
        let backend = WorkerToolBackend::new(
            handle.clone(),
            [tool("echo", "worker-offline", 30, "policy")],
        )
        .unwrap();
        let call = invocation("echo", json!({"argv": ["echo", "offline"]}));
        let effect_key = "tool:run-deterministic:1:call-1";
        let expected = WorkerToolBackend::job_id_for_effect(effect_key).unwrap();
        let context = ToolExecutionContext {
            run_id: "run-deterministic",
            turn: 1,
            tool_call_id: "call-1",
            effect_key,
        };
        let invalid = ToolExecutionContext {
            effect_key: "   ",
            ..context
        };
        match backend
            .execute_for_effect(&invalid, &call, &CancelToken::new())
            .await
        {
            ToolExecutionResult::Failed { details, .. } => {
                let details = details.expect("invalid effect key details");
                assert_eq!(details["enqueued"], false);
                assert_eq!(handle.attempt(&expected).await, None);
            }
            other => panic!("blank effect key must fail locally, got {other:?}"),
        }

        match backend
            .execute_for_effect(&context, &call, &CancelToken::new())
            .await
        {
            ToolExecutionResult::Unknown { details, .. } => {
                let details = details.expect("timeout diagnostics");
                assert_eq!(details["job_id"], expected);
                let attempt = handle
                    .attempt(&expected)
                    .await
                    .expect("derived id was the id enqueued on the real Brain handle");
                assert_eq!(attempt.state, AttemptState::Queued);
                assert!(attempt.terminal.is_none());
            }
            other => panic!("offline derived job should time out Unknown, got {other:?}"),
        }

        // Existing callers of execute() keep an independent random id; only
        // Engine dispatch through execute_for_effect binds the durable key.
        match backend.execute(&call, &CancelToken::new()).await {
            ToolExecutionResult::Unknown { details, .. } => {
                let details = details.expect("direct timeout diagnostics");
                let random_id = details["job_id"].as_str().expect("direct job id");
                assert!(random_id.starts_with("engine-worker-"));
                assert_ne!(random_id, expected);
                assert!(handle.attempt(random_id).await.is_some());
            }
            other => panic!("direct offline call should time out Unknown, got {other:?}"),
        }
    }
}
