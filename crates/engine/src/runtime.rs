//! Durable Run driver adapting the pure PI-style loop to the V2 engine.
//!
//! The loop remains an in-memory state machine. This driver pins a Run's input
//! watermark, records one durable model attempt before dispatch, commits complete
//! assistant/tool-result messages through `MessageEnd` events, and only then
//! finalizes the Run. A dispatched attempt without an observed terminal event is
//! never retried: its effect and Run become `unknown`.
//!
//! In-flight provider content deltas are mirrored separately as ephemeral,
//! best-effort events on the per-driver in-memory broadcast hub behind
//! [`RunDriver::subscribe_stream`]. They never reach the Thread JSONL, SQLite,
//! the mailbox or staging, are never replayed after a reconnect, and a missing,
//! lagging or slow subscriber never blocks the model task. Committed messages
//! remain the only durable truth.

use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::FutureExt;
use personal_agent_agent_loop::{
    AgentEvent, AgentLoop, CancelToken, ContextError, ContextInput, ContextSource, EventSink,
    LoopError, ModelClient, ModelContext, ModelError, ModelIdentity, ModelRequest, ToolExecutor,
    ToolInvocation, ToolOutcome, ToolPortError, ToolProgressSink,
};
use personal_agent_pi_ai::{
    AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, CancelSignal,
    CompletionRequest, ContentBlock, ErrorReason, Message, Provider, StopReason, ToolCall,
    ToolDefinition, ToolResultMessage, UserMessage,
};
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};

use crate::engine::{sha256_json, Engine};
use crate::error::EngineError;
use crate::model::{
    Approval, ApprovalStatus, EffectAttempt, EffectKind, EffectOutcome, EffectStatus, MessageDraft,
    Run, RunStatus, WaitKind,
};
use crate::thread::{
    now_ms, AssistantMetadata, ContentPart, EntryStatus, MessageEntry, MessageRole,
};
use crate::tools::{ApprovalRequirement, ToolBackend, ToolExecutionContext, ToolExecutionResult};

const DEFAULT_LEASE_MS: i64 = 30_000;

/// Capacity of the bounded in-memory broadcast ring used for ephemeral model
/// deltas. One ring is owned by each [`RunDriver`] (and shared by its clones);
/// a subscriber that falls this far behind observes `RecvError::Lagged` and
/// later sequence gaps instead of slowing the model task down.
pub const RUN_STREAM_CAPACITY: usize = 1024;

/// Kind of one ephemeral in-flight model delta.
///
/// Provider `Start` / `Done` / `Error` events are not deltas; only content
/// block lifecycle and incremental chunk events are mapped. The wire names
/// are snake_case (for example `text_delta`, `tool_call_start`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DeltaKind {
    TextStart,
    TextDelta,
    TextEnd,
    ThinkingStart,
    ThinkingDelta,
    ThinkingEnd,
    ToolCallStart,
    ToolCallDelta,
    ToolCallEnd,
}

/// One ephemeral, best-effort in-flight delta from a live model stream.
///
/// Deltas travel only through the in-memory broadcast hub behind
/// [`RunDriver::subscribe_stream`]. They are never written to the Thread
/// JSONL, SQLite, the mailbox or staging and are never replayed after a
/// reconnect or lag. Stored/committed truth remains the complete assistant
/// message committed on `MessageEnd`.
///
/// Serialized JSON shape (optional fields are omitted):
///
/// ```json
/// {"type":"delta","run_id":"run-1","thread_id":"thread-1","sequence":1,
///  "kind":"text_delta","content_index":0,"delta":"Hel","turn":1,"call":0}
/// ```
///
/// * `sequence` is 1-based per Run and increases by one for every delta
///   published to the hub while a subscriber is attached. A jump means
///   intermediate deltas were lost (broadcast lag or a full SSE queue).
/// * `delta` carries the incremental chunk for `*_delta` kinds only.
/// * `content` carries the complete block text for `text_end`/`thinking_end`.
/// * `tool_call_id` / `tool_name` describe the call on `tool_call_*` kinds;
///   `arguments` carries the complete JSON argument string on `tool_call_end`.
/// * `turn` is the Run-wide 1-based assistant-turn ordinal (present once the
///   loop announced the turn); `call` is the Run-wide 0-based durable model
///   attempt index, matching the `{run_id}:call:{n}` effect key.
///
/// Only assistant-generated output is carried: no request headers, provider
/// credentials or other provider internals become part of an event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunStreamEvent {
    pub run_id: String,
    pub thread_id: String,
    pub sequence: u64,
    pub kind: DeltaKind,
    pub content_index: usize,
    pub delta: Option<String>,
    pub content: Option<String>,
    pub tool_call_id: Option<String>,
    pub tool_name: Option<String>,
    pub arguments: Option<String>,
    pub turn: Option<u32>,
    pub call: Option<u32>,
}

impl Serialize for RunStreamEvent {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("type", "delta")?;
        map.serialize_entry("run_id", &self.run_id)?;
        map.serialize_entry("thread_id", &self.thread_id)?;
        map.serialize_entry("sequence", &self.sequence)?;
        map.serialize_entry("kind", &self.kind)?;
        map.serialize_entry("content_index", &self.content_index)?;
        if let Some(delta) = &self.delta {
            map.serialize_entry("delta", delta)?;
        }
        if let Some(content) = &self.content {
            map.serialize_entry("content", content)?;
        }
        if let Some(tool_call_id) = &self.tool_call_id {
            map.serialize_entry("tool_call_id", tool_call_id)?;
        }
        if let Some(tool_name) = &self.tool_name {
            map.serialize_entry("tool_name", tool_name)?;
        }
        if let Some(arguments) = &self.arguments {
            map.serialize_entry("arguments", arguments)?;
        }
        if let Some(turn) = self.turn {
            map.serialize_entry("turn", &turn)?;
        }
        if let Some(call) = self.call {
            map.serialize_entry("call", &call)?;
        }
        map.end()
    }
}

/// Per-Run broadcast publisher handed to the persisting sink for one drive.
/// Publishing never waits: the sequence lock is held only around the increment
/// and the non-blocking `broadcast::Sender::send`.
#[derive(Clone)]
struct RunStreamPublisher {
    tx: tokio::sync::broadcast::Sender<RunStreamEvent>,
    run_id: String,
    thread_id: String,
    sequence: Arc<Mutex<u64>>,
}

impl RunStreamPublisher {
    #[allow(clippy::too_many_arguments)]
    fn publish(
        &self,
        kind: DeltaKind,
        content_index: usize,
        delta: Option<String>,
        content: Option<String>,
        tool_call_id: Option<String>,
        tool_name: Option<String>,
        arguments: Option<String>,
        turn: Option<u32>,
        call: Option<u32>,
    ) {
        // No subscriber: do not allocate or advance the Run's sequence.
        if self.tx.receiver_count() == 0 {
            return;
        }
        let mut sequence = self.sequence.lock().unwrap_or_else(|e| e.into_inner());
        *sequence += 1;
        let event = RunStreamEvent {
            run_id: self.run_id.clone(),
            thread_id: self.thread_id.clone(),
            sequence: *sequence,
            kind,
            content_index,
            delta,
            content,
            tool_call_id,
            tool_name,
            arguments,
            turn,
            call,
        };
        // Non-blocking: `Err` only means every receiver disappeared between
        // the count above and this send. A lagging/slow receiver never blocks.
        let _ = self.tx.send(event);
    }
}

fn tool_call_fields(
    partial: &AssistantMessage,
    content_index: usize,
) -> (Option<String>, Option<String>) {
    match partial.content.get(content_index) {
        Some(ContentBlock::ToolCall { id, name, .. }) => (Some(id.clone()), Some(name.clone())),
        _ => (None, None),
    }
}

/// Read-only trait-level view used by tests and diagnostics.
pub trait ModelCallCounter {
    fn calls(&self) -> usize;
}

/// A model client backed by a `pi-ai` Provider adapter.
#[derive(Clone)]
pub struct ProviderModelClient {
    provider: Provider,
}

impl ProviderModelClient {
    pub fn new(provider: Provider) -> Self {
        Self { provider }
    }

    pub fn provider(&self) -> &Provider {
        &self.provider
    }
}

#[async_trait]
impl ModelClient for ProviderModelClient {
    async fn stream(
        &self,
        request: ModelRequest,
        cancel: CancelToken,
    ) -> Result<AssistantMessageEventStream, ModelError> {
        let mut completion = CompletionRequest::new(request.messages);
        completion.system = request.system_prompt;
        completion.tools = request.tools;
        let signal = CancelSignal::new();
        if cancel.is_cancelled() {
            signal.cancel();
        } else {
            let bridge = signal.clone();
            tokio::spawn(async move {
                cancel.cancelled().await;
                bridge.cancel();
            });
        }
        completion.cancel = Some(signal);
        // Provider converts all request/auth/protocol failures into a terminal
        // stream Error event. The durable wrapper observes that event and maps it
        // to Failed/Cancelled/Unknown; it never retries.
        Ok(self.provider.stream(completion))
    }

    fn model_identity(&self) -> ModelIdentity {
        let model = self.provider.model();
        ModelIdentity {
            api: model.api.as_str().to_string(),
            provider: model.provider.clone(),
            model: model.id.clone(),
        }
    }
}

#[derive(Clone)]
struct StaticContext {
    system_prompt: Option<String>,
}

#[async_trait]
impl ContextSource for StaticContext {
    async fn build_context(
        &self,
        input: ContextInput,
        _cancel: CancelToken,
    ) -> Result<ModelContext, ContextError> {
        Ok(ModelContext {
            system_prompt: self.system_prompt.clone(),
            messages: input.messages,
        })
    }
}

/// This first V2 integration deliberately exposes no built-in tools. Worker and
/// approval tools are added behind the gateway once their durable dispatch
/// protocol is available.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoTools;

#[async_trait]
impl ToolExecutor for NoTools {
    async fn definitions(
        &self,
        _cancel: &CancelToken,
    ) -> Result<Vec<personal_agent_pi_ai::ToolDefinition>, ToolPortError> {
        Ok(Vec::new())
    }

    async fn execute(
        &self,
        call: ToolInvocation,
        _progress: ToolProgressSink,
        _cancel: CancelToken,
    ) -> ToolOutcome {
        ToolOutcome::Failed {
            message: format!(
                "tool '{}' is not available in the text-only V2 runtime",
                call.tool_name
            ),
            details: None,
        }
    }
}

#[derive(Debug, Clone)]
struct RecordedCall {
    attempt_id: String,
    outcome: Option<EffectOutcome>,
    result_hash: Option<String>,
    error_code: Option<String>,
}

/// Tracks every tool task spawned for one Run so final effect review waits for
/// durable settlement even when loop cancellation dropped the awaiting future.
#[derive(Debug, Default)]
struct ToolTaskTracker {
    handles: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl ToolTaskTracker {
    fn push(&self, handle: tokio::task::JoinHandle<()>) {
        self.handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(handle);
    }

    async fn wait(&self) {
        let handles: Vec<_> =
            std::mem::take(&mut *self.handles.lock().unwrap_or_else(|e| e.into_inner()));
        for handle in handles {
            let _ = handle.await;
        }
    }
}

/// Every-Run tool gateway. It turns one loop tool call into a durable Tool
/// effect before invoking the injected backend, and converts the backend result
/// back into both an effect outcome and a loop-facing outcome. The backend is
/// never called unless this attempt prepared the effect as `Prepared` and then
/// marked it `Dispatched`; a pre-existing effect of any other status is refused
/// instead of replayed.
pub(crate) struct GatewayToolExecutor {
    engine: Engine,
    run: Run,
    backend: Arc<dyn ToolBackend>,
    tracker: Arc<ToolTaskTracker>,
    /// Number of already-recorded model attempts when this memory loop started.
    /// The loop restarts turn numbers at 1 for every continuation, so the
    /// gateway rebases them onto a Run-wide, 1-based assistant-turn ordinal to
    /// keep effect keys and approval payload hashes stable across restarts.
    turn_offset: u32,
    halt: Arc<HaltState>,
    /// Approval preflight is executed at most once per assistant turn before
    /// any call of that turn is dispatched. The async mutex also orders the
    /// first calls of a parallel tool group.
    preflight: tokio::sync::Mutex<PreflightState>,
}

/// Shared between the gateway executor and the persisting event sink.
#[derive(Default)]
struct HaltState {
    /// Set before the in-memory loop token is cancelled because the gateway
    /// parked the Run on approval. Once set, the sink drops every later
    /// in-memory message commit: the loop's synthetic cancelled tool result is
    /// never written to the Thread JSONL.
    halted: AtomicBool,
    /// A hard failure while parking (for example the lease was lost). The
    /// driver turns this into a failed Run instead of leaving it running.
    failure: Mutex<Option<String>>,
}

impl HaltState {
    fn is_halted(&self) -> bool {
        self.halted.load(Ordering::SeqCst)
    }

    fn set_failure(&self, message: String) {
        let mut slot = self.failure.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_none() {
            *slot = Some(message);
        }
    }

    fn failure(&self) -> Option<String> {
        self.failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

#[derive(Default)]
struct PreflightState {
    /// Absolute assistant turn whose calls were already preflighted.
    checked_turn: Option<u32>,
    /// Per-call policy failures discovered during that preflight. They are
    /// returned to the loop as real error tool results (fail closed, no
    /// dispatch) rather than synthesizing messages in the driver.
    policy_failures: HashMap<String, String>,
}

enum PreflightVerdict {
    Proceed,
    Failed(String),
    Halted,
}

impl GatewayToolExecutor {
    fn new(
        engine: Engine,
        run: Run,
        backend: Arc<dyn ToolBackend>,
        tracker: Arc<ToolTaskTracker>,
        turn_offset: u32,
        halt: Arc<HaltState>,
    ) -> Self {
        Self {
            engine,
            run,
            backend,
            tracker,
            turn_offset,
            halt,
            preflight: tokio::sync::Mutex::new(PreflightState::default()),
        }
    }

    fn halted_outcome(&self, tool_name: &str) -> ToolOutcome {
        ToolOutcome::Cancelled {
            message: format!(
                "tool '{tool_name}' was not executed because its approval is still pending"
            ),
            details: None,
        }
    }

    /// Stop this in-memory loop without committing any tool result. The Run is
    /// already durably Waiting (or cancellation is racing); the driver decides
    /// the real outcome from committed state.
    fn halt(&self, cancel: &CancelToken, failure: Option<String>) {
        if let Some(message) = failure {
            self.halt.set_failure(message);
        }
        self.halt.halted.store(true, Ordering::SeqCst);
        cancel.cancel();
    }

    /// Durably park the leased Run on approval and halt the memory loop.
    async fn park_for_approvals(
        &self,
        first: &Approval,
        deadline: Option<i64>,
        cancel: &CancelToken,
    ) -> PreflightVerdict {
        let Some(owner) = self.run.lease_owner.clone() else {
            self.halt(
                cancel,
                Some(format!(
                    "run {} has no lease owner; cannot wait for approval",
                    self.run.id
                )),
            );
            return PreflightVerdict::Halted;
        };
        match self
            .engine
            .wait_run(
                &self.run.id,
                &owner,
                WaitKind::Approval,
                Some(&first.id),
                deadline,
            )
            .await
        {
            Ok(_) => {
                self.halt(cancel, None);
                PreflightVerdict::Halted
            }
            Err(error) => {
                self.halt(
                    cancel,
                    Some(format!(
                        "could not park run {} waiting for approval {}: {error}",
                        self.run.id, first.id
                    )),
                );
                PreflightVerdict::Halted
            }
        }
    }

    /// Approval preflight for one whole assistant turn. Every call of the turn
    /// is evaluated before ANY call executes. If any call needs an approval,
    /// all required approval rows are created (or, defensively, an already
    /// existing row is waited on) and the Run is parked before dispatch.
    async fn preflight_turn(
        &self,
        state: &mut PreflightState,
        current: &ToolInvocation,
        cancel: &CancelToken,
    ) -> PreflightVerdict {
        let (turn, pending) = match pending_tool_calls(&self.engine, &self.run).await {
            Ok(value) => value,
            Err(error) => {
                return PreflightVerdict::Failed(format!(
                    "approval preflight for tool '{}' could not load committed history: {error}",
                    current.tool_name
                ));
            }
        };
        if pending.is_empty() {
            state.checked_turn = Some(turn);
            state.policy_failures.clear();
            return PreflightVerdict::Proceed;
        }
        let approvals = match self.engine.approvals_for_run(&self.run.id).await {
            Ok(approvals) => approvals,
            Err(error) => {
                return PreflightVerdict::Failed(format!(
                    "approval preflight for tool '{}' could not load approvals: {error}",
                    current.tool_name
                ));
            }
        };
        let by_id: HashMap<&str, &Approval> = approvals
            .iter()
            .map(|approval| (approval.tool_call_id.as_str(), approval))
            .collect();
        // A call with an existing approval row is owned by RunDriver's resume
        // path; the live loop never dispatches it. If one is seen here anyway
        // (for example an operator raced the parked Run), wait again instead of
        // executing: resume_waiting re-validates the binding.
        let existing: Vec<&Approval> = pending
            .iter()
            .filter_map(|call| by_id.get(call.call_id.as_str()).copied())
            .collect();
        if let Some(first) = existing.first() {
            let deadline = existing.iter().filter_map(|a| a.expires_at).min();
            return self.park_for_approvals(first, deadline, cancel).await;
        }
        let mut policy_failures: HashMap<String, String> = HashMap::new();
        let mut wait_rows: Vec<Approval> = Vec::new();
        let now = now_ms();
        for pending_call in &pending {
            let invocation = pending_call.invocation();
            let evaluated =
                AssertUnwindSafe(self.backend.approval_requirement(&self.run, &invocation))
                    .catch_unwind()
                    .await;
            let requirement = match evaluated {
                Ok(Ok(requirement)) => requirement,
                Ok(Err(message)) => {
                    policy_failures.insert(
                        pending_call.call_id.clone(),
                        format!(
                            "approval policy check failed for tool '{}': {message}",
                            pending_call.name
                        ),
                    );
                    continue;
                }
                Err(_) => {
                    policy_failures.insert(
                        pending_call.call_id.clone(),
                        format!(
                            "approval policy check panicked for tool '{}'",
                            pending_call.name
                        ),
                    );
                    continue;
                }
            };
            let Some(requirement) = requirement else {
                continue;
            };
            if requirement
                .expires_at
                .is_some_and(|deadline| deadline <= now)
            {
                policy_failures.insert(
                    pending_call.call_id.clone(),
                    format!(
                        "approval for tool '{}' expired before it could be requested",
                        pending_call.name
                    ),
                );
                continue;
            }
            let hash = match sha256_json(&invocation) {
                Ok(hash) => hash,
                Err(error) => {
                    policy_failures.insert(
                        pending_call.call_id.clone(),
                        format!(
                            "could not hash the invocation of tool '{}' for approval: {error}",
                            pending_call.name
                        ),
                    );
                    continue;
                }
            };
            match self
                .engine
                .request_approval(
                    &self.run.id,
                    &pending_call.call_id,
                    &pending_call.name,
                    requirement.worker_id.as_deref(),
                    requirement.working_dir.as_deref(),
                    &hash,
                    &requirement.policy_version,
                    requirement.expires_at,
                )
                .await
            {
                Ok(approval) => wait_rows.push(approval),
                Err(error) => {
                    policy_failures.insert(
                        pending_call.call_id.clone(),
                        format!(
                            "could not request approval for tool '{}': {error}",
                            pending_call.name
                        ),
                    );
                }
            }
        }
        if let Some(first) = wait_rows.first() {
            let deadline = wait_rows.iter().filter_map(|a| a.expires_at).min();
            return self.park_for_approvals(first, deadline, cancel).await;
        }
        state.checked_turn = Some(turn);
        if let Some(message) = policy_failures.get(&current.tool_call_id).cloned() {
            // This is the first call of the turn: fail it closed immediately
            // instead of leaving the policy failure for a later call to read.
            state.policy_failures = policy_failures;
            return PreflightVerdict::Failed(message);
        }
        state.policy_failures = policy_failures;
        PreflightVerdict::Proceed
    }
}

#[async_trait]
impl ToolExecutor for GatewayToolExecutor {
    async fn definitions(
        &self,
        _cancel: &CancelToken,
    ) -> Result<Vec<ToolDefinition>, ToolPortError> {
        // A failing or panicking definitions port fails turn setup before any
        // tool is dispatched; it can never cause a tool call to be replayed.
        match AssertUnwindSafe(self.backend.definitions(&self.run))
            .catch_unwind()
            .await
        {
            Ok(Ok(definitions)) => Ok(definitions),
            Ok(Err(message)) => Err(ToolPortError { message }),
            Err(_) => Err(ToolPortError {
                message: format!("tool definitions panicked for run {}", self.run.id),
            }),
        }
    }

    async fn execute(
        &self,
        call: ToolInvocation,
        _progress: ToolProgressSink,
        cancel: CancelToken,
    ) -> ToolOutcome {
        // Rebase the loop-local turn onto the Run-wide absolute turn.
        let call = ToolInvocation {
            turn: self.turn_offset.saturating_add(call.turn),
            ..call
        };
        let tool_name = call.tool_name.clone();
        if self.halt.is_halted() || cancel.is_cancelled() {
            return self.halted_outcome(&tool_name);
        }
        let verdict = {
            let mut state = self.preflight.lock().await;
            if self.halt.is_halted() || cancel.is_cancelled() {
                PreflightVerdict::Halted
            } else if state.checked_turn == Some(call.turn) {
                match state.policy_failures.get(&call.tool_call_id) {
                    Some(message) => PreflightVerdict::Failed(message.clone()),
                    None => PreflightVerdict::Proceed,
                }
            } else {
                self.preflight_turn(&mut state, &call, &cancel).await
            }
        };
        match verdict {
            PreflightVerdict::Halted => return self.halted_outcome(&tool_name),
            PreflightVerdict::Failed(message) => {
                return ToolOutcome::Failed {
                    message,
                    details: None,
                };
            }
            PreflightVerdict::Proceed => {}
        }
        if self.halt.is_halted() || cancel.is_cancelled() {
            return self.halted_outcome(&tool_name);
        }
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let engine = self.engine.clone();
        let run_id = self.run.id.clone();
        let backend = Arc::clone(&self.backend);
        // The loop's cancellation select drops this future when cancellation
        // races an in-flight call. The invocation and its durable settlement
        // therefore run in a task tracked by the driver: a backend that still
        // returns an outcome (for example Success after cancel was requested)
        // has that real outcome recorded as the effect, and the driver waits
        // for the settlement before it reviews effects and finalizes the Run.
        let task = tokio::spawn(async move {
            let outcome = execute_and_settle_tool(&engine, &run_id, backend, call, cancel).await;
            let _ = sender.send(outcome);
        });
        self.tracker.push(task);
        match receiver.await {
            Ok(outcome) => outcome,
            Err(_) => ToolOutcome::Unknown {
                message: format!(
                    "tool '{tool_name}' execution task ended without reporting an outcome"
                ),
                details: None,
            },
        }
    }
}

/// Prepare, dispatch, execute once, settle, and map one tool invocation. Runs in
/// its own task (see [`GatewayToolExecutor::execute`]) so loop cancellation
/// cannot drop the effect settlement between dispatch and finish.
async fn execute_and_settle_tool(
    engine: &Engine,
    run_id: &str,
    backend: Arc<dyn ToolBackend>,
    call: ToolInvocation,
    cancel: CancelToken,
) -> ToolOutcome {
    // The turn and call id keep calls distinct across turns of one Run and
    // across multiple calls in one assistant message. The Run id scopes
    // idempotency to this Run even when providers reuse call ids.
    let key = tool_effect_key(run_id, call.turn, &call.tool_call_id);
    let payload_hash = match sha256_json(&call) {
        Ok(hash) => hash,
        Err(error) => {
            return ToolOutcome::Unknown {
                message: format!(
                    "tool '{}' was not executed: could not hash its invocation: {error}",
                    call.tool_name
                ),
                details: None,
            }
        }
    };
    let effect = match engine
        .prepare_effect(
            run_id,
            EffectKind::Tool,
            &key,
            Some(&call.tool_name),
            &payload_hash,
        )
        .await
    {
        Ok(effect) => effect,
        Err(error) => {
            let message = format!(
                "tool '{}' was not executed: could not record its effect: {error}",
                call.tool_name
            );
            // Cancellation may have been requested durably before the token
            // was signalled (or by another control-plane caller); do not turn
            // that refusal into an Unknown run outcome.
            let cancel_requested = cancel.is_cancelled()
                || engine
                    .get_run(run_id)
                    .await
                    .map(|run| run.cancel_requested)
                    .unwrap_or(false);
            return if cancel_requested {
                ToolOutcome::Cancelled {
                    message,
                    details: None,
                }
            } else {
                ToolOutcome::Unknown {
                    message,
                    details: None,
                }
            };
        }
    };
    if effect.status != EffectStatus::Prepared {
        // Any previous attempt (dispatched, succeeded, failed, unknown or
        // cancelled) is authoritative. Reject the replay without touching
        // the existing effect and without calling the backend.
        return ToolOutcome::Unknown {
            message: format!(
                "tool '{}' ({key}) already exists as {:?}; refusing to replay it",
                call.tool_name, effect.status
            ),
            details: None,
        };
    }
    if let Err(error) = engine.mark_effect_dispatched(&effect.id, 0).await {
        // The dispatch boundary was not crossed: settle the prepared effect
        // as cancelled and never call the backend.
        let _ = engine
            .finish_effect(
                &effect.id,
                EffectOutcome::Cancelled,
                None,
                Some("dispatch_refused"),
            )
            .await;
        return ToolOutcome::Cancelled {
            message: format!("tool '{}' was not dispatched: {error}", call.tool_name),
            details: None,
        };
    }
    // Only after the effect is durably dispatched: at most one backend call.
    // The stable effect key is available to backends even if this call returns
    // no result (crash, timeout, Unknown), enabling deterministic external job
    // identities for later operator reconciliation without replaying the call.
    let context = ToolExecutionContext {
        run_id,
        turn: call.turn,
        tool_call_id: &call.tool_call_id,
        effect_key: &key,
    };
    let executed = AssertUnwindSafe(backend.execute_for_effect(&context, &call, &cancel))
        .catch_unwind()
        .await;
    let result = match executed {
        Ok(result) => result,
        Err(_) => ToolExecutionResult::Unknown {
            message: format!(
                "tool '{}' panicked after dispatch; its outcome is unknown",
                call.tool_name
            ),
            details: None,
        },
    };
    // The backend's return value is authoritative for the effect even if
    // cancellation arrived meanwhile: a Success that raced cancel is still
    // recorded as Succeeded; the loop itself settles the Run as Cancelled.
    let (effect_outcome, result_hash, error_code, outcome) = match result {
        ToolExecutionResult::Success { content, details } => {
            let hash = sha256_json(&serde_json::json!({
                "content": &content,
                "details": &details,
            }))
            .ok();
            (
                EffectOutcome::Succeeded,
                hash,
                None,
                ToolOutcome::Success { content, details },
            )
        }
        ToolExecutionResult::Failed { message, details } => (
            EffectOutcome::Failed,
            None,
            Some("tool_failed"),
            ToolOutcome::Failed { message, details },
        ),
        ToolExecutionResult::Unknown { message, details } => (
            EffectOutcome::Unknown,
            None,
            Some("tool_outcome_unknown"),
            ToolOutcome::Unknown { message, details },
        ),
        ToolExecutionResult::Cancelled { message, details } => (
            EffectOutcome::Cancelled,
            None,
            Some("tool_cancelled"),
            ToolOutcome::Cancelled { message, details },
        ),
    };
    if let Err(error) = engine
        .finish_effect(
            &effect.id,
            effect_outcome,
            result_hash.as_deref(),
            error_code,
        )
        .await
    {
        // The call was executed but its outcome could not be durably
        // settled; the driver's review settles the effect conservatively.
        return ToolOutcome::Unknown {
            message: format!(
                "tool '{}' finished as {:?} but its effect could not be recorded: {error}",
                call.tool_name, effect_outcome
            ),
            details: None,
        };
    }
    outcome
}
/// One committed assistant tool call of this Run that has no committed tool
/// result yet.
#[derive(Debug, Clone)]
struct PendingToolCall {
    /// Run-wide, 1-based assistant-turn ordinal.
    turn: u32,
    call_id: String,
    name: String,
    arguments: serde_json::Value,
}

impl PendingToolCall {
    fn invocation(&self) -> ToolInvocation {
        ToolInvocation {
            turn: self.turn,
            tool_call_id: self.call_id.clone(),
            tool_name: self.name.clone(),
            arguments: self.arguments.clone(),
        }
    }

    fn tool_call(&self) -> ToolCall {
        ToolCall {
            id: self.call_id.clone(),
            name: self.name.clone(),
            arguments: self.arguments.clone(),
        }
    }
}

/// Raw committed tool-call payload while rebuilding pending calls.
type CommittedToolCall = (String, String, serde_json::Value);

/// Effect idempotency key for a tool call. The turn is the Run-wide absolute
/// assistant-turn ordinal so a restarted loop cannot collide with an earlier
/// segment's tool calls that happen to reuse a provider call id.
fn tool_effect_key(run_id: &str, turn: u32, tool_call_id: &str) -> String {
    format!("tool:{run_id}:{turn}:{tool_call_id}")
}

/// Rebuild the still-unresolved tool calls of this Run from committed Thread
/// JSONL. The last committed assistant message with tool calls is authoritative;
/// its calls are matched to later committed tool results by id (in order, so
/// duplicate call ids are handled). A result appended by the driver for a
/// partial approval decision therefore removes exactly that call from the
/// pending set. Returns the absolute turn ordinal of that assistant message.
async fn pending_tool_calls(
    engine: &Engine,
    run: &Run,
) -> Result<(u32, Vec<PendingToolCall>), EngineError> {
    let entries = engine.read_thread_messages(&run.thread_id).await?;
    let own: Vec<&MessageEntry> = entries
        .iter()
        .filter(|entry| entry.run_id.as_deref() == Some(run.id.as_str()))
        .collect();
    let mut assistant_turn: u32 = 0;
    let mut last_calls: Option<(u32, Vec<CommittedToolCall>)> = None;
    for entry in &own {
        if entry.role != MessageRole::Assistant || entry.status != EntryStatus::Complete {
            continue;
        }
        assistant_turn = assistant_turn.saturating_add(1);
        let calls: Vec<CommittedToolCall> = entry
            .content
            .iter()
            .filter_map(|part| match part {
                ContentPart::ToolCall {
                    id,
                    name,
                    arguments,
                } => Some((id.clone(), name.clone(), arguments.clone())),
                _ => None,
            })
            .collect();
        if !calls.is_empty() {
            last_calls = Some((assistant_turn, calls));
        }
    }
    let Some((turn, calls)) = last_calls else {
        return Ok((assistant_turn, Vec::new()));
    };
    let mut committed_results: HashMap<String, usize> = HashMap::new();
    for entry in &own {
        for part in &entry.content {
            if let ContentPart::ToolResult { tool_call_id, .. } = part {
                *committed_results.entry(tool_call_id.clone()).or_default() += 1;
            }
        }
    }
    let mut pending = Vec::new();
    for (call_id, name, arguments) in calls {
        let remaining = committed_results.entry(call_id.clone()).or_default();
        if *remaining > 0 {
            *remaining -= 1;
            continue;
        }
        pending.push(PendingToolCall {
            turn,
            call_id,
            name,
            arguments,
        });
    }
    Ok((turn, pending))
}

#[derive(Debug, Default)]
struct Tracker {
    next_call: std::sync::atomic::AtomicU32,
    turn_calls: Mutex<HashMap<u32, u32>>,
    calls: Mutex<HashMap<u32, RecordedCall>>,
}

impl Tracker {
    fn new(first_call: u32) -> Self {
        Self {
            next_call: std::sync::atomic::AtomicU32::new(first_call),
            ..Self::default()
        }
    }

    fn allocate_call(&self) -> u32 {
        self.next_call
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    }

    fn bind_turn(&self, turn: u32, call_no: u32) {
        self.turn_calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(turn, call_no);
    }

    fn call_for_turn(&self, turn: u32) -> Option<u32> {
        self.turn_calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&turn)
            .copied()
    }

    fn record(&self, call_no: u32, attempt_id: &str) {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).insert(
            call_no,
            RecordedCall {
                attempt_id: attempt_id.to_string(),
                outcome: None,
                result_hash: None,
                error_code: None,
            },
        );
    }

    fn note_outcome_for_call(
        &self,
        call_no: u32,
        outcome: EffectOutcome,
        result_hash: Option<String>,
        error_code: Option<String>,
    ) {
        if let Some(call) = self
            .calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&call_no)
        {
            if call.outcome.is_none() {
                call.outcome = Some(outcome);
                call.result_hash = result_hash;
                call.error_code = error_code;
            }
        }
    }

    fn note_turn_event(&self, turn: u32, event: &AssistantMessageEvent) {
        let Some(call_no) = self
            .turn_calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&turn)
            .copied()
        else {
            return;
        };
        match event {
            AssistantMessageEvent::Done { message, .. } => {
                let hash = sha256_json(message).ok();
                self.note_outcome_for_call(call_no, EffectOutcome::Succeeded, hash, None);
            }
            AssistantMessageEvent::Error { reason, error, .. } => {
                let (outcome, code) = match reason {
                    ErrorReason::Aborted => (EffectOutcome::Cancelled, "model_aborted".to_string()),
                    ErrorReason::Error => (
                        EffectOutcome::Failed,
                        truncate_code(error.error_message.as_deref().unwrap_or("model_error")),
                    ),
                };
                self.note_outcome_for_call(call_no, outcome, None, Some(code));
            }
            _ => {}
        }
    }

    fn calls(&self) -> Vec<(u32, RecordedCall)> {
        let mut rows: Vec<_> = self
            .calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        rows.sort_by_key(|(k, _)| *k);
        rows
    }
}

fn truncate_code(error: &str) -> String {
    let mut text: String = error.chars().take(256).collect();
    if text.len() > 1024 {
        while text.len() > 1024 {
            let _ = text.pop();
        }
    }
    text
}

#[derive(Clone)]
struct DurableModelClient {
    engine: Engine,
    inner: Arc<dyn ModelClient>,
    run_id: String,
    tracker: Arc<Tracker>,
}

#[async_trait]
impl ModelClient for DurableModelClient {
    async fn stream(
        &self,
        request: ModelRequest,
        cancel: CancelToken,
    ) -> Result<AssistantMessageEventStream, ModelError> {
        let call_no = self.tracker.allocate_call();
        let key = format!("{}:call:{call_no}", self.run_id);
        let hash = sha256_json(&request)
            .map_err(|e| ModelError::new(format!("serialize model request: {e}")))?;
        let identity = self.inner.model_identity();
        let target = if identity.provider.is_empty() && identity.model.is_empty() {
            None
        } else {
            Some(format!(
                "{}/{}/{}",
                identity.api, identity.provider, identity.model
            ))
        };
        let effect = self
            .engine
            .prepare_effect(
                &self.run_id,
                EffectKind::Model,
                &key,
                target.as_deref(),
                &hash,
            )
            .await
            .map_err(|e| ModelError::new(format!("record model attempt: {e}")))?;
        if effect.status != EffectStatus::Prepared {
            return Err(ModelError::new(format!(
                "model attempt {key} already exists as {:?}; refusing to replay it",
                effect.status
            )));
        }
        if let Err(error) = self.engine.mark_effect_dispatched(&effect.id, 0).await {
            let _ = self
                .engine
                .finish_effect(
                    &effect.id,
                    EffectOutcome::Cancelled,
                    None,
                    Some("dispatch_refused"),
                )
                .await;
            return Err(ModelError::new(format!("dispatch model attempt: {error}")));
        }
        self.tracker.record(call_no, &effect.id);
        self.tracker.bind_turn(request.turn, call_no);
        match self.inner.stream(request, cancel).await {
            Ok(stream) => Ok(stream),
            Err(error) => {
                // The request was already marked dispatched. A synchronous
                // failure after that boundary cannot prove it was not processed.
                self.tracker.note_outcome_for_call(
                    call_no,
                    EffectOutcome::Unknown,
                    None,
                    Some("model_dispatch_error".into()),
                );
                Err(error)
            }
        }
    }

    fn model_identity(&self) -> ModelIdentity {
        self.inner.model_identity()
    }
}

#[derive(Clone)]
struct PersistingSink {
    engine: Engine,
    run_id: String,
    /// Durable model attempts recorded before this drive started. Added to
    /// the loop-local 1-based turn so ephemeral `turn` fields stay Run-wide.
    turn_base: u32,
    /// Memory-only delta outlet; never used for durable writes.
    stream: RunStreamPublisher,
    cancel: CancelToken,
    tracker: Arc<Tracker>,
    current_turn: Arc<Mutex<u32>>,
    error: Arc<Mutex<Option<String>>>,
    /// Shared with the gateway: once the Run is parked on approval, the loop's
    /// synthetic cancelled/error results for that turn are never committed.
    halt: Arc<HaltState>,
}

impl PersistingSink {
    fn fail(&self, error: impl Into<String>) {
        let text = error.into();
        let mut slot = self.error.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_none() {
            *slot = Some(text);
        }
        drop(slot);
        self.cancel.cancel();
    }

    /// Forward one live provider streaming event as an ephemeral delta.
    ///
    /// Only assistant-generated content and call metadata cross this boundary;
    /// request content, provider credentials and transport details never do.
    /// Publishing is non-blocking, so a missing, lagging or disappeared
    /// subscriber can never delay or fail the model task, and nothing here
    /// touches the Engine, the Thread JSONL or staging.
    fn publish_delta(&self, loop_turn: u32, event: &AssistantMessageEvent) {
        let turn = (loop_turn > 0).then(|| self.turn_base.saturating_add(loop_turn));
        let call = if loop_turn > 0 {
            self.tracker.call_for_turn(loop_turn)
        } else {
            None
        };
        let (kind, content_index, delta, content, tool_call_id, tool_name, arguments) = match event
        {
            AssistantMessageEvent::TextStart { content_index, .. } => (
                DeltaKind::TextStart,
                *content_index,
                None,
                None,
                None,
                None,
                None,
            ),
            AssistantMessageEvent::TextDelta {
                content_index,
                delta,
                ..
            } => (
                DeltaKind::TextDelta,
                *content_index,
                Some(delta.clone()),
                None,
                None,
                None,
                None,
            ),
            AssistantMessageEvent::TextEnd {
                content_index,
                content,
                ..
            } => (
                DeltaKind::TextEnd,
                *content_index,
                None,
                Some(content.clone()),
                None,
                None,
                None,
            ),
            AssistantMessageEvent::ThinkingStart { content_index, .. } => (
                DeltaKind::ThinkingStart,
                *content_index,
                None,
                None,
                None,
                None,
                None,
            ),
            AssistantMessageEvent::ThinkingDelta {
                content_index,
                delta,
                ..
            } => (
                DeltaKind::ThinkingDelta,
                *content_index,
                Some(delta.clone()),
                None,
                None,
                None,
                None,
            ),
            AssistantMessageEvent::ThinkingEnd {
                content_index,
                content,
                ..
            } => (
                DeltaKind::ThinkingEnd,
                *content_index,
                None,
                Some(content.clone()),
                None,
                None,
                None,
            ),
            AssistantMessageEvent::ToolCallStart {
                content_index,
                partial,
            } => {
                let (tool_call_id, tool_name) = tool_call_fields(partial, *content_index);
                (
                    DeltaKind::ToolCallStart,
                    *content_index,
                    None,
                    None,
                    tool_call_id,
                    tool_name,
                    None,
                )
            }
            AssistantMessageEvent::ToolCallDelta {
                content_index,
                delta,
                partial,
            } => {
                let (tool_call_id, tool_name) = tool_call_fields(partial, *content_index);
                (
                    DeltaKind::ToolCallDelta,
                    *content_index,
                    Some(delta.clone()),
                    None,
                    tool_call_id,
                    tool_name,
                    None,
                )
            }
            AssistantMessageEvent::ToolCallEnd {
                content_index,
                tool_call,
                ..
            } => (
                DeltaKind::ToolCallEnd,
                *content_index,
                None,
                None,
                Some(tool_call.id.clone()),
                Some(tool_call.name.clone()),
                Some(tool_call.arguments.to_string()),
            ),
            // Lifecycle and terminal provider events are not deltas: the
            // committed message and its run are reported durably instead.
            AssistantMessageEvent::Start { .. }
            | AssistantMessageEvent::Done { .. }
            | AssistantMessageEvent::Error { .. } => return,
        };
        self.stream.publish(
            kind,
            content_index,
            delta,
            content,
            tool_call_id,
            tool_name,
            arguments,
            turn,
            call,
        );
    }
}

#[async_trait]
impl EventSink for PersistingSink {
    async fn emit(&self, event: &AgentEvent) {
        match event {
            AgentEvent::TurnStart { turn } => {
                *self.current_turn.lock().unwrap_or_else(|e| e.into_inner()) = *turn;
            }
            AgentEvent::MessageUpdate { event } => {
                let turn = *self.current_turn.lock().unwrap_or_else(|e| e.into_inner());
                self.tracker.note_turn_event(turn, event);
                self.publish_delta(turn, event);
            }
            AgentEvent::MessageEnd { message } => {
                if self.halt.is_halted() {
                    // The gateway parked the Run on approval (or lost its
                    // lease/cancelled while doing so). Nothing after that
                    // point in this in-memory loop is a committed message.
                    return;
                }
                if self
                    .error
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_some()
                {
                    return;
                }
                let draft = match message_to_draft(&self.run_id, message) {
                    Ok(draft) => draft,
                    Err(error) => {
                        self.fail(format!("encode committed message: {error}"));
                        return;
                    }
                };
                let thread_id = match self.engine.get_run(&self.run_id).await {
                    Ok(run) => run.thread_id,
                    Err(error) => {
                        self.fail(format!("load run for message commit: {error}"));
                        return;
                    }
                };
                if let Err(error) = self.engine.append_message(&thread_id, draft).await {
                    self.fail(format!("persist committed message: {error}"));
                }
            }
            _ => {}
        }
    }
}

#[derive(Debug, Clone)]
pub struct DriveOutcome {
    pub run_id: String,
    pub thread_id: String,
    pub run: Run,
    pub model_calls: usize,
    pub loop_status: Option<String>,
    pub error: Option<String>,
}

/// Owns one driver identity and the in-memory cancel tokens for Runs it claimed.
#[derive(Clone)]
pub struct RunDriver {
    engine: Engine,
    model: Arc<dyn ModelClient>,
    tools: Arc<dyn ToolBackend>,
    system_prompt: Option<String>,
    lease_owner: String,
    lease_ms: i64,
    cancels: Arc<Mutex<HashMap<String, CancelToken>>>,
    /// Bounded in-memory hub for ephemeral in-flight model deltas. Clones of
    /// this driver share the hub; it is never a durable queue.
    stream: tokio::sync::broadcast::Sender<RunStreamEvent>,
    /// Per-Run delta sequence counters, kept while a Run is still active or
    /// waiting so a resumed continuation continues the same sequence.
    stream_sequences: Arc<Mutex<HashMap<String, Arc<Mutex<u64>>>>>,
}

impl RunDriver {
    pub fn new(
        engine: Engine,
        model: Arc<dyn ModelClient>,
        system_prompt: Option<impl Into<String>>,
        lease_owner: impl Into<String>,
    ) -> Self {
        let (stream, _) = tokio::sync::broadcast::channel(RUN_STREAM_CAPACITY);
        Self {
            engine,
            model,
            tools: Arc::new(NoTools),
            system_prompt: system_prompt.map(Into::into),
            lease_owner: lease_owner.into(),
            lease_ms: DEFAULT_LEASE_MS,
            cancels: Arc::new(Mutex::new(HashMap::new())),
            stream,
            stream_sequences: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Subscribe to ephemeral in-flight model deltas for every Run driven by
    /// this driver (all clones share one bounded `RUN_STREAM_CAPACITY` hub).
    ///
    /// This is best-effort memory-only output: a subscriber only sees deltas
    /// published after it subscribed, never historical ones, and a lagging
    /// receiver observes [`tokio::sync::broadcast::error::RecvError::Lagged`]
    /// (then sequence jumps) without slowing the model task. The receiver ends
    /// with `RecvError::Closed` once every `RunDriver` clone is dropped.
    /// Durable truth is still the committed message/run state read through the
    /// Engine; nothing delivered here is persisted or replayed.
    pub fn subscribe_stream(&self) -> tokio::sync::broadcast::Receiver<RunStreamEvent> {
        self.stream.subscribe()
    }

    fn stream_sequence(&self, run_id: &str) -> Arc<Mutex<u64>> {
        Arc::clone(
            self.stream_sequences
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(run_id.to_owned())
                .or_insert_with(|| Arc::new(Mutex::new(0))),
        )
    }

    /// Drop the per-Run sequence counter once the Run is terminal. Non-terminal
    /// drives (for example a park on tool approval) keep it so a resumed
    /// continuation continues the same per-Run sequence.
    fn retire_stream_sequence(&self, outcome: &DriveOutcome) {
        if outcome.run.status.is_terminal() {
            self.stream_sequences
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&outcome.run_id);
        }
    }

    /// Attach the pre-authorized tool backend used by every Run this driver
    /// claims. Without it the driver remains text-only (`NoTools`).
    pub fn with_tools(mut self, tools: Arc<dyn ToolBackend>) -> Self {
        self.tools = tools;
        self
    }

    pub fn with_lease_ms(mut self, lease_ms: i64) -> Self {
        self.lease_ms = lease_ms.max(1);
        self
    }

    /// Request cooperative cancellation. The token stops a live loop immediately;
    /// the durable Run reaches `cancelled` only after the driver settles effects.
    pub async fn cancel(&self, run_id: &str) -> Result<Run, EngineError> {
        let run = self.engine.request_cancel(run_id).await?;
        if let Some(token) = self
            .cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(run_id)
            .cloned()
        {
            token.cancel();
        }
        Ok(run)
    }

    /// Claim and drive at most one pending Run for `thread_id`.
    pub async fn drive_next(&self, thread_id: &str) -> Result<Option<DriveOutcome>, EngineError> {
        let Some(run) = self
            .engine
            .begin_next_run(thread_id, &self.lease_owner, self.lease_ms)
            .await?
        else {
            return Ok(None);
        };
        let cancel = CancelToken::new();
        self.cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(run.id.clone(), cancel.clone());
        let result = self.drive_claimed(run, cancel).await;
        self.retire_stream_sequence(&result);
        self.cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&result.run_id);
        Ok(Some(result))
    }

    /// Claim a Run that is durably waiting for tool approval and drive it to
    /// its next durable boundary.
    ///
    /// Preconditions and return value:
    /// - `Ok(None)` when the Run is not `Waiting` on `WaitKind::Approval`,
    ///   has cancellation requested, no relevant approval is decided/expired yet
    ///   (nothing to do until an operator decides or a deadline elapses), or a
    ///   concurrent driver won the CAS on `wait_generation`.
    /// - `Ok(Some(outcome))` when this driver claimed the wait generation and
    ///   processed it. `outcome.run.status` is `Waiting` again when another
    ///   call of the same assistant turn still has an undecided approval (call
    ///   this method again after the next decision/deadline), otherwise the
    ///   driver executed every approved/pre-authorized pending call through the
    ///   effect ledger, appended real tool results (including `is_error` results
    ///   for denied/expired/stale approvals) and started a fresh continuation
    ///   with `continue_run`. Terminal runs (Completed, Failed, Cancelled,
    ///   Unknown) are returned as stored; no old in-memory loop is revived.
    /// - An `Err` is an engine/CAS-independent storage error; the Run remains
    ///   leased or waiting as recorded and a later call can inspect it.
    ///
    /// The wait generation is read from the Run and passed to
    /// `resume_waiting_run`, so a stale caller cannot claim a newer wait.
    pub async fn resume_waiting(&self, run_id: &str) -> Result<Option<DriveOutcome>, EngineError> {
        let observed = self.engine.get_run(run_id).await?;
        if observed.status != RunStatus::Waiting
            || observed.wait_kind != Some(WaitKind::Approval)
            || observed.cancel_requested
        {
            return Ok(None);
        }
        // A pending approval whose deadline elapsed is expired even without an
        // explicit decision; expiry is what makes this wait actionable.
        let now = now_ms();
        let _ = self.engine.expire_due_approvals(now).await?;
        let (_, pending) = pending_tool_calls(&self.engine, &observed).await?;
        let approvals = self.engine.approvals_for_run(run_id).await?;
        let pending_ids: HashSet<&str> = pending.iter().map(|c| c.call_id.as_str()).collect();
        let relevant: Vec<&Approval> = approvals
            .iter()
            .filter(|approval| pending_ids.contains(approval.tool_call_id.as_str()))
            .collect();
        let actionable = if pending.is_empty() || relevant.is_empty() {
            // Nothing left to approve, or the parked Run has pending calls
            // without approval rows (policy/state drift): let the resume path
            // reconcile it deterministically.
            true
        } else {
            relevant
                .iter()
                .any(|approval| approval.status != ApprovalStatus::Pending)
                || relevant
                    .iter()
                    .any(|approval| approval.expires_at.is_some_and(|deadline| deadline <= now))
        };
        if !actionable {
            return Ok(None);
        }
        // Claim with compare-and-set on the observed wait generation. A lost
        // race is not an error: the winner drives this generation.
        let claimed = match self
            .engine
            .resume_waiting_run(
                run_id,
                observed.wait_generation,
                &self.lease_owner,
                self.lease_ms,
            )
            .await
        {
            Ok(run) => run,
            Err(EngineError::Conflict(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let cancel = CancelToken::new();
        self.cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(claimed.id.clone(), cancel.clone());
        let outcome = self.resume_claimed(claimed, cancel).await;
        self.retire_stream_sequence(&outcome);
        self.cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&outcome.run_id);
        Ok(Some(outcome))
    }

    /// Resume every already-actionable `Waiting(Approval)` Run of `thread_id`.
    ///
    /// This is a read-only scan followed by the same generation-CAS path as
    /// [`Self::resume_waiting`], used at startup/recovery when a decision or a
    /// recovered approval wait may have no new mailbox event to wake it. Pending
    /// undecided waits remain untouched (`Ok(None)` from `resume_waiting`).
    pub async fn resume_ready_approvals(
        &self,
        thread_id: &str,
    ) -> Result<Vec<DriveOutcome>, EngineError> {
        let mut outcomes = Vec::new();
        for run in self.engine.list_runs(thread_id).await? {
            if run.status != RunStatus::Waiting
                || run.wait_kind != Some(WaitKind::Approval)
                || run.cancel_requested
            {
                continue;
            }
            if let Some(outcome) = self.resume_waiting(&run.id).await? {
                let terminal = outcome.run.status.is_terminal();
                outcomes.push(outcome);
                if !terminal {
                    break;
                }
            }
        }
        Ok(outcomes)
    }
    async fn drive_claimed(&self, run: Run, cancel: CancelToken) -> DriveOutcome {
        let base = DriveOutcome {
            run_id: run.id.clone(),
            thread_id: run.thread_id.clone(),
            run: run.clone(),
            model_calls: 0,
            loop_status: None,
            error: None,
        };
        let history = match self.history_for_run(&run).await {
            Ok(history) => history,
            Err(error) => return self.fail_run(run, error.to_string(), 0, None).await,
        };
        let existing_model_calls = match self.engine.effects_for_run(&run.id).await {
            Ok(effects) => effects
                .iter()
                .filter(|e| e.kind == EffectKind::Model)
                .count() as u32,
            Err(error) => return self.fail_run(run, error.to_string(), 0, None).await,
        };
        let tracker = Arc::new(Tracker::new(existing_model_calls));
        let stream_sequence = self.stream_sequence(&run.id);
        let tracked_model: Arc<dyn ModelClient> = Arc::new(DurableModelClient {
            engine: self.engine.clone(),
            inner: Arc::clone(&self.model),
            run_id: run.id.clone(),
            tracker: Arc::clone(&tracker),
        });
        let sink_error = Arc::new(Mutex::new(None));
        let halt = Arc::new(HaltState::default());
        let sink = PersistingSink {
            engine: self.engine.clone(),
            run_id: run.id.clone(),
            turn_base: existing_model_calls,
            stream: RunStreamPublisher {
                tx: self.stream.clone(),
                run_id: run.id.clone(),
                thread_id: run.thread_id.clone(),
                sequence: stream_sequence,
            },
            cancel: cancel.clone(),
            tracker: Arc::clone(&tracker),
            current_turn: Arc::new(Mutex::new(0)),
            error: Arc::clone(&sink_error),
            halt: Arc::clone(&halt),
        };
        let tool_tasks = Arc::new(ToolTaskTracker::default());
        let tools: Arc<dyn ToolExecutor> = Arc::new(GatewayToolExecutor::new(
            self.engine.clone(),
            run.clone(),
            Arc::clone(&self.tools),
            Arc::clone(&tool_tasks),
            existing_model_calls,
            Arc::clone(&halt),
        ));
        let agent_loop = AgentLoop::new(tracked_model, tools, Arc::new(sink)).with_context(
            Arc::new(StaticContext {
                system_prompt: self.system_prompt.clone(),
            }),
        );
        let loop_result = agent_loop.continue_run(&history, cancel).await;
        // Loop cancellation drops in-flight tool futures. Every dispatched
        // tool settlement task must finish before effects are reviewed so a
        // real Succeeded/Failed/Unknown/Cancelled result is recorded first.
        tool_tasks.wait().await;
        let model_calls = tracker.calls().len();
        let mut loop_status = Some(format!("{:?}", loop_result.status));
        let loop_error = loop_result.error.as_ref().map(|e| e.to_string());
        // A missing/ill-formed provider terminal is not a definitive provider
        // rejection: the request was already dispatched, so settle it as unknown.
        let protocol_uncertain = matches!(loop_result.error, Some(LoopError::ModelProtocol { .. }));
        let mut terminal = match loop_result.status {
            personal_agent_agent_loop::RunStatus::Completed => RunStatus::Completed,
            personal_agent_agent_loop::RunStatus::Cancelled => RunStatus::Cancelled,
            personal_agent_agent_loop::RunStatus::Failed => RunStatus::Failed,
        };
        let mut reason = loop_error.clone();
        // Settle every model attempt this driver recorded. A dispatched call with
        // no terminal outcome becomes Unknown and is never retried.
        let mut any_unknown = false;
        for (call_no, call) in tracker.calls() {
            let current = match self.engine.get_effect(&call.attempt_id).await {
                Ok(effect) => effect,
                Err(error) => {
                    return self
                        .fail_run(run, error.to_string(), model_calls, loop_status)
                        .await
                }
            };
            if current.status.is_terminal() {
                if current.status == EffectStatus::Unknown {
                    any_unknown = true;
                }
                continue;
            }
            let outcome = if protocol_uncertain
                && matches!(
                    call.outcome,
                    Some(EffectOutcome::Failed) | Some(EffectOutcome::Succeeded)
                ) {
                EffectOutcome::Unknown
            } else {
                call.outcome.unwrap_or(EffectOutcome::Unknown)
            };
            if outcome == EffectOutcome::Unknown {
                any_unknown = true;
            }
            let error_code = call
                .error_code
                .as_deref()
                .or(if outcome == EffectOutcome::Unknown {
                    Some("model_outcome_unknown")
                } else {
                    None
                });
            if let Err(error) = self
                .engine
                .finish_effect(
                    &call.attempt_id,
                    outcome,
                    call.result_hash.as_deref(),
                    error_code,
                )
                .await
            {
                return self
                    .fail_run(
                        run,
                        format!("settle model attempt {call_no}: {error}"),
                        model_calls,
                        loop_status,
                    )
                    .await;
            }
        }
        // Any older unresolved attempt for this Run that this invocation did not
        // own must be conservatively settled rather than replayed.
        let effects = match self.engine.effects_for_run(&run.id).await {
            Ok(effects) => effects,
            Err(error) => {
                return self
                    .fail_run(run, error.to_string(), model_calls, loop_status)
                    .await
            }
        };
        for effect in effects {
            if effect.status.is_terminal() {
                if effect.status == EffectStatus::Unknown {
                    any_unknown = true;
                }
                continue;
            }
            let (outcome, code) = if effect.status == EffectStatus::Prepared {
                (EffectOutcome::Cancelled, "unstarted_effect_cancelled")
            } else {
                (EffectOutcome::Unknown, "unobserved_dispatched_effect")
            };
            if outcome == EffectOutcome::Unknown {
                any_unknown = true;
            }
            if let Err(error) = self
                .engine
                .finish_effect(&effect.id, outcome, None, Some(code))
                .await
            {
                return self
                    .fail_run(
                        run,
                        format!("settle effect {}: {error}", effect.id),
                        model_calls,
                        loop_status,
                    )
                    .await;
            }
        }
        if any_unknown {
            terminal = RunStatus::Unknown;
            if reason.is_none() {
                reason = Some("a dispatched external effect has an unknown outcome".into());
            }
        }
        let persistence_error = sink_error.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let persistence_failed = persistence_error.is_some();
        if let Some(error) = persistence_error {
            terminal = RunStatus::Unknown;
            reason = Some(format!(
                "history persistence failed after dispatch: {error}"
            ));
        }
        // Approval-parked loop: the synthetic in-memory cancellation is not a
        // Run outcome. Decide from durable state instead; the parked Run stays
        // `waiting` until RunDriver::resume_waiting claims it again.
        let durable = match self.engine.get_run(&run.id).await {
            Ok(current) => current,
            Err(error) => {
                return self
                    .fail_run(run, error.to_string(), model_calls, loop_status)
                    .await
            }
        };
        if !any_unknown
            && !persistence_failed
            && durable.status == RunStatus::Waiting
            && durable.wait_kind == Some(WaitKind::Approval)
        {
            loop_status = Some("waiting".into());
            return DriveOutcome {
                run_id: run.id.clone(),
                thread_id: run.thread_id.clone(),
                run: durable,
                model_calls,
                loop_status,
                error: None,
            };
        }
        if durable.status.is_terminal() {
            // Cancellation raced the park/wait and request_cancel already
            // settled the Run directly. Do not try to finish it again.
            return DriveOutcome {
                run_id: run.id.clone(),
                thread_id: run.thread_id.clone(),
                error: if durable.status == RunStatus::Cancelled {
                    None
                } else {
                    durable.terminal_reason.clone()
                },
                run: durable,
                model_calls,
                loop_status,
            };
        }
        if !durable.cancel_requested && durable.status == RunStatus::Running {
            if let Some(failure) = halt.failure() {
                return self
                    .fail_run(durable, failure, model_calls, loop_status)
                    .await;
            }
        }
        let finish = self
            .engine
            .finish_run(&run.id, terminal, reason.as_deref())
            .await;
        match finish {
            Ok(final_run) => DriveOutcome {
                run_id: run.id.clone(),
                thread_id: run.thread_id.clone(),
                run: final_run,
                model_calls,
                loop_status,
                error: reason,
            },
            Err(error) => DriveOutcome {
                run: run.clone(),
                error: Some(format!("finalize run: {error}")),
                model_calls,
                loop_status,
                ..base
            },
        }
    }

    async fn resume_claimed(&self, run: Run, cancel: CancelToken) -> DriveOutcome {
        let base = DriveOutcome {
            run_id: run.id.clone(),
            thread_id: run.thread_id.clone(),
            run: run.clone(),
            model_calls: 0,
            loop_status: None,
            error: None,
        };
        match self.resolve_pending_calls(&run, &cancel).await {
            Ok(PendingResolution::Continue(active)) => self.drive_claimed(active, cancel).await,
            Ok(PendingResolution::Waiting(waiting)) => DriveOutcome {
                run: waiting,
                loop_status: Some("waiting".into()),
                ..base
            },
            Ok(PendingResolution::Terminal(status, reason)) => {
                self.finalize_resumed(run, status, reason).await
            }
            Err(error) => self.fail_run(run, error.to_string(), 0, None).await,
        }
    }

    /// Driver-side processing of the committed tool calls of the current
    /// assistant turn. Rebuilds pending calls from JSONL on every pass, so a
    /// crash/restart at any committed boundary is equivalent to an in-process
    /// pause. Approved (or pre-authorized) calls execute at most once through
    /// the shared effect ledger; denied, expired, cancelled or stale approvals
    /// never invoke the backend and become real error tool results.
    async fn resolve_pending_calls(
        &self,
        run: &Run,
        cancel: &CancelToken,
    ) -> Result<PendingResolution, EngineError> {
        loop {
            let current = self.engine.get_run(&run.id).await?;
            if current.status.is_terminal() {
                return Ok(PendingResolution::Terminal(
                    current.status,
                    terminal_error(&current),
                ));
            }
            // Enforce deadlines at every pass: an approval whose expires_at
            // elapsed is expired even if nobody called decide_approval.
            let _ = self.engine.expire_due_approvals(now_ms()).await?;
            let (_, pending) = pending_tool_calls(&self.engine, &current).await?;
            if pending.is_empty() {
                if current.cancel_requested || cancel.is_cancelled() {
                    return Ok(PendingResolution::Terminal(RunStatus::Cancelled, None));
                }
                return Ok(PendingResolution::Continue(current));
            }
            let approvals = self.engine.approvals_for_run(&run.id).await?;
            let by_id: HashMap<&str, &Approval> = approvals
                .iter()
                .map(|approval| (approval.tool_call_id.as_str(), approval))
                .collect();
            let effects = self.engine.effects_for_run(&run.id).await?;
            let mut progressed = false;
            let mut waiting = false;
            for call in &pending {
                if cancel.is_cancelled() {
                    break;
                }
                let invocation = call.invocation();
                let key = tool_effect_key(&run.id, call.turn, &call.call_id);
                let existing_approval = by_id.get(call.call_id.as_str()).copied();
                let existing_effect = effects.iter().find(|effect| {
                    effect.kind == EffectKind::Tool && effect.idempotency_key == key
                });
                let evaluated =
                    AssertUnwindSafe(self.tools.approval_requirement(&current, &invocation))
                        .catch_unwind()
                        .await;
                let requirement = match evaluated {
                    Ok(Ok(requirement)) => requirement,
                    Ok(Err(error)) => {
                        let message = format!(
                            "approval policy check failed for tool '{}': {error}",
                            call.name
                        );
                        match self
                            .reject_pending(
                                &current,
                                call,
                                existing_effect,
                                message,
                                "approval_policy_error",
                            )
                            .await?
                        {
                            CallResolution::Done => progressed = true,
                            CallResolution::Unknown(reason) => {
                                return Ok(PendingResolution::Terminal(
                                    RunStatus::Unknown,
                                    Some(reason),
                                ));
                            }
                            CallResolution::Cancelled => {
                                return Ok(PendingResolution::Terminal(RunStatus::Cancelled, None));
                            }
                        }
                        continue;
                    }
                    Err(_) => {
                        let message =
                            format!("approval policy check panicked for tool '{}'", call.name);
                        match self
                            .reject_pending(
                                &current,
                                call,
                                existing_effect,
                                message,
                                "approval_policy_error",
                            )
                            .await?
                        {
                            CallResolution::Done => progressed = true,
                            CallResolution::Unknown(reason) => {
                                return Ok(PendingResolution::Terminal(
                                    RunStatus::Unknown,
                                    Some(reason),
                                ));
                            }
                            CallResolution::Cancelled => {
                                return Ok(PendingResolution::Terminal(RunStatus::Cancelled, None));
                            }
                        }
                        continue;
                    }
                };
                let Some(requirement) = requirement else {
                    // Current policy says this invocation is pre-authorized.
                    if let Some(approval) = existing_approval {
                        let message = format!(
                            "approval {} for tool '{}' is stale: current policy no longer requires approval for this invocation",
                            approval.id, call.name
                        );
                        match self
                            .reject_pending(
                                &current,
                                call,
                                existing_effect,
                                message,
                                "stale_approval",
                            )
                            .await?
                        {
                            CallResolution::Done => progressed = true,
                            CallResolution::Unknown(reason) => {
                                return Ok(PendingResolution::Terminal(
                                    RunStatus::Unknown,
                                    Some(reason),
                                ));
                            }
                            CallResolution::Cancelled => {
                                return Ok(PendingResolution::Terminal(RunStatus::Cancelled, None));
                            }
                        }
                        continue;
                    }
                    match self
                        .execute_pending_call(&current, call, existing_effect, cancel)
                        .await?
                    {
                        CallResolution::Done => progressed = true,
                        CallResolution::Unknown(reason) => {
                            return Ok(PendingResolution::Terminal(
                                RunStatus::Unknown,
                                Some(reason),
                            ));
                        }
                        CallResolution::Cancelled => {
                            return Ok(PendingResolution::Terminal(RunStatus::Cancelled, None));
                        }
                    }
                    continue;
                };
                let now = now_ms();
                if requirement
                    .expires_at
                    .is_some_and(|deadline| deadline <= now)
                {
                    let _ = self.engine.expire_due_approvals(now).await?;
                    let message = format!(
                        "approval for tool '{}' expired at {} before it could be granted",
                        call.name,
                        requirement.expires_at.unwrap_or(now)
                    );
                    match self
                        .reject_pending(
                            &current,
                            call,
                            existing_effect,
                            message,
                            "approval_expired",
                        )
                        .await?
                    {
                        CallResolution::Done => progressed = true,
                        CallResolution::Unknown(reason) => {
                            return Ok(PendingResolution::Terminal(
                                RunStatus::Unknown,
                                Some(reason),
                            ));
                        }
                        CallResolution::Cancelled => {
                            return Ok(PendingResolution::Terminal(RunStatus::Cancelled, None));
                        }
                    }
                    continue;
                }
                let payload_hash = match sha256_json(&invocation) {
                    Ok(hash) => hash,
                    Err(error) => {
                        let message = format!(
                            "could not hash the invocation of tool '{}' for approval: {error}",
                            call.name
                        );
                        match self
                            .reject_pending(
                                &current,
                                call,
                                existing_effect,
                                message,
                                "approval_policy_error",
                            )
                            .await?
                        {
                            CallResolution::Done => progressed = true,
                            CallResolution::Unknown(reason) => {
                                return Ok(PendingResolution::Terminal(
                                    RunStatus::Unknown,
                                    Some(reason),
                                ));
                            }
                            CallResolution::Cancelled => {
                                return Ok(PendingResolution::Terminal(RunStatus::Cancelled, None));
                            }
                        }
                        continue;
                    }
                };
                if let Some(approval) = existing_approval {
                    if !approval_matches(&current, call, approval, &payload_hash, &requirement) {
                        let message = format!(
                            "approval {} for tool '{}' is stale: its binding does not match this run, tool call, invocation hash or current policy",
                            approval.id, call.name
                        );
                        match self
                            .reject_pending(
                                &current,
                                call,
                                existing_effect,
                                message,
                                "stale_approval",
                            )
                            .await?
                        {
                            CallResolution::Done => progressed = true,
                            CallResolution::Unknown(reason) => {
                                return Ok(PendingResolution::Terminal(
                                    RunStatus::Unknown,
                                    Some(reason),
                                ));
                            }
                            CallResolution::Cancelled => {
                                return Ok(PendingResolution::Terminal(RunStatus::Cancelled, None));
                            }
                        }
                        continue;
                    }
                    match approval.status {
                        ApprovalStatus::Pending => {
                            if approval
                                .expires_at
                                .is_some_and(|deadline| deadline <= now_ms())
                            {
                                let _ = self.engine.expire_due_approvals(now_ms()).await?;
                                let message = format!(
                                    "approval {} for tool '{}' expired before dispatch",
                                    approval.id, call.name
                                );
                                match self
                                    .reject_pending(
                                        &current,
                                        call,
                                        existing_effect,
                                        message,
                                        "approval_expired",
                                    )
                                    .await?
                                {
                                    CallResolution::Done => progressed = true,
                                    CallResolution::Unknown(reason) => {
                                        return Ok(PendingResolution::Terminal(
                                            RunStatus::Unknown,
                                            Some(reason),
                                        ));
                                    }
                                    CallResolution::Cancelled => {
                                        return Ok(PendingResolution::Terminal(
                                            RunStatus::Cancelled,
                                            None,
                                        ));
                                    }
                                }
                            } else {
                                waiting = true;
                            }
                        }
                        ApprovalStatus::Approved => {
                            match self
                                .execute_pending_call(&current, call, existing_effect, cancel)
                                .await?
                            {
                                CallResolution::Done => progressed = true,
                                CallResolution::Unknown(reason) => {
                                    return Ok(PendingResolution::Terminal(
                                        RunStatus::Unknown,
                                        Some(reason),
                                    ));
                                }
                                CallResolution::Cancelled => {
                                    return Ok(PendingResolution::Terminal(
                                        RunStatus::Cancelled,
                                        None,
                                    ));
                                }
                            }
                        }
                        ApprovalStatus::Denied => {
                            let by = approval.decided_by.as_deref().unwrap_or("an operator");
                            let message = format!(
                                "tool '{}' was not executed: approval {} was denied by {by}",
                                call.name, approval.id
                            );
                            match self
                                .reject_pending(
                                    &current,
                                    call,
                                    existing_effect,
                                    message,
                                    "approval_denied",
                                )
                                .await?
                            {
                                CallResolution::Done => progressed = true,
                                CallResolution::Unknown(reason) => {
                                    return Ok(PendingResolution::Terminal(
                                        RunStatus::Unknown,
                                        Some(reason),
                                    ));
                                }
                                CallResolution::Cancelled => {
                                    return Ok(PendingResolution::Terminal(
                                        RunStatus::Cancelled,
                                        None,
                                    ));
                                }
                            }
                        }
                        ApprovalStatus::Expired | ApprovalStatus::Cancelled => {
                            let state = if approval.status == ApprovalStatus::Expired {
                                "expired"
                            } else {
                                "cancelled"
                            };
                            let message = format!(
                                "tool '{}' was not executed: approval {} is {state}",
                                call.name, approval.id
                            );
                            let code = if approval.status == ApprovalStatus::Expired {
                                "approval_expired"
                            } else {
                                "approval_cancelled"
                            };
                            match self
                                .reject_pending(&current, call, existing_effect, message, code)
                                .await?
                            {
                                CallResolution::Done => progressed = true,
                                CallResolution::Unknown(reason) => {
                                    return Ok(PendingResolution::Terminal(
                                        RunStatus::Unknown,
                                        Some(reason),
                                    ));
                                }
                                CallResolution::Cancelled => {
                                    return Ok(PendingResolution::Terminal(
                                        RunStatus::Cancelled,
                                        None,
                                    ));
                                }
                            }
                        }
                    }
                } else {
                    // No approval row yet for this invocation: create the
                    // durable binding and wait for its decision.
                    match self
                        .engine
                        .request_approval(
                            &run.id,
                            &call.call_id,
                            &call.name,
                            requirement.worker_id.as_deref(),
                            requirement.working_dir.as_deref(),
                            &payload_hash,
                            &requirement.policy_version,
                            requirement.expires_at,
                        )
                        .await
                    {
                        Ok(approval) => {
                            if approval.status == ApprovalStatus::Pending {
                                waiting = true;
                            } else {
                                // A row already existed in a non-pending state
                                // (unexpected here); reload and handle it on the
                                // next pass.
                                progressed = true;
                            }
                        }
                        Err(error) => {
                            let message = format!(
                                "could not request approval for tool '{}': {error}",
                                call.name
                            );
                            match self
                                .reject_pending(
                                    &current,
                                    call,
                                    existing_effect,
                                    message,
                                    "approval_request_failed",
                                )
                                .await?
                            {
                                CallResolution::Done => progressed = true,
                                CallResolution::Unknown(reason) => {
                                    return Ok(PendingResolution::Terminal(
                                        RunStatus::Unknown,
                                        Some(reason),
                                    ));
                                }
                                CallResolution::Cancelled => {
                                    return Ok(PendingResolution::Terminal(
                                        RunStatus::Cancelled,
                                        None,
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            // Re-read durable state: cancellation or a concurrent terminal
            // decision wins over any further dispatch.
            let after = self.engine.get_run(&run.id).await?;
            if after.status.is_terminal() {
                return Ok(PendingResolution::Terminal(
                    after.status,
                    terminal_error(&after),
                ));
            }
            if cancel.is_cancelled()
                || after.cancel_requested
                || after.status == RunStatus::Cancelling
            {
                return Ok(PendingResolution::Terminal(RunStatus::Cancelled, None));
            }
            if progressed {
                continue;
            }
            if waiting {
                // Some calls still need an operator decision (or their deadline):
                // park the Run again in a new wait generation. wait_ref points
                // at the first still-pending approval in call order and the
                // deadline is the earliest of all still-pending approvals, so a
                // timer wakeup can never miss a nearer deadline of a sibling.
                let (_, still_pending) = pending_tool_calls(&self.engine, &after).await?;
                let approvals_now = self.engine.approvals_for_run(&run.id).await?;
                let mut wait_rows: Vec<&Approval> = Vec::new();
                for pending_call in &still_pending {
                    if let Some(approval) = approvals_now.iter().find(|approval| {
                        approval.tool_call_id == pending_call.call_id
                            && approval.status == ApprovalStatus::Pending
                    }) {
                        wait_rows.push(approval);
                    }
                }
                let Some(first) = wait_rows.first() else {
                    return Ok(PendingResolution::Terminal(
                        RunStatus::Failed,
                        Some(format!(
                            "run {} has unresolved tool calls but no pending approval to wait on",
                            run.id
                        )),
                    ));
                };
                let deadline = wait_rows.iter().filter_map(|a| a.expires_at).min();
                match self
                    .engine
                    .wait_run(
                        &run.id,
                        &self.lease_owner,
                        WaitKind::Approval,
                        Some(&first.id),
                        deadline,
                    )
                    .await
                {
                    Ok(updated) => return Ok(PendingResolution::Waiting(updated)),
                    Err(error) => {
                        let latest = self.engine.get_run(&run.id).await?;
                        if latest.status.is_terminal() {
                            return Ok(PendingResolution::Terminal(
                                latest.status,
                                terminal_error(&latest),
                            ));
                        }
                        if latest.cancel_requested || latest.status == RunStatus::Cancelling {
                            return Ok(PendingResolution::Terminal(RunStatus::Cancelled, None));
                        }
                        return Err(error);
                    }
                }
            }
            return Ok(PendingResolution::Terminal(
                RunStatus::Failed,
                Some(format!(
                    "approval resume for run {} made no progress with {} pending tool call(s)",
                    run.id,
                    pending.len()
                )),
            ));
        }
    }

    /// A real error tool result for a pending call that must not be dispatched
    /// (denied, expired, stale, policy failure, or an unusable pre-existing
    /// effect). Any still-`Prepared` effect is cancelled via the ledger first.
    async fn reject_pending(
        &self,
        run: &Run,
        call: &PendingToolCall,
        effect: Option<&EffectAttempt>,
        message: String,
        code: &str,
    ) -> Result<CallResolution, EngineError> {
        if let Some(effect) = effect {
            if effect.status != EffectStatus::Prepared {
                return self
                    .blocked_by_existing_effect(run, call, effect, code)
                    .await;
            }
            self.engine
                .finish_effect(&effect.id, EffectOutcome::Cancelled, None, Some(code))
                .await?;
        }
        self.append_tool_outcome(
            run,
            call,
            ToolOutcome::Failed {
                message,
                details: None,
            },
        )
        .await?;
        Ok(CallResolution::Done)
    }

    /// Never replay an effect that is already dispatched or terminal. An
    /// abandoned `Dispatched` row is settled `Unknown` here; the caller turns
    /// the returned resolution into a terminal Unknown Run without any backend
    /// invocation.
    async fn blocked_by_existing_effect(
        &self,
        run: &Run,
        call: &PendingToolCall,
        effect: &EffectAttempt,
        note: &str,
    ) -> Result<CallResolution, EngineError> {
        match effect.status {
            EffectStatus::Dispatched => {
                self.engine
                    .finish_effect(
                        &effect.id,
                        EffectOutcome::Unknown,
                        None,
                        Some("dispatched_without_terminal"),
                    )
                    .await?;
                let message = format!(
                    "tool '{}' was already dispatched without a terminal outcome ({note}); its outcome is unknown and it was not re-dispatched",
                    call.name
                );
                self.append_tool_outcome(
                    run,
                    call,
                    ToolOutcome::Unknown {
                        message: message.clone(),
                        details: None,
                    },
                )
                .await?;
                Ok(CallResolution::Unknown(message))
            }
            EffectStatus::Unknown => {
                let message = format!(
                    "tool '{}' already has an unknown effect ({note}); it was not re-dispatched",
                    call.name
                );
                self.append_tool_outcome(
                    run,
                    call,
                    ToolOutcome::Unknown {
                        message: message.clone(),
                        details: None,
                    },
                )
                .await?;
                Ok(CallResolution::Unknown(message))
            }
            status => {
                let message = format!(
                    "tool '{}' already has a {status:?} effect but no committed tool result ({note}); refusing to replay it",
                    call.name
                );
                self.append_tool_outcome(
                    run,
                    call,
                    ToolOutcome::Unknown {
                        message: message.clone(),
                        details: None,
                    },
                )
                .await?;
                Ok(CallResolution::Unknown(message))
            }
        }
    }

    /// Execute one approved (or pre-authorized) pending call exactly once via
    /// the shared effect ledger and append its real tool result.
    async fn execute_pending_call(
        &self,
        run: &Run,
        call: &PendingToolCall,
        effect: Option<&EffectAttempt>,
        cancel: &CancelToken,
    ) -> Result<CallResolution, EngineError> {
        if let Some(effect) = effect {
            if effect.status != EffectStatus::Prepared {
                return self
                    .blocked_by_existing_effect(run, call, effect, "before dispatch")
                    .await;
            }
            // A Prepared effect was recorded before the previous process died
            // but never crossed the dispatch boundary. execute_and_settle_tool
            // reuses it, marks Dispatched once, and then invokes the backend.
        }
        let outcome = execute_and_settle_tool(
            &self.engine,
            &run.id,
            Arc::clone(&self.tools),
            call.invocation(),
            cancel.clone(),
        )
        .await;
        let resolution = match &outcome {
            ToolOutcome::Success { .. } | ToolOutcome::Failed { .. } => CallResolution::Done,
            ToolOutcome::Unknown { message, .. } => CallResolution::Unknown(message.clone()),
            ToolOutcome::Cancelled { .. } => CallResolution::Cancelled,
        };
        self.append_tool_outcome(run, call, outcome).await?;
        Ok(resolution)
    }

    async fn append_tool_outcome(
        &self,
        run: &Run,
        call: &PendingToolCall,
        outcome: ToolOutcome,
    ) -> Result<(), EngineError> {
        let message = outcome.to_result_message(&call.tool_call());
        let draft = message_to_draft(&run.id, &Message::ToolResult(message))?;
        self.engine.append_message(&run.thread_id, draft).await?;
        Ok(())
    }

    /// Finish a resume that ended in a terminal state without starting a new
    /// model turn. Mirrors drive_claimed's conservative settlement: Prepared
    /// effects are cancelled, Dispatched effects become Unknown, and any
    /// Unknown makes the Run Unknown.
    async fn finalize_resumed(
        &self,
        run: Run,
        terminal: RunStatus,
        reason: Option<String>,
    ) -> DriveOutcome {
        let current = match self.engine.get_run(&run.id).await {
            Ok(current) => current,
            Err(error) => {
                return DriveOutcome {
                    run_id: run.id.clone(),
                    thread_id: run.thread_id.clone(),
                    run,
                    model_calls: 0,
                    loop_status: None,
                    error: Some(error.to_string()),
                };
            }
        };
        if current.status.is_terminal() {
            return DriveOutcome {
                run_id: current.id.clone(),
                thread_id: current.thread_id.clone(),
                error: terminal_error(&current),
                run: current,
                model_calls: 0,
                loop_status: Some(format!("{terminal:?}")),
            };
        }
        let mut any_unknown = terminal == RunStatus::Unknown;
        let mut reason = reason;
        let effects = match self.engine.effects_for_run(&run.id).await {
            Ok(effects) => effects,
            Err(error) => return self.fail_run(run, error.to_string(), 0, None).await,
        };
        for effect in effects {
            if effect.status.is_terminal() {
                if effect.status == EffectStatus::Unknown {
                    any_unknown = true;
                }
                continue;
            }
            let (outcome, code) = if effect.status == EffectStatus::Prepared {
                (EffectOutcome::Cancelled, "unstarted_effect_cancelled")
            } else {
                (EffectOutcome::Unknown, "unobserved_dispatched_effect")
            };
            if outcome == EffectOutcome::Unknown {
                any_unknown = true;
            }
            if let Err(error) = self
                .engine
                .finish_effect(&effect.id, outcome, None, Some(code))
                .await
            {
                return self
                    .fail_run(
                        run,
                        format!("settle effect {}: {error}", effect.id),
                        0,
                        Some(format!("{terminal:?}")),
                    )
                    .await;
            }
        }
        let mut terminal = terminal;
        if any_unknown {
            terminal = RunStatus::Unknown;
            if reason.is_none() {
                reason = Some("a dispatched external effect has an unknown outcome".into());
            }
        }
        match self
            .engine
            .finish_run(&run.id, terminal, reason.as_deref())
            .await
        {
            Ok(final_run) => DriveOutcome {
                run_id: final_run.id.clone(),
                thread_id: final_run.thread_id.clone(),
                run: final_run,
                model_calls: 0,
                loop_status: Some(format!("{terminal:?}")),
                error: if terminal == RunStatus::Cancelled {
                    None
                } else {
                    reason
                },
            },
            Err(error) => {
                let latest = self.engine.get_run(&run.id).await.unwrap_or(run);
                DriveOutcome {
                    run_id: latest.id.clone(),
                    thread_id: latest.thread_id.clone(),
                    run: latest,
                    model_calls: 0,
                    loop_status: Some(format!("{terminal:?}")),
                    error: Some(format!("finalize run: {error}")),
                }
            }
        }
    }

    async fn fail_run(
        &self,
        run: Run,
        reason: String,
        model_calls: usize,
        loop_status: Option<String>,
    ) -> DriveOutcome {
        let _ = self
            .engine
            .finish_run(&run.id, RunStatus::Failed, Some(&reason))
            .await;
        let final_run = self.engine.get_run(&run.id).await.unwrap_or(run);
        DriveOutcome {
            run_id: final_run.id.clone(),
            thread_id: final_run.thread_id.clone(),
            run: final_run,
            model_calls,
            loop_status,
            error: Some(reason),
        }
    }

    /// Build the pinned model history for a Run. Later pending prompts are
    /// excluded, and the Run's own prompt is moved after earlier Run outputs so
    /// a queued prompt sees the completed response to the previous Run.
    async fn history_for_run(&self, run: &Run) -> Result<Vec<Message>, EngineError> {
        let all = self.engine.read_thread_messages(&run.thread_id).await?;
        let runs = self.engine.list_runs(&run.thread_id).await?;
        let later_prompts: std::collections::HashSet<String> = runs
            .iter()
            .filter(|other| other.id != run.id && other.status == RunStatus::Pending)
            .filter_map(|other| other.prompt_entry_id.clone())
            .collect();
        let mut entries: Vec<MessageEntry> = all
            .iter()
            .filter(|e| e.seq <= run.base_seq)
            .filter(|e| !later_prompts.contains(&e.id))
            .cloned()
            .collect();
        if let Some(prompt_id) = run.prompt_entry_id.as_deref() {
            if let Some(position) = entries.iter().position(|e| e.id == prompt_id) {
                let prompt = entries.remove(position);
                entries.push(prompt);
            }
        }
        // A resumed continuation must also see every message this Run itself
        // committed after its pinned input watermark, in commit order: its own
        // assistant tool calls plus the real tool results appended by the loop
        // or by RunDriver's approved-call path. Without this suffix a restarted
        // continuation would forget the calls it is supposed to continue from.
        entries.extend(
            all.into_iter()
                .filter(|e| e.seq > run.base_seq && e.run_id.as_deref() == Some(run.id.as_str())),
        );
        let mut messages = Vec::with_capacity(entries.len());
        for entry in entries {
            if let Some(message) = entry_to_message(&entry)? {
                messages.push(message);
            }
        }
        match messages.last() {
            Some(Message::User(_)) | Some(Message::ToolResult(_)) => Ok(messages),
            _ => Err(EngineError::InvalidTransition(format!(
                "run {} history does not end at a user or tool-result boundary",
                run.id
            ))),
        }
    }

    /// Detect a Run claimed by `resume_waiting` before the process died and put
    /// it back into `Waiting(Approval)` without touching any external effect.
    ///
    /// This is intentionally conservative: an already `Dispatched` effect (or a
    /// terminal `Unknown` one) must be settled as Unknown by the caller, never
    /// replayed. `Prepared` tool effects were never dispatched and are left for
    /// the next resume to advance through the normal ledger once. All decided or
    /// expired tool results of the turn were already committed => `pending` is
    /// empty but the final assistant is not, so the restored wait resumes the
    /// continuation instead of losing it. The wait generation is bumped by the
    /// Engine CAS, fencing the dead claimant.
    async fn restore_interrupted_approval_claim(
        &self,
        run: &Run,
    ) -> Result<Option<Run>, EngineError> {
        let approvals = self.engine.approvals_for_run(&run.id).await?;
        if approvals.is_empty() {
            return Ok(None);
        }
        let effects = self.engine.effects_for_run(&run.id).await?;
        if effects.iter().any(|effect| {
            matches!(
                effect.status,
                EffectStatus::Dispatched | EffectStatus::Unknown
            )
        }) {
            return Ok(None);
        }
        if effects.iter().any(|effect| {
            effect.status == EffectStatus::Prepared
                && !matches!(effect.kind, EffectKind::Tool | EffectKind::Worker)
        }) {
            // A prepared model/other effect means the driver had already passed
            // tool resolution; only the general abandoned path may settle it.
            return Ok(None);
        }
        let (_, pending) = pending_tool_calls(&self.engine, run).await?;
        if pending.is_empty() && self.run_has_committed_final_assistant(run).await? {
            return Ok(None);
        }
        // Only effects belonging to still-unresolved calls matter here. A tool
        // from an earlier turn may legitimately be terminal while a new turn
        // waits for another approval.
        for call in &pending {
            let key = tool_effect_key(&run.id, call.turn, &call.call_id);
            if let Some(effect) = effects.iter().find(|effect| {
                effect.idempotency_key == key
                    && matches!(effect.kind, EffectKind::Tool | EffectKind::Worker)
            }) {
                if matches!(
                    effect.status,
                    EffectStatus::Dispatched | EffectStatus::Unknown
                ) {
                    return Ok(None);
                }
            }
        }
        let pending_approvals: Vec<&Approval> = pending
            .iter()
            .filter_map(|call| {
                approvals.iter().find(|approval| {
                    approval.run_id == run.id
                        && approval.tool_call_id == call.call_id
                        && approval.status == ApprovalStatus::Pending
                })
            })
            .collect();
        let wait_ref = pending_approvals
            .first()
            .map(|approval| approval.id.clone())
            .or_else(|| {
                pending.iter().find_map(|call| {
                    approvals
                        .iter()
                        .find(|approval| {
                            approval.run_id == run.id && approval.tool_call_id == call.call_id
                        })
                        .map(|approval| approval.id.clone())
                })
            });
        let wait_deadline_at = pending_approvals
            .iter()
            .filter_map(|approval| approval.expires_at)
            .min();
        match self
            .engine
            .restore_approval_wait(
                &run.id,
                run.wait_generation,
                wait_ref.as_deref(),
                wait_deadline_at,
            )
            .await
        {
            Ok(restored) => Ok(Some(restored)),
            // Another recovery/driver won the generation race: let the normal
            // abandoned reconciliation decide from the current durable state.
            Err(EngineError::Conflict(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }
    /// Startup-only reconciliation. All `running`/`cancelling` Runs are assumed
    /// abandoned by a dead driver. A Running Run that had entered approval
    /// waiting is first checked for an interrupted approval-resume claim: when
    /// no pending tool call has a `Dispatched`/`Unknown` effect, it is restored
    /// to `Waiting(Approval)` with a fresh generation so `resume_waiting` (or
    /// `resume_ready_approvals`) can finish it without losing the approval
    /// decision. A call already dispatched or with an unknown outcome never
    /// takes that path; it falls through to conservative Unknown settlement.
    /// For remaining abandoned Runs, Prepared effects are cancelled; dispatched
    /// effects become Unknown. A Run whose final assistant message is already
    /// committed is Completed without another model call. No model is called here.
    pub async fn recover_abandoned_runs(&self, thread_id: &str) -> Result<Vec<Run>, EngineError> {
        let mut recovered = Vec::new();
        for run in self.engine.list_runs(thread_id).await? {
            if !matches!(run.status, RunStatus::Running | RunStatus::Cancelling) {
                continue;
            }
            if run.status == RunStatus::Running && !run.cancel_requested {
                if let Some(restored) = self.restore_interrupted_approval_claim(&run).await? {
                    recovered.push(restored);
                    continue;
                }
            }
            let effects = self.engine.effects_for_run(&run.id).await?;
            for effect in &effects {
                if !effect.status.is_terminal() {
                    let (outcome, code) = if effect.status == EffectStatus::Prepared {
                        (EffectOutcome::Cancelled, "recovered_unstarted")
                    } else {
                        (EffectOutcome::Unknown, "recovered_in_flight")
                    };
                    let _ = self
                        .engine
                        .finish_effect(&effect.id, outcome, None, Some(code))
                        .await?;
                }
            }
            let after = self.engine.effects_for_run(&run.id).await?;
            let any_unknown = after.iter().any(|e| e.status == EffectStatus::Unknown);
            let terminal = if any_unknown {
                (RunStatus::Unknown, "recovered_dispatched_effect_unknown")
            } else if run.cancel_requested {
                (RunStatus::Cancelled, "recovered_cancelled")
            } else if self.run_has_committed_final_assistant(&run).await? {
                (RunStatus::Completed, "recovered_committed_final_assistant")
            } else {
                (RunStatus::Failed, "recovered_unfinished_run")
            };
            let finalized = self
                .engine
                .finish_run(&run.id, terminal.0, Some(terminal.1))
                .await?;
            recovered.push(finalized);
        }
        Ok(recovered)
    }

    async fn run_has_committed_final_assistant(&self, run: &Run) -> Result<bool, EngineError> {
        let entries = self.engine.read_thread_messages(&run.thread_id).await?;
        let own: Vec<&MessageEntry> = entries
            .iter()
            .filter(|e| e.run_id.as_deref() == Some(run.id.as_str()))
            .collect();
        let Some(last) = own.last() else {
            return Ok(false);
        };
        if last.role != MessageRole::Assistant || last.status != EntryStatus::Complete {
            return Ok(false);
        }
        let mut calls = std::collections::HashSet::new();
        let mut results = std::collections::HashSet::new();
        for entry in &own {
            for part in &entry.content {
                match part {
                    ContentPart::ToolCall { id, .. } => {
                        calls.insert(id.clone());
                    }
                    ContentPart::ToolResult { tool_call_id, .. } => {
                        results.insert(tool_call_id.clone());
                    }
                    _ => {}
                }
            }
        }
        Ok(calls.iter().all(|id| results.contains(id)))
    }
}

enum PendingResolution {
    /// Every pending call of the assistant turn has a committed result.
    Continue(Run),
    /// At least one call still waits for an approval decision or deadline.
    Waiting(Run),
    /// Stop without issuing a new model request.
    Terminal(RunStatus, Option<String>),
}

enum CallResolution {
    /// A real tool result (success or error) was appended.
    Done,
    /// The call's outcome is unknown; the Run must finish Unknown.
    Unknown(String),
    /// Cancellation raced the call; the Run must finish Cancelled.
    Cancelled,
}

fn terminal_error(run: &Run) -> Option<String> {
    if run.status == RunStatus::Cancelled {
        None
    } else {
        run.terminal_reason.clone()
    }
}

/// Fencing check for one approval row against the committed invocation and the
/// policy requirement recomputed at resume time. Every binding field must match
/// exactly; a mismatch makes the approval stale and it can never authorize a
/// dispatch.
fn approval_matches(
    run: &Run,
    call: &PendingToolCall,
    approval: &Approval,
    payload_hash: &str,
    requirement: &ApprovalRequirement,
) -> bool {
    approval.run_id == run.id
        && approval.tool_call_id == call.call_id
        && approval.tool_name == call.name
        && approval.worker_id == requirement.worker_id
        && approval.working_dir == requirement.working_dir
        && approval.policy_version == requirement.policy_version
        && approval.payload_hash == payload_hash
        && approval.expires_at == requirement.expires_at
}

fn blocks_to_parts(blocks: &[ContentBlock]) -> Vec<ContentPart> {
    blocks
        .iter()
        .map(|block| match block {
            ContentBlock::Text { text } => ContentPart::Text { text: text.clone() },
            ContentBlock::Thinking {
                thinking,
                signature,
                redacted,
            } => ContentPart::Thinking {
                text: thinking.clone(),
                signature: signature.clone(),
                redacted: if *redacted { Some(true) } else { None },
            },
            ContentBlock::ToolCall {
                id,
                name,
                arguments,
            } => ContentPart::ToolCall {
                id: id.clone(),
                name: name.clone(),
                arguments: arguments.clone(),
            },
            ContentBlock::Image { mime_type, .. } => ContentPart::Json {
                value: serde_json::json!({
                    "type": "image",
                    "mimeType": mime_type,
                    "persisted": false,
                    "note": "binary image blocks are not yet offloaded by the V2 runtime",
                }),
            },
        })
        .collect()
}

fn message_to_draft(run_id: &str, message: &Message) -> Result<MessageDraft, EngineError> {
    Ok(match message {
        Message::User(user) => MessageDraft {
            id: None,
            run_id: Some(run_id.to_string()),
            role: MessageRole::User,
            message_type: "user".into(),
            source_type: "model_event".into(),
            source_id: None,
            status: EntryStatus::Complete,
            content: blocks_to_parts(&user.content),
            metadata: None,
        },
        Message::Assistant(assistant) => {
            let status = match assistant.stop_reason {
                StopReason::Stop | StopReason::Length | StopReason::ToolUse => {
                    EntryStatus::Complete
                }
                StopReason::Aborted => EntryStatus::Cancelled,
                StopReason::Error => EntryStatus::Failed,
            };
            MessageDraft {
                id: None,
                run_id: Some(run_id.to_string()),
                role: MessageRole::Assistant,
                message_type: "assistant".into(),
                source_type: "model".into(),
                source_id: assistant.response_id.clone(),
                status,
                content: blocks_to_parts(&assistant.content),
                metadata: Some(AssistantMetadata {
                    api: Some(assistant.api.clone()),
                    provider: Some(assistant.provider.clone()),
                    model: Some(assistant.model.clone()),
                    response_id: assistant.response_id.clone(),
                    usage: Some(assistant.usage.clone()),
                    error_message: assistant.error_message.clone(),
                    provider_meta: assistant.provider_meta.clone(),
                }),
            }
        }
        Message::ToolResult(result) => MessageDraft {
            id: None,
            run_id: Some(run_id.to_string()),
            role: MessageRole::ToolResult,
            message_type: "tool_result".into(),
            source_type: "tool".into(),
            source_id: Some(result.tool_call_id.clone()),
            status: EntryStatus::Complete,
            content: vec![ContentPart::ToolResult {
                tool_call_id: result.tool_call_id.clone(),
                tool_name: result.tool_name.clone(),
                content: blocks_to_parts(&result.content),
                is_error: result.is_error,
                outcome: Some(
                    if result.is_error {
                        "failed"
                    } else {
                        "succeeded"
                    }
                    .into(),
                ),
                details: result.details.clone(),
            }],
            metadata: None,
        },
    })
}

fn parts_to_blocks(parts: &[ContentPart]) -> Vec<ContentBlock> {
    parts
        .iter()
        .filter_map(|part| match part {
            ContentPart::Text { text } => Some(ContentBlock::Text { text: text.clone() }),
            ContentPart::Thinking {
                text,
                signature,
                redacted,
            } => Some(ContentBlock::Thinking {
                thinking: text.clone(),
                signature: signature.clone(),
                redacted: redacted.unwrap_or(false),
            }),
            ContentPart::ToolCall {
                id,
                name,
                arguments,
            } => Some(ContentBlock::ToolCall {
                id: id.clone(),
                name: name.clone(),
                arguments: arguments.clone(),
            }),
            ContentPart::Json { value } => Some(ContentBlock::Text {
                text: value.to_string(),
            }),
            ContentPart::ArtifactRef { artifact_id, .. } => Some(ContentBlock::Text {
                text: format!("[artifact {artifact_id}]"),
            }),
            ContentPart::ToolResult { .. } => None,
        })
        .collect()
}

fn entry_to_message(entry: &MessageEntry) -> Result<Option<Message>, EngineError> {
    Ok(match entry.role {
        MessageRole::User | MessageRole::System => Some(Message::User(UserMessage {
            content: parts_to_blocks(&entry.content),
            timestamp: entry.timestamp.max(0) as u64,
            provider_meta: None,
        })),
        MessageRole::Assistant => {
            let metadata = entry.metadata.clone().unwrap_or_default();
            let has_tool_calls = entry
                .content
                .iter()
                .any(|p| matches!(p, ContentPart::ToolCall { .. }));
            let stop_reason = match entry.status {
                EntryStatus::Complete if has_tool_calls => StopReason::ToolUse,
                EntryStatus::Complete => StopReason::Stop,
                EntryStatus::Cancelled => StopReason::Aborted,
                EntryStatus::Failed | EntryStatus::Unknown => StopReason::Error,
            };
            Some(Message::Assistant(AssistantMessage {
                content: parts_to_blocks(&entry.content),
                api: metadata.api.unwrap_or_else(|| "unknown".into()),
                provider: metadata.provider.unwrap_or_else(|| "unknown".into()),
                model: metadata.model.unwrap_or_else(|| "unknown".into()),
                response_id: metadata.response_id,
                usage: metadata.usage.unwrap_or_default(),
                stop_reason,
                error_message: metadata.error_message,
                timestamp: entry.timestamp.max(0) as u64,
                provider_meta: metadata.provider_meta,
            }))
        }
        MessageRole::ToolResult => {
            let Some(ContentPart::ToolResult {
                tool_call_id,
                tool_name,
                content,
                is_error,
                details,
                ..
            }) = entry
                .content
                .iter()
                .find(|p| matches!(p, ContentPart::ToolResult { .. }))
            else {
                return Err(EngineError::Integrity(format!(
                    "tool result entry {} has no tool_result part",
                    entry.id
                )));
            };
            Some(Message::ToolResult(ToolResultMessage {
                tool_call_id: tool_call_id.clone(),
                tool_name: tool_name.clone(),
                content: parts_to_blocks(content),
                details: details.clone(),
                is_error: *is_error,
                timestamp: entry.timestamp.max(0) as u64,
                provider_meta: None,
            }))
        }
    })
}
