//! Durable Run driver adapting the pure PI-style loop to the V2 engine.
//!
//! The loop remains an in-memory state machine. This driver pins a Run's input
//! watermark, records one durable model attempt before dispatch, commits complete
//! assistant/tool-result messages through `MessageEnd` events, and only then
//! finalizes the Run. A dispatched attempt without an observed terminal event is
//! never retried: its effect and Run become `unknown`.

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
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
    CompletionRequest, ContentBlock, ErrorReason, Message, Provider, StopReason, ToolDefinition,
    ToolResultMessage, UserMessage,
};

use crate::engine::{sha256_json, Engine};
use crate::error::EngineError;
use crate::model::{EffectKind, EffectOutcome, EffectStatus, MessageDraft, Run, RunStatus};
use crate::thread::{AssistantMetadata, ContentPart, EntryStatus, MessageEntry, MessageRole};
use crate::tools::{ToolBackend, ToolExecutionResult};

const DEFAULT_LEASE_MS: i64 = 30_000;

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
}

impl GatewayToolExecutor {
    fn new(
        engine: Engine,
        run: Run,
        backend: Arc<dyn ToolBackend>,
        tracker: Arc<ToolTaskTracker>,
    ) -> Self {
        Self {
            engine,
            run,
            backend,
            tracker,
        }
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
        let tool_name = call.tool_name.clone();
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
    let key = format!("tool:{run_id}:{}:{}", call.turn, call.tool_call_id);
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
    let executed = AssertUnwindSafe(backend.execute(&call, &cancel))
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
    cancel: CancelToken,
    tracker: Arc<Tracker>,
    current_turn: Arc<Mutex<u32>>,
    error: Arc<Mutex<Option<String>>>,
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
            }
            AgentEvent::MessageEnd { message } => {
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
}

impl RunDriver {
    pub fn new(
        engine: Engine,
        model: Arc<dyn ModelClient>,
        system_prompt: Option<impl Into<String>>,
        lease_owner: impl Into<String>,
    ) -> Self {
        Self {
            engine,
            model,
            tools: Arc::new(NoTools),
            system_prompt: system_prompt.map(Into::into),
            lease_owner: lease_owner.into(),
            lease_ms: DEFAULT_LEASE_MS,
            cancels: Arc::new(Mutex::new(HashMap::new())),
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
        self.cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&result.run_id);
        Ok(Some(result))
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
        let tracked_model: Arc<dyn ModelClient> = Arc::new(DurableModelClient {
            engine: self.engine.clone(),
            inner: Arc::clone(&self.model),
            run_id: run.id.clone(),
            tracker: Arc::clone(&tracker),
        });
        let sink_error = Arc::new(Mutex::new(None));
        let sink = PersistingSink {
            engine: self.engine.clone(),
            run_id: run.id.clone(),
            cancel: cancel.clone(),
            tracker: Arc::clone(&tracker),
            current_turn: Arc::new(Mutex::new(0)),
            error: Arc::clone(&sink_error),
        };
        let tool_tasks = Arc::new(ToolTaskTracker::default());
        let tools: Arc<dyn ToolExecutor> = Arc::new(GatewayToolExecutor::new(
            self.engine.clone(),
            run.clone(),
            Arc::clone(&self.tools),
            Arc::clone(&tool_tasks),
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
        let loop_status = Some(format!("{:?}", loop_result.status));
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
        if let Some(error) = persistence_error {
            terminal = RunStatus::Unknown;
            reason = Some(format!(
                "history persistence failed after dispatch: {error}"
            ));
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
            .into_iter()
            .filter(|e| e.seq <= run.base_seq)
            .filter(|e| !later_prompts.contains(&e.id))
            .collect();
        if let Some(prompt_id) = run.prompt_entry_id.as_deref() {
            if let Some(position) = entries.iter().position(|e| e.id == prompt_id) {
                let prompt = entries.remove(position);
                entries.push(prompt);
            }
        }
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

    /// Startup-only reconciliation. All `running`/`cancelling` Runs are assumed
    /// abandoned by a dead driver. Prepared effects are cancelled; dispatched
    /// effects become Unknown. A Run whose final assistant message is already
    /// committed is Completed without another model call. No model is called here.
    pub async fn recover_abandoned_runs(&self, thread_id: &str) -> Result<Vec<Run>, EngineError> {
        let mut recovered = Vec::new();
        for run in self.engine.list_runs(thread_id).await? {
            if !matches!(run.status, RunStatus::Running | RunStatus::Cancelling) {
                continue;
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
                details: None,
                is_error: *is_error,
                timestamp: entry.timestamp.max(0) as u64,
                provider_meta: None,
            }))
        }
    })
}
