//! The asynchronous agent loop state machine.

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use futures::future::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use personal_agent_pi_ai::{
    AssistantMessage, AssistantMessageEvent, ErrorReason, Message, StopReason, ToolCall,
    ToolDefinition, UserMessage,
};
use tokio::sync::mpsc;

use crate::accumulator::StreamAccumulator;
use crate::cancel::CancelToken;
use crate::config::LoopConfig;
use crate::error::{LoopError, RunStatus};
use crate::events::AgentEvent;
use crate::ports::{
    ContextInput, ContextSource, EventSink, IdentityContext, ModelClient, ModelContext,
    ModelRequest, ToolExecutionMode, ToolExecutor, ToolInvocation, ToolOutcome, ToolProgress,
    ToolProgressSink,
};

/// One parallel tool execution: resolves to `(call index, outcome)`.
type ToolFuture = Pin<Box<dyn Future<Output = (usize, ToolOutcome)> + Send>>;

/// Error text of an assistant message aborted by cancellation.
const CANCELLED_MESSAGE: &str =
    "model response was cancelled; the partial response was preserved and the request was not retried";
/// Error text used when a provider stream ended without `Done` or `Error`.
const MISSING_TERMINAL_MESSAGE: &str = "model stream ended without a terminal Done or Error event";

/// Input of [`AgentLoop::run_with`].
#[derive(Debug, Clone)]
pub struct RunInput {
    /// Transcript committed by earlier runs. The loop takes ownership, appends to it,
    /// and returns it as [`RunResult::messages`]; the caller's durable copy is not
    /// touched unless the caller hands over its own value.
    pub history: Vec<Message>,
    /// New user message appended to the history before the first model turn.
    pub user_message: Option<UserMessage>,
    /// Cancellation signal for this run.
    pub cancel: CancelToken,
}

impl RunInput {
    /// Continue from `history` without appending a user message (for example after a
    /// cancelled or failed run that the caller wants to resume).
    pub fn new(history: Vec<Message>, cancel: CancelToken) -> Self {
        Self {
            history,
            user_message: None,
            cancel,
        }
    }

    /// Append `user_message` before the first model turn.
    pub fn with_user_message(mut self, user_message: UserMessage) -> Self {
        self.user_message = Some(user_message);
        self
    }
}

/// Result of one run. The loop never mutates the caller's history: everything it
/// produced is returned here.
#[derive(Debug, Clone, PartialEq)]
pub struct RunResult {
    /// How the run ended.
    pub status: RunStatus,
    /// The failure, present exactly when `status == RunStatus::Failed`.
    pub error: Option<LoopError>,
    /// Messages produced by this run in order: the new user message (if any), then
    /// per turn the assistant message and its tool result messages.
    pub new_messages: Vec<Message>,
    /// The complete transcript after the run: input history followed by
    /// `new_messages`. This is what the outer runtime persists.
    pub messages: Vec<Message>,
    /// Number of model turns started (1-based turn numbers reach `turns`).
    pub turns: u32,
    /// Stop reason of the last assistant message committed by the run, if any.
    pub stop_reason: Option<StopReason>,
}

impl RunResult {
    /// Whether the run completed normally.
    pub fn is_ok(&self) -> bool {
        self.status == RunStatus::Completed
    }

    /// Consume the result and return the complete transcript.
    pub fn into_messages(self) -> Vec<Message> {
        self.messages
    }
}

/// Embeddable PI-style asynchronous agent loop.
///
/// The loop owns no task, channel, timer, database or global state: every call to
/// [`AgentLoop::run`] / [`AgentLoop::run_with`] is an independent state machine over
/// the injected ports and the owned transcript.
pub struct AgentLoop {
    model: Arc<dyn ModelClient>,
    tools: Arc<dyn ToolExecutor>,
    context: Arc<dyn ContextSource>,
    events: Arc<dyn EventSink>,
    config: LoopConfig,
}

impl AgentLoop {
    /// Create a loop with the default [`LoopConfig`] and [`IdentityContext`].
    pub fn new(
        model: Arc<dyn ModelClient>,
        tools: Arc<dyn ToolExecutor>,
        events: Arc<dyn EventSink>,
    ) -> Self {
        Self {
            model,
            tools,
            context: Arc::new(IdentityContext),
            events,
            config: LoopConfig::default(),
        }
    }

    /// Replace the context source used at the model-call boundary.
    pub fn with_context(mut self, context: Arc<dyn ContextSource>) -> Self {
        self.context = context;
        self
    }

    /// Replace the loop configuration.
    pub fn with_config(mut self, config: LoopConfig) -> Self {
        self.config = config;
        self
    }

    /// The active configuration.
    pub fn config(&self) -> &LoopConfig {
        &self.config
    }

    /// Run one user prompt appended to `history`.
    ///
    /// `history` is only read: it is cloned into the run. Use [`AgentLoop::run_with`]
    /// to hand over an owned history and avoid the clone.
    pub async fn run(
        &self,
        history: &[Message],
        prompt: UserMessage,
        cancel: CancelToken,
    ) -> RunResult {
        self.run_with(RunInput {
            history: history.to_vec(),
            user_message: Some(prompt),
            cancel,
        })
        .await
    }

    /// Continue a transcript without appending a new user message.
    pub async fn continue_run(&self, history: &[Message], cancel: CancelToken) -> RunResult {
        self.run_with(RunInput::new(history.to_vec(), cancel)).await
    }

    /// Run the loop on an owned input (history plus optional user message).
    pub async fn run_with(&self, input: RunInput) -> RunResult {
        let RunInput {
            history,
            user_message,
            cancel,
        } = input;
        let mut state = RunState::new(history);
        self.emit_event(&AgentEvent::AgentStart).await;
        if let Some(user_message) = user_message {
            let message = Message::User(user_message);
            self.emit_event(&AgentEvent::MessageStart {
                message: message.clone(),
            })
            .await;
            state.push_message(message.clone());
            self.emit_event(&AgentEvent::MessageEnd { message }).await;
        }

        loop {
            if cancel.is_cancelled() {
                state.status = RunStatus::Cancelled;
                break;
            }
            if state.turns as usize >= self.config.max_steps {
                state.status = RunStatus::Failed;
                state.error = Some(LoopError::MaxSteps {
                    max_steps: self.config.max_steps,
                });
                break;
            }
            let turn = state.turns + 1;
            state.turns = turn;
            state.turn_stop_reason = None;
            let turn_new_start = state.new_messages.len();
            self.emit_event(&AgentEvent::TurnStart { turn }).await;

            let tools = match self.load_tools(&cancel).await {
                Ok(tools) => Some(tools),
                Err(SetupFailure::Cancelled) => {
                    state.status = RunStatus::Cancelled;
                    None
                }
                Err(SetupFailure::Failed(error)) => {
                    state.status = RunStatus::Failed;
                    state.error = Some(error);
                    None
                }
            };
            let Some(tools) = tools else {
                self.emit_turn_end(&state, turn, turn_new_start).await;
                break;
            };

            let stop_after_turn = match self.model_turn(&mut state, turn, &tools, &cancel).await {
                ModelPhase::Cancelled => {
                    state.status = RunStatus::Cancelled;
                    Some(RunStatus::Cancelled)
                }
                ModelPhase::Failed => Some(RunStatus::Failed),
                ModelPhase::Done {
                    tool_calls,
                    stop_reason,
                } => {
                    if tool_calls.is_empty() {
                        // Natural completion: plain answer, or truncated answer without calls.
                        state.status = RunStatus::Completed;
                        Some(RunStatus::Completed)
                    } else if stop_reason == StopReason::Length {
                        // The response was cut off by the output limit; arguments may be incomplete.
                        let cancelled = self
                            .reject_truncated_calls(&mut state, &tool_calls, &cancel)
                            .await;
                        if cancelled || cancel.is_cancelled() {
                            state.status = RunStatus::Cancelled;
                            Some(RunStatus::Cancelled)
                        } else {
                            None
                        }
                    } else {
                        match self
                            .execute_tool_calls(&mut state, turn, &tool_calls, &tools, &cancel)
                            .await
                        {
                            Halt::Continue => None,
                            Halt::Cancelled => {
                                state.status = RunStatus::Cancelled;
                                Some(RunStatus::Cancelled)
                            }
                            Halt::Unknown {
                                tool_call_id,
                                tool_name,
                                message,
                            } => {
                                state.status = RunStatus::Failed;
                                state.error = Some(LoopError::ToolOutcomeUnknown {
                                    tool_call_id,
                                    tool_name,
                                    message,
                                });
                                Some(RunStatus::Failed)
                            }
                        }
                    }
                }
            };
            self.emit_turn_end(&state, turn, turn_new_start).await;
            if stop_after_turn.is_some() {
                break;
            }
            // Tool results are committed; loop for the next model turn. Cancellation and
            // the step limit are re-checked at the top of the loop.
        }

        self.emit_event(&AgentEvent::AgentEnd {
            status: state.status,
            error: state.error.clone(),
            new_messages: state.new_messages.clone(),
        })
        .await;
        RunResult {
            status: state.status,
            error: state.error,
            new_messages: state.new_messages,
            messages: state.transcript,
            turns: state.turns,
            stop_reason: state.last_stop_reason,
        }
    }

    async fn emit_event(&self, event: &AgentEvent) {
        self.events.emit(event).await;
    }

    async fn emit_turn_end(&self, state: &RunState, turn: u32, turn_new_start: usize) {
        let new_messages = state.new_messages[turn_new_start..].to_vec();
        self.emit_event(&AgentEvent::TurnEnd {
            turn,
            stop_reason: state.turn_stop_reason,
            new_messages,
        })
        .await;
    }

    /// Load the tool schemas for one turn. Cancellation has priority.
    async fn load_tools(&self, cancel: &CancelToken) -> Result<Vec<ToolDefinition>, SetupFailure> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(SetupFailure::Cancelled),
            result = self.tools.definitions(cancel) => match result {
                Ok(tools) => Ok(tools),
                Err(error) => Err(SetupFailure::Failed(LoopError::Tools { message: error.message })),
            },
        }
    }

    /// Build the model context at the model-call boundary. Cancellation has priority.
    async fn prepare_context(
        &self,
        turn: u32,
        transcript: &[Message],
        cancel: &CancelToken,
    ) -> Result<ModelContext, SetupFailure> {
        let input = ContextInput {
            turn,
            messages: transcript.to_vec(),
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(SetupFailure::Cancelled),
            result = self.context.build_context(input, cancel.clone()) => match result {
                Ok(context) => Ok(context),
                Err(error) => Err(SetupFailure::Failed(LoopError::Context { message: error.message })),
            },
        }
    }

    fn classify_model_failure(&self, message: &str, reason: ErrorReason) -> LoopError {
        match reason {
            ErrorReason::Aborted => LoopError::ModelAborted {
                message: message.to_owned(),
            },
            ErrorReason::Error => {
                if (self.config.context_overflow_detector)(message) {
                    LoopError::ContextOverflow {
                        message: message.to_owned(),
                    }
                } else {
                    LoopError::Model {
                        message: message.to_owned(),
                    }
                }
            }
        }
    }

    /// Consume one model stream: announce the assistant message, forward events, and
    /// commit exactly one final assistant message (completed, aborted or errored).
    async fn model_turn(
        &self,
        state: &mut RunState,
        turn: u32,
        tools: &[ToolDefinition],
        cancel: &CancelToken,
    ) -> ModelPhase {
        let context = match self.prepare_context(turn, &state.transcript, cancel).await {
            Ok(context) => context,
            Err(SetupFailure::Cancelled) => return ModelPhase::Cancelled,
            Err(SetupFailure::Failed(error)) => {
                state.status = RunStatus::Failed;
                state.error = Some(error);
                return ModelPhase::Failed;
            }
        };
        let request = ModelRequest {
            turn,
            system_prompt: context.system_prompt,
            messages: context.messages,
            tools: tools.to_vec(),
        };
        let identity = self.model.model_identity();

        // Issue the request. Cancellation while waiting means the request future was
        // dropped and is never reissued.
        let stream_result = tokio::select! {
            biased;
            _ = cancel.cancelled() => return ModelPhase::Cancelled,
            result = self.model.stream(request, cancel.clone()) => result,
        };
        let mut stream = match stream_result {
            Ok(stream) => stream,
            Err(error) => {
                if cancel.is_cancelled() {
                    return ModelPhase::Cancelled;
                }
                let text = if error.message.trim().is_empty() {
                    "model request failed without an error message".to_owned()
                } else {
                    error.message
                };
                let mut message =
                    AssistantMessage::empty(identity.api, identity.provider, identity.model);
                message.stop_reason = StopReason::Error;
                message.error_message = Some(text.clone());
                self.emit_event(&AgentEvent::MessageStart {
                    message: Message::Assistant(message.clone()),
                })
                .await;
                self.emit_event(&AgentEvent::MessageUpdate {
                    event: AssistantMessageEvent::Error {
                        reason: ErrorReason::Error,
                        error: message.clone(),
                    },
                })
                .await;
                state.record_assistant(&message);
                self.emit_event(&AgentEvent::MessageEnd {
                    message: Message::Assistant(message),
                })
                .await;
                state.status = RunStatus::Failed;
                state.error = Some(self.classify_model_failure(&text, ErrorReason::Error));
                return ModelPhase::Failed;
            }
        };

        let mut accumulator = StreamAccumulator::new(identity);
        let mut announced = false;
        loop {
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    // Preserve whatever was accumulated; never poll this stream again.
                    let aborted = accumulator.abort(CANCELLED_MESSAGE);
                    self.finish_assistant(state, aborted, !announced, Some(ErrorReason::Aborted)).await;
                    return ModelPhase::Cancelled;
                }
                next = stream.next() => next,
            };
            let Some(event) = next else {
                // Missing terminal event: turn it into an explicit protocol error.
                let failed = accumulator.fail_protocol(MISSING_TERMINAL_MESSAGE);
                let error = LoopError::ModelProtocol {
                    message: MISSING_TERMINAL_MESSAGE.to_owned(),
                };
                self.finish_assistant(state, failed, !announced, Some(ErrorReason::Error))
                    .await;
                state.status = RunStatus::Failed;
                state.error = Some(error);
                return ModelPhase::Failed;
            };
            match &event {
                AssistantMessageEvent::Start { partial } => {
                    if announced {
                        if let Err(protocol) = accumulator.apply(&event) {
                            return self
                                .fail_stream(state, &mut accumulator, protocol.message, false)
                                .await;
                        }
                    } else {
                        accumulator.start(partial);
                        announced = true;
                        self.emit_event(&AgentEvent::MessageStart {
                            message: Message::Assistant(partial.clone()),
                        })
                        .await;
                    }
                    self.emit_event(&AgentEvent::MessageUpdate { event }).await;
                }
                AssistantMessageEvent::Done { reason, message } => {
                    let final_message = accumulator.finish_done(*reason, message.clone());
                    if !announced {
                        self.emit_event(&AgentEvent::MessageStart {
                            message: Message::Assistant(final_message.clone()),
                        })
                        .await;
                    }
                    self.emit_event(&AgentEvent::MessageUpdate {
                        event: AssistantMessageEvent::Done {
                            reason: *reason,
                            message: final_message.clone(),
                        },
                    })
                    .await;
                    state.record_assistant(&final_message);
                    self.emit_event(&AgentEvent::MessageEnd {
                        message: Message::Assistant(final_message.clone()),
                    })
                    .await;
                    // The stream is dropped here; any events after the terminal are ignored.
                    return ModelPhase::Done {
                        stop_reason: final_message.stop_reason,
                        tool_calls: final_message.tool_calls(),
                    };
                }
                AssistantMessageEvent::Error { reason, error } => {
                    let final_message = accumulator.finish_error(*reason, error.clone());
                    if !announced {
                        self.emit_event(&AgentEvent::MessageStart {
                            message: Message::Assistant(final_message.clone()),
                        })
                        .await;
                    }
                    self.emit_event(&AgentEvent::MessageUpdate {
                        event: AssistantMessageEvent::Error {
                            reason: *reason,
                            error: final_message.clone(),
                        },
                    })
                    .await;
                    state.record_assistant(&final_message);
                    self.emit_event(&AgentEvent::MessageEnd {
                        message: Message::Assistant(final_message.clone()),
                    })
                    .await;
                    let text = final_message.error_message.clone().unwrap_or_default();
                    state.status = RunStatus::Failed;
                    state.error = Some(self.classify_model_failure(&text, *reason));
                    return ModelPhase::Failed;
                }
                other => {
                    let Some(snapshot) = partial_snapshot(other) else {
                        let detail = "provider stream yielded an event that is neither a lifecycle nor a terminal event";
                        return self
                            .fail_stream(state, &mut accumulator, detail.to_owned(), !announced)
                            .await;
                    };
                    if !announced {
                        // The provider skipped `Start`: announce a snapshot carrying its metadata.
                        accumulator.adopt_metadata(snapshot);
                        announced = true;
                        self.emit_event(&AgentEvent::MessageStart {
                            message: Message::Assistant(accumulator.snapshot()),
                        })
                        .await;
                    }
                    if let Err(protocol) = accumulator.apply(&event) {
                        return self
                            .fail_stream(state, &mut accumulator, protocol.message, false)
                            .await;
                    }
                    self.emit_event(&AgentEvent::MessageUpdate { event }).await;
                }
            }
        }
    }

    /// Commit an assistant message produced by the kernel itself (cancellation, missing
    /// terminal, malformed stream) and emit its synthetic terminal `Error` update.
    async fn finish_assistant(
        &self,
        state: &mut RunState,
        message: AssistantMessage,
        announce: bool,
        reason: Option<ErrorReason>,
    ) {
        if announce {
            self.emit_event(&AgentEvent::MessageStart {
                message: Message::Assistant(message.clone()),
            })
            .await;
        }
        if let Some(reason) = reason {
            self.emit_event(&AgentEvent::MessageUpdate {
                event: AssistantMessageEvent::Error {
                    reason,
                    error: message.clone(),
                },
            })
            .await;
        }
        state.record_assistant(&message);
        self.emit_event(&AgentEvent::MessageEnd {
            message: Message::Assistant(message),
        })
        .await;
    }

    /// Fail a stream that violated the event contract and commit the partial message.
    async fn fail_stream(
        &self,
        state: &mut RunState,
        accumulator: &mut StreamAccumulator,
        detail: String,
        announce: bool,
    ) -> ModelPhase {
        let text = format!("malformed model stream: {detail}");
        let failed = accumulator.fail_protocol(text.clone());
        self.finish_assistant(state, failed, announce, Some(ErrorReason::Error))
            .await;
        state.status = RunStatus::Failed;
        state.error = Some(LoopError::ModelProtocol { message: text });
        ModelPhase::Failed
    }

    /// Truncated (`DoneReason::Length`) assistant messages may carry tool calls with
    /// incomplete arguments. None of them is executed; each gets an error tool result.
    /// Returns whether cancellation stopped the reporting.
    async fn reject_truncated_calls(
        &self,
        state: &mut RunState,
        calls: &[ToolCall],
        cancel: &CancelToken,
    ) -> bool {
        let mut cancelled = false;
        for call in calls {
            if !cancelled && cancel.is_cancelled() {
                cancelled = true;
            }
            let outcome = if cancelled {
                not_executed_cancelled(&call.name)
            } else {
                truncated_call_outcome(&call.name)
            };
            self.record_unexecuted_call(state, call, outcome).await;
        }
        cancelled || cancel.is_cancelled()
    }

    /// Report a call that the kernel never dispatched: tool start, tool end and an
    /// error tool result message, in that order.
    async fn record_unexecuted_call(
        &self,
        state: &mut RunState,
        call: &ToolCall,
        outcome: ToolOutcome,
    ) {
        self.emit_tool_start(call).await;
        self.emit_tool_end(call, &outcome).await;
        self.commit_tool_result(state, call, &outcome).await;
    }

    async fn emit_tool_start(&self, call: &ToolCall) {
        self.emit_event(&AgentEvent::ToolExecutionStart {
            tool_call_id: call.id.clone(),
            tool_name: call.name.clone(),
            arguments: call.arguments.clone(),
        })
        .await;
    }

    async fn emit_tool_end(&self, call: &ToolCall, outcome: &ToolOutcome) {
        self.emit_event(&AgentEvent::ToolExecutionEnd {
            tool_call_id: call.id.clone(),
            tool_name: call.name.clone(),
            outcome: outcome.clone(),
        })
        .await;
    }

    async fn emit_tool_progress(&self, call: &ToolCall, progress: &ToolProgress) {
        self.emit_event(&AgentEvent::ToolExecutionUpdate {
            tool_call_id: call.id.clone(),
            tool_name: call.name.clone(),
            progress: progress.clone(),
        })
        .await;
    }

    /// Convert an outcome into a tool result message, commit it to the transcript and
    /// emit its `MessageStart` / `MessageEnd` events.
    async fn commit_tool_result(
        &self,
        state: &mut RunState,
        call: &ToolCall,
        outcome: &ToolOutcome,
    ) {
        let message = Message::ToolResult(outcome.to_result_message(call));
        self.emit_event(&AgentEvent::MessageStart {
            message: message.clone(),
        })
        .await;
        state.push_message(message.clone());
        self.emit_event(&AgentEvent::MessageEnd { message }).await;
    }

    fn is_parallel_tool(&self, name: &str, tools: &[ToolDefinition]) -> bool {
        self.config.tool_execution == ToolExecutionMode::Parallel
            && tools.iter().any(|definition| definition.name == name)
            && self.tools.execution_mode(name) == ToolExecutionMode::Parallel
    }

    /// Dispatch the tool calls of one assistant message.
    ///
    /// Calls are processed in order. Contiguous runs of explicitly parallel-safe
    /// calls form a concurrent group when the config allows it; every other call is
    /// dispatched alone. A tool call is dispatched at most once: after `Unknown` or
    /// `Cancelled` the remaining calls only receive error results.
    async fn execute_tool_calls(
        &self,
        state: &mut RunState,
        turn: u32,
        calls: &[ToolCall],
        tools: &[ToolDefinition],
        cancel: &CancelToken,
    ) -> Halt {
        let mut halt = Halt::Continue;
        let mut index = 0usize;
        while index < calls.len() {
            if !matches!(halt, Halt::Continue) {
                // An earlier call ended with an unknown outcome or cancelled the run.
                break;
            }
            if cancel.is_cancelled() {
                halt = Halt::Cancelled;
                break;
            }
            if self.is_parallel_tool(&calls[index].name, tools) {
                let mut end = index + 1;
                while end < calls.len() && self.is_parallel_tool(&calls[end].name, tools) {
                    end += 1;
                }
                halt = self
                    .run_parallel_group(state, turn, &calls[index..end], cancel)
                    .await;
                index = end;
            } else {
                halt = self
                    .run_sequential_call(state, turn, &calls[index], tools, cancel)
                    .await;
                index += 1;
            }
        }

        // Calls the loop never got to: pair every remaining tool call with an error
        // result so the transcript stays valid for a later resume.
        for call in &calls[index..] {
            let outcome = match &halt {
                Halt::Cancelled => not_executed_cancelled(&call.name),
                Halt::Unknown { tool_name, .. } => skipped_after_unknown(&call.name, tool_name),
                Halt::Continue => break,
            };
            self.record_unexecuted_call(state, call, outcome).await;
        }
        halt
    }

    /// Execute one call alone: start event, dispatch, end event, result message.
    async fn run_sequential_call(
        &self,
        state: &mut RunState,
        turn: u32,
        call: &ToolCall,
        tools: &[ToolDefinition],
        cancel: &CancelToken,
    ) -> Halt {
        self.emit_tool_start(call).await;
        let declared = tools.iter().any(|definition| definition.name == call.name);
        let outcome = if !declared {
            unknown_tool_outcome(&call.name)
        } else if cancel.is_cancelled() {
            // Cancelled while the start event was being delivered: do not dispatch.
            not_executed_cancelled(&call.name)
        } else {
            self.dispatch_tool(turn, call, cancel).await
        };
        let outcome = normalize_tool_outcome(outcome, &call.name);
        self.emit_tool_end(call, &outcome).await;
        self.commit_tool_result(state, call, &outcome).await;
        halt_from_outcome(call, &outcome, cancel)
    }

    /// Run one tool call and forward its progress updates until it settles or the run
    /// is cancelled. A panic inside the tool future is caught and reported as `Failed`.
    async fn dispatch_tool(&self, turn: u32, call: &ToolCall, cancel: &CancelToken) -> ToolOutcome {
        let (sender, mut receiver) = mpsc::unbounded_channel::<ToolProgress>();
        let progress: ToolProgressSink = Arc::new(move |update| {
            let _ = sender.send(update);
        });
        let invocation = ToolInvocation {
            turn,
            tool_call_id: call.id.clone(),
            tool_name: call.name.clone(),
            arguments: call.arguments.clone(),
        };
        let name = call.name.clone();
        let executor = Arc::clone(&self.tools);
        let tool_cancel = cancel.clone();
        let future = async move {
            AssertUnwindSafe(executor.execute(invocation, progress, tool_cancel))
                .catch_unwind()
                .await
        };
        futures::pin_mut!(future);
        let mut updates_open = true;
        let (outcome, completed) = loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break (dispatched_tool_cancelled(&name), false),
                result = &mut future => {
                    let outcome = match result {
                        Ok(outcome) => outcome,
                        Err(payload) => ToolOutcome::Failed {
                            message: format!("Tool `{name}` panicked: {}", panic_message(payload.as_ref())),
                            details: None,
                        },
                    };
                    break (outcome, true);
                }
                update = receiver.recv(), if updates_open => match update {
                    Some(update) => self.emit_tool_progress(call, &update).await,
                    None => updates_open = false,
                },
            }
        };
        if completed {
            // Emit progress that was queued before completion, before the caller emits
            // this call's execution-end event.
            while let Ok(update) = receiver.try_recv() {
                self.emit_tool_progress(call, &update).await;
            }
        }
        outcome
    }

    /// Run a contiguous group of explicitly parallel-safe calls concurrently.
    ///
    /// Starts are emitted in call order before any tool runs. Ends are emitted as
    /// each call settles (completion order), progress as it is reported. Once every
    /// call settled or the run was cancelled, tool result messages are committed in
    /// call order so the transcript is deterministic.
    async fn run_parallel_group(
        &self,
        state: &mut RunState,
        turn: u32,
        calls: &[ToolCall],
        cancel: &CancelToken,
    ) -> Halt {
        for call in calls {
            self.emit_tool_start(call).await;
        }
        let dispatched = !cancel.is_cancelled();
        let mut outcomes: Vec<Option<ToolOutcome>> = calls.iter().map(|_| None).collect();
        if dispatched {
            let (sender, mut receiver) = mpsc::unbounded_channel::<(usize, ToolProgress)>();
            let mut futures: Vec<Option<ToolFuture>> = Vec::with_capacity(calls.len());
            for (index, call) in calls.iter().enumerate() {
                let executor = Arc::clone(&self.tools);
                let invocation = ToolInvocation {
                    turn,
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    arguments: call.arguments.clone(),
                };
                let progress: ToolProgressSink = {
                    let sender = sender.clone();
                    Arc::new(move |update| {
                        let _ = sender.send((index, update));
                    })
                };
                let tool_cancel = cancel.clone();
                let name = call.name.clone();
                let future: ToolFuture = Box::pin(async move {
                    let result =
                        AssertUnwindSafe(executor.execute(invocation, progress, tool_cancel))
                            .catch_unwind()
                            .await;
                    let outcome = match result {
                        Ok(outcome) => outcome,
                        Err(payload) => ToolOutcome::Failed {
                            message: format!(
                                "Tool `{name}` panicked: {}",
                                panic_message(payload.as_ref())
                            ),
                            details: None,
                        },
                    };
                    (index, outcome)
                });
                futures.push(Some(future));
            }
            // Only running tools keep senders now.
            drop(sender);

            // Kick off every tool once before waiting for any completion. Polling only
            // `FuturesUnordered::next` would stop at the first ready tool, so an
            // immediately-cancelled call could prevent its siblings from ever starting
            // even though their `ToolExecutionStart` events were already emitted. After
            // this loop every dispatched call has really been polled, and a call that is
            // dropped by cancellation is truthfully reported as cancelled after dispatch.
            let mut immediate: Vec<Option<ToolOutcome>> = (0..calls.len()).map(|_| None).collect();
            for (index, slot) in futures.iter_mut().enumerate() {
                let mut finished_now = None;
                if let Some(future) = slot.as_mut() {
                    if let Poll::Ready((completed_index, raw)) = futures::poll!(future.as_mut()) {
                        debug_assert_eq!(completed_index, index);
                        finished_now = Some((completed_index, raw));
                    }
                }
                if let Some((completed_index, raw)) = finished_now {
                    *slot = None;
                    immediate[completed_index] = Some(raw);
                }
            }
            // Progress reported during the kick-off is emitted before any end event.
            while let Ok((update_index, progress)) = receiver.try_recv() {
                self.emit_tool_progress(&calls[update_index], &progress)
                    .await;
            }
            // Tools that completed synchronously are settled in call order.
            for (index, raw) in immediate.into_iter().enumerate() {
                if let Some(raw) = raw {
                    let call = &calls[index];
                    let outcome = normalize_tool_outcome(raw, &call.name);
                    self.emit_tool_end(call, &outcome).await;
                    if matches!(outcome, ToolOutcome::Cancelled { .. }) {
                        // A tool reporting cancellation cancels the rest of the run.
                        cancel.cancel();
                    }
                    outcomes[index] = Some(outcome);
                }
            }
            let mut pending: FuturesUnordered<ToolFuture> = FuturesUnordered::new();
            for future in futures.into_iter().flatten() {
                pending.push(future);
            }
            let mut updates_open = true;
            while !pending.is_empty() {
                // The select finishes (and releases its borrow of `receiver`) before the
                // handler runs, so a completion handler can drain queued progress.
                let signal = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => BatchSignal::Cancelled,
                    completed = pending.next() => match completed {
                        Some((index, outcome)) => BatchSignal::Completed(index, outcome),
                        None => continue,
                    },
                    update = receiver.recv(), if updates_open => BatchSignal::Update(update),
                };
                match signal {
                    BatchSignal::Cancelled => break,
                    BatchSignal::Update(Some((index, progress))) => {
                        self.emit_tool_progress(&calls[index], &progress).await;
                    }
                    BatchSignal::Update(None) => updates_open = false,
                    BatchSignal::Completed(index, raw) => {
                        // Flush progress queued before this tool completed so that every
                        // update is emitted before its call's execution-end event.
                        while let Ok((update_index, progress)) = receiver.try_recv() {
                            self.emit_tool_progress(&calls[update_index], &progress)
                                .await;
                        }
                        let call = &calls[index];
                        let outcome = normalize_tool_outcome(raw, &call.name);
                        self.emit_tool_end(call, &outcome).await;
                        if matches!(outcome, ToolOutcome::Cancelled { .. }) {
                            // A tool reporting cancellation cancels the rest of the run.
                            cancel.cancel();
                        }
                        outcomes[index] = Some(outcome);
                    }
                }
            }
            // Drop every tool future that is still running: their effects are unknown.
            drop(pending);
        }
        // In-flight calls dropped by cancellation (or never dispatched) get an end event.
        for (index, slot) in outcomes.iter_mut().enumerate() {
            if slot.is_none() {
                let call = &calls[index];
                let outcome = if dispatched {
                    dispatched_tool_cancelled(&call.name)
                } else {
                    not_executed_cancelled(&call.name)
                };
                self.emit_tool_end(call, &outcome).await;
                *slot = Some(outcome);
            }
        }

        // Classify the batch before committing results: unknown beats cancelled.
        let mut halt = Halt::Continue;
        for (index, outcome) in outcomes.iter().enumerate() {
            if let Some(ToolOutcome::Unknown { message, .. }) = outcome {
                halt = Halt::Unknown {
                    tool_call_id: calls[index].id.clone(),
                    tool_name: calls[index].name.clone(),
                    message: message.clone(),
                };
                break;
            }
        }
        if matches!(halt, Halt::Continue) {
            for outcome in outcomes.iter().flatten() {
                if matches!(outcome, ToolOutcome::Cancelled { .. }) {
                    cancel.cancel();
                    halt = Halt::Cancelled;
                    break;
                }
            }
        }

        // Commit tool result messages in call order, regardless of completion order.
        for (index, call) in calls.iter().enumerate() {
            let outcome = outcomes[index]
                .take()
                .expect("every parallel tool call has an outcome");
            self.commit_tool_result(state, call, &outcome).await;
        }
        halt
    }
}

// ---------------------------------------------------------------------------
// Internal state
// ---------------------------------------------------------------------------

/// Setup of one turn failed before a model stream existed.
enum SetupFailure {
    Cancelled,
    Failed(LoopError),
}

/// Outcome of consuming one model turn.
enum ModelPhase {
    /// Terminal `Done` observed and the assistant message committed.
    Done {
        tool_calls: Vec<ToolCall>,
        stop_reason: StopReason,
    },
    /// A failure was recorded in the run state; no further work this turn.
    Failed,
    /// The caller cancelled; the partial assistant message (if any) is committed.
    Cancelled,
}

/// What the tool phase means for the rest of the run.
enum Halt {
    Continue,
    Cancelled,
    Unknown {
        tool_call_id: String,
        tool_name: String,
        message: String,
    },
}

/// One wake-up while waiting for a group of parallel-safe tools.
enum BatchSignal {
    Cancelled,
    Completed(usize, ToolOutcome),
    Update(Option<(usize, ToolProgress)>),
}

struct RunState {
    /// Loop-owned transcript: input history plus everything committed by this run.
    transcript: Vec<Message>,
    /// Only the messages committed by this run, in order.
    new_messages: Vec<Message>,
    /// Number of model turns started.
    turns: u32,
    /// Stop reason of the last assistant message of the current turn.
    turn_stop_reason: Option<StopReason>,
    /// Stop reason of the last assistant message of the run.
    last_stop_reason: Option<StopReason>,
    status: RunStatus,
    error: Option<LoopError>,
}

impl RunState {
    fn new(history: Vec<Message>) -> Self {
        Self {
            transcript: history,
            new_messages: Vec::new(),
            turns: 0,
            turn_stop_reason: None,
            last_stop_reason: None,
            status: RunStatus::Completed,
            error: None,
        }
    }

    fn push_message(&mut self, message: Message) {
        self.transcript.push(message.clone());
        self.new_messages.push(message);
    }

    fn record_assistant(&mut self, message: &AssistantMessage) {
        self.turn_stop_reason = Some(message.stop_reason);
        self.last_stop_reason = Some(message.stop_reason);
        self.push_message(Message::Assistant(message.clone()));
    }
}

/// The `partial` snapshot of any non-terminal assistant stream event.
fn partial_snapshot(event: &AssistantMessageEvent) -> Option<&AssistantMessage> {
    match event {
        AssistantMessageEvent::Start { partial }
        | AssistantMessageEvent::TextStart { partial, .. }
        | AssistantMessageEvent::TextDelta { partial, .. }
        | AssistantMessageEvent::TextEnd { partial, .. }
        | AssistantMessageEvent::ThinkingStart { partial, .. }
        | AssistantMessageEvent::ThinkingDelta { partial, .. }
        | AssistantMessageEvent::ThinkingEnd { partial, .. }
        | AssistantMessageEvent::ToolCallStart { partial, .. }
        | AssistantMessageEvent::ToolCallDelta { partial, .. }
        | AssistantMessageEvent::ToolCallEnd { partial, .. } => Some(partial),
        AssistantMessageEvent::Done { .. } | AssistantMessageEvent::Error { .. } => None,
    }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(text) = payload.downcast_ref::<&'static str>() {
        (*text).to_owned()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "unknown panic payload".to_owned()
    }
}

fn unknown_tool_outcome(name: &str) -> ToolOutcome {
    ToolOutcome::Failed {
        message: format!("Tool `{name}` is not available: it was not declared by the tool executor. The call was not dispatched."),
        details: None,
    }
}

fn truncated_call_outcome(name: &str) -> ToolOutcome {
    ToolOutcome::Failed {
        message: format!(
            "Tool call `{name}` was not executed: the assistant response reached the output token limit, so its arguments may be truncated. Re-issue the call with complete arguments."
        ),
        details: None,
    }
}

fn not_executed_cancelled(name: &str) -> ToolOutcome {
    ToolOutcome::Cancelled {
        message: format!("Tool call `{name}` was not executed because the run was cancelled."),
        details: None,
    }
}

fn dispatched_tool_cancelled(name: &str) -> ToolOutcome {
    ToolOutcome::Cancelled {
        message: format!(
            "Tool call `{name}` was cancelled after dispatch. Its outcome is unknown; it was not retried and must not be replayed automatically."
        ),
        details: None,
    }
}

fn skipped_after_unknown(name: &str, unknown_name: &str) -> ToolOutcome {
    ToolOutcome::Failed {
        message: format!(
            "Tool call `{name}` was not executed because an earlier tool call (`{unknown_name}`) ended with an unknown outcome and the run was stopped."
        ),
        details: None,
    }
}

/// Fill in a missing message text so every outcome carries a determinate explanation.
fn normalize_tool_outcome(outcome: ToolOutcome, name: &str) -> ToolOutcome {
    match outcome {
        ToolOutcome::Success { content, details } => ToolOutcome::Success { content, details },
        ToolOutcome::Failed { message, details } => ToolOutcome::Failed {
            message: if message.trim().is_empty() {
                format!("Tool `{name}` failed without reporting a reason.")
            } else {
                message
            },
            details,
        },
        ToolOutcome::Unknown { message, details } => ToolOutcome::Unknown {
            message: if message.trim().is_empty() {
                format!("Tool `{name}` was dispatched but its outcome is unknown.")
            } else {
                message
            },
            details,
        },
        ToolOutcome::Cancelled { message, details } => {
            ToolOutcome::Cancelled {
                message: if message.trim().is_empty() {
                    format!("Tool `{name}` was cancelled; its outcome is unknown and it was not retried.")
                } else {
                    message
                },
                details,
            }
        }
    }
}

fn halt_from_outcome(call: &ToolCall, outcome: &ToolOutcome, cancel: &CancelToken) -> Halt {
    match outcome {
        ToolOutcome::Success { .. } | ToolOutcome::Failed { .. } => Halt::Continue,
        ToolOutcome::Unknown { message, .. } => Halt::Unknown {
            tool_call_id: call.id.clone(),
            tool_name: call.name.clone(),
            message: message.clone(),
        },
        ToolOutcome::Cancelled { .. } => {
            // A tool that reports cancellation cancels the rest of the run.
            cancel.cancel();
            Halt::Cancelled
        }
    }
}
