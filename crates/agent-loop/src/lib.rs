//! PI-style agent loop kernel for the Personal Agent.
//!
//! The loop is a plain asynchronous state machine, never an actor or a persistence
//! owner: the outer Thread runtime owns the durable transcript and calls
//! [`AgentLoop::run`] (or [`AgentLoop::run_with`]) with a snapshot of committed
//! history. The loop appends the new user message, assistant turns and tool
//! results to its own owned copy and returns the full transcript in
//! [`RunResult`]. Nothing is written to disk, no task is spawned, and no real
//! clock is awaited by the kernel.
//!
//! # Shape of a run
//!
//! ```text
//! agent_start
//!   (optional) message_start/end            user message appended to the transcript
//!   repeat (at most `config.max_steps` model turns):
//!     turn_start
//!       ToolExecutor::definitions           once per turn, before preparing context
//!       ContextSource::build_context        once per model call, at the model boundary
//!       ModelClient::stream                 exactly one request per turn, never retried
//!         message_start
//!         message_update (assistant events; text/thinking/tool-call deltas)
//!         message_update (terminal Done or Error)
//!         message_end                       final assistant message is committed
//!       tool_execution_start/update/end     for each tool call, plus tool result messages
//!     turn_end
//! agent_end
//! ```
//!
//! # Semantics that matter to integrators
//!
//! * **Cancellation** is cooperative and injected with [`CancelToken`]. The token is
//!   checked at every await point and has priority over already-ready stream or tool
//!   events. Cancelling a stream aborts the partial assistant message
//!   (`StopReason::Aborted`), emits a terminal `AssistantMessageEvent::Error` update
//!   and commits the accumulated text, thinking and tool-call blocks before ending
//!   the run with [`RunStatus::Cancelled`]. A model request that was already sent is
//!   never sent again; an in-flight tool is never retried and is reported as a
//!   cancelled tool result whose outcome is unknown.
//! * **Failures are values.** Every run ends with `AgentEnd`, a [`RunStatus`] and an
//!   optional [`LoopError`]. Provider errors, a missing terminal stream event,
//!   a malformed stream, context/tool-port failures and the step limit are explicit
//!   failures; none is reported as a normal completion.
//! * **Tool policy.** Execution is sequential by default. Only when both
//!   [`LoopConfig::tool_execution`] and [`ToolExecutor::execution_mode`] declare a
//!   tool parallel may a contiguous run of such read-only calls run concurrently.
//!   Side-effecting tools always stay alone in their group. Explicit failures and
//!   panics inside a tool become error tool results that are handed back to the
//!   model. An `Unknown` tool outcome (dispatched, result no longer knowable) is
//!   committed as an error tool result and ends the run as
//!   [`LoopError::ToolOutcomeUnknown`]; nothing is replayed.
//! * **Ownership.** The caller's history is passed by value into [`RunInput`]; the
//!   loop clones only what it hands to ports. Messages keep their identity (tool
//!   call ids, provider metadata, timestamps) and are never rewritten; context
//!   transformations happen only inside [`ContextSource`] at the model boundary.
//!
//! # Attribution
//!
//! The event vocabulary, turn/tool lifecycle, and the cancellation and error
//! semantics follow `@earendil-works/pi-agent-core` (MIT). The explicit read-only
//! parallel policy and the determinate `unknown` tool outcome are informed by
//! `@oh-my-pi/pi-agent-core` (MIT). This crate is an independent Rust rewrite: it
//! embeds no TypeScript, requires neither Node, Bun nor OMP, and copies no upstream
//! source. `personal-agent-pi-ai` remains the single owner of model message and
//! stream event types; this crate only adds loop events, ports, configuration and
//! outcomes.
//!
//! # Deliberate simplifications relative to PI/OMP
//!
//! * No steering/follow-up queues, no before/after tool hooks, no auto-compaction,
//!   no `terminate` tool hint and no built-in tools. The outer runtime owns all of
//!   those policies; tools are whatever the injected [`ToolExecutor`] declares.
//! * Tool calls executed by the loop are taken from the terminal assistant message
//!   produced by `Done`. When the model stopped because of the output token limit
//!   (`DoneReason::Length`) the calls are reported as not executed instead of being
//!   run with possibly truncated arguments.
//! * A model stream error, an aborted provider stream or a missing terminal event
//!   ends the run; there is no automatic retry.
//! * `RunStatus::Cancelled` means the caller's token was observed (or a tool
//!   reported `Cancelled`); a provider-originated `ErrorReason::Aborted` without a
//!   caller cancel is a failure (`LoopError::ModelAborted`).

mod accumulator;
pub mod cancel;
pub mod config;
pub mod error;
pub mod events;
pub mod ports;
pub mod run;

pub use cancel::CancelToken;
pub use config::{
    default_is_context_overflow, ContextOverflowDetector, LoopConfig, DEFAULT_MAX_STEPS,
};
pub use error::{LoopError, RunStatus};
pub use events::AgentEvent;
pub use ports::{
    ChannelEventSink, ContextError, ContextInput, ContextSource, EventSink, IdentityContext,
    ModelClient, ModelContext, ModelError, ModelIdentity, ModelRequest, NoopEventSink,
    ToolExecutionMode, ToolExecutor, ToolInvocation, ToolOutcome, ToolPortError, ToolProgress,
    ToolProgressSink,
};
pub use run::{AgentLoop, RunInput, RunResult};
