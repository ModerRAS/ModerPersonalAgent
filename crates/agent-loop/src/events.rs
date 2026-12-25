//! Observable events emitted by the loop.

use personal_agent_pi_ai::{AssistantMessageEvent, Message, StopReason};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{LoopError, RunStatus};
use crate::ports::{ToolOutcome, ToolProgress};

/// Normalized loop event, in the spirit of PI's `AgentEvent`.
///
/// Ordering guarantees:
///
/// * `AgentStart` is the first event and `AgentEnd` is the last event of every run.
/// * A `TurnStart` is closed by exactly one `TurnEnd` carrying the same `turn`.
///   `turn` is 1-based and increases by one per model turn started.
/// * `MessageStart` / `MessageEnd` bracket every committed message. Assistant
///   `MessageUpdate` events appear between the start and end of the assistant
///   message; their last event is always `Done` or `Error`. Tool result messages
///   have no update events.
/// * `ToolExecutionStart` / `ToolExecutionEnd` bracket every tool call of an
///   assistant message, in call order at start; `ToolExecutionUpdate` events are
///   emitted before that call's End. In parallel groups Ends may interleave with
///   other calls' progress and follow completion order, while tool result messages
///   (and transcript order) always follow call order.
/// * `TurnEnd.new_messages` lists the messages committed during that turn;
///   `AgentEnd.new_messages` lists every message produced by the run, in order
///   (the user message, then per turn: assistant message, tool result messages).
///
/// The event stream is the loop's output only: token deltas are never written to a
/// mailbox or database by this crate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentEvent {
    /// A run started; no model request has been issued yet.
    AgentStart,
    /// The run finished. `error` is present exactly when `status` is `Failed`.
    AgentEnd {
        status: RunStatus,
        error: Option<LoopError>,
        new_messages: Vec<Message>,
    },
    /// A model turn started (1-based). Every started turn ends with `TurnEnd`.
    TurnStart { turn: u32 },
    /// A model turn ended, including turns that failed or were cancelled before any
    /// assistant message existed. `stop_reason` is the stop reason of the last
    /// assistant message committed in this turn, if any.
    TurnEnd {
        turn: u32,
        stop_reason: Option<StopReason>,
        new_messages: Vec<Message>,
    },
    /// A message is about to be committed to the run transcript.
    MessageStart { message: Message },
    /// A provider stream event for the assistant message currently streaming.
    MessageUpdate { event: AssistantMessageEvent },
    /// A message was committed. For assistant messages this is the final message
    /// (with `stop_reason` `Aborted`/`Error` and `error_message` set when relevant).
    MessageEnd { message: Message },
    /// A tool call is about to be dispatched (or rejected without dispatch).
    ToolExecutionStart {
        tool_call_id: String,
        tool_name: String,
        arguments: Value,
    },
    /// A tool reported partial progress through its `ToolProgressSink`.
    ToolExecutionUpdate {
        tool_call_id: String,
        tool_name: String,
        progress: ToolProgress,
    },
    /// The tool call settled. `outcome` is the normalized outcome: empty messages
    /// were filled in, panics became `Failed`, and tools that were dropped on
    /// cancellation became `Cancelled` (outcome unknown).
    ToolExecutionEnd {
        tool_call_id: String,
        tool_name: String,
        outcome: ToolOutcome,
    },
}
