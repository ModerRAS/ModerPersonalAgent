//! JSON request/response DTOs. Engine domain types are mapped into stable,
//! explicit wire shapes so internal schema changes do not silently leak.

use personal_agent_engine::{Agent, Approval, MessageEntry, Run, ThreadInfo};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Requests
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct CreateAgentRequest {
    pub name: String,
}

#[derive(Debug, Deserialize)]
pub struct CreateThreadRequest {
    pub owner_agent_id: String,
    #[serde(default)]
    pub purpose: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SubmitMessageRequest {
    pub text: String,
}

#[derive(Debug, Deserialize)]
pub struct DecideApprovalRequest {
    pub approve: bool,
    pub decided_by: String,
}

#[derive(Debug, Deserialize)]
pub struct ListThreadsQuery {
    #[serde(default)]
    pub owner_agent_id: Option<String>,
    /// Page size as a decimal string (`1..=200`, default 100).
    #[serde(default)]
    pub limit: Option<String>,
    /// Opaque keyset cursor copied from a previous `next_cursor`.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Query for `GET /v2/threads/{id}/runs`.
#[derive(Debug, Deserialize)]
pub struct ListRunsQuery {
    /// Page size as a decimal string (`1..=200`, default 100).
    #[serde(default)]
    pub limit: Option<String>,
    /// Opaque keyset cursor copied from a previous `next_cursor`.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Query for `GET /v2/runs/{id}/approvals`.
#[derive(Debug, Deserialize)]
pub struct ListApprovalsQuery {
    /// Page size as a decimal string (`1..=200`, default 100).
    #[serde(default)]
    pub limit: Option<String>,
    /// Opaque keyset cursor copied from a previous `next_cursor`.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Query for `GET /v2/threads/{id}/messages`.
#[derive(Debug, Deserialize)]
pub struct ListMessagesQuery {
    /// Return only messages with `seq` strictly greater than this decimal u64.
    #[serde(default)]
    pub after_seq: Option<String>,
    /// Page size as a decimal string (`1..=200`, default 100).
    #[serde(default)]
    pub limit: Option<String>,
}

// ---------------------------------------------------------------------------
// Responses
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
pub struct HealthDto {
    pub status: &'static str,
    pub runtime: &'static str,
    pub db: &'static str,
    pub version: &'static str,
}

#[derive(Debug, Serialize)]
pub struct AgentDto {
    pub id: String,
    pub name: String,
    pub status: String,
    pub created_at: i64,
    pub updated_at: i64,
}

impl From<Agent> for AgentDto {
    fn from(agent: Agent) -> Self {
        Self {
            id: agent.id,
            name: agent.name,
            status: agent.status,
            created_at: agent.created_at,
            updated_at: agent.updated_at,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ThreadDto {
    pub id: String,
    pub owner_agent_id: String,
    pub purpose: Option<String>,
    pub metadata: serde_json::Value,
    pub head_entry_id: Option<String>,
    pub head_seq: u64,
    pub next_seq: u64,
    pub revision: u64,
    pub created_at: i64,
}

impl From<ThreadInfo> for ThreadDto {
    fn from(thread: ThreadInfo) -> Self {
        Self {
            id: thread.id,
            owner_agent_id: thread.owner_agent_id,
            purpose: thread.purpose,
            metadata: thread.metadata,
            head_entry_id: thread.head_entry_id,
            head_seq: thread.head_seq,
            next_seq: thread.next_seq,
            revision: thread.revision,
            created_at: thread.created_at,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ThreadListDto {
    pub owner_agent_id: String,
    pub threads: Vec<ThreadDto>,
    /// True when at least one further thread exists after this page.
    pub has_more: bool,
    /// Opaque cursor for the next page; `null` when `has_more` is false.
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RunDto {
    pub id: String,
    pub thread_id: String,
    pub status: String,
    pub trigger_type: String,
    pub prompt_entry_id: Option<String>,
    pub base_entry_id: Option<String>,
    pub base_seq: u64,
    pub wait_kind: Option<String>,
    pub wait_ref: Option<String>,
    pub wait_deadline_at: Option<i64>,
    pub cancel_requested: bool,
    pub terminal_reason: Option<String>,
    pub terminal_entry_id: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
}

impl From<Run> for RunDto {
    fn from(run: Run) -> Self {
        Self {
            id: run.id,
            thread_id: run.thread_id,
            status: run.status.as_str().to_owned(),
            trigger_type: run.trigger_type,
            prompt_entry_id: run.prompt_entry_id,
            base_entry_id: run.base_entry_id,
            base_seq: run.base_seq,
            wait_kind: run.wait_kind.map(|kind| kind.as_str().to_owned()),
            wait_ref: run.wait_ref,
            wait_deadline_at: run.wait_deadline_at,
            cancel_requested: run.cancel_requested,
            terminal_reason: run.terminal_reason,
            terminal_entry_id: run.terminal_entry_id,
            created_at: run.created_at,
            updated_at: run.updated_at,
            started_at: run.started_at,
            finished_at: run.finished_at,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct RunListDto {
    pub thread_id: String,
    pub runs: Vec<RunDto>,
    /// True when at least one further run exists after this page.
    pub has_more: bool,
    /// Opaque cursor for the next page; `null` when `has_more` is false.
    pub next_cursor: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct MessageListDto {
    pub thread_id: String,
    pub messages: Vec<MessageEntry>,
    /// `seq` of the last returned message when `has_more` is true; otherwise
    /// `null`. Pass it as `after_seq` to fetch the following page.
    pub next_after_seq: Option<u64>,
    /// True when at least one further committed message exists after this page.
    pub has_more: bool,
}

/// Returned by `POST /v2/threads/{id}/messages` with `202 Accepted` once the
/// user entry and its pending Run are durable. The model/tool work happens
/// detached; poll messages, runs and approvals for progress.
#[derive(Debug, Serialize)]
pub struct SubmitMessageResponse {
    pub message_id: String,
    pub run_id: String,
    pub message: MessageEntry,
}

#[derive(Debug, Serialize)]
pub struct ApprovalDto {
    pub id: String,
    pub run_id: String,
    pub tool_call_id: String,
    pub tool_name: String,
    pub worker_id: Option<String>,
    pub working_dir: Option<String>,
    pub payload_hash: String,
    pub policy_version: String,
    pub status: String,
    pub requested_at: i64,
    pub expires_at: Option<i64>,
    pub decided_at: Option<i64>,
    pub decided_by: Option<String>,
}

impl From<Approval> for ApprovalDto {
    fn from(approval: Approval) -> Self {
        Self {
            id: approval.id,
            run_id: approval.run_id,
            tool_call_id: approval.tool_call_id,
            tool_name: approval.tool_name,
            worker_id: approval.worker_id,
            working_dir: approval.working_dir,
            payload_hash: approval.payload_hash,
            policy_version: approval.policy_version,
            status: approval.status.as_str().to_owned(),
            requested_at: approval.requested_at,
            expires_at: approval.expires_at,
            decided_at: approval.decided_at,
            decided_by: approval.decided_by,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ApprovalListDto {
    pub run_id: String,
    pub approvals: Vec<ApprovalDto>,
    /// True when at least one further approval exists after this page.
    pub has_more: bool,
    /// Opaque cursor for the next page; `null` when `has_more` is false.
    pub next_cursor: Option<String>,
}
