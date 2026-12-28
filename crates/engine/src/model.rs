//! Public control-plane and transcript-domain types.

use sqlx::FromRow;

use crate::error::EngineError;
use crate::thread::{AssistantMetadata, ContentPart, EntryStatus, MessageRole};

pub const RUN_COLUMNS: &str = "id, thread_id, status, trigger_type, prompt_entry_id, base_entry_id, base_seq, lease_owner, lease_expires_at, wait_kind, wait_ref, wait_generation, wait_deadline_at, cancel_requested, terminal_reason, terminal_entry_id, created_at, updated_at, started_at, finished_at";
pub const EFFECT_COLUMNS: &str = "id, run_id, thread_id, kind, idempotency_key, target_key, payload_hash, status, attempt_no, fence_epoch, result_hash, error_code, created_at, updated_at, dispatched_at, finished_at";
pub const APPROVAL_COLUMNS: &str = "id, run_id, tool_call_id, tool_name, worker_id, working_dir, payload_hash, policy_version, status, requested_at, expires_at, decided_at, decided_by";
pub const BUDGET_COLUMNS: &str = "id, run_id, attempt_id, category, pricing_version, reserved_micros, settled_micros, state, created_at, updated_at";

#[derive(Debug, Clone, FromRow)]
pub struct Agent {
    pub id: String,
    pub name: String,
    pub status: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, FromRow)]
pub struct ThreadRow {
    pub id: String,
    pub owner_agent_id: String,
    pub purpose: Option<String>,
    pub metadata_json: String,
    pub head_entry_id: Option<String>,
    pub head_seq: i64,
    pub next_seq: i64,
    pub revision: i64,
    pub created_at: i64,
}

impl ThreadRow {
    pub fn into_info(self) -> Result<ThreadInfo, EngineError> {
        let metadata = serde_json::from_str(&self.metadata_json)?;
        Ok(ThreadInfo {
            id: self.id,
            owner_agent_id: self.owner_agent_id,
            purpose: self.purpose,
            metadata,
            head_entry_id: self.head_entry_id,
            head_seq: self.head_seq as u64,
            next_seq: self.next_seq as u64,
            revision: self.revision as u64,
            created_at: self.created_at,
        })
    }
}

#[derive(Debug, Clone)]
pub struct ThreadInfo {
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

/// Input for a new complete message entry. The engine supplies id, parent and seq.
#[derive(Debug, Clone)]
pub struct MessageDraft {
    pub id: Option<String>,
    pub run_id: Option<String>,
    pub role: MessageRole,
    pub message_type: String,
    pub source_type: String,
    pub source_id: Option<String>,
    pub status: EntryStatus,
    pub content: Vec<ContentPart>,
    pub metadata: Option<AssistantMetadata>,
}

impl MessageDraft {
    pub fn user(text: impl Into<String>) -> Self {
        Self {
            id: None,
            run_id: None,
            role: MessageRole::User,
            message_type: "user".into(),
            source_type: "api".into(),
            source_id: None,
            status: EntryStatus::Complete,
            content: vec![ContentPart::text(text)],
            metadata: None,
        }
    }

    pub fn assistant(
        run_id: impl Into<String>,
        content: Vec<ContentPart>,
        status: EntryStatus,
    ) -> Self {
        Self {
            id: None,
            run_id: Some(run_id.into()),
            role: MessageRole::Assistant,
            message_type: "assistant".into(),
            source_type: "model".into(),
            source_id: None,
            status,
            content,
            metadata: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SubmittedMessage {
    pub message: crate::thread::MessageEntry,
    pub run_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStatus {
    Pending,
    Running,
    Waiting,
    Cancelling,
    Completed,
    Failed,
    Cancelled,
    Unknown,
}

impl RunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Waiting => "waiting",
            Self::Cancelling => "cancelling",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Unknown => "unknown",
        }
    }

    pub fn parse(value: &str) -> Result<Self, EngineError> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "waiting" => Ok(Self::Waiting),
            "cancelling" => Ok(Self::Cancelling),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "cancelled" => Ok(Self::Cancelled),
            "unknown" => Ok(Self::Unknown),
            other => Err(EngineError::Integrity(format!(
                "unknown run status {other}"
            ))),
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Cancelled | Self::Unknown
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitKind {
    Approval,
    Worker,
    Continuation,
    Timer,
    Delegation,
}

impl WaitKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Approval => "approval",
            Self::Worker => "worker",
            Self::Continuation => "continuation",
            Self::Timer => "timer",
            Self::Delegation => "delegation",
        }
    }

    pub fn parse(value: &str) -> Result<Self, EngineError> {
        match value {
            "approval" => Ok(Self::Approval),
            "worker" => Ok(Self::Worker),
            "continuation" => Ok(Self::Continuation),
            "timer" => Ok(Self::Timer),
            "delegation" => Ok(Self::Delegation),
            other => Err(EngineError::Integrity(format!("unknown wait kind {other}"))),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Run {
    pub id: String,
    pub thread_id: String,
    pub status: RunStatus,
    pub trigger_type: String,
    /// The user message that shall be answered by this Run, even when the input
    /// watermark is pinned later at claim time.
    pub prompt_entry_id: Option<String>,
    pub base_entry_id: Option<String>,
    pub base_seq: u64,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<i64>,
    pub wait_kind: Option<WaitKind>,
    pub wait_ref: Option<String>,
    pub wait_generation: i64,
    pub wait_deadline_at: Option<i64>,
    pub cancel_requested: bool,
    pub terminal_reason: Option<String>,
    pub terminal_entry_id: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
}

#[derive(FromRow)]
pub struct RunRow {
    id: String,
    thread_id: String,
    status: String,
    trigger_type: String,
    prompt_entry_id: Option<String>,
    base_entry_id: Option<String>,
    base_seq: i64,
    lease_owner: Option<String>,
    lease_expires_at: Option<i64>,
    wait_kind: Option<String>,
    wait_ref: Option<String>,
    wait_generation: i64,
    wait_deadline_at: Option<i64>,
    cancel_requested: i64,
    terminal_reason: Option<String>,
    terminal_entry_id: Option<String>,
    created_at: i64,
    updated_at: i64,
    started_at: Option<i64>,
    finished_at: Option<i64>,
}

impl RunRow {
    pub fn into_run(self) -> Result<Run, EngineError> {
        Ok(Run {
            id: self.id,
            thread_id: self.thread_id,
            status: RunStatus::parse(&self.status)?,
            trigger_type: self.trigger_type,
            prompt_entry_id: self.prompt_entry_id,
            base_entry_id: self.base_entry_id,
            base_seq: self.base_seq as u64,
            lease_owner: self.lease_owner,
            lease_expires_at: self.lease_expires_at,
            wait_kind: self.wait_kind.as_deref().map(WaitKind::parse).transpose()?,
            wait_ref: self.wait_ref,
            wait_generation: self.wait_generation,
            wait_deadline_at: self.wait_deadline_at,
            cancel_requested: self.cancel_requested != 0,
            terminal_reason: self.terminal_reason,
            terminal_entry_id: self.terminal_entry_id,
            created_at: self.created_at,
            updated_at: self.updated_at,
            started_at: self.started_at,
            finished_at: self.finished_at,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectKind {
    Model,
    Worker,
    Approval,
    Delegation,
    Delivery,
    Tool,
    Internal,
}

impl EffectKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Worker => "worker",
            Self::Approval => "approval",
            Self::Delegation => "delegation",
            Self::Delivery => "delivery",
            Self::Tool => "tool",
            Self::Internal => "internal",
        }
    }

    pub fn parse(value: &str) -> Result<Self, EngineError> {
        match value {
            "model" => Ok(Self::Model),
            "worker" => Ok(Self::Worker),
            "approval" => Ok(Self::Approval),
            "delegation" => Ok(Self::Delegation),
            "delivery" => Ok(Self::Delivery),
            "tool" => Ok(Self::Tool),
            "internal" => Ok(Self::Internal),
            other => Err(EngineError::Integrity(format!(
                "unknown effect kind {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectStatus {
    Prepared,
    Dispatched,
    Succeeded,
    Failed,
    Cancelled,
    Unknown,
}

impl EffectStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::Dispatched => "dispatched",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Unknown => "unknown",
        }
    }

    pub fn parse(value: &str) -> Result<Self, EngineError> {
        match value {
            "prepared" => Ok(Self::Prepared),
            "dispatched" => Ok(Self::Dispatched),
            "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed),
            "cancelled" => Ok(Self::Cancelled),
            "unknown" => Ok(Self::Unknown),
            other => Err(EngineError::Integrity(format!(
                "unknown effect status {other}"
            ))),
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::Unknown
        )
    }
}

#[derive(Debug, Clone)]
pub struct EffectAttempt {
    pub id: String,
    pub run_id: String,
    pub thread_id: String,
    pub kind: EffectKind,
    pub idempotency_key: String,
    pub target_key: Option<String>,
    pub payload_hash: String,
    pub status: EffectStatus,
    pub attempt_no: i64,
    pub fence_epoch: i64,
    pub result_hash: Option<String>,
    pub error_code: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub dispatched_at: Option<i64>,
    pub finished_at: Option<i64>,
}

#[derive(FromRow)]
pub struct EffectRow {
    id: String,
    run_id: String,
    thread_id: String,
    kind: String,
    idempotency_key: String,
    target_key: Option<String>,
    payload_hash: String,
    status: String,
    attempt_no: i64,
    fence_epoch: i64,
    result_hash: Option<String>,
    error_code: Option<String>,
    created_at: i64,
    updated_at: i64,
    dispatched_at: Option<i64>,
    finished_at: Option<i64>,
}

impl EffectRow {
    pub fn into_effect(self) -> Result<EffectAttempt, EngineError> {
        Ok(EffectAttempt {
            id: self.id,
            run_id: self.run_id,
            thread_id: self.thread_id,
            kind: EffectKind::parse(&self.kind)?,
            idempotency_key: self.idempotency_key,
            target_key: self.target_key,
            payload_hash: self.payload_hash,
            status: EffectStatus::parse(&self.status)?,
            attempt_no: self.attempt_no,
            fence_epoch: self.fence_epoch,
            result_hash: self.result_hash,
            error_code: self.error_code,
            created_at: self.created_at,
            updated_at: self.updated_at,
            dispatched_at: self.dispatched_at,
            finished_at: self.finished_at,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectOutcome {
    Succeeded,
    Failed,
    Cancelled,
    Unknown,
}

impl EffectOutcome {
    pub fn status(self) -> EffectStatus {
        match self {
            Self::Succeeded => EffectStatus::Succeeded,
            Self::Failed => EffectStatus::Failed,
            Self::Cancelled => EffectStatus::Cancelled,
            Self::Unknown => EffectStatus::Unknown,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ThreadRecovery {
    pub log: crate::thread::RecoveryReport,
    pub rolled_forward: usize,
    pub rolled_back: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetState {
    Reserved,
    Settled,
    Released,
}

impl BudgetState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Settled => "settled",
            Self::Released => "released",
        }
    }

    pub fn parse(value: &str) -> Result<Self, EngineError> {
        match value {
            "reserved" => Ok(Self::Reserved),
            "settled" => Ok(Self::Settled),
            "released" => Ok(Self::Released),
            other => Err(EngineError::Integrity(format!(
                "unknown budget state {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BudgetReservation {
    pub id: String,
    pub run_id: String,
    pub attempt_id: Option<String>,
    pub category: String,
    pub pricing_version: String,
    pub reserved_micros: i64,
    pub settled_micros: Option<i64>,
    pub state: BudgetState,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(FromRow)]
pub struct BudgetRow {
    pub id: String,
    pub run_id: String,
    pub attempt_id: Option<String>,
    pub category: String,
    pub pricing_version: String,
    pub reserved_micros: i64,
    pub settled_micros: Option<i64>,
    pub state: String,
    pub created_at: i64,
    pub updated_at: i64,
}

impl BudgetRow {
    pub fn into_reservation(self) -> Result<BudgetReservation, EngineError> {
        Ok(BudgetReservation {
            id: self.id,
            run_id: self.run_id,
            attempt_id: self.attempt_id,
            category: self.category,
            pricing_version: self.pricing_version,
            reserved_micros: self.reserved_micros,
            settled_micros: self.settled_micros,
            state: BudgetState::parse(&self.state)?,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalStatus {
    Pending,
    Approved,
    Denied,
    Expired,
    Cancelled,
}

impl ApprovalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approved => "approved",
            Self::Denied => "denied",
            Self::Expired => "expired",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(value: &str) -> Result<Self, EngineError> {
        match value {
            "pending" => Ok(Self::Pending),
            "approved" => Ok(Self::Approved),
            "denied" => Ok(Self::Denied),
            "expired" => Ok(Self::Expired),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(EngineError::Integrity(format!(
                "unknown approval status {other}"
            ))),
        }
    }
}

/// A decision on one approval request. Approval is bound to the exact tool
/// call, target Worker, working directory, payload hash and policy version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Approval {
    pub id: String,
    pub run_id: String,
    pub tool_call_id: String,
    pub tool_name: String,
    pub worker_id: Option<String>,
    pub working_dir: Option<String>,
    pub payload_hash: String,
    pub policy_version: String,
    pub status: ApprovalStatus,
    pub requested_at: i64,
    pub expires_at: Option<i64>,
    pub decided_at: Option<i64>,
    pub decided_by: Option<String>,
}

#[derive(FromRow)]
pub struct ApprovalRow {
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

impl ApprovalRow {
    pub fn into_approval(self) -> Result<Approval, EngineError> {
        Ok(Approval {
            id: self.id,
            run_id: self.run_id,
            tool_call_id: self.tool_call_id,
            tool_name: self.tool_name,
            worker_id: self.worker_id,
            working_dir: self.working_dir,
            payload_hash: self.payload_hash,
            policy_version: self.policy_version,
            status: ApprovalStatus::parse(&self.status)?,
            requested_at: self.requested_at,
            expires_at: self.expires_at,
            decided_at: self.decided_at,
            decided_by: self.decided_by,
        })
    }
}

// ---------------------------------------------------------------------------
// Bounded pagination
// ---------------------------------------------------------------------------

/// Hard upper bound for `limit` on paged engine list reads.
pub const MAX_LIST_PAGE_LIMIT: usize = 200;
/// Hard upper bound for `limit` on paged transcript message reads.
pub const MAX_MESSAGE_PAGE_LIMIT: usize = 200;
/// Default `limit` applied by the V2 HTTP API when the query omits it.
pub const DEFAULT_PAGE_LIMIT: usize = 100;
/// Hard upper bound for one transcript-search result set.
pub const MAX_SEARCH_LIMIT: usize = 100;
/// Default result count for transcript search when the caller omits `limit`.
pub const DEFAULT_SEARCH_LIMIT: usize = 20;

/// One bounded page of committed transcript messages in ascending `seq` order.
#[derive(Debug, Clone, PartialEq)]
pub struct MessagePage {
    pub messages: Vec<crate::thread::MessageEntry>,
    /// Cursor to pass as `after_seq` for the following page: the `seq` of the
    /// last returned message when `has_more` is true, otherwise `None`.
    pub next_after_seq: Option<u64>,
    /// True when at least one further committed message exists after this page.
    pub has_more: bool,
}

/// One bounded page of an engine list ordered by a stable `(timestamp, id)` key.
#[derive(Debug, Clone)]
pub struct ListPage<T> {
    pub items: Vec<T>,
    pub has_more: bool,
}

/// Keyset position of the last item of a page: `(timestamp, id)`, where the
/// timestamp is `created_at` for agents/threads/runs and `requested_at` for approvals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListCursor {
    pub at: i64,
    pub id: String,
}

/// One committed transcript message matching every queried literal term.
/// Only visible text blocks are searched; the snippet is a bounded Unicode
/// excerpt of that message's searchable text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadSearchHit {
    pub thread_id: String,
    pub owner_agent_id: String,
    pub entry_id: String,
    pub seq: u64,
    pub timestamp: i64,
    pub role: MessageRole,
    pub run_id: Option<String>,
    pub snippet: String,
}

/// Keyset position of the last search hit: the owning thread's stable
/// `(created_at, id)` position plus the committed message `seq` within it.
/// Only messages strictly after this position in search order are returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadSearchCursor {
    pub thread_created_at: i64,
    pub thread_id: String,
    pub seq: u64,
}

/// One bounded, streaming search result. Hits are ordered by the owning
/// thread's stable (created_at, id) order and then by message seq.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadSearchPage {
    pub messages: Vec<ThreadSearchHit>,
    pub has_more: bool,
    /// Position of the last returned hit when more matches exist; pass it back
    /// to continue strictly after that hit. `None` means this page is final.
    pub next_cursor: Option<ThreadSearchCursor>,
}
