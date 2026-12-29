//! JSON request/response DTOs. Engine domain types are mapped into stable,
//! explicit wire shapes so internal schema changes do not silently leak.

use personal_agent_engine::{
    Agent, Approval, BudgetReservation, MessageEntry, Run, ThreadInfo, ThreadSearchHit,
    ToolExecutionResult,
};
use personal_agent_pi_ai::ContentBlock;
use personal_agent_worker_v2::routing::AttemptState;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::worker_tools::WorkerToolEffectProbe;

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

/// Request body for `POST /v2/budgets/reservations/{id}/settle`.
/// `actual_micros` is the final charge, in millionths of a currency unit;
/// it is the non-negative actual usage already accepted by the Engine ledger.
#[derive(Debug, Deserialize)]
pub struct SettleBudgetRequest {
    pub actual_micros: i64,
}

/// Request body for POST /v2/budgets/reservations. The caller must also send
/// a non-empty Idempotency-Key header of at most 256 bytes. budget_limit_micros
/// is checked only when the reservation is first admitted; it is not stored.
#[derive(Debug, Deserialize)]
pub struct ReserveBudgetRequest {
    pub run_id: String,
    #[serde(default)]
    pub attempt_id: Option<String>,
    pub pricing_version: String,
    pub reserved_micros: i64,
    pub budget_limit_micros: i64,
}

/// Query for GET /v2/budgets/reservations. Filters are optional and combined
/// with AND. limit is decimal 1..=200 (default 100); cursor is the opaque
/// next_cursor from the preceding page.
#[derive(Debug, Deserialize)]
pub struct ListBudgetReservationsQuery {
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub limit: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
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

/// Query for `GET /v2/agents`: decimal page size `1..=200` (default 100) and
/// an opaque keyset cursor copied from the previous `next_cursor`.
#[derive(Debug, Deserialize)]
pub struct ListAgentsQuery {
    #[serde(default)]
    pub limit: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Query for `GET /v2/search/messages`. `owner_agent_id` scopes the search to
/// that agent's threads; `q` is trimmed and split on whitespace into literal
/// case-insensitive terms combined with AND. `limit` is decimal `1..=100`,
/// default 20; `cursor` is the opaque `next_cursor` from the preceding page and
/// only hits strictly after that position are returned.
#[derive(Debug, Deserialize)]
pub struct SearchMessagesQuery {
    #[serde(default)]
    pub owner_agent_id: Option<String>,
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub limit: Option<String>,
    /// Opaque keyset cursor copied from a previous `next_cursor`.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Query for `GET /v2/approvals`.
#[derive(Debug, Deserialize)]
pub struct ListGlobalApprovalsQuery {
    /// Optional approval status filter in the closed set `pending`, `approved`,
    /// `denied`, `expired` or `cancelled`; any other value is `invalid_query`.
    #[serde(default)]
    pub status: Option<String>,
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

/// Query for `GET /v2/runs`.
#[derive(Debug, Deserialize)]
pub struct ListGlobalRunsQuery {
    /// Optional exact thread id filter; must not be empty when present.
    #[serde(default)]
    pub thread_id: Option<String>,
    /// Optional run status filter in the closed set `pending`, `running`,
    /// `waiting`, `cancelling`, `completed`, `failed`, `cancelled` or
    /// `unknown`; any other value is `invalid_query`.
    #[serde(default)]
    pub status: Option<String>,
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

/// Operator read-model of the Engine budget ledger, in millionths of a unit.
/// `reserved_micros` are still-unsettled holds; `settled_micros` are final
/// charges. Successful settlements are not double-counted in either field.
#[derive(Debug, Serialize)]
pub struct BudgetOutstandingDto {
    pub reserved_micros: i64,
    pub settled_micros: i64,
}

impl From<(i64, i64)> for BudgetOutstandingDto {
    fn from((reserved_micros, settled_micros): (i64, i64)) -> Self {
        Self {
            reserved_micros,
            settled_micros,
        }
    }
}

/// One durable Engine budget reservation after a settlement/release transition.
/// The identifiers and amounts are explicit; `state` is `reserved`, `settled`
/// or `released`, and `settled_micros` is present only once settled.
#[derive(Debug, Serialize)]
pub struct BudgetReservationDto {
    pub id: String,
    pub run_id: String,
    pub attempt_id: Option<String>,
    pub category: String,
    pub pricing_version: String,
    pub reserved_micros: i64,
    pub settled_micros: Option<i64>,
    pub state: &'static str,
    pub created_at: i64,
    pub updated_at: i64,
}

impl From<BudgetReservation> for BudgetReservationDto {
    fn from(value: BudgetReservation) -> Self {
        Self {
            id: value.id,
            run_id: value.run_id,
            attempt_id: value.attempt_id,
            category: value.category,
            pricing_version: value.pricing_version,
            reserved_micros: value.reserved_micros,
            settled_micros: value.settled_micros,
            state: value.state.as_str(),
            created_at: value.created_at,
            updated_at: value.updated_at,
        }
    }
}

/// One bounded keyset page of durable budget reservations, ordered by
/// (created_at, id) ascending. run_id and state echo normalized filters.
#[derive(Debug, Serialize)]
pub struct BudgetReservationListDto {
    pub run_id: Option<String>,
    pub state: Option<&'static str>,
    pub reservations: Vec<BudgetReservationDto>,
    pub has_more: bool,
    pub next_cursor: Option<String>,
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
pub struct AgentListDto {
    pub agents: Vec<AgentDto>,
    /// True when at least one further agent exists after this page.
    pub has_more: bool,
    /// Opaque cursor for the next page; `null` when `has_more` is false.
    pub next_cursor: Option<String>,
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

/// One committed transcript hit with a bounded text snippet. Only visible
/// Text blocks (including nested tool-result text) participate in matching.
#[derive(Debug, Serialize)]
pub struct MessageSearchHitDto {
    pub thread_id: String,
    pub owner_agent_id: String,
    pub entry_id: String,
    pub seq: u64,
    pub timestamp: i64,
    pub role: &'static str,
    pub run_id: Option<String>,
    pub snippet: String,
}

impl From<ThreadSearchHit> for MessageSearchHitDto {
    fn from(value: ThreadSearchHit) -> Self {
        Self {
            thread_id: value.thread_id,
            owner_agent_id: value.owner_agent_id,
            entry_id: value.entry_id,
            seq: value.seq,
            timestamp: value.timestamp,
            role: value.role.as_str(),
            run_id: value.run_id,
            snippet: value.snippet,
        }
    }
}

/// Bounded, owner-scoped transcript search result. `messages` follows the
/// owning threads' stable `(created_at, id)` order and message `seq`;
/// `has_more` reports additional matches beyond this page and `next_cursor`
/// is the opaque position of the last returned hit when more exist.
#[derive(Debug, Serialize)]
pub struct MessageSearchDto {
    pub owner_agent_id: String,
    pub query: String,
    pub messages: Vec<MessageSearchHitDto>,
    pub has_more: bool,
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
pub struct GlobalRunListDto {
    pub thread_id: Option<String>,
    pub status: Option<String>,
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

/// Global approval discovery result. `status` echoes the applied closed-set
/// filter (`null` when unfiltered); items are ordered by `(requested_at, id)`.
#[derive(Debug, Serialize)]
pub struct GlobalApprovalListDto {
    pub status: Option<String>,
    pub approvals: Vec<ApprovalDto>,
    pub has_more: bool,
    pub next_cursor: Option<String>,
}
/// Query for `GET /v2/worker-tool-effects`. The key is passed through exactly
/// as received; only an absent or whitespace-only value is rejected.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerToolEffectQuery {
    #[serde(default)]
    pub effect_key: Option<String>,
}

/// Read-only operator view of the explicitly attached Worker tool backend.
/// `effect_key` is echoed, while the probe fields are flattened at top level:
/// `{effect_key, status: not_enqueued|non_terminal|settled, job_id, ...}`.
#[derive(Debug, Serialize)]
pub struct WorkerToolEffectResponse {
    pub effect_key: String,
    #[serde(flatten)]
    pub effect: WorkerToolEffectDto,
}

/// Stable wire classification of a Worker effect probe. This is an observation
/// only: it creates no job, changes no Engine state and authorizes no replay.
#[derive(Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WorkerToolEffectDto {
    NotEnqueued {
        job_id: String,
    },
    NonTerminal {
        job_id: String,
        state: String,
    },
    Settled {
        job_id: String,
        outcome: WorkerToolOutcomeDto,
    },
}

/// Operator view of a settled tool outcome. `content` uses the Engine content
/// block JSON shape; `details` is optional diagnostic data and never a secret
/// store. No value is truncated or normalized by this view.
#[derive(Debug, Serialize, PartialEq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WorkerToolOutcomeDto {
    Success {
        content: Vec<ContentBlock>,
        details: Option<Value>,
    },
    Failed {
        message: String,
        details: Option<Value>,
    },
    Unknown {
        message: String,
        details: Option<Value>,
    },
    Cancelled {
        message: String,
        details: Option<Value>,
    },
}

impl From<ToolExecutionResult> for WorkerToolOutcomeDto {
    fn from(result: ToolExecutionResult) -> Self {
        match result {
            ToolExecutionResult::Success { content, details } => Self::Success { content, details },
            ToolExecutionResult::Failed { message, details } => Self::Failed { message, details },
            ToolExecutionResult::Unknown { message, details } => Self::Unknown { message, details },
            ToolExecutionResult::Cancelled { message, details } => {
                Self::Cancelled { message, details }
            }
        }
    }
}

fn worker_attempt_state_name(state: AttemptState) -> &'static str {
    match state {
        AttemptState::Queued => "queued",
        AttemptState::Dispatched => "dispatched",
        AttemptState::Accepted => "accepted",
        AttemptState::StartCommitted => "start_committed",
        AttemptState::Running => "running",
        AttemptState::Terminal => "terminal",
    }
}

impl From<WorkerToolEffectProbe> for WorkerToolEffectDto {
    fn from(probe: WorkerToolEffectProbe) -> Self {
        match probe {
            WorkerToolEffectProbe::NotEnqueued { job_id } => Self::NotEnqueued { job_id },
            WorkerToolEffectProbe::NonTerminal { job_id, state } => Self::NonTerminal {
                job_id,
                state: worker_attempt_state_name(state).to_owned(),
            },
            WorkerToolEffectProbe::Settled { job_id, outcome } => Self::Settled {
                job_id,
                outcome: outcome.into(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_outstanding_dto_names_both_ledger_sums_and_keeps_zeroes() {
        let idle = serde_json::to_value(BudgetOutstandingDto::from((0, 0))).unwrap();
        assert_eq!(
            idle,
            serde_json::json!({"reserved_micros": 0, "settled_micros": 0})
        );
        let mixed = serde_json::to_value(BudgetOutstandingDto::from((60, 35))).unwrap();
        assert_eq!(
            mixed,
            serde_json::json!({"reserved_micros": 60, "settled_micros": 35})
        );
    }

    #[test]
    fn budget_reservation_dto_pins_state_nullability_and_all_ledger_fields() {
        let reserved = BudgetReservation {
            id: "hold-reserved".into(),
            run_id: "run-1".into(),
            attempt_id: None,
            category: "model".into(),
            pricing_version: "catalog-v1".into(),
            reserved_micros: 60,
            settled_micros: None,
            state: personal_agent_engine::BudgetState::Reserved,
            created_at: 10,
            updated_at: 11,
        };
        assert_eq!(
            serde_json::to_value(BudgetReservationDto::from(reserved)).unwrap(),
            serde_json::json!({
                "id": "hold-reserved",
                "run_id": "run-1",
                "attempt_id": null,
                "category": "model",
                "pricing_version": "catalog-v1",
                "reserved_micros": 60,
                "settled_micros": null,
                "state": "reserved",
                "created_at": 10,
                "updated_at": 11,
            })
        );

        for (state, expected, settled_micros) in [
            (
                personal_agent_engine::BudgetState::Settled,
                "settled",
                Some(35),
            ),
            (
                personal_agent_engine::BudgetState::Released,
                "released",
                None,
            ),
        ] {
            let view = BudgetReservationDto::from(BudgetReservation {
                id: "hold-final".into(),
                run_id: "run-2".into(),
                attempt_id: Some("attempt-1".into()),
                category: "model".into(),
                pricing_version: "catalog-v2".into(),
                reserved_micros: 60,
                settled_micros,
                state,
                created_at: 20,
                updated_at: 21,
            });
            let json = serde_json::to_value(view).unwrap();
            assert_eq!(json["state"], expected);
            assert_eq!(json["attempt_id"], "attempt-1");
            assert_eq!(json["settled_micros"], serde_json::json!(settled_micros));
            assert_eq!(json.as_object().unwrap().len(), 10);
        }
    }

    #[test]
    fn worker_effect_dto_keeps_all_probe_states_and_outcomes_explicit() {
        let not_enqueued = WorkerToolEffectDto::from(WorkerToolEffectProbe::NotEnqueued {
            job_id: "engine-worker-a".into(),
        });
        assert_eq!(
            serde_json::to_value(not_enqueued).unwrap(),
            serde_json::json!({"status": "not_enqueued", "job_id": "engine-worker-a"})
        );

        for (state, expected) in [
            (AttemptState::Queued, "queued"),
            (AttemptState::Dispatched, "dispatched"),
            (AttemptState::Accepted, "accepted"),
            (AttemptState::StartCommitted, "start_committed"),
            (AttemptState::Running, "running"),
        ] {
            let view = WorkerToolEffectDto::from(WorkerToolEffectProbe::NonTerminal {
                job_id: "engine-worker-b".into(),
                state,
            });
            assert_eq!(
                serde_json::to_value(view).unwrap(),
                serde_json::json!({"status": "non_terminal", "job_id": "engine-worker-b", "state": expected})
            );
        }

        let text = vec![ContentBlock::Text {
            text: "exact inline result".into(),
        }];
        let cases = [
            (
                ToolExecutionResult::Success {
                    content: text.clone(),
                    details: Some(serde_json::json!({"job_id": "real-job"})),
                },
                serde_json::json!({"status": "success", "content": [{"type": "text", "text": "exact inline result"}], "details": {"job_id": "real-job"}}),
            ),
            (
                ToolExecutionResult::Failed {
                    message: "failed".into(),
                    details: None,
                },
                serde_json::json!({"status": "failed", "message": "failed", "details": null}),
            ),
            (
                ToolExecutionResult::Unknown {
                    message: "outcome unknown".into(),
                    details: Some(serde_json::json!({"retried": false})),
                },
                serde_json::json!({"status": "unknown", "message": "outcome unknown", "details": {"retried": false}}),
            ),
            (
                ToolExecutionResult::Cancelled {
                    message: "cancelled".into(),
                    details: None,
                },
                serde_json::json!({"status": "cancelled", "message": "cancelled", "details": null}),
            ),
        ];
        for (outcome, expected) in cases {
            let view = WorkerToolEffectDto::from(WorkerToolEffectProbe::Settled {
                job_id: "engine-worker-c".into(),
                outcome,
            });
            assert_eq!(
                serde_json::to_value(view).unwrap(),
                serde_json::json!({"status": "settled", "job_id": "engine-worker-c", "outcome": expected})
            );
        }
    }

    #[test]
    fn reserve_budget_request_requires_admission_inputs_and_optional_attempt() {
        let request: ReserveBudgetRequest = serde_json::from_value(serde_json::json!({
            "run_id": "run-a",
            "attempt_id": "attempt-a",
            "pricing_version": "catalog-v1",
            "reserved_micros": 60,
            "budget_limit_micros": 100
        }))
        .unwrap();
        assert_eq!(request.run_id, "run-a");
        assert_eq!(request.attempt_id.as_deref(), Some("attempt-a"));
        assert_eq!(request.pricing_version, "catalog-v1");
        assert_eq!(request.reserved_micros, 60);
        assert_eq!(request.budget_limit_micros, 100);

        for optional in [
            serde_json::json!({}),
            serde_json::json!({"attempt_id": null}),
        ] {
            let mut body = serde_json::json!({
                "run_id": "run-b",
                "pricing_version": "catalog-v1",
                "reserved_micros": 0,
                "budget_limit_micros": 0
            });
            for (key, value) in optional.as_object().unwrap() {
                body[key] = value.clone();
            }
            let request: ReserveBudgetRequest = serde_json::from_value(body).unwrap();
            assert_eq!(request.attempt_id, None);
            assert_eq!(request.reserved_micros, 0);
            assert_eq!(request.budget_limit_micros, 0);
        }

        for invalid in [
            serde_json::json!({"run_id": "r", "pricing_version": "p", "reserved_micros": 1}),
            serde_json::json!({"pricing_version": "p", "reserved_micros": 1, "budget_limit_micros": 2}),
            serde_json::json!({"run_id": "r", "pricing_version": "p", "reserved_micros": 1.5, "budget_limit_micros": 2}),
            serde_json::json!({"run_id": "r", "pricing_version": "p", "reserved_micros": "1", "budget_limit_micros": 2}),
        ] {
            assert!(serde_json::from_value::<ReserveBudgetRequest>(invalid).is_err());
        }
    }
}
