//! Brain-side, database-free job routing and two-phase start state machine.
//!
//! Every enqueued job names an explicit target Worker. The state machine keeps a
//! FIFO queue per Worker and allows at most one in-flight attempt per Worker
//! (`Queued` jobs do not occupy the Worker). Terminal attempts release the
//! Worker slot, after which the next queued job can be dispatched.
//!
//! Per-attempt states:
//!
//! ```text
//! Queued -> Dispatched -> Accepted -> StartCommitted -> Running -> Terminal
//! ```
//!
//! The two-phase start is intentional:
//!
//! 1. `commit_start` moves `Accepted -> StartCommitted` and assigns a monotonic
//!    `start_token`. It changes only this in-memory state. **The caller must
//!    durably persist that intent before sending anything.**
//! 2. `take_job_start` consumes the returned `CommittedStart` and yields the
//!    `JobStart` frame exactly once, marking `start_sent`. Only now may the
//!    caller write the frame to the Worker connection.
//!
//! If the Worker disconnects before `JobStart` was handed out, the attempt is
//! requeued as a fresh attempt (new `attempt_id`/`attempt_no`) at the front of
//! the same Worker's FIFO. If it disconnects after `JobStart` was handed out
//! (whether or not `JobStarted` arrived), the job becomes terminal `Unknown` and
//! is never dispatched again automatically. A restarted Brain advances its
//! `fence_epoch`; frames from an older epoch or old attempt are rejected.
//!
//! Crash recovery is the caller's responsibility: after a Brain restart, an
//! attempt that was recovered in `StartCommitted` must conservatively be
//! treated as "start may have been sent" (unknown, never requeued) because a
//! crash loses the volatile `start_sent` bit. `take_job_start` plus a durable
//! "sent" marker is the precise boundary only while the process stays alive.
//!
//! This module has no clock, no I/O, no database and no timers; callers pass
//! `now_unix_ms` and enforce deadlines.

use std::collections::{HashMap, VecDeque};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::pb;

/// Default cap for an inline `JobResult.inline_json` payload (bytes).
pub const DEFAULT_MAX_INLINE_RESULT_BYTES: usize = 64 * 1024;

/// Validated input for enqueuing one job. `target_worker_id` is mandatory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSpec {
    pub job_id: String,
    pub target_worker_id: String,
    pub tool_name: String,
    pub arguments_json: String,
    pub timeout_ms: u64,
}

impl JobSpec {
    pub fn new(
        job_id: impl Into<String>,
        target_worker_id: impl Into<String>,
        tool_name: impl Into<String>,
        arguments_json: impl Into<String>,
        timeout_ms: u64,
    ) -> Self {
        Self {
            job_id: job_id.into(),
            target_worker_id: target_worker_id.into(),
            tool_name: tool_name.into(),
            arguments_json: arguments_json.into(),
            timeout_ms,
        }
    }
}

/// Per-attempt lifecycle state stored by `BrainState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AttemptState {
    Queued,
    Dispatched,
    Accepted,
    StartCommitted,
    Running,
    Terminal,
}

impl AttemptState {
    pub fn is_terminal(self) -> bool {
        matches!(self, AttemptState::Terminal)
    }

    /// Whether this attempt occupies its Worker's single in-flight slot.
    pub fn is_in_flight(self) -> bool {
        matches!(
            self,
            AttemptState::Dispatched
                | AttemptState::Accepted
                | AttemptState::StartCommitted
                | AttemptState::Running
        )
    }
}

/// Why an attempt ended without a trustworthy result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnknownReason {
    /// The connection was lost after JobStart was handed out; the process may
    /// have started, so the job must not be retried automatically.
    DisconnectedAfterStart,
    /// The Brain advanced its fence epoch (e.g. restart); old attempts are dead.
    BrainEpochSuperseded,
}

/// Terminal outcome of an attempt. Only a confirmed JobCancelled may produce
/// `Cancelled`; natural completion is never overwritten by a late cancellation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminalOutcome {
    Completed {
        terminal_id: String,
    },
    Failed {
        code: String,
        message: String,
        retryable: bool,
    },
    Cancelled,
    Unknown {
        reason: UnknownReason,
    },
}

/// Snapshot of one attempt / job. Returned by value from `BrainState`; mutating
/// a clone never changes the state machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptRecord {
    pub job_id: String,
    pub attempt_id: String,
    /// Starts at 1 and increases on every requeue.
    pub attempt_no: u32,
    pub fence_epoch: u64,
    pub target_worker_id: String,
    pub tool_name: String,
    pub arguments_json: String,
    pub timeout_ms: u64,
    pub state: AttemptState,
    /// Monotonic start token assigned by `commit_start`; `None` before commit.
    pub start_token: Option<u64>,
    /// True only after `take_job_start` handed out the JobStart frame.
    pub start_sent: bool,
    /// True after `request_cancel` was accepted for the running attempt.
    pub cancel_requested: bool,
    /// `timeout_ms` was added to the `now_unix_ms` passed to dispatch.
    pub deadline_unix_ms: Option<u64>,
    /// Present exactly when `state == Terminal`.
    pub terminal: Option<TerminalOutcome>,
    /// Retained payload of the first accepted natural completion.
    ///
    /// `Some` only for a `Completed` attempt whose `JobResult` was accepted by
    /// this build. `Failed`, `Cancelled`, `Unknown`, still-running and
    /// legacy-snapshot attempts carry `None`. The record can never be changed
    /// by a duplicate or late frame: terminal attempts reject all further
    /// results before this field is touched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<JobResultRecord>,
}

/// Retained payload of an accepted `JobResult`. Mirrors the wire `oneof`
/// exactly: either bounded inline UTF-8 JSON or a verified artifact reference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JobResultPayload {
    /// Bounded inline JSON text. Non-empty and at most
    /// `max_inline_result_bytes` at the time the result was accepted.
    InlineJson { inline_json: String },
    /// Reference to an artifact stored by the Brain for the same Worker.
    Artifact {
        artifact_id: String,
        size_bytes: u64,
        sha256_hex: String,
    },
}

/// Durable, read-only record of the result that completed a job.
///
/// Every locating field is copied from the accepted frame and cross-checked
/// against the owning `AttemptRecord` when a snapshot is restored. The body
/// is never written to logs by this crate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobResultRecord {
    pub job_id: String,
    pub attempt_id: String,
    pub attempt_no: u32,
    pub fence_epoch: u64,
    pub target_worker_id: String,
    pub start_token: u64,
    pub terminal_id: String,
    pub payload: JobResultPayload,
}

impl AttemptRecord {
    pub fn is_terminal(&self) -> bool {
        self.state.is_terminal()
    }

    pub fn is_in_flight(&self) -> bool {
        self.state.is_in_flight()
    }
}

/// The value returned by `commit_start`. Pass it back to `take_job_start` to
/// obtain the one permitted `JobStart` frame. Fields are public for logging and
/// persistence; `take_job_start` verifies all of them against current state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedStart {
    pub job_id: String,
    pub attempt_id: String,
    pub attempt_no: u32,
    pub fence_epoch: u64,
    pub target_worker_id: String,
    pub start_token: u64,
}

/// Read-only Worker queue snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerSnapshot {
    pub worker_id: String,
    pub in_flight_job: Option<String>,
    pub queued_jobs: Vec<String>,
}

/// What happened to the active attempt of a disconnected Worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DisconnectAction {
    /// Nothing was in flight for this Worker.
    NoActiveAttempt,
    /// JobStart had not been handed out: the job went back to the front of this
    /// Worker's FIFO as a new attempt. Other Workers' queues are untouched.
    Requeued {
        previous_attempt_id: String,
        new_attempt_id: String,
        new_attempt_no: u32,
    },
    /// JobStart may have reached the Worker: the job is terminal Unknown and
    /// is not dispatched again automatically.
    Unknown { reason: UnknownReason },
}

/// Report returned by `BrainState::on_worker_disconnect`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisconnectReport {
    pub worker_id: String,
    pub job_id: Option<String>,
    pub attempt_id: Option<String>,
    pub action: DisconnectAction,
}

/// All rejection reasons of the routing state machine.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RoutingError {
    #[error("job_id must be non-empty")]
    InvalidJobId,
    #[error("target_worker_id must be explicitly provided and non-empty")]
    MissingTargetWorker,
    #[error("tool_name must be non-empty")]
    InvalidToolName,
    #[error("timeout_ms must be greater than zero")]
    InvalidTimeout,
    #[error("job {0:?} already exists")]
    DuplicateJob(String),
    #[error("unknown job {0:?}")]
    UnknownJob(String),
    #[error(
        "worker {worker_id:?} is not the target of job {job_id:?} (target is {target_worker_id:?})"
    )]
    WrongWorker {
        worker_id: String,
        job_id: String,
        target_worker_id: String,
    },
    #[error("stale fence epoch {got} for job {job_id:?} (current epoch {current})")]
    StaleEpoch {
        job_id: String,
        got: u64,
        current: u64,
    },
    #[error("fence epoch mismatch for job {job_id:?}: expected {expected}, got {got}")]
    EpochMismatch {
        job_id: String,
        expected: u64,
        got: u64,
    },
    #[error("attempt id mismatch for job {job_id:?}: expected {expected:?}, got {got:?}")]
    AttemptMismatch {
        job_id: String,
        expected: String,
        got: String,
    },
    #[error("attempt_no mismatch for job {job_id:?}: expected {expected}, got {got}")]
    AttemptNoMismatch {
        job_id: String,
        expected: u32,
        got: u32,
    },
    #[error("start token mismatch for job {job_id:?}: expected {expected:?}, got {got}")]
    StartTokenMismatch {
        job_id: String,
        expected: Option<u64>,
        got: u64,
    },
    #[error("job {job_id:?} is {state:?}; frame {frame} is not allowed in that state")]
    InvalidTransition {
        job_id: String,
        state: AttemptState,
        frame: &'static str,
    },
    #[error("job {job_id:?} is already terminal: {outcome:?}")]
    AlreadyTerminal {
        job_id: String,
        outcome: TerminalOutcome,
    },
    #[error("cancel was already requested for job {0:?}")]
    CancelAlreadyRequested(String),
    #[error("job {0:?} has no pending cancel request")]
    UnexpectedCancellation(String),
    #[error("job {0:?} may only be marked cancelled after exit was confirmed")]
    CancellationNotConfirmed(String),
    #[error("terminal_id must be non-empty")]
    InvalidTerminalId,
    #[error("inline result must not be empty")]
    EmptyInlineResult,
    #[error("inline result of {size} bytes exceeds the limit {limit}")]
    InlineResultTooLarge { size: usize, limit: usize },
    #[error("invalid artifact reference: {0}")]
    InvalidArtifactRef(&'static str),
    #[error("JobResult must carry inline_json or an artifact reference")]
    MissingResultPayload,
    #[error("failure code must be non-empty")]
    InvalidFailureCode,
    #[error("fence epoch overflow")]
    EpochOverflow,
    #[error("start token overflow")]
    StartTokenOverflow,
    #[error("attempt counter overflow for job")]
    AttemptCounterExhausted,
}

/// Format version of [`BrainStateSnapshot`] written by this build. Version 2
/// adds the optional retained `JobResultRecord` on `AttemptRecord`. A snapshot
/// with any other version is rejected instead of being partially interpreted.
pub(crate) const BRAIN_STATE_SNAPSHOT_VERSION: u32 = 2;
/// Previous snapshot format without retained job results. Still accepted on
/// restore (its attempts simply have `result == None`); never written.
pub(crate) const LEGACY_BRAIN_STATE_SNAPSHOT_VERSION: u32 = 1;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct WorkerSlot {
    pub(crate) in_flight: Option<String>,
    pub(crate) queue: VecDeque<String>,
}

/// Serializable form of the complete `BrainState` routing data. Persisted in
/// SQLite by the optional durable Brain runtime; never contains credentials.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BrainStateSnapshot {
    pub(crate) format_version: u32,
    pub(crate) fence_epoch: u64,
    pub(crate) max_inline_result_bytes: usize,
    pub(crate) next_start_token: u64,
    pub(crate) workers: HashMap<String, WorkerSlot>,
    pub(crate) attempts: HashMap<String, AttemptRecord>,
}

/// Brain-side routing and attempt state for all Workers. No database, no clock.
#[derive(Debug)]
pub struct BrainState {
    fence_epoch: u64,
    max_inline_result_bytes: usize,
    next_start_token: u64,
    workers: HashMap<String, WorkerSlot>,
    attempts: HashMap<String, AttemptRecord>,
}

impl BrainState {
    /// Create an empty Brain state for the given fence epoch. A restarted Brain
    /// must use a strictly higher epoch than every previous incarnation.
    pub fn new(fence_epoch: u64) -> Self {
        Self {
            fence_epoch,
            max_inline_result_bytes: DEFAULT_MAX_INLINE_RESULT_BYTES,
            next_start_token: 0,
            workers: HashMap::new(),
            attempts: HashMap::new(),
        }
    }

    /// Same as `new` with an explicit inline result byte cap (0 forbids inline
    /// results; artifact-referenced results remain allowed).
    pub fn with_max_inline_result_bytes(fence_epoch: u64, limit: usize) -> Self {
        let mut state = Self::new(fence_epoch);
        state.max_inline_result_bytes = limit;
        state
    }

    pub fn fence_epoch(&self) -> u64 {
        self.fence_epoch
    }

    pub fn max_inline_result_bytes(&self) -> usize {
        self.max_inline_result_bytes
    }

    /// Current attempt for `job_id` (latest attempt after any requeue).
    pub fn attempt(&self, job_id: &str) -> Option<&AttemptRecord> {
        self.attempts.get(job_id)
    }

    /// Read-only snapshot of a Worker's FIFO and in-flight slot. Unknown
    /// Workers have an empty snapshot.
    pub fn worker_snapshot(&self, worker_id: &str) -> WorkerSnapshot {
        match self.workers.get(worker_id) {
            Some(slot) => WorkerSnapshot {
                worker_id: worker_id.to_owned(),
                in_flight_job: slot.in_flight.clone(),
                queued_jobs: slot.queue.iter().cloned().collect(),
            },
            None => WorkerSnapshot {
                worker_id: worker_id.to_owned(),
                in_flight_job: None,
                queued_jobs: Vec::new(),
            },
        }
    }

    /// Enqueue a job for an explicit target Worker. The job starts in `Queued`
    /// and does not occupy the Worker until it is dispatched.
    pub fn enqueue(&mut self, spec: JobSpec) -> Result<AttemptRecord, RoutingError> {
        if spec.job_id.trim().is_empty() {
            return Err(RoutingError::InvalidJobId);
        }
        if spec.target_worker_id.trim().is_empty() {
            return Err(RoutingError::MissingTargetWorker);
        }
        if spec.tool_name.trim().is_empty() {
            return Err(RoutingError::InvalidToolName);
        }
        if spec.timeout_ms == 0 {
            return Err(RoutingError::InvalidTimeout);
        }
        if self.attempts.contains_key(&spec.job_id) {
            return Err(RoutingError::DuplicateJob(spec.job_id));
        }

        let attempt_no = 1;
        let attempt_id = make_attempt_id(&spec.job_id, self.fence_epoch, attempt_no);
        let record = AttemptRecord {
            job_id: spec.job_id.clone(),
            attempt_id,
            attempt_no,
            fence_epoch: self.fence_epoch,
            target_worker_id: spec.target_worker_id.clone(),
            tool_name: spec.tool_name,
            arguments_json: spec.arguments_json,
            timeout_ms: spec.timeout_ms,
            state: AttemptState::Queued,
            start_token: None,
            start_sent: false,
            cancel_requested: false,
            deadline_unix_ms: None,
            terminal: None,
            result: None,
        };
        self.attempts.insert(spec.job_id.clone(), record.clone());
        self.workers
            .entry(spec.target_worker_id)
            .or_default()
            .queue
            .push_back(spec.job_id);
        Ok(record)
    }

    /// Dispatch the next FIFO job to `worker_id` if that Worker has no
    /// in-flight attempt. Returns `None` when the Worker is busy, has no queued
    /// work or is unknown. The returned frame is the only way a job leaves the
    /// queue, and it always names this Worker as `target_worker_id`.
    pub fn dispatch_next(
        &mut self,
        worker_id: &str,
        now_unix_ms: u64,
    ) -> Result<Option<pb::JobDispatch>, RoutingError> {
        let Some(slot) = self.workers.get(worker_id) else {
            return Ok(None);
        };
        if slot.in_flight.is_some() {
            return Ok(None);
        }
        let Some(job_id) = slot.queue.front().cloned() else {
            return Ok(None);
        };
        let Some(attempt) = self.attempts.get(&job_id) else {
            return Ok(None);
        };
        debug_assert_eq!(attempt.state, AttemptState::Queued);
        debug_assert_eq!(attempt.target_worker_id, worker_id);
        if attempt.state != AttemptState::Queued || attempt.target_worker_id != worker_id {
            return Ok(None);
        }

        let deadline_unix_ms = now_unix_ms.saturating_add(attempt.timeout_ms);
        let frame = pb::JobDispatch {
            job_id: attempt.job_id.clone(),
            attempt_id: attempt.attempt_id.clone(),
            attempt_no: attempt.attempt_no,
            fence_epoch: attempt.fence_epoch,
            target_worker_id: attempt.target_worker_id.clone(),
            tool_name: attempt.tool_name.clone(),
            arguments_json: attempt.arguments_json.clone(),
            timeout_ms: attempt.timeout_ms,
            deadline_unix_ms,
        };

        if let Some(slot) = self.workers.get_mut(worker_id) {
            slot.queue.pop_front();
            slot.in_flight = Some(job_id.clone());
        }
        if let Some(attempt) = self.attempts.get_mut(&job_id) {
            attempt.state = AttemptState::Dispatched;
            attempt.deadline_unix_ms = Some(deadline_unix_ms);
        }
        Ok(Some(frame))
    }

    fn resolve<'a>(
        &'a self,
        worker_id: &str,
        job_id: &str,
        attempt_id: &str,
        attempt_no: Option<u32>,
        fence_epoch: u64,
    ) -> Result<&'a AttemptRecord, RoutingError> {
        let attempt = self
            .attempts
            .get(job_id)
            .ok_or_else(|| RoutingError::UnknownJob(job_id.to_owned()))?;
        // Only the target Worker may speak for this job.
        if worker_id != attempt.target_worker_id {
            return Err(RoutingError::WrongWorker {
                worker_id: worker_id.to_owned(),
                job_id: job_id.to_owned(),
                target_worker_id: attempt.target_worker_id.clone(),
            });
        }
        if fence_epoch < self.fence_epoch {
            return Err(RoutingError::StaleEpoch {
                job_id: job_id.to_owned(),
                got: fence_epoch,
                current: self.fence_epoch,
            });
        }
        if fence_epoch != self.fence_epoch || fence_epoch != attempt.fence_epoch {
            return Err(RoutingError::EpochMismatch {
                job_id: job_id.to_owned(),
                expected: attempt.fence_epoch,
                got: fence_epoch,
            });
        }
        if attempt_id != attempt.attempt_id {
            return Err(RoutingError::AttemptMismatch {
                job_id: job_id.to_owned(),
                expected: attempt.attempt_id.clone(),
                got: attempt_id.to_owned(),
            });
        }
        if let Some(expected_no) = attempt_no {
            if expected_no != attempt.attempt_no {
                return Err(RoutingError::AttemptNoMismatch {
                    job_id: job_id.to_owned(),
                    expected: attempt.attempt_no,
                    got: expected_no,
                });
            }
        }
        Ok(attempt)
    }
}

impl BrainState {
    /// Handle `JobAccepted` (Worker -> Brain). Only the Dispatched attempt for
    /// its target Worker can be accepted; duplicate or mismatched frames are
    /// rejected without changing state.
    pub fn accept_dispatch(&mut self, accepted: &pb::JobAccepted) -> Result<(), RoutingError> {
        let attempt = self.resolve(
            &accepted.worker_id,
            &accepted.job_id,
            &accepted.attempt_id,
            Some(accepted.attempt_no),
            accepted.fence_epoch,
        )?;
        if let Some(outcome) = &attempt.terminal {
            return Err(RoutingError::AlreadyTerminal {
                job_id: accepted.job_id.clone(),
                outcome: outcome.clone(),
            });
        }
        if attempt.state != AttemptState::Dispatched {
            return Err(RoutingError::InvalidTransition {
                job_id: accepted.job_id.clone(),
                state: attempt.state,
                frame: "JobAccepted",
            });
        }
        if let Some(record) = self.attempts.get_mut(&accepted.job_id) {
            record.state = AttemptState::Accepted;
        }
        Ok(())
    }

    /// Phase 1 of the two-phase start: move `Accepted -> StartCommitted` and
    /// assign the next monotonic start token. **The caller must persist this
    /// intent before sending a JobStart.**
    pub fn commit_start(
        &mut self,
        worker_id: &str,
        job_id: &str,
        attempt_id: &str,
        fence_epoch: u64,
    ) -> Result<CommittedStart, RoutingError> {
        let attempt = self.resolve(worker_id, job_id, attempt_id, None, fence_epoch)?;
        if let Some(outcome) = &attempt.terminal {
            return Err(RoutingError::AlreadyTerminal {
                job_id: job_id.to_owned(),
                outcome: outcome.clone(),
            });
        }
        if attempt.state != AttemptState::Accepted {
            return Err(RoutingError::InvalidTransition {
                job_id: job_id.to_owned(),
                state: attempt.state,
                frame: "commit_start",
            });
        }
        let start_token = self
            .next_start_token
            .checked_add(1)
            .ok_or(RoutingError::StartTokenOverflow)?;
        let committed = CommittedStart {
            job_id: attempt.job_id.clone(),
            attempt_id: attempt.attempt_id.clone(),
            attempt_no: attempt.attempt_no,
            fence_epoch: attempt.fence_epoch,
            target_worker_id: attempt.target_worker_id.clone(),
            start_token,
        };
        self.next_start_token = start_token;
        if let Some(record) = self.attempts.get_mut(job_id) {
            record.state = AttemptState::StartCommitted;
            record.start_token = Some(start_token);
            record.start_sent = false;
        }
        Ok(committed)
    }

    /// Phase 2: consume a `CommittedStart` and produce the one `JobStart` frame
    /// that may be sent for it. Marks `start_sent`, after which a disconnect is
    /// Unknown rather than retried. Calling this before a successful
    /// `commit_start` (or twice) is rejected and leaves state unchanged.
    pub fn take_job_start(
        &mut self,
        committed: &CommittedStart,
    ) -> Result<pb::JobStart, RoutingError> {
        let attempt = self.resolve(
            &committed.target_worker_id,
            &committed.job_id,
            &committed.attempt_id,
            Some(committed.attempt_no),
            committed.fence_epoch,
        )?;
        if let Some(outcome) = &attempt.terminal {
            return Err(RoutingError::AlreadyTerminal {
                job_id: committed.job_id.clone(),
                outcome: outcome.clone(),
            });
        }
        if attempt.start_token != Some(committed.start_token) {
            return Err(RoutingError::StartTokenMismatch {
                job_id: committed.job_id.clone(),
                expected: attempt.start_token,
                got: committed.start_token,
            });
        }
        if attempt.state != AttemptState::StartCommitted || attempt.start_sent {
            return Err(RoutingError::InvalidTransition {
                job_id: committed.job_id.clone(),
                state: attempt.state,
                frame: "JobStart",
            });
        }
        if let Some(record) = self.attempts.get_mut(&committed.job_id) {
            record.start_sent = true;
        }
        Ok(pb::JobStart {
            job_id: committed.job_id.clone(),
            attempt_id: committed.attempt_id.clone(),
            attempt_no: committed.attempt_no,
            fence_epoch: committed.fence_epoch,
            target_worker_id: committed.target_worker_id.clone(),
            start_token: committed.start_token,
        })
    }

    /// Handle `JobStarted`: only a StartCommitted attempt whose JobStart was
    /// actually handed out can enter `Running`.
    pub fn on_job_started(&mut self, started: &pb::JobStarted) -> Result<(), RoutingError> {
        let attempt = self.resolve(
            &started.worker_id,
            &started.job_id,
            &started.attempt_id,
            Some(started.attempt_no),
            started.fence_epoch,
        )?;
        if let Some(outcome) = &attempt.terminal {
            return Err(RoutingError::AlreadyTerminal {
                job_id: started.job_id.clone(),
                outcome: outcome.clone(),
            });
        }
        if attempt.state != AttemptState::StartCommitted || !attempt.start_sent {
            return Err(RoutingError::InvalidTransition {
                job_id: started.job_id.clone(),
                state: attempt.state,
                frame: "JobStarted",
            });
        }
        if attempt.start_token != Some(started.start_token) {
            return Err(RoutingError::StartTokenMismatch {
                job_id: started.job_id.clone(),
                expected: attempt.start_token,
                got: started.start_token,
            });
        }
        if let Some(record) = self.attempts.get_mut(&started.job_id) {
            record.state = AttemptState::Running;
        }
        Ok(())
    }

    /// Handle `JobResult`: only a Running attempt can complete naturally. The
    /// inline payload is bounded; an artifact reference must be well-formed.
    /// All validations happen before any state changes.
    pub fn on_job_result(&mut self, result: &pb::JobResult) -> Result<(), RoutingError> {
        let attempt = self.resolve(
            &result.worker_id,
            &result.job_id,
            &result.attempt_id,
            Some(result.attempt_no),
            result.fence_epoch,
        )?;
        if let Some(outcome) = &attempt.terminal {
            return Err(RoutingError::AlreadyTerminal {
                job_id: result.job_id.clone(),
                outcome: outcome.clone(),
            });
        }
        if attempt.state != AttemptState::Running {
            return Err(RoutingError::InvalidTransition {
                job_id: result.job_id.clone(),
                state: attempt.state,
                frame: "JobResult",
            });
        }
        if attempt.start_token != Some(result.start_token) {
            return Err(RoutingError::StartTokenMismatch {
                job_id: result.job_id.clone(),
                expected: attempt.start_token,
                got: result.start_token,
            });
        }
        validate_result_payload(result, self.max_inline_result_bytes)?;

        let payload = match &result.payload {
            Some(pb::job_result::Payload::InlineJson(inline_json)) => {
                JobResultPayload::InlineJson {
                    inline_json: inline_json.clone(),
                }
            }
            Some(pb::job_result::Payload::Artifact(artifact)) => JobResultPayload::Artifact {
                artifact_id: artifact.artifact_id.clone(),
                size_bytes: artifact.size_bytes,
                sha256_hex: artifact.sha256_hex.clone(),
            },
            // `validate_result_payload` rejects a missing payload above.
            None => return Err(RoutingError::MissingResultPayload),
        };
        let retained = JobResultRecord {
            job_id: result.job_id.clone(),
            attempt_id: result.attempt_id.clone(),
            attempt_no: result.attempt_no,
            fence_epoch: result.fence_epoch,
            target_worker_id: attempt.target_worker_id.clone(),
            start_token: result.start_token,
            terminal_id: result.terminal_id.clone(),
            payload,
        };
        self.finish_attempt(
            &result.job_id,
            TerminalOutcome::Completed {
                terminal_id: result.terminal_id.clone(),
            },
        );
        if let Some(record) = self.attempts.get_mut(&result.job_id) {
            record.result = Some(retained);
        }
        Ok(())
    }

    /// Handle `JobFailed`. Allowed from Running, or from StartCommitted after
    /// JobStart was handed out (e.g. the process failed to spawn). A failure
    /// before the start frame was released is rejected.
    pub fn on_job_failed(&mut self, failed: &pb::JobFailed) -> Result<(), RoutingError> {
        let attempt = self.resolve(
            &failed.worker_id,
            &failed.job_id,
            &failed.attempt_id,
            Some(failed.attempt_no),
            failed.fence_epoch,
        )?;
        if let Some(outcome) = &attempt.terminal {
            return Err(RoutingError::AlreadyTerminal {
                job_id: failed.job_id.clone(),
                outcome: outcome.clone(),
            });
        }
        let allowed = attempt.state == AttemptState::Running
            || (attempt.state == AttemptState::StartCommitted && attempt.start_sent);
        if !allowed {
            return Err(RoutingError::InvalidTransition {
                job_id: failed.job_id.clone(),
                state: attempt.state,
                frame: "JobFailed",
            });
        }
        if attempt.start_token != Some(failed.start_token) {
            return Err(RoutingError::StartTokenMismatch {
                job_id: failed.job_id.clone(),
                expected: attempt.start_token,
                got: failed.start_token,
            });
        }
        if failed.code.trim().is_empty() {
            return Err(RoutingError::InvalidFailureCode);
        }
        self.finish_attempt(
            &failed.job_id,
            TerminalOutcome::Failed {
                code: failed.code.clone(),
                message: failed.message.clone(),
                retryable: failed.retryable,
            },
        );
        Ok(())
    }

    /// Ask the Worker to cancel the Running attempt. This does not terminate
    /// anything itself and does not change the attempt to terminal: the Worker
    /// must confirm exit with `JobCancelled { exit_confirmed: true }` first.
    #[allow(clippy::too_many_arguments)]
    pub fn request_cancel(
        &mut self,
        worker_id: &str,
        job_id: &str,
        attempt_id: &str,
        fence_epoch: u64,
        reason: &str,
    ) -> Result<pb::JobCancel, RoutingError> {
        let attempt = self.resolve(worker_id, job_id, attempt_id, None, fence_epoch)?;
        if let Some(outcome) = &attempt.terminal {
            return Err(RoutingError::AlreadyTerminal {
                job_id: job_id.to_owned(),
                outcome: outcome.clone(),
            });
        }
        if attempt.state != AttemptState::Running {
            return Err(RoutingError::InvalidTransition {
                job_id: job_id.to_owned(),
                state: attempt.state,
                frame: "JobCancel",
            });
        }
        if attempt.cancel_requested {
            return Err(RoutingError::CancelAlreadyRequested(job_id.to_owned()));
        }
        let frame = pb::JobCancel {
            job_id: attempt.job_id.clone(),
            attempt_id: attempt.attempt_id.clone(),
            attempt_no: attempt.attempt_no,
            fence_epoch: attempt.fence_epoch,
            target_worker_id: attempt.target_worker_id.clone(),
            reason: reason.to_owned(),
        };
        if let Some(record) = self.attempts.get_mut(job_id) {
            record.cancel_requested = true;
        }
        Ok(frame)
    }

    /// Handle `JobCancelled`. It is only accepted for a Running attempt with
    /// a pending cancel request and `exit_confirmed == true`. A natural result
    /// that won the race already made the attempt terminal; a late cancellation
    /// is then rejected as `AlreadyTerminal` and never overwrites it.
    pub fn on_job_cancelled(&mut self, cancelled: &pb::JobCancelled) -> Result<(), RoutingError> {
        let attempt = self.resolve(
            &cancelled.worker_id,
            &cancelled.job_id,
            &cancelled.attempt_id,
            Some(cancelled.attempt_no),
            cancelled.fence_epoch,
        )?;
        if let Some(outcome) = &attempt.terminal {
            return Err(RoutingError::AlreadyTerminal {
                job_id: cancelled.job_id.clone(),
                outcome: outcome.clone(),
            });
        }
        if attempt.start_token != Some(cancelled.start_token) {
            return Err(RoutingError::StartTokenMismatch {
                job_id: cancelled.job_id.clone(),
                expected: attempt.start_token,
                got: cancelled.start_token,
            });
        }
        if attempt.state != AttemptState::Running {
            return Err(RoutingError::InvalidTransition {
                job_id: cancelled.job_id.clone(),
                state: attempt.state,
                frame: "JobCancelled",
            });
        }
        if !attempt.cancel_requested {
            return Err(RoutingError::UnexpectedCancellation(
                cancelled.job_id.clone(),
            ));
        }
        if !cancelled.exit_confirmed {
            return Err(RoutingError::CancellationNotConfirmed(
                cancelled.job_id.clone(),
            ));
        }
        self.finish_attempt(&cancelled.job_id, TerminalOutcome::Cancelled);
        Ok(())
    }

    /// Handle a Worker disconnect. The action depends only on whether the
    /// JobStart frame was handed out:
    ///
    /// * Dispatched / Accepted / StartCommitted-but-not-yet-taken -> requeue the
    ///   job as a fresh attempt at the front of the same Worker's FIFO.
    /// * StartCommitted after `take_job_start` / Running -> terminal Unknown;
    ///   the job is never redispatched automatically.
    ///
    /// The Worker slot is released in both cases. Other Workers are untouched.
    pub fn on_worker_disconnect(
        &mut self,
        worker_id: &str,
    ) -> Result<DisconnectReport, RoutingError> {
        let Some(job_id) = self
            .workers
            .get(worker_id)
            .and_then(|slot| slot.in_flight.clone())
        else {
            return Ok(DisconnectReport {
                worker_id: worker_id.to_owned(),
                job_id: None,
                attempt_id: None,
                action: DisconnectAction::NoActiveAttempt,
            });
        };
        let Some(record) = self.attempts.get(&job_id) else {
            if let Some(slot) = self.workers.get_mut(worker_id) {
                slot.in_flight = None;
            }
            return Ok(DisconnectReport {
                worker_id: worker_id.to_owned(),
                job_id: Some(job_id),
                attempt_id: None,
                action: DisconnectAction::NoActiveAttempt,
            });
        };
        let previous_attempt_id = record.attempt_id.clone();
        let requeue = matches!(
            record.state,
            AttemptState::Dispatched | AttemptState::Accepted
        ) || (record.state == AttemptState::StartCommitted && !record.start_sent);

        if requeue {
            let new_attempt_no = record
                .attempt_no
                .checked_add(1)
                .ok_or(RoutingError::AttemptCounterExhausted)?;
            let new_attempt_id = make_attempt_id(&job_id, record.fence_epoch, new_attempt_no);
            let report = DisconnectReport {
                worker_id: worker_id.to_owned(),
                job_id: Some(job_id.clone()),
                attempt_id: Some(previous_attempt_id.clone()),
                action: DisconnectAction::Requeued {
                    previous_attempt_id,
                    new_attempt_id: new_attempt_id.clone(),
                    new_attempt_no,
                },
            };
            if let Some(slot) = self.workers.get_mut(worker_id) {
                slot.in_flight = None;
                slot.queue.push_front(job_id.clone());
            }
            if let Some(record) = self.attempts.get_mut(&job_id) {
                record.attempt_id = new_attempt_id;
                record.attempt_no = new_attempt_no;
                record.state = AttemptState::Queued;
                record.start_token = None;
                record.start_sent = false;
                record.cancel_requested = false;
                record.deadline_unix_ms = None;
                record.terminal = None;
            }
            return Ok(report);
        }

        let uncertain = matches!(record.state, AttemptState::Running)
            || (record.state == AttemptState::StartCommitted && record.start_sent);
        if uncertain {
            let outcome = TerminalOutcome::Unknown {
                reason: UnknownReason::DisconnectedAfterStart,
            };
            let report = DisconnectReport {
                worker_id: worker_id.to_owned(),
                job_id: Some(job_id.clone()),
                attempt_id: Some(previous_attempt_id),
                action: DisconnectAction::Unknown {
                    reason: UnknownReason::DisconnectedAfterStart,
                },
            };
            self.finish_attempt(&job_id, outcome);
            return Ok(report);
        }

        // Defensive: in_flight pointing at a Queued/Terminal record is an
        // internal invariant violation; release the slot without touching the job.
        if let Some(slot) = self.workers.get_mut(worker_id) {
            slot.in_flight = None;
        }
        Ok(DisconnectReport {
            worker_id: worker_id.to_owned(),
            job_id: Some(job_id),
            attempt_id: Some(previous_attempt_id),
            action: DisconnectAction::NoActiveAttempt,
        })
    }

    /// Advance the Brain fence epoch (for a Brain restart). Every non-terminal
    /// attempt, including queued ones, becomes terminal `Unknown` with
    /// `BrainEpochSuperseded` and all volatile queues/slots are cleared. The
    /// caller is expected to re-enqueue durable queued jobs under the new epoch.
    pub fn advance_fence_epoch(&mut self) -> Result<u64, RoutingError> {
        let next = self
            .fence_epoch
            .checked_add(1)
            .ok_or(RoutingError::EpochOverflow)?;
        for record in self.attempts.values_mut() {
            if !record.state.is_terminal() {
                record.state = AttemptState::Terminal;
                record.terminal = Some(TerminalOutcome::Unknown {
                    reason: UnknownReason::BrainEpochSuperseded,
                });
                record.result = None;
            }
        }
        for slot in self.workers.values_mut() {
            slot.in_flight = None;
            slot.queue.clear();
        }
        self.fence_epoch = next;
        Ok(next)
    }

    fn finish_attempt(&mut self, job_id: &str, outcome: TerminalOutcome) {
        let worker_id = self
            .attempts
            .get(job_id)
            .map(|record| record.target_worker_id.clone());
        if let Some(record) = self.attempts.get_mut(job_id) {
            record.state = AttemptState::Terminal;
            record.terminal = Some(outcome);
            // Only `on_job_result` installs a retained result, after this call.
            // Failure, cancellation, disconnect and epoch recovery never do.
            record.result = None;
        }
        if let Some(worker_id) = worker_id {
            if let Some(slot) = self.workers.get_mut(&worker_id) {
                if slot.in_flight.as_deref() == Some(job_id) {
                    slot.in_flight = None;
                }
            }
        }
    }

    /// Export the complete routing state for a durable store (SQLite snapshot).
    /// The export contains job specs, attempt lifecycle data, retained accepted
    /// job results (bounded by `max_inline_result_bytes` or artifact references)
    /// and FIFO order, but no credentials, pairing codes or network/connection
    /// state. It is written as snapshot format 2.
    pub(crate) fn export_snapshot(&self) -> BrainStateSnapshot {
        BrainStateSnapshot {
            format_version: BRAIN_STATE_SNAPSHOT_VERSION,
            fence_epoch: self.fence_epoch,
            max_inline_result_bytes: self.max_inline_result_bytes,
            next_start_token: self.next_start_token,
            workers: self.workers.clone(),
            attempts: self.attempts.clone(),
        }
    }

    /// Rebuild a routing state from an exported snapshot, validating the
    /// structural invariants a persisted state must satisfy, including every
    /// retained result's provenance, Completed terminal id and payload bounds.
    /// Legacy format 1 (no retained results) is accepted; any other format, a
    /// format-1 snapshot carrying results, or a result on a non-Completed
    /// attempt is rejected instead of being guessed at.
    pub(crate) fn from_snapshot(snapshot: BrainStateSnapshot) -> Result<Self, String> {
        if snapshot.format_version != BRAIN_STATE_SNAPSHOT_VERSION
            && snapshot.format_version != LEGACY_BRAIN_STATE_SNAPSHOT_VERSION
        {
            return Err(format!(
                "unsupported brain-state snapshot format {}; this build supports {} and {}",
                snapshot.format_version,
                LEGACY_BRAIN_STATE_SNAPSHOT_VERSION,
                BRAIN_STATE_SNAPSHOT_VERSION
            ));
        }
        for (worker_id, slot) in &snapshot.workers {
            if let Some(job_id) = &slot.in_flight {
                let attempt = snapshot.attempts.get(job_id).ok_or_else(|| {
                    format!("worker {worker_id:?} has unknown in-flight job {job_id:?}")
                })?;
                if attempt.target_worker_id != *worker_id || !attempt.state.is_in_flight() {
                    return Err(format!(
                        "worker {worker_id:?} in-flight job {job_id:?} is inconsistent with its attempt"
                    ));
                }
            }
            for job_id in &slot.queue {
                let attempt = snapshot
                    .attempts
                    .get(job_id)
                    .ok_or_else(|| format!("worker {worker_id:?} queues unknown job {job_id:?}"))?;
                if attempt.target_worker_id != *worker_id || attempt.state != AttemptState::Queued {
                    return Err(format!(
                        "worker {worker_id:?} queued job {job_id:?} is inconsistent with its attempt"
                    ));
                }
            }
        }
        for (job_id, attempt) in &snapshot.attempts {
            if attempt.state.is_terminal() {
                continue;
            }
            let slot = snapshot
                .workers
                .get(&attempt.target_worker_id)
                .ok_or_else(|| {
                    format!("non-terminal job {job_id:?} has no worker slot for its target")
                })?;
            if attempt.state.is_in_flight() {
                if slot.in_flight.as_deref() != Some(job_id.as_str()) {
                    return Err(format!(
                        "in-flight job {job_id:?} is not the active attempt of worker {:?}",
                        attempt.target_worker_id
                    ));
                }
            } else if !slot.queue.iter().any(|queued| queued == job_id) {
                return Err(format!(
                    "queued job {job_id:?} is missing from its worker's FIFO queue"
                ));
            }
        }
        for (job_id, attempt) in &snapshot.attempts {
            if let Some(record) = &attempt.result {
                if snapshot.format_version == LEGACY_BRAIN_STATE_SNAPSHOT_VERSION {
                    return Err(format!(
                        "brain-state snapshot format 1 must not carry a retained result for job {job_id:?}"
                    ));
                }
                validate_retained_result(job_id, attempt, record, snapshot.max_inline_result_bytes)
                    .map_err(|error| {
                        format!("invalid retained result for job {job_id:?}: {error}")
                    })?;
            }
        }
        Ok(Self {
            fence_epoch: snapshot.fence_epoch,
            max_inline_result_bytes: snapshot.max_inline_result_bytes,
            next_start_token: snapshot.next_start_token,
            workers: snapshot.workers,
            attempts: snapshot.attempts,
        })
    }

    /// Conservative restart recovery used by the durable Brain runtime.
    ///
    /// Increments the fence epoch and keeps *only* attempts that were persisted
    /// as `Queued` dispatchable. They are re-keyed to the new epoch (so Worker
    /// frames from the old epoch can never be accepted for them) while keeping
    /// their FIFO position. Every attempt persisted as `Dispatched`, `Accepted`,
    /// `StartCommitted` or `Running` is turned into terminal `Unknown` with
    /// [`UnknownReason::BrainEpochSuperseded`]: the crash may have happened
    /// after `JobStart` was handed to the transport, so it may have reached the
    /// Worker and its side effect is uncertain. Such attempts are never
    /// auto-dispatched again. Terminal attempts keep their recorded outcome,
    /// original attempt id and old epoch for audit.
    ///
    /// If this method fails (epoch overflow) the state is left unchanged.
    pub fn recover_after_restart(&mut self) -> Result<u64, RoutingError> {
        let next = self
            .fence_epoch
            .checked_add(1)
            .ok_or(RoutingError::EpochOverflow)?;
        for (job_id, record) in self.attempts.iter_mut() {
            if record.state.is_terminal() {
                continue;
            }
            if record.state == AttemptState::Queued {
                record.fence_epoch = next;
                record.attempt_id = make_attempt_id(job_id, next, record.attempt_no);
                record.start_token = None;
                record.start_sent = false;
                record.cancel_requested = false;
                record.deadline_unix_ms = None;
                record.terminal = None;
                record.result = None;
                continue;
            }
            record.state = AttemptState::Terminal;
            record.terminal = Some(TerminalOutcome::Unknown {
                reason: UnknownReason::BrainEpochSuperseded,
            });
            record.result = None;
        }
        let attempts = &self.attempts;
        for slot in self.workers.values_mut() {
            slot.in_flight = None;
            slot.queue.retain(|job_id| {
                attempts
                    .get(job_id)
                    .is_some_and(|attempt| attempt.state == AttemptState::Queued)
            });
        }
        self.fence_epoch = next;
        Ok(next)
    }
}

fn make_attempt_id(job_id: &str, fence_epoch: u64, attempt_no: u32) -> String {
    format!("{job_id}#e{fence_epoch}#a{attempt_no}")
}

fn validate_result_payload(result: &pb::JobResult, limit: usize) -> Result<(), RoutingError> {
    if result.terminal_id.trim().is_empty() {
        return Err(RoutingError::InvalidTerminalId);
    }
    match &result.payload {
        None => Err(RoutingError::MissingResultPayload),
        Some(pb::job_result::Payload::InlineJson(inline)) => {
            if inline.is_empty() {
                return Err(RoutingError::EmptyInlineResult);
            }
            if inline.len() > limit {
                return Err(RoutingError::InlineResultTooLarge {
                    size: inline.len(),
                    limit,
                });
            }
            Ok(())
        }
        Some(pb::job_result::Payload::Artifact(artifact)) => {
            if artifact.artifact_id.trim().is_empty() {
                return Err(RoutingError::InvalidArtifactRef(
                    "artifact_id must be non-empty",
                ));
            }
            if artifact.sha256_hex.len() != 64
                || !artifact.sha256_hex.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(RoutingError::InvalidArtifactRef(
                    "sha256_hex must be 64 hex characters",
                ));
            }
            Ok(())
        }
    }
}

/// Validate a retained result restored from a snapshot against its owning
/// attempt. Only a Terminal `Completed` attempt may carry one, every locating
/// field must match exactly, and the payload must satisfy the same bounds as a
/// live `JobResult`.
fn validate_retained_result(
    job_id: &str,
    attempt: &AttemptRecord,
    record: &JobResultRecord,
    limit: usize,
) -> Result<(), String> {
    if attempt.state != AttemptState::Terminal {
        return Err(format!("attempt is {:?}, not Terminal", attempt.state));
    }
    let Some(TerminalOutcome::Completed { terminal_id }) = &attempt.terminal else {
        return Err("a retained result requires a Completed terminal outcome".to_owned());
    };
    if record.job_id != job_id || record.job_id != attempt.job_id {
        return Err("result job_id does not match the owning attempt".to_owned());
    }
    if record.attempt_id != attempt.attempt_id {
        return Err("result attempt_id does not match the owning attempt".to_owned());
    }
    if record.attempt_no != attempt.attempt_no {
        return Err("result attempt_no does not match the owning attempt".to_owned());
    }
    if record.fence_epoch != attempt.fence_epoch {
        return Err("result fence_epoch does not match the owning attempt".to_owned());
    }
    if record.target_worker_id != attempt.target_worker_id {
        return Err("result target_worker_id does not match the owning attempt".to_owned());
    }
    if attempt.start_token != Some(record.start_token) {
        return Err("result start_token does not match the owning attempt".to_owned());
    }
    if record.terminal_id != *terminal_id {
        return Err("result terminal_id does not match the Completed terminal outcome".to_owned());
    }
    match &record.payload {
        JobResultPayload::InlineJson { inline_json } => {
            if inline_json.is_empty() {
                return Err("inline result must not be empty".to_owned());
            }
            if inline_json.len() > limit {
                return Err(format!(
                    "inline result of {} bytes exceeds the limit {limit}",
                    inline_json.len()
                ));
            }
        }
        JobResultPayload::Artifact {
            artifact_id,
            sha256_hex,
            ..
        } => {
            if artifact_id.trim().is_empty() {
                return Err("artifact_id must be non-empty".to_owned());
            }
            if sha256_hex.len() != 64 || !sha256_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err("sha256_hex must be 64 hex characters".to_owned());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
