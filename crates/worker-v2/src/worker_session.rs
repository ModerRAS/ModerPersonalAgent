//! Worker-side session state machine and injectable process supervisor.
//!
//! This module is a pure state machine: it performs no network I/O, never
//! spawns a real process and owns no clock. The caller supplies a
//! `ConnectionGeneration` from `begin_connection` and a mutable
//! `ProcessSupervisor`. `InMemorySupervisor` is the deterministic fake used by
//! unit tests; `crate::process_supervisor::OsProcessSupervisor` is the real
//! OS-backed implementation (Windows Job Objects / Linux cgroup v2 when a
//! delegated root is usable, otherwise the Unix process-group fallback reported
//! as such) that can be injected in its place without changing this module.
//!
//! Rules enforced here:
//!
//! * At most one active attempt per Worker; a new dispatch is rejected while an
//!   attempt is active or while process cleanup is unconfirmed.
//! * Only the Worker's own `worker_id` is accepted in frames.
//! * The highest fence epoch ever accepted is remembered. Frames from a lower
//!   epoch, frames from any connection generation other than the current one,
//!   late/duplicate frames for a terminal attempt and replayed start tokens are
//!   rejected without changing state.
//! * `JobStart` is accepted only for the currently accepted attempt, only while
//!   connected on the same connection generation, and only with a start token
//!   strictly greater than the last accepted start token (the token is consumed
//!   even if spawning fails). `JobStarted` is emitted only after the supervisor
//!   reported a successful spawn.
//! * Natural completion (`complete_job` / `fail_job`) archives the real terminal
//!   and clears the active attempt. A later `JobCancel` is ignored with
//!   `CancelOutcome::AlreadyTerminal` and never produces `JobCancelled`. A real
//!   natural result that arrives while a cancel is still unconfirmed also wins:
//!   it archives Completed/Failed, releases the supervisor handle and clears
//!   the pending cancellation.
//! * `JobCancelled` is produced only after `terminate_and_confirm` returned
//!   `Ok(ExitEvidence { confirmed: true, .. })`. If confirmation fails or times
//!   out, no terminal frame is produced and the attempt stays in a pending
//!   cleanup phase; after a disconnect the same applies and the attempt is kept
//!   as needing cleanup. No new dispatch is accepted until cleanup is confirmed
//!   or a real natural terminal arrives.
//! * Disconnecting marks the session disconnected (old connection generations
//!   become invalid). An accepted-but-unstarted attempt is abandoned; a running
//!   attempt has termination requested and exit confirmed, or remains pending.
//!
//! Not implemented here: reconnecting the session's transport, authentication,
//! job timeouts/deadlines enforcement, persisting terminal history, and
//! artifact upload frames (see `crate::artifact_upload` for the receiver state
//! machine). Real spawn/kill/exit confirmation lives in
//! `crate::process_supervisor` behind the `ProcessSupervisor` trait.

use std::collections::{HashMap, VecDeque};

use thiserror::Error;

use crate::pb;

pub type ConnectionGeneration = u64;

/// Default cap for an inline `JobResult.inline_json` payload (bytes).
pub const DEFAULT_MAX_INLINE_RESULT_BYTES: usize = 64 * 1024;
/// Default timeout passed to `terminate_and_confirm` when confirming a cancel.
pub const DEFAULT_CANCEL_CONFIRM_TIMEOUT_MS: u64 = 5_000;
/// Default timeout passed to `terminate_and_confirm` when confirming a
/// disconnect cleanup.
pub const DEFAULT_CLEANUP_TIMEOUT_MS: u64 = 5_000;
/// Default number of archived terminal records kept for late-frame detection.
pub const DEFAULT_MAX_TERMINAL_HISTORY: usize = 256;

/// Configuration for a `WorkerSession`.
#[derive(Debug, Clone)]
pub struct WorkerSessionConfig {
    pub worker_id: String,
    pub instance_id: String,
    pub max_inline_result_bytes: usize,
    pub cancel_confirm_timeout_ms: u64,
    pub cleanup_timeout_ms: u64,
    pub max_terminal_history: usize,
}

impl WorkerSessionConfig {
    pub fn new(worker_id: impl Into<String>, instance_id: impl Into<String>) -> Self {
        Self {
            worker_id: worker_id.into(),
            instance_id: instance_id.into(),
            max_inline_result_bytes: DEFAULT_MAX_INLINE_RESULT_BYTES,
            cancel_confirm_timeout_ms: DEFAULT_CANCEL_CONFIRM_TIMEOUT_MS,
            cleanup_timeout_ms: DEFAULT_CLEANUP_TIMEOUT_MS,
            max_terminal_history: DEFAULT_MAX_TERMINAL_HISTORY,
        }
    }

    /// Set the byte cap for inline results (0 forbids inline results).
    pub fn with_max_inline_result_bytes(mut self, limit: usize) -> Self {
        self.max_inline_result_bytes = limit;
        self
    }

    /// Set the timeout passed to the supervisor when confirming a cancel.
    pub fn with_cancel_confirm_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.cancel_confirm_timeout_ms = timeout_ms;
        self
    }

    /// Set the timeout passed to the supervisor when confirming disconnect cleanup.
    pub fn with_cleanup_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.cleanup_timeout_ms = timeout_ms;
        self
    }

    /// Set how many terminal records are retained for late-frame detection.
    pub fn with_max_terminal_history(mut self, records: usize) -> Self {
        self.max_terminal_history = records;
        self
    }
}

/// Everything a supervisor needs to spawn one job attempt. Produced only from a
/// validated `JobStart` for an accepted dispatch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessSpec {
    pub job_id: String,
    pub attempt_id: String,
    pub attempt_no: u32,
    pub fence_epoch: u64,
    pub worker_id: String,
    pub start_token: u64,
    pub tool_name: String,
    pub arguments_json: String,
    pub timeout_ms: u64,
    pub deadline_unix_ms: u64,
}

/// Opaque-ish handle identifying a process (tree) owned by the supervisor.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProcessHandle {
    pub pid: u32,
    pub start_token: u64,
    pub job_id: String,
    pub attempt_id: String,
}

/// Positive evidence that a process (tree) is gone. `confirmed` is always true
/// for values returned as `Ok` from `terminate_and_confirm`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExitEvidence {
    pub confirmed: bool,
    pub pid: u32,
    pub exit_code: Option<i32>,
    pub detail: String,
}

/// Failure to spawn or to confirm exit. An `Err` from `terminate_and_confirm`
/// is *not* evidence that the process exited.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SupervisorError {
    #[error("spawn failed: {0}")]
    SpawnFailed(String),
    #[error("unknown process handle for job {job_id:?} attempt {attempt_id:?}")]
    UnknownProcess { job_id: String, attempt_id: String },
    #[error("exit confirmation failed: {0}")]
    ConfirmationFailed(String),
    #[error("exit confirmation timed out after {timeout_ms} ms: {detail}")]
    ConfirmationTimeout { timeout_ms: u64, detail: String },
}

/// Minimal process supervision interface injected into the session state machine.
///
/// Implementations must put each job in its own OS scope and must only return
/// `Ok(ExitEvidence)` from `terminate_and_confirm` after every process in that
/// scope is gone. This crate ships two implementations: the real
/// [`crate::process_supervisor::OsProcessSupervisor`] (one Windows Job Object per
/// attempt; on Linux a cgroup v2 subtree per attempt when a delegated root is
/// usable, otherwise the explicitly reported process-group fallback that is not
/// cgroup isolation) and the deterministic in-memory [`InMemorySupervisor`]
/// fake used by tests.
pub trait ProcessSupervisor {
    /// Start the job process (tree). Returns a handle that identifies the whole
    /// scope for later termination.
    fn spawn(&mut self, spec: ProcessSpec) -> Result<ProcessHandle, SupervisorError>;

    /// Request termination of the entire process tree and wait up to
    /// `timeout_ms` for positive confirmation that all of it exited. Return
    /// `Ok(evidence)` only when exit is confirmed; `Err` leaves the outcome
    /// unconfirmed/unknown.
    fn terminate_and_confirm(
        &mut self,
        handle: &ProcessHandle,
        timeout_ms: u64,
    ) -> Result<ExitEvidence, SupervisorError>;

    /// Forget bookkeeping for an attempt whose process is already gone
    /// (natural completion or confirmed cleanup). The default is a no-op.
    fn release(&mut self, _handle: &ProcessHandle) {}
}

/// Locally archived terminal outcome of a Worker attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptTerminal {
    Completed { terminal_id: String },
    Failed { code: String },
    Cancelled { reason: String },
    Unknown { detail: String },
}

/// Why the supervisor is still needed before the Worker is free.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanupReason {
    /// `JobCancel` was received and termination was requested, but exit could
    /// not yet be confirmed. The Worker has not emitted `JobCancelled`.
    CancelRequested,
    /// The connection was lost while a process existed and exit could not yet
    /// be confirmed. The attempt must be cleaned up before reuse.
    Disconnected,
}

/// Coarse phase of the active attempt for read-only snapshots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivePhase {
    Accepted,
    Running,
    Cleanup(CleanupReason),
}

/// Read-only view of the active attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveAttemptView {
    pub job_id: String,
    pub attempt_id: String,
    pub attempt_no: u32,
    pub fence_epoch: u64,
    pub start_token: Option<u64>,
    pub phase: ActivePhase,
    pub last_cleanup_error: Option<SupervisorError>,
}

/// Read-only view of an unconfirmed cleanup that blocks new dispatches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingCleanup {
    pub job_id: String,
    pub attempt_id: String,
    pub attempt_no: u32,
    pub fence_epoch: u64,
    pub start_token: u64,
    pub reason: CleanupReason,
    pub last_error: Option<SupervisorError>,
}

/// A terminal record kept for detecting late frames after the attempt ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalRecord {
    pub job_id: String,
    pub attempt_id: String,
    pub attempt_no: u32,
    pub fence_epoch: u64,
    pub start_token: Option<u64>,
    pub terminal: AttemptTerminal,
}

/// Outcome of a validated `JobStart`.
#[derive(Debug, PartialEq)]
pub enum StartOutcome {
    /// The supervisor spawned the process; send `frame` (JobStarted).
    Started {
        frame: pb::JobStarted,
        handle: ProcessHandle,
    },
    /// The supervisor refused to spawn. Send `frame` (JobFailed, code
    /// `SPAWN_FAILED`); the attempt is archived as failed and the Worker is free.
    Failed {
        frame: pb::JobFailed,
        error: SupervisorError,
    },
}

/// Result of processing a `JobCancel` for the active attempt.
#[derive(Debug, PartialEq)]
pub enum CancelOutcome {
    /// Exit was confirmed by the supervisor, or no process had been spawned
    /// because `JobStart` never arrived. Send `frame` if it is `Some`.
    Confirmed {
        frame: Option<pb::JobCancelled>,
        evidence: Option<ExitEvidence>,
        terminal: AttemptTerminal,
    },
    /// The supervisor did not confirm exit (failed or timed out). **No terminal
    /// frame was produced.** The attempt remains active in pending cleanup;
    /// call `retry_cleanup` later.
    Unconfirmed { error: SupervisorError },
    /// A late cancel for an attempt that already ended naturally or previously.
    /// The real terminal is preserved; no `JobCancelled` is produced.
    AlreadyTerminal { terminal: AttemptTerminal },
}

/// Outcome of an explicit `retry_cleanup` call.
#[derive(Debug, PartialEq)]
pub enum CleanupOutcome {
    /// Exit was confirmed; the attempt is archived and the Worker slot is free.
    /// `frame` is present only for a cancel that can still be delivered on the
    /// same live connection.
    Confirmed {
        frame: Option<pb::JobCancelled>,
        evidence: ExitEvidence,
        terminal: AttemptTerminal,
    },
    /// Still unconfirmed; the attempt remains in pending cleanup.
    Unconfirmed { error: SupervisorError },
}

/// What `handle_disconnect` did with the active attempt.
#[derive(Debug, PartialEq)]
pub enum DisconnectOutcome {
    /// No attempt was active.
    Idle,
    /// An accepted attempt had no process yet; it was abandoned locally and
    /// archived unknown. No supervisor cleanup is required.
    AbandonedAccepted,
    /// Termination of the process was requested and exit was confirmed. The
    /// attempt was archived unknown and was not reported as cancelled.
    CleanupConfirmed {
        evidence: ExitEvidence,
        terminal: AttemptTerminal,
    },
    /// Exit could not be confirmed. The attempt is retained as pending cleanup
    /// (`CleanupReason::Disconnected` or `CancelRequested`) and blocks dispatch
    /// until a later cleanup confirms exit.
    CleanupPending { error: SupervisorError },
}

/// Report returned by `WorkerSession::handle_disconnect`.
#[derive(Debug, PartialEq)]
pub struct SessionDisconnectReport {
    pub job_id: Option<String>,
    pub attempt_id: Option<String>,
    pub outcome: DisconnectOutcome,
}

/// All rejection reasons of the Worker session state machine.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SessionError {
    #[error("invalid session config: {0}")]
    InvalidConfig(&'static str),
    #[error("worker session is not connected")]
    NotConnected,
    #[error("worker session is already connected")]
    AlreadyConnected,
    #[error("frame belongs to connection generation {got}, current generation is {current}")]
    WrongConnection {
        current: ConnectionGeneration,
        got: ConnectionGeneration,
    },
    #[error("frame targets worker {target:?}, this worker is {worker:?}")]
    TargetMismatch { worker: String, target: String },
    #[error("stale fence epoch {got} (highest accepted {highest})")]
    StaleEpoch { got: u64, highest: u64 },
    #[error("frame fence epoch {got} does not match the active attempt epoch {expected}")]
    EpochMismatch { expected: u64, got: u64 },
    #[error("worker is busy with job {job_id:?} (attempt {attempt_id:?})")]
    Busy { job_id: String, attempt_id: String },
    #[error(
        "worker has pending process cleanup for job {job_id:?}; cleanup must be confirmed first"
    )]
    CleanupPending { job_id: String },
    #[error("no active attempt")]
    NoActiveAttempt,
    #[error("frame {frame} is not allowed while the active attempt is in phase {phase:?}")]
    InvalidPhase {
        phase: ActivePhase,
        frame: &'static str,
    },
    #[error("frame does not match the active attempt: expected {expected_job:?}/{expected_attempt:?} attempt_no {expected_attempt_no}, got {got_job:?}/{got_attempt:?} attempt_no {got_attempt_no}")]
    AttemptMismatch {
        expected_job: String,
        expected_attempt: String,
        expected_attempt_no: u32,
        got_job: String,
        got_attempt: String,
        got_attempt_no: u32,
    },
    #[error("start token {got} is not greater than the last accepted token {last}")]
    StaleStartToken { last: u64, got: u64 },
    #[error("start token mismatch: expected {expected}, got {got}")]
    StartTokenMismatch { expected: u64, got: u64 },
    #[error("attempt {job_id:?}/{attempt_id:?} is already terminal: {terminal:?}")]
    AlreadyTerminal {
        job_id: String,
        attempt_id: String,
        terminal: AttemptTerminal,
    },
    #[error("invalid result: {0}")]
    InvalidResult(&'static str),
    #[error("invalid frame: {0}")]
    InvalidFrame(&'static str),
    #[error("no cleanup is pending")]
    NoCleanupPending,
    #[error("connection generation overflow")]
    ConnectionGenerationOverflow,
}

#[derive(Debug, Clone)]
struct AttemptMeta {
    job_id: String,
    attempt_id: String,
    attempt_no: u32,
    fence_epoch: u64,
    tool_name: String,
    arguments_json: String,
    timeout_ms: u64,
    deadline_unix_ms: u64,
}

#[derive(Debug, Clone)]
enum AttemptPhase {
    Accepted,
    Running {
        handle: ProcessHandle,
        start_token: u64,
    },
    Cleanup {
        handle: ProcessHandle,
        start_token: u64,
        reason: CleanupReason,
        origin_connection: ConnectionGeneration,
        cancel_reason: Option<String>,
        last_error: Option<SupervisorError>,
    },
}

#[derive(Debug, Clone)]
struct ActiveAttempt {
    meta: AttemptMeta,
    phase: AttemptPhase,
}

fn phase_kind(phase: &AttemptPhase) -> ActivePhase {
    match phase {
        AttemptPhase::Accepted => ActivePhase::Accepted,
        AttemptPhase::Running { .. } => ActivePhase::Running,
        AttemptPhase::Cleanup { reason, .. } => ActivePhase::Cleanup(*reason),
    }
}

/// Worker-side, pure session state machine. One active attempt at a time.
#[derive(Debug)]
pub struct WorkerSession {
    config: WorkerSessionConfig,
    connected: bool,
    connection_generation: ConnectionGeneration,
    highest_fence_epoch: u64,
    last_start_token: u64,
    active: Option<ActiveAttempt>,
    terminal_history: VecDeque<TerminalRecord>,
}

impl WorkerSession {
    /// Validate config and create a disconnected session.
    pub fn new(config: WorkerSessionConfig) -> Result<Self, SessionError> {
        if config.worker_id.trim().is_empty() {
            return Err(SessionError::InvalidConfig("worker_id must be non-empty"));
        }
        if config.instance_id.trim().is_empty() {
            return Err(SessionError::InvalidConfig("instance_id must be non-empty"));
        }
        if config.cancel_confirm_timeout_ms == 0 {
            return Err(SessionError::InvalidConfig(
                "cancel_confirm_timeout_ms must be greater than zero",
            ));
        }
        if config.cleanup_timeout_ms == 0 {
            return Err(SessionError::InvalidConfig(
                "cleanup_timeout_ms must be greater than zero",
            ));
        }
        if config.max_terminal_history == 0 {
            return Err(SessionError::InvalidConfig(
                "max_terminal_history must be greater than zero",
            ));
        }
        Ok(Self {
            config,
            connected: false,
            connection_generation: 0,
            highest_fence_epoch: 0,
            last_start_token: 0,
            active: None,
            terminal_history: VecDeque::new(),
        })
    }

    pub fn worker_id(&self) -> &str {
        &self.config.worker_id
    }

    pub fn instance_id(&self) -> &str {
        &self.config.instance_id
    }

    pub fn config(&self) -> &WorkerSessionConfig {
        &self.config
    }

    pub fn is_connected(&self) -> bool {
        self.connected
    }

    pub fn connection_generation(&self) -> ConnectionGeneration {
        self.connection_generation
    }

    /// Highest fence epoch accepted so far. Frames from lower epochs are stale.
    pub fn highest_fence_epoch(&self) -> u64 {
        self.highest_fence_epoch
    }

    /// Last start token consumed by a validated `JobStart`.
    pub fn last_start_token(&self) -> u64 {
        self.last_start_token
    }

    /// Read-only view of the active attempt, if any.
    pub fn active_attempt(&self) -> Option<ActiveAttemptView> {
        self.active.as_ref().map(|active| ActiveAttemptView {
            job_id: active.meta.job_id.clone(),
            attempt_id: active.meta.attempt_id.clone(),
            attempt_no: active.meta.attempt_no,
            fence_epoch: active.meta.fence_epoch,
            start_token: match &active.phase {
                AttemptPhase::Accepted => None,
                AttemptPhase::Running { start_token, .. } => Some(*start_token),
                AttemptPhase::Cleanup { start_token, .. } => Some(*start_token),
            },
            phase: phase_kind(&active.phase),
            last_cleanup_error: match &active.phase {
                AttemptPhase::Cleanup { last_error, .. } => last_error.clone(),
                _ => None,
            },
        })
    }

    /// Pending cleanup that currently blocks new dispatches, if any.
    pub fn pending_cleanup(&self) -> Option<PendingCleanup> {
        match self.active.as_ref() {
            Some(ActiveAttempt {
                meta,
                phase:
                    AttemptPhase::Cleanup {
                        start_token,
                        reason,
                        last_error,
                        ..
                    },
            }) => Some(PendingCleanup {
                job_id: meta.job_id.clone(),
                attempt_id: meta.attempt_id.clone(),
                attempt_no: meta.attempt_no,
                fence_epoch: meta.fence_epoch,
                start_token: *start_token,
                reason: *reason,
                last_error: last_error.clone(),
            }),
            _ => None,
        }
    }

    /// Look up an archived terminal record by job and attempt id.
    pub fn terminal(&self, job_id: &str, attempt_id: &str) -> Option<&TerminalRecord> {
        self.terminal_history
            .iter()
            .find(|record| record.job_id == job_id && record.attempt_id == attempt_id)
    }

    pub fn terminal_history_len(&self) -> usize {
        self.terminal_history.len()
    }

    /// Open a new connection generation. The session must be disconnected
    /// first. Pending cleanup from the previous connection is retained and
    /// still blocks new dispatches until confirmed.
    pub fn begin_connection(&mut self) -> Result<ConnectionGeneration, SessionError> {
        if self.connected {
            return Err(SessionError::AlreadyConnected);
        }
        let next = self
            .connection_generation
            .checked_add(1)
            .ok_or(SessionError::ConnectionGenerationOverflow)?;
        self.connection_generation = next;
        self.connected = true;
        Ok(next)
    }

    fn ensure_connection(&self, connection: ConnectionGeneration) -> Result<(), SessionError> {
        if !self.connected {
            return Err(SessionError::NotConnected);
        }
        if connection != self.connection_generation {
            return Err(SessionError::WrongConnection {
                current: self.connection_generation,
                got: connection,
            });
        }
        Ok(())
    }

    fn ensure_target(&self, target: &str) -> Result<(), SessionError> {
        if target != self.config.worker_id {
            return Err(SessionError::TargetMismatch {
                worker: self.config.worker_id.clone(),
                target: target.to_owned(),
            });
        }
        Ok(())
    }

    fn ensure_not_stale_epoch(&self, got: u64) -> Result<(), SessionError> {
        if got < self.highest_fence_epoch {
            return Err(SessionError::StaleEpoch {
                got,
                highest: self.highest_fence_epoch,
            });
        }
        Ok(())
    }

    fn history_for(&self, job_id: &str, attempt_id: &str) -> Option<&TerminalRecord> {
        self.terminal_history
            .iter()
            .find(|record| record.job_id == job_id && record.attempt_id == attempt_id)
    }

    fn archive(&mut self, meta: &AttemptMeta, start_token: Option<u64>, terminal: AttemptTerminal) {
        self.terminal_history.push_back(TerminalRecord {
            job_id: meta.job_id.clone(),
            attempt_id: meta.attempt_id.clone(),
            attempt_no: meta.attempt_no,
            fence_epoch: meta.fence_epoch,
            start_token,
            terminal,
        });
        while self.terminal_history.len() > self.config.max_terminal_history {
            self.terminal_history.pop_front();
        }
    }

    /// Handle `JobDispatch`. Rejects wrong target, stale epoch, a busy Worker,
    /// unconfirmed cleanup and malformed fields. On success stores the single
    /// active attempt as `Accepted` and returns the `JobAccepted` frame to send.
    pub fn accept_dispatch(
        &mut self,
        connection: ConnectionGeneration,
        dispatch: &pb::JobDispatch,
    ) -> Result<pb::JobAccepted, SessionError> {
        self.ensure_connection(connection)?;
        self.ensure_target(&dispatch.target_worker_id)?;
        self.ensure_not_stale_epoch(dispatch.fence_epoch)?;
        if let Some(active) = self.active.as_ref() {
            if let AttemptPhase::Cleanup { .. } = active.phase {
                return Err(SessionError::CleanupPending {
                    job_id: active.meta.job_id.clone(),
                });
            }
            return Err(SessionError::Busy {
                job_id: active.meta.job_id.clone(),
                attempt_id: active.meta.attempt_id.clone(),
            });
        }
        // A dispatch that reuses an already archived attempt identity is a
        // duplicate/late frame, not a new attempt: never resurrect it.
        if let Some(record) = self.history_for(&dispatch.job_id, &dispatch.attempt_id) {
            if record.fence_epoch != dispatch.fence_epoch {
                return Err(SessionError::EpochMismatch {
                    expected: record.fence_epoch,
                    got: dispatch.fence_epoch,
                });
            }
            if record.attempt_no != dispatch.attempt_no {
                return Err(SessionError::AttemptMismatch {
                    expected_job: record.job_id.clone(),
                    expected_attempt: record.attempt_id.clone(),
                    expected_attempt_no: record.attempt_no,
                    got_job: dispatch.job_id.clone(),
                    got_attempt: dispatch.attempt_id.clone(),
                    got_attempt_no: dispatch.attempt_no,
                });
            }
            return Err(SessionError::AlreadyTerminal {
                job_id: record.job_id.clone(),
                attempt_id: record.attempt_id.clone(),
                terminal: record.terminal.clone(),
            });
        }
        if dispatch.job_id.trim().is_empty() {
            return Err(SessionError::InvalidFrame("job_id must be non-empty"));
        }
        if dispatch.attempt_id.trim().is_empty() {
            return Err(SessionError::InvalidFrame("attempt_id must be non-empty"));
        }
        if dispatch.attempt_no == 0 {
            return Err(SessionError::InvalidFrame("attempt_no must be at least 1"));
        }
        if dispatch.tool_name.trim().is_empty() {
            return Err(SessionError::InvalidFrame("tool_name must be non-empty"));
        }
        if dispatch.timeout_ms == 0 {
            return Err(SessionError::InvalidFrame(
                "timeout_ms must be greater than zero",
            ));
        }

        self.highest_fence_epoch = dispatch.fence_epoch;
        self.active = Some(ActiveAttempt {
            meta: AttemptMeta {
                job_id: dispatch.job_id.clone(),
                attempt_id: dispatch.attempt_id.clone(),
                attempt_no: dispatch.attempt_no,
                fence_epoch: dispatch.fence_epoch,
                tool_name: dispatch.tool_name.clone(),
                arguments_json: dispatch.arguments_json.clone(),
                timeout_ms: dispatch.timeout_ms,
                deadline_unix_ms: dispatch.deadline_unix_ms,
            },
            phase: AttemptPhase::Accepted,
        });
        Ok(pb::JobAccepted {
            job_id: dispatch.job_id.clone(),
            attempt_id: dispatch.attempt_id.clone(),
            attempt_no: dispatch.attempt_no,
            fence_epoch: dispatch.fence_epoch,
            worker_id: self.config.worker_id.clone(),
        })
    }

    /// Handle `JobStart`. Accepts only the currently accepted attempt on the
    /// current connection generation with a strictly greater start token and a
    /// matching target/epoch/identity. The validated token is consumed before
    /// spawning, so a spawn failure still prevents replaying that token.
    pub fn handle_job_start(
        &mut self,
        connection: ConnectionGeneration,
        start: &pb::JobStart,
        now_unix_ms: u64,
        supervisor: &mut impl ProcessSupervisor,
    ) -> Result<StartOutcome, SessionError> {
        self.ensure_connection(connection)?;
        self.ensure_target(&start.target_worker_id)?;
        self.ensure_not_stale_epoch(start.fence_epoch)?;
        if let Some(record) = self.history_for(&start.job_id, &start.attempt_id) {
            if record.fence_epoch != start.fence_epoch {
                return Err(SessionError::EpochMismatch {
                    expected: record.fence_epoch,
                    got: start.fence_epoch,
                });
            }
            if record.attempt_no != start.attempt_no {
                return Err(SessionError::AttemptMismatch {
                    expected_job: record.job_id.clone(),
                    expected_attempt: record.attempt_id.clone(),
                    expected_attempt_no: record.attempt_no,
                    got_job: start.job_id.clone(),
                    got_attempt: start.attempt_id.clone(),
                    got_attempt_no: start.attempt_no,
                });
            }
            return Err(SessionError::AlreadyTerminal {
                job_id: record.job_id.clone(),
                attempt_id: record.attempt_id.clone(),
                terminal: record.terminal.clone(),
            });
        }
        let meta = {
            let Some(active) = self.active.as_ref() else {
                return Err(SessionError::NoActiveAttempt);
            };
            check_meta_match(
                &active.meta,
                &start.job_id,
                &start.attempt_id,
                start.attempt_no,
                start.fence_epoch,
            )?;
            if !matches!(active.phase, AttemptPhase::Accepted) {
                return Err(SessionError::InvalidPhase {
                    phase: phase_kind(&active.phase),
                    frame: "JobStart",
                });
            }
            active.meta.clone()
        };
        if start.start_token <= self.last_start_token {
            return Err(SessionError::StaleStartToken {
                last: self.last_start_token,
                got: start.start_token,
            });
        }

        // A validated token is consumed even if spawning fails: a replay of
        // this JobStart must be rejected, never spawn twice.
        self.last_start_token = start.start_token;
        let spec = ProcessSpec {
            job_id: meta.job_id.clone(),
            attempt_id: meta.attempt_id.clone(),
            attempt_no: meta.attempt_no,
            fence_epoch: meta.fence_epoch,
            worker_id: self.config.worker_id.clone(),
            start_token: start.start_token,
            tool_name: meta.tool_name.clone(),
            arguments_json: meta.arguments_json.clone(),
            timeout_ms: meta.timeout_ms,
            deadline_unix_ms: meta.deadline_unix_ms,
        };
        match supervisor.spawn(spec) {
            Ok(handle) => {
                let frame = pb::JobStarted {
                    job_id: meta.job_id.clone(),
                    attempt_id: meta.attempt_id.clone(),
                    attempt_no: meta.attempt_no,
                    fence_epoch: meta.fence_epoch,
                    worker_id: self.config.worker_id.clone(),
                    start_token: start.start_token,
                    started_at_ms: now_unix_ms,
                };
                if let Some(active) = self.active.as_mut() {
                    active.phase = AttemptPhase::Running {
                        handle: handle.clone(),
                        start_token: start.start_token,
                    };
                }
                Ok(StartOutcome::Started { frame, handle })
            }
            Err(error) => {
                let code = "SPAWN_FAILED".to_owned();
                let frame = pb::JobFailed {
                    job_id: meta.job_id.clone(),
                    attempt_id: meta.attempt_id.clone(),
                    attempt_no: meta.attempt_no,
                    fence_epoch: meta.fence_epoch,
                    worker_id: self.config.worker_id.clone(),
                    start_token: start.start_token,
                    code: code.clone(),
                    message: error.to_string(),
                    retryable: false,
                    failed_at_ms: now_unix_ms,
                };
                self.archive(
                    &meta,
                    Some(start.start_token),
                    AttemptTerminal::Failed { code },
                );
                self.active = None;
                Ok(StartOutcome::Failed { frame, error })
            }
        }
    }

    /// Handle a natural successful completion from the running tool. The
    /// supplied `JobResult` frame is validated (identity, token, phase, bounded
    /// inline payload or well-formed artifact ref) before any state changes.
    /// On success the real terminal is archived, the supervisor handle is
    /// released and the Worker slot is free. The caller sends the frame it
    /// passed in (or a clone).
    pub fn complete_job(
        &mut self,
        connection: ConnectionGeneration,
        result: &pb::JobResult,
        supervisor: &mut impl ProcessSupervisor,
    ) -> Result<(), SessionError> {
        self.ensure_connection(connection)?;
        self.ensure_target(&result.worker_id)?;
        self.ensure_not_stale_epoch(result.fence_epoch)?;
        self.reject_if_history_terminal(
            &result.job_id,
            &result.attempt_id,
            result.attempt_no,
            result.fence_epoch,
        )?;

        let (meta, handle, start_token) = {
            let Some(active) = self.active.as_ref() else {
                return Err(SessionError::NoActiveAttempt);
            };
            check_meta_match(
                &active.meta,
                &result.job_id,
                &result.attempt_id,
                result.attempt_no,
                result.fence_epoch,
            )?;
            let (handle, start_token) = match &active.phase {
                AttemptPhase::Running {
                    handle,
                    start_token,
                } => (handle.clone(), *start_token),
                // Cancellation was requested but the supervisor has not
                // confirmed exit (failure/timeout). A real natural result from
                // the tool now proves the job finished on its own: the real
                // terminal wins over the pending cancellation and no
                // JobCancelled may be emitted for this attempt.
                AttemptPhase::Cleanup {
                    handle,
                    start_token,
                    reason,
                    ..
                } if *reason == CleanupReason::CancelRequested => (handle.clone(), *start_token),
                other => {
                    return Err(SessionError::InvalidPhase {
                        phase: phase_kind(other),
                        frame: "JobResult",
                    });
                }
            };
            if start_token != result.start_token {
                return Err(SessionError::StartTokenMismatch {
                    expected: start_token,
                    got: result.start_token,
                });
            }
            (active.meta.clone(), handle, start_token)
        };
        validate_result_payload(result, self.config.max_inline_result_bytes)?;

        supervisor.release(&handle);
        self.archive(
            &meta,
            Some(start_token),
            AttemptTerminal::Completed {
                terminal_id: result.terminal_id.clone(),
            },
        );
        self.active = None;
        Ok(())
    }

    /// Handle a natural failure reported by the running tool. Only the running
    /// attempt's exact identity and start token are accepted. The failed
    /// terminal is archived and the Worker slot is freed.
    pub fn fail_job(
        &mut self,
        connection: ConnectionGeneration,
        failed: &pb::JobFailed,
        supervisor: &mut impl ProcessSupervisor,
    ) -> Result<(), SessionError> {
        self.ensure_connection(connection)?;
        self.ensure_target(&failed.worker_id)?;
        self.ensure_not_stale_epoch(failed.fence_epoch)?;
        self.reject_if_history_terminal(
            &failed.job_id,
            &failed.attempt_id,
            failed.attempt_no,
            failed.fence_epoch,
        )?;

        let (meta, handle, start_token) = {
            let Some(active) = self.active.as_ref() else {
                return Err(SessionError::NoActiveAttempt);
            };
            check_meta_match(
                &active.meta,
                &failed.job_id,
                &failed.attempt_id,
                failed.attempt_no,
                failed.fence_epoch,
            )?;
            let (handle, start_token) = match &active.phase {
                AttemptPhase::Running {
                    handle,
                    start_token,
                } => (handle.clone(), *start_token),
                // As with JobResult: a real natural failure reported while a
                // cancellation is still unconfirmed is the true terminal and
                // wins over the pending cancellation.
                AttemptPhase::Cleanup {
                    handle,
                    start_token,
                    reason,
                    ..
                } if *reason == CleanupReason::CancelRequested => (handle.clone(), *start_token),
                other => {
                    return Err(SessionError::InvalidPhase {
                        phase: phase_kind(other),
                        frame: "JobFailed",
                    });
                }
            };
            if start_token != failed.start_token {
                return Err(SessionError::StartTokenMismatch {
                    expected: start_token,
                    got: failed.start_token,
                });
            }
            (active.meta.clone(), handle, start_token)
        };
        if failed.code.trim().is_empty() {
            return Err(SessionError::InvalidFrame(
                "JobFailed.code must be non-empty",
            ));
        }

        supervisor.release(&handle);
        self.archive(
            &meta,
            Some(start_token),
            AttemptTerminal::Failed {
                code: failed.code.clone(),
            },
        );
        self.active = None;
        Ok(())
    }

    fn reject_if_history_terminal(
        &self,
        job_id: &str,
        attempt_id: &str,
        attempt_no: u32,
        fence_epoch: u64,
    ) -> Result<(), SessionError> {
        if let Some(record) = self.history_for(job_id, attempt_id) {
            if record.fence_epoch != fence_epoch {
                return Err(SessionError::EpochMismatch {
                    expected: record.fence_epoch,
                    got: fence_epoch,
                });
            }
            if record.attempt_no != attempt_no {
                return Err(SessionError::AttemptMismatch {
                    expected_job: record.job_id.clone(),
                    expected_attempt: record.attempt_id.clone(),
                    expected_attempt_no: record.attempt_no,
                    got_job: job_id.to_owned(),
                    got_attempt: attempt_id.to_owned(),
                    got_attempt_no: attempt_no,
                });
            }
            return Err(SessionError::AlreadyTerminal {
                job_id: record.job_id.clone(),
                attempt_id: record.attempt_id.clone(),
                terminal: record.terminal.clone(),
            });
        }
        Ok(())
    }

    /// Handle `JobCancel`.
    ///
    /// * Late cancel for an already terminal attempt -> `AlreadyTerminal` with
    ///   the real terminal; no frame, no state change.
    /// * Accepted attempt (no process exists) -> archived cancelled with no
    ///   supervisor call and no frame (nothing was ever started to cancel).
    /// * Running attempt -> `terminate_and_confirm`. Only `Ok(evidence)` produces
    ///   `JobCancelled { exit_confirmed: true }` and archives `Cancelled`.
    ///   `Err` leaves the attempt active in `Cleanup(CancelRequested)` and
    ///   returns `Unconfirmed` with no terminal frame.
    pub fn handle_cancel(
        &mut self,
        connection: ConnectionGeneration,
        cancel: &pb::JobCancel,
        supervisor: &mut impl ProcessSupervisor,
    ) -> Result<CancelOutcome, SessionError> {
        self.ensure_connection(connection)?;
        self.ensure_target(&cancel.target_worker_id)?;
        self.ensure_not_stale_epoch(cancel.fence_epoch)?;
        if let Some(record) = self.history_for(&cancel.job_id, &cancel.attempt_id) {
            if record.fence_epoch != cancel.fence_epoch {
                return Err(SessionError::EpochMismatch {
                    expected: record.fence_epoch,
                    got: cancel.fence_epoch,
                });
            }
            if record.attempt_no != cancel.attempt_no {
                return Err(SessionError::AttemptMismatch {
                    expected_job: record.job_id.clone(),
                    expected_attempt: record.attempt_id.clone(),
                    expected_attempt_no: record.attempt_no,
                    got_job: cancel.job_id.clone(),
                    got_attempt: cancel.attempt_id.clone(),
                    got_attempt_no: cancel.attempt_no,
                });
            }
            return Ok(CancelOutcome::AlreadyTerminal {
                terminal: record.terminal.clone(),
            });
        }

        // Snapshot and release the borrow of self.active before mutating state.
        let (meta, running) = {
            let Some(active) = self.active.as_ref() else {
                return Err(SessionError::NoActiveAttempt);
            };
            check_meta_match(
                &active.meta,
                &cancel.job_id,
                &cancel.attempt_id,
                cancel.attempt_no,
                cancel.fence_epoch,
            )?;
            match &active.phase {
                AttemptPhase::Accepted => (active.meta.clone(), None),
                AttemptPhase::Running {
                    handle,
                    start_token,
                } => (active.meta.clone(), Some((handle.clone(), *start_token))),
                other => {
                    return Err(SessionError::InvalidPhase {
                        phase: phase_kind(other),
                        frame: "JobCancel",
                    });
                }
            }
        };

        let Some((handle, start_token)) = running else {
            // Accepted attempt: JobStart was never processed, so there is no
            // process to confirm and no start token to put in a wire frame.
            let terminal = AttemptTerminal::Cancelled {
                reason: cancel.reason.clone(),
            };
            self.archive(&meta, None, terminal.clone());
            self.active = None;
            return Ok(CancelOutcome::Confirmed {
                frame: None,
                evidence: None,
                terminal,
            });
        };

        match supervisor.terminate_and_confirm(&handle, self.config.cancel_confirm_timeout_ms) {
            Ok(evidence) => {
                supervisor.release(&handle);
                let terminal = AttemptTerminal::Cancelled {
                    reason: cancel.reason.clone(),
                };
                let frame = pb::JobCancelled {
                    job_id: meta.job_id.clone(),
                    attempt_id: meta.attempt_id.clone(),
                    attempt_no: meta.attempt_no,
                    fence_epoch: meta.fence_epoch,
                    worker_id: self.config.worker_id.clone(),
                    start_token,
                    cancel_reason: cancel.reason.clone(),
                    exit_confirmed: true,
                    detail: evidence.detail.clone(),
                };
                self.archive(&meta, Some(start_token), terminal.clone());
                self.active = None;
                Ok(CancelOutcome::Confirmed {
                    frame: Some(frame),
                    evidence: Some(evidence),
                    terminal,
                })
            }
            Err(error) => {
                if let Some(active) = self.active.as_mut() {
                    active.phase = AttemptPhase::Cleanup {
                        handle,
                        start_token,
                        reason: CleanupReason::CancelRequested,
                        origin_connection: connection,
                        cancel_reason: Some(cancel.reason.clone()),
                        last_error: Some(error.clone()),
                    };
                }
                Ok(CancelOutcome::Unconfirmed { error })
            }
        }
    }

    /// Retry exit confirmation for the active attempt's pending cleanup.
    ///
    /// Returns `Err(SessionError::NoCleanupPending)` when there is nothing to
    /// confirm. On `CleanupOutcome::Confirmed` the attempt is archived and the
    /// Worker slot is free. A `JobCancelled` frame is produced only when the
    /// cleanup came from a cancel, the connection that delivered the cancel is
    /// still the current live connection, and exit is confirmed now; otherwise
    /// the terminal is archived as `Unknown` and no frame is emitted.
    pub fn retry_cleanup(
        &mut self,
        supervisor: &mut impl ProcessSupervisor,
    ) -> Result<CleanupOutcome, SessionError> {
        let (meta, handle, start_token, reason, origin_connection, cancel_reason) = {
            let Some(active) = self.active.as_ref() else {
                return Err(SessionError::NoCleanupPending);
            };
            match &active.phase {
                AttemptPhase::Cleanup {
                    handle,
                    start_token,
                    reason,
                    origin_connection,
                    cancel_reason,
                    ..
                } => (
                    active.meta.clone(),
                    handle.clone(),
                    *start_token,
                    *reason,
                    *origin_connection,
                    cancel_reason.clone(),
                ),
                _ => return Err(SessionError::NoCleanupPending),
            }
        };

        let timeout_ms = match reason {
            CleanupReason::CancelRequested => self.config.cancel_confirm_timeout_ms,
            CleanupReason::Disconnected => self.config.cleanup_timeout_ms,
        };
        match supervisor.terminate_and_confirm(&handle, timeout_ms) {
            Ok(evidence) => {
                supervisor.release(&handle);
                let can_deliver_cancel = reason == CleanupReason::CancelRequested
                    && self.connected
                    && self.connection_generation == origin_connection;
                let (frame, terminal) = if can_deliver_cancel {
                    let cancel_reason = cancel_reason.unwrap_or_default();
                    let frame = pb::JobCancelled {
                        job_id: meta.job_id.clone(),
                        attempt_id: meta.attempt_id.clone(),
                        attempt_no: meta.attempt_no,
                        fence_epoch: meta.fence_epoch,
                        worker_id: self.config.worker_id.clone(),
                        start_token,
                        cancel_reason: cancel_reason.clone(),
                        exit_confirmed: true,
                        detail: evidence.detail.clone(),
                    };
                    (
                        Some(frame),
                        AttemptTerminal::Cancelled {
                            reason: cancel_reason,
                        },
                    )
                } else {
                    (
                        None,
                        AttemptTerminal::Unknown {
                            detail: "exit confirmed, but the cancellation frame can no longer be delivered on the originating connection".to_owned(),
                        },
                    )
                };
                self.archive(&meta, Some(start_token), terminal.clone());
                self.active = None;
                Ok(CleanupOutcome::Confirmed {
                    frame,
                    evidence,
                    terminal,
                })
            }
            Err(error) => {
                if let Some(active) = self.active.as_mut() {
                    if let AttemptPhase::Cleanup { last_error, .. } = &mut active.phase {
                        *last_error = Some(error.clone());
                    }
                }
                Ok(CleanupOutcome::Unconfirmed { error })
            }
        }
    }

    /// Notify the session that the current connection is gone.
    ///
    /// Sets the session disconnected (so old generation frames are rejected),
    /// then:
    /// * no active attempt -> `Idle`;
    /// * accepted attempt without a process -> abandoned and archived unknown;
    /// * running attempt -> termination requested; confirmed exit archives
    ///   unknown (never `Cancelled`) and frees the slot; unconfirmed exit keeps
    ///   the attempt as pending cleanup that blocks dispatch;
    /// * pending cleanup -> confirmation is retried once; if still unconfirmed
    ///   it stays pending.
    ///
    /// Calling this after the session is already disconnected is harmless: it
    /// retries cleanup if one is pending.
    pub fn handle_disconnect(
        &mut self,
        supervisor: &mut impl ProcessSupervisor,
    ) -> SessionDisconnectReport {
        self.connected = false;
        let Some(mut attempt) = self.active.take() else {
            return SessionDisconnectReport {
                job_id: None,
                attempt_id: None,
                outcome: DisconnectOutcome::Idle,
            };
        };
        let job_id = Some(attempt.meta.job_id.clone());
        let attempt_id = Some(attempt.meta.attempt_id.clone());
        let meta = attempt.meta.clone();
        match attempt.phase {
            AttemptPhase::Accepted => {
                self.archive(
                    &meta,
                    None,
                    AttemptTerminal::Unknown {
                        detail: "connection lost before JobStart; no process was started"
                            .to_owned(),
                    },
                );
                SessionDisconnectReport {
                    job_id,
                    attempt_id,
                    outcome: DisconnectOutcome::AbandonedAccepted,
                }
            }
            AttemptPhase::Running {
                handle,
                start_token,
            } => match supervisor.terminate_and_confirm(&handle, self.config.cleanup_timeout_ms) {
                Ok(evidence) => {
                    supervisor.release(&handle);
                    let terminal = AttemptTerminal::Unknown {
                        detail: "disconnected while running; process exit confirmed by supervisor"
                            .to_owned(),
                    };
                    self.archive(&meta, Some(start_token), terminal.clone());
                    SessionDisconnectReport {
                        job_id,
                        attempt_id,
                        outcome: DisconnectOutcome::CleanupConfirmed { evidence, terminal },
                    }
                }
                Err(error) => {
                    attempt.phase = AttemptPhase::Cleanup {
                        handle,
                        start_token,
                        reason: CleanupReason::Disconnected,
                        origin_connection: self.connection_generation,
                        cancel_reason: None,
                        last_error: Some(error.clone()),
                    };
                    self.active = Some(attempt);
                    SessionDisconnectReport {
                        job_id,
                        attempt_id,
                        outcome: DisconnectOutcome::CleanupPending { error },
                    }
                }
            },
            AttemptPhase::Cleanup {
                handle,
                start_token,
                reason,
                origin_connection,
                cancel_reason,
                last_error: _,
            } => {
                let timeout_ms = match reason {
                    CleanupReason::CancelRequested => self.config.cancel_confirm_timeout_ms,
                    CleanupReason::Disconnected => self.config.cleanup_timeout_ms,
                };
                match supervisor.terminate_and_confirm(&handle, timeout_ms) {
                    Ok(evidence) => {
                        supervisor.release(&handle);
                        let terminal = AttemptTerminal::Unknown {
                            detail:
                                "disconnect cleanup confirmed; no cancellation frame was delivered"
                                    .to_owned(),
                        };
                        self.archive(&meta, Some(start_token), terminal.clone());
                        SessionDisconnectReport {
                            job_id,
                            attempt_id,
                            outcome: DisconnectOutcome::CleanupConfirmed { evidence, terminal },
                        }
                    }
                    Err(error) => {
                        attempt.phase = AttemptPhase::Cleanup {
                            handle,
                            start_token,
                            reason,
                            origin_connection,
                            cancel_reason,
                            last_error: Some(error.clone()),
                        };
                        self.active = Some(attempt);
                        SessionDisconnectReport {
                            job_id,
                            attempt_id,
                            outcome: DisconnectOutcome::CleanupPending { error },
                        }
                    }
                }
            }
        }
    }
}

fn check_meta_match(
    meta: &AttemptMeta,
    job_id: &str,
    attempt_id: &str,
    attempt_no: u32,
    fence_epoch: u64,
) -> Result<(), SessionError> {
    if fence_epoch != meta.fence_epoch {
        return Err(SessionError::EpochMismatch {
            expected: meta.fence_epoch,
            got: fence_epoch,
        });
    }
    if job_id != meta.job_id || attempt_id != meta.attempt_id || attempt_no != meta.attempt_no {
        return Err(SessionError::AttemptMismatch {
            expected_job: meta.job_id.clone(),
            expected_attempt: meta.attempt_id.clone(),
            expected_attempt_no: meta.attempt_no,
            got_job: job_id.to_owned(),
            got_attempt: attempt_id.to_owned(),
            got_attempt_no: attempt_no,
        });
    }
    Ok(())
}

fn validate_result_payload(
    result: &pb::JobResult,
    max_inline_bytes: usize,
) -> Result<(), SessionError> {
    if result.terminal_id.trim().is_empty() {
        return Err(SessionError::InvalidResult("terminal_id must be non-empty"));
    }
    match &result.payload {
        None => Err(SessionError::InvalidResult(
            "payload must be inline_json or artifact",
        )),
        Some(pb::job_result::Payload::InlineJson(inline)) => {
            if inline.is_empty() {
                return Err(SessionError::InvalidResult("inline_json must not be empty"));
            }
            if inline.len() > max_inline_bytes {
                return Err(SessionError::InvalidResult(
                    "inline_json exceeds max_inline_result_bytes",
                ));
            }
            Ok(())
        }
        Some(pb::job_result::Payload::Artifact(artifact)) => {
            if artifact.artifact_id.trim().is_empty() {
                return Err(SessionError::InvalidResult("artifact_id must be non-empty"));
            }
            if artifact.sha256_hex.len() != 64
                || !artifact.sha256_hex.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(SessionError::InvalidResult(
                    "artifact sha256_hex must be 64 hex characters",
                ));
            }
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// In-memory fake supervisor for tests
// ---------------------------------------------------------------------------

/// How `InMemorySupervisor::terminate_and_confirm` behaves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FakeTermination {
    /// Confirm termination with this exit code; the fake process stops running.
    Confirm { exit_code: Option<i32> },
    /// Return a confirmation failure; the fake process stays "running".
    Fail(String),
    /// Return a confirmation timeout; the fake process stays "running".
    Timeout,
}

impl Default for FakeTermination {
    fn default() -> Self {
        Self::Confirm { exit_code: Some(0) }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum FakeProcessState {
    Running,
    Exited { exit_code: Option<i32> },
}

#[derive(Debug, Clone)]
struct FakeProcess {
    handle: ProcessHandle,
    state: FakeProcessState,
}

/// Deterministic, in-memory `ProcessSupervisor`. It starts no OS process; each
/// successful `spawn` creates a fake "running" process that only stops when a
/// confirming `terminate_and_confirm` succeeds or the handle is released.
#[derive(Debug, Clone, Default)]
pub struct InMemorySupervisor {
    next_pid: u32,
    processes: HashMap<u32, FakeProcess>,
    spawned: Vec<ProcessSpec>,
    released: Vec<ProcessHandle>,
    pending_spawn_failures: VecDeque<String>,
    termination: FakeTermination,
    terminate_calls: u32,
    last_terminate_timeout_ms: Option<u64>,
}

impl InMemorySupervisor {
    pub fn new() -> Self {
        Self {
            next_pid: 1_000,
            processes: HashMap::new(),
            spawned: Vec::new(),
            released: Vec::new(),
            pending_spawn_failures: VecDeque::new(),
            termination: FakeTermination::default(),
            terminate_calls: 0,
            last_terminate_timeout_ms: None,
        }
    }

    /// Queue a spawn failure for the next `spawn` call. Returns `&mut Self` for
    /// chaining.
    pub fn fail_next_spawn(&mut self, message: impl Into<String>) -> &mut Self {
        self.pending_spawn_failures.push_back(message.into());
        self
    }

    /// Change how subsequent termination attempts behave. Returns `&mut Self`.
    pub fn set_termination(&mut self, mode: FakeTermination) -> &mut Self {
        self.termination = mode;
        self
    }

    /// Specs passed to successful or failed spawn attempts, in order.
    pub fn spawned_specs(&self) -> &[ProcessSpec] {
        &self.spawned
    }

    pub fn terminate_calls(&self) -> u32 {
        self.terminate_calls
    }

    pub fn last_terminate_timeout_ms(&self) -> Option<u64> {
        self.last_terminate_timeout_ms
    }

    /// Handles forgotten via `release`, in order.
    pub fn released_handles(&self) -> &[ProcessHandle] {
        &self.released
    }

    /// Number of fake processes still marked running.
    pub fn running_count(&self) -> usize {
        self.processes
            .values()
            .filter(|process| process.state == FakeProcessState::Running)
            .count()
    }

    /// Number of fake processes still tracked (running or exited but unreleased).
    pub fn tracked_process_count(&self) -> usize {
        self.processes.len()
    }

    /// Whether the tracked fake process for `handle` is still running. A handle
    /// that was released or never existed is not running.
    pub fn is_running(&self, handle: &ProcessHandle) -> bool {
        self.processes.get(&handle.pid).is_some_and(|process| {
            process.handle == *handle && process.state == FakeProcessState::Running
        })
    }
}

impl ProcessSupervisor for InMemorySupervisor {
    fn spawn(&mut self, spec: ProcessSpec) -> Result<ProcessHandle, SupervisorError> {
        if let Some(message) = self.pending_spawn_failures.pop_front() {
            return Err(SupervisorError::SpawnFailed(message));
        }
        let pid = self.next_pid;
        self.next_pid = self.next_pid.wrapping_add(1);
        let handle = ProcessHandle {
            pid,
            start_token: spec.start_token,
            job_id: spec.job_id.clone(),
            attempt_id: spec.attempt_id.clone(),
        };
        self.spawned.push(spec);
        self.processes.insert(
            pid,
            FakeProcess {
                handle: handle.clone(),
                state: FakeProcessState::Running,
            },
        );
        Ok(handle)
    }

    fn terminate_and_confirm(
        &mut self,
        handle: &ProcessHandle,
        timeout_ms: u64,
    ) -> Result<ExitEvidence, SupervisorError> {
        self.terminate_calls += 1;
        self.last_terminate_timeout_ms = Some(timeout_ms);
        let mode = self.termination.clone();
        let Some(process) = self.processes.get_mut(&handle.pid) else {
            return Err(SupervisorError::UnknownProcess {
                job_id: handle.job_id.clone(),
                attempt_id: handle.attempt_id.clone(),
            });
        };
        if process.handle != *handle {
            return Err(SupervisorError::UnknownProcess {
                job_id: handle.job_id.clone(),
                attempt_id: handle.attempt_id.clone(),
            });
        }
        if let FakeProcessState::Exited { exit_code } = process.state {
            return Ok(ExitEvidence {
                confirmed: true,
                pid: handle.pid,
                exit_code,
                detail: "process had already exited".to_owned(),
            });
        }
        match mode {
            FakeTermination::Confirm { exit_code } => {
                process.state = FakeProcessState::Exited { exit_code };
                Ok(ExitEvidence {
                    confirmed: true,
                    pid: handle.pid,
                    exit_code,
                    detail: "process tree exit confirmed (in-memory fake)".to_owned(),
                })
            }
            FakeTermination::Fail(message) => Err(SupervisorError::ConfirmationFailed(message)),
            FakeTermination::Timeout => Err(SupervisorError::ConfirmationTimeout {
                timeout_ms,
                detail: format!("fake process {} is still running", handle.pid),
            }),
        }
    }

    fn release(&mut self, handle: &ProcessHandle) {
        if self.processes.remove(&handle.pid).is_some() {
            self.released.push(handle.clone());
        }
    }
}

#[cfg(test)]
mod tests;
