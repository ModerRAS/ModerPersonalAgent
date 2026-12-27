//! Real tonic gRPC runtime for the Worker V2 protocol with optional TLS (and
//! optional mutual TLS) over TCP loopback.
//!
//! * [`BrainGrpcServer`] implements the generated `WorkerV2` service: the bidi
//!   `Attach` stream plus the three unary RPCs, backed by a shared
//!   [`crate::routing::BrainState`] and [`crate::artifact_upload::ArtifactUploadStore`].
//!   Its cloneable [`BrainGrpcHandle`] lets an embedding Brain enqueue, cancel,
//!   inspect and await jobs and artifacts without knowing about tonic.
//! * [`WorkerGrpcRunner`] connects with the generated `WorkerV2Client`, performs
//!   the Hello/RegisterAck handshake, heartbeats, and drives an existing
//!   [`crate::worker_session::WorkerSession`] with a real
//!   [`crate::process_supervisor::OsProcessSupervisor`] so dispatched commands
//!   are actually executed and reported back.
//!
//! ## What this runtime is, and is not
//!
//! This is a pragmatic vertical slice, **not** the production Brain. The
//! default [`BrainGrpcServer::new`] runtime is in-memory; the optional durable
//! runtime is [`BrainGrpcServer::open`] / [`BrainGrpcServer::open_durable`]
//! with [`BrainGrpcConfig::with_state_path`].
//!
//! ## Durable mode (opt-in SQLite)
//!
//! * With a state path, routing state (queued `JobSpec`s, FIFO order, attempt
//!   lifecycle, terminal outcomes), SHA-256 credential/pairing verifiers, the
//!   consumed-pairing set, the fence epoch, the auto-assigned worker counter
//!   and finalized artifacts (metadata + exact bytes) live in a SQLite database
//!   at that path (WAL, `synchronous = FULL`, schema `PRAGMA user_version = 1`).
//!   Every mutation is committed in one transaction before the in-memory state
//!   is advanced or any frame is sent; if the commit fails, no frame is sent and
//!   the live state is unchanged. Plaintext pairing codes and credentials are
//!   never written to the database.
//! * Reopening the same path bumps and persists the fence epoch, reloads
//!   credentials, artifacts and terminal outcomes, and applies conservative
//!   recovery: only attempts persisted as `Queued` are dispatchable again (they
//!   are re-keyed to the new epoch and keep their FIFO position). Attempts
//!   persisted as `Dispatched`, `Accepted`, `StartCommitted` or `Running` may
//!   have had `JobStart` handed to the transport at crash time, so they are
//!   restored as terminal `Unknown` with reason `BrainEpochSuperseded` and are
//!   never auto-dispatched again. Workers are offline until they reconnect with
//!   a persisted credential. One live Brain server per database file is assumed
//!   (no cross-process lease).
//! * Without a state path everything (routing state, registrations, credential
//!   verifiers, pairing codes, heartbeat monitors, artifacts) lives in process
//!   memory and is lost on restart. `BrainGrpcServer::new` rejects a config
//!   carrying a state path instead of silently dropping durability.
//! * Transport is plaintext `http://` by default (loopback tests use plaintext
//!   TCP on `127.0.0.1`). TLS is opt-in: [`BrainGrpcConfig::with_tls`] or
//!   [`BrainGrpcConfig::with_mtls`] on the Brain, and
//!   [`WorkerGrpcRunnerConfig::with_tls_ca_pem`] (plus
//!   [`WorkerGrpcRunnerConfig::with_tls_domain`] and
//!   [`WorkerGrpcRunnerConfig::with_tls_client_identity`]) on the Worker.
//!   The Worker verifies the Brain certificate against exactly the supplied CA
//!   and a hostname/IP SAN via rustls' standard verifier; certificate
//!   verification is never disabled. TLS material is in-memory PEM handed to
//!   tonic: there is no file loading, rotation, revocation, secret storage or
//!   production TLS policy here, and an `https://` URL without an explicit CA
//!   is rejected rather than falling back to system roots.
//! * Pairing codes are supplied to the embedder-side config. A consumed code
//!   mints a deterministic, domain-separated SHA-256 credential; this is **not**
//!   a CSPRNG. The Brain indexes credentials only by a domain-separated SHA-256
//!   verifier (in memory, and in SQLite in durable mode) and compares verifiers
//!   in constant time; pairing codes are stored as verifiers too. Production
//!   still needs OS randomness, expiry/revocation APIs and rate limiting.
//! * The Brain does not run a liveness timer that marks workers offline, does
//!   not enforce job deadlines or attempt timeouts, and does not retry jobs on
//!   its own. The worker runner enforces neither `timeout_ms` nor
//!   `deadline_unix_ms`.
//! * One live stream per worker id. A second connection is rejected with
//!   `ALREADY_CONNECTED`; there is no takeover.
//! * Worker-side reconnect is opt-in: [`WorkerGrpcRunner::connect`] +
//!   [`WorkerGrpcRunner::run`] remain single-attempt/single-connection, while
//!   [`WorkerGrpcRunnerConfig::with_reconnect`] +
//!   [`WorkerGrpcRunner::run_reconnecting`] retry retryable connect/transport
//!   failures on the same `brain_url` with bounded exponential backoff (no
//!   jitter, no address discovery/failover). After the first successful pairing
//!   the loop reconnects only with the retained credential and never replays
//!   the consumed pairing code. Local shutdown cancels connect, backoff sleep
//!   and an attached cycle promptly. See [`WorkerReconnectPolicy`].
//! * Worker-side artifact upload is not implemented. Brain-side artifact frames
//!   are verified and bounded by [`crate::artifact_upload::ArtifactLimits`].
//!   In durable mode a *finished* artifact is committed before
//!   `ArtifactUploadComplete` is sent and survives restarts; an upload that was
//!   still in progress at crash time is volatile and must be retried by the
//!   Worker (`UNKNOWN_UPLOAD`).
//! * `JobResult` payloads come from a [`JobResultHandler`] fed with OS process
//!   exit evidence; stdout/stderr are not captured or uploaded.
//! * `WorkerGrpcRunner::run` polls the real process with a short async ticker
//!   (natural exit is observed with `OsProcessSupervisor::try_wait`); it never
//!   blocks a worker thread while waiting for exit. Exit *confirmation* for
//!   cancel/shutdown uses the supervisor's bounded blocking API inline.
//!
//! Orphan recovery beyond best-effort startup cleanup of stale cgroup scopes,
//! cgroup controller/resource limits, a dedicated low-privilege job account, a
//! job allow-list/tool layer, HTTP/Web/auth, reconnect jitter, DNS
//! refresh/address discovery, Brain failover, TLS certificate persistence and
//! multi-process high availability are out of scope. Linux execution uses
//! `OsProcessSupervisor`'s cgroup v2 mode only when a delegated root is usable;
//! otherwise it honestly falls back to process-group isolation (not cgroup
//! isolation). Inspect `OsProcessSupervisor::isolation_mode()`.

use std::time::{SystemTime, UNIX_EPOCH};

use thiserror::Error;

#[path = "grpc_brain.rs"]
mod brain;
#[path = "grpc_tls.rs"]
pub(crate) mod tls;
#[path = "grpc_worker.rs"]
mod worker;

pub use brain::{
    BrainGrpcConfig, BrainGrpcHandle, BrainGrpcServer, BrainTlsConfig, WaitError, WorkerPresence,
};
pub use worker::{
    ExitStatusHandler, JobOutcome, JobResultHandler, ProcessExitInfo, WorkerAuth, WorkerGrpcRunner,
    WorkerGrpcRunnerConfig, WorkerReconnectCycle, WorkerReconnectCycleEnd, WorkerReconnectError,
    WorkerReconnectPolicy, WorkerReconnectReport, WorkerRunExit, WorkerRunReport,
};

use crate::artifact_upload::ArtifactError;
use crate::heartbeat::HeartbeatError;
use crate::routing::RoutingError;
use crate::worker_session::{SessionError, SupervisorError};

/// Wire protocol version implemented by both sides of this runtime
/// (`proto/worker_v2.proto`).
pub const WORKER_V2_PROTOCOL_VERSION: u32 = 2;

/// Maximum number of buffered outbound frames per stream direction before a
/// sender is back-pressured.
pub(crate) const OUTBOUND_CHANNEL_CAPACITY: usize = 64;

/// Wall-clock milliseconds since the Unix epoch, saturating at `u64::MAX`.
pub(crate) fn unix_ms_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Stable machine-readable code attached to an `ArtifactUploadError` frame.
pub(crate) fn artifact_error_code(error: &ArtifactError) -> &'static str {
    match error {
        ArtifactError::InvalidArgument(_) => "INVALID_ARGUMENT",
        ArtifactError::DuplicateUpload(_) => "DUPLICATE_UPLOAD",
        ArtifactError::UnknownUpload(_) => "UNKNOWN_UPLOAD",
        ArtifactError::DuplicateArtifact(_) => "DUPLICATE_ARTIFACT",
        ArtifactError::TooManyUploads { .. } => "TOO_MANY_UPLOADS",
        ArtifactError::ArtifactTooLarge { .. } => "ARTIFACT_TOO_LARGE",
        ArtifactError::ChunkTooLarge { .. } => "CHUNK_TOO_LARGE",
        ArtifactError::EmptyChunk => "EMPTY_CHUNK",
        ArtifactError::InvalidDigest(_) => "INVALID_DIGEST",
        ArtifactError::ChunkGap { .. } => "CHUNK_GAP",
        ArtifactError::DuplicateChunk { .. } | ArtifactError::ExceedsDeclaredSize { .. } => {
            "CHUNK_OFFSET_REJECTED"
        }
        ArtifactError::Incomplete { .. } => "INCOMPLETE",
        ArtifactError::DigestMismatch { .. } => "DIGEST_MISMATCH",
        ArtifactError::SizeMismatch { .. } => "SIZE_MISMATCH",
    }
}

/// Errors produced by the Brain gRPC service, the Worker runner or the shared
/// helpers.
#[derive(Debug, Error)]
pub enum WorkerGrpcError {
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("gRPC transport error: {0}")]
    Transport(#[from] tonic::transport::Error),
    #[error("gRPC status: {0}")]
    Status(Box<tonic::Status>),
    #[error("protocol violation: {0}")]
    Protocol(String),
    #[error("brain rejected registration or a frame: {code}: {message}")]
    BrainRejected { code: String, message: String },
    #[error("brain closed the stream")]
    StreamClosed,
    #[error("timed out during {0} while talking to the brain")]
    HandshakeTimeout(&'static str),
    #[error("worker session error: {0}")]
    Session(#[from] SessionError),
    #[error("heartbeat error: {0}")]
    Heartbeat(#[from] HeartbeatError),
    #[error("routing error: {0}")]
    Routing(#[from] RoutingError),
    #[error("artifact error: {0}")]
    Artifact(#[from] ArtifactError),
    #[error("process supervisor error: {0}")]
    Supervisor(#[from] SupervisorError),
    #[error("worker {worker_id:?} is not connected")]
    WorkerOffline { worker_id: String },
    #[error("the worker connection is closing; the frame was not sent")]
    SendFailed,
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("durable state error: {0}")]
    Persistence(String),
}

impl From<tonic::Status> for WorkerGrpcError {
    fn from(status: tonic::Status) -> Self {
        // Boxed so the error enum stays small; tonic::Status itself is large.
        Self::Status(Box::new(status))
    }
}
