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
//! This is a pragmatic in-memory vertical slice, **not** the production Brain:
//!
//! * Everything (routing state, registrations, credentials, pairing codes,
//!   heartbeat monitors, artifacts) lives in process memory and is lost on
//!   restart. There is no SQLite, no durable attempt log, no restart recovery.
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
//! * Pairing codes are supplied in-memory by the embedder. A consumed code
//!   mints a deterministic, domain-separated SHA-256 credential; this is **not**
//!   a CSPRNG and the Brain stores the credential in memory as an index key.
//!   Production needs OS randomness, hashed credentials, expiry/revocation APIs
//!   and rate limiting.
//! * The Brain does not run a liveness timer that marks workers offline, does
//!   not enforce job deadlines or attempt timeouts, and does not retry or
//!   auto-reconnect workers. The worker runner enforces neither `timeout_ms` nor
//!   `deadline_unix_ms`.
//! * One live stream per worker id. A second connection is rejected with
//!   `ALREADY_CONNECTED`; there is no takeover. There is no client reconnect
//!   backoff loop (reconnect by calling [`WorkerGrpcRunner::connect`] again).
//! * Worker-side artifact upload is not implemented. Brain-side artifact frames
//!   are handled and verified in memory and are bounded by
//!   [`crate::artifact_upload::ArtifactLimits`].
//! * `JobResult` payloads come from a [`JobResultHandler`] fed with OS process
//!   exit evidence; stdout/stderr are not captured or uploaded.
//! * `WorkerGrpcRunner::run` polls the real process with a short async ticker
//!   (natural exit is observed with `OsProcessSupervisor::try_wait`); it never
//!   blocks a worker thread while waiting for exit. Exit *confirmation* for
//!   cancel/shutdown uses the supervisor's bounded blocking API inline.
//!
//! Linux cgroup v2, orphan recovery, a job allow-list/tool layer and HTTP/Web/auth
//! are out of scope. Linux execution uses the existing Unix process-group
//! fallback.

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
    WorkerGrpcRunnerConfig, WorkerRunExit, WorkerRunReport,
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
}

impl From<tonic::Status> for WorkerGrpcError {
    fn from(status: tonic::Status) -> Self {
        // Boxed so the error enum stays small; tonic::Status itself is large.
        Self::Status(Box::new(status))
    }
}
