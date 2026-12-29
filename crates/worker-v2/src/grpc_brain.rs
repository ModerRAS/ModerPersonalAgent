//! Brain-side tonic `WorkerV2` service over a `BrainState` and
//! `ArtifactUploadStore`.
//!
//! [`BrainGrpcServer::new`] keeps everything in memory (the default).
//! [`BrainGrpcServer::open`] / [`BrainGrpcServer::open_durable`] back the same
//! runtime with an optional SQLite durable store (see
//! [`BrainGrpcConfig::with_state_path`]): credentials and pairing codes are
//! stored as SHA-256 verifiers, routing state is committed before frames are
//! sent, and reopening the same path performs conservative restart recovery.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch, Mutex, RwLock};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_stream::Stream;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

use crate::artifact_upload::{ArtifactLimits, ArtifactUploadStore, StoredArtifact};
use crate::grpc::{artifact_error_code, unix_ms_now, WorkerGrpcError, WORKER_V2_PROTOCOL_VERSION};
use crate::heartbeat::{HeartbeatConfig, HeartbeatError, HeartbeatMonitor};
use crate::job_result_resolution::{
    resolve_retained_job_result, JobResultResolutionError, ResolvedJobResult,
};
use crate::pb;
use crate::pb::worker_v2_server::{WorkerV2, WorkerV2Server};
use crate::persistence::{constant_time_eq, credential_digest, pairing_code_digest, DurableStore};
use crate::routing::{
    AttemptRecord, AttemptState, BrainState, JobResultRecord, JobSpec, RoutingError, WorkerSnapshot,
};

type OutboundTx = mpsc::Sender<Result<pb::BrainMessage, Status>>;
type BoxStream<T> = Pin<Box<dyn Stream<Item = T> + Send + 'static>>;

/// Error returned by [`BrainGrpcHandle::wait_for_terminal`] and
/// [`BrainGrpcHandle::wait_for_state`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum WaitError {
    #[error("unknown job {0:?}")]
    NotFound(String),
    #[error("job {job_id:?} did not reach {target} within {timeout_ms} ms")]
    Timeout {
        job_id: String,
        target: String,
        timeout_ms: u64,
    },
}

/// Read-only view of one connected Worker, including the Brain-side heartbeat
/// monitor state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerPresence {
    pub worker_id: String,
    pub instance_id: String,
    /// Brain-local connection number (monotonic, never reused).
    pub connection_generation: u64,
    pub registered_at_ms: u64,
    /// Heartbeat configuration the Worker has acknowledged.
    pub heartbeat_config: HeartbeatConfig,
    /// Configuration advertised but not yet acknowledged, if any.
    pub pending_heartbeat_config: Option<HeartbeatConfig>,
    pub last_seen_ms: u64,
    pub heartbeats_received: u64,
    pub config_acks_received: u64,
}

/// Configuration of the in-memory Brain gRPC service.
///
/// Build it with the chained methods; [`BrainGrpcServer::new`] validates it.
/// The default transport is plaintext; [`Self::with_tls`] enables TLS and
/// [`Self::with_mtls`] enables mutual TLS.
#[derive(Debug, Clone)]
pub struct BrainGrpcConfig {
    brain_version: String,
    protocol_version: u32,
    heartbeat: HeartbeatConfig,
    artifact_limits: ArtifactLimits,
    /// pairing code -> explicitly assigned worker id (`None` means auto-assign).
    pairing_codes: HashMap<String, Option<String>>,
    /// long-lived credential -> worker id.
    credentials: HashMap<String, String>,
    /// Optional SQLite path for the durable runtime. `None` keeps the
    /// in-memory behavior of [`BrainGrpcServer::new`].
    state_path: Option<PathBuf>,
    tls: Option<BrainTlsConfig>,
}

/// In-memory server TLS material for a [`BrainGrpcServer`].
///
/// Holds the server certificate chain and private key, plus an optional client
/// CA for mutual TLS. Material stays in this process's memory and is never
/// logged: the `Debug` implementation redacts the private key. Use
/// [`BrainGrpcConfig::with_tls`], [`BrainGrpcConfig::with_mtls`] or
/// [`BrainGrpcConfig::with_tls_config`] to install one.
#[derive(Clone)]
pub struct BrainTlsConfig {
    identity_cert_pem: Vec<u8>,
    identity_key_pem: Vec<u8>,
    client_ca_pem: Option<Vec<u8>>,
}

impl std::fmt::Debug for BrainTlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BrainTlsConfig")
            .field("identity_cert_pem_bytes", &self.identity_cert_pem.len())
            .field("identity_key_pem", &"<redacted>")
            .field(
                "client_ca_pem_bytes",
                &self.client_ca_pem.as_ref().map(Vec::len),
            )
            .finish()
    }
}

impl BrainTlsConfig {
    /// Server certificate chain (leaf first) and matching private key, both
    /// PEM in memory.
    pub fn new(identity_cert_pem: impl AsRef<[u8]>, identity_key_pem: impl AsRef<[u8]>) -> Self {
        Self {
            identity_cert_pem: identity_cert_pem.as_ref().to_vec(),
            identity_key_pem: identity_key_pem.as_ref().to_vec(),
            client_ca_pem: None,
        }
    }

    /// Require every Worker to present a certificate chain signed by this CA
    /// (PEM, one or more certificates). Client certificates become mandatory.
    pub fn with_client_ca_pem(mut self, client_ca_pem: impl AsRef<[u8]>) -> Self {
        self.client_ca_pem = Some(client_ca_pem.as_ref().to_vec());
        self
    }
}

impl Default for BrainGrpcConfig {
    fn default() -> Self {
        Self {
            brain_version: env!("CARGO_PKG_VERSION").to_owned(),
            protocol_version: WORKER_V2_PROTOCOL_VERSION,
            heartbeat: HeartbeatConfig::legacy(),
            artifact_limits: ArtifactLimits::default(),
            pairing_codes: HashMap::new(),
            credentials: HashMap::new(),
            state_path: None,
            tls: None,
        }
    }
}

impl BrainGrpcConfig {
    /// Defaults: protocol version 2, legacy heartbeat (v0, 15 s / 45 s), default
    /// artifact limits, no pairing codes and no credentials.
    pub fn new() -> Self {
        Self::default()
    }

    /// Value returned as `RegisterAck.brain_version` (informational).
    pub fn with_brain_version(mut self, version: impl Into<String>) -> Self {
        self.brain_version = version.into();
        self
    }

    /// Override the protocol version advertised in `RegisterAck`. The runtime
    /// only implements version 2; [`BrainGrpcServer::new`] rejects anything else.
    pub fn with_protocol_version(mut self, version: u32) -> Self {
        self.protocol_version = version;
        self
    }

    /// Heartbeat configuration advertised in `RegisterAck` and `HeartbeatAck`.
    /// With a version greater than zero the Brain starts from the legacy
    /// baseline, announces this config as pending and only treats it as
    /// confirmed after the Worker's `HeartbeatConfigAck`. Version 0 is reserved
    /// for the legacy defaults. Invalid values are rejected by
    /// [`BrainGrpcServer::new`].
    pub fn with_heartbeat_config(mut self, config: HeartbeatConfig) -> Self {
        self.heartbeat = config;
        self
    }

    /// Resource bounds for the in-memory artifact store.
    pub fn with_artifact_limits(mut self, limits: ArtifactLimits) -> Self {
        self.artifact_limits = limits;
        self
    }

    /// Register a single-use pairing code. An empty `assigned_worker_id` lets
    /// the Brain assign `worker-<n>`; a non-empty one binds the code to that id.
    /// Codes are supplied by the embedder (in-memory only); no expiry or rate
    /// limiting is applied here.
    pub fn with_pairing_code(
        mut self,
        code: impl Into<String>,
        assigned_worker_id: impl Into<String>,
    ) -> Self {
        let assigned = assigned_worker_id.into();
        self.pairing_codes.insert(
            code.into(),
            if assigned.trim().is_empty() {
                None
            } else {
                Some(assigned)
            },
        );
        self
    }

    /// Pre-provision a long-lived credential for an existing Worker.
    pub fn with_worker_credential(
        mut self,
        worker_id: impl Into<String>,
        credential: impl Into<String>,
    ) -> Self {
        self.credentials.insert(credential.into(), worker_id.into());
        self
    }

    /// Opt into the durable SQLite-backed runtime stored at `path`.
    ///
    /// A config carrying a state path is accepted only by
    /// [`BrainGrpcServer::open`] or [`BrainGrpcServer::open_durable`] (both
    /// async). [`BrainGrpcServer::new`] rejects it instead of silently dropping
    /// durability. Pairing codes and credentials stay in the config as
    /// plaintext inputs; only domain-separated SHA-256 verifiers are written to
    /// the database. Reopening the same path bumps and persists the fence
    /// epoch, restores queued work and turns any attempt whose start may have
    /// been sent into terminal `Unknown` (see
    /// [`crate::routing::BrainState::recover_after_restart`]).
    ///
    /// The parent directory is created on open. One live Brain server per
    /// database file is assumed; there is no cross-process lease.
    pub fn with_state_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.state_path = Some(path.into());
        self
    }

    /// The configured durable state path, if any.
    pub fn state_path(&self) -> Option<&Path> {
        self.state_path.as_deref()
    }

    /// Enable TLS with an in-memory server certificate chain and matching
    /// private key (both PEM). `identity_cert_pem` should contain the leaf
    /// certificate first, followed by any intermediates. Clients are not asked
    /// for a certificate; use [`Self::with_mtls`] to require one. Empty or
    /// malformed PEM is rejected by [`BrainGrpcServer::new`] before serving.
    ///
    /// Example:
    /// ```no_run
    /// # use personal_agent_worker_v2::grpc::BrainGrpcConfig;
    /// # fn example(cert_pem: &str, key_pem: &str) {
    /// let config = BrainGrpcConfig::new().with_tls(cert_pem, key_pem);
    /// # let _ = config;
    /// # }
    /// ```
    pub fn with_tls(
        mut self,
        identity_cert_pem: impl AsRef<[u8]>,
        identity_key_pem: impl AsRef<[u8]>,
    ) -> Self {
        self.tls = Some(BrainTlsConfig::new(identity_cert_pem, identity_key_pem));
        self
    }

    /// Enable mutual TLS: like [`Self::with_tls`], and additionally require
    /// every Worker to present a certificate chain signed by `client_ca_pem`
    /// (PEM). Tonic's rustls acceptor verifies the client certificate; clients
    /// without one (or signed by another CA) fail the TLS handshake before any
    /// gRPC frame is exchanged. Empty or malformed PEM is rejected by
    /// [`BrainGrpcServer::new`].
    pub fn with_mtls(
        mut self,
        identity_cert_pem: impl AsRef<[u8]>,
        identity_key_pem: impl AsRef<[u8]>,
        client_ca_pem: impl AsRef<[u8]>,
    ) -> Self {
        self.tls = Some(
            BrainTlsConfig::new(identity_cert_pem, identity_key_pem)
                .with_client_ca_pem(client_ca_pem),
        );
        self
    }

    /// Install a prebuilt [`BrainTlsConfig`] (also useful to combine a server
    /// identity with an optional client CA).
    pub fn with_tls_config(mut self, tls: BrainTlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    fn validate(&self) -> Result<(), WorkerGrpcError> {
        if self.protocol_version != WORKER_V2_PROTOCOL_VERSION {
            return Err(WorkerGrpcError::InvalidConfig(format!(
                "this runtime implements Worker V2 protocol version {WORKER_V2_PROTOCOL_VERSION}, got {}",
                self.protocol_version
            )));
        }
        if self.brain_version.trim().is_empty() {
            return Err(WorkerGrpcError::InvalidConfig(
                "brain_version must be non-empty".to_owned(),
            ));
        }
        HeartbeatConfig::new(
            self.heartbeat.version,
            self.heartbeat.interval_ms,
            self.heartbeat.offline_timeout_ms,
        )
        .map_err(|error| WorkerGrpcError::InvalidConfig(error.to_string()))?;
        if self.heartbeat.version == 0 && self.heartbeat != HeartbeatConfig::legacy() {
            return Err(WorkerGrpcError::InvalidConfig(
                "heartbeat version 0 is reserved for the legacy defaults (15000 ms / 45000 ms); use a positive version for new thresholds"
                    .to_owned(),
            ));
        }
        for (code, worker_id) in &self.pairing_codes {
            if code.trim().is_empty() {
                return Err(WorkerGrpcError::InvalidConfig(
                    "pairing codes must be non-empty".to_owned(),
                ));
            }
            if let Some(worker_id) = worker_id {
                if worker_id.trim().is_empty() {
                    return Err(WorkerGrpcError::InvalidConfig(
                        "an explicitly assigned pairing worker_id must not be whitespace"
                            .to_owned(),
                    ));
                }
            }
        }
        for (credential, worker_id) in &self.credentials {
            if credential.trim().is_empty() || worker_id.trim().is_empty() {
                return Err(WorkerGrpcError::InvalidConfig(
                    "credentials and their worker_ids must be non-empty".to_owned(),
                ));
            }
        }
        if let Some(tls) = &self.tls {
            crate::grpc::tls::validate_cert_pem(
                &tls.identity_cert_pem,
                "server TLS certificate chain",
            )?;
            crate::grpc::tls::validate_key_pem(&tls.identity_key_pem, "server TLS private key")?;
            if let Some(client_ca_pem) = &tls.client_ca_pem {
                crate::grpc::tls::validate_cert_pem(client_ca_pem, "client CA certificate")?;
            }
        }
        Ok(())
    }
}

/// A rejection while authenticating/registering or applying a config ACK.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Rejection {
    IncompatibleProtocol { got: u32, expected: u32 },
    InvalidHello(String),
    Unauthenticated(String),
    AlreadyConnected(String),
    Heartbeat(HeartbeatError),
    Internal(String),
}

impl Rejection {
    fn code(&self) -> &'static str {
        match self {
            Rejection::IncompatibleProtocol { .. } => "INCOMPATIBLE_PROTOCOL",
            Rejection::InvalidHello(_) => "INVALID_HELLO",
            Rejection::Unauthenticated(_) => "UNAUTHENTICATED",
            Rejection::AlreadyConnected(_) => "ALREADY_CONNECTED",
            Rejection::Heartbeat(_) => "HEARTBEAT_CONFIG_REJECTED",
            Rejection::Internal(_) => "INTERNAL",
        }
    }

    fn message(&self) -> String {
        match self {
            Rejection::IncompatibleProtocol { got, expected } => format!(
                "unsupported protocol version {got}; this Brain implements version {expected}"
            ),
            Rejection::InvalidHello(message)
            | Rejection::Unauthenticated(message)
            | Rejection::AlreadyConnected(message)
            | Rejection::Internal(message) => message.clone(),
            Rejection::Heartbeat(error) => error.to_string(),
        }
    }

    fn into_status(self) -> Status {
        match self {
            Rejection::IncompatibleProtocol { .. } | Rejection::Heartbeat(_) => {
                Status::failed_precondition(self.message())
            }
            Rejection::InvalidHello(_) => Status::invalid_argument(self.message()),
            Rejection::Unauthenticated(_) => Status::unauthenticated(self.message()),
            Rejection::AlreadyConnected(_) => Status::already_exists(self.message()),
            Rejection::Internal(_) => Status::internal(self.message()),
        }
    }
}

struct PairingEntry {
    assigned_worker_id: Option<String>,
}

struct AuthOutcome {
    worker_id: String,
    instance_id: String,
    new_credential: Option<String>,
}

#[derive(Debug, Clone)]
struct ConnIdentity {
    worker_id: String,
    instance_id: String,
    connection_id: u64,
}

struct LiveSession {
    connection_id: u64,
    instance_id: String,
    outbound: OutboundTx,
    monitor: HeartbeatMonitor,
    registered_at_ms: u64,
    heartbeats_received: u64,
    config_acks_received: u64,
}

struct Shared {
    fence_epoch: u64,
    config: BrainGrpcConfig,
    state: Arc<Mutex<BrainState>>,
    artifacts: Arc<Mutex<ArtifactUploadStore>>,
    /// Present only for the durable runtime opened by `BrainGrpcServer::open`.
    store: Option<Arc<DurableStore>>,
    /// upload_id -> owning worker_id (set on a successful Begin).
    upload_owners: Mutex<HashMap<String, String>>,
    pairings: Mutex<HashMap<String, PairingEntry>>,
    /// SHA-256 credential verifier -> worker_id.
    credentials: RwLock<HashMap<String, String>>,
    /// worker_id -> instance_id of the most recent successful registration.
    registered: RwLock<HashMap<String, String>>,
    sessions: Mutex<HashMap<String, LiveSession>>,
    next_connection_id: AtomicU64,
    next_auto_worker_id: AtomicU64,
    shutdown: watch::Sender<bool>,
}

/// Brain-side tonic service. Cheap to construct; clone the handle before
/// moving the server into [`BrainGrpcServer::serve_listener`].
#[derive(Clone)]
pub struct BrainGrpcServer {
    shared: Arc<Shared>,
}

/// Cloneable embedding API for a running (or not yet started)
/// [`BrainGrpcServer`]. All state is behind the same shared `BrainState` and
/// artifact store the gRPC service uses.
#[derive(Clone)]
pub struct BrainGrpcHandle {
    shared: Arc<Shared>,
}

impl BrainGrpcServer {
    /// Build the service over `state` (its `fence_epoch` is used for every
    /// registration and heartbeat) and validate `config`. This constructor is
    /// purely in-memory: a config carrying [`BrainGrpcConfig::with_state_path`]
    /// is rejected with [`WorkerGrpcError::InvalidConfig`] so durability is
    /// never silently dropped. Use [`Self::open`] / [`Self::open_durable`] for
    /// the SQLite-backed runtime.
    pub fn new(state: BrainState, config: BrainGrpcConfig) -> Result<Self, WorkerGrpcError> {
        if config.state_path.is_some() {
            return Err(WorkerGrpcError::InvalidConfig(
                "BrainGrpcConfig::with_state_path requires the async BrainGrpcServer::open or BrainGrpcServer::open_durable constructor; BrainGrpcServer::new is in-memory only".to_owned(),
            ));
        }
        config.validate()?;
        let fence_epoch = state.fence_epoch();
        let artifacts = ArtifactUploadStore::new(config.artifact_limits)?;
        let pairings = config
            .pairing_codes
            .iter()
            .map(|(code, assigned)| {
                (
                    code.clone(),
                    PairingEntry {
                        assigned_worker_id: assigned.clone(),
                    },
                )
            })
            .collect();
        // Only SHA-256 verifiers are kept, in both the in-memory and durable
        // modes; the presented credential is hashed during authentication.
        let credentials = config
            .credentials
            .iter()
            .map(|(credential, worker_id)| (credential_digest(credential), worker_id.clone()))
            .collect();
        let (shutdown, _) = watch::channel(false);
        let shared = Arc::new(Shared {
            fence_epoch,
            credentials: RwLock::new(credentials),
            pairings: Mutex::new(pairings),
            state: Arc::new(Mutex::new(state)),
            artifacts: Arc::new(Mutex::new(artifacts)),
            store: None,
            upload_owners: Mutex::new(HashMap::new()),
            registered: RwLock::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            next_connection_id: AtomicU64::new(0),
            next_auto_worker_id: AtomicU64::new(0),
            shutdown,
            config,
        });
        Ok(Self { shared })
    }

    /// Open (creating it when absent) the SQLite-backed durable Brain at the
    /// path configured with [`BrainGrpcConfig::with_state_path`].
    ///
    /// This is the constructor for the restart-safe runtime: it creates or
    /// validates schema version 1 (WAL, synchronous = FULL), advances and
    /// persists the fence epoch, restores terminal outcomes, queued jobs and
    /// artifacts, and conservatively turns every attempt that may already have
    /// had its start sent into terminal `Unknown` (see
    /// [`crate::routing::BrainState::recover_after_restart`]). Workers are
    /// offline until they reconnect with a persisted credential. The default
    /// in-memory constructor [`Self::new`] is unchanged.
    ///
    /// Errors: [`WorkerGrpcError::InvalidConfig`] without a state path or with
    /// invalid config/TLS; [`WorkerGrpcError::Persistence`] for an unreadable,
    /// corrupt or foreign-version database, an inconsistent snapshot or an
    /// artifact failing its integrity check; [`WorkerGrpcError::Routing`] if the
    /// persisted fence epoch is exhausted.
    pub async fn open(config: BrainGrpcConfig) -> Result<Self, WorkerGrpcError> {
        config.validate()?;
        let Some(path) = config.state_path.clone() else {
            return Err(WorkerGrpcError::InvalidConfig(
                "BrainGrpcServer::open requires BrainGrpcConfig::with_state_path(...); use BrainGrpcServer::new for the in-memory runtime".to_owned(),
            ));
        };
        Self::open_durable(path, config).await
    }

    /// Like [`Self::open`], with the SQLite path passed explicitly (it replaces
    /// any path already in `config`). See [`Self::open`] for durability and
    /// recovery semantics.
    pub async fn open_durable(
        state_path: impl AsRef<Path>,
        mut config: BrainGrpcConfig,
    ) -> Result<Self, WorkerGrpcError> {
        config.state_path = Some(state_path.as_ref().to_path_buf());
        config.validate()?;
        let Some(path) = config.state_path.clone() else {
            return Err(WorkerGrpcError::InvalidConfig(
                "durable state path must not be empty".to_owned(),
            ));
        };
        let store = Arc::new(
            DurableStore::open(&path)
                .await
                .map_err(WorkerGrpcError::Persistence)?,
        );
        let persisted_epoch = store
            .persisted_fence_epoch()
            .await
            .map_err(WorkerGrpcError::Persistence)?;
        let mut state = match store
            .load_snapshot()
            .await
            .map_err(WorkerGrpcError::Persistence)?
        {
            Some(snapshot) => {
                if snapshot.fence_epoch != persisted_epoch {
                    return Err(WorkerGrpcError::Persistence(format!(
                        "durable state meta fence_epoch {persisted_epoch} disagrees with snapshot fence_epoch {}",
                        snapshot.fence_epoch
                    )));
                }
                BrainState::from_snapshot(snapshot).map_err(WorkerGrpcError::Persistence)?
            }
            None => BrainState::new(persisted_epoch),
        };
        // Conservative recovery: bump the epoch, keep only persisted Queued
        // attempts dispatchable (re-keyed to the new epoch), and turn anything
        // that may have had JobStart sent into terminal Unknown. The epoch bump
        // and recovered snapshot commit atomically before this server can
        // accept a connection.
        let fence_epoch = state.recover_after_restart()?;
        store
            .checkpoint_open(&state.export_snapshot())
            .await
            .map_err(WorkerGrpcError::Persistence)?;

        let mut artifacts = ArtifactUploadStore::new(config.artifact_limits)?;
        for stored in store
            .load_artifacts()
            .await
            .map_err(WorkerGrpcError::Persistence)?
        {
            artifacts.restore_stored(stored).map_err(|error| {
                WorkerGrpcError::Persistence(format!(
                    "persisted artifact rejected on open: {error}"
                ))
            })?;
        }

        // Pairing codes and pre-provisioned credentials enter as plaintext
        // inputs only; the database and the in-memory indexes keep SHA-256
        // verifiers.
        let config_credentials: Vec<(String, String)> = config
            .credentials
            .iter()
            .map(|(credential, worker_id)| (credential_digest(credential), worker_id.clone()))
            .collect();
        let config_pairings: Vec<(String, Option<String>)> = config
            .pairing_codes
            .iter()
            .map(|(code, assigned)| (pairing_code_digest(code), assigned.clone()))
            .collect();
        store
            .seed_config(&config_credentials, &config_pairings)
            .await
            .map_err(WorkerGrpcError::Persistence)?;
        let credentials: HashMap<String, String> = store
            .load_credentials()
            .await
            .map_err(WorkerGrpcError::Persistence)?
            .into_iter()
            .collect();
        let persisted_pairings = store
            .load_pairings()
            .await
            .map_err(WorkerGrpcError::Persistence)?;
        // Only raw pairing codes from the current config whose persisted
        // verifier is still unconsumed are live; a consumed code stays consumed
        // across restarts even if the embedder configures it again.
        let mut pairings = HashMap::new();
        for code in config.pairing_codes.keys() {
            let hash = pairing_code_digest(code);
            if let Some(row) = persisted_pairings.iter().find(|row| row.code_hash == hash) {
                if !row.consumed {
                    pairings.insert(
                        code.clone(),
                        PairingEntry {
                            assigned_worker_id: row.assigned_worker_id.clone(),
                        },
                    );
                }
            }
        }
        let next_auto_worker_id = store
            .load_next_auto_worker_id()
            .await
            .map_err(WorkerGrpcError::Persistence)?;
        let (shutdown, _) = watch::channel(false);
        let shared = Arc::new(Shared {
            fence_epoch,
            credentials: RwLock::new(credentials),
            pairings: Mutex::new(pairings),
            state: Arc::new(Mutex::new(state)),
            artifacts: Arc::new(Mutex::new(artifacts)),
            store: Some(store),
            upload_owners: Mutex::new(HashMap::new()),
            registered: RwLock::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            next_connection_id: AtomicU64::new(0),
            next_auto_worker_id: AtomicU64::new(next_auto_worker_id),
            shutdown,
            config,
        });
        Ok(Self { shared })
    }

    /// Handle sharing this server's state; cloning it is cheap.
    pub fn handle(&self) -> BrainGrpcHandle {
        BrainGrpcHandle {
            shared: self.shared.clone(),
        }
    }

    /// Shared routing state. Useful for embedding code that needs to inspect or
    /// drive it directly; protocol-level mutation should go through the handle.
    pub fn state(&self) -> Arc<Mutex<BrainState>> {
        self.shared.state.clone()
    }

    /// Shared in-memory artifact store.
    pub fn artifacts(&self) -> Arc<Mutex<ArtifactUploadStore>> {
        self.shared.artifacts.clone()
    }

    /// Serve on an already-bound listener until `shutdown` resolves. With a TLS
    /// config from [`BrainGrpcConfig::with_tls`] / [`Self::with_mtls`] the
    /// listener speaks TLS (HTTP/2 over TLS, ALPN `h2`); otherwise it is
    /// plaintext HTTP/2. On shutdown, connected workers receive a
    /// `SERVER_SHUTTING_DOWN` error frame and their streams are closed; the
    /// future returns after tonic has drained. TLS material was already
    /// validated by [`BrainGrpcServer::new`]; a builder error that still occurs
    /// is returned as [`WorkerGrpcError::InvalidConfig`] before accepting any
    /// connection.
    pub async fn serve_listener<F>(
        self,
        listener: TcpListener,
        shutdown: F,
    ) -> Result<(), WorkerGrpcError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let shared = self.shared.clone();
        let mut builder = Server::builder();
        if let Some(tls) = shared.config.tls.as_ref() {
            let server_tls = crate::grpc::tls::server_tls_config(
                &tls.identity_cert_pem,
                &tls.identity_key_pem,
                tls.client_ca_pem.as_deref(),
            )?;
            builder = builder.tls_config(server_tls).map_err(|error| {
                WorkerGrpcError::InvalidConfig(format!("invalid TLS configuration: {error}"))
            })?;
        }
        builder
            .add_service(WorkerV2Server::new(self))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                shutdown.await;
                shared.close_all_sessions().await;
            })
            .await?;
        Ok(())
    }

    /// Bind `addr` and serve until `shutdown` resolves. Use `127.0.0.1:0` in
    /// tests only through [`BrainGrpcServer::serve_listener`], which exposes the
    /// bound port via the listener.
    pub async fn serve<F>(
        self,
        addr: std::net::SocketAddr,
        shutdown: F,
    ) -> Result<(), WorkerGrpcError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind(addr).await?;
        self.serve_listener(listener, shutdown).await
    }
}

impl BrainGrpcHandle {
    /// Fence epoch of the backing `BrainState`.
    pub async fn fence_epoch(&self) -> u64 {
        self.shared.state.lock().await.fence_epoch()
    }

    /// Enqueue a job for an explicit target worker and, if that worker is
    /// connected and idle, immediately send its `JobDispatch`.
    ///
    /// On a durable server the `Queued` state is committed to SQLite before
    /// this returns (and before any `JobDispatch` frame is sent). A routing
    /// rejection arrives as [`WorkerGrpcError::Routing`]; a storage failure as
    /// [`WorkerGrpcError::Persistence`], in which case neither memory nor disk
    /// was advanced.
    pub async fn enqueue_job(&self, spec: JobSpec) -> Result<AttemptRecord, WorkerGrpcError> {
        let record = {
            let mut state = self.shared.state.lock().await;
            self.shared
                .commit_state(&mut state, |candidate| candidate.enqueue(spec))
                .await?
        };
        self.shared
            .try_dispatch_next(&record.target_worker_id)
            .await;
        Ok(record)
    }

    /// Ask the Worker to cancel a running job. Returns `Ok(true)` when the
    /// `JobCancel` frame was handed to the worker's outbound queue. The attempt
    /// only becomes terminal `Cancelled` after the Worker confirms exit with
    /// `JobCancelled { exit_confirmed: true }`.
    pub async fn cancel_job(&self, job_id: &str, reason: &str) -> Result<bool, WorkerGrpcError> {
        let frame = {
            let mut state = self.shared.state.lock().await;
            self.shared
                .commit_state(&mut state, |candidate| {
                    let attempt = candidate
                        .attempt(job_id)
                        .cloned()
                        .ok_or_else(|| RoutingError::UnknownJob(job_id.to_owned()))?;
                    if let Some(outcome) = attempt.terminal {
                        return Err(RoutingError::AlreadyTerminal {
                            job_id: attempt.job_id,
                            outcome,
                        });
                    }
                    candidate.request_cancel(
                        &attempt.target_worker_id,
                        job_id,
                        &attempt.attempt_id,
                        attempt.fence_epoch,
                        reason,
                    )
                })
                .await?
        };
        let target_worker_id = frame.target_worker_id.clone();
        self.shared
            .send_to_worker(
                &target_worker_id,
                Self::message(pb::brain_message::Body::JobCancel(frame)),
            )
            .await?;
        Ok(true)
    }

    /// Current attempt record for `job_id` (latest attempt after requeues).
    pub async fn attempt(&self, job_id: &str) -> Option<AttemptRecord> {
        self.shared.state.lock().await.attempt(job_id).cloned()
    }

    /// Retained result of `job_id`, cloned out of the live or restored state.
    ///
    /// Returns `Some` only when this Brain accepted a natural completion and
    /// stored its `JobResult` payload. Unknown jobs, failed/cancelled/unknown
    /// attempts and legacy snapshots completed before results were retained
    /// return `None`. The result body is never logged here. Read-only: a
    /// duplicate or late worker frame can never alter the stored record.
    pub async fn job_result(&self, job_id: &str) -> Option<JobResultRecord> {
        self.shared
            .state
            .lock()
            .await
            .attempt(job_id)
            .and_then(|attempt| attempt.result.clone())
    }

    /// Resolve a retained result into a value safe for a consumer/tool bridge.
    ///
    /// Inline results are returned unchanged with their accepted provenance.
    /// Artifact results are returned only after the finalized object referenced
    /// by the retained record is present and agrees on artifact id, declared
    /// size, lowercase SHA-256 and owning Worker; its actual bytes are then
    /// re-hashed and compared with the retained digest. The returned `upload`
    /// provenance names the original upload job/attempt/fence/upload_id, which
    /// may legitimately differ from the consuming record when the same Worker
    /// reuses a verified artifact across attempts or Brain epochs.
    /// Unknown jobs and attempts without a retained completed result are distinct
    /// errors. No payload bytes or inline text are written to logs, and neither
    /// state nor the artifact store is modified. A missing/mismatched artifact
    /// stays a read-time error; this method never silently downgrades it to an
    /// inline or legacy result.
    pub async fn resolved_job_result(
        &self,
        job_id: &str,
    ) -> Result<ResolvedJobResult, JobResultResolutionError> {
        let attempt = self.shared.state.lock().await.attempt(job_id).cloned();
        let Some(attempt) = attempt else {
            return Err(JobResultResolutionError::UnknownJob {
                job_id: job_id.to_owned(),
            });
        };
        let Some(record) = attempt.result else {
            return Err(JobResultResolutionError::ResultNotRetained {
                job_id: job_id.to_owned(),
            });
        };
        let artifact = match &record.payload {
            crate::routing::JobResultPayload::InlineJson { .. } => None,
            crate::routing::JobResultPayload::Artifact { artifact_id, .. } => self
                .shared
                .artifacts
                .lock()
                .await
                .stored_artifact(artifact_id)
                .cloned(),
        };
        resolve_retained_job_result(record, artifact.as_ref())
    }

    /// FIFO and in-flight snapshot for one worker.
    pub async fn worker_snapshot(&self, worker_id: &str) -> WorkerSnapshot {
        self.shared.state.lock().await.worker_snapshot(worker_id)
    }

    /// A verified artifact published by the in-memory artifact store.
    pub async fn stored_artifact(&self, artifact_id: &str) -> Option<StoredArtifact> {
        self.shared
            .artifacts
            .lock()
            .await
            .stored_artifact(artifact_id)
            .cloned()
    }

    /// Worker ids with a live Attach session, sorted for determinism.
    pub async fn online_workers(&self) -> Vec<String> {
        let mut workers: Vec<String> = self.shared.sessions.lock().await.keys().cloned().collect();
        workers.sort();
        workers
    }

    /// Presence and Brain-side heartbeat state for a connected worker.
    pub async fn worker_presence(&self, worker_id: &str) -> Option<WorkerPresence> {
        let sessions = self.shared.sessions.lock().await;
        let session = sessions.get(worker_id)?;
        Some(WorkerPresence {
            worker_id: worker_id.to_owned(),
            instance_id: session.instance_id.clone(),
            connection_generation: session.connection_id,
            registered_at_ms: session.registered_at_ms,
            heartbeat_config: session.monitor.confirmed_config(),
            pending_heartbeat_config: session.monitor.pending_config(),
            last_seen_ms: session.monitor.last_seen_ms(),
            heartbeats_received: session.heartbeats_received,
            config_acks_received: session.config_acks_received,
        })
    }

    /// Wait (bounded) until `worker_id` has a live Attach session.
    pub async fn wait_until_online(&self, worker_id: &str, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.shared.sessions.lock().await.contains_key(worker_id) {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Wait (bounded) until the attempt is terminal (Completed, Failed,
    /// Cancelled or Unknown).
    pub async fn wait_for_terminal(
        &self,
        job_id: &str,
        timeout: Duration,
    ) -> Result<AttemptRecord, WaitError> {
        self.wait_for(job_id, timeout, "terminal", |record| {
            record.state.is_terminal()
        })
        .await
    }

    /// Wait (bounded) until the attempt reaches exactly `state`.
    pub async fn wait_for_state(
        &self,
        job_id: &str,
        state: AttemptState,
        timeout: Duration,
    ) -> Result<AttemptRecord, WaitError> {
        self.wait_for(job_id, timeout, &format!("{state:?}"), |record| {
            record.state == state
        })
        .await
    }

    async fn wait_for(
        &self,
        job_id: &str,
        timeout: Duration,
        target: &str,
        predicate: impl Fn(&AttemptRecord) -> bool,
    ) -> Result<AttemptRecord, WaitError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            match self.attempt(job_id).await {
                None => return Err(WaitError::NotFound(job_id.to_owned())),
                Some(record) if predicate(&record) => return Ok(record),
                Some(_) => {}
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(WaitError::Timeout {
                    job_id: job_id.to_owned(),
                    target: target.to_owned(),
                    timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                });
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn message(body: pb::brain_message::Body) -> pb::BrainMessage {
        pb::BrainMessage { body: Some(body) }
    }
}

#[tonic::async_trait]
impl WorkerV2 for BrainGrpcServer {
    async fn register(
        &self,
        request: Request<pb::Hello>,
    ) -> Result<Response<pb::RegisterAck>, Status> {
        let hello = request.into_inner();
        let auth = self
            .shared
            .authenticate(&hello)
            .await
            .map_err(Rejection::into_status)?;
        self.shared
            .registered
            .write()
            .await
            .insert(auth.worker_id.clone(), auth.instance_id.clone());
        Ok(Response::new(self.shared.register_ack(&auth)))
    }

    async fn send_heartbeat(
        &self,
        request: Request<pb::Heartbeat>,
    ) -> Result<Response<pb::HeartbeatAck>, Status> {
        self.shared
            .unary_heartbeat(request.into_inner())
            .await
            .map(Response::new)
            .map_err(Rejection::into_status)
    }

    async fn report_heartbeat_config_ack(
        &self,
        request: Request<pb::HeartbeatConfigAck>,
    ) -> Result<Response<pb::HeartbeatConfigAckResponse>, Status> {
        self.shared
            .unary_config_ack(request.into_inner())
            .await
            .map(Response::new)
            .map_err(Rejection::into_status)
    }

    type AttachStream = BoxStream<Result<pb::BrainMessage, Status>>;

    async fn attach(
        &self,
        request: Request<Streaming<pb::WorkerMessage>>,
    ) -> Result<Response<Self::AttachStream>, Status> {
        let inbound = request.into_inner();
        let (tx, rx) = mpsc::channel::<Result<pb::BrainMessage, Status>>(
            crate::grpc::OUTBOUND_CHANNEL_CAPACITY,
        );
        let shared = self.shared.clone();
        tokio::spawn(async move {
            let outcome = shared.connection_loop(inbound, tx.clone()).await;
            if let Err(status) = outcome {
                let _ = tx.send(Err(status)).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

impl Shared {
    /// Apply one routing mutation with durable-first ordering.
    ///
    /// In-memory mode: mutate the live state directly. Durable mode: apply the
    /// mutation to a detached candidate state, commit the candidate snapshot to
    /// SQLite (one transaction, WAL, synchronous = FULL), and only after that
    /// commit succeeds adopt the candidate as the live state. If the mutation or
    /// the commit fails, the live state is untouched and the caller must not
    /// send any frame that depends on the transition.
    async fn commit_state<T, F>(
        &self,
        state: &mut BrainState,
        mutate: F,
    ) -> Result<T, WorkerGrpcError>
    where
        F: FnOnce(&mut BrainState) -> Result<T, RoutingError>,
    {
        let Some(store) = self.store.as_ref() else {
            return Ok(mutate(state)?);
        };
        let mut candidate = BrainState::from_snapshot(state.export_snapshot())
            .map_err(WorkerGrpcError::Persistence)?;
        let outcome = mutate(&mut candidate)?;
        store
            .save_state(&candidate.export_snapshot())
            .await
            .map_err(WorkerGrpcError::Persistence)?;
        *state = candidate;
        Ok(outcome)
    }

    /// Resolve a presented long-lived credential against the stored SHA-256
    /// verifiers. Every verifier is compared in constant time without an early
    /// exit; the presented credential itself is never stored.
    async fn lookup_credential(&self, credential: &str) -> Option<String> {
        let digest = credential_digest(credential);
        let credentials = self.credentials.read().await;
        let mut owner: Option<String> = None;
        for (stored, worker_id) in credentials.iter() {
            if constant_time_eq(stored.as_bytes(), digest.as_bytes()) && owner.is_none() {
                owner = Some(worker_id.clone());
            }
        }
        owner
    }

    fn brain_message(body: pb::brain_message::Body) -> pb::BrainMessage {
        pb::BrainMessage { body: Some(body) }
    }

    async fn send_frame(tx: &OutboundTx, message: pb::BrainMessage) -> bool {
        tx.send(Ok(message)).await.is_ok()
    }

    async fn send_error(
        &self,
        tx: &OutboundTx,
        code: &str,
        message: impl Into<String>,
        fence_epoch: u64,
    ) -> bool {
        let frame = Self::brain_message(pb::brain_message::Body::Error(pb::Error {
            code: code.to_owned(),
            message: message.into(),
            retryable: false,
            fence_epoch,
            request_id: String::new(),
        }));
        Self::send_frame(tx, frame).await
    }

    async fn send_rejection(&self, tx: &OutboundTx, rejection: &Rejection) -> bool {
        self.send_error(tx, rejection.code(), rejection.message(), self.fence_epoch)
            .await
    }

    fn register_ack(&self, auth: &AuthOutcome) -> pb::RegisterAck {
        pb::RegisterAck {
            worker_id: auth.worker_id.clone(),
            credential: auth.new_credential.clone(),
            heartbeat_interval_ms: self.config.heartbeat.interval_ms,
            offline_timeout_ms: self.config.heartbeat.offline_timeout_ms,
            config_version: self.config.heartbeat.version,
            fence_epoch: self.fence_epoch,
            brain_version: self.config.brain_version.clone(),
            protocol_version: self.config.protocol_version,
        }
    }

    /// Validate a Hello for either the unary `Register` RPC or the first frame
    /// of an Attach stream. Pairing codes are consumed single-use here, after
    /// the duplicate-session check, and mint the long-lived credential.
    async fn authenticate(&self, hello: &pb::Hello) -> Result<AuthOutcome, Rejection> {
        if hello.protocol_version != self.config.protocol_version {
            return Err(Rejection::IncompatibleProtocol {
                got: hello.protocol_version,
                expected: self.config.protocol_version,
            });
        }
        if hello.instance_id.trim().is_empty() {
            return Err(Rejection::InvalidHello(
                "Hello.instance_id must be non-empty".to_owned(),
            ));
        }
        let Some(auth) = hello.auth.as_ref() else {
            return Err(Rejection::InvalidHello(
                "Hello must carry exactly one of pairing_code or credential".to_owned(),
            ));
        };
        match auth {
            pb::hello::Auth::PairingCode(code) => {
                if code.is_empty() {
                    return Err(Rejection::InvalidHello(
                        "Hello.pairing_code must be non-empty".to_owned(),
                    ));
                }
                let mut pairings = self.pairings.lock().await;
                let Some(entry) = pairings.get(code) else {
                    return Err(Rejection::Unauthenticated(
                        "pairing code is unknown, expired or already used".to_owned(),
                    ));
                };
                let worker_id = match entry.assigned_worker_id.clone() {
                    Some(assigned) => {
                        if !hello.worker_id.is_empty() && hello.worker_id != assigned {
                            return Err(Rejection::Unauthenticated(
                                "pairing code is not valid for the requested worker_id".to_owned(),
                            ));
                        }
                        assigned
                    }
                    None if !hello.worker_id.is_empty() => hello.worker_id.clone(),
                    None => format!(
                        "worker-{}",
                        self.next_auto_worker_id.fetch_add(1, Ordering::Relaxed) + 1
                    ),
                };
                if self.sessions.lock().await.contains_key(&worker_id) {
                    return Err(Rejection::AlreadyConnected(worker_id));
                }
                let credential = Self::mint_credential()?;
                let credential_hash = credential_digest(&credential);
                if let Some(store) = self.store.as_ref() {
                    // Durable mode: consume the pairing verifier and install the
                    // new credential verifier in one SQLite transaction BEFORE
                    // the credential is handed to the Worker or memory changes.
                    let consumed = store
                        .consume_pairing(
                            &pairing_code_digest(code),
                            &worker_id,
                            &credential_hash,
                            self.next_auto_worker_id.load(Ordering::Relaxed),
                        )
                        .await
                        .map_err(|error| {
                            Rejection::Internal(format!(
                                "durable pairing state unavailable: {error}"
                            ))
                        })?;
                    if !consumed {
                        pairings.remove(code);
                        return Err(Rejection::Unauthenticated(
                            "pairing code is unknown, expired or already used".to_owned(),
                        ));
                    }
                }
                // Single-use: only a successful pairing removes the code.
                pairings.remove(code);
                drop(pairings);
                {
                    let mut credentials = self.credentials.write().await;
                    credentials.retain(|_, owner| owner != &worker_id);
                    credentials.insert(credential_hash, worker_id.clone());
                }
                Ok(AuthOutcome {
                    worker_id,
                    instance_id: hello.instance_id.clone(),
                    new_credential: Some(credential),
                })
            }
            pb::hello::Auth::Credential(credential) => {
                if credential.is_empty() {
                    return Err(Rejection::InvalidHello(
                        "Hello.credential must be non-empty".to_owned(),
                    ));
                }
                // Only stored SHA-256 verifiers exist in memory; the presented
                // credential is hashed and compared in constant time.
                let worker_id = self.lookup_credential(credential).await.ok_or_else(|| {
                    Rejection::Unauthenticated("unknown or revoked credential".to_owned())
                })?;
                if !hello.worker_id.is_empty() && hello.worker_id != worker_id {
                    return Err(Rejection::Unauthenticated(
                        "credential does not belong to the requested worker_id".to_owned(),
                    ));
                }
                if self.sessions.lock().await.contains_key(&worker_id) {
                    return Err(Rejection::AlreadyConnected(worker_id));
                }
                Ok(AuthOutcome {
                    worker_id,
                    instance_id: hello.instance_id.clone(),
                    new_credential: None,
                })
            }
        }
    }

    /// Mint a long-lived credential from OS randomness. Only its verifier is
    /// persisted; the plaintext is returned once to the paired Worker.
    fn mint_credential() -> Result<String, Rejection> {
        let mut bytes = [0u8; 32];
        getrandom::getrandom(&mut bytes)
            .map_err(|error| Rejection::Internal(format!("OS randomness unavailable: {error}")))?;
        Ok(hex::encode(bytes))
    }

    async fn open_session(
        &self,
        tx: &OutboundTx,
        auth: &AuthOutcome,
    ) -> Result<ConnIdentity, Rejection> {
        let now = unix_ms_now();
        let initial = if self.config.heartbeat.version == 0 {
            self.config.heartbeat
        } else {
            HeartbeatConfig::legacy()
        };
        let mut monitor = HeartbeatMonitor::new(initial, self.fence_epoch, now)
            .map_err(|error| Rejection::Internal(error.to_string()))?;
        if self.config.heartbeat.version > 0 {
            monitor
                .announce_config(self.config.heartbeat)
                .map_err(|error| Rejection::Internal(error.to_string()))?;
        }
        let connection_id = self
            .next_connection_id
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        let mut sessions = self.sessions.lock().await;
        if sessions.contains_key(&auth.worker_id) {
            return Err(Rejection::AlreadyConnected(auth.worker_id.clone()));
        }
        sessions.insert(
            auth.worker_id.clone(),
            LiveSession {
                connection_id,
                instance_id: auth.instance_id.clone(),
                outbound: tx.clone(),
                monitor,
                registered_at_ms: now,
                heartbeats_received: 0,
                config_acks_received: 0,
            },
        );
        drop(sessions);
        // Only a registration that actually opened a session updates the
        // worker -> instance map used by the unary RPCs.
        self.registered
            .write()
            .await
            .insert(auth.worker_id.clone(), auth.instance_id.clone());
        Ok(ConnIdentity {
            worker_id: auth.worker_id.clone(),
            instance_id: auth.instance_id.clone(),
            connection_id,
        })
    }

    async fn detach(&self, identity: Option<&ConnIdentity>) {
        let Some(identity) = identity else { return };
        let removed = {
            let mut sessions = self.sessions.lock().await;
            match sessions.get(&identity.worker_id) {
                Some(session) if session.connection_id == identity.connection_id => {
                    sessions.remove(&identity.worker_id);
                    true
                }
                _ => false,
            }
        };
        if removed {
            let mut state = self.state.lock().await;
            // Durable-first: the disconnect transition (Unknown after a start
            // may have been sent, or a fresh Queued attempt) is committed before
            // it is adopted. If the commit fails, the previous state stays both
            // in memory and on disk.
            let _ = self
                .commit_state(&mut state, |candidate| {
                    candidate
                        .on_worker_disconnect(&identity.worker_id)
                        .map(|_| ())
                })
                .await;
        }
    }

    async fn close_all_sessions(&self) {
        let sessions: Vec<(String, LiveSession)> = {
            let mut guard = self.sessions.lock().await;
            guard.drain().collect()
        };
        for (worker_id, session) in sessions {
            let frame = Self::brain_message(pb::brain_message::Body::Error(pb::Error {
                code: "SERVER_SHUTTING_DOWN".to_owned(),
                message: format!(
                    "the Brain is shutting down; worker {worker_id:?} was disconnected"
                ),
                retryable: true,
                fence_epoch: self.fence_epoch,
                request_id: String::new(),
            }));
            let _ = session.outbound.try_send(Ok(frame));
        }
        let _ = self.shutdown.send(true);
    }

    #[allow(clippy::result_large_err)] // tonic::Status is inherently large
    async fn connection_loop(
        self: &Arc<Self>,
        mut inbound: Streaming<pb::WorkerMessage>,
        tx: OutboundTx,
    ) -> Result<(), Status> {
        let mut shutdown = self.shutdown.subscribe();
        let mut identity: Option<ConnIdentity> = None;
        loop {
            if *shutdown.borrow() {
                break;
            }
            let next = tokio::select! {
                biased;
                message = inbound.message() => message,
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() { break; }
                    continue;
                }
            };
            let message = match next {
                Ok(Some(message)) => message,
                Ok(None) => break,
                Err(status) => {
                    self.detach(identity.as_ref()).await;
                    return Err(status);
                }
            };
            let Some(body) = message.body else {
                if !self
                    .send_error(
                        &tx,
                        "EMPTY_FRAME",
                        "WorkerMessage had no body",
                        self.fence_epoch,
                    )
                    .await
                {
                    break;
                }
                continue;
            };
            if identity.is_none() {
                match body {
                    pb::worker_message::Body::Hello(hello) => {
                        match self.authenticate(&hello).await {
                            Ok(auth) => match self.open_session(&tx, &auth).await {
                                Ok(new_identity) => {
                                    let ack = self.register_ack(&auth);
                                    let frame = Self::brain_message(
                                        pb::brain_message::Body::RegisterAck(ack),
                                    );
                                    if !Self::send_frame(&tx, frame).await {
                                        self.detach(Some(&new_identity)).await;
                                        break;
                                    }
                                    identity = Some(new_identity);
                                    self.try_dispatch_next(&auth.worker_id).await;
                                }
                                Err(rejection) => {
                                    let _ = self.send_rejection(&tx, &rejection).await;
                                    break;
                                }
                            },
                            Err(rejection) => {
                                let _ = self.send_rejection(&tx, &rejection).await;
                                break;
                            }
                        }
                    }
                    _ => {
                        let _ = self
                            .send_error(
                                &tx,
                                "NOT_REGISTERED",
                                "the first frame on an Attach stream must be Hello",
                                self.fence_epoch,
                            )
                            .await;
                        break;
                    }
                }
                continue;
            }
            let Some(ident) = identity.clone() else { break };
            match body {
                pb::worker_message::Body::Hello(_) => {
                    let _ = self
                        .send_error(
                            &tx,
                            "ALREADY_REGISTERED",
                            "this stream already completed Hello registration",
                            self.fence_epoch,
                        )
                        .await;
                    break;
                }
                pb::worker_message::Body::Heartbeat(heartbeat) => {
                    self.handle_heartbeat(&ident, heartbeat, &tx).await;
                }
                pb::worker_message::Body::HeartbeatConfigAck(ack) => {
                    self.handle_config_ack(&ident, ack, &tx).await;
                }
                pb::worker_message::Body::JobAccepted(accepted) => {
                    if !self.handle_job_accepted(&ident, accepted, &tx).await {
                        break;
                    }
                }
                pb::worker_message::Body::JobStarted(started) => {
                    if !self.handle_job_started(&ident, started, &tx).await {
                        break;
                    }
                }
                pb::worker_message::Body::JobResult(result) => {
                    if !self.handle_job_result(&ident, result, &tx).await {
                        break;
                    }
                }
                pb::worker_message::Body::JobFailed(failed) => {
                    if !self.handle_job_failed(&ident, failed, &tx).await {
                        break;
                    }
                }
                pb::worker_message::Body::JobCancelled(cancelled) => {
                    if !self.handle_job_cancelled(&ident, cancelled, &tx).await {
                        break;
                    }
                }
                pb::worker_message::Body::ArtifactUploadBegin(begin) => {
                    if !self.handle_artifact_begin(&ident, begin, &tx).await {
                        break;
                    }
                }
                pb::worker_message::Body::ArtifactUploadChunk(chunk) => {
                    if !self.handle_artifact_chunk(&ident, chunk, &tx).await {
                        break;
                    }
                }
                pb::worker_message::Body::ArtifactUploadEnd(end) => {
                    if !self.handle_artifact_end(&ident, end, &tx).await {
                        break;
                    }
                }
                pb::worker_message::Body::ArtifactUploadAbort(abort) => {
                    if !self.handle_artifact_abort(&ident, abort, &tx).await {
                        break;
                    }
                }
                // A worker-reported Error is informational for this slice: the
                // server keeps the stream open and the worker decides how to
                // react to a rejected dispatch.
                pb::worker_message::Body::Error(_) => {}
            }
        }
        self.detach(identity.as_ref()).await;
        Ok(())
    }

    async fn handle_heartbeat(
        &self,
        ident: &ConnIdentity,
        heartbeat: pb::Heartbeat,
        tx: &OutboundTx,
    ) {
        if heartbeat.worker_id != ident.worker_id || heartbeat.instance_id != ident.instance_id {
            let _ = self
                .send_error(
                    tx,
                    "HEARTBEAT_REJECTED",
                    format!(
                        "heartbeat identity {:?}/{:?} does not match the registered worker {:?}/{:?}",
                        heartbeat.worker_id, heartbeat.instance_id, ident.worker_id, ident.instance_id
                    ),
                    self.fence_epoch,
                )
                .await;
            return;
        }
        let ack = {
            let mut sessions = self.sessions.lock().await;
            let Some(session) = sessions.get_mut(&ident.worker_id) else {
                return;
            };
            if session.connection_id != ident.connection_id {
                return;
            }
            session.heartbeats_received = session.heartbeats_received.saturating_add(1);
            session.monitor.on_heartbeat(unix_ms_now())
        };
        let _ = Self::send_frame(
            tx,
            Self::brain_message(pb::brain_message::Body::HeartbeatAck(ack)),
        )
        .await;
    }

    async fn handle_config_ack(
        &self,
        ident: &ConnIdentity,
        ack: pb::HeartbeatConfigAck,
        tx: &OutboundTx,
    ) {
        if ack.worker_id != ident.worker_id || ack.instance_id != ident.instance_id {
            let _ = self
                .send_error(
                    tx,
                    "HEARTBEAT_CONFIG_REJECTED",
                    "HeartbeatConfigAck identity does not match the registered worker",
                    self.fence_epoch,
                )
                .await;
            return;
        }
        let outcome = {
            let mut sessions = self.sessions.lock().await;
            match sessions.get_mut(&ident.worker_id) {
                Some(session) if session.connection_id == ident.connection_id => {
                    match apply_config_ack_to_monitor(&mut session.monitor, ack.version) {
                        Ok(()) => {
                            session.config_acks_received =
                                session.config_acks_received.saturating_add(1);
                            Ok(pb::HeartbeatConfigAckResponse {
                                version: ack.version,
                            })
                        }
                        Err(error) => Err(error),
                    }
                }
                _ => return,
            }
        };
        match outcome {
            Ok(response) => {
                let _ = Self::send_frame(
                    tx,
                    Self::brain_message(pb::brain_message::Body::HeartbeatConfigAckResponse(
                        response,
                    )),
                )
                .await;
            }
            Err(error) => {
                let _ = self
                    .send_error(
                        tx,
                        "HEARTBEAT_CONFIG_REJECTED",
                        error.to_string(),
                        self.fence_epoch,
                    )
                    .await;
            }
        }
    }

    async fn unary_heartbeat(
        &self,
        heartbeat: pb::Heartbeat,
    ) -> Result<pb::HeartbeatAck, Rejection> {
        let registered = self
            .registered
            .read()
            .await
            .get(&heartbeat.worker_id)
            .cloned();
        if registered.as_deref() != Some(heartbeat.instance_id.as_str()) {
            return Err(Rejection::Unauthenticated(
                "worker_id/instance_id are not a registered worker; call Register first".to_owned(),
            ));
        }
        let now = unix_ms_now();
        let mut sessions = self.sessions.lock().await;
        match sessions.get_mut(&heartbeat.worker_id) {
            Some(session) if session.instance_id == heartbeat.instance_id => {
                session.heartbeats_received = session.heartbeats_received.saturating_add(1);
                Ok(session.monitor.on_heartbeat(now))
            }
            _ => {
                let config = self.config.heartbeat;
                Ok(pb::HeartbeatAck {
                    server_time_ms: now,
                    config_version: config.version,
                    heartbeat_interval_ms: config.interval_ms,
                    offline_timeout_ms: config.offline_timeout_ms,
                    fence_epoch: self.fence_epoch,
                })
            }
        }
    }

    async fn unary_config_ack(
        &self,
        ack: pb::HeartbeatConfigAck,
    ) -> Result<pb::HeartbeatConfigAckResponse, Rejection> {
        let registered = self.registered.read().await.get(&ack.worker_id).cloned();
        if registered.as_deref() != Some(ack.instance_id.as_str()) {
            return Err(Rejection::Unauthenticated(
                "worker_id/instance_id are not a registered worker; call Register first".to_owned(),
            ));
        }
        let mut sessions = self.sessions.lock().await;
        if let Some(session) = sessions.get_mut(&ack.worker_id) {
            if session.instance_id != ack.instance_id {
                return Err(Rejection::Unauthenticated(
                    "instance_id does not match the attached worker session".to_owned(),
                ));
            }
            apply_config_ack_to_monitor(&mut session.monitor, ack.version)
                .map_err(Rejection::Heartbeat)?;
            session.config_acks_received = session.config_acks_received.saturating_add(1);
            return Ok(pb::HeartbeatConfigAckResponse {
                version: ack.version,
            });
        }
        drop(sessions);
        if ack.version == self.config.heartbeat.version {
            Ok(pb::HeartbeatConfigAckResponse {
                version: ack.version,
            })
        } else {
            Err(Rejection::Heartbeat(HeartbeatError::StaleAckVersion {
                ack_version: ack.version,
                expected: Some(self.config.heartbeat.version),
            }))
        }
    }

    async fn handle_job_accepted(
        &self,
        ident: &ConnIdentity,
        accepted: pb::JobAccepted,
        tx: &OutboundTx,
    ) -> bool {
        if accepted.worker_id != ident.worker_id {
            return self
                .send_error(
                    tx,
                    "WORKER_MISMATCH",
                    format!(
                        "JobAccepted.worker_id {:?} does not match the registered worker {:?}",
                        accepted.worker_id, ident.worker_id
                    ),
                    self.fence_epoch,
                )
                .await;
        }
        // Two-phase start: accept -> commit_start -> take_job_start, applied to
        // the durable candidate copy. On a durable Brain the transaction
        // commits Accepted -> StartCommitted (start_sent = true, the
        // conservative direction) BEFORE the JobStart frame is released, so a
        // crash between commit and send recovers as Unknown, never re-dispatched.
        let outcome = {
            let mut state = self.state.lock().await;
            self.commit_state(&mut state, |candidate| {
                candidate.accept_dispatch(&accepted)?;
                let committed = candidate.commit_start(
                    &accepted.worker_id,
                    &accepted.job_id,
                    &accepted.attempt_id,
                    accepted.fence_epoch,
                )?;
                candidate.take_job_start(&committed).map(Some)
            })
            .await
        };
        match outcome {
            Ok(Some(start)) => {
                Self::send_frame(
                    tx,
                    Self::brain_message(pb::brain_message::Body::JobStart(start)),
                )
                .await
            }
            Ok(None) => true,
            Err(error) => {
                self.send_error(
                    tx,
                    routing_error_code(&error),
                    error.to_string(),
                    self.fence_epoch,
                )
                .await
            }
        }
    }

    async fn handle_job_started(
        &self,
        ident: &ConnIdentity,
        started: pb::JobStarted,
        tx: &OutboundTx,
    ) -> bool {
        if started.worker_id != ident.worker_id {
            return self
                .send_error(
                    tx,
                    "WORKER_MISMATCH",
                    "JobStarted.worker_id does not match the registered worker",
                    self.fence_epoch,
                )
                .await;
        }
        let outcome = {
            let mut state = self.state.lock().await;
            self.commit_state(&mut state, |candidate| candidate.on_job_started(&started))
                .await
        };
        match outcome {
            Ok(()) => true,
            Err(error) => {
                self.send_error(
                    tx,
                    routing_error_code(&error),
                    error.to_string(),
                    self.fence_epoch,
                )
                .await
            }
        }
    }

    async fn handle_job_result(
        &self,
        ident: &ConnIdentity,
        result: pb::JobResult,
        tx: &OutboundTx,
    ) -> bool {
        if result.worker_id != ident.worker_id {
            return self
                .send_error(
                    tx,
                    "WORKER_MISMATCH",
                    "JobResult.worker_id does not match the registered worker",
                    self.fence_epoch,
                )
                .await;
        }
        if let Some(pb::job_result::Payload::Artifact(reference)) = &result.payload {
            let verified = {
                let artifacts = self.artifacts.lock().await;
                match artifacts.stored_artifact(&reference.artifact_id) {
                    Some(stored) => {
                        stored.reference.artifact_id == reference.artifact_id
                            && stored.worker_id == ident.worker_id
                            && stored.reference.size_bytes == reference.size_bytes
                            && stored.reference.sha256_hex == reference.sha256_hex
                    }
                    None => false,
                }
            };
            if !verified {
                return self
                    .send_error(
                        tx,
                        "ARTIFACT_REF_REJECTED",
                        format!(
                            "JobResult references artifact {:?}, which is not stored for worker {:?} with that size and sha256",
                            reference.artifact_id, ident.worker_id
                        ),
                        self.fence_epoch,
                    )
                    .await;
            }
        }
        let outcome = {
            let mut state = self.state.lock().await;
            self.commit_state(&mut state, |candidate| candidate.on_job_result(&result))
                .await
        };
        match outcome {
            Ok(()) => {
                self.try_dispatch_next(&ident.worker_id).await;
                true
            }
            Err(error) => {
                self.send_error(
                    tx,
                    routing_error_code(&error),
                    error.to_string(),
                    self.fence_epoch,
                )
                .await
            }
        }
    }

    async fn handle_job_failed(
        &self,
        ident: &ConnIdentity,
        failed: pb::JobFailed,
        tx: &OutboundTx,
    ) -> bool {
        if failed.worker_id != ident.worker_id {
            return self
                .send_error(
                    tx,
                    "WORKER_MISMATCH",
                    "JobFailed.worker_id does not match the registered worker",
                    self.fence_epoch,
                )
                .await;
        }
        let outcome = {
            let mut state = self.state.lock().await;
            self.commit_state(&mut state, |candidate| candidate.on_job_failed(&failed))
                .await
        };
        match outcome {
            Ok(()) => {
                self.try_dispatch_next(&ident.worker_id).await;
                true
            }
            Err(error) => {
                self.send_error(
                    tx,
                    routing_error_code(&error),
                    error.to_string(),
                    self.fence_epoch,
                )
                .await
            }
        }
    }

    async fn handle_job_cancelled(
        &self,
        ident: &ConnIdentity,
        cancelled: pb::JobCancelled,
        tx: &OutboundTx,
    ) -> bool {
        if cancelled.worker_id != ident.worker_id {
            return self
                .send_error(
                    tx,
                    "WORKER_MISMATCH",
                    "JobCancelled.worker_id does not match the registered worker",
                    self.fence_epoch,
                )
                .await;
        }
        let outcome = {
            let mut state = self.state.lock().await;
            self.commit_state(&mut state, |candidate| {
                candidate.on_job_cancelled(&cancelled)
            })
            .await
        };
        match outcome {
            Ok(()) => {
                self.try_dispatch_next(&ident.worker_id).await;
                true
            }
            Err(error) => {
                self.send_error(
                    tx,
                    routing_error_code(&error),
                    error.to_string(),
                    self.fence_epoch,
                )
                .await
            }
        }
    }

    async fn handle_artifact_begin(
        &self,
        ident: &ConnIdentity,
        begin: pb::ArtifactUploadBegin,
        tx: &OutboundTx,
    ) -> bool {
        let upload_id = begin.upload_id.clone();
        if begin.worker_id != ident.worker_id {
            let message = format!(
                "ArtifactUploadBegin.worker_id {:?} does not match the registered worker {:?}",
                begin.worker_id, ident.worker_id
            );
            return self
                .send_artifact_error(tx, &upload_id, "WORKER_MISMATCH", &message, true)
                .await;
        }
        // Tie an upload to an existing attempt owned by this worker and epoch.
        let attempt_matches = {
            let state = self.state.lock().await;
            match state.attempt(&begin.job_id) {
                Some(attempt) => {
                    attempt.target_worker_id == ident.worker_id
                        && attempt.attempt_id == begin.attempt_id
                        && attempt.attempt_no == begin.attempt_no
                        && attempt.fence_epoch == begin.fence_epoch
                }
                None => false,
            }
        };
        if !attempt_matches {
            return self
                .send_artifact_error(
                    tx,
                    &upload_id,
                    "UNKNOWN_ATTEMPT",
                    "artifact begin does not match a known attempt of this worker and epoch",
                    true,
                )
                .await;
        }
        let outcome = { self.artifacts.lock().await.begin(begin) };
        match outcome {
            Ok(ack) => {
                self.upload_owners
                    .lock()
                    .await
                    .insert(upload_id, ident.worker_id.clone());
                Self::send_frame(
                    tx,
                    Self::brain_message(pb::brain_message::Body::ArtifactUploadAck(ack)),
                )
                .await
            }
            Err(error) => {
                self.send_artifact_error(
                    tx,
                    &upload_id,
                    artifact_error_code(&error),
                    &error.to_string(),
                    true,
                )
                .await
            }
        }
    }

    async fn upload_owner_matches(&self, ident: &ConnIdentity, upload_id: &str) -> Option<bool> {
        self.upload_owners
            .lock()
            .await
            .get(upload_id)
            .map(|owner| owner == &ident.worker_id)
    }

    async fn handle_artifact_chunk(
        &self,
        ident: &ConnIdentity,
        chunk: pb::ArtifactUploadChunk,
        tx: &OutboundTx,
    ) -> bool {
        let upload_id = chunk.upload_id.clone();
        match self.upload_owner_matches(ident, &upload_id).await {
            None => {
                return self
                    .send_artifact_error(
                        tx,
                        &upload_id,
                        "UNKNOWN_UPLOAD",
                        "upload is unknown or already closed",
                        true,
                    )
                    .await;
            }
            Some(false) => {
                return self
                    .send_artifact_error(
                        tx,
                        &upload_id,
                        "UPLOAD_NOT_OWNED",
                        "upload belongs to a different worker",
                        false,
                    )
                    .await;
            }
            Some(true) => {}
        }
        let outcome = { self.artifacts.lock().await.receive_chunk(chunk) };
        match outcome {
            Ok(ack) => {
                Self::send_frame(
                    tx,
                    Self::brain_message(pb::brain_message::Body::ArtifactUploadAck(ack)),
                )
                .await
            }
            Err(error) => {
                // Chunk validation errors leave the active upload untouched, so
                // the sender may retry with the correct offset.
                self.send_artifact_error(
                    tx,
                    &upload_id,
                    artifact_error_code(&error),
                    &error.to_string(),
                    false,
                )
                .await
            }
        }
    }

    async fn handle_artifact_end(
        &self,
        ident: &ConnIdentity,
        end: pb::ArtifactUploadEnd,
        tx: &OutboundTx,
    ) -> bool {
        let upload_id = end.upload_id.clone();
        match self.upload_owner_matches(ident, &upload_id).await {
            None => {
                return self
                    .send_artifact_error(
                        tx,
                        &upload_id,
                        "UNKNOWN_UPLOAD",
                        "upload is unknown or already closed",
                        true,
                    )
                    .await;
            }
            Some(false) => {
                return self
                    .send_artifact_error(
                        tx,
                        &upload_id,
                        "UPLOAD_NOT_OWNED",
                        "upload belongs to a different worker",
                        false,
                    )
                    .await;
            }
            Some(true) => {}
        }
        let outcome = { self.artifacts.lock().await.finish(end) };
        self.upload_owners.lock().await.remove(&upload_id);
        match outcome {
            Ok(artifact) => {
                // Durable mode: the finalized artifact (metadata + bytes) is
                // committed before ArtifactUploadComplete is sent. On failure the
                // in-memory artifact is rolled back and the Worker is told the
                // upload was aborted, so it never treats unpersisted bytes as durable.
                if let Some(store) = self.store.as_ref() {
                    let stored = {
                        self.artifacts
                            .lock()
                            .await
                            .stored_artifact(&artifact.artifact_id)
                            .cloned()
                    };
                    let persisted = match stored {
                        Some(stored) => store.insert_artifact(&stored).await,
                        None => Err(
                            "finalized artifact disappeared before it could be persisted"
                                .to_owned(),
                        ),
                    };
                    if let Err(error) = persisted {
                        self.artifacts
                            .lock()
                            .await
                            .remove_stored(&artifact.artifact_id);
                        return self
                            .send_artifact_error(
                                tx,
                                &upload_id,
                                "PERSISTENCE_FAILED",
                                &format!("artifact was not durably stored: {error}"),
                                true,
                            )
                            .await;
                    }
                }
                Self::send_frame(
                    tx,
                    Self::brain_message(pb::brain_message::Body::ArtifactUploadComplete(
                        pb::ArtifactUploadComplete {
                            upload_id,
                            artifact: Some(artifact),
                        },
                    )),
                )
                .await
            }
            Err(error) => {
                self.send_artifact_error(
                    tx,
                    &upload_id,
                    artifact_error_code(&error),
                    &error.to_string(),
                    true,
                )
                .await
            }
        }
    }

    async fn handle_artifact_abort(
        &self,
        ident: &ConnIdentity,
        abort: pb::ArtifactUploadAbort,
        tx: &OutboundTx,
    ) -> bool {
        let upload_id = abort.upload_id.clone();
        match self.upload_owner_matches(ident, &upload_id).await {
            None => {
                return self
                    .send_artifact_error(
                        tx,
                        &upload_id,
                        "UNKNOWN_UPLOAD",
                        "upload is unknown or already closed",
                        true,
                    )
                    .await;
            }
            Some(false) => {
                return self
                    .send_artifact_error(
                        tx,
                        &upload_id,
                        "UPLOAD_NOT_OWNED",
                        "upload belongs to a different worker",
                        false,
                    )
                    .await;
            }
            Some(true) => {}
        }
        let outcome = { self.artifacts.lock().await.abort(&upload_id) };
        self.upload_owners.lock().await.remove(&upload_id);
        match outcome {
            Ok(aborted) => {
                Self::send_frame(
                    tx,
                    Self::brain_message(pb::brain_message::Body::ArtifactUploadAborted(aborted)),
                )
                .await
            }
            Err(error) => {
                self.send_artifact_error(
                    tx,
                    &upload_id,
                    artifact_error_code(&error),
                    &error.to_string(),
                    true,
                )
                .await
            }
        }
    }

    async fn send_artifact_error(
        &self,
        tx: &OutboundTx,
        upload_id: &str,
        code: &str,
        message: &str,
        upload_aborted: bool,
    ) -> bool {
        Self::send_frame(
            tx,
            Self::brain_message(pb::brain_message::Body::ArtifactUploadError(
                pb::ArtifactUploadError {
                    upload_id: upload_id.to_owned(),
                    code: code.to_owned(),
                    message: message.to_owned(),
                    upload_aborted,
                },
            )),
        )
        .await
    }

    async fn send_to_worker(
        &self,
        worker_id: &str,
        message: pb::BrainMessage,
    ) -> Result<(), WorkerGrpcError> {
        let outbound = {
            let sessions = self.sessions.lock().await;
            sessions
                .get(worker_id)
                .map(|session| session.outbound.clone())
        };
        let Some(outbound) = outbound else {
            return Err(WorkerGrpcError::WorkerOffline {
                worker_id: worker_id.to_owned(),
            });
        };
        outbound
            .send(Ok(message))
            .await
            .map_err(|_| WorkerGrpcError::WorkerOffline {
                worker_id: worker_id.to_owned(),
            })
    }

    /// If `worker_id` is connected, idle and has queued work, mark the next FIFO
    /// attempt `Dispatched` and enqueue its `JobDispatch` frame. A failed send
    /// is repaired with `on_worker_disconnect` (which requeues it).
    async fn try_dispatch_next(&self, worker_id: &str) {
        let outbound = {
            let sessions = self.sessions.lock().await;
            sessions
                .get(worker_id)
                .map(|session| session.outbound.clone())
        };
        let Some(outbound) = outbound else { return };
        // The Queued -> Dispatched transition (with its deadline) is committed
        // to SQLite before the JobDispatch frame is handed to the outbound
        // channel. If that commit fails nothing is sent and the job stays Queued.
        let dispatch = {
            let mut state = self.state.lock().await;
            match self
                .commit_state(&mut state, |candidate| {
                    candidate.dispatch_next(worker_id, unix_ms_now())
                })
                .await
            {
                Ok(Some(dispatch)) => dispatch,
                Ok(None) => return,
                Err(error) => {
                    let _ = self
                        .send_error(
                            &outbound,
                            routing_error_code(&error),
                            error.to_string(),
                            self.fence_epoch,
                        )
                        .await;
                    return;
                }
            }
        };
        let frame = Self::brain_message(pb::brain_message::Body::JobDispatch(dispatch));
        if outbound.send(Ok(frame)).await.is_err() {
            let mut state = self.state.lock().await;
            let _ = self
                .commit_state(&mut state, |candidate| {
                    candidate.on_worker_disconnect(worker_id).map(|_| ())
                })
                .await;
        }
    }
}

/// Error frame code for a failed routing/durable-state mutation.
fn routing_error_code(error: &WorkerGrpcError) -> &'static str {
    match error {
        WorkerGrpcError::Persistence(_) => "PERSISTENCE_FAILED",
        _ => "ROUTING_REJECTED",
    }
}

/// Apply a Worker's `HeartbeatConfigAck` to the Brain-side monitor. Accepts an
/// ACK for the pending config through `on_config_ack`, and idempotently accepts
/// a re-emitted ACK for the already confirmed version (lost-ACK recovery; the
/// legacy v0 baseline is always re-ACKed by the Worker at registration).
fn apply_config_ack_to_monitor(
    monitor: &mut HeartbeatMonitor,
    version: u64,
) -> Result<(), HeartbeatError> {
    match monitor.pending_config() {
        Some(pending) if pending.version == version => monitor.on_config_ack(version).map(|_| ()),
        None if monitor.confirmed_config().version == version => Ok(()),
        _ => Err(HeartbeatError::StaleAckVersion {
            ack_version: version,
            expected: monitor.pending_config().map(|pending| pending.version),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn minted_credentials_are_fresh_os_random_hex_values() {
        let first = Shared::mint_credential().expect("first credential");
        let second = Shared::mint_credential().expect("second credential");
        assert_eq!(first.len(), 64);
        assert_eq!(second.len(), 64);
        assert!(first
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()));
        assert!(second
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()));
        assert_ne!(first, second);
    }
}
