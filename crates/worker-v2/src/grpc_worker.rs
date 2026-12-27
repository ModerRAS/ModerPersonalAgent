//! Worker-side gRPC runner: generated tonic client + existing `WorkerSession` +
//! real `OsProcessSupervisor`.

use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Endpoint;
use tonic::Streaming;

use crate::grpc::{tls, unix_ms_now, WorkerGrpcError, WORKER_V2_PROTOCOL_VERSION};
use crate::heartbeat::{HeartbeatAgent, HeartbeatConfig};
use crate::pb;
use crate::pb::worker_v2_client::WorkerV2Client;
use crate::process_supervisor::OsProcessSupervisor;
use crate::worker_session::{
    CancelOutcome, CleanupOutcome, ConnectionGeneration, DisconnectOutcome, ExitEvidence,
    ProcessHandle, ProcessSpec, ProcessSupervisor, SessionDisconnectReport, SessionError,
    StartOutcome, SupervisorError, WorkerSession, WorkerSessionConfig,
    DEFAULT_CANCEL_CONFIRM_TIMEOUT_MS, DEFAULT_CLEANUP_TIMEOUT_MS, DEFAULT_MAX_INLINE_RESULT_BYTES,
    DEFAULT_MAX_TERMINAL_HISTORY,
};

/// Upper bound for establishing the TCP/HTTP2 channel in
/// [`WorkerGrpcRunner::connect`] (plaintext or TLS).
pub const WORKER_GRPC_CONNECT_TIMEOUT_MS: u64 = 10_000;
/// Upper bound for waiting for `RegisterAck` after sending `Hello`.
pub const WORKER_GRPC_REGISTER_TIMEOUT_MS: u64 = 10_000;
/// Polling cadence of the runner loop (heartbeats, process exit, cleanup retry).
pub const WORKER_GRPC_TICK_INTERVAL_MS: u64 = 10;
/// How long a shutting-down runner waits for the Brain to end its half of the
/// stream after the runner half-closed it.
pub const WORKER_GRPC_SHUTDOWN_DRAIN_TIMEOUT_MS: u64 = 1_000;

/// Authentication material sent in `Hello`. Exactly one is required.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerAuth {
    /// Single-use pairing code exchanged for a long-lived credential in
    /// `RegisterAck.credential`.
    PairingCode(String),
    /// Long-lived credential from an earlier pairing.
    Credential(String),
}

/// Configuration for [`WorkerGrpcRunner::connect`]. Build with the chained
/// methods. `brain_url` is a plaintext `http://` endpoint by default, or an
/// `https://` endpoint when TLS is explicitly configured with
/// [`Self::with_tls_ca_pem`]. See "TLS" below.
///
/// # TLS
///
/// * [`Self::with_tls_ca_pem`] supplies the single PEM CA (or CA bundle) the
///   Worker trusts for the Brain certificate. With it, `brain_url` must be
///   `https://...`; without it, `https://` is rejected (never silently plaintext
///   and never system roots) and only `http://` is accepted.
/// * [`Self::with_tls_domain`] overrides the name checked against the server
///   certificate SAN. Without it, tonic checks the host in `brain_url`.
/// * [`Self::with_tls_client_identity`] adds a client certificate chain and
///   private key (PEM) for a Brain started with
///   [`crate::grpc::BrainGrpcConfig::with_mtls`].
/// * Empty or malformed PEM and empty/whitespace domain names are rejected as
///   [`WorkerGrpcError::InvalidConfig`] by [`WorkerGrpcRunner::connect`] before
///   any connection attempt. Certificate and hostname verification uses
///   rustls' standard verifier and is never disabled.
#[derive(Debug, Clone)]
pub struct WorkerGrpcRunnerConfig {
    brain_url: String,
    worker_id: Option<String>,
    instance_id: String,
    auth: Option<WorkerAuth>,
    name: String,
    platform: String,
    version: String,
    capabilities: Vec<String>,
    max_inline_result_bytes: usize,
    cancel_confirm_timeout_ms: u64,
    cleanup_timeout_ms: u64,
    max_terminal_history: usize,
    tls_ca_pem: Option<Vec<u8>>,
    tls_domain: Option<String>,
    tls_client_identity: Option<WorkerTlsIdentity>,
}

/// Client certificate chain and private key for mutual TLS. The manual
/// `Debug` implementation redacts the private key so `{:?}` on a
/// [`WorkerGrpcRunnerConfig`] never prints key material.
#[derive(Clone)]
struct WorkerTlsIdentity {
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
}

impl std::fmt::Debug for WorkerTlsIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerTlsIdentity")
            .field("cert_pem_bytes", &self.cert_pem.len())
            .field("key_pem", &"<redacted>")
            .finish()
    }
}

impl WorkerGrpcRunnerConfig {
    /// `brain_url` (e.g. `http://127.0.0.1:50051`) and a per-process
    /// `instance_id` (non-empty; regenerate on every Worker start). No
    /// authentication is set until [`Self::with_pairing_code`] or
    /// [`Self::with_credential`] is called.
    pub fn new(brain_url: impl Into<String>, instance_id: impl Into<String>) -> Self {
        Self {
            brain_url: brain_url.into(),
            worker_id: None,
            instance_id: instance_id.into(),
            auth: None,
            name: String::new(),
            platform: std::env::consts::OS.to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            capabilities: Vec::new(),
            max_inline_result_bytes: DEFAULT_MAX_INLINE_RESULT_BYTES,
            cancel_confirm_timeout_ms: DEFAULT_CANCEL_CONFIRM_TIMEOUT_MS,
            cleanup_timeout_ms: DEFAULT_CLEANUP_TIMEOUT_MS,
            max_terminal_history: DEFAULT_MAX_TERMINAL_HISTORY,
            tls_ca_pem: None,
            tls_domain: None,
            tls_client_identity: None,
        }
    }

    /// Expected worker id. Required with "credential" authentication; optional
    /// with pairing (empty means the Brain assigns the id).
    pub fn with_worker_id(mut self, worker_id: impl Into<String>) -> Self {
        self.worker_id = Some(worker_id.into());
        self
    }

    /// Authenticate with a single-use pairing code. The assigned worker id and
    /// the issued credential are available from the connected runner.
    pub fn with_pairing_code(mut self, pairing_code: impl Into<String>) -> Self {
        self.auth = Some(WorkerAuth::PairingCode(pairing_code.into()));
        self
    }

    /// Authenticate with a previously issued long-lived credential.
    pub fn with_credential(mut self, credential: impl Into<String>) -> Self {
        self.auth = Some(WorkerAuth::Credential(credential.into()));
        self
    }

    /// Informational Hello identity (`name`, `platform`, `version`).
    pub fn with_identity(
        mut self,
        name: impl Into<String>,
        platform: impl Into<String>,
        version: impl Into<String>,
    ) -> Self {
        self.name = name.into();
        self.platform = platform.into();
        self.version = version.into();
        self
    }

    /// Capability names advertised in `Hello.capabilities` (informational in
    /// this slice; the Brain does not route by capability).
    pub fn with_capabilities<I, S>(mut self, capabilities: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.capabilities = capabilities.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_max_inline_result_bytes(mut self, limit: usize) -> Self {
        self.max_inline_result_bytes = limit;
        self
    }

    pub fn with_cancel_confirm_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.cancel_confirm_timeout_ms = timeout_ms;
        self
    }

    pub fn with_cleanup_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.cleanup_timeout_ms = timeout_ms;
        self
    }

    pub fn with_max_terminal_history(mut self, records: usize) -> Self {
        self.max_terminal_history = records;
        self
    }

    /// Enable TLS by trusting exactly this PEM CA (or CA bundle) for the Brain
    /// certificate. Requires an `https://` `brain_url`. The CA must be
    /// non-empty PEM containing at least one certificate; invalid material is
    /// rejected by [`WorkerGrpcRunner::connect`] before connecting.
    ///
    /// Example:
    /// ```no_run
    /// # use personal_agent_worker_v2::grpc::WorkerGrpcRunnerConfig;
    /// # fn example(ca_pem: String) {
    /// let config = WorkerGrpcRunnerConfig::new("https://localhost:50051", "instance-1")
    ///     .with_tls_ca_pem(ca_pem)
    ///     .with_tls_domain("localhost")
    ///     .with_pairing_code("pair-code");
    /// # let _ = config;
    /// # }
    /// ```
    pub fn with_tls_ca_pem(mut self, ca_pem: impl AsRef<[u8]>) -> Self {
        self.tls_ca_pem = Some(ca_pem.as_ref().to_vec());
        self
    }

    /// Override the hostname (DNS name or IP literal) verified against the
    /// Brain certificate SAN. Requires [`Self::with_tls_ca_pem`]; empty or
    /// whitespace-only names are rejected before connecting. When omitted with
    /// TLS enabled, the host part of `brain_url` is verified.
    pub fn with_tls_domain(mut self, domain: impl Into<String>) -> Self {
        self.tls_domain = Some(domain.into());
        self
    }

    /// Present this client certificate chain and matching private key (both PEM,
    /// in memory) to a Brain requiring mutual TLS. Requires
    /// [`Self::with_tls_ca_pem`]; empty or malformed PEM is rejected before
    /// connecting.
    pub fn with_tls_client_identity(
        mut self,
        cert_pem: impl AsRef<[u8]>,
        key_pem: impl AsRef<[u8]>,
    ) -> Self {
        self.tls_client_identity = Some(WorkerTlsIdentity {
            cert_pem: cert_pem.as_ref().to_vec(),
            key_pem: key_pem.as_ref().to_vec(),
        });
        self
    }

    fn validate(&self) -> Result<(), WorkerGrpcError> {
        if self.brain_url.trim().is_empty() {
            return Err(WorkerGrpcError::InvalidConfig(
                "brain_url must be non-empty".to_owned(),
            ));
        }
        if self.instance_id.trim().is_empty() {
            return Err(WorkerGrpcError::InvalidConfig(
                "instance_id must be non-empty".to_owned(),
            ));
        }
        let url = self.brain_url.trim();
        let https = url
            .get(..8)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"));
        let http = url
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"));
        match &self.tls_ca_pem {
            Some(ca_pem) => {
                if !https {
                    return Err(WorkerGrpcError::InvalidConfig(
                        "with_tls_ca_pem requires an https:// brain_url".to_owned(),
                    ));
                }
                tls::validate_cert_pem(ca_pem, "TLS CA certificate")?;
                if let Some(domain) = &self.tls_domain {
                    tls::validate_domain_name(domain)?;
                }
                if let Some(identity) = &self.tls_client_identity {
                    tls::validate_cert_pem(&identity.cert_pem, "TLS client certificate chain")?;
                    tls::validate_key_pem(&identity.key_pem, "TLS client private key")?;
                }
            }
            None => {
                if https {
                    return Err(WorkerGrpcError::InvalidConfig(
                        "an https:// brain_url requires with_tls_ca_pem(...)".to_owned(),
                    ));
                }
                if !http {
                    return Err(WorkerGrpcError::InvalidConfig(
                        "brain_url must use http:// (plaintext) or https:// (TLS)".to_owned(),
                    ));
                }
                if self.tls_domain.is_some() || self.tls_client_identity.is_some() {
                    return Err(WorkerGrpcError::InvalidConfig(
                        "with_tls_domain and with_tls_client_identity require with_tls_ca_pem(...)"
                            .to_owned(),
                    ));
                }
            }
        }
        let auth = self.auth.as_ref().ok_or_else(|| {
            WorkerGrpcError::InvalidConfig(
                "pairing_code or credential authentication is required".to_owned(),
            )
        })?;
        match auth {
            WorkerAuth::PairingCode(code) => {
                if code.is_empty() {
                    return Err(WorkerGrpcError::InvalidConfig(
                        "pairing_code must be non-empty".to_owned(),
                    ));
                }
            }
            WorkerAuth::Credential(credential) => {
                if credential.is_empty() {
                    return Err(WorkerGrpcError::InvalidConfig(
                        "credential must be non-empty".to_owned(),
                    ));
                }
                if self
                    .worker_id
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or("")
                    .is_empty()
                {
                    return Err(WorkerGrpcError::InvalidConfig(
                        "credential authentication requires a non-empty worker_id".to_owned(),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Hop-by-hop evidence and attempt identity handed to a [`JobResultHandler`]
/// when the real OS process tree has exited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessExitInfo {
    pub job_id: String,
    pub worker_id: String,
    pub attempt_id: String,
    pub attempt_no: u32,
    pub fence_epoch: u64,
    pub start_token: u64,
    pub tool_name: String,
    /// Exit code of the root process when the OS reported one.
    pub exit_code: Option<i32>,
    /// Human-readable evidence detail from the supervisor.
    pub evidence_detail: String,
    pub started_at_ms: u64,
    pub finished_at_ms: u64,
}

/// What the runner should report to the Brain after a real process exit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobOutcome {
    /// Valid bounded UTF-8 JSON sent as `JobResult.inline_json`.
    Completed { inline_json: String },
    /// Sent as `JobFailed` with this code/message/retryable flag.
    Failed {
        code: String,
        message: String,
        retryable: bool,
    },
}

/// Maps a finished OS process to a Worker V2 terminal frame. The runner never
/// invents success: the default handler only completes on exit code 0.
pub trait JobResultHandler: Send {
    fn on_process_exit(&mut self, exit: &ProcessExitInfo) -> JobOutcome;
}

/// Default handler: exit code 0 -> `Completed` with inline JSON
/// `{"exit_code":0,"success":true}`; any other exit -> `Failed` with code
/// `PROCESS_EXIT_NONZERO` (or `PROCESS_TERMINATED` when no exit code exists).
#[derive(Debug, Clone, Copy, Default)]
pub struct ExitStatusHandler;

impl JobResultHandler for ExitStatusHandler {
    fn on_process_exit(&mut self, exit: &ProcessExitInfo) -> JobOutcome {
        match exit.exit_code {
            Some(0) => JobOutcome::Completed {
                inline_json: "{\"exit_code\":0,\"success\":true}".to_owned(),
            },
            Some(code) => JobOutcome::Failed {
                code: "PROCESS_EXIT_NONZERO".to_owned(),
                message: format!("process exited with code {code}"),
                retryable: false,
            },
            None => JobOutcome::Failed {
                code: "PROCESS_TERMINATED".to_owned(),
                message: "process exited without an exit code".to_owned(),
                retryable: false,
            },
        }
    }
}

/// How a runner loop ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerRunExit {
    /// The caller's shutdown future resolved. Any active process was terminated
    /// and its exit confirmed through the supervisor before returning.
    Shutdown,
    /// The Brain closed the stream (returned as `StreamClosed`/`BrainRejected`
    /// after the same cleanup).
    ServerClosed,
}

/// Summary returned by [`WorkerGrpcRunner::run`] on a caller-requested shutdown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRunReport {
    pub worker_id: String,
    /// The credential in use: newly issued by pairing, or the configured one.
    pub credential: Option<String>,
    /// True when `credential` was minted by a pairing-code exchange.
    pub credential_issued: bool,
    pub exit: WorkerRunExit,
    pub jobs_started: u32,
    pub jobs_completed: u32,
    pub jobs_failed: u32,
    pub cancellations_confirmed: u32,
    pub heartbeats_sent: u32,
    pub config_acks_sent: u32,
    /// True when session cleanup still could not confirm exit at shutdown.
    pub cleanup_unconfirmed: bool,
    /// True when the Brain ended its half of the stream within the drain
    /// timeout after the runner half-closed.
    pub drained_cleanly: bool,
}

#[derive(Debug, Clone)]
struct DispatchMeta {
    job_id: String,
    attempt_id: String,
    tool_name: String,
}

#[derive(Debug)]
struct RunningJob {
    handle: ProcessHandle,
    job_id: String,
    attempt_id: String,
    attempt_no: u32,
    fence_epoch: u64,
    start_token: u64,
    worker_id: String,
    tool_name: String,
    started_at_ms: u64,
}

/// Wrapper that lets `OsProcessSupervisor` be moved into a spawned async task.
///
/// `OsProcessSupervisor` owns Win32 `HANDLE` values (`*mut c_void`), so rustc
/// does not auto-derive `Send`, even though a Windows kernel handle is
/// process-wide and not thread-affine. The runner moves the supervisor between
/// executor threads only by value; every `&mut self` access is exclusive to one
/// task at a time (all async runner helpers take `&mut self`), and no
/// `&OsProcessSupervisor` is shared across threads. Dropping the wrapper closes
/// every job scope on whichever thread drops it.
struct SendSupervisor(OsProcessSupervisor);

// SAFETY: `SendSupervisor` has exclusive ownership of every OS process scope.
// All access is through `&mut self` on one task at a time; Win32 handles may be
// used from any thread of the owning process. On Unix the contained process
// handles are already `Send`, so this adds no new capability there.
unsafe impl Send for SendSupervisor {}

impl Deref for SendSupervisor {
    type Target = OsProcessSupervisor;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for SendSupervisor {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl ProcessSupervisor for SendSupervisor {
    fn spawn(&mut self, spec: ProcessSpec) -> Result<ProcessHandle, SupervisorError> {
        ProcessSupervisor::spawn(&mut self.0, spec)
    }

    fn terminate_and_confirm(
        &mut self,
        handle: &ProcessHandle,
        timeout_ms: u64,
    ) -> Result<ExitEvidence, SupervisorError> {
        ProcessSupervisor::terminate_and_confirm(&mut self.0, handle, timeout_ms)
    }

    fn release(&mut self, handle: &ProcessHandle) {
        ProcessSupervisor::release(&mut self.0, handle)
    }
}

/// Connected Worker-side gRPC runner. Created by
/// [`WorkerGrpcRunner::connect`] (which performs Hello/RegisterAck), then
/// driven by [`WorkerGrpcRunner::run`].
pub struct WorkerGrpcRunner {
    worker_id: String,
    instance_id: String,
    credential: Option<String>,
    credential_issued: bool,
    initial_config_acks: u32,
    session: WorkerSession,
    heartbeat: HeartbeatAgent,
    connection: ConnectionGeneration,
    outbound: mpsc::Sender<pb::WorkerMessage>,
    inbound: Streaming<pb::BrainMessage>,
    supervisor: SendSupervisor,
    pending_brain_error: Option<pb::Error>,
}

impl std::fmt::Debug for WorkerGrpcRunner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerGrpcRunner")
            .field("worker_id", &self.worker_id)
            .field("instance_id", &self.instance_id)
            .field("connection", &self.connection)
            .finish_non_exhaustive()
    }
}

impl WorkerGrpcRunner {
    /// Connect to the Brain, open the bidi `Attach` stream and complete
    /// Hello -> RegisterAck, adopting the heartbeat config from `RegisterAck`
    /// through [`HeartbeatAgent`] (and sending the resulting
    /// `HeartbeatConfigAck`). Returns a connected runner ready for
    /// [`Self::run`]. Uses TLS when the config has [`WorkerGrpcRunnerConfig::with_tls_ca_pem`]
    /// and an `https://` `brain_url`; otherwise the connection is plaintext
    /// `http://`. TLS configuration (CA, domain, client identity) is validated
    /// before any network I/O, and certificate/hostname verification is always
    /// performed by rustls during the handshake.
    pub async fn connect(config: WorkerGrpcRunnerConfig) -> Result<Self, WorkerGrpcError> {
        config.validate()?;
        let endpoint = Endpoint::from_shared(config.brain_url.clone()).map_err(|error| {
            WorkerGrpcError::InvalidConfig(format!(
                "invalid brain_url {:?}: {error}",
                config.brain_url
            ))
        })?;
        let endpoint = if let Some(ca_pem) = config.tls_ca_pem.as_deref() {
            let client_tls = tls::client_tls_config(
                ca_pem,
                config.tls_domain.as_deref(),
                config
                    .tls_client_identity
                    .as_ref()
                    .map(|identity| (identity.cert_pem.as_slice(), identity.key_pem.as_slice())),
            )?;
            endpoint.tls_config(client_tls).map_err(|error| {
                WorkerGrpcError::InvalidConfig(format!("invalid TLS configuration: {error}"))
            })?
        } else {
            endpoint
        };
        let channel = tokio::time::timeout(
            Duration::from_millis(WORKER_GRPC_CONNECT_TIMEOUT_MS),
            endpoint.connect(),
        )
        .await
        .map_err(|_| WorkerGrpcError::HandshakeTimeout("connect"))??;
        let mut client = WorkerV2Client::new(channel);
        let (outbound, inbound_rx) =
            mpsc::channel::<pb::WorkerMessage>(crate::grpc::OUTBOUND_CHANNEL_CAPACITY);
        let response = tokio::time::timeout(
            Duration::from_millis(WORKER_GRPC_REGISTER_TIMEOUT_MS),
            client.attach(ReceiverStream::new(inbound_rx)),
        )
        .await
        .map_err(|_| WorkerGrpcError::HandshakeTimeout("Attach"))??;
        let mut inbound = response.into_inner();
        let auth = match config.auth.as_ref() {
            Some(WorkerAuth::PairingCode(code)) => pb::hello::Auth::PairingCode(code.clone()),
            Some(WorkerAuth::Credential(credential)) => {
                pb::hello::Auth::Credential(credential.clone())
            }
            None => {
                return Err(WorkerGrpcError::InvalidConfig(
                    "pairing_code or credential authentication is required".to_owned(),
                ));
            }
        };
        let hello = pb::Hello {
            protocol_version: WORKER_V2_PROTOCOL_VERSION,
            auth: Some(auth),
            worker_id: config.worker_id.clone().unwrap_or_default(),
            instance_id: config.instance_id.clone(),
            name: config.name.clone(),
            platform: config.platform.clone(),
            version: config.version.clone(),
            capabilities: config.capabilities.clone(),
        };
        outbound
            .send(pb::WorkerMessage {
                body: Some(pb::worker_message::Body::Hello(hello)),
            })
            .await
            .map_err(|_| WorkerGrpcError::StreamClosed)?;
        let register_ack = tokio::time::timeout(
            Duration::from_millis(WORKER_GRPC_REGISTER_TIMEOUT_MS),
            async {
                match inbound.message().await? {
                    Some(message) => match message.body {
                        Some(pb::brain_message::Body::RegisterAck(ack)) => Ok(ack),
                        Some(pb::brain_message::Body::Error(error)) => {
                            Err(WorkerGrpcError::BrainRejected {
                                code: error.code,
                                message: error.message,
                            })
                        }
                        Some(_) => Err(WorkerGrpcError::Protocol(format!(
                            "expected RegisterAck after Hello, got {}",
                            describe_brain_message(&message)
                        ))),
                        None => Err(WorkerGrpcError::Protocol(
                            "BrainMessage before RegisterAck had no body".to_owned(),
                        )),
                    },
                    None => Err(WorkerGrpcError::StreamClosed),
                }
            },
        )
        .await
        .map_err(|_| WorkerGrpcError::HandshakeTimeout("RegisterAck"))??;
        if register_ack.protocol_version != WORKER_V2_PROTOCOL_VERSION {
            return Err(WorkerGrpcError::Protocol(format!(
                "Brain answered with protocol version {} but this Worker implements {WORKER_V2_PROTOCOL_VERSION}",
                register_ack.protocol_version
            )));
        }
        if register_ack.worker_id.trim().is_empty() {
            return Err(WorkerGrpcError::Protocol(
                "RegisterAck.worker_id must be non-empty".to_owned(),
            ));
        }
        let mut heartbeat = HeartbeatAgent::new(
            register_ack.worker_id.clone(),
            config.instance_id.clone(),
            HeartbeatConfig::legacy(),
        )?;
        let registration_config_ack = heartbeat.on_register_ack(&register_ack)?;
        let mut initial_config_acks = 0;
        if let Some(ack) = registration_config_ack {
            outbound
                .send(pb::WorkerMessage {
                    body: Some(pb::worker_message::Body::HeartbeatConfigAck(ack)),
                })
                .await
                .map_err(|_| WorkerGrpcError::StreamClosed)?;
            initial_config_acks = 1;
        }
        let session_config =
            WorkerSessionConfig::new(register_ack.worker_id.clone(), config.instance_id.clone())
                .with_max_inline_result_bytes(config.max_inline_result_bytes)
                .with_cancel_confirm_timeout_ms(config.cancel_confirm_timeout_ms)
                .with_cleanup_timeout_ms(config.cleanup_timeout_ms)
                .with_max_terminal_history(config.max_terminal_history);
        let mut session = WorkerSession::new(session_config)?;
        let connection = session.begin_connection()?;
        let (credential, credential_issued) = match register_ack.credential {
            Some(issued) => (Some(issued), true),
            None => (
                match config.auth.as_ref() {
                    Some(WorkerAuth::Credential(credential)) => Some(credential.clone()),
                    _ => None,
                },
                false,
            ),
        };
        Ok(Self {
            worker_id: register_ack.worker_id,
            instance_id: config.instance_id,
            credential,
            credential_issued,
            initial_config_acks,
            session,
            heartbeat,
            connection,
            outbound,
            inbound,
            supervisor: SendSupervisor(OsProcessSupervisor::new()),
            pending_brain_error: None,
        })
    }

    /// Worker id assigned by the Brain (equals the configured id on credential
    /// reconnects).
    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    /// Per-process instance id sent in `Hello`.
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// Credential in use: the one issued in `RegisterAck` after pairing, or the
    /// configured long-lived credential.
    pub fn credential(&self) -> Option<&str> {
        self.credential.as_deref()
    }

    /// True when [`Self::credential`] was minted by the pairing exchange.
    pub fn credential_was_issued(&self) -> bool {
        self.credential_issued
    }

    /// Current heartbeat configuration applied by the Worker.
    pub fn heartbeat_config(&self) -> HeartbeatConfig {
        self.heartbeat.current_config()
    }

    /// Drive the connection until `shutdown` resolves (or the Brain closes the
    /// stream). Real processes are spawned through `OsProcessSupervisor` when
    /// `JobStart` follows an accepted dispatch; natural exit is observed with
    /// `try_wait` and mapped through `handler` to `JobResult`/`JobFailed`.
    /// `JobCancel` terminates the real process tree and only a confirmed exit
    /// produces `JobCancelled { exit_confirmed: true }`. On shutdown any active
    /// process is terminated and confirmed, the outbound stream is half-closed
    /// and the Brain is given a bounded moment to end its half.
    pub async fn run<H, F>(
        mut self,
        mut handler: H,
        shutdown: F,
    ) -> Result<WorkerRunReport, WorkerGrpcError>
    where
        H: JobResultHandler,
        F: Future<Output = ()> + Send,
    {
        let mut report = WorkerRunReport {
            worker_id: self.worker_id.clone(),
            credential: self.credential.clone(),
            credential_issued: self.credential_issued,
            exit: WorkerRunExit::Shutdown,
            jobs_started: 0,
            jobs_completed: 0,
            jobs_failed: 0,
            cancellations_confirmed: 0,
            heartbeats_sent: 0,
            config_acks_sent: self.initial_config_acks,
            cleanup_unconfirmed: false,
            drained_cleanly: false,
        };
        let start_ms = unix_ms_now();
        let mut next_heartbeat_at_ms = self.heartbeat.next_heartbeat_at_ms(start_ms);
        let mut ticker = tokio::time::interval(Duration::from_millis(WORKER_GRPC_TICK_INTERVAL_MS));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        let mut running: Option<RunningJob> = None;
        let mut pending_dispatch: Option<DispatchMeta> = None;
        let loop_result: Result<WorkerRunExit, WorkerGrpcError>;
        tokio::pin!(shutdown);
        'run: loop {
            // Prefer observing a natural exit before consuming another frame so a
            // late cancel cannot mask an already-finished process.
            if let Some(job) = running.as_ref() {
                if self.session.pending_cleanup().is_none() {
                    match self.supervisor.try_wait(&job.handle) {
                        Ok(Some(evidence)) => {
                            let job = running.take().expect("running job was just observed");
                            pending_dispatch = None;
                            match self
                                .report_exit(&job, &evidence, &mut handler, &mut report)
                                .await
                            {
                                Ok(()) => continue,
                                Err(error) => {
                                    loop_result = Err(error);
                                    break 'run;
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(error) => {
                            loop_result = Err(error.into());
                            break 'run;
                        }
                    }
                }
            }
            tokio::select! {
                biased;
                inbound = self.inbound.message() => {
                    match inbound {
                        Ok(Some(message)) => {
                            match self
                                .handle_brain_message(
                                    message,
                                    &mut running,
                                    &mut pending_dispatch,
                                    &mut report,
                                )
                                .await
                            {
                                Ok(Some(exit)) => {
                                    loop_result = Ok(exit);
                                    break 'run;
                                }
                                Ok(None) => {}
                                Err(error) => {
                                    loop_result = Err(error);
                                    break 'run;
                                }
                            }
                        }
                        Ok(None) => {
                            loop_result = Ok(WorkerRunExit::ServerClosed);
                            break 'run;
                        }
                        Err(status) => {
                            loop_result = Err(WorkerGrpcError::Status(Box::new(status)));
                            break 'run;
                        }
                    }
                }
                _ = ticker.tick() => {
                    let now = unix_ms_now();
                    if now >= next_heartbeat_at_ms {
                        let heartbeat = self.heartbeat.heartbeat(now);
                        if !self
                            .send(pb::worker_message::Body::Heartbeat(heartbeat))
                            .await
                        {
                            loop_result = Ok(WorkerRunExit::ServerClosed);
                            break 'run;
                        }
                        report.heartbeats_sent = report.heartbeats_sent.saturating_add(1);
                        next_heartbeat_at_ms = self.heartbeat.next_heartbeat_at_ms(now);
                    }
                    // Retry an exit confirmation that did not finish inside
                    // handle_cancel (pending cleanup blocks new dispatches).
                    if running.is_some() && self.session.pending_cleanup().is_some() {
                        match self.session.retry_cleanup(&mut self.supervisor) {
                            Ok(CleanupOutcome::Confirmed { frame, .. }) => {
                                running = None;
                                pending_dispatch = None;
                                if let Some(frame) = frame {
                                    report.cancellations_confirmed =
                                        report.cancellations_confirmed.saturating_add(1);
                                    if !self
                                        .send(pb::worker_message::Body::JobCancelled(frame))
                                        .await
                                    {
                                        loop_result = Ok(WorkerRunExit::ServerClosed);
                                        break 'run;
                                    }
                                }
                            }
                            Ok(CleanupOutcome::Unconfirmed { .. }) => {}
                            Err(SessionError::NoCleanupPending) => {}
                            Err(error) => {
                                loop_result = Err(error.into());
                                break 'run;
                            }
                        }
                    }
                }
                _ = &mut shutdown => {
                    loop_result = Ok(WorkerRunExit::Shutdown);
                    break 'run;
                }
            }
        }

        // Always clean up the session and the real process tree before returning,
        // whatever ended the loop. handle_disconnect terminates and confirms any
        // still-running scope (it archives Unknown rather than Cancelled).
        let disconnect: SessionDisconnectReport =
            self.session.handle_disconnect(&mut self.supervisor);
        report.cleanup_unconfirmed =
            matches!(disconnect.outcome, DisconnectOutcome::CleanupPending { .. })
                || self.session.pending_cleanup().is_some();
        // Half-close: dropping the only sender ends the request stream, then the
        // Brain ends its response stream after detaching this worker.
        drop(self.outbound);
        let drain = tokio::time::timeout(
            Duration::from_millis(WORKER_GRPC_SHUTDOWN_DRAIN_TIMEOUT_MS),
            self.inbound.message(),
        )
        .await;
        report.drained_cleanly = matches!(drain, Ok(Ok(None)));
        match loop_result {
            Ok(exit) => {
                report.exit = exit;
                if exit == WorkerRunExit::ServerClosed {
                    if let Some(error) = self.pending_brain_error.take() {
                        return Err(WorkerGrpcError::BrainRejected {
                            code: error.code,
                            message: error.message,
                        });
                    }
                    return Err(WorkerGrpcError::StreamClosed);
                }
                Ok(report)
            }
            Err(error) => Err(error),
        }
    }

    async fn send(&mut self, body: pb::worker_message::Body) -> bool {
        self.outbound
            .send(pb::WorkerMessage { body: Some(body) })
            .await
            .is_ok()
    }

    async fn send_error_frame(
        &mut self,
        code: &str,
        message: String,
        fence_epoch: u64,
        request_id: String,
    ) -> bool {
        self.send(pb::worker_message::Body::Error(pb::Error {
            code: code.to_owned(),
            message,
            retryable: false,
            fence_epoch,
            request_id,
        }))
        .await
    }

    async fn handle_brain_message(
        &mut self,
        message: pb::BrainMessage,
        running: &mut Option<RunningJob>,
        pending_dispatch: &mut Option<DispatchMeta>,
        report: &mut WorkerRunReport,
    ) -> Result<Option<WorkerRunExit>, WorkerGrpcError> {
        let Some(body) = message.body else {
            return Err(WorkerGrpcError::Protocol(
                "BrainMessage had no body".to_owned(),
            ));
        };
        match body {
            pb::brain_message::Body::HeartbeatAck(ack) => {
                if let Some(config_ack) = self.heartbeat.on_heartbeat_ack(&ack)? {
                    if !self
                        .send(pb::worker_message::Body::HeartbeatConfigAck(config_ack))
                        .await
                    {
                        return Err(WorkerGrpcError::StreamClosed);
                    }
                    report.config_acks_sent = report.config_acks_sent.saturating_add(1);
                }
                Ok(None)
            }
            pb::brain_message::Body::HeartbeatConfigAckResponse(_) => Ok(None),
            pb::brain_message::Body::JobDispatch(dispatch) => {
                match self.session.accept_dispatch(self.connection, &dispatch) {
                    Ok(accepted) => {
                        *pending_dispatch = Some(DispatchMeta {
                            job_id: dispatch.job_id.clone(),
                            attempt_id: dispatch.attempt_id.clone(),
                            tool_name: dispatch.tool_name.clone(),
                        });
                        if !self
                            .send(pb::worker_message::Body::JobAccepted(accepted))
                            .await
                        {
                            return Err(WorkerGrpcError::StreamClosed);
                        }
                    }
                    Err(error) => {
                        if !self
                            .send_error_frame(
                                "DISPATCH_REJECTED",
                                error.to_string(),
                                dispatch.fence_epoch,
                                dispatch.job_id.clone(),
                            )
                            .await
                        {
                            return Err(WorkerGrpcError::StreamClosed);
                        }
                    }
                }
                Ok(None)
            }
            pb::brain_message::Body::JobStart(start) => {
                let now = unix_ms_now();
                match self.session.handle_job_start(
                    self.connection,
                    &start,
                    now,
                    &mut self.supervisor,
                ) {
                    Ok(StartOutcome::Started { frame, handle }) => {
                        let meta = pending_dispatch.take();
                        let tool_name = match meta {
                            Some(meta)
                                if meta.job_id == frame.job_id
                                    && meta.attempt_id == frame.attempt_id =>
                            {
                                meta.tool_name
                            }
                            _ => String::new(),
                        };
                        *running = Some(RunningJob {
                            handle,
                            job_id: frame.job_id.clone(),
                            attempt_id: frame.attempt_id.clone(),
                            attempt_no: frame.attempt_no,
                            fence_epoch: frame.fence_epoch,
                            start_token: frame.start_token,
                            worker_id: frame.worker_id.clone(),
                            tool_name,
                            started_at_ms: now,
                        });
                        report.jobs_started = report.jobs_started.saturating_add(1);
                        if !self.send(pb::worker_message::Body::JobStarted(frame)).await {
                            return Err(WorkerGrpcError::StreamClosed);
                        }
                    }
                    Ok(StartOutcome::Failed { frame, .. }) => {
                        *pending_dispatch = None;
                        report.jobs_failed = report.jobs_failed.saturating_add(1);
                        if !self.send(pb::worker_message::Body::JobFailed(frame)).await {
                            return Err(WorkerGrpcError::StreamClosed);
                        }
                    }
                    Err(error) => {
                        if !self
                            .send_error_frame(
                                "START_REJECTED",
                                error.to_string(),
                                start.fence_epoch,
                                start.job_id.clone(),
                            )
                            .await
                        {
                            return Err(WorkerGrpcError::StreamClosed);
                        }
                    }
                }
                Ok(None)
            }
            pb::brain_message::Body::JobCancel(cancel) => {
                match self
                    .session
                    .handle_cancel(self.connection, &cancel, &mut self.supervisor)
                {
                    Ok(CancelOutcome::Confirmed { frame, .. }) => {
                        *running = None;
                        *pending_dispatch = None;
                        if let Some(frame) = frame {
                            report.cancellations_confirmed =
                                report.cancellations_confirmed.saturating_add(1);
                            if !self
                                .send(pb::worker_message::Body::JobCancelled(frame))
                                .await
                            {
                                return Err(WorkerGrpcError::StreamClosed);
                            }
                        }
                    }
                    Ok(CancelOutcome::Unconfirmed { .. }) => {
                        // No terminal frame yet: a periodic retry_cleanup must
                        // confirm exit before JobCancelled is emitted.
                    }
                    Ok(CancelOutcome::AlreadyTerminal { .. }) => {
                        // A natural terminal won the race; never emit a late
                        // JobCancelled for it.
                        *running = None;
                        *pending_dispatch = None;
                    }
                    Err(error) => {
                        if !self
                            .send_error_frame(
                                "CANCEL_REJECTED",
                                error.to_string(),
                                cancel.fence_epoch,
                                cancel.job_id.clone(),
                            )
                            .await
                        {
                            return Err(WorkerGrpcError::StreamClosed);
                        }
                    }
                }
                Ok(None)
            }
            pb::brain_message::Body::Error(error) => {
                // Record the latest Brain-reported error; a fatal one is followed
                // by stream closure, which turns it into BrainRejected.
                self.pending_brain_error = Some(error);
                Ok(None)
            }
            pb::brain_message::Body::RegisterAck(_) => Err(WorkerGrpcError::Protocol(
                "unexpected RegisterAck after registration".to_owned(),
            )),
            pb::brain_message::Body::ArtifactUploadAck(_)
            | pb::brain_message::Body::ArtifactUploadComplete(_)
            | pb::brain_message::Body::ArtifactUploadError(_)
            | pb::brain_message::Body::ArtifactUploadAborted(_) => Ok(None),
        }
    }

    /// Feed real exit evidence through the handler and emit the matching
    /// terminal frame through `WorkerSession` (which validates it, releases the
    /// supervisor handle and archives the terminal).
    async fn report_exit<H: JobResultHandler>(
        &mut self,
        job: &RunningJob,
        evidence: &ExitEvidence,
        handler: &mut H,
        report: &mut WorkerRunReport,
    ) -> Result<(), WorkerGrpcError> {
        let exit = ProcessExitInfo {
            job_id: job.job_id.clone(),
            worker_id: job.worker_id.clone(),
            attempt_id: job.attempt_id.clone(),
            attempt_no: job.attempt_no,
            fence_epoch: job.fence_epoch,
            start_token: job.start_token,
            tool_name: job.tool_name.clone(),
            exit_code: evidence.exit_code,
            evidence_detail: evidence.detail.clone(),
            started_at_ms: job.started_at_ms,
            finished_at_ms: unix_ms_now(),
        };
        match handler.on_process_exit(&exit) {
            JobOutcome::Completed { inline_json } => {
                let frame = pb::JobResult {
                    job_id: job.job_id.clone(),
                    attempt_id: job.attempt_id.clone(),
                    attempt_no: job.attempt_no,
                    fence_epoch: job.fence_epoch,
                    worker_id: job.worker_id.clone(),
                    start_token: job.start_token,
                    terminal_id: format!("{}-t{}", job.job_id, job.attempt_no),
                    payload: Some(pb::job_result::Payload::InlineJson(inline_json)),
                };
                self.session
                    .complete_job(self.connection, &frame, &mut self.supervisor)?;
                if !self.send(pb::worker_message::Body::JobResult(frame)).await {
                    return Err(WorkerGrpcError::StreamClosed);
                }
                report.jobs_completed = report.jobs_completed.saturating_add(1);
            }
            JobOutcome::Failed {
                code,
                message,
                retryable,
            } => {
                let frame = pb::JobFailed {
                    job_id: job.job_id.clone(),
                    attempt_id: job.attempt_id.clone(),
                    attempt_no: job.attempt_no,
                    fence_epoch: job.fence_epoch,
                    worker_id: job.worker_id.clone(),
                    start_token: job.start_token,
                    code,
                    message,
                    retryable,
                    failed_at_ms: unix_ms_now(),
                };
                self.session
                    .fail_job(self.connection, &frame, &mut self.supervisor)?;
                if !self.send(pb::worker_message::Body::JobFailed(frame)).await {
                    return Err(WorkerGrpcError::StreamClosed);
                }
                report.jobs_failed = report.jobs_failed.saturating_add(1);
            }
        }
        Ok(())
    }
}

fn describe_brain_message(message: &pb::BrainMessage) -> &'static str {
    match message.body {
        Some(pb::brain_message::Body::RegisterAck(_)) => "RegisterAck",
        Some(pb::brain_message::Body::HeartbeatAck(_)) => "HeartbeatAck",
        Some(pb::brain_message::Body::HeartbeatConfigAckResponse(_)) => {
            "HeartbeatConfigAckResponse"
        }
        Some(pb::brain_message::Body::JobDispatch(_)) => "JobDispatch",
        Some(pb::brain_message::Body::JobStart(_)) => "JobStart",
        Some(pb::brain_message::Body::JobCancel(_)) => "JobCancel",
        Some(pb::brain_message::Body::ArtifactUploadAck(_)) => "ArtifactUploadAck",
        Some(pb::brain_message::Body::ArtifactUploadComplete(_)) => "ArtifactUploadComplete",
        Some(pb::brain_message::Body::ArtifactUploadError(_)) => "ArtifactUploadError",
        Some(pb::brain_message::Body::ArtifactUploadAborted(_)) => "ArtifactUploadAborted",
        Some(pb::brain_message::Body::Error(_)) => "Error",
        None => "<empty BrainMessage>",
    }
}
