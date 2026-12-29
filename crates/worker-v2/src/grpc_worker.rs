//! Worker-side gRPC runner: generated tonic client + existing `WorkerSession` +
//! real `OsProcessSupervisor`.

use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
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
/// stream after the runner half-closed it. Five seconds keeps the graceful
/// half-close bounded while leaving headroom for a loaded Windows CI runner;
/// the previous one-second bound intermittently expired under full-suite and
/// GitHub-hosted Windows scheduling pressure, making existing E2E tests flaky.
pub const WORKER_GRPC_SHUTDOWN_DRAIN_TIMEOUT_MS: u64 = 5_000;

/// Deterministic reconnect policy for
/// [`WorkerGrpcRunner::run_reconnecting`].
///
/// Backoff is exponential with a hard cap and **no jitter**. Every failed
/// connect attempt and every attached cycle that ends with a retryable error
/// sleeps before the next connect attempt: the first such failure sleeps
/// `initial_backoff`, each further consecutive failure multiplies the previous
/// delay by `multiplier` (whole milliseconds, at least 1 ms) up to
/// `max_backoff`. That is what keeps a Brain which accepts the Worker and then
/// immediately drops it from becoming a hot loop.
///
/// The failure streak and delay are reset only by a **stable** connection: a
/// cycle that stayed attached for at least `reset_after` (default 30 s) and
/// then ended. At that moment the streak/delay reset to zero/`initial_backoff`
/// before the cycle's own error is accounted, so its error starts a new streak
/// at 1. A cycle shorter than `reset_after` that ends with a retryable error
/// counts as one more consecutive failure (delay keeps growing). Setting
/// `reset_after` to `Duration::ZERO` treats every successful handshake as
/// stable.
///
/// `max_attempts` bounds the number of **consecutive failures** — failed
/// connect attempts plus retryable attached-cycle endings that happened before
/// the cycle stayed attached for `reset_after` — before the loop stops with
/// [`WorkerReconnectError::Stopped`] and `exhausted: true`. `None` (the
/// default) means unlimited retries for retryable failures; permanent errors
/// always stop immediately. `Some(n)` stops after the `n`-th consecutive
/// failure has been observed, without another sleep or attempt.
///
/// The defaults are deliberately conservative for a LAN Brain: initial backoff
/// 250 ms, maximum backoff 10 s, multiplier 2.0, unlimited attempts,
/// `reset_after` 30 s.
///
/// A policy is validated when it is attached to a
/// [`WorkerGrpcRunnerConfig`] or used by
/// [`WorkerGrpcRunner::run_reconnecting`]: `initial_backoff` must be non-zero,
/// `max_backoff` must be at least `initial_backoff`, `multiplier` must be a
/// finite number >= 1.0, and `max_attempts` (when set) must be at least 1.
#[derive(Debug, Clone, PartialEq)]
pub struct WorkerReconnectPolicy {
    initial_backoff: Duration,
    max_backoff: Duration,
    multiplier: f64,
    max_attempts: Option<u32>,
    reset_after: Duration,
}

impl Default for WorkerReconnectPolicy {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_millis(10_000),
            multiplier: 2.0,
            max_attempts: None,
            reset_after: Duration::from_secs(30),
        }
    }
}

impl WorkerReconnectPolicy {
    /// Start from the default policy with a custom initial backoff. The
    /// maximum backoff is raised to `initial_backoff` when the given initial
    /// delay is larger than the default maximum.
    pub fn with_initial_backoff(mut self, initial_backoff: Duration) -> Self {
        self.initial_backoff = initial_backoff;
        if self.max_backoff < initial_backoff {
            self.max_backoff = initial_backoff;
        }
        self
    }

    /// Cap the exponential delay at `max_backoff`.
    pub fn with_max_backoff(mut self, max_backoff: Duration) -> Self {
        self.max_backoff = max_backoff;
        self
    }

    /// Multiply the delay by `multiplier` after each consecutive failure.
    pub fn with_multiplier(mut self, multiplier: f64) -> Self {
        self.multiplier = multiplier;
        self
    }

    /// Stop after `max_attempts` consecutive failures (failed connects and
    /// retryable attached-cycle endings before a stable cycle). Must be at
    /// least 1; see [`WorkerReconnectPolicy`] for the exact counting rule.
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = Some(max_attempts);
        self
    }

    /// Remove any attempt bound (retry retryable failures indefinitely).
    pub fn unlimited(mut self) -> Self {
        self.max_attempts = None;
        self
    }

    /// Minimum time a connection must stay attached before its successful
    /// handshake counts as stable and resets the failure streak and backoff.
    /// `Duration::ZERO` resets on every successful handshake. Default 30 s.
    pub fn with_reset_after(mut self, reset_after: Duration) -> Self {
        self.reset_after = reset_after;
        self
    }

    /// Delay before the first retry after a failed connect attempt.
    pub fn initial_backoff(&self) -> Duration {
        self.initial_backoff
    }

    /// Upper bound for any single backoff sleep.
    pub fn max_backoff(&self) -> Duration {
        self.max_backoff
    }

    /// Exponential growth factor applied after each consecutive failure.
    pub fn multiplier(&self) -> f64 {
        self.multiplier
    }

    /// Maximum consecutive failures, or `None` when unlimited.
    pub fn max_attempts(&self) -> Option<u32> {
        self.max_attempts
    }

    /// Minimum attached time for a cycle to count as stable and reset the
    /// failure streak and backoff.
    pub fn reset_after(&self) -> Duration {
        self.reset_after
    }

    /// The delay to sleep after `current` failed, capped at `max_backoff`.
    fn next_backoff(&self, current: Duration) -> Duration {
        let grown = current.as_secs_f64() * self.multiplier;
        let grown = Duration::from_millis((grown * 1_000.0).floor().max(1.0) as u64);
        grown.min(self.max_backoff).max(Duration::from_millis(1))
    }

    /// Validate this policy; called by [`WorkerGrpcRunner::run_reconnecting`]
    /// before any network I/O.
    pub fn validate(&self) -> Result<(), WorkerGrpcError> {
        if self.initial_backoff.is_zero() {
            return Err(WorkerGrpcError::InvalidConfig(
                "reconnect initial_backoff must be non-zero".to_owned(),
            ));
        }
        if self.max_backoff < self.initial_backoff {
            return Err(WorkerGrpcError::InvalidConfig(
                "reconnect max_backoff must be >= initial_backoff".to_owned(),
            ));
        }
        if !self.multiplier.is_finite() || self.multiplier < 1.0 {
            return Err(WorkerGrpcError::InvalidConfig(
                "reconnect multiplier must be a finite number >= 1.0".to_owned(),
            ));
        }
        if self.max_attempts == Some(0) {
            return Err(WorkerGrpcError::InvalidConfig(
                "reconnect max_attempts must be at least 1 (omit it for unlimited)".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Authentication material sent in `Hello`. Exactly one is required.
#[derive(Clone, PartialEq, Eq)]
pub enum WorkerAuth {
    /// Single-use pairing code exchanged for a long-lived credential in
    /// `RegisterAck.credential`.
    PairingCode(String),
    /// Long-lived credential from an earlier pairing.
    Credential(String),
}

impl std::fmt::Debug for WorkerAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PairingCode(_) => f.write_str("PairingCode(<redacted>)"),
            Self::Credential(_) => f.write_str("Credential(<redacted>)"),
        }
    }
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
///
/// Observer invoked when a pairing handshake issues a long-lived credential.
/// The callback runs before the first attached cycle starts; returning an error
/// stops reconnecting so a consumed pairing code is never silently lost.
type CredentialObserverFn = dyn Fn(&str, &str) -> Result<(), String> + Send + Sync;

#[derive(Clone)]
struct CredentialObserver(Arc<CredentialObserverFn>);

impl std::fmt::Debug for CredentialObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CredentialObserver(<redacted>)")
    }
}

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
    reconnect: Option<WorkerReconnectPolicy>,
    credential_observer: Option<CredentialObserver>,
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
            reconnect: None,
            credential_observer: None,
        }
    }

    /// Opt in to automatic reconnection by attaching a
    /// [`WorkerReconnectPolicy`]. The policy is used only by
    /// [`WorkerGrpcRunner::run_reconnecting`]; [`WorkerGrpcRunner::connect`]
    /// and [`WorkerGrpcRunner::run`] remain single-attempt and single-connection.
    pub fn with_reconnect(mut self, policy: WorkerReconnectPolicy) -> Self {
        self.reconnect = Some(policy);
        self
    }

    /// The reconnect policy configured with [`Self::with_reconnect`], if any.
    pub fn reconnect_policy(&self) -> Option<&WorkerReconnectPolicy> {
        self.reconnect.as_ref()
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

    /// Register a callback for a credential issued by a pairing handshake.
    /// It receives the assigned worker id and the long-lived credential. The
    /// callback is used only by [`WorkerGrpcRunner::run_reconnecting`].
    pub fn with_credential_observer<F>(mut self, observer: F) -> Self
    where
        F: Fn(&str, &str) -> Result<(), String> + Send + Sync + 'static,
    {
        self.credential_observer = Some(CredentialObserver(Arc::new(observer)));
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
        if let Some(policy) = &self.reconnect {
            policy.validate()?;
        }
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

/// A mutable reference to a handler is itself a handler, so one handler value
/// can be reused across every reconnect cycle without cloning.
impl<H: JobResultHandler + ?Sized> JobResultHandler for &mut H {
    fn on_process_exit(&mut self, exit: &ProcessExitInfo) -> JobOutcome {
        (**self).on_process_exit(exit)
    }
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

/// How one connected cycle of [`WorkerGrpcRunner::run_reconnecting`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerReconnectCycleEnd {
    /// The caller's shutdown resolved while the runner was attached; the
    /// normal cleanup/cancel-confirmation/drain path ran before returning.
    Shutdown,
    /// The cycle ended with an error (Brain closed the stream, transport
    /// failure, permanent session error, ...).
    Error,
}

/// Summary of one successful connection (one `Hello`/`RegisterAck` plus the
/// [`WorkerGrpcRunner::run`]-equivalent loop that followed) inside
/// [`WorkerGrpcRunner::run_reconnecting`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerReconnectCycle {
    /// 1-based cycle number; cycle 1 is the first successful connection.
    pub cycle: u32,
    /// Worker id assigned by this cycle's `RegisterAck`.
    pub worker_id: String,
    /// True when this cycle authenticated with the retained credential
    /// (issued by an earlier pairing or pre-provisioned in the config). Cycle 1
    /// is never a reuse.
    pub credential_reused: bool,
    /// Local shutdown or error; see [`WorkerReconnectCycleEnd`].
    pub end: WorkerReconnectCycleEnd,
    pub jobs_started: u32,
    pub jobs_completed: u32,
    pub jobs_failed: u32,
    pub cancellations_confirmed: u32,
    pub cleanup_unconfirmed: bool,
    pub drained_cleanly: bool,
}

/// Summary of [`WorkerGrpcRunner::run_reconnecting`] across all connection
/// cycles. Credentials and pairing codes are never included (only whether a
/// credential was issued or reused); error details live in
/// [`WorkerReconnectError`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerReconnectReport {
    /// Worker id assigned by the first successful `RegisterAck`, if any.
    pub worker_id: Option<String>,
    /// True when the first cycle's credential was minted by a pairing-code
    /// exchange (false for a pre-provisioned credential or no connection).
    pub credential_issued: bool,
    /// Connect attempts started by the loop (including one interrupted by
    /// local shutdown before it resolved).
    pub connection_attempts: u32,
    /// Connect attempts that returned an error.
    pub failed_connect_attempts: u32,
    /// Connect attempts that reached `RegisterAck` and entered a run cycle.
    pub connected_cycles: u32,
    /// Connect attempts after the very first attempt: initial retries while no
    /// connection has succeeded yet, plus all attempts after a cycle ended.
    /// A final successful reconnect is included.
    pub reconnect_attempts: u32,
    /// Successful cycles after the first that authenticated with the retained
    /// credential. Cycle 1 (even with a pre-provisioned credential) is not a
    /// reuse; the pairing code is never presented again after cycle 1.
    pub credential_reuses: u32,
    /// Whether the most recent successful cycle authenticated with the
    /// retained credential.
    pub last_credential_reused: bool,
    /// True when the loop ended because the caller's shutdown future resolved.
    pub shutdown_requested: bool,
    /// Sum of `jobs_started` over every cycle (including the cycle cut short
    /// by a Brain/transport failure).
    pub jobs_started: u64,
    /// Sum of `jobs_completed` over every cycle.
    pub jobs_completed: u64,
    /// Sum of `jobs_failed` over every cycle.
    pub jobs_failed: u64,
    /// Sum of `cancellations_confirmed` over every cycle.
    pub cancellations_confirmed: u64,
    /// Sum of `heartbeats_sent` over every cycle.
    pub heartbeats_sent: u64,
    /// Sum of `config_acks_sent` over every cycle.
    pub config_acks_sent: u64,
    /// True when any cycle reported unconfirmed cleanup.
    pub cleanup_unconfirmed: bool,
    /// Per-cycle summaries in connection order; `cycles.len()` equals
    /// `connected_cycles`.
    pub cycles: Vec<WorkerReconnectCycle>,
}

impl WorkerReconnectReport {
    fn new() -> Self {
        Self {
            worker_id: None,
            credential_issued: false,
            connection_attempts: 0,
            failed_connect_attempts: 0,
            connected_cycles: 0,
            reconnect_attempts: 0,
            credential_reuses: 0,
            last_credential_reused: false,
            shutdown_requested: false,
            jobs_started: 0,
            jobs_completed: 0,
            jobs_failed: 0,
            cancellations_confirmed: 0,
            heartbeats_sent: 0,
            config_acks_sent: 0,
            cleanup_unconfirmed: false,
            cycles: Vec::new(),
        }
    }

    fn absorb(&mut self, cycle: &WorkerReconnectCycle) {
        self.jobs_started = self
            .jobs_started
            .saturating_add(u64::from(cycle.jobs_started));
        self.jobs_completed = self
            .jobs_completed
            .saturating_add(u64::from(cycle.jobs_completed));
        self.jobs_failed = self
            .jobs_failed
            .saturating_add(u64::from(cycle.jobs_failed));
        self.cancellations_confirmed = self
            .cancellations_confirmed
            .saturating_add(u64::from(cycle.cancellations_confirmed));
        self.cleanup_unconfirmed |= cycle.cleanup_unconfirmed;
    }
}

/// Why [`WorkerGrpcRunner::run_reconnecting`] returned without a report in
/// `Ok`.
#[derive(Debug)]
pub enum WorkerReconnectError {
    /// Configuration or policy validation failed before any connection was
    /// attempted.
    Config(WorkerGrpcError),
    /// The reconnect loop stopped on an error. `report` has the attempts,
    /// cycles and job totals observed so far; `exhausted` is true when the
    /// policy's `max_attempts` bound on consecutive failed connects was hit.
    Stopped {
        report: WorkerReconnectReport,
        error: WorkerGrpcError,
        exhausted: bool,
    },
}

impl WorkerReconnectError {
    /// The error that stopped the loop (or the configuration error).
    pub fn error(&self) -> &WorkerGrpcError {
        match self {
            Self::Config(error) => error,
            Self::Stopped { error, .. } => error,
        }
    }

    /// The partial report when the loop stopped on an error; `None` for a
    /// configuration error (nothing was attempted).
    pub fn report(&self) -> Option<&WorkerReconnectReport> {
        match self {
            Self::Config(_) => None,
            Self::Stopped { report, .. } => Some(report),
        }
    }

    /// True when `max_attempts` consecutive failed connects were reached.
    pub fn exhausted(&self) -> bool {
        matches!(
            self,
            Self::Stopped {
                exhausted: true,
                ..
            }
        )
    }

    /// Consume the error, returning its partial report and underlying cause.
    pub fn into_report_and_error(self) -> Option<(WorkerReconnectReport, WorkerGrpcError, bool)> {
        match self {
            Self::Config(_) => None,
            Self::Stopped {
                report,
                error,
                exhausted,
            } => Some((report, error, exhausted)),
        }
    }
}

impl std::fmt::Display for WorkerReconnectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Config(error) => write!(f, "invalid reconnect configuration: {error}"),
            Self::Stopped {
                exhausted: true,
                error,
                report,
            } => write!(
                f,
                "worker reconnect loop exhausted max_attempts after {} failed connect attempt(s): {error}",
                report.failed_connect_attempts
            ),
            Self::Stopped {
                exhausted: false,
                error,
                ..
            } => write!(f, "worker reconnect loop stopped: {error}"),
        }
    }
}

impl std::error::Error for WorkerReconnectError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Config(error) => error,
            Self::Stopped { error, .. } => error,
        })
    }
}

/// Whether a `connect` or `run` error is transient for the reconnect loop.
///
/// Retryable: transport errors, a closed stream, handshake timeouts, gRPC
/// statuses `Unavailable`, `Cancelled`, `DeadlineExceeded`, `Aborted`,
/// `Unknown`, `ResourceExhausted` and `Internal`, and the Brain rejections
/// `SERVER_SHUTTING_DOWN` (graceful Brain stop) and `ALREADY_CONNECTED`
/// (the Brain has not noticed the previous stream died yet).
///
/// Everything else is permanent: authentication/credential rejections
/// (`UNAUTHENTICATED`, `INVALID_HELLO`, `INCOMPATIBLE_PROTOCOL`,
/// `HEARTBEAT_CONFIG_REJECTED`, ...), protocol violations, invalid config,
/// worker-session/heartbeat/supervisor failures. Retrying those would only
/// spin or hide a real bug.
fn is_retryable_worker_error(error: &WorkerGrpcError) -> bool {
    use tonic::Code;
    match error {
        WorkerGrpcError::Transport(_)
        | WorkerGrpcError::StreamClosed
        | WorkerGrpcError::HandshakeTimeout(_) => true,
        WorkerGrpcError::Status(status) => matches!(
            status.code(),
            Code::Unavailable
                | Code::Cancelled
                | Code::DeadlineExceeded
                | Code::Aborted
                | Code::Unknown
                | Code::ResourceExhausted
                | Code::Internal
        ),
        WorkerGrpcError::BrainRejected { code, .. } => {
            matches!(code.as_str(), "SERVER_SHUTTING_DOWN" | "ALREADY_CONNECTED")
        }
        _ => false,
    }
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

/// Pairing/credential state retained across reconnect attempts. Deliberately
/// not `Debug`/`Clone` so it is never formatted into logs or reports.
struct SavedAuth {
    worker_id: String,
    credential: String,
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
        self,
        handler: H,
        shutdown: F,
    ) -> Result<WorkerRunReport, WorkerGrpcError>
    where
        H: JobResultHandler,
        F: Future<Output = ()> + Send,
    {
        let (report, outcome) = self.run_with_report(handler, shutdown).await;
        match outcome {
            Ok(WorkerRunExit::Shutdown) => Ok(report),
            Ok(WorkerRunExit::ServerClosed) => Err(WorkerGrpcError::StreamClosed),
            Err(error) => Err(error),
        }
    }

    /// Drive the connection, returning the report even when the cycle ended by
    /// an error (the reconnect loop aggregates job counters from every cycle,
    /// including ones cut short by a Brain shutdown or transport failure).
    async fn run_with_report<H, F>(
        mut self,
        mut handler: H,
        shutdown: F,
    ) -> (WorkerRunReport, Result<WorkerRunExit, WorkerGrpcError>)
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
        // After half-close the Brain may still deliver frames that were
        // already in flight (notably `HeartbeatAck` for a heartbeat sent just
        // before shutdown) before it observes our EOF and ends its half. Keep
        // reading until EOF; a single message read would misreport those
        // ordinary trailing frames as a failed drain (observed on loaded local
        // and GitHub-hosted Windows runs). An error or expiry still means the
        // Brain did not end the stream cleanly.
        report.drained_cleanly = tokio::time::timeout(
            Duration::from_millis(WORKER_GRPC_SHUTDOWN_DRAIN_TIMEOUT_MS),
            async {
                loop {
                    match self.inbound.message().await {
                        Ok(None) => break true,
                        Ok(Some(_)) => continue,
                        Err(_) => break false,
                    }
                }
            },
        )
        .await
        .unwrap_or(false);
        let outcome = match loop_result {
            Ok(exit) => {
                report.exit = exit;
                if exit == WorkerRunExit::ServerClosed {
                    Err(self
                        .pending_brain_error
                        .take()
                        .map(|error| WorkerGrpcError::BrainRejected {
                            code: error.code,
                            message: error.message,
                        })
                        .unwrap_or(WorkerGrpcError::StreamClosed))
                } else {
                    Ok(exit)
                }
            }
            Err(error) => Err(error),
        };
        (report, outcome)
    }

    /// Run the Worker against the Brain with automatic reconnection.
    ///
    /// This is the opt-in reconnect entry point. `config` must carry
    /// [`WorkerGrpcRunnerConfig::with_reconnect`]; the existing
    /// [`Self::connect`] + [`Self::run`] API stays single-connection and is
    /// not affected by the policy.
    ///
    /// # Semantics
    ///
    /// * **First connection.** The first connect attempt uses the configured
    ///   `pairing_code` or `credential` verbatim. If it fails with a retryable
    ///   error (Brain not started yet, connection refused, handshake timeout,
    ///   `ALREADY_CONNECTED`, `SERVER_SHUTTING_DOWN`, ...) the loop sleeps
    ///   `initial_backoff` and retries the same auth; it never busy-loops.
    ///   Non-retryable failures (for example `UNAUTHENTICATED`) stop
    ///   immediately with [`WorkerReconnectError::Stopped`].
    /// * **Credential reuse.** As soon as one `Hello` -> `RegisterAck` succeeds
    ///   with a pairing code, the issued credential and assigned worker id are
    ///   retained. Every later connect attempt authenticates with that
    ///   credential and worker id; the consumed pairing code is never sent
    ///   again. A pre-provisioned credential is likewise reused.
    /// * **Retry classification.** Transport errors, a closed stream,
    ///   handshake timeouts, gRPC statuses `Unavailable`, `Cancelled`,
    ///   `DeadlineExceeded`, `Aborted`, `Unknown`, `ResourceExhausted` and
    ///   `Internal`, and the Brain rejections `SERVER_SHUTTING_DOWN`
    ///   (graceful Brain stop) and `ALREADY_CONNECTED` (the Brain has not yet
    ///   noticed the old stream died) are retried. Everything else is
    ///   permanent: auth/credential rejections (`UNAUTHENTICATED`,
    ///   `INVALID_HELLO`, `INCOMPATIBLE_PROTOCOL`,
    ///   `HEARTBEAT_CONFIG_REJECTED`, ...), protocol violations, invalid
    ///   config and worker session/heartbeat/supervisor failures.
    /// * **Backoff.** Deterministic exponential backoff without jitter. Both a
    ///   failed connect attempt and an attached cycle that ends with a
    ///   retryable error count as failures: the loop sleeps the current delay
    ///   (`initial_backoff` for the first consecutive failure) before dialing
    ///   again, and multiplies the next delay by `multiplier` (whole
    ///   milliseconds, at least 1 ms) up to `max_backoff`. A cycle that stayed
    ///   attached for at least `reset_after` before ending is stable: when it
    ///   ends, the streak and delay reset (so its own error, if any, becomes
    ///   failure 1 of a new streak). A Brain that repeatedly accepts the Worker
    ///   and quickly drops it is therefore still backed off and counted, never
    ///   a hot loop. `max_attempts = Some(n)` stops with
    ///   [`WorkerReconnectError::Stopped`] and `exhausted: true` once `n`
    ///   consecutive failures have been observed; the failure that reaches the
    ///   bound is not followed by another sleep or attempt. `None` retries
    ///   retryable failures forever.
    /// * **Disconnect.** When an attached cycle ends because the Brain closed
    ///   the stream, shut down, or the transport dropped, the runner runs its
    ///   existing cleanup (running processes are terminated and exit-confirmed,
    ///   never reported as completed), aggregates that cycle's counters
    ///   (including cycles cut short by the error), and starts a fresh
    ///   reconnect attempt sequence after the backoff delay described above.
    ///   Every cycle gets a fresh
    ///   `WorkerSession` (as in [`Self::connect`]); only the Brain's durable
    ///   state decides what may be dispatched after the reconnect. An attempt
    ///   the Brain already considers Running is recovered as `Unknown` and is
    ///   never re-dispatched automatically.
    /// * **Local shutdown.** The caller's `shutdown` future is observed while
    ///   connecting, while sleeping in backoff, and while attached. When it
    ///   resolves: a pending connect is dropped, a backoff sleep wakes
    ///   immediately, and an attached cycle performs the same cleanup/drain as
    ///   [`Self::run`] before returning. The function then returns
    ///   `Ok(report)` with `shutdown_requested == true` and starts no further
    ///   attempts. A connect interrupted by shutdown was still counted in
    ///   `connection_attempts` / `reconnect_attempts` but is neither a
    ///   success nor a failure.
    /// * **Job handler.** The same `handler` value is reused across every
    ///   cycle.
    ///
    /// # Limitations
    ///
    /// No jitter, no DNS refresh or address discovery, no multi-Brain failover
    /// or HA: every attempt dials the same configured `brain_url`. A pairing
    /// code is single-use: if a `Hello`/`RegisterAck` exchange consumes it but
    /// the response is lost (e.g. a `RegisterAck` timeout, or local shutdown
    /// right after `Hello`), no credential was learned and the next attempt
    /// with the pairing code is rejected as `UNAUTHENTICATED`, which stops the
    /// loop with an error; re-pair out of band to recover. The runner never
    /// logs credentials or pairing codes.
    // The error intentionally carries the partial `WorkerReconnectReport` for
    // observability on a permanent failure or an exhausted attempt bound.
    #[allow(clippy::result_large_err)]
    pub async fn run_reconnecting<H, F>(
        config: WorkerGrpcRunnerConfig,
        mut handler: H,
        shutdown: F,
    ) -> Result<WorkerReconnectReport, WorkerReconnectError>
    where
        H: JobResultHandler,
        F: Future<Output = ()> + Send,
    {
        let policy = config.reconnect.clone().ok_or_else(|| {
            WorkerReconnectError::Config(WorkerGrpcError::InvalidConfig(
                "WorkerGrpcRunner::run_reconnecting requires WorkerGrpcRunnerConfig::with_reconnect(policy)".to_owned(),
            ))
        })?;
        config.validate().map_err(WorkerReconnectError::Config)?;
        policy.validate().map_err(WorkerReconnectError::Config)?;

        let mut report = WorkerReconnectReport::new();
        // The credential this loop may authenticate with. A pre-provisioned
        // credential is known before the first attempt; a pairing credential
        // is learned from the first successful RegisterAck.
        let mut saved_auth: Option<SavedAuth> = match &config.auth {
            Some(WorkerAuth::Credential(credential)) => Some(SavedAuth {
                worker_id: config.worker_id.clone().unwrap_or_default(),
                credential: credential.clone(),
            }),
            _ => None,
        };
        // Every attempt uses `attempt_config`. After the first successful
        // connection this is rebuilt from `saved_auth` only, so a consumed
        // pairing code can never be replayed, even on retry paths.
        let mut attempt_config = config.clone();
        let mut backoff = policy.initial_backoff;
        let mut consecutive_failures: u32 = 0;
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let shutdown_driver = async move {
            shutdown.await;
            let _ = cancel_tx.send(true);
        };
        tokio::pin!(shutdown_driver);
        let mut shutdown_seen = false;
        loop {
            if shutdown_seen {
                break;
            }
            let attempt_uses_saved = saved_auth.is_some()
                && matches!(attempt_config.auth, Some(WorkerAuth::Credential(_)));
            if report.connection_attempts > 0 {
                report.reconnect_attempts = report.reconnect_attempts.saturating_add(1);
            }
            report.connection_attempts = report.connection_attempts.saturating_add(1);
            // --- Connect (one attempt, cancellable by local shutdown) ---
            let connect_result = {
                let connecting = Self::connect(attempt_config.clone());
                tokio::pin!(connecting);
                tokio::select! {
                    biased;
                    _ = &mut shutdown_driver, if !shutdown_seen => {
                        shutdown_seen = true;
                        None
                    }
                    result = &mut connecting => Some(result),
                }
            };
            let Some(connect_result) = connect_result else {
                break;
            };
            let runner = match connect_result {
                Ok(runner) => runner,
                Err(error) => {
                    report.failed_connect_attempts =
                        report.failed_connect_attempts.saturating_add(1);
                    if !is_retryable_worker_error(&error) {
                        return Err(WorkerReconnectError::Stopped {
                            report,
                            error,
                            exhausted: false,
                        });
                    }
                    consecutive_failures = consecutive_failures.saturating_add(1);
                    if policy
                        .max_attempts
                        .is_some_and(|max| consecutive_failures >= max)
                    {
                        return Err(WorkerReconnectError::Stopped {
                            report,
                            error,
                            exhausted: true,
                        });
                    }
                    // Backoff sleep, interruptible by local shutdown.
                    tokio::select! {
                        biased;
                        _ = &mut shutdown_driver, if !shutdown_seen => {
                            shutdown_seen = true;
                        }
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    if shutdown_seen {
                        break;
                    }
                    backoff = policy.next_backoff(backoff);
                    continue;
                }
            };

            // --- Connected: retain credential, update report ---
            // The failure streak and backoff are reset only once this cycle
            // has stayed attached for `reset_after`; see the retry accounting
            // after the cycle ends.
            let attached_at = tokio::time::Instant::now();
            let worker_id = runner.worker_id().to_owned();
            let credential_issued = runner.credential_was_issued();
            if report.connected_cycles == 0 {
                report.worker_id = Some(worker_id.clone());
                report.credential_issued = credential_issued;
            }
            if let Some(credential) = runner.credential() {
                saved_auth = Some(SavedAuth {
                    worker_id: worker_id.clone(),
                    credential: credential.to_owned(),
                });
                if credential_issued {
                    if let Some(observer) = attempt_config.credential_observer.as_ref() {
                        if let Err(message) = (observer.0)(&worker_id, credential) {
                            return Err(WorkerReconnectError::Stopped {
                                report,
                                error: WorkerGrpcError::InvalidConfig(format!(
                                    "failed to persist issued Worker credential: {message}"
                                )),
                                exhausted: false,
                            });
                        }
                    }
                }
            }
            let credential_reused =
                report.connected_cycles > 0 && attempt_uses_saved && saved_auth.is_some();
            if credential_reused {
                report.credential_reuses = report.credential_reuses.saturating_add(1);
            }
            report.last_credential_reused = credential_reused;
            report.connected_cycles = report.connected_cycles.saturating_add(1);
            let cycle_no = report.connected_cycles;

            // From now on every future attempt uses the retained credential.
            // Never keep a pairing code for any retry after this point.
            match saved_auth.as_ref() {
                Some(saved) => {
                    attempt_config.auth = Some(WorkerAuth::Credential(saved.credential.clone()));
                    attempt_config.worker_id = Some(saved.worker_id.clone());
                }
                None => {
                    // Defensive: a conforming Brain always issues a credential
                    // for pairing auth. Without one the loop cannot reconnect
                    // without replaying a consumed single-use pairing code.
                    if matches!(attempt_config.auth, Some(WorkerAuth::PairingCode(_))) {
                        let error = WorkerGrpcError::Protocol(
                            "pairing succeeded but the Brain issued no credential; refusing to replay a single-use pairing code on reconnect".to_owned(),
                        );
                        return Err(WorkerReconnectError::Stopped {
                            report,
                            error,
                            exhausted: false,
                        });
                    }
                }
            }

            // --- Attached run; shutdown is relayed through the watch channel ---
            let mut cycle_cancel_rx = cancel_rx.clone();
            let cycle_shutdown = async move {
                if *cycle_cancel_rx.borrow() {
                    return;
                }
                let _ = cycle_cancel_rx.changed().await;
            };
            let cycle_future = runner.run_with_report(&mut handler, cycle_shutdown);
            tokio::pin!(cycle_future);
            let (cycle_report, cycle_result) = loop {
                if shutdown_seen {
                    break cycle_future.await;
                }
                tokio::select! {
                    biased;
                    result = &mut cycle_future => break result,
                    _ = &mut shutdown_driver => {
                        shutdown_seen = true;
                    }
                }
            };

            let cycle_end = if matches!(cycle_result, Ok(WorkerRunExit::Shutdown)) {
                WorkerReconnectCycleEnd::Shutdown
            } else {
                WorkerReconnectCycleEnd::Error
            };
            // Aggregate every counter, including cycles that ended by error.
            let cycle = WorkerReconnectCycle {
                cycle: cycle_no,
                worker_id,
                credential_reused,
                end: cycle_end,
                jobs_started: cycle_report.jobs_started,
                jobs_completed: cycle_report.jobs_completed,
                jobs_failed: cycle_report.jobs_failed,
                cancellations_confirmed: cycle_report.cancellations_confirmed,
                cleanup_unconfirmed: cycle_report.cleanup_unconfirmed,
                drained_cleanly: cycle_report.drained_cleanly,
            };
            report.absorb(&cycle);
            report.heartbeats_sent = report
                .heartbeats_sent
                .saturating_add(u64::from(cycle_report.heartbeats_sent));
            report.config_acks_sent = report
                .config_acks_sent
                .saturating_add(u64::from(cycle_report.config_acks_sent));
            report.cycles.push(cycle);

            if shutdown_seen || matches!(cycle_result, Ok(WorkerRunExit::Shutdown)) {
                // Local shutdown was observed. The cycle already ran the full
                // cleanup/drain path; never start another connection.
                break;
            }
            // A cycle that stayed attached long enough is a stable connection:
            // it resets the streak/backoff before its own ending is accounted,
            // so a retryable error after a stable cycle starts a new streak at
            // 1 and sleeps `initial_backoff`. A short-lived cycle (accepted
            // then quickly dropped by the Brain) does not reset anything.
            if attached_at.elapsed() >= policy.reset_after {
                consecutive_failures = 0;
                backoff = policy.initial_backoff;
            }
            let error = match cycle_result {
                // `run_with_report` reports ServerClosed as Err; defensive.
                Ok(WorkerRunExit::ServerClosed) => WorkerGrpcError::StreamClosed,
                // Already handled by the shutdown break above.
                Ok(WorkerRunExit::Shutdown) => break,
                Err(error) => error,
            };
            if !is_retryable_worker_error(&error) {
                return Err(WorkerReconnectError::Stopped {
                    report,
                    error,
                    exhausted: false,
                });
            }
            // A retryable attached-cycle failure enters the same bounded
            // exponential backoff and consecutive-failure accounting as a
            // failed connect attempt. Without this, a Brain that accepts and
            // immediately drops the Worker would spin without any delay.
            consecutive_failures = consecutive_failures.saturating_add(1);
            if policy
                .max_attempts
                .is_some_and(|max| consecutive_failures >= max)
            {
                return Err(WorkerReconnectError::Stopped {
                    report,
                    error,
                    exhausted: true,
                });
            }
            // Backoff sleep, interruptible by local shutdown.
            tokio::select! {
                biased;
                _ = &mut shutdown_driver, if !shutdown_seen => {
                    shutdown_seen = true;
                }
                _ = tokio::time::sleep(backoff) => {}
            }
            if shutdown_seen {
                break;
            }
            backoff = policy.next_backoff(backoff);
        }

        report.shutdown_requested = true;
        Ok(report)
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

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    fn rejected(code: &str) -> WorkerGrpcError {
        WorkerGrpcError::BrainRejected {
            code: code.to_owned(),
            message: "test rejection".to_owned(),
        }
    }

    #[test]
    fn reconnect_policy_defaults_and_backoff_are_deterministic() {
        let policy = WorkerReconnectPolicy::default();
        assert_eq!(policy.initial_backoff(), Duration::from_millis(250));
        assert_eq!(policy.max_backoff(), Duration::from_millis(10_000));
        assert_eq!(policy.multiplier(), 2.0);
        assert_eq!(policy.max_attempts(), None);
        assert_eq!(policy.reset_after(), Duration::from_secs(30));
        assert!(policy.validate().is_ok());

        // No jitter: doubling from 250 ms caps at 10 s.
        let mut delay = policy.initial_backoff();
        for want_ms in [250u64, 500, 1_000, 2_000, 4_000, 8_000, 10_000, 10_000] {
            assert_eq!(delay, Duration::from_millis(want_ms));
            delay = policy.next_backoff(delay);
        }
        assert_eq!(
            policy.next_backoff(Duration::from_millis(250)),
            Duration::from_millis(500)
        );
    }

    #[test]
    fn reconnect_policy_builders_and_validation() {
        let policy = WorkerReconnectPolicy::default()
            .with_initial_backoff(Duration::from_millis(20))
            .with_max_backoff(Duration::from_millis(80))
            .with_multiplier(1.5)
            .with_max_attempts(5)
            .with_reset_after(Duration::from_millis(50));
        assert_eq!(policy.initial_backoff(), Duration::from_millis(20));
        assert_eq!(policy.max_backoff(), Duration::from_millis(80));
        assert_eq!(policy.multiplier(), 1.5);
        assert_eq!(policy.max_attempts(), Some(5));
        assert_eq!(policy.reset_after(), Duration::from_millis(50));
        assert!(policy.validate().is_ok());
        assert_eq!(
            policy.next_backoff(Duration::from_millis(20)),
            Duration::from_millis(30)
        );
        assert_eq!(
            policy.next_backoff(Duration::from_millis(30)),
            Duration::from_millis(45)
        );
        assert_eq!(
            policy.next_backoff(Duration::from_millis(45)),
            Duration::from_millis(67)
        );
        assert_eq!(
            policy.next_backoff(Duration::from_millis(67)),
            Duration::from_millis(80)
        );
        assert_eq!(policy.unlimited().max_attempts(), None);

        // Raising the initial delay above the default cap also raises the cap.
        let raised = WorkerReconnectPolicy::default().with_initial_backoff(Duration::from_secs(60));
        assert_eq!(raised.max_backoff(), Duration::from_secs(60));
        assert!(raised.validate().is_ok());

        let invalid = [
            (
                WorkerReconnectPolicy::default().with_initial_backoff(Duration::ZERO),
                "initial",
            ),
            (
                WorkerReconnectPolicy::default().with_max_backoff(Duration::from_millis(1)),
                "max",
            ),
            (
                WorkerReconnectPolicy::default().with_multiplier(0.5),
                "multiplier",
            ),
            (
                WorkerReconnectPolicy::default().with_multiplier(f64::NAN),
                "multiplier",
            ),
            (
                WorkerReconnectPolicy::default().with_max_attempts(0),
                "max_attempts",
            ),
        ];
        for (policy, needle) in invalid {
            match policy.validate() {
                Err(WorkerGrpcError::InvalidConfig(message)) => {
                    assert!(
                        message.contains(needle),
                        "{message:?} should mention {needle:?}"
                    );
                }
                other => panic!("expected InvalidConfig mentioning {needle:?}, got {other:?}"),
            }
        }
    }

    #[test]
    fn reconnect_error_classification_is_conservative() {
        // Transient connectivity/Brain-shutdown conditions are retried.
        for error in [
            WorkerGrpcError::StreamClosed,
            WorkerGrpcError::HandshakeTimeout("Attach"),
            rejected("SERVER_SHUTTING_DOWN"),
            rejected("ALREADY_CONNECTED"),
        ] {
            assert!(
                is_retryable_worker_error(&error),
                "{error:?} should be retryable"
            );
        }
        for code in [
            Code::Unavailable,
            Code::Cancelled,
            Code::DeadlineExceeded,
            Code::Aborted,
            Code::Unknown,
            Code::ResourceExhausted,
            Code::Internal,
        ] {
            let error = WorkerGrpcError::Status(Box::new(tonic::Status::new(code, "transient")));
            assert!(
                is_retryable_worker_error(&error),
                "{code:?} should be retryable"
            );
        }

        // Authentication/protocol/config/session failures are permanent.
        for error in [
            rejected("UNAUTHENTICATED"),
            rejected("INVALID_HELLO"),
            rejected("INCOMPATIBLE_PROTOCOL"),
            rejected("HEARTBEAT_CONFIG_REJECTED"),
            WorkerGrpcError::Protocol("bad frame".to_owned()),
            WorkerGrpcError::InvalidConfig("bad config".to_owned()),
        ] {
            assert!(
                !is_retryable_worker_error(&error),
                "{error:?} should be permanent"
            );
        }
        for code in [
            Code::Unauthenticated,
            Code::PermissionDenied,
            Code::InvalidArgument,
            Code::Unimplemented,
            Code::FailedPrecondition,
            Code::NotFound,
        ] {
            let error = WorkerGrpcError::Status(Box::new(tonic::Status::new(code, "permanent")));
            assert!(
                !is_retryable_worker_error(&error),
                "{code:?} should be permanent"
            );
        }
    }

    #[test]
    fn reconnect_report_aggregates_cycle_and_job_totals() {
        let mut report = WorkerReconnectReport::new();
        let first = WorkerReconnectCycle {
            cycle: 1,
            worker_id: "worker-a".to_owned(),
            credential_reused: false,
            end: WorkerReconnectCycleEnd::Error,
            jobs_started: 1,
            jobs_completed: 1,
            jobs_failed: 0,
            cancellations_confirmed: 1,
            cleanup_unconfirmed: false,
            drained_cleanly: true,
        };
        let mut second = first.clone();
        second.cycle = 2;
        second.credential_reused = true;
        second.end = WorkerReconnectCycleEnd::Shutdown;
        second.jobs_started = 2;
        second.jobs_completed = 1;
        second.jobs_failed = 1;
        second.cleanup_unconfirmed = true;
        report.absorb(&first);
        report.absorb(&second);
        assert_eq!(report.jobs_started, 3);
        assert_eq!(report.jobs_completed, 2);
        assert_eq!(report.jobs_failed, 1);
        assert_eq!(report.cancellations_confirmed, 2);
        assert!(report.cleanup_unconfirmed);
    }

    #[tokio::test]
    async fn run_reconnecting_requires_an_explicit_reconnect_policy() {
        let config = WorkerGrpcRunnerConfig::new("http://127.0.0.1:1", "instance-no-policy")
            .with_worker_id("worker-no-policy")
            .with_credential("credential-not-used");
        let error = match WorkerGrpcRunner::run_reconnecting(
            config,
            ExitStatusHandler,
            std::future::pending::<()>(),
        )
        .await
        {
            Ok(report) => panic!("missing policy must be rejected, got {report:?}"),
            Err(error) => error,
        };
        match &error {
            WorkerReconnectError::Config(WorkerGrpcError::InvalidConfig(message)) => {
                assert!(
                    message.contains("with_reconnect"),
                    "unexpected message: {message}"
                );
            }
            other => panic!("expected Config(InvalidConfig), got {other:?}"),
        }
        assert!(error.report().is_none());
        assert!(!error.exhausted());
        assert!(error.into_report_and_error().is_none());
    }
}
