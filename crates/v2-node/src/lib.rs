//! Experimental standalone V2 node executables: a gRPC Brain server and a
//! reconnecting Worker runner.
//!
//! This crate is a thin process wrapper around the real
//! [`personal_agent_worker_v2::grpc`] runtime. It adds:
//!
//! * CLI help and validated environment configuration ([`BrainConfig`],
//!   [`WorkerConfig`]); configuration errors name the variable but never echo
//!   its value, and `Debug` output redacts pairing codes and credentials.
//! * [`run_brain`] / [`run_worker`] entry points with an injectable shutdown
//!   future (the binaries pass Ctrl-C).
//! * Safe progress lines on stdout: a ready line, and for the Brain
//!   `worker_online` / `worker_offline` events. No pairing code, credential,
//!   certificate/key bytes or raw Brain URL is ever printed.
//!
//! It is deliberately **not** a production node: there is no enqueue/admin
//! HTTP endpoint, no service manager integration, and a Worker never writes the
//! credential it obtained by pairing to disk. See the crate README for the
//! operational limits.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use personal_agent_worker_v2::grpc::{
    BrainGrpcConfig, BrainGrpcHandle, BrainGrpcServer, ExitStatusHandler, WorkerGrpcError,
    WorkerGrpcRunner, WorkerGrpcRunnerConfig, WorkerReconnectError, WorkerReconnectPolicy,
};
use personal_agent_worker_v2::routing::BrainState;
use tokio::sync::watch;

/// Default Brain bind address (loopback only).
pub const DEFAULT_BRAIN_BIND: &str = "127.0.0.1:50071";
/// Default requested/assigned worker id for pairing on the Brain.
pub const DEFAULT_PAIRING_WORKER_ID: &str = "worker-1";
/// Default initial reconnect backoff for the Worker.
pub const DEFAULT_RECONNECT_INITIAL_MS: u64 = 250;
/// Default maximum reconnect backoff for the Worker.
pub const DEFAULT_RECONNECT_MAX_MS: u64 = 10_000;

/// Every environment variable read by the two binaries. Tests remove all of
/// them from spawned children so the host environment cannot change behavior.
pub const NODE_ENV_VARS: &[&str] = &[
    "PA_V2_BRAIN_BIND",
    "PA_V2_BRAIN_DB",
    "PA_V2_BRAIN_PAIRING_CODE",
    "PA_V2_BRAIN_PAIRING_WORKER",
    "PA_V2_BRAIN_WORKER_ID",
    "PA_V2_BRAIN_WORKER_CREDENTIAL",
    "PA_V2_BRAIN_TLS_CERT_FILE",
    "PA_V2_BRAIN_TLS_KEY_FILE",
    "PA_V2_BRAIN_TLS_CLIENT_CA_FILE",
    "PA_V2_WORKER_BRAIN_URL",
    "PA_V2_WORKER_INSTANCE_ID",
    "PA_V2_WORKER_ID",
    "PA_V2_WORKER_PAIRING_CODE",
    "PA_V2_WORKER_CREDENTIAL",
    "PA_V2_WORKER_CREDENTIAL_FILE",
    "PA_V2_WORKER_RECONNECT_INITIAL_MS",
    "PA_V2_WORKER_RECONNECT_MAX_MS",
    "PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS",
    "PA_V2_WORKER_TLS_CA_FILE",
    "PA_V2_WORKER_TLS_DOMAIN",
    "PA_V2_WORKER_TLS_CLIENT_CERT_FILE",
    "PA_V2_WORKER_TLS_CLIENT_KEY_FILE",
];

const BRAIN_HELP: &str = concat!(
    "personal-agent-v2-brain ",
    env!("CARGO_PKG_VERSION"),
    " - experimental standalone V2 Brain (gRPC Brain/Worker service)\n",
    "\n",
    "USAGE:\n",
    "    personal-agent-v2-brain [--help]\n",
    "\n",
    "All configuration comes from the environment; no secret is accepted on the\n",
    "command line. Value errors name the variable and never echo its value.\n",
    "\n",
    "ENVIRONMENT:\n",
    "    PA_V2_BRAIN_BIND                  Socket address to listen on.\n",
    "                                      Default: 127.0.0.1:50071. Port 0 asks the OS\n",
    "                                      for a free port; the ready line reports it.\n",
    "    PA_V2_BRAIN_DB                    Optional SQLite state path. When set the\n",
    "                                      Brain uses the durable runtime and reopens\n",
    "                                      this database on restart. When unset state\n",
    "                                      is in memory only.\n",
    "    PA_V2_BRAIN_PAIRING_CODE          Optional single-use pairing code.\n",
    "    PA_V2_BRAIN_PAIRING_WORKER        Worker id bound to the pairing code.\n",
    "                                      Default when a code is set: worker-1.\n",
    "    PA_V2_BRAIN_WORKER_ID             Pre-provisioned worker id; requires\n",
    "                                      PA_V2_BRAIN_WORKER_CREDENTIAL.\n",
    "    PA_V2_BRAIN_WORKER_CREDENTIAL     Pre-provisioned credential for that id.\n",
    "    PA_V2_BRAIN_TLS_CERT_FILE         Server certificate chain PEM (leaf first).\n",
    "                                      Requires PA_V2_BRAIN_TLS_KEY_FILE.\n",
    "    PA_V2_BRAIN_TLS_KEY_FILE          Matching server private key PEM.\n",
    "    PA_V2_BRAIN_TLS_CLIENT_CA_FILE    Optional client CA PEM; when set the\n",
    "                                      Brain requires mutual TLS from Workers.\n",
    "\n",
    "OUTPUT (stdout, one line per event):\n",
    "    personal-agent-v2-brain: ready addr=<addr> mode=<durable|memory> tls=<none|tls|mtls> pairing=<bool> provisioned_credential=<bool>\n",
    "    personal-agent-v2-brain: event=worker_online worker_id=<quoted id>\n",
    "    personal-agent-v2-brain: event=worker_offline worker_id=<quoted id>\n",
    "    personal-agent-v2-brain: stopped addr=<addr>\n",
    "\n",
    "The Brain does not expose an enqueue/admin endpoint. Jobs are enqueued by an\n",
    "embedding process holding a BrainGrpcHandle. Ctrl-C requests a graceful stop.\n",
    "This node is experimental and not the default V1 runtime.\n",
);

const WORKER_HELP: &str = concat!(
    "personal-agent-v2-worker ",
    env!("CARGO_PKG_VERSION"),
    " - experimental standalone V2 Worker (connects to a V2 Brain over gRPC)\n",
    "\n",
    "USAGE:\n",
    "    personal-agent-v2-worker [--help]\n",
    "\n",
    "All configuration comes from the environment; no secret is accepted on the\n",
    "command line. Value errors name the variable and never echo its value. The\n",
    "Worker never writes pairing codes, credentials or metrics to stdout/stderr.\n",
    "\n",
    "ENVIRONMENT:\n",
    "    PA_V2_WORKER_BRAIN_URL                Required. Brain URL starting with\n",
    "                                          http:// or https://.\n",
    "    PA_V2_WORKER_INSTANCE_ID              Optional instance id. Default:\n",
    "                                          <hostname>-pid<process id>.\n",
    "    PA_V2_WORKER_PAIRING_CODE             Single-use pairing code (one auth\n",
    "                                          mode). The Brain issues the credential;\n",
    "                                          it is kept in memory, or persisted\n",
    "                                          atomically when CREDENTIAL_FILE is set.\n",
    "    PA_V2_WORKER_ID                       Worker id. Optional requested id\n",
    "                                          with pairing; required with a\n",
    "                                          pre-provisioned credential.\n",
    "    PA_V2_WORKER_CREDENTIAL               Pre-provisioned credential (other\n",
    "                                          auth mode); requires the worker id.\n",
    "    PA_V2_WORKER_CREDENTIAL_FILE           Optional JSON file storing the\n",
    "                                          issued worker_id and credential. With\n",
    "                                          pairing it is written atomically on\n",
    "                                          first pairing and reused on restart;\n",
    "                                          it may also be the only auth mode.\n",
    "    PA_V2_WORKER_RECONNECT_INITIAL_MS     Initial reconnect backoff in ms.\n",
    "                                          Default: 250. Range: 10..=600000.\n",
    "    PA_V2_WORKER_RECONNECT_MAX_MS         Maximum backoff in ms. Default: 10000.\n",
    "                                          Range: initial..=3600000.\n",
    "    PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS   Optional cap on consecutive failed\n",
    "                                          connects/cycles (1..=1000000). Unset\n",
    "                                          means retry until shutdown.\n",
    "    PA_V2_WORKER_TLS_CA_FILE              CA PEM for an https:// Brain URL.\n",
    "                                          Required for https://; unset disables\n",
    "                                          TLS and requires an http:// URL.\n",
    "    PA_V2_WORKER_TLS_DOMAIN               Optional hostname override verified\n",
    "                                          against the Brain certificate.\n",
    "    PA_V2_WORKER_TLS_CLIENT_CERT_FILE     Optional client certificate chain PEM\n",
    "                                          for mutual TLS; requires the key file.\n",
    "    PA_V2_WORKER_TLS_CLIENT_KEY_FILE      Matching client private key PEM.\n",
    "\n",
    "OUTPUT (stdout, one line per event):\n",
    "    personal-agent-v2-worker: starting brain_scheme=<http|https> instance_id=<id> auth=<pairing|credential> requested_worker_id=<id|auto> tls=<bool> reconnect_initial_ms=<n> reconnect_max_ms=<n> reconnect_max_attempts=<n|unlimited>\n",
    "    personal-agent-v2-worker: stopped worker_id=<quoted id|none> cycles=<n> reconnects=<n> credential_issued=<bool> credential_reused=<bool> jobs_started=<n> jobs_completed=<n> jobs_failed=<n> cleanup_unconfirmed=<bool>\n",
    "\n",
    "The Worker executes real OS commands dispatched by the Brain (for example an\n",
    "echo tool with {\"argv\":[...]} arguments). It retries a lost Brain connection\n",
    "with bounded exponential backoff in the same process using the retained\n",
    "credential. A process restart must use a pre-provisioned credential; a\n",
    "pairing code is single-use; set PA_V2_WORKER_CREDENTIAL_FILE to persist the\n",
    "paired credential for restart-safe pairing.\n",
    "Ctrl-C requests a graceful stop. Experimental; not the default V1 runtime.\n",
);

/// Configuration error. The message names variables and constraints but never
/// contains an environment value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

/// Runtime failure of a node. Messages are built only from static labels,
/// sanitized error kinds, counts and validated identifiers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeError {
    message: String,
}

impl NodeError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for NodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for NodeError {}

impl From<ConfigError> for NodeError {
    fn from(error: ConfigError) -> Self {
        Self::new(format!("configuration error: {error}"))
    }
}

/// Result of parsing the command line and environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliAction<T> {
    /// Print this text verbatim to stdout and exit successfully.
    Help(&'static str),
    /// Run with the parsed, validated configuration.
    Run(T),
}

/// Read-only env access used by configuration parsing. Implemented for
/// [`ProcessEnv`] and [`HashMap<String, String>`] so tests can inject values.
pub trait EnvSource {
    /// Return `None` when unset, `Some(value)` when set to valid Unicode, and a
    /// value-free error when set to non-Unicode data.
    fn get(&self, name: &str) -> Result<Option<String>, ConfigError>;
}

/// The real process environment.
#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessEnv;

impl EnvSource for ProcessEnv {
    fn get(&self, name: &str) -> Result<Option<String>, ConfigError> {
        match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err(ConfigError::new(format!("{name} must be valid UTF-8")))
            }
        }
    }
}

impl EnvSource for HashMap<String, String> {
    fn get(&self, name: &str) -> Result<Option<String>, ConfigError> {
        Ok(self.get(name).cloned())
    }
}

fn require_env(env: &impl EnvSource, name: &'static str) -> Result<String, ConfigError> {
    env.get(name)?
        .ok_or_else(|| ConfigError::new(format!("{name} is required (see --help)")))
}

fn optional_trimmed(
    env: &impl EnvSource,
    name: &'static str,
) -> Result<Option<String>, ConfigError> {
    match env.get(name)? {
        None => Ok(None),
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                Err(ConfigError::new(format!(
                    "{name} must not be empty when set"
                )))
            } else {
                Ok(Some(trimmed.to_owned()))
            }
        }
    }
}

/// Secrets are never trimmed so an accidental whitespace difference is not
/// silently "fixed" into a different credential.
fn optional_secret(
    env: &impl EnvSource,
    name: &'static str,
) -> Result<Option<String>, ConfigError> {
    match env.get(name)? {
        None => Ok(None),
        Some(raw) if raw.trim().is_empty() => Err(ConfigError::new(format!(
            "{name} must not be empty when set"
        ))),
        Some(raw) => Ok(Some(raw)),
    }
}

fn validate_id(name: &'static str, value: String) -> Result<String, ConfigError> {
    if value.is_empty()
        || value.chars().count() > 128
        || value.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(ConfigError::new(format!(
            "{name} must be 1-128 characters without whitespace or control characters"
        )));
    }
    Ok(value)
}

fn optional_id(env: &impl EnvSource, name: &'static str) -> Result<Option<String>, ConfigError> {
    optional_trimmed(env, name)?
        .map(|value| validate_id(name, value))
        .transpose()
}

fn parse_cli_args<T>(
    args: &[String],
    help: &'static str,
    build: impl FnOnce() -> Result<T, ConfigError>,
) -> Result<CliAction<T>, ConfigError> {
    let help_requested = args.iter().any(|arg| arg == "--help" || arg == "-h");
    if help_requested {
        if args.len() == 1 {
            return Ok(CliAction::Help(help));
        }
        return Err(ConfigError::new(
            "--help cannot be combined with other arguments",
        ));
    }
    if !args.is_empty() {
        return Err(ConfigError::new(
            "unsupported command-line argument; configuration is read from PA_V2_* environment variables (use --help for usage)",
        ));
    }
    build().map(CliAction::Run)
}

fn read_pem_file(name: &'static str, path: &Path) -> Result<Vec<u8>, ConfigError> {
    std::fs::read(path)
        .map_err(|error| ConfigError::new(format!("{name} could not be read ({})", error.kind())))
}

fn bounded_u64(
    env: &impl EnvSource,
    name: &'static str,
    default: u64,
    min: u64,
    max: u64,
) -> Result<u64, ConfigError> {
    match env.get(name)? {
        None => Ok(default),
        Some(raw) => match raw.trim().parse::<u64>() {
            Ok(value) if (min..=max).contains(&value) => Ok(value),
            _ => Err(ConfigError::new(format!(
                "{name} must be an integer between {min} and {max}"
            ))),
        },
    }
}

// ---------------------------------------------------------------------------
// Brain configuration
// ---------------------------------------------------------------------------

/// Single-use pairing registration for the Brain. `code` is redacted from
/// `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct PairingConfig {
    /// Single-use pairing code handed to a Worker out of band.
    pub code: String,
    /// Worker id the code is bound to.
    pub worker_id: String,
}

impl fmt::Debug for PairingConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PairingConfig")
            .field("code", &"<redacted>")
            .field("worker_id", &self.worker_id)
            .finish()
    }
}

/// Pre-provisioned Worker identity accepted by the Brain. `credential` is
/// redacted from `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct ProvisionedCredential {
    /// Worker id that owns the credential.
    pub worker_id: String,
    /// Long-lived credential presented by that Worker.
    pub credential: String,
}

impl fmt::Debug for ProvisionedCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProvisionedCredential")
            .field("worker_id", &self.worker_id)
            .field("credential", &"<redacted>")
            .finish()
    }
}

/// PEM file paths for Brain TLS or mutual TLS. Contents are read only while
/// building the in-memory gRPC configuration and are never logged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrainTlsFiles {
    /// Server certificate chain PEM (leaf first).
    pub cert_file: PathBuf,
    /// Matching server private key PEM.
    pub key_file: PathBuf,
    /// Optional client CA PEM; present means mutual TLS is required.
    pub client_ca_file: Option<PathBuf>,
}

/// Validated Brain node configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrainConfig {
    /// Address to bind. Defaults to loopback `127.0.0.1:50071`.
    pub bind: SocketAddr,
    /// Durable SQLite path. `None` means in-memory state only.
    pub db_path: Option<PathBuf>,
    /// Optional single-use pairing registration.
    pub pairing: Option<PairingConfig>,
    /// Optional pre-provisioned Worker credential.
    pub worker_credential: Option<ProvisionedCredential>,
    /// Optional TLS / mutual TLS files.
    pub tls: Option<BrainTlsFiles>,
}

impl BrainConfig {
    /// Parse and validate a Brain configuration from `env`.
    ///
    /// Errors name only variables and constraints; values are never echoed.
    pub fn from_env(env: &impl EnvSource) -> Result<Self, ConfigError> {
        let bind_raw = optional_trimmed(env, "PA_V2_BRAIN_BIND")?;
        let bind = match bind_raw.as_deref() {
            None => DEFAULT_BRAIN_BIND
                .parse::<SocketAddr>()
                .expect("default brain bind is a valid socket address"),
            Some(raw) => raw.parse::<SocketAddr>().map_err(|_| {
                ConfigError::new(
                    "PA_V2_BRAIN_BIND must be a socket address such as 127.0.0.1:50071",
                )
            })?,
        };

        let db_path = optional_trimmed(env, "PA_V2_BRAIN_DB")?.map(PathBuf::from);

        let pairing_code = optional_secret(env, "PA_V2_BRAIN_PAIRING_CODE")?;
        let pairing_worker = optional_id(env, "PA_V2_BRAIN_PAIRING_WORKER")?;
        let pairing = match pairing_code {
            Some(code) => {
                let worker_id =
                    pairing_worker.unwrap_or_else(|| DEFAULT_PAIRING_WORKER_ID.to_owned());
                Some(PairingConfig { code, worker_id })
            }
            None => {
                if pairing_worker.is_some() {
                    return Err(ConfigError::new(
                        "PA_V2_BRAIN_PAIRING_WORKER requires PA_V2_BRAIN_PAIRING_CODE",
                    ));
                }
                None
            }
        };

        let worker_id = optional_id(env, "PA_V2_BRAIN_WORKER_ID")?;
        let credential = optional_secret(env, "PA_V2_BRAIN_WORKER_CREDENTIAL")?;
        let worker_credential = match (worker_id, credential) {
            (Some(worker_id), Some(credential)) => Some(ProvisionedCredential {
                worker_id,
                credential,
            }),
            (None, None) => None,
            (Some(_), None) => {
                return Err(ConfigError::new(
                    "PA_V2_BRAIN_WORKER_ID requires PA_V2_BRAIN_WORKER_CREDENTIAL",
                ));
            }
            (None, Some(_)) => {
                return Err(ConfigError::new(
                    "PA_V2_BRAIN_WORKER_CREDENTIAL requires PA_V2_BRAIN_WORKER_ID",
                ));
            }
        };

        let cert_file = optional_trimmed(env, "PA_V2_BRAIN_TLS_CERT_FILE")?.map(PathBuf::from);
        let key_file = optional_trimmed(env, "PA_V2_BRAIN_TLS_KEY_FILE")?.map(PathBuf::from);
        let client_ca_file =
            optional_trimmed(env, "PA_V2_BRAIN_TLS_CLIENT_CA_FILE")?.map(PathBuf::from);
        let tls = match (cert_file, key_file, client_ca_file) {
            (None, None, None) => None,
            (Some(cert_file), Some(key_file), client_ca_file) => Some(BrainTlsFiles {
                cert_file,
                key_file,
                client_ca_file,
            }),
            (None, None, Some(_)) => {
                return Err(ConfigError::new(
                    "PA_V2_BRAIN_TLS_CLIENT_CA_FILE requires PA_V2_BRAIN_TLS_CERT_FILE and PA_V2_BRAIN_TLS_KEY_FILE",
                ));
            }
            _ => {
                return Err(ConfigError::new(
                    "PA_V2_BRAIN_TLS_CERT_FILE and PA_V2_BRAIN_TLS_KEY_FILE must be set together",
                ));
            }
        };

        Ok(Self {
            bind,
            db_path,
            pairing,
            worker_credential,
            tls,
        })
    }

    /// Parse `--help` or reject unsupported arguments, then read the
    /// environment.
    pub fn from_args_and_env(
        args: &[String],
        env: &impl EnvSource,
    ) -> Result<CliAction<Self>, ConfigError> {
        parse_cli_args(args, BRAIN_HELP, || Self::from_env(env))
    }

    /// Build the in-memory worker-v2 gRPC configuration. TLS files are read
    /// here; their contents never appear in errors or logs.
    pub fn to_grpc_config(&self) -> Result<BrainGrpcConfig, ConfigError> {
        let mut config = BrainGrpcConfig::new();
        if let Some(db_path) = &self.db_path {
            config = config.with_state_path(db_path);
        }
        if let Some(pairing) = &self.pairing {
            config = config.with_pairing_code(&pairing.code, &pairing.worker_id);
        }
        if let Some(provisioned) = &self.worker_credential {
            config = config.with_worker_credential(&provisioned.worker_id, &provisioned.credential);
        }
        if let Some(tls) = &self.tls {
            let cert = read_pem_file("PA_V2_BRAIN_TLS_CERT_FILE", &tls.cert_file)?;
            let key = read_pem_file("PA_V2_BRAIN_TLS_KEY_FILE", &tls.key_file)?;
            config = match &tls.client_ca_file {
                Some(ca_path) => {
                    let client_ca = read_pem_file("PA_V2_BRAIN_TLS_CLIENT_CA_FILE", ca_path)?;
                    config.with_mtls(cert, key, client_ca)
                }
                None => config.with_tls(cert, key),
            };
        }
        Ok(config)
    }

    fn tls_mode(&self) -> &'static str {
        match &self.tls {
            None => "none",
            Some(tls) if tls.client_ca_file.is_some() => "mtls",
            Some(_) => "tls",
        }
    }
}

// ---------------------------------------------------------------------------
// Worker configuration
// ---------------------------------------------------------------------------

/// How the Worker authenticates to the Brain.
#[derive(Clone, PartialEq, Eq)]
pub enum WorkerAuthConfig {
    /// Single-use pairing code with an optional requested worker id.
    Pairing {
        /// Single-use pairing code.
        code: String,
        /// Optional requested worker id; `None` lets the Brain assign one.
        requested_worker_id: Option<String>,
    },
    /// Pre-provisioned worker id and long-lived credential.
    Credential {
        /// Worker id expected by the Brain.
        worker_id: String,
        /// Long-lived credential issued out of band.
        credential: String,
    },
    /// Read the long-lived credential from the persisted credential file.
    CredentialFile {
        /// Optional requested worker id that must match the stored file.
        requested_worker_id: Option<String>,
    },
}

impl WorkerAuthConfig {
    fn kind(&self) -> &'static str {
        match self {
            Self::Pairing { .. } => "pairing",
            Self::Credential { .. } => "credential",
            Self::CredentialFile { .. } => "credential_file",
        }
    }

    fn requested_worker_id(&self) -> Option<&str> {
        match self {
            Self::Pairing {
                requested_worker_id,
                ..
            } => requested_worker_id.as_deref(),
            Self::Credential { worker_id, .. } => Some(worker_id),
            Self::CredentialFile {
                requested_worker_id,
            } => requested_worker_id.as_deref(),
        }
    }
}

impl fmt::Debug for WorkerAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pairing {
                requested_worker_id,
                ..
            } => f
                .debug_struct("Pairing")
                .field("code", &"<redacted>")
                .field("requested_worker_id", requested_worker_id)
                .finish(),
            Self::Credential { worker_id, .. } => f
                .debug_struct("Credential")
                .field("worker_id", worker_id)
                .field("credential", &"<redacted>")
                .finish(),
            Self::CredentialFile {
                requested_worker_id,
            } => f
                .debug_struct("CredentialFile")
                .field("requested_worker_id", requested_worker_id)
                .field("credential", &"<from file>")
                .finish(),
        }
    }
}

/// Validated reconnect policy values for the Worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconnectConfig {
    /// Initial exponential backoff.
    pub initial_ms: u64,
    /// Backoff cap.
    pub max_ms: u64,
    /// Optional cap on consecutive failed connects / attached cycles.
    pub max_attempts: Option<u32>,
}

impl ReconnectConfig {
    fn to_policy(self) -> WorkerReconnectPolicy {
        let policy = WorkerReconnectPolicy::default()
            .with_initial_backoff(Duration::from_millis(self.initial_ms))
            .with_max_backoff(Duration::from_millis(self.max_ms));
        match self.max_attempts {
            Some(max_attempts) => policy.with_max_attempts(max_attempts),
            None => policy,
        }
    }
}

/// PEM file paths for Worker-side TLS. Contents are read only while building
/// the in-memory gRPC configuration and are never logged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerTlsFiles {
    /// CA PEM used to verify the Brain certificate.
    pub ca_file: PathBuf,
    /// Optional hostname override for certificate verification.
    pub domain: Option<String>,
    /// Optional client certificate chain PEM for mutual TLS.
    pub client_cert_file: Option<PathBuf>,
    /// Matching client private key PEM; present exactly when the cert is.
    pub client_key_file: Option<PathBuf>,
}

/// Validated Worker node configuration. `Debug` reports only the Brain URL
/// scheme and the auth kind; codes, credentials and the raw URL are redacted.
#[derive(Clone, PartialEq, Eq)]
pub struct WorkerConfig {
    /// Brain URL, starting with `http://` or `https://`.
    pub brain_url: String,
    /// Worker instance id reported during registration.
    pub instance_id: String,
    /// Pairing or pre-provisioned credential authentication.
    pub auth: WorkerAuthConfig,
    /// Reconnect policy (always attached; the Worker never gives up unless a
    /// max-attempts cap is configured).
    pub reconnect: ReconnectConfig,
    /// Optional TLS / mutual TLS files.
    pub tls: Option<WorkerTlsFiles>,
    /// Optional file used to persist a paired credential and reuse it on restart.
    pub credential_file: Option<PathBuf>,
}

impl fmt::Debug for WorkerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerConfig")
            .field("brain_url", &self.brain_scheme())
            .field("instance_id", &self.instance_id)
            .field("auth", &self.auth)
            .field("reconnect", &self.reconnect)
            .field("tls", &self.tls)
            .field(
                "credential_file_configured",
                &self.credential_file.is_some(),
            )
            .finish()
    }
}

fn read_saved_worker_credential(path: &Path) -> Result<Option<(String, String)>, ConfigError> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(ConfigError::new(format!(
                "cannot read PA_V2_WORKER_CREDENTIAL_FILE: {error}"
            )))
        }
    };
    let value: serde_json::Value = serde_json::from_str(&text).map_err(|_| {
        ConfigError::new(
            "PA_V2_WORKER_CREDENTIAL_FILE must contain a JSON object with worker_id and credential",
        )
    })?;
    let worker_id = value
        .get("worker_id")
        .and_then(|item| item.as_str())
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .ok_or_else(|| ConfigError::new("PA_V2_WORKER_CREDENTIAL_FILE is missing worker_id"))?;
    let credential = value
        .get("credential")
        .and_then(|item| item.as_str())
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .ok_or_else(|| ConfigError::new("PA_V2_WORKER_CREDENTIAL_FILE is missing credential"))?;
    Ok(Some((worker_id.to_owned(), credential.to_owned())))
}

fn save_worker_credential(path: &Path, worker_id: &str, credential: &str) -> Result<(), String> {
    use std::io::Write;

    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent)
            .map_err(|error| format!("cannot create credential directory: {error}"))?;
    }
    let temporary = path.with_extension(format!("tmp-{}", std::process::id()));
    let _ = std::fs::remove_file(&temporary);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&temporary)
        .map_err(|error| format!("cannot create temporary credential file: {error}"))?;
    let body = serde_json::json!({"worker_id": worker_id, "credential": credential}).to_string();
    file.write_all(body.as_bytes())
        .map_err(|error| format!("cannot write temporary credential file: {error}"))?;
    file.sync_all()
        .map_err(|error| format!("cannot sync temporary credential file: {error}"))?;
    drop(file);
    std::fs::rename(&temporary, path)
        .map_err(|error| format!("cannot install credential file: {error}"))?;
    Ok(())
}

impl WorkerConfig {
    /// Parse and validate a Worker configuration from `env`.
    ///
    /// Errors name only variables and constraints; values are never echoed.
    pub fn from_env(env: &impl EnvSource) -> Result<Self, ConfigError> {
        let raw_url = require_env(env, "PA_V2_WORKER_BRAIN_URL")?;
        let brain_url = parse_brain_url(&raw_url)?;

        let instance_id = match optional_id(env, "PA_V2_WORKER_INSTANCE_ID")? {
            Some(instance_id) => instance_id,
            None => default_instance_id(env)?,
        };

        let pairing_code = optional_secret(env, "PA_V2_WORKER_PAIRING_CODE")?;
        let credential = optional_secret(env, "PA_V2_WORKER_CREDENTIAL")?;
        let worker_id = optional_id(env, "PA_V2_WORKER_ID")?;
        let credential_file =
            optional_trimmed(env, "PA_V2_WORKER_CREDENTIAL_FILE")?.map(PathBuf::from);
        if credential.is_some() && credential_file.is_some() {
            return Err(ConfigError::new(
                "PA_V2_WORKER_CREDENTIAL and PA_V2_WORKER_CREDENTIAL_FILE are mutually exclusive authentication modes",
            ));
        }
        let auth = match (pairing_code, credential, worker_id) {
            (Some(_), Some(_), _) => {
                return Err(ConfigError::new(
                    "PA_V2_WORKER_PAIRING_CODE and PA_V2_WORKER_CREDENTIAL are mutually exclusive authentication modes",
                ));
            }
            (Some(code), None, requested_worker_id) => WorkerAuthConfig::Pairing {
                code,
                requested_worker_id,
            },
            (None, Some(credential), Some(worker_id)) => WorkerAuthConfig::Credential {
                worker_id,
                credential,
            },
            (None, Some(_), None) => {
                return Err(ConfigError::new(
                    "PA_V2_WORKER_CREDENTIAL requires PA_V2_WORKER_ID",
                ));
            }
            (None, None, requested_worker_id) if credential_file.is_some() => {
                WorkerAuthConfig::CredentialFile {
                    requested_worker_id,
                }
            }
            (None, None, Some(_)) => {
                return Err(ConfigError::new(
                    "PA_V2_WORKER_ID alone is not an authentication method; add PA_V2_WORKER_CREDENTIAL, or PA_V2_WORKER_PAIRING_CODE to request that id with pairing",
                ));
            }
            (None, None, None) => {
                return Err(ConfigError::new(
                    "Worker authentication is required: set PA_V2_WORKER_PAIRING_CODE, or both PA_V2_WORKER_ID and PA_V2_WORKER_CREDENTIAL",
                ));
            }
        };

        let initial_ms = bounded_u64(
            env,
            "PA_V2_WORKER_RECONNECT_INITIAL_MS",
            DEFAULT_RECONNECT_INITIAL_MS,
            10,
            600_000,
        )?;
        let max_ms = bounded_u64(
            env,
            "PA_V2_WORKER_RECONNECT_MAX_MS",
            DEFAULT_RECONNECT_MAX_MS,
            10,
            3_600_000,
        )?;
        if max_ms < initial_ms {
            return Err(ConfigError::new(
                "PA_V2_WORKER_RECONNECT_MAX_MS must be greater than or equal to PA_V2_WORKER_RECONNECT_INITIAL_MS",
            ));
        }
        let max_attempts = match env.get("PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS")? {
            None => None,
            Some(raw) => match raw.trim().parse::<u32>() {
                Ok(value) if (1..=1_000_000).contains(&value) => Some(value),
                _ => {
                    return Err(ConfigError::new(
                        "PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS must be an integer between 1 and 1000000",
                    ));
                }
            },
        };
        let reconnect = ReconnectConfig {
            initial_ms,
            max_ms,
            max_attempts,
        };

        let ca_file = optional_trimmed(env, "PA_V2_WORKER_TLS_CA_FILE")?.map(PathBuf::from);
        let domain = optional_trimmed(env, "PA_V2_WORKER_TLS_DOMAIN")?;
        let client_cert_file =
            optional_trimmed(env, "PA_V2_WORKER_TLS_CLIENT_CERT_FILE")?.map(PathBuf::from);
        let client_key_file =
            optional_trimmed(env, "PA_V2_WORKER_TLS_CLIENT_KEY_FILE")?.map(PathBuf::from);
        let tls_option_present =
            domain.is_some() || client_cert_file.is_some() || client_key_file.is_some();
        let tls = match (ca_file, client_cert_file, client_key_file) {
            (Some(ca_file), Some(client_cert_file), Some(client_key_file)) => {
                Some(WorkerTlsFiles {
                    ca_file,
                    domain,
                    client_cert_file: Some(client_cert_file),
                    client_key_file: Some(client_key_file),
                })
            }
            (Some(ca_file), None, None) => Some(WorkerTlsFiles {
                ca_file,
                domain,
                client_cert_file: None,
                client_key_file: None,
            }),
            (Some(_), Some(_), None) => {
                return Err(ConfigError::new(
                    "PA_V2_WORKER_TLS_CLIENT_CERT_FILE requires PA_V2_WORKER_TLS_CLIENT_KEY_FILE",
                ));
            }
            (Some(_), None, Some(_)) => {
                return Err(ConfigError::new(
                    "PA_V2_WORKER_TLS_CLIENT_KEY_FILE requires PA_V2_WORKER_TLS_CLIENT_CERT_FILE",
                ));
            }
            (None, _, _) if tls_option_present => {
                return Err(ConfigError::new(
                    "PA_V2_WORKER_TLS_CA_FILE is required when any other PA_V2_WORKER_TLS_* option is set",
                ));
            }
            (None, None, None) => None,
            (None, _, _) => None,
        };

        let https = brain_url_is_https(&brain_url);
        if https && tls.is_none() {
            return Err(ConfigError::new(
                "PA_V2_WORKER_BRAIN_URL uses https://, which requires PA_V2_WORKER_TLS_CA_FILE",
            ));
        }
        if !https && tls.is_some() {
            return Err(ConfigError::new(
                "PA_V2_WORKER_TLS_CA_FILE requires an https:// PA_V2_WORKER_BRAIN_URL",
            ));
        }

        Ok(Self {
            brain_url,
            instance_id,
            auth,
            reconnect,
            tls,
            credential_file,
        })
    }

    /// Parse `--help` or reject unsupported arguments, then read the
    /// environment.
    pub fn from_args_and_env(
        args: &[String],
        env: &impl EnvSource,
    ) -> Result<CliAction<Self>, ConfigError> {
        parse_cli_args(args, WORKER_HELP, || Self::from_env(env))
    }

    fn brain_scheme(&self) -> &'static str {
        if brain_url_is_https(&self.brain_url) {
            "https"
        } else {
            "http"
        }
    }

    /// Build the in-memory worker-v2 runner configuration. TLS files are read
    /// here; their contents never appear in errors or logs.
    pub fn to_runner_config(&self) -> Result<WorkerGrpcRunnerConfig, ConfigError> {
        let mut config =
            WorkerGrpcRunnerConfig::new(self.brain_url.clone(), self.instance_id.clone())
                .with_reconnect(self.reconnect.to_policy());
        let saved = self
            .credential_file
            .as_deref()
            .map(read_saved_worker_credential)
            .transpose()?
            .flatten();
        match &self.auth {
            WorkerAuthConfig::Pairing {
                code,
                requested_worker_id,
            } => {
                if let Some((worker_id, credential)) = saved {
                    config = config.with_worker_id(worker_id).with_credential(credential);
                } else {
                    config = config.with_pairing_code(code.clone());
                    if let Some(worker_id) = requested_worker_id {
                        config = config.with_worker_id(worker_id.clone());
                    }
                    if let Some(path) = self.credential_file.clone() {
                        config = config.with_credential_observer(move |worker_id, credential| {
                            save_worker_credential(&path, worker_id, credential)
                        });
                    }
                }
            }
            WorkerAuthConfig::Credential {
                worker_id,
                credential,
            } => {
                config = config
                    .with_worker_id(worker_id.clone())
                    .with_credential(credential.clone());
            }
            WorkerAuthConfig::CredentialFile {
                requested_worker_id,
            } => {
                let (worker_id, credential) = saved.ok_or_else(|| {
                    ConfigError::new(
                        "PA_V2_WORKER_CREDENTIAL_FILE does not exist; configure PA_V2_WORKER_PAIRING_CODE for the first pairing",
                    )
                })?;
                if let Some(requested) = requested_worker_id {
                    if requested != &worker_id {
                        return Err(ConfigError::new(
                            "PA_V2_WORKER_ID does not match worker_id in PA_V2_WORKER_CREDENTIAL_FILE",
                        ));
                    }
                }
                config = config.with_worker_id(worker_id).with_credential(credential);
            }
        }
        if let Some(tls) = &self.tls {
            let ca = read_pem_file("PA_V2_WORKER_TLS_CA_FILE", &tls.ca_file)?;
            config = config.with_tls_ca_pem(ca);
            if let Some(domain) = &tls.domain {
                config = config.with_tls_domain(domain.clone());
            }
            if let (Some(cert_path), Some(key_path)) = (&tls.client_cert_file, &tls.client_key_file)
            {
                let cert = read_pem_file("PA_V2_WORKER_TLS_CLIENT_CERT_FILE", cert_path)?;
                let key = read_pem_file("PA_V2_WORKER_TLS_CLIENT_KEY_FILE", key_path)?;
                config = config.with_tls_client_identity(cert, key);
            }
        }
        Ok(config)
    }
}

fn brain_url_is_https(url: &str) -> bool {
    url.get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
}

/// Validate the shape of the Brain URL without echoing it in errors.
fn parse_brain_url(raw: &str) -> Result<String, ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ConfigError::new("PA_V2_WORKER_BRAIN_URL must not be empty"));
    }
    if trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(ConfigError::new(
            "PA_V2_WORKER_BRAIN_URL must not contain whitespace or control characters",
        ));
    }
    let rest = if trimmed
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
    {
        &trimmed[8..]
    } else if trimmed
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
    {
        &trimmed[7..]
    } else {
        return Err(ConfigError::new(
            "PA_V2_WORKER_BRAIN_URL must start with http:// or https://",
        ));
    };
    let authority = rest.split('/').next().unwrap_or_default();
    let authority = authority.rsplit('@').next().unwrap_or(authority);
    if authority.is_empty() || authority.starts_with(':') {
        return Err(ConfigError::new(
            "PA_V2_WORKER_BRAIN_URL must include a host (for example http://127.0.0.1:50071)",
        ));
    }
    Ok(trimmed.to_owned())
}

fn default_instance_id(env: &impl EnvSource) -> Result<String, ConfigError> {
    let hostname = match env.get("COMPUTERNAME")? {
        Some(value) if !value.trim().is_empty() => Some(value),
        _ => env.get("HOSTNAME")?,
    };
    let host: String = hostname
        .unwrap_or_default()
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .take(48)
        .collect();
    let host = if host.is_empty() {
        "worker".to_owned()
    } else {
        host
    };
    Ok(format!("{host}-pid{}", std::process::id()))
}

// ---------------------------------------------------------------------------
// Runtime
// ---------------------------------------------------------------------------

/// Describe a worker-v2 gRPC error without echoing values that could contain
/// user-supplied data (config text, server messages, frame contents). Only
/// sanitized codes and error kinds are included.
pub fn describe_worker_error(error: &WorkerGrpcError) -> String {
    match error {
        WorkerGrpcError::InvalidConfig(_) => "invalid configuration".to_owned(),
        WorkerGrpcError::Transport(_) => "gRPC transport error".to_owned(),
        WorkerGrpcError::Status(status) => {
            format!("gRPC status {}", status.code())
        }
        WorkerGrpcError::Protocol(_) => "protocol violation".to_owned(),
        WorkerGrpcError::BrainRejected { code, .. } => {
            format!("brain rejected the request ({})", sanitize_code(code))
        }
        WorkerGrpcError::StreamClosed => "brain closed the stream".to_owned(),
        WorkerGrpcError::HandshakeTimeout(stage) => {
            format!("handshake timeout ({})", sanitize_code(stage))
        }
        WorkerGrpcError::Session(_) => "worker session error".to_owned(),
        WorkerGrpcError::Heartbeat(_) => "heartbeat error".to_owned(),
        WorkerGrpcError::Routing(_) => "routing error".to_owned(),
        WorkerGrpcError::Artifact(_) => "artifact error".to_owned(),
        WorkerGrpcError::Supervisor(_) => "process supervisor error".to_owned(),
        WorkerGrpcError::WorkerOffline { .. } => "worker offline".to_owned(),
        WorkerGrpcError::SendFailed => "connection closing; frame was not sent".to_owned(),
        WorkerGrpcError::Io(error) => format!("I/O error ({})", error.kind()),
        WorkerGrpcError::Persistence(_) => "durable state error".to_owned(),
    }
}

fn sanitize_code(code: &str) -> String {
    if code.is_empty()
        || code.len() > 40
        || !code.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return "unrecognized".to_owned();
    }
    code.to_owned()
}

fn describe_reconnect_error(error: &WorkerReconnectError) -> String {
    match error {
        WorkerReconnectError::Config(error) => {
            format!("worker configuration rejected: {}", describe_worker_error(error))
        }
        WorkerReconnectError::Stopped {
            report,
            error,
            exhausted,
        } => format!(
            "worker stopped before shutdown (exhausted={exhausted}, connection_attempts={}, connected_cycles={}, jobs_started={}, jobs_completed={}, jobs_failed={}): {}",
            report.connection_attempts,
            report.connected_cycles,
            report.jobs_started,
            report.jobs_completed,
            report.jobs_failed,
            describe_worker_error(error)
        ),
    }
}

fn flush_stdout() {
    use std::io::Write as _;
    let _ = std::io::stdout().flush();
}

/// Resolve when the process receives Ctrl-C (console interrupt on Windows,
/// SIGINT on Unix). If the signal handler cannot be installed, the error is
/// reported without detail and this future stays pending instead of spuriously
/// reporting a shutdown request.
pub async fn ctrl_c() {
    if let Err(error) = tokio::signal::ctrl_c().await {
        eprintln!(
            "personal-agent-v2-node: unable to listen for Ctrl-C ({}); terminate the process to stop it",
            error.kind()
        );
        std::future::pending::<()>().await;
    }
}

/// Run the Brain CLI: parse `args`, print help or run the gRPC Brain server
/// until `shutdown` resolves.
pub async fn run_brain_cli<E, F>(args: &[String], env: &E, shutdown: F) -> Result<(), NodeError>
where
    E: EnvSource,
    F: Future<Output = ()> + Send + 'static,
{
    match BrainConfig::from_args_and_env(args, env)? {
        CliAction::Help(help) => {
            print!("{help}");
            flush_stdout();
            Ok(())
        }
        CliAction::Run(config) => run_brain(config, shutdown).await,
    }
}

/// Run the Worker CLI: parse `args`, print help or run the reconnecting gRPC
/// Worker runner until `shutdown` resolves.
pub async fn run_worker_cli<E, F>(args: &[String], env: &E, shutdown: F) -> Result<(), NodeError>
where
    E: EnvSource,
    F: Future<Output = ()> + Send + 'static,
{
    match WorkerConfig::from_args_and_env(args, env)? {
        CliAction::Help(help) => {
            print!("{help}");
            flush_stdout();
            Ok(())
        }
        CliAction::Run(config) => run_worker(config, shutdown).await,
    }
}

/// Run the Brain gRPC server until `shutdown` resolves.
///
/// With [`BrainConfig::db_path`] set, state lives in SQLite and survives a
/// restart; otherwise it lives in memory. While serving, stdout receives
/// sanitized `worker_online` / `worker_offline` events for connected workers.
pub async fn run_brain<F>(config: BrainConfig, shutdown: F) -> Result<(), NodeError>
where
    F: Future<Output = ()> + Send + 'static,
{
    let mode = if config.db_path.is_some() {
        "durable"
    } else {
        "memory"
    };
    let tls_mode = config.tls_mode();
    let pairing = config.pairing.is_some();
    let provisioned = config.worker_credential.is_some();
    let bind = config.bind;
    let grpc_config = config.to_grpc_config()?;

    let server = if config.db_path.is_some() {
        BrainGrpcServer::open(grpc_config).await.map_err(|error| {
            NodeError::new(format!(
                "brain startup failed: {}",
                describe_worker_error(&error)
            ))
        })?
    } else {
        BrainGrpcServer::new(BrainState::new(1), grpc_config).map_err(|error| {
            NodeError::new(format!(
                "brain startup failed: {}",
                describe_worker_error(&error)
            ))
        })?
    };

    let listener = tokio::net::TcpListener::bind(bind)
        .await
        .map_err(|error| NodeError::new(format!("cannot bind {bind}: {}", error.kind())))?;
    let local_addr = listener.local_addr().map_err(|error| {
        NodeError::new(format!("cannot inspect listener address: {}", error.kind()))
    })?;

    let handle = server.handle();
    let (monitor_stop, monitor_stop_rx) = watch::channel(false);
    let monitor = tokio::spawn(monitor_workers(handle, monitor_stop_rx));

    println!(
        "personal-agent-v2-brain: ready addr={local_addr} mode={mode} tls={tls_mode} pairing={pairing} provisioned_credential={provisioned}"
    );
    flush_stdout();

    let result = server.serve_listener(listener, shutdown).await;
    let _ = monitor_stop.send(true);
    let _ = monitor.await;

    match result {
        Ok(()) => {
            println!("personal-agent-v2-brain: stopped addr={local_addr}");
            flush_stdout();
            Ok(())
        }
        Err(error) => Err(NodeError::new(format!(
            "brain server error: {}",
            describe_worker_error(&error)
        ))),
    }
}

async fn monitor_workers(handle: BrainGrpcHandle, mut stop: watch::Receiver<bool>) {
    let mut online: BTreeSet<String> = BTreeSet::new();
    let mut ticker = tokio::time::interval(Duration::from_millis(100));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = ticker.tick() => {
                let current: BTreeSet<String> =
                    handle.online_workers().await.into_iter().collect();
                for worker_id in current.difference(&online) {
                    println!(
                        "personal-agent-v2-brain: event=worker_online worker_id={worker_id:?}"
                    );
                }
                for worker_id in online.difference(&current) {
                    println!(
                        "personal-agent-v2-brain: event=worker_offline worker_id={worker_id:?}"
                    );
                }
                if current != online {
                    flush_stdout();
                }
                online = current;
            }
        }
    }
}

/// Run the reconnecting Worker runner until `shutdown` resolves.
///
/// A permanent error, an exhausted reconnect-attempt cap, or unconfirmed
/// process cleanup at shutdown is returned as an error (the binaries exit
/// non-zero). A clean shutdown returns `Ok(())`.
pub async fn run_worker<F>(config: WorkerConfig, shutdown: F) -> Result<(), NodeError>
where
    F: Future<Output = ()> + Send + 'static,
{
    let scheme = config.brain_scheme();
    let requested_worker_id = config.auth.requested_worker_id().unwrap_or("auto");
    let auth_kind = config.auth.kind();
    let instance_id = config.instance_id.clone();
    let reconnect_initial_ms = config.reconnect.initial_ms;
    let reconnect_max_ms = config.reconnect.max_ms;
    let max_attempts = config.reconnect.max_attempts;
    let max_attempts_text = match max_attempts {
        Some(value) => value.to_string(),
        None => "unlimited".to_owned(),
    };
    let tls_enabled = config.tls.is_some();
    let runner_config = config.to_runner_config()?;

    println!(
        "personal-agent-v2-worker: starting brain_scheme={scheme} instance_id={instance_id} auth={auth_kind} requested_worker_id={requested_worker_id} tls={tls_enabled} reconnect_initial_ms={reconnect_initial_ms} reconnect_max_ms={reconnect_max_ms} reconnect_max_attempts={max_attempts_text}"
    );
    flush_stdout();

    match WorkerGrpcRunner::run_reconnecting(runner_config, ExitStatusHandler, shutdown).await {
        Ok(report) => {
            println!(
                "personal-agent-v2-worker: stopped worker_id={:?} cycles={} reconnects={} credential_issued={} credential_reused={} jobs_started={} jobs_completed={} jobs_failed={} cleanup_unconfirmed={}",
                report.worker_id,
                report.connected_cycles,
                report.reconnect_attempts,
                report.credential_issued,
                report.last_credential_reused,
                report.jobs_started,
                report.jobs_completed,
                report.jobs_failed,
                report.cleanup_unconfirmed
            );
            flush_stdout();
            if report.cleanup_unconfirmed {
                return Err(NodeError::new(
                    "worker stopped with unconfirmed process cleanup",
                ));
            }
            Ok(())
        }
        Err(error) => Err(NodeError::new(describe_reconnect_error(&error))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn brain_defaults_are_loopback_in_memory_without_auth() {
        let config =
            BrainConfig::from_env(&HashMap::<String, String>::new()).expect("defaults parse");
        assert_eq!(config.bind, DEFAULT_BRAIN_BIND.parse().unwrap());
        assert!(config.bind.ip().is_loopback());
        assert!(config.db_path.is_none());
        assert!(config.pairing.is_none());
        assert!(config.worker_credential.is_none());
        assert!(config.tls.is_none());
    }

    #[test]
    fn brain_pairing_code_defaults_to_worker_one() {
        let config = BrainConfig::from_env(&env(&[("PA_V2_BRAIN_PAIRING_CODE", "pair-secret")]))
            .expect("pairing parses");
        let pairing = config.pairing.as_ref().expect("pairing present");
        assert_eq!(pairing.worker_id, DEFAULT_PAIRING_WORKER_ID);
        assert_eq!(pairing.code, "pair-secret");
        let debug = format!("{config:?}");
        assert!(
            !debug.contains("pair-secret"),
            "debug output leaked pairing code"
        );
    }

    #[test]
    fn brain_validation_errors_name_variables_but_never_values() {
        let cases: &[(&str, &str, &str, &str)] = &[
            (
                "PA_V2_BRAIN_BIND",
                "not-an-address-with-secret-xyz",
                "PA_V2_BRAIN_BIND",
                "secret-xyz",
            ),
            (
                "PA_V2_BRAIN_PAIRING_WORKER",
                "worker-secret-xyz",
                "PA_V2_BRAIN_PAIRING_CODE",
                "secret-xyz",
            ),
            (
                "PA_V2_BRAIN_WORKER_CREDENTIAL",
                "cred-secret-xyz",
                "PA_V2_BRAIN_WORKER_ID",
                "secret-xyz",
            ),
            (
                "PA_V2_BRAIN_WORKER_ID",
                "id-secret-xyz",
                "PA_V2_BRAIN_WORKER_CREDENTIAL",
                "secret-xyz",
            ),
            (
                "PA_V2_BRAIN_TLS_CLIENT_CA_FILE",
                "ca-secret-xyz.pem",
                "PA_V2_BRAIN_TLS_CERT_FILE",
                "secret-xyz",
            ),
            (
                "PA_V2_BRAIN_TLS_CERT_FILE",
                "cert-secret-xyz.pem",
                "PA_V2_BRAIN_TLS_KEY_FILE",
                "secret-xyz",
            ),
            ("PA_V2_BRAIN_DB", "   ", "PA_V2_BRAIN_DB", "secret-xyz"),
            (
                "PA_V2_BRAIN_PAIRING_CODE",
                "   ",
                "PA_V2_BRAIN_PAIRING_CODE",
                "secret-xyz",
            ),
            (
                "PA_V2_BRAIN_PAIRING_WORKER",
                "two words secret-xyz",
                "PA_V2_BRAIN_PAIRING_WORKER",
                "secret-xyz",
            ),
        ];
        for (variable, value, mentioned, forbidden) in cases {
            let error = BrainConfig::from_env(&env(&[(variable, value)]))
                .expect_err("invalid brain env must be rejected");
            let message = error.to_string();
            assert!(
                message.contains(mentioned),
                "{message:?} should mention {mentioned}"
            );
            assert!(
                !message.contains(forbidden),
                "{message:?} leaked the environment value"
            );
        }
    }

    #[test]
    fn brain_accepts_dual_auth_and_tls_file_configuration() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cert = dir.path().join("server.pem");
        let key = dir.path().join("server-key.pem");
        let client_ca = dir.path().join("client-ca.pem");
        std::fs::write(&cert, b"cert placeholder").expect("write cert placeholder");
        std::fs::write(&key, b"key placeholder").expect("write key placeholder");
        std::fs::write(&client_ca, b"ca placeholder").expect("write ca placeholder");
        let cert_text = cert.to_string_lossy().into_owned();
        let key_text = key.to_string_lossy().into_owned();
        let client_ca_text = client_ca.to_string_lossy().into_owned();
        let config = BrainConfig::from_env(&env(&[
            ("PA_V2_BRAIN_BIND", "127.0.0.1:0"),
            ("PA_V2_BRAIN_DB", "state/brain.sqlite3"),
            ("PA_V2_BRAIN_PAIRING_CODE", "pair-code"),
            ("PA_V2_BRAIN_PAIRING_WORKER", "worker-a"),
            ("PA_V2_BRAIN_WORKER_ID", "worker-b"),
            ("PA_V2_BRAIN_WORKER_CREDENTIAL", "cred-b"),
            ("PA_V2_BRAIN_TLS_CERT_FILE", cert_text.as_str()),
            ("PA_V2_BRAIN_TLS_KEY_FILE", key_text.as_str()),
            ("PA_V2_BRAIN_TLS_CLIENT_CA_FILE", client_ca_text.as_str()),
        ]))
        .expect("full brain env parses");
        assert_eq!(config.bind.port(), 0);
        assert_eq!(
            config.db_path.as_deref(),
            Some(Path::new("state/brain.sqlite3"))
        );
        assert_eq!(config.tls_mode(), "mtls");
        assert_eq!(config.pairing.as_ref().unwrap().worker_id, "worker-a");
        assert_eq!(
            config.worker_credential.as_ref().unwrap().worker_id,
            "worker-b"
        );
        let debug = format!("{config:?}");
        for secret in ["pair-code", "cred-b"] {
            assert!(!debug.contains(secret), "debug output leaked a secret");
        }
        let grpc = config.to_grpc_config().expect("config converts");
        assert_eq!(grpc.state_path(), Some(Path::new("state/brain.sqlite3")));
    }

    #[test]
    fn brain_tls_file_read_error_names_variable_only() {
        let config = BrainConfig::from_env(&env(&[
            (
                "PA_V2_BRAIN_TLS_CERT_FILE",
                "missing-cert-file-secret-xyz.pem",
            ),
            (
                "PA_V2_BRAIN_TLS_KEY_FILE",
                "missing-key-file-secret-xyz.pem",
            ),
        ]))
        .expect("paths parse");
        let error = config.to_grpc_config().expect_err("missing cert file");
        let message = error.to_string();
        assert!(message.contains("PA_V2_BRAIN_TLS_CERT_FILE"));
        assert!(
            !message.contains("secret-xyz"),
            "leaked path in {message:?}"
        );
        assert!(
            !message.contains("missing-cert"),
            "leaked path in {message:?}"
        );
    }

    #[test]
    fn cli_help_and_unknown_arguments() {
        let no_env: HashMap<String, String> = HashMap::new();
        for args in [vec!["--help".to_owned()], vec!["-h".to_owned()]] {
            match BrainConfig::from_args_and_env(&args, &no_env).expect("brain help") {
                CliAction::Help(help) => {
                    assert!(help.contains("PA_V2_BRAIN_BIND"));
                    assert!(help.contains("PA_V2_BRAIN_DB"));
                }
                CliAction::Run(_) => panic!("expected help"),
            }
            match WorkerConfig::from_args_and_env(&args, &no_env).expect("worker help") {
                CliAction::Help(help) => {
                    assert!(help.contains("PA_V2_WORKER_BRAIN_URL"));
                    assert!(help.contains("PA_V2_WORKER_PAIRING_CODE"));
                }
                CliAction::Run(_) => panic!("expected help"),
            }
        }
        let error =
            BrainConfig::from_args_and_env(&["--pairing-code=secret-xyz".to_owned()], &no_env)
                .expect_err("unsupported arg");
        assert!(!error.to_string().contains("secret-xyz"));
        let error = WorkerConfig::from_args_and_env(
            &["--help".to_owned(), "extra-secret-xyz".to_owned()],
            &no_env,
        )
        .expect_err("mixed help");
        assert!(!error.to_string().contains("extra-secret-xyz"));
    }

    fn worker_base() -> HashMap<String, String> {
        env(&[
            ("PA_V2_WORKER_BRAIN_URL", "http://127.0.0.1:50071"),
            ("PA_V2_WORKER_PAIRING_CODE", "pair-secret"),
        ])
    }

    #[test]
    fn worker_pairing_defaults_and_redaction() {
        let config = WorkerConfig::from_env(&worker_base()).expect("worker parses");
        assert!(config.instance_id.starts_with("worker-pid"));
        assert_eq!(config.reconnect.initial_ms, DEFAULT_RECONNECT_INITIAL_MS);
        assert_eq!(config.reconnect.max_ms, DEFAULT_RECONNECT_MAX_MS);
        assert_eq!(config.reconnect.max_attempts, None);
        assert!(matches!(
            &config.auth,
            WorkerAuthConfig::Pairing {
                requested_worker_id: None,
                ..
            }
        ));
        let debug = format!("{config:?}");
        assert!(!debug.contains("pair-secret"), "debug leaked pairing code");
        let runner = config.to_runner_config().expect("runner config");
        assert_eq!(runner.reconnect_policy().unwrap().max_attempts(), None);
    }

    #[test]
    fn worker_credential_auth_builds_without_leaking() {
        let config = WorkerConfig::from_env(&env(&[
            ("PA_V2_WORKER_BRAIN_URL", "http://127.0.0.1:50071/"),
            ("PA_V2_WORKER_INSTANCE_ID", "instance-7"),
            ("PA_V2_WORKER_ID", "worker-7"),
            ("PA_V2_WORKER_CREDENTIAL", "cred-secret"),
            ("PA_V2_WORKER_RECONNECT_INITIAL_MS", "40"),
            ("PA_V2_WORKER_RECONNECT_MAX_MS", "500"),
            ("PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS", "9"),
        ]))
        .expect("credential config parses");
        assert_eq!(config.instance_id, "instance-7");
        assert_eq!(
            config.reconnect,
            ReconnectConfig {
                initial_ms: 40,
                max_ms: 500,
                max_attempts: Some(9)
            }
        );
        let debug = format!("{config:?}");
        assert!(!debug.contains("cred-secret"), "debug leaked credential");
        assert!(!debug.contains("50071"), "debug leaked raw brain URL");
        let runner = config.to_runner_config().expect("runner config");
        let policy = runner
            .reconnect_policy()
            .expect("reconnect policy attached");
        assert_eq!(policy.initial_backoff(), Duration::from_millis(40));
        assert_eq!(policy.max_backoff(), Duration::from_millis(500));
        assert_eq!(policy.max_attempts(), Some(9));
    }

    #[test]
    fn worker_validation_errors_never_leak_values() {
        let no_auth = env(&[("PA_V2_WORKER_BRAIN_URL", "http://127.0.0.1:50071")]);
        let error = WorkerConfig::from_env(&no_auth).expect_err("auth required");
        assert!(error.to_string().contains("PA_V2_WORKER_PAIRING_CODE"));

        let no_url = env(&[("PA_V2_WORKER_PAIRING_CODE", "pair-secret-xyz")]);
        let error = WorkerConfig::from_env(&no_url).expect_err("url required");
        assert!(error.to_string().contains("PA_V2_WORKER_BRAIN_URL"));
        assert!(!error.to_string().contains("pair-secret-xyz"));

        let bad_cases: &[(&str, &str)] = &[
            ("PA_V2_WORKER_BRAIN_URL", "ftp://user:secret-xyz@host:1234"),
            ("PA_V2_WORKER_BRAIN_URL", "http:///secret-xyz"),
            ("PA_V2_WORKER_BRAIN_URL", "http://"),
            (
                "PA_V2_WORKER_BRAIN_URL",
                "http://host:50071/secret-xyz path",
            ),
            ("PA_V2_WORKER_BRAIN_URL", "https://host:50071"),
            ("PA_V2_WORKER_INSTANCE_ID", "bad instance secret-xyz"),
            ("PA_V2_WORKER_ID", "id with secret-xyz"),
            ("PA_V2_WORKER_RECONNECT_INITIAL_MS", "0"),
            ("PA_V2_WORKER_RECONNECT_INITIAL_MS", "5"),
            ("PA_V2_WORKER_RECONNECT_INITIAL_MS", "secret-xyz"),
            ("PA_V2_WORKER_RECONNECT_MAX_MS", "20"),
            ("PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS", "0"),
            ("PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS", "secret-xyz"),
            ("PA_V2_WORKER_TLS_CA_FILE", "ca-secret-xyz.pem"),
            ("PA_V2_WORKER_TLS_DOMAIN", "domain-secret-xyz"),
            ("PA_V2_WORKER_TLS_CLIENT_CERT_FILE", "cert-secret-xyz.pem"),
            ("PA_V2_WORKER_TLS_CLIENT_KEY_FILE", "key-secret-xyz.pem"),
        ];
        for (variable, value) in bad_cases {
            let mut map = worker_base();
            map.insert((*variable).to_owned(), (*value).to_owned());
            let error =
                WorkerConfig::from_env(&map).expect_err("invalid worker env must be rejected");
            let message = error.to_string();
            assert!(
                !message.contains("secret-xyz") && !message.contains("host:50071/secret"),
                "case {variable} leaked its value: {message:?}"
            );
        }
    }

    #[test]
    fn worker_rejects_invalid_combinations_without_echoing() {
        let pairing_and_credential = env(&[
            ("PA_V2_WORKER_BRAIN_URL", "http://127.0.0.1:50071"),
            ("PA_V2_WORKER_ID", "worker-1"),
            ("PA_V2_WORKER_PAIRING_CODE", "pair-secret-xyz"),
            ("PA_V2_WORKER_CREDENTIAL", "cred-secret-xyz"),
        ]);
        let error =
            WorkerConfig::from_env(&pairing_and_credential).expect_err("mutually exclusive");
        let message = error.to_string();
        assert!(message.contains("PA_V2_WORKER_PAIRING_CODE"));
        assert!(message.contains("PA_V2_WORKER_CREDENTIAL"));
        assert!(!message.contains("secret-xyz"));

        let credential_without_id = env(&[
            ("PA_V2_WORKER_BRAIN_URL", "http://127.0.0.1:50071"),
            ("PA_V2_WORKER_CREDENTIAL", "cred-secret-xyz"),
        ]);
        let error = WorkerConfig::from_env(&credential_without_id).expect_err("worker id required");
        assert!(error.to_string().contains("PA_V2_WORKER_ID"));
        assert!(!error.to_string().contains("cred-secret-xyz"));

        let tls_on_http = env(&[
            ("PA_V2_WORKER_BRAIN_URL", "http://127.0.0.1:50071"),
            ("PA_V2_WORKER_PAIRING_CODE", "pair-secret"),
            ("PA_V2_WORKER_TLS_CA_FILE", "ca-secret-xyz.pem"),
        ]);
        let error = WorkerConfig::from_env(&tls_on_http).expect_err("tls with http");
        assert!(error.to_string().contains("https://"));
        assert!(!error.to_string().contains("secret-xyz"));

        let https_without_ca = env(&[
            ("PA_V2_WORKER_BRAIN_URL", "https://127.0.0.1:50071"),
            ("PA_V2_WORKER_PAIRING_CODE", "pair-secret"),
        ]);
        let error = WorkerConfig::from_env(&https_without_ca).expect_err("https requires ca");
        assert!(error.to_string().contains("PA_V2_WORKER_TLS_CA_FILE"));

        let https_config = WorkerConfig::from_env(&env(&[
            ("PA_V2_WORKER_BRAIN_URL", "https://127.0.0.1:50071"),
            ("PA_V2_WORKER_PAIRING_CODE", "pair-secret"),
            ("PA_V2_WORKER_TLS_CA_FILE", "missing-ca-secret-xyz.pem"),
            ("PA_V2_WORKER_TLS_DOMAIN", "brain.internal"),
        ]))
        .expect("https tls config parses");
        assert_eq!(https_config.brain_scheme(), "https");
        let error = https_config
            .to_runner_config()
            .expect_err("missing ca file");
        let message = error.to_string();
        assert!(message.contains("PA_V2_WORKER_TLS_CA_FILE"));
        assert!(!message.contains("secret-xyz"));
    }

    #[test]
    fn worker_credential_file_persists_pairing_and_is_reused_after_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir
            .path()
            .join("credentials")
            .join("worker-credential.json");
        let path_text = path.display().to_string();

        let saved_only = env(&[
            ("PA_V2_WORKER_BRAIN_URL", "http://127.0.0.1:50071"),
            ("PA_V2_WORKER_CREDENTIAL_FILE", &path_text),
        ]);
        let config = WorkerConfig::from_env(&saved_only).expect("credential file config");
        assert!(matches!(
            config.auth,
            WorkerAuthConfig::CredentialFile { .. }
        ));
        let missing = config
            .to_runner_config()
            .expect_err("missing credential file must fail");
        assert!(missing.to_string().contains("PA_V2_WORKER_CREDENTIAL_FILE"));

        let pairing = env(&[
            ("PA_V2_WORKER_BRAIN_URL", "http://127.0.0.1:50071"),
            ("PA_V2_WORKER_PAIRING_CODE", "pair-secret-xyz"),
            ("PA_V2_WORKER_CREDENTIAL_FILE", &path_text),
        ]);
        let config = WorkerConfig::from_env(&pairing).expect("pairing with credential file");
        assert!(matches!(config.auth, WorkerAuthConfig::Pairing { .. }));
        assert!(config.to_runner_config().is_ok());

        save_worker_credential(&path, "worker-7", "cred-secret-xyz").expect("persist credential");
        assert_eq!(
            read_saved_worker_credential(&path).expect("read saved credential"),
            Some(("worker-7".to_owned(), "cred-secret-xyz".to_owned()))
        );
        let persisted = WorkerConfig::from_env(&saved_only).expect("saved credential config");
        let runner = persisted
            .to_runner_config()
            .expect("saved credential runner");
        assert!(!format!("{runner:?}").contains("cred-secret-xyz"));
        assert!(!format!("{persisted:?}").contains("cred-secret-xyz"));

        let pair_then_restart = WorkerConfig::from_env(&pairing).expect("pairing config");
        let pair_runner = pair_then_restart
            .to_runner_config()
            .expect("pairing runner");
        assert!(!format!("{pair_runner:?}").contains("pair-secret-xyz"));
        assert!(!format!("{pair_then_restart:?}").contains("pair-secret-xyz"));

        let conflicting = env(&[
            ("PA_V2_WORKER_BRAIN_URL", "http://127.0.0.1:50071"),
            ("PA_V2_WORKER_CREDENTIAL", "cred-secret-xyz"),
            ("PA_V2_WORKER_CREDENTIAL_FILE", &path_text),
        ]);
        let error = WorkerConfig::from_env(&conflicting).expect_err("conflicting auth");
        assert!(error.to_string().contains("PA_V2_WORKER_CREDENTIAL_FILE"));
        assert!(!error.to_string().contains("cred-secret-xyz"));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn sanitized_error_description_does_not_include_server_message() {
        let error = WorkerGrpcError::BrainRejected {
            code: "UNAUTHENTICATED".to_owned(),
            message: "pairing code pair-secret was rejected".to_owned(),
        };
        let described = describe_worker_error(&error);
        assert!(described.contains("UNAUTHENTICATED"));
        assert!(!described.contains("pair-secret"));

        let error = WorkerGrpcError::BrainRejected {
            code: "bad code secret-xyz".to_owned(),
            message: "whatever".to_owned(),
        };
        let described = describe_worker_error(&error);
        assert!(!described.contains("secret-xyz"));
        assert!(described.contains("unrecognized"));
    }
}
