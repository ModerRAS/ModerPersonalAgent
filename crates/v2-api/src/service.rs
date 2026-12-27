//! Service construction and process entry points.
//!
//! [`V2Service`] owns the durable [`Engine`] plus an [`ActorManager`] built with
//! `ActorManager::with_driver`, so an HTTP submission wakes a detached driver
//! task that claims the pending Run, calls the model, executes tools and
//! persists transcript entries. HTTP handlers only perform short durable
//! operations and never await model work.

use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use personal_agent_agent_loop::ModelClient;
use personal_agent_engine::{
    ActorManager, Engine, EngineOptions, ProviderModelClient, RunDriver, ToolBackend,
};
use personal_agent_pi_ai::{MemoryEnv, Provider};
use tokio::net::TcpListener;

use crate::http::router;
use crate::provider::{build_provider, build_provider_with_env, env_nonempty, ProviderSettings};

/// Clean V2 data directory (SQLite control DB + per-thread JSONL logs + objects).
/// Required by [`V2Config::from_env`]; must not be a V1 data directory.
pub const ENV_DATA_DIR: &str = "PA_V2_DATA_DIR";
/// Optional system prompt override for the driving model.
pub const ENV_SYSTEM_PROMPT: &str = "PA_V2_SYSTEM_PROMPT";
/// Listen address, default `127.0.0.1:8080`.
pub const ENV_BIND: &str = "PA_V2_BIND";
/// Optional static bearer token required on every `/v2/*` request. Health stays open.
pub const ENV_API_TOKEN: &str = "PA_V2_API_TOKEN";
/// Default loopback listen address.
pub const DEFAULT_BIND: &str = "127.0.0.1:8080";
/// Default system prompt when `PA_V2_SYSTEM_PROMPT` is not set.
pub const DEFAULT_SYSTEM_PROMPT: &str = "You are the Personal Agent V2, a helpful and concise assistant. Answer the user directly. When a tool is available and needed, call it with valid JSON arguments.";

/// Embedding configuration for the V2 API service (data dir, prompt, provider).
#[derive(Debug, Clone)]
pub struct V2Config {
    pub data_dir: PathBuf,
    pub system_prompt: String,
    pub provider: ProviderSettings,
}

impl V2Config {
    /// Build a config with the default system prompt.
    pub fn new(data_dir: impl Into<PathBuf>, provider: ProviderSettings) -> Self {
        Self {
            data_dir: data_dir.into(),
            system_prompt: DEFAULT_SYSTEM_PROMPT.to_owned(),
            provider,
        }
    }

    /// Read `PA_V2_DATA_DIR` (required), `PA_V2_SYSTEM_PROMPT` and the provider
    /// selector variables from the process environment.
    pub fn from_env() -> Result<Self> {
        let data_dir = env_nonempty(ENV_DATA_DIR).ok_or_else(|| {
            anyhow!(
                "{ENV_DATA_DIR} is required: point it at a clean V2 data directory (it must not contain a V1 database)"
            )
        })?;
        let system_prompt =
            env_nonempty(ENV_SYSTEM_PROMPT).unwrap_or_else(|| DEFAULT_SYSTEM_PROMPT.to_owned());
        Ok(Self {
            data_dir: PathBuf::from(data_dir),
            system_prompt,
            provider: ProviderSettings::from_env(),
        })
    }
}

/// Server-level configuration: bind address, optional static bearer token and
/// the service config. Bind policy is enforced by [`V2ServerConfig::validate`].
#[derive(Debug, Clone)]
pub struct V2ServerConfig {
    pub bind: SocketAddr,
    pub api_token: Option<String>,
    pub service: V2Config,
}

impl V2ServerConfig {
    /// Read `PA_V2_BIND` (default `127.0.0.1:8080`), `PA_V2_API_TOKEN` (optional)
    /// and all service/provider variables from the process environment.
    pub fn from_env() -> Result<Self> {
        let raw_bind = env_nonempty(ENV_BIND).unwrap_or_else(|| DEFAULT_BIND.to_owned());
        let bind: SocketAddr = raw_bind.parse().with_context(|| {
            format!(
                "invalid {ENV_BIND} '{raw_bind}': expected host:port, for example 127.0.0.1:8080"
            )
        })?;
        let api_token = match std::env::var(ENV_API_TOKEN) {
            Ok(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    bail!(
                        "{ENV_API_TOKEN} is set but empty; unset it for an unauthenticated loopback server or provide a non-empty bearer token"
                    );
                }
                Some(trimmed.to_owned())
            }
            Err(_) => None,
        };
        Ok(Self {
            bind,
            api_token,
            service: V2Config::from_env()?,
        })
    }

    /// Security baseline: a non-loopback bind requires a static API token.
    /// Without one the process refuses to start instead of exposing `/v2/*`
    /// unauthenticated on a network interface.
    pub fn validate(&self) -> Result<()> {
        if !self.bind.ip().is_loopback() && self.api_token.is_none() {
            bail!(
                "refusing to bind non-loopback address {} without {ENV_API_TOKEN}: set a static bearer token or use a loopback {ENV_BIND} (the default is {DEFAULT_BIND})",
                self.bind
            );
        }
        Ok(())
    }
}

/// Cloneable handle to the V2 control plane and its auto-driving thread actors.
#[derive(Clone)]
pub struct V2Service {
    engine: Engine,
    manager: ActorManager,
    api_token: Option<Arc<str>>,
    active_event_streams: Arc<AtomicUsize>,
}

/// Alias kept for callers that prefer the `V2App` name.
pub type V2App = V2Service;

impl V2Service {
    /// Build a service around an already-open engine and an injected model
    /// client (scripted fakes in tests, or any other [`ModelClient`]).
    ///
    /// The internal [`ActorManager`] is always built with
    /// `ActorManager::with_driver`, so every submission is auto-driven.
    pub fn new(
        engine: Engine,
        model: Arc<dyn ModelClient>,
        system_prompt: impl Into<String>,
    ) -> Self {
        Self::build(engine, model, system_prompt.into(), None)
    }

    /// Like [`V2Service::new`], additionally attaching a [`ToolBackend`] to the
    /// driver. Tools returned by the backend are pre-authorized unless the
    /// backend requests a durable approval for the exact invocation.
    pub fn with_tools(
        engine: Engine,
        model: Arc<dyn ModelClient>,
        system_prompt: impl Into<String>,
        tools: Arc<dyn ToolBackend>,
    ) -> Self {
        Self::build(engine, model, system_prompt.into(), Some(tools))
    }

    fn build(
        engine: Engine,
        model: Arc<dyn ModelClient>,
        system_prompt: String,
        tools: Option<Arc<dyn ToolBackend>>,
    ) -> Self {
        let lease_owner = format!("v2-api-{}", uuid::Uuid::now_v7());
        let driver = RunDriver::new(engine.clone(), model, Some(system_prompt), lease_owner);
        let driver = match tools {
            Some(tools) => driver.with_tools(tools),
            None => driver,
        };
        let manager = ActorManager::with_driver(engine.clone(), driver);
        Self {
            engine,
            manager,
            api_token: None,
            active_event_streams: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Open (or initialise) a clean V2 data directory and build a service with
    /// an injected model client.
    pub async fn open(
        data_dir: impl AsRef<std::path::Path>,
        model: Arc<dyn ModelClient>,
        system_prompt: impl Into<String>,
    ) -> Result<Self> {
        let data_dir = data_dir.as_ref();
        let engine = Engine::open(EngineOptions::new(data_dir))
            .await
            .with_context(|| format!("failed to open V2 data directory {}", data_dir.display()))?;
        Ok(Self::new(engine, model, system_prompt))
    }

    /// Build a fully real service from a config: a pi-ai [`Provider`] from the
    /// process environment, wrapped in [`ProviderModelClient`], plus a
    /// [`RunDriver`] and auto-driving [`ActorManager`].
    pub async fn from_config(config: V2Config) -> Result<Self> {
        let provider = build_provider(&config.provider)?;
        Self::from_provider_config(config, provider).await
    }

    /// Same as [`V2Service::from_config`], but resolves credentials/selector
    /// values from an injected in-memory environment (tests, embedders).
    pub async fn from_config_with_env(config: V2Config, env: &MemoryEnv) -> Result<Self> {
        let provider = build_provider_with_env(&config.provider, env)?;
        Self::from_provider_config(config, provider).await
    }

    async fn from_provider_config(config: V2Config, provider: Provider) -> Result<Self> {
        let engine = Engine::open(EngineOptions::new(&config.data_dir))
            .await
            .with_context(|| {
                format!(
                    "failed to open V2 data directory {} (it must be a clean V2 data directory, not a V1 database)",
                    config.data_dir.display()
                )
            })?;
        let model: Arc<dyn ModelClient> = Arc::new(ProviderModelClient::new(provider));
        Ok(Self::new(engine, model, config.system_prompt))
    }

    /// Configure the static bearer token checked on every `/v2/*` route.
    /// Blank tokens are ignored (treated as no token); config loading rejects
    /// an explicitly empty `PA_V2_API_TOKEN` before reaching this builder.
    pub fn with_api_token(mut self, token: impl Into<String>) -> Self {
        let token = token.into();
        let token = token.trim();
        self.api_token = (!token.is_empty()).then(|| Arc::from(token));
        self
    }

    /// Configure the optional static bearer token from an `Option`.
    pub fn with_optional_api_token(mut self, token: Option<String>) -> Self {
        match token {
            Some(token) => self.with_api_token(token),
            None => {
                self.api_token = None;
                self
            }
        }
    }

    /// The configured static bearer token, if any. Kept crate-accessible for
    /// the router; not exposed as a response field.
    pub fn api_token(&self) -> Option<&str> {
        self.api_token.as_deref()
    }

    /// The durable V2 engine (agents, threads, runs, approvals, transcript).
    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// The auto-driving actor manager used by HTTP submissions and decisions.
    pub fn manager(&self) -> &ActorManager {
        &self.manager
    }

    /// Number of SSE event streams currently polling for this service.
    /// Handlers increment it before returning `text/event-stream`; the count
    /// returns to zero as soon as a stream's producer task exits (including
    /// when the client disconnects and its response body is dropped).
    pub fn active_event_streams(&self) -> usize {
        self.active_event_streams.load(Ordering::SeqCst)
    }

    /// Shared counter handle for the SSE module's RAII stream guard.
    pub(crate) fn event_stream_counter(&self) -> Arc<AtomicUsize> {
        self.active_event_streams.clone()
    }
}

/// Initialise tracing once (no-op if a subscriber is already installed).
/// Honours `RUST_LOG`; defaults to `info`.
pub fn init_tracing() {
    use tracing_subscriber::EnvFilter;

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

/// Bind `addr`, serve the V2 router and return when the accept loop stops.
/// `run_from_env` adds the default Ctrl-C handler; embedders can pass their
/// own shutdown future via [`serve_with_shutdown`].
pub async fn serve(service: V2Service, addr: SocketAddr) -> Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind {addr}"))?;
    serve_with_shutdown(service, listener, shutdown_signal()).await
}

/// Serve an already-bound listener until `shutdown` resolves.
pub async fn serve_with_shutdown<F>(
    service: V2Service,
    listener: TcpListener,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let local = listener.local_addr().context("read listener address")?;
    // Enforce the security baseline for embedders too, not only for
    // `run_from_env`: an unauthenticated listener must stay on loopback.
    if !local.ip().is_loopback() && service.api_token().is_none() {
        bail!(
            "refusing to serve on non-loopback address {local} without {ENV_API_TOKEN}: set a static bearer token or use a loopback address"
        );
    }
    let app = router(service);
    tracing::info!(%local, "personal-agent-v2 listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await
        .context("V2 HTTP server failed")?;
    tracing::info!("personal-agent-v2 stopped");
    Ok(())
}

/// Public library entry point used by the `personal-agent-v2` binary and by
/// hosts that dispatch `PA_RUNTIME=v2` into this crate.
///
/// Reads `PA_V2_DATA_DIR` (required), `PA_V2_BIND` (default `127.0.0.1:8080`),
/// `PA_V2_API_TOKEN` (optional), `PA_V2_SYSTEM_PROMPT` and the provider
/// selectors, builds the real pi-ai provider (failing fast on a missing API
/// key), enforces the non-loopback bind policy, binds, serves and stops on
/// Ctrl-C. Tracing is initialised here if no subscriber exists yet.
pub async fn run_from_env() -> Result<()> {
    init_tracing();
    let config = V2ServerConfig::from_env()?;
    config.validate()?;
    let addr = config.bind;
    // Build the service before binding so bad provider config never opens a port.
    let service = V2Service::from_config(config.service)
        .await?
        .with_optional_api_token(config.api_token);
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind {addr}; set {ENV_BIND} to another address"))?;
    serve_with_shutdown(service, listener, shutdown_signal()).await
}

/// Alias for [`run_from_env`] for hosts that name the entry point `serve_*`.
pub async fn serve_from_env() -> Result<()> {
    run_from_env().await
}

/// Resolve on Ctrl-C. If the handler cannot be installed the server keeps
/// running until the process is terminated instead of exiting prematurely.
async fn shutdown_signal() {
    match tokio::signal::ctrl_c().await {
        Ok(()) => tracing::info!("ctrl-c received; shutting down HTTP server"),
        Err(error) => {
            tracing::warn!(%error, "failed to install ctrl-c handler; server keeps running")
        }
    }
}
