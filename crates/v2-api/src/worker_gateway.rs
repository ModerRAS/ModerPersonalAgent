//! Optional embedded Worker v2 gRPC gateway for the V2 HTTP Brain.
//!
//! Disabled by default. `PA_V2_WORKER_GATEWAY=1` plus `PA_V2_WORKER_TOOLS_FILE`
//! starts a durable `BrainGrpcServer` inside `personal-agent-v2` and installs
//! the declared, explicitly Worker-targeted tools into the service. The
//! gateway reuses the existing `PA_V2_BRAIN_*` environment contract from
//! `personal-agent-v2-brain` (bind, durable SQLite, pairing/credential, TLS).
//! `PA_V2_BRAIN_DB` is mandatory here so worker state is never memory-only.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use personal_agent_pi_ai::ToolDefinition;
use personal_agent_v2_node::{BrainConfig, EnvSource, ProcessEnv};
use personal_agent_worker_v2::grpc::{BrainGrpcHandle, BrainGrpcServer, WorkerGrpcError};
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::worker_tools::WorkerToolBackend;
use crate::worker_tools::{WorkerTool, MAX_WORKER_TEXT_ARTIFACT_BYTES, MAX_WORKER_TOOL_TIMEOUT_MS};

/// Explicit opt-in to the embedded Worker gRPC gateway.
pub const ENV_WORKER_GATEWAY: &str = "PA_V2_WORKER_GATEWAY";
/// Path to the JSON array of declared Worker tools.
pub const ENV_WORKER_TOOLS_FILE: &str = "PA_V2_WORKER_TOOLS_FILE";

/// Validated configuration for one embedded Worker gateway.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerGatewayConfig {
    pub brain: BrainConfig,
    pub tools_path: PathBuf,
}

impl WorkerGatewayConfig {
    /// Resolve `PA_V2_WORKER_GATEWAY` and the Brain/tool file variables from
    /// the process environment. Returns `None` unless explicitly enabled.
    pub fn from_env() -> Result<Option<Self>> {
        Self::from_env_with(&ProcessEnv)
    }

    pub fn from_env_with(env: &impl EnvSource) -> Result<Option<Self>> {
        let toggle = env
            .get(ENV_WORKER_GATEWAY)
            .map_err(|error| anyhow::anyhow!("cannot read {ENV_WORKER_GATEWAY}: {error}"))?
            .unwrap_or_default();
        let toggle = toggle.trim().to_ascii_lowercase();
        match toggle.as_str() {
            "" | "0" | "false" | "no" | "off" => return Ok(None),
            "1" | "true" | "yes" | "on" => {}
            other => bail!("{ENV_WORKER_GATEWAY} must be 1/true/on or 0/false/off, got {other:?}"),
        }

        let tools_path = env
            .get(ENV_WORKER_TOOLS_FILE)
            .map_err(|error| anyhow::anyhow!("cannot read {ENV_WORKER_TOOLS_FILE}: {error}"))?
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                anyhow::anyhow!("{ENV_WORKER_GATEWAY}=1 requires {ENV_WORKER_TOOLS_FILE}")
            })?;
        let brain = BrainConfig::from_env(env)
            .map_err(|error| anyhow::anyhow!("invalid Worker gateway Brain config: {error}"))?;
        if brain.db_path.is_none() {
            bail!("{ENV_WORKER_GATEWAY}=1 requires PA_V2_BRAIN_DB (durable Worker SQLite path)");
        }
        Ok(Some(Self {
            brain,
            tools_path: PathBuf::from(tools_path),
        }))
    }
}

/// JSON declaration of one model-facing Worker tool.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawWorkerTool {
    name: String,
    description: String,
    parameters: serde_json::Value,
    target_worker_id: String,
    timeout_ms: u64,
    #[serde(default)]
    approval: Option<RawApproval>,
    #[serde(default)]
    policy_version: String,
    #[serde(default)]
    utf8_text_max_bytes: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RawApproval {
    Required,
    NotRequired,
}

/// Load and validate a JSON array of Worker tool declarations.
pub fn load_worker_tools(path: &Path) -> Result<Vec<WorkerTool>> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("cannot read {ENV_WORKER_TOOLS_FILE} {}", path.display()))?;
    let declared: Vec<RawWorkerTool> = serde_json::from_str(&raw)
        .with_context(|| format!("invalid Worker tool JSON in {}", path.display()))?;
    if declared.is_empty() {
        bail!("{ENV_WORKER_TOOLS_FILE} must declare at least one Worker tool");
    }
    let mut tools = Vec::with_capacity(declared.len());
    for (index, item) in declared.into_iter().enumerate() {
        if item.name.trim().is_empty() {
            bail!("Worker tool #{index} has an empty name");
        }
        if !item.parameters.is_object() {
            bail!(
                "Worker tool {:?} parameters must be a JSON object",
                item.name
            );
        }
        if item.timeout_ms == 0 || item.timeout_ms > MAX_WORKER_TOOL_TIMEOUT_MS {
            bail!(
                "Worker tool {:?} timeout_ms must be in 1..={MAX_WORKER_TOOL_TIMEOUT_MS}",
                item.name
            );
        }
        if let Some(bytes) = item.utf8_text_max_bytes {
            if bytes == 0 || bytes > MAX_WORKER_TEXT_ARTIFACT_BYTES {
                bail!(
                    "Worker tool {:?} utf8_text_max_bytes must be in 1..={MAX_WORKER_TEXT_ARTIFACT_BYTES}",
                    item.name
                );
            }
        }
        let definition = ToolDefinition {
            name: item.name,
            description: item.description,
            parameters: item.parameters,
        };
        let mut tool = match item.approval.unwrap_or(RawApproval::Required) {
            RawApproval::Required => WorkerTool::requiring_approval(
                definition,
                item.target_worker_id,
                item.timeout_ms,
                item.policy_version,
            ),
            RawApproval::NotRequired => WorkerTool::requiring_approval(
                definition,
                item.target_worker_id,
                item.timeout_ms,
                String::new(),
            )
            .without_approval(),
        };
        if let Some(bytes) = item.utf8_text_max_bytes {
            tool = tool.with_utf8_text_artifacts(bytes);
        }
        tools.push(tool);
    }
    Ok(tools)
}

/// Running embedded Worker gateway; dropping does not stop the spawned task,
/// call [`WorkerGatewayRuntime::shutdown`] during orderly shutdown.
pub struct WorkerGatewayRuntime {
    handle: BrainGrpcHandle,
    backend: Arc<WorkerToolBackend>,
    local_addr: std::net::SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<Result<(), WorkerGrpcError>>>,
}

impl WorkerGatewayRuntime {
    /// Open durable Brain state, bind the gRPC listener and start serving.
    pub async fn start(config: WorkerGatewayConfig) -> Result<Self> {
        let tools = load_worker_tools(&config.tools_path)?;
        let grpc_config = config
            .brain
            .to_grpc_config()
            .map_err(|error| anyhow::anyhow!("invalid Worker gateway config: {error}"))?;
        let server = BrainGrpcServer::open(grpc_config)
            .await
            .map_err(|error| anyhow::anyhow!("cannot open Worker gateway Brain: {error:?}"))?;
        let listener = TcpListener::bind(config.brain.bind)
            .await
            .with_context(|| format!("cannot bind Worker gateway gRPC at {}", config.brain.bind))?;
        let local_addr = listener
            .local_addr()
            .context("cannot inspect Worker gateway listener address")?;
        let handle = server.handle();
        let backend = Arc::new(
            WorkerToolBackend::new(handle.clone(), tools)
                .map_err(|error| anyhow::anyhow!("invalid Worker tool declaration: {error}"))?,
        );
        let (shutdown, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            server
                .serve_listener(listener, async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        tracing::info!(
            addr = %local_addr,
            target_worker = %if config.brain.tls.is_some() { "tls_or_mtls" } else { "plaintext" },
            "embedded Worker gateway listening"
        );
        Ok(Self {
            handle,
            backend,
            local_addr,
            shutdown: Some(shutdown),
            task: Some(task),
        })
    }

    pub fn handle(&self) -> BrainGrpcHandle {
        self.handle.clone()
    }

    pub fn backend(&self) -> Arc<WorkerToolBackend> {
        self.backend.clone()
    }

    pub fn local_addr(&self) -> std::net::SocketAddr {
        self.local_addr
    }

    /// Signal graceful shutdown and wait for the gRPC task to finish.
    pub async fn shutdown(mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(task) = self.task.take() {
            match task.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(%error, "Worker gateway stopped with error"),
                Err(error) if error.is_cancelled() => {}
                Err(error) => tracing::warn!(%error, "Worker gateway task failed"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker_tools::{WorkerArtifactDelivery, WorkerToolApproval};
    use personal_agent_agent_loop::{CancelToken, ToolInvocation};
    use personal_agent_engine::{ToolBackend, ToolExecutionResult};
    use personal_agent_worker_v2::grpc::{
        ExitStatusHandler, WorkerGrpcRunner, WorkerGrpcRunnerConfig, WorkerReconnectPolicy,
    };
    use serde_json::json;
    use std::collections::HashMap;
    use tokio::time::{timeout, Duration};

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    fn write_tools(dir: &Path) -> PathBuf {
        let path = dir.join("worker-tools.json");
        let body = r#"[
          {"name":"worker_echo","description":"Echo text on worker-1","parameters":{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]},"target_worker_id":"worker-1","timeout_ms":30000,"approval":"not_required","utf8_text_max_bytes":4096}
        ]"#;
        std::fs::write(&path, body).expect("write tools file");
        path
    }

    fn write_shell_tools(dir: &Path) -> PathBuf {
        let path = dir.join("worker-shell-tools.json");
        let body = r#"[
          {"name":"worker_echo","description":"Run a shell command on worker-1","parameters":{"type":"object","properties":{"argv":{"type":"array","items":{"type":"string"}},"cwd":{"type":"string"}},"required":["argv"]},"target_worker_id":"worker-1","timeout_ms":30000,"approval":"not_required"}
        ]"#;
        std::fs::write(&path, body).expect("write shell tools file");
        path
    }

    #[test]
    fn gateway_is_disabled_by_default_and_requires_explicit_opt_in() {
        assert!(WorkerGatewayConfig::from_env_with(&env(&[]))
            .unwrap()
            .is_none());
        assert!(
            WorkerGatewayConfig::from_env_with(&env(&[(ENV_WORKER_GATEWAY, "off")]))
                .unwrap()
                .is_none()
        );
        let error = WorkerGatewayConfig::from_env_with(&env(&[(ENV_WORKER_GATEWAY, "maybe")]))
            .unwrap_err()
            .to_string();
        assert!(error.contains(ENV_WORKER_GATEWAY));
    }

    #[test]
    fn enabled_gateway_requires_tools_file_and_durable_brain_db() {
        let missing_tools = WorkerGatewayConfig::from_env_with(&env(&[
            (ENV_WORKER_GATEWAY, "1"),
            ("PA_V2_BRAIN_DB", "/tmp/worker.sqlite3"),
        ]))
        .unwrap_err()
        .to_string();
        assert!(missing_tools.contains(ENV_WORKER_TOOLS_FILE));

        let missing_db = WorkerGatewayConfig::from_env_with(&env(&[
            (ENV_WORKER_GATEWAY, "true"),
            (ENV_WORKER_TOOLS_FILE, "/tmp/worker-tools.json"),
        ]))
        .unwrap_err()
        .to_string();
        assert!(missing_db.contains("PA_V2_BRAIN_DB"));

        let parsed = WorkerGatewayConfig::from_env_with(&env(&[
            (ENV_WORKER_GATEWAY, "1"),
            (ENV_WORKER_TOOLS_FILE, "/tmp/worker-tools.json"),
            ("PA_V2_BRAIN_BIND", "127.0.0.1:0"),
            ("PA_V2_BRAIN_DB", "/tmp/worker.sqlite3"),
            ("PA_V2_BRAIN_PAIRING_CODE", "one-time-code"),
            ("PA_V2_BRAIN_PAIRING_WORKER", "worker-1"),
        ]))
        .unwrap()
        .expect("enabled gateway");
        assert_eq!(parsed.tools_path, PathBuf::from("/tmp/worker-tools.json"));
        assert_eq!(
            parsed.brain.db_path.as_deref(),
            Some(Path::new("/tmp/worker.sqlite3"))
        );
        assert_eq!(parsed.brain.bind.to_string(), "127.0.0.1:0");
        assert_eq!(parsed.brain.pairing.as_ref().unwrap().worker_id, "worker-1");
    }

    #[tokio::test]
    async fn embedded_gateway_executes_engine_tool_through_real_worker() {
        let dir = tempfile::tempdir().unwrap();
        let tools_path = write_shell_tools(dir.path());
        let pairing_code = "gateway-pairing-code";
        let brain_db = dir.path().join("worker-gateway.sqlite3");
        let env_vars = env(&[
            (ENV_WORKER_GATEWAY, "1"),
            (
                ENV_WORKER_TOOLS_FILE,
                tools_path.to_str().expect("tools path is UTF-8"),
            ),
            ("PA_V2_BRAIN_BIND", "127.0.0.1:0"),
            (
                "PA_V2_BRAIN_DB",
                brain_db.to_str().expect("brain db path is UTF-8"),
            ),
            ("PA_V2_BRAIN_PAIRING_CODE", pairing_code),
            ("PA_V2_BRAIN_PAIRING_WORKER", "worker-1"),
        ]);
        let gateway_config = WorkerGatewayConfig::from_env_with(&env_vars)
            .unwrap()
            .expect("gateway enabled");
        let runtime = WorkerGatewayRuntime::start(gateway_config).await.unwrap();
        let address = runtime.local_addr();

        let runner_config =
            WorkerGrpcRunnerConfig::new(format!("http://{address}"), "gateway-e2e-instance")
                .with_pairing_code(pairing_code)
                .with_identity("gateway-worker", std::env::consts::OS, "0.1-test")
                .with_capabilities(["local_shell"])
                .with_reconnect(
                    WorkerReconnectPolicy::default()
                        .with_initial_backoff(Duration::from_millis(50)),
                );
        let runner = WorkerGrpcRunner::connect(runner_config).await.unwrap();
        let (stop_worker, stop_worker_rx) = tokio::sync::oneshot::channel::<()>();
        let worker_task = tokio::spawn(async move {
            runner
                .run(ExitStatusHandler, async move {
                    let _ = stop_worker_rx.await;
                })
                .await
        });
        let handle = runtime.handle();
        assert!(
            handle
                .wait_until_online("worker-1", Duration::from_secs(10))
                .await,
            "paired Worker must become online"
        );

        let argv = if cfg!(windows) {
            json!(["cmd.exe", "/D", "/C", "echo hello-worker-e2e"])
        } else {
            json!(["/bin/sh", "-c", "echo hello-worker-e2e"])
        };
        let backend = runtime.backend();
        let result = backend
            .execute(
                &ToolInvocation {
                    turn: 1,
                    tool_call_id: "call-1".into(),
                    tool_name: "worker_echo".into(),
                    arguments: json!({"argv": argv}),
                },
                &CancelToken::new(),
            )
            .await;
        let rendered = format!("{result:?}");
        assert!(
            matches!(result, ToolExecutionResult::Success { .. }),
            "real Worker execution must succeed: {rendered}"
        );
        assert!(rendered.contains("exit_code"), "details: {rendered}");

        let _ = stop_worker.send(());
        let _ = timeout(Duration::from_secs(10), worker_task).await;
        runtime.shutdown().await;
    }

    #[test]
    fn tool_file_parses_declared_targets_and_rejects_malformed_entries() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_tools(dir.path());
        let tools = load_worker_tools(&path).unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].definition.name, "worker_echo");
        assert_eq!(tools[0].target_worker_id, "worker-1");
        assert_eq!(tools[0].timeout_ms, 30_000);
        assert_eq!(tools[0].approval, WorkerToolApproval::NotRequired);
        assert_eq!(
            tools[0].artifact_delivery,
            WorkerArtifactDelivery::Utf8Text { max_bytes: 4096 }
        );

        let bad = dir.path().join("bad.json");
        std::fs::write(&bad, r#"[{"name":"x","description":"x","parameters":1,"target_worker_id":"w","timeout_ms":1}]"#).unwrap();
        let error = load_worker_tools(&bad).unwrap_err().to_string();
        assert!(error.contains("parameters must be a JSON object"));
    }

    #[tokio::test]
    async fn gateway_starts_durably_and_stops_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let tools_path = write_tools(dir.path());
        let db_path = dir.path().join("worker-brain.sqlite3");
        let config = WorkerGatewayConfig {
            brain: BrainConfig {
                bind: "127.0.0.1:0".parse().unwrap(),
                db_path: Some(db_path.clone()),
                pairing: None,
                worker_credential: None,
                tls: None,
            },
            tools_path,
        };
        let runtime = WorkerGatewayRuntime::start(config).await.unwrap();
        assert_ne!(runtime.local_addr().port(), 0);
        assert!(runtime.backend().tool("worker_echo").is_some());
        assert!(
            db_path.exists(),
            "durable Worker Brain SQLite must be created"
        );
        runtime.shutdown().await;
    }
}
