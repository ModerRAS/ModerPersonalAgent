//! 把配置、数据库、模型和运行时组装成一个进程。

pub mod grpc;
pub use personal_agent_v2_api::v2_ops;

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use personal_agent_api::{router, AppState};
use personal_agent_common::{now_ms, Clock, SystemClock};
use personal_agent_config::Config;
use personal_agent_database::repo::{
    ensure_builtin_tools, ensure_defaults, recover_incomplete_runs, SeedDefaults,
    DEFAULT_ROUTER_PROMPT,
};
use personal_agent_database::Database;
use personal_agent_model::{MockProvider, ModelProvider, OpenAiCompatibleProvider};
use personal_agent_runtime::{AgentRuntime, RuntimeConfig};

pub struct Server {
    pub router: axum::Router,
    pub bind: SocketAddr,
    pub db: Database,
    pub runtime: personal_agent_runtime::AgentRuntime,
    pub worker_grpc: SocketAddr,
}

pub async fn bootstrap(config: &Config) -> anyhow::Result<Server> {
    config
        .validate()
        .map_err(|err| anyhow::anyhow!(err.to_string()))?;
    ensure_master_key(config)?;
    let db = Database::connect(&config.database_settings())
        .await
        .context("初始化数据库失败")?;
    let echo_policy = match std::env::var("PA_TEST_TOOL_APPROVAL").as_deref() {
        Ok("echo") => "approval",
        _ => "auto",
    };
    ensure_builtin_tools(&db, now_ms(), echo_policy)
        .await
        .context("注册内置工具失败")?;
    ensure_defaults(
        &db,
        SeedDefaults {
            now_ms: now_ms(),
            provider: config.model.provider.clone(),
            endpoint: config.model.endpoint.clone(),
            model: config.model.model.clone(),
            secret_ref: config.model.secret_ref.clone(),
            timeout_ms: config.model.timeout_ms as i64,
            max_context_tokens: config.model.max_context_tokens,
            router_prompt: DEFAULT_ROUTER_PROMPT.to_string(),
            seed_router: config.agent.seed_router,
        },
    )
    .await
    .context("写入默认模型配置和 Router 失败")?;
    let recovery = recover_incomplete_runs(&db, now_ms())
        .await
        .context("恢复未完成的 Agent Run 失败")?;
    if !recovery.interrupted.is_empty() || !recovery.unknown.is_empty() {
        tracing::warn!(
            interrupted = recovery.interrupted.len(),
            unknown = recovery.unknown.len(),
            orphaned_pending = recovery.orphaned_pending.len(),
            "启动时处理了未完成的 Agent Run"
        );
    }
    let provider = build_provider(config)?;
    let runtime = AgentRuntime::new(
        db.clone(),
        provider,
        Arc::new(SystemClock) as Arc<dyn Clock>,
        runtime_config(config),
    );
    let recovered_tasks = runtime
        .recover_tasks()
        .await
        .context("恢复未完成的任务失败")?;
    if !recovered_tasks.is_empty() {
        tracing::warn!(count = recovered_tasks.len(), "启动时处理了未完成的任务");
    }
    let reconciled = runtime
        .reconcile_reflections()
        .await
        .context("恢复未完成的反思失败")?;
    if reconciled > 0 {
        tracing::warn!(count = reconciled, "启动时处理了未完成的反思");
    }
    let recovered_events = runtime
        .recover_events()
        .await
        .context("恢复未处理的事件失败")?;
    if recovered_events > 0 {
        tracing::warn!(count = recovered_events, "启动时处理了未完成的事件");
    }
    runtime
        .tick_schedules()
        .await
        .context("启动时检查调度失败")?;
    runtime
        .reconcile_workers()
        .await
        .context("恢复 Worker 连接失败")?;
    let worker_grpc = config
        .worker
        .grpc_bind
        .parse::<SocketAddr>()
        .with_context(|| format!("worker.grpc_bind 无法解析：{}", config.worker.grpc_bind))?;
    let tls = if config.worker.tls_cert.trim().is_empty() {
        None
    } else {
        Some(grpc::WorkerTlsFiles {
            cert_path: config.worker.tls_cert.clone(),
            key_path: config.worker.tls_key.clone(),
        })
    };
    let worker_grpc = grpc::serve(worker_grpc, runtime.clone(), tls)
        .await
        .context("启动 Worker gRPC 失败")?;
    let bind = config
        .server
        .bind
        .parse::<SocketAddr>()
        .with_context(|| format!("server.bind 无法解析：{}", config.server.bind))?;
    let state = AppState {
        db: db.clone(),
        runtime: runtime.clone(),
        auth: load_auth(config)?,
    };
    Ok(Server {
        router: router(state),
        bind,
        db,
        runtime,
        worker_grpc,
    })
}

fn load_auth(config: &Config) -> anyhow::Result<Option<personal_agent_api::AuthGate>> {
    let name = config.auth.password_env.trim();
    if name.is_empty() {
        return Ok(None);
    }
    let password = std::env::var(name).unwrap_or_default();
    if password.chars().count() < 8 {
        anyhow::bail!("环境变量 {name} 必须至少包含 8 个字符");
    }
    Ok(Some(personal_agent_api::AuthGate::new(
        password,
        config.auth.operator_name.trim().to_string(),
        (config.auth.session_ttl_seconds as i64).saturating_mul(1_000),
    )))
}

fn runtime_config(config: &Config) -> RuntimeConfig {
    RuntimeConfig {
        soft_limit: config.concurrency.agent_runs_soft_limit,
        hard_limit: config.concurrency.agent_runs_hard_limit,
        per_agent_limit: config.concurrency.per_agent_soft_limit,
        max_run_tokens: config.budgets.default_agent.max_run_tokens,
        max_run_cost_microunits: config.budgets.default_agent.max_run_cost_microunits,
        max_run_duration_ms: config
            .budgets
            .default_agent
            .max_run_duration_seconds
            .saturating_mul(1_000),
        global_daily_cost_limit: config.budgets.global_daily_cost_limit,
        global_monthly_cost_limit: config.budgets.global_monthly_cost_limit,
        history_limit: config.agent.history_message_limit,
        max_message_chars: config.agent.max_message_chars,
        output_reserve_tokens: 1_024,
        max_iterations: config.agent.default_max_iterations,
        max_tool_calls: config.agent.default_max_tool_calls,
        reflection_enabled: config.reflection.enabled,
        max_parallel_reflections: config.reflection.max_parallel_runs,
        max_reflection_runs: config.reflection.max_reflection_runs,
        reflection_policy: config.reflection.default_policy.clone(),
        max_event_payload_bytes: config.event.max_payload_bytes,
        event_dedup_window_ms: (config.event.dedup_window_seconds as i64).saturating_mul(1_000),
        worker_offline_timeout_ms: (config.worker.offline_timeout_seconds as i64)
            .saturating_mul(1_000),
        worker_job_lease_ms: (config.worker.job_lease_seconds as i64).saturating_mul(1_000),
        http_allow_loopback: config.http.allow_loopback,
        http_timeout_ms: config.http.timeout_ms,
        artifact_root: std::path::PathBuf::from(&config.artifacts.root),
        artifact_max_bytes: config.artifacts.max_upload_bytes,
        model_requests_limit: config.concurrency.model_requests_limit,
        worker_jobs_limit: config.concurrency.worker_jobs_limit,
    }
}

pub async fn rotate_master_key(config_path: &std::path::Path, new_env: &str) -> anyhow::Result<()> {
    use personal_agent_common::is_env_var_name;
    use personal_agent_database::repo::{append_audit, NewAudit};

    let text = std::fs::read_to_string(config_path)
        .with_context(|| format!("无法读取 {}", config_path.display()))?;
    let config = Config::parse(&text).map_err(|err| anyhow::anyhow!(err.to_string()))?;
    let old = config.secrets.master_key_env.trim().to_string();
    if old.is_empty() {
        anyhow::bail!("当前没有启用主密钥，不能轮换");
    }
    if old == new_env {
        anyhow::bail!("新的环境变量名必须和当前不同");
    }
    if !is_env_var_name(new_env) {
        anyhow::bail!("新的主密钥环境变量名无效");
    }
    require_master_key(&old)?;
    require_master_key(new_env)?;
    let rewritten = Config::rewrite_master_key_env(&text, new_env)
        .map_err(|err| anyhow::anyhow!(err.to_string()))?;
    let db = Database::connect(&config.database_settings())
        .await
        .context("打开数据库失败")?;
    append_audit(
        &db,
        NewAudit {
            actor_type: "operator".into(),
            actor_id: config.auth.operator_name.clone(),
            action: "secret.master_rotated".into(),
            resource_type: "secret_ref".into(),
            resource_id: new_env.to_string(),
            details_json: format!(r#"{{"previous_env":"{old}","next_env":"{new_env}"}}"#),
            created_at: now_ms(),
        },
    )
    .await
    .map_err(|err| anyhow::anyhow!(err.to_string()))?;
    db.checkpoint().await.ok();
    db.close().await;
    let temporary = config_path.with_extension("toml.rotating");
    std::fs::write(&temporary, rewritten).context("写入新配置失败")?;
    std::fs::rename(&temporary, config_path).context("替换配置失败")?;
    Ok(())
}

fn require_master_key(name: &str) -> anyhow::Result<()> {
    let key = personal_agent_database::repo::read_secret_value(name)
        .map_err(|err| anyhow::anyhow!(err.to_string()))?;
    let length = key.chars().count();
    drop(key);
    if length < 16 {
        anyhow::bail!("主密钥环境变量 {name} 至少要有 16 个字符");
    }
    Ok(())
}

pub async fn backup_data(config: &Config, destination: &std::path::Path) -> anyhow::Result<()> {
    config
        .validate()
        .map_err(|err| anyhow::anyhow!(err.to_string()))?;
    let db = Database::connect(&config.database_settings())
        .await
        .context("打开数据库失败")?;
    let manifest = personal_agent_database::create_backup(
        &db,
        std::path::Path::new(&config.artifacts.root),
        destination,
    )
    .await
    .map_err(|err| anyhow::anyhow!(err.to_string()))
    .context("备份失败")?;
    db.close().await;
    tracing::info!(
        files = manifest.artifact_files,
        destination = %destination.display(),
        "数据库和产物已备份"
    );
    Ok(())
}

pub fn restore_data(config: &Config, source: &std::path::Path) -> anyhow::Result<()> {
    config
        .validate()
        .map_err(|err| anyhow::anyhow!(err.to_string()))?;
    personal_agent_database::restore_backup(
        source,
        std::path::Path::new(&config.database.path),
        std::path::Path::new(&config.artifacts.root),
    )
    .map_err(|err| anyhow::anyhow!(err.to_string()))
    .context("恢复失败")?;
    tracing::info!(source = %source.display(), "数据库和产物已恢复");
    Ok(())
}

fn ensure_master_key(config: &Config) -> anyhow::Result<()> {
    let name = config.secrets.master_key_env.trim();
    if name.is_empty() {
        return Ok(());
    }
    let key = personal_agent_database::repo::read_secret_value(name)
        .map_err(|err| anyhow::anyhow!("主密钥环境变量 {name} 不可用：{}", err))?;
    let length = key.chars().count();
    drop(key);
    if length < 16 {
        anyhow::bail!("主密钥环境变量 {name} 至少要有 16 个字符");
    }
    Ok(())
}

fn build_provider(config: &Config) -> anyhow::Result<Arc<dyn ModelProvider>> {
    match config.model.provider.as_str() {
        "mock" => {
            let delay_ms = std::env::var("PA_TEST_MODEL_DELAY_MS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            Ok(Arc::new(MockProvider::echo_after(
                std::time::Duration::from_millis(delay_ms),
            )))
        }
        "openai_compatible" => {
            let key =
                match personal_agent_database::repo::read_secret_value(&config.model.secret_ref) {
                    Ok(value) => value,
                    Err(err) if err.to_string().contains("是空的") => {
                        anyhow::bail!("环境变量 {} 是空的", config.model.secret_ref);
                    }
                    Err(_) => anyhow::bail!(
                        "环境变量 {} 未设置。配置里只保存变量名，不保存 API Key",
                        config.model.secret_ref
                    ),
                };
            let provider = OpenAiCompatibleProvider::new(&config.model.endpoint, key)
                .context("创建 OpenAI 兼容客户端失败")?;
            Ok(Arc::new(provider))
        }
        other => anyhow::bail!("不支持的模型提供方：{other}"),
    }
}

pub fn init_tracing(config: &Config) {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(config.logging.level.clone()));
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
    if config.logging.json {
        builder.json().init();
    } else {
        builder.init();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn toml_path(path: &std::path::Path) -> String {
        path.display().to_string().replace('\\', "\\\\")
    }

    #[tokio::test]
    async fn bootstrap_serves_health_with_a_mock_provider() {
        let path = std::env::temp_dir().join(format!(
            "pa-app-{}-{}.db",
            std::process::id(),
            personal_agent_common::new_id()
        ));
        let config = Config::parse(&format!(
            r#"
            [database]
            path = "{}"
            synchronous = "FULL"
            "#,
            toml_path(&path)
        ))
        .unwrap();
        let server = bootstrap(&config).await.unwrap();
        let response = server
            .router
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        assert!(String::from_utf8(bytes.to_vec()).unwrap().contains("ok"));
        server.db.close().await;
        let text = path.to_string_lossy().to_string();
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{text}-wal"));
        let _ = std::fs::remove_file(format!("{text}-shm"));
    }

    #[tokio::test]
    async fn restart_marks_an_in_flight_model_call_unknown() {
        use personal_agent_common::RunStatus;
        use personal_agent_database::repo::{
            get_run, insert_model_request, insert_run, insert_snapshot, insert_thread, list_agents,
            transition_run, NewModelRequest, NewRun, NewSnapshot, NewThread, Transition,
        };

        let path = std::env::temp_dir().join(format!(
            "pa-app-recover-{}-{}.db",
            std::process::id(),
            personal_agent_common::new_id()
        ));
        let config = Config::parse(&format!(
            r#"
            [database]
            path = "{}"
            synchronous = "FULL"
            "#,
            toml_path(&path)
        ))
        .unwrap();
        let server = bootstrap(&config).await.unwrap();
        let agent = list_agents(&server.db, None, 10, 0)
            .await
            .unwrap()
            .remove(0);
        let thread = insert_thread(
            &server.db,
            NewThread {
                owner_agent_id: agent.id,
                user_id: None,
                title: String::new(),
                visibility: "private".into(),
                metadata_json: "{}".into(),
                now_ms: 10,
            },
        )
        .await
        .unwrap();
        let run = insert_run(
            &server.db,
            NewRun {
                agent_id: agent.id,
                agent_version_id: agent.active_version_id,
                thread_id: thread.id,
                task_id: None,
                task_step_id: None,
                parent_run_id: None,
                fork_type: "normal".into(),
                trigger_type: "user".into(),
                input_json: Some("{}".into()),
                created_at: 10,
            },
        )
        .await
        .unwrap();
        transition_run(
            &server.db,
            run.id,
            Transition {
                to: RunStatus::Running,
                reason: "测试中的执行".into(),
                now_ms: 11,
                wait_reason: None,
                error_json: None,
                result_json: None,
            },
        )
        .await
        .unwrap();
        let snapshot = insert_snapshot(
            &server.db,
            NewSnapshot {
                agent_run_id: run.id,
                revision: 1,
                builder_version: "test".into(),
                prompt_hash: "a".into(),
                context_manifest_json: "{}".into(),
                model_parameters_json: "{}".into(),
                token_count: 1,
                content_hash: "b".into(),
                created_at: 12,
            },
        )
        .await
        .unwrap();
        insert_model_request(
            &server.db,
            NewModelRequest {
                agent_run_id: run.id,
                context_snapshot_id: snapshot.id,
                logical_call_id: personal_agent_common::new_id(),
                provider: "mock".into(),
                model: "mock-echo".into(),
                request_manifest_json: "{}".into(),
                created_at: 12,
            },
        )
        .await
        .unwrap();
        server.db.checkpoint().await.unwrap();
        server.db.close().await;

        let restarted = bootstrap(&config).await.unwrap();
        let recovered = get_run(&restarted.db, run.id).await.unwrap();
        assert_eq!(recovered.status, RunStatus::Unknown);
        restarted.db.close().await;
        let text = path.to_string_lossy().to_string();
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{text}-wal"));
        let _ = std::fs::remove_file(format!("{text}-shm"));
    }

    #[tokio::test]
    async fn master_key_stays_out_of_the_database() {
        let path = std::env::temp_dir().join(format!(
            "pa-master-{}-{}.db",
            std::process::id(),
            personal_agent_common::new_id()
        ));
        let name = format!("PA_MASTER_{}", personal_agent_common::new_id().simple());
        let short_secret = "short-secret";
        unsafe { std::env::set_var(&name, short_secret) };
        let config = Config::parse(&format!(
            r#"
            [database]
            path = "{}"
            synchronous = "FULL"

            [secrets]
            master_key_env = "{name}"
            "#,
            toml_path(&path)
        ))
        .unwrap();
        let rejected = match bootstrap(&config).await {
            Err(err) => err.to_string(),
            Ok(_) => panic!("过短的主密钥不应该通过启动"),
        };
        assert!(rejected.contains("16"));
        assert!(!rejected.contains(short_secret));
        let secret = "master-key-value-0123456789";
        unsafe { std::env::set_var(&name, secret) };
        let server = bootstrap(&config).await.unwrap();
        server.db.checkpoint().await.unwrap();
        server.db.close().await;
        let mut blob = std::fs::read(&path).unwrap_or_default();
        let wal = format!("{}-wal", path.display());
        if let Ok(extra) = std::fs::read(&wal) {
            blob.extend(extra);
        }
        let text = String::from_utf8_lossy(&blob);
        assert!(!text.contains(secret), "主密钥写进了数据库");
        assert!(!text.contains(short_secret));
        unsafe { std::env::remove_var(&name) };
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(wal);
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }

    #[tokio::test]
    async fn rotate_master_key_rewrites_only_the_env_name() {
        let dir =
            std::env::temp_dir().join(format!("pa-rotate-{}", personal_agent_common::new_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("agent.db");
        let config_path = dir.join("config.toml");
        let old = format!("PA_OLD_{}", personal_agent_common::new_id().simple());
        let new_name = format!("PA_NEW_{}", personal_agent_common::new_id().simple());
        let old_secret = "old-master-key-0123456789";
        let new_secret = "new-master-key-0123456789";
        unsafe {
            std::env::set_var(&old, old_secret);
            std::env::set_var(&new_name, "short");
        }
        std::fs::write(
            &config_path,
            format!(
                r#"
                [database]
                path = "{}"
                synchronous = "FULL"

                [secrets]
                master_key_env = "{old}"
                "#,
                toml_path(&db_path)
            ),
        )
        .unwrap();
        let rejected = rotate_master_key(&config_path, &new_name)
            .await
            .unwrap_err()
            .to_string();
        assert!(rejected.contains("16"));
        assert!(!rejected.contains("short"));
        assert!(!rejected.contains(old_secret));
        unsafe { std::env::set_var(&new_name, new_secret) };
        rotate_master_key(&config_path, &new_name).await.unwrap();
        let text = std::fs::read_to_string(&config_path).unwrap();
        assert!(text.contains(&format!("master_key_env = \"{new_name}\"")));
        assert!(!text.contains(old_secret));
        assert!(!text.contains(new_secret));
        let mut blob = std::fs::read(&db_path).unwrap_or_default();
        if let Ok(extra) = std::fs::read(format!("{}-wal", db_path.display())) {
            blob.extend(extra);
        }
        let stored = String::from_utf8_lossy(&blob);
        assert!(stored.contains("secret.master_rotated"));
        assert!(stored.contains(&new_name));
        assert!(!stored.contains(old_secret));
        assert!(!stored.contains(new_secret));
        unsafe {
            std::env::remove_var(&old);
            std::env::remove_var(&new_name);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
