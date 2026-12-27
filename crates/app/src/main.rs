use anyhow::Context;
use personal_agent::bootstrap;
use personal_agent_config::Config;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.iter().any(|arg| arg == "--version" || arg == "-V") {
        println!("personal-agent {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    // Offline V2 maintenance commands operate on a stopped data directory.
    // They are deliberately dispatched before the V1/V2 runtime switch so an
    // operator can back up or verify a store without starting an HTTP server.
    if personal_agent::v2_ops::maybe_run(&args).await? {
        return Ok(());
    }
    // Opt-in V2 runtime entry. The default remains the frozen, runnable V1
    // process until the V2 HTTP surface reaches parity with V1 auth/Web/SSE.
    let runtime = std::env::var("PA_RUNTIME");
    match runtime {
        Ok(ref value) if value.is_empty() || value == "v1" => {}
        Err(std::env::VarError::NotPresent) => {}
        Ok(ref value) if value == "v2" => {
            if args.iter().any(|arg| {
                matches!(
                    arg.as_str(),
                    "--check-config" | "backup" | "restore" | "rotate-master-key"
                )
            }) {
                anyhow::bail!(
                    "PA_RUNTIME=v2 暂不支持 V1 的 --check-config/backup/restore/rotate-master-key 子命令；请使用 V2 HTTP 服务或运维 API"
                );
            }
            // Hold the cross-process data-directory lease for the entire V2
            // runtime lifetime. Offline v2-backup/v2-restore/v2-gc acquire the
            // conflicting exclusive lease and fail fast while this service is
            // alive instead of racing a live writer.
            if let Ok(data_dir) = std::env::var("PA_V2_DATA_DIR") {
                if !data_dir.is_empty() {
                    let _lease = personal_agent_engine::MaintenanceLease::try_exclusive(&data_dir)
                        .map_err(|error| anyhow::anyhow!("无法启动 V2 服务：{error}"))?;
                    return personal_agent_v2_api::run_from_env().await;
                }
            }
            return personal_agent_v2_api::run_from_env().await;
        }
        Ok(other) => {
            anyhow::bail!("不支持的 PA_RUNTIME={other:?}；可选值为 v1 或 v2");
        }
        Err(error) => return Err(error.into()),
    }
    if args.iter().any(|arg| arg == "--check-config") {
        let config = Config::load()?;
        config.validate()?;
        println!("配置有效，监听 {}", config.server.bind);
        return Ok(());
    }
    if args.iter().any(|arg| arg == "backup") {
        let config = Config::load()?;
        personal_agent::init_tracing(&config);
        let dest = flag(&args, "--dest").context("backup 需要 --dest 目录")?;
        personal_agent::backup_data(&config, std::path::Path::new(dest)).await?;
        println!("已备份到 {dest}");
        return Ok(());
    }
    if args.iter().any(|arg| arg == "rotate-master-key") {
        let config_path =
            std::env::var("PA_CONFIG").unwrap_or_else(|_| "config/config.toml".to_string());
        let new_env = flag(&args, "--env").context("rotate-master-key 需要 --env 新环境变量名")?;
        personal_agent::rotate_master_key(std::path::Path::new(&config_path), new_env).await?;
        println!(
            "主密钥引用已改为 {new_env}。请确认该环境变量已设置，然后重启进程。明文没有写入配置或数据库。"
        );
        return Ok(());
    }
    if args.iter().any(|arg| arg == "restore") {
        let config = Config::load()?;
        personal_agent::init_tracing(&config);
        let source = flag(&args, "--from").context("restore 需要 --from 目录")?;
        personal_agent::restore_data(&config, std::path::Path::new(source))?;
        println!("已从 {source} 恢复");
        return Ok(());
    }
    let config = Config::load()?;
    personal_agent::init_tracing(&config);
    let server = bootstrap(&config).await?;
    let listener = tokio::net::TcpListener::bind(server.bind).await?;
    tracing::info!(address = %server.bind, "Personal Agent 已启动");
    let workers = server.runtime.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            match workers.reconcile_workers().await {
                Ok(_) => {}
                Err(err) if err.to_string().contains("写入器已关闭") => break,
                Err(err) => tracing::warn!(error = %err, "Worker 离线检查失败"),
            }
        }
    });
    let scheduler = server.runtime.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            match scheduler.reconcile().await {
                Ok(_) => {}
                Err(err) if err.to_string().contains("写入器已关闭") => break,
                Err(err) => tracing::warn!(error = %err, "Reconciliation 失败"),
            }
        }
    });
    let db = server.db.clone();
    let result = axum::serve(listener, server.router)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            tracing::info!("正在关闭数据库");
            db.close().await;
        })
        .await;
    result?;
    Ok(())
}

fn flag<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.iter()
        .position(|arg| arg == name)
        .and_then(|index| args.get(index + 1))
        .map(String::as_str)
        .filter(|value| !value.is_empty() && !value.starts_with('-'))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
