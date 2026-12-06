use personal_agent::bootstrap;
use personal_agent_config::Config;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.iter().any(|arg| arg == "--version" || arg == "-V") {
        println!("personal-agent {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if args.iter().any(|arg| arg == "--check-config") {
        let config = Config::load()?;
        config.validate()?;
        println!("配置有效，监听 {}", config.server.bind);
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
            match scheduler.tick_schedules().await {
                Ok(_) => {}
                Err(err) if err.to_string().contains("写入器已关闭") => break,
                Err(err) => tracing::warn!(error = %err, "调度检查失败"),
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
