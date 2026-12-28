use personal_agent_engine::{Engine, EngineError, EngineOptions};

#[tokio::test]
async fn health_check_is_read_only_and_available_during_maintenance() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();

    engine.health_check().await.unwrap();
    // The read-only probe must not queue behind the exclusive write gate.
    let maintenance = engine.begin_maintenance().await.unwrap();
    engine.health_check().await.unwrap();
    drop(maintenance);
    engine.health_check().await.unwrap();
}

#[tokio::test]
async fn health_check_reports_a_closed_database_pool() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    engine.health_check().await.unwrap();

    engine.close().await;
    // Closing is idempotent, even though the first call already shut the pool.
    engine.close().await;
    let error = engine
        .health_check()
        .await
        .expect_err("closed pool must fail the probe");
    assert!(matches!(error, EngineError::Database(_)), "{error:?}");
}
