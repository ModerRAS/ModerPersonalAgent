use personal_agent_engine::{BudgetState, Engine, EngineError, EngineOptions};

async fn active_run(engine: &Engine) -> String {
    let agent = engine.create_agent("budget-idempotency").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let submitted = engine
        .submit_user_message(&thread.id, "reserve carefully")
        .await
        .unwrap();
    engine
        .begin_next_run(&thread.id, "budget-test-driver", 30_000)
        .await
        .unwrap()
        .unwrap();
    submitted.run_id
}

#[tokio::test]
async fn idempotent_reservation_replays_current_state_and_rejects_changed_identity() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let run_id = active_run(&engine).await;
    let key = "retry-model-charge-1";

    let (created, was_created) = engine
        .reserve_budget_idempotent(key, &run_id, None, "pricing-v1", 60, 100)
        .await
        .unwrap();
    assert!(was_created);
    assert!(created.id.starts_with("budget-idem-v1:"));
    assert_eq!(created.state, BudgetState::Reserved);
    assert_eq!(created.reserved_micros, 60);
    assert_eq!(created.settled_micros, None);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 0));

    let (replayed, was_created) = engine
        .reserve_budget_idempotent(key, &run_id, None, "pricing-v1", 60, 100)
        .await
        .unwrap();
    assert!(!was_created);
    assert_eq!(replayed, created);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 0));

    // Identity mismatches must never mutate the original or consume capacity.
    for (run, attempt, pricing, reserved) in [
        (run_id.as_str(), None, "pricing-v1", 61),
        (run_id.as_str(), None, "pricing-v2", 60),
        ("some-other-run", None, "pricing-v1", 60),
        (run_id.as_str(), Some("not-an-attempt"), "pricing-v1", 60),
    ] {
        let error = engine
            .reserve_budget_idempotent(key, run, attempt, pricing, reserved, 100)
            .await
            .expect_err("changed identity must conflict");
        assert!(matches!(error, EngineError::Conflict(_)), "{error:?}");
        assert_eq!(
            engine.get_budget_reservation(&created.id).await.unwrap(),
            created
        );
        assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 0));
    }

    // The limit is an original admission argument, not stored replay identity:
    // retrying after the cap tightened still returns the already-created hold.
    let (replayed_after_tightening, was_created) = engine
        .reserve_budget_idempotent(key, &run_id, None, "pricing-v1", 60, 50)
        .await
        .unwrap();
    assert!(!was_created);
    assert_eq!(replayed_after_tightening, created);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 0));

    engine.close().await;
    drop(engine);
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let (replayed_after_restart, was_created) = engine
        .reserve_budget_idempotent(key, &run_id, None, "pricing-v1", 60, 100)
        .await
        .unwrap();
    assert!(!was_created);
    assert_eq!(replayed_after_restart, created);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 0));

    let settled = engine.settle_budget(&created.id, 35).await.unwrap();
    let (replayed_settled, was_created) = engine
        .reserve_budget_idempotent(key, &run_id, None, "pricing-v1", 60, 100)
        .await
        .unwrap();
    assert!(!was_created);
    assert_eq!(replayed_settled, settled);
    assert_eq!(replayed_settled.state, BudgetState::Settled);
    assert_eq!(replayed_settled.settled_micros, Some(35));
    assert_eq!(replayed_settled.updated_at, settled.updated_at);
    assert!(settled.updated_at >= created.updated_at);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (0, 35));

    let (second, was_created) = engine
        .reserve_budget_idempotent("retry-model-charge-2", &run_id, None, "pricing-v1", 60, 200)
        .await
        .unwrap();
    assert!(was_created);
    assert_ne!(second.id, created.id);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 35));
    let released = engine.release_budget(&second.id).await.unwrap();
    let (replayed_released, was_created) = engine
        .reserve_budget_idempotent("retry-model-charge-2", &run_id, None, "pricing-v1", 60, 100)
        .await
        .unwrap();
    assert!(!was_created);
    assert_eq!(replayed_released, released);
    assert_eq!(replayed_released.state, BudgetState::Released);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (0, 35));
}

#[tokio::test]
async fn racing_same_idempotency_key_reserves_once() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let run_id = active_run(&engine).await;
    let (first, second) = tokio::join!(
        engine.reserve_budget_idempotent("concurrent-hold", &run_id, None, "pricing-v1", 60, 100),
        engine.reserve_budget_idempotent("concurrent-hold", &run_id, None, "pricing-v1", 60, 100)
    );
    let (first, first_created) = first.unwrap();
    let (second, second_created) = second.unwrap();
    assert_ne!(
        first_created, second_created,
        "exactly one caller creates the hold"
    );
    assert_eq!(first, second);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 0));
    assert_eq!(
        engine.get_budget_reservation(&first.id).await.unwrap(),
        first
    );
}

#[tokio::test]
async fn rejected_reservation_leaves_key_free_for_a_valid_retry() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let run_id = active_run(&engine).await;
    let key = "retry-after-cap-rejection";

    let error = engine
        .reserve_budget_idempotent(key, &run_id, None, "pricing-v1", 60, 50)
        .await
        .expect_err("the unchanged cap rejects the first attempt");
    assert!(matches!(error, EngineError::Conflict(_)), "{error:?}");
    assert_eq!(engine.budget_outstanding().await.unwrap(), (0, 0));

    let (reservation, created) = engine
        .reserve_budget_idempotent(key, &run_id, None, "pricing-v1", 60, 100)
        .await
        .unwrap();
    assert!(created);
    assert_eq!(reservation.state, BudgetState::Reserved);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 0));

    for invalid in [String::new(), "x".repeat(257)] {
        let error = engine
            .reserve_budget_idempotent(&invalid, &run_id, None, "pricing-v1", 1, 1_000)
            .await
            .expect_err("invalid key must not create a hold");
        assert!(matches!(error, EngineError::Conflict(_)), "{error:?}");
    }
    assert_eq!(
        engine
            .get_budget_reservation(&reservation.id)
            .await
            .unwrap(),
        reservation
    );
    assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 0));
}
