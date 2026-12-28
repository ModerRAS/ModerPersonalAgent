use std::time::Duration;

use personal_agent_engine::{
    BudgetReservation, BudgetState, Engine, EngineError, EngineOptions, ListCursor,
    MAX_LIST_PAGE_LIMIT,
};

async fn active_run(engine: &Engine, name: &str) -> String {
    let agent = engine.create_agent(name).await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let submitted = engine
        .submit_user_message(&thread.id, "list budget holds")
        .await
        .unwrap();
    engine
        .begin_next_run(&thread.id, "budget-listing-test", 30_000)
        .await
        .unwrap()
        .unwrap();
    submitted.run_id
}

fn sorted(mut rows: Vec<BudgetReservation>) -> Vec<BudgetReservation> {
    rows.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
    rows
}

#[tokio::test]
async fn budget_listing_is_ordered_filterable_observable_and_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let run_a = active_run(&engine, "budget-list-a").await;
    let run_b = active_run(&engine, "budget-list-b").await;
    let mut created = Vec::new();
    for (run, amount) in [
        (run_a.as_str(), 60),
        (run_a.as_str(), 10),
        (run_b.as_str(), 20),
    ] {
        created.push(
            engine
                .reserve_budget(run, None, "pricing-v1", amount, 1_000)
                .await
                .unwrap(),
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let expected = sorted(created.clone());

    let first = engine
        .list_budget_reservations_page(None, None, None, 2)
        .await
        .unwrap();
    assert!(first.has_more);
    assert_eq!(first.items, expected[..2]);
    let last = first.items.last().unwrap();
    let after = ListCursor {
        at: last.created_at,
        id: last.id.clone(),
    };
    let second = engine
        .list_budget_reservations_page(None, None, Some(&after), 2)
        .await
        .unwrap();
    assert!(!second.has_more);
    assert_eq!(second.items, expected[2..]);
    let end = ListCursor {
        at: second.items[0].created_at,
        id: second.items[0].id.clone(),
    };
    let empty = engine
        .list_budget_reservations_page(None, None, Some(&end), 2)
        .await
        .unwrap();
    assert!(empty.items.is_empty());
    assert!(!empty.has_more);

    let by_run = engine
        .list_budget_reservations_page(Some(&run_a), None, None, 10)
        .await
        .unwrap();
    assert!(!by_run.has_more);
    assert_eq!(by_run.items.len(), 2);
    assert!(by_run.items.iter().all(|row| row.run_id == run_a));
    let unknown_run = engine
        .list_budget_reservations_page(Some("missing-run"), None, None, 10)
        .await
        .unwrap();
    assert!(unknown_run.items.is_empty());
    assert!(!unknown_run.has_more);

    let all_reserved = engine
        .list_budget_reservations_page(None, Some(BudgetState::Reserved), None, 10)
        .await
        .unwrap();
    assert_eq!(all_reserved.items.len(), 3);
    let settled = engine.settle_budget(&expected[0].id, 35).await.unwrap();
    let released = engine.release_budget(&expected[1].id).await.unwrap();
    for (state, wanted) in [
        (BudgetState::Reserved, &expected[2].id),
        (BudgetState::Settled, &expected[0].id),
        (BudgetState::Released, &expected[1].id),
    ] {
        let page = engine
            .list_budget_reservations_page(None, Some(state), None, 10)
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(&page.items[0].id, wanted);
        assert_eq!(page.items[0].state, state);
    }
    let combined = engine
        .list_budget_reservations_page(Some(&run_a), Some(BudgetState::Released), None, 10)
        .await
        .unwrap();
    assert_eq!(combined.items, vec![released.clone()]);
    // Reading every filter did not rewrite the settled row or any other row.
    assert_eq!(
        engine.get_budget_reservation(&settled.id).await.unwrap(),
        settled
    );
    assert_eq!(
        engine.get_budget_reservation(&released.id).await.unwrap(),
        released
    );
    assert_eq!(
        engine
            .get_budget_reservation(&expected[2].id)
            .await
            .unwrap(),
        expected[2]
    );

    for invalid in [0, MAX_LIST_PAGE_LIMIT + 1] {
        let error = engine
            .list_budget_reservations_page(None, None, None, invalid)
            .await
            .expect_err("out-of-range page size must be rejected");
        assert!(matches!(error, EngineError::Conflict(_)), "{error:?}");
    }
}
