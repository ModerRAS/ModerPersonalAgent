//! Operator-session storage regressions: durable rows, transactional prune +
//! insert, idempotent revocation, and the in-process maintenance write gate.
//! Only the public Engine API (plus the raw pool for independent verification)
//! is used; no production test hooks.

use std::time::Duration;

mod common;
use common::TestStorage;

use personal_agent_engine::{Engine, EngineError, EngineOptions, OperatorSessionRecord};
use tokio::time::timeout;

fn hash(ch: char) -> String {
    std::iter::repeat_n(ch, 64).collect()
}

async fn open_engine() -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    (dir, engine)
}

#[tokio::test]
async fn schema_create_find_and_revoke_are_durable_and_idempotent() {
    let (dir, engine) = open_engine().await;
    // Idempotent schema creation, including the expiry index.
    engine.ensure_operator_session_schema().await.unwrap();
    engine.ensure_operator_session_schema().await.unwrap();
    let index_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_v2_operator_sessions_expires_at'",
    )
    .fetch_one(&engine.test_db())
    .await
    .unwrap();
    assert_eq!(index_count, 1);
    assert_eq!(
        engine.find_operator_session(&hash('a')).await.unwrap(),
        None
    );

    let token = hash('a');
    let csrf = hash('b');
    engine
        .create_operator_session_and_prune(&token, &csrf, "ada", 1_000, 5_000, 1_000)
        .await
        .unwrap();
    let stored = engine.find_operator_session(&token).await.unwrap();
    assert_eq!(
        stored,
        Some(OperatorSessionRecord {
            token_hash: token.clone(),
            csrf_hash: csrf.clone(),
            operator: "ada".to_owned(),
            created_at: 1_000,
            expires_at: 5_000,
            revoked_at: None,
        })
    );

    // The first revocation timestamp sticks; a later revoke is a no-op.
    engine.revoke_operator_session(&token, 2_000).await.unwrap();
    assert_eq!(
        engine
            .find_operator_session(&token)
            .await
            .unwrap()
            .unwrap()
            .revoked_at,
        Some(2_000)
    );
    engine.revoke_operator_session(&token, 3_000).await.unwrap();
    let after = engine.find_operator_session(&token).await.unwrap().unwrap();
    assert_eq!(after.revoked_at, Some(2_000));
    assert_eq!(after.csrf_hash, csrf);
    // Unknown hashes are successful no-ops.
    engine
        .revoke_operator_session(&hash('f'), 4_000)
        .await
        .unwrap();

    // A fresh Engine on the same data directory reuses the durable row and
    // the IF NOT EXISTS schema without an engine migration.
    drop(engine);
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    reopened.ensure_operator_session_schema().await.unwrap();
    let stored = reopened
        .find_operator_session(&token)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.operator, "ada");
    assert_eq!(stored.expires_at, 5_000);
    assert_eq!(stored.revoked_at, Some(2_000));
}

#[tokio::test]
async fn create_prunes_only_rows_expired_by_prune_before() {
    let (_dir, engine) = open_engine().await;
    engine.ensure_operator_session_schema().await.unwrap();
    let expired = hash('a');
    let boundary = hash('b');
    let fresh = hash('c');
    engine
        .create_operator_session_and_prune(&expired, &hash('1'), "old", 100, 1_000, 0)
        .await
        .unwrap();
    engine
        .create_operator_session_and_prune(&boundary, &hash('2'), "edge", 100, 1_000, 0)
        .await
        .unwrap();
    // expires_at <= prune_before is pruned, so a row expiring exactly at the
    // boundary is deleted; a row with a later expiry survives.
    engine
        .create_operator_session_and_prune(&fresh, &hash('3'), "new", 2_000, 9_000, 1_000)
        .await
        .unwrap();
    assert_eq!(engine.find_operator_session(&expired).await.unwrap(), None);
    assert_eq!(engine.find_operator_session(&boundary).await.unwrap(), None);
    let stored = engine.find_operator_session(&fresh).await.unwrap().unwrap();
    assert_eq!(stored.operator, "new");
    assert_eq!(stored.created_at, 2_000);
    assert_eq!(stored.expires_at, 9_000);
    assert_eq!(stored.revoked_at, None);

    // find_operator_session returns expired/revoked rows too; the caller
    // decides whether the session is active.
    let expired_again = hash('d');
    engine
        .create_operator_session_and_prune(&expired_again, &hash('4'), "dead", 10, 20, 10)
        .await
        .unwrap();
    let stored = engine
        .find_operator_session(&expired_again)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.expires_at, 20);
    assert_eq!(stored.revoked_at, None);
}

#[tokio::test]
async fn failed_insert_rolls_back_the_prune_in_the_same_transaction() {
    let (_dir, engine) = open_engine().await;
    engine.ensure_operator_session_schema().await.unwrap();
    let expired = hash('a');
    let duplicate = hash('b');
    engine
        .create_operator_session_and_prune(&expired, &hash('1'), "old", 100, 500, 0)
        .await
        .unwrap();
    engine
        .create_operator_session_and_prune(&duplicate, &hash('2'), "first", 100, 5_000, 0)
        .await
        .unwrap();

    // The prune would delete the expired row, but the INSERT violates the
    // token_hash primary key. The whole transaction must roll back.
    let result = engine
        .create_operator_session_and_prune(&duplicate, &hash('9'), "second", 2_000, 6_000, 500)
        .await;
    assert!(
        matches!(result, Err(EngineError::Database(_))),
        "duplicate insert must fail: {result:?}"
    );
    let still_expired = engine.find_operator_session(&expired).await.unwrap();
    assert!(
        still_expired.is_some(),
        "the prune must roll back with the failed insert"
    );
    assert_eq!(still_expired.unwrap().expires_at, 500);
    let unchanged = engine
        .find_operator_session(&duplicate)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.csrf_hash, hash('2'));
    assert_eq!(unchanged.operator, "first");
    assert_eq!(unchanged.created_at, 100);
    assert_eq!(unchanged.expires_at, 5_000);
    assert_eq!(unchanged.revoked_at, None);
}

#[tokio::test]
async fn maintenance_blocks_schema_initialisation_until_release() {
    let (_dir, engine) = open_engine().await;
    let guard = engine.begin_maintenance().await.unwrap();
    let mut schema = tokio::spawn({
        let engine = engine.clone();
        async move { engine.ensure_operator_session_schema().await }
    });
    assert!(
        timeout(Duration::from_millis(120), &mut schema)
            .await
            .is_err(),
        "schema creation must wait for the maintenance guard"
    );
    // While still blocked, no session table was created by the pending call.
    let table_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'v2_operator_sessions'",
    )
    .fetch_one(&engine.test_db())
    .await
    .unwrap();
    assert_eq!(table_count, 0);

    drop(guard);
    timeout(Duration::from_secs(5), schema)
        .await
        .expect("schema init must finish after maintenance")
        .expect("schema task must not panic")
        .expect("schema init must succeed");
    engine.ensure_operator_session_schema().await.unwrap();
    assert_eq!(
        engine.find_operator_session(&hash('a')).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn maintenance_blocks_create_and_revoke_while_find_stays_readable() {
    let (_dir, engine) = open_engine().await;
    engine.ensure_operator_session_schema().await.unwrap();
    let existing = hash('c');
    let expired = hash('e');
    let incoming = hash('d');
    engine
        .create_operator_session_and_prune(&existing, &hash('r'), "ada", 100, 10_000, 0)
        .await
        .unwrap();
    engine
        .create_operator_session_and_prune(&expired, &hash('x'), "old", 100, 500, 0)
        .await
        .unwrap();

    let guard = engine.begin_maintenance().await.unwrap();
    let create_token = incoming.clone();
    let mut create = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .create_operator_session_and_prune(
                    &create_token,
                    &hash('n'),
                    "new",
                    1_000,
                    20_000,
                    500,
                )
                .await
        }
    });
    let revoke_token = existing.clone();
    let mut revoke = tokio::spawn({
        let engine = engine.clone();
        async move { engine.revoke_operator_session(&revoke_token, 1_100).await }
    });
    assert!(
        timeout(Duration::from_millis(120), &mut create)
            .await
            .is_err(),
        "session create/prune must wait for maintenance"
    );
    assert!(
        timeout(Duration::from_millis(120), &mut revoke)
            .await
            .is_err(),
        "session revocation must wait for maintenance"
    );

    // Reads are exempt: during the guard the pre-existing row is visible, the
    // pending create has neither pruned nor inserted, and the pending revoke
    // has not changed the row.
    let existing_during = engine
        .find_operator_session(&existing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(existing_during.revoked_at, None);
    assert_eq!(existing_during.expires_at, 10_000);
    assert_eq!(engine.find_operator_session(&incoming).await.unwrap(), None);
    assert!(engine
        .find_operator_session(&expired)
        .await
        .unwrap()
        .is_some());

    drop(guard);
    timeout(Duration::from_secs(5), create)
        .await
        .expect("create must finish after maintenance")
        .expect("create task must not panic")
        .expect("create must succeed");
    timeout(Duration::from_secs(5), revoke)
        .await
        .expect("revoke must finish after maintenance")
        .expect("revoke task must not panic")
        .expect("revoke must succeed");

    let created = engine
        .find_operator_session(&incoming)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(created.operator, "new");
    assert_eq!(created.created_at, 1_000);
    assert_eq!(created.expires_at, 20_000);
    assert_eq!(created.revoked_at, None);
    assert_eq!(engine.find_operator_session(&expired).await.unwrap(), None);
    let revoked = engine
        .find_operator_session(&existing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(revoked.revoked_at, Some(1_100));
}
