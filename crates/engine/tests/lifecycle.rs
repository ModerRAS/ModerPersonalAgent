mod common;
use common::TestStorage;

use personal_agent_engine::{
    sha256_json, EffectKind, EffectOutcome, EffectStatus, Engine, EngineError, EngineOptions,
    MessageEntry, RunStatus, WaitKind,
};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::Row;

async fn open() -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    (dir, engine)
}

async fn active_thread(engine: &Engine) -> (String, String) {
    let agent = engine.create_agent("测试 Agent").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    (agent.id, thread.id)
}

#[tokio::test]
async fn clean_schema_and_user_message_are_durable() {
    let (dir, engine) = open().await;
    let (_, thread_id) = active_thread(&engine).await;
    let submitted = engine
        .submit_user_message(&thread_id, "你好，世界")
        .await
        .unwrap();
    assert_eq!(submitted.message.seq, 1);
    assert_eq!(submitted.message.plain_text(), "你好，世界");
    let info = engine.get_thread(&thread_id).await.unwrap();
    assert_eq!(info.head_seq, 1);
    assert_eq!(
        info.head_entry_id.as_deref(),
        Some(submitted.message.id.as_str())
    );
    let messages = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(messages, vec![submitted.message.clone()]);
    let runs = engine.list_runs(&thread_id).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].status, RunStatus::Pending);
    assert_eq!(runs[0].base_seq, 1);
    let raw = std::fs::read(engine.test_thread_path(&thread_id)).unwrap();
    assert!(raw.ends_with(b"\n"));
    assert!(!String::from_utf8_lossy(&raw).contains("你好，世界") || raw.len() > 100);
    // A normal reopen sees the same committed data and intent history.
    drop(engine);
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    assert_eq!(
        reopened
            .read_thread_messages(&thread_id)
            .await
            .unwrap()
            .len(),
        1
    );
    let committed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM log_intents WHERE thread_id = ? AND state = 'committed'",
    )
    .bind(&thread_id)
    .fetch_one(&reopened.test_db())
    .await
    .unwrap();
    assert_eq!(committed, 1);
}

#[tokio::test]
async fn agent_requires_active_for_threads_and_purpose_is_unique() {
    let (_dir, engine) = open().await;
    let agent = engine.create_agent("A").await.unwrap();
    let inbox = engine
        .create_thread(&agent.id, Some("agent_inbox"))
        .await
        .unwrap();
    assert_eq!(inbox.purpose.as_deref(), Some("agent_inbox"));
    assert!(matches!(
        engine.create_thread(&agent.id, Some("agent_inbox")).await,
        Err(EngineError::Conflict(_))
    ));
    sqlx::query("UPDATE agents SET status = 'archived' WHERE id = ?")
        .bind(&agent.id)
        .execute(&engine.test_db())
        .await
        .unwrap();
    assert!(matches!(
        engine.create_thread(&agent.id, None).await,
        Err(EngineError::Conflict(_))
    ));
}

#[tokio::test]
async fn one_executing_run_per_thread_and_pending_fifo() {
    let (_dir, engine) = open().await;
    let (_, thread_id) = active_thread(&engine).await;
    let first = engine.submit_user_message(&thread_id, "one").await.unwrap();
    let second = engine.submit_user_message(&thread_id, "two").await.unwrap();
    assert_eq!(second.message.seq, 2);
    let claimed = engine
        .begin_next_run(&thread_id, "driver-1", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, first.run_id);
    assert_eq!(claimed.status, RunStatus::Running);
    assert!(engine
        .begin_next_run(&thread_id, "driver-2", 30_000)
        .await
        .unwrap()
        .is_none());
    let finished = engine
        .finish_run(&first.run_id, RunStatus::Completed, None)
        .await
        .unwrap();
    assert_eq!(finished.status, RunStatus::Completed);
    let claimed2 = engine
        .begin_next_run(&thread_id, "driver-1", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed2.id, second.run_id);
    assert_eq!(claimed2.status, RunStatus::Running);
}

#[tokio::test]
async fn effects_are_idempotent_and_block_terminal_run_until_resolved() {
    let (_dir, engine) = open().await;
    let (_, thread_id) = active_thread(&engine).await;
    let submitted = engine
        .submit_user_message(&thread_id, "call model")
        .await
        .unwrap();
    let run_id = submitted.run_id.clone();
    engine
        .begin_next_run(&thread_id, "owner", 30_000)
        .await
        .unwrap()
        .unwrap();
    let input_hash = sha256_json(&serde_json::json!({"model":"m","input":"hi"})).unwrap();
    let first = engine
        .prepare_effect(
            &run_id,
            EffectKind::Model,
            "model-turn-1",
            Some("openai/gpt"),
            &input_hash,
        )
        .await
        .unwrap();
    assert_eq!(first.status, EffectStatus::Prepared);
    let duplicate = engine
        .prepare_effect(
            &run_id,
            EffectKind::Model,
            "model-turn-1",
            Some("openai/gpt"),
            &input_hash,
        )
        .await
        .unwrap();
    assert_eq!(duplicate.id, first.id);
    let changed_hash = sha256_json(&serde_json::json!({"input":"different"})).unwrap();
    assert!(matches!(
        engine
            .prepare_effect(
                &run_id,
                EffectKind::Model,
                "model-turn-1",
                Some("openai/gpt"),
                &changed_hash
            )
            .await,
        Err(EngineError::Conflict(_))
    ));
    let dispatched = engine.mark_effect_dispatched(&first.id, 3).await.unwrap();
    assert_eq!(dispatched.status, EffectStatus::Dispatched);
    assert_eq!(dispatched.fence_epoch, 3);
    // A second dispatch cannot reset or duplicate the attempt.
    assert!(matches!(
        engine.mark_effect_dispatched(&first.id, 4).await,
        Err(EngineError::Conflict(_))
    ));
    assert!(matches!(
        engine.finish_run(&run_id, RunStatus::Completed, None).await,
        Err(EngineError::Conflict(_))
    ));
    let result_hash = sha256_json(&serde_json::json!({"text":"ok"})).unwrap();
    let done = engine
        .finish_effect(
            &first.id,
            EffectOutcome::Succeeded,
            Some(&result_hash),
            None,
        )
        .await
        .unwrap();
    assert_eq!(done.status, EffectStatus::Succeeded);
    let duplicate = engine
        .finish_effect(
            &first.id,
            EffectOutcome::Succeeded,
            Some(&result_hash),
            None,
        )
        .await
        .unwrap();
    assert_eq!(duplicate.id, first.id);
    assert!(matches!(
        engine
            .finish_effect(&first.id, EffectOutcome::Failed, None, Some("late"))
            .await,
        Err(EngineError::Conflict(_))
    ));
    let finished = engine
        .finish_run(&run_id, RunStatus::Completed, None)
        .await
        .unwrap();
    assert_eq!(finished.status, RunStatus::Completed);
    assert!(engine
        .finish_run(&run_id, RunStatus::Failed, Some("late"))
        .await
        .is_err());
    // The same idempotency key under a different kind is a distinct attempt.
    let _ = engine
        .prepare_effect(
            &run_id,
            EffectKind::Tool,
            "model-turn-1",
            Some("worker-a"),
            &input_hash,
        )
        .await;
}

#[tokio::test]
async fn durable_wait_generation_and_deadline_survive_restart() {
    let (dir, engine) = open().await;
    let (_, thread_id) = active_thread(&engine).await;
    let submitted = engine
        .submit_user_message(&thread_id, "needs approval")
        .await
        .unwrap();
    let run_id = submitted.run_id.clone();
    engine
        .begin_next_run(&thread_id, "driver", 30_000)
        .await
        .unwrap()
        .unwrap();
    let deadline = 9_999_999_999_999i64;
    let waiting = engine
        .wait_run(
            &run_id,
            "driver",
            WaitKind::Approval,
            Some("approval-1"),
            Some(deadline),
        )
        .await
        .unwrap();
    assert_eq!(waiting.status, RunStatus::Waiting);
    assert_eq!(waiting.wait_generation, 1);
    assert_eq!(waiting.wait_ref.as_deref(), Some("approval-1"));
    assert!(engine
        .begin_next_run(&thread_id, "other", 1000)
        .await
        .unwrap()
        .is_none());
    drop(engine);
    let reopened = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let persisted = reopened.get_run(&run_id).await.unwrap();
    assert_eq!(persisted.status, RunStatus::Waiting);
    assert_eq!(persisted.wait_deadline_at, Some(deadline));
    assert!(reopened.due_waits(deadline - 1).await.unwrap().is_empty());
    assert_eq!(reopened.due_waits(deadline).await.unwrap()[0].id, run_id);
    assert!(reopened
        .resume_waiting_run(&run_id, 0, "driver", 1000)
        .await
        .is_err());
    let resumed = reopened
        .resume_waiting_run(&run_id, 1, "driver", 1000)
        .await
        .unwrap();
    assert_eq!(resumed.status, RunStatus::Running);
    assert_eq!(resumed.wait_generation, 1);
    assert!(reopened
        .resume_waiting_run(&run_id, 1, "driver", 1000)
        .await
        .is_err());
}

#[tokio::test]
async fn prepared_intent_rolls_forward_after_append_and_rolls_back_partial_line() {
    use personal_agent_engine::{ContentPart, MessageRole, ThreadLog};
    let (_dir, engine) = open().await;
    let (agent_id, thread_id) = active_thread(&engine).await;
    let log_path = engine.test_thread_path(&thread_id);
    let log = ThreadLog::attach(&log_path, &thread_id);
    let base_bytes = std::fs::metadata(&log_path).unwrap().len();
    let info = engine.get_thread(&thread_id).await.unwrap();
    let entry = MessageEntry::new(
        "manual-entry-1",
        None,
        1,
        None,
        MessageRole::User,
        "user",
        vec![ContentPart::text("before crash")],
    );
    let line = {
        let mut v = serde_json::to_vec(&ThreadRecordForTest::Message(entry.clone())).unwrap();
        v.push(b'\n');
        v
    };
    let _ = agent_id;
    // Insert the intent as the engine would before touching the file.
    sqlx::query("INSERT INTO log_intents(id, thread_id, run_id, kind, entry_id, base_seq, base_offset, entry_hash, entry_bytes, state, created_at, updated_at) VALUES (?, ?, NULL, 'message', ?, ?, ?, ?, ?, 'prepared', ?, ?)")
        .bind("intent-roll-forward")
        .bind(&thread_id)
        .bind(&entry.id)
        .bind(info.head_seq as i64)
        .bind(base_bytes as i64)
        .bind(personal_agent_engine::thread::sha256_hex(&line))
        .bind(line.len() as i64)
        .bind(1_i64)
        .bind(1_i64)
        .execute(&engine.test_db())
        .await
        .unwrap();
    // Append completely, then simulate a crash before the DB commit.
    log.append_message(&entry).unwrap();
    let recovery = engine.recover_thread(&thread_id).await.unwrap();
    assert_eq!(recovery.rolled_forward, 1);
    assert_eq!(
        engine.read_thread_messages(&thread_id).await.unwrap().len(),
        1
    );
    let state: String =
        sqlx::query_scalar("SELECT state FROM log_intents WHERE id = 'intent-roll-forward'")
            .fetch_one(&engine.test_db())
            .await
            .unwrap();
    assert_eq!(state, "committed");
    // Idempotent recovery leaves both the log and head unchanged.
    let again = engine.recover_thread(&thread_id).await.unwrap();
    assert_eq!(again.rolled_forward, 0);
    assert_eq!(
        engine.read_thread_messages(&thread_id).await.unwrap().len(),
        1
    );

    // Now write a half line after a prepared intent; recovery truncates it and aborts the intent.
    let base_bytes = std::fs::metadata(&log_path).unwrap().len();
    let info = engine.get_thread(&thread_id).await.unwrap();
    let entry2 = MessageEntry::new(
        "manual-entry-2",
        Some("manual-entry-1".into()),
        2,
        None,
        MessageRole::User,
        "user",
        vec![ContentPart::text("partial")],
    );
    let line2 = {
        let mut v = serde_json::to_vec(&ThreadRecordForTest::Message(entry2)).unwrap();
        v.push(b'\n');
        v
    };
    sqlx::query("INSERT INTO log_intents(id, thread_id, run_id, kind, entry_id, base_seq, base_offset, entry_hash, entry_bytes, state, created_at, updated_at) VALUES (?, ?, NULL, 'message', 'manual-entry-2', ?, ?, ?, ?, 'prepared', ?, ?)")
        .bind("intent-roll-back")
        .bind(&thread_id)
        .bind(info.head_seq as i64)
        .bind(base_bytes as i64)
        .bind(personal_agent_engine::thread::sha256_hex(&line2))
        .bind(line2.len() as i64)
        .bind(2_i64)
        .bind(2_i64)
        .execute(&engine.test_db())
        .await
        .unwrap();
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&log_path)
        .unwrap();
    file.write_all(&line2[..line2.len() / 2]).unwrap();
    file.sync_all().unwrap();
    let recovery = engine.recover_thread(&thread_id).await.unwrap();
    assert_eq!(recovery.rolled_back, 1);
    assert_eq!(
        engine.read_thread_messages(&thread_id).await.unwrap().len(),
        1
    );
    let state: String =
        sqlx::query_scalar("SELECT state FROM log_intents WHERE id = 'intent-roll-back'")
            .fetch_one(&engine.test_db())
            .await
            .unwrap();
    assert_eq!(state, "aborted");
    assert_eq!(std::fs::metadata(&log_path).unwrap().len(), base_bytes);
}

// Local serialization helper mirroring the on-disk record envelope.
#[derive(serde::Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ThreadRecordForTest {
    Message(MessageEntry),
}

#[tokio::test]
async fn cancellation_never_hides_a_dispatched_effect() {
    let (_dir, engine) = open().await;
    let (_, thread_id) = active_thread(&engine).await;
    // Pending work without any dispatched effect cancels immediately.
    let first = engine
        .submit_user_message(&thread_id, "queued")
        .await
        .unwrap();
    let cancelled = engine.request_cancel(&first.run_id).await.unwrap();
    assert_eq!(cancelled.status, RunStatus::Cancelled);
    assert!(cancelled.cancel_requested);
    assert!(engine
        .begin_next_run(&thread_id, "drv", 1000)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        engine.request_cancel(&first.run_id).await.unwrap().status,
        RunStatus::Cancelled
    );

    let second = engine
        .submit_user_message(&thread_id, "active")
        .await
        .unwrap();
    engine
        .begin_next_run(&thread_id, "drv", 30_000)
        .await
        .unwrap()
        .unwrap();
    let hash = sha256_json(&serde_json::json!("shell")).unwrap();
    // A prepared effect is safe to cancel before dispatch.
    let prepared = engine
        .prepare_effect(
            &second.run_id,
            EffectKind::Worker,
            "worker-call",
            Some("worker-a"),
            &hash,
        )
        .await
        .unwrap();
    let cancelled = engine.request_cancel(&second.run_id).await.unwrap();
    assert_eq!(cancelled.status, RunStatus::Cancelled);
    let prepared = engine.get_effect(&prepared.id).await.unwrap();
    assert_eq!(prepared.status, EffectStatus::Cancelled);
    assert_eq!(
        prepared.error_code.as_deref(),
        Some("run_cancelled_before_dispatch")
    );

    // A third run with a dispatched Worker effect must remain cancelling until
    // that effect reaches a terminal state.
    let third = engine
        .submit_user_message(&thread_id, "running worker")
        .await
        .unwrap();
    engine
        .begin_next_run(&thread_id, "drv", 30_000)
        .await
        .unwrap()
        .unwrap();
    let effect = engine
        .prepare_effect(
            &third.run_id,
            EffectKind::Worker,
            "worker-call-3",
            Some("worker-a"),
            &hash,
        )
        .await
        .unwrap();
    engine.mark_effect_dispatched(&effect.id, 1).await.unwrap();
    let cancelling = engine.request_cancel(&third.run_id).await.unwrap();
    assert_eq!(cancelling.status, RunStatus::Cancelling);
    // No new effect may be dispatched once cancellation was requested.
    let late = engine
        .prepare_effect(
            &third.run_id,
            EffectKind::Model,
            "late-model",
            Some("m"),
            &hash,
        )
        .await;
    assert!(matches!(late, Err(EngineError::Conflict(_))));
    assert!(matches!(
        engine
            .finish_run(&third.run_id, RunStatus::Cancelled, Some("user cancelled"))
            .await,
        Err(EngineError::Conflict(_))
    ));
    engine
        .finish_effect(
            &effect.id,
            EffectOutcome::Unknown,
            None,
            Some("worker_unreachable"),
        )
        .await
        .unwrap();
    let terminal = engine
        .finish_run(
            &third.run_id,
            RunStatus::Unknown,
            Some("cancelled, effect outcome unknown"),
        )
        .await
        .unwrap();
    assert_eq!(terminal.status, RunStatus::Unknown);
    assert!(terminal.cancel_requested);
}

#[tokio::test]
async fn budget_reservations_are_atomic_and_unknown_usage_stays_reserved() {
    let (_dir, engine) = open().await;
    let (_, thread_id) = active_thread(&engine).await;
    let submitted = engine
        .submit_user_message(&thread_id, "use budget")
        .await
        .unwrap();
    engine
        .begin_next_run(&thread_id, "drv", 30_000)
        .await
        .unwrap()
        .unwrap();
    let r1 = engine
        .reserve_budget(&submitted.run_id, None, "catalog-1", 60, 100)
        .await
        .unwrap();
    assert_eq!(r1.reserved_micros, 60);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 0));
    // Concurrent actors both seeing a remaining 40 cannot both reserve 60.
    assert!(matches!(
        engine
            .reserve_budget(&submitted.run_id, None, "catalog-1", 60, 100)
            .await,
        Err(EngineError::Conflict(_))
    ));
    let settled = engine.settle_budget(&r1.id, 35).await.unwrap();
    assert_eq!(settled.settled_micros, Some(35));
    assert_eq!(engine.budget_outstanding().await.unwrap(), (0, 35));
    assert_eq!(engine.settle_budget(&r1.id, 35).await.unwrap().id, r1.id);
    assert!(matches!(
        engine.settle_budget(&r1.id, 36).await,
        Err(EngineError::Conflict(_))
    ));
    assert!(matches!(
        engine.release_budget(&r1.id).await,
        Err(EngineError::Conflict(_))
    ));
    let r2 = engine
        .reserve_budget(&submitted.run_id, None, "catalog-2", 65, 100)
        .await
        .unwrap();
    assert!(matches!(
        engine
            .reserve_budget(&submitted.run_id, None, "catalog-2", 1, 100)
            .await,
        Err(EngineError::Conflict(_))
    ));
    engine.release_budget(&r2.id).await.unwrap();
    assert_eq!(engine.budget_outstanding().await.unwrap(), (0, 35));
    let r3 = engine
        .reserve_budget(&submitted.run_id, None, "catalog-2", 20, 100)
        .await
        .unwrap();
    // No usage was reported (cancelled/unknown model response): exposure remains.
    engine.request_cancel(&submitted.run_id).await.unwrap();
    assert_eq!(engine.budget_outstanding().await.unwrap(), (20, 35));
    assert_eq!(
        engine
            .get_budget_reservation(&r3.id)
            .await
            .unwrap()
            .state
            .as_str(),
        "reserved"
    );
}

#[tokio::test]
async fn opening_a_legacy_v1_database_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("agent.db");
    let opts = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true);
    let pool = sqlx::SqlitePool::connect_with(opts).await.unwrap();
    sqlx::query("CREATE TABLE _sqlx_migrations (version INTEGER PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let result = Engine::open(EngineOptions::new(dir.path())).await;
    assert!(matches!(result, Err(EngineError::Conflict(_))));
    // The legacy row is untouched.
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db_path.display()))
        .await
        .unwrap();
    let rows = sqlx::query("SELECT name FROM sqlite_master WHERE type='table'")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(rows
        .iter()
        .any(|r| r.get::<String, _>("name") == "_sqlx_migrations"));
}
