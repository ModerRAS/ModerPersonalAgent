//! Concurrency regressions for the library-level maintenance write gate.
//!
//! These tests use only the public Engine API. Pauses are induced by a real
//! SQLite write lock held on an independent connection, never by test hooks in
//! production code. Short timeouts are used only to prove that a call is still
//! pending while a maintenance guard is held (it cannot legitimately finish
//! then); every released call is awaited with a generous safety timeout.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use personal_agent_engine::{
    backup_engine, restore_backup, sha256_json, verify_backup, ActorManager, ApprovalStatus,
    BudgetState, EffectKind, EffectOutcome, EffectStatus, Engine, EngineError, EngineOptions,
    MaintenanceWriteGuard, MessageDraft, RunStatus, WaitKind,
};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::Connection;
use tokio::sync::Notify;
use tokio::time::timeout;

async fn open_at(path: &std::path::Path) -> Engine {
    Engine::open(EngineOptions::new(path)).await.unwrap()
}

async fn open_engine() -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = open_at(dir.path()).await;
    (dir, engine)
}

/// Create one agent and one thread for tests that only need a fixture.
async fn active_thread(engine: &Engine) -> (String, String) {
    let agent = engine.create_agent("maintenance-test-agent").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    (agent.id, thread.id)
}

/// Create a thread with a submitted Run that has been claimed by `driver`.
async fn running_run(engine: &Engine) -> (String, String) {
    let (_agent, thread_id) = active_thread(engine).await;
    let submitted = engine
        .submit_user_message(&thread_id, "drive this run")
        .await
        .unwrap();
    let run = engine
        .begin_next_run(&thread_id, "driver", 30_000)
        .await
        .unwrap()
        .expect("the pending run should have been claimed");
    assert_eq!(run.status, RunStatus::Running);
    (thread_id, submitted.run_id)
}

fn payload_hash(value: &str) -> String {
    sha256_json(&serde_json::json!(value)).unwrap()
}

/// Run one Engine write while a maintenance guard is active. The write must
/// still be pending after the guard is held, then finish once the guard drops.
async fn blocked<T, F, Fut>(engine: &Engine, call: F) -> T
where
    T: Send + 'static,
    F: FnOnce(Engine) -> Fut + Send + 'static,
    Fut: Future<Output = T> + Send + 'static,
{
    let guard = engine.begin_maintenance().await.expect("begin maintenance");
    let started = Arc::new(Notify::new());
    let waiter = Arc::clone(&started);
    let write_engine = engine.clone();
    let mut handle = tokio::spawn(async move {
        waiter.notify_one();
        call(write_engine).await
    });
    started.notified().await;
    tokio::task::yield_now().await;
    if timeout(Duration::from_millis(75), &mut handle)
        .await
        .is_ok()
    {
        panic!("an Engine write completed while maintenance was held");
    }
    drop(guard);
    timeout(Duration::from_secs(10), handle)
        .await
        .expect("Engine write stayed blocked after the maintenance guard dropped")
        .expect("Engine write task panicked")
}

/// Hold a real SQLite RESERVED write lock on an independent connection so a
/// second writer is parked inside SQLite (after it has been admitted by the
/// Engine gate).
async fn lock_database_for_writes(engine: &Engine) -> SqliteConnection {
    let options = SqliteConnectOptions::new()
        .filename(engine.data_dir().join("agent.db"))
        .busy_timeout(Duration::from_secs(5));
    let mut connection = SqliteConnection::connect_with(&options).await.unwrap();
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut connection)
        .await
        .unwrap();
    connection
}

async fn wait_for_admitted_writer_to_drain<T>(
    engine: &Engine,
    writer: &tokio::task::JoinHandle<T>,
) -> tokio::task::JoinHandle<Result<MaintenanceWriteGuard, EngineError>> {
    // Establish the checkpoint with public APIs only. Once the eager writer
    // owns an admission, begin_maintenance stays pending while it drains.
    // Before that it returns a guard immediately; drop that probe and yield
    // the writer. A pending maintenance task is thus the observable evidence
    // the writer was admitted, without exposing the Engine's connection pool.
    // (`submit_user_message` also calls internal cold reads; maintenance must
    // wait rather than let those nested calls deadlock on the gate.)
    let admission_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let maintenance_engine = engine.clone();
        let mut candidate =
            tokio::spawn(async move { maintenance_engine.begin_maintenance().await });
        match timeout(Duration::from_millis(75), &mut candidate).await {
            Ok(outcome) => {
                let guard = outcome
                    .expect("maintenance probe task panicked")
                    .expect("maintenance unavailable before the writer was admitted");
                drop(guard);
                assert!(
                    !writer.is_finished(),
                    "writer finished under the external lock"
                );
                assert!(
                    tokio::time::Instant::now() < admission_deadline,
                    "writer never acquired gate admission"
                );
                tokio::task::yield_now().await;
            }
            Err(_) => return candidate,
        }
    }
}
#[tokio::test]
async fn begin_maintenance_drains_an_admitted_write_and_surfaces_conflict() {
    let (_dir, engine) = open_engine().await;
    let (_agent, thread_id) = active_thread(&engine).await;
    let mut lock = lock_database_for_writes(&engine).await;

    let writer_engine = engine.clone();
    let writer_thread = thread_id.clone();
    let writer = tokio::spawn(async move {
        writer_engine
            .submit_user_message(&writer_thread, "committed before maintenance")
            .await
    });
    let maintenance = wait_for_admitted_writer_to_drain(&engine, &writer).await;
    assert!(
        !maintenance.is_finished(),
        "begin_maintenance returned before the admitted write completed"
    );
    // The draining maintenance window already owns the claim, so a second
    // request must fail immediately instead of waiting or overlapping.
    let second = timeout(Duration::from_secs(1), engine.begin_maintenance())
        .await
        .expect("a second maintenance request did not fail immediately")
        .expect_err("a second maintenance guard was granted");
    assert!(
        matches!(second, EngineError::Conflict(_)),
        "unexpected second maintenance error: {second:?}"
    );
    // Ordinary writes arriving while maintenance is draining are held too.
    let queued_engine = engine.clone();
    let mut queued =
        tokio::spawn(async move { queued_engine.create_agent("queued behind drain").await });
    assert!(
        timeout(Duration::from_millis(50), &mut queued)
            .await
            .is_err(),
        "a new write was admitted while maintenance was still draining"
    );

    // Releasing the external database lock lets the already-admitted write
    // commit; only then may begin_maintenance return its guard.
    sqlx::query("ROLLBACK").execute(&mut lock).await.unwrap();
    let submitted = timeout(Duration::from_secs(5), writer)
        .await
        .expect("the admitted write did not finish after the database lock was released")
        .expect("the admitted writer task panicked")
        .expect("the admitted write failed");
    assert_eq!(
        submitted.message.plain_text(),
        "committed before maintenance"
    );

    let guard = timeout(Duration::from_secs(5), maintenance)
        .await
        .expect("begin_maintenance did not return after the admitted write completed")
        .expect("maintenance task panicked")
        .expect("maintenance failed after drain");
    assert!(
        timeout(Duration::from_millis(50), &mut queued)
            .await
            .is_err(),
        "a queued write ran while the maintenance guard was held"
    );
    drop(guard);
    let queued_agent = timeout(Duration::from_secs(5), queued)
        .await
        .expect("the queued write was not woken by the guard drop")
        .expect("the queued writer task panicked")
        .expect("the queued write failed");
    assert_eq!(queued_agent.name, "queued behind drain");
    assert_eq!(engine.list_runs(&thread_id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn agent_thread_message_and_actor_writes_wait_for_release() {
    let (_dir, engine) = open_engine().await;
    let (owner_id, thread_id) = active_thread(&engine).await;

    let agent = blocked(
        &engine,
        |e| async move { e.create_agent("new agent").await },
    )
    .await
    .unwrap();
    assert_eq!(agent.name, "new agent");

    let owner_for_thread = agent.id.clone();
    let thread = blocked(&engine, move |e| async move {
        e.create_thread(&owner_for_thread, Some("blocked thread"))
            .await
    })
    .await
    .unwrap();
    assert_eq!(thread.owner_agent_id, agent.id);
    assert_eq!(thread.purpose.as_deref(), Some("blocked thread"));

    let metadata = serde_json::json!({"blocked": true});
    let metadata_thread = blocked(&engine, move |e| async move {
        e.create_thread_with_metadata(&owner_id, None, &metadata)
            .await
    })
    .await
    .unwrap();
    assert_eq!(metadata_thread.metadata["blocked"], serde_json::json!(true));

    let tid = thread_id.clone();
    let appended = blocked(&engine, move |e| async move {
        e.append_message(&tid, MessageDraft::user("appended while paused"))
            .await
    })
    .await
    .unwrap();
    assert_eq!(appended.plain_text(), "appended while paused");

    let tid = thread_id.clone();
    let submitted = blocked(&engine, move |e| async move {
        e.submit_user_message(&tid, "submitted while paused").await
    })
    .await
    .unwrap();
    assert_eq!(submitted.message.plain_text(), "submitted while paused");

    // ThreadActor and ActorManager paths write through the same gated Engine
    // methods; they have no direct SQLite/JSONL/object write paths of their own.
    let manager = ActorManager::new(engine.clone()).with_idle_timeout(Duration::ZERO);
    let actor = manager.actor(&thread_id).await.unwrap();
    let actor_handle = actor.clone();
    let actor_entry = blocked(&engine, move |_engine| async move {
        actor_handle
            .append_message(MessageDraft::user("from actor"))
            .await
    })
    .await
    .unwrap();
    assert_eq!(actor_entry.plain_text(), "from actor");

    let manager_handle = manager.clone();
    let manager_thread = thread_id.clone();
    let manager_submit = blocked(&engine, move |_engine| async move {
        manager_handle
            .submit_user_message(&manager_thread, "from manager")
            .await
    })
    .await
    .unwrap();
    assert_eq!(manager_submit.message.plain_text(), "from manager");
}

#[tokio::test]
async fn recovery_and_run_writes_wait_for_release() {
    let (_dir, engine) = open_engine().await;
    let (_agent, recovery_thread) = active_thread(&engine).await;

    let tid = recovery_thread.clone();
    let recovery = blocked(
        &engine,
        move |e| async move { e.recover_thread(&tid).await },
    )
    .await
    .unwrap();
    let _ = recovery;
    let all = blocked(&engine, |e| async move { e.recover_all_threads().await })
        .await
        .unwrap();
    assert!(all.iter().any(|(id, _)| id == &recovery_thread));

    let (_agent, pending_thread) = active_thread(&engine).await;
    let pending_run = engine
        .submit_user_message(&pending_thread, "pending until gate opens")
        .await
        .unwrap();
    let tid = pending_thread.clone();
    let claimed = blocked(&engine, move |e| async move {
        e.begin_next_run(&tid, "driver", 30_000).await
    })
    .await
    .unwrap()
    .expect("pending run was not claimed after release");
    assert_eq!(claimed.id, pending_run.run_id);
    assert_eq!(claimed.status, RunStatus::Running);

    let (_thread, run_id) = running_run(&engine).await;
    let rid = run_id.clone();
    let renewed = blocked(&engine, move |e| async move {
        e.renew_run_lease(&rid, "driver", 60_000).await
    })
    .await
    .unwrap();
    assert_eq!(renewed.status, RunStatus::Running);
    assert_eq!(renewed.lease_owner.as_deref(), Some("driver"));

    let (_thread, run_id) = running_run(&engine).await;
    let rid = run_id.clone();
    let waiting = blocked(&engine, move |e| async move {
        e.wait_run(
            &rid,
            "driver",
            WaitKind::Timer,
            Some("timer-1"),
            Some(i64::MAX),
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!(waiting.status, RunStatus::Waiting);
    assert_eq!(waiting.wait_kind, Some(WaitKind::Timer));
    assert_eq!(waiting.wait_ref.as_deref(), Some("timer-1"));

    let (_thread, run_id) = running_run(&engine).await;
    let rid = run_id.clone();
    let restored = blocked(&engine, move |e| async move {
        e.restore_approval_wait(&rid, 0, Some("call-restore"), Some(i64::MAX))
            .await
    })
    .await
    .unwrap();
    assert_eq!(restored.status, RunStatus::Waiting);
    assert_eq!(restored.wait_kind, Some(WaitKind::Approval));
    assert_eq!(restored.wait_generation, 1);

    let (_thread, run_id) = running_run(&engine).await;
    let waiting = engine
        .wait_run(&run_id, "driver", WaitKind::Approval, Some("call-1"), None)
        .await
        .unwrap();
    let generation = waiting.wait_generation;
    let rid = run_id.clone();
    let resumed = blocked(&engine, move |e| async move {
        e.resume_waiting_run(&rid, generation, "driver-2", 30_000)
            .await
    })
    .await
    .unwrap();
    assert_eq!(resumed.status, RunStatus::Running);
    assert_eq!(resumed.lease_owner.as_deref(), Some("driver-2"));

    let (_thread, run_id) = running_run(&engine).await;
    let rid = run_id.clone();
    let finished = blocked(&engine, move |e| async move {
        e.finish_run(&rid, RunStatus::Completed, None).await
    })
    .await
    .unwrap();
    assert_eq!(finished.status, RunStatus::Completed);

    let (_thread, run_id) = running_run(&engine).await;
    let rid = run_id.clone();
    let cancelled = blocked(
        &engine,
        move |e| async move { e.request_cancel(&rid).await },
    )
    .await
    .unwrap();
    assert_eq!(cancelled.status, RunStatus::Cancelled);
    assert!(cancelled.cancel_requested);
}

#[tokio::test]
async fn effect_and_approval_writes_wait_for_release() {
    let (_dir, engine) = open_engine().await;
    let payload = payload_hash("tool payload");

    let (_thread, run_id) = running_run(&engine).await;
    let rid = run_id.clone();
    let payload_for_effect = payload.clone();
    let prepared = blocked(&engine, move |e| async move {
        e.prepare_effect(
            &rid,
            EffectKind::Model,
            "model-key-1",
            Some("openai/gpt"),
            &payload_for_effect,
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!(prepared.status, EffectStatus::Prepared);

    let (_thread, run_id) = running_run(&engine).await;
    let prepared = engine
        .prepare_effect(
            &run_id,
            EffectKind::Model,
            "model-key-2",
            Some("openai/gpt"),
            &payload,
        )
        .await
        .unwrap();
    let effect_id = prepared.id.clone();
    let dispatched = blocked(&engine, move |e| async move {
        e.mark_effect_dispatched(&effect_id, 1).await
    })
    .await
    .unwrap();
    assert_eq!(dispatched.status, EffectStatus::Dispatched);

    let (_thread, run_id) = running_run(&engine).await;
    let prepared = engine
        .prepare_effect(
            &run_id,
            EffectKind::Model,
            "model-key-3",
            Some("openai/gpt"),
            &payload,
        )
        .await
        .unwrap();
    engine
        .mark_effect_dispatched(&prepared.id, 1)
        .await
        .unwrap();
    let effect_id = prepared.id.clone();
    let result_hash = sha256_json(&serde_json::json!({"result": "ok"})).unwrap();
    let finished = blocked(&engine, move |e| async move {
        e.finish_effect(
            &effect_id,
            EffectOutcome::Succeeded,
            Some(&result_hash),
            None,
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!(finished.status, EffectStatus::Succeeded);

    let (_thread, run_id) = running_run(&engine).await;
    let rid = run_id.clone();
    let payload_for_approval = payload.clone();
    let requested = blocked(&engine, move |e| async move {
        e.request_approval(
            &rid,
            "call-request",
            "local_shell",
            Some("worker-a"),
            Some("/work"),
            &payload_for_approval,
            "policy-v1",
            None,
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!(requested.status, ApprovalStatus::Pending);

    let (_thread, run_id) = running_run(&engine).await;
    let pending = engine
        .request_approval(
            &run_id,
            "call-decide",
            "local_shell",
            Some("worker-a"),
            Some("/work"),
            &payload,
            "policy-v1",
            None,
        )
        .await
        .unwrap();
    let approval_id = pending.id.clone();
    let decided = blocked(&engine, move |e| async move {
        e.decide_approval(&approval_id, true, "operator").await
    })
    .await
    .unwrap();
    assert_eq!(decided.status, ApprovalStatus::Approved);

    let (_thread, run_id) = running_run(&engine).await;
    let expiring = engine
        .request_approval(
            &run_id,
            "call-expire",
            "local_shell",
            Some("worker-a"),
            Some("/work"),
            &payload,
            "policy-v1",
            Some(i64::MAX / 2),
        )
        .await
        .unwrap();
    let expiring_id = expiring.id.clone();
    let expired = blocked(&engine, |e| async move {
        e.expire_due_approvals(i64::MAX).await
    })
    .await
    .unwrap();
    assert!(expired.iter().any(|approval| approval.id == expiring_id));
    assert_eq!(
        engine.get_approval(&expiring_id).await.unwrap().status,
        ApprovalStatus::Expired
    );
}

#[tokio::test]
async fn budget_writes_wait_for_release() {
    let (_dir, engine) = open_engine().await;

    let (_thread, run_id) = running_run(&engine).await;
    let rid = run_id.clone();
    let reserved = blocked(&engine, move |e| async move {
        e.reserve_budget(&rid, None, "catalog-1", 60, 100).await
    })
    .await
    .unwrap();
    assert_eq!(reserved.state, BudgetState::Reserved);

    let (_thread, run_id) = running_run(&engine).await;
    let reservation = engine
        .reserve_budget(&run_id, None, "catalog-2", 60, 1000)
        .await
        .unwrap();
    let reservation_id = reservation.id.clone();
    let settled = blocked(&engine, move |e| async move {
        e.settle_budget(&reservation_id, 35).await
    })
    .await
    .unwrap();
    assert_eq!(settled.state, BudgetState::Settled);
    assert_eq!(settled.settled_micros, Some(35));

    let (_thread, run_id) = running_run(&engine).await;
    let reservation = engine
        .reserve_budget(&run_id, None, "catalog-3", 40, 1000)
        .await
        .unwrap();
    let reservation_id = reservation.id.clone();
    let released = blocked(&engine, move |e| async move {
        e.release_budget(&reservation_id).await
    })
    .await
    .unwrap();
    assert_eq!(released.state, BudgetState::Released);
}

#[tokio::test]
async fn cold_reads_stay_available_while_maintenance_is_held() {
    let (_dir, engine) = open_engine().await;
    let (agent_id, thread_id) = active_thread(&engine).await;
    let submitted = engine
        .submit_user_message(&thread_id, "read while paused")
        .await
        .unwrap();
    let claim = engine
        .begin_next_run(&thread_id, "driver", 30_000)
        .await
        .unwrap()
        .unwrap();
    let guard = engine.begin_maintenance().await.unwrap();

    let agents_read = timeout(Duration::from_secs(1), engine.get_agent(&agent_id))
        .await
        .expect("get_agent blocked behind maintenance");
    assert_eq!(agents_read.unwrap().id, agent_id);
    let thread_read = timeout(Duration::from_secs(1), engine.get_thread(&thread_id))
        .await
        .expect("get_thread blocked behind maintenance")
        .unwrap();
    assert_eq!(thread_read.id, thread_id);
    let messages = timeout(
        Duration::from_secs(1),
        engine.read_thread_messages(&thread_id),
    )
    .await
    .expect("read_thread_messages blocked behind maintenance")
    .unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].plain_text(), "read while paused");
    let runs = timeout(Duration::from_secs(1), engine.list_runs(&thread_id))
        .await
        .expect("list_runs blocked behind maintenance")
        .unwrap();
    assert_eq!(runs.len(), 1);
    let run = timeout(Duration::from_secs(1), engine.get_run(&submitted.run_id))
        .await
        .expect("get_run blocked behind maintenance")
        .unwrap();
    assert_eq!(run.id, claim.id);
    let threads = timeout(Duration::from_secs(1), engine.list_threads(&agent_id))
        .await
        .expect("list_threads blocked behind maintenance")
        .unwrap();
    assert_eq!(threads.len(), 1);
    timeout(Duration::from_secs(1), engine.due_waits(i64::MAX))
        .await
        .expect("due_waits blocked behind maintenance")
        .unwrap();
    timeout(Duration::from_secs(1), engine.budget_outstanding())
        .await
        .expect("budget_outstanding blocked behind maintenance")
        .unwrap();

    // Reading did not acquire or leak an ordinary operation admission: the
    // maintenance window is still exclusive and busy.
    assert!(matches!(
        engine.begin_maintenance().await,
        Err(EngineError::Conflict(_))
    ));
    drop(guard);
}

#[tokio::test]
async fn cancelled_waiters_and_a_cancelled_drain_leave_the_gate_reusable() {
    let (_dir, engine) = open_engine().await;
    let (_agent, _thread) = active_thread(&engine).await;

    // 1. Ordinary writers cancelled while waiting for maintenance leave no
    //    leaked operation count and do not poison the gate.
    let guard = engine.begin_maintenance().await.unwrap();
    let mut waiters = Vec::new();
    for index in 0..4 {
        let waiter_engine = engine.clone();
        waiters.push(tokio::spawn(async move {
            waiter_engine
                .create_agent(&format!("cancelled-{index}"))
                .await
        }));
    }
    for waiter in &mut waiters {
        assert!(
            timeout(Duration::from_millis(40), waiter).await.is_err(),
            "a waiter completed while maintenance was held"
        );
    }
    for waiter in waiters {
        waiter.abort();
        let cancelled = waiter
            .await
            .expect_err("cancelled waiter unexpectedly completed");
        assert!(
            cancelled.is_cancelled(),
            "waiter cancellation failed: {cancelled}"
        );
    }
    drop(guard);
    let guard = timeout(Duration::from_secs(1), engine.begin_maintenance())
        .await
        .expect("gate stuck after cancelling ordinary waiters");
    let guard = guard.expect("gate poisoned after cancelling ordinary waiters");
    drop(guard);
    let after_cancel = timeout(
        Duration::from_secs(2),
        engine.create_agent("after cancelling waiters"),
    )
    .await
    .expect("write did not run after cancelling ordinary waiters")
    .unwrap();
    assert_eq!(after_cancel.name, "after cancelling waiters");

    // 2. Cancelling begin_maintenance while it is draining an admitted write
    //    releases its claim instead of blocking the gate forever.
    let mut lock = lock_database_for_writes(&engine).await;
    let writer_engine = engine.clone();
    let mut writer = tokio::spawn(async move { writer_engine.create_agent("during drain").await });
    assert!(
        !writer.is_finished(),
        "writer finished under the external lock"
    );

    let maintenance = wait_for_admitted_writer_to_drain(&engine, &writer).await;
    assert!(
        !maintenance.is_finished(),
        "maintenance returned while a write was still in flight"
    );
    // The first claim is still held; a competing request fails immediately.
    assert!(matches!(
        engine.begin_maintenance().await,
        Err(EngineError::Conflict(_))
    ));
    maintenance.abort();
    assert!(maintenance
        .await
        .expect_err("draining maintenance unexpectedly completed")
        .is_cancelled());

    // The cancelled drain released the maintenance claim: this new writer
    // waits only for the real database lock and completes after rollback.
    let after_engine = engine.clone();
    let after =
        tokio::spawn(async move { after_engine.create_agent("after cancelled drain").await });
    sqlx::query("ROLLBACK").execute(&mut lock).await.unwrap();
    let first = timeout(Duration::from_secs(5), &mut writer)
        .await
        .expect("the pre-existing writer did not finish")
        .expect("writer task panicked")
        .expect("the pre-existing writer failed");
    assert_eq!(first.name, "during drain");
    let second = timeout(Duration::from_secs(5), after)
        .await
        .expect("a writer was blocked by a cancelled maintenance claim")
        .expect("post-cancel writer task panicked")
        .expect("post-cancel writer failed");
    assert_eq!(second.name, "after cancelled drain");
    let guard = timeout(Duration::from_secs(1), engine.begin_maintenance())
        .await
        .expect("gate stuck after cancelled drain")
        .expect("gate poisoned after cancelled drain");
    drop(guard);
}

#[tokio::test]
async fn dropping_the_maintenance_guard_during_unwind_releases_waiters() {
    let (_dir, engine) = open_engine().await;
    let guard = engine.begin_maintenance().await.unwrap();
    let waiter_engine = engine.clone();
    let mut waiter = tokio::spawn(async move { waiter_engine.create_agent("after panic").await });
    assert!(
        timeout(Duration::from_millis(50), &mut waiter)
            .await
            .is_err(),
        "write completed while maintenance was held"
    );

    let panicker = tokio::spawn(async move {
        let _held_guard = guard;
        panic!("intentional unwind while holding maintenance");
    });
    let join_error = panicker
        .await
        .expect_err("the intentionally panicking task returned normally");
    assert!(join_error.is_panic());

    let agent = timeout(Duration::from_secs(5), waiter)
        .await
        .expect("waiter was not woken when the panic dropped the maintenance guard")
        .expect("waiter task panicked")
        .expect("write failed after panic release");
    assert_eq!(agent.name, "after panic");
    // The gate mutex was not poisoned and the claim was cleared by Drop.
    let guard = timeout(Duration::from_secs(1), engine.begin_maintenance())
        .await
        .expect("gate was not reusable after panic unwind");
    assert!(guard.is_ok());
}

#[tokio::test]
async fn maintenance_guard_keeps_an_offline_backup_consistent_with_blocked_writes() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open_at(&data).await;
    let baseline = engine.create_agent("baseline").await.unwrap();
    let thread = engine
        .create_thread(&baseline.id, Some("backup"))
        .await
        .unwrap();
    engine
        .submit_user_message(&thread.id, "committed before backup")
        .await
        .unwrap();

    // Acquiring the guard drains prior writes. While it is held, offline
    // backup/gc keep their existing contract (exclusive MaintenanceLease is
    // still the caller's cross-process responsibility); the guard additionally
    // blocks live Engine writes on this instance.
    let guard = engine.begin_maintenance().await.unwrap();
    let writer_engine = engine.clone();
    let mut blocked_writer =
        tokio::spawn(async move { writer_engine.create_agent("too late").await });
    assert!(
        timeout(Duration::from_millis(50), &mut blocked_writer)
            .await
            .is_err(),
        "a new write ran during the maintenance window"
    );
    let target = root.path().join("backup-under-maintenance");
    let report = timeout(Duration::from_secs(15), backup_engine(&engine, &target))
        .await
        .expect("backup did not finish while writes were blocked")
        .expect("backup failed while maintenance was held");
    verify_backup(&target).await.unwrap();
    assert!(
        report
            .manifest
            .files
            .iter()
            .any(|file| file.path == format!("threads/{}.jsonl", thread.id)),
        "backup omitted the committed thread log"
    );
    assert!(
        timeout(Duration::from_millis(30), &mut blocked_writer)
            .await
            .is_err(),
        "blocked writer committed before maintenance was released"
    );
    drop(guard);
    let late = timeout(Duration::from_secs(5), blocked_writer)
        .await
        .expect("blocked writer was not woken after backup")
        .expect("blocked writer task panicked")
        .expect("blocked writer failed after release");
    assert_eq!(late.name, "too late");

    // The backup was taken before `late` committed: restoring it must contain
    // the baseline writer and thread but not the post-backup agent.
    let restore_root = tempfile::tempdir().unwrap();
    let destination = restore_root.path().join("restored");
    restore_backup(&target, &destination).await.unwrap();
    let restored = open_at(&destination).await;
    assert_eq!(
        restored.get_agent(&baseline.id).await.unwrap().name,
        "baseline"
    );
    assert_eq!(
        restored.read_thread_messages(&thread.id).await.unwrap()[0].plain_text(),
        "committed before backup"
    );
    assert!(matches!(
        restored.get_agent(&late.id).await,
        Err(EngineError::NotFound(_))
    ));
}
