use personal_agent_engine::{
    sha256_json, ApprovalStatus, Engine, EngineError, EngineOptions, RunStatus,
};

async fn setup() -> (tempfile::TempDir, Engine, String, String) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine.create_agent("approval-agent").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let submitted = engine
        .submit_user_message(&thread.id, "do something")
        .await
        .unwrap();
    engine
        .begin_next_run(&thread.id, "driver", 30_000)
        .await
        .unwrap()
        .unwrap();
    (dir, engine, thread.id, submitted.run_id)
}

fn hash(value: &str) -> String {
    sha256_json(&serde_json::json!(value)).unwrap()
}

async fn pending(
    engine: &Engine,
    run_id: &str,
    expires_at: Option<i64>,
) -> personal_agent_engine::Approval {
    engine
        .request_approval(
            run_id,
            "call-1",
            "local_shell",
            Some("worker-a"),
            Some("/work"),
            &hash("ls -la"),
            "policy-v1",
            expires_at,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn approval_is_bound_to_exact_target_and_payload() {
    let (_dir, engine, _thread, run_id) = setup().await;
    let first = pending(&engine, &run_id, None).await;
    assert_eq!(first.status, ApprovalStatus::Pending);
    assert_eq!(first.worker_id.as_deref(), Some("worker-a"));
    let same = pending(&engine, &run_id, None).await;
    assert_eq!(same.id, first.id);
    let err = engine
        .request_approval(
            &run_id,
            "call-1",
            "local_shell",
            Some("worker-b"),
            Some("/work"),
            &hash("ls -la"),
            "policy-v1",
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::Conflict(_)));
    let err = engine
        .request_approval(
            &run_id,
            "call-1",
            "local_shell",
            Some("worker-a"),
            Some("/work"),
            &hash("rm -rf /"),
            "policy-v1",
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::Conflict(_)));
    let err = engine
        .request_approval(
            &run_id,
            "call-1",
            "local_shell",
            Some("worker-a"),
            Some("/work"),
            &hash("ls -la"),
            "policy-v2",
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::Conflict(_)));
    assert_eq!(engine.get_approval(&first.id).await.unwrap(), first);
}

#[tokio::test]
async fn decision_is_idempotent_and_conflicting_second_decision_is_rejected() {
    let (_dir, engine, _thread, run_id) = setup().await;
    let approval = pending(&engine, &run_id, None).await;
    let approved = engine
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();
    assert_eq!(approved.status, ApprovalStatus::Approved);
    assert_eq!(approved.decided_by.as_deref(), Some("operator"));
    let again = engine
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();
    assert_eq!(again, approved);
    assert!(matches!(
        engine
            .decide_approval(&approval.id, false, "operator")
            .await,
        Err(EngineError::Conflict(_))
    ));
    assert!(matches!(
        engine.decide_approval(&approval.id, true, " ").await,
        Err(EngineError::Conflict(_))
    ));
    assert_eq!(
        engine.approvals_for_run(&run_id).await.unwrap(),
        vec![approved]
    );
}

#[tokio::test]
async fn approval_expires_before_decision_and_cannot_be_revived() {
    let (_dir, engine, _thread, run_id) = setup().await;
    let past_deadline = engine
        .request_approval(
            &run_id,
            "call-past",
            "local_shell",
            None,
            None,
            &hash("x"),
            "p1",
            Some(1),
        )
        .await;
    assert!(matches!(past_deadline, Err(EngineError::Conflict(_))));
    let deadline = 9_999_999_000_000_i64;
    let approval = engine
        .request_approval(
            &run_id,
            "call-expiring",
            "local_shell",
            None,
            None,
            &hash("y"),
            "p1",
            Some(deadline),
        )
        .await
        .unwrap();
    assert_eq!(approval.status, ApprovalStatus::Pending);
    assert!(engine
        .expire_due_approvals(deadline - 1)
        .await
        .unwrap()
        .is_empty());
    let expired = engine.expire_due_approvals(deadline).await.unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].id, approval.id);
    assert_eq!(expired[0].status, ApprovalStatus::Expired);
    assert!(engine
        .expire_due_approvals(deadline + 1)
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        engine.decide_approval(&approval.id, true, "operator").await,
        Err(EngineError::Conflict(_))
    ));
    assert_eq!(
        engine.get_approval(&approval.id).await.unwrap().status,
        ApprovalStatus::Expired
    );
}

#[tokio::test]
async fn cancelling_or_finishing_run_invalidates_pending_approvals() {
    let (_dir, engine, _thread, run_id) = setup().await;
    let approval = pending(&engine, &run_id, None).await;
    let cancelled = engine.request_cancel(&run_id).await.unwrap();
    assert_eq!(cancelled.status, RunStatus::Cancelled);
    assert_eq!(
        engine.get_approval(&approval.id).await.unwrap().status,
        ApprovalStatus::Cancelled
    );
    assert!(matches!(
        engine.decide_approval(&approval.id, true, "operator").await,
        Err(EngineError::Conflict(_))
    ));

    let (_dir2, engine2, _thread2, run_id2) = setup().await;
    let approval2 = pending(&engine2, &run_id2, None).await;
    let finished = engine2
        .finish_run(&run_id2, RunStatus::Completed, None)
        .await
        .unwrap();
    assert_eq!(finished.status, RunStatus::Completed);
    assert_eq!(
        engine2.get_approval(&approval2.id).await.unwrap().status,
        ApprovalStatus::Cancelled
    );
    assert!(engine2
        .request_approval(
            &run_id2,
            "call-after",
            "local_shell",
            None,
            None,
            &hash("a"),
            "p1",
            None
        )
        .await
        .is_err());
}
