use personal_agent_engine::{ActorManager, Engine, EngineOptions, RunStatus};

async fn setup() -> (tempfile::TempDir, ActorManager, String) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine.create_agent("actor-agent").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    (dir, ActorManager::new(engine), thread.id)
}

#[tokio::test]
async fn concurrent_commands_are_serialized_by_one_actor_per_thread() {
    let (_dir, manager, thread_id) = setup().await;
    let mut tasks = Vec::new();
    for index in 0..32 {
        let manager = manager.clone();
        let thread_id = thread_id.clone();
        tasks.push(tokio::spawn(async move {
            manager
                .submit_user_message(&thread_id, format!("message-{index}"))
                .await
        }));
    }
    let mut messages = Vec::new();
    for task in tasks {
        messages.push(task.await.unwrap().unwrap().message);
    }
    messages.sort_by_key(|m| m.seq);
    assert_eq!(messages.len(), 32);
    for (index, message) in messages.iter().enumerate() {
        assert_eq!(message.seq, index as u64 + 1);
        assert_eq!(
            message.parent_id.as_deref(),
            if index == 0 {
                None
            } else {
                Some(messages[index - 1].id.as_str())
            }
        );
    }
    assert_eq!(manager.loaded_actor_count().await, 1);
    let stored = manager.read_messages(&thread_id).await.unwrap();
    assert_eq!(stored.len(), 32);
    let runs = manager.engine().list_runs(&thread_id).await.unwrap();
    assert_eq!(runs.len(), 32);
    assert!(runs.iter().all(|run| run.status == RunStatus::Pending));
    let claimed = manager
        .engine()
        .begin_next_run(&thread_id, "driver", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, runs[0].id);
    let mut claimed2 = manager
        .engine()
        .begin_next_run(&thread_id, "driver", 30_000)
        .await
        .unwrap();
    assert!(
        claimed2.is_none(),
        "an active Run blocks all later pending Runs for the same thread"
    );
    manager
        .engine()
        .finish_run(&claimed.id, RunStatus::Completed, None)
        .await
        .unwrap();
    claimed2 = manager
        .engine()
        .begin_next_run(&thread_id, "driver", 30_000)
        .await
        .unwrap();
    assert_eq!(claimed2.unwrap().id, runs[1].id);
}

#[tokio::test]
async fn actor_routes_approval_and_cancel_without_crossing_threads() {
    let (_dir, manager, thread_a) = setup().await;
    let agent_b = manager.engine().create_agent("other-agent").await.unwrap();
    let thread_b = manager
        .engine()
        .create_thread(&agent_b.id, None)
        .await
        .unwrap();
    let submitted = manager
        .submit_user_message(&thread_a, "run a")
        .await
        .unwrap();
    manager
        .engine()
        .begin_next_run(&thread_a, "driver", 30_000)
        .await
        .unwrap()
        .unwrap();
    let actor_a = manager.actor(&thread_a).await.unwrap();
    let actor_b = manager.actor(&thread_b.id).await.unwrap();
    assert_eq!(manager.loaded_actor_count().await, 2);
    let hash = personal_agent_engine::sha256_json(&serde_json::json!({"command":"echo"})).unwrap();
    let approval = actor_a
        .request_approval(
            &submitted.run_id,
            "tc-1",
            "local_echo",
            Some("worker-a".to_string()),
            Some("/work".to_string()),
            &hash,
            "policy-1",
            None,
        )
        .await
        .unwrap();
    let decided = actor_a
        .decide_approval(&approval.id, true, "operator")
        .await
        .unwrap();
    assert_eq!(
        decided.status,
        personal_agent_engine::ApprovalStatus::Approved
    );
    assert!(matches!(
        actor_b.request_cancel(&submitted.run_id).await,
        Err(personal_agent_engine::EngineError::Conflict(_))
    ));
    assert!(matches!(
        actor_b
            .decide_approval(&approval.id, true, "intruder")
            .await,
        Err(personal_agent_engine::EngineError::Conflict(_))
    ));
    let cancelled = actor_a.request_cancel(&submitted.run_id).await.unwrap();
    assert_eq!(cancelled.status, RunStatus::Cancelled);
    // Approval was already consumed; cancellation of the Run does not rewrite that historical decision.
    assert_eq!(actor_a.read_messages().await.unwrap().len(), 1);
}
