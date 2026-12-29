use personal_agent_common::{new_id, AgentStatus, RunStatus, Uuid};

use crate::repo::{
    append_memory, append_memory_for_viewer, archive_thread, create_task, ensure_builtin_tools,
    ensure_defaults, fts_match_query, get_agent, get_run, get_thread, grant_memory, insert_agent,
    insert_agent_message, insert_agent_version, insert_message, insert_model_request,
    insert_operator_session, insert_run, insert_snapshot, insert_thread, insert_tool_call,
    list_agent_messages, list_agent_versions, list_messages, list_tool_calls, list_transitions,
    list_visible_memories, recover_incomplete_runs, revoke_operator_session, save_memory,
    search_messages, search_visible_memories, set_agent_status, set_memory_status,
    settle_model_request, transition_run, AgentProfilePatch, MemoryViewer, ModelSettlement,
    NewAgent, NewAgentMessage, NewAgentVersion, NewMemory, NewMessage, NewModelRequest, NewRun,
    NewSnapshot, NewTask, NewTaskStep, NewThread, NewToolCall, SeedDefaults, Transition,
    DEFAULT_PROFILE_NAME, DEFAULT_ROUTER_PROMPT,
};
use crate::{Database, DatabaseSettings, DbError};

async fn setup() -> (Database, std::path::PathBuf) {
    let path = std::env::temp_dir().join(format!(
        "pa-test-{}-{}.db",
        std::process::id(),
        Uuid::now_v7()
    ));
    let db = Database::connect(&DatabaseSettings {
        path: path.clone(),
        synchronous: "FULL".into(),
        busy_timeout_ms: 5_000,
        wal_autocheckpoint_pages: 1_000,
        writer_queue_capacity: 64,
        read_pool_size: 2,
        batch_size: 32,
        batch_interval_ms: 0,
    })
    .await
    .unwrap();
    (db, path)
}

async fn shutdown(db: Database, path: std::path::PathBuf) {
    db.close().await;
    let text = path.to_string_lossy().to_string();
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{text}-wal"));
    let _ = std::fs::remove_file(format!("{text}-shm"));
}

async fn exec(db: &Database, sql: String) -> Result<(), DbError> {
    db.write(move |mut conn| async move {
        let result = sqlx::query(&sql)
            .execute(&mut conn)
            .await
            .map(|_| ())
            .map_err(DbError::from);
        (conn, result)
    })
    .await
}

fn sample_agent(name: &str, now: i64) -> NewAgent {
    NewAgent {
        name: name.into(),
        description: String::new(),
        agent_type: "specialist".into(),
        system_prompt: "只根据用户消息回答。".into(),
        model_profile_id: None,
        is_system: false,
        is_temporary: false,
        created_by: "test".into(),
        tool_permissions_json: "{}".into(),
        skill_bindings_json: "[]".into(),
        runtime_config_json: "{}".into(),
        budget_config_json: "{}".into(),
        now_ms: now,
    }
}

#[tokio::test]
async fn migrations_enable_wal_foreign_keys_and_the_current_versions() {
    let (db, path) = setup().await;
    let journal: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    let foreign_keys: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(journal.to_ascii_lowercase(), "wal");
    assert_eq!(foreign_keys, 1);
    assert_eq!(versions, 12);
    shutdown(db, path).await;
}

#[tokio::test]
async fn active_version_must_belong_to_the_same_agent() {
    let (db, path) = setup().await;
    let left = insert_agent(&db, sample_agent("左", 1)).await.unwrap();
    let right = insert_agent(&db, sample_agent("右", 2)).await.unwrap();
    let error = exec(
        &db,
        format!(
            "UPDATE agent_active_versions SET version_id = '{}' WHERE agent_id = '{}'",
            right.active_version_id, left.id
        ),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, DbError::Conflict(_)), "{error}");
    shutdown(db, path).await;
}

#[tokio::test]
async fn null_idempotency_keys_do_not_collide_but_duplicates_do() {
    let (db, path) = setup().await;
    let insert = |key: Option<&str>| {
        let key_sql = key
            .map(|value| format!("'{value}'"))
            .unwrap_or_else(|| "NULL".into());
        format!(
            "INSERT INTO tasks (
                id, title, description, status, priority, failure_policy, idempotency_key,
                created_at, updated_at
            ) VALUES ('{}', 't', '', 'pending', 0, 'fail_fast', {key_sql}, 1, 1)",
            new_id()
        )
    };
    exec(&db, insert(None)).await.unwrap();
    exec(&db, insert(None)).await.unwrap();
    exec(&db, insert(Some("same-key"))).await.unwrap();
    let error = exec(&db, insert(Some("same-key"))).await.unwrap_err();
    assert!(matches!(error, DbError::Conflict(_)), "{error}");
    shutdown(db, path).await;
}

#[tokio::test]
async fn versions_messages_and_audit_logs_reject_history_rewrites() {
    let (db, path) = setup().await;
    let agent = insert_agent(&db, sample_agent("历史", 10)).await.unwrap();
    let version_error = exec(
        &db,
        format!(
            "UPDATE agent_versions SET system_prompt = 'changed' WHERE id = '{}'",
            agent.active_version_id
        ),
    )
    .await
    .unwrap_err();
    assert!(matches!(version_error, DbError::Conflict(_)));

    let thread = insert_thread(
        &db,
        NewThread {
            owner_agent_id: agent.id,
            user_id: None,
            title: String::new(),
            visibility: "private".into(),
            metadata_json: "{}".into(),
            now_ms: 11,
        },
    )
    .await
    .unwrap();
    let message = insert_message(
        &db,
        NewMessage {
            thread_id: thread.id,
            agent_id: agent.id,
            agent_run_id: None,
            role: "user".into(),
            message_type: "user".into(),
            content: "原始消息".into(),
            content_json: None,
            source_type: "user".into(),
            source_id: None,
            status: "complete".into(),
            created_at: 12,
            completed_at: Some(12),
            title_if_empty: Some("原始消息".into()),
        },
    )
    .await
    .unwrap();
    let message_error = exec(
        &db,
        format!(
            "UPDATE messages SET content = '篡改' WHERE id = '{}'",
            message.id
        ),
    )
    .await
    .unwrap_err();
    assert!(matches!(message_error, DbError::Conflict(_)));

    exec(
        &db,
        format!(
            "INSERT INTO audit_logs (
                id, actor_type, actor_id, action, resource_type, resource_id, details_json, created_at
            ) VALUES ('{}', 'user', 'u', 'create', 'agent', '{}', '{{}}', 13)",
            new_id(),
            agent.id
        ),
    )
    .await
    .unwrap();
    let audit_error = exec(&db, "UPDATE audit_logs SET action = 'mutate'".into())
        .await
        .unwrap_err();
    assert!(matches!(audit_error, DbError::Conflict(_)));
    shutdown(db, path).await;
}

#[tokio::test]
async fn message_must_belong_to_the_thread_owner() {
    let (db, path) = setup().await;
    let owner = insert_agent(&db, sample_agent("所有者", 1)).await.unwrap();
    let other = insert_agent(&db, sample_agent("其他人", 2)).await.unwrap();
    let thread = insert_thread(
        &db,
        NewThread {
            owner_agent_id: owner.id,
            user_id: None,
            title: "对话".into(),
            visibility: "private".into(),
            metadata_json: "{}".into(),
            now_ms: 3,
        },
    )
    .await
    .unwrap();
    let error = insert_message(
        &db,
        NewMessage {
            thread_id: thread.id,
            agent_id: other.id,
            agent_run_id: None,
            role: "user".into(),
            message_type: "user".into(),
            content: "越权".into(),
            content_json: None,
            source_type: "user".into(),
            source_id: None,
            status: "complete".into(),
            created_at: 4,
            completed_at: Some(4),
            title_if_empty: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), "CONFLICT");
    shutdown(db, path).await;
}

#[tokio::test]
async fn agent_version_is_appended_and_archive_is_terminal() {
    let (db, path) = setup().await;
    let agent = insert_agent(&db, sample_agent("版本", 20)).await.unwrap();
    let updated = insert_agent_version(
        &db,
        agent.id,
        NewAgentVersion {
            system_prompt: "第二版提示词".into(),
            model_profile_id: None,
            tool_permissions_json: "{}".into(),
            skill_bindings_json: "[]".into(),
            runtime_config_json: "{}".into(),
            budget_config_json: "{\"max_run_tokens\":10}".into(),
            created_by: "test".into(),
            now_ms: 21,
        },
    )
    .await
    .unwrap();
    assert_eq!(updated.version, 2);
    assert_eq!(updated.system_prompt, "第二版提示词");
    let versions = list_agent_versions(&db, agent.id).await.unwrap();
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[0].system_prompt, "只根据用户消息回答。");

    set_agent_status(&db, agent.id, AgentStatus::Disabled, 22)
        .await
        .unwrap();
    set_agent_status(&db, agent.id, AgentStatus::Active, 23)
        .await
        .unwrap();
    set_agent_status(&db, agent.id, AgentStatus::Archived, 24)
        .await
        .unwrap();
    let error = set_agent_status(&db, agent.id, AgentStatus::Active, 25)
        .await
        .unwrap_err();
    assert_eq!(error.code(), "CONFLICT");
    let stored = get_agent(&db, agent.id).await.unwrap();
    assert_eq!(stored.status, AgentStatus::Archived);
    assert_eq!(stored.archived_at, Some(24));
    shutdown(db, path).await;
}

#[tokio::test]
async fn run_state_machine_records_history_and_blocks_illegal_retry() {
    let (db, path) = setup().await;
    let agent = insert_agent(&db, sample_agent("执行", 30)).await.unwrap();
    let thread = insert_thread(
        &db,
        NewThread {
            owner_agent_id: agent.id,
            user_id: None,
            title: String::new(),
            visibility: "private".into(),
            metadata_json: "{}".into(),
            now_ms: 31,
        },
    )
    .await
    .unwrap();
    let run = insert_run(
        &db,
        NewRun {
            agent_id: agent.id,
            agent_version_id: agent.active_version_id,
            thread_id: thread.id,
            task_id: None,
            task_step_id: None,
            parent_run_id: None,
            fork_type: "normal".into(),
            trigger_type: "user".into(),
            input_json: Some("{}".into()),
            created_at: 32,
        },
    )
    .await
    .unwrap();
    assert_eq!(run.status, RunStatus::Pending);
    transition_run(
        &db,
        run.id,
        Transition {
            to: RunStatus::Running,
            reason: "开始".into(),
            now_ms: 33,
            wait_reason: None,
            error_json: None,
            result_json: None,
        },
    )
    .await
    .unwrap();
    transition_run(
        &db,
        run.id,
        Transition {
            to: RunStatus::Failed,
            reason: "明确失败".into(),
            now_ms: 34,
            wait_reason: None,
            error_json: Some("{\"code\":\"TOOL_ERROR\"}".into()),
            result_json: None,
        },
    )
    .await
    .unwrap();
    let retry = transition_run(
        &db,
        run.id,
        Transition {
            to: RunStatus::Running,
            reason: "错误地重试失败".into(),
            now_ms: 35,
            wait_reason: None,
            error_json: None,
            result_json: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(retry.code(), "CONFLICT");
    let history = list_transitions(&db, run.id).await.unwrap();
    assert_eq!(history.len(), 3);
    assert_eq!(history[0].to_status, "pending");
    assert_eq!(history[2].to_status, "failed");
    shutdown(db, path).await;
}

#[tokio::test]
async fn restart_marks_sent_model_calls_unknown_and_unsent_runs_failed() {
    let (db, path) = setup().await;
    let agent = insert_agent(&db, sample_agent("恢复", 40)).await.unwrap();
    let thread = insert_thread(
        &db,
        NewThread {
            owner_agent_id: agent.id,
            user_id: None,
            title: String::new(),
            visibility: "private".into(),
            metadata_json: "{}".into(),
            now_ms: 41,
        },
    )
    .await
    .unwrap();
    let unsent = insert_run(
        &db,
        NewRun {
            agent_id: agent.id,
            agent_version_id: agent.active_version_id,
            thread_id: thread.id,
            task_id: None,
            task_step_id: None,
            parent_run_id: None,
            fork_type: "normal".into(),
            trigger_type: "user".into(),
            input_json: None,
            created_at: 42,
        },
    )
    .await
    .unwrap();
    transition_run(
        &db,
        unsent.id,
        Transition {
            to: RunStatus::Running,
            reason: "开始但还没发出请求".into(),
            now_ms: 43,
            wait_reason: None,
            error_json: None,
            result_json: None,
        },
    )
    .await
    .unwrap();

    let sent = insert_run(
        &db,
        NewRun {
            agent_id: agent.id,
            agent_version_id: agent.active_version_id,
            thread_id: thread.id,
            task_id: None,
            task_step_id: None,
            parent_run_id: None,
            fork_type: "normal".into(),
            trigger_type: "user".into(),
            input_json: None,
            created_at: 44,
        },
    )
    .await
    .unwrap();
    transition_run(
        &db,
        sent.id,
        Transition {
            to: RunStatus::Running,
            reason: "开始".into(),
            now_ms: 45,
            wait_reason: None,
            error_json: None,
            result_json: None,
        },
    )
    .await
    .unwrap();
    let snapshot = insert_snapshot(
        &db,
        NewSnapshot {
            agent_run_id: sent.id,
            revision: 1,
            builder_version: "context-builder-v0".into(),
            prompt_hash: "abc".into(),
            context_manifest_json: "{}".into(),
            model_parameters_json: "{}".into(),
            token_count: 3,
            content_hash: "def".into(),
            created_at: 46,
        },
    )
    .await
    .unwrap();
    insert_model_request(
        &db,
        NewModelRequest {
            agent_run_id: sent.id,
            context_snapshot_id: snapshot.id,
            logical_call_id: new_id(),
            provider: "mock".into(),
            model: "mock-echo".into(),
            request_manifest_json: "{}".into(),
            created_at: 47,
        },
    )
    .await
    .unwrap();

    let pending = insert_run(
        &db,
        NewRun {
            agent_id: agent.id,
            agent_version_id: agent.active_version_id,
            thread_id: thread.id,
            task_id: None,
            task_step_id: None,
            parent_run_id: None,
            fork_type: "normal".into(),
            trigger_type: "user".into(),
            input_json: None,
            created_at: 48,
        },
    )
    .await
    .unwrap();

    let report = recover_incomplete_runs(&db, 49).await.unwrap();
    assert_eq!(report.interrupted, vec![unsent.id]);
    assert_eq!(report.unknown, vec![sent.id]);
    assert_eq!(report.orphaned_pending, vec![pending.id]);

    let unsent = crate::repo::get_run(&db, unsent.id).await.unwrap();
    let sent = crate::repo::get_run(&db, sent.id).await.unwrap();
    assert_eq!(unsent.status, RunStatus::Failed);
    assert_eq!(sent.status, RunStatus::Unknown);
    let model_status: String =
        sqlx::query_scalar("SELECT status FROM model_requests WHERE agent_run_id = ?1")
            .bind(sent.id.to_string())
            .fetch_one(db.read_pool())
            .await
            .unwrap();
    assert_eq!(model_status, "unknown");
    shutdown(db, path).await;
}

#[tokio::test]
async fn full_text_search_finds_chinese_and_survives_reopen() {
    let (db, path) = setup().await;
    let agent = insert_agent(&db, sample_agent("检索", 50)).await.unwrap();
    let thread = insert_thread(
        &db,
        NewThread {
            owner_agent_id: agent.id,
            user_id: None,
            title: String::new(),
            visibility: "private".into(),
            metadata_json: "{}".into(),
            now_ms: 51,
        },
    )
    .await
    .unwrap();
    insert_message(
        &db,
        NewMessage {
            thread_id: thread.id,
            agent_id: agent.id,
            agent_run_id: None,
            role: "user".into(),
            message_type: "user".into(),
            content: "用户长期偏好是 Rust 异步运行时".into(),
            content_json: None,
            source_type: "user".into(),
            source_id: None,
            status: "complete".into(),
            created_at: 52,
            completed_at: Some(52),
            title_if_empty: Some("用户长期偏好".into()),
        },
    )
    .await
    .unwrap();
    assert!(fts_match_query("异步运行").is_ok());
    let found = search_messages(&db, "异步运行", 10).await.unwrap();
    assert_eq!(found.len(), 1);
    let stored_thread = get_thread(&db, thread.id).await.unwrap();
    assert_eq!(stored_thread.title, "用户长期偏好");
    let messages = list_messages(&db, thread.id, 10, 0).await.unwrap();
    assert_eq!(messages[0].sequence, 1);

    db.checkpoint().await.unwrap();
    db.close().await;
    let reopened = Database::connect(&DatabaseSettings {
        path: path.clone(),
        synchronous: "FULL".into(),
        busy_timeout_ms: 5_000,
        wal_autocheckpoint_pages: 1_000,
        writer_queue_capacity: 64,
        read_pool_size: 2,
        batch_size: 32,
        batch_interval_ms: 0,
    })
    .await
    .unwrap();
    let again = search_messages(&reopened, "异步运行", 10).await.unwrap();
    assert_eq!(again.len(), 1);
    shutdown(reopened, path).await;
}

#[tokio::test]
async fn seeding_router_is_idempotent() {
    let (db, path) = setup().await;
    let seed = SeedDefaults {
        now_ms: 60,
        provider: "mock".into(),
        endpoint: String::new(),
        model: "mock-echo".into(),
        secret_ref: String::new(),
        timeout_ms: 1_000,
        max_context_tokens: 8_000,
        router_prompt: DEFAULT_ROUTER_PROMPT.into(),
        seed_router: true,
    };
    let first = ensure_defaults(&db, seed.clone()).await.unwrap();
    let second = ensure_defaults(&db, seed).await.unwrap();
    assert!(first.created_profile && first.created_router);
    assert!(!second.created_profile && !second.created_router);
    assert_eq!(first.profile_id, second.profile_id);
    assert_eq!(first.router_agent_id, second.router_agent_id);
    let profiles = crate::repo::list_model_profiles(&db).await.unwrap();
    assert_eq!(profiles.len(), 1);
    assert_eq!(profiles[0].name, DEFAULT_PROFILE_NAME);
    shutdown(db, path).await;
}

#[tokio::test]
async fn profile_patch_rejects_blank_names() {
    let (db, path) = setup().await;
    let agent = insert_agent(&db, sample_agent("改名", 70)).await.unwrap();
    let error = crate::repo::update_agent_profile(
        &db,
        agent.id,
        AgentProfilePatch {
            name: Some("   ".into()),
            description: None,
            now_ms: 71,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), "VALIDATION_ERROR");
    archive_thread(
        &db,
        insert_thread(
            &db,
            NewThread {
                owner_agent_id: agent.id,
                user_id: None,
                title: "待归档".into(),
                visibility: "private".into(),
                metadata_json: "{}".into(),
                now_ms: 72,
            },
        )
        .await
        .unwrap()
        .id,
        73,
    )
    .await
    .unwrap();
    shutdown(db, path).await;
}

#[tokio::test]
async fn restart_marks_a_running_tool_call_unknown() {
    let (db, path) = setup().await;
    ensure_builtin_tools(&db, 1, "auto").await.unwrap();
    let agent = insert_agent(&db, sample_agent("工具恢复", 80))
        .await
        .unwrap();
    let thread = insert_thread(
        &db,
        NewThread {
            owner_agent_id: agent.id,
            user_id: None,
            title: String::new(),
            visibility: "private".into(),
            metadata_json: "{}".into(),
            now_ms: 81,
        },
    )
    .await
    .unwrap();
    let run = insert_run(
        &db,
        NewRun {
            agent_id: agent.id,
            agent_version_id: agent.active_version_id,
            thread_id: thread.id,
            task_id: None,
            task_step_id: None,
            parent_run_id: None,
            fork_type: "normal".into(),
            trigger_type: "user".into(),
            input_json: None,
            created_at: 82,
        },
    )
    .await
    .unwrap();
    transition_run(
        &db,
        run.id,
        Transition {
            to: RunStatus::Running,
            reason: "开始".into(),
            now_ms: 83,
            wait_reason: None,
            error_json: None,
            result_json: None,
        },
    )
    .await
    .unwrap();
    let snapshot = insert_snapshot(
        &db,
        NewSnapshot {
            agent_run_id: run.id,
            revision: 1,
            builder_version: "context-builder-v0".into(),
            prompt_hash: "abc".into(),
            context_manifest_json: "{}".into(),
            model_parameters_json: "{}".into(),
            token_count: 1,
            content_hash: "def".into(),
            created_at: 84,
        },
    )
    .await
    .unwrap();
    let model_request_id = insert_model_request(
        &db,
        NewModelRequest {
            agent_run_id: run.id,
            context_snapshot_id: snapshot.id,
            logical_call_id: new_id(),
            provider: "mock".into(),
            model: "mock-echo".into(),
            request_manifest_json: "{}".into(),
            created_at: 85,
        },
    )
    .await
    .unwrap();
    settle_model_request(
        &db,
        ModelSettlement {
            run_id: run.id,
            model_request_id,
            now_ms: 86,
            status: "succeeded".into(),
            provider_request_id: None,
            response_metadata_json: Some("{}".into()),
            latency_ms: 1,
            input_tokens: 1,
            output_tokens: 1,
            cached_tokens: 0,
            reasoning_tokens: 0,
            cost_microunits: 0,
            currency: "USD".into(),
            error_json: None,
        },
    )
    .await
    .unwrap();
    insert_tool_call(
        &db,
        NewToolCall {
            model_request_id,
            agent_run_id: run.id,
            call_index: 0,
            provider_call_id: Some("call".into()),
            tool_name: "echo".into(),
            tool_version: Some(1),
            execution_location: "cloud".into(),
            status: "running".into(),
            arguments_json: r#"{"text":"恢复"}"#.into(),
            result_json: None,
            idempotency_key: Some("recover-tool".into()),
            created_at: 87,
            started_at: Some(87),
            finished_at: None,
            error_json: None,
        },
    )
    .await
    .unwrap();

    let report = recover_incomplete_runs(&db, 88).await.unwrap();
    assert_eq!(report.unknown, vec![run.id]);
    assert!(report.interrupted.is_empty());
    let recovered = get_run(&db, run.id).await.unwrap();
    assert_eq!(recovered.status, RunStatus::Unknown);
    let calls = list_tool_calls(&db, run.id).await.unwrap();
    assert_eq!(calls[0].status, "unknown");
    let model_status: String =
        sqlx::query_scalar("SELECT status FROM model_requests WHERE id = ?1")
            .bind(model_request_id.to_string())
            .fetch_one(db.read_pool())
            .await
            .unwrap();
    assert_eq!(model_status, "succeeded");
    shutdown(db, path).await;
}

#[tokio::test]
async fn task_cycle_is_rejected_and_idempotency_key_returns_the_same_task() {
    let (db, path) = setup().await;
    let agent = insert_agent(&db, sample_agent("执行者", 1)).await.unwrap();
    let thread_id = Uuid::now_v7();
    let cycle = create_task(
        &db,
        NewTask {
            title: "有环".into(),
            description: String::new(),
            failure_policy: "fail_fast".into(),
            assigned_agent_id: agent.id,
            idempotency_key: Some("cycle".into()),
            thread_id,
            now_ms: 10,
            steps: vec![
                NewTaskStep {
                    name: "甲".into(),
                    content: "先".into(),
                    max_retries: 0,
                    depends_on: vec![1],
                },
                NewTaskStep {
                    name: "乙".into(),
                    content: "后".into(),
                    max_retries: 0,
                    depends_on: vec![0],
                },
            ],
        },
    )
    .await
    .unwrap_err();
    assert!(cycle.to_string().contains("环"), "{cycle}");
    let tasks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tasks")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(tasks, 0);

    let first = create_task(
        &db,
        NewTask {
            title: "一次".into(),
            description: String::new(),
            failure_policy: "continue_on_error".into(),
            assigned_agent_id: agent.id,
            idempotency_key: Some(" same ".into()),
            thread_id,
            now_ms: 11,
            steps: vec![
                NewTaskStep {
                    name: "准备".into(),
                    content: "开始".into(),
                    max_retries: 0,
                    depends_on: vec![],
                },
                NewTaskStep {
                    name: "依赖".into(),
                    content: "接着".into(),
                    max_retries: 2,
                    depends_on: vec![0],
                },
            ],
        },
    )
    .await
    .unwrap();
    assert!(first.created);
    assert_eq!(first.steps[0].status, "ready");
    assert_eq!(first.steps[1].status, "pending");
    let second = create_task(
        &db,
        NewTask {
            title: "另一次".into(),
            description: "不应新建".into(),
            failure_policy: "fail_fast".into(),
            assigned_agent_id: agent.id,
            idempotency_key: Some("same".into()),
            thread_id,
            now_ms: 12,
            steps: vec![NewTaskStep {
                name: "新步骤".into(),
                content: "不会写入".into(),
                max_retries: 0,
                depends_on: vec![],
            }],
        },
    )
    .await
    .unwrap();
    assert!(!second.created);
    assert_eq!(second.task.id, first.task.id);
    assert_eq!(second.steps.len(), 2);
    assert_eq!(second.task.title, "一次");
    let tasks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tasks")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    let steps: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM task_steps")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(tasks, 1);
    assert_eq!(steps, 2);
    shutdown(db, path).await;
}

#[tokio::test]
async fn agent_messages_keep_idempotency_and_participant_scope() {
    let (db, path) = setup().await;
    let left = insert_agent(&db, sample_agent("甲", 1)).await.unwrap();
    let right = insert_agent(&db, sample_agent("乙", 2)).await.unwrap();
    let other = insert_agent(&db, sample_agent("丙", 3)).await.unwrap();
    let message = insert_agent_message(
        &db,
        NewAgentMessage {
            sender_agent_id: left.id,
            receiver_agent_id: right.id,
            sender_run_id: None,
            receiver_run_id: None,
            message_type: "delegation".into(),
            subject: "委派".into(),
            content: "只传递这条指令".into(),
            payload_json: "{}".into(),
            correlation_id: None,
            reply_to_message_id: None,
            idempotency_key: Some("once".into()),
            status: "pending".into(),
            now_ms: 4,
        },
    )
    .await
    .unwrap();
    let duplicate = insert_agent_message(
        &db,
        NewAgentMessage {
            sender_agent_id: left.id,
            receiver_agent_id: right.id,
            sender_run_id: None,
            receiver_run_id: None,
            message_type: "delegation".into(),
            subject: "委派".into(),
            content: "另一条".into(),
            payload_json: "{}".into(),
            correlation_id: None,
            reply_to_message_id: None,
            idempotency_key: Some("once".into()),
            status: "pending".into(),
            now_ms: 5,
        },
    )
    .await;
    assert!(duplicate.is_err(), "相同幂等键不能写入第二条消息");
    let visible = list_agent_messages(&db, left.id, 10, 0).await.unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].id, message.id);
    let hidden = list_agent_messages(&db, other.id, 10, 0).await.unwrap();
    assert!(hidden.is_empty());
    shutdown(db, path).await;
}

#[tokio::test]
async fn memory_versions_are_immutable_and_private_until_granted() {
    let (db, path) = setup().await;
    let owner = insert_agent(&db, sample_agent("记忆甲", 1)).await.unwrap();
    let other = insert_agent(&db, sample_agent("记忆乙", 2)).await.unwrap();
    let created = save_memory(
        &db,
        NewMemory {
            owner_type: "agent".into(),
            owner_id: owner.id.to_string(),
            category: "fact".into(),
            title: "代号".into(),
            content: "机密记忆编号".into(),
            importance: 1,
            source_type: "user".into(),
            source_ref: None,
            now_ms: 10,
        },
    )
    .await
    .unwrap();
    assert!(created.created);
    assert_eq!(created.memory.version, 1);
    let same = save_memory(
        &db,
        NewMemory {
            owner_type: "agent".into(),
            owner_id: owner.id.to_string(),
            category: "fact".into(),
            title: "代号".into(),
            content: "机密记忆编号".into(),
            importance: 1,
            source_type: "user".into(),
            source_ref: None,
            now_ms: 11,
        },
    )
    .await
    .unwrap();
    assert!(!same.changed);
    assert_eq!(same.memory.version, 1);
    let next = append_memory(
        &db,
        created.memory.id,
        "新的机密记忆".into(),
        "user".into(),
        None,
        12,
    )
    .await
    .unwrap();
    assert!(next.changed);
    assert_eq!(next.memory.version, 2);
    assert!(
        exec(&db, "UPDATE memory_versions SET content = '改写'".into())
            .await
            .is_err()
    );
    let owner_view = MemoryViewer {
        agent_id: Some(owner.id),
        user_id: None,
    };
    let other_view = MemoryViewer {
        agent_id: Some(other.id),
        user_id: None,
    };
    let found = search_visible_memories(&db, &owner_view, "机密记忆", 10)
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].content, "新的机密记忆");
    assert!(search_visible_memories(&db, &other_view, "机密记忆", 10)
        .await
        .unwrap()
        .is_empty());
    let read = grant_memory(
        &db,
        created.memory.id,
        "agent",
        &other.id.to_string(),
        "read",
        13,
    )
    .await
    .unwrap();
    assert_eq!(
        search_visible_memories(&db, &other_view, "机密记忆", 10)
            .await
            .unwrap()
            .len(),
        1
    );
    let denied = append_memory_for_viewer(
        &db,
        &other_view,
        created.memory.id,
        "越权修改".into(),
        "agent".into(),
        None,
        14,
    )
    .await
    .expect_err("读取授权不能修改");
    assert!(matches!(
        denied,
        personal_agent_common::AppError::Permission { .. }
    ));
    grant_memory(
        &db,
        created.memory.id,
        "agent",
        &other.id.to_string(),
        "write",
        15,
    )
    .await
    .unwrap();
    let updated = append_memory_for_viewer(
        &db,
        &other_view,
        created.memory.id,
        "授权后的内容".into(),
        "agent".into(),
        None,
        16,
    )
    .await
    .unwrap();
    assert_eq!(updated.memory.version, 3);
    set_memory_status(&db, created.memory.id, "archived", 17)
        .await
        .unwrap();
    assert!(list_visible_memories(&db, &owner_view, 10)
        .await
        .unwrap()
        .is_empty());
    let _ = read;
    shutdown(db, path).await;
}

#[tokio::test]
async fn writer_drains_queued_jobs_in_one_cycle_without_merging_them() {
    let path = std::env::temp_dir().join(format!(
        "pa-batch-{}-{}.db",
        std::process::id(),
        Uuid::now_v7()
    ));
    let db = Database::connect(&DatabaseSettings {
        path: path.clone(),
        synchronous: "FULL".into(),
        busy_timeout_ms: 5_000,
        wal_autocheckpoint_pages: 1_000,
        writer_queue_capacity: 64,
        read_pool_size: 2,
        batch_size: 8,
        batch_interval_ms: 0,
    })
    .await
    .unwrap();
    let started = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let hold_db = db.clone();
    let hold_started = std::sync::Arc::clone(&started);
    let hold_release = std::sync::Arc::clone(&release);
    let hold = tokio::spawn(async move {
        hold_db
            .write(move |conn| async move {
                hold_started.notify_one();
                hold_release.notified().await;
                (conn, Ok::<(), DbError>(()))
            })
            .await
            .unwrap();
    });
    started.notified().await;
    let mut joins = Vec::new();
    for n in 0..3 {
        let job_db = db.clone();
        joins.push(tokio::spawn(async move {
            job_db
                .write(move |mut conn| async move {
                    let result = async {
                        sqlx::query(
                            "CREATE TABLE IF NOT EXISTS batch_probe (n INTEGER PRIMARY KEY)",
                        )
                        .execute(&mut conn)
                        .await?;
                        sqlx::query("INSERT INTO batch_probe (n) VALUES (?1)")
                            .bind(n)
                            .execute(&mut conn)
                            .await?;
                        Ok::<(), sqlx::Error>(())
                    }
                    .await
                    .map_err(DbError::from);
                    (conn, result)
                })
                .await
        }));
    }
    let fail_db = db.clone();
    let fail = tokio::spawn(async move {
        fail_db
            .write(|mut conn| async move {
                let result = sqlx::query("INSERT INTO missing_batch_table (n) VALUES (1)")
                    .execute(&mut conn)
                    .await
                    .map(|_| ())
                    .map_err(DbError::from);
                (conn, result)
            })
            .await
    });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while db.writer_queue_depth() < 4 {
        if tokio::time::Instant::now() > deadline {
            panic!("写入没有进入队列：{}", db.writer_queue_depth());
        }
        tokio::task::yield_now().await;
    }
    release.notify_one();
    hold.await.unwrap();
    for join in joins {
        join.await.unwrap().unwrap();
    }
    let failed = fail.await.unwrap().unwrap_err();
    assert!(failed.to_string().contains("missing_batch_table"));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM batch_probe")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(count, 3);
    assert_eq!(db.writer_cycles(), 1);

    let limited = std::env::temp_dir().join(format!(
        "pa-batch-one-{}-{}.db",
        std::process::id(),
        Uuid::now_v7()
    ));
    let one = Database::connect(&DatabaseSettings {
        path: limited.clone(),
        synchronous: "FULL".into(),
        busy_timeout_ms: 5_000,
        wal_autocheckpoint_pages: 1_000,
        writer_queue_capacity: 64,
        read_pool_size: 2,
        batch_size: 1,
        batch_interval_ms: 0,
    })
    .await
    .unwrap();
    let started = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let hold_db = one.clone();
    let hold_started = std::sync::Arc::clone(&started);
    let hold_release = std::sync::Arc::clone(&release);
    let hold = tokio::spawn(async move {
        hold_db
            .write(move |conn| async move {
                hold_started.notify_one();
                hold_release.notified().await;
                (conn, Ok::<(), DbError>(()))
            })
            .await
            .unwrap();
    });
    started.notified().await;
    let mut joins = Vec::new();
    for _ in 0..3 {
        let job_db = one.clone();
        joins.push(tokio::spawn(async move {
            job_db
                .write(|mut conn| async move {
                    let result = sqlx::query("SELECT 1")
                        .execute(&mut conn)
                        .await
                        .map(|_| ())
                        .map_err(DbError::from);
                    (conn, result)
                })
                .await
        }));
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while one.writer_queue_depth() < 3 {
        if tokio::time::Instant::now() > deadline {
            panic!("单条批次没有进入队列：{}", one.writer_queue_depth());
        }
        tokio::task::yield_now().await;
    }
    release.notify_one();
    hold.await.unwrap();
    for join in joins {
        join.await.unwrap().unwrap();
    }
    one.write(|mut conn| async move {
        let result = sqlx::query("SELECT 1")
            .execute(&mut conn)
            .await
            .map(|_| ())
            .map_err(DbError::from);
        (conn, result)
    })
    .await
    .unwrap();
    assert_eq!(one.writer_cycles(), 5);
    let rejected = match Database::connect(&DatabaseSettings {
        path: std::env::temp_dir().join(format!("pa-batch-zero-{}.db", Uuid::now_v7())),
        synchronous: "FULL".into(),
        busy_timeout_ms: 5_000,
        wal_autocheckpoint_pages: 1_000,
        writer_queue_capacity: 8,
        read_pool_size: 1,
        batch_size: 0,
        batch_interval_ms: 0,
    })
    .await
    {
        Err(err) => err,
        Ok(_) => panic!("batch_size 为 0 不应该打开数据库"),
    };
    assert!(rejected.to_string().contains("batch_size"));
    db.close().await;
    one.close().await;
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    let _ = std::fs::remove_file(&limited);
    let _ = std::fs::remove_file(format!("{}-wal", limited.display()));
    let _ = std::fs::remove_file(format!("{}-shm", limited.display()));
}

#[tokio::test]
async fn operator_session_insert_prunes_only_expired_rows() {
    let (db, path) = setup().await;
    insert_operator_session(&db, "hash-active", "csrf-a", "operator", 2_000, 500)
        .await
        .unwrap();
    insert_operator_session(
        &db,
        "hash-revoked-active",
        "csrf-ra",
        "operator",
        3_000,
        500,
    )
    .await
    .unwrap();
    revoke_operator_session(&db, "hash-revoked-active", 600)
        .await
        .unwrap();
    insert_operator_session(&db, "hash-expired", "csrf-e", "operator", 1_000, 500)
        .await
        .unwrap();
    insert_operator_session(&db, "hash-revoked-expired", "csrf-re", "operator", 700, 500)
        .await
        .unwrap();
    revoke_operator_session(&db, "hash-revoked-expired", 600)
        .await
        .unwrap();
    let id = insert_operator_session(&db, "hash-fresh", "csrf-f", "operator", 5_000, 1_000)
        .await
        .unwrap();
    assert!(!id.is_nil());
    let hashes: Vec<String> =
        sqlx::query_scalar("SELECT token_hash FROM operator_sessions ORDER BY token_hash")
            .fetch_all(db.read_pool())
            .await
            .unwrap();
    assert_eq!(
        hashes,
        vec!["hash-active", "hash-fresh", "hash-revoked-active"]
    );
    shutdown(db, path).await;
}

#[tokio::test]
async fn operator_session_prune_rolls_back_when_insert_fails() {
    let (db, path) = setup().await;
    insert_operator_session(&db, "hash-expired", "csrf-e", "operator", 1_000, 500)
        .await
        .unwrap();
    insert_operator_session(&db, "hash-keep", "csrf-k", "operator", 5_000, 500)
        .await
        .unwrap();
    let error =
        insert_operator_session(&db, "hash-keep", "csrf-duplicate", "operator", 9_000, 1_000)
            .await
            .expect_err("duplicate token hash must fail");
    assert!(!error.to_string().is_empty());
    let hashes: Vec<String> =
        sqlx::query_scalar("SELECT token_hash FROM operator_sessions ORDER BY token_hash")
            .fetch_all(db.read_pool())
            .await
            .unwrap();
    assert_eq!(hashes, vec!["hash-expired", "hash-keep"]);
    shutdown(db, path).await;
}
