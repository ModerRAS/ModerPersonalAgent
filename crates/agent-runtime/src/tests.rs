use std::path::{Path, PathBuf};
use std::sync::Arc;

use personal_agent_common::{now_ms, AgentStatus, Clock, RunStatus, Uuid};
use personal_agent_database::repo::{
    ensure_defaults, get_model_profile_by_name, insert_agent, insert_message, insert_thread,
    list_messages, list_runs, set_agent_status, transition_run, NewAgent, NewMessage, NewThread,
    SeedDefaults, Transition, DEFAULT_PROFILE_NAME, DEFAULT_ROUTER_PROMPT,
};
use personal_agent_database::{Database, DatabaseSettings};
use personal_agent_model::{
    MockProvider, ModelError, ModelOutput, ModelResponse, TokenUsage, ToolCallRequest,
};
use tokio::sync::Notify;

use crate::{AgentRuntime, HandleMessage, RuntimeConfig};

struct ScriptClock {
    values: std::sync::Mutex<Vec<i64>>,
}

impl Clock for ScriptClock {
    fn now_ms(&self) -> i64 {
        let mut values = self.values.lock().unwrap_or_else(|err| err.into_inner());
        if values.len() > 1 {
            values.remove(0)
        } else {
            values.first().copied().unwrap_or(0)
        }
    }
}

async fn setup() -> (Database, PathBuf) {
    let path = std::env::temp_dir().join(format!(
        "pa-runtime-{}-{}.db",
        std::process::id(),
        Uuid::now_v7()
    ));
    let db = Database::connect(&settings(&path)).await.unwrap();
    (db, path)
}

fn settings(path: &Path) -> DatabaseSettings {
    DatabaseSettings {
        path: path.to_path_buf(),
        synchronous: "FULL".into(),
        busy_timeout_ms: 5_000,
        wal_autocheckpoint_pages: 1_000,
        writer_queue_capacity: 64,
        read_pool_size: 2,
    }
}

async fn shutdown(db: Database, path: PathBuf) {
    db.close().await;
    let text = path.to_string_lossy().to_string();
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{text}-wal"));
    let _ = std::fs::remove_file(format!("{text}-shm"));
}

fn config() -> RuntimeConfig {
    RuntimeConfig {
        hard_limit: 4,
        per_agent_limit: 2,
        ..RuntimeConfig::default()
    }
}

async fn seed(db: &Database, max_context_tokens: i64) -> Uuid {
    let outcome = ensure_defaults(
        db,
        SeedDefaults {
            now_ms: 1_700_000_000_000,
            provider: "mock".into(),
            endpoint: String::new(),
            model: "mock-echo".into(),
            secret_ref: String::new(),
            timeout_ms: 30_000,
            max_context_tokens,
            router_prompt: DEFAULT_ROUTER_PROMPT.into(),
            seed_router: false,
        },
    )
    .await
    .unwrap();
    let agent = insert_agent(
        db,
        NewAgent {
            name: "研究".into(),
            description: String::new(),
            agent_type: "specialist".into(),
            system_prompt: "只根据用户消息回答。".into(),
            model_profile_id: Some(outcome.profile_id),
            is_system: false,
            is_temporary: false,
            created_by: "test".into(),
            tool_permissions_json: "{}".into(),
            skill_bindings_json: "[]".into(),
            runtime_config_json: "{}".into(),
            budget_config_json: "{}".into(),
            now_ms: 1_700_000_000_000,
        },
    )
    .await
    .unwrap();
    agent.id
}

async fn thread(db: &Database, agent_id: Uuid) -> Uuid {
    insert_thread(
        db,
        NewThread {
            owner_agent_id: agent_id,
            user_id: None,
            title: String::new(),
            visibility: "private".into(),
            metadata_json: "{}".into(),
            now_ms: 1_700_000_000_000,
        },
    )
    .await
    .unwrap()
    .id
}

fn runtime(
    db: Database,
    provider: Arc<MockProvider>,
    clock: Arc<dyn Clock>,
    config: RuntimeConfig,
) -> AgentRuntime {
    AgentRuntime::new(db, provider, clock, config)
}

fn text_response(text: &str) -> Result<ModelResponse, ModelError> {
    Ok(ModelResponse {
        output: ModelOutput::Text(text.into()),
        usage: TokenUsage {
            input_tokens: 3,
            output_tokens: 2,
            cached_tokens: 0,
            reasoning_tokens: 0,
        },
        provider_request_id: Some("mock".into()),
    })
}

#[tokio::test]
async fn echo_persists_history_snapshot_and_survives_reopen() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let provider = Arc::new(MockProvider::echo());
    let runtime = runtime(
        db.clone(),
        provider.clone(),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let outcome = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "你好".into(),
            on_delta: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Succeeded);
    let assistant = outcome.assistant_message.unwrap();
    assert_eq!(assistant.content, "echo: 你好");
    assert_eq!(provider.calls().len(), 1);
    let manifest: String = sqlx::query_scalar(
        "SELECT context_manifest_json FROM context_snapshots WHERE agent_run_id = ?1",
    )
    .bind(outcome.run.id.to_string())
    .fetch_one(db.read_pool())
    .await
    .unwrap();
    assert!(manifest.contains(&outcome.user_message.id.to_string()));
    assert!(manifest.contains("\"memory_refs\":[]"));
    let model_status: String =
        sqlx::query_scalar("SELECT status FROM model_requests WHERE agent_run_id = ?1")
            .bind(outcome.run.id.to_string())
            .fetch_one(db.read_pool())
            .await
            .unwrap();
    assert_eq!(model_status, "succeeded");
    db.checkpoint().await.unwrap();
    db.close().await;
    let reopened = Database::connect(&settings(&path)).await.unwrap();
    let messages = list_messages(&reopened, thread_id, 20, 0).await.unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].role, "user");
    assert_eq!(messages[1].content, "echo: 你好");
    let profile = get_model_profile_by_name(&reopened, DEFAULT_PROFILE_NAME)
        .await
        .unwrap();
    assert!(profile.is_some());
    shutdown(reopened, path).await;
}

#[tokio::test]
async fn response_lost_becomes_unknown_and_is_not_retried() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let provider = Arc::new(MockProvider::from_fn(|_| {
        Box::pin(async {
            Err(ModelError::ResponseLost {
                message: "响应丢失".into(),
            })
        })
    }));
    let runtime = runtime(
        db.clone(),
        provider.clone(),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let outcome = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "执行外部操作".into(),
            on_delta: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Unknown);
    assert!(outcome.assistant_message.is_none());
    assert_eq!(provider.calls().len(), 1);
    let model_status: String =
        sqlx::query_scalar("SELECT status FROM model_requests WHERE agent_run_id = ?1")
            .bind(outcome.run.id.to_string())
            .fetch_one(db.read_pool())
            .await
            .unwrap();
    assert_eq!(model_status, "unknown");
    shutdown(db, path).await;
}

#[tokio::test]
async fn tool_calls_fail_closed_without_a_gateway() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let provider = Arc::new(MockProvider::from_fn(|_| {
        Box::pin(async {
            Ok(ModelResponse {
                output: ModelOutput::ToolCalls(vec![ToolCallRequest {
                    id: "call_1".into(),
                    name: "search".into(),
                    arguments_json: "{}".into(),
                }]),
                usage: TokenUsage {
                    input_tokens: 1,
                    output_tokens: 1,
                    cached_tokens: 0,
                    reasoning_tokens: 0,
                },
                provider_request_id: None,
            })
        })
    }));
    let runtime = runtime(
        db.clone(),
        provider,
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let outcome = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "搜索一下".into(),
            on_delta: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Failed);
    assert!(outcome.assistant_message.is_none());
    let error = outcome.run.error_json.unwrap();
    assert!(error.contains("TOOL_ERROR"));
    let model_status: String =
        sqlx::query_scalar("SELECT status FROM model_requests WHERE agent_run_id = ?1")
            .bind(outcome.run.id.to_string())
            .fetch_one(db.read_pool())
            .await
            .unwrap();
    assert_eq!(model_status, "succeeded");
    shutdown(db, path).await;
}

#[tokio::test]
async fn token_budget_stops_before_the_provider_is_called() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let provider = Arc::new(MockProvider::echo());
    let mut limits = config();
    limits.max_run_tokens = 8;
    limits.output_reserve_tokens = 1_024;
    let runtime = runtime(
        db.clone(),
        provider.clone(),
        Arc::new(personal_agent_common::SystemClock),
        limits,
    );
    let outcome = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "这条消息会超出 Token 预算".into(),
            on_delta: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Failed);
    assert!(outcome.run.error_json.unwrap().contains("BUDGET_EXCEEDED"));
    assert!(provider.calls().is_empty());
    shutdown(db, path).await;
}

#[tokio::test]
async fn global_cost_limit_rejects_before_writing_a_message() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    db.write(move |mut conn| async move {
        let result = sqlx::query(
            "INSERT INTO usage_ledger (
                id, agent_id, usage_type, quantity, unit, cost_microunits, currency, created_at
            ) VALUES (?1, ?2, 'model_cost', 5, 'microunit', 5, 'USD', ?3)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(agent_id.to_string())
        .bind(1_705_276_800_000_i64)
        .execute(&mut conn)
        .await
        .map(|_| ())
        .map_err(personal_agent_database::DbError::from);
        (conn, result)
    })
    .await
    .unwrap();
    let provider = Arc::new(MockProvider::echo());
    let mut limits = config();
    limits.global_daily_cost_limit = 1;
    let runtime = runtime(
        db.clone(),
        provider.clone(),
        Arc::new(ScriptClock {
            values: std::sync::Mutex::new(vec![1_705_276_800_000]),
        }),
        limits,
    );
    let error = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "不要调用模型".into(),
            on_delta: None,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), "BUDGET_EXCEEDED");
    assert!(provider.calls().is_empty());
    assert!(list_messages(&db, thread_id, 10, 0)
        .await
        .unwrap()
        .is_empty());
    shutdown(db, path).await;
}

#[tokio::test]
async fn disabled_agent_does_not_start_a_run() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    set_agent_status(&db, agent_id, AgentStatus::Disabled, now_ms())
        .await
        .unwrap();
    let provider = Arc::new(MockProvider::echo());
    let runtime = runtime(
        db.clone(),
        provider.clone(),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let error = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "你好".into(),
            on_delta: None,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), "CONFLICT");
    assert!(provider.calls().is_empty());
    assert!(list_runs(&db, Some(thread_id), 10, 0)
        .await
        .unwrap()
        .is_empty());
    shutdown(db, path).await;
}

#[tokio::test]
async fn per_agent_limit_rejects_a_second_overlapping_run() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let entered_for_provider = Arc::clone(&entered);
    let release_for_provider = Arc::clone(&release);
    let provider = Arc::new(MockProvider::from_fn(move |_| {
        let entered = Arc::clone(&entered_for_provider);
        let release = Arc::clone(&release_for_provider);
        Box::pin(async move {
            let notified = release.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            entered.notify_one();
            notified.await;
            text_response("ok")
        })
    }));
    let mut limits = config();
    limits.hard_limit = 8;
    limits.per_agent_limit = 1;
    let runtime = runtime(
        db.clone(),
        provider,
        Arc::new(personal_agent_common::SystemClock),
        limits,
    );
    let first = runtime.clone();
    let running = tokio::spawn(async move {
        first
            .handle_user_message(HandleMessage {
                thread_id,
                content: "第一个".into(),
                on_delta: None,
            })
            .await
    });
    entered.notified().await;
    let error = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "第二个".into(),
            on_delta: None,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), "OVERLOADED");
    release.notify_waiters();
    let outcome = running.await.unwrap().unwrap();
    assert_eq!(outcome.run.status, RunStatus::Succeeded);
    shutdown(db, path).await;
}

#[tokio::test]
async fn cancel_during_the_model_call_is_kept() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let entered_for_provider = Arc::clone(&entered);
    let release_for_provider = Arc::clone(&release);
    let provider = Arc::new(MockProvider::from_fn(move |_| {
        let entered = Arc::clone(&entered_for_provider);
        let release = Arc::clone(&release_for_provider);
        Box::pin(async move {
            let notified = release.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            entered.notify_one();
            notified.await;
            text_response("晚到的回答")
        })
    }));
    let runtime = runtime(
        db.clone(),
        provider,
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let first = runtime.clone();
    let running = tokio::spawn(async move {
        first
            .handle_user_message(HandleMessage {
                thread_id,
                content: "请取消".into(),
                on_delta: None,
            })
            .await
    });
    entered.notified().await;
    let run = list_runs(&db, Some(thread_id), 10, 0)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(run.status, RunStatus::Running);
    transition_run(
        &db,
        run.id,
        Transition {
            to: RunStatus::Cancelled,
            reason: "用户取消".into(),
            now_ms: now_ms(),
            wait_reason: None,
            error_json: None,
            result_json: None,
        },
    )
    .await
    .unwrap();
    release.notify_waiters();
    let outcome = running.await.unwrap().unwrap();
    assert_eq!(outcome.run.status, RunStatus::Cancelled);
    assert_eq!(outcome.assistant_message.unwrap().content, "晚到的回答");
    shutdown(db, path).await;
}

#[tokio::test]
async fn duration_budget_uses_the_clock_and_skips_the_provider() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let provider = Arc::new(MockProvider::echo());
    let mut limits = config();
    limits.max_run_duration_ms = 1_000;
    let runtime = runtime(
        db.clone(),
        provider.clone(),
        Arc::new(ScriptClock {
            values: std::sync::Mutex::new(vec![1_000_000, 1_003_000]),
        }),
        limits,
    );
    let outcome = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "超时".into(),
            on_delta: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Failed);
    assert!(outcome.run.error_json.unwrap().contains("BUDGET_EXCEEDED"));
    assert!(provider.calls().is_empty());
    shutdown(db, path).await;
}

#[tokio::test]
async fn context_omits_old_messages_but_keeps_the_latest() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 80).await;
    let thread_id = thread(&db, agent_id).await;
    let old = insert_message(
        &db,
        NewMessage {
            thread_id,
            agent_id,
            agent_run_id: None,
            role: "user".into(),
            message_type: "user".into(),
            content: "旧".repeat(400),
            content_json: None,
            source_type: "user".into(),
            source_id: None,
            status: "complete".into(),
            created_at: 1,
            completed_at: Some(1),
            title_if_empty: None,
        },
    )
    .await
    .unwrap();
    let provider = Arc::new(MockProvider::echo());
    let mut limits = config();
    limits.output_reserve_tokens = 8;
    let runtime = runtime(
        db.clone(),
        Arc::clone(&provider),
        Arc::new(personal_agent_common::SystemClock),
        limits,
    );
    let outcome = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "最新问题".into(),
            on_delta: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Succeeded);
    let manifest: String = sqlx::query_scalar(
        "SELECT context_manifest_json FROM context_snapshots WHERE agent_run_id = ?1",
    )
    .bind(outcome.run.id.to_string())
    .fetch_one(db.read_pool())
    .await
    .unwrap();
    assert!(manifest.contains(&old.id.to_string()));
    assert!(manifest.contains("omitted_message_ids"));
    assert!(manifest.contains(&outcome.user_message.id.to_string()));
    let seen = provider.calls();
    let rendered = seen[0]
        .messages
        .iter()
        .map(|message| message.content.clone())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(rendered.contains("最新问题"));
    assert!(!rendered.contains(&"旧".repeat(20)));
    shutdown(db, path).await;
}

#[tokio::test]
async fn provider_error_with_a_response_is_a_confirmed_failure() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let provider = Arc::new(MockProvider::from_fn(|_| {
        Box::pin(async {
            Err(ModelError::BadRequest {
                message: "参数无效".into(),
            })
        })
    }));
    let runtime = runtime(
        db.clone(),
        provider,
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let outcome = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "坏请求".into(),
            on_delta: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Failed);
    assert_ne!(outcome.run.status, RunStatus::Unknown);
    let model_status: String =
        sqlx::query_scalar("SELECT status FROM model_requests WHERE agent_run_id = ?1")
            .bind(outcome.run.id.to_string())
            .fetch_one(db.read_pool())
            .await
            .unwrap();
    assert_eq!(model_status, "failed");
    shutdown(db, path).await;
}
