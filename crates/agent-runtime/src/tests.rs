use std::path::{Path, PathBuf};
use std::sync::Arc;

use sqlx::Row;

use personal_agent_common::{
    hmac_sha256_hex, now_ms, sha256_hex, AgentStatus, AppError, Clock, RunStatus, Uuid, WaitReason,
};
use personal_agent_database::repo::{
    append_memory_for_viewer, create_task, ensure_builtin_tools, ensure_defaults, get_agent,
    get_model_profile_by_name, get_run, get_worker, get_worker_job, grant_memory, insert_agent,
    insert_message, insert_model_request, insert_run, insert_snapshot, insert_thread, insert_tool,
    latest_snapshot, list_agent_messages, list_jobs_for_worker, list_messages, list_reflections,
    list_running_tasks, list_runs, list_runs_for_task, list_threads, list_tool_calls,
    list_visible_memories, recover_incomplete_runs, reserve_reflection, save_memory,
    set_agent_status, set_memory_status, transition_run, transition_step, transition_task,
    MemoryViewer, NewAgent, NewMemory, NewMessage, NewModelRequest, NewReflection, NewRun,
    NewSnapshot, NewTask, NewTaskStep, NewThread, NewTool, SeedDefaults, Transition,
    DEFAULT_PROFILE_NAME, DEFAULT_ROUTER_PROMPT,
};
use personal_agent_database::{Database, DatabaseSettings};
use personal_agent_model::{
    MockProvider, ModelError, ModelOutput, ModelResponse, TokenUsage, ToolCallRequest,
};
use tokio::sync::Notify;

use crate::{
    AgentRuntime, DelegationSpec, EventSpec, HandleMessage, RuntimeConfig, ScheduleSpec,
    SubscriptionSpec, TaskSpec, TaskStepSpec, TriggerSpec, WebhookRequest, WorkerHello,
};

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
        batch_size: 32,
        batch_interval_ms: 0,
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
            task_id: None,
            task_step_id: None,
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
            task_id: None,
            task_step_id: None,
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
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Failed);
    assert!(outcome.assistant_message.is_none());
    let error = outcome.run.error_json.unwrap();
    assert!(error.contains("TOOL_ERROR"));
    let calls = list_tool_calls(&db, outcome.run.id).await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].status, "failed");
    assert!(calls[0].result_json.is_none());
    assert!(calls[0].started_at.is_none());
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
            task_id: None,
            task_step_id: None,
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
            task_id: None,
            task_step_id: None,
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
            task_id: None,
            task_step_id: None,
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
                task_id: None,
                task_step_id: None,
            })
            .await
    });
    entered.notified().await;
    let error = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "第二个".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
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
                task_id: None,
                task_step_id: None,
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
            task_id: None,
            task_step_id: None,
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
            task_id: None,
            task_step_id: None,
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
            task_id: None,
            task_step_id: None,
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

fn tool_schema() -> (String, String) {
    (
        r#"{"type":"object","additionalProperties":false,"required":["text"],"properties":{"text":{"type":"string"}}}"#.into(),
        r#"{"type":"object","additionalProperties":false,"required":["n"],"properties":{"n":{"type":"integer"}}}"#.into(),
    )
}

async fn define_tool(db: &Database, name: &str, policy: &str, idempotency: &str, timeout_ms: i64) {
    let (input, output) = tool_schema();
    insert_tool(
        db,
        NewTool {
            name: name.into(),
            description: "测试工具".into(),
            execution_location: "cloud".into(),
            input_schema_json: input,
            output_schema_json: output,
            permission_policy: policy.into(),
            timeout_ms,
            idempotency: idempotency.into(),
            now_ms: 1,
        },
    )
    .await
    .unwrap();
}

fn scripted_tool(name: &'static str) -> Arc<MockProvider> {
    Arc::new(MockProvider::from_fn(move |request| {
        let last_user = request
            .messages
            .iter()
            .rposition(|message| message.role == "user");
        let has_tool_after = last_user
            .map(|index| {
                request.messages[index + 1..]
                    .iter()
                    .any(|message| message.role == "tool")
            })
            .unwrap_or(false);
        Box::pin(async move {
            if has_tool_after {
                return text_response("tool-ok");
            }
            Ok(ModelResponse {
                output: ModelOutput::ToolCalls(vec![ToolCallRequest {
                    id: "call".into(),
                    name: name.into(),
                    arguments_json: r#"{"text":"same"}"#.into(),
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
    }))
}

#[tokio::test]
async fn echo_tool_result_is_sent_back_to_the_model() {
    let (db, path) = setup().await;
    ensure_builtin_tools(&db, 1, "auto").await.unwrap();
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
            content: "/tool echo 你好".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Succeeded);
    let assistant = outcome.assistant_message.unwrap().content;
    assert!(assistant.contains("tool-ok:"));
    assert!(assistant.contains("你好"));
    assert_eq!(provider.calls().len(), 2);
    let calls = list_tool_calls(&db, outcome.run.id).await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].tool_name, "echo");
    assert_eq!(calls[0].status, "succeeded");
    assert_eq!(calls[0].result_json.as_deref(), Some(r#"{"text":"你好"}"#));
    shutdown(db, path).await;
}

#[tokio::test]
async fn invalid_tool_arguments_do_not_execute() {
    let (db, path) = setup().await;
    ensure_builtin_tools(&db, 1, "auto").await.unwrap();
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let provider = Arc::new(MockProvider::from_fn(|_| {
        Box::pin(async {
            Ok(ModelResponse {
                output: ModelOutput::ToolCalls(vec![ToolCallRequest {
                    id: "bad".into(),
                    name: "echo".into(),
                    arguments_json: r#"{"text":1}"#.into(),
                }]),
                usage: TokenUsage::default(),
                provider_request_id: None,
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
            content: "参数错误".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Failed);
    assert!(outcome.run.error_json.unwrap().contains("VALIDATION_ERROR"));
    assert_eq!(provider.calls().len(), 1);
    let calls = list_tool_calls(&db, outcome.run.id).await.unwrap();
    assert_eq!(calls[0].status, "failed");
    assert!(calls[0].result_json.is_none());
    assert!(calls[0].started_at.is_none());
    shutdown(db, path).await;
}

#[tokio::test]
async fn deny_policy_does_not_call_the_handler() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    define_tool(&db, "blocked", "deny", "idempotent", 1_000).await;
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let runtime = runtime(
        db.clone(),
        scripted_tool("blocked"),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let hits_for_handler = Arc::clone(&hits);
    runtime.register_tool_handler("blocked", move |_| {
        hits_for_handler.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async { Ok(serde_json::json!({ "n": 1 })) }
    });
    let outcome = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "不要执行".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Failed);
    assert!(outcome.run.error_json.unwrap().contains("PERMISSION_ERROR"));
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    let calls = list_tool_calls(&db, outcome.run.id).await.unwrap();
    assert_eq!(calls[0].status, "failed");
    shutdown(db, path).await;
}

#[tokio::test]
async fn approval_policy_waits_without_executing() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    define_tool(&db, "needs_approval", "approval", "non_idempotent", 1_000).await;
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let runtime = runtime(
        db.clone(),
        scripted_tool("needs_approval"),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let hits_for_handler = Arc::clone(&hits);
    runtime.register_tool_handler("needs_approval", move |_| {
        hits_for_handler.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async { Ok(serde_json::json!({ "n": 1 })) }
    });
    let outcome = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "请审批".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Waiting);
    assert_eq!(outcome.run.wait_reason, Some(WaitReason::Approval));
    assert!(outcome.assistant_message.is_none());
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    let calls = list_tool_calls(&db, outcome.run.id).await.unwrap();
    assert_eq!(calls[0].status, "awaiting_approval");
    let approval_status: String =
        sqlx::query_scalar("SELECT status FROM approvals WHERE agent_run_id = ?1")
            .bind(outcome.run.id.to_string())
            .fetch_one(db.read_pool())
            .await
            .unwrap();
    assert_eq!(approval_status, "pending");
    shutdown(db, path).await;
}

async fn approval_row(db: &Database, run_id: Uuid) -> (Uuid, String, String) {
    let row = sqlx::query("SELECT id, payload_hash, status FROM approvals WHERE agent_run_id = ?1")
        .bind(run_id.to_string())
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    let id: String = row.try_get("id").unwrap();
    let hash: String = row.try_get("payload_hash").unwrap();
    let status: String = row.try_get("status").unwrap();
    (Uuid::parse_str(&id).unwrap(), hash, status)
}

#[tokio::test]
async fn approving_matching_hash_executes_and_continues() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    define_tool(&db, "needs_approval", "approval", "non_idempotent", 1_000).await;
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let runtime = runtime(
        db.clone(),
        scripted_tool("needs_approval"),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let hits_for_handler = Arc::clone(&hits);
    runtime.register_tool_handler("needs_approval", move |_| {
        hits_for_handler.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async { Ok(serde_json::json!({ "n": 1 })) }
    });
    let waiting = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "请审批".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    let (approval_id, payload_hash, status) = approval_row(&db, waiting.run.id).await;
    assert_eq!(status, "pending");
    let mismatch = runtime
        .decide_approval(
            approval_id,
            "approve",
            "wrong",
            "摘要不对",
            "local-operator",
        )
        .await
        .unwrap_err();
    assert!(
        matches!(mismatch, AppError::Validation { .. }),
        "{mismatch}"
    );
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(approval_row(&db, waiting.run.id).await.2, "pending");

    let outcome = runtime
        .decide_approval(
            approval_id,
            "approve",
            &payload_hash,
            "同意",
            "local-operator",
        )
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Succeeded);
    assert_eq!(outcome.assistant_message.unwrap().content, "tool-ok");
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    let calls = list_tool_calls(&db, outcome.run.id).await.unwrap();
    assert_eq!(calls[0].status, "succeeded");
    assert_eq!(calls[0].result_json.as_deref(), Some(r#"{"n":1}"#));
    let consumed: Option<i64> =
        sqlx::query_scalar("SELECT consumed_at FROM approvals WHERE id = ?1")
            .bind(approval_id.to_string())
            .fetch_one(db.read_pool())
            .await
            .unwrap();
    assert!(consumed.is_some());
    let again = runtime
        .decide_approval(
            approval_id,
            "approve",
            &payload_hash,
            "再来一次",
            "local-operator",
        )
        .await
        .unwrap_err();
    assert!(matches!(again, AppError::Conflict { .. }), "{again}");
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    shutdown(db, path).await;
}

#[tokio::test]
async fn rejecting_or_expiring_an_approval_does_not_execute() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    define_tool(&db, "needs_approval", "approval", "non_idempotent", 1_000).await;
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let runtime = runtime(
        db.clone(),
        scripted_tool("needs_approval"),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let hits_for_handler = Arc::clone(&hits);
    runtime.register_tool_handler("needs_approval", move |_| {
        hits_for_handler.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async { Ok(serde_json::json!({ "n": 1 })) }
    });
    let waiting = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "请拒绝".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    let (approval_id, payload_hash, _) = approval_row(&db, waiting.run.id).await;
    let rejected = runtime
        .decide_approval(
            approval_id,
            "reject",
            &payload_hash,
            "不同意",
            "local-operator",
        )
        .await
        .unwrap();
    assert_eq!(rejected.run.status, RunStatus::Failed);
    assert!(rejected
        .run
        .error_json
        .unwrap()
        .contains("APPROVAL_REJECTED"));
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(approval_row(&db, waiting.run.id).await.2, "rejected");
    let calls = list_tool_calls(&db, rejected.run.id).await.unwrap();
    assert_eq!(calls[0].status, "failed");

    let thread_id = thread(&db, agent_id).await;
    let waiting = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "会过期".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    let (approval_id, payload_hash, _) = approval_row(&db, waiting.run.id).await;
    let id = approval_id.to_string();
    db.write(move |mut conn| async move {
        let result = sqlx::query("UPDATE approvals SET expires_at = 1 WHERE id = ?1")
            .bind(id)
            .execute(&mut conn)
            .await
            .map(|_| ())
            .map_err(personal_agent_database::DbError::from);
        (conn, result)
    })
    .await
    .unwrap();
    let expired = runtime
        .decide_approval(
            approval_id,
            "approve",
            &payload_hash,
            "太晚",
            "local-operator",
        )
        .await
        .unwrap();
    assert_eq!(expired.run.status, RunStatus::Failed);
    assert!(expired.run.error_json.unwrap().contains("APPROVAL_EXPIRED"));
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(approval_row(&db, waiting.run.id).await.2, "expired");
    shutdown(db, path).await;
}

#[tokio::test]
async fn approved_task_step_continues_until_the_task_succeeds() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    define_tool(&db, "needs_approval", "approval", "non_idempotent", 1_000).await;
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let provider = Arc::new(MockProvider::from_fn(|request| {
        let last_user = request
            .messages
            .iter()
            .rposition(|message| message.role == "user");
        let content = last_user
            .map(|index| request.messages[index].content.clone())
            .unwrap_or_default();
        let has_tool = last_user
            .map(|index| {
                request.messages[index + 1..]
                    .iter()
                    .any(|message| message.role == "tool")
            })
            .unwrap_or(false);
        Box::pin(async move {
            if content == "完成" {
                return text_response("echo: 完成");
            }
            if has_tool {
                return text_response("tool-ok");
            }
            Ok(ModelResponse {
                output: ModelOutput::ToolCalls(vec![ToolCallRequest {
                    id: "call".into(),
                    name: "needs_approval".into(),
                    arguments_json: r#"{"text":"same"}"#.into(),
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
    let runtime = task_runtime(db.clone(), provider);
    let hits_for_handler = Arc::clone(&hits);
    runtime.register_tool_handler("needs_approval", move |_| {
        hits_for_handler.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async { Ok(serde_json::json!({ "n": 1 })) }
    });
    let waiting = runtime
        .run_task(TaskSpec {
            title: "需要批准".into(),
            description: String::new(),
            assigned_agent_id: agent_id,
            failure_policy: "fail_fast".into(),
            idempotency_key: None,
            steps: vec![
                task_step("审批", "请审批", 0, vec![]),
                task_step("收尾", "完成", 0, vec![0]),
            ],
        })
        .await
        .unwrap();
    assert_eq!(waiting.task.status, RunStatus::Waiting);
    assert_eq!(waiting.steps[0].status, "waiting");
    assert_eq!(waiting.steps[1].status, "pending");
    let run = list_runs_for_task(&db, waiting.task.id)
        .await
        .unwrap()
        .remove(0);
    let (approval_id, payload_hash, _) = approval_row(&db, run.id).await;
    runtime
        .decide_approval(
            approval_id,
            "approve",
            &payload_hash,
            "继续任务",
            "local-operator",
        )
        .await
        .unwrap();
    let task = personal_agent_database::repo::get_task(&db, waiting.task.id)
        .await
        .unwrap();
    let steps = personal_agent_database::repo::list_steps(&db, waiting.task.id)
        .await
        .unwrap();
    assert_eq!(task.status, RunStatus::Succeeded);
    assert_eq!(steps[0].status, "succeeded");
    assert_eq!(steps[1].status, "succeeded");
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    shutdown(db, path).await;
}

#[tokio::test]
async fn tool_timeout_is_unknown_and_is_not_retried() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    define_tool(&db, "slow", "auto", "non_idempotent", 40).await;
    let provider = scripted_tool("slow");
    let runtime = runtime(
        db.clone(),
        provider.clone(),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    runtime.register_tool_handler("slow", |_| async {
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        Ok(serde_json::json!({ "n": 1 }))
    });
    let outcome = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "慢工具".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Unknown);
    assert_eq!(provider.calls().len(), 1);
    let calls = list_tool_calls(&db, outcome.run.id).await.unwrap();
    assert_eq!(calls[0].status, "unknown");
    assert!(calls[0]
        .error_json
        .as_deref()
        .unwrap()
        .contains("UNKNOWN_SIDE_EFFECT"));
    shutdown(db, path).await;
}

#[tokio::test]
async fn idempotent_tool_replays_a_previous_success() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    define_tool(&db, "count", "auto", "idempotent", 1_000).await;
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let runtime = runtime(
        db.clone(),
        scripted_tool("count"),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let hits_for_handler = Arc::clone(&hits);
    runtime.register_tool_handler("count", move |_| {
        hits_for_handler.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async { Ok(serde_json::json!({ "n": 1 })) }
    });
    let first = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "第一次".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    let second = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "第二次".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    assert_eq!(first.run.status, RunStatus::Succeeded);
    assert_eq!(second.run.status, RunStatus::Succeeded);
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    let first_call = list_tool_calls(&db, first.run.id).await.unwrap();
    let second_call = list_tool_calls(&db, second.run.id).await.unwrap();
    assert!(first_call[0].idempotency_key.is_some());
    assert!(second_call[0].idempotency_key.is_none());
    assert_eq!(first_call[0].result_json, second_call[0].result_json);
    shutdown(db, path).await;
}

#[tokio::test]
async fn tool_call_limit_stops_before_execution() {
    let (db, path) = setup().await;
    ensure_builtin_tools(&db, 1, "auto").await.unwrap();
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let provider = Arc::new(MockProvider::echo());
    let mut limits = config();
    limits.max_tool_calls = 0;
    let runtime = runtime(
        db.clone(),
        provider.clone(),
        Arc::new(personal_agent_common::SystemClock),
        limits,
    );
    let outcome = runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: "/tool echo 不会执行".into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap();
    assert_eq!(outcome.run.status, RunStatus::Failed);
    assert!(outcome.run.error_json.unwrap().contains("工具调用上限"));
    assert!(list_tool_calls(&db, outcome.run.id)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(provider.calls().len(), 1);
    shutdown(db, path).await;
}

#[tokio::test]
async fn cancel_during_a_read_only_tool_stops_the_handler() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    define_tool(&db, "pausable", "auto", "idempotent", 5_000).await;
    let entered = Arc::new(Notify::new());
    let entered_for_handler = Arc::clone(&entered);
    let runtime = runtime(
        db.clone(),
        scripted_tool("pausable"),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let release = Arc::new(Notify::new());
    let release_for_handler = Arc::clone(&release);
    runtime.register_tool_handler("pausable", move |_| {
        let entered = Arc::clone(&entered_for_handler);
        let release = Arc::clone(&release_for_handler);
        async move {
            let notified = release.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            entered.notify_one();
            notified.await;
            Ok(serde_json::json!({ "n": 1 }))
        }
    });
    let running = runtime.clone();
    let task = tokio::spawn(async move {
        running
            .handle_user_message(HandleMessage {
                thread_id,
                content: "取消工具".into(),
                on_delta: None,
                task_id: None,
                task_step_id: None,
            })
            .await
    });
    entered.notified().await;
    let run = list_runs(&db, Some(thread_id), 10, 0)
        .await
        .unwrap()
        .remove(0);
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
    let outcome = task.await.unwrap().unwrap();
    assert_eq!(outcome.run.status, RunStatus::Cancelled);
    let calls = list_tool_calls(&db, outcome.run.id).await.unwrap();
    assert_eq!(calls[0].status, "cancelled");
    shutdown(db, path).await;
}

fn task_step(name: &str, content: &str, max_retries: i64, depends_on: Vec<usize>) -> TaskStepSpec {
    TaskStepSpec {
        name: name.into(),
        content: content.into(),
        max_retries,
        depends_on,
    }
}

fn task_runtime(db: Database, provider: Arc<MockProvider>) -> AgentRuntime {
    runtime(
        db,
        provider,
        Arc::new(personal_agent_common::SystemClock),
        config(),
    )
}

#[tokio::test]
async fn dependent_steps_run_in_order_and_keep_history() {
    let (db, path) = setup().await;
    ensure_builtin_tools(&db, 1, "auto").await.unwrap();
    let agent_id = seed(&db, 32_000).await;
    let provider = Arc::new(MockProvider::echo());
    let runtime = task_runtime(db.clone(), provider.clone());
    let view = runtime
        .run_task(TaskSpec {
            title: "两步".into(),
            description: String::new(),
            assigned_agent_id: agent_id,
            failure_policy: "fail_fast".into(),
            idempotency_key: Some("dag".into()),
            steps: vec![
                task_step("工具", "/tool echo 任务", 0, vec![]),
                task_step("收尾", "收尾", 0, vec![0]),
            ],
        })
        .await
        .unwrap();
    assert!(!view.replayed);
    assert_eq!(view.task.status, RunStatus::Succeeded);
    assert_eq!(view.steps[0].status, "succeeded");
    assert_eq!(view.steps[1].status, "succeeded");
    assert!(view.steps[0]
        .result_json
        .as_deref()
        .unwrap()
        .contains("任务"));
    assert!(view.steps[1]
        .result_json
        .as_deref()
        .unwrap()
        .contains("echo: 收尾"));
    let runs = list_runs_for_task(&db, view.task.id).await.unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|run| run.trigger_type == "system"));
    assert_eq!(provider.calls().len(), 3);

    let again = runtime
        .run_task(TaskSpec {
            title: "两步".into(),
            description: String::new(),
            assigned_agent_id: agent_id,
            failure_policy: "fail_fast".into(),
            idempotency_key: Some("dag".into()),
            steps: vec![task_step("不会执行", "重复", 0, vec![])],
        })
        .await
        .unwrap();
    assert!(again.replayed);
    assert_eq!(again.task.id, view.task.id);
    assert_eq!(again.steps.len(), 2);
    assert_eq!(provider.calls().len(), 3);
    shutdown(db, path).await;
}

#[tokio::test]
async fn fail_fast_cancels_later_steps() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let provider = Arc::new(MockProvider::echo());
    let runtime = task_runtime(db.clone(), provider.clone());
    let view = runtime
        .run_task(TaskSpec {
            title: "失败即停".into(),
            description: String::new(),
            assigned_agent_id: agent_id,
            failure_policy: "fail_fast".into(),
            idempotency_key: None,
            steps: vec![
                task_step("坏工具", "/tool missing", 0, vec![]),
                task_step("后续", "不应该执行", 0, vec![0]),
            ],
        })
        .await
        .unwrap();
    assert_eq!(view.task.status, RunStatus::Failed);
    assert_eq!(view.steps[0].status, "failed");
    assert_eq!(view.steps[1].status, "cancelled");
    assert_eq!(provider.calls().len(), 1);
    shutdown(db, path).await;
}

#[tokio::test]
async fn continue_on_error_runs_an_independent_step_and_skips_blocked_ones() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let provider = Arc::new(MockProvider::echo());
    let runtime = task_runtime(db.clone(), provider.clone());
    let view = runtime
        .run_task(TaskSpec {
            title: "继续".into(),
            description: String::new(),
            assigned_agent_id: agent_id,
            failure_policy: "continue_on_error".into(),
            idempotency_key: None,
            steps: vec![
                task_step("坏工具", "/tool missing", 0, vec![]),
                task_step("独立", "继续", 0, vec![]),
                task_step("被挡住", "不会执行", 0, vec![0]),
            ],
        })
        .await
        .unwrap();
    assert_eq!(view.task.status, RunStatus::Failed);
    assert_eq!(view.steps[0].status, "failed");
    assert_eq!(view.steps[1].status, "succeeded");
    assert!(view.steps[1]
        .result_json
        .as_deref()
        .unwrap()
        .contains("echo: 继续"));
    assert_eq!(view.steps[2].status, "skipped");
    assert_eq!(provider.calls().len(), 2);
    shutdown(db, path).await;
}

#[tokio::test]
async fn retry_then_fail_retries_once_and_then_stops() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let provider = Arc::new(MockProvider::echo());
    let runtime = task_runtime(db.clone(), provider.clone());
    let view = runtime
        .run_task(TaskSpec {
            title: "重试".into(),
            description: String::new(),
            assigned_agent_id: agent_id,
            failure_policy: "retry_then_fail".into(),
            idempotency_key: None,
            steps: vec![task_step("坏工具", "/tool missing", 1, vec![])],
        })
        .await
        .unwrap();
    assert_eq!(view.task.status, RunStatus::Failed);
    assert_eq!(view.steps[0].status, "failed");
    assert_eq!(view.steps[0].retry_count, 1);
    assert_eq!(provider.calls().len(), 2);
    shutdown(db, path).await;
}

#[tokio::test]
async fn manual_recovery_waits_and_resume_runs_the_independent_step() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let provider = Arc::new(MockProvider::echo());
    let runtime = task_runtime(db.clone(), provider.clone());
    let waiting = runtime
        .run_task(TaskSpec {
            title: "人工恢复".into(),
            description: String::new(),
            assigned_agent_id: agent_id,
            failure_policy: "manual_recovery".into(),
            idempotency_key: None,
            steps: vec![
                task_step("坏工具", "/tool missing", 0, vec![]),
                task_step("独立", "后续", 0, vec![]),
            ],
        })
        .await
        .unwrap();
    assert_eq!(waiting.task.status, RunStatus::Waiting);
    assert_eq!(waiting.steps[0].status, "failed");
    assert_eq!(waiting.steps[1].status, "ready");
    assert_eq!(provider.calls().len(), 1);

    let resumed = runtime.resume_task(waiting.task.id).await.unwrap();
    assert_eq!(resumed.steps[1].status, "succeeded");
    assert!(resumed.steps[1]
        .result_json
        .as_deref()
        .unwrap()
        .contains("echo: 后续"));
    assert_eq!(resumed.task.status, RunStatus::Failed);
    assert_eq!(provider.calls().len(), 2);
    let rejected = runtime.resume_task(waiting.task.id).await.unwrap_err();
    assert!(matches!(rejected, AppError::Conflict { .. }), "{rejected}");
    shutdown(db, path).await;
}

#[tokio::test]
async fn cancel_during_a_task_step_keeps_the_task_cancelled() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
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
            text_response("晚到的任务回答")
        })
    }));
    let runtime = task_runtime(db.clone(), provider);
    let worker = runtime.clone();
    let running = tokio::spawn(async move {
        worker
            .run_task(TaskSpec {
                title: "可取消".into(),
                description: String::new(),
                assigned_agent_id: agent_id,
                failure_policy: "fail_fast".into(),
                idempotency_key: None,
                steps: vec![task_step("唯一", "请取消", 0, vec![])],
            })
            .await
    });
    entered.notified().await;
    let task_id = list_running_tasks(&db).await.unwrap()[0].id;
    runtime.cancel_task(task_id).await.unwrap();
    release.notify_one();
    let view = running.await.unwrap().unwrap();
    assert_eq!(view.task.status, RunStatus::Cancelled);
    assert_eq!(view.steps[0].status, "cancelled");
    // A drive transition racing the already durable cancellation can return
    // Conflict (for example promote_ready after cancel_unstarted). Once the
    // cancellation is authoritative, the drive result is the cancelled view.
    let after_cancel_conflict = runtime
        .finish_drive_result(
            task_id,
            Err(AppError::Conflict {
                message: "simulated transition conflict after cancel".into(),
            }),
        )
        .await
        .unwrap();
    assert_eq!(after_cancel_conflict.task.status, RunStatus::Cancelled);
    assert_eq!(after_cancel_conflict.steps[0].status, "cancelled");
    let cancellation = match runtime.task_cancellations.begin(task_id) {
        Ok(guard) => guard,
        Err(_) => panic!("no cancellation should be registered before the test"),
    };
    let mut waiting = tokio::spawn({
        let runtime = runtime.clone();
        async move {
            runtime
                .finish_drive_result(
                    task_id,
                    Err(AppError::Conflict {
                        message: "simulated conflict while cancellation is committing".into(),
                    }),
                )
                .await
        }
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), &mut waiting)
            .await
            .is_err(),
        "drive must wait while cancellation is being committed"
    );
    drop(cancellation);
    let waited = waiting.await.unwrap().unwrap();
    assert_eq!(waited.task.status, RunStatus::Cancelled);
    assert_eq!(waited.steps[0].status, "cancelled");
    let non_cancelled_error = runtime
        .finish_drive_result(
            Uuid::now_v7(),
            Err(AppError::Conflict {
                message: "missing task is not cancelled".into(),
            }),
        )
        .await;
    assert!(
        non_cancelled_error.is_err(),
        "a real error must not be swallowed"
    );
    shutdown(db, path).await;
}

#[tokio::test]
async fn recovering_an_unknown_step_does_not_continue_the_task() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let agent = get_agent(&db, agent_id).await.unwrap();
    let thread_id = thread(&db, agent_id).await;
    let created = create_task(
        &db,
        NewTask {
            title: "中断".into(),
            description: String::new(),
            failure_policy: "fail_fast".into(),
            assigned_agent_id: agent_id,
            idempotency_key: None,
            thread_id,
            now_ms: 1_700_000_000_000,
            steps: vec![NewTaskStep {
                name: "正在执行".into(),
                content: "不要继续".into(),
                max_retries: 1,
                depends_on: vec![],
            }],
        },
    )
    .await
    .unwrap();
    transition_task(
        &db,
        created.task.id,
        RunStatus::Pending,
        RunStatus::Running,
        1_700_000_000_001,
        None,
        None,
    )
    .await
    .unwrap();
    transition_step(
        &db,
        created.steps[0].id,
        "ready",
        "running",
        1_700_000_000_001,
        None,
        None,
        false,
    )
    .await
    .unwrap();
    let run = insert_run(
        &db,
        NewRun {
            agent_id,
            agent_version_id: agent.active_version_id,
            thread_id,
            task_id: Some(created.task.id),
            task_step_id: Some(created.steps[0].id),
            parent_run_id: None,
            fork_type: "normal".into(),
            trigger_type: "system".into(),
            input_json: Some(r#"{"content":"不要继续"}"#.into()),
            created_at: 1_700_000_000_002,
        },
    )
    .await
    .unwrap();
    transition_run(
        &db,
        run.id,
        Transition {
            to: RunStatus::Running,
            reason: "任务步骤已开始".into(),
            now_ms: 1_700_000_000_003,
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
            builder_version: "test".into(),
            prompt_hash: "a".into(),
            context_manifest_json: "{}".into(),
            model_parameters_json: "{}".into(),
            token_count: 1,
            content_hash: "b".into(),
            created_at: 1_700_000_000_004,
        },
    )
    .await
    .unwrap();
    insert_model_request(
        &db,
        NewModelRequest {
            agent_run_id: run.id,
            context_snapshot_id: snapshot.id,
            logical_call_id: Uuid::now_v7(),
            provider: "mock".into(),
            model: "mock-echo".into(),
            request_manifest_json: "{}".into(),
            created_at: 1_700_000_000_004,
        },
    )
    .await
    .unwrap();
    recover_incomplete_runs(&db, 1_700_000_000_005)
        .await
        .unwrap();
    let provider = Arc::new(MockProvider::echo());
    let runtime = task_runtime(db.clone(), provider.clone());
    let recovered = runtime.recover_tasks().await.unwrap();
    assert_eq!(recovered, vec![created.task.id]);
    let view = runtime
        .cancel_task(created.task.id)
        .await
        .expect_err("未知任务不能取消");
    assert!(matches!(view, AppError::Conflict { .. }), "{view}");
    let task = personal_agent_database::repo::get_task(&db, created.task.id)
        .await
        .unwrap();
    let steps = personal_agent_database::repo::list_steps(&db, created.task.id)
        .await
        .unwrap();
    assert_eq!(task.status, RunStatus::Unknown);
    assert_eq!(steps[0].status, "unknown");
    assert!(provider.calls().is_empty());
    shutdown(db, path).await;
}

async fn named_agent(db: &Database, name: &str, agent_type: &str) -> Uuid {
    let profile = get_model_profile_by_name(db, DEFAULT_PROFILE_NAME)
        .await
        .unwrap()
        .unwrap();
    insert_agent(
        db,
        NewAgent {
            name: name.into(),
            description: String::new(),
            agent_type: agent_type.into(),
            system_prompt: "只根据用户消息回答。".into(),
            model_profile_id: Some(profile.id),
            is_system: false,
            is_temporary: agent_type == "temporary",
            created_by: "test".into(),
            tool_permissions_json: "{}".into(),
            skill_bindings_json: "[]".into(),
            runtime_config_json: "{}".into(),
            budget_config_json: "{}".into(),
            now_ms: 1_700_000_000_000,
        },
    )
    .await
    .unwrap()
    .id
}

fn fixed_runtime(db: Database, provider: Arc<MockProvider>) -> AgentRuntime {
    runtime(
        db,
        provider,
        Arc::new(ScriptClock {
            values: std::sync::Mutex::new(vec![1_700_000_000_000]),
        }),
        config(),
    )
}

async fn say(runtime: &AgentRuntime, thread_id: Uuid, content: &str) -> crate::RunOutcome {
    runtime
        .handle_user_message(HandleMessage {
            thread_id,
            content: content.into(),
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
        .unwrap()
}

fn delegation(sender: Uuid, name: &str, instruction: &str, key: Option<&str>) -> DelegationSpec {
    DelegationSpec {
        sender_agent_id: sender,
        sender_run_id: None,
        agent_name: name.into(),
        instruction: instruction.into(),
        idempotency_key: key.map(str::to_string),
    }
}

fn request_text(request: &personal_agent_model::ModelRequest) -> String {
    request
        .messages
        .iter()
        .map(|message| message.content.as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn delegation_hides_the_other_thread_and_returns_only_the_reply() {
    let (db, path) = setup().await;
    let specialist = seed(&db, 32_000).await;
    ensure_builtin_tools(&db, 1, "auto").await.unwrap();
    let router = named_agent(&db, "总控", "router").await;
    let provider = Arc::new(MockProvider::echo());
    let runtime = fixed_runtime(db.clone(), provider.clone());
    let private_thread = thread(&db, specialist).await;
    say(&runtime, private_thread, "机密编号").await;
    let router_thread = thread(&db, router).await;
    let outcome = say(&runtime, router_thread, "/tool delegate 研究 公开问题").await;
    assert_eq!(outcome.run.status, RunStatus::Succeeded);
    let assistant = outcome.assistant_message.unwrap().content;
    assert!(assistant.contains("echo: 公开问题"), "{assistant}");
    assert!(!assistant.contains("机密编号"), "{assistant}");

    let private_messages = list_messages(&db, private_thread, 20, 0).await.unwrap();
    assert!(private_messages
        .iter()
        .any(|message| message.content.contains("机密编号")));
    assert!(private_messages
        .iter()
        .all(|message| !message.content.contains("公开问题")));

    let child_threads = list_threads(&db, Some(specialist), 20, 0).await.unwrap();
    let delegation_thread = child_threads
        .iter()
        .find(|item| item.id != private_thread)
        .expect("委派应使用新的私有对话");
    let child_messages = list_messages(&db, delegation_thread.id, 20, 0)
        .await
        .unwrap();
    let child_text = child_messages
        .iter()
        .map(|message| message.content.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(child_text.contains("公开问题"), "{child_text}");
    assert!(!child_text.contains("机密编号"), "{child_text}");
    let child_runs = list_runs(&db, Some(delegation_thread.id), 10, 0)
        .await
        .unwrap();
    assert_eq!(child_runs.len(), 1);
    assert_eq!(child_runs[0].fork_type, "delegation");
    assert_eq!(child_runs[0].trigger_type, "agent");
    assert_eq!(child_runs[0].parent_run_id, Some(outcome.run.id));

    for request in provider.calls() {
        let text = request_text(&request);
        if text.contains("公开问题") {
            assert!(!text.contains("机密编号"), "{text}");
        }
    }
    let bus = list_agent_messages(&db, router, 20, 0).await.unwrap();
    let bus_text = bus
        .iter()
        .map(|message| message.content.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(bus_text.contains("公开问题"), "{bus_text}");
    assert!(!bus_text.contains("机密编号"), "{bus_text}");
    shutdown(db, path).await;
}

#[tokio::test]
async fn delegation_rejects_self_router_temporary_and_nested_calls() {
    let (db, path) = setup().await;
    let specialist = seed(&db, 32_000).await;
    ensure_builtin_tools(&db, 1, "auto").await.unwrap();
    let router = named_agent(&db, "总控", "router").await;
    let other = named_agent(&db, "另一个", "specialist").await;
    let temporary = named_agent(&db, "临时", "temporary").await;
    let disabled = named_agent(&db, "停用", "specialist").await;
    set_agent_status(&db, disabled, AgentStatus::Disabled, 1_700_000_000_001)
        .await
        .unwrap();
    let provider = Arc::new(MockProvider::echo());
    let runtime = fixed_runtime(db.clone(), provider.clone());

    let temporary_err = runtime
        .delegate(delegation(temporary, "研究", "你好", None))
        .await
        .expect_err("临时 Agent 不能委派");
    assert!(
        temporary_err.to_string().contains("临时"),
        "{temporary_err}"
    );
    let self_err = runtime
        .delegate(delegation(router, "总控", "你好", None))
        .await
        .expect_err("不能委派给自己");
    assert!(self_err.to_string().contains("自己"), "{self_err}");
    let router_err = runtime
        .delegate(delegation(specialist, "总控", "你好", None))
        .await
        .expect_err("不能委派给 Router");
    assert!(router_err.to_string().contains("Router"), "{router_err}");
    let missing = runtime
        .delegate(delegation(router, "停用", "你好", None))
        .await
        .expect_err("停用的 Agent 不可用");
    assert!(matches!(missing, AppError::NotFound { .. }), "{missing}");
    assert!(provider.calls().is_empty());
    assert!(list_threads(&db, Some(other), 10, 0)
        .await
        .unwrap()
        .is_empty());

    let router_thread = thread(&db, router).await;
    let outcome = say(
        &runtime,
        router_thread,
        "/tool delegate 研究 /tool delegate 另一个 再问一次",
    )
    .await;
    assert_eq!(outcome.run.status, RunStatus::Failed);
    assert!(list_threads(&db, Some(other), 10, 0)
        .await
        .unwrap()
        .is_empty());
    assert!(
        provider.calls().iter().all(|request| {
            request
                .messages
                .iter()
                .filter(|message| message.role == "user")
                .all(|message| message.content != "再问一次")
        }),
        "嵌套委派不应把指令交给第三个 Agent"
    );
    assert_eq!(provider.calls().len(), 2);
    shutdown(db, path).await;
}

#[tokio::test]
async fn repeated_delegation_key_does_not_run_the_target_again() {
    let (db, path) = setup().await;
    seed(&db, 32_000).await;
    let router = named_agent(&db, "总控", "router").await;
    let provider = Arc::new(MockProvider::echo());
    let runtime = fixed_runtime(db.clone(), provider.clone());
    let first = runtime
        .delegate(delegation(router, "研究", "公开问题", Some("same-key")))
        .await
        .unwrap();
    assert!(!first.replayed);
    assert_eq!(
        first.receiver_run.as_ref().unwrap().status,
        RunStatus::Succeeded
    );
    assert_eq!(first.reply.as_ref().unwrap().content, "echo: 公开问题");
    let calls = provider.calls().len();
    let second = runtime
        .delegate(delegation(router, "研究", "公开问题", Some("same-key")))
        .await
        .unwrap();
    assert!(second.replayed);
    assert_eq!(
        second.receiver_run.as_ref().unwrap().id,
        first.receiver_run.as_ref().unwrap().id
    );
    assert_eq!(provider.calls().len(), calls);
    shutdown(db, path).await;
}

#[tokio::test]
async fn unknown_delegation_is_not_retried() {
    let (db, path) = setup().await;
    let specialist = seed(&db, 32_000).await;
    ensure_builtin_tools(&db, 1, "auto").await.unwrap();
    let router = named_agent(&db, "总控", "router").await;
    let provider = Arc::new(MockProvider::from_fn(|request| {
        let user = request
            .messages
            .iter()
            .rev()
            .find(|message| message.role == "user")
            .map(|message| message.content.clone())
            .unwrap_or_default();
        Box::pin(async move {
            if user == "丢失" {
                return Err(ModelError::ResponseLost {
                    message: "连接在发出请求后中断".into(),
                });
            }
            if let Some(rest) = user.strip_prefix("/tool delegate ") {
                let (name, instruction) = rest.split_once(' ').unwrap_or((rest, ""));
                return Ok(ModelResponse {
                    output: ModelOutput::ToolCalls(vec![ToolCallRequest {
                        id: "mock-tool".into(),
                        name: "delegate".into(),
                        arguments_json: serde_json::json!({
                            "agent_name": name,
                            "instruction": instruction,
                        })
                        .to_string(),
                    }]),
                    usage: TokenUsage {
                        input_tokens: 1,
                        output_tokens: 1,
                        cached_tokens: 0,
                        reasoning_tokens: 0,
                    },
                    provider_request_id: Some("mock".into()),
                });
            }
            text_response(&format!("echo: {user}"))
        })
    }));
    let runtime = fixed_runtime(db.clone(), provider.clone());
    let router_thread = thread(&db, router).await;
    let outcome = say(&runtime, router_thread, "/tool delegate 研究 丢失").await;
    assert_eq!(outcome.run.status, RunStatus::Unknown);
    assert_eq!(provider.calls().len(), 2);
    let threads = list_threads(&db, Some(specialist), 10, 0).await.unwrap();
    assert_eq!(threads.len(), 1);
    let child = list_runs(&db, Some(threads[0].id), 10, 0).await.unwrap();
    assert_eq!(child[0].status, RunStatus::Unknown);
    let bus = list_agent_messages(&db, router, 10, 0).await.unwrap();
    assert_eq!(bus.len(), 1);
    assert_eq!(bus[0].status, "pending");
    assert_eq!(bus[0].message_type, "delegation");
    shutdown(db, path).await;
}

fn memory_draft(owner: Uuid, title: &str, content: &str) -> NewMemory {
    NewMemory {
        owner_type: "agent".into(),
        owner_id: owner.to_string(),
        category: "fact".into(),
        title: title.into(),
        content: content.into(),
        importance: 2,
        source_type: "user".into(),
        source_ref: None,
        now_ms: 1_700_000_000_000,
    }
}

#[tokio::test]
async fn private_memory_is_injected_only_for_the_owner_until_granted() {
    let (db, path) = setup().await;
    let specialist = seed(&db, 32_000).await;
    let router = named_agent(&db, "总控", "router").await;
    save_memory(&db, memory_draft(specialist, "代号", "机密记忆编号"))
        .await
        .unwrap();
    let provider = Arc::new(MockProvider::echo());
    let runtime = fixed_runtime(db.clone(), provider.clone());
    let specialist_thread = thread(&db, specialist).await;
    say(&runtime, specialist_thread, "你好").await;
    assert!(request_text(&provider.calls()[0]).contains("机密记忆编号"));
    let router_thread = thread(&db, router).await;
    say(&runtime, router_thread, "你好").await;
    assert!(provider.calls()[1..]
        .iter()
        .all(|request| !request_text(request).contains("机密记忆编号")));
    let memory_id = list_visible_memories(
        &db,
        &MemoryViewer {
            agent_id: Some(specialist),
            user_id: None,
        },
        10,
    )
    .await
    .unwrap()[0]
        .id;
    grant_memory(&db, memory_id, "agent", &router.to_string(), "read", 20)
        .await
        .unwrap();
    say(&runtime, router_thread, "再次").await;
    assert!(request_text(provider.calls().last().unwrap()).contains("机密记忆编号"));
    set_memory_status(&db, memory_id, "archived", 21)
        .await
        .unwrap();
    say(&runtime, specialist_thread, "之后").await;
    assert!(!request_text(provider.calls().last().unwrap()).contains("机密记忆编号"));

    let user_thread = insert_thread(
        &db,
        NewThread {
            owner_agent_id: specialist,
            user_id: Some("u1".into()),
            title: String::new(),
            visibility: "private".into(),
            metadata_json: "{}".into(),
            now_ms: 1_700_000_000_000,
        },
    )
    .await
    .unwrap()
    .id;
    save_memory(
        &db,
        NewMemory {
            owner_type: "user".into(),
            owner_id: "u1".into(),
            category: "fact".into(),
            title: "暗号".into(),
            content: "用户暗号甲乙丙".into(),
            importance: 3,
            source_type: "user".into(),
            source_ref: None,
            now_ms: 30,
        },
    )
    .await
    .unwrap();
    say(&runtime, user_thread, "用户问题").await;
    assert!(request_text(provider.calls().last().unwrap()).contains("用户暗号甲乙丙"));
    say(&runtime, specialist_thread, "没有用户").await;
    assert!(!request_text(provider.calls().last().unwrap()).contains("用户暗号甲乙丙"));
    let denied = append_memory_for_viewer(
        &db,
        &MemoryViewer {
            agent_id: Some(router),
            user_id: None,
        },
        memory_id,
        "越权".into(),
        "agent".into(),
        None,
        40,
    )
    .await;
    assert!(denied.is_err());
    shutdown(db, path).await;
}

#[tokio::test]
async fn remember_tool_writes_agent_memory_without_exposing_it() {
    let (db, path) = setup().await;
    let specialist = seed(&db, 32_000).await;
    let other = named_agent(&db, "旁观", "specialist").await;
    ensure_builtin_tools(&db, 1, "auto").await.unwrap();
    let provider = Arc::new(MockProvider::echo());
    let runtime = fixed_runtime(db.clone(), provider.clone());
    let specialist_thread = thread(&db, specialist).await;
    let outcome = say(
        &runtime,
        specialist_thread,
        "/tool remember 喜好 喜欢喝红茶",
    )
    .await;
    assert_eq!(outcome.run.status, RunStatus::Succeeded);
    say(&runtime, specialist_thread, "还记得吗").await;
    assert!(request_text(provider.calls().last().unwrap()).contains("喜欢喝红茶"));
    let hidden = list_visible_memories(
        &db,
        &MemoryViewer {
            agent_id: Some(other),
            user_id: None,
        },
        10,
    )
    .await
    .unwrap();
    assert!(hidden.iter().all(|memory| memory.content != "喜欢喝红茶"));
    shutdown(db, path).await;
}

fn finding_provider() -> Arc<MockProvider> {
    Arc::new(MockProvider::from_fn(|request| {
        let user = request
            .messages
            .iter()
            .rev()
            .find(|message| message.role == "user")
            .map(|message| message.content.clone())
            .unwrap_or_default();
        Box::pin(async move {
            if user.contains("请只读反思") {
                return text_response(
                    r#"{"findings":[{"summary":"发现标记甲乙丙"}],"suggested_actions":[{"action":"保留"}]}"#,
                );
            }
            text_response(&format!("echo: {user}"))
        })
    }))
}

async fn parent_bodies(db: &Database, thread_id: Uuid) -> Vec<(String, String)> {
    list_messages(db, thread_id, 100, 0)
        .await
        .unwrap()
        .into_iter()
        .map(|message| (message.message_type, message.content))
        .collect()
}

#[tokio::test]
async fn reflection_keeps_the_parent_run_and_injects_only_after_accept() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let provider = finding_provider();
    let runtime = runtime(
        db.clone(),
        provider.clone(),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let parent = say(&runtime, thread_id, "你好").await;
    let before = parent_bodies(&db, thread_id).await;
    let parent_result = parent.run.result_json.clone();
    let view = runtime.reflect(parent.run.id, "final").await.unwrap();
    assert_eq!(view.reflection.status, "succeeded");
    assert_eq!(view.run.fork_type, "reflection");
    assert_eq!(view.run.trigger_type, "reflection");
    assert_eq!(view.run.parent_run_id, Some(parent.run.id));
    assert_ne!(view.run.thread_id, thread_id);
    assert_ne!(view.run.id, parent.run.id);
    assert_eq!(view.parent_run.status, RunStatus::Succeeded);
    assert_eq!(view.parent_run.result_json, parent_result);
    assert_eq!(parent_bodies(&db, thread_id).await, before);
    assert!(view.reflection.findings_json.contains("发现标记甲乙丙"));
    let reflection_messages = parent_bodies(&db, view.run.thread_id).await;
    assert!(reflection_messages
        .iter()
        .any(|(kind, content)| kind == "assistant" && content.contains("发现标记甲乙丙")));

    let rejected = runtime
        .review_reflection(view.reflection.id, "reject")
        .await
        .unwrap();
    assert_eq!(rejected.reflection.decision.as_deref(), Some("reject"));
    assert_eq!(parent_bodies(&db, thread_id).await, before);
    let again = runtime
        .review_reflection(view.reflection.id, "accept")
        .await
        .unwrap_err();
    assert!(matches!(again, AppError::Conflict { .. }));

    let second = runtime.reflect(parent.run.id, "final").await.unwrap();
    let accepted = runtime
        .review_reflection(second.reflection.id, "accept")
        .await
        .unwrap();
    assert_eq!(accepted.reflection.decision.as_deref(), Some("accept"));
    assert_eq!(accepted.parent_run.status, parent.run.status);
    assert_eq!(accepted.parent_run.result_json, parent_result);
    let after = parent_bodies(&db, thread_id).await;
    assert_eq!(&after[..before.len()], before.as_slice());
    assert_eq!(after.last().unwrap().0, "context_injection");
    assert!(after.last().unwrap().1.contains("发现标记甲乙丙"));
    say(&runtime, thread_id, "之后").await;
    assert!(request_text(provider.calls().last().unwrap()).contains("发现标记甲乙丙"));
    let reflection_after = parent_bodies(&db, view.run.thread_id).await;
    assert!(reflection_after
        .iter()
        .all(|(_, content)| !content.contains("之后")));
    let nested = runtime.reflect(view.run.id, "final").await.unwrap_err();
    assert!(matches!(nested, AppError::Validation { .. }));
    shutdown(db, path).await;
}

#[tokio::test]
async fn reflection_is_read_only_and_stale_when_the_base_moves() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let provider = Arc::new(MockProvider::from_fn(|request| {
        let user = request
            .messages
            .iter()
            .rev()
            .find(|message| message.role == "user")
            .map(|message| message.content.clone())
            .unwrap_or_default();
        Box::pin(async move {
            if user.contains("请只读反思") {
                return Ok(ModelResponse {
                    output: ModelOutput::ToolCalls(vec![ToolCallRequest {
                        id: "call-1".into(),
                        name: "echo".into(),
                        arguments_json: serde_json::json!({ "text": "不要执行" }).to_string(),
                    }]),
                    usage: TokenUsage::default(),
                    provider_request_id: Some("mock".into()),
                });
            }
            text_response(&format!("echo: {user}"))
        })
    }));
    let engine = crate::tests::runtime(
        db.clone(),
        provider.clone(),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    ensure_builtin_tools(&db, 1, "auto").await.unwrap();
    let called = std::sync::atomic::AtomicBool::new(false);
    let called = std::sync::Arc::new(called);
    let flag = called.clone();
    engine.register_tool_handler("echo", move |_| {
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
        async { Ok(serde_json::json!({ "text": "不应执行" })) }
    });
    let parent = say(&engine, thread_id, "你好").await;
    let before = parent_bodies(&db, thread_id).await;
    let readonly = engine.reflect(parent.run.id, "final").await.unwrap();
    assert_eq!(readonly.run.status, RunStatus::Failed);
    assert_eq!(readonly.reflection.status, "failed");
    assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
    assert!(list_tool_calls(&db, readonly.run.id)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(parent_bodies(&db, thread_id).await, before);

    let fresh = finding_provider();
    let engine = crate::tests::runtime(
        db.clone(),
        fresh.clone(),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let parent = say(&engine, thread_id, "第二句").await;
    let calls = fresh.calls().len();
    let parent_id = parent.run.id;
    db.write(move |mut conn| async move {
        let result = sqlx::query(
            "UPDATE agent_runs SET execution_revision = execution_revision + 1 WHERE id = ?1",
        )
        .bind(parent_id.to_string())
        .execute(&mut conn)
        .await
        .map(|_| ())
        .map_err(personal_agent_database::DbError::from);
        (conn, result)
    })
    .await
    .unwrap();
    let stale = engine.reflect(parent.run.id, "final").await.unwrap();
    assert_eq!(stale.reflection.status, "stale");
    assert_eq!(stale.run.status, RunStatus::Cancelled);
    assert_eq!(fresh.calls().len(), calls);
    assert_eq!(stale.parent_run.id, parent.run.id);
    let denied = engine
        .review_reflection(stale.reflection.id, "accept")
        .await
        .unwrap_err();
    assert!(matches!(denied, AppError::Conflict { .. }));
    shutdown(db, path).await;
}

#[tokio::test]
async fn reflection_budget_and_risk_policy_do_not_touch_a_plain_reply() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let provider = finding_provider();
    let engine = crate::tests::runtime(
        db.clone(),
        provider.clone(),
        Arc::new(personal_agent_common::SystemClock),
        RuntimeConfig {
            max_reflection_runs: 1,
            reflection_policy: "risk_based".into(),
            ..config()
        },
    );
    let plain = say(&engine, thread_id, "你好").await;
    engine.maybe_auto_reflect(&plain.run).await;
    assert!(list_reflections(&db, plain.run.id)
        .await
        .unwrap()
        .is_empty());
    engine.reflect(plain.run.id, "final").await.unwrap();
    let blocked = engine.reflect(plain.run.id, "final").await.unwrap_err();
    assert!(matches!(blocked, AppError::Budget { .. }));

    ensure_builtin_tools(&db, 1, "auto").await.unwrap();
    let tool_thread = thread(&db, agent_id).await;
    let tool_runtime = crate::tests::runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        RuntimeConfig {
            reflection_policy: "risk_based".into(),
            ..config()
        },
    );
    let tool_run = say(&tool_runtime, tool_thread, "/tool echo 风险").await;
    assert_eq!(tool_run.run.status, RunStatus::Succeeded);
    tool_runtime.maybe_auto_reflect(&tool_run.run).await;
    let reflections = list_reflections(&db, tool_run.run.id).await.unwrap();
    assert_eq!(reflections.len(), 1);
    assert_eq!(reflections[0].status, "succeeded");
    assert_eq!(
        personal_agent_database::repo::get_run(&db, tool_run.run.id)
            .await
            .unwrap()
            .status,
        RunStatus::Succeeded
    );

    let snapshot = latest_snapshot(&db, tool_run.run.id)
        .await
        .unwrap()
        .unwrap();
    let holder_thread = thread(&db, agent_id).await;
    let holder = insert_run(
        &db,
        NewRun {
            agent_id,
            agent_version_id: get_agent(&db, agent_id).await.unwrap().active_version_id,
            thread_id: holder_thread,
            task_id: None,
            task_step_id: None,
            parent_run_id: Some(tool_run.run.id),
            fork_type: "reflection".into(),
            trigger_type: "reflection".into(),
            input_json: Some("{}".into()),
            created_at: 1,
        },
    )
    .await
    .unwrap();
    transition_run(
        &db,
        holder.id,
        Transition {
            to: RunStatus::Running,
            reason: "测试中的平行反思".into(),
            now_ms: 1,
            wait_reason: None,
            error_json: None,
            result_json: None,
        },
    )
    .await
    .unwrap();
    reserve_reflection(
        &db,
        NewReflection {
            run_id: holder.id,
            parent_run_id: tool_run.run.id,
            base_revision: snapshot.revision,
            base_context_snapshot_id: snapshot.id,
            reflection_type: "final".into(),
            status: "running".into(),
            created_at: 1,
        },
        3,
        2,
    )
    .await
    .unwrap();
    let crowded = crate::tests::runtime(
        db.clone(),
        provider,
        Arc::new(personal_agent_common::SystemClock),
        RuntimeConfig {
            max_parallel_reflections: 1,
            ..config()
        },
    );
    let overloaded = crowded.reflect(tool_run.run.id, "final").await.unwrap_err();
    assert!(matches!(overloaded, AppError::Overloaded { .. }));
    shutdown(db, path).await;
}

fn event_runtime(db: Database) -> (AgentRuntime, Arc<MockProvider>) {
    let provider = Arc::new(MockProvider::echo());
    let engine = runtime(
        db,
        provider.clone(),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    (engine, provider)
}

async fn event_trigger(engine: &AgentRuntime, agent_id: Uuid, name: &str, policy: &str) {
    engine
        .create_trigger(TriggerSpec {
            name: name.into(),
            trigger_type: "event".into(),
            target_agent_id: agent_id,
            rule_json: serde_json::json!({
                "source_type": "webhook",
                "source_name": "demo",
                "event_type": "ping",
            })
            .to_string(),
            task_template_json: serde_json::json!({
                "content": "事件 {{event_type}} 来自 {{source_name}}",
            })
            .to_string(),
            approval_policy: policy.into(),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn event_is_stored_before_dispatch_and_replay_does_not_run_again() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let (engine, provider) = event_runtime(db.clone());
    event_trigger(&engine, agent_id, "ping", "none").await;
    let spec = EventSpec {
        source_type: "webhook".into(),
        source_name: "demo".into(),
        event_type: "ping".into(),
        external_event_id: Some("ext-1".into()),
        payload_json: r#"{"n":1}"#.into(),
    };
    let first = engine.ingest_event(spec.clone()).await.unwrap();
    assert!(!first.replayed);
    assert_eq!(first.event.status, "processed");
    assert_eq!(first.runs.len(), 1);
    assert_eq!(first.runs[0].trigger_type, "event");
    let messages = list_messages(&db, first.runs[0].thread_id, 20, 0)
        .await
        .unwrap();
    assert!(messages.iter().any(|message| {
        message.message_type == "event" && message.content.contains("事件 ping 来自 demo")
    }));
    assert_eq!(provider.calls().len(), 1);
    let outbox =
        personal_agent_database::repo::list_outbox_for_aggregate(&db, first.deliveries[0].id)
            .await
            .unwrap();
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].status, "delivered");

    let again = engine.ingest_event(spec).await.unwrap();
    assert!(again.replayed);
    assert_eq!(again.event.id, first.event.id);
    assert_eq!(again.runs.len(), 1);
    engine.dispatch_event(first.event.id).await.unwrap();
    assert_eq!(provider.calls().len(), 1);

    let duplicate_payload = EventSpec {
        source_type: "webhook".into(),
        source_name: "demo".into(),
        event_type: "ping".into(),
        external_event_id: None,
        payload_json: r#"{"same":true}"#.into(),
    };
    let hashed = engine
        .ingest_event(duplicate_payload.clone())
        .await
        .unwrap();
    let hashed_again = engine.ingest_event(duplicate_payload).await.unwrap();
    assert!(hashed_again.replayed);
    assert_eq!(hashed_again.event.id, hashed.event.id);
    assert_eq!(provider.calls().len(), 2);
    shutdown(db, path).await;
}

#[tokio::test]
async fn unmatched_and_approval_required_events_do_not_call_the_model() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let (engine, provider) = event_runtime(db.clone());
    let unmatched = engine
        .ingest_event(EventSpec {
            source_type: "webhook".into(),
            source_name: "demo".into(),
            event_type: "ping".into(),
            external_event_id: Some("none".into()),
            payload_json: "{}".into(),
        })
        .await
        .unwrap();
    assert_eq!(unmatched.event.status, "ignored");
    assert!(unmatched.deliveries.is_empty());
    assert!(provider.calls().is_empty());

    event_trigger(&engine, agent_id, "needs-approval", "required").await;
    let skipped = engine
        .ingest_event(EventSpec {
            source_type: "webhook".into(),
            source_name: "demo".into(),
            event_type: "ping".into(),
            external_event_id: Some("approval".into()),
            payload_json: "{}".into(),
        })
        .await
        .unwrap();
    assert_eq!(skipped.event.status, "processed");
    assert_eq!(skipped.deliveries.len(), 1);
    assert_eq!(skipped.deliveries[0].status, "skipped");
    assert!(skipped.runs.is_empty());
    assert!(provider.calls().is_empty());
    shutdown(db, path).await;
}

#[tokio::test]
async fn webhook_requires_sha256_prefix_and_rejects_bad_signatures_without_storing_the_event() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let (engine, provider) = event_runtime(db.clone());
    event_trigger(&engine, agent_id, "hook", "none").await;
    let secret_ref = format!("PA_TEST_WEBHOOK_{}", Uuid::now_v7().simple());
    unsafe { std::env::set_var(&secret_ref, "top-secret") };
    engine
        .create_subscription(SubscriptionSpec {
            provider: "webhook".into(),
            external_resource: "demo".into(),
            secret_ref: secret_ref.clone(),
            trigger_id: None,
        })
        .await
        .unwrap();
    let body = br#"{"hello":"world"}"#.to_vec();
    let valid_hex = hmac_sha256_hex(b"top-secret", &body);
    let malformed = [
        ("missing", None),
        ("empty", Some(String::new())),
        ("raw-hex", Some(valid_hex.clone())),
        ("wrong-prefix-case", Some(format!("SHA256={valid_hex}"))),
        ("leading-space", Some(format!(" sha256={valid_hex}"))),
        ("trailing-space", Some(format!("sha256={valid_hex} "))),
        ("short-digest", Some("sha256=abcd".into())),
    ];
    for (case, signature) in malformed {
        let rejected = engine
            .accept_webhook(WebhookRequest {
                source_name: "demo".into(),
                body: body.clone(),
                signature,
                event_type: Some("ping".into()),
                external_event_id: Some(format!("bad-{case}")),
                provider: "webhook".into(),
            })
            .await
            .unwrap_err();
        assert!(
            matches!(rejected, AppError::Permission { .. }),
            "{case}: {rejected}"
        );
        assert!(!rejected.to_string().contains("top-secret"), "{case}");
        assert!(rejected.to_string().contains(&secret_ref), "{case}");
    }
    let stored = personal_agent_database::repo::list_events_by_status(
        &db,
        &["received", "processing", "processed", "failed", "ignored"],
    )
    .await
    .unwrap();
    assert!(stored.iter().all(|event| !event
        .external_event_id
        .as_deref()
        .unwrap_or("")
        .starts_with("bad-")));

    let signature = format!("sha256={}", hmac_sha256_hex(b"top-secret", &body));
    let accepted = engine
        .accept_webhook(WebhookRequest {
            source_name: "demo".into(),
            body,
            signature: Some(signature),
            event_type: Some("ping".into()),
            external_event_id: Some("good".into()),
            provider: "webhook".into(),
        })
        .await
        .unwrap();
    assert!(!accepted.replayed);
    assert_eq!(accepted.event.external_event_id.as_deref(), Some("good"));
    assert_eq!(accepted.runs.len(), 1);
    assert_eq!(provider.calls().len(), 1);
    unsafe { std::env::remove_var(&secret_ref) };
    shutdown(db, path).await;
}

#[tokio::test]
async fn recover_dispatches_an_event_that_was_only_stored() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let (engine, provider) = event_runtime(db.clone());
    event_trigger(&engine, agent_id, "recover", "none").await;
    let payload = r#"{"recover":true}"#;
    personal_agent_database::repo::insert_event(
        &db,
        personal_agent_database::repo::NewEvent {
            source_type: "webhook".into(),
            source_name: "demo".into(),
            event_type: "ping".into(),
            external_event_id: Some("recover-1".into()),
            payload_json: payload.into(),
            payload_hash: sha256_hex(payload.as_bytes()),
            received_at: now_ms(),
            dedup_since_ms: None,
        },
    )
    .await
    .unwrap();
    assert!(provider.calls().is_empty());
    let recovered = engine.recover_events().await.unwrap();
    assert_eq!(recovered, 1);
    assert_eq!(provider.calls().len(), 1);
    let second = engine.recover_events().await.unwrap();
    assert_eq!(second, 0);
    assert_eq!(provider.calls().len(), 1);
    shutdown(db, path).await;
}

#[tokio::test]
async fn scheduler_respects_skip_fire_once_and_fire_all() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let (engine, provider) = event_runtime(db.clone());
    let past = now_ms() - 60_000;
    let skipped = engine
        .create_schedule(ScheduleSpec {
            name: "late-skip".into(),
            target_agent_id: agent_id,
            schedule_type: "once".into(),
            schedule_expression: past.to_string(),
            timezone: "UTC".into(),
            misfire_policy: "skip".into(),
            content: "不该执行".into(),
        })
        .await
        .unwrap();
    assert_eq!(engine.tick_schedules().await.unwrap(), 0);
    let skipped_rows = personal_agent_database::repo::list_occurrences(&db, skipped.job.id)
        .await
        .unwrap();
    assert_eq!(skipped_rows.len(), 1);
    assert_eq!(skipped_rows[0].1, "skipped");
    assert!(provider.calls().is_empty());

    let once = engine
        .create_schedule(ScheduleSpec {
            name: "late-once".into(),
            target_agent_id: agent_id,
            schedule_type: "once".into(),
            schedule_expression: past.to_string(),
            timezone: "UTC".into(),
            misfire_policy: "fire_once".into(),
            content: "调度到了".into(),
        })
        .await
        .unwrap();
    assert_eq!(engine.tick_schedules().await.unwrap(), 1);
    let once_rows = personal_agent_database::repo::list_occurrences(&db, once.job.id)
        .await
        .unwrap();
    assert_eq!(once_rows[0].1, "fired");

    let interval = engine
        .create_schedule(ScheduleSpec {
            name: "interval-all".into(),
            target_agent_id: agent_id,
            schedule_type: "interval".into(),
            schedule_expression: "60000".into(),
            timezone: "UTC".into(),
            misfire_policy: "fire_all".into(),
            content: "间隔全部".into(),
        })
        .await
        .unwrap();
    let now = now_ms();
    personal_agent_database::repo::update_scheduled_job(
        &db,
        interval.job.id,
        "active",
        Some(now - 150_000),
        None,
        now,
    )
    .await
    .unwrap();
    let fired = engine.tick_schedules().await.unwrap();
    assert!(fired >= 3, "fire_all 应补齐错过的间隔，实际 {fired}");
    let only_latest = engine
        .create_schedule(ScheduleSpec {
            name: "interval-once".into(),
            target_agent_id: agent_id,
            schedule_type: "interval".into(),
            schedule_expression: "60000".into(),
            timezone: "UTC".into(),
            misfire_policy: "fire_once".into(),
            content: "只补最近一次".into(),
        })
        .await
        .unwrap();
    let now = now_ms();
    personal_agent_database::repo::update_scheduled_job(
        &db,
        only_latest.job.id,
        "active",
        Some(now - 150_000),
        None,
        now,
    )
    .await
    .unwrap();
    assert_eq!(engine.tick_schedules().await.unwrap(), 1);
    assert!(provider.calls().len() >= 4);
    shutdown(db, path).await;
}

fn worker_message(thread_id: Uuid, content: &str) -> HandleMessage {
    HandleMessage {
        thread_id,
        content: content.into(),
        on_delta: None,
        task_id: None,
        task_step_id: None,
    }
}

fn worker_hello(pairing_code: &str, worker_id: &str, credential: &str) -> WorkerHello {
    WorkerHello {
        pairing_code: pairing_code.into(),
        worker_id: worker_id.into(),
        credential: credential.into(),
        name: "desk".into(),
        platform: "test".into(),
        version: "0".into(),
        capabilities: vec!["local_echo".into()],
    }
}

#[tokio::test]
async fn worker_pairing_defaults_to_one_hour_and_expired_codes_are_rejected() {
    let (db, _path) = setup().await;
    ensure_builtin_tools(&db, now_ms(), "auto").await.unwrap();
    let engine = runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let pairing = engine.create_worker_pairing("expired-desk").await.unwrap();
    assert_eq!(
        pairing.pairing.expires_at - pairing.pairing.created_at,
        3_600_000
    );
    let id = pairing.pairing.id;
    db.write(move |mut conn| async move {
        let result = sqlx::query("UPDATE worker_pairing_codes SET expires_at = 1 WHERE id = ?1")
            .bind(id.to_string())
            .execute(&mut conn)
            .await
            .map(|_| ())
            .map_err(personal_agent_database::DbError::from);
        (conn, result)
    })
    .await
    .unwrap();
    let error = engine
        .accept_worker_hello(worker_hello(&pairing.code, "", ""))
        .await
        .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("配对码"));
    assert!(!text.contains(&pairing.code));
    let workers: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM workers")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(workers, 0);
}

#[tokio::test]
async fn local_worker_runs_a_tool_then_replays_and_marks_a_started_job_unknown() {
    let (db, path) = setup().await;
    ensure_builtin_tools(&db, now_ms(), "auto").await.unwrap();
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let engine = runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let pairing = engine.create_worker_pairing("desk").await.unwrap();
    assert_eq!(
        pairing.pairing.expires_at - pairing.pairing.created_at,
        3_600_000
    );
    let invalid = engine
        .accept_worker_hello(worker_hello("not-a-code", "", ""))
        .await
        .unwrap_err();
    let invalid = invalid.to_string();
    assert!(invalid.contains("配对码"));
    assert!(!invalid.contains(&pairing.code));

    let session = engine
        .accept_worker_hello(worker_hello(&pairing.code, "", ""))
        .await
        .unwrap();
    assert!(!session.credential.is_empty());
    let reused = engine
        .accept_worker_hello(worker_hello(&pairing.code, "", ""))
        .await
        .unwrap_err()
        .to_string();
    assert!(!reused.contains(&pairing.code));
    assert!(!reused.contains(&session.credential));
    let bad_credential = engine
        .accept_worker_hello(worker_hello(
            "",
            &session.worker_id.to_string(),
            "wrong-token",
        ))
        .await
        .unwrap_err()
        .to_string();
    assert!(bad_credential.contains("凭据无效"));
    assert!(!bad_credential.contains("wrong-token"));
    assert!(!bad_credential.contains(&session.credential));

    let waiting = engine
        .handle_user_message(worker_message(thread_id, "/tool local_echo hello"))
        .await
        .unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    assert_eq!(waiting.run.wait_reason, Some(WaitReason::Worker));
    let jobs = engine.claim_worker_jobs(session.worker_id).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].tool_name, "local_echo");
    assert!(jobs[0].arguments_json.contains("hello"));
    engine
        .note_worker_job(session.worker_id, jobs[0].id, true)
        .await
        .unwrap();
    let done = engine
        .complete_worker_job(session.worker_id, jobs[0].id, r#"{"text":"hello"}"#)
        .await
        .unwrap();
    assert_eq!(done.run.status, RunStatus::Succeeded, "{done:?}");
    assert!(done.assistant_message.unwrap().content.contains("tool-ok"));

    let replayed = engine
        .handle_user_message(worker_message(thread_id, "/tool local_echo hello"))
        .await
        .unwrap();
    assert_eq!(replayed.run.status, RunStatus::Succeeded);
    assert_eq!(
        list_jobs_for_worker(&db, session.worker_id)
            .await
            .unwrap()
            .len(),
        1
    );

    let interrupted = engine
        .handle_user_message(worker_message(thread_id, "/tool local_echo other"))
        .await
        .unwrap();
    let claimed = engine.claim_worker_jobs(session.worker_id).await.unwrap();
    assert_eq!(claimed.len(), 1);
    engine
        .note_worker_job(session.worker_id, claimed[0].id, true)
        .await
        .unwrap();
    engine.worker_disconnected(session.worker_id).await.unwrap();
    let unknown = get_run(&db, interrupted.run.id).await.unwrap();
    assert_eq!(unknown.status, RunStatus::Unknown);
    let calls = list_tool_calls(&db, unknown.id).await.unwrap();
    assert_eq!(calls[0].status, "unknown");
    let job = get_worker_job(&db, claimed[0].id).await.unwrap();
    assert_eq!(job.status, "unknown");

    let back = engine
        .accept_worker_hello(worker_hello(
            "",
            &session.worker_id.to_string(),
            &session.credential,
        ))
        .await
        .unwrap();
    assert!(back.credential.is_empty());
    assert!(engine
        .claim_worker_jobs(back.worker_id)
        .await
        .unwrap()
        .is_empty());

    let queued = engine
        .handle_user_message(worker_message(thread_id, "/tool local_echo third"))
        .await
        .unwrap();
    assert_eq!(queued.run.status, RunStatus::Waiting);
    let fresh = engine.claim_worker_jobs(back.worker_id).await.unwrap();
    assert_eq!(fresh.len(), 1);
    engine.worker_disconnected(back.worker_id).await.unwrap();
    let still_waiting = get_run(&db, queued.run.id).await.unwrap();
    assert_eq!(still_waiting.status, RunStatus::Waiting);
    assert_eq!(
        get_worker_job(&db, fresh[0].id).await.unwrap().status,
        "queued"
    );
    let worker = get_worker(&db, back.worker_id).await.unwrap();
    assert_eq!(worker.status, "offline");
    shutdown(db, path).await;
}

#[tokio::test]
async fn cancel_run_waits_for_worker_exit_ack_before_marking_cancelled() {
    let (db, path) = setup().await;
    ensure_builtin_tools(&db, now_ms(), "auto").await.unwrap();
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let engine = runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let pairing = engine.create_worker_pairing("desk").await.unwrap();
    let session = engine
        .accept_worker_hello(worker_hello(&pairing.code, "", ""))
        .await
        .unwrap();
    let waiting = engine
        .handle_user_message(worker_message(thread_id, "/tool local_echo hi"))
        .await
        .unwrap();
    assert_eq!(waiting.run.status, RunStatus::Waiting);
    let claimed = engine.claim_worker_jobs(session.worker_id).await.unwrap();
    assert_eq!(claimed.len(), 1);
    engine
        .note_worker_job(session.worker_id, claimed[0].id, true)
        .await
        .unwrap();

    let cancelled = engine.cancel_run(waiting.run.id).await.unwrap();
    // 取消请求不是停止回执：Run、Job 与 tool_call 在 Worker 确认进程树退出前保持未终态。
    assert_eq!(cancelled.status, RunStatus::Waiting);
    assert_eq!(cancelled.wait_reason, Some(WaitReason::Worker));
    assert_eq!(
        get_worker_job(&db, claimed[0].id).await.unwrap().status,
        "running"
    );
    let calls = list_tool_calls(&db, waiting.run.id).await.unwrap();
    assert!(
        calls.iter().all(|call| call.status != "cancelled"),
        "取消请求不能提前伪报工具已停止: {calls:?}"
    );
    let cancellations = engine
        .cancelled_worker_jobs(session.worker_id)
        .await
        .unwrap();
    assert_eq!(cancellations.len(), 1);
    assert_eq!(cancellations[0].id, claimed[0].id);
    // 只有登记过取消请求后，Worker 的 JobCancelled 回执才能推进终态。
    engine
        .acknowledge_worker_cancel(session.worker_id, claimed[0].id)
        .await
        .unwrap();
    assert_eq!(
        get_worker_job(&db, claimed[0].id).await.unwrap().status,
        "cancelled"
    );
    assert_eq!(
        get_run(&db, waiting.run.id).await.unwrap().status,
        RunStatus::Cancelled
    );
    let calls = list_tool_calls(&db, waiting.run.id).await.unwrap();
    assert!(
        calls.iter().all(|call| call.status == "cancelled"),
        "{calls:?}"
    );
    engine
        .note_worker_job(session.worker_id, claimed[0].id, false)
        .await
        .unwrap();
    let late = engine
        .complete_worker_job(session.worker_id, claimed[0].id, r#"{"text":"late"}"#)
        .await
        .unwrap();
    assert_eq!(late.run.status, RunStatus::Cancelled);
    assert_eq!(
        get_worker_job(&db, claimed[0].id).await.unwrap().status,
        "cancelled"
    );
    shutdown(db, path).await;
}

#[tokio::test]
async fn stale_worker_heartbeat_marks_the_worker_offline() {
    let (db, path) = setup().await;
    let engine = runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        RuntimeConfig {
            worker_offline_timeout_ms: 1,
            ..config()
        },
    );
    let pairing = engine.create_worker_pairing("desk").await.unwrap();
    let session = engine
        .accept_worker_hello(worker_hello(&pairing.code, "", ""))
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert_eq!(engine.reconcile_workers().await.unwrap(), 1);
    assert_eq!(
        get_worker(&db, session.worker_id).await.unwrap().status,
        "offline"
    );
    let rejected = engine
        .worker_heartbeat(session.worker_id)
        .await
        .unwrap_err();
    assert!(
        matches!(rejected, AppError::Permission { .. }),
        "{rejected:?}"
    );
    assert_eq!(
        get_worker(&db, session.worker_id).await.unwrap().status,
        "offline"
    );
    shutdown(db, path).await;
}

#[tokio::test]
async fn stale_reconcile_waits_for_lifecycle_lock_and_rechecks_heartbeat() {
    let (db, path) = setup().await;
    let engine = runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        RuntimeConfig {
            worker_offline_timeout_ms: 1_000,
            ..config()
        },
    );
    let pairing = engine.create_worker_pairing("desk-race").await.unwrap();
    let session = engine
        .accept_worker_hello(worker_hello(&pairing.code, "", ""))
        .await
        .unwrap();
    let worker_id = session.worker_id;
    let stale_db = db.clone();
    stale_db
        .write(move |mut conn| async move {
            let result = sqlx::query("UPDATE workers SET last_seen_at = 1 WHERE id = ?1")
                .bind(worker_id.to_string())
                .execute(&mut conn)
                .await
                .map(|_| ())
                .map_err(personal_agent_database::DbError::from);
            (conn, result)
        })
        .await
        .unwrap();

    // Hold the same lifecycle mutex used by heartbeat/disconnect while a stale
    // list read has been taken and reconciliation is waiting to commit offline.
    let guard = engine.worker_lifecycle.lock().await;
    let reconciler = engine.clone();
    let task = tokio::spawn(async move { reconciler.reconcile_workers().await });
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    assert!(
        !task.is_finished(),
        "reconcile must wait for lifecycle lock"
    );
    let fresh_seen = personal_agent_common::now_ms();
    let fresh_db = db.clone();
    fresh_db
        .write(move |mut conn| async move {
            let result = sqlx::query("UPDATE workers SET last_seen_at = ?1 WHERE id = ?2")
                .bind(fresh_seen)
                .bind(worker_id.to_string())
                .execute(&mut conn)
                .await
                .map(|_| ())
                .map_err(personal_agent_database::DbError::from);
            (conn, result)
        })
        .await
        .unwrap();
    drop(guard);
    assert_eq!(task.await.unwrap().unwrap(), 0);
    let current = get_worker(&db, worker_id).await.unwrap();
    assert_eq!(current.status, "online");
    assert_eq!(current.last_seen_at, Some(fresh_seen));

    // Disconnect and a late heartbeat are serialized: the late heartbeat cannot
    // write last_seen_at over the committed offline row.
    engine.worker_disconnected(worker_id).await.unwrap();
    let late = engine.worker_heartbeat(worker_id).await.unwrap_err();
    assert!(matches!(late, AppError::Permission { .. }), "{late:?}");
    let current = get_worker(&db, worker_id).await.unwrap();
    assert_eq!(current.status, "offline");
    assert_eq!(current.last_seen_at, Some(fresh_seen));
    shutdown(db, path).await;
}

#[tokio::test]
async fn worker_claims_at_most_one_inflight_even_with_higher_configured_limit() {
    let (db, path) = setup().await;
    ensure_builtin_tools(&db, now_ms(), "auto").await.unwrap();
    let agent_id = seed(&db, 32_000).await;
    let first = thread(&db, agent_id).await;
    let second = thread(&db, agent_id).await;
    let engine = runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        RuntimeConfig {
            worker_jobs_limit: 16,
            ..config()
        },
    );
    let pairing = engine.create_worker_pairing("desk").await.unwrap();
    let session = engine
        .accept_worker_hello(worker_hello(&pairing.code, "", ""))
        .await
        .unwrap();
    assert_eq!(
        engine
            .handle_user_message(worker_message(first, "/tool local_echo one"))
            .await
            .unwrap()
            .run
            .status,
        RunStatus::Waiting
    );
    assert_eq!(
        engine
            .handle_user_message(worker_message(second, "/tool local_echo two"))
            .await
            .unwrap()
            .run
            .status,
        RunStatus::Waiting
    );
    let claimed = engine.claim_worker_jobs(session.worker_id).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert!(engine
        .claim_worker_jobs(session.worker_id)
        .await
        .unwrap()
        .is_empty());
    let queued: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM worker_jobs WHERE status = 'queued'")
            .fetch_one(db.read_pool())
            .await
            .unwrap();
    assert_eq!(queued, 1);
    engine
        .complete_worker_job(session.worker_id, claimed[0].id, r#"{"text":"one"}"#)
        .await
        .unwrap();
    let next = engine.claim_worker_jobs(session.worker_id).await.unwrap();
    assert_eq!(next.len(), 1);
    assert_ne!(next[0].id, claimed[0].id);
    engine
        .complete_worker_job(session.worker_id, next[0].id, r#"{"text":"two"}"#)
        .await
        .unwrap();
    shutdown(db, path).await;
}

#[tokio::test]
async fn worker_cancel_ack_without_request_is_rejected() {
    let (db, path) = setup().await;
    ensure_builtin_tools(&db, now_ms(), "auto").await.unwrap();
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let engine = runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let pairing = engine.create_worker_pairing("desk").await.unwrap();
    let session = engine
        .accept_worker_hello(worker_hello(&pairing.code, "", ""))
        .await
        .unwrap();
    let waiting = engine
        .handle_user_message(worker_message(thread_id, "/tool local_echo hi"))
        .await
        .unwrap();
    let claimed = engine.claim_worker_jobs(session.worker_id).await.unwrap();
    assert_eq!(claimed.len(), 1);
    engine
        .note_worker_job(session.worker_id, claimed[0].id, true)
        .await
        .unwrap();
    // 没有登记取消请求的 JobCancelled 只能是错误回执，不能把任务伪报成 cancelled。
    assert!(engine
        .acknowledge_worker_cancel(session.worker_id, claimed[0].id)
        .await
        .is_err());
    assert_eq!(
        get_worker_job(&db, claimed[0].id).await.unwrap().status,
        "running"
    );
    assert_eq!(
        get_run(&db, waiting.run.id).await.unwrap().status,
        RunStatus::Waiting
    );
    shutdown(db, path).await;
}

#[tokio::test]
async fn disconnect_with_pending_worker_cancel_settles_unknown_and_never_requeues() {
    let (db, path) = setup().await;
    ensure_builtin_tools(&db, now_ms(), "auto").await.unwrap();
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let engine = runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let pairing = engine.create_worker_pairing("desk").await.unwrap();
    let session = engine
        .accept_worker_hello(worker_hello(&pairing.code, "", ""))
        .await
        .unwrap();
    let waiting = engine
        .handle_user_message(worker_message(thread_id, "/tool local_echo hi"))
        .await
        .unwrap();
    let claimed = engine.claim_worker_jobs(session.worker_id).await.unwrap();
    assert_eq!(claimed.len(), 1);
    engine
        .note_worker_job(session.worker_id, claimed[0].id, true)
        .await
        .unwrap();
    assert_eq!(
        engine.cancel_run(waiting.run.id).await.unwrap().status,
        RunStatus::Waiting
    );
    engine.worker_disconnected(session.worker_id).await.unwrap();
    // 无法确认 Worker 已杀树时按 unknown 收口，不自动重派，也不接受迟到的取消确认。
    assert_eq!(
        get_worker_job(&db, claimed[0].id).await.unwrap().status,
        "unknown"
    );
    assert_eq!(
        get_run(&db, waiting.run.id).await.unwrap().status,
        RunStatus::Unknown
    );
    assert!(engine
        .acknowledge_worker_cancel(session.worker_id, claimed[0].id)
        .await
        .is_err());
    assert_eq!(
        get_worker_job(&db, claimed[0].id).await.unwrap().status,
        "unknown"
    );
    let queued: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM worker_jobs WHERE status = 'queued'")
            .fetch_one(db.read_pool())
            .await
            .unwrap();
    assert_eq!(queued, 0);
    shutdown(db, path).await;
}

#[tokio::test]
async fn each_worker_gets_its_own_single_inflight_slot() {
    let (db, path) = setup().await;
    ensure_builtin_tools(&db, now_ms(), "auto").await.unwrap();
    let agent_id = seed(&db, 32_000).await;
    let first = thread(&db, agent_id).await;
    let second = thread(&db, agent_id).await;
    let engine = runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        RuntimeConfig {
            worker_jobs_limit: 1,
            ..config()
        },
    );
    let pairing_a = engine.create_worker_pairing("desk-a").await.unwrap();
    let worker_a = engine
        .accept_worker_hello(worker_hello(&pairing_a.code, "", ""))
        .await
        .unwrap();
    let pairing_b = engine.create_worker_pairing("desk-b").await.unwrap();
    let worker_b = engine
        .accept_worker_hello(worker_hello(&pairing_b.code, "", ""))
        .await
        .unwrap();
    assert_eq!(
        engine
            .handle_user_message(worker_message(first, "/tool local_echo one"))
            .await
            .unwrap()
            .run
            .status,
        RunStatus::Waiting
    );
    assert_eq!(
        engine
            .handle_user_message(worker_message(second, "/tool local_echo two"))
            .await
            .unwrap()
            .run
            .status,
        RunStatus::Waiting
    );
    // A 的 in-flight 不能占掉 B 的名额；每个 Worker 各自最多一个。
    assert_eq!(
        engine
            .claim_worker_jobs(worker_a.worker_id)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        engine
            .claim_worker_jobs(worker_b.worker_id)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(engine
        .claim_worker_jobs(worker_a.worker_id)
        .await
        .unwrap()
        .is_empty());
    assert!(engine
        .claim_worker_jobs(worker_b.worker_id)
        .await
        .unwrap()
        .is_empty());
    shutdown(db, path).await;
}

#[tokio::test]
async fn rotating_a_worker_credential_revokes_the_old_hash_and_stores_no_plaintext() {
    let (db, path) = setup().await;
    let engine = runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let pairing = engine.create_worker_pairing("desk").await.unwrap();
    let session = engine
        .accept_worker_hello(worker_hello(&pairing.code, "", ""))
        .await
        .unwrap();
    let old = session.credential.clone();
    let rotated = engine
        .rotate_worker_credential(session.worker_id, "local-operator")
        .await
        .unwrap();
    assert_ne!(rotated, old);
    assert!(!engine
        .credential_still_active(session.worker_id, &sha256_hex(old.as_bytes()))
        .await
        .unwrap());
    assert!(engine
        .credential_still_active(session.worker_id, &sha256_hex(rotated.as_bytes()))
        .await
        .unwrap());
    let rejected = engine
        .accept_worker_hello(worker_hello("", &session.worker_id.to_string(), &old))
        .await
        .unwrap_err()
        .to_string();
    assert!(rejected.contains("凭据无效"));
    assert!(!rejected.contains(&old));
    assert!(!rejected.contains(&rotated));
    let back = engine
        .accept_worker_hello(worker_hello("", &session.worker_id.to_string(), &rotated))
        .await
        .unwrap();
    assert!(back.credential.is_empty());
    engine.revoke_worker(session.worker_id).await.unwrap();
    let blocked = engine
        .rotate_worker_credential(session.worker_id, "local-operator")
        .await
        .unwrap_err()
        .to_string();
    assert!(blocked.contains("停用"));
    assert!(!blocked.contains(&rotated));
    db.checkpoint().await.unwrap();
    db.close().await;
    let mut blob = std::fs::read(&path).unwrap_or_default();
    if let Ok(extra) = std::fs::read(format!("{}-wal", path.display())) {
        blob.extend(extra);
    }
    let text = String::from_utf8_lossy(&blob);
    assert!(!text.contains(&old));
    assert!(!text.contains(&rotated));
    assert!(!text.contains(&pairing.code));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
}

#[tokio::test]
async fn http_outbox_signs_a_loopback_delivery_and_does_not_retry_unknown() {
    let (db, path) = setup().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits_task = Arc::clone(&hits);
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut socket, _) = listener.accept().await.unwrap();
        hits_task.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut buf = vec![0u8; 4096];
        let _ = socket.read(&mut buf).await;
        let text = String::from_utf8_lossy(&buf);
        assert!(text.contains("x-personal-agent-signature: sha256="));
        let _ = socket
            .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
    });
    let engine = runtime(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        RuntimeConfig {
            http_allow_loopback: true,
            http_timeout_ms: 300,
            ..config()
        },
    );
    let blocked = engine
        .enqueue_http_delivery("http://10.1.1.1/hook", "", &serde_json::json!({"n": 1}))
        .await
        .unwrap_err();
    assert!(blocked.to_string().contains("不允许"));
    std::env::set_var("PA_HTTP_SIGNING_TEST", "signing-secret");
    let delivered = engine
        .enqueue_http_delivery(
            &format!("http://{addr}/hook"),
            "PA_HTTP_SIGNING_TEST",
            &serde_json::json!({"hello": "world"}),
        )
        .await
        .unwrap();
    assert_eq!(delivered.status, "delivered", "{delivered:?}");
    assert!(!delivered.payload_json.contains("signing-secret"));
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);

    let hang = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hang_addr = hang.local_addr().unwrap();
    let hang_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hang_hits_task = Arc::clone(&hang_hits);
    tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        loop {
            let Ok((mut socket, _)) = hang.accept().await else {
                break;
            };
            hang_hits_task.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut buf = vec![0u8; 1024];
            let _ = socket.read(&mut buf).await;
        }
    });
    let unknown = engine
        .enqueue_http_delivery(
            &format!("http://{hang_addr}/hook"),
            "",
            &serde_json::json!({"n": 2}),
        )
        .await
        .unwrap();
    assert_eq!(unknown.status, "failed", "{unknown:?}");
    assert!(unknown
        .last_error
        .as_deref()
        .unwrap_or("")
        .starts_with("unknown:"));
    engine.dispatch_outbox().await.unwrap();
    assert_eq!(hang_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    std::env::remove_var("PA_HTTP_SIGNING_TEST");
    shutdown(db, path).await;
}

#[tokio::test]
async fn context_checker_rejects_an_event_elevated_to_system_without_calling_the_model() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let thread_id = thread(&db, agent_id).await;
    let payload = "外部载荷不应成为系统提示甲乙丙丁";
    insert_message(
        &db,
        NewMessage {
            thread_id,
            agent_id,
            agent_run_id: None,
            role: "system".into(),
            message_type: "event".into(),
            content: payload.into(),
            content_json: None,
            source_type: "event".into(),
            source_id: None,
            status: "complete".into(),
            created_at: 20,
            completed_at: Some(20),
            title_if_empty: None,
        },
    )
    .await
    .unwrap();
    let provider = Arc::new(MockProvider::echo());
    let runtime = runtime(
        db.clone(),
        provider.clone(),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let outcome = say(&runtime, thread_id, "继续").await;
    assert_eq!(outcome.run.status, RunStatus::Failed);
    let error = outcome.run.error_json.unwrap_or_default();
    assert!(error.contains("上下文检查未通过"));
    assert!(!error.contains(payload));
    assert!(provider.calls().is_empty());
    shutdown(db, path).await;
}

#[tokio::test]
async fn reconciliation_dispatches_a_stored_event_once_and_leaves_unknown_alone() {
    let (db, path) = setup().await;
    let agent_id = seed(&db, 32_000).await;
    let (engine, provider) = event_runtime(db.clone());
    event_trigger(&engine, agent_id, "reconcile", "none").await;
    let payload = r#"{"reconcile":true}"#;
    personal_agent_database::repo::insert_event(
        &db,
        personal_agent_database::repo::NewEvent {
            source_type: "webhook".into(),
            source_name: "demo".into(),
            event_type: "ping".into(),
            external_event_id: Some("reconcile-1".into()),
            payload_json: payload.into(),
            payload_hash: sha256_hex(payload.as_bytes()),
            received_at: now_ms(),
            dedup_since_ms: None,
        },
    )
    .await
    .unwrap();
    let parked = personal_agent_database::repo::enqueue_outbox(
        &db,
        "http.delivery",
        "http",
        Uuid::now_v7(),
        r#"{"url":"http://example.test/hook","secret_ref":"","body":{}}"#,
        now_ms(),
    )
    .await
    .unwrap();
    personal_agent_database::repo::finish_outbox(
        &db,
        parked.id,
        "failed",
        None,
        Some("unknown: already sent".into()),
        now_ms(),
    )
    .await
    .unwrap();
    let report = engine.reconcile().await.unwrap();
    assert_eq!(provider.calls().len(), 1);
    assert!(report.events_recovered >= 1);
    assert!(report.unknown_left_alone >= 1);
    let again = engine.reconcile().await.unwrap();
    assert_eq!(provider.calls().len(), 1);
    assert_eq!(again.events_recovered, 0);
    let parked = personal_agent_database::repo::get_outbox(&db, parked.id)
        .await
        .unwrap();
    assert_eq!(parked.status, "failed");
    assert!(parked
        .last_error
        .unwrap_or_default()
        .starts_with("unknown:"));

    let thread_id = thread(&db, agent_id).await;
    let lost = Arc::new(MockProvider::from_fn(|_| {
        Box::pin(async {
            Err(ModelError::ResponseLost {
                message: "响应丢失".into(),
            })
        })
    }));
    let lost_runtime = runtime(
        db.clone(),
        lost.clone(),
        Arc::new(personal_agent_common::SystemClock),
        config(),
    );
    let outcome = say(&lost_runtime, thread_id, "外部操作").await;
    assert_eq!(outcome.run.status, RunStatus::Unknown);
    lost_runtime.reconcile().await.unwrap();
    assert_eq!(lost.calls().len(), 1);
    assert_eq!(
        get_run(&db, outcome.run.id).await.unwrap().status,
        RunStatus::Unknown
    );
    shutdown(db, path).await;
}
