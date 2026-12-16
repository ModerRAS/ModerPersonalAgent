//! 用户侧 HTTP API。未配置登录密码时只应绑定本机。

mod auth;

pub use auth::{AuthGate, Operator};

use std::convert::Infallible;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Extension, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use axum::middleware::Next;
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use futures::stream::{self, Stream};
use personal_agent_common::{now_ms, parse_id, AgentStatus, AppError, RunStatus, Uuid};
use personal_agent_database::repo::{
    append_memory, append_memory_for_viewer, archive_thread, get_agent, get_approval, get_artifact,
    get_memory, get_model_profile, get_model_profile_by_name, get_reflection, get_run,
    get_secret_ref, get_thread, grant_memory, insert_agent, insert_agent_version, insert_thread,
    latest_snapshot, list_agent_artifacts, list_agent_messages, list_agent_versions, list_agents,
    list_approvals, list_audits, list_messages, list_model_profiles, list_reflections, list_runs,
    list_secret_refs, list_threads, list_tool_calls, list_visible_memories, register_secret_ref,
    revoke_memory_grant, save_memory, search_visible_memories, set_agent_status, set_memory_status,
    share_artifact, transition_run, update_agent_profile, AgentMessageRecord, AgentProfilePatch,
    AgentRecord, AgentVersionRecord, ApprovalRecord, AuditQuery, MemoryGrantRecord, MemoryView,
    MemoryViewer, MemoryWrite, MessageRecord, ModelProfileRecord, NewAgent, NewAgentVersion,
    NewMemory, NewThread, ReflectionRecord, RunRecord, SnapshotRecord, ThreadRecord,
    ToolCallRecord, Transition,
};
use personal_agent_database::Database;
use personal_agent_runtime::{
    AgentRuntime, DelegationSpec, DelegationView, EventIngestView, EventSpec, HandleMessage,
    PairingView, ReconciliationReport, ReflectionView, RunOutcome, ScheduleSpec, ScheduleView,
    SubscriptionSpec, TaskSpec, TaskStepSpec, TaskView, TriggerSpec, WebhookRequest,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;

#[derive(Clone)]
pub struct AppState {
    pub db: Database,
    pub runtime: AgentRuntime,
    /// `None` 表示本机开放模式，审批决定者记为 `local-operator`。
    pub auth: Option<AuthGate>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(auth::console_page))
        .route("/console", get(auth::console_page))
        .route("/assets/*path", get(auth::web_asset))
        .route("/favicon.ico", get(|| async { StatusCode::NO_CONTENT }))
        .route(
            "/api/v1/session",
            get(auth::session_route)
                .post(auth::login_route)
                .delete(auth::logout_route),
        )
        .route("/api/v1/health", get(health))
        .route("/api/v1/ready", get(ready))
        .route("/api/v1/agents", get(list_agent_route).post(create_agent))
        .route(
            "/api/v1/agents/:id",
            get(get_agent_route).patch(patch_agent),
        )
        .route("/api/v1/agents/:id/enable", post(enable_agent))
        .route("/api/v1/agents/:id/disable", post(disable_agent))
        .route("/api/v1/agents/:id/archive", post(archive_agent))
        .route("/api/v1/agents/:id/delegations", post(delegate_agent))
        .route("/api/v1/agents/:id/messages", get(list_agent_message_route))
        .route("/api/v1/agents/:id/memories", get(list_agent_memory_route))
        .route(
            "/api/v1/agents/:id/artifacts",
            get(list_agent_artifact_route),
        )
        .route(
            "/api/v1/agents/:id/memories/:memory_id/versions",
            post(append_agent_memory_route),
        )
        .route("/api/v1/memories", post(create_memory_route))
        .route("/api/v1/memories/:id", get(get_memory_route))
        .route("/api/v1/memories/:id/versions", post(append_memory_route))
        .route("/api/v1/memories/:id/status", post(set_memory_status_route))
        .route("/api/v1/memories/:id/grants", post(grant_memory_route))
        .route(
            "/api/v1/memories/:id/grants/:grant_id",
            delete(revoke_memory_grant_route),
        )
        .route(
            "/api/v1/agents/:id/versions",
            get(list_versions).post(create_version),
        )
        .route("/api/v1/model-profiles", get(list_profiles))
        .route("/api/v1/model-profiles/:id", get(get_profile))
        .route(
            "/api/v1/threads",
            get(list_thread_route).post(create_thread),
        )
        .route("/api/v1/threads/:id", get(get_thread_route))
        .route("/api/v1/threads/:id/archive", post(archive_thread_route))
        .route(
            "/api/v1/threads/:id/messages",
            get(list_message_route).post(post_message),
        )
        .route("/api/v1/runs", get(list_run_route))
        .route("/api/v1/runs/:id", get(get_run_route))
        .route("/api/v1/runs/:id/cancel", post(cancel_run))
        .route("/api/v1/runs/:id/events", get(replay_run_events))
        .route("/api/v1/runs/:id/tool-calls", get(list_tool_call_route))
        .route("/api/v1/runs/:id/context", get(get_run_context_route))
        .route(
            "/api/v1/runs/:id/reflections",
            get(list_reflection_route).post(create_reflection_route),
        )
        .route("/api/v1/reflections/:id", get(get_reflection_route))
        .route(
            "/api/v1/reflections/:id/decide",
            post(decide_reflection_route),
        )
        .route(
            "/api/v1/tasks",
            get(list_task_route).post(create_task_route),
        )
        .route("/api/v1/tasks/:id", get(get_task_route))
        .route("/api/v1/tasks/:id/steps", get(list_task_step_route))
        .route("/api/v1/tasks/:id/cancel", post(cancel_task_route))
        .route("/api/v1/tasks/:id/resume", post(resume_task_route))
        .route("/api/v1/approvals", get(list_approval_route))
        .route("/api/v1/approvals/:id", get(get_approval_route))
        .route("/api/v1/approvals/:id/decide", post(decide_approval_route))
        .route(
            "/api/v1/triggers",
            get(list_trigger_route).post(create_trigger_route),
        )
        .route("/api/v1/events", post(create_event_route))
        .route("/api/v1/events/:id", get(get_event_route))
        .route("/api/v1/events/:id/deliveries", get(list_delivery_route))
        .route("/api/v1/subscriptions", post(create_subscription_route))
        .route("/api/v1/webhooks/:source_name", post(webhook_route))
        .route(
            "/api/v1/schedules",
            get(list_schedule_route).post(create_schedule_route),
        )
        .route("/api/v1/scheduler/tick", post(tick_schedule_route))
        .route("/api/v1/outbox/http", post(enqueue_http_route))
        .route("/api/v1/worker-pairings", post(create_pairing_route))
        .route("/api/v1/workers", get(list_worker_route))
        .route("/api/v1/workers/:id/revoke", post(revoke_worker_route))
        .route(
            "/api/v1/workers/:id/rotate-credential",
            post(rotate_worker_credential_route),
        )
        .route("/api/v1/artifacts/:id", get(get_artifact_route))
        .route("/api/v1/artifacts/:id/shares", post(share_artifact_route))
        .route(
            "/api/v1/secrets",
            get(list_secret_route).post(register_secret_route),
        )
        .route("/api/v1/secrets/:name", get(get_secret_route))
        .route("/api/v1/audit-logs", get(list_audit_route))
        .route("/api/v1/reconciliation", post(reconcile_route))
        .fallback(unknown_route)
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .layer(tower_http::trace::TraceLayer::new_for_http())
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            auth::guard,
        ))
        .layer(axum::middleware::from_fn(attach_request_id))
        .with_state(state)
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

async fn ready(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    state.db.ping().await.map_err(AppError::from)?;
    Ok(Json(json!({ "status": "ready" })))
}

async fn unknown_route() -> ApiError {
    AppError::NotFound {
        resource: "路径",
        id: String::new(),
    }
    .into()
}

#[derive(Debug, Deserialize)]
struct PageQuery {
    limit: Option<i64>,
    offset: Option<i64>,
    status: Option<String>,
    agent_id: Option<String>,
    thread_id: Option<String>,
}

fn page(query: &PageQuery) -> (i64, i64) {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let offset = query.offset.unwrap_or(0).max(0);
    (limit, offset)
}

async fn list_agent_route(
    State(state): State<AppState>,
    Query(query): Query<PageQuery>,
) -> Result<Json<Vec<AgentRecord>>, ApiError> {
    let status = match query.status.as_deref() {
        None => None,
        Some(value) => Some(
            AgentStatus::parse(value).ok_or_else(|| AppError::Validation {
                message: "status 只能是 active、disabled 或 archived".into(),
            })?,
        ),
    };
    let (limit, offset) = page(&query);
    Ok(Json(list_agents(&state.db, status, limit, offset).await?))
}

#[derive(Debug, Deserialize)]
struct CreateAgentBody {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default = "default_agent_type")]
    agent_type: String,
    system_prompt: String,
    model_profile_id: Option<String>,
    #[serde(default)]
    is_temporary: bool,
    #[serde(default = "empty_object")]
    tool_permissions_json: String,
    #[serde(default = "empty_array")]
    skill_bindings_json: String,
    #[serde(default = "empty_object")]
    runtime_config_json: String,
    #[serde(default = "empty_object")]
    budget_config_json: String,
}

fn default_agent_type() -> String {
    "specialist".into()
}

fn empty_object() -> String {
    "{}".into()
}

fn empty_array() -> String {
    "[]".into()
}

async fn create_agent(
    State(state): State<AppState>,
    Json(body): Json<CreateAgentBody>,
) -> Result<(StatusCode, Json<AgentRecord>), ApiError> {
    let profile_id = resolve_profile(&state, body.model_profile_id).await?;
    let agent = insert_agent(
        &state.db,
        NewAgent {
            name: body.name,
            description: body.description,
            agent_type: body.agent_type,
            system_prompt: body.system_prompt,
            model_profile_id: Some(profile_id),
            is_system: false,
            is_temporary: body.is_temporary,
            created_by: "user".into(),
            tool_permissions_json: body.tool_permissions_json,
            skill_bindings_json: body.skill_bindings_json,
            runtime_config_json: body.runtime_config_json,
            budget_config_json: body.budget_config_json,
            now_ms: now_ms(),
        },
    )
    .await?;
    Ok((StatusCode::CREATED, Json(agent)))
}

async fn resolve_profile(state: &AppState, raw: Option<String>) -> Result<Uuid, AppError> {
    match raw {
        Some(value) => {
            let id = parse_id(&value)?;
            let _ = get_model_profile(&state.db, id).await?;
            Ok(id)
        }
        None => get_model_profile_by_name(&state.db, "default")
            .await?
            .map(|profile| profile.id)
            .ok_or_else(|| AppError::Validation {
                message: "还没有名为 default 的模型配置".into(),
            }),
    }
}

async fn get_agent_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<AgentRecord>, ApiError> {
    Ok(Json(get_agent(&state.db, parse_id(&id)?).await?))
}

#[derive(Debug, Deserialize)]
struct PatchAgentBody {
    name: Option<String>,
    description: Option<String>,
}

async fn patch_agent(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<PatchAgentBody>,
) -> Result<Json<AgentRecord>, ApiError> {
    let agent = update_agent_profile(
        &state.db,
        parse_id(&id)?,
        AgentProfilePatch {
            name: body.name,
            description: body.description,
            now_ms: now_ms(),
        },
    )
    .await?;
    Ok(Json(agent))
}

async fn enable_agent(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<AgentRecord>, ApiError> {
    change_status(&state, &id, AgentStatus::Active).await
}

async fn disable_agent(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<AgentRecord>, ApiError> {
    change_status(&state, &id, AgentStatus::Disabled).await
}

async fn archive_agent(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<AgentRecord>, ApiError> {
    change_status(&state, &id, AgentStatus::Archived).await
}

#[derive(Debug, Deserialize)]
struct DelegateBody {
    agent_name: String,
    instruction: String,
    #[serde(default)]
    idempotency_key: Option<String>,
}

async fn delegate_agent(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<DelegateBody>,
) -> Result<(StatusCode, Json<DelegationView>), ApiError> {
    let view = state
        .runtime
        .delegate(DelegationSpec {
            sender_agent_id: parse_id(&id)?,
            sender_run_id: None,
            agent_name: body.agent_name,
            instruction: body.instruction,
            idempotency_key: body.idempotency_key,
        })
        .await?;
    let status = if view.replayed {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok((status, Json(view)))
}

#[derive(Debug, Deserialize)]
struct AgentMemoryQuery {
    q: Option<String>,
    user_id: Option<String>,
    limit: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct CreateMemoryBody {
    owner_type: String,
    owner_id: String,
    category: String,
    title: String,
    content: String,
    #[serde(default)]
    importance: i64,
    #[serde(default = "user_source")]
    source_type: String,
}

#[derive(Debug, Deserialize)]
struct MemoryContentBody {
    content: String,
}

#[derive(Debug, Deserialize)]
struct MemoryStatusBody {
    status: String,
}

#[derive(Debug, Deserialize)]
struct MemoryGrantBody {
    grantee_type: String,
    grantee_id: String,
    permission: String,
}

fn user_source() -> String {
    "user".into()
}

async fn create_memory_route(
    State(state): State<AppState>,
    Json(body): Json<CreateMemoryBody>,
) -> Result<(StatusCode, Json<MemoryWrite>), ApiError> {
    let write = save_memory(
        &state.db,
        NewMemory {
            owner_type: body.owner_type,
            owner_id: body.owner_id,
            category: body.category,
            title: body.title,
            content: body.content,
            importance: body.importance,
            source_type: body.source_type,
            source_ref: None,
            now_ms: now_ms(),
        },
    )
    .await?;
    let status = if write.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(write)))
}

async fn get_memory_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<MemoryView>, ApiError> {
    Ok(Json(get_memory(&state.db, parse_id(&id)?).await?))
}

async fn append_memory_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<MemoryContentBody>,
) -> Result<Json<MemoryWrite>, ApiError> {
    let write = append_memory(
        &state.db,
        parse_id(&id)?,
        body.content,
        "user".into(),
        None,
        now_ms(),
    )
    .await?;
    Ok(Json(write))
}

async fn set_memory_status_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<MemoryStatusBody>,
) -> Result<Json<MemoryView>, ApiError> {
    Ok(Json(
        set_memory_status(&state.db, parse_id(&id)?, &body.status, now_ms()).await?,
    ))
}

async fn grant_memory_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<MemoryGrantBody>,
) -> Result<(StatusCode, Json<MemoryGrantRecord>), ApiError> {
    let grant = grant_memory(
        &state.db,
        parse_id(&id)?,
        &body.grantee_type,
        &body.grantee_id,
        &body.permission,
        now_ms(),
    )
    .await?;
    Ok((StatusCode::CREATED, Json(grant)))
}

async fn revoke_memory_grant_route(
    State(state): State<AppState>,
    Path((id, grant_id)): Path<(String, String)>,
) -> Result<Json<MemoryGrantRecord>, ApiError> {
    let grant = revoke_memory_grant(&state.db, parse_id(&id)?, parse_id(&grant_id)?).await?;
    Ok(Json(grant))
}

async fn list_agent_memory_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<AgentMemoryQuery>,
) -> Result<Json<Vec<MemoryView>>, ApiError> {
    let agent_id = parse_id(&id)?;
    let _ = get_agent(&state.db, agent_id).await?;
    let viewer = MemoryViewer {
        agent_id: Some(agent_id),
        user_id: query.user_id,
    };
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let memories = match query.q.as_deref().filter(|value| !value.trim().is_empty()) {
        Some(q) => search_visible_memories(&state.db, &viewer, q, limit).await?,
        None => list_visible_memories(&state.db, &viewer, limit).await?,
    };
    Ok(Json(memories))
}

async fn append_agent_memory_route(
    State(state): State<AppState>,
    Path((id, memory_id)): Path<(String, String)>,
    Json(body): Json<MemoryContentBody>,
) -> Result<Json<MemoryWrite>, ApiError> {
    let agent_id = parse_id(&id)?;
    let _ = get_agent(&state.db, agent_id).await?;
    let write = append_memory_for_viewer(
        &state.db,
        &MemoryViewer {
            agent_id: Some(agent_id),
            user_id: None,
        },
        parse_id(&memory_id)?,
        body.content,
        "agent".into(),
        Some(agent_id.to_string()),
        now_ms(),
    )
    .await?;
    Ok(Json(write))
}

async fn get_run_context_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<SnapshotRecord>, ApiError> {
    let run_id = parse_id(&id)?;
    let _ = get_run(&state.db, run_id).await?;
    let snapshot = latest_snapshot(&state.db, run_id)
        .await?
        .ok_or_else(|| AppError::NotFound {
            resource: "上下文",
            id: run_id.to_string(),
        })?;
    Ok(Json(snapshot))
}

async fn list_agent_message_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<PageQuery>,
) -> Result<Json<Vec<AgentMessageRecord>>, ApiError> {
    let agent_id = parse_id(&id)?;
    let _ = get_agent(&state.db, agent_id).await?;
    let (limit, offset) = page(&query);
    Ok(Json(
        list_agent_messages(&state.db, agent_id, limit, offset).await?,
    ))
}

async fn change_status(
    state: &AppState,
    id: &str,
    status: AgentStatus,
) -> Result<Json<AgentRecord>, ApiError> {
    Ok(Json(
        set_agent_status(&state.db, parse_id(id)?, status, now_ms()).await?,
    ))
}

async fn list_versions(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Vec<AgentVersionRecord>>, ApiError> {
    Ok(Json(list_agent_versions(&state.db, parse_id(&id)?).await?))
}

#[derive(Debug, Deserialize)]
struct CreateVersionBody {
    system_prompt: String,
    model_profile_id: Option<String>,
    #[serde(default = "empty_object")]
    tool_permissions_json: String,
    #[serde(default = "empty_array")]
    skill_bindings_json: String,
    #[serde(default = "empty_object")]
    runtime_config_json: String,
    #[serde(default = "empty_object")]
    budget_config_json: String,
}

async fn create_version(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<CreateVersionBody>,
) -> Result<(StatusCode, Json<AgentRecord>), ApiError> {
    let profile_id = resolve_profile(&state, body.model_profile_id).await?;
    let agent = insert_agent_version(
        &state.db,
        parse_id(&id)?,
        NewAgentVersion {
            system_prompt: body.system_prompt,
            model_profile_id: Some(profile_id),
            tool_permissions_json: body.tool_permissions_json,
            skill_bindings_json: body.skill_bindings_json,
            runtime_config_json: body.runtime_config_json,
            budget_config_json: body.budget_config_json,
            created_by: "user".into(),
            now_ms: now_ms(),
        },
    )
    .await?;
    Ok((StatusCode::CREATED, Json(agent)))
}

async fn list_profiles(
    State(state): State<AppState>,
) -> Result<Json<Vec<ModelProfileRecord>>, ApiError> {
    Ok(Json(list_model_profiles(&state.db).await?))
}

async fn get_profile(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ModelProfileRecord>, ApiError> {
    Ok(Json(get_model_profile(&state.db, parse_id(&id)?).await?))
}

async fn list_thread_route(
    State(state): State<AppState>,
    Query(query): Query<PageQuery>,
) -> Result<Json<Vec<ThreadRecord>>, ApiError> {
    let agent_id = match query.agent_id.as_deref() {
        Some(value) => Some(parse_id(value)?),
        None => None,
    };
    let (limit, offset) = page(&query);
    Ok(Json(
        list_threads(&state.db, agent_id, limit, offset).await?,
    ))
}

#[derive(Debug, Deserialize)]
struct CreateThreadBody {
    agent_id: String,
    #[serde(default)]
    title: String,
    #[serde(default = "private_visibility")]
    visibility: String,
    #[serde(default)]
    user_id: Option<String>,
}

fn private_visibility() -> String {
    "private".into()
}

async fn create_thread(
    State(state): State<AppState>,
    Json(body): Json<CreateThreadBody>,
) -> Result<(StatusCode, Json<ThreadRecord>), ApiError> {
    let agent_id = parse_id(&body.agent_id)?;
    let agent = get_agent(&state.db, agent_id).await?;
    if agent.status != AgentStatus::Active {
        return Err(AppError::Conflict {
            message: "只能为启用中的 Agent 创建对话".into(),
        }
        .into());
    }
    let user_id = body.user_id.and_then(|value| {
        let value = value.trim().to_string();
        if value.is_empty() {
            None
        } else {
            Some(value)
        }
    });
    if user_id
        .as_ref()
        .is_some_and(|value| value.chars().count() > 200)
    {
        return Err(AppError::Validation {
            message: "用户标识过长".into(),
        }
        .into());
    }
    let thread = insert_thread(
        &state.db,
        NewThread {
            owner_agent_id: agent_id,
            user_id,
            title: body.title,
            visibility: body.visibility,
            metadata_json: "{}".into(),
            now_ms: now_ms(),
        },
    )
    .await?;
    Ok((StatusCode::CREATED, Json(thread)))
}

async fn get_thread_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ThreadRecord>, ApiError> {
    Ok(Json(get_thread(&state.db, parse_id(&id)?).await?))
}

async fn archive_thread_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ThreadRecord>, ApiError> {
    Ok(Json(
        archive_thread(&state.db, parse_id(&id)?, now_ms()).await?,
    ))
}

async fn list_message_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<PageQuery>,
) -> Result<Json<Vec<MessageRecord>>, ApiError> {
    let thread_id = parse_id(&id)?;
    let _ = get_thread(&state.db, thread_id).await?;
    let (limit, offset) = page(&query);
    Ok(Json(
        list_messages(&state.db, thread_id, limit, offset).await?,
    ))
}

#[derive(Debug, Deserialize)]
struct PostMessageBody {
    content: String,
    #[serde(default)]
    stream: bool,
}

async fn post_message(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<PostMessageBody>,
) -> Result<Response, ApiError> {
    let thread_id = parse_id(&id)?;
    let _ = get_thread(&state.db, thread_id).await?;
    if body.stream {
        Ok(stream_message(state, thread_id, body.content).into_response())
    } else {
        let outcome = state
            .runtime
            .handle_user_message(HandleMessage {
                thread_id,
                content: body.content,
                on_delta: None,
                task_id: None,
                task_step_id: None,
            })
            .await?;
        state.runtime.maybe_auto_reflect(&outcome.run).await;
        Ok(Json(outcome).into_response())
    }
}

fn stream_message(
    state: AppState,
    thread_id: Uuid,
    content: String,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (events_tx, events_rx) = mpsc::channel(64);
    let (delta_tx, mut delta_rx) = mpsc::channel(64);
    let forward_tx = events_tx.clone();
    tokio::spawn(async move {
        let forward = async {
            while let Some(text) = delta_rx.recv().await {
                if forward_tx.send(LiveEvent::Delta(text)).await.is_err() {
                    break;
                }
            }
        };
        let run = async {
            state
                .runtime
                .handle_user_message(HandleMessage {
                    thread_id,
                    content,
                    on_delta: Some(delta_tx),
                    task_id: None,
                    task_step_id: None,
                })
                .await
        };
        let ((), result) = tokio::join!(forward, run);
        let event = match result {
            Ok(outcome) => {
                state.runtime.maybe_auto_reflect(&outcome.run).await;
                LiveEvent::Done(Box::new(outcome))
            }
            Err(err) => LiveEvent::Failed {
                code: err.code().to_string(),
                message: err.to_string(),
            },
        };
        let _ = events_tx.send(event).await;
    });
    let stream = ReceiverStream::new(events_rx).map(|event| Ok(event.into_sse()));
    Sse::new(stream)
}

enum LiveEvent {
    Delta(String),
    Done(Box<RunOutcome>),
    Failed { code: String, message: String },
}

impl LiveEvent {
    fn into_sse(self) -> Event {
        match self {
            LiveEvent::Delta(text) => Event::default()
                .event("delta")
                .data(json!({ "text": text }).to_string()),
            LiveEvent::Done(outcome) => Event::default().event("done").data(
                json!({
                    "run_id": outcome.run.id,
                    "status": outcome.run.status,
                    "message_id": outcome.assistant_message.as_ref().map(|message| message.id),
                })
                .to_string(),
            ),
            LiveEvent::Failed { code, message } => Event::default()
                .event("error")
                .data(json!({ "code": code, "message": message }).to_string()),
        }
    }
}

async fn list_run_route(
    State(state): State<AppState>,
    Query(query): Query<PageQuery>,
) -> Result<Json<Vec<RunRecord>>, ApiError> {
    let thread_id = match query.thread_id.as_deref() {
        Some(value) => Some(parse_id(value)?),
        None => None,
    };
    let (limit, offset) = page(&query);
    Ok(Json(list_runs(&state.db, thread_id, limit, offset).await?))
}

async fn get_run_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<RunRecord>, ApiError> {
    Ok(Json(get_run(&state.db, parse_id(&id)?).await?))
}

async fn list_tool_call_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Vec<ToolCallRecord>>, ApiError> {
    let run_id = parse_id(&id)?;
    get_run(&state.db, run_id).await?;
    Ok(Json(list_tool_calls(&state.db, run_id).await?))
}

#[derive(Debug, Deserialize)]
struct CreateTaskBody {
    title: String,
    #[serde(default)]
    description: String,
    assigned_agent_id: String,
    #[serde(default = "default_failure_policy")]
    failure_policy: String,
    #[serde(default)]
    idempotency_key: Option<String>,
    steps: Vec<CreateTaskStepBody>,
}

#[derive(Debug, Deserialize)]
struct CreateTaskStepBody {
    name: String,
    content: String,
    #[serde(default)]
    max_retries: i64,
    #[serde(default)]
    depends_on: Vec<usize>,
}

fn default_failure_policy() -> String {
    "fail_fast".into()
}

async fn list_task_route(
    State(state): State<AppState>,
    Query(query): Query<PageQuery>,
) -> Result<Json<Vec<personal_agent_database::repo::TaskRecord>>, ApiError> {
    let (limit, offset) = page(&query);
    Ok(Json(
        personal_agent_database::repo::list_tasks(&state.db, limit, offset).await?,
    ))
}

async fn create_task_route(
    State(state): State<AppState>,
    Json(body): Json<CreateTaskBody>,
) -> Result<(StatusCode, Json<TaskView>), ApiError> {
    let view = state
        .runtime
        .run_task(TaskSpec {
            title: body.title,
            description: body.description,
            assigned_agent_id: parse_id(&body.assigned_agent_id)?,
            failure_policy: body.failure_policy,
            idempotency_key: body.idempotency_key,
            steps: body
                .steps
                .into_iter()
                .map(|step| TaskStepSpec {
                    name: step.name,
                    content: step.content,
                    max_retries: step.max_retries,
                    depends_on: step.depends_on,
                })
                .collect(),
        })
        .await?;
    let status = if view.replayed {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok((status, Json(view)))
}

async fn get_task_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<TaskView>, ApiError> {
    let task_id = parse_id(&id)?;
    let task = personal_agent_database::repo::get_task(&state.db, task_id).await?;
    let steps = personal_agent_database::repo::list_steps(&state.db, task_id).await?;
    Ok(Json(TaskView {
        task,
        steps,
        replayed: false,
    }))
}

async fn list_task_step_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Vec<personal_agent_database::repo::StepRecord>>, ApiError> {
    let task_id = parse_id(&id)?;
    personal_agent_database::repo::get_task(&state.db, task_id).await?;
    Ok(Json(
        personal_agent_database::repo::list_steps(&state.db, task_id).await?,
    ))
}

async fn cancel_task_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<TaskView>, ApiError> {
    Ok(Json(state.runtime.cancel_task(parse_id(&id)?).await?))
}

async fn resume_task_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<TaskView>, ApiError> {
    Ok(Json(state.runtime.resume_task(parse_id(&id)?).await?))
}

async fn cancel_run(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<RunRecord>, ApiError> {
    let id = parse_id(&id)?;
    let run = transition_run(
        &state.db,
        id,
        Transition {
            to: RunStatus::Cancelled,
            reason: "用户取消".into(),
            now_ms: now_ms(),
            wait_reason: None,
            error_json: None,
            result_json: None,
        },
    )
    .await?;
    Ok(Json(run))
}

async fn replay_run_events(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let run = get_run(&state.db, parse_id(&id)?).await?;
    let messages = list_messages(&state.db, run.thread_id, 500, 0).await?;
    let assistant = messages
        .into_iter()
        .find(|message| message.agent_run_id == Some(run.id) && message.role == "assistant");
    let mut events = Vec::new();
    if let Some(message) = assistant {
        events.push(
            Event::default()
                .event("delta")
                .data(json!({ "text": message.content }).to_string()),
        );
    }
    events.push(
        Event::default().event("done").data(
            json!({
                "run_id": run.id,
                "status": run.status,
                "replay": true,
            })
            .to_string(),
        ),
    );
    Ok(Sse::new(stream::iter(events.into_iter().map(Ok))))
}

async fn list_approval_route(
    State(state): State<AppState>,
    Query(query): Query<PageQuery>,
) -> Result<Json<Vec<ApprovalRecord>>, ApiError> {
    let (limit, offset) = page(&query);
    Ok(Json(
        list_approvals(&state.db, query.status.as_deref(), limit, offset).await?,
    ))
}

async fn get_approval_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ApprovalRecord>, ApiError> {
    Ok(Json(get_approval(&state.db, parse_id(&id)?).await?))
}

#[derive(Debug, Deserialize)]
struct DecideApprovalBody {
    decision: String,
    payload_hash: String,
    #[serde(default)]
    reason: String,
}

async fn decide_approval_route(
    State(state): State<AppState>,
    Extension(operator): Extension<Operator>,
    Path(id): Path<String>,
    Json(body): Json<DecideApprovalBody>,
) -> Result<Json<RunOutcome>, ApiError> {
    let outcome = state
        .runtime
        .decide_approval(
            parse_id(&id)?,
            &body.decision,
            &body.payload_hash,
            &body.reason,
            &operator.name,
        )
        .await?;
    state.runtime.maybe_auto_reflect(&outcome.run).await;
    Ok(Json(outcome))
}

#[derive(Debug, Deserialize)]
struct CreateReflectionBody {
    #[serde(default = "final_reflection")]
    reflection_type: String,
}

fn final_reflection() -> String {
    "final".into()
}

async fn list_reflection_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Vec<ReflectionRecord>>, ApiError> {
    let run_id = parse_id(&id)?;
    let _ = get_run(&state.db, run_id).await?;
    Ok(Json(list_reflections(&state.db, run_id).await?))
}

async fn create_reflection_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<CreateReflectionBody>,
) -> Result<(StatusCode, Json<ReflectionView>), ApiError> {
    let view = state
        .runtime
        .reflect(parse_id(&id)?, &body.reflection_type)
        .await?;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn get_reflection_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ReflectionView>, ApiError> {
    let reflection = get_reflection(&state.db, parse_id(&id)?).await?;
    let run = get_run(&state.db, reflection.run_id).await?;
    let parent_run = get_run(&state.db, reflection.parent_run_id).await?;
    Ok(Json(ReflectionView {
        reflection,
        run,
        parent_run,
    }))
}

#[derive(Debug, Deserialize)]
struct DecideReflectionBody {
    decision: String,
}

async fn decide_reflection_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<DecideReflectionBody>,
) -> Result<Json<ReflectionView>, ApiError> {
    Ok(Json(
        state
            .runtime
            .review_reflection(parse_id(&id)?, &body.decision)
            .await?,
    ))
}

#[derive(Debug, Deserialize)]
struct CreateTriggerBody {
    name: String,
    trigger_type: String,
    target_agent_id: String,
    rule: Value,
    #[serde(default)]
    task_template: Value,
    #[serde(default)]
    approval_policy: String,
}

async fn list_trigger_route(
    State(state): State<AppState>,
) -> Result<Json<Vec<personal_agent_database::repo::TriggerRecord>>, ApiError> {
    Ok(Json(
        personal_agent_database::repo::list_triggers(&state.db).await?,
    ))
}

async fn create_trigger_route(
    State(state): State<AppState>,
    Json(body): Json<CreateTriggerBody>,
) -> Result<
    (
        StatusCode,
        Json<personal_agent_database::repo::TriggerRecord>,
    ),
    ApiError,
> {
    let template = if body.task_template.is_null() {
        json!({ "content": "事件 {{event_type}} 来自 {{source_name}}：{{payload}}" })
    } else {
        body.task_template
    };
    let trigger = state
        .runtime
        .create_trigger(TriggerSpec {
            name: body.name,
            trigger_type: body.trigger_type,
            target_agent_id: parse_id(&body.target_agent_id)?,
            rule_json: body.rule.to_string(),
            task_template_json: template.to_string(),
            approval_policy: body.approval_policy,
        })
        .await?;
    Ok((StatusCode::CREATED, Json(trigger)))
}

#[derive(Debug, Deserialize)]
struct CreateEventBody {
    source_type: String,
    source_name: String,
    event_type: String,
    external_event_id: Option<String>,
    payload: Value,
}

async fn create_event_route(
    State(state): State<AppState>,
    Json(body): Json<CreateEventBody>,
) -> Result<(StatusCode, Json<EventIngestView>), ApiError> {
    let view = state
        .runtime
        .ingest_event(EventSpec {
            source_type: body.source_type,
            source_name: body.source_name,
            event_type: body.event_type,
            external_event_id: body.external_event_id,
            payload_json: body.payload.to_string(),
        })
        .await?;
    let status = if view.replayed {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok((status, Json(view)))
}

async fn get_event_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<EventIngestView>, ApiError> {
    Ok(Json(state.runtime.read_event(parse_id(&id)?).await?))
}

async fn list_delivery_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Vec<personal_agent_database::repo::DeliveryRecord>>, ApiError> {
    let event_id = parse_id(&id)?;
    personal_agent_database::repo::get_event(&state.db, event_id).await?;
    Ok(Json(
        personal_agent_database::repo::list_deliveries(&state.db, event_id).await?,
    ))
}

#[derive(Debug, Deserialize)]
struct CreateSubscriptionBody {
    provider: String,
    external_resource: String,
    secret_ref: String,
    trigger_id: Option<String>,
}

async fn create_subscription_route(
    State(state): State<AppState>,
    Json(body): Json<CreateSubscriptionBody>,
) -> Result<
    (
        StatusCode,
        Json<personal_agent_database::repo::SubscriptionRecord>,
    ),
    ApiError,
> {
    let trigger_id = match body.trigger_id.as_deref() {
        Some(value) if !value.is_empty() => Some(parse_id(value)?),
        _ => None,
    };
    let subscription = state
        .runtime
        .create_subscription(SubscriptionSpec {
            provider: body.provider,
            external_resource: body.external_resource,
            secret_ref: body.secret_ref,
            trigger_id,
        })
        .await?;
    Ok((StatusCode::CREATED, Json(subscription)))
}

async fn webhook_route(
    State(state): State<AppState>,
    Path(source_name): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<EventIngestView>), ApiError> {
    let provider =
        if headers.contains_key("x-github-event") || headers.contains_key("x-hub-signature-256") {
            "github"
        } else {
            "webhook"
        };
    let signature = header_text(
        &headers,
        if provider == "github" {
            "x-hub-signature-256"
        } else {
            "x-personal-agent-signature"
        },
    );
    let event_type =
        header_text(&headers, "x-github-event").or_else(|| header_text(&headers, "x-event-type"));
    let external_event_id = header_text(&headers, "x-github-delivery")
        .or_else(|| header_text(&headers, "x-external-event-id"));
    let view = state
        .runtime
        .accept_webhook(WebhookRequest {
            source_name,
            body: body.to_vec(),
            signature,
            event_type,
            external_event_id,
            provider: provider.into(),
        })
        .await?;
    let status = if view.replayed {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok((status, Json(view)))
}

fn header_text(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

#[derive(Debug, Deserialize)]
struct CreateScheduleBody {
    name: String,
    target_agent_id: String,
    schedule_type: String,
    schedule_expression: String,
    #[serde(default = "default_timezone")]
    timezone: String,
    #[serde(default = "default_misfire")]
    misfire_policy: String,
    content: String,
}

fn default_timezone() -> String {
    "UTC".into()
}

fn default_misfire() -> String {
    "fire_once".into()
}

async fn list_schedule_route(
    State(state): State<AppState>,
) -> Result<Json<Vec<personal_agent_database::repo::ScheduledJobRecord>>, ApiError> {
    Ok(Json(
        personal_agent_database::repo::list_scheduled_jobs(&state.db).await?,
    ))
}

async fn create_schedule_route(
    State(state): State<AppState>,
    Json(body): Json<CreateScheduleBody>,
) -> Result<(StatusCode, Json<ScheduleView>), ApiError> {
    let view = state
        .runtime
        .create_schedule(ScheduleSpec {
            name: body.name,
            target_agent_id: parse_id(&body.target_agent_id)?,
            schedule_type: body.schedule_type,
            schedule_expression: body.schedule_expression,
            timezone: body.timezone,
            misfire_policy: body.misfire_policy,
            content: body.content,
        })
        .await?;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn tick_schedule_route(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let fired = state.runtime.tick_schedules().await?;
    Ok(Json(json!({ "fired": fired })))
}

#[derive(Debug, Deserialize)]
struct HttpOutboxBody {
    url: String,
    #[serde(default)]
    secret_ref: String,
    body: Value,
}

async fn enqueue_http_route(
    State(state): State<AppState>,
    Json(body): Json<HttpOutboxBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    let record = state
        .runtime
        .enqueue_http_delivery(&body.url, &body.secret_ref, &body.body)
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "id": record.id,
            "status": record.status,
            "attempts": record.attempts,
            "last_error": record.last_error,
        })),
    ))
}

#[derive(Deserialize)]
struct PairingBody {
    name: String,
}

async fn create_pairing_route(
    State(state): State<AppState>,
    Json(body): Json<PairingBody>,
) -> Result<(StatusCode, Json<PairingView>), ApiError> {
    if body.name.trim().is_empty() {
        return Err(AppError::Validation {
            message: "Worker 名称不能为空".into(),
        }
        .into());
    }
    let view = state
        .runtime
        .create_worker_pairing(body.name.trim())
        .await?;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn list_worker_route(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let workers = state.runtime.list_worker_records().await?;
    Ok(Json(json!({ "workers": workers })))
}

async fn revoke_worker_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let worker = state.runtime.revoke_worker(parse_id(&id)?).await?;
    Ok(Json(json!(worker)))
}

async fn rotate_worker_credential_route(
    State(state): State<AppState>,
    Extension(operator): Extension<Operator>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let worker_id = parse_id(&id)?;
    let credential = state
        .runtime
        .rotate_worker_credential(worker_id, &operator.name)
        .await?;
    Ok(Json(json!({
        "worker_id": worker_id,
        "credential": credential,
    })))
}

async fn list_agent_artifact_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Vec<personal_agent_database::repo::AgentArtifact>>, ApiError> {
    let agent_id = parse_id(&id)?;
    get_agent(&state.db, agent_id).await?;
    Ok(Json(list_agent_artifacts(&state.db, agent_id).await?))
}

async fn get_artifact_route(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let record = get_artifact(&state.db, parse_id(&id)?).await?;
    Ok(Json(json!({
        "id": record.id,
        "filename": record.filename,
        "mime_type": record.mime_type,
        "size_bytes": record.size_bytes,
        "content_hash": record.content_hash,
        "status": record.status,
    })))
}

#[derive(Debug, Deserialize)]
struct ShareArtifactBody {
    grantee_agent_id: String,
}

async fn share_artifact_route(
    State(state): State<AppState>,
    Extension(operator): Extension<Operator>,
    Path(id): Path<String>,
    Json(body): Json<ShareArtifactBody>,
) -> Result<
    (
        StatusCode,
        Json<personal_agent_database::repo::ArtifactShare>,
    ),
    ApiError,
> {
    let share = share_artifact(
        &state.db,
        parse_id(&id)?,
        parse_id(&body.grantee_agent_id)?,
        &operator.name,
        now_ms(),
    )
    .await?;
    let status = if share.replayed {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok((status, Json(share)))
}

async fn list_secret_route(
    State(state): State<AppState>,
) -> Result<Json<Vec<personal_agent_database::repo::SecretRefRecord>>, ApiError> {
    Ok(Json(list_secret_refs(&state.db).await?))
}

async fn register_secret_route(
    State(state): State<AppState>,
    Extension(operator): Extension<Operator>,
    Json(body): Json<Value>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    reject_secret_material(&body)?;
    let name = body.get("name").and_then(Value::as_str).unwrap_or("");
    let purpose = body.get("purpose").and_then(Value::as_str).unwrap_or("");
    let registration =
        register_secret_ref(&state.db, name, purpose, &operator.name, now_ms()).await?;
    let status = if registration.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(json!({
            "id": registration.record.id,
            "name": registration.record.name,
            "purpose": registration.record.purpose,
            "created_at": registration.record.created_at,
            "created": registration.created,
        })),
    ))
}

async fn get_secret_route(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<personal_agent_database::repo::SecretRefRecord>, ApiError> {
    Ok(Json(get_secret_ref(&state.db, &name).await?))
}

#[derive(Debug, Deserialize)]
struct AuditListQuery {
    resource_type: Option<String>,
    resource_id: Option<String>,
    action: Option<String>,
    limit: Option<i64>,
    offset: Option<i64>,
}

async fn list_audit_route(
    State(state): State<AppState>,
    Query(query): Query<AuditListQuery>,
) -> Result<Json<Vec<personal_agent_database::repo::AuditRecord>>, ApiError> {
    Ok(Json(
        list_audits(
            &state.db,
            AuditQuery {
                resource_type: query.resource_type,
                resource_id: query.resource_id,
                action: query.action,
                limit: query.limit.unwrap_or(50),
                offset: query.offset.unwrap_or(0),
            },
        )
        .await?,
    ))
}

async fn reconcile_route(
    State(state): State<AppState>,
) -> Result<Json<ReconciliationReport>, ApiError> {
    Ok(Json(state.runtime.reconcile().await?))
}

fn reject_secret_material(body: &Value) -> Result<(), AppError> {
    let Some(object) = body.as_object() else {
        return Err(AppError::Validation {
            message: "请求必须是 JSON 对象".into(),
        });
    };
    if object.keys().any(|key| {
        matches!(
            key.to_ascii_lowercase().as_str(),
            "value" | "secret" | "password" | "api_key" | "token" | "credential" | "master_key"
        )
    }) {
        return Err(AppError::Validation {
            message: "不能提交密钥明文".into(),
        });
    }
    Ok(())
}

async fn attach_request_id(request: Request<axum::body::Body>, next: Next) -> Response {
    let incoming = request
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty() && value.len() <= 128)
        .map(str::to_string);
    let request_id = incoming.unwrap_or_else(|| personal_agent_common::new_id().to_string());
    let mut response = next.run(request).await;
    if let Ok(value) = HeaderValue::from_str(&request_id) {
        response.headers_mut().insert("x-request-id", value);
    }
    response
}

pub(crate) struct ApiError(pub(crate) AppError);

impl From<AppError> for ApiError {
    fn from(err: AppError) -> Self {
        Self(err)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match self.0.code() {
            "VALIDATION_ERROR" => StatusCode::BAD_REQUEST,
            "NOT_FOUND" => StatusCode::NOT_FOUND,
            "CONFLICT" => StatusCode::CONFLICT,
            "UNAUTHENTICATED" => StatusCode::UNAUTHORIZED,
            "PERMISSION_ERROR" => StatusCode::FORBIDDEN,
            "BUDGET_EXCEEDED" | "OVERLOADED" => StatusCode::TOO_MANY_REQUESTS,
            "UNKNOWN_SIDE_EFFECT" | "PROVIDER_ERROR" => StatusCode::BAD_GATEWAY,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let body = Json(json!({
            "error": {
                "code": self.0.code(),
                "message": self.0.to_string(),
            }
        }));
        (status, body).into_response()
    }
}

#[cfg(test)]
mod tests;
