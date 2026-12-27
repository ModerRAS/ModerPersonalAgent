//! Axum router and JSON handlers for the V2 HTTP API.
//!
//! JSON routes are request/response; `GET /v2/threads/{id}/events` is a
//! Server-Sent Events stream of committed state plus ephemeral, in-memory
//! in-flight model deltas (see [`crate::events`]). `message`/`run` events come
//! only from committed Engine reads; `delta`/`delta_gap` events have no SSE
//! `id`, are best effort, are never staged or persisted, and are never
//! replayed. A committed `message` is the full authoritative assistant text.
//! A submission returns `202 Accepted` as soon as the user entry and its
//! pending Run are durable; the detached driver then executes model and tool
//! turns, and the event stream observes the committed results. Cancellation is
//! cooperative (the driver stops at its next durable boundary / when the
//! in-flight model call observes the cancel token).

use std::sync::Arc;

use axum::async_trait;
use axum::extract::{FromRequest, FromRequestParts, Path, Query, Request, State};
use axum::http::request::Parts;
use axum::http::{header, HeaderValue, Method, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Extension;
use axum::{Json, Router};
use serde::de::DeserializeOwned;

use crate::dto::{
    AgentDto, ApprovalDto, ApprovalListDto, CreateAgentRequest, CreateThreadRequest,
    DecideApprovalRequest, HealthDto, ListThreadsQuery, MessageListDto, RunDto, RunListDto,
    SubmitMessageRequest, SubmitMessageResponse, ThreadDto, ThreadListDto,
};
use crate::error::ApiError;
use crate::events::{stream_thread_events, SseConfig};
use crate::service::V2Service;

/// Upper bound accepted for one user message body (bytes of UTF-8 text).
pub const MAX_MESSAGE_BYTES: usize = 1_048_576;

// ---------------------------------------------------------------------------
// Extractors that turn framework rejections into the JSON error envelope
// ---------------------------------------------------------------------------

/// JSON body extractor whose rejection is a 400 (or 413) [`ApiError`].
pub struct ApiJson<T>(pub T);

#[async_trait]
impl<T, S> FromRequest<S> for ApiJson<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        match Json::<T>::from_request(request, state).await {
            Ok(Json(value)) => Ok(Self(value)),
            Err(rejection) => {
                let status = rejection.status();
                let message = rejection.body_text();
                if status == StatusCode::PAYLOAD_TOO_LARGE {
                    Err(ApiError::new(status, "payload_too_large", message))
                } else {
                    Err(ApiError::bad_request("invalid_json", message))
                }
            }
        }
    }
}

/// Path extractor whose rejection is a 400 [`ApiError`].
pub struct ApiPath<T>(pub T);

#[async_trait]
impl<T, S> FromRequestParts<S> for ApiPath<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Path::<T>::from_request_parts(parts, state).await {
            Ok(Path(value)) => Ok(Self(value)),
            Err(rejection) => Err(ApiError::bad_request("invalid_path", rejection.body_text())),
        }
    }
}

/// Query-string extractor whose rejection is a 400 [`ApiError`].
pub struct ApiQuery<T>(pub T);

#[async_trait]
impl<T, S> FromRequestParts<S> for ApiQuery<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(value)) => Ok(Self(value)),
            Err(rejection) => Err(ApiError::bad_request(
                "invalid_query",
                rejection.body_text(),
            )),
        }
    }
}

fn required_field(value: &str, field: &str) -> Result<String, ApiError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(ApiError::bad_request(
            "invalid_request",
            format!("{field} must not be empty"),
        ));
    }
    Ok(trimmed.to_owned())
}

// ---------------------------------------------------------------------------
// Router, auth middleware and fallbacks
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct AuthState {
    token: Option<Arc<str>>,
}

/// Build the V2 HTTP router. Every `/v2/*` route is protected by the service's
/// static bearer token when one is configured; `GET /healthz` stays open.
/// All routes share the same `V2Service` state. SSE streams use the default
/// [`SseConfig`]; use [`router_with_sse_config`] to override the poll or
/// keepalive intervals.
pub fn router(service: V2Service) -> Router {
    router_with_sse_config(service, SseConfig::default())
}

/// Build the V2 HTTP router with a custom [`SseConfig`] for event streams.
pub fn router_with_sse_config(service: V2Service, sse: SseConfig) -> Router {
    let auth = AuthState {
        token: service.api_token().map(Arc::<str>::from),
    };
    let v2 = Router::new()
        .route("/agents", post(create_agent))
        .route("/threads", post(create_thread).get(list_threads))
        .route("/threads/:id", get(get_thread))
        .route(
            "/threads/:id/messages",
            post(submit_message).get(get_messages),
        )
        .route("/threads/:id/runs", get(list_runs))
        .route("/threads/:id/events", get(stream_thread_events))
        .route("/runs/:id", get(get_run))
        .route("/runs/:id/cancel", post(cancel_run))
        .route("/runs/:id/approvals", get(list_run_approvals))
        .route("/approvals/:id", get(get_approval))
        .route("/approvals/:id/decide", post(decide_approval))
        .route_layer(middleware::from_fn_with_state(auth, require_bearer))
        .layer(Extension(sse));

    Router::new()
        .route("/healthz", get(healthz))
        .nest("/v2", v2)
        .fallback(not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .with_state(service)
}

/// Build the router while overriding the service's static bearer token.
pub fn router_with_token(service: V2Service, token: Option<String>) -> Router {
    router(service.with_optional_api_token(token))
}

async fn require_bearer(State(auth): State<AuthState>, request: Request, next: Next) -> Response {
    let Some(expected) = auth.token.as_deref() else {
        return next.run(request).await;
    };
    if bearer_matches(request.headers().get(header::AUTHORIZATION), expected) {
        next.run(request).await
    } else {
        unauthorized_response()
    }
}

fn bearer_matches(header: Option<&HeaderValue>, expected: &str) -> bool {
    let Some(value) = header.and_then(|value| value.to_str().ok()) else {
        return false;
    };
    let Some((scheme, token)) = value.split_once(' ') else {
        return false;
    };
    scheme.eq_ignore_ascii_case("bearer")
        && constant_time_eq(token.trim().as_bytes(), expected.as_bytes())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right) {
        diff |= a ^ b;
    }
    diff == 0
}

fn unauthorized_response() -> Response {
    let mut response = ApiError::unauthorized().into_response();
    response
        .headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    response
}

async fn not_found(uri: Uri) -> ApiError {
    ApiError::not_found(format!("no route for {}", uri.path()))
}

async fn method_not_allowed(method: Method, uri: Uri) -> ApiError {
    ApiError::new(
        StatusCode::METHOD_NOT_ALLOWED,
        "method_not_allowed",
        format!("{method} is not allowed for {}", uri.path()),
    )
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/// `GET /healthz` — open even when an API token is configured.
async fn healthz(State(service): State<V2Service>) -> Result<Json<HealthDto>, ApiError> {
    match sqlx::query_scalar::<_, i64>("SELECT 1")
        .fetch_one(service.engine().db())
        .await
    {
        Ok(1) => Ok(Json(HealthDto {
            status: "ok",
            runtime: "v2",
            db: "ok",
            version: env!("CARGO_PKG_VERSION"),
        })),
        Ok(other) => {
            tracing::error!(value = other, "unexpected database health probe result");
            Err(ApiError::unavailable("database health check failed"))
        }
        Err(error) => {
            tracing::error!(%error, "database health check failed");
            Err(ApiError::unavailable("database health check failed"))
        }
    }
}

/// `POST /v2/agents` `{name}` -> `201 AgentDto`.
async fn create_agent(
    State(service): State<V2Service>,
    ApiJson(request): ApiJson<CreateAgentRequest>,
) -> Result<(StatusCode, Json<AgentDto>), ApiError> {
    let name = required_field(&request.name, "name")?;
    let agent = service.engine().create_agent(&name).await?;
    Ok((StatusCode::CREATED, Json(AgentDto::from(agent))))
}

/// `POST /v2/threads` `{owner_agent_id, purpose?}` -> `201 ThreadDto`.
async fn create_thread(
    State(service): State<V2Service>,
    ApiJson(request): ApiJson<CreateThreadRequest>,
) -> Result<(StatusCode, Json<ThreadDto>), ApiError> {
    let owner = required_field(&request.owner_agent_id, "owner_agent_id")?;
    let purpose = request
        .purpose
        .as_deref()
        .map(str::trim)
        .filter(|purpose| !purpose.is_empty())
        .map(str::to_owned);
    let thread = service
        .engine()
        .create_thread(&owner, purpose.as_deref())
        .await?;
    Ok((StatusCode::CREATED, Json(ThreadDto::from(thread))))
}

/// `GET /v2/threads?owner_agent_id=...` -> `ThreadListDto`.
async fn list_threads(
    State(service): State<V2Service>,
    ApiQuery(query): ApiQuery<ListThreadsQuery>,
) -> Result<Json<ThreadListDto>, ApiError> {
    let Some(owner) = query
        .owner_agent_id
        .as_deref()
        .map(str::trim)
        .filter(|owner| !owner.is_empty())
    else {
        return Err(ApiError::bad_request(
            "invalid_query",
            "owner_agent_id query parameter is required",
        ));
    };
    // Unknown owners are a 404 rather than an indistinguishable empty list.
    service.engine().get_agent(owner).await?;
    let threads = service.engine().list_threads(owner).await?;
    Ok(Json(ThreadListDto {
        owner_agent_id: owner.to_owned(),
        threads: threads.into_iter().map(ThreadDto::from).collect(),
    }))
}

/// `GET /v2/threads/{id}` -> `ThreadDto`.
async fn get_thread(
    State(service): State<V2Service>,
    ApiPath(thread_id): ApiPath<String>,
) -> Result<Json<ThreadDto>, ApiError> {
    let thread = service.engine().get_thread(&thread_id).await?;
    Ok(Json(ThreadDto::from(thread)))
}

/// `POST /v2/threads/{id}/messages` `{text}` -> `202 {message_id, run_id, message}`.
/// Returns once the user entry and pending Run are durable; the driver runs
/// detached (auto-drive through `ActorManager::with_driver`).
async fn submit_message(
    State(service): State<V2Service>,
    ApiPath(thread_id): ApiPath<String>,
    ApiJson(request): ApiJson<SubmitMessageRequest>,
) -> Result<(StatusCode, Json<SubmitMessageResponse>), ApiError> {
    if request.text.trim().is_empty() {
        return Err(ApiError::bad_request(
            "invalid_request",
            "text must not be empty",
        ));
    }
    if request.text.len() > MAX_MESSAGE_BYTES {
        return Err(ApiError::bad_request(
            "invalid_request",
            format!("text exceeds {MAX_MESSAGE_BYTES} bytes"),
        ));
    }
    let submitted = service
        .manager()
        .submit_user_message(&thread_id, request.text)
        .await?;
    let message_id = submitted.message.id.clone();
    Ok((
        StatusCode::ACCEPTED,
        Json(SubmitMessageResponse {
            message_id,
            run_id: submitted.run_id,
            message: submitted.message,
        }),
    ))
}

/// `GET /v2/threads/{id}/messages` -> `MessageListDto` (all committed entries).
async fn get_messages(
    State(service): State<V2Service>,
    ApiPath(thread_id): ApiPath<String>,
) -> Result<Json<MessageListDto>, ApiError> {
    let messages = service.manager().read_messages(&thread_id).await?;
    Ok(Json(MessageListDto {
        thread_id,
        messages,
    }))
}

/// `GET /v2/threads/{id}/runs` -> `RunListDto`.
async fn list_runs(
    State(service): State<V2Service>,
    ApiPath(thread_id): ApiPath<String>,
) -> Result<Json<RunListDto>, ApiError> {
    // Check existence explicitly: the engine's list query would return an empty
    // list for an unknown thread, but callers need a 404.
    service.engine().get_thread(&thread_id).await?;
    let runs = service.engine().list_runs(&thread_id).await?;
    Ok(Json(RunListDto {
        thread_id,
        runs: runs.into_iter().map(RunDto::from).collect(),
    }))
}

/// `GET /v2/runs/{id}` -> `RunDto`.
async fn get_run(
    State(service): State<V2Service>,
    ApiPath(run_id): ApiPath<String>,
) -> Result<Json<RunDto>, ApiError> {
    let run = service.engine().get_run(&run_id).await?;
    Ok(Json(RunDto::from(run)))
}

/// `POST /v2/runs/{id}/cancel` -> `RunDto` after the cancel request is durable.
/// Looks up the Run's thread and goes through its actor so the live driver's
/// cancel token is signalled as well as the durable `cancel_requested` flag.
async fn cancel_run(
    State(service): State<V2Service>,
    ApiPath(run_id): ApiPath<String>,
) -> Result<Json<RunDto>, ApiError> {
    let run = service.engine().get_run(&run_id).await?;
    let actor = service.manager().actor(&run.thread_id).await?;
    let cancelled = actor.request_cancel(&run.id).await?;
    Ok(Json(RunDto::from(cancelled)))
}

/// `GET /v2/runs/{id}/approvals` -> `ApprovalListDto`.
async fn list_run_approvals(
    State(service): State<V2Service>,
    ApiPath(run_id): ApiPath<String>,
) -> Result<Json<ApprovalListDto>, ApiError> {
    service.engine().get_run(&run_id).await?;
    let approvals = service.engine().approvals_for_run(&run_id).await?;
    Ok(Json(ApprovalListDto {
        run_id,
        approvals: approvals.into_iter().map(ApprovalDto::from).collect(),
    }))
}

/// `GET /v2/approvals/{id}` -> `ApprovalDto`.
async fn get_approval(
    State(service): State<V2Service>,
    ApiPath(approval_id): ApiPath<String>,
) -> Result<Json<ApprovalDto>, ApiError> {
    let approval = service.engine().get_approval(&approval_id).await?;
    Ok(Json(ApprovalDto::from(approval)))
}

/// `POST /v2/approvals/{id}/decide` `{approve, decided_by}` -> `ApprovalDto`.
/// The decision goes through the owning thread's actor, which wakes the
/// detached driver to resume an approved Run (or record a denial).
async fn decide_approval(
    State(service): State<V2Service>,
    ApiPath(approval_id): ApiPath<String>,
    ApiJson(request): ApiJson<DecideApprovalRequest>,
) -> Result<Json<ApprovalDto>, ApiError> {
    let decided_by = required_field(&request.decided_by, "decided_by")?;
    if decided_by.len() > 128 {
        return Err(ApiError::bad_request(
            "invalid_request",
            "decided_by must be at most 128 bytes",
        ));
    }
    let approval = service.engine().get_approval(&approval_id).await?;
    let run = service.engine().get_run(&approval.run_id).await?;
    let actor = service.manager().actor(&run.thread_id).await?;
    let decided = actor
        .decide_approval(&approval.id, request.approve, decided_by)
        .await?;
    Ok(Json(ApprovalDto::from(decided)))
}
