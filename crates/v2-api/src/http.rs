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

use axum::async_trait;
use axum::extract::{DefaultBodyLimit, FromRequest, FromRequestParts, Path, Query, Request, State};
use axum::handler::Handler;
use axum::http::request::Parts;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::middleware;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::Extension;
use axum::{Json, Router};
use personal_agent_engine::{
    BudgetState, ListCursor, ThreadSearchCursor, DEFAULT_PAGE_LIMIT, DEFAULT_SEARCH_LIMIT,
    MAX_LIST_PAGE_LIMIT, MAX_MESSAGE_PAGE_LIMIT, MAX_SEARCH_LIMIT,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tower_http::catch_panic::CatchPanicLayer;

use crate::auth;
use crate::dto::{
    AgentDto, AgentListDto, ApprovalDto, ApprovalListDto, BudgetOutstandingDto,
    BudgetReservationDto, BudgetReservationListDto, CreateAgentRequest, CreateThreadRequest,
    DecideApprovalRequest, GlobalApprovalListDto, GlobalRunListDto, HealthDto, ListAgentsQuery,
    ListApprovalsQuery, ListBudgetReservationsQuery, ListGlobalApprovalsQuery, ListGlobalRunsQuery,
    ListMessagesQuery, ListRunsQuery, ListThreadsQuery, MessageListDto, MessageSearchDto,
    MessageSearchHitDto, ReserveBudgetRequest, RunDto, RunListDto, SearchMessagesQuery,
    SettleBudgetRequest, SubmitMessageRequest, SubmitMessageResponse, ThreadDto, ThreadListDto,
    WorkerToolEffectDto, WorkerToolEffectQuery, WorkerToolEffectResponse,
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

fn idempotency_key_header(headers: &HeaderMap) -> Result<&str, ApiError> {
    let mut values = headers.get_all("idempotency-key").iter();
    let Some(value) = values.next() else {
        return Err(ApiError::bad_request(
            "invalid_idempotency_key",
            "missing Idempotency-Key header",
        ));
    };
    if values.next().is_some() {
        return Err(ApiError::bad_request(
            "invalid_idempotency_key",
            "exactly one Idempotency-Key header is required",
        ));
    }
    let key = value.to_str().map_err(|_| {
        ApiError::bad_request(
            "invalid_idempotency_key",
            "Idempotency-Key must be visible ASCII",
        )
    })?;
    if key.is_empty() || key.len() > 256 {
        return Err(ApiError::bad_request(
            "invalid_idempotency_key",
            "Idempotency-Key must be between 1 and 256 bytes",
        ));
    }
    Ok(key)
}

// ---------------------------------------------------------------------------
// Pagination query parsing
// ---------------------------------------------------------------------------

/// Version tag of the opaque list cursor payload; bump when its shape changes.
const CURSOR_VERSION: u8 = 1;
/// Upper bound on the textual cursor accepted from clients (256 hex chars).
const MAX_CURSOR_BYTES: usize = 256;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorPayload {
    v: u8,
    at: i64,
    id: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchCursorPayload {
    v: u8,
    at: i64,
    id: String,
    seq: u64,
}

fn invalid_pagination(message: impl Into<String>) -> ApiError {
    ApiError::bad_request("invalid_query", message)
}

/// Parse an optional `limit` query value strictly as decimal ASCII digits.
/// Missing means [`DEFAULT_PAGE_LIMIT`]; zero, negative, non-numeric, empty
/// and values above `max` are 400 `invalid_query`.
fn parse_limit(raw: Option<&str>, max: usize) -> Result<usize, ApiError> {
    let Some(raw) = raw else {
        return Ok(DEFAULT_PAGE_LIMIT.min(max));
    };
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid_pagination(format!(
            "limit must be a decimal integer between 1 and {max}"
        )));
    }
    let limit = raw
        .parse::<usize>()
        .map_err(|_| invalid_pagination(format!("limit must be between 1 and {max}")))?;
    if limit == 0 || limit > max {
        return Err(invalid_pagination(format!(
            "limit must be between 1 and {max}"
        )));
    }
    Ok(limit)
}

/// Parse the bounded message-search `limit`: missing selects
/// [`DEFAULT_SEARCH_LIMIT`] (20), while any supplied value goes through the
/// same strict decimal validation with a hard maximum of [`MAX_SEARCH_LIMIT`].
fn parse_search_limit(raw: Option<&str>) -> Result<usize, ApiError> {
    match raw {
        None => Ok(DEFAULT_SEARCH_LIMIT),
        Some(_) => parse_limit(raw, MAX_SEARCH_LIMIT),
    }
}

/// Parse an optional `after_seq` query value strictly as a decimal u64.
/// Empty, negative, signed, non-numeric and out-of-range values are 400
/// `invalid_query`; missing means start from the first message (`None`).
fn parse_after_seq(raw: Option<&str>) -> Result<Option<u64>, ApiError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid_pagination(
            "after_seq must be an unsigned decimal integer",
        ));
    }
    raw.parse::<u64>()
        .map(Some)
        .map_err(|_| invalid_pagination("after_seq is out of range"))
}

/// Encode a keyset position as an opaque cursor: lowercase hex of a small
/// JSON object. Clients must treat it as opaque and only replay `next_cursor`.
fn encode_cursor(at: i64, id: &str) -> String {
    let payload = CursorPayload {
        v: CURSOR_VERSION,
        at,
        id: id.to_owned(),
    };
    let bytes = serde_json::to_vec(&payload).unwrap_or_default();
    hex::encode(bytes)
}

/// Decode a cursor strictly: bounded length, even-length ASCII hex, exact JSON
/// fields (unknown/missing fields rejected), matching version, non-empty id
/// and a non-negative timestamp. Any failure is 400 `invalid_query`.
fn decode_cursor(raw: &str) -> Result<ListCursor, ApiError> {
    let invalid = || invalid_pagination("cursor is not a valid pagination cursor");
    if raw.is_empty()
        || raw.len() > MAX_CURSOR_BYTES
        || raw.len() % 2 != 0
        || !raw.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(invalid());
    }
    let bytes = hex::decode(raw).map_err(|_| invalid())?;
    let payload: CursorPayload = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    if payload.v != CURSOR_VERSION
        || payload.at < 0
        || payload.id.is_empty()
        || payload.id.len() > 128
    {
        return Err(invalid());
    }
    Ok(ListCursor {
        at: payload.at,
        id: payload.id,
    })
}

/// Encode a transcript-search keyset position as an opaque lowercase-hex JSON
/// cursor; clients must only replay `next_cursor` unchanged.
fn encode_search_cursor(cursor: &ThreadSearchCursor) -> String {
    let payload = SearchCursorPayload {
        v: CURSOR_VERSION,
        at: cursor.thread_created_at,
        id: cursor.thread_id.clone(),
        seq: cursor.seq,
    };
    let bytes = serde_json::to_vec(&payload).unwrap_or_default();
    hex::encode(bytes)
}

/// Strictly decode a search cursor: bounded even-length ASCII hex, exact JSON
/// fields (unknown/missing rejected), matching version, positive seq, non-empty
/// bounded thread id and non-negative thread timestamp. Any failure is 400
/// `invalid_query`.
fn decode_search_cursor(raw: &str) -> Result<ThreadSearchCursor, ApiError> {
    let invalid = || invalid_pagination("cursor is not a valid pagination cursor");
    if raw.is_empty()
        || raw.len() > MAX_CURSOR_BYTES
        || raw.len() % 2 != 0
        || !raw.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(invalid());
    }
    let bytes = hex::decode(raw).map_err(|_| invalid())?;
    let payload: SearchCursorPayload = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    if payload.v != CURSOR_VERSION
        || payload.at < 0
        || payload.id.is_empty()
        || payload.id.len() > 128
        || payload.seq == 0
    {
        return Err(invalid());
    }
    Ok(ThreadSearchCursor {
        thread_created_at: payload.at,
        thread_id: payload.id,
        seq: payload.seq,
    })
}

// ---------------------------------------------------------------------------
// Router, auth middleware and fallbacks
// ---------------------------------------------------------------------------

/// Build the V2 HTTP router. Every `/v2/*` route is protected by the service's
/// authentication policy (static bearer token and/or operator session cookies)
/// and `GET /healthz` stays open. `POST /v2/session` is the only public v2
/// route (login); `GET`/`DELETE /v2/session` use the same guard as other
/// routes.
/// All routes share the same `V2Service` state. SSE streams use the default
/// [`SseConfig`]; use [`router_with_sse_config`] to override the poll or
/// keepalive intervals.
pub fn router(service: V2Service) -> Router {
    router_with_sse_config(service, SseConfig::default())
}

/// Build the V2 HTTP router with a custom [`SseConfig`] for event streams.
pub fn router_with_sse_config(service: V2Service, sse: SseConfig) -> Router {
    let auth_state = service.clone();
    let mut v2 = Router::new()
        .route(
            "/session",
            get(auth::get_session)
                .post(auth::login_session.layer(DefaultBodyLimit::max(auth::MAX_LOGIN_BODY_BYTES)))
                .delete(auth::logout_session),
        )
        .route("/agents", post(create_agent).get(list_agents))
        .route("/agents/:id", get(get_agent))
        .route("/threads", post(create_thread).get(list_threads))
        .route("/threads/:id", get(get_thread))
        .route(
            "/threads/:id/messages",
            post(submit_message).get(get_messages),
        )
        .route("/threads/:id/runs", get(list_runs))
        .route("/threads/:id/events", get(stream_thread_events))
        .route("/search/messages", get(search_messages))
        .route("/runs", get(list_global_runs))
        .route("/runs/:id", get(get_run))
        .route("/runs/:id/cancel", post(cancel_run))
        .route("/runs/:id/approvals", get(list_run_approvals))
        .route("/approvals", get(list_approvals))
        .route("/approvals/:id", get(get_approval))
        .route("/approvals/:id/decide", post(decide_approval))
        .route("/budgets/outstanding", get(get_budget_outstanding))
        .route(
            "/budgets/reservations",
            get(list_budget_reservations).post(create_budget_reservation),
        )
        .route(
            "/budgets/reservations/:id",
            get(get_budget_reservation_by_id),
        )
        .route(
            "/budgets/reservations/:id/settle",
            post(settle_budget_reservation),
        )
        .route(
            "/budgets/reservations/:id/release",
            post(release_budget_reservation),
        );
    if service.has_worker_effect_probe() {
        v2 = v2.route("/worker-tool-effects", get(probe_worker_tool_effect));
    }
    let v2 = v2
        .route_layer(middleware::from_fn_with_state(
            auth_state,
            auth::require_auth,
        ))
        .layer(Extension(sse));

    panic_boundary(
        Router::new()
            .route("/", get(crate::web::console_page))
            .route("/console", get(crate::web::console_page))
            .route("/assets/*path", get(crate::web::web_asset))
            .route("/healthz", get(healthz))
            .nest("/v2", v2)
            .fallback(not_found)
            .method_not_allowed_fallback(method_not_allowed)
            .with_state(service),
    )
}

/// Catch panics from synchronous handlers and middleware and return the stable,
/// detail-free JSON 500 envelope. Panics raised while polling a response body
/// (for example inside a long-lived SSE stream) are outside this boundary.
fn panic_boundary(router: Router) -> Router {
    router.layer(CatchPanicLayer::custom(|_| {
        ApiError::internal("internal_error", "internal server error").into_response()
    }))
}

/// Build the router while overriding the service's static bearer token.
pub fn router_with_token(service: V2Service, token: Option<String>) -> Router {
    router(service.with_optional_api_token(token))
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
    match service.engine().health_check().await {
        Ok(()) => Ok(Json(HealthDto {
            status: "ok",
            runtime: "v2",
            db: "ok",
            version: env!("CARGO_PKG_VERSION"),
        })),
        Err(error) => {
            tracing::error!(%error, "database health check failed");
            Err(ApiError::unavailable("database health check failed"))
        }
    }
}

/// `GET /v2/budgets/outstanding` — authenticated, read-only global ledger
/// snapshot. This reports exposure only; it neither reserves nor settles
/// budget and is not an admission or spending-limit API.
async fn get_budget_outstanding(
    State(service): State<V2Service>,
) -> Result<Json<BudgetOutstandingDto>, ApiError> {
    let (reserved_micros, settled_micros) = service.engine().budget_outstanding().await?;
    Ok(Json((reserved_micros, settled_micros).into()))
}

/// GET /v2/budgets/reservations?run_id=&state=&limit=&cursor= — authenticated,
/// read-only keyset page ordered by (created_at, id). Optional run_id and
/// state filters are combined with AND; limit is decimal 1..=200 (default
/// 100), cursor is opaque from next_cursor. Unknown run_id is 404; invalid
/// filters/limit/cursor are 400 invalid_query. No row is created or changed.
async fn list_budget_reservations(
    State(service): State<V2Service>,
    ApiQuery(query): ApiQuery<ListBudgetReservationsQuery>,
) -> Result<Json<BudgetReservationListDto>, ApiError> {
    let run_id = match query.run_id.as_deref() {
        Some("") => {
            return Err(invalid_pagination("run_id must not be empty"));
        }
        other => other,
    };
    if let Some(run_id) = run_id {
        service.engine().get_run(run_id).await?;
    }
    let state = match query.state.as_deref() {
        None => None,
        Some("reserved") => Some(BudgetState::Reserved),
        Some("settled") => Some(BudgetState::Settled),
        Some("released") => Some(BudgetState::Released),
        Some(_) => {
            return Err(invalid_pagination(
                "state must be one of reserved, settled, released",
            ));
        }
    };
    let limit = parse_limit(query.limit.as_deref(), MAX_LIST_PAGE_LIMIT)?;
    let after = query.cursor.as_deref().map(decode_cursor).transpose()?;
    let page = service
        .engine()
        .list_budget_reservations_page(run_id, state, after.as_ref(), limit)
        .await?;
    let next_cursor = if page.has_more {
        page.items
            .last()
            .map(|row| encode_cursor(row.created_at, &row.id))
    } else {
        None
    };
    Ok(Json(BudgetReservationListDto {
        run_id: run_id.map(str::to_owned),
        state: state.map(BudgetState::as_str),
        reservations: page
            .items
            .into_iter()
            .map(BudgetReservationDto::from)
            .collect(),
        has_more: page.has_more,
        next_cursor,
    }))
}

/// POST /v2/budgets/reservations with Idempotency-Key header and
/// {run_id, attempt_id?, pricing_version, reserved_micros, budget_limit_micros}
/// -> 201 BudgetReservationDto for a newly admitted hold, or 200 with the
/// original reservation in its current state for an identical retry.
///
/// The Engine performs replay-or-conflict before checking the mutable Run,
/// cap or limit, so a retry never locks extra budget or revives a terminal Run.
/// Missing, duplicate, non-visible-ASCII, empty or overlong keys are 400
/// invalid_idempotency_key and never reach the Engine.
async fn create_budget_reservation(
    State(service): State<V2Service>,
    headers: HeaderMap,
    ApiJson(request): ApiJson<ReserveBudgetRequest>,
) -> Result<(StatusCode, Json<BudgetReservationDto>), ApiError> {
    let idempotency_key = idempotency_key_header(&headers)?;
    let (reservation, created) = service
        .engine()
        .reserve_budget_idempotent(
            idempotency_key,
            &request.run_id,
            request.attempt_id.as_deref(),
            &request.pricing_version,
            request.reserved_micros,
            request.budget_limit_micros,
        )
        .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(reservation.into())))
}

/// GET /v2/budgets/reservations/{id} -> 200 BudgetReservationDto.
///
/// Authenticated read-only lookup of one durable Engine reservation in its
/// current state. It does not create, settle, release or refresh timestamps;
/// unknown ids are 404 and a closed/unavailable pool is a detail-free 500.
async fn get_budget_reservation_by_id(
    State(service): State<V2Service>,
    ApiPath(id): ApiPath<String>,
) -> Result<Json<BudgetReservationDto>, ApiError> {
    let reservation = service.engine().get_budget_reservation(&id).await?;
    Ok(Json(reservation.into()))
}

/// `POST /v2/budgets/reservations/{id}/settle` `{actual_micros}` -> `200 BudgetReservationDto`.
///
/// Authenticated conditional write against an existing Engine reservation.
/// Repeated settlement with the same actual amount is idempotent; a different
/// amount, a released reservation or an already settled reservation conflicts.
/// Negative actual usage is rejected by the Engine with `409 conflict`. This
/// route can only settle an existing reservation; it cannot create or resize one.
async fn settle_budget_reservation(
    State(service): State<V2Service>,
    ApiPath(id): ApiPath<String>,
    ApiJson(request): ApiJson<SettleBudgetRequest>,
) -> Result<Json<BudgetReservationDto>, ApiError> {
    let reservation = service
        .engine()
        .settle_budget(&id, request.actual_micros)
        .await?;
    Ok(Json(reservation.into()))
}

/// `POST /v2/budgets/reservations/{id}/release` -> `200 BudgetReservationDto`.
///
/// Authenticated conditional write against an existing Engine reservation.
/// Releasing a released reservation is idempotent; a settled reservation
/// conflicts. Release means the caller has proven no charge occurred; an
/// unknown charge must remain reserved. This route cannot create a reservation.
async fn release_budget_reservation(
    State(service): State<V2Service>,
    ApiPath(id): ApiPath<String>,
) -> Result<Json<BudgetReservationDto>, ApiError> {
    let reservation = service.engine().release_budget(&id).await?;
    Ok(Json(reservation.into()))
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

/// `GET /v2/agents?limit=...&cursor=...` -> `AgentListDto`.
/// Ordered by `(created_at, id)` ascending; keyset cursor pagination with
/// default limit 100 and max 200.
async fn list_agents(
    State(service): State<V2Service>,
    ApiQuery(query): ApiQuery<ListAgentsQuery>,
) -> Result<Json<AgentListDto>, ApiError> {
    let limit = parse_limit(query.limit.as_deref(), MAX_LIST_PAGE_LIMIT)?;
    let after = query.cursor.as_deref().map(decode_cursor).transpose()?;
    let page = service
        .engine()
        .list_agents_page(after.as_ref(), limit)
        .await?;
    let next_cursor = if page.has_more {
        page.items
            .last()
            .map(|agent| encode_cursor(agent.created_at, &agent.id))
    } else {
        None
    };
    Ok(Json(AgentListDto {
        agents: page.items.into_iter().map(AgentDto::from).collect(),
        has_more: page.has_more,
        next_cursor,
    }))
}

/// `GET /v2/agents/{id}` -> `AgentDto`; unknown ids are `404 not_found`.
async fn get_agent(
    State(service): State<V2Service>,
    ApiPath(id): ApiPath<String>,
) -> Result<Json<AgentDto>, ApiError> {
    let agent = service.engine().get_agent(&id).await?;
    Ok(Json(AgentDto::from(agent)))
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

/// `GET /v2/search/messages?owner_agent_id=&q=&limit=&cursor=` — authenticated,
/// read-only streaming scan over committed transcript entries of one owner's
/// threads. `q` is trimmed and split on whitespace into literal Unicode
/// case-insensitive terms combined with AND. `limit` is 1..=100 (default 20);
/// `cursor` is the opaque keyset position from a preceding `next_cursor` and
/// selects hits strictly after it. Unknown owner -> 404; missing/blank filters
/// or invalid limit/cursor -> 400 `invalid_query`; malformed committed
/// transcript -> detail-free 500 `integrity_error`. Never builds an index or
/// writes/repairs any row or file.
async fn search_messages(
    State(service): State<V2Service>,
    ApiQuery(query): ApiQuery<SearchMessagesQuery>,
) -> Result<Json<MessageSearchDto>, ApiError> {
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
    let Some(q) = query.q.as_deref().map(str::trim).filter(|q| !q.is_empty()) else {
        return Err(ApiError::bad_request(
            "invalid_query",
            "q query parameter is required",
        ));
    };
    let limit = parse_search_limit(query.limit.as_deref())?;
    let after = query
        .cursor
        .as_deref()
        .map(decode_search_cursor)
        .transpose()?;
    let page = service
        .engine()
        .search_thread_messages_page(owner, q, after.as_ref(), limit)
        .await?;
    let next_cursor = page.next_cursor.as_ref().map(encode_search_cursor);
    Ok(Json(MessageSearchDto {
        owner_agent_id: owner.to_owned(),
        query: q.to_owned(),
        messages: page
            .messages
            .into_iter()
            .map(MessageSearchHitDto::from)
            .collect(),
        has_more: page.has_more,
        next_cursor,
    }))
}

/// `GET /v2/threads?owner_agent_id=...&limit=...&cursor=...` -> `ThreadListDto`.
/// Ordered by `(created_at, id)` ascending; keyset cursor pagination with
/// default limit 100 and max 200.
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
    let limit = parse_limit(query.limit.as_deref(), MAX_LIST_PAGE_LIMIT)?;
    let after = query.cursor.as_deref().map(decode_cursor).transpose()?;
    // Unknown owners are a 404 rather than an indistinguishable empty list.
    service.engine().get_agent(owner).await?;
    let page = service
        .engine()
        .list_threads_page(owner, after.as_ref(), limit)
        .await?;
    let next_cursor = if page.has_more {
        page.items
            .last()
            .map(|thread| encode_cursor(thread.created_at, &thread.id))
    } else {
        None
    };
    let threads = page.items.into_iter().map(ThreadDto::from).collect();
    Ok(Json(ThreadListDto {
        owner_agent_id: owner.to_owned(),
        threads,
        has_more: page.has_more,
        next_cursor,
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

/// `GET /v2/threads/{id}/messages?after_seq=...&limit=...` -> `MessageListDto`.
/// One bounded page of committed entries in ascending `seq` order: only
/// `seq > after_seq` are returned, at most `limit` (default 100, max 200).
/// The engine streams the JSONL log; the full history is never loaded here.
async fn get_messages(
    State(service): State<V2Service>,
    ApiPath(thread_id): ApiPath<String>,
    ApiQuery(query): ApiQuery<ListMessagesQuery>,
) -> Result<Json<MessageListDto>, ApiError> {
    let after_seq = parse_after_seq(query.after_seq.as_deref())?;
    let limit = parse_limit(query.limit.as_deref(), MAX_MESSAGE_PAGE_LIMIT)?;
    let page = service
        .engine()
        .read_thread_messages_page(&thread_id, after_seq, limit)
        .await?;
    Ok(Json(MessageListDto {
        thread_id,
        messages: page.messages,
        next_after_seq: page.next_after_seq,
        has_more: page.has_more,
    }))
}

/// `GET /v2/threads/{id}/runs?limit=...&cursor=...` -> `RunListDto`.
/// Ordered by `(created_at, id)` ascending; keyset cursor pagination with
/// default limit 100 and max 200.
async fn list_runs(
    State(service): State<V2Service>,
    ApiPath(thread_id): ApiPath<String>,
    ApiQuery(query): ApiQuery<ListRunsQuery>,
) -> Result<Json<RunListDto>, ApiError> {
    let limit = parse_limit(query.limit.as_deref(), MAX_LIST_PAGE_LIMIT)?;
    let after = query.cursor.as_deref().map(decode_cursor).transpose()?;
    // Check existence explicitly: the engine's list query would return an empty
    // list for an unknown thread, but callers need a 404.
    service.engine().get_thread(&thread_id).await?;
    let page = service
        .engine()
        .list_runs_page(&thread_id, after.as_ref(), limit)
        .await?;
    let next_cursor = if page.has_more {
        page.items
            .last()
            .map(|run| encode_cursor(run.created_at, &run.id))
    } else {
        None
    };
    let runs = page.items.into_iter().map(RunDto::from).collect();
    Ok(Json(RunListDto {
        thread_id,
        runs,
        has_more: page.has_more,
        next_cursor,
    }))
}

/// `GET /v2/runs?thread_id=&status=&limit=&cursor=` -> `GlobalRunListDto`.
/// Ordered by `(created_at, id)` ascending; keyset cursor pagination with
/// default limit 100 and max 200. Filters are optional and combined with AND;
/// an unknown thread filter simply produces an empty page.
async fn list_global_runs(
    State(service): State<V2Service>,
    ApiQuery(query): ApiQuery<ListGlobalRunsQuery>,
) -> Result<Json<GlobalRunListDto>, ApiError> {
    let ListGlobalRunsQuery {
        thread_id,
        status,
        limit,
        cursor,
    } = query;
    if thread_id
        .as_deref()
        .is_some_and(|value| value.trim().is_empty())
    {
        return Err(ApiError::bad_request(
            "invalid_query",
            "thread_id must not be empty",
        ));
    }
    let status = match status.as_deref() {
        Some(value)
            if matches!(
                value,
                "pending"
                    | "running"
                    | "waiting"
                    | "cancelling"
                    | "completed"
                    | "failed"
                    | "cancelled"
                    | "unknown"
            ) =>
        {
            Some(value.to_owned())
        }
        Some(_) => {
            return Err(ApiError::bad_request(
                "invalid_query",
                "status must be pending, running, waiting, cancelling, completed, failed, cancelled or unknown",
            ));
        }
        None => None,
    };
    let limit = parse_limit(limit.as_deref(), MAX_LIST_PAGE_LIMIT)?;
    let after = cursor.as_deref().map(decode_cursor).transpose()?;
    let page = service
        .engine()
        .list_runs_global_page(
            thread_id.as_deref(),
            status.as_deref(),
            after.as_ref(),
            limit,
        )
        .await?;
    let next_cursor = if page.has_more {
        page.items
            .last()
            .map(|run| encode_cursor(run.created_at, &run.id))
    } else {
        None
    };
    let runs = page.items.into_iter().map(RunDto::from).collect();
    Ok(Json(GlobalRunListDto {
        thread_id,
        status,
        runs,
        has_more: page.has_more,
        next_cursor,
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

/// `GET /v2/worker-tool-effects?effect_key=...` -> a point-in-time, read-only
/// observation of the explicitly attached Worker backend. No enqueue, retry,
/// cancel or Engine write is performed; a settled observation is diagnostic
/// evidence, not permission for the caller to replay a tool call.
async fn probe_worker_tool_effect(
    State(service): State<V2Service>,
    ApiQuery(query): ApiQuery<WorkerToolEffectQuery>,
) -> Result<Json<WorkerToolEffectResponse>, ApiError> {
    let effect_key = query.effect_key.ok_or_else(|| {
        ApiError::bad_request("invalid_query", "effect_key query parameter is required")
    })?;
    if effect_key.trim().is_empty() {
        return Err(ApiError::bad_request(
            "invalid_query",
            "effect_key must contain a non-whitespace character",
        ));
    }
    // Keep the original key byte-for-byte: job id derivation hashes it and
    // whitespace around a non-empty key is significant.
    let probe = service
        .probe_worker_effect(&effect_key)
        .await
        .ok_or_else(|| ApiError::not_found("worker tool effect probing is not configured"))?;
    Ok(Json(WorkerToolEffectResponse {
        effect_key: effect_key.clone(),
        effect: WorkerToolEffectDto::from(probe),
    }))
}

/// `GET /v2/runs/{id}/approvals?limit=...&cursor=...` -> `ApprovalListDto`.
/// Ordered by `(requested_at, id)` ascending; keyset cursor pagination with
/// default limit 100 and max 200.
async fn list_approvals(
    State(service): State<V2Service>,
    ApiQuery(query): ApiQuery<ListGlobalApprovalsQuery>,
) -> Result<Json<GlobalApprovalListDto>, ApiError> {
    let status = match query.status.as_deref() {
        Some(value)
            if matches!(
                value,
                "pending" | "approved" | "denied" | "expired" | "cancelled"
            ) =>
        {
            Some(value)
        }
        Some(_) => {
            return Err(ApiError::bad_request(
                "invalid_query",
                "status must be one of pending, approved, denied, expired, cancelled",
            ));
        }
        None => None,
    };
    let limit = parse_limit(query.limit.as_deref(), MAX_LIST_PAGE_LIMIT)?;
    let after = query.cursor.as_deref().map(decode_cursor).transpose()?;
    let page = service
        .engine()
        .list_approvals_page(status, after.as_ref(), limit)
        .await?;
    let next_cursor = if page.has_more {
        page.items
            .last()
            .map(|approval| encode_cursor(approval.requested_at, &approval.id))
    } else {
        None
    };
    let approvals = page.items.into_iter().map(ApprovalDto::from).collect();
    Ok(Json(GlobalApprovalListDto {
        status: status.map(str::to_owned),
        approvals,
        has_more: page.has_more,
        next_cursor,
    }))
}

/// `GET /v2/runs/{id}/approvals?limit=...&cursor=...` -> `ApprovalListDto`.
/// Ordered by `(requested_at, id)` ascending; keyset cursor pagination with
/// default limit 100 and max 200.
async fn list_run_approvals(
    State(service): State<V2Service>,
    ApiPath(run_id): ApiPath<String>,
    ApiQuery(query): ApiQuery<ListApprovalsQuery>,
) -> Result<Json<ApprovalListDto>, ApiError> {
    let limit = parse_limit(query.limit.as_deref(), MAX_LIST_PAGE_LIMIT)?;
    let after = query.cursor.as_deref().map(decode_cursor).transpose()?;
    service.engine().get_run(&run_id).await?;
    let page = service
        .engine()
        .approvals_for_run_page(&run_id, after.as_ref(), limit)
        .await?;
    let next_cursor = if page.has_more {
        page.items
            .last()
            .map(|approval| encode_cursor(approval.requested_at, &approval.id))
    } else {
        None
    };
    let approvals = page.items.into_iter().map(ApprovalDto::from).collect();
    Ok(Json(ApprovalListDto {
        run_id,
        approvals,
        has_more: page.has_more,
        next_cursor,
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Keep the HTTP surface on Engine's supported operations. In particular,
    /// the health probe must go through `Engine::health_check`, not reach into
    /// the SQLite pool or object/JSONL pathways owned by the Engine.
    #[test]
    fn production_http_module_does_not_access_engine_storage_directly() {
        let source = include_str!("http.rs");
        let (production, _) = source
            .split_once("#[cfg(test)]")
            .expect("http.rs has its test module");
        for forbidden in [".db()", ".objects()", ".thread_path(", "sqlx::query"] {
            assert!(
                !production.contains(forbidden),
                "production HTTP code bypasses Engine via {forbidden}"
            );
        }
    }

    #[tokio::test]
    async fn panics_in_sync_handlers_become_detail_free_json_500() {
        async fn panicking_handler() -> StatusCode {
            panic!("sensitive panic detail")
        }
        let app = panic_boundary(Router::new().route("/secret-panic", get(panicking_handler)));
        let response = tower::ServiceExt::oneshot(
            app,
            axum::http::Request::builder()
                .uri("/secret-panic")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            body,
            serde_json::json!({"error": {"code": "internal_error", "message": "internal server error"}})
        );
        assert!(!String::from_utf8_lossy(&bytes).contains("sensitive panic detail"));
    }
}
