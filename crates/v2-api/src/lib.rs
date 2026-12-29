//! # personal-agent-v2-api
//!
//! A runnable HTTP service over the durable V2 engine (`personal-agent-engine`).
//! It never touches the frozen V1 database/runtime: state lives in a clean V2
//! data directory ([`V2Config::data_dir`]), model calls go through `pi-ai`
//! adapters, and every submission is driven asynchronously by a detached
//! `RunDriver` owned by an `ActorManager::with_driver`.
//!
//! ## Library surface
//!
//! - [`V2Service`] (alias [`V2App`]) — cloneable engine + auto-driving manager:
//!   [`V2Service::new`], [`V2Service::with_tools`], [`V2Service::open`],
//!   [`V2Service::from_config`], [`V2Service::from_config_with_env`],
//!   [`V2Service::active_event_streams`] (active SSE source gauge).
//! - [`router`] / [`router_with_token`] / [`router_with_sse_config`] —
//!   `axum::Router` with JSON DTOs, a consistent
//!   `{"error":{"code","message"}}` envelope, and SSE carrying committed
//!   state plus ephemeral in-flight model deltas (`SseConfig` sets
//!   poll/keepalive intervals; see [`events`]). Every matched `/v2/*` route
//!   passes the auth middleware in [`auth`] before its handler or SSE body
//!   runs.
//! - [`V2SessionAuthConfig`] / [`V2Service::with_session_auth`] — optional
//!   V1-comparable single-operator password login with HttpOnly session
//!   cookies, CSRF for cookie-authenticated mutations, SHA-256-hashed durable
//!   SQLite sessions and a bounded failed-login window (see [`auth`]).
//! - [`run_from_env`] / [`serve_from_env`] — public async entry points that read
//!   `PA_V2_*`, validate bind/auth policy, bind, serve and stop on Ctrl-C.
//! - [`build_provider`] / [`build_provider_with_env`] — real pi-ai provider
//!   from bundled presets or a custom OpenAI-/Anthropic-compatible endpoint.
//! - [`WorkerToolBackend`] / [`WorkerTool`] — opt-in, statically configured
//!   Engine [`ToolBackend`] adapter over one Brain handle. It binds each tool
//!   name to an explicit Worker and approval policy, awaits real Worker jobs
//!   without retry, maps definitive inline success/failure/cancellation, and
//!   reports unknown on unconfirmed timeouts or unverifiable results. Verified
//!   artifact bytes stay metadata-only by default; a tool may explicitly opt in
//!   to exact bounded UTF-8 text delivery for recognized textual media types.
//!   Engine-dispatched jobs use deterministic ids derived from the durable
//!   effect key, and [`WorkerToolBackend::probe_effect`] reads the corresponding
//!   Brain state/result without enqueueing, cancelling, retrying or modifying
//!   Engine state. It is not wired automatically by run_from_env or any default
//!   deployment.
//!   An embedder may explicitly call [`V2Service::with_worker_tools`] to install
//!   the concrete backend and enable the same-auth read-only operator route
//!   `GET /v2/worker-tool-effects?effect_key=...`; generic `with_tools`,
//!   `new`, `open`, `from_config` and the binary do not enable it.
//!
//! [`ToolBackend`]: personal_agent_engine::ToolBackend
//!
//! ## HTTP routes
//!
//! | Method | Path | Purpose |
//! | --- | --- | --- |
//! | GET | `/healthz` | runtime `v2`, database probe (`SELECT 1`), version |
//! | POST | `/v2/session` | public login `{password}` -> `{operator, csrf_token, expires_at}` + `pa_session`/`pa_csrf` cookies |
//! | GET | `/v2/session` | authenticated session/operator info (401 without credentials) |
//! | DELETE | `/v2/session` | cookie session + `X-CSRF-Token` -> revoke and clear cookies |
//! | POST | `/v2/agents` | `{name}` -> 201 AgentDto |
//! | POST | `/v2/threads` | `{owner_agent_id, purpose?}` -> 201 ThreadDto |
//! | GET | `/v2/threads?owner_agent_id=...&limit=&cursor=` | ThreadListDto: `threads`, `has_more`, `next_cursor` (keyset page) |
//! | GET | `/v2/threads/{id}` | ThreadDto |
//! | POST | `/v2/threads/{id}/messages` | `{text}` -> 202 `{message_id, run_id, message}` (detached run) |
//! | GET | `/v2/threads/{id}/messages?after_seq=&limit=` | MessageListDto: `messages`, `next_after_seq`, `has_more` (streamed page) |
//! | GET | `/v2/threads/{id}/runs?limit=&cursor=` | RunListDto: `runs`, `has_more`, `next_cursor` (keyset page) |
//! | GET | `/v2/threads/{id}/events` | SSE: committed `message`/`run` events plus ephemeral, non-replayed `delta`/`delta_gap` events |
//! | GET | `/v2/runs/{id}` | RunDto |
//! | POST | `/v2/runs/{id}/cancel` | RunDto (durable cancel + live token) |
//! | GET | `/v2/runs/{id}/approvals?limit=&cursor=` | ApprovalListDto: `approvals`, `has_more`, `next_cursor` (keyset page) |
//! | GET | `/v2/approvals/{id}` | ApprovalDto |
//! | POST | `/v2/approvals/{id}/decide` | `{approve, decided_by}` -> ApprovalDto; actor auto-resumes |
//! | GET | `/v2/worker-tool-effects?effect_key=...` | opt-in read-only Worker effect observation; absent unless built with `with_worker_tools` |
//!
//!
//! Pagination: the four list routes default to `limit=100`, accept `1..=200`,
//! and reject invalid `limit`/`after_seq`/`cursor` with JSON `400 invalid_query`.
//! `after_seq` is a strict decimal u64 lower bound on `seq`; `next_after_seq` is
//! non-null only while `has_more` is true. List `cursor`/`next_cursor` values are
//! opaque keyset positions and are non-null only while `has_more` is true; see
//! the crate README for the full contract and consistency limits. Each page is
//! an independent read, not a snapshot. Message pages stream the JSONL log
//! (newline-complete records only; trailing partial lines ignored; integrity
//! errors match `read_thread_messages`).
//! `GET /v2/threads/{id}/events` is a Server-Sent Events stream with two
//! classes of events. Durable state is still polled from the public Engine
//! read APIs: `message` events carry committed transcript entries (`id` =
//! durable message seq) and `run` events carry [`dto::RunDto`] snapshots/deltas
//! (current runs are re-emitted on every connect). In addition, `delta` events
//! forward sanitized in-flight model deltas from the live in-memory
//! `RunDriver` broadcast hub (`RunDriver::subscribe_stream`): they carry no SSE
//! `id`, are best effort (dropped under broadcast lag or a full SSE queue), are
//! never staged, persisted or replayed, and stop when the provider stream
//! ends. `delta_gap` is an advisory no-`id` notice emitted before a delta whose
//! per-run `sequence` jumped on that connection. The eventual committed
//! `message` is the full authoritative text. Resume committed messages with
//! `?after_seq=N` (takes precedence) or the standard `Last-Event-ID` header;
//! invalid cursors are 400 JSON. Neither reconnect nor a late subscriber ever
//! replays deltas; only committed messages after the cursor and the current run
//! snapshot are replayed.
//!
//! ## Authentication modes
//!
//! - No `PA_V2_API_TOKEN` and no session auth: open mode. This is the
//!   existing loopback development behaviour; `/v2/session` GET reports
//!   `auth_required:false`, `auth_mode:"none"`, `operator:"local-operator"`.
//! - Static bearer only (unchanged): every protected route requires
//!   `Authorization: Bearer <PA_V2_API_TOKEN>`; `/healthz` stays open.
//! - Session auth only: a valid `pa_session` cookie is required. `POST
//!   /v2/session` is the only public v2 route. Cookie-authenticated unsafe
//!   methods (anything other than GET/HEAD/OPTIONS, so every POST/DELETE
//!   including cancel and approval decisions) also require `X-CSRF-Token`.
//! - Both configured: either a valid static bearer token (no CSRF needed) or
//!   a valid session cookie (CSRF on unsafe methods) is accepted. An explicit
//!   `Authorization` header always selects strict bearer auth and never falls
//!   back to a cookie; send no Authorization header to use cookies.
//! - A non-loopback bind requires at least one auth method.
//!
//! Sessions store only SHA-256 hashes of the session token and CSRF token in
//! `v2_operator_sessions` (created lazily with `CREATE TABLE IF NOT EXISTS`
//! in the V2 SQLite database). Expiry and revocation are checked on every
//! request; expired rows are deleted opportunistically on login. The failed-
//! login window (8 failures per 60 seconds) is process-global and in-memory,
//! so it resets on restart. This is single-operator auth: no RBAC, no
//! multi-user accounts, no MFA/OIDC, no API-key management, and no TLS
//! termination in-process. See [`auth`] and the crate README for the exact
//! cookie, CSRF, error and rate-limit contract.
//!
//! Not implemented: durable or replayable token-delta streaming, resumable
//! delta cursors, WebSocket transport, multi-user RBAC, MFA/OIDC, and Web UI
//! login cutover.
//!
//! ## Required environment (binary / [`run_from_env`])
//!
//! - `PA_V2_DATA_DIR` (required): clean V2 data directory.
//! - `PA_V2_BIND` (default `127.0.0.1:8080`). Binding a non-loopback address
//!   without `PA_V2_API_TOKEN` or `PA_V2_AUTH_PASSWORD` is refused.
//! - `PA_V2_API_TOKEN` (optional): static bearer token for every `/v2/*` route;
//!   `/healthz` stays open.
//! - `PA_V2_AUTH_PASSWORD` (optional): setting it enables single-operator
//!   session login. Raw value, at least 8 characters and at most 1024 bytes;
//!   an empty or whitespace-only value fails startup. Never logged or stored.
//! - `PA_V2_AUTH_OPERATOR` (optional, default `operator`): trimmed non-empty
//!   operator display name, at most 64 characters.
//! - `PA_V2_AUTH_SESSION_TTL_SECS` (optional, default `43200` = 12h): integer
//!   session lifetime from 1 to 31536000 seconds.
//! - `PA_V2_AUTH_COOKIE_SECURE` (optional bool): adds `Secure` to both auth
//!   cookies. Default: `true` when `PA_V2_BIND` is non-loopback, `false` on
//!   loopback. Explicit `false` on a non-loopback bind is the required opt-in
//!   for plaintext cookies and logs a startup warning; otherwise non-loopback
//!   insecure cookies are refused.
//! - [`V2ServerConfig::from_env_with`], [`V2Config::from_env_with`] and
//!   [`ProviderSettings::from_env_with`] accept an injected
//!   [`personal_agent_pi_ai::EnvSource`] for tests without touching the
//!   process environment.
//! - `PA_V2_SYSTEM_PROMPT` (optional): driver system prompt override.
//! - Model: `PA_V2_MODEL=provider/model` resolved against the bundled pi-ai
//!   preset catalog, or `PA_V2_MODEL=<id>` + `PA_V2_BASE_URL=<url>` (+ optional
//!   `PA_V2_PROVIDER`, `PA_V2_API=openai-completions|anthropic-messages`) for a
//!   custom endpoint. The API key is read from `OPENAI_API_KEY`,
//!   `ANTHROPIC_API_KEY`, `GEMINI_API_KEY` for those presets, or from the
//!   variable named by `PA_V2_API_KEY_ENV` (custom providers default to
//!   `PA_V2_API_KEY`). A missing/empty key fails startup with a clear message.

pub mod auth;
pub mod dto;
pub mod error;
pub mod events;
pub mod http;
pub mod provider;
pub mod service;
pub mod v2_ops;
mod web;
pub mod worker_gateway;
pub mod worker_tools;

pub use auth::{
    system_clock, LoginRequest, LoginResponse, LogoutResponse, SessionClock, SessionResponse,
    V2SessionAuthConfig,
};
pub use dto::*;
pub use error::ApiError;
pub use events::SseConfig;
pub use http::{router, router_with_sse_config, router_with_token, ApiJson, ApiPath, ApiQuery};
pub use provider::{
    build_provider, build_provider_with_env, build_provider_with_source, ProviderSettings,
};
pub use service::{
    init_tracing, run_from_env, serve, serve_from_env, serve_with_shutdown, V2App, V2Config,
    V2ServerConfig, V2Service, DEFAULT_BIND, DEFAULT_SYSTEM_PROMPT, ENV_API_TOKEN, ENV_BIND,
    ENV_DATA_DIR, ENV_SYSTEM_PROMPT,
};
pub use worker_gateway::{
    load_worker_tools, WorkerGatewayConfig, WorkerGatewayRuntime, ENV_WORKER_GATEWAY,
    ENV_WORKER_TOOLS_FILE,
};
pub use worker_tools::{
    WorkerArtifactDelivery, WorkerTool, WorkerToolApproval, WorkerToolBackend,
    WorkerToolConfigError, WorkerToolEffectProbe, MAX_WORKER_TEXT_ARTIFACT_BYTES,
    MAX_WORKER_TOOL_TIMEOUT_MS,
};
