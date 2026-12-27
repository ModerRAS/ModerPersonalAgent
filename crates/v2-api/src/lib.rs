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
//!   `{"error":{"code","message"}}` envelope, and committed-state SSE
//!   (`SseConfig` sets poll/keepalive intervals; see [`events`]).
//! - [`run_from_env`] / [`serve_from_env`] — public async entry points that read
//!   `PA_V2_*`, validate bind/auth policy, bind, serve and stop on Ctrl-C.
//! - [`build_provider`] / [`build_provider_with_env`] — real pi-ai provider
//!   from bundled presets or a custom OpenAI-/Anthropic-compatible endpoint.
//!
//! ## HTTP routes
//!
//! | Method | Path | Purpose |
//! | --- | --- | --- |
//! | GET | `/healthz` | runtime `v2`, database probe (`SELECT 1`), version |
//! | POST | `/v2/agents` | `{name}` -> 201 AgentDto |
//! | POST | `/v2/threads` | `{owner_agent_id, purpose?}` -> 201 ThreadDto |
//! | GET | `/v2/threads?owner_agent_id=...` | ThreadListDto |
//! | GET | `/v2/threads/{id}` | ThreadDto |
//! | POST | `/v2/threads/{id}/messages` | `{text}` -> 202 `{message_id, run_id, message}` (detached run) |
//! | GET | `/v2/threads/{id}/messages` | MessageListDto |
//! | GET | `/v2/threads/{id}/runs` | RunListDto |
//! | GET | `/v2/threads/{id}/events` | SSE (`text/event-stream`): committed `message` and `run` events |
//! | GET | `/v2/runs/{id}` | RunDto |
//! | POST | `/v2/runs/{id}/cancel` | RunDto (durable cancel + live token) |
//! | GET | `/v2/runs/{id}/approvals` | ApprovalListDto |
//! | GET | `/v2/approvals/{id}` | ApprovalDto |
//! | POST | `/v2/approvals/{id}/decide` | `{approve, decided_by}` -> ApprovalDto; actor auto-resumes |
//!
//! `GET /v2/threads/{id}/events` is a committed-state Server-Sent Events
//! stream: `message` events carry committed transcript entries (`id` = durable
//! message seq) and `run` events carry [`dto::RunDto`] snapshots/deltas
//! (current runs are re-emitted on every connect). It polls the public Engine
//! read APIs; it is **not** token-delta streaming and never emits
//! staging/partial model output. Resume with `?after_seq=N` (takes precedence)
//! or the standard `Last-Event-ID` header; invalid cursors are 400 JSON.
//!
//! Not implemented in this round: token-delta streaming, API-key/session/CSRF
//! management, rate limits, per-user authorization, or integration with the V1
//! auth/session middleware (the only auth here is the optional static bearer
//! token configured through `PA_V2_API_TOKEN`).
//!
//! ## Required environment (binary / [`run_from_env`])
//!
//! - `PA_V2_DATA_DIR` (required): clean V2 data directory.
//! - `PA_V2_BIND` (default `127.0.0.1:8080`). Binding a non-loopback address
//!   without `PA_V2_API_TOKEN` is refused.
//! - `PA_V2_API_TOKEN` (optional): static bearer token for every `/v2/*` route;
//!   `/healthz` stays open.
//! - `PA_V2_SYSTEM_PROMPT` (optional): driver system prompt override.
//! - Model: `PA_V2_MODEL=provider/model` resolved against the bundled pi-ai
//!   preset catalog, or `PA_V2_MODEL=<id>` + `PA_V2_BASE_URL=<url>` (+ optional
//!   `PA_V2_PROVIDER`, `PA_V2_API=openai-completions|anthropic-messages`) for a
//!   custom endpoint. The API key is read from `OPENAI_API_KEY`,
//!   `ANTHROPIC_API_KEY`, `GEMINI_API_KEY` for those presets, or from the
//!   variable named by `PA_V2_API_KEY_ENV` (custom providers default to
//!   `PA_V2_API_KEY`). A missing/empty key fails startup with a clear message.

pub mod dto;
pub mod error;
pub mod events;
pub mod http;
pub mod provider;
pub mod service;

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
