# personal-agent-v2-api (`personal-agent-v2`)

Runnable V2 HTTP service over `personal-agent-engine` (clean V2 SQLite/JSONL
control plane — **not** the frozen V1 database/runtime). Every thread gets an
actor from `ActorManager::with_driver`; an HTTP submission persists the user
entry + pending Run, returns `202 Accepted`, and a detached `RunDriver` calls
the model / tools and commits transcript entries. Clients poll the JSON routes
or subscribe to the Server-Sent Events stream (`GET /v2/threads/{id}/events`),
which carries committed `message` / `run` state plus best-effort, ephemeral
in-memory model `delta` events while a provider stream is in flight.

## Names

- Cargo package: `personal-agent-v2-api` (`crates/v2-api`)
- Library: `personal_agent_v2_api`
- Binary: `personal-agent-v2` (thin wrapper over `personal_agent_v2_api::run_from_env`)

## Embedding / Lead integration

```rust
// The binary and any V1 host that dispatches PA_RUNTIME=v2 both call:
personal_agent_v2_api::run_from_env().await?; // reads PA_V2_*, binds, Ctrl-C shutdown
```

`run_from_env` lives in the library and is safe to await from an existing
`#[tokio::main]`. It initialises tracing only if no subscriber exists yet.
Lower-level pieces for tests/embedders:

- `V2Service::new(engine, Arc<dyn ModelClient>, system_prompt)` — injected model,
  always built with `ActorManager::with_driver` (auto-drive).
- `V2Service::with_tools(engine, model, prompt, Arc<dyn ToolBackend>)` — adds tools.
- `V2Service::with_worker_tools(engine, model, prompt, Arc<WorkerToolBackend>)` — adds the concrete Worker backend and opt-in read-only `GET /v2/worker-tool-effects` inspection route.
- `V2Service::open(data_dir, model, prompt)` — opens a fresh V2 engine.
- `V2Service::from_config(config)` / `from_config_with_env(config, &MemoryEnv)` —
  real `ProviderModelClient` over a pi-ai `Provider`.
- `V2Service::with_api_token(token)` / `with_optional_api_token(Option<String>)`.
  `V2Service::with_session_auth(V2SessionAuthConfig)` enables optional operator
  login and returns `Result<Self>` (empty/short password, blank operator or bad
  TTL is rejected before serving); `with_session_auth_and_clock(config, clock)`
  injects a Unix-millisecond clock for tests; `session_auth_enabled()` reports it.
  `V2SessionAuthConfig::new(password, operator)` defaults to TTL 43200 s, plain
  loopback cookies and no non-loopback insecure-cookie opt-in; builder methods
  `with_session_ttl_secs(u64)` and `with_secure_cookie(bool)`; `validate()` and
  `validate_for_bind(&SocketAddr)` enforce the policy. `SessionClock` is
  `Arc<dyn Fn() -> i64 + Send + Sync>`.
  `V2ServerConfig { bind, api_token, session_auth: Option<V2SessionAuthConfig>, service }`
  carries the server-level auth. `V2ServerConfig::from_env_with(&dyn EnvSource)`,
  `V2Config::from_env_with` and `ProviderSettings::from_env_with` resolve values
  from an injected environment (`from_env()` keeps using `ProcessEnv`).
- `V2Service::engine()`, `V2Service::manager()`, `V2Service::active_event_streams()`.
- `router(service) -> axum::Router`, `router_with_token(service, Option<String>)`,
  `router_with_sse_config(service, SseConfig)` (`SseConfig::new(poll_interval, keepalive_interval)`).
- `serve(service, addr)`, `serve_with_shutdown(service, listener, shutdown_future)`, `serve_from_env()`.
- `build_provider(settings)`, `build_provider_with_env(settings, &MemoryEnv)`, `ProviderSettings`.

### Optional Worker tool backend (injected library adapter)

`WorkerToolBackend::new(BrainGrpcHandle, impl IntoIterator<Item = WorkerTool>) -> Result<Self, WorkerToolConfigError>` implements the Engine `ToolBackend`; inject `Arc::new(backend)` using `V2Service::with_tools` or `RunDriver::with_tools`. `new`/`from_config`/`run_from_env` do **not** construct it automatically: the caller must supply a live Brain handle and an explicit closed allowlist of tools. Each `WorkerTool` fixes the model-facing `ToolDefinition`, one explicit `target_worker_id`, `timeout_ms` in 1..=`MAX_WORKER_TOOL_TIMEOUT_MS` (24 h), `WorkerToolApproval::{Required,NotRequired}`, a non-empty `policy_version` when approval is required, and `artifact_delivery: WorkerArtifactDelivery` (default `MetadataOnly`). Duplicate/empty names, empty Worker ids, zero/unbounded timeouts, missing policy versions, and a zero or over-`MAX_WORKER_TEXT_ARTIFACT_BYTES` (1 MiB) UTF-8 text delivery budget are rejected. Declarations are cloned in deterministic name order and never depend on model arguments.

`approval_requirement` returns `ApprovalRequirement::new(policy_version).with_worker(target_worker_id)` for required tools (the existing Engine binds exact run/tool/payload and re-vets after restart); `without_approval` is an explicit opt-out for a fixed trusted schema. This port is not its own authorization gate: `execute` trusts the Engine to have dispatched only after approval. Arguments must be a JSON object and are forwarded as the Worker job's `arguments_json`; the real V2 process runner interprets those as OS command coordinates. There is no fixed command template here, so keep approval required unless that target/schema is trusted. Model arguments cannot change the configured Worker/tool name/timeout/policy.

A direct call to `execute` allocates a fresh random `engine-worker-<uuid>` job id. When the real Engine dispatches the tool it calls `ToolBackend::execute_for_effect` with the durable `(run_id, absolute turn, tool_call_id, effect_key)`; the default trait method delegates to `execute` unchanged for other backends, while `WorkerToolBackend` derives `engine-worker-<64 lowercase hex>` as SHA-256 over the domain `personal-agent.worker-tool.effect.v1\0` followed by `effect_key`. `WorkerToolBackend::job_id_for_effect(effect_key)` exposes the same stable mapping (golden tested, empty/whitespace keys rejected), so an operator holding only the persisted Engine effect can derive the Brain job id even if the process died before a ToolResult/details were written. This is read-only correlation guidance: it does not itself query, cancel, retry, replay, rewrite Unknown, or clean up a remote job. `WorkerToolBackend::probe_effect(effect_key) -> Option<WorkerToolEffectProbe>` is the explicit read-only observation of that derived job: `None` for an empty/whitespace key; `NotEnqueued { job_id }` when this Brain handle has no such attempt (absence does not prove dispatch never happened in another/reopened Brain state and probing creates nothing); `NonTerminal { job_id, state }` for a Queued/Dispatched/Accepted/StartCommitted/Running attempt; `Settled { job_id, outcome }` for a terminal attempt, reusing the same verified/Unknown classification and configured artifact delivery policy as execution (MetadataOnly if the tool is not configured on this backend). Probe only reads `attempt` and, for Completed, `resolved_job_result`; it never calls enqueue/cancel, writes neither Engine nor transcript, and reports the remote nonterminal state even when the Engine effect already became Unknown. Each execution enqueues its chosen id once on the Brain and polls for an authoritative terminal outcome. It never retries. Inline `Completed` content becomes one `ContentBlock::Text` containing the exact bounded JSON text, with metadata in `details`. For a verified `Artifact`, the default `WorkerArtifactDelivery::MetadataOnly` returns a `Success` text summary and `details.artifact` metadata (id/size/hash/content_type/original upload provenance) with `content_delivered=false` and `artifact_delivery="metadata_only"`; bytes stay out of model content and details and remain retrievable through the Brain job id. `WorkerTool::with_utf8_text_artifacts(max_bytes)` is an explicit per-tool opt-in (it never disables approval): the verified bytes become exactly one `ContentBlock::Text` with `content_delivered=true`, `artifact_delivery="utf8_text"`, and unchanged provenance in `details` when the declared media type is a recognized textual type (`text/*`, `application/json`, `application/*+json`, `application/xml`, `application/*+xml`, or `image/svg+xml`), the bytes are strict UTF-8, and `len <= max_bytes <= MAX_WORKER_TEXT_ARTIFACT_BYTES`. This is an explicit bounded delivery decision, not an assertion that the UTF-8 payload is semantically safe or well-formed JSON/XML. Oversize, non-textual, or invalid UTF-8 artifacts are never truncated or lossily decoded: they return `Success` metadata with `content_delivered=false`, `artifact_delivery="metadata_only_fallback"`, `artifact_delivery_reason` (`exceeds_configured_limit`, `content_type_not_textual`, or `invalid_utf8`), and a summary naming the reason. Binary bytes are never guessed into text. Completed-but-unverifiable results and local timeout expiry become `Unknown`. A running job is asked to cancel cooperatively; `Cancelled` is returned only for a confirmed terminal cancellation. Local malformed/undeclared calls fail and pre-cancelled calls cancel without enqueue. A queued offline job that cannot be cancelled stays nonterminal and reaches conservative `Unknown`, never fabricated cancellation. Backend timeouts call `cancel_job` best-effort but do not wait for confirmation or alter the Brain's terminal state.
**Opt-in operator inspection over HTTP.** `V2Service::with_worker_tools(engine, model, prompt, Arc<WorkerToolBackend>)` is the explicit library builder that installs those tools on the driver *and* registers `GET /v2/worker-tool-effects?effect_key=...` inside the existing authenticated `/v2` router. `new`, `open`, `from_config`, `from_config_with_env`, `run_from_env` and generic `with_tools` never register it (404). The handler accepts exactly one nonblank `effect_key`; missing, blank/whitespace-only or unknown/malformed query parameters return `400 invalid_query`, and missing/invalid credentials return the normal auth error before probing. A nonblank key is passed byte-for-byte to `probe_effect` (surrounding whitespace is significant for id derivation).

The `200` JSON object is `{"effect_key": ..., "status": "not_enqueued" | "non_terminal" | "settled", "job_id": ...}` plus `"state"` (`queued|dispatched|accepted|start_committed|running`) for `non_terminal`, or `"outcome"` for `settled`. `outcome` is `{"status":"success", "content":[ContentBlock...], "details":...}` or `{"status":"failed"|"unknown"|"cancelled", "message":..., "details":...}`. These are point-in-time observations only: no enqueue, retry, cancel, Engine write, terminal overwrite or background reconciliation. `not_enqueued` describes only this backend's current Brain state and may reflect a different/reopened Brain; it is not proof that no effect was ever dispatched. `settled` reuses the backend's verified-artifact policy and exposes operator-visible inline text/details; it is diagnostic evidence, not authority to replay the tool call.


## Routes (JSON + SSE: committed state and ephemeral deltas)

| Method | Path | Request | Success |
| --- | --- | --- | --- |
| GET | `/healthz` | — | `200 {status:"ok",runtime:"v2",db:"ok",version}` (never requires a token) |
| GET | `/` or `/console` | — | `200` embedded React console `index.html` (public so the login page can load); `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, a self-only CSP and a permissions policy |
| GET | `/assets/*path` | safe nested relative path | `200` embedded asset with `text/javascript` or `text/css` content type and the same console security headers; missing, traversal-shaped or unsafe paths are a JSON `404 not_found` |
| POST | `/v2/session` | `{password}` (4 KB body cap, no auth or CSRF needed) | `200 {operator, csrf_token, expires_at}` + `Set-Cookie: pa_session` (HttpOnly) and `pa_csrf`; see below |
| GET | `/v2/session` | cookie session or static bearer | `200 {authenticated:true, auth_required, auth_mode, operator, expires_at, csrf_token}`; unauthenticated is `401 unauthorized` JSON |
| DELETE | `/v2/session` | cookie session + `X-CSRF-Token` | `200 {"status":"logged_out"}`, revokes the session row and clears both cookies with `Max-Age=0` |
| POST | `/v2/agents` | `{name}` | `201 AgentDto` |
| GET | `/v2/agents?limit=&cursor=` | optional `limit` (`1..=200`, default 100), opaque `cursor` | `200 {agents, has_more, next_cursor}` ordered by `(created_at, id)` ascending; authenticated keyset page, no duplicate/skip, invalid limit/cursor → `400 invalid_query` |
| GET | `/v2/agents/{id}` | — | `200 AgentDto` for one existing agent; unknown id → `404 not_found` |
| POST | `/v2/threads` | `{owner_agent_id, purpose?}` | `201 ThreadDto` |
| GET | `/v2/threads?owner_agent_id=...&limit=&cursor=` | `owner_agent_id` required; optional `limit`, opaque `cursor` | `200 {owner_agent_id, threads, has_more, next_cursor}` ordered by `(created_at, id)`; see Pagination |
| GET | `/v2/threads/{id}` | — | `200 ThreadDto` |
| POST | `/v2/threads/{id}/messages` | `{text}` | `202 {message_id, run_id, message}`; driver detached |
| GET | `/v2/threads/{id}/messages?after_seq=&limit=` | optional `after_seq` (u64), `limit`; streams the JSONL log | `200 {thread_id, messages, next_after_seq, has_more}` (MessageEntry incl. role/content/status/run_id); see Pagination |
| GET | `/v2/threads/{id}/runs?limit=&cursor=` | optional `limit`, opaque `cursor` | `200 {thread_id, runs, has_more, next_cursor}` ordered by `(created_at, id)`; see Pagination |
| GET | `/v2/runs?thread_id=&status=&limit=&cursor=` | optional `thread_id`, status (`pending`/`running`/`waiting`/`cancelling`/`completed`/`failed`/`cancelled`/`unknown`), `limit`, opaque `cursor` | `200 {thread_id, status, runs, has_more, next_cursor}` globally ordered by `(created_at, id)`, unfiltered when both filters are omitted; see Pagination |
| GET | `/v2/threads/{id}/events` | optional `?after_seq=<seq>`; optional `Last-Event-ID` header | `200 text/event-stream`: committed `message`/`run` events plus ephemeral, non-replayed `delta`/`delta_gap` events (see below) |
| GET | `/v2/search/messages?owner_agent_id=&q=&limit=&cursor=` | `owner_agent_id` required; `q` required; optional `limit` (`1..=100`, default 20), opaque `cursor` | `200 {owner_agent_id, query, messages:[{thread_id, owner_agent_id, entry_id, seq, timestamp, role, run_id, snippet}], has_more, next_cursor}`: authenticated, read-only streaming scan of committed JSONL transcripts for that owner's threads only. `q` is trimmed and split on Unicode whitespace into literal terms combined with AND; each term must occur case-insensitively in visible `Text` blocks (including `Text` nested in `ToolResult`) of one message. Thinking, tool-call names/arguments, `Json` blocks, artifact refs and metadata are not searched. Results follow thread `(created_at, id)` then message `seq`; `limit` bounds retained hits while every selected log is validated, with `has_more` for further matches. `cursor` is the opaque position of the last returned hit from the preceding `next_cursor`: the next page skips thread keys before the cursor's thread and messages at or before its `seq` in that thread, then continues with later threads from their first message. Cursors are deterministic, replay-safe and strictly advancing with no repeats or gaps; a terminal page has `has_more=false` and `next_cursor=null`. No FTS/index, memory objects or staging scan; a trailing incomplete record is ignored, malformed committed data → detail-free `500 integrity_error`, unknown owner → `404 not_found`, missing/blank filters or invalid limit/cursor → `400 invalid_query`, closed pool → `500 internal_error`. Never writes or repairs transcripts |
| GET | `/v2/runs/{id}` | — | `200 RunDto` |
| GET | `/v2/budgets/outstanding` | — | `200 {reserved_micros, settled_micros}`: authenticated, read-only global sums of the durable Engine budget ledger (unresolved holds vs final charges); does not reserve, settle or release |
| GET | `/v2/budgets/reservations?run_id=&state=&limit=&cursor=` | optional `run_id`, `state` (`reserved`/`settled`/`released`), `limit` (`1..=200`, default 100), opaque `cursor` | `200 {run_id, state, reservations, has_more, next_cursor}`: authenticated, read-only keyset page in ascending `(created_at, id)` order. Filters are optional and combined with AND; response echoes normalized filters. Rows strictly after the cursor are returned, so pages neither repeat nor skip under that stable order. Unknown `run_id` → `404 not_found`; empty `run_id`, unsupported `state`, invalid `limit` or malformed cursor → `400 invalid_query`; closed/unavailable Engine pool → detail-free `500 internal_error`. Never reserves, settles, releases, refreshes timestamps or changes row status |
| GET | `/v2/budgets/reservations/{id}` | — | `200 BudgetReservationDto` for one durable hold in its current `reserved`/`settled`/`released` state; authenticated read-only lookup, does not create, transition or refresh timestamps. Unknown id → `404 not_found`; closed/unavailable Engine pool → detail-free `500 internal_error` |
| POST | `/v2/budgets/reservations` | `Idempotency-Key` header (required, visible ASCII, 1–256 bytes) + `{run_id, attempt_id?, pricing_version, reserved_micros, budget_limit_micros}` | `201 BudgetReservationDto` on first admission, `200` with the original reservation in its current state for an identical retry. Retry does not reserve extra budget or recheck mutable Run/cap state; same key with changed run/attempt/pricing/reserved amount → `409 conflict`. Missing, duplicate, invalid, empty or overlong key → `400 invalid_idempotency_key` before Engine. Negative amounts/pricing errors/terminal Run/budget cap → `409`, unknown Run/attempt → `404`. `budget_limit_micros` is an admission argument only, not stored or part of replay identity |
| POST | `/v2/budgets/reservations/{id}/settle` | `{actual_micros}` (non-negative integer) | `200 BudgetReservationDto`; authenticated conditional write on an existing hold. Identical repeat is idempotent; different amount, already released or already settled with another amount → `409 conflict`; unknown id → `404 not_found`. Cannot create or resize a reservation |
| POST | `/v2/budgets/reservations/{id}/release` | — | `200 BudgetReservationDto`; authenticated conditional write on an existing hold. Repeat release is idempotent; settled or unknown id → `409 conflict` / `404 not_found`. Caller must have proven no charge; cannot create or release a settled reservation |
| POST | `/v2/runs/{id}/cancel` | — | `200 RunDto` (durable cancel + live driver token via the thread actor) |
| GET | `/v2/runs/{id}/approvals?limit=&cursor=` | optional `limit`, opaque `cursor` | `200 {run_id, approvals, has_more, next_cursor}` ordered by `(requested_at, id)`; see Pagination |
| GET | `/v2/approvals?status=&limit=&cursor=` | optional status (`pending`/`approved`/`denied`/`expired`/`cancelled`), `limit`, opaque `cursor` | `200 {status, approvals, has_more, next_cursor}` globally ordered by `(requested_at, id)`, unfiltered when `status` omitted; see Pagination |
| GET | `/v2/approvals/{id}` | — | `200 ApprovalDto` |
| POST | `/v2/approvals/{id}/decide` | `{approve, decided_by}` | `200 ApprovalDto`; the owning actor auto-resumes the waiting run |
| GET | `/v2/worker-tool-effects?effect_key=...` | only registered by `V2Service::with_worker_tools`; authenticated read-only `probe_effect` result | `200 {effect_key, status, job_id, state?\|outcome?}`; see Opt-in inspection above |

`RunDto.status` is one of `pending|running|waiting|cancelling|completed|failed|cancelled|unknown`;
`ApprovalDto.status` is `pending|approved|denied|expired|cancelled`.

### Pagination

The list routes are bounded by default and paginated; no route returns an
unbounded list. Existing response array fields are unchanged and all metadata
fields below are additive.

| Route | Order | Parameters | Page metadata |
| --- | --- | --- | --- |
| `GET /v2/agents` | `(created_at, id)` ascending | `limit`, `cursor` | `has_more`, `next_cursor` |
| `GET /v2/threads?owner_agent_id=...` | `(created_at, id)` ascending | `limit`, `cursor` | `has_more`, `next_cursor` |
| `GET /v2/threads/{id}/messages` | `seq` ascending | `after_seq`, `limit` | `has_more`, `next_after_seq` |
| `GET /v2/threads/{id}/runs` | `(created_at, id)` ascending | `limit`, `cursor` | `has_more`, `next_cursor` |
| `GET /v2/runs` | `(created_at, id)` ascending | `thread_id`, `status`, `limit`, `cursor` | `has_more`, `next_cursor` |
| `GET /v2/runs/{id}/approvals` | `(requested_at, id)` ascending | `limit`, `cursor` | `has_more`, `next_cursor` |
| `GET /v2/approvals` | `(requested_at, id)` ascending | `status`, `limit`, `cursor` | `has_more`, `next_cursor` |

- `limit` — optional ASCII decimal integer in `1..=200`; default `100`.
  `0`, over `200`, negative/signed, empty or non-numeric values are
  `400 {"error":{"code":"invalid_query",...}}` (JSON, never plain text).
  Omitting `limit` uses 100, so existing collections of at most 100 entries
  are unchanged.
- Message pages: `after_seq` — optional ASCII decimal `u64`. Only committed
  messages with `seq > after_seq` are returned, in ascending `seq` order.
  Omitting it (or passing `0`, since committed `seq` starts at 1) starts from
  the first message. Empty, negative, signed, non-numeric, decimal
  fraction/exponent or overflowing values are `400 invalid_query`. The value
  need not be contiguous with the log: any strictly greater boundary works
  (`after_seq` between messages, equal to an earlier `seq`, or beyond the
  last message all have a deterministic meaning). Leading zeroes are parsed
  as decimal digits.
- Message metadata: `next_after_seq` is the `seq` of the last returned message
  when `has_more` is `true`; it is `null` on the last page (whether or not it
  is full) and on an empty page. Pass it as `after_seq` for the next request.
  An empty page has `messages: []`, `has_more: false`, `next_after_seq: null`.
- List pages: `cursor` is opaque. The only supported use is replaying the
  `next_cursor` string returned by the previous page of the same route with
  the same filter. `next_cursor` is a non-null string only when `has_more` is
  `true`; the final page (including an empty first page) has `has_more: false`
  and `next_cursor: null`. Internally a cursor is a keyset position
  `(timestamp, id)` of the last item on the page, encoded as lowercase hex of
  a versioned JSON object; clients must treat it as opaque and must not
  construct, parse or edit it. Empty, non-hex, odd-length, oversized
  (> 256 characters), non-JSON, wrong-version, wrong-shape, unknown-field or
  out-of-range cursors are `400 invalid_query`.
- Ordering is deterministic and the keyset predicate matches the `ORDER BY`
  direction: `(at > cursor.at OR (at = cursor.at AND id > cursor.id))`, with
  `LIMIT limit + 1` rows fetched so `has_more` is exact. Rows inserted after a
  page with a key greater than the cursor appear on a later page without
  duplicating or skipping earlier rows; timestamp ties are broken by `id`.
- Page reads are independent views, not snapshots: a row inserted with a key
  smaller than the current cursor (for example a clock that moved backwards),
  or a row deleted between pages, is skipped; concurrent writers can make
  separate pages mutually inconsistent. Do not reuse a cursor with another
  route or filter.
- Message pagination reads the thread JSONL log incrementally with a buffered
  reader, retaining at most `limit` messages. Only newline-terminated records
  count; a trailing partial line is uncommitted and ignored. Validation matches
  `read_thread_messages` (header version/thread match, contiguous `seq` from 1,
  unique entry ids): a malformed complete record, `seq` gap or duplicate id is
  `500 integrity_error`, even when it appears after the requested page —
  scanning continues to EOF to validate the log and determine `has_more`
  truthfully without keeping later messages. Each page rescans from the start
  of the log, so per-page cost grows with log size. The whole history is never
  materialised in memory or returned by one call. New messages appended after
  a page may appear in later pages; earlier pages remain stable because `seq`
  only grows.
- The SSE stream `?after_seq=`/`Last-Event-ID` cursor is separate and unchanged
  (malformed values there remain `400 invalid_cursor`).

### Errors

All failures use `{"error":{"code":"...","message":"..."}}`:

- `404 not_found` — unknown agent/thread/run/approval/route (`EngineError::NotFound`).
- `404 not_found` on `/events` — unknown/malformed thread ID, returned as JSON before any SSE upgrade.
- `409 conflict` / `invalid_transition` — `EngineError::Conflict` / `InvalidTransition`
  (duplicate purpose, conflicting approval decision, already-terminal cancel, ...).
- `400 invalid_json` — malformed JSON, missing/mistyped field, wrong content type;
  `400 invalid_request` — empty/oversize semantic input; `400 invalid_query` / `invalid_path`.
  `400 invalid_query` also covers every invalid pagination `after_seq`, `limit`
  or `cursor` value described under Pagination.
- `401 unauthorized` — missing/invalid static bearer token (`WWW-Authenticate: Bearer`),
  or missing/invalid/expired/revoked `pa_session` cookie, or an explicit
  `Authorization` header when no static token is configured. SSE before upgrade
  is also JSON `401`, never `text/event-stream`.
- `401 invalid_credentials` — wrong password on `POST /v2/session` (same envelope,
  never echoes the password).
- `403 forbidden` — cookie-authenticated unsafe request with a missing,
  malformed or mismatched `X-CSRF-Token`; the handler never runs.
- `429 too_many_requests` — failed-login window exhausted; integer `Retry-After`
  seconds (rounded up, at least 1); even the correct password gets `429` while
  the window is full.
- `400 invalid_request` — `POST /v2/session` with session auth disabled,
  `DELETE /v2/session` without a cookie session (including bearer-only callers),
  or a login password over 1024 bytes.
- `400 invalid_cursor` — non-unsigned-base-10 or overflowing `?after_seq=` / `Last-Event-ID` on `/events`.
- `405 method_not_allowed` — JSON envelope, not an empty body.
- `413 payload_too_large` — request body above the route limit (for example the
  4096-byte login limit). `503 unavailable` — `/healthz` DB probe failed.
- `500 internal_error` / `integrity_error` — `EngineError::Integrity` and all other engine
  errors; internal details are logged with `tracing` and never echoed to clients.
- `500 internal_error` — a panic in a synchronous handler or middleware is caught
  by the router boundary and becomes the fixed, detail-free JSON envelope
  `{"error":{"code":"internal_error","message":"internal server error"}}`.
  Panics raised later while polling a response body (for example an SSE stream)
  are outside this boundary and are not converted into a second response.


## Operator session authentication (optional, single operator)

Session auth is disabled unless `PA_V2_AUTH_PASSWORD` is set or an embedder
calls `V2Service::with_session_auth`. Without it the service keeps the previous
behaviour exactly: static bearer when configured, otherwise open (loopback).

### Modes and precedence

| Static bearer | Session auth | What a protected `/v2/*` request needs |
| --- | --- | --- |
| off | off | nothing (existing loopback-open mode; `GET /v2/session` reports `auth_mode:"none"`, `auth_required:false`, `operator:"local-operator"`) |
| on | off | `Authorization: Bearer <token>`; unchanged from before |
| off | on | a valid `pa_session` cookie; unsafe methods also need `X-CSRF-Token` |
| on | on | either a valid static bearer token (no CSRF) or a valid cookie session (CSRF on unsafe methods) |

Precedence rules for every matched `/v2/*` route, including
`/v2/threads/{id}/events` and both `/v2/session` GET/DELETE:

1. **When an auth method is configured, any `Authorization` header selects
   strict static bearer auth.** If a static token is configured it must match in
   constant time; if none is configured, or the scheme is not `Bearer`, or the
   token is wrong, the result is `401 unauthorized` (open mode is the exception
   in rule 3). A valid session cookie and CSRF header are never a
   fallback when an `Authorization` header is present. Bearer-authenticated
   requests need no CSRF header.
2. **No `Authorization` header + session auth configured** needs one valid
   `pa_session` cookie. Cookies alone cannot authenticate when session auth is
   off and only a static token is configured.
3. **No auth configured at all** stays open, and an unrelated `Authorization`
   header is ignored exactly as before. `GET /healthz` is always open.
4. `POST /v2/session` (login) is the only public v2 route: middleware bypasses
   auth for it (no cookie and no CSRF, even when both auth methods are
   configured). Invalid JSON / missing fields are `400 invalid_json`; the route
   has a 4096-byte body limit (`413 payload_too_large` beyond it).

Middleware is a `route_layer` on the nested `/v2` router and runs before every
handler, so a rejected request never reaches JSON extraction or the actor
wakeup path, and an unauthenticated SSE request is a complete JSON `401`
response (`Content-Type: application/json`, error envelope) with no stream.
Cookie-authenticated unsafe methods are everything except `GET`, `HEAD` and
`OPTIONS`, so `POST /v2/agents`, `/v2/threads`, `/v2/threads/{id}/messages`,
`/v2/runs/{id}/cancel`, `/v2/approvals/{id}/decide` and cookie
`DELETE /v2/session` all require CSRF before the handler. CORS is not enabled;
no wildcard origin or credential-sharing policy is added.

### Endpoints, cookies and CSRF

- `POST /v2/session` with `{"password":"..."}` (password max 1024 UTF-8 bytes):
  checks the password under the failure limiter, creates a session and returns
  `200 {"operator":"<name>","csrf_token":"<64 hex>","expires_at":<epoch ms>}`
  with `Cache-Control: no-store`. It never returns the raw session token in JSON
  and never logs passwords or tokens. Login when session auth is disabled is
  `400 invalid_request`.
- `GET /v2/session` (protected by the rules above) returns
  `{"authenticated":true,"auth_required":true,"auth_mode":"session","operator":"<name>","expires_at":<epoch ms>,"csrf_token":"<64 hex>"}`
  for a cookie session, or `auth_mode:"bearer"`, `operator:null`,
  `expires_at:null`, `csrf_token:null` for static bearer. `csrf_token` is
  echoed only when the readable `pa_csrf` cookie hashes to the CSRF hash stored
  for that session; otherwise it is `null`. Open mode returns
  `auth_mode:"none"`, `auth_required:false`, `operator:"local-operator"`.
  Responses carry `Cache-Control: no-store`.
- `DELETE /v2/session` revokes only a cookie session and requires a matching
  `X-CSRF-Token`: middleware enforces it and the handler re-checks before the
  SQL update as defense in depth. On success it sets `revoked_at`, returns
  `200 {"status":"logged_out"}` and two clearing `Set-Cookie` headers with
  `Max-Age=0` (same attributes as below, plus `Secure` when configured). A
  static bearer or open-mode caller has no cookie session to revoke and gets
  `400 invalid_request`; an already revoked or expired cookie gets
  `401 unauthorized`.
- Login sets exactly two cookies (V1-compatible names):

  | Cookie | Attributes |
  | --- | --- |
  | `pa_session=<64 lowercase hex>` | `HttpOnly; SameSite=Strict; Path=/; Max-Age=<ttl>` (+ `; Secure` when configured) |
  | `pa_csrf=<64 lowercase hex>` | `SameSite=Strict; Path=/; Max-Age=<ttl>` (+ `; Secure` when configured); readable by browser JS |

  Session and CSRF tokens are 32 bytes from the OS CSPRNG (`getrandom`),
  hex-encoded; there is no time/hash-only fallback.
- Cookie parsing is strict: duplicate occurrences of the named cookie (in one
  or several `Cookie` headers), empty values, quoted/non-hex/odd-length tokens,
  non-UTF-8 headers and malformed pairs are rejected (`401`). Only a single
  64-character lowercase hex `pa_session` value is hashed and looked up.
- `X-CSRF-Token` must be one header value of 64 lowercase hex characters. Its
  SHA-256 hex is compared in constant time with the `csrf_hash` stored for the
  cookie session. Missing, malformed, duplicated or mismatched is
  `403 forbidden`; no state changes and no model/actor wakeup.

### Failed-login rate limit

- V1-comparable **process-global** sliding window: `8` failed logins per `60`
  seconds (`LOGIN_FAILURE_LIMIT`, `LOGIN_FAILURE_WINDOW_SECS`). State is one
  in-process `Vec<i64>` of at most 8 timestamps guarded by a `Mutex`; it is
  bounded and resets on process restart. There is no proxy-header trust and no
  per-IP state (the limiter does not need `SocketAddr` or `ConnectInfo`).
- While the window is full every login attempt returns `429` with `Retry-After`
  (seconds until the oldest failure leaves the window, rounded up) **before**
  any password comparison, so `429` cannot reveal whether a supplied password is
  correct. `429` sets no cookies. The window slides per failure timestamp and
  returns to normal once failures are older than 60 s.
- A successful login clears the failure history. Overlong (>1024 bytes),
  malformed or oversized login bodies are rejected as input errors before
  password checking and do not count as password failures.
- Because the bucket is global, an attacker can deliberately exhaust it and
  deny logins for up to 60 s (same tradeoff as V1). Authentication of already
  issued sessions and static bearer clients is unaffected.

### Durable sessions and storage

- Sessions live in the V2 SQLite database, managed through Engine's typed
  operator-session APIs (no raw Engine database handle is public), table
  `v2_operator_sessions`, created lazily with `CREATE TABLE IF NOT EXISTS` and
  an expiry index on first auth use; no engine schema edit or migration is
  needed. Columns: `token_hash TEXT PRIMARY KEY`, `csrf_hash TEXT NOT NULL`,
  `operator TEXT NOT NULL`, `created_at INTEGER NOT NULL`,
  `expires_at INTEGER NOT NULL`, `revoked_at INTEGER` (timestamps Unix ms).
- Only `SHA-256(session token)` and `SHA-256(csrf token)` hex strings are stored.
  Passwords are never written to SQLite; password verification hashes the
  configured and supplied password with SHA-256 and compares the 32-byte digests
  in constant time (V1-compatible). Database errors are logged without
  credentials and returned as generic `500 internal_error`.
- Session TTL defaults to `43200` s (12 h, V1 default), configurable from 1 to
  31536000 s. `expires_at = login now + ttl`; a request is valid only while
  `expires_at > now` and `revoked_at IS NULL` (both checked in Rust against the
  auth clock after hash comparison). Expiry is evaluated on every request; there
  is no background sweeper. Successful logins opportunistically delete rows with
  `expires_at <= now`; revoked rows are retained until they expire so revocation
  persists across restarts.
- Sessions survive `V2Service`/router recreation on the same data directory
  (rows are in SQLite; new logins issue new tokens). Logout revokes in SQLite, so
  a revoked token stays rejected after restart. An injectable clock
  (`with_session_auth_and_clock`) drives both expiry and the failure window in
  tests with no sleeps.
- Static bearer tokens remain process configuration (`PA_V2_API_TOKEN`): they are
  not stored in SQLite, have no session row, cannot be logged out and need no
  CSRF. Rotating a static token means restarting with a new env value.

### Security boundaries and limitations

- Single operator only: one configured password and display name. No user
  accounts, RBAC, per-agent/per-thread authorization or audit log. Anyone with
  the operator cookie has full V2 control-plane access.
- Password management is external (environment variable or embedding config).
  There is no password file, password change endpoint, MFA/OIDC/SSO or account
  recovery flow.
- This crate does not terminate TLS. On a non-loopback bind cookies are `Secure`
  by default. Plain HTTP is only for loopback or behind a trusted
  TLS-terminating reverse proxy; explicitly setting
  `PA_V2_AUTH_COOKIE_SECURE=false` (or `with_secure_cookie(false)`) on a
  non-loopback bind is an opt-in to plaintext cookies, logs a startup warning,
  and sends cookies without `Secure` (bearer tokens over plaintext HTTP are
  likewise exposed). Without that opt-in a non-loopback bind with non-Secure
  cookies is refused by `validate` and `serve_with_shutdown`.
- No CSRF cookie double-submit fallback: the header token is bound to the
  server-side session hash. `SameSite=Strict` limits cross-site cookie sends; no
  CORS headers are added.
- The failed-login limiter is in-process only: it resets on restart, is not
  shared between processes and is global rather than per-client. Expired rows
  are cleaned only on successful login; there is no background sweeper.
- Static bearer remains an alternative when both are configured. An explicit
  `Authorization` header never falls back to cookie auth. `/healthz` is always
  unauthenticated. The shared React console is served from this process and
  switches to the `/v2` contract when `/healthz` reports `runtime:"v2"`; this
  does not change the default `PA_RUNTIME` cutover (still V1) and V2 mode
  intentionally exposes only the workbench until artifact/secret/audit and
  system-prompt APIs exist. In V2 workbench mode, selecting an Agent loads its
  existing threads through paginated `GET /v2/threads` (latest thread
  auto-selected, older threads selectable), and the current thread's recent
  runs are refreshed from `GET /v2/threads/{id}/runs` alongside messages and
  pending approvals. The console header visibly marks V2 as single-operator mode
  (one password/token with full privileges); production security boundaries and
  acceptance evidence live in [`docs/V2_SECURITY.md`](../../docs/V2_SECURITY.md).

## Server-Sent Events stream

`GET /v2/threads/{thread_id}/events` is an SSE stream for a thread's durable
transcript and run state plus **ephemeral, best-effort in-flight model
deltas**. Committed `message` / `run` events are still derived only from the
public `Engine` read APIs. `delta` / `delta_gap` events are forwarded from the
live in-memory `RunDriver` broadcast hub (`RunDriver::subscribe_stream()`):
they are never read from or written to staging, the Thread JSONL, SQLite, the
mailbox or any other durable store, and they are never replayed.

- **Auth / validation before upgrade:** the same middleware/auth policy as every
  `/v2/*` route (static bearer with `WWW-Authenticate: Bearer`, or a valid
  `pa_session` cookie; the stream is a GET so it needs no CSRF header).
  Missing/invalid credentials are JSON `401 unauthorized`, never an event
  stream. Unknown or malformed thread IDs are `404 not_found` JSON; invalid
  cursors are `400 invalid_cursor` JSON. Only then does the response become
  `200 text/event-stream` (`Cache-Control: no-cache`, `X-Accel-Buffering: no`).
  None of these failures upgrade or hang. Deltas change neither authentication
  nor per-resource authorization; there is still no per-user/token scoping.
- **Events:**

  | Event | `data` JSON | SSE `id` | When |
  | --- | --- | --- | --- |
  | `message` | committed `MessageEntry` (same shape as an entry in `GET /v2/threads/{id}/messages`) | decimal message `seq` | once per committed entry with `seq > cursor`, ascending `seq` |
  | `run` | `RunDto` (same shape as `GET /v2/runs/{id}`) | none | on connect for every current run (the run snapshot), then whenever a run appears or any durable field changes (`status`, wait fields, `cancel_requested`, `updated_at`, `terminal_reason`, timestamps, ...) |
  | `delta` | engine `RunStreamEvent`: `{"type":"delta","run_id","thread_id","sequence","kind","content_index","delta"?,"content"?,"tool_call_id"?,"tool_name"?,"arguments"?,"turn"?,"call"?}` | none | while a Provider stream is live, as chunks arrive; only for deltas published after this connection subscribed |
  | `delta_gap` | `{"type":"delta_gap","thread_id","run_id","expected_sequence":N,"received_sequence":M,"missed":K}` | none | best effort immediately before a `delta` whose per-run `sequence` jumped on a connection that already saw a delta for that run |
  | `error` | `{"error":{"code":"stream_error","message":"..."}}` | none | best effort immediately before closing if an Engine read fails mid-stream or the detached producer task panics; panic payloads are never echoed and panic message is fixed |

- **`delta` kinds and fields:** `kind` is one of `text_start`, `text_delta`,
  `text_end`, `thinking_start`, `thinking_delta`, `thinking_end`,
  `tool_call_start`, `tool_call_delta`, `tool_call_end`. `content_index` is the
  provider content-block index. `delta` is the incremental text / thinking /
  tool-argument chunk on `*_delta` kinds only; `content` is the complete block
  text on `text_end` / `thinking_end`; `tool_call_id` / `tool_name` describe
  the call on `tool_call_*`; `arguments` is the complete JSON argument string
  on `tool_call_end`. `turn` is the run-wide 1-based assistant-turn ordinal
  and `call` is the run-wide 0-based durable model-attempt index (matching the
  `{run_id}:call:{n}` effect key). Optional fields are omitted. Provider
  `Start` / `Done` / `Error` lifecycle events are not deltas; credentials,
  request headers and provider internals are never part of an event. The
  eventual committed `message` carries the full authoritative assistant text
  (which may differ from streamed draft chunks).
- **`delta` sequence and gaps:** `sequence` is 1-based per run and increments
  by one for each delta published while at least one subscriber is attached.
  It is not a replay cursor and is not comparable across runs. A jump means
  intermediate deltas were lost (the subscriber lagged, or the bounded SSE
  queue dropped them); on a connection that already saw that run, a best-effort
  `delta_gap` precedes the jumping delta. The first delta seen for a run on a
  new connection only sets a baseline, so joining mid-run never fabricates a
  gap notice. If the gap notice itself is dropped, the sequence jump still
  reports the loss.
- **Run transitions:** durable statuses are passed through unchanged
  (`pending|running|waiting|cancelling|completed|failed|cancelled|unknown`),
  including approval waits (`status=waiting`, `wait_kind=approval`,
  `wait_ref=<approval id>`) and the post-decision auto-resume to `completed`.
  Because the stream polls committed state, transitions shorter than one poll
  interval may coalesce (the newest durable state is always emitted); durable
  checkpoints such as `waiting` and terminal statuses persist and are observed.
- **Resume cursor:** query `?after_seq=<u64>` takes precedence over the
  standard `Last-Event-ID` header; when neither is present the cursor is `0`
  and all committed messages are replayed. Both accept only an unsigned
  base-10 integer message `seq` (surrounding whitespace tolerated); empty,
  negative, non-numeric, signed or overflowing values are
  `400 invalid_cursor` before upgrade. When `after_seq` is present a malformed
  `Last-Event-ID` is ignored. Only `message` events set an SSE `id`, so a
  browser `EventSource` reconnects with the last seen message seq as
  `Last-Event-ID`. A cursor ahead of the current head simply waits for seqs
  greater than the cursor. `run`, `delta`, `delta_gap` and `error` never set an
  SSE `id` and are never replayed: a reconnect or late subscriber receives the
  committed messages after its cursor, the current run snapshot, and only
  deltas emitted after it subscribed. If the provider has already finished, it
  receives no deltas at all, then the committed `message` with the full text.
- **Reconnect resync:** every connect emits all current runs as `run` events
  (the run snapshot), regardless of the message cursor, so run-state changes
  are never lost even though cursor/`Last-Event-ID` values are message seqs.
- **Ordering:** within a poll committed messages are emitted first in ascending
  `seq` order, then run snapshot/deltas. Ephemeral deltas are forwarded as soon
  as the producer receives them and pending deltas are drained before each
  committed poll, so deltas already emitted by the provider are not overtaken
  by the eventual committed assistant `message`. Across event types no total
  ordering is guaranteed (a `run` event may arrive just before or after a
  `message` or `delta`); clients should key messages by `seq`, runs by `id` and
  deltas by `(run_id, sequence)`. Duplicate delivery of a message or delta does
  not occur within one connection.
- **Keepalive / polling / backpressure:** each subscriber gets one background
  producer task with two bounded paths. Committed `message` / `run` events use
  a 64-slot channel with `send().await`, so a slow client applies backpressure
  to its own producer and never displaces committed events. Ephemeral
  `delta` / `delta_gap` events use non-blocking `try_send` and are silently
  dropped when that queue is full. The runtime side publishes through the
  driver's bounded `tokio::sync::broadcast` hub (`RUN_STREAM_CAPACITY = 1024`,
  one hub per `RunDriver` shared by its clones) with non-blocking `send`; no
  receiver, a lagging receiver, a full SSE queue or a disconnected client can
  block or fail the model task, and with no subscriber attached deltas are not
  even allocated. Defaults: poll every `150 ms`, idle `: keep-alive` comment
  every `15 s`. Override with `SseConfig::new(poll_interval,
  keepalive_interval)` plus `router_with_sse_config(service, config)`
  (intervals are clamped to >= 1 ms). Dropping the response body closes the
  channel and ends the producer (the sleep is cancelled via `tx.closed()`);
  `V2Service::active_event_streams()` exposes the live producer count for
  observability/tests. An Engine read failure emits one `error` event (when
  queue space allows) and closes the stream instead of busy-looping.
- **Fan-out / limits:** committed state is re-read per subscriber from the
  Engine. Ephemeral deltas fan out from one bounded in-memory broadcast hub;
  there is no durable delta log, no replay buffer, no staging persistence and
  no resumable delta cursor. Deltas are best effort and may be lost under
  backpressure or lag; the committed `message` / `run` events remain the only
  source of truth. Not implemented: durable or replayable token-delta
  streaming, WebSocket transport, event filtering by run/type, historical
  cursor beyond durable message `seq`, token-level authorization changes, and
  a full V2 console with artifact/secret/audit panels or default cutover.

## Environment (binary / `run_from_env`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `PA_V2_DATA_DIR` | **required** | clean V2 data directory; V1 DBs are rejected by the engine |
| `PA_V2_BIND` | `127.0.0.1:8080` | listen address; non-loopback requires a static token or `PA_V2_AUTH_PASSWORD` or startup is refused |
| `PA_V2_API_TOKEN` | unset | static bearer token for every protected `/v2/*` route (no CSRF needed); `/healthz` stays open; set-but-empty is a startup error |
| `PA_V2_AUTH_PASSWORD` | unset | set to enable single-operator session auth (min 8 characters, max 1024 bytes; raw value, never logged or stored); set-but-empty or whitespace-only is a startup error; absent disables session auth |
| `PA_V2_AUTH_OPERATOR` | `operator` | trimmed operator name for sessions, non-empty, at most 64 characters |
| `PA_V2_AUTH_SESSION_TTL_SECS` | `43200` | integer session lifetime, 1..=31536000 seconds |
| `PA_V2_AUTH_COOKIE_SECURE` | `true` on non-loopback, `false` on loopback | bool for the `Secure` cookie attribute; explicit `false` on a non-loopback bind is the plaintext-cookie opt-in (startup warning) |
| `PA_V2_SYSTEM_PROMPT` | built-in prompt | driver system prompt override |
| `PA_V2_MODEL` | **required** | preset reference `provider/model` (e.g. `openai/gpt-4o-mini`), or bare id with `PA_V2_PROVIDER` for presets, or a model id for a custom endpoint |
| `PA_V2_PROVIDER` | unset / `custom` | provider id for a bare preset model id; overrides custom endpoint provider id |
| `PA_V2_BASE_URL` | unset | custom OpenAI-/Anthropic-compatible endpoint base URL |
| `PA_V2_API` | `openai-completions` | custom endpoint wire family: `openai-completions` or `anthropic-messages` |
| `PA_V2_API_KEY_ENV` | preset default, else `PA_V2_API_KEY` | name of the environment variable holding the API key |
| `RUST_LOG` | `info` | tracing filter |
| `PA_V2_WORKER_GATEWAY` | unset (off) | `1`/`true`/`on` starts an embedded durable Worker gRPC Brain and installs the declared Worker tools into the same V2 service; any other non-empty value fails startup |
| `PA_V2_WORKER_TOOLS_FILE` | required when gateway enabled | path to a JSON array of declared Worker tools (`name`, `description`, `parameters`, `target_worker_id`, `timeout_ms`, optional `approval`/`policy_version`/`utf8_text_max_bytes`); the model cannot choose or change the Worker |

API keys are never accepted in values: presets read `OPENAI_API_KEY` /
`ANTHROPIC_API_KEY` / `GEMINI_API_KEY`; custom endpoints read `PA_V2_API_KEY` or the
variable named by `PA_V2_API_KEY_ENV`. If that variable is missing, empty, or has
surrounding whitespace, startup fails with a message naming the provider and the
variable only. There is no fabricated/echo fallback model.

### Embedded Worker gateway (optional)

With `PA_V2_WORKER_GATEWAY=1` and `PA_V2_WORKER_TOOLS_FILE=...`, `run_from_env`
starts a durable `BrainGrpcServer` plus `WorkerToolBackend` before opening the
HTTP listener, and closes the gateway after HTTP exits or on service/auth/bind
startup errors. Brain settings reuse the `PA_V2_BRAIN_*` contract of
`personal-agent-v2-brain` (bind, durable SQLite, pairing/pre-provisioned
credential, TLS/mTLS); here `PA_V2_BRAIN_DB` is mandatory so Worker state is
never memory-only. The Brain gRPC TLS files are independent of the HTTP TLS
termination in front of the API.

Tool declarations bind one explicit `target_worker_id` and are loaded once at
startup; malformed or empty files fail startup. Use `approval: "required"` for
shell tools unless a pre-authorized, narrow tool is intended. `deploy/v2/worker-tools.example.json`
shows an argv-based local shell declaration. A Worker still runs the existing
`personal-agent-v2-worker run` binary and connects outbound to `PA_V2_BRAIN_BIND`
(same address as the embedded gateway's gRPC listener, default `127.0.0.1:50071`).

### Examples

```powershell
$env:PA_V2_DATA_DIR = 'C:\data\pa-v2'
$env:PA_V2_MODEL = 'openai/gpt-4o-mini'
$env:OPENAI_API_KEY = '...'
cargo run --offline -p personal-agent-v2-api --bin personal-agent-v2
```

```powershell
# Any OpenAI-compatible endpoint (vLLM, llama.cpp, gateway, ...)
$env:PA_V2_DATA_DIR = 'C:\data\pa-v2'
$env:PA_V2_MODEL = 'my-model-id'
$env:PA_V2_BASE_URL = 'http://127.0.0.1:8000/v1'
$env:PA_V2_API_KEY_ENV = 'MY_LLM_KEY'
$env:MY_LLM_KEY = '...'
```

## Security baseline and limitations

- Default bind is loopback; a non-loopback bind without `PA_V2_API_TOKEN` or
  `PA_V2_AUTH_PASSWORD` refuses to start (`V2ServerConfig::validate` and
  `serve_with_shutdown` both enforce it). Non-loopback session auth also refuses
  non-Secure cookies unless plaintext cookies were explicitly opted into.
- Static bearer tokens are compared in constant time. Session cookies are random
  256-bit tokens stored only as SHA-256 hashes; CSRF headers are compared in
  constant time against the session-bound hash. Multiple auth methods and
  per-request precedence are described in the operator session section above.
  Ephemeral model deltas add no scopes or per-event authorization: the same
  `/v2/*` auth middleware and thread access rule gate the stream.
- **Deltas are ephemeral:** `delta` / `delta_gap` SSE events are best-effort,
  in-memory only, can be dropped under backpressure or broadcast lag, are never
  staged, persisted or replayed, and carry no SSE `id`. Durable truth is still
  the committed `message` / `run` state; a provider's final committed text may
  differ from earlier draft chunks.
- **Not implemented:** multi-user accounts/RBAC, MFA/OIDC, password change or
  recovery flows, TLS termination in-process, persistent or per-client
  failed-login limiting, a background expired-session sweeper, per-agent or
  per-thread authorization, durable or replayable token-delta streaming,
  resumable delta cursors, WebSocket transport, a fully aligned V2 console and
  default cutover, file/artifact
  endpoints, snapshot-consistent pagination across concurrent writers,
  multi-process/worker scheduling. Committed-state SSE plus ephemeral
  in-flight deltas, bounded keyset/streaming pagination (above), and the
  optional single-operator session layer (above) are implemented.
- `POST .../cancel` is cooperative: a model/tool already dispatched may finish; the
  engine conservatively records an unobserved dispatched effect as `unknown`.
  A provider stream that observes its cancel token can settle the run as `cancelled`.
- `decide_approval` is idempotent for the same decision; the opposite decision after
  a decision exists is `409 conflict`.
- `/healthz` delegates to `Engine::health_check()`, a read-only `SELECT 1` liveness probe on the existing V2 SQLite pool plus static fields. It does not take the maintenance write gate or cross-process lease and can answer during an in-process maintenance window. A closed/unavailable pool returns the stable `503 unavailable` / `database health check failed` response without internal details; success does not imply that writes are available or durable recovery succeeded.
- Graceful shutdown stops the HTTP accept loop on Ctrl-C; detached driver tasks are
  not drained by `serve_with_shutdown` and are expected to settle durably.

## Tests

`cargo test --offline -p personal-agent-v2-api` — **94 tests** in the current
package run: 23 lib unit tests (3 `events` cursor/config/producer-panic supervision + 2 embedded-console asset/path tests + 12 `worker_tools`
allowlist/approval/error/timeout/extreme-boundary/artifact-delivery/
deterministic-effect-id pure-mapping tests + 4 DTO contracts for worker-effect, budget outstanding, budget reservation transitions and idempotent reserve request parsing + 2 production-http guards: the storage-boundary source guard and the panic-to-JSON-500 unit test), 34
real-HTTP/SSE tests in `tests/api.rs`, 18 real-HTTP session-auth tests in
`tests/auth.rs`, 10 pagination tests in `tests/pagination.rs`, and 9 real Brain
gRPC / router integration tests in `tests/worker_tools.rs`. The real-HTTP suite includes `/healthz` returning 200 while the in-process maintenance gate is held, then the stable, detail-free 503 `unavailable` response after the Engine SQLite pool is closed. `budget_outstanding_reflects_durable_ledger_states_but_never_changes_them` drives real durable Engine runs and holds on two threads, then verifies bearer protection, zero sums, unresolved holds versus settled charges, partial and idempotent settlement, release of an uncharged hold, and unchanged ledgers after public GETs; it also checks the fail-closed internal error after closing the Engine pool. `budget_reservation_settlement_and_release_are_authenticated_idempotent_and_conflict_safe` seeds two reservations in real durable runs and drives the authenticated POST endpoints: missing/wrong bearer and negative actual usage never mutate, a partial settlement returns the complete explicit DTO and replay is idempotent, conflicting amounts and settled-then-release are `409`, release is idempotent with a null settlement, unknown ids are `404`, the global outstanding snapshot reflects every transition, and a closed Engine maps to the detail-free `500 internal_error`. `budget_reservation_creation_idempotency_auth_replay_and_ledger_contract` drives the authenticated reserve endpoint with a real durable Engine: it verifies missing/invalid keys are rejected before any ledger write, first admission is `201`, identical retries return `200` with the original id and current reserved/settled state without double charging, changed identity is `409`, invalid/negative inputs and cap failures keep the ledger unchanged, and rejected keys remain retryable; the Engine integration suite separately covers same-key replay across a closed and newly opened handle. The limit is intentionally not part of replay identity, and rejected requests create no durable row. `budget_reservation_lookup_is_authenticated_readonly_and_reflects_current_state` seeds reserved holds through the real Engine, checks missing/wrong bearer never disclose the reservation, compares the exact public `BudgetReservationDto` before and after a repeated GET, then observes the same id through settlement and release: state, `settled_micros`, and timestamps match the durable Engine row, unknown ids are `404`, GET never mutates either hold, and a closed pool maps to the detail-free `500 internal_error`. `budget_reservation_list_is_authenticated_paginated_filterable_and_read_only` seeds durable holds across two real active runs and checks missing/wrong bearer rejection, exact DTO pages in `(created_at, id)` order, `has_more`/`next_cursor` and a disjoint second page that ends with no cursor, `run_id` and post-settlement/release `state` filters plus their AND combination, unchanged Engine rows across repeated reads, `400 invalid_query` for empty `run_id` or unsupported state/zero/over-max/non-numeric limit/malformed cursor, `404 not_found` for an unknown run, and detail-free `500 internal_error` after pool close. The list reads existing holds only; resizing, spending policy and automatic charging are not introduced. Settle/release remain conditional operations on existing holds; creating a reservation now has an idempotency contract. `message_search_is_authenticated_owner_scoped_bounded_and_read_only` writes committed durable messages through the real Engine and verifies missing/wrong bearer rejection, exact hit fields/order/snippets, lowercase and Unicode multi-term AND matching, exclusion of hidden thinking/tool-call arguments/JSON from results, owner-only scope, default limit 20 versus explicit limit 100 with `has_more`, `400 invalid_query` for missing/blank filters or invalid limit, `404 not_found` for an unknown owner, unchanged Engine transcripts after repeated searches, and detail-free `500 internal_error` after pool close. Search is a read-only committed-JSONL scan; no search index, memory-object scanning or context compression is introduced. The direct-process test uses the actual Worker runner
and OS processes for inline success (zero exit), definitive failure (nonzero
exit), and cancellation only after confirmed process exit; it also checks the
`Arc<dyn ToolBackend>` injection type. Four tests drive a real Engine
`RunDriver` with a scripted `ModelClient` and the injected `WorkerToolBackend`:
- `real_worker_tool_approval_survives_full_restart_and_executes_once` parks the
  tool at `WaitKind::Approval`, checks the durable policy/Worker/payload binding,
  and proves zero tool effects and zero Worker jobs before approval. After
  approval it drops the Engine/driver/backend, stops the real Worker, shuts down
  Brain, reopens both SQLite stores, reconnects the Worker with its persisted
  issued credential, and resumes the wait. The model receives the real inline
  Completed JSON as text, while the Engine has exactly one tool effect and the
  Worker report records exactly one started/completed OS job. Repeated resume or
  drive of the Completed Run dispatches nothing.
- `denied_real_worker_tool_never_starts_a_job_or_process` denies the durable
  approval, lets the model finish after the error tool result, and checks no
  tool effect and a real Worker report with zero started jobs.
- `durable_engine_effect_alone_identifies_the_real_brain_job_before_timeout`
  dispatches a pre-authorized tool to an offline target with a 2.5s bounded
  backend timeout. While the backend is still waiting and no ToolResult or
  details exist yet, it reads the Engine's real Dispatched tool effect, derives
  the job id from that durable key alone, and finds the actual Queued Brain job
  in `worker_snapshot`. The tool becomes conservative Unknown, the Brain job
  stays nonterminal without a result, and after dropping/reopening the Engine
  the persisted effect derives the same job id with no replay. It does not kill
  a process mid-call; it exercises the durable identity before settlement and
  after restart.
- `http_model_approval_survives_full_restart_and_executes_real_worker_once`
  drives the actual `V2Service::with_worker_tools` router with bearer auth and a
  real durable Engine/Brain plus real Worker OS process. HTTP creates the
  agent/thread, submits a message, observes `waiting/approval`, checks the
  policy/Worker/payload binding through the approvals API, and verifies zero
  tool effects and Worker jobs. After the detached actor explicitly unloads
  from its idle wait, the test drops the full HTTP service graph, backend and
  Engine, gracefully stops the Worker, shuts down Brain, reopens both durable
  SQLite stores, reconnects with the issued Worker credential, and confirms
  the same pending approval survives. HTTP approval decision auto-resumes to
  `completed`: the model sees the verified inline JSON, the canonical HTTP
  message transcript carries `tool_result` content and structured details
  (derived `job_id`, Worker id, `inline_json`, content-delivered flag), and the
  authenticated read-only effect endpoint returns exactly the same verified
  success/details before and after repeated reads. The Worker report records
  exactly one started/completed OS job and no failure or cancellation.

The raw-gRPC artifact test, `real_grpc_verified_text_artifact_delivery_honors_policy_and_budget`,
starts a real in-memory tonic Brain and uses a low-level protocol-conformant
raw Worker peer (not an OS-process runner: the stock runner currently reports
inline results only) to upload real artifact chunks and send Completed with
the returned ArtifactRef. It exercises three real `execute_for_effect` calls
with distinct durable keys: valid UTF-8 text exactly at the configured budget
becomes exact model text; one byte over budget remains a stored, verified
artifact but returns `metadata_only_fallback` with no truncation or body
leakage; the default MetadataOnly policy returns the descriptor only. After
each job, read-only `probe_effect(key)` is checked to return the identical
Settled evidence under that backend's configured policy (including the
fallback and MetadataOnly cases) with no extra dispatch. The pure tests
additionally cover every textual media-type accepted, malformed types, invalid
UTF-8, and ordinary non-text binary types.

These remain injected-backend tests: the HTTP binary and `run_from_env` still
do not configure Worker tools by default. With the explicit
`V2Service::with_worker_tools` builder, however, the HTTP model-driven path is
now exercised end to end, including a full pending-approval restart and real
Worker execution (see the final model-driven bullet above). The three direct
router tests use real in-process `oneshot` requests, real Brain state and (for
settlement) a real Worker OS process, but execute the backend directly rather
than submitting an HTTP model-driven run: they check missing/wrong-token 401,
missing/blank/unknown query 400 `invalid_query`, `not_enqueued` plus absent
Brain attempt, no route on generic `with_tools` (404), queued before and after
the backend times out to Unknown, and exact verified inline
settlement/details unchanged across repeated reads of attempt, job result and
Worker queue. Only the opted-in strict UTF-8 textual subset is delivered; binary/image artifact bytes are not model-delivered. The pagination tests cover bounded
`after_seq`/`limit` message pages (multi-page walk, non-contiguous and exact
boundary cursors, empty/terminal pages, mid-walk append, trailing partial line,
malformed middle line -> `500 integrity_error`, strict 400 validation), default
100/max 200 behaviour, keyset agent/thread/run/approval and global approval walks
with tied timestamps, closed-set status filtering and invalid status/cursor 400s,
opaque invalid cursors, bearer-token enforcement on all paginated routes, and a
real ephemeral TCP listener with reqwest. All pre-existing tests are kept green
unchanged in behaviour. On the engine side, `crates/engine/tests/pagination.rs`
adds 8 tests (streaming message pages, partial tail, malformed middle, seq gap /
duplicate id, thread keyset ties, run + approval keyset ties, agent keyset ties,
and global approval status filtering with keyset ties) and
`RunDriver::subscribe_stream()` has 5 dedicated tests in
`crates/engine/tests/runtime_stream.rs`; the engine suite is 120 passed, 1 ignored. Transcript search coverage in `tests/search.rs` and `tests/api.rs` exercises committed-only JSONL reads, Chinese and other Unicode literal matching, multi-term AND across visible text blocks, owner scoping, hidden-field exclusion, bounded snippets, integrity errors, invalid bounds, and keyset cursor pagination across threads and within a thread with replay-safe, no-repeat/no-gap walks and strict 400 rejection for malformed cursors.

Original 15 (all still green): health; agent/thread create/list/get; submission
returns before a gated model completes and transcript updates; second submission
creates a second run; approval allow (execute once + auto-resume); approval deny
(never executes + error tool result + auto-resume); cancel in-flight gated model
reaches `cancelled`; unknown-id 404 mapping on every resource; malformed JSON/
missing fields/query 400s; static bearer 401/200 flow; non-loopback bind policy;
real pi-ai preset/custom provider construction and missing-key errors with injected
env; `from_config_with_env` wiring; real ephemeral-port listener with reqwest
round-trip and graceful shutdown.

New SSE tests (each starts an ephemeral listener and consumes SSE incrementally
with reqwest, bounded by timeouts):

1. gated detached model -> committed user/assistant `message` events in seq order
   plus `completed` `run` event without another HTTP request;
2. approval flow -> tool-call message + `waiting` (`wait_kind=approval`) run event,
   real HTTP decision, then tool result + final assistant + `completed` run event;
3. `?after_seq`/`Last-Event-ID` replay with no duplicate old messages, query
   precedence (including over a malformed header), live append after cursor,
   header-only resume, run resync, and invalid cursors -> `400 invalid_cursor`;
4. bearer `401` JSON and unknown/invalid thread `404` JSON before upgrade with no
   hang, then authorized SSE delivery;
5. cancel transitions `running` -> `cancelled` without leaking late model text;
6. `: keep-alive` heartbeat, dropped client stops polling (`active_event_streams()`
   returns to 0), while health and another subscriber still work;
7. model dispatch error reaches an `unknown` terminal `run` event;
8. deterministic Engine lifecycle transitions `pending` -> `running` -> `failed`;
9. mid-stream Engine read error emits one `error` event and closes the stream; the lib supervisor test panics a producer and verifies one fixed detail-free `stream_error` event before close.

Ephemeral in-flight delta tests (also real HTTP/SSE, bounded by timeouts):

10. a live test-driven provider stream emits `text_start`, ordered `text_delta`s
    and `text_end` as `event: delta` frames with no SSE `id` while the run is
    still running, before the committed assistant `message` (full text, SSE id)
    and `completed` `run`; a late subscriber and a `Last-Event-ID` reconnect get
    the committed messages/run snapshot and never any historical delta or gap;
11. a slow SSE client that never reads while a 3000-chunk burst streams, and a
    client that disconnects mid-stream, do not block model completion or durable
    persistence; the slow client still eventually receives the committed
    full-text `message` / `completed` run (dropped deltas carry no ids);
12. unauthorized (`missing` / wrong bearer) SSE requests stay JSON `401` while
    the authorized provider stream is live and the authorized subscriber receives
    its ephemeral delta followed by the committed final answer, which contains no
    draft delta text.


Operator session auth tests (`tests/auth.rs`, real in-process HTTP through the
full router; isolated tempdirs; injectable clock, no real waiting):

1. no-auth mode stays open, reports `local-operator`, and refuses login/logout;
2. login sets HttpOnly `pa_session` + readable `pa_csrf` cookies, JSON has no
   session token, cookie GET works and CSRF token recovery only echoes a
   matching `pa_csrf`;
3. eight failed logins -> `429` + `Retry-After: 60` (correct password also 429,
   no cookies), `Retry-After: 1` one second before the window slides, then a
   correct login succeeds at +60 s;
4. a successful login clears the failure window;
5. missing credentials and invalid/unknown/upper-case/quoted/empty/truncated/
   duplicate cookies are JSON `401` on normal routes and on SSE (no stream),
   across a single `Cookie` header and duplicate `Cookie` headers;
6. cookie POST to agents/threads/messages without or with wrong CSRF (including
   the session token used as CSRF) is `403` and leaves tables, transcript and
   model calls unchanged; the correct CSRF header succeeds and wakes the model;
7. cancel and approval-decision POSTs are `403` before the handler without CSRF
   and reach the handler (`404`) with it;
8. with both static bearer and session auth, bearer mutations work without CSRF,
   wrong/non-Bearer `Authorization` headers never fall back to valid cookies,
   cookie + CSRF still works, and login stays public;
9. logout requires CSRF, revokes in SQLite, clears both cookies with
   `Max-Age=0`, and old cookies stay rejected;
10. an injectable clock rejects expiry exactly at `expires_at` and the next
    login cleans expired rows;
11. sessions survive `V2Service`/router recreation on the same data directory,
    revoked sessions stay revoked across restarts, and fresh logins work;
12. SQLite rows contain only the expected hashes, and a raw scan of every data
    file finds no plaintext password, session token or CSRF token;
13. overlong passwords (`400`), oversized login bodies (`413`), malformed JSON
    and missing fields (`400`) are rejected without consuming the limiter;
14. the Secure flag on login/logout cookies and a custom TTL are honoured;
15. env defaults/validation: empty/short password errors never echo the secret,
    operator/TTL/bool parsing, V1 defaults, bind-dependent Secure default,
    explicit non-loopback insecure opt-in, Debug redaction;
16. `V2ServerConfig::from_env_with` wiring and non-loopback rules (no auth
    refused, static token accepted, session auth accepted with Secure cookies,
    explicit plaintext opt-in accepted, programmatic insecure config refused,
    `with_session_auth` rejects an empty password).

Auth-slice verification commands (exclusive target/temp dirs used for this slice):

```powershell
$env:CARGO_TARGET_DIR = "$env:TEMP\pa-v2-auth-r6-target"
$env:TMP = "$env:TEMP\pa-v2-auth-r6-temp"
$env:TEMP = $env:TMP
cargo fmt -p personal-agent-v2-api -- --check
cargo test --offline -p personal-agent-v2-api --no-fail-fast
cargo clippy --offline -p personal-agent-v2-api --all-targets -- -D warnings
```
Verification commands (exclusive target/temp dirs under `%TEMP%`):

```powershell
$env:CARGO_TARGET_DIR = "$env:TEMP\pa-token-stream-target"
$env:TEMP = "$env:TEMP\pa-token-stream-temp"
cargo fmt -p personal-agent-engine -p personal-agent-v2-api -- --check
cargo test --offline -p personal-agent-engine -p personal-agent-v2-api --no-fail-fast
cargo clippy --offline -p personal-agent-engine -p personal-agent-v2-api --all-targets -- -D warnings
```
