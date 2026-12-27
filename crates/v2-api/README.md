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
- `V2Service::open(data_dir, model, prompt)` — opens a fresh V2 engine.
- `V2Service::from_config(config)` / `from_config_with_env(config, &MemoryEnv)` —
  real `ProviderModelClient` over a pi-ai `Provider`.
- `V2Service::with_api_token(token)` / `with_optional_api_token(Option<String>)`.
- `V2Service::engine()`, `V2Service::manager()`, `V2Service::active_event_streams()`.
- `router(service) -> axum::Router`, `router_with_token(service, Option<String>)`,
  `router_with_sse_config(service, SseConfig)` (`SseConfig::new(poll_interval, keepalive_interval)`).
- `serve(service, addr)`, `serve_with_shutdown(service, listener, shutdown_future)`, `serve_from_env()`.
- `build_provider(settings)`, `build_provider_with_env(settings, &MemoryEnv)`, `ProviderSettings`.

## Routes (JSON + SSE: committed state and ephemeral deltas)

| Method | Path | Request | Success |
| --- | --- | --- | --- |
| GET | `/healthz` | — | `200 {status:"ok",runtime:"v2",db:"ok",version}` (never requires a token) |
| POST | `/v2/agents` | `{name}` | `201 AgentDto` |
| POST | `/v2/threads` | `{owner_agent_id, purpose?}` | `201 ThreadDto` |
| GET | `/v2/threads?owner_agent_id=...` | query required | `200 {owner_agent_id, threads}` |
| GET | `/v2/threads/{id}` | — | `200 ThreadDto` |
| POST | `/v2/threads/{id}/messages` | `{text}` | `202 {message_id, run_id, message}`; driver detached |
| GET | `/v2/threads/{id}/messages` | — | `200 {thread_id, messages}` (MessageEntry incl. role/content/status/run_id) |
| GET | `/v2/threads/{id}/runs` | — | `200 {thread_id, runs}` |
| GET | `/v2/threads/{id}/events` | optional `?after_seq=<seq>`; optional `Last-Event-ID` header | `200 text/event-stream`: committed `message`/`run` events plus ephemeral, non-replayed `delta`/`delta_gap` events (see below) |
| GET | `/v2/runs/{id}` | — | `200 RunDto` |
| POST | `/v2/runs/{id}/cancel` | — | `200 RunDto` (durable cancel + live driver token via the thread actor) |
| GET | `/v2/runs/{id}/approvals` | — | `200 {run_id, approvals}` |
| GET | `/v2/approvals/{id}` | — | `200 ApprovalDto` |
| POST | `/v2/approvals/{id}/decide` | `{approve, decided_by}` | `200 ApprovalDto`; the owning actor auto-resumes the waiting run |

`RunDto.status` is one of `pending|running|waiting|cancelling|completed|failed|cancelled|unknown`;
`ApprovalDto.status` is `pending|approved|denied|expired|cancelled`.

### Errors

All failures use `{"error":{"code":"...","message":"..."}}`:

- `404 not_found` — unknown agent/thread/run/approval/route (`EngineError::NotFound`).
- `404 not_found` on `/events` — unknown/malformed thread ID, returned as JSON before any SSE upgrade.
- `409 conflict` / `invalid_transition` — `EngineError::Conflict` / `InvalidTransition`
  (duplicate purpose, conflicting approval decision, already-terminal cancel, ...).
- `400 invalid_json` — malformed JSON, missing/mistyped field, wrong content type;
  `400 invalid_request` — empty/oversize semantic input; `400 invalid_query` / `invalid_path`.
- `401 unauthorized` — missing/invalid static bearer token (`WWW-Authenticate: Bearer`).
- `400 invalid_cursor` — non-unsigned-base-10 or overflowing `?after_seq=` / `Last-Event-ID` on `/events`.
- `405 method_not_allowed` — JSON envelope, not an empty body.
- `413 payload_too_large`; `503 unavailable` — `/healthz` DB probe failed.
- `500 internal_error` / `integrity_error` — `EngineError::Integrity` and all other engine
  errors; internal details are logged with `tracing` and never echoed to clients.


## Server-Sent Events stream

`GET /v2/threads/{thread_id}/events` is an SSE stream for a thread's durable
transcript and run state plus **ephemeral, best-effort in-flight model
deltas**. Committed `message` / `run` events are still derived only from the
public `Engine` read APIs. `delta` / `delta_gap` events are forwarded from the
live in-memory `RunDriver` broadcast hub (`RunDriver::subscribe_stream()`):
they are never read from or written to staging, the Thread JSONL, SQLite, the
mailbox or any other durable store, and they are never replayed.

- **Auth / validation before upgrade:** the same static bearer check as every
  `/v2/*` route (`401 unauthorized` JSON, `WWW-Authenticate: Bearer`); unknown
  or malformed thread IDs are `404 not_found` JSON; invalid cursors are
  `400 invalid_cursor` JSON. Only then does the response become
  `200 text/event-stream` (`Cache-Control: no-cache`, `X-Accel-Buffering: no`).
  None of these failures upgrade or hang. Deltas change neither token checking
  nor per-resource authorization; there is still no token-level scoping.
- **Events:**

  | Event | `data` JSON | SSE `id` | When |
  | --- | --- | --- | --- |
  | `message` | committed `MessageEntry` (same shape as an entry in `GET /v2/threads/{id}/messages`) | decimal message `seq` | once per committed entry with `seq > cursor`, ascending `seq` |
  | `run` | `RunDto` (same shape as `GET /v2/runs/{id}`) | none | on connect for every current run (the run snapshot), then whenever a run appears or any durable field changes (`status`, wait fields, `cancel_requested`, `updated_at`, `terminal_reason`, timestamps, ...) |
  | `delta` | engine `RunStreamEvent`: `{"type":"delta","run_id","thread_id","sequence","kind","content_index","delta"?,"content"?,"tool_call_id"?,"tool_name"?,"arguments"?,"turn"?,"call"?}` | none | while a Provider stream is live, as chunks arrive; only for deltas published after this connection subscribed |
  | `delta_gap` | `{"type":"delta_gap","thread_id","run_id","expected_sequence":N,"received_sequence":M,"missed":K}` | none | best effort immediately before a `delta` whose per-run `sequence` jumped on a connection that already saw a delta for that run |
  | `error` | `{"error":{"code":"stream_error","message":"..."}}` | none | best effort immediately before closing if an Engine read fails mid-stream |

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
  the Web UI cutover itself (this crate ships the HTTP/SSE API only).

## Environment (binary / `run_from_env`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `PA_V2_DATA_DIR` | **required** | clean V2 data directory; V1 DBs are rejected by the engine |
| `PA_V2_BIND` | `127.0.0.1:8080` | listen address; non-loopback requires a token or startup is refused |
| `PA_V2_API_TOKEN` | unset | static bearer token for every `/v2/*` route; `/healthz` stays open; set-but-empty is a startup error |
| `PA_V2_SYSTEM_PROMPT` | built-in prompt | driver system prompt override |
| `PA_V2_MODEL` | **required** | preset reference `provider/model` (e.g. `openai/gpt-4o-mini`), or bare id with `PA_V2_PROVIDER` for presets, or a model id for a custom endpoint |
| `PA_V2_PROVIDER` | unset / `custom` | provider id for a bare preset model id; overrides custom endpoint provider id |
| `PA_V2_BASE_URL` | unset | custom OpenAI-/Anthropic-compatible endpoint base URL |
| `PA_V2_API` | `openai-completions` | custom endpoint wire family: `openai-completions` or `anthropic-messages` |
| `PA_V2_API_KEY_ENV` | preset default, else `PA_V2_API_KEY` | name of the environment variable holding the API key |
| `RUST_LOG` | `info` | tracing filter |

API keys are never accepted in values: presets read `OPENAI_API_KEY` /
`ANTHROPIC_API_KEY` / `GEMINI_API_KEY`; custom endpoints read `PA_V2_API_KEY` or the
variable named by `PA_V2_API_KEY_ENV`. If that variable is missing, empty, or has
surrounding whitespace, startup fails with a message naming the provider and the
variable only. There is no fabricated/echo fallback model.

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

- Default bind is loopback; non-loopback bind without `PA_V2_API_TOKEN` refuses to
  start (`V2ServerConfig::validate` and `serve_with_shutdown` both enforce it).
- Static bearer token is compared in constant time. This is the only auth.
  Ephemeral model deltas add no token-level scopes or per-event authorization:
  the same `/v2/*` bearer check and thread access rule gate the stream.
- **Deltas are ephemeral:** `delta` / `delta_gap` SSE events are best-effort,
  in-memory only, can be dropped under backpressure or broadcast lag, are never
  staged, persisted or replayed, and carry no SSE `id`. Durable truth is still
  the committed `message` / `run` state; a provider's final committed text may
  differ from earlier draft chunks.
- **Not wired / not implemented this round:** V1 auth/session middleware, user
  accounts, CSRF, rate limiting, per-agent/per-thread authorization, durable or
  replayable token-delta streaming, resumable delta cursors, WebSocket
  transport, Web UI cutover, file/artifact endpoints, pagination,
  multi-process/worker scheduling. Committed-state SSE plus ephemeral
  in-flight deltas is implemented (above).
- `POST .../cancel` is cooperative: a model/tool already dispatched may finish; the
  engine conservatively records an unobserved dispatched effect as `unknown`.
  A provider stream that observes its cancel token can settle the run as `cancelled`.
- `decide_approval` is idempotent for the same decision; the opposite decision after
  a decision exists is `409 conflict`.
- `/healthz` is only a `SELECT 1` probe on the V2 SQLite pool plus static fields.
- Graceful shutdown stops the HTTP accept loop on Ctrl-C; detached driver tasks are
  not drained by `serve_with_shutdown` and are expected to settle durably.

## Tests

`cargo test --offline -p personal-agent-v2-api` — **29 tests**: the original 15
integration tests plus 12 real-HTTP/SSE integration tests in `tests/api.rs`
(9 committed-state SSE + 3 ephemeral-delta SSE), and 2 unit tests in
`src/events.rs` (cursor precedence/validation, default config). The engine-side
`RunDriver::subscribe_stream()` has 5 dedicated tests in
`crates/engine/tests/runtime_stream.rs` (`cargo test --offline -p
personal-agent-engine --test runtime_stream`).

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
9. mid-stream Engine read error emits one `error` event and closes the stream.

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

Verification commands (exclusive target/temp dirs under `%TEMP%`):

```powershell
$env:CARGO_TARGET_DIR = "$env:TEMP\pa-token-stream-target"
$env:TEMP = "$env:TEMP\pa-token-stream-temp"
cargo fmt -p personal-agent-engine -p personal-agent-v2-api -- --check
cargo test --offline -p personal-agent-engine -p personal-agent-v2-api --no-fail-fast
cargo clippy --offline -p personal-agent-engine -p personal-agent-v2-api --all-targets -- -D warnings
```
