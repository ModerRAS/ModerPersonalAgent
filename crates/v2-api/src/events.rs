//! Committed-state plus ephemeral-delta Server-Sent Events for a Thread.
//!
//! `GET /v2/threads/{thread_id}/events` upgrades to `text/event-stream` after
//! the same bearer-token check as every `/v2/*` route and a durable existence
//! check (unknown/invalid thread IDs are an ordinary JSON 404, and missing or
//! bad auth is a JSON 401, both *before* the stream upgrade).
//!
//! Durable state comes only from what is already committed to the V2 [`Engine`]:
//!
//! - `event: message` — one committed transcript entry per event, JSON shaped
//!   exactly like an entry in `GET /v2/threads/{id}/messages`. SSE `id:` is the
//!   entry's durable numeric `seq` in decimal. Entries are emitted once, in
//!   ascending `seq` order. Only entries with `seq > cursor` are emitted.
//! - `event: run` — a full [`RunDto`] (JSON shaped exactly like
//!   `GET /v2/runs/{id}`) whenever a Run first appears or any durable field
//!   changes (`status`, wait fields, `cancel_requested`, `updated_at`, ...).
//!   On every connect the current runs are (re)emitted as `run` events first,
//!   which is the run snapshot: reconnecting always resyncs run state even
//!   though resume cursors are message-seq based. `run` events carry no SSE
//!   `id:`.
//! - `event: delta` — **ephemeral, best-effort, in-memory** model output
//!   while a Provider stream is still in flight. Data is the engine
//!   `RunStreamEvent` JSON: `type` (`delta`), `run_id`, `thread_id`,
//!   `sequence` (1-based per Run), `kind` (`text_start`, `text_delta`,
//!   `text_end`, `thinking_start`, `thinking_delta`, `thinking_end`,
//!   `tool_call_start`, `tool_call_delta`, `tool_call_end`), `content_index`
//!   and, when applicable, `delta` (incremental chunk), `content` (full block
//!   text on `*_end`), `tool_call_id`, `tool_name`, `arguments` (full JSON
//!   argument string on `tool_call_end`), `turn` (Run-wide 1-based assistant
//!   turn) and `call` (Run-wide 0-based model attempt index matching the
//!   `{run_id}:call:{n}` effect key). `delta` events carry **no SSE `id:`**
//!   and are published only when a consumer happens to be attached; they
//!   are never staged, persisted or replayed after reconnect.
//! - `event: delta_gap` — best-effort advisory, no SSE `id:`:
//!   `{"type":"delta_gap","thread_id":...,"run_id":...,"expected_sequence":N,
//!   "received_sequence":M,"missed":K}`. Emitted immediately before a
//!   `delta` whose per-Run `sequence` jumped on a connection that already
//!   saw an earlier delta for that Run. The first delta seen for a Run only
//!   sets a baseline (joining mid-Run is not a gap).
//! - `event: error` — best-effort JSON `{"error":{"code":"stream_error",
//!   "message":"..."}}` emitted immediately before closing the stream if an
//!   Engine read fails mid-stream or the detached producer task panics. A panic
//!   payload is never echoed (the message is fixed); the stream never spins or
//!   stalls silently on a read error.
//!
//! Resume cursor precedence: query `?after_seq=<u64>` wins over the standard
//! `Last-Event-ID` request header; if neither is present the cursor is `0`, so
//! all committed messages are replayed. Both accept only an unsigned base-10
//! integer (message `seq`); an empty, negative, non-numeric or overflowing
//! cursor is HTTP 400 with `{"error":{"code":"invalid_cursor",...}}` before
//! the upgrade. Because only `message` events set an SSE id, a browser
//! `EventSource` automatically sends the last seen message seq as
//! `Last-Event-ID` on reconnect. Reconnect replays committed `message`
//! events after that cursor and the full current `run` snapshot; it never
//! replays `delta` or `delta_gap` events. A client that connects after a
//! model has already streamed some text only receives deltas emitted after
//! it subscribed, followed by the eventual committed `message` with the
//! complete assistant text.
//!
//! **Ephemerality and limits.** Deltas are forwarded from the live in-memory
//! `RunDriver` broadcast hub; staging/partial model output is never read from
//! or written to durable storage. They are best-effort only: with no
//! subscriber they are not even allocated, a lagging broadcast receiver or a
//! full SSE queue drops them (surfacing as a sequence jump / `delta_gap`), and
//! they stop when the Run's provider stream ends. The eventual committed
//! `message` and terminal `run` remain the only source of truth, so a lost
//! delta never loses text. Authentication and route validation are unchanged
//! (the same bearer-token check and durable thread existence check happen
//! before the upgrade; there is no token-level authorization).
//!
//! Committed messages produced asynchronously by the detached actor driver
//! (model calls, tool results, approval waits, auto-resume) appear on an
//! already-open stream without another HTTP request. Each stream owns one
//! background producer task that polls the public Engine read APIs at
//! [`SseConfig::poll_interval`] and sends committed events through a bounded
//! channel (64 slots) with backpressure, while ephemeral deltas are enqueued
//! with non-blocking `try_send` and dropped when the queue is full. A slow
//! HTTP client therefore never stalls the runtime or displaces committed
//! events and cannot grow memory without bound. Dropping the response body
//! closes the channel and ends the producer promptly
//! (`V2Service::active_event_streams` returns to zero). An idle stream receives
//! an SSE comment heartbeat (`: keep-alive`) every
//! [`SseConfig::keepalive_interval`].

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Extension, State};
use axum::http::{header, HeaderMap, HeaderValue};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::{stream, FutureExt};
use personal_agent_engine::{Engine, RunDriver, RunStreamEvent};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{broadcast, mpsc};

use crate::dto::RunDto;
use crate::error::ApiError;
use crate::http::{ApiPath, ApiQuery};
use crate::service::V2Service;

/// Name of the SSE event carrying one committed transcript entry.
pub const EVENT_MESSAGE: &str = "message";
/// Name of the SSE event carrying one full [`RunDto`] snapshot/delta.
pub const EVENT_RUN: &str = "run";
/// Name of the terminal SSE event emitted when an Engine read fails.
pub const EVENT_ERROR: &str = "error";
/// Name of the ephemeral SSE event carrying one in-flight model delta.
///
/// `delta` events are memory-only, best-effort and carry no SSE `id:`; they
/// are never replayed after a reconnect and never replace committed
/// `message` / `run` events as durable truth.
pub const EVENT_DELTA: &str = "delta";
/// Name of the ephemeral advisory event emitted before a delta whose
/// per-Run `sequence` jumped (broadcast lag or a full SSE queue dropped the
/// deltas in between). It carries no SSE `id:` and is itself best-effort.
pub const EVENT_DELTA_GAP: &str = "delta_gap";
/// Keepalive comment text (emitted as `: keep-alive`).
pub const KEEPALIVE_COMMENT: &str = "keep-alive";
/// Bounded per-stream queue between the producer task and the HTTP body.
pub const EVENT_CHANNEL_CAPACITY: usize = 64;

/// Tunable intervals for the SSE event producers.
///
/// Both intervals are clamped to at least 1 ms when a stream starts so a zero
/// duration can never busy-loop the poller or the keepalive timer.
#[derive(Debug, Clone, Copy)]
pub struct SseConfig {
    /// How often each stream polls the Engine read APIs for committed changes.
    pub poll_interval: Duration,
    /// How often an idle stream emits a `: keep-alive` SSE comment.
    pub keepalive_interval: Duration,
}

impl SseConfig {
    /// Default poll cadence (150 ms): committed messages and run transitions
    /// arrive without a client request while remaining a modest read load.
    pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(150);
    /// Default keepalive cadence (15 s) for idle streams and intermediaries.
    pub const DEFAULT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

    /// Build a configuration from explicit poll and keepalive intervals.
    #[must_use]
    pub fn new(poll_interval: Duration, keepalive_interval: Duration) -> Self {
        Self {
            poll_interval,
            keepalive_interval,
        }
    }
}

impl Default for SseConfig {
    fn default() -> Self {
        Self {
            poll_interval: Self::DEFAULT_POLL_INTERVAL,
            keepalive_interval: Self::DEFAULT_KEEPALIVE_INTERVAL,
        }
    }
}

/// Query parameters accepted by the event-stream endpoint.
#[derive(Debug, Default, Deserialize)]
pub struct EventsQuery {
    /// Message seq cursor; when present it takes precedence over
    /// `Last-Event-ID`. Kept as a string so malformed values map to the
    /// explicit `invalid_cursor` 400 instead of a generic query error.
    #[serde(default)]
    pub after_seq: Option<String>,
}

/// RAII guard that decrements the service's active-stream gauge on task exit
/// (normal completion, Engine read error, or client disconnect).
pub(crate) struct EventStreamGuard {
    counter: Arc<AtomicUsize>,
}

impl EventStreamGuard {
    pub(crate) fn new(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self { counter }
    }
}

impl Drop for EventStreamGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Parse a cursor as a plain unsigned base-10 integer. Whitespace around the
/// value is tolerated; signs, empty strings and overflow are rejected.
fn parse_cursor(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    trimmed.parse::<u64>().ok()
}

/// Resolve the resume cursor with documented precedence: `?after_seq=` first,
/// then `Last-Event-ID`, then 0. An invalid value in the winning source is a
/// 400 `invalid_cursor`; the lower-precedence source is ignored when the
/// query parameter is present.
fn resolve_cursor(
    after_seq: Option<&str>,
    last_event_id: Option<&HeaderValue>,
) -> Result<u64, ApiError> {
    if let Some(raw) = after_seq {
        return parse_cursor(raw).ok_or_else(|| {
            ApiError::bad_request(
                "invalid_cursor",
                "after_seq must be an unsigned base-10 integer message seq",
            )
        });
    }
    match last_event_id {
        None => Ok(0),
        Some(value) => {
            let raw = value.to_str().map_err(|_| {
                ApiError::bad_request(
                    "invalid_cursor",
                    "Last-Event-ID must be an unsigned base-10 integer message seq",
                )
            })?;
            parse_cursor(raw).ok_or_else(|| {
                ApiError::bad_request(
                    "invalid_cursor",
                    "Last-Event-ID must be an unsigned base-10 integer message seq",
                )
            })
        }
    }
}

/// `GET /v2/threads/{thread_id}/events` — SSE stream of committed state plus
/// ephemeral, best-effort in-flight model deltas.
///
/// Validation order: cursor first (`invalid_cursor` 400), then durable thread
/// existence (engine `NotFound` -> JSON 404). Only after both succeed is the
/// `text/event-stream` response returned and the producer task spawned.
pub(crate) async fn stream_thread_events(
    State(service): State<V2Service>,
    Extension(config): Extension<SseConfig>,
    ApiPath(thread_id): ApiPath<String>,
    ApiQuery(query): ApiQuery<EventsQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let cursor = resolve_cursor(
        query.after_seq.as_deref(),
        headers.get(header::HeaderName::from_static("last-event-id")),
    )?;
    // Existing only: unknown or malformed thread IDs are a plain JSON 404
    // before the response upgrades to an event stream.
    service.engine().get_thread(&thread_id).await?;
    // Subscribe once per connection, before the upgrade. The broadcast hub has
    // no replay: only deltas published after this call reach this stream.
    let deltas = service.manager().driver().map(RunDriver::subscribe_stream);

    let (tx, rx) = mpsc::channel::<Event>(EVENT_CHANNEL_CAPACITY);
    let guard = EventStreamGuard::new(service.event_stream_counter());
    let engine = service.engine().clone();
    let producer_config = config;
    let failure_tx = tx.clone();
    tokio::spawn(supervise_producer(
        run_producer(
            engine,
            thread_id,
            cursor,
            tx,
            guard,
            producer_config,
            deltas,
        ),
        failure_tx,
    ));

    let events = stream::unfold(rx, |mut rx| async move {
        rx.recv()
            .await
            .map(|event| (Ok::<Event, Infallible>(event), rx))
    });
    let keepalive = KeepAlive::new()
        .interval(config.keepalive_interval.max(Duration::from_millis(1)))
        .text(KEEPALIVE_COMMENT);
    let mut response = Sse::new(events).keep_alive(keepalive).into_response();
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok(response)
}

/// Catch panics from the detached producer task and emit one best-effort
/// terminal `error` event instead of leaving clients with an unexplained EOF.
/// The fixed payload never includes panic text.
async fn supervise_producer<F>(producer: F, failure_tx: mpsc::Sender<Event>)
where
    F: Future<Output = ()>,
{
    if AssertUnwindSafe(producer).catch_unwind().await.is_err() {
        tracing::error!("event stream producer panicked; emitting error and closing");
        let payload =
            json!({"error": {"code": "stream_error", "message": "event stream producer failed"}});
        let event = Event::default()
            .event(EVENT_ERROR)
            .data(payload.to_string());
        let _ = failure_tx.try_send(event);
    }
}

/// Background producer: poll committed state, enqueue SSE events on a bounded
/// channel, forward ephemeral deltas from the in-memory broadcast hub between
/// polls, sleep until the next poll, and exit when the client disconnects
/// (`tx.closed()` during sleep, or a failed `send`) or an Engine read fails.
async fn run_producer(
    engine: Engine,
    thread_id: String,
    mut cursor: u64,
    tx: mpsc::Sender<Event>,
    _guard: EventStreamGuard,
    config: SseConfig,
    mut deltas: Option<broadcast::Receiver<RunStreamEvent>>,
) {
    let poll_interval = config.poll_interval.max(Duration::from_millis(1));
    let mut seen_runs: HashMap<String, RunDto> = HashMap::new();
    let mut forwarder = DeltaForwarder::new(thread_id.clone());
    'stream: loop {
        if tx.is_closed() {
            break;
        }
        // Drain ephemeral deltas that arrived since the last committed poll
        // before polling, so a committed `message` never overtakes deltas the
        // provider already emitted for that message.
        if let Some(receiver) = deltas.as_mut() {
            loop {
                match receiver.try_recv() {
                    Ok(delta) => {
                        if !forward_delta(&tx, &mut forwarder, delta) {
                            break 'stream;
                        }
                    }
                    // Broadcast lag surfaces as a sequence jump on the next
                    // delta of this thread/Run; other Runs are filtered out.
                    Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                    Err(
                        broadcast::error::TryRecvError::Empty
                        | broadcast::error::TryRecvError::Closed,
                    ) => break,
                }
            }
        }
        match poll_once(&engine, &thread_id, &mut cursor, &mut seen_runs).await {
            Ok(events) => {
                let mut closed = false;
                for event in events {
                    if tx.send(event).await.is_err() {
                        closed = true;
                        break;
                    }
                }
                if closed {
                    break 'stream;
                }
            }
            Err(message) => {
                tracing::warn!(
                    thread_id = %thread_id,
                    error = %message,
                    "event stream poll failed; emitting error and closing"
                );
                // Best effort: never block a failing stream on a full queue.
                let payload = json!({
                    "error": { "code": "stream_error", "message": message }
                });
                let event = Event::default()
                    .event(EVENT_ERROR)
                    .data(payload.to_string());
                let _ = tx.try_send(event);
                break 'stream;
            }
        }
        // Wait for the next poll tick, a new ephemeral delta, or disconnect.
        let sleep = tokio::time::sleep(poll_interval);
        tokio::pin!(sleep);
        loop {
            if tx.is_closed() {
                break 'stream;
            }
            let mut drop_subscription = false;
            tokio::select! {
                biased;
                _ = tx.closed() => break 'stream,
                polled = recv_delta(&mut deltas) => match polled {
                    DeltaPoll::Delta(Ok(delta)) => {
                        if !forward_delta(&tx, &mut forwarder, delta) {
                            break 'stream;
                        }
                    }
                    DeltaPoll::Delta(Err(broadcast::error::RecvError::Lagged(_))) => {
                        // Ephemeral items were overwritten before this
                        // connection read them. Keep the stream alive: the
                        // next delta's sequence jump reports the gap and the
                        // committed poll still delivers complete messages.
                    }
                    DeltaPoll::Delta(Err(broadcast::error::RecvError::Closed)) => {
                        drop_subscription = true;
                    }
                },
                _ = &mut sleep => break,
            }
            if drop_subscription {
                deltas = None;
            }
        }
    }
}

/// Result of waiting for one broadcast item while the subscription is alive.
enum DeltaPoll {
    Delta(Result<RunStreamEvent, broadcast::error::RecvError>),
}

async fn recv_delta(deltas: &mut Option<broadcast::Receiver<RunStreamEvent>>) -> DeltaPoll {
    match deltas {
        Some(receiver) => DeltaPoll::Delta(receiver.recv().await),
        // No subscription (no driver/hub or it closed): never resolves, so
        // only the poll timer or a disconnect wakes the producer.
        None => std::future::pending().await,
    }
}

/// Per-connection filter and gap detector for ephemeral deltas.
struct DeltaForwarder {
    thread_id: String,
    /// Last sequence forwarded per Run. The first delta seen for a Run is only
    /// a baseline, so joining mid-Run never reports earlier history as lost.
    last_sequence: HashMap<String, u64>,
}

impl DeltaForwarder {
    fn new(thread_id: String) -> Self {
        Self {
            thread_id,
            last_sequence: HashMap::new(),
        }
    }

    /// Map one broadcast delta to the SSE frames for this connection: nothing
    /// for another thread, an optional `delta_gap` notice before a delta whose
    /// sequence jumped, then the `delta` frame itself. Never any SSE `id`.
    fn on_delta(&mut self, delta: RunStreamEvent) -> Vec<Event> {
        if delta.thread_id != self.thread_id {
            return Vec::new();
        }
        let mut events = Vec::new();
        if let Some(previous) = self.last_sequence.get(&delta.run_id).copied() {
            if delta.sequence <= previous {
                // Stale or duplicate item: never forward it twice.
                return events;
            }
            if delta.sequence > previous.saturating_add(1) {
                let notice = json!({
                    "type": "delta_gap",
                    "thread_id": self.thread_id,
                    "run_id": delta.run_id.clone(),
                    "expected_sequence": previous.saturating_add(1),
                    "received_sequence": delta.sequence,
                    "missed": delta.sequence - previous - 1,
                });
                events.push(
                    Event::default()
                        .event(EVENT_DELTA_GAP)
                        .data(notice.to_string()),
                );
            }
        }
        self.last_sequence
            .insert(delta.run_id.clone(), delta.sequence);
        match serde_json::to_string(&delta) {
            Ok(data) => events.push(Event::default().event(EVENT_DELTA).data(data)),
            Err(error) => tracing::warn!(
                thread_id = %self.thread_id,
                error = %error,
                "skipping unserializable ephemeral delta"
            ),
        }
        events
    }
}

/// Enqueue ephemeral frames without ever awaiting queue capacity. Returns
/// `false` only when the HTTP body is gone. A full queue drops the ephemeral
/// frame; committed `message` / `run` events use `send().await` separately and
/// are never displaced by deltas.
fn forward_delta(
    tx: &mpsc::Sender<Event>,
    forwarder: &mut DeltaForwarder,
    delta: RunStreamEvent,
) -> bool {
    for event in forwarder.on_delta(delta) {
        match tx.try_send(event) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {}
            Err(mpsc::error::TrySendError::Closed(_)) => return false,
        }
    }
    true
}

/// One poll of committed state: messages first (ascending seq, each advancing
/// the cursor), then current runs (emitting only new/changed [`RunDto`]s).
async fn poll_once(
    engine: &Engine,
    thread_id: &str,
    cursor: &mut u64,
    seen_runs: &mut HashMap<String, RunDto>,
) -> Result<Vec<Event>, String> {
    let mut events = Vec::new();
    let mut messages = engine
        .read_thread_messages(thread_id)
        .await
        .map_err(|error| error.to_string())?;
    messages.retain(|message| message.seq > *cursor);
    messages.sort_by_key(|message| message.seq);
    for message in messages {
        let data = serde_json::to_string(&message).map_err(|error| error.to_string())?;
        events.push(
            Event::default()
                .event(EVENT_MESSAGE)
                .id(message.seq.to_string())
                .data(data),
        );
        *cursor = message.seq;
    }

    let runs = engine
        .list_runs(thread_id)
        .await
        .map_err(|error| error.to_string())?;
    for run in runs {
        let dto = RunDto::from(run);
        if seen_runs.get(&dto.id) != Some(&dto) {
            let data = serde_json::to_string(&dto).map_err(|error| error.to_string())?;
            events.push(Event::default().event(EVENT_RUN).data(data));
            seen_runs.insert(dto.id.clone(), dto);
        }
    }
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_precedence_and_validation() {
        let header = HeaderValue::from_static("7");
        assert_eq!(resolve_cursor(None, None).unwrap(), 0);
        assert_eq!(resolve_cursor(Some("3"), Some(&header)).unwrap(), 3);
        assert_eq!(resolve_cursor(None, Some(&header)).unwrap(), 7);
        assert_eq!(resolve_cursor(Some(" 12 "), None).unwrap(), 12);
        // Query wins even when the header is malformed.
        let bad_header = HeaderValue::from_static("not-a-seq");
        assert_eq!(resolve_cursor(Some("2"), Some(&bad_header)).unwrap(), 2);
        for bad in ["", " ", "-1", "+1", "1.5", "abc", "18446744073709551616"] {
            let error = resolve_cursor(Some(bad), None).unwrap_err();
            assert_eq!(error.status, axum::http::StatusCode::BAD_REQUEST);
            assert_eq!(error.code, "invalid_cursor");
        }
        let bad_header = HeaderValue::from_static("");
        let error = resolve_cursor(None, Some(&bad_header)).unwrap_err();
        assert_eq!(error.status, axum::http::StatusCode::BAD_REQUEST);
        assert_eq!(error.code, "invalid_cursor");
    }

    #[test]
    fn default_config_is_sane_and_overridable() {
        let config = SseConfig::default();
        assert_eq!(config.poll_interval, SseConfig::DEFAULT_POLL_INTERVAL);
        assert_eq!(
            config.keepalive_interval,
            SseConfig::DEFAULT_KEEPALIVE_INTERVAL
        );
        let custom = SseConfig::new(Duration::from_millis(10), Duration::from_millis(25));
        assert_eq!(custom.poll_interval, Duration::from_millis(10));
        assert_eq!(custom.keepalive_interval, Duration::from_millis(25));
    }

    #[tokio::test]
    async fn panicking_producer_emits_terminal_error_event_without_leaking_payload() {
        let (tx, mut rx) = mpsc::channel::<Event>(4);
        let failure_tx = tx.clone();
        supervise_producer(
            async move {
                drop(tx);
                panic!("secret producer panic payload");
            },
            failure_tx,
        )
        .await;
        let event = rx
            .recv()
            .await
            .expect("terminal error event after producer panic");
        assert!(rx.try_recv().is_err(), "stream closes after terminal error");
        let response = Sse::new(stream::iter(vec![Ok::<Event, Infallible>(event)])).into_response();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(text.contains("event: error"), "{text}");
        assert!(text.contains("\"code\":\"stream_error\""), "{text}");
        assert!(text.contains("event stream producer failed"), "{text}");
        assert!(!text.contains("secret producer panic payload"), "{text}");
    }
}
