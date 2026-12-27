//! Committed-state Server-Sent Events for a Thread.
//!
//! `GET /v2/threads/{thread_id}/events` upgrades to `text/event-stream` after
//! the same bearer-token check as every `/v2/*` route and a durable existence
//! check (unknown/invalid thread IDs are an ordinary JSON 404, and missing or
//! bad auth is a JSON 401, both *before* the stream upgrade).
//!
//! The stream reflects only state already committed to the V2 [`Engine`]:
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
//! - `event: error` — best-effort JSON `{"error":{"code":"stream_error",
//!   "message":"..."}}` emitted immediately before closing the stream if an
//!   Engine read fails mid-stream. The stream never spins or stalls silently
//!   on a read error.
//!
//! Resume cursor precedence: query `?after_seq=<u64>` wins over the standard
//! `Last-Event-ID` request header; if neither is present the cursor is `0`, so
//! all committed messages are replayed. Both accept only an unsigned base-10
//! integer (message `seq`); an empty, negative, non-numeric or overflowing
//! cursor is HTTP 400 with `{"error":{"code":"invalid_cursor",...}}` before
//! the upgrade. Because only `message` events set an SSE id, a browser
//! `EventSource` automatically sends the last seen message seq as
//! `Last-Event-ID` on reconnect.
//!
//! This is **not** token-delta streaming: staging/partial model output is never
//! read or forwarded. Messages produced asynchronously by the detached actor
//! driver (model calls, tool results, approval waits, auto-resume) appear on an
//! already-open stream without another HTTP request. Each stream owns one
//! background producer task that polls the public Engine read APIs at
//! [`SseConfig::poll_interval`] and sends through a bounded channel (64 slots),
//! so a slow client applies backpressure instead of growing memory. Dropping
//! the response body closes the channel and ends the producer promptly
//! (`V2Service::active_event_streams` returns to zero). An idle stream receives
//! an SSE comment heartbeat (`: keep-alive`) every
//! [`SseConfig::keepalive_interval`].

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Extension, State};
use axum::http::{header, HeaderMap, HeaderValue};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream;
use personal_agent_engine::Engine;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc;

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

/// `GET /v2/threads/{thread_id}/events` — committed-state SSE stream.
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

    let (tx, rx) = mpsc::channel::<Event>(EVENT_CHANNEL_CAPACITY);
    let guard = EventStreamGuard::new(service.event_stream_counter());
    let engine = service.engine().clone();
    let producer_config = config;
    tokio::spawn(async move {
        run_producer(engine, thread_id, cursor, tx, guard, producer_config).await;
    });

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

/// Background producer: poll committed state, enqueue SSE events on a bounded
/// channel, sleep until the next poll, and exit when the client disconnects
/// (`tx.closed()` during sleep, or a failed `send`) or an Engine read fails.
async fn run_producer(
    engine: Engine,
    thread_id: String,
    mut cursor: u64,
    tx: mpsc::Sender<Event>,
    _guard: EventStreamGuard,
    config: SseConfig,
) {
    let poll_interval = config.poll_interval.max(Duration::from_millis(1));
    let mut seen_runs: HashMap<String, RunDto> = HashMap::new();
    loop {
        if tx.is_closed() {
            break;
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
                    break;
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
                break;
            }
        }
        tokio::select! {
            _ = tx.closed() => break,
            _ = tokio::time::sleep(poll_interval) => {}
        }
    }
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
}
