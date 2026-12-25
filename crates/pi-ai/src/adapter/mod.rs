//! Provider dispatch, HTTP transport, and the streaming driver shared by all
//! protocol adapters.

mod anthropic_messages;
mod google_generative_ai;
mod openai_completions;

use crate::accumulator::{EventAccumulator, PartialMessageHandle};
use crate::auth::{Credential, CredentialProvider};
use crate::catalog::{ApiKind, CatalogError, ModelSpec, ProviderRegistry};
use crate::events::{AssistantMessageEvent, AssistantMessageEventStream, ErrorReason};
use crate::redact::redact_diagnostic;
use crate::request::CompletionRequest;
use crate::sse::{SseDecoder, SseEvent};
use crate::types::{AssistantMessage, StopReason};
use bytes::Bytes;
use futures::stream::StreamExt;
use futures::{Future, Stream};
use reqwest::header::{HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use reqwest::StatusCode;
use serde_json::Value;
use std::collections::VecDeque;
use std::future::Future as StdFuture;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::watch;

/// How an adapter authenticates its requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuthScheme {
    /// OpenAI-compatible endpoints always use Authorization: Bearer.
    OpenAiBearer,
    /// Anthropic uses x-api-key for API keys and Bearer for OAuth tokens.
    Anthropic,
    /// Google uses x-goog-api-key for API keys and Bearer for OAuth tokens.
    Google,
}

struct PreparedRequest {
    url: String,
    headers: Vec<(&'static str, &'static str)>,
    body: String,
    auth: AuthScheme,
}

/// Protocol-specific parser plus request serializer.
trait SseProtocol: Send {
    fn on_event(&mut self, event: SseEvent, acc: &mut EventAccumulator) -> ProtocolAction;
    fn on_eof(&mut self, acc: &mut EventAccumulator) -> ProtocolAction;
}

#[derive(Debug)]
enum ProtocolAction {
    Continue,
    Done(StopReason),
    Error(String),
}

/// A provider stream paired with a handle to its accumulated partial message.
pub struct ModelStream {
    /// The event stream to consume.
    pub events: AssistantMessageEventStream,
    /// Shared handle that remains readable after the stream is dropped.
    pub partial: PartialMessageHandle,
}

impl ModelStream {
    /// Latest accumulated assistant message.
    pub fn snapshot(&self) -> AssistantMessage {
        self.partial.snapshot()
    }

    /// Consume the wrapper and return the raw event stream.
    pub fn into_events(self) -> AssistantMessageEventStream {
        self.events
    }
}

/// Errors constructing a [Provider].
#[derive(Debug, thiserror::Error)]
pub enum ProviderBuildError {
    #[error("failed to build HTTP client: {0}")]
    Client(#[from] reqwest::Error),
    #[error("invalid model definition: {0}")]
    Model(#[from] CatalogError),
    #[error("unknown model reference '{reference}'")]
    UnknownModel { reference: String },
}

/// Bound model adapter with credentials and an HTTP client.
///
/// The model carries only metadata (never secrets); credentials are resolved
/// per stream from the configured [CredentialProvider].
#[derive(Clone)]
pub struct Provider {
    model: ModelSpec,
    credentials: Arc<dyn CredentialProvider>,
    client: reqwest::Client,
}

impl Provider {
    /// Create a provider with a default reqwest client.
    pub fn new(
        model: ModelSpec,
        credentials: Arc<dyn CredentialProvider>,
    ) -> Result<Self, ProviderBuildError> {
        let model = model.normalized();
        model.validate_public()?;
        let client = reqwest::Client::builder()
            .user_agent(concat!("personal-agent-pi-ai/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Self {
            model,
            credentials,
            client,
        })
    }

    /// Create a provider around an injected HTTP client (tests or shared pool).
    pub fn with_client(
        model: ModelSpec,
        credentials: Arc<dyn CredentialProvider>,
        client: reqwest::Client,
    ) -> Self {
        Self {
            model: model.normalized(),
            credentials,
            client,
        }
    }

    /// Resolve a model from a registry and build a provider for it.
    pub fn from_registry(
        registry: &ProviderRegistry,
        reference: &str,
        credentials: Arc<dyn CredentialProvider>,
    ) -> Result<Self, ProviderBuildError> {
        let model =
            registry
                .resolve(reference)
                .ok_or_else(|| ProviderBuildError::UnknownModel {
                    reference: reference.to_owned(),
                })?;
        Self::new(model.clone(), credentials)
    }

    /// Bound model metadata.
    pub fn model(&self) -> &ModelSpec {
        &self.model
    }

    /// Start a streaming completion.
    ///
    /// Events always begin with Start and end with exactly one Done or Error.
    /// A separate clone of the partial-message handle is available through
    /// [Provider::stream_with_snapshot].
    pub fn stream(&self, request: CompletionRequest) -> AssistantMessageEventStream {
        self.stream_with_snapshot(request).events
    }

    /// Start a streaming completion and return a partial-message handle that
    /// survives cancellation or dropping the event stream.
    pub fn stream_with_snapshot(&self, request: CompletionRequest) -> ModelStream {
        let mut acc = EventAccumulator::new(
            self.model.api.as_str(),
            &self.model.provider,
            &self.model.id,
            self.model.pricing.clone(),
        );
        let handle = acc.handle();
        let initial = acc.start();
        let cancel_signal = request.cancel.clone();
        let cancel_rx = request.cancel.as_ref().map(|signal| signal.subscribe());
        let model = self.model.clone();
        let credentials = self.credentials.clone();
        let client = self.client.clone();
        let prepared = prepare_protocol(&model, &request);
        let setup: SetupFuture = Box::pin(async move {
            let (prepared, protocol) = prepared?;
            let credential = credentials
                .resolve(&model.provider)
                .await
                .map_err(|err| redact_diagnostic(&err.to_string(), &[]))?;
            let secret = credential.secret().expose_secret().to_owned();
            let result = send_and_check(&client, &model, &prepared, &credential).await;
            match result {
                Ok(response) => Ok(HttpStart {
                    response,
                    protocol,
                    secret,
                }),
                Err(message) => Err(redact_diagnostic(&message, &[secret.as_str()])),
            }
        });
        let events = drive_stream(setup, acc, cancel_signal, cancel_rx, initial);
        ModelStream {
            events,
            partial: handle,
        }
    }
}

fn prepare_protocol(
    model: &ModelSpec,
    request: &CompletionRequest,
) -> Result<(PreparedRequest, Box<dyn SseProtocol>), String> {
    match model.api {
        ApiKind::OpenAiCompletions => {
            let (prepared, protocol) = openai_completions::prepare(model, request)?;
            Ok((prepared, Box::new(protocol)))
        }
        ApiKind::AnthropicMessages => {
            let (prepared, protocol) = anthropic_messages::prepare(model, request)?;
            Ok((prepared, Box::new(protocol)))
        }
        ApiKind::GoogleGenerativeAi => {
            let (prepared, protocol) = google_generative_ai::prepare(model, request)?;
            Ok((prepared, Box::new(protocol)))
        }
    }
}

fn json_body(value: &Value) -> Result<String, String> {
    serde_json::to_string(value).map_err(|err| format!("failed to serialize request body: {err}"))
}

fn trim_base(base_url: &str) -> &str {
    base_url.trim_end_matches('/')
}

fn ensure_tool_and_thinking_support(
    model: &ModelSpec,
    request: &CompletionRequest,
) -> Result<(), String> {
    if !request.tools.is_empty() && !model.tools {
        return Err(format!(
            "model '{}/{}' does not support tool calling",
            model.provider, model.id
        ));
    }
    if let Some(thinking) = &request.thinking {
        if !model.reasoning {
            return Err(format!(
                "model '{}/{}' does not support thinking",
                model.provider, model.id
            ));
        }
        if !model.thinking_levels.contains(&thinking.level) {
            let supported: Vec<&str> = model
                .thinking_levels
                .iter()
                .map(|level| level.as_str())
                .collect();
            return Err(format!(
                "thinking level '{}' is not supported by model '{}/{}' (supported: {})",
                thinking.level.as_str(),
                model.provider,
                model.id,
                supported.join(", ")
            ));
        }
        if thinking.budget_tokens == Some(0) {
            return Err("thinking budget_tokens must be greater than zero".to_owned());
        }
    }
    if let Some(max_tokens) = request.max_tokens {
        if max_tokens == 0 {
            return Err("max_tokens must be greater than zero".to_owned());
        }
    }
    if let Some(temperature) = request.temperature {
        if !temperature.is_finite() || temperature < 0.0 {
            return Err("temperature must be a finite non-negative number".to_owned());
        }
    }
    Ok(())
}

fn system_prompt(request: &CompletionRequest) -> Option<&str> {
    request
        .system
        .as_deref()
        .filter(|system| !system.is_empty())
}

fn model_max_tokens(model: &ModelSpec) -> Result<u32, String> {
    u32::try_from(model.max_tokens)
        .map_err(|_| format!("model maxTokens {} exceeds u32 range", model.max_tokens))
}

fn validate_base_url(model: &ModelSpec) -> Result<(), String> {
    let parsed = url::Url::parse(&model.base_url)
        .map_err(|err| format!("invalid baseUrl for model '{}': {err}", model.id))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(format!(
            "baseUrl for model '{}' must be an http(s) URL with a host",
            model.id
        ));
    }
    Ok(())
}

fn temperature_value(temperature: f64) -> Result<Value, String> {
    serde_json::Number::from_f64(temperature)
        .map(Value::Number)
        .ok_or_else(|| "temperature must be a finite number".to_owned())
}

fn content_block_error(api: &str, location: &str, kind: &str) -> String {
    format!("{api}: {kind} content block is not supported in {location}")
}

// ---------- HTTP transport ----------

struct HttpStart {
    response: reqwest::Response,
    protocol: Box<dyn SseProtocol>,
    secret: String,
}

fn header_from_secret(value: &str, prefix: &str) -> Result<HeaderValue, String> {
    HeaderValue::from_str(&format!("{prefix}{value}")).map_err(|_| {
        "resolved credential contains characters that are not valid in an HTTP header".to_owned()
    })
}

async fn send_and_check(
    client: &reqwest::Client,
    model: &ModelSpec,
    prepared: &PreparedRequest,
    credential: &Credential,
) -> Result<reqwest::Response, String> {
    let secret = credential.secret().expose_secret();
    // Validate the credential before constructing a header value.
    if secret.is_empty() || secret.chars().any(|c| c.is_control()) {
        return Err("resolved credential is empty or contains control characters".to_owned());
    }
    let mut builder = client
        .post(&prepared.url)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "text/event-stream")
        .body(prepared.body.clone());
    for (name, value) in &prepared.headers {
        builder = builder.header(*name, *value);
    }
    builder = match (prepared.auth, credential) {
        (AuthScheme::OpenAiBearer, _) => {
            builder.header(AUTHORIZATION, header_from_secret(secret, "Bearer ")?)
        }
        (AuthScheme::Anthropic, Credential::ApiKey(_)) => {
            builder.header("x-api-key", header_from_secret(secret, "")?)
        }
        (AuthScheme::Anthropic, Credential::Bearer(_)) => {
            builder.header(AUTHORIZATION, header_from_secret(secret, "Bearer ")?)
        }
        (AuthScheme::Google, Credential::ApiKey(_)) => {
            builder.header("x-goog-api-key", header_from_secret(secret, "")?)
        }
        (AuthScheme::Google, Credential::Bearer(_)) => {
            builder.header(AUTHORIZATION, header_from_secret(secret, "Bearer ")?)
        }
    };
    let response = builder
        .send()
        .await
        .map_err(|err| format!("HTTP request to {} failed: {err}", model.api))?;
    let status = response.status();
    if !status.is_success() {
        let body = read_body_limited(response, 64 * 1024)
            .await
            .unwrap_or_default();
        return Err(format_http_failure(model.api, status, &body));
    }
    let is_event_stream = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.to_ascii_lowercase().contains("text/event-stream"))
        .unwrap_or(false);
    if !is_event_stream {
        let body = read_body_limited(response, 64 * 1024)
            .await
            .map_err(|err| format!("failed to read error response body: {err}"))?;
        return Err(format_unexpected_response(model.api, status, &body));
    }
    Ok(response)
}

async fn read_body_limited(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<String, reqwest::Error> {
    let mut buffer: Vec<u8> = Vec::new();
    while buffer.len() < limit {
        match response.chunk().await? {
            Some(chunk) => {
                let remaining = limit - buffer.len();
                let take = chunk.len().min(remaining);
                buffer.extend_from_slice(&chunk[..take]);
                if take < chunk.len() {
                    break;
                }
            }
            None => break,
        }
    }
    Ok(String::from_utf8_lossy(&buffer).into_owned())
}

fn sanitize_body_snippet(body: &str) -> Option<String> {
    let collapsed = body.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    let mut snippet: String = collapsed.chars().take(256).collect();
    if collapsed.chars().count() > 256 {
        snippet.push_str("...");
    }
    Some(snippet)
}

fn format_http_failure(api: ApiKind, status: StatusCode, body: &str) -> String {
    let detail = parsed_error_detail(api, body);
    let code = status.as_u16();
    match detail {
        Some(detail) => format!("{detail} (HTTP {code})"),
        None => match sanitize_body_snippet(body) {
            Some(snippet) => format!("{} API error (HTTP {code}): {snippet}", api_label(api)),
            None => format!("{} API error (HTTP {code})", api_label(api)),
        },
    }
}

fn format_unexpected_response(api: ApiKind, status: StatusCode, body: &str) -> String {
    let code = status.as_u16();
    match parsed_error_detail(api, body) {
        Some(detail) => format!("{detail} (HTTP {code})"),
        None => format!(
            "{} returned HTTP {code} without a text/event-stream body",
            api
        ),
    }
}

fn api_label(api: ApiKind) -> &'static str {
    match api {
        ApiKind::OpenAiCompletions => "OpenAI-compatible",
        ApiKind::AnthropicMessages => "Anthropic",
        ApiKind::GoogleGenerativeAi => "Google Generative AI",
    }
}

fn parsed_error_detail(api: ApiKind, body: &str) -> Option<String> {
    let trimmed = body.trim_start();
    if !trimmed.starts_with('{') {
        return None;
    }
    let parsed: Value = serde_json::from_str(trimmed).ok()?;
    match api {
        ApiKind::OpenAiCompletions => {
            if parsed.get("error").is_some_and(|value| !value.is_null())
                || parsed.get("message").and_then(Value::as_str).is_some()
            {
                Some(format_openai_error(&parsed))
            } else {
                None
            }
        }
        ApiKind::AnthropicMessages => {
            if parsed.get("error").is_some_and(|value| !value.is_null())
                || (parsed.get("type").and_then(Value::as_str) == Some("error")
                    && parsed.get("message").is_some())
            {
                Some(format_anthropic_error(&parsed))
            } else {
                None
            }
        }
        ApiKind::GoogleGenerativeAi => {
            if parsed.get("error").is_some_and(|value| !value.is_null()) {
                Some(format_google_error(&parsed))
            } else {
                None
            }
        }
    }
}

pub(crate) fn code_to_string(value: &Value) -> Option<String> {
    match value {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

pub(crate) fn format_openai_error(error: &Value) -> String {
    let inner = error
        .get("error")
        .filter(|value| !value.is_null())
        .unwrap_or(error);
    match inner {
        Value::String(message) => format!("OpenAI-compatible API error: {message}"),
        Value::Object(map) => {
            let message = map
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown error");
            let mut out = String::from("OpenAI-compatible API error");
            if let Some(kind) = map.get("type").and_then(Value::as_str) {
                out.push_str(&format!(" ({kind})"));
            }
            if let Some(code) = map.get("code").and_then(code_to_string) {
                out.push_str(&format!(" [{code}]"));
            }
            out.push_str(": ");
            out.push_str(message);
            out
        }
        other => format!("OpenAI-compatible API error: {other}"),
    }
}

pub(crate) fn format_anthropic_error(error: &Value) -> String {
    let inner = error
        .get("error")
        .filter(|value| !value.is_null())
        .unwrap_or(error);
    let mut out = match inner {
        Value::String(message) => format!("Anthropic API error: {message}"),
        Value::Object(map) => {
            let message = map
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown error");
            let mut out = String::from("Anthropic API error");
            if let Some(kind) = map.get("type").and_then(Value::as_str) {
                out.push_str(&format!(" ({kind})"));
            }
            out.push_str(": ");
            out.push_str(message);
            out
        }
        other => format!("Anthropic API error: {other}"),
    };
    if let Some(request_id) = error.get("request_id").and_then(Value::as_str) {
        out.push_str(&format!(" [request_id: {request_id}]"));
    }
    out
}

pub(crate) fn format_google_error(error: &Value) -> String {
    let inner = error
        .get("error")
        .filter(|value| !value.is_null())
        .unwrap_or(error);
    match inner {
        Value::String(message) => format!("Google Generative AI API error: {message}"),
        Value::Object(map) => {
            let message = map
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown error");
            let mut out = String::from("Google Generative AI API error");
            let status = map.get("status").and_then(Value::as_str);
            let code = map.get("code").and_then(code_to_string);
            match (status, code) {
                (Some(status), Some(code)) => out.push_str(&format!(" ({status}, {code})")),
                (Some(status), None) => out.push_str(&format!(" ({status})")),
                (None, Some(code)) => out.push_str(&format!(" ({code})")),
                (None, None) => {}
            }
            out.push_str(": ");
            out.push_str(message);
            out
        }
        other => format!("Google Generative AI API error: {other}"),
    }
}

// ---------- Streaming driver ----------

type SetupFuture = Pin<Box<dyn StdFuture<Output = Result<HttpStart, String>> + Send>>;
type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>;

enum Wait<T> {
    Value(T),
    Cancelled,
}

async fn wait_or_cancel<F: StdFuture>(
    future: F,
    rx: &mut Option<watch::Receiver<bool>>,
) -> Wait<F::Output> {
    match rx {
        Some(receiver) => {
            if *receiver.borrow() {
                return Wait::Cancelled;
            }
            tokio::select! {
                biased;
                _ = receiver.wait_for(|cancelled| *cancelled) => Wait::Cancelled,
                value = future => Wait::Value(value),
            }
        }
        None => Wait::Value(future.await),
    }
}

struct DriverState {
    setup: Option<SetupFuture>,
    bytes: Option<ByteStream>,
    decoder: SseDecoder,
    protocol: Option<Box<dyn SseProtocol>>,
    secret: Option<String>,
    acc: EventAccumulator,
    // Keeps the watch sender alive so the receiver observes only explicit cancels.
    _cancel_signal: Option<crate::cancel::CancelSignal>,
    cancel_rx: Option<watch::Receiver<bool>>,
    queue: VecDeque<AssistantMessageEvent>,
    terminal: bool,
}

impl DriverState {
    fn sanitize(&self, message: &str) -> String {
        match self.secret.as_deref() {
            Some(secret) => redact_diagnostic(message, &[secret]),
            None => redact_diagnostic(message, &[]),
        }
    }

    fn close_transport(&mut self) {
        self.bytes = None;
        self.setup = None;
        self.protocol = None;
    }

    fn fail_error(&mut self, message: String) {
        if self.terminal || self.acc.is_finished() {
            return;
        }
        let sanitized = self.sanitize(&message);
        self.acc.fail(ErrorReason::Error, sanitized);
        self.terminal = true;
        self.close_transport();
    }

    fn abort(&mut self) {
        if self.terminal || self.acc.is_finished() {
            return;
        }
        self.acc.fail(ErrorReason::Aborted, "request cancelled");
        self.terminal = true;
        self.close_transport();
    }

    fn apply_action(&mut self, action: ProtocolAction) {
        match action {
            ProtocolAction::Continue => {}
            ProtocolAction::Done(stop) => match self.acc.finish(stop) {
                Ok(()) => {
                    self.terminal = true;
                    self.close_transport();
                }
                Err(message) => self.fail_error(message),
            },
            ProtocolAction::Error(message) => self.fail_error(message),
        }
    }

    fn is_cancelled(&self) -> bool {
        self.cancel_rx
            .as_ref()
            .map(|receiver| *receiver.borrow())
            .unwrap_or(false)
    }
}

fn drive_stream(
    setup: SetupFuture,
    acc: EventAccumulator,
    cancel_signal: Option<crate::cancel::CancelSignal>,
    cancel_rx: Option<watch::Receiver<bool>>,
    initial: Vec<AssistantMessageEvent>,
) -> AssistantMessageEventStream {
    let state = DriverState {
        setup: Some(setup),
        bytes: None,
        decoder: SseDecoder::new(),
        protocol: None,
        secret: None,
        acc,
        _cancel_signal: cancel_signal,
        cancel_rx,
        queue: VecDeque::from(initial),
        terminal: false,
    };
    let stream = futures::stream::unfold(state, |mut state| async move {
        loop {
            // Terminal transitions queue their event in the accumulator; move
            // it to the delivery queue before deciding the stream is drained.
            if state.queue.is_empty() {
                let pending = state.acc.take_pending();
                state.queue.extend(pending);
            }
            if let Some(event) = state.queue.pop_front() {
                return Some((event, state));
            }
            if state.terminal || state.acc.is_finished() {
                return None;
            }
            if state.is_cancelled() {
                state.abort();
                continue;
            }
            if let Some(mut setup) = state.setup.take() {
                let outcome = wait_or_cancel(&mut setup, &mut state.cancel_rx).await;
                match outcome {
                    Wait::Cancelled => {
                        state.abort();
                        continue;
                    }
                    Wait::Value(Ok(start)) => {
                        let HttpStart {
                            response,
                            protocol,
                            secret,
                        } = start;
                        state.secret = Some(secret);
                        state.protocol = Some(protocol);
                        state.bytes = Some(Box::pin(response.bytes_stream()));
                        continue;
                    }
                    Wait::Value(Err(message)) => {
                        state.fail_error(message);
                        continue;
                    }
                }
            }
            if state.bytes.is_some() {
                let next = match state.bytes.as_mut() {
                    Some(bytes) => wait_or_cancel(bytes.next(), &mut state.cancel_rx).await,
                    None => continue,
                };
                match next {
                    Wait::Cancelled => {
                        state.abort();
                        continue;
                    }
                    Wait::Value(Some(Ok(chunk))) => {
                        let decoded = state.decoder.push(&chunk);
                        match decoded {
                            Err(error) => {
                                state.fail_error(format!("SSE decode error: {error}"));
                                continue;
                            }
                            Ok(events) => {
                                for event in events {
                                    if state.terminal || state.acc.is_finished() {
                                        break;
                                    }
                                    let action = match state.protocol.as_mut() {
                                        Some(protocol) => protocol.on_event(event, &mut state.acc),
                                        None => continue,
                                    };
                                    state.apply_action(action);
                                    let pending = state.acc.take_pending();
                                    state.queue.extend(pending);
                                }
                                continue;
                            }
                        }
                    }
                    Wait::Value(Some(Err(error))) => {
                        state.fail_error(format!("transport error while reading stream: {error}"));
                        continue;
                    }
                    Wait::Value(None) => {
                        state.bytes = None;
                        state.decoder.finish();
                        if let Some(protocol) = state.protocol.as_mut() {
                            let action = protocol.on_eof(&mut state.acc);
                            state.apply_action(action);
                        } else {
                            state.fail_error("stream ended before protocol started".to_owned());
                        }
                        let pending = state.acc.take_pending();
                        state.queue.extend(pending);
                        continue;
                    }
                }
            }
            // Neither setup nor bytes remains and nothing is queued.
            if !state.terminal && !state.acc.is_finished() {
                state.fail_error("stream ended without a terminal event".to_owned());
                continue;
            }
            return None;
        }
    });
    Box::pin(stream)
}

// Make sure unused imports are caught at compile time.
const _: Option<Pin<Box<dyn Future<Output = ()> + Send>>> = None;
