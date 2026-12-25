#![allow(dead_code)]

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::Response;
use axum::Router;
use futures::StreamExt;
use personal_agent_pi_ai::{
    ApiKind, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, CompatibleModel,
    DoneReason, EnvCredentialResolver, ErrorReason, InputModality, MemoryEnv, Message, ModelSpec,
    Pricing, Provider, ProviderRegistry, StopReason, ThinkingLevel, ToolDefinition, UserMessage,
};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

pub const SECRET: &str = "sk-fixture-super-secret-0123456789";

#[derive(Debug, Clone)]
pub struct Captured {
    pub method: String,
    pub path: String,
    pub query: Option<String>,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Captured {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|value| value.to_str().ok())
    }

    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body must be JSON")
    }
}

pub struct TestServer {
    pub base: String,
    requests: Arc<Mutex<Vec<Captured>>>,
    task: tokio::task::JoinHandle<()>,
}

impl TestServer {
    pub fn requests(&self) -> Vec<Captured> {
        self.requests.lock().unwrap().clone()
    }

    pub fn only_request(&self) -> Captured {
        let requests = self.requests();
        assert_eq!(requests.len(), 1, "expected exactly one HTTP request");
        requests[0].clone()
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

type Responder = Arc<dyn Fn(&Captured) -> Response + Send + Sync>;

pub async fn spawn_server<F>(responder: F) -> TestServer
where
    F: Fn(&Captured) -> Response + Send + Sync + 'static,
{
    let captured = Arc::new(Mutex::new(Vec::new()));
    let state = (captured.clone(), Arc::new(responder) as Responder);
    let app = Router::new().fallback(handler).with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    TestServer {
        base: format!("http://{addr}"),
        requests: captured,
        task,
    }
}

async fn handler(
    State((captured, responder)): State<(Arc<Mutex<Vec<Captured>>>, Responder)>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = Captured {
        method: method.to_string(),
        path: uri.path().to_owned(),
        query: uri.query().map(str::to_owned),
        headers,
        body,
    };
    let response = responder(&request);
    captured.lock().unwrap().push(request);
    response
}

pub fn sse_text(body: impl Into<String>) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream; charset=utf-8")
        .body(Body::from(body.into()))
        .unwrap()
}

pub fn sse_bytes(bytes: Vec<u8>) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .body(Body::from(bytes))
        .unwrap()
}

/// Stream raw SSE chunks with optional per-chunk delay in milliseconds.
pub fn sse_chunks(chunks: Vec<(u64, Vec<u8>)>) -> Response {
    type State = Option<std::vec::IntoIter<(u64, Vec<u8>)>>;
    let stream = futures::stream::unfold(Some(chunks.into_iter()) as State, |state| async move {
        let mut iter = state?;
        let (delay_ms, bytes) = iter.next()?;
        if delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
        }
        Some((Ok::<Bytes, std::io::Error>(Bytes::from(bytes)), Some(iter)))
    });
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .body(Body::from_stream(stream))
        .unwrap()
}

pub fn json_response(status: u16, body: impl Into<String>) -> Response {
    Response::builder()
        .status(StatusCode::from_u16(status).unwrap())
        .header("content-type", "application/json")
        .body(Body::from(body.into()))
        .unwrap()
}

pub fn sse_data(value: &Value) -> String {
    format!("data: {}\n\n", serde_json::to_string(value).unwrap())
}

pub fn sse_event(event: &str, value: &Value) -> String {
    format!(
        "event: {event}\r\ndata: {}\r\n\r\n",
        serde_json::to_string(value).unwrap()
    )
}

pub fn fixt_pricing() -> Pricing {
    Pricing {
        input_micros_per_million: 2_000_000,
        output_micros_per_million: 4_000_000,
        cache_read_micros_per_million: 500_000,
        cache_write_micros_per_million: 1_000_000,
        tiers: Vec::new(),
    }
}

pub fn make_model(
    api: ApiKind,
    base_url: &str,
    id: &str,
    reasoning: Option<Vec<ThinkingLevel>>,
) -> ModelSpec {
    let mut spec = ModelSpec::new("local", id, api, base_url)
        .with_name("Fixture Model")
        .with_limits(200_000, 4_096)
        .with_input(vec![InputModality::Text, InputModality::Image])
        .with_pricing(fixt_pricing());
    if let Some(levels) = reasoning {
        spec = spec.with_reasoning(levels);
    }
    let mut registry = ProviderRegistry::empty();
    registry.register(spec).unwrap();
    registry.get("local", id).unwrap().clone()
}

pub fn make_model_with(
    api: ApiKind,
    base_url: &str,
    id: &str,
    configure: impl FnOnce(ModelSpec) -> ModelSpec,
) -> ModelSpec {
    let spec = configure(
        ModelSpec::new("local", id, api, base_url)
            .with_name("Fixture Model")
            .with_limits(200_000, 4_096)
            .with_pricing(fixt_pricing()),
    );
    let mut registry = ProviderRegistry::empty();
    registry.register(spec).unwrap();
    registry.get("local", id).unwrap().clone()
}

pub fn compatible_provider(
    registry: &mut ProviderRegistry,
    api: ApiKind,
    base: &str,
    models: &[CompatibleModel],
) -> ModelSpec {
    registry
        .register_compatible("local", api, base, models)
        .unwrap();
    registry.get("local", &models[0].id).unwrap().clone()
}

pub fn fixture_provider(model: ModelSpec) -> Provider {
    let env = Arc::new(MemoryEnv::new().with("LOCAL_KEY", SECRET));
    let credentials = Arc::new(EnvCredentialResolver::new(env).bind("local", "LOCAL_KEY"));
    Provider::new(model, credentials).unwrap()
}

pub async fn collect(mut stream: AssistantMessageEventStream) -> Vec<AssistantMessageEvent> {
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event);
    }
    events
}

pub fn terminal_done(events: &[AssistantMessageEvent]) -> (&DoneReason, &AssistantMessage) {
    let terminals = events
        .iter()
        .filter(|event| {
            matches!(
                event,
                AssistantMessageEvent::Done { .. } | AssistantMessageEvent::Error { .. }
            )
        })
        .count();
    assert_eq!(
        terminals, 1,
        "expected exactly one terminal event, got: {events:#?}"
    );
    match events.last().expect("stream produced events") {
        AssistantMessageEvent::Done { reason, message } => {
            assert_eq!(message.stop_reason, StopReason::from(*reason));
            (reason, message)
        }
        other => panic!("expected terminal Done, got {other:#?}"),
    }
}

pub fn terminal_error(events: &[AssistantMessageEvent]) -> (ErrorReason, &AssistantMessage) {
    let terminals = events
        .iter()
        .filter(|event| {
            matches!(
                event,
                AssistantMessageEvent::Done { .. } | AssistantMessageEvent::Error { .. }
            )
        })
        .count();
    assert_eq!(
        terminals, 1,
        "expected exactly one terminal event, got: {events:#?}"
    );
    match events.last().expect("stream produced events") {
        AssistantMessageEvent::Error { reason, error } => {
            assert_eq!(error.stop_reason, StopReason::from(*reason));
            assert!(error.error_message.is_some(), "error message must be set");
            (*reason, error)
        }
        other => panic!("expected terminal Error, got {other:#?}"),
    }
}

pub fn assert_events_redacted(events: &[AssistantMessageEvent]) {
    let serialized = serde_json::to_string(events).unwrap();
    assert!(
        !serialized.contains(SECRET),
        "events leaked secret: {serialized}"
    );
    let debug = format!("{events:?}");
    assert!(
        !debug.contains(SECRET),
        "debug events leaked secret: {debug}"
    );
    assert!(
        !serialized.contains("bearer "),
        "authorization token leaked: {serialized}"
    );
}

pub fn user_msg(text: &str) -> Message {
    Message::User(UserMessage::text(text))
}

pub fn tool_def(name: &str) -> ToolDefinition {
    ToolDefinition {
        name: name.to_owned(),
        description: "Look up a record".to_owned(),
        parameters: json!({
            "type": "object",
            "properties": { "q": { "type": "string" } },
            "required": ["q"]
        }),
    }
}

pub fn text_of(message: &AssistantMessage) -> String {
    let mut out = String::new();
    for block in &message.content {
        if let personal_agent_pi_ai::ContentBlock::Text { text } = block {
            out.push_str(text);
        }
    }
    out
}

pub fn seconds(ms: u64) -> tokio::time::Duration {
    tokio::time::Duration::from_millis(ms)
}
