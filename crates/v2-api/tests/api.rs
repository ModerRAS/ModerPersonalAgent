//! Integration tests for the V2 HTTP service: in-process axum/tower oneshot
//! requests plus one real ephemeral-port listener test. All engines use fresh
//! temp dirs; all model clients are scripted fakes (no network, no real keys).

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod support;
use support::TestStorage;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use futures::StreamExt;
use personal_agent_agent_loop::{
    CancelToken, ModelClient, ModelError, ModelIdentity, ModelRequest, ToolInvocation,
};
use personal_agent_engine::{
    ApprovalRequirement, ContentPart, Engine, EngineOptions, EntryStatus, MessageDraft, Run,
    RunStatus, ToolBackend, ToolExecutionResult,
};
use personal_agent_pi_ai::{
    now_millis, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock,
    DoneReason, ErrorReason, MemoryEnv, StopReason, ToolDefinition, Usage,
};
use personal_agent_v2_api::BudgetReservationDto;
use personal_agent_v2_api::{
    build_provider_with_env, router, router_with_sse_config, serve_with_shutdown, ProviderSettings,
    SseConfig, V2Config, V2ServerConfig, V2Service, DEFAULT_BIND,
};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Notify;
use tower::ServiceExt;

const TEST_SYSTEM_PROMPT: &str = "v2-api test system prompt";
const BEARER: &str = "s3cret-test-token";

// ---------------------------------------------------------------------------
// Scripted model client
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ScriptedCall {
    id: &'static str,
    name: &'static str,
    arguments: Value,
}

#[derive(Clone)]
enum Script {
    Text(String),
    Calls(Vec<ScriptedCall>),
    /// Returns a model error, which drives the Run to its failed terminal state.
    Fail(String),
    /// Parks inside `ModelClient::stream` until `release` is notified. The
    /// driver's cancellation token drops the pending future when cancelled.
    Gated {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    },
    /// In-flight Provider-like stream controlled by the test through a bounded
    /// channel. Dropping the sender ends the stream without a terminal event.
    Live {
        events: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<AssistantMessageEvent>>>,
    },
    /// Fast burst of `chunks` incremental text deltas (`"x"` each) followed by
    /// a terminal `Done` whose authoritative final text is `final_text`.
    Burst {
        chunks: usize,
        final_text: &'static str,
    },
}

struct ScriptedModel {
    scripts: Mutex<VecDeque<Script>>,
    calls: AtomicUsize,
    requests: Mutex<Vec<ModelRequest>>,
}

impl ScriptedModel {
    fn new(scripts: Vec<Script>) -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(scripts.into_iter().collect()),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().unwrap().clone()
    }
}

fn base_message(stop_reason: StopReason) -> AssistantMessage {
    AssistantMessage {
        content: Vec::new(),
        api: "scripted-api".into(),
        provider: "scripted-provider".into(),
        model: "scripted-model".into(),
        response_id: Some("resp-scripted".into()),
        usage: Usage {
            input_tokens: 5,
            output_tokens: 3,
            ..Usage::default()
        },
        stop_reason,
        error_message: None,
        timestamp: now_millis(),
        provider_meta: None,
    }
}

fn text_stream(text: &str) -> AssistantMessageEventStream {
    let start = base_message(StopReason::Stop);
    let mut done = base_message(StopReason::Stop);
    done.content.push(ContentBlock::Text {
        text: text.to_owned(),
    });
    let events = vec![
        AssistantMessageEvent::Start { partial: start },
        AssistantMessageEvent::Done {
            reason: DoneReason::Stop,
            message: done,
        },
    ];
    futures::stream::iter(events).boxed()
}

#[async_trait]
impl ModelClient for ScriptedModel {
    async fn stream(
        &self,
        request: ModelRequest,
        cancel: CancelToken,
    ) -> Result<AssistantMessageEventStream, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        let script = self.scripts.lock().unwrap().pop_front();
        let Some(script) = script else {
            return Err(ModelError::new("scripted model has no more turns"));
        };
        match script {
            Script::Text(text) => Ok(text_stream(&text)),
            Script::Fail(message) => Err(ModelError::new(message)),
            Script::Calls(calls) => {
                let start = base_message(StopReason::ToolUse);
                let mut done = base_message(StopReason::ToolUse);
                for call in calls {
                    done.content.push(ContentBlock::ToolCall {
                        id: call.id.into(),
                        name: call.name.into(),
                        arguments: call.arguments,
                    });
                }
                let events = vec![
                    AssistantMessageEvent::Start { partial: start },
                    AssistantMessageEvent::Done {
                        reason: DoneReason::ToolUse,
                        message: done,
                    },
                ];
                Ok(futures::stream::iter(events).boxed())
            }
            Script::Gated { entered, release } => {
                // A real ProviderModelClient returns its event stream promptly
                // and only later observes cancellation inside the stream. Model
                // that: announce entry and hand back a stream whose terminal
                // event is gated on release or on the run's cancel token.
                entered.notify_one();
                let start = base_message(StopReason::Stop);
                let head = futures::stream::once(async move {
                    AssistantMessageEvent::Start { partial: start }
                });
                let tail = futures::stream::once(async move {
                    tokio::select! {
                        _ = release.notified() => {
                            let mut done = base_message(StopReason::Stop);
                            done.content.push(ContentBlock::Text {
                                text: "gated-release".into(),
                            });
                            AssistantMessageEvent::Done {
                                reason: DoneReason::Stop,
                                message: done,
                            }
                        }
                        _ = cancel.cancelled() => {
                            let mut aborted = base_message(StopReason::Aborted);
                            aborted.error_message =
                                Some("scripted provider observed cancellation".into());
                            AssistantMessageEvent::Error {
                                reason: ErrorReason::Aborted,
                                error: aborted,
                            }
                        }
                    }
                });
                Ok(head.chain(tail).boxed())
            }
            Script::Live { events } => {
                // Real-time control: the test pushes real `AssistantMessageEvent`s
                // (Start, TextStart, TextDelta, ..., Done) with arbitrary gaps.
                let stream = futures::stream::unfold(events, |events| async move {
                    let event = events.lock().await.recv().await?;
                    Some((event, events))
                });
                Ok(stream.boxed())
            }
            Script::Burst { chunks, final_text } => {
                let start = base_message(StopReason::Stop);
                let mut partial_content = ContentBlock::Text {
                    text: String::new(),
                };
                let mut events = vec![
                    AssistantMessageEvent::Start { partial: start },
                    AssistantMessageEvent::TextStart {
                        content_index: 0,
                        partial: base_message(StopReason::Stop),
                    },
                ];
                for _ in 0..chunks {
                    if let ContentBlock::Text { text } = &mut partial_content {
                        text.push('x');
                    }
                    let mut partial = base_message(StopReason::Stop);
                    partial.content.push(partial_content.clone());
                    events.push(AssistantMessageEvent::TextDelta {
                        content_index: 0,
                        delta: "x".into(),
                        partial,
                    });
                }
                let mut partial = base_message(StopReason::Stop);
                partial.content.push(ContentBlock::Text {
                    text: "draft burst text".into(),
                });
                events.push(AssistantMessageEvent::TextEnd {
                    content_index: 0,
                    content: "draft burst text".into(),
                    partial,
                });
                let mut done = base_message(StopReason::Stop);
                done.content.push(ContentBlock::Text {
                    text: final_text.into(),
                });
                events.push(AssistantMessageEvent::Done {
                    reason: DoneReason::Stop,
                    message: done,
                });
                Ok(futures::stream::iter(events).boxed())
            }
        }
    }

    fn model_identity(&self) -> ModelIdentity {
        ModelIdentity {
            api: "scripted-api".into(),
            provider: "scripted-provider".into(),
            model: "scripted-model".into(),
        }
    }
}

// ---------------------------------------------------------------------------
// Recording tool backend with per-invocation approval requirements
// ---------------------------------------------------------------------------

struct RecordingTools {
    require_approval_for: Vec<&'static str>,
    executed: Mutex<Vec<ToolInvocation>>,
}

impl RecordingTools {
    fn new(require_approval_for: &[&'static str]) -> Arc<Self> {
        Arc::new(Self {
            require_approval_for: require_approval_for.to_vec(),
            executed: Mutex::new(Vec::new()),
        })
    }

    fn executed(&self) -> Vec<ToolInvocation> {
        self.executed.lock().unwrap().clone()
    }

    fn count(&self) -> usize {
        self.executed.lock().unwrap().len()
    }
}

#[async_trait]
impl ToolBackend for RecordingTools {
    async fn definitions(&self, _run: &Run) -> Result<Vec<ToolDefinition>, String> {
        Ok(vec![ToolDefinition {
            name: "risky".into(),
            description: "Approval-gated echo tool used by the API tests.".into(),
            parameters: json!({
                "type": "object",
                "properties": { "text": { "type": "string" } },
                "required": ["text"]
            }),
        }])
    }

    async fn execute(&self, call: &ToolInvocation, _cancel: &CancelToken) -> ToolExecutionResult {
        self.executed.lock().unwrap().push(call.clone());
        ToolExecutionResult::Success {
            content: vec![ContentBlock::Text {
                text: format!("tool executed: {}", call.arguments),
            }],
            details: None,
        }
    }

    async fn approval_requirement(
        &self,
        _run: &Run,
        call: &ToolInvocation,
    ) -> Result<Option<ApprovalRequirement>, String> {
        if self.require_approval_for.contains(&call.tool_name.as_str()) {
            Ok(Some(ApprovalRequirement::new("policy-v1")))
        } else {
            Ok(None)
        }
    }
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

struct TestApp {
    _dir: TempDir,
    model: Arc<ScriptedModel>,
    service: V2Service,
    router: Router,
}

async fn setup(
    scripts: Vec<Script>,
    tools: Option<Arc<RecordingTools>>,
    token: Option<&str>,
) -> TestApp {
    setup_with_sse(scripts, tools, token, SseConfig::default()).await
}

async fn setup_with_sse(
    scripts: Vec<Script>,
    tools: Option<Arc<RecordingTools>>,
    token: Option<&str>,
    sse: SseConfig,
) -> TestApp {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let model = ScriptedModel::new(scripts);
    let service = match &tools {
        Some(tools) => {
            V2Service::with_tools(engine, model.clone(), TEST_SYSTEM_PROMPT, tools.clone())
        }
        None => V2Service::new(engine, model.clone(), TEST_SYSTEM_PROMPT),
    };
    let service = service.with_optional_api_token(token.map(str::to_owned));
    let router = router_with_sse_config(service.clone(), sse);
    TestApp {
        _dir: dir,
        model,
        service,
        router,
    }
}

async fn send_raw(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<&str>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let request = match body {
        Some(body) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_owned()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 8 * 1024 * 1024)
        .await
        .unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(
            |_| json!({ "_non_json": String::from_utf8_lossy(&bytes).into_owned() }),
        )
    };
    (status, value)
}

async fn request(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let raw = body.map(|value| value.to_string());
    send_raw(app, method, uri, raw.as_deref(), token).await
}

async fn create_agent(app: &Router, name: &str, token: Option<&str>) -> String {
    let (status, body) = request(
        app,
        Method::POST,
        "/v2/agents",
        Some(json!({ "name": name })),
        token,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create agent failed: {body}");
    body["id"].as_str().unwrap().to_owned()
}

async fn create_thread(
    app: &Router,
    owner_agent_id: &str,
    purpose: Option<&str>,
    token: Option<&str>,
) -> String {
    let body = match purpose {
        Some(purpose) => json!({ "owner_agent_id": owner_agent_id, "purpose": purpose }),
        None => json!({ "owner_agent_id": owner_agent_id }),
    };
    let (status, body) = request(app, Method::POST, "/v2/threads", Some(body), token).await;
    assert_eq!(status, StatusCode::CREATED, "create thread failed: {body}");
    body["id"].as_str().unwrap().to_owned()
}

async fn submit_message(app: &Router, thread_id: &str, text: &str) -> Value {
    let (status, body) = request(
        app,
        Method::POST,
        &format!("/v2/threads/{thread_id}/messages"),
        Some(json!({ "text": text })),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "submit message failed: {body}"
    );
    body
}

async fn wait_for_run<F>(app: &Router, run_id: &str, timeout: Duration, predicate: F) -> Value
where
    F: Fn(&Value) -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let (status, body) =
            request(app, Method::GET, &format!("/v2/runs/{run_id}"), None, None).await;
        assert_eq!(status, StatusCode::OK, "GET run failed: {body}");
        if predicate(&body) {
            return body;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("run {run_id} did not reach the expected state within {timeout:?}; last body: {body}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_status(app: &Router, run_id: &str, expected: &str) -> Value {
    // Loaded CI/local runners can briefly starve the actor tasks; a false 10s
    // timeout here looked like an approval-resume failure even though the
    // persisted run still progressed. Keep a generous bound while the normal
    // path returns on the first few polls.
    wait_for_run(app, run_id, Duration::from_secs(30), |run| {
        run["status"] == expected
    })
    .await
}

fn message_text(message: &Value) -> String {
    message["content"]
        .as_array()
        .map(|parts| {
            parts
                .iter()
                .filter_map(|part| part["text"].as_str())
                .collect::<Vec<_>>()
                .join("")
        })
        .unwrap_or_default()
}

fn texts(messages: &Value) -> Vec<String> {
    messages["messages"]
        .as_array()
        .expect("messages array")
        .iter()
        .map(message_text)
        .collect()
}

/// Unwrap the error of a provider build without requiring `Ok` to be Debug
/// (`pi_ai::Provider` intentionally does not implement Debug).
fn provider_error<T>(result: anyhow::Result<T>, what: &str) -> String {
    match result {
        Ok(_) => panic!("expected {what} to fail"),
        Err(error) => format!("{error:#}"),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn health_reports_v2_and_database_ok_and_unknown_routes_are_json_404() {
    let app = setup(Vec::new(), None, None).await;
    let (status, body) = request(&app.router, Method::GET, "/healthz", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");
    assert_eq!(body["runtime"], "v2");
    assert_eq!(body["db"], "ok");
    assert!(body["version"].is_string());

    let (status, body) = request(&app.router, Method::GET, "/v2/does-not-exist", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("/v2/does-not-exist"));

    // Wrong method on an existing route is also a JSON error, not an empty body.
    let (status, body) = request(&app.router, Method::DELETE, "/v2/agents", None, None).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(body["error"]["code"], "method_not_allowed");

    // The embedded console is public, while a missing asset stays a JSON 404.
    let (status, body) = request(&app.router, Method::GET, "/", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["_non_json"]
        .as_str()
        .expect("index.html is not JSON")
        .contains("assets/"));
    let (status, body) = request(&app.router, Method::GET, "/console", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["_non_json"].as_str().is_some());
    let (status, body) = request(&app.router, Method::GET, "/assets/missing.js", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");
    assert_eq!(body["error"]["message"], "asset not found");
}

#[tokio::test]
async fn health_remains_available_during_maintenance_and_fails_closed_on_closed_database() {
    let app = setup(Vec::new(), None, None).await;
    let maintenance = app.service.engine().begin_maintenance().await.unwrap();
    let (status, body) = request(&app.router, Method::GET, "/healthz", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");
    assert_eq!(body["db"], "ok");
    drop(maintenance);

    // A failed Engine probe is reported as a stable, detail-free 503.
    app.service.engine().close().await;
    let (status, body) = request(&app.router, Method::GET, "/healthz", None, None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["code"], "unavailable");
    assert_eq!(body["error"]["message"], "database health check failed");
}

#[tokio::test]
async fn budget_outstanding_reflects_durable_ledger_states_but_never_changes_them() {
    const TOKEN: &str = "budget-observer-token";
    let app = setup(Vec::new(), None, Some(TOKEN)).await;
    let engine = app.service.engine();

    // The read model is protected like every other /v2 route.
    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/outstanding",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error"]["code"], "unauthorized");

    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/outstanding",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"reserved_micros": 0, "settled_micros": 0}));

    // Seed the real durable Engine ledger without starting an Actor. The HTTP
    // read model must reflect each committed transition and never perform one.
    let agent = engine.create_agent("budget-observer").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let first = engine
        .submit_user_message(&thread.id, "first budgeted run")
        .await
        .unwrap();
    let first_run = engine
        .begin_next_run(&thread.id, "budget-observer-test", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first_run.id, first.run_id);
    let first_hold = engine
        .reserve_budget(&first.run_id, None, "pricing-v1", 60, 100)
        .await
        .unwrap();

    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/outstanding",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"reserved_micros": 60, "settled_micros": 0}));

    // A settled hold moves to settled_micros once; an identical retry is
    // idempotent and must not inflate the aggregate. Reading it via HTTP also
    // leaves the Engine ledger query unchanged.
    engine.settle_budget(&first_hold.id, 35).await.unwrap();
    engine.settle_budget(&first_hold.id, 35).await.unwrap();
    let ledger_before = engine.budget_outstanding().await.unwrap();
    for _ in 0..2 {
        let (status, body) = request(
            &app.router,
            Method::GET,
            "/v2/budgets/outstanding",
            None,
            Some(TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({"reserved_micros": 0, "settled_micros": 35}));
    }
    assert_eq!(engine.budget_outstanding().await.unwrap(), ledger_before);

    // A concurrent second Run's hold is counted alongside the first Run's
    // settled charge, and explicit release of that uncharged hold clears only
    // its reserved component.
    let second_thread = engine
        .create_thread(&agent.id, Some("budget-observer-second"))
        .await
        .unwrap();
    let second = engine
        .submit_user_message(&second_thread.id, "second budgeted run")
        .await
        .unwrap();
    engine
        .begin_next_run(&second_thread.id, "budget-observer-test", 30_000)
        .await
        .unwrap()
        .unwrap();
    let second_hold = engine
        .reserve_budget(&second.run_id, None, "pricing-v2", 20, 100)
        .await
        .unwrap();
    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/outstanding",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"reserved_micros": 20, "settled_micros": 35}));

    engine.release_budget(&second_hold.id).await.unwrap();
    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/outstanding",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"reserved_micros": 0, "settled_micros": 35}));

    // Failure uses the existing detail-free Engine error contract; the client
    // cannot learn SQL, file paths or connection details from this read model.
    engine.close().await;
    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/outstanding",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body["error"]["code"], "internal_error");
    assert_eq!(body["error"]["message"], "internal engine error");
}

#[tokio::test]
async fn budget_reservation_settlement_and_release_are_authenticated_idempotent_and_conflict_safe()
{
    const TOKEN: &str = "budget-control-token";
    let app = setup(Vec::new(), None, Some(TOKEN)).await;
    let engine = app.service.engine();

    // Seed two durable reservations through the public Engine API. HTTP may
    // settle or release these existing holds, but cannot create new budget.
    let agent = engine.create_agent("budget-control").await.unwrap();
    let settle_thread = engine.create_thread(&agent.id, None).await.unwrap();
    let settle_submission = engine
        .submit_user_message(&settle_thread.id, "settle this hold")
        .await
        .unwrap();
    engine
        .begin_next_run(&settle_thread.id, "budget-control-test", 30_000)
        .await
        .unwrap()
        .unwrap();
    let settle_hold = engine
        .reserve_budget(&settle_submission.run_id, None, "pricing-v1", 60, 100)
        .await
        .unwrap();
    let release_thread = engine.create_thread(&agent.id, None).await.unwrap();
    let release_submission = engine
        .submit_user_message(&release_thread.id, "release this hold")
        .await
        .unwrap();
    engine
        .begin_next_run(&release_thread.id, "budget-control-test", 30_000)
        .await
        .unwrap()
        .unwrap();
    let release_hold = engine
        .reserve_budget(&release_submission.run_id, None, "pricing-v2", 20, 100)
        .await
        .unwrap();

    let settle_uri = format!("/v2/budgets/reservations/{}/settle", settle_hold.id);
    let release_uri = format!("/v2/budgets/reservations/{}/release", release_hold.id);
    let settle_uri_of = |id: &str| format!("/v2/budgets/reservations/{id}/settle");
    let release_uri_of = |id: &str| format!("/v2/budgets/reservations/{id}/release");
    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/outstanding",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"reserved_micros": 80, "settled_micros": 0}));

    // Missing credentials and a wrong bearer must not reach either write.
    let (status, body) = request(
        &app.router,
        Method::POST,
        &settle_uri,
        Some(json!({"actual_micros": 35})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error"]["code"], "unauthorized");
    let (status, body) = request(
        &app.router,
        Method::POST,
        &release_uri,
        None,
        Some("wrong-token"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error"]["code"], "unauthorized");
    assert_eq!(
        engine
            .get_budget_reservation(&settle_hold.id)
            .await
            .unwrap(),
        settle_hold
    );
    assert_eq!(
        engine
            .get_budget_reservation(&release_hold.id)
            .await
            .unwrap(),
        release_hold
    );

    // Engine validation and conditional transitions are preserved verbatim.
    let (status, body) = request(
        &app.router,
        Method::POST,
        &settle_uri,
        Some(json!({"actual_micros": -1})),
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "conflict");
    assert_eq!(
        engine
            .get_budget_reservation(&settle_hold.id)
            .await
            .unwrap(),
        settle_hold
    );

    let settle_body = json!({"actual_micros": 35});
    let (status, settled) = request(
        &app.router,
        Method::POST,
        &settle_uri,
        Some(settle_body.clone()),
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{settled}");
    let stored = engine
        .get_budget_reservation(&settle_hold.id)
        .await
        .unwrap();
    assert_eq!(settled["state"], "settled");
    assert!(stored.updated_at >= settle_hold.updated_at);
    assert_eq!(
        settled,
        json!({
            "id": settle_hold.id,
            "run_id": settle_hold.run_id,
            "attempt_id": null,
            "category": "model",
            "pricing_version": "pricing-v1",
            "reserved_micros": 60,
            "settled_micros": 35,
            "state": "settled",
            "created_at": settle_hold.created_at,
            "updated_at": stored.updated_at,
        })
    );
    // The same amount is an idempotent replay with the original timestamps.
    let (status, replay) = request(
        &app.router,
        Method::POST,
        &settle_uri,
        Some(settle_body),
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay, settled);
    assert_eq!(
        engine
            .get_budget_reservation(&settle_hold.id)
            .await
            .unwrap(),
        stored
    );

    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/outstanding",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"reserved_micros": 20, "settled_micros": 35}));

    // A different amount cannot rewrite a settled reservation, and settled
    // holds cannot be released or settled as a different outcome.
    let (status, body) = request(
        &app.router,
        Method::POST,
        &settle_uri,
        Some(json!({"actual_micros": 36})),
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "conflict");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains(&settle_hold.id),
        "{body}"
    );
    let (status, body) = request(
        &app.router,
        Method::POST,
        &release_uri_of(&settle_hold.id),
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "conflict");
    assert_eq!(
        engine
            .get_budget_reservation(&settle_hold.id)
            .await
            .unwrap(),
        stored
    );

    let (status, released) =
        request(&app.router, Method::POST, &release_uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{released}");
    let stored_release = engine
        .get_budget_reservation(&release_hold.id)
        .await
        .unwrap();
    assert!(stored_release.updated_at >= release_hold.updated_at);
    assert_eq!(
        released,
        json!({
            "id": release_hold.id,
            "run_id": release_hold.run_id,
            "attempt_id": null,
            "category": "model",
            "pricing_version": "pricing-v2",
            "reserved_micros": 20,
            "settled_micros": null,
            "state": "released",
            "created_at": release_hold.created_at,
            "updated_at": stored_release.updated_at,
        })
    );
    let (status, replay) =
        request(&app.router, Method::POST, &release_uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay, released);
    let (status, body) = request(
        &app.router,
        Method::POST,
        &settle_uri_of(&release_hold.id),
        Some(json!({"actual_micros": 0})),
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "conflict");
    assert_eq!(
        engine
            .get_budget_reservation(&release_hold.id)
            .await
            .unwrap(),
        stored_release
    );

    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/outstanding",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"reserved_micros": 0, "settled_micros": 35}));

    // Unknown ids are safe 404s and do not create anything.
    for request_body in [Some(json!({"actual_micros": 0})), None] {
        let (status, body) = request(
            &app.router,
            Method::POST,
            "/v2/budgets/reservations/no-such-budget-id/release",
            request_body,
            Some(TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"]["code"], "not_found");
    }
    let (status, body) = request(
        &app.router,
        Method::POST,
        "/v2/budgets/reservations/no-such-budget-id/settle",
        Some(json!({"actual_micros": 0})),
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");

    // Closed storage keeps the detail-free Engine error mapping.
    engine.close().await;
    let (status, body) = request(
        &app.router,
        Method::POST,
        &settle_uri,
        Some(json!({"actual_micros": 35})),
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        body,
        json!({"error": {"code": "internal_error", "message": "internal engine error"}})
    );
}

#[tokio::test]
async fn agents_and_threads_create_list_get_and_invalid_owner_maps_to_404() {
    let app = setup(Vec::new(), None, None).await;
    let agent_a = create_agent(&app.router, "agent-a", None).await;
    let agent_b = create_agent(&app.router, "agent-b", None).await;
    assert_ne!(agent_a, agent_b);

    let thread_a1 = create_thread(&app.router, &agent_a, Some("chat"), None).await;
    let thread_a2 = create_thread(&app.router, &agent_a, None, None).await;
    let thread_b = create_thread(&app.router, &agent_b, Some("chat"), None).await;
    assert_ne!(thread_a1, thread_a2);

    // GET single thread
    let (status, thread) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_a1}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(thread["id"], thread_a1);
    assert_eq!(thread["owner_agent_id"], agent_a);
    assert_eq!(thread["purpose"], "chat");
    assert_eq!(thread["head_seq"], 0);

    // GET list filtered by owner
    let (status, list) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads?owner_agent_id={agent_a}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["owner_agent_id"], agent_a);
    let ids: Vec<&str> = list["threads"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|thread| thread["id"].as_str())
        .collect();
    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&thread_a1.as_str()));
    assert!(ids.contains(&thread_a2.as_str()));
    assert!(!ids.contains(&thread_b.as_str()));

    // Unknown / invalid owners and threads map to 404 not_found.
    let (status, body) = request(
        &app.router,
        Method::POST,
        "/v2/threads",
        Some(json!({ "owner_agent_id": "missing-agent" })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");

    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/threads?owner_agent_id=missing-agent",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");

    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/threads/missing-thread",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");

    // Duplicate purpose for the same owner is an engine Conflict -> 409.
    let (status, body) = request(
        &app.router,
        Method::POST,
        "/v2/threads",
        Some(json!({ "owner_agent_id": agent_a, "purpose": "chat" })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "conflict");
}

#[tokio::test]
async fn submission_returns_before_detached_driver_completes_then_messages_show_answer() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let app = setup(
        vec![Script::Gated {
            entered: entered.clone(),
            release: release.clone(),
        }],
        None,
        None,
    )
    .await;
    let agent_id = create_agent(&app.router, "gated-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;

    // The POST must return while the model call is still parked in the driver.
    let (status, submitted) = tokio::time::timeout(
        Duration::from_secs(5),
        request(
            &app.router,
            Method::POST,
            &format!("/v2/threads/{thread_id}/messages"),
            Some(json!({ "text": "hold the model" })),
            None,
        ),
    )
    .await
    .expect("POST /messages blocked on model work instead of returning after persistence");
    assert_eq!(status, StatusCode::ACCEPTED);
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();
    assert!(!run_id.is_empty());
    assert_eq!(submitted["message_id"], submitted["message"]["id"]);
    assert_eq!(submitted["message"]["role"], "user");
    assert_eq!(submitted["message"]["seq"], 1);

    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("detached driver never reached the model");
    let run = wait_for_status(&app.router, &run_id, "running").await;
    assert_eq!(run["thread_id"], thread_id);
    let (status, messages) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/messages"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(texts(&messages), vec!["hold the model".to_owned()]);
    assert_eq!(app.model.calls(), 1);

    release.notify_one();
    let done = wait_for_status(&app.router, &run_id, "completed").await;
    assert_eq!(done["status"], "completed");
    assert_eq!(app.model.calls(), 1);

    let (status, messages) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/messages"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        texts(&messages),
        vec!["hold the model".to_owned(), "gated-release".to_owned()]
    );
    let list = messages["messages"].as_array().unwrap();
    assert_eq!(list[0]["role"], "user");
    assert_eq!(list[1]["role"], "assistant");
    assert_eq!(list[1]["run_id"], run_id);
    assert_eq!(list[1]["status"], "complete");

    let (status, runs) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/runs"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(runs["thread_id"], thread_id);
    assert_eq!(runs["runs"].as_array().unwrap().len(), 1);
    assert_eq!(runs["runs"][0]["id"], run_id);
    assert_eq!(runs["runs"][0]["status"], "completed");

    // The system prompt reached the real driver wiring.
    let requests = app.model.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].system_prompt.as_deref(),
        Some(TEST_SYSTEM_PROMPT)
    );
}

#[tokio::test]
async fn second_message_creates_a_second_run_on_the_same_thread() {
    let app = setup(
        vec![
            Script::Text("first answer".into()),
            Script::Text("second answer".into()),
        ],
        None,
        None,
    )
    .await;
    let agent_id = create_agent(&app.router, "multi-turn", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;

    let first = submit_message(&app.router, &thread_id, "question one").await;
    let first_run = first["run_id"].as_str().unwrap().to_owned();
    wait_for_status(&app.router, &first_run, "completed").await;

    let second = submit_message(&app.router, &thread_id, "question two").await;
    let second_run = second["run_id"].as_str().unwrap().to_owned();
    assert_ne!(first_run, second_run);
    wait_for_status(&app.router, &second_run, "completed").await;

    let (status, messages) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/messages"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        texts(&messages),
        vec![
            "question one",
            "first answer",
            "question two",
            "second answer"
        ]
    );
    let (_, runs) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/runs"),
        None,
        None,
    )
    .await;
    let runs = runs["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|run| run["status"] == "completed"));
    assert_eq!(app.model.calls(), 2);
}

#[tokio::test]
async fn approval_allow_executes_tool_once_and_actor_auto_resumes_to_completion() {
    let tools = RecordingTools::new(&["risky"]);
    let app = setup(
        vec![
            Script::Calls(vec![ScriptedCall {
                id: "call-1",
                name: "risky",
                arguments: json!({ "text": "do it" }),
            }]),
            Script::Text("Tool completed; done.".into()),
        ],
        Some(tools.clone()),
        None,
    )
    .await;
    let agent_id = create_agent(&app.router, "approval-allow", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let submitted = submit_message(&app.router, &thread_id, "run the risky tool").await;
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();

    let waiting = wait_for_status(&app.router, &run_id, "waiting").await;
    assert_eq!(waiting["wait_kind"], "approval");
    assert_eq!(tools.count(), 0, "tool must not run before approval");
    assert_eq!(app.model.calls(), 1);

    let (status, approvals) = request(
        &app.router,
        Method::GET,
        &format!("/v2/runs/{run_id}/approvals"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(approvals["run_id"], run_id);
    let list = approvals["approvals"].as_array().unwrap();
    assert_eq!(list.len(), 1);
    let approval = &list[0];
    assert_eq!(approval["status"], "pending");
    assert_eq!(approval["run_id"], run_id);
    assert_eq!(approval["tool_name"], "risky");
    assert_eq!(approval["tool_call_id"], "call-1");
    assert_eq!(approval["policy_version"], "policy-v1");
    let approval_id = approval["id"].as_str().unwrap().to_owned();

    let (status, fetched) = request(
        &app.router,
        Method::GET,
        &format!("/v2/approvals/{approval_id}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(fetched["id"], approval_id);
    assert_eq!(fetched["status"], "pending");
    assert_eq!(tools.count(), 0);

    let (status, decided) = request(
        &app.router,
        Method::POST,
        &format!("/v2/approvals/{approval_id}/decide"),
        Some(json!({ "approve": true, "decided_by": "operator-1" })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "decide failed: {decided}");
    assert_eq!(decided["id"], approval_id);
    assert_eq!(decided["status"], "approved");
    assert_eq!(decided["decided_by"], "operator-1");
    assert!(decided["decided_at"].is_i64());

    // The actor wakes its driver on the decision; the run resumes and completes.
    let done = wait_for_status(&app.router, &run_id, "completed").await;
    assert_eq!(done["status"], "completed");
    assert_eq!(tools.count(), 1, "approved tool must execute exactly once");
    let executed = tools.executed();
    assert_eq!(executed[0].tool_name, "risky");
    assert_eq!(executed[0].tool_call_id, "call-1");
    assert_eq!(executed[0].arguments, json!({ "text": "do it" }));
    assert_eq!(app.model.calls(), 2);

    let (status, messages) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/messages"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let list = messages["messages"].as_array().unwrap();
    let roles: Vec<&str> = list
        .iter()
        .filter_map(|message| message["role"].as_str())
        .collect();
    assert_eq!(
        roles,
        vec!["user", "assistant", "tool_result", "assistant"],
        "unexpected transcript: {messages}"
    );
    let tool_part = list[2]["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "tool_result")
        .expect("tool_result content part");
    assert_eq!(tool_part["tool_name"], "risky");
    assert_eq!(tool_part["is_error"], false);
    assert_eq!(tool_part["outcome"], "succeeded");
    assert_eq!(
        texts(&messages).last().map(String::as_str),
        Some("Tool completed; done.")
    );

    // Conflicting decision after the approval was granted is a 409 conflict.
    let (status, conflict) = request(
        &app.router,
        Method::POST,
        &format!("/v2/approvals/{approval_id}/decide"),
        Some(json!({ "approve": false, "decided_by": "operator-2" })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(conflict["error"]["code"], "conflict");
    assert_eq!(tools.count(), 1);
}

#[tokio::test]
async fn approval_deny_never_executes_tool_and_actor_auto_resumes_with_error_result() {
    let tools = RecordingTools::new(&["risky"]);
    let app = setup(
        vec![
            Script::Calls(vec![ScriptedCall {
                id: "call-deny",
                name: "risky",
                arguments: json!({ "text": "should not run" }),
            }]),
            Script::Text("Understood, the action was denied.".into()),
        ],
        Some(tools.clone()),
        None,
    )
    .await;
    let agent_id = create_agent(&app.router, "approval-deny", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let submitted = submit_message(&app.router, &thread_id, "try the risky tool").await;
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();
    wait_for_status(&app.router, &run_id, "waiting").await;

    let (status, approvals) = request(
        &app.router,
        Method::GET,
        &format!("/v2/runs/{run_id}/approvals"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let approval_id = approvals["approvals"][0]["id"].as_str().unwrap().to_owned();

    let (status, decided) = request(
        &app.router,
        Method::POST,
        &format!("/v2/approvals/{approval_id}/decide"),
        Some(json!({ "approve": false, "decided_by": "operator-2" })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "decide failed: {decided}");
    assert_eq!(decided["status"], "denied");
    assert_eq!(decided["decided_by"], "operator-2");

    let done = wait_for_status(&app.router, &run_id, "completed").await;
    assert_eq!(done["status"], "completed");
    assert_eq!(tools.count(), 0, "a denied tool must never execute");
    assert_eq!(
        app.model.calls(),
        2,
        "the model continues after the error tool result"
    );

    let (status, messages) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/messages"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let list = messages["messages"].as_array().unwrap();
    assert_eq!(list.len(), 4, "unexpected transcript: {messages}");
    let tool_part = list[2]["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "tool_result")
        .expect("tool_result content part");
    assert_eq!(tool_part["is_error"], true);
    assert_eq!(tool_part["tool_name"], "risky");
    assert_eq!(
        texts(&messages).last().map(String::as_str),
        Some("Understood, the action was denied.")
    );
    let (status, approvals) = request(
        &app.router,
        Method::GET,
        &format!("/v2/runs/{run_id}/approvals"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(approvals["approvals"][0]["status"], "denied");
}

#[tokio::test]
async fn cancel_in_flight_gated_model_reaches_cancelled_and_signals_live_driver() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let app = setup(
        vec![Script::Gated {
            entered: entered.clone(),
            release: release.clone(),
        }],
        None,
        None,
    )
    .await;
    let agent_id = create_agent(&app.router, "cancel-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let submitted = submit_message(&app.router, &thread_id, "cancel me").await;
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();

    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("model call never started");
    wait_for_status(&app.router, &run_id, "running").await;

    let (status, cancel_body) = request(
        &app.router,
        Method::POST,
        &format!("/v2/runs/{run_id}/cancel"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "cancel failed: {cancel_body}");
    assert_eq!(cancel_body["id"], run_id);
    assert_eq!(cancel_body["thread_id"], thread_id);
    assert_eq!(cancel_body["cancel_requested"], true);
    assert!(
        matches!(
            cancel_body["status"].as_str(),
            Some("cancelling" | "cancelled")
        ),
        "unexpected cancel response status: {cancel_body}"
    );

    let final_run = wait_for_status(&app.router, &run_id, "cancelled").await;
    assert_eq!(final_run["cancel_requested"], true);
    assert_eq!(
        app.model.calls(),
        1,
        "cancelled model call must not be retried"
    );

    let (status, messages) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/messages"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let transcript = messages["messages"].as_array().unwrap();
    assert_eq!(
        transcript.first().map(message_text).as_deref(),
        Some("cancel me"),
        "the durable user entry must remain: {messages}"
    );
    // The loop may persist a cancelled/aborted assistant entry; it must never
    // contain the withheld late answer or an error text from the provider.
    for entry in transcript.iter().skip(1) {
        assert_eq!(
            entry["role"], "assistant",
            "unexpected transcript: {messages}"
        );
        assert_eq!(
            entry["status"], "cancelled",
            "unexpected transcript: {messages}"
        );
        assert!(!message_text(entry).contains("gated-release"));
    }
    assert!(
        app.model
            .requests()
            .iter()
            .all(|request| !format!("{:?}", request.messages).contains("gated-release")),
        "the late model answer must never reach the transcript or a replay"
    );

    // Release the scripted gate so no test-local task remains parked.
    release.notify_one();
}

#[tokio::test]
async fn unknown_ids_on_every_resource_route_map_to_json_404() {
    let app = setup(Vec::new(), None, None).await;
    let cases: Vec<(Method, String, Option<Value>)> = vec![
        (Method::GET, "/v2/threads/ghost".into(), None),
        (Method::GET, "/v2/threads/ghost/messages".into(), None),
        (Method::GET, "/v2/threads/ghost/runs".into(), None),
        (
            Method::POST,
            "/v2/threads/ghost/messages".into(),
            Some(json!({ "text": "hello" })),
        ),
        (Method::GET, "/v2/runs/ghost".into(), None),
        (Method::POST, "/v2/runs/ghost/cancel".into(), None),
        (Method::GET, "/v2/runs/ghost/approvals".into(), None),
        (Method::GET, "/v2/approvals/ghost".into(), None),
        (
            Method::POST,
            "/v2/approvals/ghost/decide".into(),
            Some(json!({ "approve": true, "decided_by": "operator" })),
        ),
    ];
    for (method, uri, body) in cases {
        let (status, response) = request(&app.router, method.clone(), &uri, body, None).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "{method} {uri} should be 404, got {response}"
        );
        assert_eq!(
            response["error"]["code"], "not_found",
            "{method} {uri} error envelope: {response}"
        );
        assert!(
            response["error"]["message"].is_string(),
            "{method} {uri} missing message: {response}"
        );
    }
}

#[tokio::test]
async fn malformed_json_missing_fields_and_bad_queries_map_to_json_400() {
    let app = setup(Vec::new(), None, None).await;
    let agent_id = create_agent(&app.router, "validation-agent", None).await;
    let (status, thread) = request(
        &app.router,
        Method::POST,
        "/v2/threads",
        Some(json!({ "owner_agent_id": agent_id })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let thread_id = thread["id"].as_str().unwrap().to_owned();

    // Syntactically invalid JSON.
    let (status, body) = send_raw(
        &app.router,
        Method::POST,
        "/v2/agents",
        Some("{not-json"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_json");
    assert!(body["error"]["message"].is_string());

    // Well-formed JSON with a missing required field.
    let (status, body) = request(
        &app.router,
        Method::POST,
        "/v2/agents",
        Some(json!({})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_json");

    let (status, body) = request(
        &app.router,
        Method::POST,
        "/v2/threads",
        Some(json!({})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_json");

    // Whitespace-only or empty semantic input is invalid_request.
    let (status, body) = request(
        &app.router,
        Method::POST,
        "/v2/agents",
        Some(json!({ "name": "   " })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_request");

    let messages_uri = format!("/v2/threads/{thread_id}/messages");
    let (status, body) = request(
        &app.router,
        Method::POST,
        &messages_uri,
        Some(json!({ "text": "   " })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_request");

    let (status, body) = request(
        &app.router,
        Method::POST,
        &messages_uri,
        Some(json!({ "txt": "wrong field" })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_json");

    let (status, body) =
        send_raw(&app.router, Method::POST, &messages_uri, Some("[1,2"), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_json");

    // No run or approval was created by any rejected submission.
    let (status, runs) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/runs"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(runs["runs"].as_array().unwrap().is_empty());

    // Decide endpoint: missing decided_by and empty decided_by are both 400.
    let (status, body) = request(
        &app.router,
        Method::POST,
        "/v2/approvals/whatever/decide",
        Some(json!({ "approve": true })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_json");

    // Query parameter validation.
    let (status, body) = request(&app.router, Method::GET, "/v2/threads", None, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_query");
    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/threads?owner_agent_id=%20%20",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_query");

    // Wrong method stays a JSON 405.
    let (status, body) = request(&app.router, Method::POST, "/healthz", None, None).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(body["error"]["code"], "method_not_allowed");
}

#[tokio::test]
async fn static_bearer_token_protects_v2_routes_but_health_stays_open() {
    let app = setup(
        vec![Script::Text("authorized answer".into())],
        None,
        Some(BEARER),
    )
    .await;

    // Health is open.
    let (status, body) = request(&app.router, Method::GET, "/healthz", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["runtime"], "v2");

    // Every /v2/* route requires the bearer token.
    let protected: Vec<(Method, &str, Option<Value>)> = vec![
        (Method::GET, "/v2/threads?owner_agent_id=any", None),
        (
            Method::POST,
            "/v2/agents",
            Some(json!({ "name": "intruder" })),
        ),
        (
            Method::POST,
            "/v2/threads",
            Some(json!({ "owner_agent_id": "any" })),
        ),
        (Method::GET, "/v2/threads/any", None),
        (Method::GET, "/v2/runs/any", None),
        (Method::POST, "/v2/runs/any/cancel", None),
        (Method::GET, "/v2/approvals/any", None),
        (Method::GET, "/v2/budgets/outstanding", None),
    ];
    for (method, uri, body) in &protected {
        let (status, response) =
            request(&app.router, method.clone(), uri, body.clone(), None).await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{method} {uri} must require a token"
        );
        assert_eq!(response["error"]["code"], "unauthorized");
        assert!(
            !response.to_string().contains(BEARER),
            "401 body leaked the token"
        );
        let (status, _response) = request(
            &app.router,
            method.clone(),
            uri,
            body.clone(),
            Some("wrong-token"),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{method} {uri} accepted a wrong token"
        );
    }

    // A valid token passes auth and reaches the handler (404 for unknown owner).
    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/threads?owner_agent_id=nobody",
        None,
        Some(BEARER),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");

    // Full authorized flow still works with the token attached.
    let (status, body) = request(
        &app.router,
        Method::POST,
        "/v2/agents",
        Some(json!({ "name": "authorized-agent" })),
        Some(BEARER),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "authorized create failed: {body}"
    );
    let agent_id = body["id"].as_str().unwrap().to_owned();
    let thread_id = create_thread(&app.router, &agent_id, None, Some(BEARER)).await;
    let (status, submitted) = request(
        &app.router,
        Method::POST,
        &format!("/v2/threads/{thread_id}/messages"),
        Some(json!({ "text": "authorized hello" })),
        Some(BEARER),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "authorized submit failed: {submitted}"
    );
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (status, run) = request(
            &app.router,
            Method::GET,
            &format!("/v2/runs/{run_id}"),
            None,
            Some(BEARER),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        if run["status"] == "completed" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "authorized run did not complete: {run}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let (status, messages) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/messages"),
        None,
        Some(BEARER),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        texts(&messages),
        vec![
            "authorized hello".to_owned(),
            "authorized answer".to_owned()
        ]
    );
}

#[test]
fn server_config_refuses_non_loopback_bind_without_a_token() {
    let dir = tempfile::tempdir().unwrap();
    let service = V2Config::new(dir.path(), ProviderSettings::default());
    let public: std::net::SocketAddr = "0.0.0.0:8080".parse().unwrap();
    let exposed = V2ServerConfig {
        bind: public,
        api_token: None,
        session_auth: None,
        service: service.clone(),
    };
    let error = exposed
        .validate()
        .expect_err("non-loopback bind without token must be refused");
    let message = format!("{error:#}");
    assert!(message.contains("PA_V2_API_TOKEN"), "{message}");
    assert!(message.contains("non-loopback"), "{message}");

    let guarded = V2ServerConfig {
        api_token: Some("static-token".into()),
        ..exposed
    };
    assert!(
        guarded.validate().is_ok(),
        "a token makes non-loopback bind allowed"
    );

    let default: std::net::SocketAddr = DEFAULT_BIND.parse().unwrap();
    assert!(default.ip().is_loopback(), "default bind must be loopback");
    assert_eq!(DEFAULT_BIND, "127.0.0.1:8080");
    let loopback_v4 = V2ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        api_token: None,
        session_auth: None,
        service: service.clone(),
    };
    assert!(loopback_v4.validate().is_ok());
    let loopback_v6 = V2ServerConfig {
        bind: "[::1]:8080".parse().unwrap(),
        api_token: None,
        session_auth: None,
        service,
    };
    assert!(loopback_v6.validate().is_ok());
}

#[test]
fn provider_builds_named_preset_and_custom_compatible_endpoints_from_injected_env() {
    // Named preset: PA_V2_PROVIDER=openai + PA_V2_MODEL=gpt-4o-mini + OPENAI_API_KEY.
    let preset_settings = ProviderSettings {
        model: Some("gpt-4o-mini".into()),
        provider: Some("openai".into()),
        ..ProviderSettings::default()
    };
    let env = MemoryEnv::new().with("OPENAI_API_KEY", "sk-preset-test");
    let preset = build_provider_with_env(&preset_settings, &env).expect("named preset provider");
    assert_eq!(preset.model().provider, "openai");
    assert_eq!(preset.model().id, "gpt-4o-mini");
    assert_eq!(preset.model().api.as_str(), "openai-completions");

    // Explicit provider/model reference without PA_V2_PROVIDER.
    let reference_settings = ProviderSettings {
        model: Some("anthropic/claude-haiku-4-5".into()),
        ..ProviderSettings::default()
    };
    let env = MemoryEnv::new().with("ANTHROPIC_API_KEY", "sk-ant-test");
    let preset =
        build_provider_with_env(&reference_settings, &env).expect("reference preset provider");
    assert_eq!(preset.model().provider, "anthropic");
    assert_eq!(preset.model().id, "claude-haiku-4-5");
    assert_eq!(preset.model().api.as_str(), "anthropic-messages");

    // Custom OpenAI-compatible endpoint with the default custom key variable.
    let custom_settings = ProviderSettings {
        model: Some("local-model".into()),
        provider: None,
        base_url: Some("https://llm.example.test/v1".into()),
        api: None,
        api_key_env: Some("TEST_LLM_KEY".into()),
    };
    let env = MemoryEnv::new().with("TEST_LLM_KEY", "sk-custom-test");
    let custom = build_provider_with_env(&custom_settings, &env).expect("custom endpoint provider");
    assert_eq!(custom.model().provider, "custom");
    assert_eq!(custom.model().id, "local-model");
    assert_eq!(custom.model().api.as_str(), "openai-completions");
    assert_eq!(custom.model().base_url, "https://llm.example.test/v1");

    // Custom Anthropic-compatible endpoint under an explicit provider id.
    let anthropic_settings = ProviderSettings {
        model: Some("acme/claude-ish".into()),
        provider: None,
        base_url: Some("https://gateway.example.test".into()),
        api: Some("anthropic-messages".into()),
        api_key_env: None,
    };
    let env = MemoryEnv::new().with("PA_V2_API_KEY", "sk-gateway-test");
    let custom =
        build_provider_with_env(&anthropic_settings, &env).expect("custom anthropic provider");
    assert_eq!(custom.model().provider, "acme");
    assert_eq!(custom.model().id, "claude-ish");
    assert_eq!(custom.model().api.as_str(), "anthropic-messages");
    assert_eq!(custom.model().base_url, "https://gateway.example.test");

    // Local OpenAI-compatible server (llama.cpp / vLLM style) still requires a key variable.
    let local_settings = ProviderSettings {
        model: Some("Qwen3-8B".into()),
        base_url: Some("http://127.0.0.1:9/v1".into()),
        api_key_env: Some("LOCAL_LLM_KEY".into()),
        ..ProviderSettings::default()
    };
    let env = MemoryEnv::new().with("LOCAL_LLM_KEY", "not-a-real-key");
    let local = build_provider_with_env(&local_settings, &env).expect("local endpoint provider");
    assert_eq!(local.model().provider, "custom");
    assert_eq!(local.model().id, "Qwen3-8B");
    assert_eq!(local.model().base_url, "http://127.0.0.1:9/v1");
}

#[test]
fn provider_rejects_missing_keys_invalid_settings_and_unknown_models_with_clear_errors() {
    let settings = ProviderSettings {
        model: Some("gpt-4o-mini".into()),
        provider: Some("openai".into()),
        ..ProviderSettings::default()
    };
    let message = provider_error(
        build_provider_with_env(&settings, &MemoryEnv::new()),
        "missing API key",
    );
    assert!(message.contains("OPENAI_API_KEY"), "{message}");
    assert!(message.contains("openai"), "{message}");
    assert!(message.contains("missing API key"), "{message}");

    // Empty and whitespace-padded key values are rejected without echoing values.
    let message = provider_error(
        build_provider_with_env(&settings, &MemoryEnv::new().with("OPENAI_API_KEY", "   ")),
        "empty API key",
    );
    assert!(message.contains("empty"), "{message}");
    assert!(message.contains("OPENAI_API_KEY"), "{message}");

    let message = provider_error(
        build_provider_with_env(
            &settings,
            &MemoryEnv::new().with("OPENAI_API_KEY", " sk-padded "),
        ),
        "padded API key",
    );
    assert!(message.contains("whitespace"), "{message}");
    assert!(
        !message.contains("sk-padded"),
        "key value leaked: {message}"
    );

    // Custom endpoint without any key variable named/resolvable.
    let custom = ProviderSettings {
        model: Some("some-model".into()),
        base_url: Some("https://llm.example.test/v1".into()),
        ..ProviderSettings::default()
    };
    let message = provider_error(
        build_provider_with_env(&custom, &MemoryEnv::new()),
        "missing custom API key",
    );
    assert!(message.contains("PA_V2_API_KEY"), "{message}");
    assert!(message.contains("custom"), "{message}");

    // Missing model, unknown preset, unsupported custom API family.
    let message = provider_error(
        build_provider_with_env(&ProviderSettings::default(), &MemoryEnv::new()),
        "missing model",
    );
    assert!(message.contains("PA_V2_MODEL"), "{message}");

    let unknown = ProviderSettings {
        model: Some("openai/not-a-real-model".into()),
        ..ProviderSettings::default()
    };
    let message = provider_error(
        build_provider_with_env(
            &unknown,
            &MemoryEnv::new().with("OPENAI_API_KEY", "sk-test"),
        ),
        "unknown preset",
    );
    assert!(
        message.contains("unknown pi-ai model reference"),
        "{message}"
    );

    let google_custom = ProviderSettings {
        model: Some("gemini-2.5-pro".into()),
        base_url: Some("https://llm.example.test".into()),
        api: Some("google-generative-ai".into()),
        ..ProviderSettings::default()
    };
    let message = provider_error(
        build_provider_with_env(
            &google_custom,
            &MemoryEnv::new().with("PA_V2_API_KEY", "sk-test"),
        ),
        "google custom endpoint",
    );
    assert!(
        message.contains("does not support custom endpoints"),
        "{message}"
    );
}

#[tokio::test]
async fn from_config_with_injected_env_wires_provider_model_client_into_a_working_service() {
    let dir = tempfile::tempdir().unwrap();
    let settings = ProviderSettings {
        model: Some("injected-model".into()),
        provider: None,
        base_url: Some("https://llm.invalid/v1".into()),
        api: None,
        api_key_env: Some("INJECTED_LLM_KEY".into()),
    };
    let env = MemoryEnv::new().with("INJECTED_LLM_KEY", "sk-injected-not-real");
    let config = V2Config::new(dir.path(), settings);
    let service = V2Service::from_config_with_env(config, &env)
        .await
        .expect("service with real pi-ai provider wiring");
    assert!(
        service.manager().has_driver(),
        "service must auto-drive through ActorManager::with_driver"
    );
    let app = router(service);
    let (status, body) = request(&app, Method::GET, "/healthz", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["runtime"], "v2");
    let agent_id = create_agent(&app, "provider-wired", None).await;
    assert!(!agent_id.is_empty());
}

#[tokio::test]
async fn ephemeral_listener_serves_real_http_and_shuts_down_gracefully() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let model = ScriptedModel::new(vec![Script::Text("你好，来自真实 HTTP 端点".into())]);
    let service = V2Service::new(engine, model.clone(), "ephemeral e2e prompt");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral loopback port");
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        serve_with_shutdown(service, listener, async move {
            let _ = shutdown_rx.await;
        })
        .await
    });
    let base = format!("http://{addr}");
    let client = reqwest::Client::new();

    let health: Value = client
        .get(format!("{base}/healthz"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["runtime"], "v2");
    assert_eq!(health["db"], "ok");

    let response = client
        .post(format!("{base}/v2/agents"))
        .json(&json!({ "name": "tcp-agent" }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::CREATED);
    let agent: Value = response.json().await.unwrap();
    let agent_id = agent["id"].as_str().unwrap().to_owned();

    let response = client
        .post(format!("{base}/v2/threads"))
        .json(&json!({ "owner_agent_id": agent_id }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::CREATED);
    let thread: Value = response.json().await.unwrap();
    let thread_id = thread["id"].as_str().unwrap().to_owned();

    let response = client
        .post(format!("{base}/v2/threads/{thread_id}/messages"))
        .json(&json!({ "text": "真实 socket 测试" }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    let submitted: Value = response.json().await.unwrap();
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let run: Value = loop {
        let run: Value = client
            .get(format!("{base}/v2/runs/{run_id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if run["status"] == "completed" {
            break run;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "ephemeral server run did not complete: {run}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(run["status"], "completed");
    let messages: Value = client
        .get(format!("{base}/v2/threads/{thread_id}/messages"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        texts(&messages),
        vec![
            "真实 socket 测试".to_owned(),
            "你好，来自真实 HTTP 端点".to_owned()
        ]
    );
    assert_eq!(model.calls(), 1);

    drop(client);
    let _ = shutdown_tx.send(());
    let joined = tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("server task did not stop after shutdown signal");
    assert!(joined.is_ok(), "server task panicked: {joined:?}");
    joined.unwrap().expect("server returned an error");
}

// ---------------------------------------------------------------------------
// Real HTTP / SSE streaming tests
// ---------------------------------------------------------------------------

use personal_agent_v2_api::events::{
    EVENT_DELTA, EVENT_DELTA_GAP, EVENT_ERROR, EVENT_MESSAGE, EVENT_RUN,
};

struct LiveServer {
    addr: SocketAddr,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl LiveServer {
    async fn start(router: Router) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral loopback port");
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let server = axum::serve(listener, router).with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            });
            let _ = server.await;
        });
        Self {
            addr,
            shutdown: Some(shutdown_tx),
            task,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if tokio::time::timeout(Duration::from_secs(2), &mut self.task)
            .await
            .is_err()
        {
            self.task.abort();
            let _ = (&mut self.task).await;
        }
    }
}

impl Drop for LiveServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if !self.task.is_finished() {
            self.task.abort();
        }
    }
}

#[derive(Debug, Clone, Default)]
struct SseFrame {
    event: Option<String>,
    id: Option<String>,
    data: Option<String>,
    comments: Vec<String>,
}

impl SseFrame {
    fn is_comment_only(&self) -> bool {
        self.event.is_none() && self.data.is_none() && !self.comments.is_empty()
    }

    fn json(&self) -> Value {
        serde_json::from_str(self.data.as_deref().expect("SSE frame has data"))
            .expect("SSE data is valid JSON")
    }
}

/// Minimal incremental SSE parser over a streaming reqwest response.
struct SseReader {
    response: reqwest::Response,
    buf: Vec<u8>,
    eof: bool,
}

impl SseReader {
    fn new(response: reqwest::Response) -> Self {
        Self {
            response,
            buf: Vec::new(),
            eof: false,
        }
    }

    /// Next non-empty SSE frame. Panics if no complete frame arrives within
    /// `timeout`; returns `None` only at clean end-of-stream.
    async fn next_frame(&mut self, timeout: Duration) -> Option<SseFrame> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(frame) = self.take_frame() {
                return Some(frame);
            }
            if self.eof {
                return None;
            }
            let now = tokio::time::Instant::now();
            assert!(
                now < deadline,
                "timed out waiting for SSE frame; buffered={:?}",
                String::from_utf8_lossy(&self.buf)
            );
            match tokio::time::timeout(deadline - now, self.response.chunk()).await {
                Ok(Ok(Some(chunk))) => self.buf.extend_from_slice(&chunk),
                Ok(Ok(None)) => self.eof = true,
                Ok(Err(error)) => panic!("SSE transport error: {error}"),
                Err(_) => panic!(
                    "timed out waiting for SSE frame; buffered={:?}",
                    String::from_utf8_lossy(&self.buf)
                ),
            }
        }
    }

    fn take_frame(&mut self) -> Option<SseFrame> {
        loop {
            let end = self.find_block_end()?;
            let block: Vec<u8> = self.buf.drain(..end).collect();
            let mut frame = SseFrame::default();
            let mut data_lines = Vec::new();
            for raw_line in block.split(|byte| *byte == b'\n') {
                let line = String::from_utf8_lossy(raw_line);
                let line = line.strip_suffix('\r').unwrap_or(&line);
                if line.is_empty() {
                    continue;
                }
                if let Some(rest) = line.strip_prefix(':') {
                    frame
                        .comments
                        .push(rest.strip_prefix(' ').unwrap_or(rest).to_owned());
                    continue;
                }
                let (field, value) = match line.split_once(':') {
                    Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
                    None => (line, ""),
                };
                match field {
                    "event" => frame.event = Some(value.to_owned()),
                    "id" => frame.id = Some(value.to_owned()),
                    "data" => data_lines.push(value.to_owned()),
                    _ => {}
                }
            }
            if !data_lines.is_empty() {
                frame.data = Some(data_lines.join("\n"));
            }
            if frame.event.is_none() && frame.data.is_none() && frame.comments.is_empty() {
                continue;
            }
            return Some(frame);
        }
    }

    fn find_block_end(&self) -> Option<usize> {
        for index in 0..self.buf.len() {
            if self.buf[index] == b'\n' {
                let mut next = index + 1;
                if next < self.buf.len() && self.buf[next] == b'\r' {
                    next += 1;
                }
                if next < self.buf.len() && self.buf[next] == b'\n' {
                    return Some(next + 1);
                }
            }
        }
        None
    }
}

fn message_refs(frames: &[SseFrame]) -> Vec<&SseFrame> {
    frames
        .iter()
        .filter(|frame| frame.event.as_deref() == Some(EVENT_MESSAGE))
        .collect()
}

fn run_refs(frames: &[SseFrame]) -> Vec<&SseFrame> {
    frames
        .iter()
        .filter(|frame| frame.event.as_deref() == Some(EVENT_RUN))
        .collect()
}

/// Assert message events carry strictly increasing durable seqs and matching
/// SSE `id:` fields; returns `(seq, parsed message JSON)` pairs.
fn assert_message_sequence(frames: &[&SseFrame]) -> Vec<(u64, Value)> {
    let mut ordered = Vec::new();
    let mut previous = 0u64;
    for frame in frames {
        assert_eq!(frame.event.as_deref(), Some(EVENT_MESSAGE));
        let value = frame.json();
        let seq = value["seq"].as_u64().expect("message seq is a u64");
        let expected_id = seq.to_string();
        assert_eq!(
            frame.id.as_deref(),
            Some(expected_id.as_str()),
            "SSE id must equal the message seq"
        );
        assert!(
            seq > previous,
            "message seq must strictly increase: {previous} then {seq}"
        );
        previous = seq;
        ordered.push((seq, value));
    }
    ordered
}

fn has_part(message: &Value, part_type: &str) -> bool {
    message["content"]
        .as_array()
        .map(|parts| parts.iter().any(|part| part["type"] == part_type))
        .unwrap_or(false)
}

fn has_succeeded_tool_result(message: &Value, tool_name: &str) -> bool {
    message["content"]
        .as_array()
        .map(|parts| {
            parts.iter().any(|part| {
                part["type"] == "tool_result"
                    && part["tool_name"] == tool_name
                    && part["is_error"] == false
                    && part["outcome"] == "succeeded"
            })
        })
        .unwrap_or(false)
}

async fn open_sse(
    client: &reqwest::Client,
    url: &str,
    token: Option<&str>,
    last_event_id: Option<&str>,
) -> SseReader {
    let mut request = client.get(url);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    if let Some(last_event_id) = last_event_id {
        request = request.header("Last-Event-ID", last_event_id);
    }
    let response = request.send().await.expect("open SSE request");
    assert_eq!(response.status().as_u16(), 200, "SSE open failed");
    let headers = response.headers();
    let content_type = headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    assert!(
        content_type.starts_with("text/event-stream"),
        "unexpected content-type: {content_type}"
    );
    assert_eq!(
        headers.get("cache-control").and_then(|v| v.to_str().ok()),
        Some("no-cache")
    );
    assert_eq!(
        headers
            .get("x-accel-buffering")
            .and_then(|v| v.to_str().ok()),
        Some("no")
    );
    SseReader::new(response)
}

async fn collect_until<F>(reader: &mut SseReader, total: Duration, mut done: F) -> Vec<SseFrame>
where
    F: FnMut(&[SseFrame]) -> bool,
{
    let deadline = tokio::time::Instant::now() + total;
    let mut frames = Vec::new();
    while !done(&frames) {
        let now = tokio::time::Instant::now();
        assert!(
            now < deadline,
            "timed out collecting SSE frames; got {frames:#?}"
        );
        let wait = (deadline - now).min(Duration::from_secs(3));
        match reader.next_frame(wait).await {
            Some(frame) => frames.push(frame),
            None => panic!("SSE stream ended before condition; got {frames:#?}"),
        }
    }
    frames
}

async fn wait_for_active_streams(service: &V2Service, expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let active = service.active_event_streams();
        if active == expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected {expected} active event streams, found {active}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn assert_json_content_type(response: &reqwest::Response) {
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    assert!(
        content_type.starts_with("application/json"),
        "expected JSON response, got content-type {content_type}"
    );
}

async fn assert_invalid_cursor(client: &reqwest::Client, url: &str, last_event_id: Option<&str>) {
    let mut request = client.get(url);
    if let Some(last_event_id) = last_event_id {
        request = request.header("Last-Event-ID", last_event_id);
    }
    let response = tokio::time::timeout(Duration::from_secs(3), request.send())
        .await
        .expect("invalid cursor request hung")
        .expect("invalid cursor request failed");
    assert_eq!(
        response.status().as_u16(),
        400,
        "url={url} header={last_event_id:?}"
    );
    assert_json_content_type(&response);
    let body: Value = tokio::time::timeout(Duration::from_secs(3), response.json())
        .await
        .expect("invalid cursor body hung")
        .expect("invalid cursor JSON body");
    assert_eq!(body["error"]["code"], "invalid_cursor", "body={body}");
    assert!(body.get("messages").is_none() && body.get("seq").is_none());
}

#[tokio::test]
async fn sse_streams_committed_user_and_assistant_messages_then_completed_run() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let app = setup_with_sse(
        vec![Script::Gated {
            entered: entered.clone(),
            release: release.clone(),
        }],
        None,
        None,
        SseConfig::new(Duration::from_millis(15), Duration::from_secs(5)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let submitted = submit_message(&app.router, &thread_id, "hello via sse").await;
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();

    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("model call never started");
    wait_for_status(&app.router, &run_id, "running").await;

    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut sse = open_sse(
        &client,
        &server.url(&format!("/v2/threads/{thread_id}/events")),
        None,
        None,
    )
    .await;

    // The open stream delivers the durable user message and the initial run
    // snapshot while the detached driver is still parked in the model call.
    let initial = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        let has_user = message_refs(frames).iter().any(|frame| {
            let message = frame.json();
            message["role"] == "user" && message_text(&message) == "hello via sse"
        });
        let has_running = run_refs(frames).iter().any(|frame| {
            let run = frame.json();
            run["id"] == run_id.as_str() && run["status"] == "running"
        });
        has_user && has_running
    })
    .await;
    let initial_messages = message_refs(&initial);
    let initial_ordered = assert_message_sequence(&initial_messages);
    assert_eq!(
        initial_ordered
            .iter()
            .map(|(seq, _)| *seq)
            .collect::<Vec<_>>(),
        vec![1]
    );
    assert_eq!(initial_ordered[0].1["role"], "user");
    let running = run_refs(&initial)
        .iter()
        .map(|frame| frame.json())
        .find(|run| run["id"] == run_id.as_str() && run["status"] == "running")
        .expect("running run snapshot");
    assert_eq!(running["thread_id"], thread_id.as_str());
    assert!(running["updated_at"].is_i64());

    // Releasing the model gate lets the detached actor commit the assistant
    // entry and complete the Run; both arrive on the same open SSE stream with
    // no further client HTTP request.
    release.notify_one();
    let rest = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        let has_assistant = message_refs(frames).iter().any(|frame| {
            let message = frame.json();
            message["role"] == "assistant" && message_text(&message) == "gated-release"
        });
        let has_completed = run_refs(frames).iter().any(|frame| {
            let run = frame.json();
            run["id"] == run_id.as_str() && run["status"] == "completed"
        });
        has_assistant && has_completed
    })
    .await;
    let rest_messages = message_refs(&rest);
    let rest_ordered = assert_message_sequence(&rest_messages);
    assert_eq!(
        rest_ordered.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(),
        vec![2],
        "the cursor advanced past the user message, so only the new assistant entry is emitted"
    );
    assert_eq!(rest_ordered[0].1["role"], "assistant");
    assert_eq!(message_text(&rest_ordered[0].1), "gated-release");
    let completed = run_refs(&rest)
        .iter()
        .map(|frame| frame.json())
        .rev()
        .find(|run| run["id"] == run_id.as_str() && run["status"] == "completed")
        .expect("completed run event");
    assert_eq!(completed["thread_id"], thread_id.as_str());
    assert_eq!(completed["cancel_requested"], false);
    assert!(completed["finished_at"].is_i64());
    assert_eq!(
        app.model.calls(),
        1,
        "streaming must not trigger extra model turns"
    );
    assert!(initial
        .iter()
        .chain(rest.iter())
        .all(|frame| frame.event.as_deref() != Some(EVENT_ERROR)));

    drop(sse);
    server.stop().await;
}

#[tokio::test]
async fn sse_approval_wait_then_decision_auto_resumes_tool_result_and_completion() {
    let tools = RecordingTools::new(&["risky"]);
    let app = setup_with_sse(
        vec![
            Script::Calls(vec![ScriptedCall {
                id: "call-1",
                name: "risky",
                arguments: json!({ "text": "do it" }),
            }]),
            Script::Text("Tool completed; done.".into()),
        ],
        Some(tools.clone()),
        None,
        SseConfig::new(Duration::from_millis(15), Duration::from_secs(5)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-approval-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let submitted = submit_message(&app.router, &thread_id, "run the risky tool").await;
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();

    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut sse = open_sse(
        &client,
        &server.url(&format!("/v2/threads/{thread_id}/events")),
        None,
        None,
    )
    .await;

    // Waiting-on-approval is a durable checkpoint: the committed tool-call
    // assistant entry and the `waiting` Run event must both appear on the
    // stream while the tool has not executed yet.
    let before = collect_until(&mut sse, Duration::from_secs(8), |frames| {
        let has_tool_call = message_refs(frames).iter().any(|frame| {
            let message = frame.json();
            message["role"] == "assistant" && has_part(&message, "tool_call")
        });
        let has_waiting = run_refs(frames).iter().any(|frame| {
            let run = frame.json();
            run["id"] == run_id.as_str()
                && run["status"] == "waiting"
                && run["wait_kind"] == "approval"
        });
        has_tool_call && has_waiting
    })
    .await;
    let before_messages = message_refs(&before);
    let before_ordered = assert_message_sequence(&before_messages);
    assert_eq!(
        before_ordered
            .iter()
            .map(|(seq, _)| *seq)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(before_ordered[0].1["role"], "user");
    assert_eq!(before_ordered[1].1["role"], "assistant");
    assert!(has_part(&before_ordered[1].1, "tool_call"));
    let waiting = run_refs(&before)
        .iter()
        .map(|frame| frame.json())
        .find(|run| run["id"] == run_id.as_str() && run["status"] == "waiting")
        .expect("waiting run event");
    assert_eq!(waiting["wait_kind"], "approval");
    let approval_id = waiting["wait_ref"]
        .as_str()
        .expect("approval wait_ref")
        .to_owned();
    assert!(waiting["updated_at"].is_i64());
    assert_eq!(tools.count(), 0, "tool must not execute before approval");
    assert_eq!(app.model.calls(), 1);

    // Approve over real HTTP and observe the actor auto-resume on the same
    // already-open SSE stream (tool result + final assistant + completed run).
    let approvals: Value = client
        .get(server.url(&format!("/v2/runs/{run_id}/approvals")))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(approvals["run_id"], run_id.as_str());
    assert_eq!(approvals["approvals"][0]["id"], approval_id.as_str());
    assert_eq!(approvals["approvals"][0]["status"], "pending");
    let decided: Value = client
        .post(server.url(&format!("/v2/approvals/{approval_id}/decide")))
        .json(&json!({ "approve": true, "decided_by": "operator-sse" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(decided["status"], "approved");
    assert_eq!(decided["decided_by"], "operator-sse");

    let after = collect_until(&mut sse, Duration::from_secs(8), |frames| {
        let has_tool_result = message_refs(frames).iter().any(|frame| {
            let message = frame.json();
            message["role"] == "tool_result"
        });
        let has_final = message_refs(frames).iter().any(|frame| {
            let message = frame.json();
            message["role"] == "assistant" && message_text(&message) == "Tool completed; done."
        });
        let has_completed = run_refs(frames).iter().any(|frame| {
            let run = frame.json();
            run["id"] == run_id.as_str() && run["status"] == "completed"
        });
        has_tool_result && has_final && has_completed
    })
    .await;
    let after_messages = message_refs(&after);
    let after_ordered = assert_message_sequence(&after_messages);
    assert_eq!(
        after_ordered
            .iter()
            .map(|(seq, _)| *seq)
            .collect::<Vec<_>>(),
        vec![3, 4]
    );
    assert_eq!(after_ordered[0].1["role"], "tool_result");
    assert!(has_succeeded_tool_result(&after_ordered[0].1, "risky"));
    assert_eq!(after_ordered[1].1["role"], "assistant");
    assert_eq!(message_text(&after_ordered[1].1), "Tool completed; done.");
    assert_eq!(tools.count(), 1, "approved tool must execute exactly once");
    assert_eq!(app.model.calls(), 2, "one call before approval, one after");

    let allowed = [
        "pending",
        "running",
        "waiting",
        "cancelling",
        "completed",
        "failed",
        "cancelled",
        "unknown",
    ];
    let statuses: Vec<String> = run_refs(&before)
        .iter()
        .chain(run_refs(&after).iter())
        .map(|frame| frame.json()["status"].as_str().unwrap().to_owned())
        .collect();
    assert!(
        statuses.iter().any(|status| status == "waiting"),
        "missing waiting run event: {statuses:?}"
    );
    assert_eq!(statuses.last().map(String::as_str), Some("completed"));
    assert!(
        statuses
            .iter()
            .all(|status| allowed.contains(&status.as_str())),
        "unexpected run status in stream: {statuses:?}"
    );
    let completed = run_refs(&after)
        .iter()
        .map(|frame| frame.json())
        .rev()
        .find(|run| run["id"] == run_id.as_str() && run["status"] == "completed")
        .expect("completed run event");
    let waiting_updated = waiting["updated_at"].as_i64().unwrap();
    let completed_updated = completed["updated_at"].as_i64().unwrap();
    assert!(completed_updated >= waiting_updated);

    drop(sse);
    server.stop().await;
}

#[tokio::test]
async fn sse_cursor_resume_precedence_replay_dedupe_and_invalid_cursor_400() {
    let app = setup_with_sse(
        vec![
            Script::Text("first answer".into()),
            Script::Text("second answer".into()),
            Script::Text("third sse answer".into()),
        ],
        None,
        None,
        SseConfig::new(Duration::from_millis(10), Duration::from_secs(5)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-cursor-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let first = submit_message(&app.router, &thread_id, "first question").await;
    let first_run = first["run_id"].as_str().unwrap().to_owned();
    wait_for_status(&app.router, &first_run, "completed").await;
    let second = submit_message(&app.router, &thread_id, "second question").await;
    let second_run = second["run_id"].as_str().unwrap().to_owned();
    wait_for_status(&app.router, &second_run, "completed").await;

    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let events_url = server.url(&format!("/v2/threads/{thread_id}/events"));

    // No cursor: replay all committed messages and snapshot every current run.
    let mut plain = open_sse(&client, &events_url, None, None).await;
    let seeded = collect_until(&mut plain, Duration::from_secs(8), |frames| {
        message_refs(frames).len() >= 4
            && run_refs(frames)
                .iter()
                .filter(|frame| frame.json()["status"] == "completed")
                .count()
                >= 2
    })
    .await;
    let seeded_ordered = assert_message_sequence(&message_refs(&seeded));
    assert_eq!(
        seeded_ordered
            .iter()
            .map(|(seq, _)| *seq)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert_eq!(
        seeded_ordered
            .iter()
            .map(|(_, message)| message_text(message))
            .collect::<Vec<_>>(),
        vec![
            "first question",
            "first answer",
            "second question",
            "second answer"
        ]
    );
    let seeded_runs: Vec<Value> = run_refs(&seeded).iter().map(|frame| frame.json()).collect();
    assert!(seeded_runs
        .iter()
        .any(|run| run["id"] == first_run.as_str() && run["status"] == "completed"));
    assert!(seeded_runs
        .iter()
        .any(|run| run["id"] == second_run.as_str() && run["status"] == "completed"));
    assert!(seeded_runs
        .iter()
        .all(|run| run["thread_id"] == thread_id.as_str() && run["updated_at"].is_i64()));
    drop(plain);

    // `?after_seq=2` takes precedence over `Last-Event-ID: 1`; only seq 3,4
    // replay, while current runs are still resynced as snapshot run events.
    let resume_url = format!("{events_url}?after_seq=2");
    let mut resumed = open_sse(&client, &resume_url, None, Some("1")).await;
    let replayed = collect_until(&mut resumed, Duration::from_secs(8), |frames| {
        message_refs(frames).len() >= 2 && run_refs(frames).len() >= 2
    })
    .await;
    let replayed_ordered = assert_message_sequence(&message_refs(&replayed));
    assert_eq!(
        replayed_ordered
            .iter()
            .map(|(seq, _)| *seq)
            .collect::<Vec<_>>(),
        vec![3, 4]
    );
    assert!(replayed_ordered.iter().all(|(seq, _)| *seq > 2));
    assert!(run_refs(&replayed)
        .iter()
        .all(|frame| frame.json()["status"] == "completed"));

    // A new submission while connected streams live after the resumed cursor.
    let response = client
        .post(server.url(&format!("/v2/threads/{thread_id}/messages")))
        .json(&json!({ "text": "third question" }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 202);
    let third: Value = response.json().await.unwrap();
    let third_run = third["run_id"].as_str().unwrap().to_owned();
    let live = collect_until(&mut resumed, Duration::from_secs(8), |frames| {
        message_refs(frames)
            .iter()
            .any(|frame| frame.json()["seq"] == 6)
            && run_refs(frames).iter().any(|frame| {
                let run = frame.json();
                run["id"] == third_run.as_str() && run["status"] == "completed"
            })
    })
    .await;
    let live_ordered = assert_message_sequence(&message_refs(&live));
    assert_eq!(
        live_ordered.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(),
        vec![5, 6]
    );
    assert_eq!(message_text(&live_ordered[0].1), "third question");
    assert_eq!(message_text(&live_ordered[1].1), "third sse answer");
    assert!(run_refs(&live).iter().any(|frame| {
        let run = frame.json();
        run["id"] == third_run.as_str() && run["status"] == "completed"
    }));
    drop(resumed);

    // Header-only resume (`Last-Event-ID: 4`) replays just seq 5,6 and still
    // resyncs all three current runs.
    let mut header_resume = open_sse(&client, &events_url, None, Some("4")).await;
    let header_frames = collect_until(&mut header_resume, Duration::from_secs(8), |frames| {
        message_refs(frames).len() >= 2 && run_refs(frames).len() >= 3
    })
    .await;
    let header_ordered = assert_message_sequence(&message_refs(&header_frames));
    assert_eq!(
        header_ordered
            .iter()
            .map(|(seq, _)| *seq)
            .collect::<Vec<_>>(),
        vec![5, 6]
    );
    let header_run_ids: Vec<String> = run_refs(&header_frames)
        .iter()
        .filter_map(|frame| frame.json()["id"].as_str().map(str::to_owned))
        .collect();
    assert!(header_run_ids.contains(&first_run));
    assert!(header_run_ids.contains(&second_run));
    assert!(header_run_ids.contains(&third_run));
    drop(header_resume);

    // Query parameter wins even when the lower-precedence header is malformed.
    let mut precedence = open_sse(&client, &resume_url, None, Some("not-a-seq")).await;
    let precedence_frames = collect_until(&mut precedence, Duration::from_secs(8), |frames| {
        message_refs(frames).len() >= 4 && run_refs(frames).len() >= 3
    })
    .await;
    let precedence_ordered = assert_message_sequence(&message_refs(&precedence_frames));
    assert_eq!(
        precedence_ordered
            .iter()
            .map(|(seq, _)| *seq)
            .collect::<Vec<_>>(),
        vec![3, 4, 5, 6]
    );
    drop(precedence);

    for suffix in [
        "?after_seq=abc",
        "?after_seq=-1",
        "?after_seq=",
        "?after_seq=1.5",
        "?after_seq=18446744073709551616",
    ] {
        assert_invalid_cursor(&client, &format!("{events_url}{suffix}"), None).await;
    }
    for header in ["not-a-seq", "-1", ""] {
        assert_invalid_cursor(&client, &events_url, Some(header)).await;
    }

    drop(client);
    server.stop().await;
}

#[tokio::test]
async fn sse_auth_401_and_missing_or_invalid_thread_404_are_json_before_upgrade() {
    let app = setup_with_sse(
        vec![Script::Text("authorized answer".into())],
        None,
        Some(BEARER),
        SseConfig::new(Duration::from_millis(15), Duration::from_secs(5)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-auth-agent", Some(BEARER)).await;
    let thread_id = create_thread(&app.router, &agent_id, None, Some(BEARER)).await;
    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let events_url = server.url(&format!("/v2/threads/{thread_id}/events"));

    // Health stays open without a token.
    let health: Value = client
        .get(server.url("/healthz"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["runtime"], "v2");

    // Missing and wrong bearer tokens are JSON 401s returned without upgrade
    // or hanging; even an unknown thread must not leak existence before auth.
    for (url, token) in [
        (events_url.clone(), None),
        (events_url.clone(), Some("wrong-token")),
        (server.url("/v2/threads/does-not-exist/events"), None),
    ] {
        let mut request = client.get(&url);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = tokio::time::timeout(Duration::from_secs(3), request.send())
            .await
            .expect("unauthorized SSE request hung")
            .expect("unauthorized SSE request failed");
        assert_eq!(response.status().as_u16(), 401, "url={url}");
        assert_json_content_type(&response);
        assert_eq!(
            response
                .headers()
                .get("www-authenticate")
                .and_then(|value| value.to_str().ok()),
            Some("Bearer")
        );
        let body: Value = tokio::time::timeout(Duration::from_secs(3), response.json())
            .await
            .expect("unauthorized body hung")
            .expect("unauthorized JSON body");
        assert_eq!(body["error"]["code"], "unauthorized");
        assert!(body.get("messages").is_none() && body.get("seq").is_none());
    }

    // Unknown / malformed IDs with valid auth are plain JSON 404s before any
    // `text/event-stream` upgrade, and never hang.
    let long_id = "a".repeat(300);
    for bad_id in [
        "does-not-exist",
        "not-a-uuid",
        "00000000-0000-0000-0000-000000000000",
        "%20",
        long_id.as_str(),
    ] {
        let url = server.url(&format!("/v2/threads/{bad_id}/events"));
        let response = tokio::time::timeout(
            Duration::from_secs(3),
            client.get(&url).bearer_auth(BEARER).send(),
        )
        .await
        .expect("missing-thread SSE request hung")
        .expect("missing-thread SSE request failed");
        assert_eq!(response.status().as_u16(), 404, "bad id {bad_id}");
        assert_json_content_type(&response);
        let body: Value = tokio::time::timeout(Duration::from_secs(3), response.json())
            .await
            .expect("404 body hung")
            .expect("404 JSON body");
        assert_eq!(body["error"]["code"], "not_found", "bad id {bad_id}");
        assert!(!body.to_string().contains("\"data\""));
    }

    // Valid auth + existing thread: submit over HTTP, then stream both entries
    // and the completed run over an authenticated SSE connection.
    let response = client
        .post(server.url(&format!("/v2/threads/{thread_id}/messages")))
        .bearer_auth(BEARER)
        .json(&json!({ "text": "authorized question" }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 202);
    let mut sse = open_sse(&client, &events_url, Some(BEARER), None).await;
    let frames = collect_until(&mut sse, Duration::from_secs(8), |frames| {
        message_refs(frames).len() >= 2
            && run_refs(frames)
                .iter()
                .any(|frame| frame.json()["status"] == "completed")
    })
    .await;
    let ordered = assert_message_sequence(&message_refs(&frames));
    assert_eq!(
        ordered.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(message_text(&ordered[0].1), "authorized question");
    assert_eq!(message_text(&ordered[1].1), "authorized answer");
    drop(sse);
    server.stop().await;
}

#[tokio::test]
async fn sse_cancel_transitions_run_to_cancelled_without_leaking_late_model_text() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let app = setup_with_sse(
        vec![Script::Gated {
            entered: entered.clone(),
            release: release.clone(),
        }],
        None,
        None,
        SseConfig::new(Duration::from_millis(10), Duration::from_secs(5)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-cancel-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let submitted = submit_message(&app.router, &thread_id, "cancel via sse").await;
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("model call never started");

    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut sse = open_sse(
        &client,
        &server.url(&format!("/v2/threads/{thread_id}/events")),
        None,
        None,
    )
    .await;
    let initial = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        message_refs(frames)
            .iter()
            .any(|frame| frame.json()["seq"] == 1)
            && run_refs(frames).iter().any(|frame| {
                let run = frame.json();
                run["id"] == run_id.as_str() && run["status"] == "running"
            })
    })
    .await;
    assert_eq!(
        assert_message_sequence(&message_refs(&initial))
            .iter()
            .map(|(seq, _)| *seq)
            .collect::<Vec<_>>(),
        vec![1]
    );

    let response = client
        .post(server.url(&format!("/v2/runs/{run_id}/cancel")))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let cancel_body: Value = response.json().await.unwrap();
    assert_eq!(cancel_body["id"], run_id.as_str());
    assert_eq!(cancel_body["cancel_requested"], true);
    assert!(
        matches!(
            cancel_body["status"].as_str(),
            Some("cancelling" | "cancelled")
        ),
        "unexpected cancel response: {cancel_body}"
    );

    let after = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        run_refs(frames).iter().any(|frame| {
            let run = frame.json();
            run["id"] == run_id.as_str() && run["status"] == "cancelled"
        })
    })
    .await;
    let all_frames: Vec<SseFrame> = initial.into_iter().chain(after.into_iter()).collect();
    let ordered = assert_message_sequence(&message_refs(&all_frames));
    assert_eq!(ordered[0].0, 1);
    assert_eq!(ordered[0].1["role"], "user");
    assert_eq!(message_text(&ordered[0].1), "cancel via sse");
    for (_, message) in ordered.iter().skip(1) {
        assert_eq!(
            message["role"], "assistant",
            "unexpected transcript: {message}"
        );
        assert_eq!(
            message["status"], "cancelled",
            "unexpected transcript: {message}"
        );
        assert!(!message_text(message).contains("gated-release"));
    }
    let run_dtos: Vec<Value> = run_refs(&all_frames)
        .iter()
        .map(|frame| frame.json())
        .collect();
    let statuses: Vec<&str> = run_dtos
        .iter()
        .filter_map(|run| run["status"].as_str())
        .collect();
    assert!(statuses.contains(&"running"), "statuses={statuses:?}");
    assert_eq!(statuses.last().copied(), Some("cancelled"));
    assert!(!statuses.contains(&"completed"));
    assert!(statuses
        .iter()
        .all(|status| matches!(*status, "pending" | "running" | "cancelling" | "cancelled")));
    let final_run = run_dtos.last().unwrap();
    assert_eq!(final_run["cancel_requested"], true);
    assert!(final_run["finished_at"].is_i64());
    assert_eq!(app.model.calls(), 1);

    release.notify_one();
    drop(sse);
    server.stop().await;
}

#[tokio::test]
async fn sse_drop_stops_polling_keepalive_heartbeat_and_server_keeps_serving() {
    let app = setup_with_sse(
        vec![Script::Text("seed answer".into())],
        None,
        None,
        SseConfig::new(Duration::from_millis(10), Duration::from_millis(30)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-drop-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let submitted = submit_message(&app.router, &thread_id, "seed question").await;
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();
    wait_for_status(&app.router, &run_id, "completed").await;

    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let events_url = server.url(&format!("/v2/threads/{thread_id}/events"));
    let mut first = open_sse(&client, &events_url, None, None).await;
    let seeded = collect_until(&mut first, Duration::from_secs(5), |frames| {
        message_refs(frames).len() >= 2
            && run_refs(frames)
                .iter()
                .any(|frame| frame.json()["status"] == "completed")
    })
    .await;
    assert_eq!(
        assert_message_sequence(&message_refs(&seeded))
            .iter()
            .map(|(seq, _)| *seq)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(app.service.active_event_streams(), 1);

    // An idle stream receives SSE comment heartbeats (`: keep-alive`).
    let mut saw_keepalive = false;
    for _ in 0..20 {
        let Some(frame) = first.next_frame(Duration::from_secs(3)).await else {
            panic!("stream ended before keepalive comment");
        };
        if frame.is_comment_only() && frame.comments.iter().any(|c| c == "keep-alive") {
            saw_keepalive = true;
            break;
        }
    }
    assert!(saw_keepalive, "expected a `: keep-alive` comment heartbeat");

    // Dropping the client response closes the stream promptly, decrements the
    // active-stream gauge and stops the polling task.
    drop(first);
    wait_for_active_streams(&app.service, 0).await;
    assert_eq!(app.service.active_event_streams(), 0);

    // The same server still answers health and serves another subscriber.
    let health: Value = client
        .get(server.url("/healthz"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["runtime"], "v2");

    let mut second = open_sse(&client, &events_url, None, None).await;
    let replay = collect_until(&mut second, Duration::from_secs(5), |frames| {
        message_refs(frames).len() >= 2
            && run_refs(frames)
                .iter()
                .any(|frame| frame.json()["status"] == "completed")
    })
    .await;
    assert_eq!(
        assert_message_sequence(&message_refs(&replay))
            .iter()
            .map(|(seq, _)| *seq)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(app.service.active_event_streams(), 1);
    drop(second);
    wait_for_active_streams(&app.service, 0).await;

    drop(client);
    server.stop().await;
}

#[tokio::test]
async fn sse_model_dispatch_error_emits_unknown_terminal_run_event() {
    let app = setup_with_sse(
        vec![Script::Fail("scripted provider exploded".into())],
        None,
        None,
        SseConfig::new(Duration::from_millis(10), Duration::from_secs(5)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-failed-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let submitted = submit_message(&app.router, &thread_id, "trigger failure").await;
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();

    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut sse = open_sse(
        &client,
        &server.url(&format!("/v2/threads/{thread_id}/events")),
        None,
        None,
    )
    .await;
    let frames = collect_until(&mut sse, Duration::from_secs(8), |frames| {
        run_refs(frames).iter().any(|frame| {
            let run = frame.json();
            run["id"] == run_id.as_str() && run["status"] == "unknown"
        })
    })
    .await;
    let ordered = assert_message_sequence(&message_refs(&frames));
    assert!(
        !ordered.is_empty(),
        "user entry must be committed and streamed"
    );
    assert_eq!(ordered[0].0, 1);
    assert_eq!(ordered[0].1["role"], "user");
    assert_eq!(message_text(&ordered[0].1), "trigger failure");
    for (_, message) in ordered.iter().skip(1) {
        assert!(
            message["role"] == "assistant" || message["role"] == "tool_result",
            "unexpected message after unknown terminal run: {message}"
        );
    }
    let unknown = run_refs(&frames)
        .iter()
        .map(|frame| frame.json())
        .find(|run| run["id"] == run_id.as_str() && run["status"] == "unknown")
        .expect("unknown terminal run event");
    assert_eq!(unknown["thread_id"], thread_id.as_str());
    assert_eq!(unknown["cancel_requested"], false);
    assert!(unknown["finished_at"].is_i64());
    assert!(
        unknown["terminal_reason"]
            .as_str()
            .map(|reason| !reason.is_empty())
            .unwrap_or(false),
        "unknown terminal run should carry a terminal_reason: {unknown}"
    );
    drop(sse);
    server.stop().await;
}

#[tokio::test]
async fn sse_engine_read_error_mid_stream_emits_error_event_and_closes() {
    let app = setup_with_sse(
        vec![Script::Text("seed answer".into())],
        None,
        None,
        SseConfig::new(Duration::from_millis(10), Duration::from_secs(5)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-error-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let submitted = submit_message(&app.router, &thread_id, "seed question").await;
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();
    wait_for_status(&app.router, &run_id, "completed").await;

    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut sse = open_sse(
        &client,
        &server.url(&format!("/v2/threads/{thread_id}/events")),
        None,
        None,
    )
    .await;
    let seeded = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        message_refs(frames).len() >= 2
            && run_refs(frames)
                .iter()
                .any(|frame| frame.json()["status"] == "completed")
    })
    .await;
    assert_eq!(assert_message_sequence(&message_refs(&seeded)).len(), 2);
    assert_eq!(app.service.active_event_streams(), 1);

    // Closing the Engine's SQLite pool makes the next poll fail mid-stream.
    app.service.engine().close().await;
    let error_frame = loop {
        match sse.next_frame(Duration::from_secs(5)).await {
            Some(frame) if frame.is_comment_only() => continue,
            Some(frame) => break frame,
            None => panic!("stream ended without an error event"),
        }
    };
    assert_eq!(error_frame.event.as_deref(), Some(EVENT_ERROR));
    assert!(error_frame.id.is_none());
    let error = error_frame.json();
    assert_eq!(error["error"]["code"], "stream_error");
    assert!(
        error["error"]["message"]
            .as_str()
            .map(|message| !message.is_empty())
            .unwrap_or(false),
        "error event should carry a message: {error}"
    );
    // The producer exits after the error, so the body ends cleanly rather
    // than busy-looping on the closed pool.
    let end = sse.next_frame(Duration::from_secs(5)).await;
    assert!(
        end.is_none(),
        "stream must close after error event, got {end:?}"
    );
    wait_for_active_streams(&app.service, 0).await;
    drop(sse);
    server.stop().await;
}

// Direct Engine lifecycle transitions for pending -> running -> failed.
#[tokio::test]
async fn sse_emits_pending_running_and_failed_run_transitions() {
    let app = setup_with_sse(
        Vec::new(),
        None,
        None,
        SseConfig::new(Duration::from_millis(10), Duration::from_secs(5)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-failed-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    // Enqueue the durable user entry + pending Run through the public Engine
    // API (not the manager), then drive the Run through its public lifecycle
    // methods so the SSE stream observes pending -> running -> failed
    // deterministically without depending on a provider failure mode.
    let submitted = app
        .service
        .engine()
        .submit_user_message(&thread_id, "trigger failure")
        .await
        .unwrap();
    let run_id = submitted.run_id;

    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut sse = open_sse(
        &client,
        &server.url(&format!("/v2/threads/{thread_id}/events")),
        None,
        None,
    )
    .await;
    let pending = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        message_refs(frames)
            .iter()
            .any(|frame| frame.json()["seq"] == 1)
            && run_refs(frames).iter().any(|frame| {
                let run = frame.json();
                run["id"] == run_id.as_str() && run["status"] == "pending"
            })
    })
    .await;
    let pending_messages = assert_message_sequence(&message_refs(&pending));
    assert_eq!(pending_messages.len(), 1);
    assert_eq!(pending_messages[0].1["role"], "user");
    assert_eq!(message_text(&pending_messages[0].1), "trigger failure");

    let claimed = app
        .service
        .engine()
        .begin_next_run(&thread_id, "sse-test-lease", 30_000)
        .await
        .unwrap()
        .expect("pending run claimed");
    assert_eq!(claimed.id, run_id);
    let running = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        run_refs(frames).iter().any(|frame| {
            let run = frame.json();
            run["id"] == run_id.as_str() && run["status"] == "running"
        })
    })
    .await;
    assert!(run_refs(&running).iter().any(|frame| {
        let run = frame.json();
        run["id"] == run_id.as_str() && run["status"] == "running" && run["started_at"].is_i64()
    }));

    app.service
        .engine()
        .finish_run(&run_id, RunStatus::Failed, Some("scripted durable failure"))
        .await
        .unwrap();
    let failed_frames = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        run_refs(frames).iter().any(|frame| {
            let run = frame.json();
            run["id"] == run_id.as_str() && run["status"] == "failed"
        })
    })
    .await;
    let failed = run_refs(&failed_frames)
        .iter()
        .map(|frame| frame.json())
        .find(|run| run["id"] == run_id.as_str() && run["status"] == "failed")
        .expect("failed run event");
    assert_eq!(failed["thread_id"], thread_id.as_str());
    assert_eq!(failed["terminal_reason"], "scripted durable failure");
    assert_eq!(failed["cancel_requested"], false);
    assert!(failed["finished_at"].is_i64());
    assert!(!message_refs(&failed_frames)
        .iter()
        .any(|frame| message_text(&frame.json()).contains("gated-release")));

    drop(sse);
    server.stop().await;
}

// ---------------------------------------------------------------------------
// Ephemeral in-flight token/delta streaming over the same SSE endpoint
// ---------------------------------------------------------------------------

/// A controllable Provider-like stream: the test pushes real
/// `AssistantMessageEvent`s while the Run is in flight.
fn live_script() -> (Script, tokio::sync::mpsc::Sender<AssistantMessageEvent>) {
    let (tx, rx) = tokio::sync::mpsc::channel(256);
    (
        Script::Live {
            events: Arc::new(tokio::sync::Mutex::new(rx)),
        },
        tx,
    )
}

fn delta_frames(frames: &[SseFrame]) -> Vec<&SseFrame> {
    frames
        .iter()
        .filter(|frame| frame.event.as_deref() == Some(EVENT_DELTA))
        .collect()
}

fn delta_gap_frames(frames: &[SseFrame]) -> Vec<&SseFrame> {
    frames
        .iter()
        .filter(|frame| frame.event.as_deref() == Some(EVENT_DELTA_GAP))
        .collect()
}

fn has_message(frames: &[SseFrame], role: &str, text: &str) -> bool {
    message_refs(frames).iter().any(|frame| {
        let message = frame.json();
        message["role"] == role && message_text(&message) == text
    })
}

fn has_run(frames: &[SseFrame], run_id: &str, status: &str) -> bool {
    run_refs(frames).iter().any(|frame| {
        let run = frame.json();
        run["id"] == run_id && run["status"] == status
    })
}

#[tokio::test]
async fn sse_streams_ephemeral_deltas_before_committed_message_and_never_replays_them() {
    let (live, tx) = live_script();
    let app = setup_with_sse(
        vec![live],
        None,
        None,
        SseConfig::new(Duration::from_millis(10), Duration::from_secs(5)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-delta-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let submitted = submit_message(&app.router, &thread_id, "hello delta sse").await;
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();

    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let events_url = server.url(&format!("/v2/threads/{thread_id}/events"));
    // Connected while the model is parked waiting for its first provider event.
    let mut sse = open_sse(&client, &events_url, None, None).await;
    let initial = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        has_message(frames, "user", "hello delta sse") && has_run(frames, &run_id, "running")
    })
    .await;
    assert!(delta_frames(&initial).is_empty());
    assert!(message_refs(&initial)
        .iter()
        .all(|frame| frame.json()["role"] != "assistant"));
    let user_seq = message_refs(&initial)
        .iter()
        .find(|frame| frame.json()["role"] == "user")
        .map(|frame| frame.json()["seq"].as_u64().unwrap())
        .expect("initial user message frame");

    // Provider opens the stream, starts a text block and emits its first chunk.
    let partial = base_message(StopReason::Stop);
    tx.send(AssistantMessageEvent::Start {
        partial: partial.clone(),
    })
    .await
    .unwrap();
    tx.send(AssistantMessageEvent::TextStart {
        content_index: 0,
        partial: partial.clone(),
    })
    .await
    .unwrap();
    tx.send(AssistantMessageEvent::TextDelta {
        content_index: 0,
        delta: "Hel".into(),
        partial: partial.clone(),
    })
    .await
    .unwrap();
    let first = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        delta_frames(frames).len() >= 2
    })
    .await;
    let first_deltas = delta_frames(&first);
    assert_eq!(first_deltas.len(), 2);
    for frame in &first_deltas {
        assert_eq!(frame.event.as_deref(), Some(EVENT_DELTA));
        assert!(
            frame.id.is_none(),
            "ephemeral delta events must not set an SSE id: {frame:?}"
        );
    }
    let start_json = first_deltas[0].json();
    assert_eq!(start_json["type"], "delta");
    assert_eq!(start_json["kind"], "text_start");
    assert_eq!(start_json["run_id"], run_id.as_str());
    assert_eq!(start_json["thread_id"], thread_id.as_str());
    assert_eq!(start_json["sequence"], 1);
    assert_eq!(start_json["content_index"], 0);
    assert_eq!(start_json["turn"], 1);
    assert_eq!(start_json["call"], 0);
    assert!(start_json.get("delta").is_none());
    let delta_json = first_deltas[1].json();
    assert_eq!(delta_json["kind"], "text_delta");
    assert_eq!(delta_json["delta"], "Hel");
    assert_eq!(delta_json["sequence"], 2);
    assert!(delta_json.get("content").is_none());
    // Still streaming: no committed assistant message yet.
    assert!(message_refs(&first)
        .iter()
        .all(|frame| frame.json()["role"] != "assistant"));

    // Remaining chunks, block end and the authoritative terminal message.
    for chunk in ["lo ", "world"] {
        tx.send(AssistantMessageEvent::TextDelta {
            content_index: 0,
            delta: chunk.into(),
            partial: partial.clone(),
        })
        .await
        .unwrap();
    }
    let mut with_end = base_message(StopReason::Stop);
    with_end.content.push(ContentBlock::Text {
        text: "Hello world".into(),
    });
    tx.send(AssistantMessageEvent::TextEnd {
        content_index: 0,
        content: "Hello world".into(),
        partial: with_end.clone(),
    })
    .await
    .unwrap();
    tx.send(AssistantMessageEvent::Done {
        reason: DoneReason::Stop,
        message: with_end,
    })
    .await
    .unwrap();
    let tail = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        has_message(frames, "assistant", "Hello world") && has_run(frames, &run_id, "completed")
    })
    .await;
    let tail_deltas = delta_frames(&tail);
    assert_eq!(
        tail_deltas
            .iter()
            .map(|frame| frame.json()["sequence"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![3, 4, 5]
    );
    assert_eq!(tail_deltas[0].json()["kind"], "text_delta");
    assert_eq!(tail_deltas[0].json()["delta"], "lo ");
    assert_eq!(tail_deltas[1].json()["kind"], "text_delta");
    assert_eq!(tail_deltas[1].json()["delta"], "world");
    assert_eq!(tail_deltas[2].json()["kind"], "text_end");
    assert_eq!(tail_deltas[2].json()["content"], "Hello world");
    assert!(tail_deltas[2].json().get("delta").is_none());
    for frame in &tail_deltas {
        assert!(frame.id.is_none());
    }
    let last_delta_index = tail
        .iter()
        .rposition(|frame| frame.event.as_deref() == Some(EVENT_DELTA))
        .expect("a forwarded delta frame");
    let assistant_index = tail
        .iter()
        .position(|frame| {
            frame.event.as_deref() == Some(EVENT_MESSAGE) && frame.json()["role"] == "assistant"
        })
        .expect("committed assistant message frame");
    let completed_index = tail
        .iter()
        .position(|frame| {
            frame.event.as_deref() == Some(EVENT_RUN)
                && frame.json()["id"] == run_id.as_str()
                && frame.json()["status"] == "completed"
        })
        .expect("completed run frame");
    assert!(
        last_delta_index < assistant_index,
        "deltas must be forwarded before the committed assistant message"
    );
    assert!(assistant_index < completed_index);
    let assistant_frames: Vec<&SseFrame> = message_refs(&tail)
        .into_iter()
        .filter(|frame| frame.json()["role"] == "assistant")
        .collect();
    assert_eq!(assistant_frames.len(), 1);
    let assistant_frame = assistant_frames[0];
    let assistant_json = assistant_frame.json();
    assert_eq!(message_text(&assistant_json), "Hello world");
    assert_eq!(assistant_json["status"], "complete");
    let assistant_seq = assistant_json["seq"].as_u64().unwrap();
    assert_eq!(assistant_seq, user_seq + 1);
    assert_eq!(
        assistant_frame.id.as_deref(),
        Some(assistant_seq.to_string().as_str()),
        "only committed messages carry the durable SSE id"
    );

    // Late subscriber: committed history and run snapshot replay, no deltas.
    let mut late = open_sse(&client, &events_url, None, None).await;
    let history = collect_until(&mut late, Duration::from_secs(5), |frames| {
        has_message(frames, "assistant", "Hello world") && has_run(frames, &run_id, "completed")
    })
    .await;
    assert!(
        history.iter().all(|frame| {
            let event = frame.event.as_deref();
            event != Some(EVENT_DELTA) && event != Some(EVENT_DELTA_GAP)
        }),
        "a late subscriber must never receive historical deltas: {history:#?}"
    );
    let ordered = assert_message_sequence(&message_refs(&history));
    assert_eq!(ordered.len(), 2);
    assert_eq!(ordered[0].0, user_seq);
    assert_eq!(ordered[1].0, assistant_seq);
    assert_eq!(ordered[1].1["role"], "assistant");
    assert_eq!(message_text(&ordered[1].1), "Hello world");

    // Browser-style reconnect with Last-Event-ID: only the message after the
    // cursor plus the run snapshot; still no delta/delta_gap replay.
    let mut resumed = open_sse(&client, &events_url, None, Some(&user_seq.to_string())).await;
    let replayed = collect_until(&mut resumed, Duration::from_secs(5), |frames| {
        has_message(frames, "assistant", "Hello world") && has_run(frames, &run_id, "completed")
    })
    .await;
    assert!(replayed.iter().all(|frame| {
        let event = frame.event.as_deref();
        event != Some(EVENT_DELTA) && event != Some(EVENT_DELTA_GAP)
    }));
    let replayed_messages = message_refs(&replayed);
    assert_eq!(replayed_messages.len(), 1);
    let replayed_json = replayed_messages[0].json();
    assert_eq!(replayed_json["seq"], assistant_seq);
    assert_eq!(replayed_json["role"], "assistant");
    assert_eq!(message_text(&replayed_json), "Hello world");
    assert_eq!(
        replayed_messages[0].id.as_deref(),
        Some(assistant_seq.to_string().as_str())
    );
    assert_eq!(
        app.model.calls(),
        1,
        "reconnect must not start another model call"
    );

    drop(sse);
    drop(late);
    drop(resumed);
    drop(tx);
    server.stop().await;
}

#[tokio::test]
async fn sse_slow_and_disconnected_clients_do_not_block_model_completion_or_persistence() {
    const CHUNKS: usize = 3_000;
    let (live, live_tx) = live_script();
    let app = setup_with_sse(
        vec![
            Script::Burst {
                chunks: CHUNKS,
                final_text: "burst final answer",
            },
            live,
        ],
        None,
        None,
        SseConfig::new(Duration::from_millis(10), Duration::from_secs(5)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-slow-agent", None).await;
    let thread_id = create_thread(&app.router, &agent_id, None, None).await;
    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let events_url = server.url(&format!("/v2/threads/{thread_id}/events"));

    // Slow client: connect and read headers, then never poll the body while
    // the model emits far more deltas than the SSE queue and broadcast ring hold.
    let mut slow = open_sse(&client, &events_url, None, None).await;
    let submitted = submit_message(&app.router, &thread_id, "slow client").await;
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();
    // Durable completion must not wait for the slow SSE consumer.
    let completed = wait_for_status(&app.router, &run_id, "completed").await;
    assert_eq!(completed["status"], "completed");
    let (status, messages) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/messages"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        texts(&messages),
        vec!["slow client".to_owned(), "burst final answer".to_owned()]
    );
    let log = std::fs::read_to_string(app.service.engine().test_thread_path(&thread_id)).unwrap();
    assert!(
        !log.contains("draft burst text"),
        "staged draft deltas must never reach the durable Thread JSONL"
    );
    // Once the slow client resumes reading it still gets the committed truth.
    let slow_frames = collect_until(&mut slow, Duration::from_secs(10), |frames| {
        has_message(frames, "assistant", "burst final answer")
            && has_run(frames, &run_id, "completed")
    })
    .await;
    let slow_deltas = delta_frames(&slow_frames);
    assert!(slow_deltas.len() <= CHUNKS + 2);
    for frame in &slow_deltas {
        assert!(frame.id.is_none(), "ephemeral delta carried an SSE id");
        assert_eq!(frame.json()["type"], "delta");
    }
    for frame in delta_gap_frames(&slow_frames) {
        assert!(frame.id.is_none(), "delta_gap carried an SSE id");
        assert_eq!(frame.json()["type"], "delta_gap");
        assert_eq!(frame.json()["thread_id"], thread_id.as_str());
    }
    let slow_assistant: Vec<&SseFrame> = message_refs(&slow_frames)
        .into_iter()
        .filter(|frame| frame.json()["role"] == "assistant")
        .collect();
    assert_eq!(slow_assistant.len(), 1);
    assert_eq!(
        message_text(&slow_assistant[0].json()),
        "burst final answer"
    );
    assert!(slow_assistant[0].id.is_some());
    drop(slow);

    // Disconnected client: connect, observe the running Run, drop the response
    // body, then let the provider finish the stream. The Run must still commit.
    let second = submit_message(&app.router, &thread_id, "disconnect client").await;
    let run_id_2 = second["run_id"].as_str().unwrap().to_owned();
    let mut doomed = open_sse(&client, &events_url, None, None).await;
    let before_drop = collect_until(&mut doomed, Duration::from_secs(5), |frames| {
        has_message(frames, "user", "disconnect client") && has_run(frames, &run_id_2, "running")
    })
    .await;
    assert!(delta_frames(&before_drop).is_empty());
    drop(doomed);
    let partial = base_message(StopReason::Stop);
    live_tx
        .send(AssistantMessageEvent::Start {
            partial: partial.clone(),
        })
        .await
        .unwrap();
    live_tx
        .send(AssistantMessageEvent::TextStart {
            content_index: 0,
            partial: partial.clone(),
        })
        .await
        .unwrap();
    for chunk in ["DRAFT-DISCONNECTED ", "client"] {
        live_tx
            .send(AssistantMessageEvent::TextDelta {
                content_index: 0,
                delta: chunk.into(),
                partial: partial.clone(),
            })
            .await
            .unwrap();
    }
    let mut second_end = base_message(StopReason::Stop);
    second_end.content.push(ContentBlock::Text {
        text: "second final answer".into(),
    });
    live_tx
        .send(AssistantMessageEvent::TextEnd {
            content_index: 0,
            content: "DRAFT-DISCONNECTED client".into(),
            partial: partial.clone(),
        })
        .await
        .unwrap();
    live_tx
        .send(AssistantMessageEvent::Done {
            reason: DoneReason::Stop,
            message: second_end,
        })
        .await
        .unwrap();
    let completed_2 = wait_for_status(&app.router, &run_id_2, "completed").await;
    assert_eq!(completed_2["status"], "completed");
    let (status, messages) = request(
        &app.router,
        Method::GET,
        &format!("/v2/threads/{thread_id}/messages"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        texts(&messages),
        vec![
            "slow client".to_owned(),
            "burst final answer".to_owned(),
            "disconnect client".to_owned(),
            "second final answer".to_owned(),
        ]
    );
    let log = std::fs::read_to_string(app.service.engine().test_thread_path(&thread_id)).unwrap();
    assert!(!log.contains("DRAFT-DISCONNECTED"));

    // A fresh connection after both Runs replays only committed state.
    let mut late = open_sse(&client, &events_url, None, None).await;
    let history = collect_until(&mut late, Duration::from_secs(5), |frames| {
        has_message(frames, "assistant", "second final answer")
            && has_run(frames, &run_id_2, "completed")
    })
    .await;
    assert!(history.iter().all(|frame| {
        let event = frame.event.as_deref();
        event != Some(EVENT_DELTA) && event != Some(EVENT_DELTA_GAP)
    }));
    let ordered = assert_message_sequence(&message_refs(&history));
    assert_eq!(
        ordered
            .iter()
            .map(|(_, message)| message["role"].clone())
            .collect::<Vec<_>>(),
        vec![
            json!("user"),
            json!("assistant"),
            json!("user"),
            json!("assistant")
        ]
    );
    assert_eq!(message_text(&ordered[1].1), "burst final answer");
    assert_eq!(message_text(&ordered[3].1), "second final answer");

    drop(late);
    drop(live_tx);
    wait_for_active_streams(&app.service, 0).await;
    server.stop().await;
}

#[tokio::test]
async fn sse_unauthorized_stays_json_401_while_authorized_stream_receives_deltas() {
    let (live, tx) = live_script();
    let app = setup_with_sse(
        vec![live],
        None,
        Some(BEARER),
        SseConfig::new(Duration::from_millis(10), Duration::from_secs(5)),
    )
    .await;
    let agent_id = create_agent(&app.router, "sse-delta-auth-agent", Some(BEARER)).await;
    let thread_id = create_thread(&app.router, &agent_id, None, Some(BEARER)).await;
    let server = LiveServer::start(app.router.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let events_url = server.url(&format!("/v2/threads/{thread_id}/events"));
    let submitted: Value = client
        .post(server.url(&format!("/v2/threads/{thread_id}/messages")))
        .bearer_auth(BEARER)
        .json(&json!({ "text": "authorized streaming" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let run_id = submitted["run_id"].as_str().unwrap().to_owned();

    // The provider stream is live while unauthorized clients try to subscribe.
    let partial = base_message(StopReason::Stop);
    tx.send(AssistantMessageEvent::Start {
        partial: partial.clone(),
    })
    .await
    .unwrap();
    tx.send(AssistantMessageEvent::TextStart {
        content_index: 0,
        partial: partial.clone(),
    })
    .await
    .unwrap();
    for token in [None, Some("wrong-token")] {
        let mut request = client.get(&events_url);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = tokio::time::timeout(Duration::from_secs(3), request.send())
            .await
            .expect("unauthorized SSE request hung")
            .unwrap();
        assert_eq!(response.status().as_u16(), 401);
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        assert!(
            content_type.starts_with("application/json"),
            "401 must be JSON, not an upgraded stream: {content_type}"
        );
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["error"]["code"], "unauthorized");
    }
    assert_eq!(
        app.service.active_event_streams(),
        0,
        "rejected requests must not open an event stream"
    );

    // Authorized subscriber connects while the stream is still in flight.
    let mut sse = open_sse(&client, &events_url, Some(BEARER), None).await;
    tx.send(AssistantMessageEvent::TextDelta {
        content_index: 0,
        delta: "AUTH-LIVE ".into(),
        partial: partial.clone(),
    })
    .await
    .unwrap();
    tx.send(AssistantMessageEvent::TextDelta {
        content_index: 0,
        delta: "draft".into(),
        partial: partial.clone(),
    })
    .await
    .unwrap();
    let mut end = base_message(StopReason::Stop);
    end.content.push(ContentBlock::Text {
        text: "authorized final answer".into(),
    });
    tx.send(AssistantMessageEvent::TextEnd {
        content_index: 0,
        content: "AUTH-LIVE draft".into(),
        partial: partial.clone(),
    })
    .await
    .unwrap();
    tx.send(AssistantMessageEvent::Done {
        reason: DoneReason::Stop,
        message: end,
    })
    .await
    .unwrap();
    let frames = collect_until(&mut sse, Duration::from_secs(5), |frames| {
        has_message(frames, "assistant", "authorized final answer")
            && has_run(frames, &run_id, "completed")
    })
    .await;
    let deltas = delta_frames(&frames);
    assert_eq!(
        deltas
            .iter()
            .filter(|frame| frame.json()["kind"] == "text_delta")
            .map(|frame| frame.json()["delta"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>(),
        vec!["AUTH-LIVE ".to_owned(), "draft".to_owned()]
    );
    for frame in &deltas {
        assert!(frame.id.is_none());
        assert_eq!(frame.json()["type"], "delta");
        assert_eq!(frame.json()["run_id"], run_id.as_str());
        assert_eq!(frame.json()["thread_id"], thread_id.as_str());
    }
    let last_delta_index = frames
        .iter()
        .rposition(|frame| frame.event.as_deref() == Some(EVENT_DELTA))
        .unwrap();
    let assistant_index = frames
        .iter()
        .position(|frame| {
            frame.event.as_deref() == Some(EVENT_MESSAGE) && frame.json()["role"] == "assistant"
        })
        .expect("committed assistant frame");
    assert!(last_delta_index < assistant_index);
    let committed = frames[assistant_index].json();
    assert_eq!(message_text(&committed), "authorized final answer");
    assert!(!frames[assistant_index]
        .data
        .as_deref()
        .unwrap()
        .contains("AUTH-LIVE"));
    let log = std::fs::read_to_string(app.service.engine().test_thread_path(&thread_id)).unwrap();
    assert!(!log.contains("AUTH-LIVE"));
    assert_eq!(app.model.calls(), 1);

    drop(sse);
    drop(tx);
    server.stop().await;
}

async fn send_reserve_budget(
    app: &Router,
    body: &Value,
    keys: &[&str],
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/v2/budgets/reservations");
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    for key in keys {
        builder = builder.header("idempotency-key", *key);
    }
    let request = builder
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({"non_json_body": String::from_utf8_lossy(&bytes)}));
    (status, value)
}

#[tokio::test]
async fn budget_reservation_creation_idempotency_auth_replay_and_ledger_contract() {
    const TOKEN: &str = "budget-reserve-token";
    let app = setup(Vec::new(), None, Some(TOKEN)).await;
    let engine = app.service.engine();
    let agent = engine
        .create_agent("budget-idempotency-http")
        .await
        .unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let submitted = engine
        .submit_user_message(&thread.id, "hold this charge")
        .await
        .unwrap();
    engine
        .begin_next_run(&thread.id, "budget-http-test", 30_000)
        .await
        .unwrap()
        .unwrap();
    let run_id = submitted.run_id;
    let valid = json!({
        "run_id": run_id,
        "pricing_version": "pricing-v1",
        "reserved_micros": 60,
        "budget_limit_micros": 100
    });
    let outstanding = |reserved: i64, settled: i64| json!({"reserved_micros": reserved, "settled_micros": settled});

    // Header validation is a 400 before the Engine is called and never reserves.
    let too_long = "k".repeat(257);
    for keys in [
        vec![],
        vec![""],
        vec!["duplicate", "duplicate"],
        vec![too_long.as_str()],
    ] {
        let (status, body) = send_reserve_budget(&app.router, &valid, &keys, Some(TOKEN)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"]["code"], "invalid_idempotency_key", "{body}");
        assert_eq!(engine.budget_outstanding().await.unwrap(), (0, 0));
    }

    // Authentication rejects before any state change; invalid/missing JSON is 400.
    for token in [None, Some("wrong-bearer")] {
        let (status, body) = send_reserve_budget(&app.router, &valid, &["auth-check"], token).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["error"]["code"], "unauthorized");
        assert_eq!(engine.budget_outstanding().await.unwrap(), (0, 0));
    }
    let missing_limit =
        json!({"run_id": run_id, "pricing_version": "pricing-v1", "reserved_micros": 60});
    let (status, body) =
        send_reserve_budget(&app.router, &missing_limit, &["missing-limit"], Some(TOKEN)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], "invalid_json");
    assert_eq!(engine.budget_outstanding().await.unwrap(), (0, 0));

    // First request creates a durable reservation; identical retry is 200 and byte-equivalent.
    let key = "http-reserve-1";
    let (status, first) = send_reserve_budget(&app.router, &valid, &[key], Some(TOKEN)).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    assert!(first["id"].as_str().unwrap().starts_with("budget-idem-v1:"));
    assert_eq!(first["run_id"], run_id);
    assert!(first["attempt_id"].is_null());
    assert_eq!(first["category"], "model");
    assert_eq!(first["pricing_version"], "pricing-v1");
    assert_eq!(first["reserved_micros"], 60);
    assert!(first["settled_micros"].is_null());
    assert_eq!(first["state"], "reserved");
    assert!(first["created_at"].is_i64() && first["updated_at"].is_i64());
    let (status, replay) = send_reserve_budget(&app.router, &valid, &[key], Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay, first);
    let (status, snapshot) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/outstanding",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(snapshot, outstanding(60, 0));

    // Reusing the key for another identity is a safe 409; tightening the cap does not invalidate replay.
    for changed in [
        json!({"run_id": run_id, "pricing_version": "pricing-v1", "reserved_micros": 61, "budget_limit_micros": 100}),
        json!({"run_id": run_id, "attempt_id": "other-attempt", "pricing_version": "pricing-v1", "reserved_micros": 60, "budget_limit_micros": 100}),
        json!({"run_id": run_id, "pricing_version": "pricing-v2", "reserved_micros": 60, "budget_limit_micros": 100}),
    ] {
        let (status, body) = send_reserve_budget(&app.router, &changed, &[key], Some(TOKEN)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"]["code"], "conflict");
        assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 0));
    }
    let mut tightened = valid.clone();
    tightened["budget_limit_micros"] = json!(50);
    let (status, replay) = send_reserve_budget(&app.router, &tightened, &[key], Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay, first);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 0));

    // A retry after settlement returns the original id in its current durable state.
    let id = first["id"].as_str().unwrap();
    let settle_uri = format!("/v2/budgets/reservations/{id}/settle");
    let (status, settled) = request(
        &app.router,
        Method::POST,
        &settle_uri,
        Some(json!({"actual_micros": 35})),
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{settled}");
    assert_eq!(settled["state"], "settled");
    assert_eq!(settled["settled_micros"], 35);
    let (status, replay) = send_reserve_budget(&app.router, &valid, &[key], Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay, settled);
    let (status, snapshot) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/outstanding",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(snapshot, outstanding(0, 35));

    // A distinct key creates a distinct hold; release is observed by later replay under that key.
    let mut second_body = valid.clone();
    second_body["reserved_micros"] = json!(30);
    let (status, second) =
        send_reserve_budget(&app.router, &second_body, &["http-reserve-2"], Some(TOKEN)).await;
    assert_eq!(status, StatusCode::CREATED, "{second}");
    assert_ne!(second["id"], first["id"]);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (30, 35));
    let second_id = second["id"].as_str().unwrap();
    let release_uri = format!("/v2/budgets/reservations/{second_id}/release");
    let (status, released) =
        request(&app.router, Method::POST, &release_uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{released}");
    assert_eq!(released["state"], "released");
    assert!(released["settled_micros"].is_null());
    let (status, replay) =
        send_reserve_budget(&app.router, &second_body, &["http-reserve-2"], Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay, released);
    assert_eq!(engine.budget_outstanding().await.unwrap(), (0, 35));

    // Negative amounts, unknown runs and refused caps never create a hold or consume the key.
    let negative = json!({"run_id": run_id, "pricing_version": "pricing-v1", "reserved_micros": -1, "budget_limit_micros": 100});
    let (status, body) =
        send_reserve_budget(&app.router, &negative, &["negative-amount"], Some(TOKEN)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let unknown_run = json!({"run_id": "unknown-run", "pricing_version": "pricing-v1", "reserved_micros": 1, "budget_limit_micros": 100});
    let (status, body) =
        send_reserve_budget(&app.router, &unknown_run, &["unknown-run-key"], Some(TOKEN)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["code"], "not_found");
    let mut cap_retry = valid.clone();
    cap_retry["reserved_micros"] = json!(80);
    let (status, body) = send_reserve_budget(
        &app.router,
        &cap_retry,
        &["retry-after-rejection"],
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], "conflict");
    assert_eq!(engine.budget_outstanding().await.unwrap(), (0, 35));
    cap_retry["reserved_micros"] = json!(60);
    let (status, created) = send_reserve_budget(
        &app.router,
        &cap_retry,
        &["retry-after-rejection"],
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["state"], "reserved");
    assert_eq!(engine.budget_outstanding().await.unwrap(), (60, 35));

    // A closed Engine pool maps to the generic internal error without leaking details.
    engine.close().await;
    let (status, body) =
        send_reserve_budget(&app.router, &valid, &["closed-pool"], Some(TOKEN)).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(body["error"]["code"], "internal_error");
    assert_eq!(body["error"]["message"], "internal engine error");
}

#[tokio::test]
async fn budget_reservation_lookup_is_authenticated_readonly_and_reflects_current_state() {
    const TOKEN: &str = "budget-lookup-token";
    let app = setup(Vec::new(), None, Some(TOKEN)).await;
    let engine = app.service.engine();
    let agent = engine.create_agent("budget-lookup-test").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let submitted = engine
        .submit_user_message(&thread.id, "inspect my holds")
        .await
        .unwrap();
    engine
        .begin_next_run(&thread.id, "budget-lookup-test", 30_000)
        .await
        .unwrap()
        .unwrap();
    let reserved = engine
        .reserve_budget(&submitted.run_id, None, "pricing-v1", 60, 200)
        .await
        .unwrap();
    let other = engine
        .reserve_budget(&submitted.run_id, None, "pricing-v2", 30, 200)
        .await
        .unwrap();
    let reserved_uri = format!("/v2/budgets/reservations/{}", reserved.id);

    for token in [None, Some("wrong-budget-token")] {
        let (status, body) = request(&app.router, Method::GET, &reserved_uri, None, token).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["error"]["code"], "unauthorized");
    }

    let expected_reserved =
        serde_json::to_value(BudgetReservationDto::from(reserved.clone())).unwrap();
    let (status, first) = request(&app.router, Method::GET, &reserved_uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first, expected_reserved);
    assert_eq!(first["state"], "reserved");
    assert_eq!(first["reserved_micros"], 60);
    assert!(first["settled_micros"].is_null());
    let (status, repeated) =
        request(&app.router, Method::GET, &reserved_uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{repeated}");
    assert_eq!(
        repeated, first,
        "GET must not change the stored representation"
    );
    assert_eq!(
        engine.get_budget_reservation(&reserved.id).await.unwrap(),
        reserved
    );

    let settled = engine.settle_budget(&reserved.id, 35).await.unwrap();
    let expected_settled =
        serde_json::to_value(BudgetReservationDto::from(settled.clone())).unwrap();
    let (status, after_settle) =
        request(&app.router, Method::GET, &reserved_uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{after_settle}");
    assert_eq!(after_settle, expected_settled);
    assert_eq!(after_settle["state"], "settled");
    assert_eq!(after_settle["settled_micros"], 35);
    assert_eq!(after_settle["updated_at"], settled.updated_at);

    let other_uri = format!("/v2/budgets/reservations/{}", other.id);
    let (status, before_release) =
        request(&app.router, Method::GET, &other_uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{before_release}");
    assert_eq!(before_release["state"], "reserved");
    let released = engine.release_budget(&other.id).await.unwrap();
    let expected_released =
        serde_json::to_value(BudgetReservationDto::from(released.clone())).unwrap();
    let (status, after_release) =
        request(&app.router, Method::GET, &other_uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{after_release}");
    assert_eq!(after_release, expected_released);
    assert_eq!(after_release["state"], "released");
    assert!(after_release["settled_micros"].is_null());
    assert_eq!(
        engine.get_budget_reservation(&other.id).await.unwrap(),
        released
    );

    let (status, missing) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/reservations/missing-budget-hold",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
    assert_eq!(missing["error"]["code"], "not_found");
    assert_eq!(
        engine.get_budget_reservation(&reserved.id).await.unwrap(),
        settled
    );
    assert_eq!(
        engine.get_budget_reservation(&other.id).await.unwrap(),
        released
    );

    engine.close().await;
    let (status, closed) =
        request(&app.router, Method::GET, &reserved_uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{closed}");
    assert_eq!(closed["error"]["code"], "internal_error");
    assert_eq!(closed["error"]["message"], "internal engine error");
}

#[tokio::test]
async fn budget_reservation_list_is_authenticated_paginated_filterable_and_read_only() {
    const TOKEN: &str = "budget-list-token";
    let app = setup(Vec::new(), None, Some(TOKEN)).await;
    let engine = app.service.engine();
    let mut runs = Vec::new();
    for name in ["budget-list-a", "budget-list-b"] {
        let agent = engine.create_agent(name).await.unwrap();
        let thread = engine.create_thread(&agent.id, None).await.unwrap();
        let submitted = engine
            .submit_user_message(&thread.id, "list these holds")
            .await
            .unwrap();
        engine
            .begin_next_run(&thread.id, "budget-list-http", 30_000)
            .await
            .unwrap()
            .unwrap();
        runs.push(submitted.run_id);
    }
    let mut expected = Vec::new();
    for (run, amount) in [(&runs[0], 60), (&runs[0], 10), (&runs[1], 20)] {
        expected.push(
            engine
                .reserve_budget(run, None, "pricing-v1", amount, 1_000)
                .await
                .unwrap(),
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    expected.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
    let as_json = |row: &personal_agent_engine::BudgetReservation| {
        serde_json::to_value(BudgetReservationDto::from(row.clone())).unwrap()
    };

    for token in [None, Some("wrong-token")] {
        let (status, body) = request(
            &app.router,
            Method::GET,
            "/v2/budgets/reservations",
            None,
            token,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["error"]["code"], "unauthorized");
    }

    let (status, body) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/reservations?limit=2",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["run_id"].is_null());
    assert!(body["state"].is_null());
    assert_eq!(body["has_more"], true);
    assert_eq!(
        body["reservations"],
        json!([as_json(&expected[0]), as_json(&expected[1])])
    );
    let first_cursor = body["next_cursor"].as_str().unwrap().to_owned();
    let second_uri = format!("/v2/budgets/reservations?limit=2&cursor={first_cursor}");
    let (status, second) = request(&app.router, Method::GET, &second_uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["has_more"], false);
    assert!(second["next_cursor"].is_null());
    assert_eq!(second["reservations"], json!([as_json(&expected[2])]));
    assert_ne!(
        second["reservations"][0]["id"],
        body["reservations"][0]["id"]
    );
    assert_ne!(
        second["reservations"][0]["id"],
        body["reservations"][1]["id"]
    );

    let (status, by_run) = request(
        &app.router,
        Method::GET,
        &format!("/v2/budgets/reservations?run_id={}", runs[0]),
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{by_run}");
    assert_eq!(by_run["run_id"], runs[0]);
    assert!(by_run["state"].is_null());
    assert_eq!(by_run["has_more"], false);
    assert_eq!(
        by_run["reservations"],
        json!([as_json(&expected[0]), as_json(&expected[1])])
    );

    let settled = engine.settle_budget(&expected[0].id, 35).await.unwrap();
    let released = engine.release_budget(&expected[1].id).await.unwrap();
    for (state, wanted) in [
        ("reserved", as_json(&expected[2])),
        ("settled", as_json(&settled)),
        ("released", as_json(&released)),
    ] {
        let (status, filtered) = request(
            &app.router,
            Method::GET,
            &format!("/v2/budgets/reservations?state={state}"),
            None,
            Some(TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{filtered}");
        assert_eq!(filtered["state"], state);
        assert_eq!(filtered["has_more"], false);
        assert_eq!(filtered["reservations"], json!([wanted]));
        assert_eq!(filtered["reservations"][0]["state"], state);
    }
    assert_eq!(settled.settled_micros, Some(35));
    assert_eq!(released.settled_micros, None);
    let (status, combined) = request(
        &app.router,
        Method::GET,
        &format!("/v2/budgets/reservations?run_id={}&state=released", runs[0]),
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{combined}");
    assert_eq!(combined["reservations"], json!([as_json(&released)]));
    assert_eq!(combined["has_more"], false);
    for stored in [&expected[2], &settled, &released] {
        assert_eq!(
            engine.get_budget_reservation(&stored.id).await.unwrap(),
            *stored
        );
    }

    for suffix in [
        "state=pending",
        "run_id=",
        "limit=0",
        "limit=201",
        "limit=not-a-number",
        "cursor=not-a-cursor",
    ] {
        let (status, bad) = request(
            &app.router,
            Method::GET,
            &format!("/v2/budgets/reservations?{suffix}"),
            None,
            Some(TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{suffix}: {bad}");
        assert_eq!(bad["error"]["code"], "invalid_query", "{suffix}: {bad}");
    }
    let (status, unknown) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/reservations?run_id=missing-run",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{unknown}");
    assert_eq!(unknown["error"]["code"], "not_found");

    engine.close().await;
    let (status, closed) = request(
        &app.router,
        Method::GET,
        "/v2/budgets/reservations",
        None,
        Some(TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{closed}");
    assert_eq!(closed["error"]["code"], "internal_error");
    assert_eq!(closed["error"]["message"], "internal engine error");
}

#[tokio::test]
async fn message_search_is_authenticated_owner_scoped_bounded_and_read_only() {
    const TOKEN: &str = "message-search-token";
    let app = setup(Vec::new(), None, Some(TOKEN)).await;
    let engine = app.service.engine();
    let alpha = engine.create_agent("search-http-alpha").await.unwrap();
    let beta = engine.create_agent("search-http-beta").await.unwrap();
    let t1 = engine.create_thread(&alpha.id, None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    let t2 = engine.create_thread(&alpha.id, None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    let beta_thread = engine.create_thread(&beta.id, None).await.unwrap();
    let greeting = engine
        .append_message(&t1.id, MessageDraft::user("Hello WORLD greeting"))
        .await
        .unwrap();
    let rich = engine
        .append_message(
            &t1.id,
            MessageDraft::assistant(
                "run-search-http",
                vec![
                    ContentPart::Text {
                        text: "Alpha RUST 搜索结果：你好，世界".into(),
                    },
                    ContentPart::Thinking {
                        text: "thinking-token secret thought".into(),
                        signature: None,
                        redacted: None,
                    },
                    ContentPart::ToolCall {
                        id: "call-http".into(),
                        name: "local_shell".into(),
                        arguments: json!({"cmd": "secret-command", "hidden": "hidden-json"}),
                    },
                    ContentPart::ToolResult {
                        tool_call_id: "call-http".into(),
                        tool_name: "local_shell".into(),
                        content: vec![ContentPart::Text {
                            text: "工具输出：ÜBER Straße 搜索".into(),
                        }],
                        is_error: false,
                        outcome: None,
                        details: Some(json!({"secret": "secret"})),
                    },
                    ContentPart::Json {
                        value: json!({"hidden": "hidden-json"}),
                    },
                ],
                EntryStatus::Complete,
            ),
        )
        .await
        .unwrap();
    let second = engine
        .append_message(&t2.id, MessageDraft::user("Second thread RUST note"))
        .await
        .unwrap();
    let beta_entry = engine
        .append_message(&beta_thread.id, MessageDraft::user("Beta shared marker"))
        .await
        .unwrap();
    for index in 0..22 {
        engine
            .append_message(
                &t2.id,
                MessageDraft::user(format!("bulkterm entry {index}")),
            )
            .await
            .unwrap();
    }
    let t1_before = engine.read_thread_messages(&t1.id).await.unwrap();
    let t2_before = engine.read_thread_messages(&t2.id).await.unwrap();

    for token in [None, Some("wrong-token")] {
        let uri = format!("/v2/search/messages?owner_agent_id={}&q=RUST", alpha.id);
        let (status, body) = request(&app.router, Method::GET, &uri, None, token).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["error"]["code"], "unauthorized");
    }

    let uri = format!("/v2/search/messages?owner_agent_id={}&q=RUST", alpha.id);
    let (status, body) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["owner_agent_id"], alpha.id);
    assert_eq!(body["query"], "RUST");
    assert_eq!(body["has_more"], false);
    assert_eq!(body["messages"].as_array().unwrap().len(), 2);
    let hit = &body["messages"][0];
    assert_eq!(hit["thread_id"], t1.id);
    assert_eq!(hit["owner_agent_id"], alpha.id);
    assert_eq!(hit["entry_id"], rich.id);
    assert_eq!(hit["seq"], rich.seq);
    assert_eq!(hit["timestamp"], rich.timestamp);
    assert_eq!(hit["role"], "assistant");
    assert_eq!(hit["run_id"], "run-search-http");
    let snippet = hit["snippet"].as_str().unwrap();
    assert!(snippet.contains("Alpha RUST"), "{snippet}");
    assert!(snippet.contains("ÜBER Straße"), "{snippet}");
    assert_eq!(body["messages"][1]["entry_id"], second.id);
    assert_eq!(body["messages"][1]["thread_id"], t2.id);
    assert_eq!(body["messages"][1]["role"], "user");
    assert!(body["messages"][1]["run_id"].is_null());

    let uri = format!("/v2/search/messages?owner_agent_id={}&q=world", alpha.id);
    let (status, lowercase) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{lowercase}");
    assert_eq!(lowercase["messages"].as_array().unwrap().len(), 1);
    assert_eq!(lowercase["messages"][0]["entry_id"], greeting.id);
    assert_eq!(lowercase["messages"][0]["role"], "user");
    assert!(lowercase["messages"][0]["run_id"].is_null());
    assert!(lowercase["messages"][0]["snippet"]
        .as_str()
        .unwrap()
        .contains("Hello WORLD"));

    // Trimmed Unicode query terms are case-insensitive and ANDed across the
    // visible text blocks of one message.
    let uri = format!(
        "/v2/search/messages?owner_agent_id={}&q=%20%C3%BCber%20%E6%90%9C%E7%B4%A2%20",
        alpha.id
    );
    let (status, unicode) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{unicode}");
    assert_eq!(unicode["query"], "über 搜索");
    assert_eq!(unicode["has_more"], false);
    assert_eq!(unicode["messages"].as_array().unwrap().len(), 1);
    assert_eq!(unicode["messages"][0]["entry_id"], rich.id);
    assert!(unicode["messages"][0]["snippet"]
        .as_str()
        .unwrap()
        .contains("ÜBER"));

    // Hidden thinking, tool-call arguments, structured JSON and metadata are
    // not searched and never appear in a snippet.
    for hidden in ["secret", "thinking-token", "local_shell", "hidden-json"] {
        let uri = format!("/v2/search/messages?owner_agent_id={}&q={hidden}", alpha.id);
        let (status, body) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(
            body["messages"].as_array().unwrap().is_empty(),
            "{hidden}: {body}"
        );
    }

    // Owner scope is enforced before files are scanned; beta's matching text
    // is invisible to alpha and vice versa.
    let uri = format!(
        "/v2/search/messages?owner_agent_id={}&q=shared%20beta",
        alpha.id
    );
    let (status, scoped) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{scoped}");
    assert!(scoped["messages"].as_array().unwrap().is_empty());
    let uri = format!(
        "/v2/search/messages?owner_agent_id={}&q=shared%20beta",
        beta.id
    );
    let (status, scoped) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{scoped}");
    assert_eq!(scoped["messages"].as_array().unwrap().len(), 1);
    assert_eq!(scoped["messages"][0]["entry_id"], beta_entry.id);
    assert_eq!(scoped["messages"][0]["thread_id"], beta_thread.id);

    // Default limit is 20, explicit limits are capped at 100, and has_more
    // reports additional hits beyond the retained result set.
    let uri = format!("/v2/search/messages?owner_agent_id={}&q=bulkterm", alpha.id);
    let (status, body) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["messages"].as_array().unwrap().len(), 20);
    assert_eq!(body["has_more"], true);
    let bulk_cursor = body["next_cursor"].as_str().unwrap().to_owned();
    let uri = format!(
        "/v2/search/messages?owner_agent_id={}&q=bulkterm&cursor={bulk_cursor}",
        alpha.id
    );
    let (status, second_bulk) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{second_bulk}");
    assert_eq!(second_bulk["messages"].as_array().unwrap().len(), 2);
    assert_eq!(second_bulk["has_more"], false);
    assert!(second_bulk["next_cursor"].is_null());
    let first_ids = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["entry_id"].as_str().unwrap())
        .collect::<Vec<_>>();
    for hit in second_bulk["messages"].as_array().unwrap() {
        assert!(!first_ids.contains(&hit["entry_id"].as_str().unwrap()));
    }
    let uri = format!(
        "/v2/search/messages?owner_agent_id={}&q=bulkterm&limit=100",
        alpha.id
    );
    let (status, body) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["messages"].as_array().unwrap().len(), 22);
    assert_eq!(body["has_more"], false);
    assert!(body["next_cursor"].is_null());
    let uri = format!(
        "/v2/search/messages?owner_agent_id={}&q=rust&limit=1",
        alpha.id
    );
    let (status, body) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["messages"].as_array().unwrap().len(), 1);
    assert_eq!(body["messages"][0]["entry_id"], rich.id);
    assert_eq!(body["has_more"], true);
    let rust_cursor = body["next_cursor"].as_str().unwrap().to_owned();
    let uri = format!(
        "/v2/search/messages?owner_agent_id={}&q=rust&limit=1&cursor={rust_cursor}",
        alpha.id
    );
    let (status, second_rust) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "{second_rust}");
    assert_eq!(second_rust["messages"].as_array().unwrap().len(), 1);
    assert_ne!(second_rust["messages"][0]["entry_id"], rich.id);
    assert_eq!(second_rust["has_more"], false);
    assert!(second_rust["next_cursor"].is_null());

    for (uri, expected) in [
        (
            "/v2/search/messages?q=rust".to_string(),
            "owner_agent_id query parameter is required",
        ),
        (
            "/v2/search/messages?owner_agent_id=&q=rust".to_string(),
            "owner_agent_id query parameter is required",
        ),
        (
            format!("/v2/search/messages?owner_agent_id={}&q=", alpha.id),
            "q query parameter is required",
        ),
        (
            format!("/v2/search/messages?owner_agent_id={}&q=%20%20", alpha.id),
            "q query parameter is required",
        ),
        (
            format!(
                "/v2/search/messages?owner_agent_id={}&q=rust&limit=0",
                alpha.id
            ),
            "limit must be between 1 and 100",
        ),
        (
            format!(
                "/v2/search/messages?owner_agent_id={}&q=rust&limit=101",
                alpha.id
            ),
            "limit must be between 1 and 100",
        ),
        (
            format!(
                "/v2/search/messages?owner_agent_id={}&q=rust&limit=x",
                alpha.id
            ),
            "limit must be a decimal integer between 1 and 100",
        ),
        (
            format!(
                "/v2/search/messages?owner_agent_id={}&q=rust&limit=",
                alpha.id
            ),
            "limit must be a decimal integer between 1 and 100",
        ),
        (
            format!(
                "/v2/search/messages?owner_agent_id={}&q=rust&cursor=",
                alpha.id
            ),
            "cursor is not a valid pagination cursor",
        ),
        (
            format!(
                "/v2/search/messages?owner_agent_id={}&q=rust&cursor=zz",
                alpha.id
            ),
            "cursor is not a valid pagination cursor",
        ),
        (
            format!(
                "/v2/search/messages?owner_agent_id={}&q=rust&cursor=00",
                alpha.id
            ),
            "cursor is not a valid pagination cursor",
        ),
    ] {
        let (status, body) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert_eq!(body["error"]["code"], "invalid_query", "{uri}: {body}");
        assert_eq!(body["error"]["message"], expected, "{uri}: {body}");
    }
    let uri = "/v2/search/messages?owner_agent_id=missing-owner&q=rust";
    let (status, unknown) = request(&app.router, Method::GET, uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{unknown}");
    assert_eq!(unknown["error"]["code"], "not_found");

    // Repeated searches and validation failures are read-only observations.
    assert_eq!(
        engine.read_thread_messages(&t1.id).await.unwrap(),
        t1_before
    );
    assert_eq!(
        engine.read_thread_messages(&t2.id).await.unwrap(),
        t2_before
    );
    engine.close().await;
    let uri = format!("/v2/search/messages?owner_agent_id={}&q=rust", alpha.id);
    let (status, closed) = request(&app.router, Method::GET, &uri, None, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{closed}");
    assert_eq!(closed["error"]["code"], "internal_error");
    assert_eq!(closed["error"]["message"], "internal engine error");
}
