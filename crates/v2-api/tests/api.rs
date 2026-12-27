//! Integration tests for the V2 HTTP service: in-process axum/tower oneshot
//! requests plus one real ephemeral-port listener test. All engines use fresh
//! temp dirs; all model clients are scripted fakes (no network, no real keys).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use futures::StreamExt;
use personal_agent_agent_loop::{
    CancelToken, ModelClient, ModelError, ModelIdentity, ModelRequest, ToolInvocation,
};
use personal_agent_engine::{
    ApprovalRequirement, Engine, EngineOptions, Run, ToolBackend, ToolExecutionResult,
};
use personal_agent_pi_ai::{
    now_millis, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock,
    DoneReason, ErrorReason, MemoryEnv, StopReason, ToolDefinition, Usage,
};
use personal_agent_v2_api::{
    build_provider_with_env, router, serve_with_shutdown, ProviderSettings, V2Config,
    V2ServerConfig, V2Service, DEFAULT_BIND,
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
    /// Parks inside `ModelClient::stream` until `release` is notified. The
    /// driver's cancellation token drops the pending future when cancelled.
    Gated {
        entered: Arc<Notify>,
        release: Arc<Notify>,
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
    router: Router,
}

async fn setup(
    scripts: Vec<Script>,
    tools: Option<Arc<RecordingTools>>,
    token: Option<&str>,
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
    let router = router(service);
    TestApp {
        _dir: dir,
        model,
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
    wait_for_run(app, run_id, Duration::from_secs(10), |run| {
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
    let (status, body) = request(&app.router, Method::GET, "/v2/agents", None, None).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(body["error"]["code"], "method_not_allowed");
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
        service: service.clone(),
    };
    assert!(loopback_v4.validate().is_ok());
    let loopback_v6 = V2ServerConfig {
        bind: "[::1]:8080".parse().unwrap(),
        api_token: None,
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
