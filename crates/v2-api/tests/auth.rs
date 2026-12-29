//! Real HTTP (tower oneshot) integration tests for optional V2 operator session
//! authentication: login/logout, cookies, CSRF, static bearer precedence,
//! durable hashed sessions, expiry with an injectable clock, the failed-login
//! limiter and environment/bind validation. All engines use isolated tempdirs
//! and a counting fake model; no test sleeps for a real rate-limit window.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

mod support;
use support::TestStorage;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::Router;
use personal_agent_agent_loop::{CancelToken, ModelClient, ModelError, ModelRequest};
use personal_agent_engine::{Engine, EngineOptions};
use personal_agent_pi_ai::{AssistantMessageEventStream, MemoryEnv};
use personal_agent_v2_api::auth::{
    CSRF_COOKIE, CSRF_HEADER, DEFAULT_OPERATOR, DEFAULT_SESSION_TTL_SECS, ENV_AUTH_COOKIE_SECURE,
    ENV_AUTH_OPERATOR, ENV_AUTH_PASSWORD, ENV_AUTH_SESSION_TTL_SECS, LOGIN_FAILURE_LIMIT,
    MAX_PASSWORD_BYTES, MAX_SESSION_TTL_SECS, SESSION_COOKIE,
};
use personal_agent_v2_api::{
    router, ProviderSettings, SessionClock, V2Config, V2ServerConfig, V2Service,
    V2SessionAuthConfig,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::Row;
use tempfile::TempDir;
use tower::ServiceExt;

const PASSWORD: &str = "correct-horse-9";
const OPERATOR: &str = "ada";
const BEARER: &str = "static-test-bearer";
const BASE_MS: i64 = 1_700_000_000_000;

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct TestClock(Arc<AtomicI64>);

impl TestClock {
    fn new(start_ms: i64) -> Self {
        Self(Arc::new(AtomicI64::new(start_ms)))
    }

    fn advance(&self, delta_ms: i64) {
        self.0.fetch_add(delta_ms, Ordering::SeqCst);
    }

    fn clock(&self) -> SessionClock {
        let inner = self.0.clone();
        Arc::new(move || inner.load(Ordering::SeqCst))
    }
}

struct CountingModel {
    calls: AtomicUsize,
}

impl CountingModel {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ModelClient for CountingModel {
    async fn stream(
        &self,
        _request: ModelRequest,
        _cancel: CancelToken,
    ) -> Result<AssistantMessageEventStream, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(ModelError::new("auth tests never call a real model"))
    }
}

struct AuthApp {
    service: V2Service,
    router: Router,
    model: Arc<CountingModel>,
}

impl AuthApp {
    async fn start(
        dir: &Path,
        password: Option<&str>,
        token: Option<&str>,
        clock: &TestClock,
        ttl_secs: Option<u64>,
        secure_cookie: Option<bool>,
    ) -> Self {
        let engine = Engine::open(EngineOptions::new(dir))
            .await
            .expect("open V2 engine");
        let model = CountingModel::new();
        let mut service = V2Service::new(engine, model.clone(), "auth test system prompt")
            .with_optional_api_token(token.map(str::to_owned));
        if let Some(password) = password {
            let mut config = V2SessionAuthConfig::new(password, OPERATOR);
            if let Some(ttl_secs) = ttl_secs {
                config = config.with_session_ttl_secs(ttl_secs);
            }
            if let Some(secure) = secure_cookie {
                config = config.with_secure_cookie(secure);
            }
            service = service
                .with_session_auth_and_clock(config, clock.clock())
                .expect("valid session auth config");
        }
        let router = router(service.clone());
        Self {
            service,
            router,
            model,
        }
    }

    async fn table_count(&self, table: &str) -> i64 {
        let sql = match table {
            "agents" => "SELECT COUNT(*) FROM agents",
            "threads" => "SELECT COUNT(*) FROM threads",
            "runs" => "SELECT COUNT(*) FROM runs",
            "sessions" => "SELECT COUNT(*) FROM v2_operator_sessions",
            other => panic!("unexpected table {other}"),
        };
        sqlx::query_scalar::<_, i64>(sql)
            .fetch_one(&self.service.engine().test_db())
            .await
            .expect("count rows")
    }
}

fn request(
    method: Method,
    uri: &str,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    match body {
        Some(value) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(value.to_string()))
            .expect("build request"),
        None => builder.body(Body::empty()).expect("build request"),
    }
}

fn raw_json_request(
    method: Method,
    uri: &str,
    body: String,
    headers: &[(&str, &str)],
) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json");
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder.body(Body::from(body)).expect("build raw request")
}

async fn call(app: &Router, request: Request<Body>) -> (StatusCode, HeaderMap, String) {
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("in-process request");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read response body");
    (
        status,
        headers,
        String::from_utf8_lossy(&bytes).into_owned(),
    )
}

fn parse_json(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|error| panic!("not JSON: {error}: {text}"))
}

fn error_code(text: &str) -> String {
    parse_json(text)["error"]["code"]
        .as_str()
        .unwrap_or_else(|| panic!("no error.code in {text}"))
        .to_owned()
}

fn content_type(headers: &HeaderMap) -> String {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_owned()
}

fn set_cookies(headers: &HeaderMap) -> Vec<String> {
    headers
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|value| value.to_str().expect("set-cookie text").to_owned())
        .collect()
}

fn named_cookie(headers: &HeaderMap, name: &str) -> String {
    let all = set_cookies(headers);
    let prefix = format!("{name}=");
    for cookie in &all {
        if let Some(rest) = cookie.strip_prefix(&prefix) {
            return rest.split(';').next().unwrap_or("").to_owned();
        }
    }
    panic!("missing Set-Cookie for {name}: {all:?}");
}

fn cookie_header(session: &str, csrf: Option<&str>) -> String {
    match csrf {
        Some(csrf) => format!("{SESSION_COOKIE}={session}; {CSRF_COOKIE}={csrf}"),
        None => format!("{SESSION_COOKIE}={session}"),
    }
}

struct SessionCookies {
    session: String,
    csrf: String,
    header: String,
}

fn cookies_from_login(headers: &HeaderMap) -> SessionCookies {
    let session = named_cookie(headers, SESSION_COOKIE);
    let csrf = named_cookie(headers, CSRF_COOKIE);
    let header = cookie_header(&session, Some(&csrf));
    SessionCookies {
        session,
        csrf,
        header,
    }
}

async fn post_login(app: &AuthApp, password: &str) -> (StatusCode, HeaderMap, Value, String) {
    let (status, headers, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/session",
            Some(json!({ "password": password })),
            &[],
        ),
    )
    .await;
    let body = serde_json::from_str(&text).unwrap_or(Value::Null);
    (status, headers, body, text)
}

async fn login_ok(app: &AuthApp, password: &str) -> SessionCookies {
    let (status, headers, body, text) = post_login(app, password).await;
    assert_eq!(status, StatusCode::OK, "login failed: {text}");
    assert_eq!(body["operator"], OPERATOR);
    cookies_from_login(&headers)
}

fn assert_hex_token(token: &str) {
    assert_eq!(token.len(), 64, "token length for {token:?}");
    assert!(
        token
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')),
        "token must be lowercase hex: {token}"
    );
}

fn sha256_hex_text(text: &str) -> String {
    hex::encode(Sha256::digest(text.as_bytes()))
}

async fn wait_for_model_calls(model: &CountingModel, expected: usize) {
    // A full --workspace regression runs many binaries concurrently; allow the
    // async actor enough scheduling slack before declaring the model uncalled.
    for _ in 0..3000 {
        if model.calls() >= expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "model was not called: expected at least {expected}, saw {}",
        model.calls()
    );
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty()
        && haystack
            .windows(needle.len())
            .any(|window| window == needle)
}

fn files_under(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(path) = stack.pop() {
        for entry in std::fs::read_dir(&path).expect("read data dir") {
            let entry = entry.expect("data dir entry");
            let entry_path = entry.path();
            if entry.file_type().expect("file type").is_dir() {
                stack.push(entry_path);
            } else {
                files.push(entry_path);
            }
        }
    }
    files
}

// ---------------------------------------------------------------------------
// No-auth backwards compatibility
// ---------------------------------------------------------------------------

#[tokio::test]
async fn no_auth_mode_keeps_open_behaviour_and_reports_local_operator() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), None, None, &clock, None, None).await;
    assert!(!app.service.session_auth_enabled());

    let (status, _, text) = call(&app.router, request(Method::GET, "/healthz", None, &[])).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(parse_json(&text)["runtime"], "v2");

    let (status, headers, text) =
        call(&app.router, request(Method::GET, "/v2/session", None, &[])).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let body = parse_json(&text);
    assert_eq!(body["authenticated"], true);
    assert_eq!(body["auth_required"], false);
    assert_eq!(body["auth_mode"], "none");
    assert_eq!(body["operator"], "local-operator");
    assert!(body["expires_at"].is_null());
    assert!(body["csrf_token"].is_null());
    assert_eq!(
        headers.get(header::CACHE_CONTROL).unwrap(),
        "no-store",
        "session info must not be cached"
    );
    assert!(set_cookies(&headers).is_empty());

    // Open mode still ignores an unrelated Authorization header, as before.
    let (status, _, text) = call(
        &app.router,
        request(
            Method::GET,
            "/v2/session",
            None,
            &[(header::AUTHORIZATION.as_str(), "Bearer unrelated")],
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "open mode must ignore Authorization: {text}"
    );
    let body = parse_json(&text);
    assert_eq!(body["auth_mode"], "none");
    assert_eq!(body["operator"], "local-operator");

    // Open mode has no session to log into or out of.
    let (status, _, body, text) = post_login(&app, "whatever-password").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    assert_eq!(body["error"]["code"], "invalid_request");
    let (status, _, text) = call(
        &app.router,
        request(Method::DELETE, "/v2/session", None, &[]),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    assert_eq!(error_code(&text), "invalid_request");

    // Existing protected routes stay open without credentials.
    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/agents",
            Some(json!({ "name": "open-agent" })),
            &[],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{text}");
    let agent_id = parse_json(&text)["id"].as_str().unwrap().to_owned();
    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/threads",
            Some(json!({ "owner_agent_id": agent_id })),
            &[],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{text}");
    let thread_id = parse_json(&text)["id"].as_str().unwrap().to_owned();
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, &format!("/v2/threads/{thread_id}"), None, &[]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(app.model.calls(), 0);
}

// ---------------------------------------------------------------------------
// Login, cookies and cookie-authenticated reads
// ---------------------------------------------------------------------------

#[tokio::test]
async fn password_login_sets_httponly_session_and_csrf_cookies_and_cookie_auth_reads_routes() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;

    // Missing credentials: JSON 401 on session and existing routes.
    let (status, headers, text) =
        call(&app.router, request(Method::GET, "/v2/session", None, &[])).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    assert_eq!(error_code(&text), "unauthorized");
    assert!(content_type(&headers).starts_with("application/json"));
    assert!(set_cookies(&headers).is_empty());

    // Wrong password: JSON 401 without cookies and without echoing the password.
    let wrong = "definitely-wrong";
    let (status, headers, body, text) = post_login(&app, wrong).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    assert_eq!(body["error"]["code"], "invalid_credentials");
    assert!(set_cookies(&headers).is_empty());
    assert!(!text.contains(wrong));
    assert!(!text.contains(PASSWORD));

    // Correct password: V1-compatible body and cookies.
    let (status, headers, body, text) = post_login(&app, PASSWORD).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let expected_expiry = BASE_MS + (DEFAULT_SESSION_TTL_SECS as i64) * 1000;
    assert_eq!(body["operator"], OPERATOR);
    assert_eq!(body["expires_at"], expected_expiry);
    let cookies = cookies_from_login(&headers);
    assert_hex_token(&cookies.session);
    assert_hex_token(&cookies.csrf);
    assert_ne!(cookies.session, cookies.csrf);
    assert_eq!(body["csrf_token"], cookies.csrf);
    assert!(
        body.get("session_token").is_none() && body.get("pa_session").is_none(),
        "raw session token must never be in the JSON body: {text}"
    );
    assert!(
        !text.contains(&cookies.session),
        "raw session token leaked into login JSON"
    );
    assert!(!text.contains(PASSWORD));
    assert_eq!(
        headers.get(header::CACHE_CONTROL).unwrap(),
        "no-store",
        "login response must not be cached"
    );

    let all = set_cookies(&headers);
    assert_eq!(
        all.len(),
        2,
        "expected exactly two Set-Cookie headers: {all:?}"
    );
    let session_cookie = all
        .iter()
        .find(|cookie| cookie.starts_with("pa_session="))
        .expect("pa_session cookie");
    assert!(session_cookie.starts_with(&format!("pa_session={};", cookies.session)));
    assert!(session_cookie.contains("HttpOnly"));
    assert!(session_cookie.contains("SameSite=Strict"));
    assert!(session_cookie.contains("Path=/"));
    assert!(session_cookie.contains(&format!("Max-Age={DEFAULT_SESSION_TTL_SECS}")));
    assert!(
        !session_cookie.contains("Secure"),
        "loopback default is plain: {session_cookie}"
    );
    let csrf_cookie = all
        .iter()
        .find(|cookie| cookie.starts_with("pa_csrf="))
        .expect("pa_csrf cookie");
    assert!(csrf_cookie.starts_with(&format!("pa_csrf={};", cookies.csrf)));
    assert!(
        !csrf_cookie.contains("HttpOnly"),
        "browser JS reads the CSRF cookie"
    );
    assert!(csrf_cookie.contains("SameSite=Strict"));
    assert!(csrf_cookie.contains("Path=/"));
    assert!(csrf_cookie.contains(&format!("Max-Age={DEFAULT_SESSION_TTL_SECS}")));
    assert!(!csrf_cookie.contains("Secure"));

    // Authenticated session info with both cookies recovers the CSRF token.
    let both = [(header::COOKIE.as_str(), cookies.header.as_str())];
    let (status, headers, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &both),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let info = parse_json(&text);
    assert_eq!(info["authenticated"], true);
    assert_eq!(info["auth_required"], true);
    assert_eq!(info["auth_mode"], "session");
    assert_eq!(info["operator"], OPERATOR);
    assert_eq!(info["expires_at"], expected_expiry);
    assert_eq!(info["csrf_token"], cookies.csrf);
    assert_eq!(headers.get(header::CACHE_CONTROL).unwrap(), "no-store");
    assert!(set_cookies(&headers).is_empty());

    // With only pa_session there is no CSRF cookie to echo, but auth succeeds.
    let session_only = cookie_header(&cookies.session, None);
    let (status, _, text) = call(
        &app.router,
        request(
            Method::GET,
            "/v2/session",
            None,
            &[(header::COOKIE.as_str(), session_only.as_str())],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let info = parse_json(&text);
    assert_eq!(info["operator"], OPERATOR);
    assert!(info["csrf_token"].is_null());

    // A tampered pa_csrf cookie is never echoed back as a CSRF token.
    let tampered = cookie_header(&cookies.session, Some(&"1".repeat(64)));
    let (status, _, text) = call(
        &app.router,
        request(
            Method::GET,
            "/v2/session",
            None,
            &[(header::COOKIE.as_str(), tampered.as_str())],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(parse_json(&text)["csrf_token"].is_null());

    // Cookie auth reaches an ordinary protected route (404 comes from the handler).
    let (status, _, text) = call(
        &app.router,
        request(
            Method::GET,
            "/v2/threads?owner_agent_id=nobody",
            None,
            &both,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{text}");
    assert_eq!(error_code(&text), "not_found");
}

// ---------------------------------------------------------------------------
// Failed-login limiter
// ---------------------------------------------------------------------------

#[tokio::test]
async fn repeated_failed_logins_return_429_with_retry_after_and_recover_after_window() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;

    for attempt in 0..LOGIN_FAILURE_LIMIT {
        let (status, headers, body, text) = post_login(&app, "wrong-password").await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "attempt {attempt}: {text}"
        );
        assert_eq!(body["error"]["code"], "invalid_credentials");
        assert!(set_cookies(&headers).is_empty());
        assert!(!text.contains("wrong-password"));
    }

    // The window is full: even the correct password is rate limited, and the
    // 429 leaks nothing about whether it matched.
    let (status, headers, body, text) = post_login(&app, PASSWORD).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{text}");
    assert_eq!(body["error"]["code"], "too_many_requests");
    assert_eq!(
        headers
            .get(header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        Some("60")
    );
    assert!(
        set_cookies(&headers).is_empty(),
        "429 must not log in or set cookies"
    );
    assert!(
        !text.contains(PASSWORD),
        "429 must not echo the attempted password"
    );
    assert!(!text.contains("invalid_credentials"));

    // One second before the window slides over the first failure.
    clock.advance(59_000);
    let (status, headers, body, _text) = post_login(&app, PASSWORD).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body["error"]["code"], "too_many_requests");
    assert_eq!(
        headers
            .get(header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        Some("1")
    );
    assert!(set_cookies(&headers).is_empty());

    // At exactly 60s the old failures are outside the sliding window.
    clock.advance(1_000);
    let (status, headers, body, text) = post_login(&app, PASSWORD).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "window should have slid past the failures: {text}"
    );
    assert_eq!(body["operator"], OPERATOR);
    let cookies = cookies_from_login(&headers);
    let (status, _, text) = call(
        &app.router,
        request(
            Method::GET,
            "/v2/session",
            None,
            &[(header::COOKIE.as_str(), cookies.header.as_str())],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(parse_json(&text)["operator"], OPERATOR);
}

#[tokio::test]
async fn successful_login_clears_the_failure_window() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;

    for _ in 0..(LOGIN_FAILURE_LIMIT - 1) {
        let (status, _, _, text) = post_login(&app, "wrong-password").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    }
    let _ = login_ok(&app, PASSWORD).await;

    // The counter was reset: another full window of failures is accepted as
    // individual 401s rather than immediately rate limited.
    for attempt in 0..LOGIN_FAILURE_LIMIT {
        let (status, _, body, text) = post_login(&app, "wrong-password").await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "attempt {attempt}: {text}"
        );
        assert_eq!(body["error"]["code"], "invalid_credentials");
    }
    let (status, headers, body, _text) = post_login(&app, PASSWORD).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body["error"]["code"], "too_many_requests");
    assert_eq!(
        headers
            .get(header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        Some("60")
    );
}

// ---------------------------------------------------------------------------
// Unauthenticated / invalid cookies, including SSE pre-upgrade
// ---------------------------------------------------------------------------

#[tokio::test]
async fn unauthenticated_and_invalid_cookie_requests_are_json_401_including_sse() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;
    let cookies = login_ok(&app, PASSWORD).await;

    let protected = [
        (Method::GET, "/v2/session", None),
        (Method::GET, "/v2/threads?owner_agent_id=any", None),
        (Method::GET, "/v2/threads/any/events", None),
        (
            Method::POST,
            "/v2/agents",
            Some(json!({ "name": "intruder" })),
        ),
        (Method::DELETE, "/v2/session", None),
        (Method::POST, "/v2/runs/any/cancel", None),
        (
            Method::POST,
            "/v2/approvals/any/decide",
            Some(json!({ "approve": true, "decided_by": "intruder" })),
        ),
    ];
    for (method, uri, body) in protected {
        let (status, headers, text) =
            call(&app.router, request(method.clone(), uri, body, &[])).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri}: {text}");
        assert_eq!(error_code(&text), "unauthorized", "{method} {uri}");
        let ct = content_type(&headers);
        assert!(
            ct.starts_with("application/json"),
            "{method} {uri} content-type: {ct}"
        );
        assert!(
            !ct.contains("text/event-stream"),
            "{method} {uri} must not upgrade to SSE"
        );
        assert!(
            text.starts_with(r#"{"error":"#),
            "{method} {uri} must be the JSON error envelope: {text}"
        );
        assert!(!text.contains(PASSWORD));
        assert!(!text.contains(&cookies.session));
        assert!(set_cookies(&headers).is_empty());
        // Session-only mode offers no Bearer challenge.
        assert!(headers.get(header::WWW_AUTHENTICATE).is_none());
    }
    // None of the rejected mutations reached an engine table or the model.
    assert_eq!(app.table_count("agents").await, 0);
    assert_eq!(app.table_count("threads").await, 0);
    assert_eq!(app.table_count("runs").await, 0);
    assert_eq!(app.model.calls(), 0);

    let unknown_token = "ab".repeat(32);
    let mut variants = vec![
        "pa_session=not-a-token".to_owned(),
        "pa_session=".to_owned(),
        format!("pa_session={unknown_token}"),
        format!("pa_session={}", cookies.session.to_uppercase()),
        format!(
            "pa_session={}; pa_session={}",
            cookies.session, cookies.session
        ),
        format!("pa_session={}; pa_session=", cookies.session),
        format!("broken; pa_session={}", cookies.session),
        format!("other=1; broken; pa_session={}", cookies.session),
        format!(r#"pa_session="{}""#, cookies.session),
    ];
    if let Some(prefix) = cookies.session.get(..63) {
        variants.push(format!("pa_session={prefix}"));
    }
    for cookie in variants {
        let (status, headers, text) = call(
            &app.router,
            request(
                Method::GET,
                "/v2/session",
                None,
                &[(header::COOKIE.as_str(), cookie.as_str())],
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "cookie {cookie:?}: {text}"
        );
        assert_eq!(error_code(&text), "unauthorized", "cookie {cookie:?}");
        assert!(content_type(&headers).starts_with("application/json"));
        assert!(set_cookies(&headers).is_empty());
    }

    // The same single pa_session value split across two Cookie headers is a
    // duplicate and is rejected even though the token itself is valid.
    let single_cookie = format!("{SESSION_COOKIE}={}", cookies.session);
    let duplicate_headers = [
        (header::COOKIE.as_str(), single_cookie.as_str()),
        (header::COOKIE.as_str(), single_cookie.as_str()),
    ];
    let (status, headers, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &duplicate_headers),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "duplicate Cookie headers: {text}"
    );
    assert!(content_type(&headers).starts_with("application/json"));

    // SSE with an invalid cookie is still JSON 401, never an event stream.
    let (status, headers, text) = call(
        &app.router,
        request(
            Method::GET,
            "/v2/threads/any/events",
            None,
            &[(header::COOKIE.as_str(), "pa_session=deadbeef")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    assert_eq!(error_code(&text), "unauthorized");
    assert!(content_type(&headers).starts_with("application/json"));
    assert!(!content_type(&headers).contains("text/event-stream"));
    assert_eq!(set_cookies(&headers).len(), 0);

    // Rejected cookie variants did not revoke or damage the valid session.
    let valid = [(header::COOKIE.as_str(), cookies.header.as_str())];
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &valid),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(parse_json(&text)["operator"], OPERATOR);
}

// ---------------------------------------------------------------------------
// CSRF for cookie-authenticated mutations
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cookie_mutations_require_matching_csrf_and_rejected_requests_do_not_mutate_or_wake_model()
{
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;
    let cookies = login_ok(&app, PASSWORD).await;
    let cookie_only = [(header::COOKIE.as_str(), cookies.header.as_str())];
    let wrong = "0".repeat(64);
    let wrong_csrf = [
        (header::COOKIE.as_str(), cookies.header.as_str()),
        (CSRF_HEADER, wrong.as_str()),
    ];
    let session_as_csrf = [
        (header::COOKIE.as_str(), cookies.header.as_str()),
        (CSRF_HEADER, cookies.session.as_str()),
    ];
    let good_csrf = [
        (header::COOKIE.as_str(), cookies.header.as_str()),
        (CSRF_HEADER, cookies.csrf.as_str()),
    ];

    // Missing/wrong CSRF: 403 JSON, no mutation, even with no body to parse.
    let (status, headers, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/agents",
            Some(json!({ "name": "intruder" })),
            &cookie_only,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
    assert_eq!(error_code(&text), "forbidden");
    assert!(content_type(&headers).starts_with("application/json"));
    assert_eq!(app.table_count("agents").await, 0);

    let (status, _, text) = call(
        &app.router,
        request(Method::POST, "/v2/agents", None, &cookie_only),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "CSRF runs before body extraction: {text}"
    );
    assert_eq!(error_code(&text), "forbidden");

    for headers in [wrong_csrf.as_slice(), session_as_csrf.as_slice()] {
        let (status, _, text) = call(
            &app.router,
            request(
                Method::POST,
                "/v2/agents",
                Some(json!({ "name": "intruder" })),
                headers,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
        assert_eq!(error_code(&text), "forbidden");
    }
    assert_eq!(
        app.table_count("agents").await,
        0,
        "403 must not create an agent"
    );

    // Correct CSRF header authorizes the cookie mutation.
    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/agents",
            Some(json!({ "name": "csrf-agent" })),
            &good_csrf,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{text}");
    let agent_id = parse_json(&text)["id"].as_str().unwrap().to_owned();
    assert_eq!(app.table_count("agents").await, 1);

    // Thread creation is likewise CSRF protected.
    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/threads",
            Some(json!({ "owner_agent_id": agent_id })),
            &cookie_only,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
    assert_eq!(app.table_count("threads").await, 0);
    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/threads",
            Some(json!({ "owner_agent_id": agent_id })),
            &wrong_csrf,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
    assert_eq!(app.table_count("threads").await, 0);
    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/threads",
            Some(json!({ "owner_agent_id": agent_id })),
            &good_csrf,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{text}");
    let thread_id = parse_json(&text)["id"].as_str().unwrap().to_owned();
    assert_eq!(app.table_count("threads").await, 1);

    // Submitting a message is the model-waking mutation: rejections must leave
    // runs, messages and model calls untouched.
    let messages_uri = format!("/v2/threads/{thread_id}/messages");
    for headers in [
        cookie_only.as_slice(),
        wrong_csrf.as_slice(),
        session_as_csrf.as_slice(),
    ] {
        let (status, _, text) = call(
            &app.router,
            request(
                Method::POST,
                &messages_uri,
                Some(json!({ "text": "must not be accepted" })),
                headers,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
        assert_eq!(error_code(&text), "forbidden");
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        app.table_count("runs").await,
        0,
        "403 must not create a run"
    );
    assert_eq!(
        app.model.calls(),
        0,
        "403 must not wake the detached driver"
    );
    let (status, _, text) = call(
        &app.router,
        request(
            Method::GET,
            &format!("/v2/threads/{thread_id}/runs"),
            None,
            &cookie_only,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "cookie GET needs no CSRF: {text}");
    assert_eq!(parse_json(&text)["runs"].as_array().unwrap().len(), 0);
    let (status, _, text) = call(
        &app.router,
        request(
            Method::GET,
            &format!("/v2/threads/{thread_id}/messages"),
            None,
            &cookie_only,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(
        parse_json(&text)["messages"].as_array().unwrap().is_empty(),
        "403 must not append a user message"
    );

    // With CSRF the message is accepted and the detached driver wakes.
    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            &messages_uri,
            Some(json!({ "text": "csrf hello" })),
            &good_csrf,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{text}");
    let accepted = parse_json(&text);
    assert!(!accepted["run_id"].as_str().unwrap_or("").is_empty());
    wait_for_model_calls(&app.model, 1).await;
    assert_eq!(app.table_count("runs").await, 1);
}

#[tokio::test]
async fn cancel_and_approval_decision_are_csrf_protected_before_the_handler() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;
    let cookies = login_ok(&app, PASSWORD).await;
    let cookie_only = [(header::COOKIE.as_str(), cookies.header.as_str())];
    let good_csrf = [
        (header::COOKIE.as_str(), cookies.header.as_str()),
        (CSRF_HEADER, cookies.csrf.as_str()),
    ];

    let protected_posts = [
        ("/v2/runs/unknown-run/cancel", None),
        (
            "/v2/approvals/unknown-approval/decide",
            Some(json!({ "approve": true, "decided_by": OPERATOR })),
        ),
    ];
    for (uri, body) in protected_posts {
        let (status, headers, text) = call(
            &app.router,
            request(Method::POST, uri, body.clone(), &cookie_only),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri} without CSRF: {text}");
        assert_eq!(error_code(&text), "forbidden");
        assert!(content_type(&headers).starts_with("application/json"));

        let (status, _, text) =
            call(&app.router, request(Method::POST, uri, body, &good_csrf)).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "{uri} with a valid CSRF token should reach the handler: {text}"
        );
        assert_eq!(error_code(&text), "not_found");
    }
    assert_eq!(app.table_count("runs").await, 0);
    assert_eq!(app.model.calls(), 0);
}

// ---------------------------------------------------------------------------
// Static bearer precedence when both methods are configured
// ---------------------------------------------------------------------------

#[tokio::test]
async fn static_bearer_works_without_csrf_and_explicit_authorization_never_falls_back_to_cookie() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), Some(BEARER), &clock, None, None).await;
    let cookies = login_ok(&app, PASSWORD).await;
    let bearer = [(header::AUTHORIZATION.as_str(), "Bearer static-test-bearer")];
    let cookie_only = [(header::COOKIE.as_str(), cookies.header.as_str())];
    let good_csrf = [
        (header::COOKIE.as_str(), cookies.header.as_str()),
        (CSRF_HEADER, cookies.csrf.as_str()),
    ];

    // No credentials at all: 401 with a Bearer challenge because bearer is configured.
    let (status, headers, text) =
        call(&app.router, request(Method::GET, "/v2/session", None, &[])).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    assert_eq!(error_code(&text), "unauthorized");
    assert_eq!(headers.get(header::WWW_AUTHENTICATE).unwrap(), "Bearer");
    assert!(!text.contains(PASSWORD));

    // Bearer authenticates reads and mutations without any CSRF header.
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &bearer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let info = parse_json(&text);
    assert_eq!(info["authenticated"], true);
    assert_eq!(info["auth_required"], true);
    assert_eq!(info["auth_mode"], "bearer");
    assert!(info["operator"].is_null());
    assert!(info["expires_at"].is_null());
    assert!(info["csrf_token"].is_null());

    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/agents",
            Some(json!({ "name": "bearer-agent" })),
            &bearer,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{text}");
    let agent_id = parse_json(&text)["id"].as_str().unwrap().to_owned();
    assert_eq!(app.table_count("agents").await, 1);

    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/threads",
            Some(json!({ "owner_agent_id": agent_id })),
            &bearer,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{text}");
    let thread_id = parse_json(&text)["id"].as_str().unwrap().to_owned();

    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            &format!("/v2/threads/{thread_id}/messages"),
            Some(json!({ "text": "bearer hello" })),
            &bearer,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "static bearer needs no CSRF: {text}"
    );
    wait_for_model_calls(&app.model, 1).await;
    assert_eq!(app.table_count("runs").await, 1);

    // An invalid explicit Authorization header is rejected even alongside a
    // valid session cookie and a valid CSRF token: never fall back to cookies.
    let invalid_bearer_with_cookies = [
        (header::AUTHORIZATION.as_str(), "Bearer wrong-token"),
        (header::COOKIE.as_str(), cookies.header.as_str()),
        (CSRF_HEADER, cookies.csrf.as_str()),
    ];
    let (status, headers, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/agents",
            Some(json!({ "name": "must-not-exist" })),
            &invalid_bearer_with_cookies,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    assert_eq!(error_code(&text), "unauthorized");
    assert_eq!(headers.get(header::WWW_AUTHENTICATE).unwrap(), "Bearer");
    assert_eq!(app.table_count("agents").await, 1);
    let (status, _, text) = call(
        &app.router,
        request(
            Method::GET,
            "/v2/session",
            None,
            &[
                (header::AUTHORIZATION.as_str(), "Bearer wrong-token"),
                (header::COOKIE.as_str(), cookies.header.as_str()),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    assert_eq!(error_code(&text), "unauthorized");

    // A non-Bearer Authorization scheme is equally not a cookie fallback.
    let basic_with_cookies = [
        (header::AUTHORIZATION.as_str(), "Basic dXNlcjpwYXNz"),
        (header::COOKIE.as_str(), cookies.header.as_str()),
        (CSRF_HEADER, cookies.csrf.as_str()),
    ];
    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/agents",
            Some(json!({ "name": "must-not-exist" })),
            &basic_with_cookies,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    assert_eq!(app.table_count("agents").await, 1);

    // Without Authorization, cookie + CSRF still works when both are configured.
    let (status, _, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/agents",
            Some(json!({ "name": "cookie-agent" })),
            &good_csrf,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{text}");
    assert_eq!(app.table_count("agents").await, 2);

    // Cookie only (no CSRF) with both configured still gets 403, not open access.
    let (status, headers, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/agents",
            Some(json!({ "name": "csrf-intruder" })),
            &cookie_only,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
    assert_eq!(error_code(&text), "forbidden");
    assert_eq!(app.table_count("agents").await, 2);
    let _ = headers;

    // Login stays public even with an unrelated Authorization header present.
    let (status, headers, text) = call(
        &app.router,
        request(
            Method::POST,
            "/v2/session",
            Some(json!({ "password": PASSWORD })),
            &[(header::AUTHORIZATION.as_str(), "Bearer wrong-token")],
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "POST /v2/session must stay public: {text}"
    );
    let fresh = cookies_from_login(&headers);
    assert_ne!(fresh.session, cookies.session);
}

// ---------------------------------------------------------------------------
// Logout
// ---------------------------------------------------------------------------

#[tokio::test]
async fn logout_requires_csrf_revokes_the_session_and_clears_both_cookies() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;
    let cookies = login_ok(&app, PASSWORD).await;
    let cookie_only = [(header::COOKIE.as_str(), cookies.header.as_str())];
    let good_csrf = [
        (header::COOKIE.as_str(), cookies.header.as_str()),
        (CSRF_HEADER, cookies.csrf.as_str()),
    ];
    let wrong = "2".repeat(64);
    let wrong_csrf = [
        (header::COOKIE.as_str(), cookies.header.as_str()),
        (CSRF_HEADER, wrong.as_str()),
    ];

    for headers in [cookie_only.as_slice(), wrong_csrf.as_slice()] {
        let (status, _, text) = call(
            &app.router,
            request(Method::DELETE, "/v2/session", None, headers),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
        assert_eq!(error_code(&text), "forbidden");
    }
    // Still logged in after rejected logouts.
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &cookie_only),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(parse_json(&text)["operator"], OPERATOR);

    let (status, headers, text) = call(
        &app.router,
        request(Method::DELETE, "/v2/session", None, &good_csrf),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(parse_json(&text)["status"], "logged_out");
    let cleared = set_cookies(&headers);
    assert_eq!(
        cleared.len(),
        2,
        "logout must clear both cookies: {cleared:?}"
    );
    let clear_session = cleared
        .iter()
        .find(|cookie| cookie.starts_with("pa_session="))
        .expect("cleared pa_session");
    assert!(clear_session.contains("Max-Age=0"));
    assert!(clear_session.contains("HttpOnly"));
    assert!(clear_session.contains("SameSite=Strict"));
    assert!(clear_session.contains("Path=/"));
    assert!(!clear_session.contains("Secure"));
    let clear_csrf = cleared
        .iter()
        .find(|cookie| cookie.starts_with("pa_csrf="))
        .expect("cleared pa_csrf");
    assert!(clear_csrf.contains("Max-Age=0"));
    assert!(!clear_csrf.contains("HttpOnly"));
    assert!(clear_csrf.contains("SameSite=Strict"));
    assert!(clear_csrf.contains("Path=/"));

    // The old cookie no longer authenticates reads or logouts.
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &cookie_only),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    assert_eq!(error_code(&text), "unauthorized");
    let (status, _, text) = call(
        &app.router,
        request(Method::DELETE, "/v2/session", None, &good_csrf),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");

    // The row remains, with revoked_at set; the hash (not the token) is stored.
    let revoked_at: Option<i64> =
        sqlx::query("SELECT revoked_at FROM v2_operator_sessions WHERE token_hash = ?")
            .bind(sha256_hex_text(&cookies.session))
            .fetch_one(&app.service.engine().test_db())
            .await
            .map(|row| row.get::<Option<i64>, _>("revoked_at"))
            .expect("session row exists");
    assert!(revoked_at.is_some(), "logout must persist revocation");

    // A fresh login issues different tokens and works.
    let fresh = login_ok(&app, PASSWORD).await;
    assert_ne!(fresh.session, cookies.session);
    assert_ne!(fresh.csrf, cookies.csrf);
    let (status, _, text) = call(
        &app.router,
        request(
            Method::GET,
            "/v2/session",
            None,
            &[(header::COOKIE.as_str(), fresh.header.as_str())],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &cookie_only),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "old cookie stays revoked: {text}"
    );
}

// ---------------------------------------------------------------------------
// Expiry, cleanup and restart durability
// ---------------------------------------------------------------------------

#[tokio::test]
async fn expired_sessions_are_rejected_by_the_injected_clock_and_cleaned_on_next_login() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, Some(60), None).await;
    let cookies = login_ok(&app, PASSWORD).await;
    let both = [(header::COOKIE.as_str(), cookies.header.as_str())];

    // One millisecond before expiry the session is still valid.
    clock.advance(59_999);
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &both),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(parse_json(&text)["expires_at"], BASE_MS + 60_000);

    // At expires_at exactly the session is expired for reads and logouts.
    clock.advance(1);
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &both),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    assert_eq!(error_code(&text), "unauthorized");
    let (status, _, text) = call(
        &app.router,
        request(
            Method::DELETE,
            "/v2/session",
            None,
            &[
                (header::COOKIE.as_str(), cookies.header.as_str()),
                (CSRF_HEADER, cookies.csrf.as_str()),
            ],
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "expired logout must not pass: {text}"
    );
    assert_eq!(
        app.table_count("sessions").await,
        1,
        "expired rows linger until a login cleans them"
    );

    // A successful login deletes expired rows and inserts only the new one.
    clock.advance(1_000);
    let fresh = login_ok(&app, PASSWORD).await;
    assert_ne!(fresh.session, cookies.session);
    assert_eq!(app.table_count("sessions").await, 1);
    let old_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM v2_operator_sessions WHERE token_hash = ?")
            .bind(sha256_hex_text(&cookies.session))
            .fetch_one(&app.service.engine().test_db())
            .await
            .unwrap();
    assert_eq!(
        old_rows, 0,
        "expired session row should be cleaned on login"
    );
    let (status, _, text) = call(
        &app.router,
        request(
            Method::GET,
            "/v2/session",
            None,
            &[(header::COOKIE.as_str(), fresh.header.as_str())],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
}

#[tokio::test]
async fn sessions_persist_across_service_recreation_while_revoked_sessions_stay_revoked() {
    let dir: TempDir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);

    let app1 = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;
    let first = login_ok(&app1, PASSWORD).await;
    let second = login_ok(&app1, PASSWORD).await;
    assert_ne!(first.session, second.session);

    // Revoke the first session before the restart.
    let revoke_headers = [
        (header::COOKIE.as_str(), first.header.as_str()),
        (CSRF_HEADER, first.csrf.as_str()),
    ];
    let (status, _, text) = call(
        &app1.router,
        request(Method::DELETE, "/v2/session", None, &revoke_headers),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    drop(app1);

    // New V2Service, new Engine handle, same data directory and clock.
    let app2 = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;
    let (status, _, text) = call(
        &app2.router,
        request(
            Method::GET,
            "/v2/session",
            None,
            &[(header::COOKIE.as_str(), second.header.as_str())],
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "unexpired session must survive restart: {text}"
    );
    assert_eq!(parse_json(&text)["operator"], OPERATOR);
    let (status, _, text) = call(
        &app2.router,
        request(
            Method::GET,
            "/v2/session",
            None,
            &[(header::COOKIE.as_str(), first.header.as_str())],
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "revoked session must stay revoked: {text}"
    );

    // Revoke the second session after the restart too.
    let (status, _, text) = call(
        &app2.router,
        request(
            Method::DELETE,
            "/v2/session",
            None,
            &[
                (header::COOKIE.as_str(), second.header.as_str()),
                (CSRF_HEADER, second.csrf.as_str()),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    drop(app2);

    let app3 = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;
    for (name, cookies) in [("first", &first), ("second", &second)] {
        let (status, _, text) = call(
            &app3.router,
            request(
                Method::GET,
                "/v2/session",
                None,
                &[(header::COOKIE.as_str(), cookies.header.as_str())],
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{name} cookie after restart: {text}"
        );
    }
    // A fresh login on the recreated service still works.
    let third = login_ok(&app3, PASSWORD).await;
    let (status, _, text) = call(
        &app3.router,
        request(
            Method::GET,
            "/v2/session",
            None,
            &[(header::COOKIE.as_str(), third.header.as_str())],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
}

// ---------------------------------------------------------------------------
// Storage hygiene: hashes only, no plaintext secrets in SQLite or its files
// ---------------------------------------------------------------------------

#[tokio::test]
async fn session_rows_store_only_hashes_and_sqlite_files_contain_no_plaintext_secrets() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;
    let cookies = login_ok(&app, PASSWORD).await;

    let row = sqlx::query(
        "SELECT token_hash, csrf_hash, operator, created_at, expires_at, revoked_at FROM v2_operator_sessions",
    )
    .fetch_one(&app.service.engine().test_db())
    .await
    .expect("one session row");
    let token_hash: String = row.get("token_hash");
    let csrf_hash: String = row.get("csrf_hash");
    let operator: String = row.get("operator");
    let created_at: i64 = row.get("created_at");
    let expires_at: i64 = row.get("expires_at");
    let revoked_at: Option<i64> = row.get("revoked_at");
    assert_eq!(token_hash, sha256_hex_text(&cookies.session));
    assert_eq!(csrf_hash, sha256_hex_text(&cookies.csrf));
    assert_ne!(token_hash, cookies.session);
    assert_ne!(csrf_hash, cookies.csrf);
    assert_eq!(operator, OPERATOR);
    assert_eq!(created_at, BASE_MS);
    assert_eq!(
        expires_at,
        BASE_MS + (DEFAULT_SESSION_TTL_SECS as i64) * 1000
    );
    assert!(revoked_at.is_none());

    // Scan every raw file in the data directory (SQLite DB, WAL, SHM, logs).
    let files = files_under(dir.path());
    assert!(!files.is_empty());
    let secrets: [(&str, &[u8]); 3] = [
        ("password", PASSWORD.as_bytes()),
        ("session token", cookies.session.as_bytes()),
        ("csrf token", cookies.csrf.as_bytes()),
    ];
    let mut any_file_contains_hash = false;
    for file in &files {
        let bytes = std::fs::read(file).expect("read raw data file");
        for (label, secret) in secrets {
            assert!(
                !contains_bytes(&bytes, secret),
                "raw data file {} contains plaintext {label}",
                file.display()
            );
        }
        if contains_bytes(&bytes, token_hash.as_bytes()) {
            any_file_contains_hash = true;
        }
    }
    assert!(
        any_file_contains_hash,
        "SQLite should persist the hashed session row"
    );
}

// ---------------------------------------------------------------------------
// Login input handling
// ---------------------------------------------------------------------------

#[tokio::test]
async fn login_rejects_overlong_passwords_and_oversized_or_malformed_bodies() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;

    // Password string over the 1024-byte cap, but inside the 4096-byte body cap.
    let long = "x".repeat(MAX_PASSWORD_BYTES + 1);
    let (status, headers, body, text) = post_login(&app, &long).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    assert_eq!(body["error"]["code"], "invalid_request");
    assert!(set_cookies(&headers).is_empty());
    assert!(!text.contains(&long));

    // Bodies over the dedicated login cap are rejected before JSON parsing.
    let oversized = json!({ "password": "x".repeat(5000) }).to_string();
    let (status, headers, body, text) = {
        let (status, headers, text) = call(
            &app.router,
            raw_json_request(Method::POST, "/v2/session", oversized, &[]),
        )
        .await;
        let body = parse_json(&text);
        (status, headers, body, text)
    };
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{text}");
    assert_eq!(body["error"]["code"], "payload_too_large");
    assert!(set_cookies(&headers).is_empty());

    // Malformed JSON and a missing password field are 400 invalid_json.
    let (status, _, text) = call(
        &app.router,
        raw_json_request(Method::POST, "/v2/session", "{not json".to_owned(), &[]),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    assert_eq!(error_code(&text), "invalid_json");
    let (status, _, text) = call(
        &app.router,
        request(Method::POST, "/v2/session", Some(json!({})), &[]),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    assert_eq!(error_code(&text), "invalid_json");

    // None of the rejected shapes counted as password failures: a correct
    // login still succeeds without waiting for a rate-limit window.
    let _ = login_ok(&app, PASSWORD).await;
}

// ---------------------------------------------------------------------------
// Secure cookie flag and TTL
// ---------------------------------------------------------------------------

#[tokio::test]
async fn secure_cookie_flag_marks_login_and_logout_cookies_and_custom_ttl_is_honored() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(
        dir.path(),
        Some(PASSWORD),
        None,
        &clock,
        Some(600),
        Some(true),
    )
    .await;

    let (status, headers, body, text) = post_login(&app, PASSWORD).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(body["expires_at"], BASE_MS + 600_000);
    let cookies = cookies_from_login(&headers);
    let all = set_cookies(&headers);
    let session_cookie = all
        .iter()
        .find(|cookie| cookie.starts_with("pa_session="))
        .expect("pa_session cookie");
    assert!(session_cookie.contains("; Secure"), "{session_cookie}");
    assert!(session_cookie.contains("HttpOnly"));
    assert!(session_cookie.contains("Max-Age=600"));
    let csrf_cookie = all
        .iter()
        .find(|cookie| cookie.starts_with("pa_csrf="))
        .expect("pa_csrf cookie");
    assert!(csrf_cookie.contains("; Secure"), "{csrf_cookie}");
    assert!(!csrf_cookie.contains("HttpOnly"));
    assert!(csrf_cookie.contains("Max-Age=600"));

    let both = [(header::COOKIE.as_str(), cookies.header.as_str())];
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &both),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(parse_json(&text)["expires_at"], BASE_MS + 600_000);

    let (status, headers, text) = call(
        &app.router,
        request(
            Method::DELETE,
            "/v2/session",
            None,
            &[
                (header::COOKIE.as_str(), cookies.header.as_str()),
                (CSRF_HEADER, cookies.csrf.as_str()),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    for cookie in set_cookies(&headers) {
        assert!(cookie.contains("Max-Age=0"), "{cookie}");
        assert!(
            cookie.contains("; Secure"),
            "cleared cookie keeps Secure: {cookie}"
        );
    }
}

// ---------------------------------------------------------------------------
// Environment and bind policy
// ---------------------------------------------------------------------------

#[test]
fn session_auth_env_defaults_validation_and_bind_cookie_policy() {
    let loopback: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    let public: SocketAddr = "0.0.0.0:8080".parse().unwrap();

    // Absent password disables session auth; other auth variables are ignored.
    assert!(
        V2SessionAuthConfig::from_env_with(&MemoryEnv::new(), &loopback)
            .unwrap()
            .is_none()
    );
    let ignored = MemoryEnv::new()
        .with(ENV_AUTH_OPERATOR, "ada")
        .with(ENV_AUTH_SESSION_TTL_SECS, "60");
    assert!(V2SessionAuthConfig::from_env_with(&ignored, &loopback)
        .unwrap()
        .is_none());

    // Empty/whitespace passwords fail startup without echoing a value.
    for empty in ["", "   "] {
        let env = MemoryEnv::new().with(ENV_AUTH_PASSWORD, empty);
        let error = V2SessionAuthConfig::from_env_with(&env, &loopback).unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains(ENV_AUTH_PASSWORD), "{message}");
    }

    // Too-short passwords are rejected and the error never echoes the secret.
    let short = "hunter2";
    let env = MemoryEnv::new().with(ENV_AUTH_PASSWORD, short);
    let error = V2SessionAuthConfig::from_env_with(&env, &loopback).unwrap_err();
    let message = format!("{error:#}");
    assert!(message.contains("at least 8"), "{message}");
    assert!(
        !message.contains(short),
        "error echoed the password: {message}"
    );

    // Eight characters is accepted; V1 defaults apply on loopback.
    let env = MemoryEnv::new().with(ENV_AUTH_PASSWORD, "12345678");
    let defaults = V2SessionAuthConfig::from_env_with(&env, &loopback)
        .unwrap()
        .unwrap();
    assert_eq!(defaults.operator, DEFAULT_OPERATOR);
    assert_eq!(defaults.session_ttl_secs, DEFAULT_SESSION_TTL_SECS);
    assert!(!defaults.secure_cookie);
    assert!(!defaults.allow_insecure_cookie);
    defaults.validate().unwrap();

    // Operator is trimmed, TTL and Secure flag come from the environment.
    let env = MemoryEnv::new()
        .with(ENV_AUTH_PASSWORD, PASSWORD)
        .with(ENV_AUTH_OPERATOR, "  ada  ")
        .with(ENV_AUTH_SESSION_TTL_SECS, "120")
        .with(ENV_AUTH_COOKIE_SECURE, "true");
    let custom = V2SessionAuthConfig::from_env_with(&env, &loopback)
        .unwrap()
        .unwrap();
    assert_eq!(custom.operator, "ada");
    assert_eq!(custom.session_ttl_secs, 120);
    assert!(custom.secure_cookie);
    assert!(!custom.allow_insecure_cookie);

    // Non-loopback defaults to Secure cookies and needs no separate opt-in.
    let env = MemoryEnv::new().with(ENV_AUTH_PASSWORD, PASSWORD);
    let public_default = V2SessionAuthConfig::from_env_with(&env, &public)
        .unwrap()
        .unwrap();
    assert!(public_default.secure_cookie);
    assert!(!public_default.allow_insecure_cookie);
    public_default.validate_for_bind(&public).unwrap();
    public_default.validate_for_bind(&loopback).unwrap();

    // Explicit false on a non-loopback bind records the plaintext opt-in.
    let env = MemoryEnv::new()
        .with(ENV_AUTH_PASSWORD, PASSWORD)
        .with(ENV_AUTH_COOKIE_SECURE, "false");
    let opted_in = V2SessionAuthConfig::from_env_with(&env, &public)
        .unwrap()
        .unwrap();
    assert!(!opted_in.secure_cookie);
    assert!(opted_in.allow_insecure_cookie);
    opted_in.validate_for_bind(&public).unwrap();

    // Programmatic config: loopback is plain; a public bind refuses insecure
    // cookies unless with_secure_cookie(false) was explicitly called.
    let programmatic = V2SessionAuthConfig::new(PASSWORD, OPERATOR);
    assert!(programmatic.validate_for_bind(&loopback).is_ok());
    let error = programmatic.validate_for_bind(&public).unwrap_err();
    let message = format!("{error:#}");
    assert!(message.contains("non-loopback"), "{message}");
    assert!(message.contains("Secure"), "{message}");
    assert!(!message.contains(PASSWORD));
    programmatic
        .clone()
        .with_secure_cookie(false)
        .validate_for_bind(&public)
        .unwrap();
    let secure = programmatic.clone().with_secure_cookie(true);
    assert!(secure.secure_cookie);
    assert!(secure.validate_for_bind(&public).is_ok());

    // TTL bounds, blank operator, overly long operator and bad bool fail.
    for bad_ttl in ["0", "not-a-number", "31536001"] {
        let env = MemoryEnv::new()
            .with(ENV_AUTH_PASSWORD, PASSWORD)
            .with(ENV_AUTH_SESSION_TTL_SECS, bad_ttl);
        assert!(
            V2SessionAuthConfig::from_env_with(&env, &loopback).is_err(),
            "ttl {bad_ttl} should be rejected"
        );
    }
    let max_ttl_env = MemoryEnv::new()
        .with(ENV_AUTH_PASSWORD, PASSWORD)
        .with(ENV_AUTH_SESSION_TTL_SECS, MAX_SESSION_TTL_SECS.to_string());
    assert_eq!(
        V2SessionAuthConfig::from_env_with(&max_ttl_env, &loopback)
            .unwrap()
            .unwrap()
            .session_ttl_secs,
        MAX_SESSION_TTL_SECS
    );
    let blank_operator = MemoryEnv::new()
        .with(ENV_AUTH_PASSWORD, PASSWORD)
        .with(ENV_AUTH_OPERATOR, "   ");
    assert!(V2SessionAuthConfig::from_env_with(&blank_operator, &loopback).is_err());
    let long_operator = MemoryEnv::new()
        .with(ENV_AUTH_PASSWORD, PASSWORD)
        .with(ENV_AUTH_OPERATOR, "o".repeat(65));
    assert!(V2SessionAuthConfig::from_env_with(&long_operator, &loopback).is_err());
    let bad_bool = MemoryEnv::new()
        .with(ENV_AUTH_PASSWORD, PASSWORD)
        .with(ENV_AUTH_COOKIE_SECURE, "maybe");
    assert!(V2SessionAuthConfig::from_env_with(&bad_bool, &loopback).is_err());

    assert!(V2SessionAuthConfig::new("", OPERATOR).validate().is_err());
    assert!(V2SessionAuthConfig::new("short", OPERATOR)
        .validate()
        .is_err());
    assert!(
        V2SessionAuthConfig::new("x".repeat(MAX_PASSWORD_BYTES + 1), OPERATOR)
            .validate()
            .is_err()
    );
    assert!(V2SessionAuthConfig::new(PASSWORD, "   ")
        .validate()
        .is_err());

    // Debug output redacts the password.
    let debug = format!("{:?}", V2SessionAuthConfig::new(PASSWORD, OPERATOR));
    assert!(
        !debug.contains(PASSWORD),
        "Debug leaked the password: {debug}"
    );
    assert!(debug.contains("<redacted>"), "{debug}");
}

#[tokio::test]
async fn server_config_env_wiring_enforces_auth_and_cookie_rules_without_touching_the_process_env()
{
    let data = "C:/v2-auth-test-data";
    let env = MemoryEnv::new()
        .with("PA_V2_DATA_DIR", data)
        .with("PA_V2_BIND", "127.0.0.1:9191")
        .with(ENV_AUTH_PASSWORD, PASSWORD)
        .with(ENV_AUTH_OPERATOR, "ada")
        .with(ENV_AUTH_SESSION_TTL_SECS, "600")
        .with(ENV_AUTH_COOKIE_SECURE, "true");
    let config = V2ServerConfig::from_env_with(&env).unwrap();
    assert_eq!(config.bind, "127.0.0.1:9191".parse::<SocketAddr>().unwrap());
    assert!(config.api_token.is_none());
    let session = config.session_auth.as_ref().expect("session auth enabled");
    assert_eq!(session.operator, "ada");
    assert_eq!(session.session_ttl_secs, 600);
    assert!(session.secure_cookie);
    assert_eq!(config.service.data_dir, std::path::PathBuf::from(data));
    config.validate().unwrap();

    // An empty password is a startup error naming the variable, not a silent open mode.
    let env = MemoryEnv::new()
        .with("PA_V2_DATA_DIR", data)
        .with(ENV_AUTH_PASSWORD, "");
    let error = V2ServerConfig::from_env_with(&env).unwrap_err();
    let message = format!("{error:#}");
    assert!(message.contains(ENV_AUTH_PASSWORD), "{message}");

    // Non-loopback without any auth method is still refused.
    let base_public = MemoryEnv::new()
        .with("PA_V2_DATA_DIR", data)
        .with("PA_V2_BIND", "0.0.0.0:8080");
    let unauthenticated = V2ServerConfig::from_env_with(&base_public).unwrap();
    let error = unauthenticated.validate().unwrap_err();
    let message = format!("{error:#}");
    assert!(message.contains("non-loopback"), "{message}");
    assert!(message.contains("PA_V2_AUTH_PASSWORD"), "{message}");

    // A static token still guards a non-loopback bind (existing semantics).
    let static_only =
        V2ServerConfig::from_env_with(&base_public.clone().with("PA_V2_API_TOKEN", "static-token"))
            .unwrap();
    assert!(static_only.session_auth.is_none());
    static_only.validate().unwrap();

    // Session auth alone guards a non-loopback bind; cookies default to Secure.
    let public_session =
        V2ServerConfig::from_env_with(&base_public.clone().with(ENV_AUTH_PASSWORD, PASSWORD))
            .unwrap();
    let session = public_session.session_auth.as_ref().unwrap();
    assert!(session.secure_cookie);
    assert!(!session.allow_insecure_cookie);
    public_session.validate().unwrap();

    // Explicit PA_V2_AUTH_COOKIE_SECURE=false is the non-loopback plaintext opt-in.
    let opted_in = V2ServerConfig::from_env_with(
        &base_public
            .clone()
            .with(ENV_AUTH_PASSWORD, PASSWORD)
            .with(ENV_AUTH_COOKIE_SECURE, "false"),
    )
    .unwrap();
    let session = opted_in.session_auth.as_ref().unwrap();
    assert!(!session.secure_cookie);
    assert!(session.allow_insecure_cookie);
    opted_in.validate().unwrap();

    // Both methods configured is valid on a public bind.
    let both = V2ServerConfig::from_env_with(
        &base_public
            .with(ENV_AUTH_PASSWORD, PASSWORD)
            .with("PA_V2_API_TOKEN", "static-token"),
    )
    .unwrap();
    assert!(both.api_token.is_some());
    assert!(both.session_auth.is_some());
    both.validate().unwrap();

    // Programmatic V2ServerConfig: insecure cookies on a public bind are
    // refused unless explicitly opted in.
    let dir = tempfile::tempdir().unwrap();
    let mut config = V2ServerConfig {
        bind: "0.0.0.0:8080".parse().unwrap(),
        api_token: None,
        session_auth: Some(V2SessionAuthConfig::new(PASSWORD, OPERATOR)),
        service: V2Config::new(dir.path(), ProviderSettings::default()),
    };
    let error = config.validate().unwrap_err();
    let message = format!("{error:#}");
    assert!(message.contains("non-loopback"), "{message}");
    assert!(!message.contains(PASSWORD), "{message}");
    config.session_auth =
        Some(V2SessionAuthConfig::new(PASSWORD, OPERATOR).with_secure_cookie(false));
    config.validate().unwrap();
    config.bind = "127.0.0.1:8080".parse().unwrap();
    config.session_auth = Some(V2SessionAuthConfig::new(PASSWORD, OPERATOR));
    config.validate().unwrap();

    // V2Service::with_session_auth rejects an empty password at install time.
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let model = CountingModel::new();
    let result = V2Service::new(engine, model, "auth test prompt")
        .with_session_auth(V2SessionAuthConfig::new("", OPERATOR));
    match result {
        Ok(_) => panic!("empty password must be rejected by with_session_auth"),
        Err(error) => {
            let message = format!("{error:#}");
            assert!(message.contains("must not be empty"), "{message}");
        }
    }
}

// ---------------------------------------------------------------------------
// Maintenance write gate (Round 9): operator-session persistence is Engine API
// ---------------------------------------------------------------------------

#[tokio::test]
async fn maintenance_guard_blocks_login_schema_and_persistence_until_release() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;
    let engine = app.service.engine().clone();

    let guard = engine.begin_maintenance().await.unwrap();
    let router = app.router.clone();
    let mut login = tokio::spawn(async move {
        call(
            &router,
            request(
                Method::POST,
                "/v2/session",
                Some(json!({ "password": PASSWORD })),
                &[],
            ),
        )
        .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut login)
            .await
            .is_err(),
        "POST /v2/session must wait while maintenance holds the write gate"
    );

    // Neither schema initialisation nor the login INSERT happened yet.
    let table_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'v2_operator_sessions'",
    )
    .fetch_one(&engine.test_db())
    .await
    .unwrap();
    assert_eq!(
        table_count, 0,
        "schema init must not run during maintenance"
    );

    drop(guard);
    let (status, headers, text) = tokio::time::timeout(Duration::from_secs(5), login)
        .await
        .expect("login must finish after maintenance")
        .expect("login task must not panic");
    assert_eq!(status, StatusCode::OK, "{text}");
    let body = parse_json(&text);
    assert_eq!(body["operator"], OPERATOR);
    let cookies = cookies_from_login(&headers);
    assert_hex_token(&cookies.session);
    assert_hex_token(&cookies.csrf);

    // One login persists exactly one row, hashed, after the release.
    let row: (String, String) =
        sqlx::query_as("SELECT token_hash, csrf_hash FROM v2_operator_sessions")
            .fetch_one(&engine.test_db())
            .await
            .expect("login must persist one session row");
    assert_eq!(row.0, sha256_hex_text(&cookies.session));
    assert_eq!(row.1, sha256_hex_text(&cookies.csrf));
    assert_ne!(
        row.0, cookies.session,
        "raw session token must not be stored"
    );

    // The newly issued cookie authenticates reads as before.
    let cookie_only = [(header::COOKIE.as_str(), cookies.header.as_str())];
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &cookie_only),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(parse_json(&text)["operator"], OPERATOR);
}

#[tokio::test]
async fn maintenance_guard_blocks_logout_revoke_while_session_reads_stay_available() {
    let dir = tempfile::tempdir().unwrap();
    let clock = TestClock::new(BASE_MS);
    let app = AuthApp::start(dir.path(), Some(PASSWORD), None, &clock, None, None).await;
    let engine = app.service.engine().clone();
    let cookies = login_ok(&app, PASSWORD).await;
    let cookie_only = [(header::COOKIE.as_str(), cookies.header.as_str())];
    let session_hash = sha256_hex_text(&cookies.session);

    let guard = engine.begin_maintenance().await.unwrap();
    let router = app.router.clone();
    let cookie_header = cookies.header.clone();
    let csrf = cookies.csrf.clone();
    let mut logout = tokio::spawn(async move {
        call(
            &router,
            request(
                Method::DELETE,
                "/v2/session",
                None,
                &[
                    (header::COOKIE.as_str(), cookie_header.as_str()),
                    (CSRF_HEADER, csrf.as_str()),
                ],
            ),
        )
        .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut logout)
            .await
            .is_err(),
        "DELETE /v2/session must wait while maintenance holds the write gate"
    );

    // The read-only lookup is exempt: a GET still reports the session, and
    // the pending logout has not revoked it.
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &cookie_only),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(parse_json(&text)["operator"], OPERATOR);
    let revoked_at: Option<i64> =
        sqlx::query_scalar("SELECT revoked_at FROM v2_operator_sessions WHERE token_hash = ?")
            .bind(&session_hash)
            .fetch_one(&engine.test_db())
            .await
            .expect("session row exists");
    assert_eq!(
        revoked_at, None,
        "logout must not revoke the session row during maintenance"
    );

    drop(guard);
    let (status, headers, text) = tokio::time::timeout(Duration::from_secs(5), logout)
        .await
        .expect("logout must finish after maintenance")
        .expect("logout task must not panic");
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(parse_json(&text)["status"], "logged_out");
    let cleared = set_cookies(&headers);
    assert_eq!(
        cleared.len(),
        2,
        "logout must clear both cookies: {cleared:?}"
    );
    let revoked_at: Option<i64> =
        sqlx::query_scalar("SELECT revoked_at FROM v2_operator_sessions WHERE token_hash = ?")
            .bind(&session_hash)
            .fetch_one(&engine.test_db())
            .await
            .expect("session row exists");
    assert_eq!(revoked_at, Some(BASE_MS), "logout must persist revocation");

    // The old cookie no longer authenticates after the revoked write landed.
    let (status, _, text) = call(
        &app.router,
        request(Method::GET, "/v2/session", None, &cookie_only),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    assert_eq!(error_code(&text), "unauthorized");
}
