//! Optional single-operator password session authentication for the V2 HTTP API.
//!
//! The layer is a V1-comparable, single-operator login: one password configured
//! through PA_V2_AUTH_PASSWORD or an embedded V2SessionAuthConfig, opaque random
//! session and CSRF tokens (32 bytes from the OS CSPRNG), SHA-256 hashes only in
//! SQLite, HttpOnly session cookies, SameSite=Strict, CSRF protected mutations
//! for cookie-authenticated requests, and a process-global login failure window.
//!
//! Auth modes (decided per request by the middleware):
//! - no static token and no session auth: open mode (loopback embedders only);
//! - static token only: every protected route requires Authorization: Bearer;
//! - session auth only: a valid pa_session cookie is required;
//! - both: an explicit Authorization header is validated strictly as a static
//!   bearer token (never falls back to a cookie); without that header a valid
//!   session cookie authenticates and unsafe methods require X-CSRF-Token.
//!
//! POST /v2/session is the only public v2 route (login). GET /v2/session and
//! DELETE /v2/session go through the same middleware as every other v2 route.
//! Static bearer clients never need CSRF because a bearer token is explicit
//! per-request credentials, not ambient cookie auth.

use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, bail, Context, Result};
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use personal_agent_pi_ai::EnvSource;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqlitePool};

use crate::error::ApiError;
use crate::http::ApiJson;
use crate::service::V2Service;

/// Environment variable holding the operator password. Setting it to a
/// non-empty value enables session authentication; unset disables it.
pub const ENV_AUTH_PASSWORD: &str = "PA_V2_AUTH_PASSWORD";
/// Operator display name (default operator).
pub const ENV_AUTH_OPERATOR: &str = "PA_V2_AUTH_OPERATOR";
/// Session lifetime in seconds (default 43200, maximum 31536000).
pub const ENV_AUTH_SESSION_TTL_SECS: &str = "PA_V2_AUTH_SESSION_TTL_SECS";
/// Cookie Secure attribute: unset means non-loopback binds are Secure and
/// loopback binds are plain; false on a non-loopback bind is an explicit
/// plaintext-cookie opt-in.
pub const ENV_AUTH_COOKIE_SECURE: &str = "PA_V2_AUTH_COOKIE_SECURE";

/// Default operator display name.
pub const DEFAULT_OPERATOR: &str = "operator";
/// Default session lifetime: 12 hours, matching V1.
pub const DEFAULT_SESSION_TTL_SECS: u64 = 43_200;
/// Upper bound for a session lifetime: one year.
pub const MAX_SESSION_TTL_SECS: u64 = 31_536_000;
/// Minimum password length in Unicode scalar values, matching V1.
pub const MIN_PASSWORD_CHARS: usize = 8;
/// Maximum accepted login password and configured password length in bytes.
pub const MAX_PASSWORD_BYTES: usize = 1024;
/// Maximum operator display name length in characters.
pub const MAX_OPERATOR_CHARS: usize = 64;
/// Failed logins allowed per sliding window (V1-comparable, process-global).
pub const LOGIN_FAILURE_LIMIT: usize = 8;
/// Sliding window for failed logins.
pub const LOGIN_FAILURE_WINDOW_SECS: u64 = 60;
/// Login JSON body cap in bytes (the password itself is capped at 1024 bytes).
pub const MAX_LOGIN_BODY_BYTES: usize = 4096;
/// Session cookie name, shared with V1.
pub const SESSION_COOKIE: &str = "pa_session";
/// CSRF cookie name, shared with V1.
pub const CSRF_COOKIE: &str = "pa_csrf";
/// CSRF request header required on cookie-authenticated unsafe methods.
pub const CSRF_HEADER: &str = "x-csrf-token";
/// SQLite table holding opaque operator sessions.
pub const SESSION_TABLE: &str = "v2_operator_sessions";
/// Session JSON route path.
pub const SESSION_PATH: &str = "/v2/session";
/// Operator name reported in open mode (no authentication configured).
pub const LOCAL_OPERATOR: &str = "local-operator";

/// Injectable clock returning milliseconds since the Unix epoch.
pub type SessionClock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Default wall-clock source. Uses the same clock as the rest of V2.
pub fn system_clock() -> SessionClock {
    Arc::new(|| personal_agent_pi_ai::now_millis().min(i64::MAX as u64) as i64)
}

/// Configuration for optional single-operator password session auth.
///
/// The password comes from the embedding config or from
/// PA_V2_AUTH_PASSWORD; it is never logged and never written to SQLite.
#[derive(Clone)]
pub struct V2SessionAuthConfig {
    /// Operator password (minimum 8 characters, maximum 1024 UTF-8 bytes).
    pub password: String,
    /// Operator display name (non-empty, at most 64 characters).
    pub operator: String,
    /// Session lifetime in seconds after login.
    pub session_ttl_secs: u64,
    /// Add the Secure attribute to both auth cookies.
    pub secure_cookie: bool,
    /// Explicit acknowledgment that non-Secure cookies may be served on a
    /// non-loopback bind (plain HTTP on a trusted network). New and
    /// env-configured non-loopback configs default this to false; calling
    /// with_secure_cookie(false) or setting PA_V2_AUTH_COOKIE_SECURE=false on
    /// a non-loopback bind opts in.
    pub allow_insecure_cookie: bool,
}

impl fmt::Debug for V2SessionAuthConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("V2SessionAuthConfig")
            .field("password", &"<redacted>")
            .field("operator", &self.operator)
            .field("session_ttl_secs", &self.session_ttl_secs)
            .field("secure_cookie", &self.secure_cookie)
            .field("allow_insecure_cookie", &self.allow_insecure_cookie)
            .finish()
    }
}

impl V2SessionAuthConfig {
    /// Start a config with V1 defaults: TTL 43200 seconds, plain (loopback)
    /// cookies, no non-loopback insecure-cookie opt-in. The operator name is
    /// trimmed. Call validate or install through V2Service to reject an empty
    /// or short password.
    pub fn new(password: impl Into<String>, operator: impl Into<String>) -> Self {
        Self {
            password: password.into(),
            operator: operator.into().trim().to_owned(),
            session_ttl_secs: DEFAULT_SESSION_TTL_SECS,
            secure_cookie: false,
            allow_insecure_cookie: false,
        }
    }

    /// Override the session lifetime in seconds.
    pub fn with_session_ttl_secs(mut self, session_ttl_secs: u64) -> Self {
        self.session_ttl_secs = session_ttl_secs;
        self
    }

    /// Choose whether cookies carry Secure. Passing false is an explicit
    /// opt-in for plaintext cookies (useful behind a TLS-terminating proxy or
    /// on a trusted LAN) and is required for a non-loopback bind to validate.
    pub fn with_secure_cookie(mut self, secure_cookie: bool) -> Self {
        self.secure_cookie = secure_cookie;
        self.allow_insecure_cookie = !secure_cookie;
        self
    }

    /// Validate the configured password, operator and TTL. Never echoes the
    /// password in the returned error.
    pub fn validate(&self) -> Result<()> {
        if self.password.trim().is_empty() {
            bail!(
                "session auth password must not be empty or whitespace (set {ENV_AUTH_PASSWORD} to a non-empty value)"
            );
        }
        if self.password.chars().count() < MIN_PASSWORD_CHARS {
            bail!("session auth password must contain at least {MIN_PASSWORD_CHARS} characters");
        }
        if self.password.len() > MAX_PASSWORD_BYTES {
            bail!("session auth password must be at most {MAX_PASSWORD_BYTES} UTF-8 bytes");
        }
        let operator = self.operator.trim();
        if operator.is_empty() || operator.chars().count() > MAX_OPERATOR_CHARS {
            bail!(
                "session auth operator must be non-empty and at most {MAX_OPERATOR_CHARS} characters"
            );
        }
        if self.session_ttl_secs == 0 || self.session_ttl_secs > MAX_SESSION_TTL_SECS {
            bail!("session auth TTL must be between 1 and {MAX_SESSION_TTL_SECS} seconds");
        }
        Ok(())
    }

    /// Validate against a listen address: refuse non-Secure cookies on a
    /// non-loopback bind unless insecure cookies were explicitly opted into.
    pub fn validate_for_bind(&self, bind: &SocketAddr) -> Result<()> {
        self.validate()?;
        if !bind.ip().is_loopback() && !self.secure_cookie && !self.allow_insecure_cookie {
            bail!(
                "refusing to serve operator session cookies on non-loopback address {bind} without the Secure attribute: use TLS, bind loopback, or explicitly opt in to plaintext cookies with {ENV_AUTH_COOKIE_SECURE}=false"
            );
        }
        Ok(())
    }

    /// Resolve optional session auth from an injected environment source.
    ///
    /// When PA_V2_AUTH_PASSWORD is absent session auth is disabled and the
    /// other auth variables are ignored. When it is present it is validated
    /// here; plaintext cookie defaults follow the bind address (Secure for
    /// non-loopback, plain for loopback). An explicit false for
    /// PA_V2_AUTH_COOKIE_SECURE on a non-loopback bind records the insecure
    /// opt-in; the caller is expected to emit a warning after validate.
    pub fn from_env_with(env: &dyn EnvSource, bind: &SocketAddr) -> Result<Option<Self>> {
        let Some(password) = env.get(ENV_AUTH_PASSWORD) else {
            return Ok(None);
        };
        if password.trim().is_empty() {
            bail!("{ENV_AUTH_PASSWORD} is set but empty or whitespace; unset it to disable operator login or provide a password of at least {MIN_PASSWORD_CHARS} characters");
        }
        let operator = match env.get(ENV_AUTH_OPERATOR) {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    bail!("{ENV_AUTH_OPERATOR} is set but empty; unset it or provide an operator name");
                }
                trimmed.to_owned()
            }
            None => DEFAULT_OPERATOR.to_owned(),
        };
        let session_ttl_secs = match env.get(ENV_AUTH_SESSION_TTL_SECS) {
            Some(raw) => {
                let trimmed = raw.trim();
                trimmed.parse::<u64>().with_context(|| {
                    format!("{ENV_AUTH_SESSION_TTL_SECS} must be a whole number of seconds")
                })?
            }
            None => DEFAULT_SESSION_TTL_SECS,
        };
        let loopback = bind.ip().is_loopback();
        let secure_cookie = match env.get(ENV_AUTH_COOKIE_SECURE) {
            Some(raw) => parse_env_bool(ENV_AUTH_COOKIE_SECURE, raw.trim())?,
            None => !loopback,
        };
        let config = Self {
            password,
            operator,
            session_ttl_secs,
            secure_cookie,
            allow_insecure_cookie: !loopback && !secure_cookie,
        };
        config.validate()?;
        Ok(Some(config))
    }
}

fn parse_env_bool(name: &str, raw: &str) -> Result<bool> {
    match raw.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => bail!("{name} must be true or false (also accepts 1/0, yes/no, on/off)"),
    }
}

/// One active operator session, read from SQLite. All fields are hashes or
/// non-secret metadata; the raw session token is never stored.
#[derive(Debug, Clone)]
pub(crate) struct SessionRecord {
    pub token_hash: String,
    pub csrf_hash: String,
    pub operator: String,
    pub expires_at: i64,
}

/// Authenticated login outcome passed from the session store to the handler.
pub(crate) enum LoginOutcome {
    Authenticated {
        operator: String,
        expires_at: i64,
        csrf_token: String,
        session_token: String,
    },
    InvalidCredentials,
    RateLimited {
        retry_after_secs: u64,
    },
}

#[derive(Debug, Default)]
struct LoginLimiter {
    failures: Vec<i64>,
}

impl LoginLimiter {
    fn window_ms() -> i64 {
        (LOGIN_FAILURE_WINDOW_SECS as i64) * 1000
    }

    fn prune(&mut self, now_ms: i64) {
        let window_ms = Self::window_ms();
        self.failures
            .retain(|seen| now_ms.saturating_sub(*seen) < window_ms);
    }

    fn retry_after_secs(&mut self, now_ms: i64) -> Option<u64> {
        self.prune(now_ms);
        if self.failures.len() < LOGIN_FAILURE_LIMIT {
            return None;
        }
        let window_ms = Self::window_ms();
        let wait_ms = self
            .failures
            .iter()
            .map(|seen| seen.saturating_add(window_ms).saturating_sub(now_ms))
            .min()
            .unwrap_or(window_ms)
            .max(1);
        Some((wait_ms as u64).div_ceil(1000))
    }

    fn record_failure(&mut self, now_ms: i64) {
        self.prune(now_ms);
        if self.failures.len() < LOGIN_FAILURE_LIMIT {
            self.failures.push(now_ms);
        }
    }

    fn clear(&mut self) {
        self.failures.clear();
    }
}

/// Shared in-process session auth state: validated config, injectable clock,
/// bounded failure window and a one-way schema-initialised flag. The limiter
/// lives in process memory and resets on restart, exactly like V1.
pub(crate) struct SessionAuth {
    config: V2SessionAuthConfig,
    clock: SessionClock,
    limiter: Arc<Mutex<LoginLimiter>>,
    schema_ready: Arc<AtomicBool>,
}

impl fmt::Debug for SessionAuth {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SessionAuth")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl SessionAuth {
    pub(crate) fn new(config: V2SessionAuthConfig, clock: SessionClock) -> Result<Self> {
        config.validate()?;
        let mut config = config;
        config.operator = config.operator.trim().to_owned();
        Ok(Self {
            config,
            clock,
            limiter: Arc::new(Mutex::new(LoginLimiter::default())),
            schema_ready: Arc::new(AtomicBool::new(false)),
        })
    }

    pub(crate) fn config(&self) -> &V2SessionAuthConfig {
        &self.config
    }

    pub(crate) fn now_ms(&self) -> i64 {
        (self.clock)()
    }

    /// Create the session table on first use. CREATE TABLE IF NOT EXISTS is
    /// idempotent, so a fresh V2Service on the same data directory reuses the
    /// durable rows without an engine migration.
    pub(crate) async fn ensure_schema(&self, db: &SqlitePool) -> Result<()> {
        if self.schema_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        init_session_store(db).await?;
        self.schema_ready.store(true, Ordering::Release);
        Ok(())
    }

    /// Check the configured password under the bounded login limiter. A
    /// correct password clears the failure window; once the window is full
    /// every attempt (even a correct password) is rate limited before any
    /// password comparison, so 429 never reveals whether the password matched.
    pub(crate) async fn login(&self, db: &SqlitePool, password: &str) -> Result<LoginOutcome> {
        let now = self.now_ms();
        {
            let mut limiter = self
                .limiter
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(retry_after_secs) = limiter.retry_after_secs(now) {
                return Ok(LoginOutcome::RateLimited { retry_after_secs });
            }
            if !password_matches(&self.config.password, password) {
                limiter.record_failure(now);
                return Ok(LoginOutcome::InvalidCredentials);
            }
            limiter.clear();
        }
        self.ensure_schema(db).await?;
        let session_token = random_token().context("failed to generate a session token")?;
        let csrf_token = random_token().context("failed to generate a CSRF token")?;
        let token_hash = sha256_hex(session_token.as_bytes());
        let csrf_hash = sha256_hex(csrf_token.as_bytes());
        let ttl_ms = (self.config.session_ttl_secs as i64).saturating_mul(1000);
        let expires_at = now.saturating_add(ttl_ms);
        sqlx::query("DELETE FROM v2_operator_sessions WHERE expires_at <= ?")
            .bind(now)
            .execute(db)
            .await
            .context("failed to clean expired operator sessions")?;
        sqlx::query(
            "INSERT INTO v2_operator_sessions (token_hash, csrf_hash, operator, created_at, expires_at, revoked_at) VALUES (?, ?, ?, ?, ?, NULL)",
        )
        .bind(&token_hash)
        .bind(&csrf_hash)
        .bind(&self.config.operator)
        .bind(now)
        .bind(expires_at)
        .execute(db)
        .await
        .context("failed to store operator session")?;
        Ok(LoginOutcome::Authenticated {
            operator: self.config.operator.clone(),
            expires_at,
            csrf_token,
            session_token,
        })
    }
}

/// Idempotent session table creation plus an expiry index for cleanup.
pub(crate) async fn init_session_store(db: &SqlitePool) -> Result<()> {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS v2_operator_sessions (token_hash TEXT PRIMARY KEY NOT NULL, csrf_hash TEXT NOT NULL, operator TEXT NOT NULL, created_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, revoked_at INTEGER)",
    )
    .execute(db)
    .await
    .context("failed to create operator session table")?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_v2_operator_sessions_expires_at ON v2_operator_sessions (expires_at)",
    )
    .execute(db)
    .await
    .context("failed to create operator session expiry index")?;
    Ok(())
}

/// Look up a session by raw token: hash it, fetch by primary key, then
/// constant-time compare the stored hash and reject revoked or expired rows.
/// The SQL filters only on the hash; revocation and expiry are checked here
/// against the injectable clock as well.
pub(crate) async fn find_active_session(
    db: &SqlitePool,
    auth: &SessionAuth,
    token: &str,
) -> Result<Option<SessionRecord>> {
    if !is_hex_token(token) {
        return Ok(None);
    }
    let token_hash = sha256_hex(token.as_bytes());
    let row = sqlx::query(
        "SELECT token_hash, csrf_hash, operator, expires_at, revoked_at FROM v2_operator_sessions WHERE token_hash = ?",
    )
    .bind(&token_hash)
    .fetch_optional(db)
    .await
    .context("failed to read operator session")?;
    let Some(row) = row else {
        return Ok(None);
    };
    let stored_hash: String = row.try_get("token_hash").context("invalid session row")?;
    let csrf_hash: String = row.try_get("csrf_hash").context("invalid session row")?;
    let operator: String = row.try_get("operator").context("invalid session row")?;
    let expires_at: i64 = row.try_get("expires_at").context("invalid session row")?;
    let revoked_at: Option<i64> = row.try_get("revoked_at").context("invalid session row")?;
    let now = auth.now_ms();
    let hash_matches = constant_time_eq(stored_hash.as_bytes(), token_hash.as_bytes());
    if !hash_matches || revoked_at.is_some() || expires_at <= now {
        return Ok(None);
    }
    Ok(Some(SessionRecord {
        token_hash: stored_hash,
        csrf_hash,
        operator,
        expires_at,
    }))
}

/// Generate 32 random bytes from the OS CSPRNG and hex-encode them (64 chars).
fn random_token() -> Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes)
        .map_err(|_| anyhow!("the operating system random number generator is unavailable"))?;
    Ok(hex::encode(bytes))
}

fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

fn password_matches(expected: &str, given: &str) -> bool {
    let expected_hash = Sha256::digest(expected.as_bytes());
    let given_hash = Sha256::digest(given.as_bytes());
    constant_time_eq(&expected_hash, &given_hash)
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right) {
        diff |= a ^ b;
    }
    diff == 0
}

fn is_hex_token(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Strictly read one cookie by name. Duplicate occurrences of the named
/// cookie (across one or several Cookie headers), malformed pairs, non-UTF-8
/// header values and quoted/oddly sized tokens are all rejected.
fn single_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    let mut found: Option<String> = None;
    for value in headers.get_all(header::COOKIE) {
        let raw = value.to_str().ok()?;
        for part in raw.split(';') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            let (key, value) = part.split_once('=')?;
            if key.trim() != name {
                continue;
            }
            if found.is_some() {
                return None;
            }
            found = Some(value.trim().to_owned());
        }
    }
    found
}

/// Extract the raw session token from cookies, requiring exactly one valid
/// 64-character lowercase hex pa_session value.
fn session_token_from_headers(headers: &HeaderMap) -> Option<String> {
    let token = single_cookie(headers, SESSION_COOKIE)?;
    is_hex_token(&token).then_some(token)
}

fn csrf_matches(headers: &HeaderMap, expected_csrf_hash: &str) -> bool {
    let mut values = headers.get_all(CSRF_HEADER).iter();
    let Some(value) = values.next() else {
        return false;
    };
    if values.next().is_some() {
        return false;
    }
    let Ok(provided) = value.to_str() else {
        return false;
    };
    if !is_hex_token(provided) {
        return false;
    }
    let provided_hash = sha256_hex(provided.as_bytes());
    constant_time_eq(expected_csrf_hash.as_bytes(), provided_hash.as_bytes())
}

fn bearer_matches(header: Option<&HeaderValue>, expected: &str) -> bool {
    let Some(value) = header.and_then(|value| value.to_str().ok()) else {
        return false;
    };
    let Some((scheme, token)) = value.split_once(' ') else {
        return false;
    };
    scheme.eq_ignore_ascii_case("bearer")
        && constant_time_eq(token.trim().as_bytes(), expected.as_bytes())
}

fn internal_auth_error() -> Response {
    ApiError::internal("internal_error", "authentication storage is unavailable").into_response()
}

fn bearer_unauthorized() -> Response {
    let mut response = ApiError::unauthorized().into_response();
    response
        .headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    response
}

fn session_unauthorized(with_bearer_challenge: bool) -> Response {
    let mut response = ApiError::new(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "missing or invalid operator session",
    )
    .into_response();
    if with_bearer_challenge {
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    response
}

fn csrf_forbidden() -> Response {
    ApiError::new(
        StatusCode::FORBIDDEN,
        "forbidden",
        "missing or invalid CSRF token",
    )
    .into_response()
}

fn no_store(response: &mut Response) {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
}

/// Session-aware authentication middleware for every matched /v2 route.
///
/// POST /v2/session (login) is the only bypass. When at least one auth method
/// is configured, any Authorization header is treated as an explicit request
/// for static bearer auth and never falls back to cookies. Otherwise a
/// configured session auth requires a valid cookie and
/// enforces CSRF on unsafe methods before the request reaches a handler, so a
/// rejected request cannot mutate state or wake an actor. With neither auth
/// configured the request is open (existing loopback behaviour).
pub(crate) async fn require_auth(
    State(service): State<V2Service>,
    request: Request,
    next: Next,
) -> Response {
    let method = request.method().clone();
    // The middleware runs inside the nested /v2 router, where axum exposes
    // the relative path (/session); the router is also reachable through
    // the public /v2/session path. Both spellings are the same login route.
    let path = request.uri().path();
    if method == Method::POST && matches!(path, SESSION_PATH | "/session") {
        return next.run(request).await;
    }
    if request.headers().contains_key(header::AUTHORIZATION) {
        return match service.api_token() {
            Some(expected)
                if bearer_matches(request.headers().get(header::AUTHORIZATION), expected) =>
            {
                next.run(request).await
            }
            Some(_) => bearer_unauthorized(),
            // Open mode (no auth method at all) keeps its old behaviour and
            // ignores unrelated headers. With session auth configured, an
            // explicit Authorization header still never falls back to cookies.
            None if service.session_auth_state().is_none() => next.run(request).await,
            None => ApiError::unauthorized().into_response(),
        };
    }
    if let Some(auth) = service.session_auth_state() {
        let Some(token) = session_token_from_headers(request.headers()) else {
            return session_unauthorized(service.api_token().is_some());
        };
        let db = service.engine().db();
        if let Err(error) = auth.ensure_schema(db).await {
            tracing::error!(%error, "failed to initialise operator session storage");
            return internal_auth_error();
        }
        let session = match find_active_session(db, auth, &token).await {
            Ok(Some(session)) => session,
            Ok(None) => return session_unauthorized(service.api_token().is_some()),
            Err(error) => {
                tracing::error!(%error, "failed to validate operator session");
                return internal_auth_error();
            }
        };
        let unsafe_method = !matches!(method, Method::GET | Method::HEAD | Method::OPTIONS);
        if unsafe_method && !csrf_matches(request.headers(), &session.csrf_hash) {
            return csrf_forbidden();
        }
        return next.run(request).await;
    }
    if service.api_token().is_some() {
        return bearer_unauthorized();
    }
    next.run(request).await
}

fn session_cookie(auth: &SessionAuth, token: &str) -> String {
    let config = auth.config();
    let mut cookie = format!(
        "{SESSION_COOKIE}={token}; HttpOnly; SameSite=Strict; Path=/; Max-Age={}",
        config.session_ttl_secs
    );
    if config.secure_cookie {
        cookie.push_str("; Secure");
    }
    cookie
}

fn csrf_cookie(auth: &SessionAuth, token: &str) -> String {
    let config = auth.config();
    let mut cookie = format!(
        "{CSRF_COOKIE}={token}; SameSite=Strict; Path=/; Max-Age={}",
        config.session_ttl_secs
    );
    if config.secure_cookie {
        cookie.push_str("; Secure");
    }
    cookie
}

fn clear_session_cookie(auth: &SessionAuth) -> String {
    let mut cookie = format!("{SESSION_COOKIE}=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0");
    if auth.config().secure_cookie {
        cookie.push_str("; Secure");
    }
    cookie
}

fn clear_csrf_cookie(auth: &SessionAuth) -> String {
    let mut cookie = format!("{CSRF_COOKIE}=; SameSite=Strict; Path=/; Max-Age=0");
    if auth.config().secure_cookie {
        cookie.push_str("; Secure");
    }
    cookie
}

fn append_cookie(headers: &mut HeaderMap, cookie: &str) -> bool {
    match HeaderValue::from_str(cookie) {
        Ok(value) => {
            headers.append(header::SET_COOKIE, value);
            true
        }
        Err(_) => false,
    }
}

/// Request body for POST /v2/session. The password is never logged or stored.
#[derive(Debug, Deserialize)]
pub struct LoginRequest {
    pub password: String,
}

/// Successful login response. The CSRF token is intentionally readable by the
/// browser client; the raw session token only travels in the HttpOnly cookie.
#[derive(Debug, Serialize)]
pub struct LoginResponse {
    pub operator: String,
    pub csrf_token: String,
    pub expires_at: i64,
}

/// Response for GET /v2/session (authenticated; middleware enforces auth).
#[derive(Debug, Serialize)]
pub struct SessionResponse {
    pub authenticated: bool,
    pub auth_required: bool,
    pub auth_mode: &'static str,
    pub operator: Option<String>,
    pub expires_at: Option<i64>,
    pub csrf_token: Option<String>,
}

/// Response for DELETE /v2/session.
#[derive(Debug, Serialize)]
pub struct LogoutResponse {
    pub status: &'static str,
}

/// POST /v2/session: public login. Verifies the password under the limiter,
/// stores only token hashes, and sets pa_session (HttpOnly) and pa_csrf.
pub(crate) async fn login_session(
    State(service): State<V2Service>,
    ApiJson(body): ApiJson<LoginRequest>,
) -> Response {
    let Some(auth) = service.session_auth_state() else {
        return ApiError::bad_request(
            "invalid_request",
            format!("session authentication is not enabled; set {ENV_AUTH_PASSWORD} to enable it"),
        )
        .into_response();
    };
    if body.password.len() > MAX_PASSWORD_BYTES {
        return ApiError::bad_request(
            "invalid_request",
            format!("password must be at most {MAX_PASSWORD_BYTES} UTF-8 bytes"),
        )
        .into_response();
    }
    let db = service.engine().db();
    match auth.login(db, &body.password).await {
        Ok(LoginOutcome::Authenticated {
            operator,
            expires_at,
            csrf_token,
            session_token,
        }) => {
            let cookies = [
                session_cookie(auth, &session_token),
                csrf_cookie(auth, &csrf_token),
            ];
            let mut response = Json(LoginResponse {
                operator,
                csrf_token,
                expires_at,
            })
            .into_response();
            no_store(&mut response);
            let headers = response.headers_mut();
            for cookie in &cookies {
                if !append_cookie(headers, cookie) {
                    return ApiError::internal(
                        "internal_error",
                        "failed to encode session cookies",
                    )
                    .into_response();
                }
            }
            response
        }
        Ok(LoginOutcome::InvalidCredentials) => ApiError::new(
            StatusCode::UNAUTHORIZED,
            "invalid_credentials",
            "invalid operator credentials",
        )
        .into_response(),
        Ok(LoginOutcome::RateLimited { retry_after_secs }) => {
            let mut response = ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "too_many_requests",
                "too many failed login attempts; retry later",
            )
            .into_response();
            if let Ok(value) = HeaderValue::from_str(&retry_after_secs.max(1).to_string()) {
                response.headers_mut().insert(header::RETRY_AFTER, value);
            }
            response
        }
        Err(error) => {
            tracing::error!(%error, "operator login failed");
            internal_auth_error()
        }
    }
}

async fn lookup_request_session(
    service: &V2Service,
    headers: &HeaderMap,
) -> Result<Option<SessionRecord>, Response> {
    let Some(auth) = service.session_auth_state() else {
        return Ok(None);
    };
    let Some(token) = session_token_from_headers(headers) else {
        return Ok(None);
    };
    let db = service.engine().db();
    if let Err(error) = auth.ensure_schema(db).await {
        tracing::error!(%error, "failed to initialise operator session storage");
        return Err(internal_auth_error());
    }
    find_active_session(db, auth, &token)
        .await
        .map_err(|error| {
            tracing::error!(%error, "failed to validate operator session");
            internal_auth_error()
        })
}

fn session_info_response(session: Option<SessionRecord>, headers: &HeaderMap) -> Response {
    let Some(session) = session else {
        return session_unauthorized(false);
    };
    // Echo the CSRF token for browser reloads only when the readable pa_csrf
    // cookie actually matches this session's stored CSRF hash.
    let csrf_token = single_cookie(headers, CSRF_COOKIE).filter(|candidate| {
        is_hex_token(candidate)
            && constant_time_eq(
                session.csrf_hash.as_bytes(),
                sha256_hex(candidate.as_bytes()).as_bytes(),
            )
    });
    let mut response = Json(SessionResponse {
        authenticated: true,
        auth_required: true,
        auth_mode: "session",
        operator: Some(session.operator),
        expires_at: Some(session.expires_at),
        csrf_token,
    })
    .into_response();
    no_store(&mut response);
    response
}

/// GET /v2/session: operator/session info for the already-authenticated caller.
pub(crate) async fn get_session(State(service): State<V2Service>, headers: HeaderMap) -> Response {
    // Only a configured static bearer token makes Authorization meaningful;
    // open mode ignores the header and reports the local operator.
    if service.api_token().is_some() && headers.contains_key(header::AUTHORIZATION) {
        let mut response = Json(SessionResponse {
            authenticated: true,
            auth_required: true,
            auth_mode: "bearer",
            operator: None,
            expires_at: None,
            csrf_token: None,
        })
        .into_response();
        no_store(&mut response);
        return response;
    }
    if service.session_auth_state().is_some() {
        return match lookup_request_session(&service, &headers).await {
            Ok(session) => session_info_response(session, &headers),
            Err(response) => response,
        };
    }
    let mut response = Json(SessionResponse {
        authenticated: true,
        auth_required: false,
        auth_mode: "none",
        operator: Some(LOCAL_OPERATOR.to_owned()),
        expires_at: None,
        csrf_token: None,
    })
    .into_response();
    no_store(&mut response);
    response
}

/// DELETE /v2/session: revoke the cookie session and clear both auth cookies.
/// Middleware already required CSRF; the handler re-checks it as defense in
/// depth before touching the session row. Static bearer tokens cannot be
/// revoked and do not authenticate logout.
pub(crate) async fn logout_session(
    State(service): State<V2Service>,
    headers: HeaderMap,
) -> Response {
    let Some(auth) = service.session_auth_state() else {
        return ApiError::bad_request("invalid_request", "session authentication is not enabled")
            .into_response();
    };
    if headers.contains_key(header::AUTHORIZATION) {
        return ApiError::bad_request(
            "invalid_request",
            "logout requires an operator session cookie; static bearer tokens cannot be revoked here",
        )
        .into_response();
    }
    let Some(token) = session_token_from_headers(&headers) else {
        return session_unauthorized(service.api_token().is_some());
    };
    let db = service.engine().db();
    if let Err(error) = auth.ensure_schema(db).await {
        tracing::error!(%error, "failed to initialise operator session storage");
        return internal_auth_error();
    }
    let session = match find_active_session(db, auth, &token).await {
        Ok(Some(session)) => session,
        Ok(None) => return session_unauthorized(service.api_token().is_some()),
        Err(error) => {
            tracing::error!(%error, "failed to validate operator session");
            return internal_auth_error();
        }
    };
    if !csrf_matches(&headers, &session.csrf_hash) {
        return csrf_forbidden();
    }
    let now = auth.now_ms();
    if let Err(error) = sqlx::query(
        "UPDATE v2_operator_sessions SET revoked_at = ? WHERE token_hash = ? AND revoked_at IS NULL",
    )
    .bind(now)
    .bind(&session.token_hash)
    .execute(db)
    .await
    {
        tracing::error!(%error, "failed to revoke operator session");
        return internal_auth_error();
    }
    let cookies = [clear_session_cookie(auth), clear_csrf_cookie(auth)];
    let mut response = Json(LogoutResponse {
        status: "logged_out",
    })
    .into_response();
    no_store(&mut response);
    let response_headers = response.headers_mut();
    for cookie in &cookies {
        if !append_cookie(response_headers, cookie) {
            return ApiError::internal("internal_error", "failed to encode session cookies")
                .into_response();
        }
    }
    response
}
