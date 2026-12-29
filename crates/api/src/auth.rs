//! 单用户登录。密码只存在环境变量里，会话令牌只存哈希。

use std::sync::{Arc, Mutex};

use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use personal_agent_common::{hex_signatures_match, now_ms, sha256_hex, AppError};
use personal_agent_database::repo::{
    find_operator_session, insert_operator_session, revoke_operator_session,
};
use serde::Deserialize;
use serde_json::json;

use crate::{ApiError, AppState};

const SESSION_COOKIE: &str = "pa_session";
const CSRF_COOKIE: &str = "pa_csrf";
const FAILURE_WINDOW_MS: i64 = 60_000;
const FAILURE_LIMIT: usize = 8;

#[derive(Clone)]
pub struct AuthGate {
    password: Arc<String>,
    operator_name: String,
    session_ttl_ms: i64,
    failures: Arc<Mutex<Vec<i64>>>,
}

impl std::fmt::Debug for AuthGate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AuthGate")
            .field("operator_name", &self.operator_name)
            .field("session_ttl_ms", &self.session_ttl_ms)
            .finish()
    }
}

impl AuthGate {
    pub fn new(password: String, operator_name: String, session_ttl_ms: i64) -> Self {
        Self {
            password: Arc::new(password),
            operator_name,
            session_ttl_ms,
            failures: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn operator_name(&self) -> &str {
        &self.operator_name
    }

    pub fn session_ttl_ms(&self) -> i64 {
        self.session_ttl_ms
    }

    pub fn check_password(&self, given: &str, now_ms: i64) -> Result<(), AppError> {
        let mut failures = self.failures.lock().unwrap_or_else(|err| err.into_inner());
        failures.retain(|seen| now_ms.saturating_sub(*seen) < FAILURE_WINDOW_MS);
        if failures.len() >= FAILURE_LIMIT {
            return Err(AppError::Overloaded {
                message: "登录尝试过多，请稍后再试".into(),
            });
        }
        let matches = hex_signatures_match(
            &sha256_hex(self.password.as_bytes()),
            &sha256_hex(given.as_bytes()),
        );
        if !matches {
            failures.push(now_ms);
            return Err(AppError::Permission {
                message: "密码不正确".into(),
            });
        }
        failures.clear();
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct Operator {
    pub name: String,
}

#[derive(Clone, Debug)]
pub(crate) struct SessionHash(pub String);

pub async fn guard(
    State(state): State<AppState>,
    mut request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    if state.auth.is_none() {
        request.extensions_mut().insert(Operator {
            name: "local-operator".into(),
        });
        return next.run(request).await;
    }
    let path = request.uri().path().to_string();
    let method = request.method().clone();
    if is_public(&method, &path) {
        return next.run(request).await;
    }
    let Some(token) = read_cookie(request.headers(), SESSION_COOKIE) else {
        return error_response(AppError::Unauthenticated {
            message: "需要登录".into(),
        });
    };
    let token_hash = sha256_hex(token.as_bytes());
    let session = match find_operator_session(&state.db, &token_hash, now_ms()).await {
        Ok(Some(session)) => session,
        Ok(None) => {
            return error_response(AppError::Unauthenticated {
                message: "登录已失效".into(),
            });
        }
        Err(err) => return error_response(err),
    };
    if method_needs_csrf(&method) {
        let provided = request
            .headers()
            .get("x-csrf-token")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        if provided.is_empty()
            || !hex_signatures_match(&session.csrf_hash, &sha256_hex(provided.as_bytes()))
        {
            return error_response(AppError::Permission {
                message: "缺少或无效的 CSRF 令牌".into(),
            });
        }
    }
    request.extensions_mut().insert(Operator {
        name: session.operator_name,
    });
    request.extensions_mut().insert(SessionHash(token_hash));
    next.run(request).await
}

fn is_public(method: &Method, path: &str) -> bool {
    path == "/"
        || path == "/console"
        || path.starts_with("/assets/")
        || path == "/favicon.ico"
        || path == "/api/v1/health"
        || path == "/api/v1/ready"
        || path.starts_with("/api/v1/webhooks/")
        || (path == "/api/v1/session" && (*method == Method::GET || *method == Method::POST))
}

fn method_needs_csrf(method: &Method) -> bool {
    matches!(
        *method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    )
}

fn read_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in raw.split(';') {
        let (key, value) = part.trim().split_once('=')?;
        if key == name {
            let value = value.trim();
            if !value.is_empty() {
                return Some(value.to_string());
            }
        }
    }
    None
}

fn error_response(err: AppError) -> Response {
    ApiError(err).into_response()
}

#[derive(Deserialize)]
pub(crate) struct LoginBody {
    password: String,
}

pub(crate) async fn session_route(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Json<serde_json::Value> {
    if state.auth.is_none() {
        return Json(json!({
            "auth_required": false,
            "authenticated": true,
            "operator": "local-operator"
        }));
    };
    let Some(token) = read_cookie(&headers, SESSION_COOKIE) else {
        return Json(json!({
            "auth_required": true,
            "authenticated": false
        }));
    };
    let token_hash = sha256_hex(token.as_bytes());
    match find_operator_session(&state.db, &token_hash, now_ms()).await {
        Ok(Some(session)) => Json(json!({
            "auth_required": true,
            "authenticated": true,
            "operator": session.operator_name
        })),
        _ => Json(json!({
            "auth_required": true,
            "authenticated": false
        })),
    }
}

pub(crate) async fn login_route(
    State(state): State<AppState>,
    Json(body): Json<LoginBody>,
) -> Result<Response, ApiError> {
    let Some(auth) = state.auth.clone() else {
        return Err(AppError::Validation {
            message: "当前没有启用登录".into(),
        }
        .into());
    };
    auth.check_password(&body.password, now_ms())?;
    let token = random_token()?;
    let csrf = random_token()?;
    let now = now_ms();
    let expires_at = now.saturating_add(auth.session_ttl_ms());
    insert_operator_session(
        &state.db,
        &sha256_hex(token.as_bytes()),
        &sha256_hex(csrf.as_bytes()),
        auth.operator_name(),
        expires_at,
        now,
    )
    .await?;
    let max_age = auth.session_ttl_ms() / 1_000;
    let mut response = Json(json!({
        "operator": auth.operator_name(),
        "csrf_token": csrf,
        "expires_at": expires_at
    }))
    .into_response();
    let headers = response.headers_mut();
    headers.append(
        header::SET_COOKIE,
        cookie_value(&format!(
            "{SESSION_COOKIE}={token}; HttpOnly; SameSite=Strict; Path=/; Max-Age={max_age}"
        ))?,
    );
    headers.append(
        header::SET_COOKIE,
        cookie_value(&format!(
            "{CSRF_COOKIE}={csrf}; SameSite=Strict; Path=/; Max-Age={max_age}"
        ))?,
    );
    Ok(response)
}

pub(crate) async fn logout_route(
    State(state): State<AppState>,
    session: Option<Extension<SessionHash>>,
) -> Result<Response, ApiError> {
    if state.auth.is_none() {
        return Err(AppError::Validation {
            message: "当前没有启用登录".into(),
        }
        .into());
    }
    let Some(Extension(session)) = session else {
        return Err(AppError::Unauthenticated {
            message: "需要登录".into(),
        }
        .into());
    };
    revoke_operator_session(&state.db, &session.0, now_ms()).await?;
    let mut response = Json(json!({ "status": "logged_out" })).into_response();
    let headers = response.headers_mut();
    headers.append(
        header::SET_COOKIE,
        cookie_value(&format!(
            "{SESSION_COOKIE}=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0"
        ))?,
    );
    headers.append(
        header::SET_COOKIE,
        cookie_value(&format!(
            "{CSRF_COOKIE}=; SameSite=Strict; Path=/; Max-Age=0"
        ))?,
    );
    Ok(response)
}

pub(crate) async fn console_page() -> Response {
    web_response("index.html")
}

pub(crate) async fn web_asset(Path(path): Path<String>) -> Response {
    web_response(&format!("assets/{path}"))
}

fn web_response(path: &str) -> Response {
    use include_dir::{include_dir, Dir};
    static WEB: Dir<'_> = include_dir!("$CARGO_MANIFEST_DIR/../../web/dist");
    let Some(file) = WEB.get_file(path) else {
        return (StatusCode::NOT_FOUND, "页面不存在").into_response();
    };
    let content_type = if path.ends_with(".js") {
        "text/javascript; charset=utf-8"
    } else if path.ends_with(".css") {
        "text/css; charset=utf-8"
    } else {
        "text/html; charset=utf-8"
    };
    (
        [
            ("content-type", content_type),
            ("cache-control", "no-store"),
            ("x-content-type-options", "nosniff"),
            ("x-frame-options", "DENY"),
            ("referrer-policy", "no-referrer"),
            (
                "content-security-policy",
                "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'",
            ),
            (
                "permissions-policy",
                "camera=(), microphone=(), geolocation=(), payment=(), usb=()",
            ),
        ],
        file.contents(),
    )
        .into_response()
}

fn random_token() -> Result<String, AppError> {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes).map_err(|_| AppError::Internal {
        message: "系统随机数不可用".into(),
    })?;
    Ok(hex::encode(bytes))
}

fn cookie_value(value: &str) -> Result<header::HeaderValue, ApiError> {
    header::HeaderValue::from_str(value).map_err(|_| {
        AppError::Internal {
            message: "无法写入会话 Cookie".into(),
        }
        .into()
    })
}

#[cfg(test)]
mod web_security_tests {
    use super::*;
    use axum::body::to_bytes;

    #[tokio::test]
    async fn console_html_carries_security_headers() {
        let response = console_page().await;
        assert_eq!(response.status(), StatusCode::OK);
        let headers = response.headers();
        let value = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
        assert_eq!(value("content-type"), Some("text/html; charset=utf-8"));
        assert_eq!(value("cache-control"), Some("no-store"));
        assert_eq!(value("x-content-type-options"), Some("nosniff"));
        assert_eq!(value("x-frame-options"), Some("DENY"));
        assert_eq!(value("referrer-policy"), Some("no-referrer"));
        assert_eq!(
            value("content-security-policy"),
            Some("default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
        );
        assert_eq!(
            value("permissions-policy"),
            Some("camera=(), microphone=(), geolocation=(), payment=(), usb=()")
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let html = String::from_utf8(body.to_vec()).unwrap();
        assert!(html.contains("assets/"), "{html}");
    }
}
