//! Embedded operator console assets served by the V2 API process.
//!
//! `web/dist` is tracked in the repository and rebuilt by the web-dist CI job;
//! embedding keeps the V2 binary self-contained just like the frozen V1 API.
//! Static files are public so the login page can load before authentication;
//! all `/v2` control-plane routes remain authenticated by their own layer.

use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use include_dir::{include_dir, Dir};

use crate::error::ApiError;

static WEB: Dir<'_> = include_dir!("$CARGO_MANIFEST_DIR/../../web/dist");

const CONSOLE_CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'";
const CONSOLE_PERMISSIONS_POLICY: &str =
    "camera=(), microphone=(), geolocation=(), payment=(), usb=()";

/// `GET /` and `GET /console`: the tracked React console entry page.
pub(crate) async fn console_page() -> Result<Response, ApiError> {
    web_response("index.html")
}

/// `GET /assets/*path`: one embedded asset below `web/dist/assets`.
pub(crate) async fn web_asset(Path(path): Path<String>) -> Result<Response, ApiError> {
    if !valid_asset_path(&path) {
        return Err(ApiError::not_found("asset not found"));
    }
    web_response(&format!("assets/{path}"))
}

/// Only safe relative path segments are accepted; traversal, absolute paths,
/// empty segments, control/space characters and overlong inputs are rejected.
fn valid_asset_path(path: &str) -> bool {
    if path.is_empty() || path.len() > 256 || path.starts_with('/') || path.contains('\\') {
        return false;
    }
    path.split('/').all(|segment| {
        !segment.is_empty()
            && segment != "."
            && segment != ".."
            && segment
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    })
}

fn web_response(path: &str) -> Result<Response, ApiError> {
    let Some(file) = WEB.get_file(path) else {
        return Err(ApiError::not_found("asset not found"));
    };
    let content_type = content_type(path);
    Ok((
        StatusCode::OK,
        [
            ("content-type", content_type),
            ("cache-control", "no-store"),
            ("x-content-type-options", "nosniff"),
            ("x-frame-options", "DENY"),
            ("referrer-policy", "no-referrer"),
            ("content-security-policy", CONSOLE_CSP),
            ("permissions-policy", CONSOLE_PERMISSIONS_POLICY),
        ],
        file.contents(),
    )
        .into_response())
}

fn content_type(path: &str) -> &'static str {
    match path.rsplit('.').next().unwrap_or_default() {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" | "map" => "application/json; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use axum::http::header;

    fn assert_console_security_headers(headers: &header::HeaderMap) {
        let value = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
        assert_eq!(value("cache-control"), Some("no-store"));
        assert_eq!(value("x-content-type-options"), Some("nosniff"));
        assert_eq!(value("x-frame-options"), Some("DENY"));
        assert_eq!(value("referrer-policy"), Some("no-referrer"));
        assert_eq!(value("content-security-policy"), Some(CONSOLE_CSP));
        assert_eq!(
            value("permissions-policy"),
            Some(CONSOLE_PERMISSIONS_POLICY)
        );
    }

    #[tokio::test]
    async fn console_and_assets_are_served_from_embedded_dist() {
        let response = console_page().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/html; charset=utf-8"
        );
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(
            response.headers()[header::X_CONTENT_TYPE_OPTIONS],
            "nosniff"
        );
        assert_console_security_headers(response.headers());
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let html = String::from_utf8(body.to_vec()).unwrap();
        assert!(html.contains("assets/"), "{html}");

        let file = WEB
            .get_dir("assets")
            .expect("web/dist/assets exists")
            .files()
            .next()
            .expect("web/dist/assets has a file");
        let name = file
            .path()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        let extension = file.path().extension().unwrap().to_str().unwrap();
        let response = web_asset(Path(name)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let expected = match extension {
            "js" => "text/javascript; charset=utf-8",
            "css" => "text/css; charset=utf-8",
            other => panic!("unexpected embedded asset extension: {other}"),
        };
        assert_eq!(response.headers()[header::CONTENT_TYPE], expected);
        assert_eq!(
            response.headers()[header::X_CONTENT_TYPE_OPTIONS],
            "nosniff"
        );
        assert_console_security_headers(response.headers());
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(bytes.as_ref(), file.contents());
        let script = WEB
            .get_dir("assets")
            .expect("web/dist/assets exists")
            .files()
            .find(|file| {
                file.path()
                    .extension()
                    .and_then(|extension| extension.to_str())
                    == Some("js")
            })
            .expect("web/dist/assets has a JS bundle");
        let script = String::from_utf8_lossy(script.contents());
        assert!(
            script.contains("单操作员模式"),
            "V2 console must disclose the single-operator boundary"
        );
    }

    #[tokio::test]
    async fn missing_or_unsafe_asset_paths_are_json_404() {
        for bad in [
            "missing.js",
            "../index.html",
            "nested/file.js",
            "bad name.js",
            "",
        ] {
            let error = web_asset(Path(bad.to_owned())).await.unwrap_err();
            assert_eq!(error.status, StatusCode::NOT_FOUND, "{bad:?}");
            assert_eq!(error.code, "not_found", "{bad:?}");
            assert_eq!(error.message, "asset not found", "{bad:?}");
        }
        assert!(!valid_asset_path("..\\index.html"));
        assert!(valid_asset_path("index-abc123.js"));
    }
}
