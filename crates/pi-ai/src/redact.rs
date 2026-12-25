//! Secret wrappers and redaction helpers for errors, headers, and diagnostics.
//!
//! Model metadata never contains credentials. Secrets live only inside
//! [SecretString] or provider request builders and must be redacted before a
//! value can reach an error message, tracing event, or assistant message.

use std::fmt;

/// Replacement token used wherever credential material was removed.
pub const REDACTED: &str = "[REDACTED]";

/// Opaque API key or access token whose Debug/Display forms never reveal it.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretString(String);

impl SecretString {
    /// Wrap a credential value.
    pub fn new(secret: impl Into<String>) -> Self {
        Self(secret.into())
    }

    /// Borrow the raw value. Call only when placing it in an auth header.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    /// Length of the secret. Useful for validation without revealing bytes.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the secret is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretString(")?;
        f.write_str(REDACTED)?;
        f.write_str(")")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

/// Redact diagnostic text using a list of known secrets plus token-shaped
/// patterns (Bearer credentials, OpenAI-style "sk-" keys, Google "AIza" keys).
///
/// This is defence in depth: callers still must not log raw headers or bodies.
pub fn redact_diagnostic(text: &str, secrets: &[&str]) -> String {
    let mut out = text.to_owned();
    for secret in secrets {
        if !secret.is_empty() {
            out = out.replace(secret, REDACTED);
        }
    }
    out = redact_token_prefix(&out, "Bearer ");
    out = redact_token_prefix(&out, "bearer ");
    out = redact_prefixed_run(&out, "sk-");
    out = redact_prefixed_run(&out, "AIza");
    out
}

fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '~' | '+' | '/' | '=')
}

fn redact_token_prefix(text: &str, prefix: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(pos) = rest.find(prefix) {
        out.push_str(&rest[..pos]);
        out.push_str(prefix);
        let after = &rest[pos + prefix.len()..];
        let end = after
            .find(|c: char| !is_token_char(c))
            .unwrap_or(after.len());
        if end > 0 && !after[..end].contains(REDACTED) {
            out.push_str(REDACTED);
        }
        rest = &after[end..];
    }
    out.push_str(rest);
    out
}

fn redact_prefixed_run(text: &str, prefix: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(pos) = rest.find(prefix) {
        out.push_str(&rest[..pos]);
        out.push_str(prefix);
        let after = &rest[pos + prefix.len()..];
        let end = after
            .find(|c: char| !is_token_char(c))
            .unwrap_or(after.len());
        if end == 0 || after[..end].contains(REDACTED) {
            out.push_str(&after[..end]);
        } else {
            out.push_str(REDACTED);
        }
        rest = &after[end..];
    }
    out.push_str(rest);
    out
}

/// Strip credentials and queries from a URL before it is logged.
///
/// Query parameters are removed wholesale because some providers historically
/// accepted keys there; the fragment is removed for the same reason.
pub fn sanitize_url_for_log(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(mut parsed) => {
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
            parsed.set_query(None);
            parsed.set_fragment(None);
            parsed.to_string()
        }
        Err(_) => REDACTED.to_owned(),
    }
}
