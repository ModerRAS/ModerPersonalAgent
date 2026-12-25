//! Credential abstraction kept separate from model catalog metadata.
//!
//! The default resolver reads API keys from environment variables named after
//! the provider. Future OAuth or protected-file stores implement
//! [CredentialProvider] and may return [Credential::Bearer]; no browser login,
//! token refresh, or real user credential file is implemented in this crate.

use crate::redact::SecretString;
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// Resolved credential material. Debug output never contains the secret.
#[derive(Clone, PartialEq, Eq)]
pub enum Credential {
    /// Provider-issued API key. Adapters map it to their native header
    /// (Bearer authorization for OpenAI, x-api-key for Anthropic,
    /// x-goog-api-key for Google).
    ApiKey(SecretString),
    /// OAuth-style bearer access token. Future OAuth providers return this
    /// variant; adapters send it as an Authorization: Bearer header.
    Bearer(SecretString),
}

impl Credential {
    /// Borrow the underlying secret for header construction.
    pub fn secret(&self) -> &SecretString {
        match self {
            Self::ApiKey(secret) | Self::Bearer(secret) => secret,
        }
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ApiKey(_) => f.write_str("Credential::ApiKey([REDACTED])"),
            Self::Bearer(_) => f.write_str("Credential::Bearer([REDACTED])"),
        }
    }
}

/// Credential resolution failures. Messages name the provider and variable,
/// never the secret value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AuthError {
    #[error("no credential binding configured for provider '{provider}'")]
    NoBinding { provider: String },
    #[error("provider '{provider}' binds an invalid environment variable name")]
    InvalidBinding { provider: String },
    #[error("environment variable '{var_name}' for provider '{provider}' is not set")]
    MissingEnv { provider: String, var_name: String },
    #[error("environment variable '{var_name}' for provider '{provider}' is empty")]
    EmptyEnv { provider: String, var_name: String },
    #[error("environment variable '{var_name}' for provider '{provider}' contains control characters or surrounding whitespace")]
    MalformedEnv { provider: String, var_name: String },
    #[error("credential backend for provider '{provider}' is unavailable: {message}")]
    Unavailable { provider: String, message: String },
}

/// Async credential source consumed by provider streams.
///
/// Implementations for future OAuth or protected credential files should
/// return [AuthError::Unavailable] when the backend cannot currently answer;
/// adapters never fall back to a different account or environment value.
#[async_trait]
pub trait CredentialProvider: Send + Sync {
    /// Resolve the credential for one provider id.
    async fn resolve(&self, provider: &str) -> Result<Credential, AuthError>;
}

/// Environment lookup abstraction so tests never touch the process environment.
pub trait EnvSource: Send + Sync {
    /// Return the raw value of one environment variable, if present.
    fn get(&self, name: &str) -> Option<String>;
}

/// Reads the real process environment. Used by production resolvers only.
#[derive(Debug, Default, Clone, Copy)]
pub struct ProcessEnv;

impl EnvSource for ProcessEnv {
    fn get(&self, name: &str) -> Option<String> {
        std::env::var(name).ok()
    }
}

/// In-memory environment map for configuration injection and tests.
#[derive(Clone, Default)]
pub struct MemoryEnv {
    vars: BTreeMap<String, String>,
}

impl MemoryEnv {
    /// Create an empty environment.
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert one variable and return the updated map.
    pub fn with(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.vars.insert(name.into(), value.into());
        self
    }

    /// Insert one variable.
    pub fn set(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.vars.insert(name.into(), value.into());
    }
}

impl EnvSource for MemoryEnv {
    fn get(&self, name: &str) -> Option<String> {
        self.vars.get(name).cloned()
    }
}

impl fmt::Debug for MemoryEnv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryEnv")
            .field("variables", &self.vars.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// Default environment variable names for the built-in preset providers.
///
/// Custom providers must be bound explicitly with [EnvCredentialResolver::bind].
pub fn default_env_var_name(provider: &str) -> Option<&'static str> {
    match provider {
        "openai" => Some("OPENAI_API_KEY"),
        "anthropic" => Some("ANTHROPIC_API_KEY"),
        "google" => Some("GEMINI_API_KEY"),
        _ => None,
    }
}

/// Resolves API keys by referencing environment variables, never values stored
/// in model metadata. Custom providers require an explicit binding.
#[derive(Clone)]
pub struct EnvCredentialResolver {
    source: Arc<dyn EnvSource>,
    bindings: BTreeMap<String, String>,
}

impl EnvCredentialResolver {
    /// Create a resolver over an injected environment source.
    pub fn new(source: Arc<dyn EnvSource>) -> Self {
        Self {
            source,
            bindings: BTreeMap::new(),
        }
    }

    /// Create a resolver over the real process environment.
    pub fn process() -> Self {
        Self::new(Arc::new(ProcessEnv))
    }

    /// Bind a provider id to an environment variable name.
    pub fn bind(mut self, provider: impl Into<String>, env_var: impl Into<String>) -> Self {
        self.bindings.insert(provider.into(), env_var.into());
        self
    }

    fn env_var_for(&self, provider: &str) -> Result<&str, AuthError> {
        if let Some(var) = self.bindings.get(provider) {
            return Ok(var.as_str());
        }
        default_env_var_name(provider).ok_or_else(|| AuthError::NoBinding {
            provider: provider.to_owned(),
        })
    }
}

fn valid_env_var_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[async_trait]
impl CredentialProvider for EnvCredentialResolver {
    async fn resolve(&self, provider: &str) -> Result<Credential, AuthError> {
        let var_name = self.env_var_for(provider)?;
        let var_name_owned = var_name.to_owned();
        if !valid_env_var_name(var_name) {
            return Err(AuthError::InvalidBinding {
                provider: provider.to_owned(),
            });
        }
        let raw = self
            .source
            .get(var_name)
            .ok_or_else(|| AuthError::MissingEnv {
                provider: provider.to_owned(),
                var_name: var_name_owned.clone(),
            })?;
        if raw.is_empty() {
            return Err(AuthError::EmptyEnv {
                provider: provider.to_owned(),
                var_name: var_name_owned,
            });
        }
        if raw.trim() != raw
            || raw
                .chars()
                .any(|c| c.is_control() || c == '\r' || c == '\n')
        {
            return Err(AuthError::MalformedEnv {
                provider: provider.to_owned(),
                var_name: var_name_owned,
            });
        }
        Ok(Credential::ApiKey(SecretString::new(raw)))
    }
}
