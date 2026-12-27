//! Real model-provider wiring for the V2 service.
//!
//! The API never fabricates a model or falls back to V1's model gateway. A
//! [`personal_agent_pi_ai::Provider`] is resolved from the bundled pi-ai preset
//! catalog (or registered on the fly for an OpenAI-/Anthropic-compatible custom
//! endpoint), and its API key is read at request time from an environment
//! variable through [`EnvCredentialResolver`]. Missing credentials are rejected
//! at startup with a message that names the provider and variable, never a value.

use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use personal_agent_pi_ai::{
    default_env_var_name, ApiKind, CompatibleModel, EnvCredentialResolver, EnvSource, MemoryEnv,
    ProcessEnv, Provider, ProviderRegistry,
};

/// Model reference or model id. Required.
pub const ENV_MODEL: &str = "PA_V2_MODEL";
/// Provider id. Required with a bare model id for presets; optional for custom endpoints (default `custom`).
pub const ENV_PROVIDER: &str = "PA_V2_PROVIDER";
/// Base URL of an OpenAI-/Anthropic-compatible custom endpoint. Optional.
pub const ENV_BASE_URL: &str = "PA_V2_BASE_URL";
/// Wire family of the custom endpoint: `openai-completions` (default) or `anthropic-messages`.
pub const ENV_API: &str = "PA_V2_API";
/// Name of the environment variable that holds the provider's API key.
pub const ENV_API_KEY_ENV: &str = "PA_V2_API_KEY_ENV";
/// Default API key variable name for custom providers when no provider-specific
/// default exists. (Presets use OPENAI_API_KEY / ANTHROPIC_API_KEY / GEMINI_API_KEY.)
pub const ENV_API_KEY: &str = "PA_V2_API_KEY";

/// Raw provider selector values, normally read from `PA_V2_*` environment variables.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProviderSettings {
    pub model: Option<String>,
    pub provider: Option<String>,
    pub base_url: Option<String>,
    pub api: Option<String>,
    pub api_key_env: Option<String>,
}

impl ProviderSettings {
    /// Read selector values from the process environment. Empty values count as unset.
    pub fn from_env() -> Self {
        Self::from_env_with(&ProcessEnv)
    }

    /// Read selector values from an injected environment source. Empty or
    /// whitespace-only values count as unset, matching [`ProviderSettings::from_env`].
    pub fn from_env_with(env: &dyn EnvSource) -> Self {
        Self {
            model: env_nonempty_in(env, ENV_MODEL),
            provider: env_nonempty_in(env, ENV_PROVIDER),
            base_url: env_nonempty_in(env, ENV_BASE_URL),
            api: env_nonempty_in(env, ENV_API),
            api_key_env: env_nonempty_in(env, ENV_API_KEY_ENV),
        }
    }
}

/// Trimmed, non-empty value from an injected environment source.
pub(crate) fn env_nonempty_in(env: &dyn EnvSource, name: &str) -> Option<String> {
    env.get(name)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

struct LookupEnv<F>(F);

impl<F> EnvSource for LookupEnv<F>
where
    F: Fn(&str) -> Option<String> + Send + Sync,
{
    fn get(&self, name: &str) -> Option<String> {
        (self.0)(name)
    }
}

/// Build a real pi-ai `Provider` from the process environment.
pub fn build_provider(settings: &ProviderSettings) -> Result<Provider> {
    let source: Arc<dyn EnvSource> = Arc::new(LookupEnv(|name: &str| std::env::var(name).ok()));
    build_provider_with_source(settings, source)
}

/// Build a real pi-ai `Provider` against an injected in-memory environment.
/// Used by tests and embedders so process-global environment is never mutated.
pub fn build_provider_with_env(settings: &ProviderSettings, env: &MemoryEnv) -> Result<Provider> {
    build_provider_with_source(settings, Arc::new(env.clone()))
}

/// Build a real pi-ai `Provider` against any [`EnvSource`].
pub fn build_provider_with_source(
    settings: &ProviderSettings,
    source: Arc<dyn EnvSource>,
) -> Result<Provider> {
    let model_ref = settings
        .model
        .as_deref()
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .ok_or_else(|| {
            anyhow!(
                "{ENV_MODEL} is required: set it to 'provider/model' for a bundled preset (for example 'openai/gpt-4o-mini') or to a model id with {ENV_BASE_URL} for a custom endpoint"
            )
        })?;
    let mut registry = ProviderRegistry::builtin();
    let base_url = settings
        .base_url
        .as_deref()
        .map(str::trim)
        .filter(|url| !url.is_empty());
    let (reference, provider_id) = match base_url {
        Some(base_url) => {
            let (prefix, model_id) = match model_ref.split_once('/') {
                Some((prefix, model_id)) if !prefix.is_empty() && !model_id.is_empty() => {
                    (Some(prefix), model_id)
                }
                _ => (None, model_ref),
            };
            let provider_id = settings
                .provider
                .as_deref()
                .map(str::trim)
                .filter(|provider| !provider.is_empty())
                .or(prefix)
                .unwrap_or("custom")
                .to_owned();
            let api_name = settings
                .api
                .as_deref()
                .map(str::trim)
                .filter(|api| !api.is_empty())
                .unwrap_or("openai-completions");
            let api: ApiKind = api_name
                .parse()
                .map_err(|error: String| anyhow!("invalid {ENV_API}: {error}"))?;
            if !api.supports_compatible_endpoints() {
                bail!(
                    "{ENV_API} '{api}' does not support custom endpoints; use 'openai-completions' or 'anthropic-messages'"
                );
            }
            registry
                .register_compatible(
                    &provider_id,
                    api,
                    base_url,
                    &[CompatibleModel::new(model_id)],
                )
                .with_context(|| {
                    format!("invalid custom endpoint provider '{provider_id}' at {base_url}")
                })?;
            (format!("{provider_id}/{model_id}"), provider_id)
        }
        None => {
            let reference = match model_ref.split_once('/') {
                Some((prefix, model_id)) if !prefix.is_empty() && !model_id.is_empty() => {
                    model_ref.to_owned()
                }
                _ => match settings
                    .provider
                    .as_deref()
                    .map(str::trim)
                    .filter(|provider| !provider.is_empty())
                {
                    Some(provider) => format!("{provider}/{model_ref}"),
                    None => bail!(
                        "{ENV_MODEL} must be a 'provider/model' reference for the bundled pi-ai catalog (for example 'openai/gpt-4o-mini'); got '{model_ref}'. Set {ENV_BASE_URL} to use a custom endpoint."
                    ),
                },
            };
            let spec = registry.resolve(&reference).ok_or_else(|| {
                anyhow!(
                    "unknown pi-ai model reference '{reference}': check {ENV_MODEL}/{ENV_PROVIDER} against the bundled catalog, or set {ENV_BASE_URL} for a custom endpoint"
                )
            })?;
            (reference, spec.provider.clone())
        }
    };

    let key_env = settings
        .api_key_env
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .or_else(|| default_env_var_name(&provider_id).map(str::to_owned))
        .unwrap_or_else(|| ENV_API_KEY.to_owned());
    if !is_env_var_name(&key_env) {
        bail!("API key variable name '{key_env}' is not a valid environment variable name (use letters, digits and '_')");
    }
    match source.get(&key_env) {
        None => bail!(
            "missing API key for provider '{provider_id}': set environment variable {key_env} (or point {ENV_API_KEY_ENV} at the variable that holds the key)"
        ),
        Some(value) if value.trim().is_empty() => bail!(
            "environment variable {key_env} for provider '{provider_id}' is empty; set it to the API key"
        ),
        Some(value) if value.trim() != value => bail!(
            "environment variable {key_env} for provider '{provider_id}' has surrounding whitespace; store the key verbatim"
        ),
        Some(_) => {}
    }

    let resolver = EnvCredentialResolver::new(source).bind(provider_id, key_env);
    let provider = Provider::from_registry(&registry, &reference, Arc::new(resolver))
        .map_err(|error| anyhow!("failed to build pi-ai provider for '{reference}': {error}"))?;
    tracing::info!(
        provider = %provider.model().provider,
        model = %provider.model().id,
        api = %provider.model().api.as_str(),
        "pi-ai provider configured"
    );
    Ok(provider)
}

fn is_env_var_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}
