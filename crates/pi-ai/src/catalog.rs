//! Data-driven provider presets, model capabilities, and pricing metadata.
//!
//! Built-in presets live in catalog/providers.json. Applications may merge a
//! JSON overlay or register OpenAI-compatible / Anthropic-compatible endpoints
//! at runtime. Model metadata never stores credentials.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Wire protocol family implemented by a provider adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ApiKind {
    #[serde(rename = "openai-completions")]
    OpenAiCompletions,
    AnthropicMessages,
    GoogleGenerativeAi,
}

impl ApiKind {
    /// Stable identifier used in metadata, JSON, and assistant messages.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiCompletions => "openai-completions",
            Self::AnthropicMessages => "anthropic-messages",
            Self::GoogleGenerativeAi => "google-generative-ai",
        }
    }

    /// Whether this API family may be registered as a compatible endpoint.
    pub fn supports_compatible_endpoints(self) -> bool {
        matches!(self, Self::OpenAiCompletions | Self::AnthropicMessages)
    }
}

impl fmt::Display for ApiKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ApiKind {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "openai-completions" => Ok(Self::OpenAiCompletions),
            "anthropic-messages" => Ok(Self::AnthropicMessages),
            "google-generative-ai" => Ok(Self::GoogleGenerativeAi),
            other => Err(format!("unknown API family '{other}'")),
        }
    }
}

/// Input modality accepted by a model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InputModality {
    Text,
    Image,
}

/// Normalized reasoning/thinking effort levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThinkingLevel {
    Minimal,
    Low,
    Medium,
    High,
}

impl ThinkingLevel {
    /// Wire name shared by the adapters (reasoning_effort, thinking budgets).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Minimal => "minimal",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
        }
    }

    /// Level used when a request enables thinking without a specific level.
    pub fn default_level() -> Self {
        Self::Medium
    }

    /// All four supported levels in ascending order.
    pub fn all() -> Vec<Self> {
        vec![Self::Minimal, Self::Low, Self::Medium, Self::High]
    }
}

/// Request field carrying the output token limit for OpenAI-compatible APIs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MaxTokensField {
    #[serde(rename = "max_completion_tokens")]
    MaxCompletionTokens,
    #[serde(rename = "max_tokens")]
    MaxTokens,
}

impl MaxTokensField {
    /// JSON field name accepted by the upstream API.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MaxCompletionTokens => "max_completion_tokens",
            Self::MaxTokens => "max_tokens",
        }
    }
}

/// Per-million-token prices in millionths of a currency unit (for example
/// 2.5 USD per million tokens = 2_500_000). Costs are derived, never stored
/// as floating point, so accounting is deterministic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct TokenRates {
    pub input_micros_per_million: u64,
    pub output_micros_per_million: u64,
    pub cache_read_micros_per_million: u64,
    pub cache_write_micros_per_million: u64,
}

/// Higher price tier applied when the total prompt token count exceeds the
/// threshold (Gemini 2.5 Pro uses 200_000).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PricingTier {
    pub input_tokens_above: u64,
    pub input_micros_per_million: u64,
    pub output_micros_per_million: u64,
    pub cache_read_micros_per_million: u64,
    pub cache_write_micros_per_million: u64,
}

/// Model pricing table and optional context-length tiers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct Pricing {
    pub input_micros_per_million: u64,
    pub output_micros_per_million: u64,
    pub cache_read_micros_per_million: u64,
    pub cache_write_micros_per_million: u64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub tiers: Vec<PricingTier>,
}

impl Pricing {
    fn rates_for_prompt_tokens(&self, prompt_tokens: u64) -> TokenRates {
        let tier = self
            .tiers
            .iter()
            .filter(|tier| prompt_tokens >= tier.input_tokens_above)
            .max_by_key(|tier| tier.input_tokens_above);
        match tier {
            Some(tier) => TokenRates {
                input_micros_per_million: tier.input_micros_per_million,
                output_micros_per_million: tier.output_micros_per_million,
                cache_read_micros_per_million: tier.cache_read_micros_per_million,
                cache_write_micros_per_million: tier.cache_write_micros_per_million,
            },
            None => TokenRates {
                input_micros_per_million: self.input_micros_per_million,
                output_micros_per_million: self.output_micros_per_million,
                cache_read_micros_per_million: self.cache_read_micros_per_million,
                cache_write_micros_per_million: self.cache_write_micros_per_million,
            },
        }
    }

    /// Compute normalized cost in millionths for one usage record.
    ///
    /// The tier is chosen by total prompt tokens (uncached input + cache reads
    /// + cache writes). Each component is rounded half-up independently.
    pub fn cost_for(&self, usage: &super::Usage) -> super::Cost {
        let prompt_tokens = usage
            .input_tokens
            .saturating_add(usage.cache_read_tokens)
            .saturating_add(usage.cache_write_tokens);
        let rates = self.rates_for_prompt_tokens(prompt_tokens);
        let input = micros(usage.input_tokens, rates.input_micros_per_million);
        let output = micros(usage.output_tokens, rates.output_micros_per_million);
        let cache_read = micros(usage.cache_read_tokens, rates.cache_read_micros_per_million);
        let cache_write = micros(
            usage.cache_write_tokens,
            rates.cache_write_micros_per_million,
        );
        super::Cost {
            input_micros: input,
            output_micros: output,
            cache_read_micros: cache_read,
            cache_write_micros: cache_write,
            total_micros: input
                .saturating_add(output)
                .saturating_add(cache_read)
                .saturating_add(cache_write),
        }
    }
}

fn micros(tokens: u64, rate_micros_per_million: u64) -> u64 {
    let product = tokens as u128 * rate_micros_per_million as u128;
    ((product + 500_000) / 1_000_000).min(u64::MAX as u128) as u64
}

fn default_context_window() -> u64 {
    128_000
}

fn default_max_tokens() -> u64 {
    4_096
}

fn default_true() -> bool {
    true
}

fn default_input() -> Vec<InputModality> {
    vec![InputModality::Text]
}

fn default_name() -> String {
    String::new()
}

/// One model entry in the provider catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelSpec {
    pub id: String,
    pub provider: String,
    #[serde(default = "default_name")]
    pub name: String,
    pub api: ApiKind,
    pub base_url: String,
    #[serde(default = "default_context_window")]
    pub context_window: u64,
    #[serde(default = "default_max_tokens")]
    pub max_tokens: u64,
    #[serde(default)]
    pub reasoning: bool,
    #[serde(default = "default_true")]
    pub tools: bool,
    #[serde(default = "default_input")]
    pub input: Vec<InputModality>,
    /// Reasoning levels this model accepts. Empty for non-reasoning models.
    #[serde(default)]
    pub thinking_levels: Vec<ThinkingLevel>,
    #[serde(default)]
    pub pricing: Pricing,
    /// OpenAI-compatible output-limit field. None means max_completion_tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens_field: Option<MaxTokensField>,
    /// Whether OpenAI-compatible requests ask for streamed usage via
    /// stream_options.include_usage. Defaults to true; custom gateways that
    /// reject stream_options may set false.
    #[serde(default = "default_true")]
    pub stream_usage: bool,
}

impl ModelSpec {
    /// Create a minimal custom model entry with neutral defaults.
    pub fn new(
        provider: impl Into<String>,
        id: impl Into<String>,
        api: ApiKind,
        base_url: impl Into<String>,
    ) -> Self {
        let id = id.into();
        Self {
            name: id.clone(),
            id,
            provider: provider.into(),
            api,
            base_url: base_url.into(),
            context_window: default_context_window(),
            max_tokens: default_max_tokens(),
            reasoning: false,
            tools: true,
            input: default_input(),
            thinking_levels: Vec::new(),
            pricing: Pricing::default(),
            max_tokens_field: None,
            stream_usage: true,
        }
    }

    /// Set the display name.
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Set context window and maximum output tokens.
    pub fn with_limits(mut self, context_window: u64, max_tokens: u64) -> Self {
        self.context_window = context_window;
        self.max_tokens = max_tokens;
        self
    }

    /// Declare reasoning support and supported thinking levels.
    pub fn with_reasoning(mut self, levels: impl IntoIterator<Item = ThinkingLevel>) -> Self {
        self.reasoning = true;
        self.thinking_levels = levels.into_iter().collect();
        self
    }

    /// Set accepted input modalities.
    pub fn with_input(mut self, input: impl IntoIterator<Item = InputModality>) -> Self {
        self.input = input.into_iter().collect();
        self
    }

    /// Set tool-calling support.
    pub fn with_tools(mut self, tools: bool) -> Self {
        self.tools = tools;
        self
    }

    /// Set pricing metadata.
    pub fn with_pricing(mut self, pricing: Pricing) -> Self {
        self.pricing = pricing;
        self
    }

    /// Set the OpenAI-compatible output-limit field.
    pub fn with_max_tokens_field(mut self, field: MaxTokensField) -> Self {
        self.max_tokens_field = Some(field);
        self
    }

    /// Enable or disable streamed usage options for OpenAI-compatible APIs.
    pub fn with_stream_usage(mut self, enabled: bool) -> Self {
        self.stream_usage = enabled;
        self
    }

    /// Fill defaults that depend on other fields without validating.
    pub fn normalized(mut self) -> Self {
        if self.name.is_empty() {
            self.name = self.id.clone();
        }
        if self.reasoning && self.thinking_levels.is_empty() {
            self.thinking_levels = ThinkingLevel::all();
        }
        self
    }

    fn validate(&self) -> Result<(), CatalogError> {
        let invalid = |message: String| CatalogError::InvalidModel {
            provider: self.provider.clone(),
            model: self.id.clone(),
            message,
        };
        if self.id.trim().is_empty() || self.id != self.id.trim() {
            return Err(invalid(
                "model id must be non-empty without surrounding whitespace".to_owned(),
            ));
        }
        if self.id.chars().any(|c| c.is_control() || c.is_whitespace()) {
            return Err(invalid(
                "model id must not contain whitespace or control characters".to_owned(),
            ));
        }
        if self.provider.trim().is_empty() {
            return Err(invalid("provider must be non-empty".to_owned()));
        }
        if !self
            .provider
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Err(invalid(
                "provider must contain only ASCII letters, digits, '-', '_' or '.'".to_owned(),
            ));
        }
        if self.name.trim().is_empty() {
            return Err(invalid("name must be non-empty".to_owned()));
        }
        if self.context_window == 0 {
            return Err(invalid(
                "contextWindow must be greater than zero".to_owned(),
            ));
        }
        if self.max_tokens == 0 {
            return Err(invalid("maxTokens must be greater than zero".to_owned()));
        }
        if self.max_tokens > self.context_window {
            return Err(invalid(
                "maxTokens must not exceed contextWindow".to_owned(),
            ));
        }
        if self.input.is_empty() {
            return Err(invalid("input must list at least one modality".to_owned()));
        }
        if !self.reasoning && !self.thinking_levels.is_empty() {
            return Err(invalid(
                "thinkingLevels must be empty for a non-reasoning model".to_owned(),
            ));
        }
        if self.reasoning && self.thinking_levels.is_empty() {
            return Err(invalid(
                "reasoning models must declare at least one thinking level".to_owned(),
            ));
        }
        validate_base_url(&self.base_url).map_err(invalid)?;
        Ok(())
    }

    /// Validate a model definition after applying defaults.
    pub fn validate_public(&self) -> Result<(), CatalogError> {
        self.clone().normalized().validate()
    }
}

fn validate_base_url(base_url: &str) -> Result<(), String> {
    let parsed =
        url::Url::parse(base_url).map_err(|err| format!("baseUrl is not a valid URL: {err}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err("baseUrl must use http or https".to_owned());
    }
    if parsed.host_str().is_none() {
        return Err("baseUrl must include a host".to_owned());
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("baseUrl must not embed credentials".to_owned());
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err("baseUrl must not include a query string or fragment".to_owned());
    }
    Ok(())
}

/// Catalog and registration errors. Messages never include credentials.
#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("invalid catalog JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid model '{model}' for provider '{provider}': {message}")]
    InvalidModel {
        provider: String,
        model: String,
        message: String,
    },
    #[error("compatible endpoint registration requires openai-completions or anthropic-messages, got '{api}'")]
    UnsupportedCompatibleApi { api: ApiKind },
}

/// Compact description of a custom OpenAI- or Anthropic-compatible model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatibleModel {
    /// Model id as sent to the endpoint.
    pub id: String,
    /// Optional display name (defaults to the id).
    pub name: Option<String>,
    /// Optional context window override.
    pub context_window: Option<u64>,
    /// Optional maximum output token override.
    pub max_tokens: Option<u64>,
    /// Whether the model supports reasoning/thinking.
    pub reasoning: Option<bool>,
    /// Whether the model supports tool calling (defaults to true).
    pub tools: Option<bool>,
    /// Optional input modalities (defaults to text).
    pub input: Option<Vec<InputModality>>,
    /// Optional explicit thinking levels; normalized to all levels if omitted
    /// for a reasoning model.
    pub thinking_levels: Option<Vec<ThinkingLevel>>,
    /// Optional pricing metadata.
    pub pricing: Option<Pricing>,
    /// Optional OpenAI-compatible output-limit field.
    pub max_tokens_field: Option<MaxTokensField>,
    /// Optional streamed usage toggle for OpenAI-compatible APIs.
    pub stream_usage: Option<bool>,
}

impl CompatibleModel {
    /// Create a model description with only an id; other fields use defaults.
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            name: None,
            context_window: None,
            max_tokens: None,
            reasoning: None,
            tools: None,
            input: None,
            thinking_levels: None,
            pricing: None,
            max_tokens_field: None,
            stream_usage: None,
        }
    }

    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    pub fn limits(mut self, context_window: u64, max_tokens: u64) -> Self {
        self.context_window = Some(context_window);
        self.max_tokens = Some(max_tokens);
        self
    }

    pub fn context_window(mut self, context_window: u64) -> Self {
        self.context_window = Some(context_window);
        self
    }

    pub fn max_tokens(mut self, max_tokens: u64) -> Self {
        self.max_tokens = Some(max_tokens);
        self
    }

    pub fn reasoning(mut self, reasoning: bool) -> Self {
        self.reasoning = Some(reasoning);
        self
    }

    pub fn tools(mut self, tools: bool) -> Self {
        self.tools = Some(tools);
        self
    }

    pub fn input(mut self, input: Vec<InputModality>) -> Self {
        self.input = Some(input);
        self
    }

    pub fn thinking_levels(mut self, levels: Vec<ThinkingLevel>) -> Self {
        self.thinking_levels = Some(levels);
        self
    }

    pub fn pricing(mut self, pricing: Pricing) -> Self {
        self.pricing = Some(pricing);
        self
    }

    pub fn max_tokens_field(mut self, field: MaxTokensField) -> Self {
        self.max_tokens_field = Some(field);
        self
    }

    pub fn stream_usage(mut self, enabled: bool) -> Self {
        self.stream_usage = Some(enabled);
        self
    }

    fn into_spec(self, provider: &str, api: ApiKind, base_url: &str) -> ModelSpec {
        let mut spec = ModelSpec::new(provider, self.id, api, base_url);
        if let Some(name) = self.name {
            spec.name = name;
        }
        if let Some(value) = self.context_window {
            spec.context_window = value;
        }
        if let Some(value) = self.max_tokens {
            spec.max_tokens = value;
        }
        if let Some(value) = self.reasoning {
            spec.reasoning = value;
        }
        if let Some(value) = self.tools {
            spec.tools = value;
        }
        if let Some(value) = self.input {
            spec.input = value;
        }
        if let Some(value) = self.thinking_levels {
            spec.thinking_levels = value;
        }
        if let Some(value) = self.pricing {
            spec.pricing = value;
        }
        if let Some(value) = self.max_tokens_field {
            spec.max_tokens_field = Some(value);
        }
        if let Some(value) = self.stream_usage {
            spec.stream_usage = value;
        }
        spec
    }
}

/// Filter accepted by [ProviderRegistry::query].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelFilter {
    pub provider: Option<String>,
    pub api: Option<ApiKind>,
    pub reasoning: Option<bool>,
    pub tools: Option<bool>,
    pub input: Option<InputModality>,
    pub min_context_window: Option<u64>,
    /// Case-insensitive substring matched against id, display name, and provider.
    pub text: Option<String>,
}

impl ModelFilter {
    fn matches(&self, model: &ModelSpec) -> bool {
        if let Some(provider) = &self.provider {
            if &model.provider != provider {
                return false;
            }
        }
        if let Some(api) = self.api {
            if model.api != api {
                return false;
            }
        }
        if let Some(reasoning) = self.reasoning {
            if model.reasoning != reasoning {
                return false;
            }
        }
        if let Some(tools) = self.tools {
            if model.tools != tools {
                return false;
            }
        }
        if let Some(input) = self.input {
            if !model.input.contains(&input) {
                return false;
            }
        }
        if let Some(min_context) = self.min_context_window {
            if model.context_window < min_context {
                return false;
            }
        }
        if let Some(text) = &self.text {
            let needle = text.to_lowercase();
            let hit = model.id.to_lowercase().contains(&needle)
                || model.name.to_lowercase().contains(&needle)
                || model.provider.to_lowercase().contains(&needle);
            if !hit {
                return false;
            }
        }
        true
    }
}

/// Registry of model presets and custom endpoint models.
///
/// Built-in entries are data parsed from the bundled JSON catalog. Overlays
/// replace entries with the same (provider, id) pair and append new ones.
#[derive(Debug, Clone, Default)]
pub struct ProviderRegistry {
    models: Vec<ModelSpec>,
}

const BUILTIN_CATALOG: &str = include_str!("../catalog/providers.json");

impl ProviderRegistry {
    /// An empty registry (useful before registering compatible endpoints).
    pub fn empty() -> Self {
        Self::default()
    }

    /// Load the bundled preset catalog.
    ///
    /// The bundled file is validated by the test suite.
    pub fn builtin() -> Self {
        let specs: Vec<ModelSpec> = serde_json::from_str(BUILTIN_CATALOG)
            .expect("bundled provider catalog must be valid JSON");
        let mut registry = Self::empty();
        for spec in specs {
            registry
                .insert_normalized(spec)
                .expect("bundled provider catalog must contain valid models");
        }
        registry
    }

    fn insert_normalized(&mut self, spec: ModelSpec) -> Result<(), CatalogError> {
        let spec = spec.normalized();
        spec.validate()?;
        if let Some(existing) = self
            .models
            .iter_mut()
            .find(|m| m.provider == spec.provider && m.id == spec.id)
        {
            *existing = spec;
        } else {
            self.models.push(spec);
        }
        Ok(())
    }

    /// Register or replace one model definition.
    pub fn register(&mut self, spec: ModelSpec) -> Result<(), CatalogError> {
        self.insert_normalized(spec)
    }

    /// Merge a JSON array of model definitions over the current registry.
    ///
    /// The merge is atomic: every entry is validated before any is applied.
    /// Unknown JSON fields (including any attempted credential field) are
    /// rejected by serde.
    pub fn merge_json(&mut self, json: &str) -> Result<(), CatalogError> {
        let specs: Vec<ModelSpec> = serde_json::from_str(json)?;
        let mut staged = self.clone();
        for spec in specs {
            staged.insert_normalized(spec)?;
        }
        *self = staged;
        Ok(())
    }

    /// Build a registry from the built-in catalog plus a JSON overlay.
    pub fn from_overlay_json(json: &str) -> Result<Self, CatalogError> {
        let mut registry = Self::builtin();
        registry.merge_json(json)?;
        Ok(registry)
    }

    /// Register custom OpenAI-compatible or Anthropic-compatible models under a
    /// provider id. All models share the endpoint base URL.
    pub fn register_compatible(
        &mut self,
        provider: &str,
        api: ApiKind,
        base_url: &str,
        models: &[CompatibleModel],
    ) -> Result<(), CatalogError> {
        if !api.supports_compatible_endpoints() {
            return Err(CatalogError::UnsupportedCompatibleApi { api });
        }
        if models.is_empty() {
            return Err(CatalogError::InvalidModel {
                provider: provider.to_owned(),
                model: String::new(),
                message: "compatible endpoint registration requires at least one model".to_owned(),
            });
        }
        let mut staged = self.clone();
        for model in models {
            let spec = model.clone().into_spec(provider, api, base_url);
            staged.insert_normalized(spec)?;
        }
        *self = staged;
        Ok(())
    }

    /// Look up one model by provider id and model id.
    pub fn get(&self, provider: &str, model: &str) -> Option<&ModelSpec> {
        self.models
            .iter()
            .find(|m| m.provider == provider && m.id == model)
    }

    /// Resolve a "provider/model" reference. Model ids may contain slashes.
    pub fn resolve(&self, reference: &str) -> Option<&ModelSpec> {
        let (provider, model) = reference.split_once('/')?;
        self.get(provider, model)
    }

    /// All registered models in registration order.
    pub fn models(&self) -> &[ModelSpec] {
        &self.models
    }

    /// Number of registered models.
    pub fn len(&self) -> usize {
        self.models.len()
    }

    /// Whether the registry has no models.
    pub fn is_empty(&self) -> bool {
        self.models.is_empty()
    }

    /// Distinct provider ids in alphabetical order.
    pub fn providers(&self) -> Vec<&str> {
        let mut providers: Vec<&str> = self.models.iter().map(|m| m.provider.as_str()).collect();
        providers.sort_unstable();
        providers.dedup();
        providers
    }

    /// Filter models by capabilities, API family, provider, or text.
    pub fn query(&self, filter: &ModelFilter) -> Vec<&ModelSpec> {
        self.models.iter().filter(|m| filter.matches(m)).collect()
    }
}
