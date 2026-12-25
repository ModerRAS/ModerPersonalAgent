//! Provider-neutral message types and protocol adapters for the agent runtime.
//!
//! The canonical model follows the concepts of @earendil-works/pi-ai (MIT):
//! Data-driven provider presets, a small set of API-family adapters, and
//! credentials resolved separately from model metadata. Provider dispatch never
//! stores secrets in messages or events.
//!
//! Entry points:
//! - [catalog::ProviderRegistry] loads bundled presets, JSON overlays, and
//!   OpenAI-/Anthropic-compatible custom endpoints.
//! - [auth::EnvCredentialResolver] resolves API keys from environment variable
//!   references; [auth::CredentialProvider] is the extension point for future
//!   OAuth or protected credential stores.
//! - [adapter::Provider] streams one completion as an
//!   [events::AssistantMessageEventStream] with exactly one terminal Done or
//!   Error event. [adapter::Provider::stream_with_snapshot] also exposes the
//!   accumulated partial message for cancellation and drop handling.

pub mod accumulator;
mod adapter;
pub mod auth;
pub mod cancel;
pub mod catalog;
pub mod events;
pub mod redact;
pub mod request;
pub mod sse;
pub mod types;

pub use accumulator::PartialMessageHandle;
pub use adapter::{ModelStream, Provider, ProviderBuildError};
pub use auth::{
    default_env_var_name, AuthError, Credential, CredentialProvider, EnvCredentialResolver,
    EnvSource, MemoryEnv, ProcessEnv,
};
pub use cancel::CancelSignal;
pub use catalog::{
    ApiKind, CatalogError, CompatibleModel, InputModality, MaxTokensField, ModelFilter, ModelSpec,
    Pricing, PricingTier, ProviderRegistry, ThinkingLevel, TokenRates,
};
pub use events::*;
pub use redact::{redact_diagnostic, sanitize_url_for_log, SecretString, REDACTED};
pub use request::{CompletionRequest, ThinkingRequest};
pub use sse::{SseDecoder, SseError, SseEvent};
pub use types::*;
