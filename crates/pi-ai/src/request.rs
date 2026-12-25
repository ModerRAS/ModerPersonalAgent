//! Provider-neutral completion request passed to streaming adapters.

use crate::cancel::CancelSignal;
use crate::catalog::ThinkingLevel;
use crate::types::{Message, ToolDefinition};
use serde::{Deserialize, Serialize};

/// Reasoning request. Presence enables thinking; absence disables it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct ThinkingRequest {
    /// Requested effort level. Must be declared by the model.
    pub level: ThinkingLevel,
    /// Optional explicit thinking budget in tokens. When absent each adapter
    /// derives a protocol-appropriate budget from the level.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budget_tokens: Option<u32>,
}

impl Default for ThinkingRequest {
    fn default() -> Self {
        Self {
            level: ThinkingLevel::default_level(),
            budget_tokens: None,
        }
    }
}

/// One streaming model call in canonical form.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CompletionRequest {
    /// Optional system prompt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
    /// Conversation history in canonical message form.
    pub messages: Vec<Message>,
    /// Tool declarations exposed to the model.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<ToolDefinition>,
    /// Optional output limit override. Adapters default to the model maximum.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    /// Optional sampling temperature.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    /// Optional thinking/reasoning request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking: Option<ThinkingRequest>,
    /// Cooperative cancellation signal; not serialized.
    #[serde(skip)]
    pub cancel: Option<CancelSignal>,
}

impl CompletionRequest {
    /// Start a request from conversation messages.
    pub fn new(messages: Vec<Message>) -> Self {
        Self {
            messages,
            ..Self::default()
        }
    }

    /// Set the system prompt.
    pub fn with_system(mut self, system: impl Into<String>) -> Self {
        self.system = Some(system.into());
        self
    }

    /// Set tool declarations.
    pub fn with_tools(mut self, tools: Vec<ToolDefinition>) -> Self {
        self.tools = tools;
        self
    }

    /// Override the output token limit.
    pub fn with_max_tokens(mut self, max_tokens: u32) -> Self {
        self.max_tokens = Some(max_tokens);
        self
    }

    /// Set the sampling temperature.
    pub fn with_temperature(mut self, temperature: f64) -> Self {
        self.temperature = Some(temperature);
        self
    }

    /// Enable thinking at the given level with an adapter-derived budget.
    pub fn with_thinking(mut self, level: ThinkingLevel) -> Self {
        self.thinking = Some(ThinkingRequest {
            level,
            budget_tokens: None,
        });
        self
    }

    /// Enable thinking with an explicit token budget.
    pub fn with_thinking_budget(mut self, level: ThinkingLevel, budget_tokens: u32) -> Self {
        self.thinking = Some(ThinkingRequest {
            level,
            budget_tokens: Some(budget_tokens),
        });
        self
    }

    /// Attach a cancellation signal.
    pub fn with_cancel(mut self, cancel: CancelSignal) -> Self {
        self.cancel = Some(cancel);
        self
    }
}
