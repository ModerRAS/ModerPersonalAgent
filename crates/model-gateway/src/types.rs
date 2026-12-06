use std::pin::Pin;
use std::time::Duration;

use futures::Stream;
use serde_json::Value;

use crate::ModelError;

#[derive(Debug, Clone)]
pub struct ChatTurn {
    pub role: String,
    pub content: String,
}

#[derive(Debug, Clone)]
pub struct ModelRequest {
    pub model: String,
    pub endpoint: String,
    pub messages: Vec<ChatTurn>,
    pub temperature: Option<f64>,
    pub max_output_tokens: Option<u32>,
    pub timeout: Duration,
}

#[derive(Debug, Clone, Default)]
pub struct TokenUsage {
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cached_tokens: i64,
    pub reasoning_tokens: i64,
}

#[derive(Debug, Clone)]
pub struct ToolCallRequest {
    pub id: String,
    pub name: String,
    pub arguments_json: String,
}

#[derive(Debug, Clone)]
pub enum ModelOutput {
    Text(String),
    ToolCalls(Vec<ToolCallRequest>),
}

#[derive(Debug, Clone)]
pub struct ModelResponse {
    pub output: ModelOutput,
    pub usage: TokenUsage,
    pub provider_request_id: Option<String>,
}

#[derive(Debug, Clone)]
pub enum StreamItem {
    Delta(String),
    ToolCalls(Vec<ToolCallRequest>),
    Done(TokenUsage),
}

pub struct ModelStream {
    pub inner: Pin<Box<dyn Stream<Item = Result<StreamItem, ModelError>> + Send>>,
}

pub(crate) fn usage_from_json(value: &Value) -> TokenUsage {
    TokenUsage {
        input_tokens: value
            .get("prompt_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        output_tokens: value
            .get("completion_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        cached_tokens: value
            .pointer("/prompt_tokens_details/cached_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        reasoning_tokens: value
            .pointer("/completion_tokens_details/reasoning_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0),
    }
}

pub(crate) fn output_from_message(message: &Value) -> Result<ModelOutput, ModelError> {
    if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
        if !calls.is_empty() {
            let mut parsed = Vec::new();
            for call in calls {
                let name = call
                    .pointer("/function/name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let arguments = call
                    .pointer("/function/arguments")
                    .and_then(Value::as_str)
                    .unwrap_or("{}")
                    .to_string();
                if name.is_empty() {
                    return Err(ModelError::Internal {
                        message: "模型返回了缺少名称的工具调用".into(),
                    });
                }
                parsed.push(ToolCallRequest {
                    id: call
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    name,
                    arguments_json: arguments,
                });
            }
            return Ok(ModelOutput::ToolCalls(parsed));
        }
    }
    let text = match message.get("content") {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Null) | None => String::new(),
        _ => {
            return Err(ModelError::Internal {
                message: "模型返回了无法识别的 content".into(),
            })
        }
    };
    Ok(ModelOutput::Text(text))
}
