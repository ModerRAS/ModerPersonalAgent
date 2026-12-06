use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::stream;

use crate::types::{
    ModelOutput, ModelRequest, ModelResponse, ModelStream, StreamItem, TokenUsage, ToolCallRequest,
};
use crate::{ModelError, ModelProvider};

type Handler = Arc<
    dyn Fn(ModelRequest) -> futures::future::BoxFuture<'static, Result<ModelResponse, ModelError>>
        + Send
        + Sync,
>;

pub struct MockProvider {
    calls: Mutex<Vec<ModelRequest>>,
    handler: Handler,
}

impl MockProvider {
    pub fn echo() -> Self {
        Self::echo_after(std::time::Duration::ZERO)
    }

    /// 先等待再回声。端到端测试用它卡住模型调用，以便在执行过程中取消。
    pub fn echo_after(delay: std::time::Duration) -> Self {
        Self::from_fn(move |request| {
            let text = request
                .messages
                .iter()
                .rev()
                .find(|message| message.role == "user")
                .map(|message| format!("echo: {}", message.content))
                .unwrap_or_else(|| "echo:".to_string());
            let usage = TokenUsage {
                input_tokens: estimate_messages(&request),
                output_tokens: estimate_text(&text),
                cached_tokens: 0,
                reasoning_tokens: 0,
            };
            Box::pin(async move {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                if let Some(scripted) = scripted_tool_response(&request) {
                    return Ok(scripted);
                }
                Ok(ModelResponse {
                    output: ModelOutput::Text(text),
                    usage,
                    provider_request_id: Some("mock".into()),
                })
            })
        })
    }

    pub fn from_fn<F>(handler: F) -> Self
    where
        F: Fn(
                ModelRequest,
            )
                -> futures::future::BoxFuture<'static, Result<ModelResponse, ModelError>>
            + Send
            + Sync
            + 'static,
    {
        Self {
            calls: Mutex::new(Vec::new()),
            handler: Arc::new(handler),
        }
    }

    pub fn calls(&self) -> Vec<ModelRequest> {
        self.calls
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }
}

#[async_trait]
impl ModelProvider for MockProvider {
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ModelError> {
        self.calls
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .push(request.clone());
        (self.handler)(request).await
    }

    async fn stream(&self, request: ModelRequest) -> Result<ModelStream, ModelError> {
        let response = self.complete(request).await?;
        let mut items = Vec::new();
        match response.output {
            ModelOutput::Text(text) => {
                for chunk in char_chunks(&text, 8) {
                    items.push(Ok(StreamItem::Delta(chunk)));
                }
            }
            ModelOutput::ToolCalls(calls) => items.push(Ok(StreamItem::ToolCalls(calls))),
        }
        items.push(Ok(StreamItem::Done(response.usage)));
        Ok(ModelStream {
            inner: Box::pin(stream::iter(items)),
        })
    }
}

/// `/tool echo 文本`、`/tool clock`、`/tool local_echo 文本`、`/tool local_fs 操作 路径`、`/tool local_shell 参数...`、`/tool local_browser 地址`、`/tool delegate 名字 指令`、`/tool remember 标题 内容` 或 `/tool 其他名称` 让 Mock 返回工具调用。
/// 这是测试替身，不是用户协议。同一条用户消息之后如果已经有 tool 消息，则返回文本。
fn scripted_tool_response(request: &ModelRequest) -> Option<ModelResponse> {
    let last_user = request
        .messages
        .iter()
        .rposition(|message| message.role == "user")?;
    let after = &request.messages[last_user + 1..];
    if let Some(tool_message) = after.iter().rev().find(|message| message.role == "tool") {
        return Some(mock_text(format!("tool-ok: {}", tool_message.content)));
    }
    let rest = request.messages[last_user].content.strip_prefix("/tool ")?;
    let (name, arguments) = if let Some(text) = rest.strip_prefix("echo ") {
        ("echo", serde_json::json!({ "text": text }).to_string())
    } else if rest == "clock" {
        ("clock", "{}".to_string())
    } else if let Some(rest) = rest.strip_prefix("delegate ") {
        let (name, instruction) = rest.split_once(' ')?;
        if name.is_empty() || instruction.is_empty() {
            return None;
        }
        (
            "delegate",
            serde_json::json!({
                "agent_name": name,
                "instruction": instruction,
            })
            .to_string(),
        )
    } else if let Some(rest) = rest.strip_prefix("local_fs ") {
        let (op, path) = rest.split_once(' ')?;
        (
            "local_fs",
            serde_json::json!({ "op": op, "path": path }).to_string(),
        )
    } else if let Some(rest) = rest.strip_prefix("local_fs_write ") {
        let (path, content) = rest.split_once(' ')?;
        (
            "local_fs_write",
            serde_json::json!({ "path": path, "content": content }).to_string(),
        )
    } else if let Some(rest) = rest.strip_prefix("local_shell ") {
        let argv: Vec<&str> = rest.split_whitespace().collect();
        if argv.is_empty() {
            return None;
        }
        (
            "local_shell",
            serde_json::json!({ "argv": argv }).to_string(),
        )
    } else if let Some(url) = rest.strip_prefix("local_browser ") {
        (
            "local_browser",
            serde_json::json!({ "url": url }).to_string(),
        )
    } else if let Some(text) = rest.strip_prefix("local_echo ") {
        (
            "local_echo",
            serde_json::json!({ "text": text }).to_string(),
        )
    } else if let Some(rest) = rest.strip_prefix("remember ") {
        let (title, content) = rest.split_once(' ')?;
        if title.is_empty() || content.is_empty() {
            return None;
        }
        (
            "remember",
            serde_json::json!({
                "title": title,
                "content": content,
                "scope": "agent",
            })
            .to_string(),
        )
    } else if rest.is_empty() {
        return None;
    } else {
        (rest, "{}".to_string())
    };
    Some(ModelResponse {
        output: ModelOutput::ToolCalls(vec![ToolCallRequest {
            id: "mock-tool".into(),
            name: name.to_string(),
            arguments_json: arguments,
        }]),
        usage: TokenUsage {
            input_tokens: estimate_messages(request),
            output_tokens: 1,
            cached_tokens: 0,
            reasoning_tokens: 0,
        },
        provider_request_id: Some("mock".into()),
    })
}

fn mock_text(text: String) -> ModelResponse {
    ModelResponse {
        output: ModelOutput::Text(text),
        usage: TokenUsage {
            input_tokens: 1,
            output_tokens: 1,
            cached_tokens: 0,
            reasoning_tokens: 0,
        },
        provider_request_id: Some("mock".into()),
    }
}

fn estimate_text(text: &str) -> i64 {
    let chars = text.chars().count() as i64;
    if chars == 0 {
        0
    } else {
        (chars + 3) / 4
    }
}

fn estimate_messages(request: &ModelRequest) -> i64 {
    request
        .messages
        .iter()
        .map(|message| estimate_text(&message.content))
        .sum()
}

fn char_chunks(text: &str, size: usize) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    for ch in text.chars() {
        current.push(ch);
        if current.chars().count() >= size {
            chunks.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}
