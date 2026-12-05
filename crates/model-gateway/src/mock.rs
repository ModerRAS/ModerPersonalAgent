use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::stream;

use crate::types::{ModelOutput, ModelRequest, ModelResponse, ModelStream, StreamItem, TokenUsage};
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
