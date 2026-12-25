use std::fmt::{self, Debug, Formatter};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::error::{classify_status, classify_transport};
use crate::parse::{parse_complete, push_sse};
use crate::types::{ModelRequest, ModelResponse, ModelStream};
use crate::{ModelError, ModelProvider};

pub struct OpenAiCompatibleProvider {
    endpoint: String,
    api_key: String,
    client: reqwest::Client,
}

impl OpenAiCompatibleProvider {
    pub fn new(
        endpoint: impl Into<String>,
        api_key: impl Into<String>,
    ) -> Result<Self, ModelError> {
        let client = reqwest::Client::builder()
            .build()
            .map_err(|_| ModelError::Internal {
                message: "无法创建 HTTP 客户端".into(),
            })?;
        Ok(Self {
            endpoint: endpoint.into(),
            api_key: api_key.into(),
            client,
        })
    }

    async fn send(
        &self,
        request: &ModelRequest,
        stream: bool,
    ) -> Result<reqwest::Response, ModelError> {
        let endpoint = if request.endpoint.trim().is_empty() {
            self.endpoint.trim_end_matches('/').to_string()
        } else {
            request.endpoint.trim_end_matches('/').to_string()
        };
        let url = format!("{endpoint}/chat/completions");
        let mut body = json!({
            "model": request.model,
            "messages": request.messages.iter().map(|message| json!({
                "role": message.role,
                "content": message.content,
            })).collect::<Vec<_>>(),
            "stream": stream,
        });
        if let Some(temperature) = request.temperature {
            body["temperature"] = json!(temperature);
        }
        if let Some(max_tokens) = request.max_output_tokens {
            body["max_tokens"] = json!(max_tokens);
        }
        let timeout = if request.timeout.is_zero() {
            Duration::from_secs(60)
        } else {
            request.timeout
        };
        self.client
            .post(url)
            .timeout(timeout)
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await
            .map_err(|err| classify_transport(&err))
    }
}

impl Debug for OpenAiCompatibleProvider {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OpenAiCompatibleProvider")
            .field("endpoint", &self.endpoint)
            .field("api_key", &"<redacted>")
            .finish()
    }
}

#[async_trait]
impl ModelProvider for OpenAiCompatibleProvider {
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ModelError> {
        let response = self.send(&request, false).await?;
        let provider_request_id = response
            .headers()
            .get("x-request-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let status = response.status();
        if !status.is_success() {
            return Err(classify_status(
                status,
                response.text().await.unwrap_or_default(),
            ));
        }
        let body: Value = response.json().await.map_err(|_| ModelError::Internal {
            message: "模型响应不是 JSON".into(),
        })?;
        let (output, usage) = parse_complete(&body)?;
        Ok(ModelResponse {
            output,
            usage,
            provider_request_id,
        })
    }

    async fn stream(&self, request: ModelRequest) -> Result<ModelStream, ModelError> {
        let response = self.send(&request, true).await?;
        let status = response.status();
        if !status.is_success() {
            return Err(classify_status(
                status,
                response.text().await.unwrap_or_default(),
            ));
        }
        let (tx, rx) = mpsc::channel(32);
        tokio::spawn(async move {
            let mut incoming = response.bytes_stream();
            let mut buffer = String::new();
            while let Some(chunk) = incoming.next().await {
                let bytes = match chunk {
                    Ok(bytes) => bytes,
                    Err(err) => {
                        let _ = tx.send(Err(classify_transport(&err))).await;
                        return;
                    }
                };
                let mut parsed = Vec::new();
                if let Err(err) =
                    push_sse(&mut buffer, &String::from_utf8_lossy(&bytes), &mut parsed)
                {
                    let _ = tx.send(Err(err)).await;
                    return;
                }
                for item in parsed {
                    if tx.send(Ok(item)).await.is_err() {
                        return;
                    }
                }
            }
            if !buffer.trim().is_empty() {
                let mut parsed = Vec::new();
                if let Err(err) = push_sse(&mut buffer, "\n\n", &mut parsed) {
                    let _ = tx.send(Err(err)).await;
                    return;
                }
                for item in parsed {
                    if tx.send(Ok(item)).await.is_err() {
                        return;
                    }
                }
            }
        });
        Ok(ModelStream {
            inner: Box::pin(ReceiverStream::new(rx)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ChatTurn, ModelOutput, StreamItem};
    use crate::ModelProvider;
    use futures::StreamExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn request(endpoint: &str) -> ModelRequest {
        ModelRequest {
            model: "demo".into(),
            endpoint: endpoint.into(),
            messages: vec![ChatTurn {
                role: "user".into(),
                content: "你好".into(),
            }],
            temperature: Some(0.2),
            max_output_tokens: Some(32),
            timeout: Duration::from_secs(2),
        }
    }

    async fn serve(body: &'static str, content_type: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buffer = vec![0_u8; 8192];
            let _ = socket.read(&mut buffer).await;
            let header = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nx-request-id: req-test\r\nconnection: close\r\n\r\n",
                body.len()
            );
            let _ = socket.write_all(header.as_bytes()).await;
            let _ = socket.write_all(body.as_bytes()).await;
        });
        format!("http://{address}")
    }

    #[test]
    fn debug_redacts_the_api_key() {
        let provider =
            OpenAiCompatibleProvider::new("http://127.0.0.1:9", "super-secret-key").unwrap();
        let rendered = format!("{provider:?}");
        assert!(rendered.contains("<redacted>"));
        assert!(!rendered.contains("super-secret-key"));
    }

    #[tokio::test]
    async fn complete_parses_text_usage_and_request_id() {
        let body = r#"{"choices":[{"message":{"role":"assistant","content":"好的"}}],"usage":{"prompt_tokens":4,"completion_tokens":1,"prompt_tokens_details":{"cached_tokens":2}}}"#;
        let endpoint = serve(body, "application/json").await;
        let provider = OpenAiCompatibleProvider::new(&endpoint, "test-key").unwrap();
        let response = provider.complete(request(&endpoint)).await.unwrap();
        assert!(matches!(response.output, ModelOutput::Text(ref text) if text == "好的"));
        assert_eq!(response.usage.input_tokens, 4);
        assert_eq!(response.usage.cached_tokens, 2);
        assert_eq!(response.provider_request_id.as_deref(), Some("req-test"));
    }

    #[tokio::test]
    async fn complete_keeps_tool_calls_instead_of_dropping_them() {
        let body = r#"{"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"search","arguments":"{\"q\":\"x\"}"}}]}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}"#;
        let endpoint = serve(body, "application/json").await;
        let provider = OpenAiCompatibleProvider::new(&endpoint, "test-key").unwrap();
        let response = provider.complete(request(&endpoint)).await.unwrap();
        match response.output {
            ModelOutput::ToolCalls(calls) => {
                assert_eq!(calls[0].name, "search");
                assert_eq!(calls[0].arguments_json, "{\"q\":\"x\"}");
            }
            ModelOutput::Text(_) => panic!("工具调用不能被当成普通文本丢掉"),
        }
    }

    #[tokio::test]
    async fn timeout_is_an_unknown_side_effect() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buffer = vec![0_u8; 1024];
            let _ = socket.read(&mut buffer).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let endpoint = format!("http://{address}");
        let provider = OpenAiCompatibleProvider::new(&endpoint, "test-key").unwrap();
        let mut request = request(&endpoint);
        request.timeout = Duration::from_millis(200);
        let error = provider.complete(request).await.unwrap_err();
        assert!(error.unknown_side_effect(), "{error}");
    }

    #[tokio::test]
    async fn refused_connection_is_retryable_and_not_unknown() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let endpoint = format!("http://{address}");
        let provider = OpenAiCompatibleProvider::new(&endpoint, "test-key").unwrap();
        let mut request = request(&endpoint);
        // Windows 对已关闭的环回端口会重试 SYN，拒绝连接通常要约 2 秒才返回；
        // 给这个测试留足时间，避免把系统 TCP 重试误判为模型响应丢失。
        request.timeout = Duration::from_secs(10);
        let error = provider.complete(request).await.unwrap_err();
        assert!(!error.unknown_side_effect(), "{error}");
        assert!(error.to_string().contains("无法连接"));
    }

    #[tokio::test]
    async fn stream_emits_deltas_before_done() {
        let body = "data: {\"choices\":[{\"delta\":{\"content\":\"你\"}}]}\n\n\
data: {\"choices\":[{\"delta\":{\"content\":\"好\"}}],\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":1}}\n\n\
data: [DONE]\n\n";
        let endpoint = serve(body, "text/event-stream").await;
        let provider = OpenAiCompatibleProvider::new(&endpoint, "test-key").unwrap();
        let mut stream = provider.stream(request(&endpoint)).await.unwrap().inner;
        let mut text = String::new();
        let mut done = false;
        while let Some(item) = stream.next().await {
            match item.unwrap() {
                StreamItem::Delta(delta) => text.push_str(&delta),
                StreamItem::Done(usage) => {
                    assert_eq!(usage.output_tokens, 1);
                    done = true;
                }
                StreamItem::ToolCalls(_) => panic!("这段流没有工具调用"),
            }
        }
        assert_eq!(text, "你好");
        assert!(done);
    }
}
