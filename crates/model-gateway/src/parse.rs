use serde_json::Value;

use crate::types::{output_from_message, usage_from_json, StreamItem, ToolCallRequest};
use crate::ModelError;

/// 把新读到的 SSE 文本追加进缓冲区，并取出已经完整的事件。
pub fn push_sse(
    buffer: &mut String,
    chunk: &str,
    out: &mut Vec<StreamItem>,
) -> Result<(), ModelError> {
    buffer.push_str(&chunk.replace("\r\n", "\n"));
    while let Some(index) = buffer.find("\n\n") {
        let event = buffer[..index].to_string();
        buffer.drain(..index + 2);
        parse_event(&event, out)?;
    }
    Ok(())
}

fn parse_event(event: &str, out: &mut Vec<StreamItem>) -> Result<(), ModelError> {
    let mut data = String::new();
    for line in event.lines() {
        let Some(rest) = line.strip_prefix("data:") else {
            continue;
        };
        if !data.is_empty() {
            data.push('\n');
        }
        data.push_str(rest.trim_start());
    }
    if data.is_empty() {
        return Ok(());
    }
    if data == "[DONE]" {
        return Ok(());
    }
    let value: Value = serde_json::from_str(&data).map_err(|_| ModelError::Internal {
        message: "模型流式响应不是有效的 JSON".into(),
    })?;
    if let Some(choice) = value.pointer("/choices/0") {
        if let Some(delta) = choice.get("delta") {
            if let Some(text) = delta.get("content").and_then(Value::as_str) {
                if !text.is_empty() {
                    out.push(StreamItem::Delta(text.to_string()));
                }
            }
            if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
                let mut parsed = Vec::new();
                for call in calls {
                    let name = call
                        .pointer("/function/name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    if name.is_empty() {
                        continue;
                    }
                    parsed.push(ToolCallRequest {
                        id: call
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        name,
                        arguments_json: call
                            .pointer("/function/arguments")
                            .and_then(Value::as_str)
                            .unwrap_or("{}")
                            .to_string(),
                    });
                }
                if !parsed.is_empty() {
                    out.push(StreamItem::ToolCalls(parsed));
                }
            }
        } else if let Some(message) = choice.get("message") {
            match output_from_message(message)? {
                crate::ModelOutput::Text(text) if !text.is_empty() => {
                    out.push(StreamItem::Delta(text))
                }
                crate::ModelOutput::Text(_) => {}
                crate::ModelOutput::ToolCalls(calls) => out.push(StreamItem::ToolCalls(calls)),
            }
        }
    }
    if let Some(usage) = value.get("usage") {
        if !usage.is_null() {
            out.push(StreamItem::Done(usage_from_json(usage)));
        }
    }
    Ok(())
}

pub(crate) fn parse_complete(
    body: &Value,
) -> Result<(crate::ModelOutput, crate::TokenUsage), ModelError> {
    let message = body
        .pointer("/choices/0/message")
        .ok_or_else(|| ModelError::Internal {
            message: "模型响应缺少 choices[0].message".into(),
        })?;
    let output = output_from_message(message)?;
    let usage = body.get("usage").map(usage_from_json).unwrap_or_default();
    Ok((output, usage))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sse_deltas_and_done() {
        let raw = "data: {\"choices\":[{\"delta\":{\"content\":\"你\"}}]}\n\n\
data: {\"choices\":[{\"delta\":{\"content\":\"好\"}}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2}}\n\n\
data: [DONE]\n\n";
        let mut buffer = String::new();
        let mut items = Vec::new();
        push_sse(&mut buffer, raw, &mut items).unwrap();
        assert!(matches!(items[0], StreamItem::Delta(ref text) if text == "你"));
        assert!(matches!(items[1], StreamItem::Delta(ref text) if text == "好"));
        assert!(
            matches!(items[2], StreamItem::Done(ref usage) if usage.input_tokens == 3 && usage.output_tokens == 2)
        );
        assert!(buffer.is_empty());
    }
}
