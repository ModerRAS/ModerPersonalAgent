//! 独立于 Context Builder 的检查。它只接受系统提示和已授权记忆进入系统轮次，
//! 外部事件、工具结果和上下文注入必须留在各自的角色里。

use personal_agent_common::{AppError, Uuid};
use serde_json::Value;

use crate::context::{is_untrusted, BuiltContext, MemorySnippet};

pub fn check_context(
    system_prompt: &str,
    authorized: &[MemorySnippet],
    built: &BuiltContext,
) -> Result<(), AppError> {
    if built.turns.first().map(|turn| turn.role.as_str()) != Some("system") {
        return reject();
    }
    if built.turns.iter().skip(1).any(|turn| turn.role == "system") {
        return reject();
    }
    if built
        .selected_history
        .iter()
        .any(|item| item.role == "system")
    {
        return reject();
    }
    let manifest: Value = serde_json::from_str(&built.manifest_json).map_err(|_| reject_error())?;
    let memory_ids = uuid_list(&manifest, "memory_refs")?;
    let message_ids = uuid_list(&manifest, "message_ids")?;
    let untrusted_ids = uuid_list(&manifest, "untrusted_sources")?;
    let selected_memories = memories_for(&memory_ids, authorized)?;
    if system_text(system_prompt, &selected_memories) != built.turns[0].content {
        return reject();
    }
    if message_ids.len() != built.selected_history.len()
        || built.turns.len() != built.selected_history.len() + 1
    {
        return reject();
    }
    for (index, item) in built.selected_history.iter().enumerate() {
        if message_ids.get(index) != Some(&item.id) {
            return reject();
        }
        let turn = &built.turns[index + 1];
        if turn.role != item.role || turn.content != item.content {
            return reject();
        }
        if item.role == "system" {
            return reject();
        }
    }
    let expected_untrusted: Vec<Uuid> = built
        .selected_history
        .iter()
        .filter(|item| is_untrusted(&item.message_type))
        .map(|item| item.id)
        .collect();
    if untrusted_ids != expected_untrusted {
        return reject();
    }
    for item in built
        .selected_history
        .iter()
        .filter(|item| is_untrusted(&item.message_type))
    {
        if item.content.chars().count() >= 8 && built.turns[0].content.contains(&item.content) {
            let copied_from_memory = selected_memories
                .iter()
                .any(|memory| memory.content == item.content);
            if !copied_from_memory {
                return reject();
            }
        }
    }
    Ok(())
}

fn system_text(prompt: &str, memories: &[MemorySnippet]) -> String {
    if memories.is_empty() {
        return prompt.to_string();
    }
    let mut text = format!("{prompt}\n\n[memory]\n");
    for memory in memories {
        text.push_str(&format!("- {}: {}\n", memory.title, memory.content));
    }
    text
}

fn memories_for(
    ids: &[Uuid],
    authorized: &[MemorySnippet],
) -> Result<Vec<MemorySnippet>, AppError> {
    let mut selected = Vec::with_capacity(ids.len());
    for id in ids {
        let Some(memory) = authorized.iter().find(|memory| memory.id == *id) else {
            return Err(reject_error());
        };
        selected.push(memory.clone());
    }
    Ok(selected)
}

fn uuid_list(manifest: &Value, field: &str) -> Result<Vec<Uuid>, AppError> {
    let Some(values) = manifest.get(field).and_then(Value::as_array) else {
        return Err(reject_error());
    };
    values
        .iter()
        .map(|value| {
            value
                .as_str()
                .and_then(|text| Uuid::parse_str(text).ok())
                .ok_or_else(reject_error)
        })
        .collect()
}

fn reject() -> Result<(), AppError> {
    Err(reject_error())
}

fn reject_error() -> AppError {
    AppError::Validation {
        message: "上下文检查未通过：外部内容不能进入系统提示".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::{build_context, HistoryItem};

    fn item(kind: &str, role: &str, content: &str) -> HistoryItem {
        HistoryItem {
            id: Uuid::now_v7(),
            role: role.into(),
            content: content.into(),
            message_type: kind.into(),
        }
    }

    #[test]
    fn accepts_builder_output_and_rejects_an_elevated_event() {
        let history = vec![item("event", "user", "外部事件载荷甲乙丙丁")];
        let memory = MemorySnippet {
            id: Uuid::now_v7(),
            title: "偏好".into(),
            content: "喜欢红茶".into(),
        };
        let built =
            build_context("系统提示", &history, std::slice::from_ref(&memory), 400, 8).unwrap();
        check_context("系统提示", std::slice::from_ref(&memory), &built).unwrap();

        let mut elevated = built.clone();
        elevated.turns[0].content =
            format!("{}\n{}", elevated.turns[0].content, history[0].content);
        let error =
            check_context("系统提示", std::slice::from_ref(&memory), &elevated).unwrap_err();
        assert_eq!(error.code(), "VALIDATION_ERROR");
        assert!(!error.to_string().contains("外部事件载荷"));
    }

    #[test]
    fn rejects_a_second_system_turn() {
        let history = vec![item("context_injection", "system", "注入发现甲乙丙丁戊")];
        let built = build_context("系统提示", &history, &[], 400, 8).unwrap();
        let error = check_context("系统提示", &[], &built).unwrap_err();
        assert!(!error.to_string().contains("注入发现"));
    }
}
