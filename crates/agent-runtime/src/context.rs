use personal_agent_common::{sha256_hex, AppError, Uuid};
use personal_agent_model::ChatTurn;
use serde_json::json;

pub const BUILDER_VERSION: &str = "context-builder-v0";

#[derive(Debug, Clone)]
pub struct HistoryItem {
    pub id: Uuid,
    pub role: String,
    pub content: String,
    pub message_type: String,
}

#[derive(Debug, Clone)]
pub struct MemorySnippet {
    pub id: Uuid,
    pub title: String,
    pub content: String,
}

#[derive(Debug, Clone)]
pub struct BuiltContext {
    pub turns: Vec<ChatTurn>,
    pub manifest_json: String,
    pub prompt_hash: String,
    pub content_hash: String,
    pub token_count: i64,
    pub omitted_ids: Vec<Uuid>,
    pub selected_history: Vec<HistoryItem>,
    pub selected_memories: Vec<MemorySnippet>,
}

pub fn build_context(
    system_prompt: &str,
    history: &[HistoryItem],
    memories: &[MemorySnippet],
    max_context_tokens: i64,
    output_reserve_tokens: i64,
) -> Result<BuiltContext, AppError> {
    if history.is_empty() {
        return Err(AppError::Validation {
            message: "没有可发送的历史消息".into(),
        });
    }
    let budget = (max_context_tokens - output_reserve_tokens).max(1);
    let mut selected_memories = memories.to_vec();
    let mut omitted_memories = Vec::new();
    let mut selected = history.to_vec();
    let mut omitted = Vec::new();
    while !selected_memories.is_empty()
        && context_tokens(system_prompt, &selected_memories, &selected) > budget
    {
        if let Some(removed) = selected_memories.pop() {
            omitted_memories.push(removed.id);
        }
    }
    while selected.len() > 1
        && context_tokens(system_prompt, &selected_memories, &selected) > budget
    {
        let removed = selected.remove(0);
        omitted.push(removed.id);
    }
    if context_tokens(system_prompt, &selected_memories, &selected) > budget {
        return Err(AppError::Validation {
            message: "当前消息加上系统提示后仍然超过模型上下文预算".into(),
        });
    }
    let system = render_system(system_prompt, &selected_memories);
    let mut rendered = format!("[system]\n{system}\n");
    let mut turns = vec![ChatTurn {
        role: "system".into(),
        content: system,
    }];
    for item in &selected {
        rendered.push_str(&format!("[{}]\n{}\n", item.role, item.content));
        turns.push(ChatTurn {
            role: item.role.clone(),
            content: item.content.clone(),
        });
    }
    let prompt_hash = sha256_hex(system_prompt.as_bytes());
    let content_hash = sha256_hex(rendered.as_bytes());
    let token_count = context_tokens(system_prompt, &selected_memories, &selected);
    let manifest_json = json!({
        "builder_version": BUILDER_VERSION,
        "prompt_hash": prompt_hash,
        "message_ids": selected.iter().map(|item| item.id).collect::<Vec<_>>(),
        "omitted_message_ids": &omitted,
        "memory_refs": selected_memories.iter().map(|item| item.id).collect::<Vec<_>>(),
        "omitted_memory_ids": omitted_memories,
        "untrusted_sources": selected
            .iter()
            .filter(|item| is_untrusted(&item.message_type))
            .map(|item| item.id)
            .collect::<Vec<_>>(),
    })
    .to_string();
    Ok(BuiltContext {
        turns,
        manifest_json,
        prompt_hash,
        content_hash,
        token_count,
        omitted_ids: omitted,
        selected_history: selected,
        selected_memories,
    })
}

pub(crate) fn is_untrusted(message_type: &str) -> bool {
    matches!(
        message_type,
        "event"
            | "tool_call"
            | "tool_result"
            | "context_injection"
            | "reflection"
            | "approval"
            | "agent_message"
    )
}

fn render_system(prompt: &str, memories: &[MemorySnippet]) -> String {
    if memories.is_empty() {
        return prompt.to_string();
    }
    let mut text = format!("{prompt}\n\n[memory]\n");
    for memory in memories {
        text.push_str(&format!("- {}: {}\n", memory.title, memory.content));
    }
    text
}

fn context_tokens(prompt: &str, memories: &[MemorySnippet], history: &[HistoryItem]) -> i64 {
    estimate(&render_system(prompt, memories)) + estimate_items(history)
}

fn estimate(text: &str) -> i64 {
    let chars = text.chars().count() as i64;
    if chars == 0 {
        1
    } else {
        (chars + 3) / 4
    }
}

fn estimate_items(items: &[HistoryItem]) -> i64 {
    items.iter().map(|item| estimate(&item.content)).sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(content: &str) -> HistoryItem {
        HistoryItem {
            id: Uuid::now_v7(),
            role: "user".into(),
            content: content.into(),
            message_type: "user".into(),
        }
    }

    #[test]
    fn drops_oldest_history_but_keeps_the_latest_message() {
        let history = vec![
            item(&"旧".repeat(400)),
            item(&"中".repeat(400)),
            item("最新的问题"),
        ];
        let latest = history[2].id;
        let built = build_context("系统", &history, &[], 80, 10).unwrap();
        assert_eq!(built.turns.last().unwrap().content, "最新的问题");
        assert!(built.omitted_ids.contains(&history[0].id));
        assert!(built.manifest_json.contains(&latest.to_string()));
        assert!(!built.manifest_json.contains("\"memory_refs\":[{"));
    }

    #[test]
    fn rejects_a_single_message_that_cannot_fit() {
        let history = vec![item(&"超长".repeat(500))];
        let error = build_context("系统提示也很长".repeat(20).as_str(), &history, &[], 30, 10);
        assert!(error.is_err());
    }

    #[test]
    fn includes_visible_memory_and_drops_it_before_the_latest_message() {
        let history = vec![item("最新的问题")];
        let memory = MemorySnippet {
            id: Uuid::now_v7(),
            title: "偏好".into(),
            content: "喜欢红茶".into(),
        };
        let built = build_context("系统", &history, std::slice::from_ref(&memory), 200, 8).unwrap();
        assert!(built.turns[0].content.contains("喜欢红茶"));
        assert!(built.manifest_json.contains(&memory.id.to_string()));
        let huge = MemorySnippet {
            id: Uuid::now_v7(),
            title: "长记忆".into(),
            content: "很长".repeat(200),
        };
        let tight = build_context("系统", &history, std::slice::from_ref(&huge), 40, 8).unwrap();
        assert!(!tight.turns[0].content.contains("很长"));
        assert!(tight.manifest_json.contains(&huge.id.to_string()));
        assert_eq!(tight.turns.last().unwrap().content, "最新的问题");
    }

    #[test]
    fn marks_event_text_as_untrusted_and_keeps_it_out_of_the_system_turn() {
        let mut event = item("外部事件载荷甲乙丙丁");
        event.message_type = "event".into();
        let built = build_context("系统提示", std::slice::from_ref(&event), &[], 200, 8).unwrap();
        assert_eq!(built.turns[0].role, "system");
        assert_eq!(built.turns[0].content, "系统提示");
        assert!(built.manifest_json.contains(&event.id.to_string()));
        assert!(built.manifest_json.contains("untrusted_sources"));
        assert!(!built.turns[0].content.contains("外部事件载荷"));
    }
}
