use personal_agent_common::{sha256_hex, AppError, Uuid};
use personal_agent_model::ChatTurn;
use serde_json::json;

pub const BUILDER_VERSION: &str = "context-builder-v0";

#[derive(Debug, Clone)]
pub struct HistoryItem {
    pub id: Uuid,
    pub role: String,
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
}

pub fn build_context(
    system_prompt: &str,
    history: &[HistoryItem],
    max_context_tokens: i64,
    output_reserve_tokens: i64,
) -> Result<BuiltContext, AppError> {
    if history.is_empty() {
        return Err(AppError::Validation {
            message: "没有可发送的历史消息".into(),
        });
    }
    let budget = (max_context_tokens - output_reserve_tokens).max(1);
    let system_tokens = estimate(system_prompt);
    let mut selected = history.to_vec();
    let mut omitted = Vec::new();
    while selected.len() > 1 && system_tokens + estimate_items(&selected) > budget {
        let removed = selected.remove(0);
        omitted.push(removed.id);
    }
    if system_tokens + estimate_items(&selected) > budget {
        return Err(AppError::Validation {
            message: "当前消息加上系统提示后仍然超过模型上下文预算".into(),
        });
    }
    let mut rendered = format!("[system]\n{system_prompt}\n");
    let mut turns = vec![ChatTurn {
        role: "system".into(),
        content: system_prompt.to_string(),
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
    let token_count = system_tokens + estimate_items(&selected);
    let manifest_json = json!({
        "builder_version": BUILDER_VERSION,
        "prompt_hash": prompt_hash,
        "message_ids": selected.iter().map(|item| item.id).collect::<Vec<_>>(),
        "omitted_message_ids": &omitted,
        "memory_refs": [],
        "untrusted_sources": [],
    })
    .to_string();
    Ok(BuiltContext {
        turns,
        manifest_json,
        prompt_hash,
        content_hash,
        token_count,
        omitted_ids: omitted,
    })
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
        let built = build_context("系统", &history, 80, 10).unwrap();
        assert_eq!(built.turns.last().unwrap().content, "最新的问题");
        assert!(built.omitted_ids.contains(&history[0].id));
        assert!(built.manifest_json.contains(&latest.to_string()));
        assert!(!built.manifest_json.contains("\"memory_refs\":[{"));
    }

    #[test]
    fn rejects_a_single_message_that_cannot_fit() {
        let history = vec![item(&"超长".repeat(500))];
        let error = build_context("系统提示也很长".repeat(20).as_str(), &history, 30, 10);
        assert!(error.is_err());
    }
}
