//! Streaming transcript search over committed thread JSONL logs.
//!
//! Search is deliberately derived from the append-only transcript, not a
//! persistent index. It scans only committed records, validates each selected
//! log exactly like normal reads, and bounds the result count and snippet size.

use crate::engine::Engine;
use crate::error::EngineError;
use crate::model::{
    ListCursor, ThreadSearchCursor, ThreadSearchHit, ThreadSearchPage, MAX_LIST_PAGE_LIMIT,
    MAX_SEARCH_LIMIT,
};
use crate::thread::{ContentPart, MessageEntry, ThreadLog};

/// Maximum number of Unicode scalar values in a returned snippet, excluding
/// optional leading/trailing ellipsis markers.
const MAX_SNIPPET_CHARS: usize = 160;
/// Preferred number of Unicode scalar values before the earliest match.
const SNIPPET_BEFORE_CHARS: usize = 48;

impl Engine {
    /// Search the first page of committed transcript messages owned by
    /// `owner_agent_id`. Equivalent to calling
    /// [`Engine::search_thread_messages_page`] with `after = None`.
    pub async fn search_thread_messages(
        &self,
        owner_agent_id: &str,
        query: &str,
        limit: usize,
    ) -> Result<ThreadSearchPage, EngineError> {
        self.search_thread_messages_page(owner_agent_id, query, None, limit)
            .await
    }

    /// Search committed transcript messages owned by `owner_agent_id` starting
    /// strictly after the optional `after` keyset position.
    ///
    /// `query` is trimmed and split on Unicode whitespace into literal terms.
    /// Every term must occur in at least one visible text block of the same
    /// message, using Unicode-aware case-insensitive substring comparison
    /// (no stemming, tokenization, locale rules or FTS index). Only committed
    /// newline-terminated JSONL records participate; a trailing incomplete
    /// record is ignored and malformed committed data reports Integrity.
    ///
    /// Text content includes top-level `Text` blocks and `Text` blocks nested
    /// inside `ToolResult` content. Thinking blocks, tool-call names and
    /// argument JSON, raw `Json` blocks, artifact references, metadata and
    /// identifiers are not searched. Each message's matching text blocks are
    /// joined with a newline before term matching.
    ///
    /// Hits are ordered by the owning thread's stable `(created_at, id)` order
    /// and then by ascending message `seq`. When `after` is supplied, threads
    /// before its thread key and messages at or before its `seq` in that thread
    /// are skipped; later threads start from their first message. At most
    /// `limit` hits are retained while every selected log is scanned to EOF for
    /// integrity validation; `has_more` reports whether additional matching
    /// messages exist beyond that limit and `next_cursor` is the last returned
    /// hit's position to continue strictly after it. This read-only call never
    /// appends, repairs or truncates a transcript and takes no durable
    /// lifecycle snapshot.
    ///
    /// `limit` must be in `1..=MAX_SEARCH_LIMIT`. An unknown owner reports
    /// NotFound; a blank query (no terms) reports Conflict before scanning.
    pub async fn search_thread_messages_page(
        &self,
        owner_agent_id: &str,
        query: &str,
        after: Option<&ThreadSearchCursor>,
        limit: usize,
    ) -> Result<ThreadSearchPage, EngineError> {
        if !(1..=MAX_SEARCH_LIMIT).contains(&limit) {
            return Err(EngineError::Conflict(format!(
                "search limit must be between 1 and {MAX_SEARCH_LIMIT}"
            )));
        }
        let terms = query
            .split_whitespace()
            .map(str::to_lowercase)
            .filter(|term| !term.is_empty())
            .collect::<Vec<_>>();
        if terms.is_empty() {
            return Err(EngineError::Conflict(
                "search query must contain at least one term".into(),
            ));
        }
        self.get_agent(owner_agent_id).await?;

        let mut messages = Vec::new();
        let mut has_more = false;
        let mut last_cursor = None;
        let mut thread_after: Option<ListCursor> = None;
        let after_thread =
            after.map(|cursor| (cursor.thread_created_at, cursor.thread_id.as_str()));
        loop {
            let page = self
                .list_threads_page(owner_agent_id, thread_after.as_ref(), MAX_LIST_PAGE_LIMIT)
                .await?;
            for info in &page.items {
                if let Some((at, id)) = after_thread {
                    if (info.created_at, info.id.as_str()) < (at, id) {
                        continue;
                    }
                }
                let after_seq = after
                    .filter(|cursor| {
                        cursor.thread_created_at == info.created_at && cursor.thread_id == info.id
                    })
                    .map(|cursor| cursor.seq);
                let log = ThreadLog::attach(self.thread_path(&info.id), &info.id);
                log.scan_committed_messages(|message| {
                    if has_more {
                        return Ok(());
                    }
                    if after_seq.is_some_and(|seq| message.seq <= seq) {
                        return Ok(());
                    }
                    let Some(text) = searchable_text(&message) else {
                        return Ok(());
                    };
                    let lowered = text.to_lowercase();
                    if !terms.iter().all(|term| lowered.contains(term.as_str())) {
                        return Ok(());
                    }
                    if messages.len() == limit {
                        has_more = true;
                        return Ok(());
                    }
                    let snippet = make_snippet(&text, &lowered, &terms);
                    last_cursor = Some(ThreadSearchCursor {
                        thread_created_at: info.created_at,
                        thread_id: info.id.clone(),
                        seq: message.seq,
                    });
                    messages.push(ThreadSearchHit {
                        thread_id: info.id.clone(),
                        owner_agent_id: info.owner_agent_id.clone(),
                        entry_id: message.id,
                        seq: message.seq,
                        timestamp: message.timestamp,
                        role: message.role,
                        run_id: message.run_id,
                        snippet,
                    });
                    Ok(())
                })?;
            }
            if !page.has_more {
                break;
            }
            thread_after = page.items.last().map(|thread| ListCursor {
                at: thread.created_at,
                id: thread.id.clone(),
            });
        }
        let next_cursor = if has_more { last_cursor } else { None };
        Ok(ThreadSearchPage {
            messages,
            has_more,
            next_cursor,
        })
    }
}

/// Collect the visible text blocks from one message and join them with a
/// newline so terms may match across blocks within the same message.
fn searchable_text(message: &MessageEntry) -> Option<String> {
    let mut blocks = Vec::new();
    collect_text(&message.content, &mut blocks);
    if blocks.is_empty() {
        None
    } else {
        Some(blocks.join("\n"))
    }
}

fn collect_text<'a>(parts: &'a [ContentPart], out: &mut Vec<&'a str>) {
    for part in parts {
        match part {
            ContentPart::Text { text } => out.push(text),
            ContentPart::ToolResult { content, .. } => collect_text(content, out),
            ContentPart::Thinking { .. }
            | ContentPart::ToolCall { .. }
            | ContentPart::Json { .. }
            | ContentPart::ArtifactRef { .. } => {}
        }
    }
}

fn make_snippet(text: &str, lowered: &str, terms: &[String]) -> String {
    let earliest = terms
        .iter()
        .filter_map(|term| lowered.find(term.as_str()))
        .min()
        .unwrap_or(0);
    let original_match = original_offset_for_lower(text, earliest);
    let chars = text.char_indices().collect::<Vec<_>>();
    let match_index = chars.partition_point(|(offset, _)| *offset < original_match);
    if chars.len() <= MAX_SNIPPET_CHARS {
        return compact_whitespace(text);
    }
    let mut start = match_index.saturating_sub(SNIPPET_BEFORE_CHARS);
    let end = (start + MAX_SNIPPET_CHARS).min(chars.len());
    if end == chars.len() {
        start = end.saturating_sub(MAX_SNIPPET_CHARS);
    }
    let mut bounded = String::new();
    if start > 0 {
        bounded.push('…');
    }
    for (_, ch) in &chars[start..end] {
        bounded.push(*ch);
    }
    if end < chars.len() {
        bounded.push('…');
    }
    compact_whitespace(&bounded)
}

/// Map a byte offset in `text.to_lowercase()` back to the byte offset of the
/// original Unicode scalar whose lowercase expansion contains or follows it.
fn original_offset_for_lower(text: &str, target: usize) -> usize {
    let mut lower_offset = 0usize;
    for (index, ch) in text.char_indices() {
        if lower_offset >= target {
            return index;
        }
        lower_offset += ch.to_lowercase().map(char::len_utf8).sum::<usize>();
    }
    text.len()
}

fn compact_whitespace(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut previous_space = false;
    for ch in text.chars() {
        if ch.is_whitespace() {
            if !previous_space {
                out.push(' ');
            }
            previous_space = true;
        } else {
            out.push(ch);
            previous_space = false;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snippet_is_bounded_and_maps_expanding_unicode_lowercase() {
        let text = format!("{}İSTANBUL 搜索 tail", "前".repeat(200));
        let lowered = text.to_lowercase();
        let terms = vec![lowered_str("istanbul"), lowered_str("搜索")];
        let snippet = make_snippet(&text, &lowered, &terms);
        assert!(snippet.starts_with('…'));
        assert!(snippet.contains("İSTANBUL"));
        assert!(snippet.chars().count() <= MAX_SNIPPET_CHARS + 2);
    }

    #[test]
    fn snippet_compacts_whitespace_without_changing_short_text() {
        let text = "a\n\tb  c";
        let lowered = text.to_lowercase();
        assert_eq!(make_snippet(text, &lowered, &[lowered_str("b")]), "a b c");
    }

    fn lowered_str(value: &str) -> String {
        value.to_lowercase()
    }
}
