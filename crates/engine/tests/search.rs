use std::fs::{self, OpenOptions};
use std::io::Write;
use std::time::Duration;

use personal_agent_engine::{
    ContentPart, Engine, EngineError, EngineOptions, EntryStatus, MessageDraft, MessageRole,
    MAX_SEARCH_LIMIT,
};
use serde_json::json;

fn assistant_entry(run_id: &str, content: Vec<ContentPart>) -> MessageDraft {
    MessageDraft::assistant(run_id, content, EntryStatus::Complete)
}

#[tokio::test]
async fn search_uses_committed_visible_text_unicode_literals_and_owner_scope() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let alpha = engine.create_agent("search-alpha").await.unwrap();
    let beta = engine.create_agent("search-beta").await.unwrap();
    let t1 = engine.create_thread(&alpha.id, None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    let t2 = engine.create_thread(&alpha.id, None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    let beta_thread = engine.create_thread(&beta.id, None).await.unwrap();

    let greeting = engine
        .append_message(&t1.id, MessageDraft::user("Hello WORLD greeting"))
        .await
        .unwrap();
    let rich = engine
        .append_message(
            &t1.id,
            assistant_entry(
                "run-search-alpha",
                vec![
                    ContentPart::Text {
                        text: "Alpha RUST 搜索结果：你好，世界".into(),
                    },
                    ContentPart::Thinking {
                        text: "secret THINKING".into(),
                        signature: None,
                        redacted: None,
                    },
                    ContentPart::ToolCall {
                        id: "call-1".into(),
                        name: "local_shell".into(),
                        arguments: json!({"cmd": "secret-command", "needle": "secret"}),
                    },
                    ContentPart::ToolResult {
                        tool_call_id: "call-1".into(),
                        tool_name: "local_shell".into(),
                        content: vec![
                            ContentPart::Text {
                                text: "工具输出：ÜBER Straße 搜索".into(),
                            },
                            ContentPart::Thinking {
                                text: "nested secret thought".into(),
                                signature: None,
                                redacted: None,
                            },
                        ],
                        is_error: false,
                        outcome: None,
                        details: Some(json!({"secret": "secret"})),
                    },
                    ContentPart::Json {
                        value: json!({"needle": "hidden-json"}),
                    },
                    ContentPart::ArtifactRef {
                        artifact_id: "hidden-artifact".into(),
                        sha256: None,
                        bytes: None,
                    },
                ],
            ),
        )
        .await
        .unwrap();
    let second = engine
        .append_message(
            &t2.id,
            MessageDraft::user("Second RUST note with rust twice"),
        )
        .await
        .unwrap();
    let beta_entry = engine
        .append_message(
            &beta_thread.id,
            MessageDraft::user("beta shared marker with RUST"),
        )
        .await
        .unwrap();

    // Deterministic order is thread (created_at, id), then message seq.
    for query in ["rust", "RUST", "rUsT"] {
        let page = engine
            .search_thread_messages(&alpha.id, query, 20)
            .await
            .unwrap();
        assert!(!page.has_more);
        assert_eq!(
            page.messages
                .iter()
                .map(|hit| hit.entry_id.as_str())
                .collect::<Vec<_>>(),
            vec![rich.id.as_str(), second.id.as_str()]
        );
        assert_eq!(page.messages[0].thread_id, t1.id);
        assert_eq!(page.messages[0].owner_agent_id, alpha.id);
        assert_eq!(page.messages[0].seq, rich.seq);
        assert_eq!(page.messages[0].timestamp, rich.timestamp);
        assert_eq!(page.messages[0].role, MessageRole::Assistant);
        assert_eq!(page.messages[0].run_id.as_deref(), Some("run-search-alpha"));
        assert_eq!(page.messages[1].thread_id, t2.id);
        assert_eq!(page.messages[1].role, MessageRole::User);
        assert_eq!(page.messages[1].run_id, None);
    }

    // Terms are literal Unicode case-insensitive substrings, not stems:
    // matching spans across visible blocks of one message, and short/CJK
    // substrings work without FTS.
    for (query, expected) in [
        ("über 搜索", Some(&rich)),
        ("世界", Some(&rich)),
        ("世", Some(&rich)),
        ("搜索", Some(&rich)),
        ("world", Some(&greeting)),
        ("strasse", None),
    ] {
        let page = engine
            .search_thread_messages(&alpha.id, query, 20)
            .await
            .unwrap();
        let ids = page
            .messages
            .iter()
            .map(|hit| hit.entry_id.as_str())
            .collect::<Vec<_>>();
        match expected {
            Some(entry) => assert_eq!(ids, vec![entry.id.as_str()], "query={query}"),
            None => assert!(ids.is_empty(), "query={query}: {ids:?}"),
        }
        if let Some(hit) = page.messages.first() {
            assert!(hit.snippet.contains('…') || hit.snippet.chars().count() <= 162);
        }
    }
    let rich_hits = engine
        .search_thread_messages(&alpha.id, "搜索", 20)
        .await
        .unwrap();
    assert!(rich_hits.messages[0].snippet.contains("RUST"));
    assert!(rich_hits.messages[0].snippet.contains("搜索"));

    // Only visible Text blocks are searchable; thinking, tool-call arguments,
    // structured JSON, details, artifact ids and identifiers stay private.
    for hidden in [
        "secret",
        "thinking",
        "local_shell",
        "secret-command",
        "hidden-json",
        "hidden-artifact",
        "run-search-alpha",
        "call-1",
    ] {
        let page = engine
            .search_thread_messages(&alpha.id, hidden, 20)
            .await
            .unwrap();
        assert!(page.messages.is_empty(), "hidden query {hidden} leaked");
    }

    // Owner selection is enforced before scanning files; beta's matching text
    // is never visible to alpha, and an unknown owner is NotFound.
    let alpha_scope = engine
        .search_thread_messages(&alpha.id, "shared marker", 20)
        .await
        .unwrap();
    assert!(alpha_scope.messages.is_empty());
    let beta_scope = engine
        .search_thread_messages(&beta.id, "shared marker", 20)
        .await
        .unwrap();
    assert_eq!(
        beta_scope
            .messages
            .iter()
            .map(|hit| hit.entry_id.as_str())
            .collect::<Vec<_>>(),
        vec![beta_entry.id.as_str()]
    );
    let unknown = engine
        .search_thread_messages("missing-agent", "rust", 20)
        .await
        .unwrap_err();
    assert!(matches!(unknown, EngineError::NotFound(_)), "{unknown:?}");

    // Bounds are strict and the page cap reports more without returning it.
    let one = engine
        .search_thread_messages(&alpha.id, "rust", 1)
        .await
        .unwrap();
    assert_eq!(one.messages.len(), 1);
    assert_eq!(one.messages[0].entry_id, rich.id);
    assert!(one.has_more);
    let two = engine
        .search_thread_messages(&alpha.id, "rust", 2)
        .await
        .unwrap();
    assert_eq!(two.messages.len(), 2);
    assert!(!two.has_more);
    let max = engine
        .search_thread_messages(&alpha.id, "rust", MAX_SEARCH_LIMIT)
        .await
        .unwrap();
    assert_eq!(max.messages.len(), 2);
    for (query, limit, expected) in [
        ("   ", 20, "search query must contain at least one term"),
        ("rust", 0, "search limit must be between 1 and 100"),
        (
            "rust",
            MAX_SEARCH_LIMIT + 1,
            "search limit must be between 1 and 100",
        ),
    ] {
        let error = engine
            .search_thread_messages(&alpha.id, query, limit)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, EngineError::Conflict(message) if message == expected),
            "{query}/{limit}: {error:?}"
        );
    }

    // Repeated reads are read-only: committed messages and owner scope are
    // unchanged, and files not belonging to a database thread are ignored.
    let path = dir.path().join("threads").join(format!("{}.jsonl", t1.id));
    let before = fs::read(&path).unwrap();
    let again = engine
        .search_thread_messages(&alpha.id, "搜索", 20)
        .await
        .unwrap();
    assert_eq!(again.messages.len(), 1);
    assert_eq!(fs::read(&path).unwrap(), before);
    fs::write(
        dir.path().join("threads").join("orphan-not-in-db.jsonl"),
        "{\"text\":\"shared marker orphan\"}\n",
    )
    .unwrap();
    let alpha_scope = engine
        .search_thread_messages(&alpha.id, "orphan", 20)
        .await
        .unwrap();
    assert!(alpha_scope.messages.is_empty());
    engine.close().await;
}

#[tokio::test]
async fn search_ignores_incomplete_tail_and_reports_malformed_committed_records() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine.create_agent("search-integrity").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let message = engine
        .append_message(
            &thread.id,
            MessageDraft::user("committed searchable message"),
        )
        .await
        .unwrap();
    let path = dir
        .path()
        .join("threads")
        .join(format!("{}.jsonl", thread.id));
    let committed = fs::read(&path).unwrap();
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(b"{\"id\":\"tail-only\",\"text\":\"tail-marker\"")
        .unwrap();
    file.sync_all().unwrap();
    let with_tail = fs::read(&path).unwrap();
    assert!(with_tail.len() > committed.len());

    // The incomplete final line is not committed and cannot match, while the
    // earlier committed message remains discoverable.
    let page = engine
        .search_thread_messages(&agent.id, "tail-marker", 20)
        .await
        .unwrap();
    assert!(page.messages.is_empty());
    let page = engine
        .search_thread_messages(&agent.id, "committed searchable", 20)
        .await
        .unwrap();
    assert_eq!(page.messages.len(), 1);
    assert_eq!(page.messages[0].entry_id, message.id);
    assert_eq!(fs::read(&path).unwrap(), with_tail);

    // Closing the trailing record turns it into malformed committed JSON; search
    // reports Integrity instead of silently skipping the line or repairing it.
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(b" broken}\n").unwrap();
    file.sync_all().unwrap();
    let corrupt = fs::read(&path).unwrap();
    let error = engine
        .search_thread_messages(&agent.id, "committed searchable", 20)
        .await
        .unwrap_err();
    assert!(matches!(error, EngineError::Integrity(_)), "{error:?}");
    assert_eq!(fs::read(&path).unwrap(), corrupt);
    engine.close().await;
}

#[tokio::test]
async fn search_pages_advance_strictly_across_threads_and_reject_invalid_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let alpha = engine.create_agent("search-pages").await.unwrap();
    let first_thread = engine.create_thread(&alpha.id, None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    let second_thread = engine.create_thread(&alpha.id, None).await.unwrap();
    let first_match = engine
        .append_message(&first_thread.id, MessageDraft::user("needle one"))
        .await
        .unwrap();
    engine
        .append_message(&first_thread.id, MessageDraft::user("unrelated bridge"))
        .await
        .unwrap();
    let first_second_match = engine
        .append_message(&first_thread.id, MessageDraft::user("needle three"))
        .await
        .unwrap();
    let second_first_match = engine
        .append_message(&second_thread.id, MessageDraft::user("needle four"))
        .await
        .unwrap();
    let second_second_match = engine
        .append_message(&second_thread.id, MessageDraft::user("needle five"))
        .await
        .unwrap();
    let expected = [
        first_match.id.as_str(),
        first_second_match.id.as_str(),
        second_first_match.id.as_str(),
        second_second_match.id.as_str(),
    ];

    let first_page = engine
        .search_thread_messages_page(&alpha.id, "needle", None, 2)
        .await
        .unwrap();
    assert_eq!(
        first_page
            .messages
            .iter()
            .map(|hit| hit.entry_id.as_str())
            .collect::<Vec<_>>(),
        expected[..2]
    );
    assert!(first_page.has_more);
    let first_cursor = first_page
        .next_cursor
        .clone()
        .expect("more pages need a cursor");
    assert_eq!(first_cursor.thread_id, first_thread.id);
    assert_eq!(first_cursor.thread_created_at, first_thread.created_at);
    assert_eq!(first_cursor.seq, first_second_match.seq);

    // Replaying the same page and cursor is deterministic and does not mutate
    // threads, cursor fields or message ordering.
    let first_page_again = engine
        .search_thread_messages_page(&alpha.id, "needle", None, 2)
        .await
        .unwrap();
    assert_eq!(first_page_again, first_page);
    let second_page = engine
        .search_thread_messages_page(&alpha.id, "needle", Some(&first_cursor), 2)
        .await
        .unwrap();
    assert_eq!(
        second_page
            .messages
            .iter()
            .map(|hit| hit.entry_id.as_str())
            .collect::<Vec<_>>(),
        expected[2..]
    );
    assert!(!second_page.has_more);
    assert!(second_page.next_cursor.is_none());
    assert_eq!(second_page.messages[0].thread_id, second_thread.id);
    assert_eq!(second_page.messages[1].thread_id, second_thread.id);
    assert_eq!(second_page.messages[0].owner_agent_id, alpha.id);

    // A cursor strictly inside a thread skips every earlier sequence (including
    // non-matching bridge entries) and never returns the first hit again.
    let after_first = engine
        .search_thread_messages_page(
            &alpha.id,
            "needle",
            Some(&personal_agent_engine::ThreadSearchCursor {
                thread_created_at: first_thread.created_at,
                thread_id: first_thread.id.clone(),
                seq: first_match.seq,
            }),
            1,
        )
        .await
        .unwrap();
    assert_eq!(after_first.messages[0].entry_id, first_second_match.id);
    assert!(after_first.has_more);
    let after_second = engine
        .search_thread_messages_page(&alpha.id, "needle", after_first.next_cursor.as_ref(), 10)
        .await
        .unwrap();
    assert_eq!(
        after_second
            .messages
            .iter()
            .map(|hit| hit.entry_id.as_str())
            .collect::<Vec<_>>(),
        expected[2..]
    );
    assert!(!after_second.has_more);
    assert!(after_second.next_cursor.is_none());

    // A page boundary can fall between threads; the cursor still resumes at the
    // first matching message of the following thread.
    let across = engine
        .search_thread_messages_page(&alpha.id, "needle", None, 3)
        .await
        .unwrap();
    assert_eq!(
        across
            .messages
            .iter()
            .map(|hit| hit.entry_id.as_str())
            .collect::<Vec<_>>(),
        expected[..3]
    );
    let tail = across.next_cursor.as_ref().expect("one hit remains");
    assert_eq!(tail.thread_id, second_thread.id);
    assert_eq!(tail.seq, second_first_match.seq);
    let tail_page = engine
        .search_thread_messages_page(&alpha.id, "needle", Some(tail), 3)
        .await
        .unwrap();
    assert_eq!(
        tail_page
            .messages
            .iter()
            .map(|hit| hit.entry_id.as_str())
            .collect::<Vec<_>>(),
        expected[3..]
    );
    assert!(!tail_page.has_more);

    // Position of the last matching hit in a thread continues with later
    // threads; no match remains in that thread and the page still validates.
    let at_thread_end = engine
        .search_thread_messages_page(
            &alpha.id,
            "needle",
            Some(&personal_agent_engine::ThreadSearchCursor {
                thread_created_at: first_thread.created_at,
                thread_id: first_thread.id.clone(),
                seq: first_second_match.seq,
            }),
            10,
        )
        .await
        .unwrap();
    assert_eq!(
        at_thread_end
            .messages
            .iter()
            .map(|hit| hit.entry_id.as_str())
            .collect::<Vec<_>>(),
        expected[2..]
    );
    assert!(!at_thread_end.has_more);
    assert!(at_thread_end.next_cursor.is_none());

    for limit in [0, MAX_SEARCH_LIMIT + 1] {
        let error = engine
            .search_thread_messages_page(&alpha.id, "needle", None, limit)
            .await
            .unwrap_err();
        assert!(matches!(error, EngineError::Conflict(_)), "{error:?}");
    }
    let unknown = engine
        .search_thread_messages_page("missing-owner", "needle", None, 2)
        .await
        .unwrap_err();
    assert!(matches!(unknown, EngineError::NotFound(_)), "{unknown:?}");
    engine.close().await;
}
