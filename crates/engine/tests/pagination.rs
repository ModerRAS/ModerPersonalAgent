//! Bounded pagination tests for the V2 engine: streaming JSONL message pages
//! and keyset-paginated thread/run/approval lists.

use std::collections::HashSet;
use std::fs::OpenOptions;
use std::io::Write;

mod common;
use common::TestStorage;

use personal_agent_engine::{
    sha256_json, Engine, EngineError, EngineOptions, ListCursor, MessageDraft, MessageEntry,
    ThreadRecord, MAX_LIST_PAGE_LIMIT, MAX_MESSAGE_PAGE_LIMIT,
};
use serde_json::json;

async fn open() -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    (dir, engine)
}

async fn thread_with_messages(engine: &Engine, count: usize) -> (String, Vec<MessageEntry>) {
    let agent = engine.create_agent("pagination agent").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let mut messages = Vec::new();
    for index in 0..count {
        messages.push(
            engine
                .append_message(&thread.id, MessageDraft::user(format!("message {index}")))
                .await
                .unwrap(),
        );
    }
    (thread.id, messages)
}

fn append_raw(engine: &Engine, thread_id: &str, bytes: &[u8]) {
    let mut file = OpenOptions::new()
        .append(true)
        .open(engine.test_thread_path(thread_id))
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

fn encode_record(entry: &MessageEntry) -> Vec<u8> {
    let mut line = serde_json::to_vec(&ThreadRecord::Message(entry.clone())).unwrap();
    line.push(b'\n');
    line
}

async fn walk_messages(
    engine: &Engine,
    thread_id: &str,
    limit: usize,
) -> (Vec<MessageEntry>, Vec<(Option<u64>, bool)>) {
    let mut collected = Vec::new();
    let mut pages = Vec::new();
    let mut after = None;
    for _ in 0..64 {
        let page = engine
            .read_thread_messages_page(thread_id, after, limit)
            .await
            .unwrap();
        assert!(page.messages.len() <= limit);
        if page.has_more {
            assert_eq!(page.next_after_seq, page.messages.last().map(|m| m.seq));
            assert!(!page.messages.is_empty());
        } else {
            assert_eq!(page.next_after_seq, None);
        }
        pages.push((page.next_after_seq, page.has_more));
        collected.extend(page.messages);
        if !page.has_more {
            return (collected, pages);
        }
        after = page.next_after_seq;
    }
    panic!("message pagination did not terminate");
}

#[tokio::test]
async fn message_pages_are_ordered_bounded_and_complete() {
    let (_dir, engine) = open().await;
    let (thread_id, appended) = thread_with_messages(&engine, 7).await;
    let full = engine.read_thread_messages(&thread_id).await.unwrap();
    assert_eq!(full, appended);
    let all_seqs: Vec<u64> = full.iter().map(|m| m.seq).collect();
    assert_eq!(all_seqs, vec![1, 2, 3, 4, 5, 6, 7]);

    // Walk the whole transcript with several page sizes: no gaps, no
    // duplicates, ascending order, and the legacy read returns the same set.
    for (limit, expected_pages) in [
        (
            3usize,
            vec![(Some(3), true), (Some(6), true), (None, false)],
        ),
        (
            2,
            vec![
                (Some(2), true),
                (Some(4), true),
                (Some(6), true),
                (None, false),
            ],
        ),
        (7, vec![(None, false)]),
        (20, vec![(None, false)]),
    ] {
        let (collected, pages) = walk_messages(&engine, &thread_id, limit).await;
        assert_eq!(collected, full, "limit {limit}");
        assert_eq!(pages, expected_pages, "limit {limit}");
    }

    // after_seq is a strict lower bound and may be non-contiguous.
    let page = engine
        .read_thread_messages_page(&thread_id, Some(2), 2)
        .await
        .unwrap();
    assert_eq!(
        page.messages.iter().map(|m| m.seq).collect::<Vec<_>>(),
        vec![3, 4]
    );
    assert_eq!(page.next_after_seq, Some(4));
    assert!(page.has_more);

    let page = engine
        .read_thread_messages_page(&thread_id, Some(4), 10)
        .await
        .unwrap();
    assert_eq!(
        page.messages.iter().map(|m| m.seq).collect::<Vec<_>>(),
        vec![5, 6, 7]
    );
    assert_eq!(page.next_after_seq, None);
    assert!(!page.has_more);

    let page = engine
        .read_thread_messages_page(&thread_id, Some(5), 1)
        .await
        .unwrap();
    assert_eq!(page.messages[0].seq, 6);
    assert_eq!(page.next_after_seq, Some(6));
    assert!(page.has_more);

    let page = engine
        .read_thread_messages_page(&thread_id, Some(0), 2)
        .await
        .unwrap();
    assert_eq!(
        page.messages.iter().map(|m| m.seq).collect::<Vec<_>>(),
        vec![1, 2]
    );

    // After the last message (or beyond it) the page is empty and terminal.
    for after in [7, 8, 1_000, u64::MAX] {
        let page = engine
            .read_thread_messages_page(&thread_id, Some(after), 3)
            .await
            .unwrap();
        assert!(page.messages.is_empty(), "after_seq {after}");
        assert_eq!(page.next_after_seq, None);
        assert!(!page.has_more);
    }

    // Exact boundary: a full page with nothing after it has no next cursor.
    let page = engine
        .read_thread_messages_page(&thread_id, Some(1), 6)
        .await
        .unwrap();
    assert_eq!(page.messages.len(), 6);
    assert_eq!(page.next_after_seq, None);
    assert!(!page.has_more);

    // limit=200 (the max) is accepted; 0 and > max are rejected.
    let page = engine
        .read_thread_messages_page(&thread_id, None, MAX_MESSAGE_PAGE_LIMIT)
        .await
        .unwrap();
    assert_eq!(page.messages.len(), 7);
    assert!(!page.has_more);
    for bad in [0, MAX_MESSAGE_PAGE_LIMIT + 1] {
        let error = engine
            .read_thread_messages_page(&thread_id, None, bad)
            .await
            .unwrap_err();
        assert!(
            matches!(error, EngineError::Conflict(_)),
            "limit {bad}: {error:?}"
        );
    }

    // Unknown thread is still NotFound.
    let error = engine
        .read_thread_messages_page("missing-thread", None, 1)
        .await
        .unwrap_err();
    assert!(matches!(error, EngineError::NotFound(_)), "{error:?}");
}

#[tokio::test]
async fn trailing_partial_line_is_ignored_until_a_complete_append() {
    let (_dir, engine) = open().await;
    let (thread_id, mut appended) = thread_with_messages(&engine, 5).await;

    // A partial JSON record without its terminating newline is uncommitted.
    append_raw(
        &engine,
        &thread_id,
        br#"{"type":"message","id":"partial-tail""#,
    );

    let page = engine
        .read_thread_messages_page(&thread_id, Some(2), 2)
        .await
        .unwrap();
    assert_eq!(
        page.messages.iter().map(|m| m.seq).collect::<Vec<_>>(),
        vec![3, 4]
    );
    assert_eq!(page.next_after_seq, Some(4));
    assert!(page.has_more);

    // The last full page has exactly seq 5: the partial tail never counts and
    // never makes has_more true.
    let page = engine
        .read_thread_messages_page(&thread_id, Some(4), 2)
        .await
        .unwrap();
    assert_eq!(
        page.messages.iter().map(|m| m.seq).collect::<Vec<_>>(),
        vec![5]
    );
    assert_eq!(page.next_after_seq, None);
    assert!(!page.has_more);

    let page = engine
        .read_thread_messages_page(&thread_id, Some(5), 2)
        .await
        .unwrap();
    assert!(page.messages.is_empty());
    assert_eq!(page.next_after_seq, None);
    assert!(!page.has_more);

    // The existing whole-file read ignores the same tail.
    assert_eq!(
        engine.read_thread_messages(&thread_id).await.unwrap(),
        appended
    );

    // Recovery on the next append removes the partial tail; the new message
    // appears in a later page without changing earlier pages.
    let next = engine
        .append_message(&thread_id, MessageDraft::user("after the partial tail"))
        .await
        .unwrap();
    assert_eq!(next.seq, 6);
    appended.push(next);

    let previous = engine
        .read_thread_messages_page(&thread_id, None, 2)
        .await
        .unwrap();
    assert_eq!(
        previous.messages.iter().map(|m| m.seq).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(previous.next_after_seq, Some(2));

    let (collected, pages) = walk_messages(&engine, &thread_id, 2).await;
    assert_eq!(collected, appended);
    assert_eq!(pages, vec![(Some(2), true), (Some(4), true), (None, false)]);
    assert_eq!(
        engine.read_thread_messages(&thread_id).await.unwrap(),
        appended
    );
}

#[tokio::test]
async fn malformed_complete_line_is_an_integrity_error_even_past_the_page() {
    let (_dir, engine) = open().await;
    let (thread_id, _) = thread_with_messages(&engine, 2).await;

    // Malformed complete line, followed by another complete line: corruption
    // in the middle, not a removable tail.
    append_raw(&engine, &thread_id, b"not-json\n");
    append_raw(
        &engine,
        &thread_id,
        b"{\"type\":\"message\",\"id\":\"unterminated\"}\n",
    );

    // Even a page that would only need the first message must report it,
    // because has_more cannot be established from a corrupt log.
    let error = engine
        .read_thread_messages_page(&thread_id, None, 1)
        .await
        .unwrap_err();
    assert!(matches!(error, EngineError::Integrity(_)), "{error:?}");
    assert!(
        error.to_string().contains("invalid complete record 3"),
        "{error}"
    );

    // Same verdict as the existing all-at-once committed read.
    let legacy = engine.read_thread_messages(&thread_id).await.unwrap_err();
    assert!(matches!(legacy, EngineError::Integrity(_)), "{legacy:?}");

    // A trailing partial line after the malformed complete line does not turn
    // the malformed line into an ignored tail for committed reads.
    append_raw(&engine, &thread_id, br#"{"type":"message""#);
    let error = engine
        .read_thread_messages_page(&thread_id, Some(2), 5)
        .await
        .unwrap_err();
    assert!(matches!(error, EngineError::Integrity(_)), "{error:?}");
    let legacy = engine.read_thread_messages(&thread_id).await.unwrap_err();
    assert!(matches!(legacy, EngineError::Integrity(_)), "{legacy:?}");
}

#[tokio::test]
async fn non_contiguous_seq_and_duplicate_ids_are_integrity_errors() {
    let (_dir, engine) = open().await;

    // seq gap: 1 followed by 3.
    let (gap_thread, gap_messages) = thread_with_messages(&engine, 1).await;
    let mut gap = gap_messages[0].clone();
    gap.seq = 3;
    gap.id = "gap-entry".into();
    append_raw(&engine, &gap_thread, &encode_record(&gap));
    let error = engine
        .read_thread_messages_page(&gap_thread, None, 1)
        .await
        .unwrap_err();
    assert!(matches!(error, EngineError::Integrity(_)), "{error:?}");
    assert!(error.to_string().contains("does not follow 2"), "{error}");
    let legacy = engine.read_thread_messages(&gap_thread).await.unwrap_err();
    assert!(matches!(legacy, EngineError::Integrity(_)), "{legacy:?}");

    // Duplicate id: seq 2 reuses seq 1's entry id.
    let (dup_thread, dup_messages) = thread_with_messages(&engine, 1).await;
    let mut duplicate = dup_messages[0].clone();
    duplicate.seq = 2;
    append_raw(&engine, &dup_thread, &encode_record(&duplicate));
    let error = engine
        .read_thread_messages_page(&dup_thread, Some(1), 5)
        .await
        .unwrap_err();
    assert!(matches!(error, EngineError::Integrity(_)), "{error:?}");
    assert!(error.to_string().contains("duplicate entry id"), "{error}");
    let legacy = engine.read_thread_messages(&dup_thread).await.unwrap_err();
    assert!(matches!(legacy, EngineError::Integrity(_)), "{legacy:?}");
}

#[tokio::test]
async fn agent_list_pages_use_stable_keyset_and_validate_bounds() {
    let (_dir, engine) = open().await;
    let mut created = Vec::new();
    for index in 0..7 {
        created.push(
            engine
                .create_agent(&format!("agent-{index}"))
                .await
                .unwrap(),
        );
    }
    // Force identical timestamps so only the id tie-breaker orders the page.
    sqlx::query("UPDATE agents SET created_at = 500")
        .execute(&engine.test_db())
        .await
        .unwrap();
    let mut tied: Vec<String> = created.iter().map(|agent| agent.id.clone()).collect();
    tied.sort();

    let first = engine.list_agents_page(None, 2).await.unwrap();
    assert_eq!(
        first
            .items
            .iter()
            .map(|agent| agent.id.clone())
            .collect::<Vec<_>>(),
        tied[..2].to_vec()
    );
    assert!(first.has_more);
    let last = first.items.last().unwrap();
    assert_eq!((last.created_at, last.id.as_str()), (500, tied[1].as_str()));

    // Insert after the first page to prove the cursor is a stable position,
    // not an offset that would shift the remaining tied rows.
    let inserted = engine.create_agent("late-agent").await.unwrap();
    let mut after = Some(ListCursor {
        at: last.created_at,
        id: last.id.clone(),
    });
    let mut seen = first
        .items
        .iter()
        .map(|agent| agent.id.clone())
        .collect::<Vec<_>>();
    let mut pages = 1;
    while let Some(cursor) = after.take() {
        let page = engine.list_agents_page(Some(&cursor), 2).await.unwrap();
        pages += 1;
        assert!(page.items.len() <= 2);
        seen.extend(page.items.iter().map(|agent| agent.id.clone()));
        if page.has_more {
            let tail = page.items.last().unwrap();
            after = Some(ListCursor {
                at: tail.created_at,
                id: tail.id.clone(),
            });
        } else {
            assert!(!page.has_more);
        }
    }
    assert_eq!(pages, 4);
    let expected = tied
        .iter()
        .cloned()
        .chain(std::iter::once(inserted.id.clone()))
        .collect::<Vec<_>>();
    assert_eq!(seen, expected);
    assert_eq!(seen.iter().collect::<HashSet<_>>().len(), 8);

    for bad in [0, MAX_LIST_PAGE_LIMIT + 1] {
        let error = engine.list_agents_page(None, bad).await.unwrap_err();
        assert!(
            matches!(error, EngineError::Conflict(_)),
            "{bad}: {error:?}"
        );
    }
    let end = ListCursor {
        at: inserted.created_at,
        id: inserted.id.clone(),
    };
    let empty = engine.list_agents_page(Some(&end), 2).await.unwrap();
    assert!(empty.items.is_empty());
    assert!(!empty.has_more);
    let all = engine
        .list_agents_page(None, MAX_LIST_PAGE_LIMIT)
        .await
        .unwrap();
    assert_eq!(all.items.len(), 8);
    assert!(!all.has_more);
}

#[tokio::test]
async fn thread_list_pages_use_a_stable_tie_breaking_keyset() {
    let (_dir, engine) = open().await;
    let agent = engine.create_agent("list agent").await.unwrap();
    for index in 0..7 {
        engine
            .create_thread(&agent.id, Some(&format!("purpose-{index}")))
            .await
            .unwrap();
    }
    // Force identical timestamps so only the id tie-breaker orders the page.
    sqlx::query("UPDATE threads SET created_at = 500 WHERE owner_agent_id = ?")
        .bind(&agent.id)
        .execute(&engine.test_db())
        .await
        .unwrap();
    let all = engine.list_threads(&agent.id).await.unwrap();
    assert_eq!(all.len(), 7);
    assert!(all.iter().all(|thread| thread.created_at == 500));
    let mut expected_ids: Vec<String> = all.iter().map(|thread| thread.id.clone()).collect();
    let sorted_ids = {
        let mut ids = expected_ids.clone();
        ids.sort();
        ids
    };
    assert_eq!(expected_ids, sorted_ids);
    expected_ids.clear();

    // Walk with limit 2; insert a new thread after the first page. Its
    // created_at is later, so it appears in a later page without duplicating
    // or skipping any tied-timestamp thread.
    let mut first = true;
    let mut collected: Vec<(i64, String)> = Vec::new();
    let mut after: Option<ListCursor> = None;
    let mut pages = 0usize;
    loop {
        let page = engine
            .list_threads_page(&agent.id, after.as_ref(), 2)
            .await
            .unwrap();
        pages += 1;
        assert!(page.items.len() <= 2);
        if first {
            first = false;
            assert!(page.has_more);
            let inserted = engine
                .create_thread(&agent.id, Some("inserted mid-walk"))
                .await
                .unwrap();
            assert!(inserted.created_at > 500);
        }
        collected.extend(
            page.items
                .iter()
                .map(|thread| (thread.created_at, thread.id.clone())),
        );
        if !page.has_more {
            break;
        }
        let last = page.items.last().expect("has_more implies a full page");
        after = Some(ListCursor {
            at: last.created_at,
            id: last.id.clone(),
        });
        assert!(pages < 20, "thread pagination did not terminate");
    }
    let final_list = engine.list_threads(&agent.id).await.unwrap();
    let final_pairs: Vec<(i64, String)> = final_list
        .iter()
        .map(|thread| (thread.created_at, thread.id.clone()))
        .collect();
    assert_eq!(collected, final_pairs);
    assert_eq!(collected.len(), 8);
    assert_eq!(pages, 4);
    let unique: HashSet<String> = collected.iter().map(|(_, id)| id.clone()).collect();
    assert_eq!(unique.len(), 8);
    assert!(final_list
        .iter()
        .any(|thread| thread.purpose.as_deref() == Some("inserted mid-walk")));

    // Default-sized large page and invalid limits.
    let page = engine
        .list_threads_page(&agent.id, None, MAX_LIST_PAGE_LIMIT)
        .await
        .unwrap();
    assert_eq!(page.items.len(), 8);
    assert!(!page.has_more);
    for bad in [0, MAX_LIST_PAGE_LIMIT + 1] {
        let error = engine
            .list_threads_page(&agent.id, None, bad)
            .await
            .unwrap_err();
        assert!(
            matches!(error, EngineError::Conflict(_)),
            "{bad}: {error:?}"
        );
    }
    let empty = engine
        .list_threads_page("missing-owner", None, 2)
        .await
        .unwrap();
    assert!(empty.items.is_empty());
    assert!(!empty.has_more);
}

#[tokio::test]
async fn run_and_approval_list_pages_are_bounded_and_stable() {
    let (_dir, engine) = open().await;
    let agent = engine.create_agent("runs agent").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    for index in 0..7 {
        engine
            .submit_user_message(&thread.id, format!("run {index}"))
            .await
            .unwrap();
    }
    // Tie every run timestamp so the id tie-breaker carries the keyset.
    sqlx::query("UPDATE runs SET created_at = 700 WHERE thread_id = ?")
        .bind(&thread.id)
        .execute(&engine.test_db())
        .await
        .unwrap();
    let runs = engine.list_runs(&thread.id).await.unwrap();
    assert_eq!(runs.len(), 7);
    assert!(runs.iter().all(|run| run.created_at == 700));
    let expected: Vec<(i64, String)> = runs
        .iter()
        .map(|run| (run.created_at, run.id.clone()))
        .collect();

    let mut collected = Vec::new();
    let mut sizes = Vec::new();
    let mut after: Option<ListCursor> = None;
    for _ in 0..16 {
        let page = engine
            .list_runs_page(&thread.id, after.as_ref(), 2)
            .await
            .unwrap();
        assert!(page.items.len() <= 2);
        sizes.push(page.items.len());
        collected.extend(
            page.items
                .iter()
                .map(|run| (run.created_at, run.id.clone())),
        );
        if !page.has_more {
            break;
        }
        let last = page.items.last().unwrap();
        after = Some(ListCursor {
            at: last.created_at,
            id: last.id.clone(),
        });
    }
    assert_eq!(collected, expected);
    assert_eq!(sizes, vec![2, 2, 2, 1]);
    let all = engine
        .list_runs_page(&thread.id, None, MAX_LIST_PAGE_LIMIT)
        .await
        .unwrap();
    assert_eq!(
        all.items
            .iter()
            .map(|run| run.id.clone())
            .collect::<Vec<_>>(),
        runs.iter().map(|run| run.id.clone()).collect::<Vec<_>>()
    );
    assert!(!all.has_more);
    let empty = engine
        .list_runs_page("missing-thread", None, 2)
        .await
        .unwrap();
    assert!(empty.items.is_empty());
    assert!(!empty.has_more);
    for bad in [0, MAX_LIST_PAGE_LIMIT + 1] {
        let error = engine
            .list_runs_page(&thread.id, None, bad)
            .await
            .unwrap_err();
        assert!(
            matches!(error, EngineError::Conflict(_)),
            "{bad}: {error:?}"
        );
    }

    // Approvals: run the first pending run so approvals can be requested.
    let running = engine
        .begin_next_run(&thread.id, "driver", 30_000)
        .await
        .unwrap()
        .expect("a pending run exists");
    for index in 0..6 {
        let payload = sha256_json(&json!(format!("payload-{index}"))).unwrap();
        engine
            .request_approval(
                &running.id,
                &format!("call-{index}"),
                "local_shell",
                Some("worker"),
                Some("/work"),
                &payload,
                "policy-v1",
                None,
            )
            .await
            .unwrap();
    }
    sqlx::query("UPDATE approvals SET requested_at = 800 WHERE run_id = ?")
        .bind(&running.id)
        .execute(&engine.test_db())
        .await
        .unwrap();
    let approvals = engine.approvals_for_run(&running.id).await.unwrap();
    assert_eq!(approvals.len(), 6);
    assert!(approvals
        .iter()
        .all(|approval| approval.requested_at == 800));
    let expected: Vec<(i64, String)> = approvals
        .iter()
        .map(|approval| (approval.requested_at, approval.id.clone()))
        .collect();

    let mut collected = Vec::new();
    let mut sizes = Vec::new();
    let mut after: Option<ListCursor> = None;
    for _ in 0..16 {
        let page = engine
            .approvals_for_run_page(&running.id, after.as_ref(), 4)
            .await
            .unwrap();
        assert!(page.items.len() <= 4);
        sizes.push(page.items.len());
        collected.extend(
            page.items
                .iter()
                .map(|approval| (approval.requested_at, approval.id.clone())),
        );
        if !page.has_more {
            break;
        }
        let last = page.items.last().unwrap();
        after = Some(ListCursor {
            at: last.requested_at,
            id: last.id.clone(),
        });
    }
    assert_eq!(collected, expected);
    assert_eq!(sizes, vec![4, 2]);
    let all = engine
        .approvals_for_run_page(&running.id, None, MAX_LIST_PAGE_LIMIT)
        .await
        .unwrap();
    assert_eq!(
        all.items
            .iter()
            .map(|approval| approval.id.clone())
            .collect::<Vec<_>>(),
        approvals
            .iter()
            .map(|approval| approval.id.clone())
            .collect::<Vec<_>>()
    );
    assert!(!all.has_more);
    let empty = engine
        .approvals_for_run_page("missing-run", None, 2)
        .await
        .unwrap();
    assert!(empty.items.is_empty());
    assert!(!empty.has_more);
    for bad in [0, MAX_LIST_PAGE_LIMIT + 1] {
        let error = engine
            .approvals_for_run_page(&running.id, None, bad)
            .await
            .unwrap_err();
        assert!(
            matches!(error, EngineError::Conflict(_)),
            "{bad}: {error:?}"
        );
    }
}

#[tokio::test]
async fn global_run_pages_filter_threads_and_status_with_stable_ties() {
    let (_dir, engine) = open().await;
    let agent = engine.create_agent("global runs agent").await.unwrap();
    let first_thread = engine.create_thread(&agent.id, None).await.unwrap();
    let second_thread = engine.create_thread(&agent.id, None).await.unwrap();
    for index in 0..3 {
        engine
            .submit_user_message(&first_thread.id, format!("first {index}"))
            .await
            .unwrap();
    }
    for index in 0..2 {
        engine
            .submit_user_message(&second_thread.id, format!("second {index}"))
            .await
            .unwrap();
    }
    sqlx::query("UPDATE runs SET created_at = 800")
        .execute(&engine.test_db())
        .await
        .unwrap();
    let first_runs = engine.list_runs(&first_thread.id).await.unwrap();
    let second_runs = engine.list_runs(&second_thread.id).await.unwrap();
    sqlx::query("UPDATE runs SET status = 'running' WHERE id = ?")
        .bind(&first_runs[0].id)
        .execute(&engine.test_db())
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET status = 'completed' WHERE id = ?")
        .bind(&second_runs[0].id)
        .execute(&engine.test_db())
        .await
        .unwrap();
    let mut expected: Vec<(i64, String)> = first_runs
        .iter()
        .chain(second_runs.iter())
        .map(|run| (run.created_at, run.id.clone()))
        .collect();
    expected.sort();
    assert_eq!(expected.len(), 5);

    let all = engine
        .list_runs_global_page(None, None, None, 10)
        .await
        .unwrap();
    assert_eq!(
        all.items
            .iter()
            .map(|run| (run.created_at, run.id.clone()))
            .collect::<Vec<_>>(),
        expected
    );
    assert!(!all.has_more);

    let first_page = engine
        .list_runs_global_page(Some(&first_thread.id), None, None, 10)
        .await
        .unwrap();
    assert_eq!(
        first_page
            .items
            .iter()
            .map(|run| run.id.clone())
            .collect::<Vec<_>>(),
        first_runs
            .iter()
            .map(|run| run.id.clone())
            .collect::<Vec<_>>()
    );
    let running = engine
        .list_runs_global_page(Some(&first_thread.id), Some("running"), None, 10)
        .await
        .unwrap();
    assert_eq!(running.items.len(), 1);
    assert_eq!(running.items[0].id, first_runs[0].id);
    let completed = engine
        .list_runs_global_page(Some(&second_thread.id), Some("completed"), None, 10)
        .await
        .unwrap();
    assert_eq!(completed.items.len(), 1);
    assert_eq!(completed.items[0].id, second_runs[0].id);
    let pending = engine
        .list_runs_global_page(None, Some("pending"), None, 10)
        .await
        .unwrap();
    assert_eq!(pending.items.len(), 3);
    let mismatched = engine
        .list_runs_global_page(Some(&second_thread.id), Some("running"), None, 10)
        .await
        .unwrap();
    assert!(mismatched.items.is_empty());
    assert!(!mismatched.has_more);
    let missing = engine
        .list_runs_global_page(Some("missing-thread"), None, None, 10)
        .await
        .unwrap();
    assert!(missing.items.is_empty());

    let mut collected = Vec::new();
    let mut sizes = Vec::new();
    let mut after: Option<ListCursor> = None;
    for _ in 0..8 {
        let page = engine
            .list_runs_global_page(None, None, after.as_ref(), 2)
            .await
            .unwrap();
        sizes.push(page.items.len());
        collected.extend(
            page.items
                .iter()
                .map(|run| (run.created_at, run.id.clone())),
        );
        if !page.has_more {
            break;
        }
        let last = page.items.last().unwrap();
        after = Some(ListCursor {
            at: last.created_at,
            id: last.id.clone(),
        });
    }
    assert_eq!(sizes, vec![2, 2, 1]);
    assert_eq!(collected, expected);

    for bad in ["", "PENDING", "bogus"] {
        let error = engine
            .list_runs_global_page(None, Some(bad), None, 2)
            .await
            .unwrap_err();
        assert!(
            matches!(error, EngineError::Conflict(_)),
            "{bad}: {error:?}"
        );
    }
    for bad_thread in ["", "   "] {
        let error = engine
            .list_runs_global_page(Some(bad_thread), None, None, 2)
            .await
            .unwrap_err();
        assert!(
            matches!(error, EngineError::Conflict(_)),
            "{bad_thread:?}: {error:?}"
        );
    }
    for bad in [0, MAX_LIST_PAGE_LIMIT + 1] {
        let error = engine
            .list_runs_global_page(None, None, None, bad)
            .await
            .unwrap_err();
        assert!(
            matches!(error, EngineError::Conflict(_)),
            "{bad}: {error:?}"
        );
    }
}

#[tokio::test]
async fn global_approval_pages_filter_status_tie_break_and_reject_invalid_bounds() {
    let (_dir, engine) = open().await;
    let agent = engine.create_agent("approval feed agent").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    engine
        .submit_user_message(&thread.id, "approval feed run")
        .await
        .unwrap();
    let running = engine
        .begin_next_run(&thread.id, "driver", 30_000)
        .await
        .unwrap()
        .expect("a pending run exists");
    for index in 0..6 {
        let payload = sha256_json(&json!(format!("global-approval-{index}"))).unwrap();
        engine
            .request_approval(
                &running.id,
                &format!("call-{index}"),
                "local_shell",
                Some("worker"),
                Some("/work"),
                &payload,
                "policy-v1",
                None,
            )
            .await
            .unwrap();
    }
    sqlx::query("UPDATE approvals SET requested_at = 800 WHERE run_id = ?")
        .bind(&running.id)
        .execute(&engine.test_db())
        .await
        .unwrap();
    sqlx::query("UPDATE approvals SET status = 'denied' WHERE tool_call_id = 'call-4'")
        .execute(&engine.test_db())
        .await
        .unwrap();
    sqlx::query("UPDATE approvals SET status = 'approved' WHERE tool_call_id = 'call-5'")
        .execute(&engine.test_db())
        .await
        .unwrap();
    let rows = engine.approvals_for_run(&running.id).await.unwrap();
    let mut all_ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
    all_ids.sort();
    let mut pending_ids: Vec<String> = rows
        .iter()
        .filter(|row| row.status.as_str() == "pending")
        .map(|row| row.id.clone())
        .collect();
    pending_ids.sort();
    let denied_id = rows
        .iter()
        .find(|row| row.status.as_str() == "denied")
        .unwrap()
        .id
        .clone();
    let approved_id = rows
        .iter()
        .find(|row| row.status.as_str() == "approved")
        .unwrap()
        .id
        .clone();
    assert_eq!(all_ids.len(), 6);
    assert_eq!(pending_ids.len(), 4);

    let all = engine.list_approvals_page(None, None, 10).await.unwrap();
    assert!(!all.has_more);
    assert_eq!(
        all.items
            .iter()
            .map(|row| row.id.clone())
            .collect::<Vec<_>>(),
        all_ids
    );
    let denied = engine
        .list_approvals_page(Some("denied"), None, 10)
        .await
        .unwrap();
    assert_eq!(denied.items.len(), 1);
    assert_eq!(denied.items[0].id, denied_id);
    let approved = engine
        .list_approvals_page(Some("approved"), None, 10)
        .await
        .unwrap();
    assert_eq!(approved.items.len(), 1);
    assert_eq!(approved.items[0].id, approved_id);
    for empty_status in ["expired", "cancelled"] {
        let empty = engine
            .list_approvals_page(Some(empty_status), None, 10)
            .await
            .unwrap();
        assert!(empty.items.is_empty(), "{empty_status}");
        assert!(!empty.has_more, "{empty_status}");
    }

    let mut after: Option<ListCursor> = None;
    let mut seen = Vec::new();
    let mut sizes = Vec::new();
    for _ in 0..8 {
        let page = engine
            .list_approvals_page(Some("pending"), after.as_ref(), 2)
            .await
            .unwrap();
        assert!(page.items.len() <= 2);
        sizes.push(page.items.len());
        seen.extend(page.items.iter().map(|row| row.id.clone()));
        if !page.has_more {
            break;
        }
        let last = page.items.last().expect("has_more implies a full page");
        after = Some(ListCursor {
            at: last.requested_at,
            id: last.id.clone(),
        });
    }
    assert_eq!(seen, pending_ids);
    assert_eq!(sizes, vec![2, 2]);

    for bad in ["", "PENDING", "unknown"] {
        let error = engine
            .list_approvals_page(Some(bad), None, 2)
            .await
            .unwrap_err();
        assert!(
            matches!(error, EngineError::Conflict(_)),
            "{bad}: {error:?}"
        );
    }
    for bad in [0, MAX_LIST_PAGE_LIMIT + 1] {
        let error = engine
            .list_approvals_page(None, None, bad)
            .await
            .unwrap_err();
        assert!(
            matches!(error, EngineError::Conflict(_)),
            "{bad}: {error:?}"
        );
    }
}
