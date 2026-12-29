//! Real HTTP + engine pagination tests for V2: bounded streaming message pages
//! (after_seq/limit) and bounded keyset pagination for thread, run and approval
//! lists, including authentication enforcement on the paginated routes.

use std::collections::HashSet;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

mod support;
use support::TestStorage;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use personal_agent_agent_loop::{CancelToken, ModelClient, ModelError, ModelRequest};
use personal_agent_engine::{sha256_json, Engine, EngineOptions, MessageDraft};
use personal_agent_pi_ai::AssistantMessageEventStream;
use personal_agent_v2_api::{router, serve_with_shutdown, V2Service};
use serde_json::{json, Value};
use tempfile::TempDir;
use tower::ServiceExt;

/// The pagination tests only read; they never drive a model.
struct NeverModel;

#[async_trait]
impl ModelClient for NeverModel {
    async fn stream(
        &self,
        _request: ModelRequest,
        _cancel: CancelToken,
    ) -> Result<AssistantMessageEventStream, ModelError> {
        Err(ModelError::new("pagination tests never call the model"))
    }
}

struct PaginationApp {
    _dir: TempDir,
    engine: Engine,
    router: Router,
}

impl PaginationApp {
    async fn new(token: Option<&str>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
        let mut service = V2Service::new(
            engine.clone(),
            Arc::new(NeverModel),
            "pagination test system prompt",
        );
        if let Some(token) = token {
            service = service.with_optional_api_token(Some(token.to_owned()));
        }
        let router = router(service);
        Self {
            _dir: dir,
            engine,
            router,
        }
    }
}

async fn get_json(app: &PaginationApp, uri: &str, token: Option<&str>) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(Method::GET).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let request = builder.body(Body::empty()).unwrap();
    let response = app.router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 8 * 1024 * 1024)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap_or_else(|error| {
        panic!(
            "non-JSON response for {uri} ({status}): {error}: {}",
            String::from_utf8_lossy(&bytes)
        )
    });
    (status, body)
}

fn seqs(body: &Value) -> Vec<u64> {
    body["messages"]
        .as_array()
        .expect("messages array")
        .iter()
        .map(|message| message["seq"].as_u64().expect("message seq"))
        .collect()
}

fn ids(body: &Value, key: &str) -> Vec<String> {
    body[key]
        .as_array()
        .unwrap_or_else(|| panic!("{key} array missing in {body}"))
        .iter()
        .map(|item| {
            item["id"]
                .as_str()
                .unwrap_or_else(|| panic!("{key} item id missing in {item}"))
                .to_owned()
        })
        .collect()
}

fn append_raw(engine: &Engine, thread_id: &str, bytes: &[u8]) {
    let mut file = OpenOptions::new()
        .append(true)
        .open(engine.test_thread_path(thread_id))
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

async fn seed_messages(engine: &Engine, agent_id: &str, count: usize) -> String {
    let thread = engine.create_thread(agent_id, None).await.unwrap();
    for index in 0..count {
        let text = format!("message {index}");
        engine
            .append_message(&thread.id, MessageDraft::user(text))
            .await
            .unwrap();
    }
    thread.id
}

async fn walk_http_messages(
    app: &PaginationApp,
    thread_id: &str,
    limit: usize,
) -> (Vec<u64>, Vec<(bool, Option<u64>)>) {
    let mut collected = Vec::new();
    let mut meta = Vec::new();
    let mut after: Option<u64> = None;
    for _ in 0..64 {
        let uri = match after {
            Some(after) => {
                format!("/v2/threads/{thread_id}/messages?after_seq={after}&limit={limit}")
            }
            None => format!("/v2/threads/{thread_id}/messages?limit={limit}"),
        };
        let (status, body) = get_json(app, &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        let page_seqs = seqs(&body);
        assert!(page_seqs.len() <= limit, "{uri}: {body}");
        let has_more = body["has_more"].as_bool().expect("has_more bool");
        assert!(body.get("next_after_seq").is_some(), "{body}");
        let next = body["next_after_seq"].as_u64();
        if has_more {
            assert_eq!(next, page_seqs.last().copied(), "{body}");
            assert!(!page_seqs.is_empty(), "{body}");
        } else {
            assert!(body["next_after_seq"].is_null(), "{body}");
            assert_eq!(next, None);
        }
        collected.extend(page_seqs);
        meta.push((has_more, next));
        if !has_more {
            return (collected, meta);
        }
        after = next;
    }
    panic!("HTTP message pagination did not terminate");
}

#[tokio::test]
async fn messages_paginate_with_after_seq_and_limit() {
    let app = PaginationApp::new(None).await;
    let agent = app.engine.create_agent("pagination-agent").await.unwrap();
    let thread_id = seed_messages(&app.engine, &agent.id, 7).await;
    let base = format!("/v2/threads/{thread_id}/messages");

    // No pagination params: same response shape as before for <= 100 entries,
    // plus the two new metadata fields.
    let (status, body) = get_json(&app, &base, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["thread_id"], thread_id.as_str());
    assert_eq!(seqs(&body), vec![1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(body["has_more"], false);
    assert!(body["next_after_seq"].is_null());
    // Existing message DTO fields are unchanged.
    let first = &body["messages"][0];
    assert_eq!(first["seq"], 1);
    assert_eq!(first["role"], "user");
    assert!(first["id"].is_string());
    assert!(first["content"].is_array());

    // Multi-page walk: no gaps, no duplicates, ascending seq.
    let (collected, meta) = walk_http_messages(&app, &thread_id, 3).await;
    assert_eq!(collected, vec![1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(meta, vec![(true, Some(3)), (true, Some(6)), (false, None)]);
    for limit in [1usize, 2, 4, 6, 7, 10, 100, 200] {
        let (collected, _) = walk_http_messages(&app, &thread_id, limit).await;
        assert_eq!(collected, vec![1, 2, 3, 4, 5, 6, 7], "limit {limit}");
    }

    // Non-contiguous and exact-boundary after_seq values.
    let (status, body) = get_json(&app, &format!("{base}?after_seq=2&limit=2"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![3, 4]);
    assert_eq!(body["has_more"], true);
    assert_eq!(body["next_after_seq"], 4);

    let (status, body) = get_json(&app, &format!("{base}?after_seq=0&limit=2"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![1, 2]);

    let (status, body) = get_json(&app, &format!("{base}?after_seq=4&limit=10"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![5, 6, 7]);
    assert_eq!(body["has_more"], false);
    assert!(body["next_after_seq"].is_null());

    let (status, body) = get_json(&app, &format!("{base}?after_seq=1&limit=6"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![2, 3, 4, 5, 6, 7]);
    assert_eq!(body["has_more"], false);
    assert!(body["next_after_seq"].is_null());

    // Beyond the last message: empty terminal page, not an error.
    for after in [7u64, 8, 1_000, u64::MAX] {
        let (status, body) =
            get_json(&app, &format!("{base}?after_seq={after}&limit=5"), None).await;
        assert_eq!(status, StatusCode::OK, "after {after}: {body}");
        assert!(seqs(&body).is_empty());
        assert_eq!(body["has_more"], false);
        assert!(body["next_after_seq"].is_null());
    }

    // Newly appended messages appear in later pages without duplicates; page
    // reads are independent, not a snapshot.
    let (status, body) = get_json(&app, &format!("{base}?limit=3"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![1, 2, 3]);
    assert_eq!(body["next_after_seq"], 3);
    app.engine
        .append_message(&thread_id, MessageDraft::user("appended mid-walk"))
        .await
        .unwrap();
    let (status, body) = get_json(&app, &format!("{base}?after_seq=3&limit=3"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![4, 5, 6]);
    assert_eq!(body["has_more"], true);
    assert_eq!(body["next_after_seq"], 6);
    let (status, body) = get_json(&app, &format!("{base}?after_seq=6&limit=3"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![7, 8]);
    assert_eq!(body["has_more"], false);
    assert!(body["next_after_seq"].is_null());
    let (collected, meta) = walk_http_messages(&app, &thread_id, 3).await;
    assert_eq!(collected, vec![1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(meta, vec![(true, Some(3)), (true, Some(6)), (false, None)]);
}

#[tokio::test]
async fn message_query_validation_is_json_400() {
    let app = PaginationApp::new(None).await;
    let agent = app.engine.create_agent("validation-agent").await.unwrap();
    let thread_id = seed_messages(&app.engine, &agent.id, 3).await;
    let base = format!("/v2/threads/{thread_id}/messages");

    let bad_queries = [
        "after_seq=",
        "after_seq=-1",
        "after_seq=abc",
        "after_seq=1.5",
        "after_seq=%2B1",
        "after_seq=%201",
        "after_seq=18446744073709551616",
        "after_seq=1e2",
        "after_seq=0x10",
        "limit=0",
        "limit=201",
        "limit=-1",
        "limit=abc",
        "limit=1.5",
        "limit=",
        "limit=%2B1",
        "limit=%201",
        "limit=99999999999999999999999999",
        "limit=0&after_seq=1",
        "after_seq=1&limit=200&limit=1",
    ];
    for query in bad_queries {
        let uri = format!("{base}?{query}");
        let (status, body) = get_json(&app, &uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert_eq!(body["error"]["code"], "invalid_query", "{query}: {body}");
        assert!(body["error"]["message"].is_string(), "{query}: {body}");
    }

    // Missing thread is still 404 with valid pagination; invalid pagination is
    // rejected as 400 before the thread lookup.
    let (status, body) = get_json(&app, "/v2/threads/no-such-thread/messages?limit=1", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["code"], "not_found");
    let (status, body) = get_json(&app, "/v2/threads/no-such-thread/messages?limit=0", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], "invalid_query");

    // Accepted boundaries: after_seq=0 and u64::MAX, limit=1 and limit=200.
    let (status, body) = get_json(&app, &format!("{base}?after_seq=0&limit=1"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![1]);
    let (status, body) = get_json(
        &app,
        &format!("{base}?after_seq=18446744073709551615&limit=200"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(seqs(&body).is_empty());
}

#[tokio::test]
async fn trailing_partial_is_ignored_and_malformed_middle_is_integrity_500() {
    let app = PaginationApp::new(None).await;
    let agent = app.engine.create_agent("tail-agent").await.unwrap();
    let thread_id = seed_messages(&app.engine, &agent.id, 3).await;
    let base = format!("/v2/threads/{thread_id}/messages");

    // Trailing bytes without a newline are an uncommitted partial record.
    append_raw(
        &app.engine,
        &thread_id,
        br#"{"type":"message","id":"partial-tail""#,
    );

    let (status, body) = get_json(&app, &base, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![1, 2, 3]);
    assert_eq!(body["has_more"], false);
    assert!(body["next_after_seq"].is_null());

    let (status, body) = get_json(&app, &format!("{base}?after_seq=2&limit=1"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![3]);
    assert_eq!(body["has_more"], false);
    assert!(body["next_after_seq"].is_null());

    // The next complete append recovers the tail and appears in a later page.
    let appended = app
        .engine
        .append_message(&thread_id, MessageDraft::user("after the tail"))
        .await
        .unwrap();
    assert_eq!(appended.seq, 4);
    let (status, body) = get_json(&app, &format!("{base}?after_seq=3&limit=1"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![4]);
    assert_eq!(body["has_more"], false);
    assert!(body["next_after_seq"].is_null());

    // A malformed complete line followed by more bytes is middle corruption:
    // even a page that needs only the first message fails with the same
    // integrity verdict as the existing whole-file read.
    let broken_thread = app.engine.create_thread(&agent.id, None).await.unwrap();
    for index in 0..2 {
        app.engine
            .append_message(&broken_thread.id, MessageDraft::user(format!("ok {index}")))
            .await
            .unwrap();
    }
    append_raw(&app.engine, &broken_thread.id, b"not-json\n");
    append_raw(
        &app.engine,
        &broken_thread.id,
        b"{\"type\":\"message\",\"id\":\"unterminated\"}\n",
    );
    let broken_base = format!("/v2/threads/{}/messages", broken_thread.id);
    let (status, body) = get_json(&app, &format!("{broken_base}?limit=1"), None).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(body["error"]["code"], "integrity_error", "{body}");
    assert!(body.get("messages").is_none(), "{body}");
    let (status, body) = get_json(&app, &format!("{broken_base}?after_seq=1&limit=5"), None).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(body["error"]["code"], "integrity_error");
    let legacy = app
        .engine
        .read_thread_messages(&broken_thread.id)
        .await
        .unwrap_err();
    assert!(matches!(
        legacy,
        personal_agent_engine::EngineError::Integrity(_)
    ));
}

#[tokio::test]
async fn thread_list_is_bounded_and_keyset_paginated() {
    let app = PaginationApp::new(None).await;
    let agent = app.engine.create_agent("thread-list-agent").await.unwrap();
    for index in 0..7 {
        app.engine
            .create_thread(&agent.id, Some(&format!("purpose-{index}")))
            .await
            .unwrap();
    }
    sqlx::query("UPDATE threads SET created_at = 500 WHERE owner_agent_id = ?")
        .bind(&agent.id)
        .execute(&app.engine.test_db())
        .await
        .unwrap();

    // Default (no pagination params) still returns every item when <= 100,
    // preserving the existing fields plus the new metadata.
    let (status, body) = get_json(
        &app,
        &format!("/v2/threads?owner_agent_id={}", agent.id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["owner_agent_id"], agent.id.as_str());
    assert_eq!(ids(&body, "threads").len(), 7);
    assert_eq!(body["has_more"], false);
    assert!(body["next_cursor"].is_null());

    // Keyset walk with limit=2 and a mid-walk insert. All original threads
    // share created_at=500, so only the id tie-breaker orders them.
    let mut cursor: Option<String> = None;
    let mut collected = Vec::new();
    let mut pages = Vec::new();
    for index in 0..32 {
        let uri = match &cursor {
            Some(cursor) => format!(
                "/v2/threads?owner_agent_id={}&limit=2&cursor={cursor}",
                agent.id
            ),
            None => format!("/v2/threads?owner_agent_id={}&limit=2", agent.id),
        };
        let (status, body) = get_json(&app, &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        assert_eq!(body["owner_agent_id"], agent.id.as_str());
        let page = ids(&body, "threads");
        assert!(page.len() <= 2);
        let has_more = body["has_more"].as_bool().expect("has_more bool");
        if has_more {
            assert_eq!(page.len(), 2);
            assert!(body["next_cursor"].is_string(), "{body}");
        } else {
            assert!(body["next_cursor"].is_null(), "{body}");
        }
        pages.push((page.len(), has_more));
        collected.extend(page);
        if index == 0 {
            assert!(has_more);
            app.engine
                .create_thread(&agent.id, Some("inserted mid-walk"))
                .await
                .unwrap();
        }
        if !has_more {
            break;
        }
        cursor = Some(body["next_cursor"].as_str().unwrap().to_owned());
    }
    let expected: Vec<String> = app
        .engine
        .list_threads(&agent.id)
        .await
        .unwrap()
        .into_iter()
        .map(|thread| thread.id)
        .collect();
    assert_eq!(collected, expected);
    assert_eq!(collected.len(), 8);
    assert_eq!(pages, vec![(2, true), (2, true), (2, true), (2, false)]);
    let unique: HashSet<String> = collected.iter().cloned().collect();
    assert_eq!(unique.len(), 8);

    for query in [
        "limit=0",
        "limit=201",
        "limit=-1",
        "limit=abc",
        "limit=",
        "cursor=",
        "cursor=zz",
        "cursor=abc",
        "cursor=nothex!",
        "limit=1&cursor=zz",
    ] {
        let uri = format!("/v2/threads?owner_agent_id={}&{query}", agent.id);
        let (status, body) = get_json(&app, &uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert_eq!(body["error"]["code"], "invalid_query", "{query}: {body}");
    }
    let invalid_cursors = [
        hex::encode(b"not json"),
        hex::encode(br#"{"v":2,"at":500,"id":"x"}"#),
        hex::encode(br#"{"v":1,"at":500}"#),
        hex::encode(br#"{"v":1,"at":500,"id":""}"#),
        hex::encode(br#"{"v":1,"at":-1,"id":"x"}"#),
        hex::encode(br#"{"v":1,"at":500,"id":"x","extra":true}"#),
        hex::encode(br#"{"v":1,"at":500,"id":123}"#),
        "a".repeat(258),
    ];
    for raw in invalid_cursors {
        let uri = format!("/v2/threads?owner_agent_id={}&cursor={raw}", agent.id);
        let (status, body) = get_json(&app, &uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{raw}: {body}");
        assert_eq!(body["error"]["code"], "invalid_query");
    }

    // Missing owner stays 400 invalid_query; unknown owner stays 404.
    let (status, body) = get_json(&app, "/v2/threads?limit=1", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], "invalid_query");
    let (status, body) = get_json(
        &app,
        "/v2/threads?owner_agent_id=00000000-0000-0000-0000-000000000000",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["code"], "not_found");
}

#[tokio::test]
async fn run_and_approval_lists_are_bounded_and_keyset_paginated() {
    let app = PaginationApp::new(None).await;
    let agent = app.engine.create_agent("run-list-agent").await.unwrap();
    let thread = app.engine.create_thread(&agent.id, None).await.unwrap();
    for index in 0..7 {
        app.engine
            .submit_user_message(&thread.id, format!("run {index}"))
            .await
            .unwrap();
    }
    sqlx::query("UPDATE runs SET created_at = 700 WHERE thread_id = ?")
        .bind(&thread.id)
        .execute(&app.engine.test_db())
        .await
        .unwrap();
    let expected_runs: Vec<String> = app
        .engine
        .list_runs(&thread.id)
        .await
        .unwrap()
        .into_iter()
        .map(|run| run.id)
        .collect();
    assert_eq!(expected_runs.len(), 7);

    // Default list (no pagination params) is unchanged for <= 100 rows.
    let (status, body) = get_json(&app, &format!("/v2/threads/{}/runs", thread.id), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["thread_id"], thread.id.as_str());
    assert_eq!(ids(&body, "runs"), expected_runs);
    assert_eq!(body["has_more"], false);
    assert!(body["next_cursor"].is_null());

    let mut cursor: Option<String> = None;
    let mut collected = Vec::new();
    let mut pages = Vec::new();
    for _ in 0..16 {
        let uri = match &cursor {
            Some(cursor) => format!("/v2/threads/{}/runs?limit=3&cursor={cursor}", thread.id),
            None => format!("/v2/threads/{}/runs?limit=3", thread.id),
        };
        let (status, body) = get_json(&app, &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        assert_eq!(body["thread_id"], thread.id.as_str());
        let page = ids(&body, "runs");
        let has_more = body["has_more"].as_bool().expect("has_more bool");
        if has_more {
            assert_eq!(page.len(), 3);
            assert!(body["next_cursor"].is_string(), "{body}");
        } else {
            assert!(body["next_cursor"].is_null(), "{body}");
        }
        pages.push((page.len(), has_more));
        collected.extend(page);
        if !has_more {
            break;
        }
        cursor = Some(body["next_cursor"].as_str().unwrap().to_owned());
    }
    assert_eq!(collected, expected_runs);
    assert_eq!(pages, vec![(3, true), (3, true), (1, false)]);

    for query in ["limit=0", "limit=201", "limit=abc", "cursor=", "cursor=zz"] {
        let uri = format!("/v2/threads/{}/runs?{query}", thread.id);
        let (status, body) = get_json(&app, &uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert_eq!(body["error"]["code"], "invalid_query");
    }
    let (status, body) = get_json(&app, "/v2/threads/no-such-thread/runs?limit=1", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["code"], "not_found");
    let (status, body) = get_json(&app, "/v2/threads/no-such-thread/runs?limit=0", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], "invalid_query");

    // Approvals: run one pending run so distinct approvals can be requested.
    let running = app
        .engine
        .begin_next_run(&thread.id, "driver", 30_000)
        .await
        .unwrap()
        .expect("a pending run exists");
    for index in 0..6 {
        let payload = sha256_json(&json!(format!("approval-payload-{index}"))).unwrap();
        app.engine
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
        .execute(&app.engine.test_db())
        .await
        .unwrap();
    let expected_approvals: Vec<String> = app
        .engine
        .approvals_for_run(&running.id)
        .await
        .unwrap()
        .into_iter()
        .map(|approval| approval.id)
        .collect();
    assert_eq!(expected_approvals.len(), 6);

    let (status, body) = get_json(&app, &format!("/v2/runs/{}/approvals", running.id), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["run_id"], running.id.as_str());
    assert_eq!(ids(&body, "approvals"), expected_approvals);
    assert_eq!(body["has_more"], false);
    assert!(body["next_cursor"].is_null());

    let mut cursor: Option<String> = None;
    let mut collected = Vec::new();
    let mut pages = Vec::new();
    for _ in 0..16 {
        let uri = match &cursor {
            Some(cursor) => format!("/v2/runs/{}/approvals?limit=4&cursor={cursor}", running.id),
            None => format!("/v2/runs/{}/approvals?limit=4", running.id),
        };
        let (status, body) = get_json(&app, &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        assert_eq!(body["run_id"], running.id.as_str());
        let page = ids(&body, "approvals");
        let has_more = body["has_more"].as_bool().expect("has_more bool");
        if has_more {
            assert_eq!(page.len(), 4);
            assert!(body["next_cursor"].is_string(), "{body}");
        } else {
            assert!(body["next_cursor"].is_null(), "{body}");
        }
        pages.push((page.len(), has_more));
        collected.extend(page);
        if !has_more {
            break;
        }
        cursor = Some(body["next_cursor"].as_str().unwrap().to_owned());
    }
    assert_eq!(collected, expected_approvals);
    assert_eq!(pages, vec![(4, true), (2, false)]);

    for query in ["limit=0", "limit=201", "limit=abc", "cursor=", "cursor=zz"] {
        let uri = format!("/v2/runs/{}/approvals?{query}", running.id);
        let (status, body) = get_json(&app, &uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert_eq!(body["error"]["code"], "invalid_query");
    }
    let (status, body) = get_json(&app, "/v2/runs/no-such-run/approvals?limit=1", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["code"], "not_found");
}

#[tokio::test]
async fn agent_list_and_get_are_keyset_paginated_authenticated_and_exact() {
    let app = PaginationApp::new(None).await;
    let mut tied = Vec::new();
    for index in 0..5 {
        tied.push(
            app.engine
                .create_agent(&format!("paged-agent-{index}"))
                .await
                .unwrap()
                .id,
        );
    }
    sqlx::query("UPDATE agents SET created_at = 500")
        .execute(&app.engine.test_db())
        .await
        .unwrap();
    tied.sort();
    let inserted = app.engine.create_agent("late-agent").await.unwrap();
    let mut expected = tied.clone();
    expected.push(inserted.id.clone());

    let (status, first) = get_json(&app, "/v2/agents?limit=2", None).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(ids(&first, "agents"), tied[..2].to_vec());
    assert_eq!(first["has_more"], true);
    let mut cursor = first["next_cursor"]
        .as_str()
        .expect("first page cursor")
        .to_owned();
    let mut seen = ids(&first, "agents");
    while !cursor.is_empty() {
        let (status, body) =
            get_json(&app, &format!("/v2/agents?limit=2&cursor={cursor}"), None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let page = ids(&body, "agents");
        assert!(!page.is_empty(), "non-terminal page is non-empty: {body}");
        assert!(page.len() <= 2, "bounded page: {body}");
        seen.extend(page);
        if body["has_more"] == true {
            cursor = body["next_cursor"]
                .as_str()
                .expect("cursor while has_more")
                .to_owned();
        } else {
            assert!(body["next_cursor"].is_null(), "{body}");
            cursor.clear();
        }
    }
    assert_eq!(seen, expected);
    assert_eq!(seen.iter().collect::<HashSet<_>>().len(), 6);

    let (status, all) = get_json(&app, "/v2/agents", None).await;
    assert_eq!(status, StatusCode::OK, "{all}");
    assert_eq!(ids(&all, "agents"), expected);
    assert_eq!(all["has_more"], false);
    assert!(all["next_cursor"].is_null());

    for uri in [
        "/v2/agents?limit=0",
        "/v2/agents?limit=201",
        "/v2/agents?limit=abc",
        "/v2/agents?cursor=",
        "/v2/agents?cursor=zz",
    ] {
        let (status, body) = get_json(&app, uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert_eq!(body["error"]["code"], "invalid_query", "{uri}: {body}");
    }

    let (status, one) = get_json(&app, &format!("/v2/agents/{}", inserted.id), None).await;
    assert_eq!(status, StatusCode::OK, "{one}");
    assert_eq!(one["id"], inserted.id);
    assert_eq!(one["name"], "late-agent");
    assert_eq!(one["status"], "active");
    assert_eq!(one["created_at"], inserted.created_at);
    assert_eq!(one["updated_at"], inserted.updated_at);
    let (status, missing) = get_json(&app, "/v2/agents/no-such-agent", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
    assert_eq!(missing["error"]["code"], "not_found");
}

#[tokio::test]
async fn paginated_routes_still_enforce_authentication() {
    let token = "pagination-secret";
    let app = PaginationApp::new(Some(token)).await;
    let agent = app.engine.create_agent("auth-agent").await.unwrap();
    let messages_thread = seed_messages(&app.engine, &agent.id, 3).await;
    let run_thread = app.engine.create_thread(&agent.id, None).await.unwrap();
    let submitted = app
        .engine
        .submit_user_message(&run_thread.id, "approval run")
        .await
        .unwrap();

    let uris = [
        format!("/v2/threads/{messages_thread}/messages?after_seq=0&limit=1"),
        format!("/v2/threads/{messages_thread}/messages?after_seq=2&limit=1"),
        format!("/v2/threads?owner_agent_id={}&limit=1", agent.id),
        format!("/v2/threads/{}/runs?limit=1", run_thread.id),
        format!("/v2/runs/{}/approvals?limit=1", submitted.run_id),
        "/v2/runs?limit=1".to_owned(),
        "/v2/runs?status=pending&limit=1".to_owned(),
        "/v2/approvals?limit=1".to_owned(),
        "/v2/approvals?status=pending&limit=1".to_owned(),
        "/v2/agents?limit=1".to_owned(),
        format!("/v2/agents/{}", agent.id),
    ];
    for uri in &uris {
        let (status, body) = get_json(&app, uri, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {body}");
        assert_eq!(body["error"]["code"], "unauthorized", "{uri}: {body}");
        assert!(body.get("messages").is_none(), "{uri}: {body}");
        let (status, body) = get_json(&app, uri, Some(token)).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
    }

    // Pagination still works behind the bearer guard.
    let (status, body) = get_json(&app, &uris[0], Some(token)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![1]);
    assert_eq!(body["has_more"], true);
    assert_eq!(body["next_after_seq"], 1);
    let (status, body) = get_json(&app, &uris[1], Some(token)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seqs(&body), vec![3]);
    assert_eq!(body["has_more"], false);
    assert!(body["next_after_seq"].is_null());
}

#[tokio::test]
async fn real_tcp_listener_serves_paginated_messages_with_bearer_auth() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EngineOptions::new(dir.path())).await.unwrap();
    let agent = engine.create_agent("tcp-pagination-agent").await.unwrap();
    let thread_id = seed_messages(&engine, &agent.id, 5).await;
    let token = "tcp-pagination-token";
    let service = V2Service::new(
        engine.clone(),
        Arc::new(NeverModel),
        "pagination tcp test prompt",
    )
    .with_optional_api_token(Some(token.to_owned()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral loopback port");
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        serve_with_shutdown(service, listener, async move {
            let _ = shutdown_rx.await;
        })
        .await
    });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let base = format!("http://{addr}");
    let url = format!("{base}/v2/threads/{thread_id}/messages?after_seq=2&limit=2");

    let response = client.get(&url).send().await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
    let unauthorized: Value = response.json().await.unwrap();
    assert_eq!(unauthorized["error"]["code"], "unauthorized");

    let response = client.get(&url).bearer_auth(token).send().await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["thread_id"], thread_id.as_str());
    assert_eq!(seqs(&body), vec![3, 4]);
    assert_eq!(body["has_more"], true);
    assert_eq!(body["next_after_seq"], 4);

    let response = client
        .get(format!(
            "{base}/v2/threads/{thread_id}/messages?after_seq=4&limit=2"
        ))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let body: Value = response.json().await.unwrap();
    assert_eq!(seqs(&body), vec![5]);
    assert_eq!(body["has_more"], false);
    assert!(body["next_after_seq"].is_null());

    drop(client);
    let _ = shutdown_tx.send(());
    let joined = tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("server task did not stop after shutdown signal");
    assert!(joined.is_ok(), "server task panicked: {joined:?}");
    joined.unwrap().expect("server returned an error");
}

#[tokio::test]
async fn global_approvals_are_filtered_ordered_and_keyset_paginated() {
    let app = PaginationApp::new(None).await;
    let agent = app
        .engine
        .create_agent("approval feed agent")
        .await
        .unwrap();
    let thread = app.engine.create_thread(&agent.id, None).await.unwrap();
    app.engine
        .submit_user_message(&thread.id, "approval listing")
        .await
        .unwrap();
    let running = app
        .engine
        .begin_next_run(&thread.id, "driver", 30_000)
        .await
        .unwrap()
        .expect("a pending run exists");
    for index in 0..6 {
        let payload = sha256_json(&json!(format!("http-global-approval-{index}"))).unwrap();
        app.engine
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
        .execute(&app.engine.test_db())
        .await
        .unwrap();
    sqlx::query("UPDATE approvals SET status = 'denied' WHERE tool_call_id = 'call-4'")
        .execute(&app.engine.test_db())
        .await
        .unwrap();
    sqlx::query("UPDATE approvals SET status = 'approved' WHERE tool_call_id = 'call-5'")
        .execute(&app.engine.test_db())
        .await
        .unwrap();
    let rows = app.engine.approvals_for_run(&running.id).await.unwrap();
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
    assert_eq!(all_ids.len(), 6);
    assert_eq!(pending_ids.len(), 4);

    let (status, body) = get_json(&app, "/v2/approvals?limit=3", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["status"].is_null());
    assert_eq!(ids(&body, "approvals"), all_ids[..3].to_vec());
    assert_eq!(body["has_more"], true);
    assert!(body["next_cursor"].is_string());

    let mut cursor: Option<String> = None;
    let mut collected = Vec::new();
    let mut pages = Vec::new();
    for _ in 0..8 {
        let uri = match &cursor {
            Some(value) => format!("/v2/approvals?status=pending&limit=2&cursor={value}"),
            None => "/v2/approvals?status=pending&limit=2".to_owned(),
        };
        let (status, body) = get_json(&app, &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        assert_eq!(body["status"], "pending");
        let page = ids(&body, "approvals");
        assert!(!page.is_empty() && page.len() <= 2, "{body}");
        pages.push(page.len());
        collected.extend(page);
        if body["has_more"] == true {
            cursor = Some(body["next_cursor"].as_str().unwrap().to_owned());
        } else {
            assert!(body["next_cursor"].is_null(), "{body}");
            break;
        }
    }
    assert_eq!(collected, pending_ids);
    assert_eq!(pages, vec![2, 2]);

    let (status, body) = get_json(&app, "/v2/approvals?status=denied", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "denied");
    assert_eq!(ids(&body, "approvals"), vec![denied_id]);
    assert_eq!(body["has_more"], false);
    assert!(body["next_cursor"].is_null());
    for empty_status in ["expired", "cancelled"] {
        let (status, body) =
            get_json(&app, &format!("/v2/approvals?status={empty_status}"), None).await;
        assert_eq!(status, StatusCode::OK, "{empty_status}: {body}");
        assert!(ids(&body, "approvals").is_empty(), "{empty_status}: {body}");
        assert_eq!(body["status"], empty_status);
    }
    for query in [
        "status=",
        "status=PENDING",
        "status=unknown",
        "limit=0",
        "limit=201",
        "limit=abc",
        "cursor=",
        "cursor=zz",
        "status=pending&cursor=",
    ] {
        let (status, body) = get_json(&app, &format!("/v2/approvals?{query}"), None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert_eq!(body["error"]["code"], "invalid_query", "{query}: {body}");
    }
}

#[tokio::test]
async fn global_runs_are_filtered_ordered_and_keyset_paginated() {
    let app = PaginationApp::new(None).await;
    let agent = app
        .engine
        .create_agent("global runs feed agent")
        .await
        .unwrap();
    let first_thread = app.engine.create_thread(&agent.id, None).await.unwrap();
    let second_thread = app.engine.create_thread(&agent.id, None).await.unwrap();
    for index in 0..3 {
        app.engine
            .submit_user_message(&first_thread.id, format!("first {index}"))
            .await
            .unwrap();
    }
    for index in 0..2 {
        app.engine
            .submit_user_message(&second_thread.id, format!("second {index}"))
            .await
            .unwrap();
    }
    sqlx::query("UPDATE runs SET created_at = 800")
        .execute(&app.engine.test_db())
        .await
        .unwrap();
    let first_runs = app.engine.list_runs(&first_thread.id).await.unwrap();
    let second_runs = app.engine.list_runs(&second_thread.id).await.unwrap();
    sqlx::query("UPDATE runs SET status = 'running' WHERE id = ?")
        .bind(&first_runs[0].id)
        .execute(&app.engine.test_db())
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET status = 'completed' WHERE id = ?")
        .bind(&second_runs[0].id)
        .execute(&app.engine.test_db())
        .await
        .unwrap();
    let mut expected_ids: Vec<String> = first_runs
        .iter()
        .chain(second_runs.iter())
        .map(|run| run.id.clone())
        .collect();
    expected_ids.sort();
    assert_eq!(expected_ids.len(), 5);

    let (status, all) = get_json(&app, "/v2/runs?limit=10", None).await;
    assert_eq!(status, StatusCode::OK, "{all}");
    assert_eq!(ids(&all, "runs"), expected_ids);
    assert!(all["thread_id"].is_null());
    assert!(all["status"].is_null());
    assert_eq!(all["has_more"], false);
    assert!(all["next_cursor"].is_null());

    let mut collected = Vec::new();
    let mut sizes = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..8 {
        let uri = match cursor.as_deref() {
            Some(value) => format!("/v2/runs?limit=2&cursor={value}"),
            None => "/v2/runs?limit=2".to_owned(),
        };
        let (status, body) = get_json(&app, &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        let page_ids = ids(&body, "runs");
        sizes.push(page_ids.len());
        collected.extend(page_ids);
        if !body["has_more"].as_bool().unwrap() {
            assert!(body["next_cursor"].is_null());
            break;
        }
        cursor = body["next_cursor"].as_str().map(str::to_owned);
        assert!(cursor.is_some(), "{body}");
    }
    assert_eq!(sizes, vec![2, 2, 1]);
    assert_eq!(collected, expected_ids);

    let (status, pending) = get_json(&app, "/v2/runs?status=pending&limit=10", None).await;
    assert_eq!(status, StatusCode::OK, "{pending}");
    assert_eq!(pending["status"], "pending");
    assert!(pending["thread_id"].is_null());
    assert_eq!(ids(&pending, "runs").len(), 3);
    let (status, first) = get_json(
        &app,
        &format!("/v2/runs?thread_id={}&limit=10", first_thread.id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["thread_id"], first_thread.id.as_str());
    assert_eq!(
        ids(&first, "runs"),
        first_runs
            .iter()
            .map(|run| run.id.clone())
            .collect::<Vec<_>>()
    );
    let (status, completed) = get_json(
        &app,
        &format!("/v2/runs?thread_id={}&status=completed", second_thread.id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{completed}");
    assert_eq!(completed["status"], "completed");
    assert_eq!(completed["thread_id"], second_thread.id.as_str());
    assert_eq!(ids(&completed, "runs"), vec![second_runs[0].id.clone()]);
    let (status, mismatched) = get_json(
        &app,
        &format!("/v2/runs?thread_id={}&status=running", second_thread.id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{mismatched}");
    assert!(ids(&mismatched, "runs").is_empty());
    assert_eq!(mismatched["has_more"], false);
    let (status, missing) = get_json(&app, "/v2/runs?thread_id=missing-thread", None).await;
    assert_eq!(status, StatusCode::OK, "{missing}");
    assert!(ids(&missing, "runs").is_empty());

    for query in [
        "thread_id=",
        "thread_id=%20",
        "status=",
        "status=PENDING",
        "status=bogus",
        "limit=0",
        "limit=201",
        "limit=abc",
        "cursor=",
        "cursor=zz",
        "status=pending&cursor=",
    ] {
        let (status, body) = get_json(&app, &format!("/v2/runs?{query}"), None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert_eq!(body["error"]["code"], "invalid_query", "{query}: {body}");
    }
}
