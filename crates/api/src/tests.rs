use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use personal_agent_common::{AgentStatus, RunStatus, Uuid};
use personal_agent_database::repo::{
    ensure_defaults, insert_run, NewRun, SeedDefaults, DEFAULT_ROUTER_PROMPT,
};
use personal_agent_database::{Database, DatabaseSettings};
use personal_agent_model::MockProvider;
use personal_agent_runtime::{AgentRuntime, RuntimeConfig, WorkerHello};
use serde_json::{json, Value};
use tower::ServiceExt;

use crate::{router, AppState, AuthGate};

async fn state() -> (AppState, std::path::PathBuf) {
    let path = std::env::temp_dir().join(format!(
        "pa-api-{}-{}.db",
        std::process::id(),
        Uuid::now_v7()
    ));
    let db = Database::connect(&DatabaseSettings {
        path: path.clone(),
        synchronous: "FULL".into(),
        busy_timeout_ms: 5_000,
        wal_autocheckpoint_pages: 1_000,
        writer_queue_capacity: 64,
        read_pool_size: 2,
        batch_size: 32,
        batch_interval_ms: 0,
    })
    .await
    .unwrap();
    ensure_defaults(
        &db,
        SeedDefaults {
            now_ms: 1_700_000_000_000,
            provider: "mock".into(),
            endpoint: String::new(),
            model: "mock-echo".into(),
            secret_ref: String::new(),
            timeout_ms: 30_000,
            max_context_tokens: 32_000,
            router_prompt: DEFAULT_ROUTER_PROMPT.into(),
            seed_router: true,
        },
    )
    .await
    .unwrap();
    let runtime = AgentRuntime::new(
        db.clone(),
        Arc::new(MockProvider::echo()),
        Arc::new(personal_agent_common::SystemClock),
        RuntimeConfig::default(),
    );
    (
        AppState {
            db,
            runtime,
            auth: None,
        },
        path,
    )
}

async fn shutdown(state: AppState, path: std::path::PathBuf) {
    state.db.close().await;
    let text = path.to_string_lossy().to_string();
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{text}-wal"));
    let _ = std::fs::remove_file(format!("{text}-shm"));
}

async fn send(state: &AppState, request: Request<Body>) -> (StatusCode, Value, String) {
    let response = router(state.clone()).oneshot(request).await.unwrap();
    let status = response.status();
    let request_id = response
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value, request_id)
}

fn json_request(method: &str, uri: &str, body: Value) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

#[tokio::test]
async fn health_ready_and_request_id() {
    let (state, path) = state().await;
    let (status, body, request_id) = send(
        &state,
        Request::builder()
            .uri("/api/v1/health")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");
    assert!(!request_id.is_empty());
    let (status, body, _) = send(
        &state,
        Request::builder()
            .uri("/api/v1/ready")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ready");
    shutdown(state, path).await;
}

#[tokio::test]
async fn create_agent_thread_message_and_stream() {
    let (state, path) = state().await;
    let (status, agent, _) = send(
        &state,
        json_request(
            "POST",
            "/api/v1/agents",
            json!({
                "name": "研究",
                "system_prompt": "只回答用户的问题。",
                "agent_type": "specialist"
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let agent_id = agent["id"].as_str().unwrap();
    assert_eq!(agent["version"], 1);

    let (status, versions, _) = send(
        &state,
        Request::builder()
            .uri(format!("/api/v1/agents/{agent_id}/versions"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(versions.as_array().unwrap().len(), 1);

    let (status, thread, _) = send(
        &state,
        json_request("POST", "/api/v1/threads", json!({ "agent_id": agent_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let thread_id = thread["id"].as_str().unwrap();

    let (status, outcome, _) = send(
        &state,
        json_request(
            "POST",
            &format!("/api/v1/threads/{thread_id}/messages"),
            json!({ "content": "你好" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{outcome}");
    assert_eq!(outcome["run"]["status"], "succeeded");
    assert_eq!(outcome["assistant_message"]["content"], "echo: 你好");

    let (status, messages, _) = send(
        &state,
        Request::builder()
            .uri(format!("/api/v1/threads/{thread_id}/messages"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(messages.as_array().unwrap().len(), 2);

    let response = router(state.clone())
        .oneshot(json_request(
            "POST",
            &format!("/api/v1/threads/{thread_id}/messages"),
            json!({ "content": "流式", "stream": true }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(text.contains("event: delta"));
    assert!(text.contains("echo: 流式"));
    assert!(text.contains("event: done"));

    let run_id = outcome["run"]["id"].as_str().unwrap();
    let replay = router(state.clone())
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/runs/{run_id}/events"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let replay_text = String::from_utf8(
        replay
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(replay_text.contains("echo: 你好"));
    assert!(replay_text.contains("\"replay\":true"));

    let (status, disabled, _) = send(
        &state,
        json_request(
            "POST",
            &format!("/api/v1/agents/{agent_id}/disable"),
            json!({}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(disabled["status"], "disabled");
    let (status, error, _) = send(
        &state,
        json_request(
            "POST",
            &format!("/api/v1/threads/{thread_id}/messages"),
            json!({ "content": "停用后不能执行" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["error"]["code"], "CONFLICT");
    shutdown(state, path).await;
}

#[tokio::test]
async fn empty_message_and_missing_agent_use_the_error_shape() {
    let (state, path) = state().await;
    let (status, agents, _) = send(
        &state,
        Request::builder()
            .uri("/api/v1/agents")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let router_id = agents.as_array().unwrap()[0]["id"].as_str().unwrap();
    let (status, thread, _) = send(
        &state,
        json_request("POST", "/api/v1/threads", json!({ "agent_id": router_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let thread_id = thread["id"].as_str().unwrap();
    let (status, error, _) = send(
        &state,
        json_request(
            "POST",
            &format!("/api/v1/threads/{thread_id}/messages"),
            json!({ "content": "   " }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"]["code"], "VALIDATION_ERROR");
    let (status, missing, _) = send(
        &state,
        Request::builder()
            .uri(format!("/api/v1/agents/{}", Uuid::now_v7()))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(missing["error"]["code"], "NOT_FOUND");
    shutdown(state, path).await;
}

#[tokio::test]
async fn cancel_pending_run() {
    let (state, path) = state().await;
    let (status, agents, _) = send(
        &state,
        Request::builder()
            .uri("/api/v1/agents")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let agent = &agents.as_array().unwrap()[0];
    let agent_id = Uuid::parse_str(agent["id"].as_str().unwrap()).unwrap();
    let version_id = Uuid::parse_str(agent["active_version_id"].as_str().unwrap()).unwrap();
    let (status, thread, _) = send(
        &state,
        json_request("POST", "/api/v1/threads", json!({ "agent_id": agent_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let thread_id = Uuid::parse_str(thread["id"].as_str().unwrap()).unwrap();
    let run = insert_run(
        &state.db,
        NewRun {
            agent_id,
            agent_version_id: version_id,
            thread_id,
            task_id: None,
            task_step_id: None,
            parent_run_id: None,
            fork_type: "normal".into(),
            trigger_type: "user".into(),
            input_json: Some("{}".into()),
            created_at: 1,
        },
    )
    .await
    .unwrap();
    assert_eq!(run.status, RunStatus::Pending);
    let (status, cancelled, _) = send(
        &state,
        json_request(
            "POST",
            &format!("/api/v1/runs/{}/cancel", run.id),
            json!({}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["status"], "cancelled");
    let (status, again, _) = send(
        &state,
        json_request(
            "POST",
            &format!("/api/v1/runs/{}/cancel", run.id),
            json!({}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(again["error"]["code"], "CONFLICT");
    let _ = AgentStatus::Active;
    shutdown(state, path).await;
}

#[tokio::test]
async fn login_requires_csrf_and_does_not_echo_the_password() {
    let (mut state, path) = state().await;
    state.auth = Some(AuthGate::new(
        "correct-horse".into(),
        "ada".into(),
        3_600_000,
    ));
    let (status, denied, _) = send(
        &state,
        Request::builder()
            .method("POST")
            .uri("/api/v1/agents")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"a","system_prompt":"b"}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{denied}");
    assert_eq!(denied["error"]["code"], "UNAUTHENTICATED");

    let (status, wrong, _) = send(
        &state,
        json_request(
            "POST",
            "/api/v1/session",
            json!({ "password": "not-the-secret" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{wrong}");
    assert!(!wrong.to_string().contains("not-the-secret"));
    assert!(!wrong.to_string().contains("correct-horse"));

    let response = router(state.clone())
        .oneshot(json_request(
            "POST",
            "/api/v1/session",
            json!({ "password": "correct-horse" }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let cookie = response
        .headers()
        .get("set-cookie")
        .and_then(|value| value.to_str().ok())
        .unwrap()
        .to_string();
    assert!(cookie.contains("pa_session="));
    assert!(cookie.contains("HttpOnly"));
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let logged: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(logged["operator"], "ada");
    let csrf = logged["csrf_token"].as_str().unwrap().to_string();
    assert!(!logged.to_string().contains("correct-horse"));
    let session = cookie.split(';').next().unwrap();

    let (status, missing_csrf, _) = send(
        &state,
        Request::builder()
            .method("POST")
            .uri("/api/v1/agents")
            .header("content-type", "application/json")
            .header("cookie", session)
            .body(Body::from(
                r#"{"name":"研究","system_prompt":"只回答用户。"}"#,
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{missing_csrf}");

    let (status, created, _) = send(
        &state,
        Request::builder()
            .method("POST")
            .uri("/api/v1/agents")
            .header("content-type", "application/json")
            .header("cookie", session)
            .header("x-csrf-token", &csrf)
            .body(Body::from(
                r#"{"name":"研究","system_prompt":"只回答用户。"}"#,
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");

    for _ in 0..8 {
        let (status, _, _) = send(
            &state,
            json_request(
                "POST",
                "/api/v1/session",
                json!({ "password": "another-wrong-password" }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    let (status, limited, _) = send(
        &state,
        json_request(
            "POST",
            "/api/v1/session",
            json!({ "password": "another-wrong-password" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{limited}");
    assert!(!limited.to_string().contains("another-wrong-password"));
    shutdown(state, path).await;
}

#[tokio::test]
async fn artifact_share_secret_refs_and_audit_queries_do_not_store_secrets() {
    let (state, path) = state().await;
    let secret = "super-secret-value-should-not-leak";
    let (status, owner, _) = send(
        &state,
        json_request(
            "POST",
            "/api/v1/agents",
            json!({"name": "甲", "system_prompt": "只回答用户。", "agent_type": "specialist"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{owner}");
    let (status, other, _) = send(
        &state,
        json_request(
            "POST",
            "/api/v1/agents",
            json!({"name": "乙", "system_prompt": "只回答用户。", "agent_type": "specialist"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{other}");
    let owner_id = owner["id"].as_str().unwrap();
    let other_id = other["id"].as_str().unwrap();
    let root = std::env::temp_dir().join(format!("pa-api-art-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&root).unwrap();
    let stored = personal_agent_database::repo::store_artifact(
        &state.db,
        &root,
        1_048_576,
        "note.txt",
        "text/plain",
        b"artifact-body",
        "agent",
        Uuid::parse_str(owner_id).unwrap(),
        10,
    )
    .await
    .unwrap();
    let (status, hidden, _) = send(
        &state,
        Request::builder()
            .uri(format!("/api/v1/agents/{other_id}/artifacts"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{hidden}");
    assert!(hidden.as_array().unwrap().is_empty());
    let (status, share, _) = send(
        &state,
        json_request(
            "POST",
            &format!("/api/v1/artifacts/{}/shares", stored.id),
            json!({"grantee_agent_id": other_id}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{share}");
    assert_eq!(share["replayed"], false);
    let (status, visible, _) = send(
        &state,
        Request::builder()
            .uri(format!("/api/v1/agents/{other_id}/artifacts"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{visible}");
    assert_eq!(visible.as_array().unwrap().len(), 1);
    assert_eq!(visible[0]["relation_type"], "share");
    let (status, replay, _) = send(
        &state,
        json_request(
            "POST",
            &format!("/api/v1/artifacts/{}/shares", stored.id),
            json!({"grantee_agent_id": other_id}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["replayed"], true);

    let (status, rejected, _) = send(
        &state,
        json_request(
            "POST",
            "/api/v1/secrets",
            json!({"name": "OPENAI_API_KEY", "purpose": "model", "value": secret}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert!(!rejected.to_string().contains(secret));
    let (status, created, _) = send(
        &state,
        json_request(
            "POST",
            "/api/v1/secrets",
            json!({"name": "OPENAI_API_KEY", "purpose": "model"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert!(created.get("value").is_none());
    assert!(!created.to_string().contains(secret));
    let (status, listed, _) = send(
        &state,
        Request::builder()
            .uri("/api/v1/secrets")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert!(!listed.to_string().contains(secret));
    let (status, audits, _) = send(
        &state,
        Request::builder()
            .uri("/api/v1/audit-logs?limit=20")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{audits}");
    let actions = audits
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["action"].as_str().unwrap_or(""))
        .collect::<Vec<_>>();
    assert!(actions.contains(&"artifact.share"));
    assert!(actions.contains(&"secret.register"));
    assert!(!audits.to_string().contains(secret));
    let (status, report, _) = send(
        &state,
        json_request("POST", "/api/v1/reconciliation", json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert!(report.get("unknown_left_alone").is_some());
    state.db.checkpoint().await.unwrap();
    let blob = std::fs::read(&path).unwrap();
    assert!(!String::from_utf8_lossy(&blob).contains(secret));
    let _ = std::fs::remove_dir_all(root);
    shutdown(state, path).await;
}

#[tokio::test]
async fn rotate_worker_credential_route_returns_plaintext_once() {
    let (state, path) = state().await;
    let (status, pairing, _) = send(
        &state,
        json_request("POST", "/api/v1/worker-pairings", json!({"name": "desk"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{pairing}");
    let code = pairing["code"].as_str().unwrap().to_string();
    let session = state
        .runtime
        .accept_worker_hello(WorkerHello {
            pairing_code: code.clone(),
            worker_id: String::new(),
            credential: String::new(),
            name: "desk".into(),
            platform: "test".into(),
            version: "0".into(),
            capabilities: vec!["local_echo".into()],
        })
        .await
        .unwrap();
    let old = session.credential.clone();
    let (status, rotated, _) = send(
        &state,
        json_request(
            "POST",
            &format!("/api/v1/workers/{}/rotate-credential", session.worker_id),
            json!({}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rotated}");
    let credential = rotated["credential"].as_str().unwrap().to_string();
    assert_ne!(credential, old);
    let rejected = state
        .runtime
        .accept_worker_hello(WorkerHello {
            pairing_code: String::new(),
            worker_id: session.worker_id.to_string(),
            credential: old.clone(),
            name: "desk".into(),
            platform: "test".into(),
            version: "0".into(),
            capabilities: vec!["local_echo".into()],
        })
        .await
        .unwrap_err()
        .to_string();
    assert!(rejected.contains("凭据无效"));
    assert!(!rejected.contains(&old));
    assert!(!rejected.contains(&credential));
    assert!(!rejected.contains(&code));
    state.db.checkpoint().await.unwrap();
    let blob = std::fs::read(&path).unwrap_or_default();
    let stored = String::from_utf8_lossy(&blob);
    assert!(!stored.contains(&old));
    assert!(!stored.contains(&credential));
    assert!(!stored.contains(&code));
    shutdown(state, path).await;
}
