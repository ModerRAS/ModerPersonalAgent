//! 进程级端到端测试。这里启动真实的 personal-agent 二进制，通过 HTTP 走完整用户路径。
//! 不使用真实模型 API Key。

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use personal_agent_common::{hmac_sha256_hex, new_id, RunStatus, Uuid};
use personal_agent_database::repo::{
    insert_model_request, insert_run, insert_snapshot, transition_run, NewModelRequest, NewRun,
    NewSnapshot, Transition,
};
use personal_agent_database::{Database, DatabaseSettings};
use reqwest::StatusCode;
use serde_json::{json, Value};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

/// Cold-compiled Windows runners and CI can take well beyond 15 seconds to
/// start all concurrent app processes and finish their first SQLite WAL setup.
/// This is a test-readiness budget only; production startup has its own logic.
const READY_TIMEOUT: Duration = Duration::from_secs(45);

/// Bound each readiness HTTP attempt so one stalled TCP connection cannot
/// bypass the overall deadline while retaining the child logs on failure.
const READY_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

fn toml_escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

struct Server {
    child: Mutex<Option<Child>>,
    base: String,
    stdout: Arc<Mutex<String>>,
    stderr: Arc<Mutex<String>>,
    dir: PathBuf,
}

impl Server {
    fn spawn(delay_ms: u64) -> Self {
        Self::spawn_with(delay_ms, false)
    }

    fn spawn_with(delay_ms: u64, echo_requires_approval: bool) -> Self {
        Self::spawn_configured(delay_ms, echo_requires_approval, &[])
    }

    fn spawn_configured(
        delay_ms: u64,
        echo_requires_approval: bool,
        extra_env: &[(&str, &str)],
    ) -> Self {
        let dir = std::env::temp_dir().join(format!("pa-e2e-{}-{}", std::process::id(), new_id()));
        fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("agent.db");
        let config_path = dir.join("config.toml");
        let port = free_port();
        let artifacts = dir.join("artifacts");
        fs::create_dir_all(&artifacts).unwrap();
        let tls = match (
            extra_env
                .iter()
                .find(|(key, _)| *key == "PA_TLS_CERT")
                .map(|(_, value)| *value),
            extra_env
                .iter()
                .find(|(key, _)| *key == "PA_TLS_KEY")
                .map(|(_, value)| *value),
        ) {
            (Some(cert), Some(key)) => format!(
                "tls_cert = \"{}\"\ntls_key = \"{}\"\n",
                toml_escape(cert),
                toml_escape(key)
            ),
            _ => String::new(),
        };
        let auth = if extra_env
            .iter()
            .any(|(key, _)| *key == "PA_OPERATOR_PASSWORD")
        {
            "\n[auth]\npassword_env = \"PA_OPERATOR_PASSWORD\"\noperator_name = \"ada\"\n"
        } else {
            ""
        };
        let worker_timeout = extra_env
            .iter()
            .find(|(key, _)| *key == "PA_TEST_WORKER_OFFLINE_TIMEOUT_SECONDS")
            .map(|(_, value)| format!("offline_timeout_seconds = {value}\n"))
            .unwrap_or_default();
        fs::write(
            &config_path,
            format!(
                r#"
[server]
bind = "127.0.0.1:{port}"

[database]
path = "{db}"
journal_mode = "WAL"
synchronous = "FULL"

[logging]
level = "info"
json = false

[model]
provider = "mock"

[agent]
seed_router = true

[http]
allow_loopback = true
timeout_ms = 800

[artifacts]
root = "{artifacts}"

[worker]
grpc_bind = "127.0.0.1:0"
{worker_timeout}
{tls}
{auth}
"#,
                db = toml_escape(&db_path.display().to_string()),
                auth = auth,
                artifacts = toml_escape(&artifacts.display().to_string()),
                worker_timeout = worker_timeout,
                tls = tls
            ),
        )
        .unwrap();
        let mut command = Command::new(bin_path());
        command
            .env("PA_CONFIG", &config_path)
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if delay_ms > 0 {
            command.env("PA_TEST_MODEL_DELAY_MS", delay_ms.to_string());
        }
        if echo_requires_approval {
            command.env("PA_TEST_TOOL_APPROVAL", "echo");
        }
        for (key, value) in extra_env {
            command.env(key, value);
        }
        let mut child = command.spawn().expect("启动 personal-agent 失败");
        let stdout = spawn_reader(child.stdout.take().unwrap());
        let stderr = spawn_reader(child.stderr.take().unwrap());
        Self {
            child: Mutex::new(Some(child)),
            base: format!("http://127.0.0.1:{port}/api/v1"),
            stdout,
            stderr,
            dir,
        }
    }

    async fn wait_until_ready(&self) {
        let client = http_client();
        let started = Instant::now();
        let deadline = started + READY_TIMEOUT;
        loop {
            if self.exited() {
                panic!("进程在就绪前退出\n{}", self.logs());
            }
            if let Ok(response) = client
                .get(format!("{}/health", self.base))
                .timeout(READY_PROBE_TIMEOUT)
                .send()
                .await
            {
                if response.status().is_success() {
                    return;
                }
            }
            if Instant::now() > deadline {
                panic!(
                    "等待健康检查超时：有界预算 {} ms（实际已等待 {} ms）\n{}",
                    READY_TIMEOUT.as_millis(),
                    started.elapsed().as_millis(),
                    self.logs()
                );
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }

    fn exited(&self) -> bool {
        let mut child = self.child.lock().unwrap_or_else(|err| err.into_inner());
        child
            .as_mut()
            .and_then(|process| process.try_wait().ok().flatten())
            .is_some()
    }

    fn stop(&self) {
        let mut slot = self.child.lock().unwrap_or_else(|err| err.into_inner());
        let Some(child) = slot.as_mut() else {
            return;
        };
        let _ = Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status();
        let started = Instant::now();
        loop {
            if child.try_wait().ok().flatten().is_some() {
                slot.take();
                return;
            }
            if started.elapsed() > Duration::from_secs(5) {
                let _ = child.kill();
                let _ = child.wait();
                slot.take();
                return;
            }
            std::thread::sleep(Duration::from_millis(30));
        }
    }

    fn logs(&self) -> String {
        format!(
            "stdout:\n{}\nstderr:\n{}",
            self.stdout.lock().unwrap_or_else(|err| err.into_inner()),
            self.stderr.lock().unwrap_or_else(|err| err.into_inner())
        )
    }

    fn db_path(&self) -> PathBuf {
        self.dir.join("agent.db")
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let mut slot = self.child.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(child) = slot.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn spawn_reader<R>(pipe: R) -> Arc<Mutex<String>>
where
    R: std::io::Read + Send + 'static,
{
    let buffer = Arc::new(Mutex::new(String::new()));
    let shared = Arc::clone(&buffer);
    std::thread::spawn(move || {
        let mut reader = BufReader::new(pipe);
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            shared
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .push_str(&line);
            line.clear();
        }
    });
    buffer
}

fn bin_path() -> &'static str {
    option_env!("CARGO_BIN_EXE_personal_agent")
        .or(option_env!("CARGO_BIN_EXE_personal-agent"))
        .unwrap_or_else(|| {
            panic!(
                "Cargo 没有提供二进制路径。当前相关环境：{}",
                std::env::vars()
                    .filter(|(key, _)| key.contains("BIN") || key.contains("CARGO_BIN"))
                    .map(|(key, value)| format!("{key}={value}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            )
        })
}

fn free_port() -> u16 {
    // Child processes need a port they can bind after this helper returns.
    // Asking the OS for `:0` and immediately dropping the probe races with
    // other parallel e2e tests and OS ephemeral allocations. Allocate from a
    // private sequential block disjoint from the host's ephemeral range.
    static NEXT_PORT: AtomicU32 = AtomicU32::new(0);
    let (base, end) = test_loopback_port_range();
    let span = u32::from(end - base) + 1;
    for _ in 0..span {
        let slot = NEXT_PORT.fetch_add(1, Ordering::Relaxed) % span;
        let port = base + slot as u16;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    panic!("no free loopback port in the private {base}..={end} e2e range");
}

fn test_loopback_port_range() -> (u16, u16) {
    const PREFERRED_LOW: u16 = 20_000;
    const PREFERRED_HIGH: u16 = 31_999;
    let ephemeral: Option<(u16, u16)> = {
        #[cfg(target_os = "linux")]
        {
            std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
                .ok()
                .and_then(|text| {
                    let mut fields = text.split_whitespace();
                    let low = fields.next()?.parse::<u16>().ok()?;
                    let high = fields.next()?.parse::<u16>().ok()?;
                    (low <= high).then_some((low, high))
                })
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    };
    let Some((low, high)) = ephemeral else {
        return (PREFERRED_LOW, PREFERRED_HIGH);
    };
    if high < PREFERRED_LOW || low > PREFERRED_HIGH {
        return (PREFERRED_LOW, PREFERRED_HIGH);
    }
    if low > PREFERRED_LOW {
        return (PREFERRED_LOW, low - 1);
    }
    if high < PREFERRED_HIGH {
        return (high + 1, PREFERRED_HIGH);
    }
    if low > 10_000 {
        return (10_000, low - 1);
    }
    if high < 65_535 {
        return (high + 1, 65_535);
    }
    (PREFERRED_LOW, PREFERRED_HIGH)
}

fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap()
}

async fn send(
    client: &reqwest::Client,
    method: &str,
    url: &str,
    body: Option<Value>,
) -> (StatusCode, Value, String) {
    let mut request = client.request(method.parse().unwrap(), url);
    if let Some(body) = body {
        request = request.json(&body);
    }
    let response = request.send().await.unwrap_or_else(|err| {
        panic!("请求 {method} {url} 失败：{err}");
    });
    let status = response.status();
    let request_id = response
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let text = response.text().await.unwrap_or_default();
    let value = serde_json::from_str(&text).unwrap_or(Value::Null);
    (status, value, request_id)
}

async fn open_db(path: &Path) -> Database {
    Database::connect(&DatabaseSettings {
        path: path.to_path_buf(),
        synchronous: "FULL".into(),
        busy_timeout_ms: 5_000,
        wal_autocheckpoint_pages: 1_000,
        writer_queue_capacity: 64,
        read_pool_size: 2,
        batch_size: 32,
        batch_interval_ms: 0,
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn version_and_invalid_config_exit_without_starting_the_server() {
    let binary = bin_path();
    let version = Command::new(binary).arg("--version").output().unwrap();
    assert!(version.status.success());
    let stdout = String::from_utf8_lossy(&version.stdout);
    assert!(stdout.contains("personal-agent"));

    let dir = std::env::temp_dir().join(format!("pa-e2e-config-{}", new_id()));
    fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    fs::write(
        &config,
        r#"
[concurrency]
agent_runs_soft_limit = 8
agent_runs_hard_limit = 4
"#,
    )
    .unwrap();
    let checked = Command::new(binary)
        .arg("--check-config")
        .env("PA_CONFIG", &config)
        .output()
        .unwrap();
    assert!(!checked.status.success());
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&checked.stdout),
        String::from_utf8_lossy(&checked.stderr)
    );
    assert!(
        combined.contains("hard_limit"),
        "配置错误应该说明硬限制：{combined}"
    );
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn user_journey_survives_restart_and_marks_inflight_model_calls_unknown() {
    let server = Server::spawn(0);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();

    let (status, health, request_id) = send(&client, "GET", &format!("{base}/health"), None).await;
    assert_eq!(status, StatusCode::OK, "{}", server.logs());
    assert_eq!(health["status"], "ok");
    assert!(!request_id.is_empty(), "{}", server.logs());

    let (status, ready, _) = send(&client, "GET", &format!("{base}/ready"), None).await;
    assert_eq!(status, StatusCode::OK, "{}", server.logs());
    assert_eq!(ready["status"], "ready");

    let (status, agents, _) = send(&client, "GET", &format!("{base}/agents"), None).await;
    assert_eq!(status, StatusCode::OK, "{agents}");
    assert!(
        agents
            .as_array()
            .unwrap()
            .iter()
            .any(|agent| agent["agent_type"] == "router" && agent["is_system"] == true),
        "启动时应种入 Router：{agents}"
    );

    let (status, agent, _) = send(
        &client,
        "POST",
        &format!("{base}/agents"),
        Some(json!({
            "name": "研究",
            "description": "端到端",
            "agent_type": "specialist",
            "system_prompt": "只回答用户的问题。"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{agent}");
    let agent_id = agent["id"].as_str().unwrap().to_string();
    assert_eq!(agent["version"], 1);

    let (status, patched, _) = send(
        &client,
        "PATCH",
        &format!("{base}/agents/{agent_id}"),
        Some(json!({ "name": "研究助理" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["name"], "研究助理");

    let (status, revised, _) = send(
        &client,
        "POST",
        &format!("{base}/agents/{agent_id}/versions"),
        Some(json!({ "system_prompt": "回答要简短。" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{revised}");
    assert_eq!(revised["version"], 2);
    let version_id = revised["active_version_id"].as_str().unwrap().to_string();

    let (status, versions, _) = send(
        &client,
        "GET",
        &format!("{base}/agents/{agent_id}/versions"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(versions.as_array().unwrap().len(), 2);

    let (status, profiles, _) = send(&client, "GET", &format!("{base}/model-profiles"), None).await;
    assert_eq!(status, StatusCode::OK, "{profiles}");
    assert!(profiles
        .as_array()
        .unwrap()
        .iter()
        .any(|profile| profile["name"] == "default" && profile["secret_ref"] == ""));

    let (status, thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({ "agent_id": agent_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().unwrap().to_string();

    let (status, outcome, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({ "content": "你好" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{outcome}\n{}", server.logs());
    assert_eq!(outcome["run"]["status"], "succeeded");
    assert_eq!(outcome["user_message"]["content"], "你好");
    assert_eq!(outcome["assistant_message"]["content"], "echo: 你好");
    let finished_run_id = outcome["run"]["id"].as_str().unwrap().to_string();

    let (status, messages, _) = send(
        &client,
        "GET",
        &format!("{base}/threads/{thread_id}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(messages.as_array().unwrap().len(), 2);
    assert_eq!(messages[0]["role"], "user");
    assert_eq!(messages[1]["content"], "echo: 你好");

    let streamed = client
        .post(format!("{base}/threads/{thread_id}/messages"))
        .json(&json!({ "content": "流式", "stream": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(streamed.status(), StatusCode::OK);
    let content_type = streamed
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    assert!(content_type.contains("text/event-stream"), "{content_type}");
    let stream_body = streamed.text().await.unwrap();
    assert!(stream_body.contains("event: delta"), "{stream_body}");
    assert!(stream_body.contains("echo: 流式"), "{stream_body}");
    assert!(stream_body.contains("event: done"), "{stream_body}");

    let replay_raw = client
        .get(format!("{base}/runs/{finished_run_id}/events"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(replay_raw.contains("echo: 你好"), "{replay_raw}");
    assert!(replay_raw.contains("\"replay\":true"), "{replay_raw}");

    let (status, cancel_finished, _) = send(
        &client,
        "POST",
        &format!("{base}/runs/{finished_run_id}/cancel"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{cancel_finished}");
    assert_eq!(cancel_finished["error"]["code"], "CONFLICT");

    let (status, missing, _) = send(
        &client,
        "GET",
        &format!("{base}/agents/{}", Uuid::now_v7()),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(missing["error"]["code"], "NOT_FOUND");

    let (status, empty, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({ "content": "   " })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{empty}");
    assert_eq!(empty["error"]["code"], "VALIDATION_ERROR");

    let (status, disabled, _) = send(
        &client,
        "POST",
        &format!("{base}/agents/{agent_id}/disable"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{disabled}");
    let (status, rejected, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({ "content": "停用后不能执行" })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rejected}");
    assert_eq!(rejected["error"]["code"], "CONFLICT");

    let (status, enabled, _) = send(
        &client,
        "POST",
        &format!("{base}/agents/{agent_id}/enable"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{enabled}");
    assert_eq!(enabled["status"], "active");

    if server.exited() {
        panic!("服务中途退出\n{}", server.logs());
    }
    server.stop();

    let db = open_db(&server.db_path()).await;
    let agent_uuid = Uuid::parse_str(&agent_id).unwrap();
    let version_uuid = Uuid::parse_str(&version_id).unwrap();
    let thread_uuid = Uuid::parse_str(&thread_id).unwrap();
    let run = insert_run(
        &db,
        NewRun {
            agent_id: agent_uuid,
            agent_version_id: version_uuid,
            thread_id: thread_uuid,
            task_id: None,
            task_step_id: None,
            parent_run_id: None,
            fork_type: "normal".into(),
            trigger_type: "user".into(),
            input_json: Some("{}".into()),
            created_at: 50,
        },
    )
    .await
    .unwrap();
    transition_run(
        &db,
        run.id,
        Transition {
            to: RunStatus::Running,
            reason: "端到端中断".into(),
            now_ms: 51,
            wait_reason: None,
            error_json: None,
            result_json: None,
        },
    )
    .await
    .unwrap();
    let snapshot = insert_snapshot(
        &db,
        NewSnapshot {
            agent_run_id: run.id,
            revision: 1,
            builder_version: "e2e".into(),
            prompt_hash: "a".into(),
            context_manifest_json: "{}".into(),
            model_parameters_json: "{}".into(),
            token_count: 1,
            content_hash: "b".into(),
            created_at: 52,
        },
    )
    .await
    .unwrap();
    insert_model_request(
        &db,
        NewModelRequest {
            agent_run_id: run.id,
            context_snapshot_id: snapshot.id,
            logical_call_id: new_id(),
            provider: "mock".into(),
            model: "mock-echo".into(),
            request_manifest_json: "{}".into(),
            created_at: 52,
        },
    )
    .await
    .unwrap();
    db.checkpoint().await.unwrap();
    db.close().await;

    let restarted = Server::resume(&server.dir);
    restarted.wait_until_ready().await;
    let (status, messages, _) = send(
        &http_client(),
        "GET",
        &format!("{}/threads/{thread_id}/messages", restarted.base),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{messages}\n{}", restarted.logs());
    assert!(
        messages
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["content"] == "echo: 你好"),
        "重启后应保留原始回复：{messages}"
    );
    let (status, recovered, _) = send(
        &http_client(),
        "GET",
        &format!("{}/runs/{}", restarted.base, run.id),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{recovered}\n{}", restarted.logs());
    assert_eq!(recovered["status"], "unknown");
}

impl Server {
    fn resume(dir: &Path) -> Self {
        Self::resume_with(dir, &[])
    }

    fn resume_with(dir: &Path, extra_env: &[(&str, &str)]) -> Self {
        let config_path = dir.join("config.toml");
        let mut command = Command::new(bin_path());
        command
            .env("PA_CONFIG", &config_path)
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (key, value) in extra_env {
            command.env(key, value);
        }
        let mut child = command.spawn().expect("重新启动 personal-agent 失败");
        let stdout = spawn_reader(child.stdout.take().unwrap());
        let stderr = spawn_reader(child.stderr.take().unwrap());
        let port = std::fs::read_to_string(&config_path)
            .unwrap()
            .lines()
            .find_map(|line| line.trim().strip_prefix("bind = \"127.0.0.1:"))
            .and_then(|rest| rest.trim_end_matches('"').parse::<u16>().ok())
            .expect("配置里应有端口");
        Self {
            child: Mutex::new(Some(child)),
            base: format!("http://127.0.0.1:{port}/api/v1"),
            stdout,
            stderr,
            dir: dir.to_path_buf(),
        }
    }
}

#[tokio::test]
async fn cancel_while_the_model_call_is_still_running() {
    let server = Server::spawn(3_000);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let (status, agent, _) = send(
        &client,
        "POST",
        &format!("{base}/agents"),
        Some(json!({
            "name": "慢速",
            "system_prompt": "只回答用户。"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{agent}\n{}", server.logs());
    let agent_id = agent["id"].as_str().unwrap();
    let (status, thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({ "agent_id": agent_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().unwrap().to_string();

    let poster = client.clone();
    let post_url = format!("{base}/threads/{thread_id}/messages");
    let pending = tokio::spawn(async move {
        poster
            .post(post_url)
            .json(&json!({ "content": "请取消" }))
            .send()
            .await
    });

    let deadline = Instant::now() + Duration::from_secs(8);
    let mut running_id = None;
    while Instant::now() < deadline {
        let (status, runs, _) = send(
            &client,
            "GET",
            &format!("{base}/runs?thread_id={thread_id}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{runs}");
        if let Some(run) = runs
            .as_array()
            .unwrap()
            .iter()
            .find(|run| run["status"] == "running")
        {
            running_id = run["id"].as_str().map(str::to_string);
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let running_id =
        running_id.unwrap_or_else(|| panic!("没有观察到 running Run\n{}", server.logs()));

    // `GET /runs` exposes Running as soon as the runtime claims the run, before
    // it inserts the model request or enters the provider. Reproduce the
    // intended checkpoint deterministically: only cancel after the durable
    // `model_requests` row has entered `started`, which happens immediately
    // before the provider call and stays so throughout the 3s mock delay.
    // Reading the WAL through a separate read-only pool does not change the
    // server or the request; without this wait a loaded machine can cancel in
    // the preparation window and correctly receive `assistant_message: null`.
    let observer = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(server.db_path())
                .read_only(true)
                .busy_timeout(Duration::from_secs(2)),
        )
        .await
        .expect("open read-only model-request observer");
    let model_started_deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let started: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM model_requests WHERE agent_run_id = ?1 AND status = 'started'",
        )
        .bind(&running_id)
        .fetch_one(&observer)
        .await
        .expect("query in-flight model request");
        if started == 1 {
            break;
        }
        assert!(
            Instant::now() < model_started_deadline,
            "model request never entered started; last count {started}\n{}",
            server.logs()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let (status, cancelled, _) = send(
        &client,
        "POST",
        &format!("{base}/runs/{running_id}/cancel"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cancelled}\n{}", server.logs());
    assert_eq!(cancelled["status"], "cancelled");

    let response = pending.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let outcome: Value = response.json().await.unwrap();
    assert_eq!(outcome["run"]["status"], "cancelled");
    assert_eq!(outcome["assistant_message"]["content"], "echo: 请取消");
    let model_request: (String, Option<String>) =
        sqlx::query_as("SELECT status, error_json FROM model_requests WHERE agent_run_id = ?1")
            .bind(&running_id)
            .fetch_one(&observer)
            .await
            .expect("settled model request after cancellation");
    assert_eq!(model_request.0, "succeeded");
    assert_eq!(model_request.1, None);
    observer.close().await;
    let _ = server;
}

#[tokio::test]
async fn cloud_read_only_tool_runs_and_unknown_tool_does_not() {
    let server = Server::spawn(0);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let (status, agent, _) = send(
        &client,
        "POST",
        &format!("{base}/agents"),
        Some(json!({
            "name": "工具",
            "system_prompt": "只回答用户。"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{agent}\n{}", server.logs());
    let agent_id = agent["id"].as_str().unwrap();
    let (status, thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({ "agent_id": agent_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().unwrap();

    let (status, outcome, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({ "content": "/tool echo 端到端" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{outcome}\n{}", server.logs());
    assert_eq!(outcome["run"]["status"], "succeeded");
    let assistant = outcome["assistant_message"]["content"].as_str().unwrap();
    assert!(assistant.contains("tool-ok:"), "{assistant}");
    assert!(assistant.contains("端到端"), "{assistant}");
    let run_id = outcome["run"]["id"].as_str().unwrap();
    let (status, calls, _) = send(
        &client,
        "GET",
        &format!("{base}/runs/{run_id}/tool-calls"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{calls}");
    assert_eq!(calls.as_array().unwrap().len(), 1);
    assert_eq!(calls[0]["tool_name"], "echo");
    assert_eq!(calls[0]["status"], "succeeded");
    assert_eq!(calls[0]["result_json"], r#"{"text":"端到端"}"#);

    let (status, failed, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({ "content": "/tool missing" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{failed}\n{}", server.logs());
    assert_eq!(failed["run"]["status"], "failed");
    assert!(failed["run"]["error_json"]
        .as_str()
        .unwrap()
        .contains("TOOL_ERROR"));
    let failed_run_id = failed["run"]["id"].as_str().unwrap();
    let (status, failed_calls, _) = send(
        &client,
        "GET",
        &format!("{base}/runs/{failed_run_id}/tool-calls"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{failed_calls}");
    assert_eq!(failed_calls[0]["status"], "failed");
    assert_eq!(failed_calls[0]["tool_name"], "missing");
    assert!(failed_calls[0]["result_json"].is_null());
}

#[tokio::test]
async fn task_endpoint_runs_a_dag_and_rejects_a_cycle() {
    let server = Server::spawn(0);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let (status, agent, _) = send(
        &client,
        "POST",
        &format!("{base}/agents"),
        Some(json!({
            "name": "任务",
            "system_prompt": "只回答用户。"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{agent}\n{}", server.logs());
    let agent_id = agent["id"].as_str().unwrap();
    let (status, created, _) = send(
        &client,
        "POST",
        &format!("{base}/tasks"),
        Some(json!({
            "title": "两步任务",
            "assigned_agent_id": agent_id,
            "failure_policy": "fail_fast",
            "idempotency_key": "e2e-task",
            "steps": [
                {"name": "工具", "content": "/tool echo 任务", "depends_on": []},
                {"name": "收尾", "content": "收尾", "depends_on": [0]}
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}\n{}", server.logs());
    assert_eq!(created["replayed"], false);
    assert_eq!(created["task"]["status"], "succeeded");
    assert_eq!(created["steps"][0]["status"], "succeeded");
    assert_eq!(created["steps"][1]["status"], "succeeded");
    let task_id = created["task"]["id"].as_str().unwrap();
    let (status, steps, _) = send(
        &client,
        "GET",
        &format!("{base}/tasks/{task_id}/steps"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{steps}");
    assert_eq!(steps.as_array().unwrap().len(), 2);

    let (status, replayed, _) = send(
        &client,
        "POST",
        &format!("{base}/tasks"),
        Some(json!({
            "title": "重复",
            "assigned_agent_id": agent_id,
            "idempotency_key": "e2e-task",
            "steps": [{"name": "不会执行", "content": "重复"}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replayed}\n{}", server.logs());
    assert_eq!(replayed["replayed"], true);
    assert_eq!(replayed["task"]["id"], task_id);
    assert_eq!(replayed["steps"].as_array().unwrap().len(), 2);

    let (status, cycle, _) = send(
        &client,
        "POST",
        &format!("{base}/tasks"),
        Some(json!({
            "title": "有环",
            "assigned_agent_id": agent_id,
            "steps": [
                {"name": "甲", "content": "先", "depends_on": [1]},
                {"name": "乙", "content": "后", "depends_on": [0]}
            ]
        })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "{cycle}\n{}",
        server.logs()
    );
    assert_eq!(cycle["error"]["code"], "VALIDATION_ERROR");
}

#[tokio::test]
async fn cancel_a_running_task_before_the_model_returns() {
    let server = Server::spawn(3_000);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let (status, agent, _) = send(
        &client,
        "POST",
        &format!("{base}/agents"),
        Some(json!({
            "name": "慢任务",
            "system_prompt": "只回答用户。"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{agent}\n{}", server.logs());
    let agent_id = agent["id"].as_str().unwrap().to_string();
    let poster = client.clone();
    let post_url = format!("{base}/tasks");
    let pending = tokio::spawn(async move {
        poster
            .post(post_url)
            .json(&json!({
                "title": "执行中取消",
                "assigned_agent_id": agent_id,
                "steps": [{"name": "唯一", "content": "请取消"}]
            }))
            .send()
            .await
    });

    let deadline = Instant::now() + Duration::from_secs(8);
    let mut task_id = None;
    while Instant::now() < deadline {
        let (status, tasks, _) = send(&client, "GET", &format!("{base}/tasks"), None).await;
        assert_eq!(status, StatusCode::OK, "{tasks}\n{}", server.logs());
        if let Some(task) = tasks
            .as_array()
            .unwrap()
            .iter()
            .find(|task| task["title"] == "执行中取消" && task["status"] == "running")
        {
            task_id = task["id"].as_str().map(str::to_string);
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let task_id = task_id.unwrap_or_else(|| panic!("没有观察到 running 任务\n{}", server.logs()));
    let (status, cancelled, _) = send(
        &client,
        "POST",
        &format!("{base}/tasks/{task_id}/cancel"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cancelled}\n{}", server.logs());
    assert_eq!(cancelled["task"]["status"], "cancelled");

    let response = pending.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let outcome: Value = response.json().await.unwrap();
    assert_eq!(outcome["task"]["status"], "cancelled");
    assert_eq!(outcome["steps"][0]["status"], "cancelled");
    let (status, stored, _) = send(&client, "GET", &format!("{base}/tasks/{task_id}"), None).await;
    assert_eq!(status, StatusCode::OK, "{stored}");
    assert_eq!(stored["task"]["status"], "cancelled");
    assert_eq!(stored["steps"][0]["status"], "cancelled");
}

#[tokio::test]
async fn approval_requires_the_same_payload_hash_before_echo_runs() {
    let server = Server::spawn_with(0, true);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let (status, agent, _) = send(
        &client,
        "POST",
        &format!("{base}/agents"),
        Some(json!({
            "name": "审批",
            "system_prompt": "只回答用户。"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{agent}\n{}", server.logs());
    let agent_id = agent["id"].as_str().unwrap();
    let (status, thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({ "agent_id": agent_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().unwrap();
    let (status, waiting, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({ "content": "/tool echo 审批" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{waiting}\n{}", server.logs());
    assert_eq!(waiting["run"]["status"], "waiting");
    assert_eq!(waiting["run"]["wait_reason"], "approval");
    let (status, approvals, _) = send(
        &client,
        "GET",
        &format!("{base}/approvals?status=pending"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{approvals}");
    assert_eq!(approvals.as_array().unwrap().len(), 1);
    let approval_id = approvals[0]["id"].as_str().unwrap();
    let payload_hash = approvals[0]["payload_hash"].as_str().unwrap();
    let (status, mismatch, _) = send(
        &client,
        "POST",
        &format!("{base}/approvals/{approval_id}/decide"),
        Some(json!({
            "decision": "approve",
            "payload_hash": "wrong",
            "reason": "摘要不对"
        })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "{mismatch}\n{}",
        server.logs()
    );
    assert_eq!(mismatch["error"]["code"], "VALIDATION_ERROR");
    let run_id = waiting["run"]["id"].as_str().unwrap();
    let (status, still, _) = send(&client, "GET", &format!("{base}/runs/{run_id}"), None).await;
    assert_eq!(status, StatusCode::OK, "{still}");
    assert_eq!(still["status"], "waiting");

    let (status, decided, _) = send(
        &client,
        "POST",
        &format!("{base}/approvals/{approval_id}/decide"),
        Some(json!({
            "decision": "approve",
            "payload_hash": payload_hash,
            "reason": "同意"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{decided}\n{}", server.logs());
    assert_eq!(decided["run"]["status"], "succeeded");
    let assistant = decided["assistant_message"]["content"].as_str().unwrap();
    assert!(assistant.contains("tool-ok"), "{assistant}");
    assert!(assistant.contains("审批"), "{assistant}");
    let (status, calls, _) = send(
        &client,
        "GET",
        &format!("{base}/runs/{run_id}/tool-calls"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{calls}");
    assert_eq!(calls[0]["status"], "succeeded");
    assert_eq!(calls[0]["result_json"], r#"{"text":"审批"}"#);
}

#[tokio::test]
async fn delegation_keeps_each_agents_history_private() {
    let server = Server::spawn(0);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let (status, agents, _) = send(&client, "GET", &format!("{base}/agents"), None).await;
    assert_eq!(status, StatusCode::OK, "{agents}\n{}", server.logs());
    let router_id = agents
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["agent_type"] == "router")
        .and_then(|agent| agent["id"].as_str())
        .unwrap()
        .to_string();
    let (status, specialist, _) = send(
        &client,
        "POST",
        &format!("{base}/agents"),
        Some(json!({
            "name": "研究",
            "system_prompt": "只回答用户。"
        })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{specialist}\n{}",
        server.logs()
    );
    let specialist_id = specialist["id"].as_str().unwrap();
    let (status, private_thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({ "agent_id": specialist_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{private_thread}");
    let private_thread_id = private_thread["id"].as_str().unwrap();
    let (status, secret, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{private_thread_id}/messages"),
        Some(json!({ "content": "机密编号" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{secret}\n{}", server.logs());
    assert_eq!(secret["run"]["status"], "succeeded");

    let (status, missing, _) = send(
        &client,
        "POST",
        &format!("{base}/agents/{router_id}/delegations"),
        Some(json!({
            "agent_name": "不存在",
            "instruction": "公开问题"
        })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "{missing}\n{}",
        server.logs()
    );

    let (status, created, _) = send(
        &client,
        "POST",
        &format!("{base}/agents/{router_id}/delegations"),
        Some(json!({
            "agent_name": "研究",
            "instruction": "公开问题",
            "idempotency_key": "e2e-delegation"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}\n{}", server.logs());
    assert_eq!(created["replayed"], false);
    assert_eq!(created["reply"]["content"], "echo: 公开问题");
    assert_eq!(created["receiver_run"]["status"], "succeeded");
    assert_eq!(created["receiver_run"]["fork_type"], "delegation");
    assert_eq!(created["receiver_run"]["trigger_type"], "agent");
    assert!(created["receiver_run"]["parent_run_id"].is_null());
    let receiver_run_id = created["receiver_run"]["id"].as_str().unwrap().to_string();
    let receiver_thread_id = created["receiver_run"]["thread_id"].as_str().unwrap();
    assert_ne!(receiver_thread_id, private_thread_id);

    let (status, private_messages, _) = send(
        &client,
        "GET",
        &format!("{base}/threads/{private_thread_id}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{private_messages}");
    let private_text = private_messages.to_string();
    assert!(private_text.contains("机密编号"), "{private_text}");
    assert!(!private_text.contains("公开问题"), "{private_text}");

    let (status, shared, _) = send(
        &client,
        "GET",
        &format!("{base}/threads/{receiver_thread_id}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{shared}");
    let shared_text = shared.to_string();
    assert!(shared_text.contains("公开问题"), "{shared_text}");
    assert!(shared_text.contains("echo: 公开问题"), "{shared_text}");
    assert!(!shared_text.contains("机密编号"), "{shared_text}");

    let (status, replayed, _) = send(
        &client,
        "POST",
        &format!("{base}/agents/{router_id}/delegations"),
        Some(json!({
            "agent_name": "研究",
            "instruction": "公开问题",
            "idempotency_key": "e2e-delegation"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replayed}\n{}", server.logs());
    assert_eq!(replayed["replayed"], true);
    assert_eq!(replayed["receiver_run"]["id"], receiver_run_id);
    let (status, shared_again, _) = send(
        &client,
        "GET",
        &format!("{base}/threads/{receiver_thread_id}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{shared_again}");
    assert_eq!(shared_again.as_array().unwrap().len(), 2);

    let (status, bus, _) = send(
        &client,
        "GET",
        &format!("{base}/agents/{router_id}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bus}");
    let bus_text = bus.to_string();
    assert!(bus_text.contains("公开问题"), "{bus_text}");
    assert!(!bus_text.contains("机密编号"), "{bus_text}");
}

#[tokio::test]
async fn private_memory_is_absent_from_another_agents_context() {
    let server = Server::spawn(0);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let (status, agents, _) = send(&client, "GET", &format!("{base}/agents"), None).await;
    assert_eq!(status, StatusCode::OK, "{agents}\n{}", server.logs());
    let router_id = agents
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["agent_type"] == "router")
        .and_then(|agent| agent["id"].as_str())
        .unwrap()
        .to_string();
    let (status, specialist, _) = send(
        &client,
        "POST",
        &format!("{base}/agents"),
        Some(json!({
            "name": "研究",
            "system_prompt": "只回答用户。"
        })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{specialist}\n{}",
        server.logs()
    );
    let specialist_id = specialist["id"].as_str().unwrap();
    let (status, created, _) = send(
        &client,
        "POST",
        &format!("{base}/memories"),
        Some(json!({
            "owner_type": "agent",
            "owner_id": specialist_id,
            "category": "fact",
            "title": "代号",
            "content": "私有记忆甲乙丙"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}\n{}", server.logs());
    assert_eq!(created["created"], true);
    let memory_id = created["memory"]["id"].as_str().unwrap();
    let (status, hidden, _) = send(
        &client,
        "GET",
        &format!("{base}/agents/{router_id}/memories?q=私有记忆"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{hidden}\n{}", server.logs());
    assert_eq!(hidden.as_array().unwrap().len(), 0);
    let (status, visible, _) = send(
        &client,
        "GET",
        &format!("{base}/agents/{specialist_id}/memories?q=私有记忆"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{visible}");
    assert_eq!(visible.as_array().unwrap().len(), 1);

    let (status, specialist_thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({ "agent_id": specialist_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{specialist_thread}");
    let (status, specialist_run, _) = send(
        &client,
        "POST",
        &format!(
            "{base}/threads/{}/messages",
            specialist_thread["id"].as_str().unwrap()
        ),
        Some(json!({ "content": "你好" })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{specialist_run}\n{}",
        server.logs()
    );
    let specialist_run_id = specialist_run["run"]["id"].as_str().unwrap();
    let (status, specialist_context, _) = send(
        &client,
        "GET",
        &format!("{base}/runs/{specialist_run_id}/context"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{specialist_context}");
    assert!(specialist_context["context_manifest_json"]
        .as_str()
        .unwrap()
        .contains(memory_id));

    let (status, router_thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({ "agent_id": router_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{router_thread}");
    let router_thread_id = router_thread["id"].as_str().unwrap();
    let (status, router_run, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{router_thread_id}/messages"),
        Some(json!({ "content": "你好" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{router_run}\n{}", server.logs());
    let (status, router_context, _) = send(
        &client,
        "GET",
        &format!(
            "{base}/runs/{}/context",
            router_run["run"]["id"].as_str().unwrap()
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{router_context}");
    assert!(!router_context["context_manifest_json"]
        .as_str()
        .unwrap()
        .contains(memory_id));

    let (status, grant, _) = send(
        &client,
        "POST",
        &format!("{base}/memories/{memory_id}/grants"),
        Some(json!({
            "grantee_type": "agent",
            "grantee_id": router_id,
            "permission": "read"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{grant}\n{}", server.logs());
    let (status, shared_run, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{router_thread_id}/messages"),
        Some(json!({ "content": "再次" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{shared_run}\n{}", server.logs());
    let (status, shared_context, _) = send(
        &client,
        "GET",
        &format!(
            "{base}/runs/{}/context",
            shared_run["run"]["id"].as_str().unwrap()
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{shared_context}");
    assert!(shared_context["context_manifest_json"]
        .as_str()
        .unwrap()
        .contains(memory_id));

    let (status, archived, _) = send(
        &client,
        "POST",
        &format!("{base}/memories/{memory_id}/status"),
        Some(json!({ "status": "archived" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert_eq!(archived["status"], "archived");
    let (status, after, _) = send(
        &client,
        "POST",
        &format!(
            "{base}/threads/{}/messages",
            specialist_thread["id"].as_str().unwrap()
        ),
        Some(json!({ "content": "之后" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{after}\n{}", server.logs());
    let (status, after_context, _) = send(
        &client,
        "GET",
        &format!(
            "{base}/runs/{}/context",
            after["run"]["id"].as_str().unwrap()
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{after_context}");
    assert!(!after_context["context_manifest_json"]
        .as_str()
        .unwrap()
        .contains(memory_id));
}

#[tokio::test]
async fn reflection_does_not_rewrite_the_parent_run() {
    let server = Server::spawn(0);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let (status, agents, _) = send(&client, "GET", &format!("{base}/agents"), None).await;
    assert_eq!(status, StatusCode::OK, "{agents}\n{}", server.logs());
    let router_id = agents
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["agent_type"] == "router")
        .and_then(|agent| agent["id"].as_str())
        .unwrap()
        .to_string();
    let (status, thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({ "agent_id": router_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}\n{}", server.logs());
    let thread_id = thread["id"].as_str().unwrap();
    let (status, parent, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({ "content": "你好" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{parent}\n{}", server.logs());
    let parent_run_id = parent["run"]["id"].as_str().unwrap();
    let assistant = parent["assistant_message"]["content"].as_str().unwrap();
    assert_eq!(assistant, "echo: 你好");

    let (status, view, _) = send(
        &client,
        "POST",
        &format!("{base}/runs/{parent_run_id}/reflections"),
        Some(json!({ "reflection_type": "final" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{view}\n{}", server.logs());
    assert_eq!(view["reflection"]["status"], "succeeded");
    assert_eq!(view["run"]["fork_type"], "reflection");
    assert_ne!(view["run"]["id"], parent_run_id);
    assert_eq!(view["parent_run"]["status"], "succeeded");
    assert_eq!(
        view["parent_run"]["result_json"],
        parent["run"]["result_json"]
    );
    let reflection_thread = view["run"]["thread_id"].as_str().unwrap();
    assert_ne!(reflection_thread, thread_id);

    let (status, parent_messages, _) = send(
        &client,
        "GET",
        &format!("{base}/threads/{thread_id}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{parent_messages}");
    let parent_text = parent_messages.to_string();
    assert!(parent_text.contains("echo: 你好"));
    assert!(!parent_text.contains("context_injection"));

    let (status, later, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({ "content": "事后秘密甲乙丙" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{later}\n{}", server.logs());
    let (status, reflection_messages, _) = send(
        &client,
        "GET",
        &format!("{base}/threads/{reflection_thread}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reflection_messages}");
    assert!(!reflection_messages.to_string().contains("事后秘密甲乙丙"));

    let reflection_id = view["reflection"]["id"].as_str().unwrap();
    let (status, accepted, _) = send(
        &client,
        "POST",
        &format!("{base}/reflections/{reflection_id}/decide"),
        Some(json!({ "decision": "accept" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{accepted}\n{}", server.logs());
    assert_eq!(accepted["reflection"]["decision"], "accept");
    assert_eq!(accepted["parent_run"]["status"], "succeeded");
    assert_eq!(
        accepted["parent_run"]["result_json"],
        parent["run"]["result_json"]
    );
    let (status, injected, _) = send(
        &client,
        "GET",
        &format!("{base}/threads/{thread_id}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{injected}");
    let injected_text = injected.to_string();
    assert!(injected_text.contains("context_injection"));
    assert!(injected_text.contains("echo: 你好"));
    let (status, parent_again, _) = send(
        &client,
        "GET",
        &format!("{base}/runs/{parent_run_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{parent_again}");
    assert_eq!(parent_again["status"], "succeeded");
    assert_eq!(parent_again["result_json"], parent["run"]["result_json"]);
}

#[tokio::test]
async fn risk_based_reflection_follows_a_tool_call_without_changing_it() {
    let server = Server::spawn(0);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let (status, agents, _) = send(&client, "GET", &format!("{base}/agents"), None).await;
    assert_eq!(status, StatusCode::OK, "{agents}\n{}", server.logs());
    let router_id = agents
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["agent_type"] == "router")
        .and_then(|agent| agent["id"].as_str())
        .unwrap();
    let (status, thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({ "agent_id": router_id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().unwrap();
    let (status, parent, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({ "content": "/tool echo 风险标记" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{parent}\n{}", server.logs());
    assert_eq!(parent["run"]["status"], "succeeded");
    let parent_run_id = parent["run"]["id"].as_str().unwrap();
    let (status, reflections, _) = send(
        &client,
        "GET",
        &format!("{base}/runs/{parent_run_id}/reflections"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reflections}\n{}", server.logs());
    assert_eq!(reflections.as_array().unwrap().len(), 1);
    assert_eq!(reflections[0]["status"], "succeeded");
    assert_eq!(reflections[0]["reflection_type"], "final");
    let (status, messages, _) = send(
        &client,
        "GET",
        &format!("{base}/threads/{thread_id}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{messages}");
    let text = messages.to_string();
    assert!(text.contains("tool-ok"));
    assert!(!text.contains("context_injection"));
    let (status, calls, _) = send(
        &client,
        "GET",
        &format!("{base}/runs/{parent_run_id}/tool-calls"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{calls}");
    assert_eq!(calls.as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn event_webhook_and_schedule_run_without_a_model_key() {
    let server = Server::spawn_configured(0, false, &[("PA_WEBHOOK_SECRET", "e2e-secret")]);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let (status, agents, _) = send(&client, "GET", &format!("{base}/agents"), None).await;
    assert_eq!(status, StatusCode::OK, "{agents}\n{}", server.logs());
    let agent_id = agents[0]["id"].as_str().unwrap();
    let (status, trigger, _) = send(
        &client,
        "POST",
        &format!("{base}/triggers"),
        Some(json!({
            "name": "demo-ping",
            "trigger_type": "event",
            "target_agent_id": agent_id,
            "rule": {
                "source_type": "webhook",
                "source_name": "demo",
                "event_type": "ping"
            },
            "task_template": { "content": "事件 {{event_type}} 来自 {{source_name}}" },
            "approval_policy": "none"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{trigger}\n{}", server.logs());
    let (status, created, _) = send(
        &client,
        "POST",
        &format!("{base}/events"),
        Some(json!({
            "source_type": "webhook",
            "source_name": "demo",
            "event_type": "ping",
            "external_event_id": "ext-e2e",
            "payload": { "n": 1 }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}\n{}", server.logs());
    let event_id = created["event"]["id"].as_str().unwrap().to_owned();
    let created = wait_for_event_processed(&server, &event_id).await;
    assert_eq!(created["event"]["id"].as_str(), Some(event_id.as_str()));
    assert_eq!(created["replayed"], false);
    assert!(created["runs"][0]["id"].is_string());
    let thread_id = created["runs"][0]["thread_id"].as_str().unwrap();
    let (status, messages, _) = send(
        &client,
        "GET",
        &format!("{base}/threads/{thread_id}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{messages}");
    assert!(messages.to_string().contains("事件 ping 来自 demo"));
    let (status, replayed, _) = send(
        &client,
        "POST",
        &format!("{base}/events"),
        Some(json!({
            "source_type": "webhook",
            "source_name": "demo",
            "event_type": "ping",
            "external_event_id": "ext-e2e",
            "payload": { "n": 1 }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replayed}\n{}", server.logs());
    assert_eq!(replayed["replayed"], true);
    assert_eq!(replayed["runs"][0]["id"], created["runs"][0]["id"]);

    let (status, subscription, _) = send(
        &client,
        "POST",
        &format!("{base}/subscriptions"),
        Some(json!({
            "provider": "webhook",
            "external_resource": "hooks",
            "secret_ref": "PA_WEBHOOK_SECRET"
        })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{subscription}\n{}",
        server.logs()
    );
    let raw = br#"{"hello":"webhook"}"#;
    let valid_hex = hmac_sha256_hex(b"e2e-secret", raw);
    let malformed = [
        ("missing", None),
        ("raw-hex", Some(valid_hex.clone())),
        ("wrong-prefix-case", Some(format!("SHA256={valid_hex}"))),
        ("other-scheme", Some(format!("sha1={valid_hex}"))),
    ];
    for (case, header) in malformed {
        let mut request = client
            .post(format!("{base}/webhooks/hooks"))
            .header("content-type", "application/json")
            .header("x-event-type", "ping")
            .header("x-external-event-id", format!("bad-{case}"));
        if let Some(value) = header {
            request = request.header("x-personal-agent-signature", value);
        }
        let bad = request.body(raw.as_slice()).send().await.unwrap();
        assert_eq!(
            bad.status(),
            StatusCode::FORBIDDEN,
            "{case}\n{}",
            server.logs()
        );
        let bad_body = bad.text().await.unwrap_or_default();
        assert!(!bad_body.contains("e2e-secret"), "{case}");
        assert!(bad_body.contains("PA_WEBHOOK_SECRET"), "{case}");
    }
    let signature = format!("sha256={valid_hex}");
    let good = client
        .post(format!("{base}/webhooks/hooks"))
        .header("content-type", "application/json")
        .header("x-personal-agent-signature", signature)
        .header("x-event-type", "ping")
        .header("x-external-event-id", "good-hook")
        .body(raw.as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(good.status(), StatusCode::CREATED, "{}", server.logs());
    let (status, github_subscription, _) = send(
        &client,
        "POST",
        &format!("{base}/subscriptions"),
        Some(json!({
            "provider": "github",
            "external_resource": "repo",
            "secret_ref": "PA_WEBHOOK_SECRET"
        })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{github_subscription}\n{}",
        server.logs()
    );
    let github_body = br#"{"ref":"refs/heads/master"}"#;
    let github_bad = client
        .post(format!("{base}/webhooks/repo"))
        .header("content-type", "application/json")
        .header("x-hub-signature-256", "sha256=0000")
        .header("x-github-event", "push")
        .header("x-github-delivery", "gh-bad")
        .body(github_body.as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(
        github_bad.status(),
        StatusCode::FORBIDDEN,
        "{}",
        server.logs()
    );
    let github_hex = hmac_sha256_hex(b"e2e-secret", github_body);
    let github_raw = client
        .post(format!("{base}/webhooks/repo"))
        .header("content-type", "application/json")
        .header("x-hub-signature-256", github_hex.clone())
        .header("x-github-event", "push")
        .header("x-github-delivery", "gh-raw")
        .body(github_body.as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(
        github_raw.status(),
        StatusCode::FORBIDDEN,
        "raw hex must not be accepted\n{}",
        server.logs()
    );
    let github_signature = format!("sha256={github_hex}");
    let github_good = client
        .post(format!("{base}/webhooks/repo"))
        .header("content-type", "application/json")
        .header("x-hub-signature-256", github_signature)
        .header("x-github-event", "push")
        .header("x-github-delivery", "gh-good")
        .body(github_body.as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(
        github_good.status(),
        StatusCode::CREATED,
        "{}",
        server.logs()
    );

    let (status, schedule, _) = send(
        &client,
        "POST",
        &format!("{base}/schedules"),
        Some(json!({
            "name": "once-e2e",
            "target_agent_id": agent_id,
            "schedule_type": "once",
            "schedule_expression": "1",
            "timezone": "UTC",
            "misfire_policy": "fire_once",
            "content": "调度到了"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{schedule}\n{}", server.logs());
    let (status, tick, _) = send(
        &client,
        "POST",
        &format!("{base}/scheduler/tick"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tick}\n{}", server.logs());
    let (status, threads, _) = send(&client, "GET", &format!("{base}/threads"), None).await;
    assert_eq!(status, StatusCode::OK, "{threads}");
    let mut saw_schedule = false;
    for thread in threads.as_array().unwrap() {
        let id = thread["id"].as_str().unwrap();
        let (status, thread_messages, _) = send(
            &client,
            "GET",
            &format!("{base}/threads/{id}/messages"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{thread_messages}");
        if thread_messages.to_string().contains("调度到了") {
            saw_schedule = true;
        }
    }
    assert!(saw_schedule, "调度消息没有出现\n{}", server.logs());

    server.stop();
    let db = open_db(&server.db_path()).await;
    let events = personal_agent_database::repo::list_events_by_status(
        &db,
        &["received", "processing", "processed", "failed", "ignored"],
    )
    .await
    .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.source_name == "hooks")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.source_name == "repo" && event.source_type == "github")
            .count(),
        1
    );
    db.close().await;
}

async fn read_worker_addr(path: &Path) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(text) = fs::read_to_string(path) {
            let text = text.trim().to_string();
            if !text.is_empty() {
                return text;
            }
        }
        if Instant::now() > deadline {
            panic!("没有读到 Worker 地址：{}", path.display());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn connect_worker(
    addr: &str,
    pairing_code: &str,
) -> (
    tokio::sync::mpsc::Sender<personal_agent::grpc::worker_pb::WorkerFrame>,
    tonic::Streaming<personal_agent::grpc::worker_pb::ServerFrame>,
    String,
) {
    use personal_agent::grpc::worker_pb::worker_frame::Body;
    use personal_agent::grpc::worker_pb::worker_service_client::WorkerServiceClient;
    use personal_agent::grpc::worker_pb::{server_frame, Hello, ServerFrame, WorkerFrame};
    use tokio_stream::wrappers::ReceiverStream;

    let mut client = WorkerServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("连接 Worker gRPC 失败");
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let pending = client.attach(ReceiverStream::new(rx));
    let hello = WorkerFrame {
        body: Some(Body::Hello(Hello {
            pairing_code: pairing_code.to_string(),
            worker_id: String::new(),
            credential: String::new(),
            name: "desk".into(),
            platform: "test".into(),
            version: "0".into(),
            capabilities: vec!["local_echo".into()],
        })),
    };
    let (sent, connected) = tokio::join!(tx.send(hello), pending);
    sent.expect("发送 Hello 失败");
    let mut inbound = connected.expect("Worker 没有接受连接").into_inner();
    let ack = inbound
        .message()
        .await
        .expect("读取注册回执失败")
        .expect("连接被关闭");
    let credential = match ack.body {
        Some(server_frame::Body::RegisterAck(ack)) => ack.credential,
        other => panic!("第一帧应是注册回执：{other:?}"),
    };
    assert!(!credential.is_empty());
    let _ = ServerFrame::default();
    (tx, inbound, credential)
}

async fn next_dispatch(
    inbound: &mut tonic::Streaming<personal_agent::grpc::worker_pb::ServerFrame>,
) -> personal_agent::grpc::worker_pb::JobDispatch {
    use personal_agent::grpc::worker_pb::server_frame::Body;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let frame = tokio::time::timeout(remaining, inbound.message())
            .await
            .expect("等待任务派发超时")
            .expect("读取任务帧失败")
            .expect("Worker 连接已关闭");
        if let Some(Body::JobDispatch(job)) = frame.body {
            return job;
        }
        if Instant::now() > deadline {
            panic!("没有收到任务派发");
        }
    }
}

#[tokio::test]
async fn local_worker_executes_a_tool_without_a_model_key() {
    use personal_agent::grpc::worker_pb::worker_frame::Body;
    use personal_agent::grpc::worker_pb::{JobResult, JobStarted, WorkerFrame};

    let addr_path = std::env::temp_dir().join(format!("pa-worker-{}.addr", new_id()));
    let addr_string = addr_path.to_string_lossy().to_string();
    let server = Server::spawn_configured(0, false, &[("PA_WORKER_ADDR_FILE", &addr_string)]);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let addr = read_worker_addr(&addr_path).await;
    let (status, agent, _) = send(
        &client,
        "POST",
        &format!("{base}/agents"),
        Some(json!({"name": "本地", "system_prompt": "只回答用户。"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{agent}\n{}", server.logs());
    let (status, thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({"agent_id": agent["id"]})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let (status, pairing, _) = send(
        &client,
        "POST",
        &format!("{base}/worker-pairings"),
        Some(json!({"name": "desk"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{pairing}\n{}", server.logs());
    let code = pairing["code"].as_str().unwrap().to_string();
    let (tx, mut inbound, credential) = connect_worker(&addr, &code).await;
    assert!(!server.logs().contains(&code));
    assert!(!server.logs().contains(&credential));

    let thread_id = thread["id"].as_str().unwrap();
    let (status, waiting, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({"content": "/tool local_echo hello"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{waiting}\n{}", server.logs());
    assert_eq!(waiting["run"]["status"], "waiting");
    assert_eq!(waiting["run"]["wait_reason"], "worker");
    let run_id = waiting["run"]["id"].as_str().unwrap().to_string();
    let job = next_dispatch(&mut inbound).await;
    assert_eq!(job.tool_name, "local_echo");
    tx.send(WorkerFrame {
        body: Some(Body::JobStarted(JobStarted {
            job_id: job.job_id.clone(),
        })),
    })
    .await
    .unwrap();
    tx.send(WorkerFrame {
        body: Some(Body::JobResult(JobResult {
            job_id: job.job_id,
            result_json: r#"{"text":"hello"}"#.into(),
        })),
    })
    .await
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (status, run, _) = send(&client, "GET", &format!("{base}/runs/{run_id}"), None).await;
        assert_eq!(status, StatusCode::OK, "{run}\n{}", server.logs());
        if run["status"] == "succeeded" {
            break;
        }
        if Instant::now() > deadline {
            panic!("Worker 完成后 Run 没有成功：{run}\n{}", server.logs());
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let (status, messages, _) = send(
        &client,
        "GET",
        &format!("{base}/threads/{thread_id}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{messages}");
    assert!(
        messages.to_string().contains("hello"),
        "结果应回到对话：{messages}"
    );
    drop(tx);
    drop(inbound);
    let _ = fs::remove_file(&addr_path);
}

#[tokio::test]
async fn cancelling_a_waiting_run_sends_job_cancel_to_the_worker() {
    use personal_agent::grpc::worker_pb::worker_frame::Body;
    use personal_agent::grpc::worker_pb::{server_frame, JobCancelled, JobStarted, WorkerFrame};

    let addr_path = std::env::temp_dir().join(format!("pa-worker-{}.addr", new_id()));
    let addr_string = addr_path.to_string_lossy().to_string();
    let server = Server::spawn_configured(0, false, &[("PA_WORKER_ADDR_FILE", &addr_string)]);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let addr = read_worker_addr(&addr_path).await;
    let (status, agent, _) = send(
        &client,
        "POST",
        &format!("{base}/agents"),
        Some(json!({"name": "取消", "system_prompt": "只回答用户。"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{agent}\n{}", server.logs());
    let (status, thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({"agent_id": agent["id"]})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let (status, pairing, _) = send(
        &client,
        "POST",
        &format!("{base}/worker-pairings"),
        Some(json!({"name": "cancel-desk"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{pairing}\n{}", server.logs());
    let code = pairing["code"].as_str().unwrap().to_string();
    let (tx, mut inbound, _credential) = connect_worker(&addr, &code).await;
    let thread_id = thread["id"].as_str().unwrap();
    let (status, waiting, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({"content": "/tool local_echo cancel-me"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{waiting}\n{}", server.logs());
    let run_id = waiting["run"]["id"].as_str().unwrap().to_string();
    let job = next_dispatch(&mut inbound).await;
    tx.send(WorkerFrame {
        body: Some(Body::JobStarted(JobStarted {
            job_id: job.job_id.clone(),
        })),
    })
    .await
    .unwrap();
    let (status, cancelled, _) = send(
        &client,
        "POST",
        &format!("{base}/runs/{run_id}/cancel"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cancelled}\n{}", server.logs());
    // 取消请求先被接受；Worker 还在运行时 Run 不能伪报 cancelled。
    assert_eq!(cancelled["status"], "waiting");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let frame = tokio::time::timeout(remaining, inbound.message())
            .await
            .expect("等待 JobCancel 超时")
            .expect("读取任务取消失败")
            .expect("Worker 连接已关闭");
        if let Some(server_frame::Body::JobCancel(cancel)) = frame.body {
            assert_eq!(cancel.job_id, job.job_id);
            break;
        }
    }
    tx.send(WorkerFrame {
        body: Some(Body::JobCancelled(JobCancelled {
            job_id: job.job_id.clone(),
        })),
    })
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (status, run, _) = send(&client, "GET", &format!("{base}/runs/{run_id}"), None).await;
        assert_eq!(status, StatusCode::OK, "{run}");
        if run["status"] == "cancelled" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Worker 已确认退出但 Run 未 cancelled: {run}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(tx);
    drop(inbound);
    let _ = fs::remove_file(&addr_path);
}

#[tokio::test]
async fn started_worker_job_becomes_unknown_when_the_stream_drops() {
    use personal_agent::grpc::worker_pb::worker_frame::Body;
    use personal_agent::grpc::worker_pb::{JobStarted, WorkerFrame};

    let addr_path = std::env::temp_dir().join(format!("pa-worker-{}.addr", new_id()));
    let addr_string = addr_path.to_string_lossy().to_string();
    let server = Server::spawn_configured(0, false, &[("PA_WORKER_ADDR_FILE", &addr_string)]);
    server.wait_until_ready().await;
    let client = http_client();
    let base = server.base.clone();
    let addr = read_worker_addr(&addr_path).await;
    let (status, agent, _) = send(
        &client,
        "POST",
        &format!("{base}/agents"),
        Some(json!({"name": "断线", "system_prompt": "只回答用户。"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{agent}\n{}", server.logs());
    let (status, thread, _) = send(
        &client,
        "POST",
        &format!("{base}/threads"),
        Some(json!({"agent_id": agent["id"]})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let (status, pairing, _) = send(
        &client,
        "POST",
        &format!("{base}/worker-pairings"),
        Some(json!({"name": "desk"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{pairing}\n{}", server.logs());
    let code = pairing["code"].as_str().unwrap();
    let (tx, mut inbound, _) = connect_worker(&addr, code).await;
    let thread_id = thread["id"].as_str().unwrap();
    let (status, waiting, _) = send(
        &client,
        "POST",
        &format!("{base}/threads/{thread_id}/messages"),
        Some(json!({"content": "/tool local_echo side-effect"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{waiting}\n{}", server.logs());
    let run_id = waiting["run"]["id"].as_str().unwrap().to_string();
    let job = next_dispatch(&mut inbound).await;
    tx.send(WorkerFrame {
        body: Some(Body::JobStarted(JobStarted { job_id: job.job_id })),
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(tx);
    drop(inbound);

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (status, run, _) = send(&client, "GET", &format!("{base}/runs/{run_id}"), None).await;
        assert_eq!(status, StatusCode::OK, "{run}\n{}", server.logs());
        if run["status"] == "unknown" {
            let (status, calls, _) = send(
                &client,
                "GET",
                &format!("{base}/runs/{run_id}/tool-calls"),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{calls}");
            assert!(
                calls.to_string().contains("unknown"),
                "已开始的工具应标为 unknown：{calls}"
            );
            break;
        }
        if Instant::now() > deadline {
            panic!("断线后 Run 没有进入 unknown：{run}\n{}", server.logs());
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let _ = fs::remove_file(&addr_path);
}

#[tokio::test]
async fn console_login_gates_the_api_and_records_the_operator() {
    let password = "console-pass";
    let server = Server::spawn_configured(
        0,
        true,
        &[
            ("PA_OPERATOR_PASSWORD", password),
            ("PA_TEST_TOOL_APPROVAL", "echo"),
        ],
    );
    server.wait_until_ready().await;
    let client = http_client();
    let origin = server.base.trim_end_matches("/api/v1");
    let page = client
        .get(format!("{origin}/"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(page.contains("登录"), "{page}");
    assert!(page.contains("Personal Agent"));
    let (status, denied, _) = send(
        &client,
        "POST",
        &format!("{}/agents", server.base),
        Some(json!({"name": "未登录", "system_prompt": "只回答用户。"})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{denied}");
    let wrong = client
        .post(format!("{}/session", server.base))
        .json(&json!({"password": "wrong-console-secret"}))
        .send()
        .await
        .unwrap();
    let wrong_body = wrong.text().await.unwrap();
    assert!(wrong_body.contains("密码不正确"), "{wrong_body}");
    assert!(!wrong_body.contains("wrong-console-secret"));
    assert!(!wrong_body.contains(password));
    assert!(!server.logs().contains(password));
    let logged = client
        .post(format!("{}/session", server.base))
        .json(&json!({"password": password}))
        .send()
        .await
        .unwrap();
    assert_eq!(logged.status(), StatusCode::OK, "{}", server.logs());
    let session_cookie = logged
        .headers()
        .get_all("set-cookie")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .find(|value| value.starts_with("pa_session="))
        .expect("应设置会话 Cookie")
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let body: Value = logged.json().await.unwrap();
    let csrf = body["csrf_token"].as_str().unwrap().to_string();
    assert!(!body.to_string().contains(password));
    let missing = client
        .post(format!("{}/agents", server.base))
        .header("cookie", &session_cookie)
        .json(&json!({"name": "研究", "system_prompt": "只回答用户。"}))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::FORBIDDEN);
    let created = client
        .post(format!("{}/agents", server.base))
        .header("cookie", &session_cookie)
        .header("x-csrf-token", &csrf)
        .json(&json!({"name": "研究", "system_prompt": "只回答用户。"}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED, "{}", server.logs());
    let agent: Value = created.json().await.unwrap();
    let thread = client
        .post(format!("{}/threads", server.base))
        .header("cookie", &session_cookie)
        .header("x-csrf-token", &csrf)
        .json(&json!({"agent_id": agent["id"]}))
        .send()
        .await
        .unwrap();
    assert_eq!(thread.status(), StatusCode::CREATED);
    let thread: Value = thread.json().await.unwrap();
    let waiting = client
        .post(format!(
            "{}/threads/{}/messages",
            server.base,
            thread["id"].as_str().unwrap()
        ))
        .header("cookie", &session_cookie)
        .header("x-csrf-token", &csrf)
        .json(&json!({"content": "/tool echo hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(waiting.status(), StatusCode::OK, "{}", server.logs());
    let approvals = client
        .get(format!("{}/approvals?status=pending", server.base))
        .header("cookie", &session_cookie)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let approval = &approvals.as_array().unwrap()[0];
    let decided = client
        .post(format!(
            "{}/approvals/{}/decide",
            server.base,
            approval["id"].as_str().unwrap()
        ))
        .header("cookie", &session_cookie)
        .header("x-csrf-token", &csrf)
        .json(&json!({
            "decision": "approve",
            "payload_hash": approval["payload_hash"],
            "reason": "界面批准"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(decided.status(), StatusCode::OK, "{}", server.logs());
    let stored = client
        .get(format!(
            "{}/approvals/{}",
            server.base,
            approval["id"].as_str().unwrap()
        ))
        .header("cookie", &session_cookie)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(stored["decided_by"], "ada");
    server.stop();
    let restarted = Server::resume_with(&server.dir, &[("PA_OPERATOR_PASSWORD", password)]);
    restarted.wait_until_ready().await;
    let still = client
        .get(format!("{}/agents", restarted.base))
        .header("cookie", &session_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(still.status(), StatusCode::OK, "{}", restarted.logs());
    let logged_out = client
        .delete(format!("{}/session", restarted.base))
        .header("cookie", &session_cookie)
        .header("x-csrf-token", &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(logged_out.status(), StatusCode::OK);
    let after = client
        .get(format!("{}/agents", restarted.base))
        .header("cookie", &session_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(after.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn cron_accepts_weekdays_steps_and_month_days() {
    let server = Server::spawn(0);
    server.wait_until_ready().await;
    let client = http_client();
    let agent = client
        .post(format!("{}/agents", server.base))
        .json(&json!({"name": "日程", "system_prompt": "只根据用户消息回答。"}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    for expression in ["0 9 * * 1", "*/15 * * * *", "0 0 1 * *", "30 8 * * *"] {
        let response = client
            .post(format!("{}/schedules", server.base))
            .json(&json!({
                "name": expression,
                "target_agent_id": agent["id"],
                "schedule_type": "cron",
                "schedule_expression": expression,
                "content": "报时"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::CREATED,
            "{expression}\n{}",
            server.logs()
        );
    }
    let rejected = client
        .post(format!("{}/schedules", server.base))
        .json(&json!({
            "name": "坏表达式",
            "target_agent_id": agent["id"],
            "schedule_type": "cron",
            "schedule_expression": "0 9 * * 1-",
            "content": "不会执行"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn http_outbox_delivers_to_loopback_and_rejects_private_targets() {
    let server =
        Server::spawn_configured(0, false, &[("PA_E2E_HTTP_SECRET", "e2e-signing-secret")]);
    server.wait_until_ready().await;
    let client = http_client();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let received = Arc::new(Mutex::new(String::new()));
    let incoming = Arc::clone(&received);
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buffer = [0_u8; 2048];
        let count = std::io::Read::read(&mut stream, &mut buffer).unwrap_or(0);
        *incoming.lock().unwrap() = String::from_utf8_lossy(&buffer[..count]).to_string();
        let _ = std::io::Write::write_all(
            &mut stream,
            b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        );
    });
    let response = client
        .post(format!("{}/outbox/http", server.base))
        .json(&json!({
            "url": format!("http://127.0.0.1:{port}/hook"),
            "secret_ref": "PA_E2E_HTTP_SECRET",
            "body": {"event": "ping"}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED, "{}", server.logs());
    let body = response.json::<Value>().await.unwrap();
    assert_eq!(body["status"], "delivered", "{}", server.logs());
    let wire = received.lock().unwrap().clone();
    assert!(wire.contains("x-personal-agent-signature: sha256="));
    assert!(!wire.contains("e2e-signing-secret"));
    let blocked = client
        .post(format!("{}/outbox/http", server.base))
        .json(&json!({
            "url": "http://10.1.1.1/hook",
            "secret_ref": "PA_E2E_HTTP_SECRET",
            "body": {"event": "no"}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        blocked.status(),
        StatusCode::BAD_REQUEST,
        "{}",
        server.logs()
    );
}

fn worker_bin() -> &'static str {
    option_env!("CARGO_BIN_EXE_personal-agent-worker")
        .or(option_env!("CARGO_BIN_EXE_personal_agent_worker"))
        .expect("集成测试应能找到 personal-agent-worker")
}

/// GitHub 托管的 Ubuntu 把 Chrome 放在 `/usr/bin/google-chrome`。
/// `/usr/local/bin/google-chrome` 只存在于部分开发机，不能当唯一路径。
fn browser_bin() -> &'static str {
    const CANDIDATES: &[&str] = &[
        "/usr/bin/google-chrome",
        "/usr/bin/google-chrome-stable",
        "/usr/bin/chromium",
        "/usr/bin/chromium-browser",
        "/usr/local/bin/google-chrome",
    ];
    CANDIDATES
        .iter()
        .copied()
        .find(|path| Path::new(path).is_file())
        .unwrap_or_else(|| panic!("找不到无头浏览器。已检查 {}", CANDIDATES.join(", ")))
}

fn test_cert(dir: &Path) -> (PathBuf, PathBuf) {
    let key = rcgen::KeyPair::generate().unwrap();
    // Worker 客户端现在按 --brain 的实际主机名校验 SAN；e2e 的地址文件写的是 127.0.0.1:port，
    // 因此测试证书必须同时覆盖 DNS localhost 与 IP 127.0.0.1，不能只签 localhost。
    let params =
        rcgen::CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let cert = params.self_signed(&key).unwrap();
    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    fs::write(&cert_path, cert.pem()).unwrap();
    fs::write(&key_path, key.serialize_pem()).unwrap();
    (cert_path, key_path)
}

struct StopProcess(Child);

impl Drop for StopProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_worker(args: &[&str], log_path: &Path) -> StopProcess {
    let log = fs::File::create(log_path).unwrap();
    let child = Command::new(worker_bin())
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::from(log))
        .spawn()
        .expect("启动 personal-agent-worker 失败");
    StopProcess(child)
}

/// 轮询公开的 Worker 状态，直到数据库中的状态与 `last_seen_at` 达到预期。
/// 不使用固定启动/重连睡眠：慢 runner 上进程尚未登记或心跳前，任何固定等待都可能误判。
async fn wait_for_single_worker(
    server: &Server,
    expected_status: &str,
    min_last_seen_at: Option<i64>,
    description: &str,
    worker_log: &Path,
) -> Value {
    let client = http_client();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let response = client
            .get(format!("{}/workers", server.base))
            .send()
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "等待 Worker {description} 时查询状态失败：{err}\n{}",
                    server.logs()
                )
            });
        let http_status = response.status();
        let payload = response.json::<Value>().await.unwrap_or(Value::Null);
        if http_status != StatusCode::OK {
            panic!(
                "等待 Worker {description} 时状态接口返回 {http_status}：{payload}\n{}",
                server.logs()
            );
        }
        let matched = payload["workers"].as_array().and_then(|workers| {
            workers.iter().find(|worker| {
                worker["status"].as_str() == Some(expected_status)
                    && match (worker["last_seen_at"].as_i64(), min_last_seen_at) {
                        (Some(seen), Some(min)) => seen >= min,
                        (Some(_), None) => true,
                        (None, _) => false,
                    }
            })
        });
        if let Some(worker) = matched {
            return worker.clone();
        }
        if Instant::now() >= deadline {
            let log = fs::read_to_string(worker_log).unwrap_or_default();
            panic!(
                "等待 Worker {description} 超时（status={expected_status}, min_last_seen_at={min_last_seen_at:?}）\nworkers:{payload}\nworker log:\n{log}\n{}",
                server.logs()
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_message(server: &Server, thread_id: &str, needle: &str) -> Value {
    wait_for_message_detail(server, thread_id, needle, None, Duration::from_secs(20)).await
}

async fn wait_for_message_detail(
    server: &Server,
    thread_id: &str,
    needle: &str,
    worker_log: Option<&Path>,
    timeout: Duration,
) -> Value {
    let client = http_client();
    let deadline = Instant::now() + timeout;
    loop {
        let messages = client
            .get(format!("{}/threads/{thread_id}/messages", server.base))
            .send()
            .await
            .unwrap()
            .json::<Vec<Value>>()
            .await
            .unwrap();
        if messages.iter().any(|message| {
            message["role"] != "user" && message["content"].as_str().unwrap_or("").contains(needle)
        }) {
            return Value::Array(messages);
        }
        if Instant::now() > deadline {
            let worker = worker_log
                .map(|path| fs::read_to_string(path).unwrap_or_default())
                .unwrap_or_default();
            panic!(
                "等待消息 {needle} 超时\nworker:\n{worker}\n{}",
                server.logs()
            );
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
}

/// 工具结果会先于本轮 Run 结束出现。下一条用户消息必须等这条线程空闲，
/// 否则会插进同一次模型续写，Mock 不再返回新的工具调用。
async fn wait_until_thread_idle(server: &Server, thread_id: &str) {
    let client = http_client();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let runs = client
            .get(format!("{}/runs?thread_id={thread_id}", server.base))
            .send()
            .await
            .unwrap()
            .json::<Vec<Value>>()
            .await
            .unwrap();
        let busy = runs.iter().any(|run| {
            matches!(
                run["status"].as_str(),
                Some("running" | "pending" | "waiting")
            )
        });
        if !busy && !runs.is_empty() {
            return;
        }
        if Instant::now() > deadline {
            panic!("线程仍有未结束的 Run\n{}", server.logs());
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

async fn approve_pending(server: &Server) {
    let client = http_client();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let pending = client
            .get(format!("{}/approvals?status=pending", server.base))
            .send()
            .await
            .unwrap()
            .json::<Vec<Value>>()
            .await
            .unwrap();
        if let Some(approval) = pending.first() {
            let response = client
                .post(format!(
                    "{}/approvals/{}/decide",
                    server.base,
                    approval["id"].as_str().unwrap()
                ))
                .json(&json!({
                    "decision": "approve",
                    "payload_hash": approval["payload_hash"],
                    "reason": "端到端批准"
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{}", server.logs());
            return;
        }
        if Instant::now() > deadline {
            panic!("没有出现等待中的审批\n{}", server.logs());
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
}

/// 事件交付可能在创建响应时仍为 `processing`，由后台 reconcile 推进到终态。
/// 在断言事件成功处理前有界等待持久状态，不改变服务器或 outbox 行为。
async fn wait_for_event_processed(server: &Server, event_id: &str) -> Value {
    let client = http_client();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let response = client
            .get(format!("{}/events/{event_id}", server.base))
            .send()
            .await
            .unwrap();
        let status = response.status();
        let event = response.json::<Value>().await.unwrap();
        assert_eq!(
            status,
            StatusCode::OK,
            "读取事件失败：{event}\n{}",
            server.logs()
        );
        match event["event"]["status"].as_str() {
            Some("processed") => return event,
            Some("failed" | "ignored") => {
                panic!("事件未成功处理：{event}\n{}", server.logs())
            }
            _ => {}
        }
        if Instant::now() > deadline {
            panic!("等待事件 processed 超时：{event}\n{}", server.logs());
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}
#[tokio::test]
async fn worker_over_tls_runs_local_echo() {
    let cert_dir = std::env::temp_dir().join(format!("pa-cert-{}", new_id()));
    fs::create_dir_all(&cert_dir).unwrap();
    let (cert_path, key_path) = test_cert(&cert_dir);
    let addr_path = cert_dir.join("addr");
    let server = Server::spawn_configured(
        0,
        false,
        &[
            ("PA_TLS_CERT", cert_path.to_str().unwrap()),
            ("PA_TLS_KEY", key_path.to_str().unwrap()),
            ("PA_WORKER_ADDR_FILE", addr_path.to_str().unwrap()),
        ],
    );
    server.wait_until_ready().await;
    let client = http_client();
    let paired = client
        .post(format!("{}/worker-pairings", server.base))
        .json(&json!({"name": "tls-worker"}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let addr = fs::read_to_string(&addr_path).unwrap();
    let log_path = cert_dir.join("worker.log");
    let _worker = spawn_worker(
        &[
            "--brain",
            addr.trim(),
            "--pairing",
            paired["code"].as_str().unwrap(),
            "--root",
            cert_dir.to_str().unwrap(),
            "--tls-ca",
            cert_path.to_str().unwrap(),
        ],
        &log_path,
    );
    let agent = client
        .post(format!("{}/agents", server.base))
        .json(&json!({"name": "TLS", "system_prompt": "只根据用户消息回答。"}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let thread = client
        .post(format!("{}/threads", server.base))
        .json(&json!({"agent_id": agent["id"]}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let sent = client
        .post(format!(
            "{}/threads/{}/messages",
            server.base,
            thread["id"].as_str().unwrap()
        ))
        .json(&json!({"content": "/tool local_echo tls-ok"}))
        .send()
        .await
        .unwrap();
    assert_eq!(sent.status(), StatusCode::OK, "{}", server.logs());
    let messages = wait_for_message(&server, thread["id"].as_str().unwrap(), "tls-ok").await;
    assert!(messages.to_string().contains("tls-ok"));
    let worker_log = fs::read_to_string(&log_path).unwrap_or_default();
    assert!(
        !worker_log.to_ascii_lowercase().contains("error"),
        "{worker_log}\n{}",
        server.logs()
    );
}

#[tokio::test]
async fn worker_heartbeat_keeps_short_timeout_online_and_saved_credential_reconnects() {
    let root = std::env::temp_dir().join(format!("pa-worker-heartbeat-{}", new_id()));
    fs::create_dir_all(&root).unwrap();
    let addr_path = root.join("addr");
    let server = Server::spawn_configured(
        0,
        false,
        &[
            ("PA_WORKER_ADDR_FILE", addr_path.to_str().unwrap()),
            ("PA_TEST_WORKER_OFFLINE_TIMEOUT_SECONDS", "5"),
        ],
    );
    server.wait_until_ready().await;
    let client = http_client();
    let paired = client
        .post(format!("{}/worker-pairings", server.base))
        .json(&json!({"name": "heartbeat"}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let addr = fs::read_to_string(&addr_path).unwrap();
    let credential_file = root.join("state").join("credential.json");
    let credential_arg = credential_file.to_str().unwrap();
    let root_arg = root.to_str().unwrap();
    let first_log = root.join("first.log");
    let first = spawn_worker(
        &[
            "--brain",
            addr.trim(),
            "--pairing",
            paired["code"].as_str().unwrap(),
            "--root",
            root_arg,
            "--credential-file",
            credential_arg,
            "--heartbeat-interval-ms",
            "200",
        ],
        &first_log,
    );
    let agent = client
        .post(format!("{}/agents", server.base))
        .json(&json!({"name": "心跳", "system_prompt": "只根据用户消息回答。"}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let thread = client
        .post(format!("{}/threads", server.base))
        .json(&json!({"agent_id": agent["id"]}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let thread_id = thread["id"].as_str().unwrap().to_string();
    // 服务端离线阈值为 5 秒，给并行 CI 的调度抖动留出余量。先等真实 Hello 把 Worker 登记为 online，
    // 再等数据库中的 last_seen_at 被实际心跳推进到登记观测值 7 秒之后且状态仍为 online。
    // 若没有发送心跳，后台离线扫描会在 5 秒后把它标成 offline，且 last_seen_at 不会前进。
    let initially_online =
        wait_for_single_worker(&server, "online", None, "首次配对上线", &first_log).await;
    let registered_seen = initially_online["last_seen_at"]
        .as_i64()
        .expect("在线的 Worker 应有 last_seen_at");
    let first_live = wait_for_single_worker(
        &server,
        "online",
        Some(registered_seen + 7_000),
        "首次配对后跨过离线阈值仍持续心跳",
        &first_log,
    )
    .await;
    assert!(
        first_live["last_seen_at"].as_i64().unwrap() >= registered_seen + 7_000,
        "心跳必须实际推进 last_seen_at：{first_live}"
    );
    let sent = client
        .post(format!("{}/threads/{thread_id}/messages", server.base))
        .json(&json!({"content": "/tool local_echo still-online"}))
        .send()
        .await
        .unwrap();
    assert_eq!(sent.status(), StatusCode::OK, "{}", server.logs());
    let messages = wait_for_message_detail(
        &server,
        &thread_id,
        "still-online",
        Some(&first_log),
        Duration::from_secs(20),
    )
    .await;
    assert!(messages.to_string().contains("still-online"));
    assert!(
        credential_file.is_file(),
        "首次配对后应写入 Worker 凭据文件\n{}",
        server.logs()
    );
    let online_before_drop = wait_for_single_worker(
        &server,
        "online",
        None,
        "首个 Worker 完成工具后仍在线",
        &first_log,
    )
    .await;
    let last_seen_before_drop = online_before_drop["last_seen_at"]
        .as_i64()
        .expect("断线前 Worker 应有 last_seen_at");
    drop(first);
    // kill+wait 只保证本地进程退出；由服务端断线收口后的 offline 状态确认旧会话已经结束。
    let offline = wait_for_single_worker(
        &server,
        "offline",
        Some(last_seen_before_drop),
        "首个 Worker 终止后的离线收口",
        &first_log,
    )
    .await;
    let offline_seen = offline["last_seen_at"]
        .as_i64()
        .expect("离线 Worker 应保留 last_seen_at");
    let second_log = root.join("second.log");
    let _second = spawn_worker(
        &[
            "--brain",
            addr.trim(),
            "--root",
            root_arg,
            "--credential-file",
            credential_arg,
            "--heartbeat-interval-ms",
            "200",
        ],
        &second_log,
    );
    // 先等离线记录被新 Hello 改回 online，再等 last_seen_at 继续前进：后者只能来自重连后的新心跳。
    let reconnected = wait_for_single_worker(
        &server,
        "online",
        Some(offline_seen),
        "凭据重连后重新上线",
        &second_log,
    )
    .await;
    let reconnect_seen = reconnected["last_seen_at"]
        .as_i64()
        .expect("重连 Worker 应有 last_seen_at");
    let reconnected_live = wait_for_single_worker(
        &server,
        "online",
        Some(reconnect_seen + 1),
        "凭据重连后收到新的心跳",
        &second_log,
    )
    .await;
    assert!(
        reconnected_live["last_seen_at"].as_i64().unwrap() > reconnect_seen,
        "重连后的 last_seen_at 应实际推进：{reconnected_live}"
    );
    let sent = client
        .post(format!("{}/threads/{thread_id}/messages", server.base))
        .json(&json!({"content": "/tool local_echo reconnected-ok"}))
        .send()
        .await
        .unwrap();
    assert_eq!(sent.status(), StatusCode::OK, "{}", server.logs());
    let messages = wait_for_message_detail(
        &server,
        &thread_id,
        "reconnected-ok",
        Some(&second_log),
        Duration::from_secs(20),
    )
    .await;
    assert!(messages.to_string().contains("reconnected-ok"));
}

#[tokio::test]
#[cfg_attr(not(unix), ignore = "需要 Linux shell 与无头浏览器")]
async fn local_worker_reads_files_runs_shell_and_opens_a_page() {
    let root = std::env::temp_dir().join(format!("pa-worker-root-{}", new_id()));
    fs::create_dir_all(&root).unwrap();
    fs::write(root.join("note.txt"), "hello-file").unwrap();
    let addr_path = root.join("addr");
    let server = Server::spawn_configured(
        0,
        false,
        &[("PA_WORKER_ADDR_FILE", addr_path.to_str().unwrap())],
    );
    server.wait_until_ready().await;
    let client = http_client();
    let paired = client
        .post(format!("{}/worker-pairings", server.base))
        .json(&json!({"name": "tools"}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let addr = fs::read_to_string(&addr_path).unwrap();
    let worker_log = root.join("worker.log");
    let _worker = spawn_worker(
        &[
            "--brain",
            addr.trim(),
            "--pairing",
            paired["code"].as_str().unwrap(),
            "--root",
            root.to_str().unwrap(),
            "--shell-allow",
            "echo",
            "--allow-loopback",
            "--browser-bin",
            browser_bin(),
        ],
        &worker_log,
    );
    let agent = client
        .post(format!("{}/agents", server.base))
        .json(&json!({"name": "本机", "system_prompt": "只根据用户消息回答。"}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let thread = client
        .post(format!("{}/threads", server.base))
        .json(&json!({"agent_id": agent["id"]}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let thread_id = thread["id"].as_str().unwrap().to_string();
    let sent = client
        .post(format!("{}/threads/{thread_id}/messages", server.base))
        .json(&json!({"content": "/tool local_fs read note.txt"}))
        .send()
        .await
        .unwrap();
    assert_eq!(sent.status(), StatusCode::OK, "{}", server.logs());
    wait_for_message(&server, &thread_id, "hello-file").await;
    wait_until_thread_idle(&server, &thread_id).await;
    let db = open_db(&server.db_path()).await;
    let artifact: Option<(String, String)> =
        sqlx::query_as("SELECT filename, content_hash FROM artifacts LIMIT 1")
            .fetch_optional(db.read_pool())
            .await
            .unwrap();
    let (filename, hash) = artifact.expect("文件读取应上传产物");
    assert_eq!(filename, "read.txt");
    let stored = fs::read(server.dir.join("artifacts").join(&hash[..2]).join(&hash)).unwrap();
    assert_eq!(stored, b"hello-file");

    let shell = client
        .post(format!("{}/threads/{thread_id}/messages", server.base))
        .json(&json!({"content": "/tool local_shell echo hello-shell"}))
        .send()
        .await
        .unwrap();
    assert_eq!(shell.status(), StatusCode::OK, "{}", server.logs());
    approve_pending(&server).await;
    wait_for_message(&server, &thread_id, "hello-shell").await;
    wait_until_thread_idle(&server, &thread_id).await;

    let page = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let page_port = page.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in page.incoming() {
            let Ok(mut stream) = stream else { continue };
            // 每个连接单独处理。Chrome 会先开一个不发请求的连接，堵在那一个读上就没有页面了。
            std::thread::spawn(move || {
                let _ = stream.set_read_timeout(Some(Duration::from_millis(300)));
                let mut request = [0_u8; 4096];
                let _ = std::io::Read::read(&mut stream, &mut request);
                let body = "<html><body>page-marker</body></html>";
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = std::io::Write::write_all(&mut stream, response.as_bytes());
            });
        }
    });
    let browse = client
        .post(format!("{}/threads/{thread_id}/messages", server.base))
        .json(&json!({
            "content": format!("/tool local_browser http://127.0.0.1:{page_port}/")
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(browse.status(), StatusCode::OK, "{}", server.logs());
    approve_pending(&server).await;
    wait_for_message_detail(
        &server,
        &thread_id,
        "page-marker",
        Some(&worker_log),
        Duration::from_secs(40),
    )
    .await;
}

#[test]
#[cfg_attr(not(unix), ignore = "install.sh 测试需要 sh")]
fn install_script_upgrades_the_binary_without_replacing_data() {
    let root = std::env::temp_dir().join(format!("pa-install-{}", new_id()));
    fs::create_dir_all(&root).unwrap();
    let prefix = root.join("prefix");
    let binary_v1 = root.join("bin-v1");
    let binary_v2 = root.join("bin-v2");
    fs::write(&binary_v1, b"binary-v1").unwrap();
    fs::write(&binary_v2, b"binary-v2").unwrap();
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../deploy/install.sh");
    let install = Command::new("sh")
        .arg(&script)
        .env("PREFIX", &prefix)
        .env("BINARY", &binary_v1)
        .output()
        .unwrap();
    assert!(
        install.status.success(),
        "{}",
        String::from_utf8_lossy(&install.stderr)
    );
    let config = prefix.join("etc/personal-agent/config.toml");
    let database = prefix.join("var/lib/personal-agent/agent.db");
    let marker = prefix.join("var/lib/personal-agent/artifacts/keep.txt");
    fs::write(&config, "custom-config").unwrap();
    fs::write(&database, b"db-marker").unwrap();
    fs::write(&marker, b"keep-artifact").unwrap();
    let upgrade = Command::new("sh")
        .arg(&script)
        .arg("--upgrade")
        .env("PREFIX", &prefix)
        .env("BINARY", &binary_v2)
        .output()
        .unwrap();
    assert!(
        upgrade.status.success(),
        "{}",
        String::from_utf8_lossy(&upgrade.stderr)
    );
    assert_eq!(fs::read_to_string(&config).unwrap(), "custom-config");
    assert_eq!(fs::read(&database).unwrap(), b"db-marker");
    assert_eq!(fs::read(&marker).unwrap(), b"keep-artifact");
    assert_eq!(
        fs::read(prefix.join("opt/personal-agent/personal-agent")).unwrap(),
        b"binary-v2"
    );
    let _ = fs::remove_dir_all(root);
}

#[tokio::test]
async fn backup_and_restore_commands_keep_the_agent_and_artifact() {
    let dir = std::env::temp_dir().join(format!("pa-e2e-backup-{}", new_id()));
    fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("agent.db");
    let artifacts = dir.join("artifacts");
    fs::create_dir_all(&artifacts).unwrap();
    let config_path = dir.join("config.toml");
    let port = free_port();
    fs::write(
        &config_path,
        format!(
            r#"
[server]
bind = "127.0.0.1:{port}"

[database]
path = "{db}"
journal_mode = "WAL"
synchronous = "FULL"

[logging]
level = "error"
json = false

[model]
provider = "mock"

[agent]
seed_router = false

[artifacts]
root = "{artifacts}"

[worker]
grpc_bind = "127.0.0.1:0"
"#,
            db = toml_escape(&db_path.display().to_string()),
            artifacts = toml_escape(&artifacts.display().to_string())
        ),
    )
    .unwrap();
    let mut child = Command::new(bin_path())
        .env("PA_CONFIG", &config_path)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let client = http_client();
    let base = format!("http://127.0.0.1:{port}/api/v1");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if client.get(format!("{base}/health")).send().await.is_ok() {
            break;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("备份测试里的进程没有启动");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let created = client
        .post(format!("{base}/agents"))
        .json(&json!({
            "name": "备份甲",
            "system_prompt": "只回答用户。",
            "agent_type": "specialist"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    fs::write(artifacts.join("marker.txt"), b"artifact-marker").unwrap();
    let _ = child.kill();
    let _ = child.wait();
    let backup = dir.join("backup");
    let backed = Command::new(bin_path())
        .arg("backup")
        .arg("--dest")
        .arg(&backup)
        .env("PA_CONFIG", &config_path)
        .output()
        .unwrap();
    assert!(
        backed.status.success(),
        "{}{}",
        String::from_utf8_lossy(&backed.stdout),
        String::from_utf8_lossy(&backed.stderr)
    );
    let _ = fs::remove_file(&db_path);
    let _ = fs::remove_file(format!("{}-wal", db_path.display()));
    let _ = fs::remove_file(format!("{}-shm", db_path.display()));
    let _ = fs::remove_dir_all(&artifacts);
    let restored = Command::new(bin_path())
        .arg("restore")
        .arg("--from")
        .arg(&backup)
        .env("PA_CONFIG", &config_path)
        .output()
        .unwrap();
    assert!(
        restored.status.success(),
        "{}{}",
        String::from_utf8_lossy(&restored.stdout),
        String::from_utf8_lossy(&restored.stderr)
    );
    assert_eq!(
        fs::read(artifacts.join("marker.txt")).unwrap(),
        b"artifact-marker"
    );
    let mut restarted = Command::new(bin_path())
        .env("PA_CONFIG", &config_path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if client.get(format!("{base}/health")).send().await.is_ok() {
            break;
        }
        if Instant::now() > deadline {
            let _ = restarted.kill();
            panic!("恢复后的进程没有启动");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let agents = client
        .get(format!("{base}/agents"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert!(agents
        .as_array()
        .unwrap()
        .iter()
        .any(|agent| agent["name"] == "备份甲"));
    let _ = restarted.kill();
    let _ = restarted.wait();
    let _ = fs::remove_dir_all(dir);
}
