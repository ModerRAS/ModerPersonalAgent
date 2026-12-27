//! The default binary remains V1; `PA_RUNTIME=v2` dispatches to the standalone
//! V2 HTTP service before any V1 config/database is opened.

use std::process::Command;

fn binary() -> Command {
    Command::new(env!("CARGO_BIN_EXE_personal-agent"))
}

#[test]
fn version_flag_still_works_regardless_of_runtime_selector() {
    let output = binary()
        .arg("--version")
        .env("PA_RUNTIME", "v3")
        .output()
        .expect("spawn personal-agent");
    assert!(output.status.success(), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stdout).starts_with("personal-agent "));
}

#[test]
fn unknown_runtime_is_rejected_without_starting_v1_or_v2() {
    let output = binary()
        .env("PA_RUNTIME", "v3")
        .env_remove("PA_CONFIG")
        .output()
        .expect("spawn personal-agent");
    assert!(!output.status.success());
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(text.contains("不支持的 PA_RUNTIME"), "{text}");
}

#[test]
fn v2_runtime_dispatches_to_v2_service_before_v1_config_or_database() {
    let output = binary()
        .env("PA_RUNTIME", "v2")
        .env_remove("PA_V2_DATA_DIR")
        .env_remove("PA_CONFIG")
        .output()
        .expect("spawn personal-agent");
    assert!(!output.status.success());
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        text.contains("PA_V2_DATA_DIR"),
        "expected V2 service error, got: {text}"
    );
}

#[test]
fn v2_runtime_rejects_v1_only_operational_subcommands() {
    let output = binary()
        .args(["--check-config"])
        .env("PA_RUNTIME", "v2")
        .env_remove("PA_CONFIG")
        .output()
        .expect("spawn personal-agent");
    assert!(!output.status.success());
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(text.contains("PA_RUNTIME=v2 暂不支持"), "{text}");
}

/// Guard that always kills and reaps the child process on panic/early return.
struct ChildGuard(std::process::Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn main_binary_serves_real_v2_http_when_pa_runtime_is_v2() {
    let data = tempfile::tempdir().expect("tempdir");
    let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let mut command = binary();
    let child = command
        .env("PA_RUNTIME", "v2")
        .env("PA_V2_DATA_DIR", data.path())
        .env("PA_V2_BIND", addr.to_string())
        .env("PA_V2_MODEL", "main-entry-test-model")
        .env("PA_V2_BASE_URL", "http://127.0.0.1:9/v1")
        .env("PA_V2_API", "openai-completions")
        .env("PA_V2_API_KEY_ENV", "PA_V2_MAIN_TEST_KEY")
        .env("PA_V2_MAIN_TEST_KEY", "test-only-key")
        .env_remove("PA_V2_API_TOKEN")
        .env_remove("PA_CONFIG")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn personal-agent");
    let mut guard = ChildGuard(child);
    let client = reqwest::Client::new();
    let base = format!("http://{addr}");
    let mut healthy = false;
    for _ in 0..200 {
        if let Ok(Some(_)) = guard.0.try_wait() {
            break;
        }
        if let Ok(response) = client.get(format!("{base}/healthz")).send().await {
            if response.status().is_success() {
                let body: serde_json::Value = response.json().await.expect("health JSON");
                assert_eq!(body["runtime"], "v2");
                healthy = true;
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    if !healthy {
        let _ = guard.0.kill();
        let _ = guard.0.wait();
        let mut stderr = String::new();
        if let Some(mut pipe) = guard.0.stderr.take() {
            use std::io::Read;
            let _ = pipe.read_to_string(&mut stderr);
        }
        panic!("V2 service did not become healthy on {base}: {stderr}");
    }
    let agent: serde_json::Value = client
        .post(format!("{base}/v2/agents"))
        .json(&serde_json::json!({"name": "main-entry-agent"}))
        .send()
        .await
        .expect("create agent")
        .error_for_status()
        .expect("agent 201")
        .json()
        .await
        .expect("agent JSON");
    let agent_id = agent["id"].as_str().expect("agent id");
    let thread = client
        .post(format!("{base}/v2/threads"))
        .json(&serde_json::json!({"owner_agent_id": agent_id}))
        .send()
        .await
        .expect("create thread");
    assert_eq!(thread.status().as_u16(), 201);
    let thread: serde_json::Value = thread.json().await.expect("thread JSON");
    let thread_id = thread["id"].as_str().expect("thread id");
    let fetched = client
        .get(format!("{base}/v2/threads/{thread_id}"))
        .send()
        .await
        .expect("get thread");
    assert_eq!(fetched.status().as_u16(), 200);
    // The child stays alive until the guard drops it; without PA_RUNTIME the
    // same main binary keeps running frozen V1 as covered by the other tests.
}
#[tokio::test]
async fn main_v2_runtime_holds_exclusive_maintenance_lease_until_exit() {
    use personal_agent_engine::{EngineError, MaintenanceLease};

    let parent = tempfile::tempdir().expect("tempdir");
    let data_dir = parent.path().join("runtime-data");
    let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let child = binary()
        .env("PA_RUNTIME", "v2")
        .env("PA_V2_DATA_DIR", &data_dir)
        .env("PA_V2_BIND", addr.to_string())
        .env("PA_V2_MODEL", "main-entry-lease-model")
        .env("PA_V2_BASE_URL", "http://127.0.0.1:9/v1")
        .env("PA_V2_API", "openai-completions")
        .env("PA_V2_API_KEY_ENV", "PA_V2_MAIN_TEST_KEY")
        .env("PA_V2_MAIN_TEST_KEY", "test-only-key")
        .env_remove("PA_V2_API_TOKEN")
        .env_remove("PA_CONFIG")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn personal-agent");
    let mut guard = ChildGuard(child);
    let client = reqwest::Client::new();
    let base = format!("http://{addr}");
    let mut healthy = false;
    for _ in 0..200 {
        if let Ok(Some(_)) = guard.0.try_wait() {
            break;
        }
        if let Ok(response) = client.get(format!("{base}/healthz")).send().await {
            if response.status().is_success() {
                healthy = true;
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    if !healthy {
        let _ = guard.0.kill();
        let _ = guard.0.wait();
        let mut stderr = String::new();
        if let Some(mut pipe) = guard.0.stderr.take() {
            use std::io::Read;
            let _ = pipe.read_to_string(&mut stderr);
        }
        panic!("V2 service did not become healthy on {base}: {stderr}");
    }

    // The live main process owns the exclusive data-directory lease.
    for error in [
        MaintenanceLease::try_exclusive(&data_dir)
            .expect_err("runtime must block second exclusive lease"),
        MaintenanceLease::try_shared(&data_dir).expect_err("runtime must block shared read lease"),
    ] {
        assert!(
            matches!(error, EngineError::Conflict(_)),
            "unexpected lease error: {error:?}"
        );
        let text = error.to_string();
        assert!(text.contains("maintenance lease"), "{text}");
        assert!(text.contains(".runtime-data.maintenance.lock"), "{text}");
    }

    // The operator CLI uses the same OS lease and refuses before emitting JSON
    // or creating a backup while the real runtime process is alive.
    let backup_out = binary()
        .current_dir(parent.path())
        .args([
            "v2-backup",
            "--data-dir",
            "runtime-data",
            "--dest",
            "blocked-backup",
            "--json",
        ])
        .env_remove("PA_RUNTIME")
        .env_remove("PA_CONFIG")
        .output()
        .expect("run v2-backup against live runtime");
    assert!(!backup_out.status.success());
    assert!(backup_out.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&backup_out.stderr);
    assert!(stderr.contains("独占维护租约"), "{stderr}");
    assert!(!parent.path().join("blocked-backup").exists());

    // Killing the runtime (without graceful hooks) releases the OS lock; the
    // stale sibling lock file on disk must not keep the store blocked.
    drop(guard);
    let mut acquired = None;
    for _ in 0..100 {
        match MaintenanceLease::try_exclusive(&data_dir) {
            Ok(lease) => {
                acquired = Some(lease);
                break;
            }
            Err(EngineError::Conflict(_)) => {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            Err(other) => panic!("unexpected lease error after runtime exit: {other:?}"),
        }
    }
    let lease = acquired.expect("OS must release the runtime lease after the child exits");
    assert!(
        lease.path().is_file(),
        "stale lock file remains but is unlocked"
    );
}
