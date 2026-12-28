use std::fs::{self, OpenOptions};
use std::path::Path;
use std::process::{Command, Output};
use std::time::{Duration, SystemTime};

use personal_agent_engine::{
    ContentPart, Engine, EngineOptions, EntryStatus, MaintenanceLease, MessageDraft, MessageEntry,
    MessageRole, ObjectStore,
};
use serde_json::Value;

fn run(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_personal-agent"))
        .current_dir(root)
        .args(args)
        .output()
        .expect("spawn personal-agent maintenance command")
}

fn ok_json(output: &Output) -> Value {
    assert!(
        output.status.success(),
        "command failed: status={:?} stdout={} stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let value: Value =
        serde_json::from_slice(&output.stdout).expect("stdout must be one JSON document");
    assert!(value["command"].as_str().unwrap().starts_with("v2-"));
    value
}

fn failed(output: &Output, needle: &str) {
    assert!(
        !output.status.success(),
        "command unexpectedly succeeded: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(needle),
        "stderr {stderr:?} should contain {needle:?}"
    );
}

async fn open(path: &Path) -> Engine {
    Engine::open(EngineOptions::new(path)).await.unwrap()
}

fn set_age(path: &Path, age: Duration) {
    let file = OpenOptions::new().write(true).open(path).unwrap();
    file.set_times(fs::FileTimes::new().set_modified(SystemTime::now() - age))
        .unwrap();
}

/// Test-owned object storage over the persisted directory. This is the public
/// lower-level store, not an Engine storage handle and not gated by its writes.
fn fixture_objects(engine: &Engine) -> ObjectStore {
    ObjectStore::open(engine.data_dir().join("objects")).unwrap()
}

async fn seed_artifact_thread(engine: &Engine, label: &str) -> (String, String, Vec<MessageEntry>) {
    let agent_name = format!("ops-agent-{label}");
    let purpose = format!("ops-{label}");
    let agent = engine.create_agent(&agent_name).await.unwrap();
    let thread = engine
        .create_thread(&agent.id, Some(&purpose))
        .await
        .unwrap();
    let leaf = fixture_objects(engine)
        .put(format!("object bytes for {label}").as_bytes())
        .unwrap();
    let draft = MessageDraft {
        id: None,
        run_id: None,
        role: MessageRole::Assistant,
        message_type: "artifact".into(),
        source_type: "ops-test".into(),
        source_id: None,
        status: EntryStatus::Complete,
        content: vec![ContentPart::ArtifactRef {
            artifact_id: format!("artifact-{label}"),
            sha256: Some(leaf.sha256.clone()),
            bytes: Some(leaf.bytes),
        }],
        metadata: None,
    };
    engine.append_message(&thread.id, draft).await.unwrap();
    engine
        .submit_user_message(&thread.id, format!("message for {label}"))
        .await
        .unwrap();
    let messages = engine.read_thread_messages(&thread.id).await.unwrap();
    assert_eq!(messages.len(), 2);
    (thread.id, leaf.sha256, messages)
}

#[tokio::test]
async fn backup_verify_restore_round_trip_through_main_binary() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open(&data).await;
    let (thread_id, leaf_sha, messages) = seed_artifact_thread(&engine, "round-trip").await;
    drop(engine);

    let output = run(
        root.path(),
        &[
            "v2-backup",
            "--data-dir",
            "data",
            "--dest",
            "backup-a",
            "--json",
        ],
    );
    let backup = ok_json(&output);
    assert_eq!(backup["command"], "v2-backup");
    assert_eq!(backup["offline_only"], true);
    assert_eq!(backup["maintenance_lease"], "exclusive");
    assert_eq!(backup["report"]["manifest"]["format_version"], 1);
    let manifest = &backup["report"]["manifest"];
    let files = manifest["files"].as_array().unwrap();
    assert!(files.iter().any(|f| f["path"] == "agent.db"));
    assert!(files
        .iter()
        .any(|f| f["path"] == format!("threads/{thread_id}.jsonl")));
    assert!(files
        .iter()
        .any(|f| f["path"].as_str().unwrap().starts_with("objects/")));
    assert_eq!(
        manifest["database_sha256"],
        files.iter().find(|f| f["path"] == "agent.db").unwrap()["sha256"]
    );
    assert!(root.path().join("backup-a/manifest.json").is_file());

    let verify = ok_json(&run(
        root.path(),
        &["v2-verify", "--backup", "backup-a", "--json"],
    ));
    assert_eq!(verify["command"], "v2-verify");
    assert_eq!(verify["manifest"], *manifest);
    let human_verify = run(root.path(), &["v2-verify", "--backup", "backup-a"]);
    assert!(human_verify.status.success());
    assert!(String::from_utf8_lossy(&human_verify.stdout).contains("校验通过"));

    let restored = ok_json(&run(
        root.path(),
        &[
            "v2-restore",
            "--backup",
            "backup-a",
            "--dest",
            "restored-a",
            "--json",
        ],
    ));
    assert_eq!(restored["command"], "v2-restore");
    assert_eq!(restored["offline_only"], true);
    assert_eq!(restored["maintenance_lease"], "exclusive");
    assert_eq!(restored["report"]["manifest"], *manifest);
    let restored_path = fs::canonicalize(root.path().join("restored-a")).unwrap();
    assert_eq!(
        restored["report"]["destination"],
        restored_path.to_string_lossy().as_ref()
    );

    let reopened = open(&root.path().join("restored-a")).await;
    assert_eq!(
        reopened.read_thread_messages(&thread_id).await.unwrap(),
        messages
    );
    assert_eq!(
        fixture_objects(&reopened).get(&leaf_sha).unwrap(),
        b"object bytes for round-trip"
    );

    // Human output carries the important offline-writer warning.
    let human_backup = run(
        root.path(),
        &["v2-backup", "--data-dir", "data", "--dest", "backup-b"],
    );
    assert!(human_backup.status.success());
    let text = String::from_utf8_lossy(&human_backup.stdout);
    assert!(text.contains("V2 备份完成"));
    assert!(text.contains("离线操作"));
    assert!(text.contains("独占维护租约"));
    assert!(text.contains("仍须先停止"));

    // Restore never overwrites the restored store and leaves its marker intact.
    fs::write(
        root.path().join("restored-a/operator-marker.txt"),
        b"keep me",
    )
    .unwrap();
    let refused = run(
        root.path(),
        &["v2-restore", "--backup", "backup-a", "--dest", "restored-a"],
    );
    failed(&refused, "恢复");
    assert_eq!(
        fs::read(root.path().join("restored-a/operator-marker.txt")).unwrap(),
        b"keep me"
    );
}

#[tokio::test]
async fn gc_dry_run_reports_then_deletes_only_old_unreachable_objects() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open(&data).await;
    let objects = fixture_objects(&engine);
    let leaf = objects.put(b"reachable leaf bytes").unwrap();
    let agent = engine.create_agent("ops-gc-agent").await.unwrap();
    let thread = engine.create_thread(&agent.id, None).await.unwrap();
    let draft = MessageDraft {
        id: None,
        run_id: None,
        role: MessageRole::Assistant,
        message_type: "artifact".into(),
        source_type: "ops-gc".into(),
        source_id: None,
        status: EntryStatus::Complete,
        content: vec![ContentPart::ArtifactRef {
            artifact_id: "gc-root".into(),
            sha256: Some(leaf.sha256.clone()),
            bytes: Some(leaf.bytes),
        }],
        metadata: None,
    };
    engine.append_message(&thread.id, draft).await.unwrap();
    let orphan_old = objects.put(b"old orphan bytes").unwrap();
    let extra_old = objects.put(b"caller-root old bytes").unwrap();
    let orphan_recent = objects.put(b"recent orphan bytes").unwrap();
    let old = Duration::from_secs(7200);
    let orphan_path = objects.path_for(&orphan_old.sha256).unwrap();
    let extra_path = objects.path_for(&extra_old.sha256).unwrap();
    let recent_path = objects.path_for(&orphan_recent.sha256).unwrap();
    let leaf_path = objects.path_for(&leaf.sha256).unwrap();
    set_age(&orphan_path, old);
    set_age(&extra_path, old);
    set_age(&leaf_path, old);
    let mut all = [
        (leaf.sha256.clone(), leaf.bytes),
        (orphan_old.sha256.clone(), orphan_old.bytes),
        (extra_old.sha256.clone(), extra_old.bytes),
        (orphan_recent.sha256.clone(), orphan_recent.bytes),
    ];
    all.sort();
    drop(engine);

    let extra_hex = extra_old.sha256.clone();
    let dry = ok_json(&run(
        root.path(),
        &[
            "v2-gc",
            "--data-dir",
            "data",
            "--grace-ms",
            "3600000",
            "--dry-run",
            "--json",
        ],
    ));
    assert_eq!(dry["command"], "v2-gc");
    assert_eq!(dry["offline_only"], true);
    assert_eq!(dry["maintenance_lease"], "exclusive");
    let report = &dry["report"];
    assert_eq!(report["dry_run"], true);
    assert_eq!(report["grace_ms"], 3600000);
    assert_eq!(report["extra_roots"], 0);
    assert_eq!(report["scanned_objects"], 4);
    assert_eq!(report["reachable_objects"], 1);
    assert_eq!(report["retained_recent_objects"], 1);
    // Without an extra root both aged orphans are deletable; the recent orphan is not.
    assert_eq!(
        report["reclaimed_bytes"],
        orphan_old.bytes + extra_old.bytes
    );
    let deleted = report["deleted_objects"].as_array().unwrap();
    assert_eq!(deleted.len(), 2);
    for (object, expected_bytes) in [
        (&orphan_old, orphan_old.bytes),
        (&extra_old, extra_old.bytes),
    ] {
        let item = deleted
            .iter()
            .find(|item| item["sha256"] == object.sha256.as_str())
            .expect("both old unreachable objects are listed");
        assert_eq!(item["bytes"], expected_bytes);
        assert!(item["modified_ms"].as_i64().is_some());
    }
    assert!(orphan_path.is_file(), "dry run must not delete objects");
    assert!(
        extra_path.is_file(),
        "dry run must not delete extra-root candidates"
    );

    // The caller-provided root protects the old extra object; the recent orphan stays in grace.
    let real = ok_json(&run(
        root.path(),
        &[
            "v2-gc",
            "--data-dir",
            "data",
            "--grace-ms",
            "3600000",
            "--extra-root",
            &extra_hex,
            "--json",
        ],
    ));
    let report = &real["report"];
    assert_eq!(report["dry_run"], false);
    assert_eq!(report["extra_roots"], 1);
    assert_eq!(report["scanned_objects"], 4);
    assert_eq!(report["reachable_objects"], 2);
    assert_eq!(report["retained_recent_objects"], 1);
    assert_eq!(report["reclaimed_bytes"], orphan_old.bytes);
    assert_eq!(report["deleted_objects"].as_array().unwrap().len(), 1);
    assert_eq!(
        report["deleted_objects"][0]["sha256"],
        orphan_old.sha256.as_str()
    );
    assert!(
        !orphan_path.exists(),
        "real GC removes the old unreachable object"
    );
    assert!(extra_path.is_file(), "explicit extra root is retained");
    assert!(recent_path.is_file(), "recent orphan is retained by grace");
    assert!(
        leaf_path.is_file(),
        "referenced ArtifactRef leaf is retained"
    );

    let remaining: Vec<String> = all
        .iter()
        .map(|(sha, _)| sha.clone())
        .filter(|sha| sha != &orphan_old.sha256)
        .collect();
    assert_eq!(remaining.len(), 3);

    // A human-readable pass has no pending deletions and still warns about offline-only safety.
    let human = run(
        root.path(),
        &[
            "v2-gc",
            "--data-dir",
            "data",
            "--grace-ms",
            "3600000",
            "--extra-root",
            &extra_hex,
        ],
    );
    assert!(
        human.status.success(),
        "{}",
        String::from_utf8_lossy(&human.stderr)
    );
    let text = String::from_utf8_lossy(&human.stdout);
    assert!(text.contains("V2 对象 GC 完成"));
    assert!(text.contains("deleted=0"));
    assert!(text.contains("离线操作"));
}

#[tokio::test]
async fn maintenance_cli_rejects_bad_arguments_and_damaged_backup() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open(&data).await;
    let _ = seed_artifact_thread(&engine, "damaged").await;
    drop(engine);

    let help = run(root.path(), &["v2-backup", "--help"]);
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("用法: personal-agent v2-backup"));

    failed(
        &run(root.path(), &["v2-backup", "--data-dir", "data"]),
        "缺少必选项 --dest",
    );
    failed(
        &run(
            root.path(),
            &["v2-backup", "--data-dir", "data", "--dest", "--json"],
        ),
        "缺少值",
    );
    failed(&run(root.path(), &["v2-backup", "--unknown"]), "未知选项");
    failed(&run(root.path(), &["v2-gc", "positional"]), "位置参数");
    failed(
        &run(
            root.path(),
            &["v2-gc", "--data-dir", "data", "--grace-ms", "soon"],
        ),
        "非负整数",
    );

    let backup = ok_json(&run(
        root.path(),
        &[
            "v2-backup",
            "--data-dir",
            "data",
            "--dest",
            "good",
            "--json",
        ],
    ));
    assert_eq!(backup["command"], "v2-backup");
    // Flip one byte in the manifest-protected database: verification must fail without trusting it.
    let db_path = root.path().join("good/agent.db");
    let mut bytes = fs::read(&db_path).unwrap();
    let len = bytes.len();
    bytes[len - 1] ^= 0x5a;
    fs::write(&db_path, bytes).unwrap();
    let verify = run(root.path(), &["v2-verify", "--backup", "good", "--json"]);
    assert!(!verify.status.success());
    assert!(!String::from_utf8_lossy(&verify.stderr).is_empty());
    assert!(
        verify.stdout.is_empty(),
        "damaged backup must not print a success document"
    );
}
#[tokio::test]
async fn mutating_cli_commands_fail_fast_when_exclusive_lease_is_held() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open(&data).await;
    let _ = seed_artifact_thread(&engine, "lease-contention").await;
    drop(engine);

    // A held exclusive lease (as held by the main PA_RUNTIME=v2 process) must
    // stop backup and GC before they open SQLite or touch objects.
    let source_lease = MaintenanceLease::try_exclusive(&data).unwrap();
    let blocked_backup = run(
        root.path(),
        &[
            "v2-backup",
            "--data-dir",
            "data",
            "--dest",
            "blocked-backup",
            "--json",
        ],
    );
    failed(&blocked_backup, "独占维护租约");
    assert!(
        blocked_backup.stdout.is_empty(),
        "contention must not emit a success JSON document"
    );
    assert!(!root.path().join("blocked-backup").exists());

    let blocked_gc = run(
        root.path(),
        &["v2-gc", "--data-dir", "data", "--dry-run", "--json"],
    );
    failed(&blocked_gc, "独占维护租约");
    assert!(blocked_gc.stdout.is_empty());
    drop(source_lease);

    let backup = ok_json(&run(
        root.path(),
        &[
            "v2-backup",
            "--data-dir",
            "data",
            "--dest",
            "backup-a",
            "--json",
        ],
    ));
    assert_eq!(backup["maintenance_lease"], "exclusive");

    // Restore locks its destination, not just the source backup.
    let restore_dest = root.path().join("restore-a");
    let dest_lease = MaintenanceLease::try_exclusive(&restore_dest).unwrap();
    let blocked_restore = run(
        root.path(),
        &[
            "v2-restore",
            "--backup",
            "backup-a",
            "--dest",
            "restore-a",
            "--json",
        ],
    );
    failed(&blocked_restore, "独占维护租约");
    assert!(blocked_restore.stdout.is_empty());
    assert!(
        !restore_dest.exists(),
        "contended restore must not publish or fill its destination"
    );
    drop(dest_lease);

    let restored = ok_json(&run(
        root.path(),
        &[
            "v2-restore",
            "--backup",
            "backup-a",
            "--dest",
            "restore-a",
            "--json",
        ],
    ));
    assert_eq!(restored["maintenance_lease"], "exclusive");
    assert!(restore_dest.join("agent.db").is_file());
}
