use std::fs::{self, OpenOptions};
use std::path::Path;
use std::time::{Duration, SystemTime};

mod common;
use common::TestStorage;

use personal_agent_engine::ContentPart;
use personal_agent_engine::{
    backup_engine, collect_garbage, restore_backup, verify_backup, Engine, EngineError,
    EntryStatus, GcOptions, MessageDraft, MessageEntry, MessageRole, OBJECT_GRAPH_SCHEMA,
};
use serde_json::json;

async fn open_at(path: &Path) -> Engine {
    Engine::open(personal_agent_engine::EngineOptions::new(path))
        .await
        .unwrap()
}

async fn make_thread(engine: &Engine) -> String {
    let agent = engine.create_agent("维护测试 Agent").await.unwrap();
    engine.create_thread(&agent.id, None).await.unwrap().id
}

async fn append_artifact(
    engine: &Engine,
    thread_id: &str,
    sha256: &str,
    bytes: u64,
) -> MessageEntry {
    let draft = MessageDraft {
        id: None,
        run_id: None,
        role: MessageRole::Assistant,
        message_type: "artifact".into(),
        source_type: "test".into(),
        source_id: None,
        status: EntryStatus::Complete,
        content: vec![ContentPart::ArtifactRef {
            artifact_id: "artifact-1".into(),
            sha256: Some(sha256.into()),
            bytes: Some(bytes),
        }],
        metadata: None,
    };
    engine.append_message(thread_id, draft).await.unwrap()
}

fn leases(parent: &Path) -> Vec<String> {
    fs::read_dir(parent)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".tmp"))
        .collect()
}

fn set_age(path: &Path, age: Duration) {
    let file = OpenOptions::new().write(true).open(path).unwrap();
    file.set_times(fs::FileTimes::new().set_modified(SystemTime::now() - age))
        .unwrap();
}

#[tokio::test]
async fn backup_verifies_and_restores_database_threads_and_objects() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open_at(&data).await;
    let thread_id = make_thread(&engine).await;
    let submitted = engine
        .submit_user_message(&thread_id, "备份里的消息")
        .await
        .unwrap();
    let leaf = engine.test_objects().put(b"leaf bytes").unwrap();
    let root_object = engine
        .test_objects()
        .put_json(&json!({
            "object_schema": OBJECT_GRAPH_SCHEMA,
            "object_refs": [&leaf.sha256],
            "note": "容器对象"
        }))
        .unwrap();
    let artifact =
        append_artifact(&engine, &thread_id, &root_object.sha256, root_object.bytes).await;
    let before_messages = engine.read_thread_messages(&thread_id).await.unwrap();
    let root_object_bytes = engine.test_objects().get(&root_object.sha256).unwrap();
    let _ = submitted;

    let target = root.path().join("backup-a");
    let report = backup_engine(&engine, &target).await.unwrap();
    assert_eq!(report.manifest.format_version, 1);
    assert!(target.join("manifest.json").is_file());
    assert!(target.join("agent.db").is_file());
    assert!(report.manifest.files.iter().any(|f| f.path == "agent.db"));
    assert!(report
        .manifest
        .files
        .iter()
        .any(|f| f.path == format!("threads/{thread_id}.jsonl")));
    assert!(report
        .manifest
        .files
        .iter()
        .any(|f| f.path.starts_with("objects/")));
    assert_eq!(
        report.manifest.database_sha256,
        report
            .manifest
            .files
            .iter()
            .find(|f| f.path == "agent.db")
            .unwrap()
            .sha256
    );
    assert!(leases(root.path()).is_empty());
    let verified = verify_backup(&target).await.unwrap();
    assert_eq!(verified, report.manifest);

    // The backup is a stable snapshot: later source writes do not enter it.
    let later = append_artifact(&engine, &thread_id, &leaf.sha256, leaf.bytes).await;
    assert!(later.seq > artifact.seq);
    drop(engine);

    let destination = root.path().join("restored");
    let restored_report = restore_backup(&target, &destination).await.unwrap();
    assert_eq!(restored_report.manifest, report.manifest);
    let restored = open_at(&destination).await;
    assert_eq!(
        restored.read_thread_messages(&thread_id).await.unwrap(),
        before_messages
    );
    assert_eq!(
        restored.test_objects().get(&leaf.sha256).unwrap(),
        b"leaf bytes"
    );
    assert_eq!(
        restored.test_objects().get(&root_object.sha256).unwrap(),
        root_object_bytes
    );
    // The restored data directory is writable and continues from the same head.
    let next = restored
        .submit_user_message(&thread_id, "恢复之后")
        .await
        .unwrap();
    assert_eq!(next.message.seq, before_messages.last().unwrap().seq + 1);
    assert!(leases(root.path()).is_empty());
}

#[tokio::test]
async fn backup_refuses_nonempty_and_overlapping_targets() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open_at(&data).await;
    make_thread(&engine).await;
    let nonempty = root.path().join("not-empty");
    fs::create_dir(&nonempty).unwrap();
    fs::write(nonempty.join("keep.txt"), b"precious").unwrap();
    let error = backup_engine(&engine, &nonempty).await.unwrap_err();
    assert!(matches!(error, EngineError::Conflict(_)), "{error:?}");
    assert_eq!(fs::read(nonempty.join("keep.txt")).unwrap(), b"precious");
    let inside = data.join("backup-inside");
    let error = backup_engine(&engine, &inside).await.unwrap_err();
    assert!(matches!(error, EngineError::Conflict(_)), "{error:?}");
    assert!(!inside.exists());
    // An existing empty directory is accepted, while a second backup cannot overwrite it.
    let empty = root.path().join("empty-target");
    fs::create_dir(&empty).unwrap();
    backup_engine(&engine, &empty).await.unwrap();
    assert!(empty.join("manifest.json").is_file());
    let error = backup_engine(&engine, &empty).await.unwrap_err();
    assert!(matches!(error, EngineError::Conflict(_)), "{error:?}");
    assert!(leases(root.path()).is_empty());
}

#[tokio::test]
async fn backup_refuses_unfinished_staging_and_leaves_no_partial_backup() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open_at(&data).await;
    make_thread(&engine).await;
    let staged = data.join("staging").join("unfinished.part");
    fs::write(&staged, b"not committed").unwrap();
    let target = root.path().join("backup-unfinished");
    let error = backup_engine(&engine, &target).await.unwrap_err();
    assert!(matches!(error, EngineError::Conflict(_)), "{error:?}");
    assert!(!target.exists());
    assert!(leases(root.path()).is_empty());
    fs::remove_file(&staged).unwrap();
    backup_engine(&engine, &target).await.unwrap();
    assert!(target.join("manifest.json").is_file());
}

#[tokio::test]
async fn verify_rejects_tampering_extra_files_and_manifest_path_traversal() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open_at(&data).await;
    let thread_id = make_thread(&engine).await;
    engine
        .submit_user_message(&thread_id, "真实内容")
        .await
        .unwrap();
    let good = root.path().join("good");
    backup_engine(&engine, &good).await.unwrap();
    drop(engine);

    let tampered = root.path().join("tampered");
    fs::create_dir(&tampered).unwrap();
    copy_tree_for_test(&good, &tampered);
    let thread_path = tampered.join("threads").join(format!("{thread_id}.jsonl"));
    let mut bytes = fs::read(&thread_path).unwrap();
    let position = bytes
        .windows("真实".len())
        .position(|w| w == "真实".as_bytes())
        .unwrap();
    bytes[position] = b'X';
    fs::write(&thread_path, bytes).unwrap();
    let destination = root.path().join("untouched");
    let error = restore_backup(&tampered, &destination).await.unwrap_err();
    assert!(matches!(error, EngineError::Integrity(_)), "{error:?}");
    assert!(!destination.exists());
    assert!(leases(root.path()).is_empty());

    let extra = root.path().join("extra");
    copy_dir_plain(&good, &extra);
    fs::write(extra.join("threads").join("unexpected.txt"), b"extra").unwrap();
    assert!(matches!(
        verify_backup(&extra).await.unwrap_err(),
        EngineError::Integrity(_)
    ));

    let traversal = root.path().join("traversal");
    copy_dir_plain(&good, &traversal);
    let manifest_path = traversal.join("manifest.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    manifest["files"]
        .as_array_mut()
        .unwrap()
        .push(json!({"path":"../escape.txt","bytes":1,"sha256":"0".repeat(64)}));
    fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        verify_backup(&traversal).await.unwrap_err(),
        EngineError::Integrity(_)
    ));
    let outside = root.path().join("escape.txt");
    assert!(!outside.exists());
}

#[tokio::test]
async fn restore_validates_object_graph_and_jsonl_before_publish() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open_at(&data).await;
    let thread_id = make_thread(&engine).await;
    let leaf = engine.test_objects().put(b"referenced leaf").unwrap();
    let container = engine
        .test_objects()
        .put_json(&json!({"object_schema": OBJECT_GRAPH_SCHEMA, "object_refs": [leaf.sha256]}))
        .unwrap();
    append_artifact(&engine, &thread_id, &container.sha256, container.bytes).await;
    let good = root.path().join("good");
    backup_engine(&engine, &good).await.unwrap();
    drop(engine);

    // Remove a referenced object AND its manifest row: all remaining hashes are
    // valid, so only semantic preflight can detect the dangling reference.
    let missing_object = root.path().join("missing-object");
    copy_dir_plain(&good, &missing_object);
    let object_rel = format!("objects/{}/{}", &leaf.sha256[..2], leaf.sha256);
    fs::remove_file(missing_object.join(&object_rel)).unwrap();
    let manifest_path = missing_object.join("manifest.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    manifest["files"]
        .as_array_mut()
        .unwrap()
        .retain(|f| f["path"] != object_rel.as_str());
    fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    let destination = root.path().join("destination-missing");
    fs::create_dir(&destination).unwrap();
    fs::write(destination.join("marker"), b"keep me").unwrap();
    // Nonempty destination is rejected immediately, leaving it untouched.
    assert!(matches!(
        restore_backup(&missing_object, &destination)
            .await
            .unwrap_err(),
        EngineError::Conflict(_)
    ));
    assert_eq!(fs::read(destination.join("marker")).unwrap(), b"keep me");
    fs::remove_file(destination.join("marker")).unwrap();
    let error = restore_backup(&missing_object, &destination)
        .await
        .unwrap_err();
    assert!(matches!(error, EngineError::Integrity(_)), "{error:?}");
    assert!(destination.is_dir());
    assert!(fs::read_dir(&destination).unwrap().next().is_none());
    assert!(leases(root.path()).is_empty());

    // A JSONL partial tail with a correctly recomputed manifest is rejected.
    let bad_jsonl = root.path().join("bad-jsonl");
    copy_dir_plain(&good, &bad_jsonl);
    let thread_rel = format!("threads/{thread_id}.jsonl");
    let thread_path = bad_jsonl.join(&thread_rel);
    let mut bytes = fs::read(&thread_path).unwrap();
    let mut partial = bytes.clone();
    partial.extend_from_slice(b"{\"type\":\"message\"");
    let cut = bytes.len() / 2;
    bytes.truncate(cut);
    fs::write(&thread_path, &bytes).unwrap();
    let digest = hex_sha(&bytes);
    let manifest_path = bad_jsonl.join("manifest.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    for f in manifest["files"].as_array_mut().unwrap() {
        if f["path"] == thread_rel.as_str() {
            f["bytes"] = json!(bytes.len());
            f["sha256"] = json!(digest);
        }
    }
    fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    let bad_destination = root.path().join("destination-bad-jsonl");
    assert!(matches!(
        restore_backup(&bad_jsonl, &bad_destination)
            .await
            .unwrap_err(),
        EngineError::Integrity(_)
    ));
    assert!(!bad_destination.exists());
    let _ = partial;
}

#[tokio::test]
async fn gc_keeps_reachable_graph_extra_roots_and_recent_objects() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open_at(&data).await;
    let thread_id = make_thread(&engine).await;
    engine
        .submit_user_message(&thread_id, "引用对象")
        .await
        .unwrap();
    let leaf = engine.test_objects().put(b"reachable leaf").unwrap();
    let container = engine
        .test_objects()
        .put_json(&json!({"object_schema": OBJECT_GRAPH_SCHEMA, "object_refs": [leaf.sha256]}))
        .unwrap();
    append_artifact(&engine, &thread_id, &container.sha256, container.bytes).await;
    let extra = engine.test_objects().put(b"kept by caller root").unwrap();
    let orphan_old = engine.test_objects().put(b"old orphan").unwrap();
    let orphan_recent = engine.test_objects().put(b"recent orphan").unwrap();
    let old = Duration::from_secs(7_200);
    set_age(
        &engine.test_objects().path_for(&orphan_old.sha256).unwrap(),
        old,
    );
    let options = GcOptions {
        grace_ms: 3_600_000,
        dry_run: true,
    };
    let dry = collect_garbage(&engine, std::slice::from_ref(&extra.sha256), options)
        .await
        .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.scanned_objects, 5);
    assert_eq!(dry.reachable_objects, 3);
    assert_eq!(dry.retained_recent_objects, 1);
    assert_eq!(
        dry.deleted_objects
            .iter()
            .map(|o| o.sha256.as_str())
            .collect::<Vec<_>>(),
        vec![orphan_old.sha256.as_str()]
    );
    assert_eq!(dry.reclaimed_bytes, orphan_old.bytes);
    assert!(engine
        .test_objects()
        .path_for(&orphan_old.sha256)
        .unwrap()
        .exists());

    let applied = collect_garbage(
        &engine,
        std::slice::from_ref(&extra.sha256),
        GcOptions {
            dry_run: false,
            ..options
        },
    )
    .await
    .unwrap();
    assert!(!applied.dry_run);
    assert_eq!(applied.deleted_objects, dry.deleted_objects);
    assert!(!engine
        .test_objects()
        .path_for(&orphan_old.sha256)
        .unwrap()
        .exists());
    for kept in [&container, &leaf, &extra, &orphan_recent] {
        assert!(engine.test_objects().get(&kept.sha256).is_ok());
    }
    // Once the remaining orphan is older than the grace window it is collected.
    set_age(
        &engine
            .test_objects()
            .path_for(&orphan_recent.sha256)
            .unwrap(),
        old,
    );
    let final_pass = collect_garbage(
        &engine,
        std::slice::from_ref(&extra.sha256),
        GcOptions {
            dry_run: false,
            ..options
        },
    )
    .await
    .unwrap();
    assert_eq!(final_pass.deleted_objects.len(), 1);
    assert_eq!(final_pass.deleted_objects[0].sha256, orphan_recent.sha256);
    assert_eq!(final_pass.reachable_objects, 3);
    assert_eq!(final_pass.retained_recent_objects, 0);
    // Dry-run never removes anything even when every object is old and unreferenced.
    let dry_again = collect_garbage(&engine, std::slice::from_ref(&extra.sha256), options)
        .await
        .unwrap();
    assert!(dry_again.deleted_objects.is_empty());
}

#[tokio::test]
async fn gc_refuses_missing_or_corrupt_references_without_deleting_anything() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let engine = open_at(&data).await;
    let thread_id = make_thread(&engine).await;
    let orphan = engine
        .test_objects()
        .put(b"must survive failed GC")
        .unwrap();
    set_age(
        &engine.test_objects().path_for(&orphan.sha256).unwrap(),
        Duration::from_secs(7_200),
    );
    let missing = "a".repeat(64);
    append_artifact(&engine, &thread_id, &missing, 1).await;
    let error = collect_garbage(
        &engine,
        &[],
        GcOptions {
            grace_ms: 0,
            dry_run: false,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(error, EngineError::Integrity(_)), "{error:?}");
    assert!(engine.test_objects().get(&orphan.sha256).is_ok());
    let bad_root = "not-a-hash".to_string();
    let error = collect_garbage(
        &engine,
        &[bad_root],
        GcOptions {
            grace_ms: 0,
            dry_run: false,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(error, EngineError::Integrity(_)), "{error:?}");
    assert!(engine.test_objects().get(&orphan.sha256).is_ok());

    // Restore the referenced object, then corrupt its bytes (hash no longer matches).
    let good = engine.test_objects().put(b"original bytes").unwrap();
    // The earlier missing ref differs, so use a fresh fixture directory for the corruption case.
    let data2 = root.path().join("data2");
    let engine2 = open_at(&data2).await;
    let thread2 = make_thread(&engine2).await;
    let stored = engine2.test_objects().put(b"good object bytes").unwrap();
    append_artifact(&engine2, &thread2, &stored.sha256, stored.bytes).await;
    let orphan2 = engine2
        .test_objects()
        .put(b"must also survive corruption")
        .unwrap();
    set_age(
        &engine2.test_objects().path_for(&orphan2.sha256).unwrap(),
        Duration::from_secs(7_200),
    );
    fs::write(
        engine2.test_objects().path_for(&stored.sha256).unwrap(),
        b"tampered bytes",
    )
    .unwrap();
    let error = collect_garbage(
        &engine2,
        &[],
        GcOptions {
            grace_ms: 0,
            dry_run: false,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(error, EngineError::Integrity(_)), "{error:?}");
    assert!(engine2
        .test_objects()
        .path_for(&orphan2.sha256)
        .unwrap()
        .exists());
    let _ = good;
}

fn copy_dir_plain(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let source = entry.path();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_plain(&source, &target);
        } else {
            fs::copy(&source, &target).unwrap();
        }
    }
}

fn copy_tree_for_test(from: &Path, to: &Path) {
    copy_dir_plain(from, to);
}

fn hex_sha(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(bytes))
}
