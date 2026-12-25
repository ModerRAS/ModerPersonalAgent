use std::path::{Path, PathBuf};

use personal_agent_common::{new_id, AppError, Uuid};

use crate::repo::{
    append_audit, get_artifact, list_agent_artifacts, list_audits, list_secret_refs,
    register_secret_ref, share_artifact, store_artifact, AuditQuery, NewAgent, NewAudit,
};
use crate::{create_backup, restore_backup, Database, DatabaseSettings};

async fn setup() -> (Database, PathBuf) {
    let path = std::env::temp_dir().join(format!(
        "pa-rel-{}-{}.db",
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
    (db, path)
}

fn agent(name: &str, now: i64) -> NewAgent {
    NewAgent {
        name: name.into(),
        description: String::new(),
        agent_type: "specialist".into(),
        system_prompt: "只根据用户消息回答。".into(),
        model_profile_id: None,
        is_system: false,
        is_temporary: false,
        created_by: "test".into(),
        tool_permissions_json: "{}".into(),
        skill_bindings_json: "[]".into(),
        runtime_config_json: "{}".into(),
        budget_config_json: "{}".into(),
        now_ms: now,
    }
}

#[tokio::test]
async fn artifact_share_does_not_copy_bytes_or_cross_agents_implicitly() {
    let (db, path) = setup().await;
    let root = std::env::temp_dir().join(format!("pa-art-{}", new_id()));
    std::fs::create_dir_all(&root).unwrap();
    let owner = crate::repo::insert_agent(&db, agent("甲", 1))
        .await
        .unwrap();
    let other = crate::repo::insert_agent(&db, agent("乙", 2))
        .await
        .unwrap();
    let third = crate::repo::insert_agent(&db, agent("丙", 3))
        .await
        .unwrap();
    let bytes = b"shared-artifact-body";
    let stored = store_artifact(
        &db,
        &root,
        1_048_576,
        "note.txt",
        "text/plain",
        bytes,
        "agent",
        owner.id,
        4,
    )
    .await
    .unwrap();
    assert!(list_agent_artifacts(&db, other.id)
        .await
        .unwrap()
        .is_empty());
    let share = share_artifact(&db, stored.id, other.id, "local-operator", 5)
        .await
        .unwrap();
    assert!(!share.replayed);
    assert_eq!(share.content_hash, stored.content_hash);
    let visible = list_agent_artifacts(&db, other.id).await.unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].relation_type, "share");
    assert!(list_agent_artifacts(&db, third.id)
        .await
        .unwrap()
        .is_empty());
    let again = share_artifact(&db, stored.id, other.id, "local-operator", 6)
        .await
        .unwrap();
    assert!(again.replayed);
    assert_eq!(list_agent_artifacts(&db, other.id).await.unwrap().len(), 1);
    let files = std::fs::read_dir(root.join(&stored.content_hash[..2])).unwrap();
    assert_eq!(files.count(), 1);
    let on_disk = std::fs::read(root.join(&stored.storage_path)).unwrap();
    assert_eq!(on_disk, bytes);
    db.close().await;
    let _ = std::fs::remove_dir_all(root);
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn secret_ref_keeps_only_the_env_name() {
    let (db, path) = setup().await;
    let secret = "raw-secret-value-not-in-db";
    let name = format!("PA_SECRET_{}", Uuid::now_v7().simple());
    unsafe { std::env::set_var(&name, secret) };
    let registered = register_secret_ref(&db, &name, "model", "local-operator", 10)
        .await
        .unwrap();
    assert!(registered.created);
    assert_eq!(registered.record.name, name);
    let replay = register_secret_ref(&db, &name, "model", "local-operator", 11)
        .await
        .unwrap();
    assert!(!replay.created);
    let conflict = register_secret_ref(&db, &name, "webhook", "local-operator", 12)
        .await
        .unwrap_err();
    assert!(matches!(conflict, AppError::Conflict { .. }));
    let rejected = register_secret_ref(&db, "sk-live-secret", "model", "local-operator", 13)
        .await
        .unwrap_err();
    assert!(matches!(rejected, AppError::Validation { .. }));
    assert!(!rejected.to_string().contains("sk-live-secret"));
    let columns: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('secret_refs')")
            .fetch_all(db.read_pool())
            .await
            .unwrap();
    assert_eq!(columns, vec!["id", "name", "purpose", "created_at"]);
    let audits = list_audits(
        &db,
        AuditQuery {
            action: Some("secret.register".into()),
            limit: 20,
            ..AuditQuery::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(audits.len(), 1);
    assert!(!audits[0].details_json.contains(secret));
    assert!(audits[0].details_json.contains(&name));
    let leaked = append_audit(
        &db,
        NewAudit {
            actor_type: "operator".into(),
            actor_id: "local-operator".into(),
            action: "secret.read".into(),
            resource_type: "secret_ref".into(),
            resource_id: registered.record.id.to_string(),
            details_json: format!(r#"{{"password":"{secret}"}}"#),
            created_at: 14,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(leaked, AppError::Validation { .. }));
    assert!(!leaked.to_string().contains(secret));
    db.checkpoint().await.unwrap();
    let blob = std::fs::read(&path).unwrap();
    let text = String::from_utf8_lossy(&blob);
    assert!(!text.contains(secret));
    assert_eq!(list_secret_refs(&db).await.unwrap().len(), 1);
    let update = db
        .write(|mut conn| async move {
            let result = sqlx::query("UPDATE secret_refs SET purpose = 'other'")
                .execute(&mut conn)
                .await
                .map(|_| ())
                .map_err(crate::DbError::from);
            (conn, result)
        })
        .await
        .unwrap_err();
    assert!(matches!(update, crate::DbError::Conflict(_)));
    unsafe { std::env::remove_var(&name) };
    db.close().await;
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn backup_restores_database_and_artifacts_together() {
    let (db, path) = setup().await;
    let root = std::env::temp_dir().join(format!("pa-bak-art-{}", new_id()));
    std::fs::create_dir_all(&root).unwrap();
    let owner = crate::repo::insert_agent(&db, agent("备份", 1))
        .await
        .unwrap();
    let bytes = b"backup-artifact-bytes";
    let stored = store_artifact(
        &db,
        &root,
        1_048_576,
        "keep.bin",
        "application/octet-stream",
        bytes,
        "agent",
        owner.id,
        2,
    )
    .await
    .unwrap();
    let destination = std::env::temp_dir().join(format!("pa-bak-{}", new_id()));
    let manifest = create_backup(&db, &root, &destination).await.unwrap();
    assert_eq!(manifest.artifact_files, 1);
    assert_eq!(manifest.artifact_bytes, bytes.len() as u64);
    db.close().await;

    let restored_db =
        std::env::temp_dir().join(format!("pa-restore-{}-{}.db", std::process::id(), new_id()));
    let restored_root = std::env::temp_dir().join(format!("pa-restore-art-{}", new_id()));
    restore_backup(&destination, &restored_db, &restored_root).unwrap();
    let reopened = Database::connect(&DatabaseSettings {
        path: restored_db.clone(),
        synchronous: "FULL".into(),
        busy_timeout_ms: 5_000,
        wal_autocheckpoint_pages: 1_000,
        writer_queue_capacity: 32,
        read_pool_size: 1,
        batch_size: 32,
        batch_interval_ms: 0,
    })
    .await
    .unwrap();
    let artifact = get_artifact(&reopened, stored.id).await.unwrap();
    assert_eq!(artifact.content_hash, stored.content_hash);
    let restored_bytes = std::fs::read(restored_root.join(&artifact.storage_path)).unwrap();
    assert_eq!(restored_bytes, bytes);
    let refused = restore_backup(&destination, &restored_db, &restored_root).unwrap_err();
    assert!(matches!(refused, AppError::Conflict { .. }));
    reopened.close().await;
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(&restored_db);
    let _ = std::fs::remove_dir_all(root);
    let _ = std::fs::remove_dir_all(restored_root);
    let _ = std::fs::remove_dir_all(destination);
}

struct TempTree {
    path: PathBuf,
}

impl TempTree {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!("pa-{label}-{}", new_id()));
        std::fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn join(&self, name: impl AsRef<Path>) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempTree {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn cleanup_database_file(path: &Path) {
    let _ = std::fs::remove_file(path);
    for suffix in ["-wal", "-shm"] {
        let mut text = path.as_os_str().to_os_string();
        text.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(text));
    }
}

fn write_tree(root: &Path, files: &[(&str, &[u8])]) {
    for (relative, body) in files {
        let path = root.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, body).unwrap();
    }
}

fn clone_tree(source: &Path, destination: &Path) {
    std::fs::create_dir_all(destination).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let target = destination.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            clone_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

fn entry_names(path: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// 创建目录符号链接；Windows 无符号链接权限时退回无需管理员权限的目录联接（junction）。
fn create_dir_symlink(link: &Path, target: &Path) -> bool {
    #[cfg(windows)]
    {
        if std::os::windows::fs::symlink_dir(target, link).is_ok() {
            return true;
        }
        // cmd 会把正斜杠当作开关，交给 mklink 前用 Path::components 归一为反斜杠路径。
        let link_arg: PathBuf = link.components().collect();
        let target_arg: PathBuf = target.components().collect();
        let output = std::process::Command::new("cmd")
            .arg("/C")
            .arg("mklink")
            .arg("/J")
            .arg(&link_arg)
            .arg(&target_arg)
            .output();
        match output {
            Ok(output) if output.status.success() => true,
            Ok(output) => {
                eprintln!(
                    "mklink /J 失败：status={:?} stdout={} stderr={}",
                    output.status,
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                false
            }
            Err(err) => {
                eprintln!("mklink /J 无法启动：{err}");
                false
            }
        }
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link).is_ok()
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = (link, target);
        false
    }
}

#[tokio::test]
async fn backup_refuses_non_empty_destination_without_overwriting_anything() {
    let (db, path) = setup().await;
    let area = TempTree::new("bak-refuse");
    let source_root = area.join("source-artifacts");
    write_tree(&source_root, &[("fresh.bin", b"fresh-artifact")]);

    type BackupCase = (&'static str, &'static [(&'static str, &'static [u8])]);
    let cases: [BackupCase; 4] = [
        (
            "existing-payload",
            &[
                ("agent.db", b"old-db"),
                ("manifest.json", b"old-manifest"),
                ("artifacts/old.bin", b"old-artifact"),
            ],
        ),
        ("only-manifest", &[("manifest.json", b"old-manifest-only")]),
        (
            "only-artifacts",
            &[("artifacts/old.bin", b"old-artifact-only")],
        ),
        ("unrelated-file", &[("notes.txt", b"keep-me")]),
    ];
    for (name, files) in cases {
        let destination = area.join(name);
        write_tree(&destination, files);
        let before = entry_names(&destination);
        let error = create_backup(&db, &source_root, &destination)
            .await
            .unwrap_err();
        assert!(
            matches!(error, AppError::Conflict { .. }),
            "{name} 应返回 Conflict，实际 {error:?}"
        );
        for (relative, body) in files {
            assert_eq!(
                std::fs::read(destination.join(relative))
                    .unwrap()
                    .as_slice(),
                *body,
                "{name} 覆盖了 {relative}"
            );
        }
        assert!(!destination.join("fresh.bin").exists());
        assert!(!destination.join("artifacts/fresh.bin").exists());
        assert_eq!(entry_names(&destination), before, "{name} 应保持原样");
    }
    assert_eq!(
        entry_names(area.path()),
        vec![
            "existing-payload",
            "only-artifacts",
            "only-manifest",
            "source-artifacts",
            "unrelated-file"
        ],
        "拒绝后不应留下 staging 或其它目录"
    );
    db.close().await;
    cleanup_database_file(&path);
}

#[tokio::test]
async fn backup_publishes_into_empty_existing_and_nonexistent_destinations() {
    let (db, path) = setup().await;
    let area = TempTree::new("bak-publish");
    let source_root = area.join("source-artifacts");
    write_tree(
        &source_root,
        &[("a.bin", b"alpha"), ("nested/b.bin", b"bravo-bravo")],
    );

    // 已存在的空目录允许写入，最终由完整备份替换。
    let existing_empty = area.join("empty-dest");
    std::fs::create_dir(&existing_empty).unwrap();
    let manifest = create_backup(&db, &source_root, &existing_empty)
        .await
        .unwrap();
    assert_eq!(manifest.format, 1);
    assert_eq!(manifest.artifact_files, 2);
    assert_eq!(manifest.artifact_bytes, 5 + 11);
    assert!(existing_empty.join("agent.db").is_file());
    assert!(existing_empty.join("manifest.json").is_file());
    assert_eq!(
        std::fs::read(existing_empty.join("artifacts/a.bin")).unwrap(),
        b"alpha"
    );
    assert_eq!(
        std::fs::read(existing_empty.join("artifacts/nested/b.bin")).unwrap(),
        b"bravo-bravo"
    );
    let on_disk: serde_json::Value =
        serde_json::from_slice(&std::fs::read(existing_empty.join("manifest.json")).unwrap())
            .unwrap();
    assert_eq!(on_disk["format"].as_u64(), Some(1));
    assert_eq!(on_disk["artifact_files"].as_u64(), Some(2));
    assert_eq!(on_disk["artifact_bytes"].as_u64(), Some(16));
    assert_eq!(
        entry_names(&existing_empty),
        vec!["agent.db", "artifacts", "manifest.json"]
    );

    // 目标尚不存在：创建父目录并发布，不留下 staging。
    let absent = area.join("new-parent/deeper/backup");
    let manifest = create_backup(&db, &source_root, &absent).await.unwrap();
    assert_eq!(manifest.artifact_files, 2);
    assert!(absent.join("agent.db").is_file());
    assert_eq!(
        std::fs::read(absent.join("artifacts/nested/b.bin")).unwrap(),
        b"bravo-bravo"
    );
    assert_eq!(
        entry_names(area.path()),
        vec!["empty-dest", "new-parent", "source-artifacts"]
    );
    assert_eq!(entry_names(&area.join("new-parent/deeper")), vec!["backup"]);
    db.close().await;
    cleanup_database_file(&path);
}

#[tokio::test]
async fn backup_rejects_nested_destination_before_creating_any_directory() {
    let (db, path) = setup().await;
    let area = TempTree::new("bak-nested");
    let root = area.join("artifacts");
    write_tree(&root, &[("keep.bin", b"keep")]);

    let destination = root.join("nested/deeper/backup");
    let error = create_backup(&db, &root, &destination).await.unwrap_err();
    assert!(matches!(error, AppError::Validation { .. }), "{error:?}");
    assert!(
        !root.join("nested").exists(),
        "嵌套目标被拒绝后不应留下任何新建目录"
    );
    assert!(!destination.exists());
    assert_eq!(entry_names(area.path()), vec!["artifacts"]);
    assert_eq!(entry_names(&root), vec!["keep.bin"]);

    // 目标目录反过来包含产物目录时同样拒绝，且不触碰已有内容。
    let container = area.join("container");
    write_tree(&container.join("artifacts"), &[("old.bin", b"old")]);
    let error = create_backup(&db, &container.join("artifacts"), &container)
        .await
        .unwrap_err();
    assert!(matches!(error, AppError::Conflict { .. }), "{error:?}");
    assert_eq!(
        std::fs::read(container.join("artifacts/old.bin")).unwrap(),
        b"old"
    );
    assert_eq!(entry_names(&container), vec!["artifacts"]);
    db.close().await;
    cleanup_database_file(&path);
}

#[tokio::test]
async fn backup_failure_cleans_staging_and_created_parents() {
    let (db, path) = setup().await;
    let area = TempTree::new("bak-fail-clean");
    let blocker = area.join("not-a-directory");
    std::fs::write(&blocker, b"file-not-dir").unwrap();
    let destination = area.join("new-parent/deeper/backup");
    let error = create_backup(&db, &blocker, &destination)
        .await
        .unwrap_err();
    assert!(matches!(error, AppError::Storage { .. }), "{error:?}");
    assert!(
        !area.join("new-parent").exists(),
        "失败后不应留下新建的父目录"
    );
    assert!(!destination.exists());
    assert_eq!(entry_names(area.path()), vec!["not-a-directory"]);
    assert_eq!(std::fs::read(&blocker).unwrap(), b"file-not-dir");

    // 失败不破坏目标路径：修正产物目录后重试可成功。
    let good_root = area.join("good-artifacts");
    write_tree(&good_root, &[("ok.bin", b"ok")]);
    let manifest = create_backup(&db, &good_root, &destination).await.unwrap();
    assert_eq!(manifest.artifact_files, 1);
    assert!(destination.join("agent.db").is_file());
    assert_eq!(
        entry_names(&destination),
        vec!["agent.db", "artifacts", "manifest.json"]
    );
    db.close().await;
    cleanup_database_file(&path);
}

#[tokio::test]
async fn restore_rejects_missing_or_invalid_manifest_and_artifacts_without_writing_targets() {
    let (db, path) = setup().await;
    let area = TempTree::new("restore-precheck");
    let source_root = area.join("source-artifacts");
    write_tree(
        &source_root,
        &[("a.bin", b"alpha"), ("nested/b.bin", b"bravo")],
    );
    let backup = area.join("valid-backup");
    let manifest = create_backup(&db, &source_root, &backup).await.unwrap();
    assert_eq!(manifest.artifact_files, 2);
    assert_eq!(manifest.artifact_bytes, 10);
    let valid_manifest_text = std::fs::read_to_string(backup.join("manifest.json")).unwrap();

    type RestoreTamper = (&'static str, Box<dyn FnOnce(&Path)>);
    let cases: Vec<RestoreTamper> = vec![
        (
            "missing-manifest",
            Box::new(|dir: &Path| {
                std::fs::remove_file(dir.join("manifest.json")).unwrap();
            }),
        ),
        (
            "corrupt-manifest",
            Box::new(|dir: &Path| {
                std::fs::write(dir.join("manifest.json"), b"{ not-json").unwrap();
            }),
        ),
        (
            "manifest-missing-fields",
            Box::new(|dir: &Path| {
                std::fs::write(dir.join("manifest.json"), br#"{"format":1}"#).unwrap();
            }),
        ),
        (
            "manifest-wrong-format",
            Box::new(move |dir: &Path| {
                let mut value: serde_json::Value =
                    serde_json::from_str(&valid_manifest_text).unwrap();
                value["format"] = serde_json::json!(2);
                std::fs::write(
                    dir.join("manifest.json"),
                    serde_json::to_vec(&value).unwrap(),
                )
                .unwrap();
            }),
        ),
        (
            "missing-artifacts-dir",
            Box::new(|dir: &Path| {
                std::fs::remove_dir_all(dir.join("artifacts")).unwrap();
            }),
        ),
        (
            "artifacts-is-file",
            Box::new(|dir: &Path| {
                std::fs::remove_dir_all(dir.join("artifacts")).unwrap();
                std::fs::write(dir.join("artifacts"), b"not-a-directory").unwrap();
            }),
        ),
        (
            "extra-artifact-file",
            Box::new(|dir: &Path| {
                std::fs::write(dir.join("artifacts/extra.bin"), b"x").unwrap();
            }),
        ),
        (
            "missing-artifact-file",
            Box::new(|dir: &Path| {
                std::fs::remove_file(dir.join("artifacts/a.bin")).unwrap();
            }),
        ),
        (
            "artifact-byte-mismatch",
            Box::new(|dir: &Path| {
                std::fs::write(dir.join("artifacts/a.bin"), b"alpha-changed-length").unwrap();
            }),
        ),
        (
            "artifact-size-only-mismatch",
            Box::new(|dir: &Path| {
                std::fs::write(dir.join("artifacts/nested/b.bin"), b"5").unwrap();
            }),
        ),
        (
            "missing-snapshot",
            Box::new(|dir: &Path| {
                std::fs::remove_file(dir.join("agent.db")).unwrap();
            }),
        ),
    ];

    for (index, (name, tamper)) in cases.into_iter().enumerate() {
        let source = area.join(format!("tampered-{index}-{name}"));
        clone_tree(&backup, &source);
        tamper(&source);
        let target = area.join(format!("target-{index}"));
        std::fs::create_dir(&target).unwrap();
        let restored_db = target.join("restored.db");
        let restored_root = target.join("artifacts");
        let error = restore_backup(&source, &restored_db, &restored_root).unwrap_err();
        assert!(
            matches!(error, AppError::Validation { .. }),
            "{name} 应返回 Validation，实际 {error:?}"
        );
        assert!(
            entry_names(&target).is_empty(),
            "{name} 被拒绝后不应写入任何目标内容：{:?}",
            entry_names(&target)
        );
        assert!(!restored_db.exists());
        assert!(!restored_root.exists());
    }
    db.close().await;
    cleanup_database_file(&path);
}

#[tokio::test]
async fn restore_refuses_existing_database_or_non_empty_artifact_target() {
    let (db, path) = setup().await;
    let area = TempTree::new("restore-conflict");
    let source_root = area.join("source-artifacts");
    write_tree(&source_root, &[("new.bin", b"new-artifact")]);
    let backup = area.join("valid-backup");
    let manifest = create_backup(&db, &source_root, &backup).await.unwrap();
    assert_eq!(manifest.artifact_files, 1);

    // 已存在的数据库文件（即使内容无关）不被覆盖，也不创建产物目录。
    let existing_db = area.join("target-existing-db");
    write_tree(&existing_db, &[("existing.db", b"precious-database")]);
    let error = restore_backup(
        &backup,
        &existing_db.join("existing.db"),
        &existing_db.join("artifacts"),
    )
    .unwrap_err();
    assert!(matches!(error, AppError::Conflict { .. }), "{error:?}");
    assert_eq!(
        std::fs::read(existing_db.join("existing.db")).unwrap(),
        b"precious-database"
    );
    assert_eq!(entry_names(&existing_db), vec!["existing.db"]);

    // 已存在的 -wal 伴生文件也视作已有数据库。
    let existing_wal = area.join("target-existing-wal");
    write_tree(&existing_wal, &[("existing.db-wal", b"wal-data")]);
    let error = restore_backup(
        &backup,
        &existing_wal.join("existing.db"),
        &existing_wal.join("artifacts"),
    )
    .unwrap_err();
    assert!(matches!(error, AppError::Conflict { .. }), "{error:?}");
    assert_eq!(entry_names(&existing_wal), vec!["existing.db-wal"]);

    // 非空产物目录：数据库不写入，原有产物不被覆盖或新增。
    let non_empty_artifacts = area.join("target-non-empty-artifacts");
    write_tree(
        &non_empty_artifacts,
        &[
            ("artifacts/old.bin", b"old-artifact"),
            ("artifacts/nested/keep.bin", b"keep"),
        ],
    );
    let error = restore_backup(
        &backup,
        &non_empty_artifacts.join("restored.db"),
        &non_empty_artifacts.join("artifacts"),
    )
    .unwrap_err();
    assert!(matches!(error, AppError::Conflict { .. }), "{error:?}");
    assert!(!non_empty_artifacts.join("restored.db").exists());
    assert_eq!(entry_names(&non_empty_artifacts), vec!["artifacts"]);
    assert_eq!(
        entry_names(&non_empty_artifacts.join("artifacts")),
        vec!["nested", "old.bin"]
    );
    assert_eq!(
        std::fs::read(non_empty_artifacts.join("artifacts/old.bin")).unwrap(),
        b"old-artifact"
    );
    assert_eq!(
        std::fs::read(non_empty_artifacts.join("artifacts/nested/keep.bin")).unwrap(),
        b"keep"
    );
    assert!(!non_empty_artifacts.join("artifacts/new.bin").exists());

    // 目标产物路径是普通文件：拒绝且不覆盖。
    let artifact_file = area.join("target-artifact-file");
    write_tree(&artifact_file, &[("artifacts", b"file-blocking-root")]);
    let error = restore_backup(
        &backup,
        &artifact_file.join("restored.db"),
        &artifact_file.join("artifacts"),
    )
    .unwrap_err();
    assert!(matches!(error, AppError::Conflict { .. }), "{error:?}");
    assert!(!artifact_file.join("restored.db").exists());
    assert_eq!(
        std::fs::read(artifact_file.join("artifacts")).unwrap(),
        b"file-blocking-root"
    );
    db.close().await;
    cleanup_database_file(&path);
}

#[tokio::test]
async fn restore_failure_mid_copy_cleans_partial_targets_and_allows_retry() {
    let (db, path) = setup().await;
    let area = TempTree::new("restore-failure");
    let source_root = area.join("source-artifacts");
    write_tree(
        &source_root,
        &[
            ("keep.bin", b"keep-artifact"),
            ("nested/leaf.bin", b"leaf-artifact"),
        ],
    );
    let backup = area.join("valid-backup");
    let manifest = create_backup(&db, &source_root, &backup).await.unwrap();
    assert_eq!(manifest.artifact_files, 2);

    let target = area.join("target");
    std::fs::create_dir(&target).unwrap();
    let restored_db = target.join("restored/restored.db");
    let restored_root = target.join("artifacts");
    crate::backup::set_restore_after_snapshot_hook(|artifact_root: &Path, _stored: &Path| {
        // 模拟产物已复制了一部分后失败；恢复流程负责清理本次新建的数据库和产物。
        let partial = artifact_root.join("nested");
        std::fs::create_dir_all(&partial).unwrap();
        std::fs::write(partial.join("partial.bin"), b"partial").unwrap();
        Err(AppError::Storage {
            message: "模拟的产物复制失败".into(),
        })
    });
    let error = restore_backup(&backup, &restored_db, &restored_root).unwrap_err();
    assert!(matches!(error, AppError::Storage { .. }), "{error:?}");
    assert!(!restored_db.exists(), "失败后数据库快照必须被清理");
    assert!(!restored_root.exists(), "失败后半成品产物目录必须被清理");
    assert!(
        !target.join("restored").exists(),
        "失败后新建的数据库父目录应被清理"
    );
    assert!(
        entry_names(&target).is_empty(),
        "失败后目标目录应保持干净：{:?}",
        entry_names(&target)
    );

    // 目标原本是存在的空产物目录：失败后仍应恢复为空目录，不残留半成品，且可重试成功。
    let existing_empty = area.join("target-existing-empty");
    std::fs::create_dir_all(existing_empty.join("artifacts")).unwrap();
    let restored_db = existing_empty.join("restored.db");
    let restored_root = existing_empty.join("artifacts");
    crate::backup::set_restore_after_snapshot_hook(|artifact_root: &Path, _stored: &Path| {
        std::fs::write(artifact_root.join("leftover.bin"), b"leftover").unwrap();
        Err(AppError::Storage {
            message: "模拟的产物复制失败".into(),
        })
    });
    let error = restore_backup(&backup, &restored_db, &restored_root).unwrap_err();
    assert!(matches!(error, AppError::Storage { .. }), "{error:?}");
    assert!(!restored_db.exists());
    assert!(restored_root.is_dir(), "原先存在的空产物目录应恢复为空目录");
    assert!(entry_names(&restored_root).is_empty());
    assert_eq!(entry_names(&existing_empty), vec!["artifacts"]);

    // 未注入失败的重试应完整成功。
    restore_backup(&backup, &restored_db, &restored_root).unwrap();
    assert!(restored_db.is_file());
    assert_eq!(
        std::fs::read(restored_root.join("keep.bin")).unwrap(),
        b"keep-artifact"
    );
    assert_eq!(
        std::fs::read(restored_root.join("nested/leaf.bin")).unwrap(),
        b"leaf-artifact"
    );
    assert!(!restored_root.join("leftover.bin").exists());
    assert!(!restored_root.join("partial.bin").exists());
    db.close().await;
    cleanup_database_file(&path);
}

#[tokio::test]
async fn symlinks_in_backup_artifacts_are_rejected_and_clean_still_restores() {
    let (db, path) = setup().await;
    let area = TempTree::new("backup-links");
    let source_root = area.join("source-artifacts");
    write_tree(&source_root, &[("ok.bin", b"okay")]);
    let backup = area.join("valid-backup");
    let manifest = create_backup(&db, &source_root, &backup).await.unwrap();
    assert_eq!(manifest.artifact_files, 1);
    assert_eq!(manifest.artifact_bytes, 4);

    // 备份创建：产物目录内含符号链接/联接时拒绝，staging 被清理，目标与外部文件不受影响。
    let outside = area.join("outside-dir");
    write_tree(&outside, &[("secret.bin", b"outside")]);
    let linked_source = area.join("artifacts-with-link");
    write_tree(&linked_source, &[("a.bin", b"alpha")]);
    assert!(
        create_dir_symlink(&linked_source.join("linked"), &outside),
        "无法创建符号链接/联接，无法执行含链接的备份用例"
    );
    let linked_destination = area.join("backup-with-link");
    let error = create_backup(&db, &linked_source, &linked_destination)
        .await
        .unwrap_err();
    assert!(matches!(error, AppError::Validation { .. }), "{error:?}");
    assert!(!linked_destination.exists());
    assert_eq!(
        entry_names(area.path()),
        vec![
            "artifacts-with-link",
            "outside-dir",
            "source-artifacts",
            "valid-backup"
        ],
        "含链接的备份失败后不应留下 staging"
    );
    assert_eq!(
        std::fs::read(outside.join("secret.bin")).unwrap(),
        b"outside"
    );

    // 恢复：artifacts 内部含符号链接/联接必须整体拒绝，目标不写入任何内容。
    let tampered = area.join("tampered-inner-link");
    clone_tree(&backup, &tampered);
    assert!(
        create_dir_symlink(&tampered.join("artifacts/linked"), &outside),
        "无法创建符号链接/联接，无法执行含链接的恢复用例"
    );
    let linked_target = area.join("target-linked");
    std::fs::create_dir(&linked_target).unwrap();
    let error = restore_backup(
        &tampered,
        &linked_target.join("restored.db"),
        &linked_target.join("artifacts"),
    )
    .unwrap_err();
    assert!(matches!(error, AppError::Validation { .. }), "{error:?}");
    assert!(entry_names(&linked_target).is_empty());
    assert_eq!(
        std::fs::read(outside.join("secret.bin")).unwrap(),
        b"outside"
    );

    // 恢复：artifacts 根目录本身是符号链接（即使指向普通目录）也必须拒绝。
    let root_link_backup = area.join("tampered-root-link");
    clone_tree(&backup, &root_link_backup);
    std::fs::remove_dir_all(root_link_backup.join("artifacts")).unwrap();
    assert!(
        create_dir_symlink(&root_link_backup.join("artifacts"), &outside),
        "无法创建符号链接/联接，无法执行根目录含链接的恢复用例"
    );
    let root_link_target = area.join("target-root-link");
    std::fs::create_dir(&root_link_target).unwrap();
    let error = restore_backup(
        &root_link_backup,
        &root_link_target.join("restored.db"),
        &root_link_target.join("artifacts"),
    )
    .unwrap_err();
    assert!(matches!(error, AppError::Validation { .. }), "{error:?}");
    assert!(entry_names(&root_link_target).is_empty());

    // 干净备份仍可恢复，包括目标产物目录已存在且为空的情况。
    let good_target = area.join("target-good");
    std::fs::create_dir_all(good_target.join("artifacts")).unwrap();
    let restored_db = good_target.join("restored.db");
    restore_backup(&backup, &restored_db, &good_target.join("artifacts")).unwrap();
    assert!(restored_db.is_file());
    assert_eq!(
        std::fs::read(good_target.join("artifacts/ok.bin")).unwrap(),
        b"okay"
    );
    assert_eq!(entry_names(&good_target), vec!["artifacts", "restored.db"]);
    db.close().await;
    cleanup_database_file(&path);
}
