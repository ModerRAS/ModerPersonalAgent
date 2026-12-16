use std::path::PathBuf;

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
