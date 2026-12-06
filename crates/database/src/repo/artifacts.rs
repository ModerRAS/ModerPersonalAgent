//! 产物按内容哈希存放。数据库保存路径和哈希，不保存文件正文。

use std::path::{Path, PathBuf};

use personal_agent_common::{new_id, sha256_hex, AppError, Uuid};
use serde::Serialize;
use sqlx::{Connection, Row};

use super::audit::{insert_audit_conn, NewAudit};
use super::util::{not_found, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone, Serialize)]
pub struct ArtifactRecord {
    pub id: Uuid,
    pub filename: String,
    pub mime_type: String,
    pub storage_path: String,
    pub size_bytes: i64,
    pub content_hash: String,
    pub status: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentArtifact {
    pub id: Uuid,
    pub filename: String,
    pub mime_type: String,
    pub size_bytes: i64,
    pub content_hash: String,
    pub status: String,
    pub relation_type: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ArtifactShare {
    pub artifact_id: Uuid,
    pub grantee_agent_id: Uuid,
    pub relation_type: String,
    pub content_hash: String,
    pub replayed: bool,
}

#[allow(clippy::too_many_arguments)]
pub async fn store_artifact(
    db: &Database,
    root: &Path,
    max_bytes: u64,
    filename: &str,
    mime_type: &str,
    bytes: &[u8],
    owner_type: &str,
    owner_id: Uuid,
    now_ms: i64,
) -> Result<ArtifactRecord, AppError> {
    validate_filename(filename)?;
    if bytes.len() as u64 > max_bytes {
        return Err(AppError::Validation {
            message: "产物超过大小上限".into(),
        });
    }
    if mime_type.trim().is_empty() || mime_type.len() > 128 {
        return Err(AppError::Validation {
            message: "产物类型无效".into(),
        });
    }
    let hash = sha256_hex(bytes);
    let relative = format!("{}/{}", &hash[..2], hash);
    let path = root.join(&hash[..2]).join(&hash);
    tokio::fs::create_dir_all(path.parent().unwrap_or(root))
        .await
        .map_err(|_| AppError::Storage {
            message: "无法创建产物目录".into(),
        })?;
    if !tokio::fs::try_exists(&path).await.unwrap_or(false) {
        tokio::fs::write(&path, bytes)
            .await
            .map_err(|_| AppError::Storage {
                message: "无法写入产物".into(),
            })?;
    }
    let filename = filename.to_string();
    let mime_type = mime_type.to_string();
    let storage_path = relative.clone();
    let size = bytes.len() as i64;
    let owner_type = owner_type.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            let existing: Option<String> =
                sqlx::query_scalar("SELECT id FROM artifacts WHERE content_hash = ?1 LIMIT 1")
                    .bind(&hash)
                    .fetch_optional(&mut conn)
                    .await?;
            let id = if let Some(id) = existing {
                Uuid::parse_str(&id).map_err(|_| DbError::Invalid("产物 ID 无效".into()))?
            } else {
                let id = new_id();
                sqlx::query(
                    "INSERT INTO artifacts (
                        id, artifact_type, filename, mime_type, storage_path, size_bytes,
                        content_hash, metadata_json, status, created_at
                    ) VALUES (?1, 'file', ?2, ?3, ?4, ?5, ?6, '{}', 'ready', ?7)",
                )
                .bind(id.to_string())
                .bind(&filename)
                .bind(&mime_type)
                .bind(&storage_path)
                .bind(size)
                .bind(&hash)
                .bind(now_ms)
                .execute(&mut conn)
                .await?;
                id
            };
            sqlx::query(
                "INSERT OR IGNORE INTO artifact_links (
                    id, artifact_id, owner_type, owner_id, relation_type, created_at
                ) VALUES (?1, ?2, ?3, ?4, 'upload', ?5)",
            )
            .bind(new_id().to_string())
            .bind(id.to_string())
            .bind(&owner_type)
            .bind(owner_id.to_string())
            .bind(now_ms)
            .execute(&mut conn)
            .await?;
            load_artifact(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn get_artifact(db: &Database, id: Uuid) -> Result<ArtifactRecord, AppError> {
    let row = sqlx::query(
        "SELECT id, filename, mime_type, storage_path, size_bytes, content_hash, status
         FROM artifacts WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    match row {
        Some(row) => map_artifact(&row).map_err(AppError::from),
        None => Err(not_found("产物", id)),
    }
}

pub fn artifact_file(root: &Path, record: &ArtifactRecord) -> PathBuf {
    root.join(&record.storage_path)
}

async fn load_artifact(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
) -> Result<ArtifactRecord, DbError> {
    let row = sqlx::query(
        "SELECT id, filename, mime_type, storage_path, size_bytes, content_hash, status
         FROM artifacts WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_one(&mut *conn)
    .await?;
    map_artifact(&row)
}

pub async fn link_artifact(
    db: &Database,
    artifact_id: Uuid,
    owner_type: &str,
    owner_id: Uuid,
    relation_type: &str,
    now_ms: i64,
) -> Result<(), AppError> {
    validate_relation(owner_type, relation_type)?;
    let owner_type = owner_type.to_string();
    let relation_type = relation_type.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "INSERT OR IGNORE INTO artifact_links (
                    id, artifact_id, owner_type, owner_id, relation_type, created_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )
            .bind(new_id().to_string())
            .bind(artifact_id.to_string())
            .bind(&owner_type)
            .bind(owner_id.to_string())
            .bind(&relation_type)
            .bind(now_ms)
            .execute(&mut conn)
            .await?;
            Ok(())
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn list_agent_artifacts(
    db: &Database,
    agent_id: Uuid,
) -> Result<Vec<AgentArtifact>, AppError> {
    let rows = sqlx::query(
        "SELECT a.id, a.filename, a.mime_type, a.size_bytes, a.content_hash, a.status,
                l.relation_type
         FROM artifact_links l
         JOIN artifacts a ON a.id = l.artifact_id
         WHERE l.owner_type = 'agent' AND l.owner_id = ?1
         ORDER BY l.created_at ASC, a.id ASC",
    )
    .bind(agent_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(|row| {
            Ok(AgentArtifact {
                id: row_uuid(row, "id")?,
                filename: row.try_get("filename")?,
                mime_type: row.try_get("mime_type")?,
                size_bytes: row.try_get("size_bytes")?,
                content_hash: row.try_get("content_hash")?,
                status: row.try_get("status")?,
                relation_type: row.try_get("relation_type")?,
            })
        })
        .collect::<Result<Vec<_>, DbError>>()
        .map_err(AppError::from)
}

pub async fn share_artifact(
    db: &Database,
    artifact_id: Uuid,
    grantee_agent_id: Uuid,
    actor: &str,
    now_ms: i64,
) -> Result<ArtifactShare, AppError> {
    let actor = actor.trim();
    if actor.is_empty() || actor.len() > 128 {
        return Err(AppError::Validation {
            message: "共享产物时需要操作者".into(),
        });
    }
    let artifact = get_artifact(db, artifact_id).await?;
    if artifact.status != "ready" {
        return Err(AppError::Conflict {
            message: "产物还不能共享".into(),
        });
    }
    crate::repo::get_agent(db, grantee_agent_id).await?;
    let actor = actor.to_string();
    let content_hash = artifact.content_hash.clone();
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            let existing: Option<String> = sqlx::query_scalar(
                "SELECT relation_type FROM artifact_links
                 WHERE artifact_id = ?1 AND owner_type = 'agent' AND owner_id = ?2
                 LIMIT 1",
            )
            .bind(artifact_id.to_string())
            .bind(grantee_agent_id.to_string())
            .fetch_optional(tx.as_mut())
            .await?;
            if let Some(relation_type) = existing {
                tx.commit().await?;
                return Ok(ArtifactShare {
                    artifact_id,
                    grantee_agent_id,
                    relation_type,
                    content_hash,
                    replayed: true,
                });
            }
            sqlx::query(
                "INSERT INTO artifact_links (
                    id, artifact_id, owner_type, owner_id, relation_type, created_at
                ) VALUES (?1, ?2, 'agent', ?3, 'share', ?4)",
            )
            .bind(new_id().to_string())
            .bind(artifact_id.to_string())
            .bind(grantee_agent_id.to_string())
            .bind(now_ms)
            .execute(tx.as_mut())
            .await?;
            insert_audit_conn(
                tx.as_mut(),
                &NewAudit {
                    actor_type: "operator".into(),
                    actor_id: actor,
                    action: "artifact.share".into(),
                    resource_type: "artifact".into(),
                    resource_id: artifact_id.to_string(),
                    details_json: serde_json::json!({
                        "grantee_agent_id": grantee_agent_id,
                        "relation_type": "share",
                        "content_hash": content_hash,
                    })
                    .to_string(),
                    created_at: now_ms,
                },
            )
            .await?;
            tx.commit().await?;
            Ok(ArtifactShare {
                artifact_id,
                grantee_agent_id,
                relation_type: "share".into(),
                content_hash,
                replayed: false,
            })
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

fn map_artifact(row: &sqlx::sqlite::SqliteRow) -> Result<ArtifactRecord, DbError> {
    Ok(ArtifactRecord {
        id: row_uuid(row, "id")?,
        filename: row.try_get("filename")?,
        mime_type: row.try_get("mime_type")?,
        storage_path: row.try_get("storage_path")?,
        size_bytes: row.try_get("size_bytes")?,
        content_hash: row.try_get("content_hash")?,
        status: row.try_get("status")?,
    })
}

fn validate_relation(owner_type: &str, relation_type: &str) -> Result<(), AppError> {
    if !matches!(owner_type, "agent" | "worker_job" | "run") {
        return Err(AppError::Validation {
            message: "产物归属类型无效".into(),
        });
    }
    if !matches!(relation_type, "upload" | "produced" | "share") {
        return Err(AppError::Validation {
            message: "产物关系类型无效".into(),
        });
    }
    Ok(())
}

fn validate_filename(filename: &str) -> Result<(), AppError> {
    if filename.trim().is_empty()
        || filename.len() > 128
        || filename.contains('/')
        || filename.contains('\\')
        || filename.contains('\0')
        || filename == "."
        || filename == ".."
    {
        return Err(AppError::Validation {
            message: "产物文件名无效".into(),
        });
    }
    Ok(())
}
