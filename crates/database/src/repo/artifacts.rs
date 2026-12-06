//! 产物按内容哈希存放。数据库保存路径和哈希，不保存文件正文。

use std::path::{Path, PathBuf};

use personal_agent_common::{new_id, sha256_hex, AppError, Uuid};
use sqlx::Row;

use super::util::{not_found, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone)]
pub struct ArtifactRecord {
    pub id: Uuid,
    pub filename: String,
    pub mime_type: String,
    pub storage_path: String,
    pub size_bytes: i64,
    pub content_hash: String,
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
                "INSERT INTO artifact_links (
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
        "SELECT id, filename, mime_type, storage_path, size_bytes, content_hash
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
        "SELECT id, filename, mime_type, storage_path, size_bytes, content_hash
         FROM artifacts WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_one(&mut *conn)
    .await?;
    map_artifact(&row)
}

fn map_artifact(row: &sqlx::sqlite::SqliteRow) -> Result<ArtifactRecord, DbError> {
    Ok(ArtifactRecord {
        id: row_uuid(row, "id")?,
        filename: row.try_get("filename")?,
        mime_type: row.try_get("mime_type")?,
        storage_path: row.try_get("storage_path")?,
        size_bytes: row.try_get("size_bytes")?,
        content_hash: row.try_get("content_hash")?,
    })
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
