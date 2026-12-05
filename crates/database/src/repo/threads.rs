use personal_agent_common::{new_id, AppError, Uuid};
use serde::Serialize;
use sqlx::Row;

use super::util::{not_found, require_json, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone, Serialize)]
pub struct ThreadRecord {
    pub id: Uuid,
    pub owner_agent_id: Uuid,
    pub user_id: Option<String>,
    pub title: String,
    pub status: String,
    pub visibility: String,
    pub metadata_json: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub archived_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct NewThread {
    pub owner_agent_id: Uuid,
    pub user_id: Option<String>,
    pub title: String,
    pub visibility: String,
    pub metadata_json: String,
    pub now_ms: i64,
}

pub async fn insert_thread(db: &Database, new_thread: NewThread) -> Result<ThreadRecord, AppError> {
    if !matches!(new_thread.visibility.as_str(), "private" | "shared") {
        return Err(AppError::Validation {
            message: "visibility 只能是 private 或 shared".into(),
        });
    }
    require_json(&new_thread.metadata_json, "metadata_json")?;
    let id = new_id();
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                sqlx::query(
                    "INSERT INTO threads (
                        id, owner_agent_id, user_id, title, status, visibility, metadata_json,
                        created_at, updated_at, archived_at
                    ) VALUES (?1, ?2, ?3, ?4, 'active', ?5, ?6, ?7, ?7, NULL)",
                )
                .bind(id.to_string())
                .bind(new_thread.owner_agent_id.to_string())
                .bind(&new_thread.user_id)
                .bind(&new_thread.title)
                .bind(&new_thread.visibility)
                .bind(&new_thread.metadata_json)
                .bind(new_thread.now_ms)
                .execute(&mut conn)
                .await?;
                load_thread_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(record)
}

pub async fn find_thread_by_delivery(
    db: &Database,
    delivery_id: Uuid,
) -> Result<Option<ThreadRecord>, AppError> {
    let row = sqlx::query(&thread_select(
        "WHERE json_extract(metadata_json, '$.delivery_id') = ?1 LIMIT 1",
    ))
    .bind(delivery_id.to_string())
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    row.map(|row| map_thread(&row))
        .transpose()
        .map_err(AppError::from)
}

pub async fn get_thread(db: &Database, id: Uuid) -> Result<ThreadRecord, AppError> {
    let row = sqlx::query(&thread_select("WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_thread(&row))
        .transpose()?
        .ok_or_else(|| not_found("Thread", id))
}

pub async fn list_threads(
    db: &Database,
    owner_agent_id: Option<Uuid>,
    limit: i64,
    offset: i64,
) -> Result<Vec<ThreadRecord>, AppError> {
    let rows = match owner_agent_id {
        Some(agent_id) => {
            sqlx::query(&thread_select(
                "WHERE owner_agent_id = ?1 ORDER BY updated_at DESC LIMIT ?2 OFFSET ?3",
            ))
            .bind(agent_id.to_string())
            .bind(limit)
            .bind(offset)
            .fetch_all(db.read_pool())
            .await
        }
        None => {
            sqlx::query(&thread_select(
                "ORDER BY updated_at DESC LIMIT ?1 OFFSET ?2",
            ))
            .bind(limit)
            .bind(offset)
            .fetch_all(db.read_pool())
            .await
        }
    }
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_thread)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn archive_thread(
    db: &Database,
    id: Uuid,
    now_ms: i64,
) -> Result<ThreadRecord, AppError> {
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                let existing = load_thread_conn(&mut conn, id).await?;
                if existing.status == "archived" {
                    return Ok(existing);
                }
                sqlx::query(
                    "UPDATE threads
                     SET status = 'archived', archived_at = ?1, updated_at = ?1
                     WHERE id = ?2",
                )
                .bind(now_ms)
                .bind(id.to_string())
                .execute(&mut conn)
                .await?;
                load_thread_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(record)
}

pub(crate) async fn load_thread_conn(
    conn: &mut SqliteConnection,
    id: Uuid,
) -> Result<ThreadRecord, DbError> {
    let row = sqlx::query(&thread_select("WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(&mut *conn)
        .await?;
    match row {
        Some(row) => map_thread(&row),
        None => Err(DbError::NotFound),
    }
}

fn thread_select(suffix: &str) -> String {
    format!(
        "SELECT id, owner_agent_id, user_id, title, status, visibility, metadata_json,
                created_at, updated_at, archived_at
         FROM threads {suffix}"
    )
}

fn map_thread(row: &sqlx::sqlite::SqliteRow) -> Result<ThreadRecord, DbError> {
    Ok(ThreadRecord {
        id: row_uuid(row, "id")?,
        owner_agent_id: row_uuid(row, "owner_agent_id")?,
        user_id: row.try_get("user_id")?,
        title: row.try_get("title")?,
        status: row.try_get("status")?,
        visibility: row.try_get("visibility")?,
        metadata_json: row.try_get("metadata_json")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        archived_at: row.try_get("archived_at")?,
    })
}

use sqlx::SqliteConnection;
