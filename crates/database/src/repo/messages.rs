use personal_agent_common::{new_id, AppError, Uuid};
use serde::Serialize;
use sqlx::{Connection, Row, SqliteConnection};

use super::util::{row_opt_uuid, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone, Serialize)]
pub struct MessageRecord {
    pub id: Uuid,
    pub thread_id: Uuid,
    pub agent_id: Uuid,
    pub agent_run_id: Option<Uuid>,
    pub sequence: i64,
    pub role: String,
    pub message_type: String,
    pub content: String,
    pub content_json: Option<String>,
    pub source_type: String,
    pub source_id: Option<String>,
    pub status: String,
    pub created_at: i64,
    pub completed_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct NewMessage {
    pub thread_id: Uuid,
    pub agent_id: Uuid,
    pub agent_run_id: Option<Uuid>,
    pub role: String,
    pub message_type: String,
    pub content: String,
    pub content_json: Option<String>,
    pub source_type: String,
    pub source_id: Option<String>,
    pub status: String,
    pub created_at: i64,
    pub completed_at: Option<i64>,
    pub title_if_empty: Option<String>,
}

pub fn fts_match_query(input: &str) -> Result<String, AppError> {
    let trimmed = input.trim();
    if trimmed.chars().count() < 3 {
        return Err(AppError::Validation {
            message: "全文检索至少需要 3 个字符".into(),
        });
    }
    if trimmed.chars().any(|ch| ch.is_control()) {
        return Err(AppError::Validation {
            message: "检索词包含不可见字符".into(),
        });
    }
    Ok(format!("\"{}\"", trimmed.replace('"', "\"\"")))
}

pub async fn insert_message(db: &Database, message: NewMessage) -> Result<MessageRecord, AppError> {
    let record = db
        .write(move |mut conn| async move {
            let result = insert_message_conn(&mut conn, message).await;
            (conn, result)
        })
        .await?;
    Ok(record)
}

pub async fn list_messages(
    db: &Database,
    thread_id: Uuid,
    limit: i64,
    offset: i64,
) -> Result<Vec<MessageRecord>, AppError> {
    let rows = sqlx::query(&message_select(
        "WHERE thread_id = ?1 ORDER BY sequence ASC LIMIT ?2 OFFSET ?3",
    ))
    .bind(thread_id.to_string())
    .bind(limit)
    .bind(offset)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_message)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn recent_messages(
    db: &Database,
    thread_id: Uuid,
    limit: i64,
) -> Result<Vec<MessageRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "SELECT * FROM ({}) AS recent ORDER BY sequence ASC",
        message_select("WHERE thread_id = ?1 ORDER BY sequence DESC LIMIT ?2")
    ))
    .bind(thread_id.to_string())
    .bind(limit)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_message)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn search_messages(
    db: &Database,
    query: &str,
    limit: i64,
) -> Result<Vec<MessageRecord>, AppError> {
    let match_query = fts_match_query(query)?;
    let rows = sqlx::query(
        "SELECT m.id, m.thread_id, m.agent_id, m.agent_run_id, m.sequence, m.role,
                m.message_type, m.content, m.content_json, m.source_type, m.source_id,
                m.status, m.created_at, m.completed_at
         FROM messages m
         JOIN messages_fts ON messages_fts.rowid = m.rowid
         WHERE messages_fts MATCH ?1
         ORDER BY m.created_at DESC
         LIMIT ?2",
    )
    .bind(match_query)
    .bind(limit)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_message)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub(crate) async fn insert_message_conn(
    conn: &mut SqliteConnection,
    message: NewMessage,
) -> Result<MessageRecord, DbError> {
    let mut tx = conn.begin().await?;
    let record = insert_message_tx(&mut tx, message).await?;
    tx.commit().await?;
    Ok(record)
}

pub(crate) async fn insert_message_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    message: NewMessage,
) -> Result<MessageRecord, DbError> {
    validate_message(&message)?;
    if let Some(json) = &message.content_json {
        serde_json::from_str::<serde_json::Value>(json)
            .map_err(|_| DbError::Invalid("content_json 不是有效的 JSON".into()))?;
    }
    let sequence: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(sequence), 0) + 1 FROM messages WHERE thread_id = ?1",
    )
    .bind(message.thread_id.to_string())
    .fetch_one(tx.as_mut())
    .await?;
    let id = new_id();
    sqlx::query(
        "INSERT INTO messages (
            id, thread_id, agent_id, agent_run_id, sequence, role, message_type, content,
            content_json, source_type, source_id, status, created_at, completed_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
    )
    .bind(id.to_string())
    .bind(message.thread_id.to_string())
    .bind(message.agent_id.to_string())
    .bind(message.agent_run_id.map(|value| value.to_string()))
    .bind(sequence)
    .bind(&message.role)
    .bind(&message.message_type)
    .bind(&message.content)
    .bind(&message.content_json)
    .bind(&message.source_type)
    .bind(&message.source_id)
    .bind(&message.status)
    .bind(message.created_at)
    .bind(message.completed_at)
    .execute(tx.as_mut())
    .await?;
    sqlx::query(
        "UPDATE threads
         SET updated_at = ?1,
             title = CASE WHEN title = '' AND ?2 IS NOT NULL THEN ?2 ELSE title END
         WHERE id = ?3",
    )
    .bind(message.created_at)
    .bind(&message.title_if_empty)
    .bind(message.thread_id.to_string())
    .execute(tx.as_mut())
    .await?;
    let row = sqlx::query(&message_select("WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_one(tx.as_mut())
        .await?;
    map_message(&row)
}

fn validate_message(message: &NewMessage) -> Result<(), DbError> {
    let role_ok = matches!(
        message.role.as_str(),
        "system" | "user" | "assistant" | "tool"
    );
    let type_ok = matches!(
        message.message_type.as_str(),
        "user"
            | "assistant"
            | "system"
            | "tool_call"
            | "tool_result"
            | "agent_message"
            | "context_injection"
            | "event"
            | "approval"
            | "reflection"
    );
    let status_ok = matches!(message.status.as_str(), "complete" | "streaming" | "failed");
    if role_ok && type_ok && status_ok {
        Ok(())
    } else {
        Err(DbError::Invalid(
            "消息的 role、message_type 或 status 不在允许范围内".into(),
        ))
    }
}

fn message_select(suffix: &str) -> String {
    format!(
        "SELECT id, thread_id, agent_id, agent_run_id, sequence, role, message_type, content,
                content_json, source_type, source_id, status, created_at, completed_at
         FROM messages {suffix}"
    )
}

fn map_message(row: &sqlx::sqlite::SqliteRow) -> Result<MessageRecord, DbError> {
    Ok(MessageRecord {
        id: row_uuid(row, "id")?,
        thread_id: row_uuid(row, "thread_id")?,
        agent_id: row_uuid(row, "agent_id")?,
        agent_run_id: row_opt_uuid(row, "agent_run_id")?,
        sequence: row.try_get("sequence")?,
        role: row.try_get("role")?,
        message_type: row.try_get("message_type")?,
        content: row.try_get("content")?,
        content_json: row.try_get("content_json")?,
        source_type: row.try_get("source_type")?,
        source_id: row.try_get("source_id")?,
        status: row.try_get("status")?,
        created_at: row.try_get("created_at")?,
        completed_at: row.try_get("completed_at")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fts_query_is_quoted_and_rejects_short_input() {
        assert_eq!(fts_match_query("文件系统").unwrap(), "\"文件系统\"");
        assert_eq!(fts_match_query("a\"b c").unwrap(), "\"a\"\"b c\"");
        assert!(fts_match_query("ab").is_err());
    }
}
