//! Agent 之间的消息。委派只传递指令和回复，不复制任何一方的对话历史。

use personal_agent_common::{new_id, AppError, Uuid};
use serde::Serialize;
use sqlx::Row;

use super::util::{not_found, require_json, row_opt_uuid, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone, Serialize)]
pub struct AgentMessageRecord {
    pub id: Uuid,
    pub sender_agent_id: Uuid,
    pub receiver_agent_id: Uuid,
    pub sender_run_id: Option<Uuid>,
    pub receiver_run_id: Option<Uuid>,
    pub message_type: String,
    pub subject: String,
    pub content: String,
    pub payload_json: String,
    pub correlation_id: Option<Uuid>,
    pub reply_to_message_id: Option<Uuid>,
    pub idempotency_key: Option<String>,
    pub status: String,
    pub created_at: i64,
    pub delivered_at: Option<i64>,
    pub read_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct NewAgentMessage {
    pub sender_agent_id: Uuid,
    pub receiver_agent_id: Uuid,
    pub sender_run_id: Option<Uuid>,
    pub receiver_run_id: Option<Uuid>,
    pub message_type: String,
    pub subject: String,
    pub content: String,
    pub payload_json: String,
    pub correlation_id: Option<Uuid>,
    pub reply_to_message_id: Option<Uuid>,
    pub idempotency_key: Option<String>,
    pub status: String,
    pub now_ms: i64,
}

const MESSAGE_SELECT: &str = "
SELECT id, sender_agent_id, receiver_agent_id, sender_run_id, receiver_run_id,
       message_type, subject, content, payload_json, correlation_id, reply_to_message_id,
       idempotency_key, status, created_at, delivered_at, read_at
FROM agent_messages
";

pub async fn insert_agent_message(
    db: &Database,
    message: NewAgentMessage,
) -> Result<AgentMessageRecord, AppError> {
    validate_message_type(&message.message_type)?;
    validate_message_status(&message.status)?;
    require_json(&message.payload_json, "payload_json")?;
    let idempotency_key = message.idempotency_key.filter(|key| !key.is_empty());
    if let Some(key) = &idempotency_key {
        if key.chars().count() > 200 {
            return Err(AppError::Validation {
                message: "委派幂等键不能超过 200 个字符".into(),
            });
        }
    }
    let id = new_id();
    let correlation_id = message.correlation_id.unwrap_or(id);
    let delivered_at = (message.status == "delivered").then_some(message.now_ms);
    let record = AgentMessageRecord {
        id,
        sender_agent_id: message.sender_agent_id,
        receiver_agent_id: message.receiver_agent_id,
        sender_run_id: message.sender_run_id,
        receiver_run_id: message.receiver_run_id,
        message_type: message.message_type.clone(),
        subject: message.subject.clone(),
        content: message.content.clone(),
        payload_json: message.payload_json.clone(),
        correlation_id: Some(correlation_id),
        reply_to_message_id: message.reply_to_message_id,
        idempotency_key: idempotency_key.clone(),
        status: message.status.clone(),
        created_at: message.now_ms,
        delivered_at,
        read_at: None,
    };
    db.write(move |mut conn| async move {
        let result = sqlx::query(
            "INSERT INTO agent_messages (
                id, sender_agent_id, receiver_agent_id, sender_run_id, receiver_run_id,
                message_type, subject, content, payload_json, correlation_id, reply_to_message_id,
                idempotency_key, status, created_at, delivered_at, read_at
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5,
                ?6, ?7, ?8, ?9, ?10, ?11,
                ?12, ?13, ?14, ?15, NULL
            )",
        )
        .bind(id.to_string())
        .bind(message.sender_agent_id.to_string())
        .bind(message.receiver_agent_id.to_string())
        .bind(message.sender_run_id.map(|value| value.to_string()))
        .bind(message.receiver_run_id.map(|value| value.to_string()))
        .bind(&message.message_type)
        .bind(&message.subject)
        .bind(&message.content)
        .bind(&message.payload_json)
        .bind(correlation_id.to_string())
        .bind(message.reply_to_message_id.map(|value| value.to_string()))
        .bind(idempotency_key)
        .bind(&message.status)
        .bind(message.now_ms)
        .bind(delivered_at)
        .execute(&mut conn)
        .await
        .map(|_| ())
        .map_err(DbError::from);
        (conn, result)
    })
    .await
    .map_err(AppError::from)?;
    Ok(record)
}

pub async fn update_agent_message(
    db: &Database,
    id: Uuid,
    status: &str,
    receiver_run_id: Option<Uuid>,
    delivered_at: Option<i64>,
) -> Result<AgentMessageRecord, AppError> {
    validate_message_status(status)?;
    let status = status.to_string();
    let receiver = receiver_run_id.map(|value| value.to_string());
    db.write(move |mut conn| async move {
        let result = async {
            let updated = sqlx::query(
                "UPDATE agent_messages
                 SET status = ?1, receiver_run_id = ?2, delivered_at = ?3
                 WHERE id = ?4",
            )
            .bind(&status)
            .bind(receiver)
            .bind(delivered_at)
            .bind(id.to_string())
            .execute(&mut conn)
            .await?;
            if updated.rows_affected() != 1 {
                return Err(DbError::NotFound);
            }
            let row = sqlx::query(&format!("{MESSAGE_SELECT} WHERE id = ?1"))
                .bind(id.to_string())
                .fetch_one(&mut conn)
                .await?;
            map_agent_message(&row)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn get_agent_message(db: &Database, id: Uuid) -> Result<AgentMessageRecord, AppError> {
    let row = sqlx::query(&format!("{MESSAGE_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_agent_message(&row))
        .transpose()?
        .ok_or_else(|| not_found("Agent 消息", id))
}

pub async fn find_agent_message_by_idempotency(
    db: &Database,
    key: &str,
) -> Result<Option<AgentMessageRecord>, AppError> {
    if key.is_empty() {
        return Ok(None);
    }
    let row = sqlx::query(&format!(
        "{MESSAGE_SELECT} WHERE idempotency_key = ?1 ORDER BY created_at ASC LIMIT 1"
    ))
    .bind(key)
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    row.map(|row| map_agent_message(&row))
        .transpose()
        .map_err(AppError::from)
}

pub async fn find_delegation_reply(
    db: &Database,
    request_id: Uuid,
) -> Result<Option<AgentMessageRecord>, AppError> {
    let row = sqlx::query(&format!(
        "{MESSAGE_SELECT}
         WHERE reply_to_message_id = ?1 AND message_type = 'reply'
         ORDER BY created_at ASC LIMIT 1"
    ))
    .bind(request_id.to_string())
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    row.map(|row| map_agent_message(&row))
        .transpose()
        .map_err(AppError::from)
}

pub async fn list_agent_messages(
    db: &Database,
    agent_id: Uuid,
    limit: i64,
    offset: i64,
) -> Result<Vec<AgentMessageRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{MESSAGE_SELECT}
         WHERE sender_agent_id = ?1 OR receiver_agent_id = ?1
         ORDER BY created_at ASC
         LIMIT ?2 OFFSET ?3"
    ))
    .bind(agent_id.to_string())
    .bind(limit)
    .bind(offset)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_agent_message)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

fn validate_message_type(value: &str) -> Result<(), AppError> {
    match value {
        "message" | "request" | "delegation" | "notification" | "approval_request"
        | "artifact_share" | "reply" => Ok(()),
        _ => Err(AppError::Validation {
            message: "Agent 消息类型无效".into(),
        }),
    }
}

fn validate_message_status(value: &str) -> Result<(), AppError> {
    match value {
        "pending" | "delivered" | "read" | "failed" => Ok(()),
        _ => Err(AppError::Validation {
            message: "Agent 消息状态无效".into(),
        }),
    }
}

fn map_agent_message(row: &sqlx::sqlite::SqliteRow) -> Result<AgentMessageRecord, DbError> {
    Ok(AgentMessageRecord {
        id: row_uuid(row, "id")?,
        sender_agent_id: row_uuid(row, "sender_agent_id")?,
        receiver_agent_id: row_uuid(row, "receiver_agent_id")?,
        sender_run_id: row_opt_uuid(row, "sender_run_id")?,
        receiver_run_id: row_opt_uuid(row, "receiver_run_id")?,
        message_type: row.try_get("message_type")?,
        subject: row.try_get("subject")?,
        content: row.try_get("content")?,
        payload_json: row.try_get("payload_json")?,
        correlation_id: row_opt_uuid(row, "correlation_id")?,
        reply_to_message_id: row_opt_uuid(row, "reply_to_message_id")?,
        idempotency_key: row.try_get("idempotency_key")?,
        status: row.try_get("status")?,
        created_at: row.try_get("created_at")?,
        delivered_at: row.try_get("delivered_at")?,
        read_at: row.try_get("read_at")?,
    })
}
