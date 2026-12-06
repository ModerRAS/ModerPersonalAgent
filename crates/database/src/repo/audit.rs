//! 审计只追加。查询不能更新或删除。详情里不能出现密钥字段。

use personal_agent_common::{new_id, AppError, Uuid};
use serde::Serialize;
use serde_json::Value;
use sqlx::Row;

use super::util::row_uuid;
use crate::{Database, DbError};

#[derive(Debug, Clone)]
pub struct NewAudit {
    pub actor_type: String,
    pub actor_id: String,
    pub action: String,
    pub resource_type: String,
    pub resource_id: String,
    pub details_json: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditRecord {
    pub id: Uuid,
    pub actor_type: String,
    pub actor_id: String,
    pub action: String,
    pub resource_type: String,
    pub resource_id: String,
    pub details_json: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Default)]
pub struct AuditQuery {
    pub resource_type: Option<String>,
    pub resource_id: Option<String>,
    pub action: Option<String>,
    pub limit: i64,
    pub offset: i64,
}

pub async fn append_audit(db: &Database, audit: NewAudit) -> Result<AuditRecord, AppError> {
    let audit = validate_audit(audit)?;
    db.write(move |mut conn| async move {
        let result = async {
            let id = insert_audit_conn(&mut conn, &audit).await?;
            load_audit_conn(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub(crate) async fn insert_audit_conn(
    conn: &mut sqlx::SqliteConnection,
    audit: &NewAudit,
) -> Result<Uuid, DbError> {
    let id = new_id();
    sqlx::query(
        "INSERT INTO audit_logs (
            id, actor_type, actor_id, action, resource_type, resource_id, details_json, created_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )
    .bind(id.to_string())
    .bind(&audit.actor_type)
    .bind(&audit.actor_id)
    .bind(&audit.action)
    .bind(&audit.resource_type)
    .bind(&audit.resource_id)
    .bind(&audit.details_json)
    .bind(audit.created_at)
    .execute(&mut *conn)
    .await?;
    Ok(id)
}

pub async fn list_audits(db: &Database, query: AuditQuery) -> Result<Vec<AuditRecord>, AppError> {
    let limit = query.limit.clamp(1, 100);
    let offset = query.offset.max(0);
    let rows = sqlx::query(
        "SELECT id, actor_type, actor_id, action, resource_type, resource_id, details_json, created_at
         FROM audit_logs
         WHERE (?1 IS NULL OR resource_type = ?1)
           AND (?2 IS NULL OR resource_id = ?2)
           AND (?3 IS NULL OR action = ?3)
         ORDER BY created_at ASC, id ASC
         LIMIT ?4 OFFSET ?5",
    )
    .bind(&query.resource_type)
    .bind(&query.resource_id)
    .bind(&query.action)
    .bind(limit)
    .bind(offset)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_audit)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

fn validate_audit(audit: NewAudit) -> Result<NewAudit, AppError> {
    if audit.actor_type.trim().is_empty()
        || audit.actor_id.trim().is_empty()
        || audit.action.trim().is_empty()
        || audit.resource_type.trim().is_empty()
        || audit.resource_id.trim().is_empty()
    {
        return Err(AppError::Validation {
            message: "审计记录缺少参与者或资源".into(),
        });
    }
    if audit.actor_id.len() > 128 || audit.action.len() > 64 || audit.resource_type.len() > 64 {
        return Err(AppError::Validation {
            message: "审计字段超过长度上限".into(),
        });
    }
    let details: Value =
        serde_json::from_str(&audit.details_json).map_err(|_| AppError::Validation {
            message: "审计详情不是有效的 JSON".into(),
        })?;
    if contains_secret_field(&details) {
        return Err(AppError::Validation {
            message: "审计详情不能包含密钥、密码或令牌".into(),
        });
    }
    Ok(audit)
}

fn contains_secret_field(value: &Value) -> bool {
    match value {
        Value::Object(map) => map
            .iter()
            .any(|(key, child)| is_secret_key(key) || contains_secret_field(child)),
        Value::Array(items) => items.iter().any(contains_secret_field),
        _ => false,
    }
}

fn is_secret_key(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().as_str(),
        "password"
            | "secret"
            | "api_key"
            | "apikey"
            | "token"
            | "authorization"
            | "cookie"
            | "pairing_code"
            | "credential"
            | "master_key"
            | "private_key"
    )
}

async fn load_audit_conn(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
) -> Result<AuditRecord, DbError> {
    let row = sqlx::query(
        "SELECT id, actor_type, actor_id, action, resource_type, resource_id, details_json, created_at
         FROM audit_logs WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_one(&mut *conn)
    .await?;
    map_audit(&row)
}

fn map_audit(row: &sqlx::sqlite::SqliteRow) -> Result<AuditRecord, DbError> {
    Ok(AuditRecord {
        id: row_uuid(row, "id")?,
        actor_type: row.try_get("actor_type")?,
        actor_id: row.try_get("actor_id")?,
        action: row.try_get("action")?,
        resource_type: row.try_get("resource_type")?,
        resource_id: row.try_get("resource_id")?,
        details_json: row.try_get("details_json")?,
        created_at: row.try_get("created_at")?,
    })
}
