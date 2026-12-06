//! Secret Store 只登记环境变量名。读取发生在使用现场，值不入库、不进审计、不进错误文本。

use personal_agent_common::{is_env_var_name, new_id, AppError, Uuid};
use serde::Serialize;
use sqlx::{Connection, Row};

use super::audit::{insert_audit_conn, NewAudit};
use super::util::row_uuid;
use crate::{Database, DbError};

#[derive(Debug, Clone, Serialize)]
pub struct SecretRefRecord {
    pub id: Uuid,
    pub name: String,
    pub purpose: String,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct SecretRegistration {
    pub record: SecretRefRecord,
    pub created: bool,
}

pub async fn register_secret_ref(
    db: &Database,
    name: &str,
    purpose: &str,
    actor: &str,
    now_ms: i64,
) -> Result<SecretRegistration, AppError> {
    let name = name.trim().to_string();
    let purpose = purpose.trim().to_string();
    if !is_env_var_name(&name) {
        return Err(AppError::Validation {
            message: "密钥引用必须是环境变量名，不能是密钥本身".into(),
        });
    }
    if !valid_purpose(&purpose) {
        return Err(AppError::Validation {
            message: "密钥用途只能是 model、webhook、http、operator、master 或 other".into(),
        });
    }
    let actor = actor.trim();
    if actor.is_empty() || actor.len() > 128 {
        return Err(AppError::Validation {
            message: "登记密钥引用时需要操作者".into(),
        });
    }
    let actor = actor.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            if let Some(existing) = load_by_name_tx(&mut tx, &name).await? {
                tx.commit().await?;
                if existing.purpose != purpose {
                    return Err(DbError::Conflict(
                        "同名密钥引用的用途不一致，不能改写".into(),
                    ));
                }
                return Ok(SecretRegistration {
                    record: existing,
                    created: false,
                });
            }
            let id = new_id();
            sqlx::query(
                "INSERT INTO secret_refs (id, name, purpose, created_at) VALUES (?1, ?2, ?3, ?4)",
            )
            .bind(id.to_string())
            .bind(&name)
            .bind(&purpose)
            .bind(now_ms)
            .execute(tx.as_mut())
            .await?;
            let record = load_by_name_tx(&mut tx, &name)
                .await?
                .ok_or_else(|| DbError::Invalid("刚写入的密钥引用不存在".into()))?;
            insert_audit_conn(
                tx.as_mut(),
                &NewAudit {
                    actor_type: "operator".into(),
                    actor_id: actor,
                    action: "secret.register".into(),
                    resource_type: "secret_ref".into(),
                    resource_id: record.id.to_string(),
                    details_json: serde_json::json!({
                        "name": record.name,
                        "purpose": record.purpose,
                    })
                    .to_string(),
                    created_at: now_ms,
                },
            )
            .await?;
            tx.commit().await?;
            Ok(SecretRegistration {
                record,
                created: true,
            })
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn list_secret_refs(db: &Database) -> Result<Vec<SecretRefRecord>, AppError> {
    let rows = sqlx::query(
        "SELECT id, name, purpose, created_at FROM secret_refs ORDER BY created_at ASC, name ASC",
    )
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_secret)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn get_secret_ref(db: &Database, name: &str) -> Result<SecretRefRecord, AppError> {
    let name = name.trim();
    if !is_env_var_name(name) {
        return Err(AppError::Validation {
            message: "密钥引用必须是环境变量名".into(),
        });
    }
    let row = sqlx::query("SELECT id, name, purpose, created_at FROM secret_refs WHERE name = ?1")
        .bind(name)
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    match row {
        Some(row) => map_secret(&row).map_err(AppError::from),
        None => Err(AppError::NotFound {
            resource: "密钥引用",
            id: name.to_string(),
        }),
    }
}

/// 从进程环境读取密钥。调用方不得把返回值写入日志、审计或数据库。
pub fn read_secret_value(name: &str) -> Result<String, AppError> {
    let name = name.trim();
    if !is_env_var_name(name) {
        return Err(AppError::Validation {
            message: "密钥引用必须是环境变量名，不能是密钥本身".into(),
        });
    }
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        Ok(_) => Err(AppError::Validation {
            message: format!("环境变量 {name} 是空的"),
        }),
        Err(_) => Err(AppError::Permission {
            message: format!("环境变量 {name} 未设置"),
        }),
    }
}

fn valid_purpose(purpose: &str) -> bool {
    matches!(
        purpose,
        "model" | "webhook" | "http" | "operator" | "master" | "other"
    )
}

async fn load_by_name_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    name: &str,
) -> Result<Option<SecretRefRecord>, DbError> {
    let row = sqlx::query("SELECT id, name, purpose, created_at FROM secret_refs WHERE name = ?1")
        .bind(name)
        .fetch_optional(tx.as_mut())
        .await?;
    row.as_ref().map(map_secret).transpose()
}

fn map_secret(row: &sqlx::sqlite::SqliteRow) -> Result<SecretRefRecord, DbError> {
    Ok(SecretRefRecord {
        id: row_uuid(row, "id")?,
        name: row.try_get("name")?,
        purpose: row.try_get("purpose")?,
        created_at: row.try_get("created_at")?,
    })
}
