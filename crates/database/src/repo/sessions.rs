//! 操作者会话。令牌和 CSRF 只存哈希。

use personal_agent_common::{new_id, AppError, Uuid};
use sqlx::{Connection, Row};

use super::util::row_uuid;
use crate::{Database, DbError};

#[derive(Debug, Clone)]
pub struct OperatorSession {
    pub id: Uuid,
    pub operator_name: String,
    pub csrf_hash: String,
    pub expires_at: i64,
}

pub async fn insert_operator_session(
    db: &Database,
    token_hash: &str,
    csrf_hash: &str,
    operator_name: &str,
    expires_at: i64,
    now_ms: i64,
) -> Result<Uuid, AppError> {
    let id = new_id();
    let token_hash = token_hash.to_string();
    let csrf_hash = csrf_hash.to_string();
    let operator_name = operator_name.to_string();
    db.write(move |mut conn| async move {
        let result: Result<Uuid, DbError> = async {
            let mut tx = conn.begin().await?;
            sqlx::query("DELETE FROM operator_sessions WHERE expires_at <= ?1")
                .bind(now_ms)
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "INSERT INTO operator_sessions (
                    id, token_hash, csrf_hash, operator_name, created_at, expires_at, revoked_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL)",
            )
            .bind(id.to_string())
            .bind(&token_hash)
            .bind(&csrf_hash)
            .bind(&operator_name)
            .bind(now_ms)
            .bind(expires_at)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(id)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn find_operator_session(
    db: &Database,
    token_hash: &str,
    now_ms: i64,
) -> Result<Option<OperatorSession>, AppError> {
    let row = sqlx::query(
        "SELECT id, operator_name, csrf_hash, expires_at
         FROM operator_sessions
         WHERE token_hash = ?1 AND revoked_at IS NULL AND expires_at > ?2",
    )
    .bind(token_hash)
    .bind(now_ms)
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    row.map(|row| map_session(&row))
        .transpose()
        .map_err(AppError::from)
}

fn map_session(row: &sqlx::sqlite::SqliteRow) -> Result<OperatorSession, DbError> {
    Ok(OperatorSession {
        id: row_uuid(row, "id")?,
        operator_name: row.try_get("operator_name")?,
        csrf_hash: row.try_get("csrf_hash")?,
        expires_at: row.try_get("expires_at")?,
    })
}

pub async fn revoke_operator_session(
    db: &Database,
    token_hash: &str,
    now_ms: i64,
) -> Result<(), AppError> {
    let token_hash = token_hash.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "UPDATE operator_sessions
                 SET revoked_at = ?1
                 WHERE token_hash = ?2 AND revoked_at IS NULL",
            )
            .bind(now_ms)
            .bind(&token_hash)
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
