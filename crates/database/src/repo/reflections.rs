//! 反思记录只描述一次平行 Run。更新它不会改主 Run 的状态、结果或原有消息。

use personal_agent_common::{new_id, AppError, Uuid};
use serde::Serialize;
use sqlx::{Connection, Row};

use super::messages::{insert_message_tx, NewMessage};
use super::util::{not_found, require_json, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone)]
pub struct NewReflection {
    pub run_id: Uuid,
    pub parent_run_id: Uuid,
    pub base_revision: i64,
    pub base_context_snapshot_id: Uuid,
    pub reflection_type: String,
    pub status: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReflectionRecord {
    pub id: Uuid,
    pub run_id: Uuid,
    pub parent_run_id: Uuid,
    pub base_revision: i64,
    pub base_context_snapshot_id: Uuid,
    pub reflection_type: String,
    pub findings_json: String,
    pub suggested_actions_json: String,
    pub status: String,
    pub decision: Option<String>,
    pub reviewed_at: Option<i64>,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct ReflectionSettlement {
    pub status: String,
    pub findings_json: String,
    pub suggested_actions_json: String,
}

const SELECT_REFLECTION: &str = "
SELECT id, run_id, parent_run_id, base_revision, base_context_snapshot_id, reflection_type,
       findings_json, suggested_actions_json, status, decision, reviewed_at, created_at
FROM reflections
";

pub async fn reflection_quota(db: &Database, parent_run_id: Uuid) -> Result<(i64, i64), AppError> {
    let row = sqlx::query(
        "SELECT
            COUNT(*) AS total,
            COALESCE(SUM(CASE WHEN status IN ('pending', 'running') THEN 1 ELSE 0 END), 0) AS in_flight
         FROM reflections WHERE parent_run_id = ?1",
    )
    .bind(parent_run_id.to_string())
    .fetch_one(db.read_pool())
    .await
    .map_err(DbError::from)?;
    let total: i64 = row.try_get("total").map_err(DbError::from)?;
    let in_flight: i64 = row.try_get("in_flight").unwrap_or(0);
    Ok((total, in_flight))
}

pub async fn reserve_reflection(
    db: &Database,
    new_reflection: NewReflection,
    max_total: i64,
    max_parallel: i64,
) -> Result<ReflectionRecord, AppError> {
    validate_type(&new_reflection.reflection_type)?;
    validate_status(&new_reflection.status)?;
    if new_reflection.base_revision < 1 {
        return Err(AppError::Validation {
            message: "反思的基础修订必须从 1 开始".into(),
        });
    }
    let id = new_id();
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                let mut tx = conn.begin().await?;
                let (total, in_flight) = quota_tx(&mut tx, new_reflection.parent_run_id).await?;
                if total >= max_total {
                    return Err(DbError::Invalid("反思次数已达上限".into()));
                }
                if matches!(new_reflection.status.as_str(), "pending" | "running")
                    && in_flight >= max_parallel
                {
                    return Err(DbError::Invalid("平行反思已达上限".into()));
                }
                sqlx::query(
                    "INSERT INTO reflections (
                        id, run_id, parent_run_id, base_revision, base_context_snapshot_id,
                        reflection_type, findings_json, suggested_actions_json, status, decision,
                        reviewed_at, created_at
                    ) VALUES (
                        ?1, ?2, ?3, ?4, ?5, ?6, '[]', '[]', ?7, NULL, NULL, ?8
                    )",
                )
                .bind(id.to_string())
                .bind(new_reflection.run_id.to_string())
                .bind(new_reflection.parent_run_id.to_string())
                .bind(new_reflection.base_revision)
                .bind(new_reflection.base_context_snapshot_id.to_string())
                .bind(&new_reflection.reflection_type)
                .bind(&new_reflection.status)
                .bind(new_reflection.created_at)
                .execute(tx.as_mut())
                .await?;
                tx.commit().await?;
                load_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await
        .map_err(|err| match err {
            DbError::Invalid(message) if message == "反思次数已达上限" => {
                AppError::Budget { message }
            }
            DbError::Invalid(message) if message == "平行反思已达上限" => {
                AppError::Overloaded { message }
            }
            other => other.into(),
        })?;
    Ok(record)
}

pub async fn get_reflection(db: &Database, id: Uuid) -> Result<ReflectionRecord, AppError> {
    let row = sqlx::query(&format!("{SELECT_REFLECTION} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_reflection(&row))
        .transpose()?
        .ok_or_else(|| not_found("反思", id))
}

pub async fn list_open_reflections(db: &Database) -> Result<Vec<ReflectionRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{SELECT_REFLECTION} WHERE status IN ('pending', 'running') ORDER BY created_at ASC"
    ))
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_reflection)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn list_reflections(
    db: &Database,
    parent_run_id: Uuid,
) -> Result<Vec<ReflectionRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{SELECT_REFLECTION} WHERE parent_run_id = ?1 ORDER BY created_at ASC"
    ))
    .bind(parent_run_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_reflection)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn settle_reflection(
    db: &Database,
    id: Uuid,
    settlement: ReflectionSettlement,
) -> Result<ReflectionRecord, AppError> {
    validate_status(&settlement.status)?;
    require_json(&settlement.findings_json, "findings_json")?;
    require_json(&settlement.suggested_actions_json, "suggested_actions_json")?;
    db.write(move |mut conn| async move {
        let result = async {
            let updated = sqlx::query(
                "UPDATE reflections
                 SET status = ?1, findings_json = ?2, suggested_actions_json = ?3
                 WHERE id = ?4 AND decision IS NULL",
            )
            .bind(&settlement.status)
            .bind(&settlement.findings_json)
            .bind(&settlement.suggested_actions_json)
            .bind(id.to_string())
            .execute(&mut conn)
            .await?;
            if updated.rows_affected() != 1 {
                return Err(DbError::Conflict("反思已经有决定，不能再改结果".into()));
            }
            load_conn(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn decide_reflection(
    db: &Database,
    id: Uuid,
    decision: &str,
    now_ms: i64,
    injection: Option<NewMessage>,
    base_revision: i64,
) -> Result<ReflectionRecord, AppError> {
    validate_decision(decision)?;
    let decision = decision.to_string();
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                let mut tx = conn.begin().await?;
                let current = load_tx(&mut tx, id).await?;
                if current.decision.is_some() {
                    return Err(DbError::Conflict("反思已经有决定".into()));
                }
                if current.status != "succeeded" {
                    return Err(DbError::Conflict("只有成功的反思可以决定".into()));
                }
                if decision == "accept" {
                    let parent = sqlx::query(
                        "SELECT execution_revision FROM agent_runs WHERE id = ?1",
                    )
                    .bind(current.parent_run_id.to_string())
                    .fetch_one(tx.as_mut())
                    .await?;
                    let execution_revision: i64 = parent.try_get("execution_revision")?;
                    let latest_revision: i64 = sqlx::query_scalar(
                        "SELECT COALESCE(MAX(revision), 0) FROM context_snapshots WHERE agent_run_id = ?1",
                    )
                    .bind(current.parent_run_id.to_string())
                    .fetch_one(tx.as_mut())
                    .await?;
                    if execution_revision > base_revision || latest_revision > base_revision {
                        sqlx::query(
                            "UPDATE reflections SET status = 'stale' WHERE id = ?1",
                        )
                        .bind(id.to_string())
                        .execute(tx.as_mut())
                        .await?;
                        tx.commit().await?;
                        return Err(DbError::Conflict(
                            "反思的基础修订已经变化，不能注入上下文".into(),
                        ));
                    }
                    let mut message = injection.ok_or_else(|| {
                        DbError::Invalid("接受反思时缺少要注入的内容".into())
                    })?;
                    message.agent_run_id = None;
                    insert_message_tx(&mut tx, message).await?;
                }
                sqlx::query(
                    "UPDATE reflections
                     SET decision = ?1, reviewed_at = ?2
                     WHERE id = ?3 AND decision IS NULL",
                )
                .bind(&decision)
                .bind(now_ms)
                .bind(id.to_string())
                .execute(tx.as_mut())
                .await?;
                tx.commit().await?;
                load_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(record)
}

fn validate_type(value: &str) -> Result<(), AppError> {
    match value {
        "planning" | "continuous" | "final" | "memory" => Ok(()),
        _ => Err(AppError::Validation {
            message: "reflection_type 只能是 planning、continuous、final 或 memory".into(),
        }),
    }
}

fn validate_status(value: &str) -> Result<(), AppError> {
    match value {
        "pending" | "running" | "succeeded" | "failed" | "stale" | "cancelled" => Ok(()),
        _ => Err(AppError::Validation {
            message: "反思状态不在允许范围内".into(),
        }),
    }
}

fn validate_decision(value: &str) -> Result<(), AppError> {
    match value {
        "accept" | "reject" | "defer" | "request_more" => Ok(()),
        _ => Err(AppError::Validation {
            message: "反思决定只能是 accept、reject、defer 或 request_more".into(),
        }),
    }
}

async fn quota_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    parent_run_id: Uuid,
) -> Result<(i64, i64), DbError> {
    let row = sqlx::query(
        "SELECT
            COUNT(*) AS total,
            COALESCE(SUM(CASE WHEN status IN ('pending', 'running') THEN 1 ELSE 0 END), 0) AS in_flight
         FROM reflections WHERE parent_run_id = ?1",
    )
    .bind(parent_run_id.to_string())
    .fetch_one(tx.as_mut())
    .await?;
    Ok((row.try_get("total")?, row.try_get("in_flight")?))
}

async fn load_conn(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
) -> Result<ReflectionRecord, DbError> {
    let row = sqlx::query(&format!("{SELECT_REFLECTION} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_one(&mut *conn)
        .await?;
    map_reflection(&row)
}

async fn load_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    id: Uuid,
) -> Result<ReflectionRecord, DbError> {
    let row = sqlx::query(&format!("{SELECT_REFLECTION} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_one(tx.as_mut())
        .await?;
    map_reflection(&row)
}

fn map_reflection(row: &sqlx::sqlite::SqliteRow) -> Result<ReflectionRecord, DbError> {
    Ok(ReflectionRecord {
        id: row_uuid(row, "id")?,
        run_id: row_uuid(row, "run_id")?,
        parent_run_id: row_uuid(row, "parent_run_id")?,
        base_revision: row.try_get("base_revision")?,
        base_context_snapshot_id: row_uuid(row, "base_context_snapshot_id")?,
        reflection_type: row.try_get("reflection_type")?,
        findings_json: row.try_get("findings_json")?,
        suggested_actions_json: row.try_get("suggested_actions_json")?,
        status: row.try_get("status")?,
        decision: row.try_get("decision")?,
        reviewed_at: row.try_get("reviewed_at")?,
        created_at: row.try_get("created_at")?,
    })
}
