//! Worker 身份和任务。配对码与长期凭据只存哈希。

use personal_agent_common::{new_id, AppError, Uuid};
use serde::Serialize;
use serde_json::json;
use sqlx::{Connection, Row};

use super::util::{not_found, require_json, row_opt_uuid, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone, Serialize)]
pub struct WorkerRecord {
    pub id: Uuid,
    pub name: String,
    pub platform: String,
    pub version: String,
    pub status: String,
    pub capabilities_json: String,
    pub last_seen_at: Option<i64>,
    pub registered_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct PairingRecord {
    pub id: Uuid,
    pub name: String,
    pub expires_at: i64,
    pub consumed_at: Option<i64>,
    pub worker_id: Option<Uuid>,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct WorkerJobRecord {
    pub id: Uuid,
    pub worker_id: Option<Uuid>,
    pub tool_call_id: Option<Uuid>,
    pub status: String,
    pub request_json: String,
    pub result_json: Option<String>,
    pub idempotency_key: Option<String>,
    pub lease_until: Option<i64>,
    pub dispatched_at: Option<i64>,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
    pub error_json: Option<String>,
}

pub async fn insert_pairing_code(
    db: &Database,
    name: &str,
    code_hash: &str,
    expires_at: i64,
    now_ms: i64,
) -> Result<PairingRecord, AppError> {
    if name.trim().is_empty() {
        return Err(AppError::Validation {
            message: "Worker 名称不能为空".into(),
        });
    }
    let id = new_id();
    let name = name.trim().to_string();
    let code_hash = code_hash.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "INSERT INTO worker_pairing_codes (
                    id, code_hash, name, expires_at, consumed_at, worker_id, created_at
                ) VALUES (?1, ?2, ?3, ?4, NULL, NULL, ?5)",
            )
            .bind(id.to_string())
            .bind(&code_hash)
            .bind(&name)
            .bind(expires_at)
            .bind(now_ms)
            .execute(&mut conn)
            .await?;
            load_pairing(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn consume_pairing_code(
    db: &Database,
    code_hash: &str,
    now_ms: i64,
) -> Result<PairingRecord, AppError> {
    let code_hash = code_hash.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            let row = sqlx::query(
                "SELECT id FROM worker_pairing_codes
                 WHERE code_hash = ?1 AND consumed_at IS NULL AND expires_at >= ?2",
            )
            .bind(&code_hash)
            .bind(now_ms)
            .fetch_optional(tx.as_mut())
            .await?;
            let Some(row) = row else {
                return Err(DbError::NotFound);
            };
            let id: String = row.try_get("id")?;
            let changed = sqlx::query(
                "UPDATE worker_pairing_codes SET consumed_at = ?1 WHERE id = ?2 AND consumed_at IS NULL",
            )
            .bind(now_ms)
            .bind(&id)
            .execute(tx.as_mut())
            .await?;
            if changed.rows_affected() != 1 {
                return Err(DbError::NotFound);
            }
            tx.commit().await?;
            load_pairing(&mut conn, Uuid::parse_str(&id).map_err(|_| DbError::NotFound)?).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn attach_pairing_worker(
    db: &Database,
    pairing_id: Uuid,
    worker_id: Uuid,
) -> Result<(), AppError> {
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query("UPDATE worker_pairing_codes SET worker_id = ?1 WHERE id = ?2")
                .bind(worker_id.to_string())
                .bind(pairing_id.to_string())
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

pub async fn insert_worker(
    db: &Database,
    name: &str,
    platform: &str,
    version: &str,
    capabilities_json: &str,
    now_ms: i64,
) -> Result<WorkerRecord, AppError> {
    require_json(capabilities_json, "capabilities_json")?;
    let id = new_id();
    let name = name.trim().to_string();
    let platform = platform.trim().to_string();
    let version = version.trim().to_string();
    let capabilities_json = capabilities_json.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "INSERT INTO workers (
                    id, name, platform, version, status, capabilities_json, permissions_json,
                    last_seen_at, registered_at, updated_at
                ) VALUES (?1, ?2, ?3, ?4, 'online', ?5, '{}', ?6, ?6, ?6)",
            )
            .bind(id.to_string())
            .bind(&name)
            .bind(&platform)
            .bind(&version)
            .bind(&capabilities_json)
            .bind(now_ms)
            .execute(&mut conn)
            .await?;
            load_worker(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn insert_worker_credential(
    db: &Database,
    worker_id: Uuid,
    token_hash: &str,
    now_ms: i64,
) -> Result<(), AppError> {
    let id = new_id();
    let token_hash = token_hash.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "INSERT INTO worker_credentials (
                    id, worker_id, token_hash, status, created_at, revoked_at
                ) VALUES (?1, ?2, ?3, 'active', ?4, NULL)",
            )
            .bind(id.to_string())
            .bind(worker_id.to_string())
            .bind(&token_hash)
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

pub async fn replace_worker_credential(
    db: &Database,
    worker_id: Uuid,
    token_hash: &str,
    now_ms: i64,
) -> Result<(), AppError> {
    let token_hash = token_hash.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            let current = load_worker(tx.as_mut(), worker_id).await?;
            if matches!(current.status.as_str(), "revoked" | "disabled") {
                return Err(DbError::Conflict("Worker 已停用，不能轮换凭据".into()));
            }
            sqlx::query(
                "UPDATE worker_credentials
                 SET status = 'revoked', revoked_at = ?1
                 WHERE worker_id = ?2 AND status = 'active'",
            )
            .bind(now_ms)
            .bind(worker_id.to_string())
            .execute(tx.as_mut())
            .await?;
            sqlx::query(
                "INSERT INTO worker_credentials (
                    id, worker_id, token_hash, status, created_at, revoked_at
                ) VALUES (?1, ?2, ?3, 'active', ?4, NULL)",
            )
            .bind(new_id().to_string())
            .bind(worker_id.to_string())
            .bind(&token_hash)
            .bind(now_ms)
            .execute(tx.as_mut())
            .await?;
            tx.commit().await?;
            Ok(())
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn credential_matches(
    db: &Database,
    worker_id: Uuid,
    token_hash: &str,
) -> Result<bool, AppError> {
    let found: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM worker_credentials
         WHERE worker_id = ?1 AND token_hash = ?2 AND status = 'active' LIMIT 1",
    )
    .bind(worker_id.to_string())
    .bind(token_hash)
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    Ok(found.is_some())
}

pub async fn get_worker(db: &Database, id: Uuid) -> Result<WorkerRecord, AppError> {
    let row = sqlx::query(
        "SELECT id, name, platform, version, status, capabilities_json, last_seen_at,
                registered_at, updated_at
         FROM workers WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    row.map(|row| map_worker(&row))
        .transpose()?
        .ok_or_else(|| not_found("Worker", id))
}

pub async fn list_workers(db: &Database) -> Result<Vec<WorkerRecord>, AppError> {
    let rows = sqlx::query(
        "SELECT id, name, platform, version, status, capabilities_json, last_seen_at,
                registered_at, updated_at
         FROM workers ORDER BY registered_at ASC",
    )
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_worker)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn mark_worker_online(
    db: &Database,
    id: Uuid,
    capabilities_json: &str,
    platform: &str,
    version: &str,
    now_ms: i64,
) -> Result<WorkerRecord, AppError> {
    require_json(capabilities_json, "capabilities_json")?;
    let capabilities_json = capabilities_json.to_string();
    let platform = platform.to_string();
    let version = version.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            let current = load_worker(&mut conn, id).await?;
            if matches!(current.status.as_str(), "revoked" | "disabled") {
                return Err(DbError::Conflict("Worker 已停用".into()));
            }
            sqlx::query(
                "UPDATE workers
                 SET status = 'online', capabilities_json = ?1, platform = ?2, version = ?3,
                     last_seen_at = ?4, updated_at = ?4
                 WHERE id = ?5",
            )
            .bind(&capabilities_json)
            .bind(&platform)
            .bind(&version)
            .bind(now_ms)
            .bind(id.to_string())
            .execute(&mut conn)
            .await?;
            load_worker(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn touch_worker(db: &Database, id: Uuid, now_ms: i64) -> Result<bool, AppError> {
    db.write(move |mut conn| async move {
        let result = async {
            let result = sqlx::query(
                "UPDATE workers SET last_seen_at = ?1, updated_at = ?1 WHERE id = ?2 AND status = 'online'",
            )
            .bind(now_ms)
            .bind(id.to_string())
            .execute(&mut conn)
            .await?;
            Ok(result.rows_affected() == 1)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn revoke_worker(db: &Database, id: Uuid, now_ms: i64) -> Result<WorkerRecord, AppError> {
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            let current = load_worker(tx.as_mut(), id).await?;
            if current.status == "revoked" {
                tx.commit().await?;
                return Ok(current);
            }
            sqlx::query("UPDATE workers SET status = 'revoked', updated_at = ?1 WHERE id = ?2")
                .bind(now_ms)
                .bind(id.to_string())
                .execute(tx.as_mut())
                .await?;
            sqlx::query(
                "UPDATE worker_credentials
                 SET status = 'revoked', revoked_at = ?1
                 WHERE worker_id = ?2 AND status = 'active'",
            )
            .bind(now_ms)
            .bind(id.to_string())
            .execute(tx.as_mut())
            .await?;
            let record = load_worker(tx.as_mut(), id).await?;
            tx.commit().await?;
            Ok(record)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn list_stale_online_workers(
    db: &Database,
    seen_before_ms: i64,
) -> Result<Vec<WorkerRecord>, AppError> {
    let rows = sqlx::query(
        "SELECT id, name, platform, version, status, capabilities_json, last_seen_at,
                registered_at, updated_at
         FROM workers
         WHERE status = 'online' AND (last_seen_at IS NULL OR last_seen_at < ?1)",
    )
    .bind(seen_before_ms)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_worker)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn mark_worker_offline(db: &Database, id: Uuid, now_ms: i64) -> Result<(), AppError> {
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "UPDATE workers SET status = 'offline', updated_at = ?1
                 WHERE id = ?2 AND status = 'online'",
            )
            .bind(now_ms)
            .bind(id.to_string())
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

pub async fn insert_worker_job(
    db: &Database,
    tool_call_id: Uuid,
    request_json: &str,
    idempotency_key: Option<String>,
    now_ms: i64,
) -> Result<WorkerJobRecord, AppError> {
    require_json(request_json, "request_json")?;
    let id = new_id();
    let request_json = request_json.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "INSERT INTO worker_jobs (
                    id, worker_id, tool_call_id, task_step_id, status, request_json, result_json,
                    idempotency_key, lease_until, dispatched_at, started_at, finished_at,
                    created_at, updated_at, error_json
                ) VALUES (
                    ?1, NULL, ?2, NULL, 'queued', ?3, NULL, ?4, NULL, NULL, NULL, NULL, ?5, ?5, NULL
                )",
            )
            .bind(id.to_string())
            .bind(tool_call_id.to_string())
            .bind(&request_json)
            .bind(&idempotency_key)
            .bind(now_ms)
            .execute(&mut conn)
            .await?;
            load_job(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn list_claimable_jobs(db: &Database) -> Result<Vec<WorkerJobRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{JOB_SELECT} WHERE status = 'queued' AND worker_id IS NULL ORDER BY created_at ASC"
    ))
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_job)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn claim_worker_job(
    db: &Database,
    job_id: Uuid,
    worker_id: Uuid,
    now_ms: i64,
    lease_until: i64,
) -> Result<Option<WorkerJobRecord>, AppError> {
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            let job = claim_one(tx.as_mut(), job_id, worker_id, now_ms, lease_until).await?;
            tx.commit().await?;
            Ok(job)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

/// 在同一个写入事务里领取任务。V1 每个 Worker 同时只允许一个未完成任务：
/// dispatched、acknowledged 或 running（包括等待取消回执的任务）都占用名额，
/// 即使配置传入更大的 `limit` 也不会向同一个 Worker 多发。其余任务保持 queued。
pub async fn claim_worker_jobs_limited(
    db: &Database,
    worker_id: Uuid,
    capabilities: Vec<String>,
    _limit: usize,
    now_ms: i64,
    lease_until: i64,
) -> Result<Vec<WorkerJobRecord>, AppError> {
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            let inflight: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM worker_jobs
                 WHERE worker_id = ?1 AND status IN ('dispatched', 'acknowledged', 'running')",
            )
            .bind(worker_id.to_string())
            .fetch_one(tx.as_mut())
            .await?;
            // V1 硬上限：无论配置多大，每个 worker_id 同时最多一个未完成任务。
            let slots = 1_i64.saturating_sub(inflight).max(0) as usize;
            if slots == 0 {
                tx.commit().await?;
                return Ok(Vec::new());
            }
            let rows = sqlx::query(&format!(
                "{JOB_SELECT} WHERE status = 'queued' AND worker_id IS NULL ORDER BY created_at ASC"
            ))
            .fetch_all(tx.as_mut())
            .await?;
            let mut claimed = Vec::new();
            for row in rows {
                if claimed.len() >= slots {
                    break;
                }
                let job = map_job(&row)?;
                let request: serde_json::Value =
                    serde_json::from_str(&job.request_json).unwrap_or(serde_json::Value::Null);
                let capability = request
                    .get("capability")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("");
                if !capabilities.iter().any(|item| item == capability) {
                    continue;
                }
                if let Some(job) =
                    claim_one(tx.as_mut(), job.id, worker_id, now_ms, lease_until).await?
                {
                    claimed.push(job);
                }
            }
            tx.commit().await?;
            Ok(claimed)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

async fn claim_one(
    conn: &mut sqlx::SqliteConnection,
    job_id: Uuid,
    worker_id: Uuid,
    now_ms: i64,
    lease_until: i64,
) -> Result<Option<WorkerJobRecord>, DbError> {
    let changed = sqlx::query(
        "UPDATE worker_jobs
         SET status = 'dispatched', worker_id = ?1, dispatched_at = ?2, lease_until = ?3,
             updated_at = ?2
         WHERE id = ?4 AND status = 'queued' AND worker_id IS NULL",
    )
    .bind(worker_id.to_string())
    .bind(now_ms)
    .bind(lease_until)
    .bind(job_id.to_string())
    .execute(&mut *conn)
    .await?;
    if changed.rows_affected() != 1 {
        return Ok(None);
    }
    let attempt: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(attempt_number), 0) + 1 FROM worker_job_attempts WHERE worker_job_id = ?1",
    )
    .bind(job_id.to_string())
    .fetch_one(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO worker_job_attempts (
            id, worker_job_id, attempt_number, worker_id, status, started_at, finished_at,
            error_json, created_at
        ) VALUES (?1, ?2, ?3, ?4, 'dispatched', NULL, NULL, NULL, ?5)",
    )
    .bind(new_id().to_string())
    .bind(job_id.to_string())
    .bind(attempt)
    .bind(worker_id.to_string())
    .bind(now_ms)
    .execute(&mut *conn)
    .await?;
    Ok(Some(load_job(conn, job_id).await?))
}

pub async fn mark_job_progress(
    db: &Database,
    job_id: Uuid,
    worker_id: Uuid,
    status: &str,
    now_ms: i64,
) -> Result<WorkerJobRecord, AppError> {
    if !matches!(status, "acknowledged" | "running") {
        return Err(AppError::Validation {
            message: "Worker 任务进度只能是 acknowledged 或 running".into(),
        });
    }
    let status = status.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            let started = if status == "running" {
                Some(now_ms)
            } else {
                None
            };
            let changed = sqlx::query(
                "UPDATE worker_jobs
                 SET status = ?1,
                     started_at = COALESCE(started_at, ?2),
                     updated_at = ?3
                 WHERE id = ?4 AND worker_id = ?5
                   AND status IN ('dispatched', 'acknowledged', 'running')",
            )
            .bind(&status)
            .bind(started)
            .bind(now_ms)
            .bind(job_id.to_string())
            .bind(worker_id.to_string())
            .execute(&mut conn)
            .await?;
            if changed.rows_affected() != 1 {
                return Err(DbError::Conflict(
                    "Worker 任务不存在，或不属于这个连接".into(),
                ));
            }
            if status == "running" {
                sqlx::query(
                    "UPDATE tool_calls
                     SET status = 'running', started_at = COALESCE(started_at, ?1)
                     WHERE id = (
                        SELECT tool_call_id FROM worker_jobs WHERE id = ?2
                     ) AND status = 'pending'",
                )
                .bind(now_ms)
                .bind(job_id.to_string())
                .execute(&mut conn)
                .await?;
            }
            load_job(&mut conn, job_id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

#[allow(clippy::too_many_arguments)]
pub async fn finish_worker_job(
    db: &Database,
    job_id: Uuid,
    worker_id: Uuid,
    status: &str,
    result_json: Option<String>,
    error_json: Option<String>,
    tool_status: &str,
    now_ms: i64,
) -> Result<WorkerJobRecord, AppError> {
    if !matches!(status, "succeeded" | "failed" | "cancelled" | "unknown") {
        return Err(AppError::Validation {
            message: "Worker 任务结束状态无效".into(),
        });
    }
    if let Some(json) = &result_json {
        require_json(json, "result_json")?;
    }
    if let Some(json) = &error_json {
        require_json(json, "error_json")?;
    }
    let status = status.to_string();
    let tool_status = tool_status.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            let changed = sqlx::query(
                "UPDATE worker_jobs
                 SET status = ?1, result_json = ?2, error_json = ?3, finished_at = ?4, updated_at = ?4
                 WHERE id = ?5 AND worker_id = ?6
                   AND status IN ('dispatched', 'acknowledged', 'running')",
            )
            .bind(&status)
            .bind(&result_json)
            .bind(&error_json)
            .bind(now_ms)
            .bind(job_id.to_string())
            .bind(worker_id.to_string())
            .execute(&mut conn)
            .await?;
            if changed.rows_affected() != 1 {
                return Err(DbError::Conflict("Worker 任务已经结束，或不属于这个连接".into()));
            }
            // 终态回执（成功/失败/取消确认/unknown）都消费掉取消请求，避免之后重发 JobCancel。
            sqlx::query("DELETE FROM worker_job_cancels WHERE worker_job_id = ?1")
                .bind(job_id.to_string())
                .execute(&mut conn)
                .await?;
            sqlx::query(
                "UPDATE tool_calls
                 SET status = ?1, result_json = COALESCE(?2, result_json),
                     error_json = COALESCE(?3, error_json), finished_at = ?4
                 WHERE id = (SELECT tool_call_id FROM worker_jobs WHERE id = ?5)
                   AND status IN ('pending', 'running')",
            )
            .bind(&tool_status)
            .bind(&result_json)
            .bind(&error_json)
            .bind(now_ms)
            .bind(job_id.to_string())
            .execute(&mut conn)
            .await?;
            load_job(&mut conn, job_id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn get_worker_job(db: &Database, id: Uuid) -> Result<WorkerJobRecord, AppError> {
    let row = sqlx::query(&format!("{JOB_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_job(&row))
        .transpose()?
        .ok_or_else(|| not_found("Worker 任务", id))
}

pub async fn list_jobs_for_worker(
    db: &Database,
    worker_id: Uuid,
) -> Result<Vec<WorkerJobRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{JOB_SELECT} WHERE worker_id = ?1 ORDER BY created_at ASC"
    ))
    .bind(worker_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_job)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn requeue_unstarted_jobs(
    db: &Database,
    worker_id: Uuid,
    now_ms: i64,
) -> Result<Vec<Uuid>, AppError> {
    db.write(move |mut conn| async move {
        let result = async {
            // 已经登记取消请求的任务不能退回队列重派；它们由断线收口逻辑结束。
            let rows = sqlx::query(
                "SELECT id FROM worker_jobs
                 WHERE worker_id = ?1 AND started_at IS NULL
                   AND status IN ('dispatched', 'acknowledged')
                   AND id NOT IN (SELECT worker_job_id FROM worker_job_cancels)",
            )
            .bind(worker_id.to_string())
            .fetch_all(&mut conn)
            .await?;
            let ids = rows
                .iter()
                .map(|row| row_uuid(row, "id"))
                .collect::<Result<Vec<_>, _>>()?;
            sqlx::query(
                "UPDATE worker_jobs
                 SET status = 'queued', worker_id = NULL, lease_until = NULL, dispatched_at = NULL,
                     updated_at = ?1
                 WHERE worker_id = ?2 AND started_at IS NULL
                   AND status IN ('dispatched', 'acknowledged')
                   AND id NOT IN (SELECT worker_job_id FROM worker_job_cancels)",
            )
            .bind(now_ms)
            .bind(worker_id.to_string())
            .execute(&mut conn)
            .await?;
            Ok(ids)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn unknown_started_jobs(
    db: &Database,
    worker_id: Uuid,
    now_ms: i64,
) -> Result<Vec<WorkerJobRecord>, AppError> {
    let error_json = r#"{"code":"UNKNOWN_SIDE_EFFECT","message":"Worker 在任务开始或取消确认前断开，不能确认进程已退出"}"#.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            // 已开始的任务，以及已登记取消请求但尚未收到 JobStarted 的任务，都可能已经启动过进程。
            // 连接断开后无法确认进程树是否退出，只能按 unknown 收口，绝不伪报 cancelled 或自动重派。
            let rows = sqlx::query(&format!(
                "{JOB_SELECT} WHERE worker_id = ?1 AND status IN ('dispatched', 'acknowledged', 'running')
                   AND (started_at IS NOT NULL OR id IN (SELECT worker_job_id FROM worker_job_cancels))"
            ))
            .bind(worker_id.to_string())
            .fetch_all(&mut conn)
            .await?;
            let jobs = rows.iter().map(map_job).collect::<Result<Vec<_>, _>>()?;
            sqlx::query(
                "UPDATE worker_jobs
                 SET status = 'unknown', finished_at = ?1, updated_at = ?1, error_json = ?2
                 WHERE worker_id = ?3 AND status IN ('dispatched', 'acknowledged', 'running')
                   AND (started_at IS NOT NULL OR id IN (SELECT worker_job_id FROM worker_job_cancels))",
            )
            .bind(now_ms)
            .bind(&error_json)
            .bind(worker_id.to_string())
            .execute(&mut conn)
            .await?;
            // 已开始的取消任务无法确认进程树退出时收口为 unknown（不能伪报 cancelled），
            // 并清除其取消请求，之后不再重发 JobCancel 或自动重派。
            sqlx::query(
                "DELETE FROM worker_job_cancels
                 WHERE worker_job_id IN (SELECT id FROM worker_jobs
                                         WHERE worker_id = ?1 AND status = 'unknown')",
            )
            .bind(worker_id.to_string())
            .execute(&mut conn)
            .await?;
            sqlx::query(
                "UPDATE tool_calls
                 SET status = 'unknown', finished_at = ?1, error_json = ?2
                 WHERE id IN (
                    SELECT tool_call_id FROM worker_jobs
                    WHERE worker_id = ?3 AND status = 'unknown' AND finished_at = ?1
                 ) AND status IN ('pending', 'running')",
            )
            .bind(now_ms)
            .bind(&error_json)
            .bind(worker_id.to_string())
            .execute(&mut conn)
            .await?;
            Ok(jobs)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

const JOB_SELECT: &str = "
SELECT id, worker_id, tool_call_id, status, request_json, result_json, idempotency_key,
       lease_until, dispatched_at, started_at, finished_at, created_at, updated_at, error_json
FROM worker_jobs
";

/// 取消一个 Run 关联的 Worker 任务。
///
/// - 尚未派发的 queued 任务直接进入 cancelled；
/// - 已经派发/运行的任务只登记取消请求（worker_job_cancels），状态保持不变，
///   直到 Worker 确认进程树已退出并回传 JobCancelled 才由
///   `confirm_worker_job_cancel` 置为 cancelled；
/// - 返回仍处于在途且已请求取消的任务，调用方据此向 Worker 发送 JobCancel。
///
/// 只有确认取消的 queued 任务同步把 tool_call 置为 cancelled；在途任务的
/// tool_call 保持 pending/running，不提前伪报已停止。
pub async fn cancel_worker_jobs_for_run(
    db: &Database,
    run_id: Uuid,
    now_ms: i64,
) -> Result<Vec<WorkerJobRecord>, AppError> {
    let run_id = run_id.to_string();
    db.write(move |mut conn| async move {
        let result: Result<Vec<WorkerJobRecord>, DbError> = async {
            let error = json!({
                "code": "CANCELLED",
                "message": "任务已取消"
            })
            .to_string();
            // 先记录在途任务的取消请求；状态在回执前保持不变。
            sqlx::query(
                "INSERT OR IGNORE INTO worker_job_cancels (worker_job_id, requested_at)
                 SELECT id, ?1 FROM worker_jobs
                 WHERE status IN ('dispatched', 'acknowledged', 'running')
                   AND tool_call_id IN (SELECT id FROM tool_calls WHERE agent_run_id = ?2)",
            )
            .bind(now_ms)
            .bind(&run_id)
            .execute(&mut conn)
            .await?;
            // 尚未派发的任务没有副作用，可以直接收口为 cancelled。
            sqlx::query(
                "UPDATE worker_jobs
                 SET status = 'cancelled', error_json = ?1, finished_at = ?2, updated_at = ?2
                 WHERE status = 'queued'
                   AND tool_call_id IN (SELECT id FROM tool_calls WHERE agent_run_id = ?3)",
            )
            .bind(&error)
            .bind(now_ms)
            .bind(&run_id)
            .execute(&mut conn)
            .await?;
            sqlx::query(
                "UPDATE tool_calls
                 SET status = 'cancelled', error_json = ?1, finished_at = ?2
                 WHERE agent_run_id = ?3 AND execution_location = 'worker'
                   AND status IN ('pending', 'running')
                   AND id IN (SELECT tool_call_id FROM worker_jobs
                              WHERE tool_call_id IS NOT NULL AND status = 'cancelled')",
            )
            .bind(&error)
            .bind(now_ms)
            .bind(&run_id)
            .execute(&mut conn)
            .await?;
            let rows = sqlx::query(&format!(
                "{JOB_SELECT} WHERE status IN ('dispatched', 'acknowledged', 'running')
                 AND id IN (SELECT worker_job_id FROM worker_job_cancels)
                 AND tool_call_id IN (SELECT id FROM tool_calls WHERE agent_run_id = ?1)
                 ORDER BY created_at ASC"
            ))
            .bind(&run_id)
            .fetch_all(&mut conn)
            .await?;
            rows.iter().map(map_job).collect()
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

/// Worker 连接循环用来把已登记、仍待确认的取消请求以 JobCancel 帧发给指定 Worker。
/// 任务终态仍由 Worker 的 JobCancelled 回执推进，查询本身不改变状态。
pub async fn list_cancelled_worker_jobs(
    db: &Database,
    worker_id: Uuid,
) -> Result<Vec<WorkerJobRecord>, AppError> {
    let worker_id = worker_id.to_string();
    let rows = sqlx::query(&format!(
        "{JOB_SELECT} WHERE worker_id = ?1
           AND status IN ('dispatched', 'acknowledged', 'running')
           AND id IN (SELECT worker_job_id FROM worker_job_cancels)
           ORDER BY updated_at ASC"
    ))
    .bind(&worker_id)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_job)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

/// 该任务是否已登记取消请求且尚未收口。
pub async fn worker_job_cancel_requested(db: &Database, job_id: Uuid) -> Result<bool, AppError> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM worker_job_cancels c JOIN worker_jobs j ON j.id = c.worker_job_id
         WHERE c.worker_job_id = ?1 AND j.status IN ('dispatched', 'acknowledged', 'running')",
    )
    .bind(job_id.to_string())
    .fetch_one(db.read_pool())
    .await
    .map_err(DbError::from)?;
    Ok(count > 0)
}

/// 一个 Run 关联的全部 Worker 任务（按创建时间）。
pub async fn worker_jobs_for_run(
    db: &Database,
    run_id: Uuid,
) -> Result<Vec<WorkerJobRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{JOB_SELECT} WHERE tool_call_id IN (SELECT id FROM tool_calls WHERE agent_run_id = ?1)
         ORDER BY created_at ASC"
    ))
    .bind(run_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_job)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

/// 收到 Worker 对某个已登记取消请求的 JobCancelled 回执后才把任务置为 cancelled。
/// 返回 (更新后的任务, 是否本次完成终态转换)。没有取消请求时返回 Conflict，不伪报成功。
pub async fn confirm_worker_job_cancel(
    db: &Database,
    job_id: Uuid,
    worker_id: Uuid,
    now_ms: i64,
) -> Result<WorkerJobRecord, AppError> {
    db.write(move |mut conn| async move {
        let result: Result<WorkerJobRecord, DbError> = async {
            let row = sqlx::query(&format!("{JOB_SELECT} WHERE id = ?1"))
                .bind(job_id.to_string())
                .fetch_optional(&mut conn)
                .await?
                .ok_or(DbError::NotFound)?;
            let job = map_job(&row)?;
            if job.worker_id != Some(worker_id) {
                return Err(DbError::Conflict("任务不属于这个 Worker".into()));
            }
            if job.status == "cancelled" {
                return Ok(job);
            }
            if !matches!(
                job.status.as_str(),
                "dispatched" | "acknowledged" | "running"
            ) {
                return Err(DbError::Conflict("任务已经结束，不能确认取消".into()));
            }
            let requested: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM worker_job_cancels WHERE worker_job_id = ?1",
            )
            .bind(job_id.to_string())
            .fetch_one(&mut conn)
            .await?;
            if requested == 0 {
                return Err(DbError::Conflict("任务没有待确认的取消请求".into()));
            }
            let error = json!({
                "code": "CANCELLED",
                "message": "任务已取消"
            })
            .to_string();
            let changed = sqlx::query(
                "UPDATE worker_jobs
                 SET status = 'cancelled', error_json = ?1, finished_at = ?2, updated_at = ?2
                 WHERE id = ?3 AND worker_id = ?4
                   AND status IN ('dispatched', 'acknowledged', 'running')",
            )
            .bind(&error)
            .bind(now_ms)
            .bind(job_id.to_string())
            .bind(worker_id.to_string())
            .execute(&mut conn)
            .await?;
            if changed.rows_affected() != 1 {
                return Err(DbError::Conflict("任务状态已变化，不能确认取消".into()));
            }
            sqlx::query(
                "UPDATE tool_calls
                 SET status = 'cancelled', error_json = ?1, finished_at = ?2
                 WHERE id = (SELECT tool_call_id FROM worker_jobs WHERE id = ?3)
                   AND status IN ('pending', 'running')",
            )
            .bind(&error)
            .bind(now_ms)
            .bind(job_id.to_string())
            .execute(&mut conn)
            .await?;
            sqlx::query("DELETE FROM worker_job_cancels WHERE worker_job_id = ?1")
                .bind(job_id.to_string())
                .execute(&mut conn)
                .await?;
            let row = sqlx::query(&format!("{JOB_SELECT} WHERE id = ?1"))
                .bind(job_id.to_string())
                .fetch_one(&mut conn)
                .await?;
            map_job(&row)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

async fn load_pairing(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
) -> Result<PairingRecord, DbError> {
    let row = sqlx::query(
        "SELECT id, name, expires_at, consumed_at, worker_id, created_at
         FROM worker_pairing_codes WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_one(&mut *conn)
    .await?;
    map_pairing(&row)
}

async fn load_worker(conn: &mut sqlx::SqliteConnection, id: Uuid) -> Result<WorkerRecord, DbError> {
    let row = sqlx::query(
        "SELECT id, name, platform, version, status, capabilities_json, last_seen_at,
                registered_at, updated_at
         FROM workers WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_optional(&mut *conn)
    .await?;
    match row {
        Some(row) => map_worker(&row),
        None => Err(DbError::NotFound),
    }
}

async fn load_job(conn: &mut sqlx::SqliteConnection, id: Uuid) -> Result<WorkerJobRecord, DbError> {
    let row = sqlx::query(&format!("{JOB_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_one(&mut *conn)
        .await?;
    map_job(&row)
}

fn map_pairing(row: &sqlx::sqlite::SqliteRow) -> Result<PairingRecord, DbError> {
    Ok(PairingRecord {
        id: row_uuid(row, "id")?,
        name: row.try_get("name")?,
        expires_at: row.try_get("expires_at")?,
        consumed_at: row.try_get("consumed_at")?,
        worker_id: row_opt_uuid(row, "worker_id")?,
        created_at: row.try_get("created_at")?,
    })
}

fn map_worker(row: &sqlx::sqlite::SqliteRow) -> Result<WorkerRecord, DbError> {
    Ok(WorkerRecord {
        id: row_uuid(row, "id")?,
        name: row.try_get("name")?,
        platform: row.try_get("platform")?,
        version: row.try_get("version")?,
        status: row.try_get("status")?,
        capabilities_json: row.try_get("capabilities_json")?,
        last_seen_at: row.try_get("last_seen_at")?,
        registered_at: row.try_get("registered_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn map_job(row: &sqlx::sqlite::SqliteRow) -> Result<WorkerJobRecord, DbError> {
    Ok(WorkerJobRecord {
        id: row_uuid(row, "id")?,
        worker_id: row_opt_uuid(row, "worker_id")?,
        tool_call_id: row_opt_uuid(row, "tool_call_id")?,
        status: row.try_get("status")?,
        request_json: row.try_get("request_json")?,
        result_json: row.try_get("result_json")?,
        idempotency_key: row.try_get("idempotency_key")?,
        lease_until: row.try_get("lease_until")?,
        dispatched_at: row.try_get("dispatched_at")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        error_json: row.try_get("error_json")?,
    })
}
