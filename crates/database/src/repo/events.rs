//! 事件先落库。外部 ID 相同的事件返回原记录，不另插一行。

use personal_agent_common::{new_id, AppError, Uuid};
use serde::Serialize;
use sqlx::{Connection, Row};

use super::util::{not_found, require_json, row_opt_uuid, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone)]
pub struct NewEvent {
    pub source_type: String,
    pub source_name: String,
    pub event_type: String,
    pub external_event_id: Option<String>,
    pub payload_json: String,
    pub payload_hash: String,
    pub received_at: i64,
    pub dedup_since_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct EventRecord {
    pub id: Uuid,
    pub source_type: String,
    pub source_name: String,
    pub event_type: String,
    pub external_event_id: Option<String>,
    pub payload_json: String,
    pub payload_hash: String,
    pub status: String,
    pub received_at: i64,
    pub processed_at: Option<i64>,
    pub error_json: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NewTrigger {
    pub name: String,
    pub trigger_type: String,
    pub target_agent_id: Option<Uuid>,
    pub rule_json: String,
    pub task_template_json: String,
    pub approval_policy: String,
    pub now_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct TriggerRecord {
    pub id: Uuid,
    pub name: String,
    pub trigger_type: String,
    pub status: String,
    pub target_agent_id: Option<Uuid>,
    pub rule_json: String,
    pub task_template_json: String,
    pub approval_policy: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DeliveryRecord {
    pub id: Uuid,
    pub event_id: Uuid,
    pub trigger_id: Uuid,
    pub status: String,
    pub matched_at: i64,
    pub task_id: Option<Uuid>,
    pub error_json: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NewSubscription {
    pub trigger_id: Option<Uuid>,
    pub provider: String,
    pub external_resource: String,
    pub secret_ref: String,
    pub now_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SubscriptionRecord {
    pub id: Uuid,
    pub trigger_id: Option<Uuid>,
    pub provider: String,
    pub external_resource: String,
    pub secret_ref: String,
    pub status: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct OutboxRecord {
    pub id: Uuid,
    pub event_type: String,
    pub aggregate_type: String,
    pub aggregate_id: Uuid,
    pub payload_json: String,
    pub status: String,
    pub attempts: i64,
    pub available_at: i64,
    pub lease_until: Option<i64>,
    pub created_at: i64,
    pub delivered_at: Option<i64>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ScheduledJobRecord {
    pub id: Uuid,
    pub trigger_id: Option<Uuid>,
    pub schedule_type: String,
    pub schedule_expression: String,
    pub timezone: String,
    pub misfire_policy: String,
    pub next_run_at: Option<i64>,
    pub last_run_at: Option<i64>,
    pub status: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone)]
pub struct NewScheduledJob {
    pub trigger_id: Uuid,
    pub schedule_type: String,
    pub schedule_expression: String,
    pub timezone: String,
    pub misfire_policy: String,
    pub next_run_at: Option<i64>,
    pub now_ms: i64,
}

const EVENT_SELECT: &str = "
SELECT id, source_type, source_name, event_type, external_event_id, payload_json, payload_hash,
       status, received_at, processed_at, error_json
FROM events
";

pub async fn insert_event(
    db: &Database,
    new_event: NewEvent,
) -> Result<(EventRecord, bool), AppError> {
    validate_source(&new_event.source_type)?;
    require_json(&new_event.payload_json, "payload_json")?;
    if new_event.source_name.trim().is_empty() || new_event.event_type.trim().is_empty() {
        return Err(AppError::Validation {
            message: "事件来源和类型不能为空".into(),
        });
    }
    let id = new_id();
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            if let Some(existing) = find_duplicate(&mut tx, &new_event).await? {
                tx.commit().await?;
                return Ok((existing, false));
            }
            let external = new_event
                .external_event_id
                .as_deref()
                .filter(|value| !value.is_empty());
            let inserted = sqlx::query(
                "INSERT INTO events (
                    id, source_type, source_name, event_type, external_event_id, payload_json,
                    payload_hash, status, received_at, processed_at, error_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'received', ?8, NULL, NULL)",
            )
            .bind(id.to_string())
            .bind(&new_event.source_type)
            .bind(new_event.source_name.trim())
            .bind(new_event.event_type.trim())
            .bind(external)
            .bind(&new_event.payload_json)
            .bind(&new_event.payload_hash)
            .bind(new_event.received_at)
            .execute(tx.as_mut())
            .await;
            if let Err(err) = inserted {
                let db_err = DbError::from(err);
                if matches!(db_err, DbError::Conflict(_)) {
                    drop(tx);
                    if let Some(existing) = find_duplicate(&mut conn, &new_event).await? {
                        return Ok((existing, false));
                    }
                }
                return Err(db_err);
            }
            tx.commit().await?;
            Ok((load_event_conn(&mut conn, id).await?, true))
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn get_event(db: &Database, id: Uuid) -> Result<EventRecord, AppError> {
    let row = sqlx::query(&format!("{EVENT_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_event(&row))
        .transpose()?
        .ok_or_else(|| not_found("事件", id))
}

pub async fn list_events_by_status(
    db: &Database,
    statuses: &[&str],
) -> Result<Vec<EventRecord>, AppError> {
    if statuses.is_empty() {
        return Ok(Vec::new());
    }
    let placeholders = statuses
        .iter()
        .enumerate()
        .map(|(index, _)| format!("?{}", index + 1))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("{EVENT_SELECT} WHERE status IN ({placeholders}) ORDER BY received_at ASC");
    let mut query = sqlx::query(&sql);
    for status in statuses {
        query = query.bind(*status);
    }
    let rows = query
        .fetch_all(db.read_pool())
        .await
        .map_err(DbError::from)?;
    rows.iter()
        .map(map_event)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn set_event_status(
    db: &Database,
    id: Uuid,
    status: &str,
    processed_at: Option<i64>,
    error_json: Option<String>,
) -> Result<EventRecord, AppError> {
    validate_event_status(status)?;
    if let Some(json) = &error_json {
        require_json(json, "error_json")?;
    }
    let status = status.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "UPDATE events
                 SET status = ?1, processed_at = ?2, error_json = ?3
                 WHERE id = ?4",
            )
            .bind(&status)
            .bind(processed_at)
            .bind(&error_json)
            .bind(id.to_string())
            .execute(&mut conn)
            .await?;
            load_event_conn(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn insert_trigger(
    db: &Database,
    new_trigger: NewTrigger,
) -> Result<TriggerRecord, AppError> {
    require_json(&new_trigger.rule_json, "rule_json")?;
    require_json(&new_trigger.task_template_json, "task_template_json")?;
    if new_trigger.name.trim().is_empty() {
        return Err(AppError::Validation {
            message: "触发器名称不能为空".into(),
        });
    }
    if !matches!(new_trigger.approval_policy.as_str(), "none" | "required") {
        return Err(AppError::Validation {
            message: "approval_policy 只能是 none 或 required".into(),
        });
    }
    let id = new_id();
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                sqlx::query(
                    "INSERT INTO triggers (
                        id, name, trigger_type, status, target_agent_id, rule_json,
                        task_template_json, approval_policy, rate_limit_json, created_at, updated_at
                    ) VALUES (?1, ?2, ?3, 'enabled', ?4, ?5, ?6, ?7, '{}', ?8, ?8)",
                )
                .bind(id.to_string())
                .bind(new_trigger.name.trim())
                .bind(&new_trigger.trigger_type)
                .bind(new_trigger.target_agent_id.map(|value| value.to_string()))
                .bind(&new_trigger.rule_json)
                .bind(&new_trigger.task_template_json)
                .bind(&new_trigger.approval_policy)
                .bind(new_trigger.now_ms)
                .execute(&mut conn)
                .await?;
                load_trigger_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(record)
}

pub async fn get_trigger(db: &Database, id: Uuid) -> Result<TriggerRecord, AppError> {
    let row = sqlx::query(
        "SELECT id, name, trigger_type, status, target_agent_id, rule_json, task_template_json,
                approval_policy, created_at, updated_at
         FROM triggers WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    row.map(|row| map_trigger(&row))
        .transpose()?
        .ok_or_else(|| not_found("触发器", id))
}

pub async fn list_triggers(db: &Database) -> Result<Vec<TriggerRecord>, AppError> {
    let rows = sqlx::query(
        "SELECT id, name, trigger_type, status, target_agent_id, rule_json, task_template_json,
                approval_policy, created_at, updated_at
         FROM triggers ORDER BY created_at ASC",
    )
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_trigger)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn list_enabled_triggers(db: &Database) -> Result<Vec<TriggerRecord>, AppError> {
    let rows = sqlx::query(
        "SELECT id, name, trigger_type, status, target_agent_id, rule_json, task_template_json,
                approval_policy, created_at, updated_at
         FROM triggers WHERE status = 'enabled' ORDER BY created_at ASC",
    )
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_trigger)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn insert_delivery(
    db: &Database,
    event_id: Uuid,
    trigger_id: Uuid,
    status: &str,
    matched_at: i64,
    error_json: Option<String>,
) -> Result<DeliveryRecord, AppError> {
    validate_delivery_status(status)?;
    if let Some(json) = &error_json {
        require_json(json, "error_json")?;
    }
    let id = new_id();
    let status = status.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "INSERT INTO trigger_deliveries (
                    id, event_id, trigger_id, status, matched_at, task_id, error_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6)",
            )
            .bind(id.to_string())
            .bind(event_id.to_string())
            .bind(trigger_id.to_string())
            .bind(&status)
            .bind(matched_at)
            .bind(&error_json)
            .execute(&mut conn)
            .await?;
            load_delivery_conn(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn list_deliveries(
    db: &Database,
    event_id: Uuid,
) -> Result<Vec<DeliveryRecord>, AppError> {
    let rows = sqlx::query(
        "SELECT id, event_id, trigger_id, status, matched_at, task_id, error_json
         FROM trigger_deliveries WHERE event_id = ?1 ORDER BY matched_at ASC",
    )
    .bind(event_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_delivery)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn list_deliveries_missing_outbox(
    db: &Database,
) -> Result<Vec<DeliveryRecord>, AppError> {
    let rows = sqlx::query(
        "SELECT d.id, d.event_id, d.trigger_id, d.status, d.matched_at, d.task_id, d.error_json
         FROM trigger_deliveries d
         WHERE d.status IN ('matched', 'dispatched')
           AND NOT EXISTS (
               SELECT 1 FROM outbox o WHERE o.aggregate_id = d.id
           )
         ORDER BY d.matched_at ASC",
    )
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_delivery)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn count_unknown_side_effects(db: &Database) -> Result<i64, AppError> {
    let count: i64 = sqlx::query_scalar(
        "SELECT
            (SELECT COUNT(*) FROM agent_runs WHERE status = 'unknown')
          + (SELECT COUNT(*) FROM tool_calls WHERE status = 'unknown')
          + (SELECT COUNT(*) FROM worker_jobs WHERE status = 'unknown')
          + (SELECT COUNT(*) FROM outbox
             WHERE status = 'failed'
               AND (last_error LIKE 'unknown:%' OR last_error LIKE '%不自动重试%'))",
    )
    .fetch_one(db.read_pool())
    .await
    .map_err(DbError::from)?;
    Ok(count)
}

pub async fn set_delivery_status(
    db: &Database,
    id: Uuid,
    status: &str,
    error_json: Option<String>,
) -> Result<DeliveryRecord, AppError> {
    validate_delivery_status(status)?;
    if let Some(json) = &error_json {
        require_json(json, "error_json")?;
    }
    let status = status.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query("UPDATE trigger_deliveries SET status = ?1, error_json = ?2 WHERE id = ?3")
                .bind(&status)
                .bind(&error_json)
                .bind(id.to_string())
                .execute(&mut conn)
                .await?;
            load_delivery_conn(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn insert_subscription(
    db: &Database,
    new_subscription: NewSubscription,
) -> Result<SubscriptionRecord, AppError> {
    if !is_env_name(&new_subscription.secret_ref) {
        return Err(AppError::Validation {
            message: "secret_ref 必须是环境变量名，不能是密钥本身".into(),
        });
    }
    if new_subscription.provider.trim().is_empty() {
        return Err(AppError::Validation {
            message: "订阅提供方不能为空".into(),
        });
    }
    let id = new_id();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "INSERT INTO subscriptions (
                    id, trigger_id, provider, external_resource, config_json, secret_ref, status,
                    created_at, updated_at
                ) VALUES (?1, ?2, ?3, ?4, '{}', ?5, 'active', ?6, ?6)",
            )
            .bind(id.to_string())
            .bind(new_subscription.trigger_id.map(|value| value.to_string()))
            .bind(new_subscription.provider.trim())
            .bind(new_subscription.external_resource.trim())
            .bind(&new_subscription.secret_ref)
            .bind(new_subscription.now_ms)
            .execute(&mut conn)
            .await?;
            let row = sqlx::query(
                "SELECT id, trigger_id, provider, external_resource, secret_ref, status,
                        created_at, updated_at
                 FROM subscriptions WHERE id = ?1",
            )
            .bind(id.to_string())
            .fetch_one(&mut conn)
            .await?;
            map_subscription(&row)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn find_active_subscription(
    db: &Database,
    provider: &str,
    external_resource: &str,
) -> Result<Option<SubscriptionRecord>, AppError> {
    let row = sqlx::query(
        "SELECT id, trigger_id, provider, external_resource, secret_ref, status, created_at, updated_at
         FROM subscriptions
         WHERE provider = ?1 AND external_resource = ?2 AND status = 'active'
         ORDER BY created_at ASC LIMIT 1",
    )
    .bind(provider)
    .bind(external_resource)
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    row.map(|row| map_subscription(&row))
        .transpose()
        .map_err(AppError::from)
}

pub async fn enqueue_outbox(
    db: &Database,
    event_type: &str,
    aggregate_type: &str,
    aggregate_id: Uuid,
    payload_json: &str,
    available_at: i64,
) -> Result<OutboxRecord, AppError> {
    require_json(payload_json, "payload_json")?;
    let id = new_id();
    let event_type = event_type.to_string();
    let aggregate_type = aggregate_type.to_string();
    let payload_json = payload_json.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "INSERT INTO outbox (
                    id, event_type, aggregate_type, aggregate_id, payload_json, status, attempts,
                    available_at, lease_until, created_at, delivered_at, last_error
                ) VALUES (?1, ?2, ?3, ?4, ?5, 'pending', 0, ?6, NULL, ?6, NULL, NULL)",
            )
            .bind(id.to_string())
            .bind(&event_type)
            .bind(&aggregate_type)
            .bind(aggregate_id.to_string())
            .bind(&payload_json)
            .bind(available_at)
            .execute(&mut conn)
            .await?;
            load_outbox_conn(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn claim_outbox(
    db: &Database,
    now_ms: i64,
    lease_ms: i64,
    limit: i64,
) -> Result<Vec<OutboxRecord>, AppError> {
    let lease_until = now_ms.saturating_add(lease_ms);
    db.write(move |mut conn| async move {
        let result = async {
            let rows = sqlx::query(
                "WITH due AS (
                    SELECT id FROM outbox
                    WHERE (status = 'pending' AND available_at <= ?1)
                       OR (status = 'leased' AND lease_until IS NOT NULL AND lease_until < ?1)
                    ORDER BY created_at ASC
                    LIMIT ?2
                 )
                 UPDATE outbox
                 SET status = 'leased', attempts = attempts + 1, lease_until = ?3
                 WHERE id IN (SELECT id FROM due)
                 RETURNING id, event_type, aggregate_type, aggregate_id, payload_json, status,
                           attempts, available_at, lease_until, created_at, delivered_at, last_error",
            )
            .bind(now_ms)
            .bind(limit)
            .bind(lease_until)
            .fetch_all(&mut conn)
            .await?;
            rows.iter().map(map_outbox).collect::<Result<Vec<_>, _>>()
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn finish_outbox(
    db: &Database,
    id: Uuid,
    status: &str,
    payload_json: Option<String>,
    last_error: Option<String>,
    now_ms: i64,
) -> Result<OutboxRecord, AppError> {
    if !matches!(status, "delivered" | "failed" | "pending") {
        return Err(AppError::Validation {
            message: "outbox 状态只能改为 delivered、failed 或 pending".into(),
        });
    }
    if let Some(json) = &payload_json {
        require_json(json, "payload_json")?;
    }
    let status = status.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "UPDATE outbox
                 SET status = ?1,
                     payload_json = COALESCE(?2, payload_json),
                     last_error = ?3,
                     delivered_at = CASE WHEN ?1 = 'delivered' THEN ?4 ELSE NULL END,
                     lease_until = NULL,
                     available_at = CASE WHEN ?1 = 'pending' THEN ?4 ELSE available_at END
                 WHERE id = ?5",
            )
            .bind(&status)
            .bind(&payload_json)
            .bind(&last_error)
            .bind(now_ms)
            .bind(id.to_string())
            .execute(&mut conn)
            .await?;
            load_outbox_conn(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn requeue_outbox(
    db: &Database,
    id: Uuid,
    available_at: i64,
) -> Result<OutboxRecord, AppError> {
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "UPDATE outbox
                 SET status = 'pending', lease_until = NULL, available_at = ?1,
                     attempts = MAX(attempts - 1, 0)
                 WHERE id = ?2",
            )
            .bind(available_at)
            .bind(id.to_string())
            .execute(&mut conn)
            .await?;
            load_outbox_conn(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn get_outbox(db: &Database, id: Uuid) -> Result<OutboxRecord, AppError> {
    let row = sqlx::query(
        "SELECT id, event_type, aggregate_type, aggregate_id, payload_json, status, attempts,
                available_at, lease_until, created_at, delivered_at, last_error
         FROM outbox WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    match row {
        Some(row) => map_outbox(&row).map_err(AppError::from),
        None => Err(not_found("Outbox 记录", id)),
    }
}

pub async fn list_outbox_for_aggregate(
    db: &Database,
    aggregate_id: Uuid,
) -> Result<Vec<OutboxRecord>, AppError> {
    let rows = sqlx::query(
        "SELECT id, event_type, aggregate_type, aggregate_id, payload_json, status, attempts,
                available_at, lease_until, created_at, delivered_at, last_error
         FROM outbox WHERE aggregate_id = ?1 ORDER BY created_at ASC",
    )
    .bind(aggregate_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_outbox)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn insert_scheduled_job(
    db: &Database,
    job: NewScheduledJob,
) -> Result<ScheduledJobRecord, AppError> {
    validate_schedule(&job.schedule_type, &job.misfire_policy, &job.timezone)?;
    let id = new_id();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "INSERT INTO scheduled_jobs (
                    id, trigger_id, schedule_type, schedule_expression, timezone, misfire_policy,
                    next_run_at, last_run_at, status, created_at, updated_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, 'active', ?8, ?8)",
            )
            .bind(id.to_string())
            .bind(job.trigger_id.to_string())
            .bind(&job.schedule_type)
            .bind(&job.schedule_expression)
            .bind(job.timezone.trim())
            .bind(&job.misfire_policy)
            .bind(job.next_run_at)
            .bind(job.now_ms)
            .execute(&mut conn)
            .await?;
            load_job_conn(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn list_scheduled_jobs(db: &Database) -> Result<Vec<ScheduledJobRecord>, AppError> {
    let rows = sqlx::query(
        "SELECT id, trigger_id, schedule_type, schedule_expression, timezone, misfire_policy,
                next_run_at, last_run_at, status, created_at, updated_at
         FROM scheduled_jobs ORDER BY created_at ASC",
    )
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_job)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn list_due_jobs(
    db: &Database,
    now_ms: i64,
) -> Result<Vec<ScheduledJobRecord>, AppError> {
    let rows = sqlx::query(
        "SELECT id, trigger_id, schedule_type, schedule_expression, timezone, misfire_policy,
                next_run_at, last_run_at, status, created_at, updated_at
         FROM scheduled_jobs
         WHERE status = 'active' AND next_run_at IS NOT NULL AND next_run_at <= ?1
         ORDER BY next_run_at ASC",
    )
    .bind(now_ms)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_job)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn update_scheduled_job(
    db: &Database,
    id: Uuid,
    status: &str,
    next_run_at: Option<i64>,
    last_run_at: Option<i64>,
    now_ms: i64,
) -> Result<ScheduledJobRecord, AppError> {
    if !matches!(status, "active" | "paused" | "completed" | "disabled") {
        return Err(AppError::Validation {
            message: "调度状态不在允许范围内".into(),
        });
    }
    let status = status.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "UPDATE scheduled_jobs
                 SET status = ?1, next_run_at = ?2, last_run_at = COALESCE(?3, last_run_at),
                     updated_at = ?4
                 WHERE id = ?5",
            )
            .bind(&status)
            .bind(next_run_at)
            .bind(last_run_at)
            .bind(now_ms)
            .bind(id.to_string())
            .execute(&mut conn)
            .await?;
            load_job_conn(&mut conn, id).await
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn insert_occurrence(
    db: &Database,
    job_id: Uuid,
    scheduled_for: i64,
    status: &str,
    now_ms: i64,
) -> Result<(), AppError> {
    if !matches!(status, "pending" | "fired" | "skipped" | "failed") {
        return Err(AppError::Validation {
            message: "调度发生记录的状态不在允许范围内".into(),
        });
    }
    let id = new_id();
    let status = status.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            sqlx::query(
                "INSERT INTO scheduled_occurrences (
                    id, scheduled_job_id, scheduled_for, status, task_id, created_at, completed_at
                ) VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?5)
                ON CONFLICT (scheduled_job_id, scheduled_for) DO NOTHING",
            )
            .bind(id.to_string())
            .bind(job_id.to_string())
            .bind(scheduled_for)
            .bind(&status)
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

pub async fn list_occurrences(db: &Database, job_id: Uuid) -> Result<Vec<(i64, String)>, AppError> {
    let rows = sqlx::query(
        "SELECT scheduled_for, status FROM scheduled_occurrences
         WHERE scheduled_job_id = ?1 ORDER BY scheduled_for ASC",
    )
    .bind(job_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(|row| {
            Ok((
                row.try_get("scheduled_for").map_err(DbError::from)?,
                row.try_get("status").map_err(DbError::from)?,
            ))
        })
        .collect::<Result<Vec<_>, AppError>>()
}

fn validate_source(value: &str) -> Result<(), AppError> {
    match value {
        "user" | "github" | "webhook" | "scheduler" | "reconciliation" | "worker" | "agent"
        | "system" => Ok(()),
        _ => Err(AppError::Validation {
            message: "事件来源类型不在允许范围内".into(),
        }),
    }
}

fn validate_event_status(value: &str) -> Result<(), AppError> {
    match value {
        "received" | "processing" | "processed" | "failed" | "ignored" => Ok(()),
        _ => Err(AppError::Validation {
            message: "事件状态不在允许范围内".into(),
        }),
    }
}

fn validate_delivery_status(value: &str) -> Result<(), AppError> {
    match value {
        "matched" | "dispatched" | "succeeded" | "failed" | "skipped" => Ok(()),
        _ => Err(AppError::Validation {
            message: "投递状态不在允许范围内".into(),
        }),
    }
}

fn validate_schedule(schedule_type: &str, policy: &str, timezone: &str) -> Result<(), AppError> {
    if !matches!(schedule_type, "once" | "interval" | "cron") {
        return Err(AppError::Validation {
            message: "schedule_type 只能是 once、interval 或 cron".into(),
        });
    }
    if !matches!(policy, "skip" | "fire_once" | "fire_all") {
        return Err(AppError::Validation {
            message: "misfire_policy 只能是 skip、fire_once 或 fire_all".into(),
        });
    }
    if timezone.trim().is_empty() {
        return Err(AppError::Validation {
            message: "时区不能为空".into(),
        });
    }
    Ok(())
}

fn is_env_name(value: &str) -> bool {
    let mut chars = value.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {}
        _ => return false,
    }
    !value.is_empty()
        && value.len() <= 128
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

async fn find_duplicate(
    conn: &mut sqlx::SqliteConnection,
    new_event: &NewEvent,
) -> Result<Option<EventRecord>, DbError> {
    if let Some(external) = new_event.external_event_id.as_deref() {
        if !external.is_empty() {
            let row = sqlx::query(&format!(
                "{EVENT_SELECT} WHERE source_name = ?1 AND external_event_id = ?2"
            ))
            .bind(new_event.source_name.trim())
            .bind(external)
            .fetch_optional(&mut *conn)
            .await?;
            if let Some(row) = row {
                return Ok(Some(map_event(&row)?));
            }
        }
    }
    if let Some(since) = new_event.dedup_since_ms {
        let row = sqlx::query(&format!(
            "{EVENT_SELECT} WHERE source_name = ?1 AND payload_hash = ?2 AND received_at >= ?3
             ORDER BY received_at ASC LIMIT 1"
        ))
        .bind(new_event.source_name.trim())
        .bind(&new_event.payload_hash)
        .bind(since)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(row) = row {
            return Ok(Some(map_event(&row)?));
        }
    }
    Ok(None)
}

async fn load_event_conn(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
) -> Result<EventRecord, DbError> {
    let row = sqlx::query(&format!("{EVENT_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_one(&mut *conn)
        .await?;
    map_event(&row)
}

async fn load_trigger_conn(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
) -> Result<TriggerRecord, DbError> {
    let row = sqlx::query(
        "SELECT id, name, trigger_type, status, target_agent_id, rule_json, task_template_json,
                approval_policy, created_at, updated_at
         FROM triggers WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_one(&mut *conn)
    .await?;
    map_trigger(&row)
}

async fn load_delivery_conn(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
) -> Result<DeliveryRecord, DbError> {
    let row = sqlx::query(
        "SELECT id, event_id, trigger_id, status, matched_at, task_id, error_json
         FROM trigger_deliveries WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_one(&mut *conn)
    .await?;
    map_delivery(&row)
}

async fn load_outbox_conn(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
) -> Result<OutboxRecord, DbError> {
    let row = sqlx::query(
        "SELECT id, event_type, aggregate_type, aggregate_id, payload_json, status, attempts,
                available_at, lease_until, created_at, delivered_at, last_error
         FROM outbox WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_one(&mut *conn)
    .await?;
    map_outbox(&row)
}

async fn load_job_conn(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
) -> Result<ScheduledJobRecord, DbError> {
    let row = sqlx::query(
        "SELECT id, trigger_id, schedule_type, schedule_expression, timezone, misfire_policy,
                next_run_at, last_run_at, status, created_at, updated_at
         FROM scheduled_jobs WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_one(&mut *conn)
    .await?;
    map_job(&row)
}

fn map_event(row: &sqlx::sqlite::SqliteRow) -> Result<EventRecord, DbError> {
    Ok(EventRecord {
        id: row_uuid(row, "id")?,
        source_type: row.try_get("source_type")?,
        source_name: row.try_get("source_name")?,
        event_type: row.try_get("event_type")?,
        external_event_id: row.try_get("external_event_id")?,
        payload_json: row.try_get("payload_json")?,
        payload_hash: row.try_get("payload_hash")?,
        status: row.try_get("status")?,
        received_at: row.try_get("received_at")?,
        processed_at: row.try_get("processed_at")?,
        error_json: row.try_get("error_json")?,
    })
}

fn map_trigger(row: &sqlx::sqlite::SqliteRow) -> Result<TriggerRecord, DbError> {
    Ok(TriggerRecord {
        id: row_uuid(row, "id")?,
        name: row.try_get("name")?,
        trigger_type: row.try_get("trigger_type")?,
        status: row.try_get("status")?,
        target_agent_id: row_opt_uuid(row, "target_agent_id")?,
        rule_json: row.try_get("rule_json")?,
        task_template_json: row.try_get("task_template_json")?,
        approval_policy: row.try_get("approval_policy")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn map_delivery(row: &sqlx::sqlite::SqliteRow) -> Result<DeliveryRecord, DbError> {
    Ok(DeliveryRecord {
        id: row_uuid(row, "id")?,
        event_id: row_uuid(row, "event_id")?,
        trigger_id: row_uuid(row, "trigger_id")?,
        status: row.try_get("status")?,
        matched_at: row.try_get("matched_at")?,
        task_id: row_opt_uuid(row, "task_id")?,
        error_json: row.try_get("error_json")?,
    })
}

fn map_subscription(row: &sqlx::sqlite::SqliteRow) -> Result<SubscriptionRecord, DbError> {
    Ok(SubscriptionRecord {
        id: row_uuid(row, "id")?,
        trigger_id: row_opt_uuid(row, "trigger_id")?,
        provider: row.try_get("provider")?,
        external_resource: row.try_get("external_resource")?,
        secret_ref: row.try_get("secret_ref")?,
        status: row.try_get("status")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn map_outbox(row: &sqlx::sqlite::SqliteRow) -> Result<OutboxRecord, DbError> {
    Ok(OutboxRecord {
        id: row_uuid(row, "id")?,
        event_type: row.try_get("event_type")?,
        aggregate_type: row.try_get("aggregate_type")?,
        aggregate_id: row_uuid(row, "aggregate_id")?,
        payload_json: row.try_get("payload_json")?,
        status: row.try_get("status")?,
        attempts: row.try_get("attempts")?,
        available_at: row.try_get("available_at")?,
        lease_until: row.try_get("lease_until")?,
        created_at: row.try_get("created_at")?,
        delivered_at: row.try_get("delivered_at")?,
        last_error: row.try_get("last_error")?,
    })
}

fn map_job(row: &sqlx::sqlite::SqliteRow) -> Result<ScheduledJobRecord, DbError> {
    Ok(ScheduledJobRecord {
        id: row_uuid(row, "id")?,
        trigger_id: row_opt_uuid(row, "trigger_id")?,
        schedule_type: row.try_get("schedule_type")?,
        schedule_expression: row.try_get("schedule_expression")?,
        timezone: row.try_get("timezone")?,
        misfire_policy: row.try_get("misfire_policy")?,
        next_run_at: row.try_get("next_run_at")?,
        last_run_at: row.try_get("last_run_at")?,
        status: row.try_get("status")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}
