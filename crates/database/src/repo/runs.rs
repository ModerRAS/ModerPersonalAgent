use personal_agent_common::{can_transition_run, new_id, AppError, RunStatus, Uuid, WaitReason};
use serde::Serialize;
use sqlx::{Connection, Row, SqliteConnection};

use super::messages::{insert_message_tx, MessageRecord, NewMessage};
use super::util::{row_opt_uuid, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone, Serialize)]
pub struct RunRecord {
    pub id: Uuid,
    pub agent_id: Uuid,
    pub agent_version_id: Uuid,
    pub thread_id: Uuid,
    pub task_id: Option<Uuid>,
    pub task_step_id: Option<Uuid>,
    pub parent_run_id: Option<Uuid>,
    pub fork_type: String,
    pub trigger_type: String,
    pub status: RunStatus,
    pub wait_reason: Option<WaitReason>,
    pub input_json: Option<String>,
    pub result_json: Option<String>,
    pub error_json: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
    pub execution_revision: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct TransitionRecord {
    pub id: Uuid,
    pub agent_run_id: Uuid,
    pub from_status: Option<String>,
    pub to_status: String,
    pub reason: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct NewRun {
    pub agent_id: Uuid,
    pub agent_version_id: Uuid,
    pub thread_id: Uuid,
    pub task_id: Option<Uuid>,
    pub task_step_id: Option<Uuid>,
    pub parent_run_id: Option<Uuid>,
    pub fork_type: String,
    pub trigger_type: String,
    pub input_json: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct Transition {
    pub to: RunStatus,
    pub reason: String,
    pub now_ms: i64,
    pub wait_reason: Option<WaitReason>,
    pub error_json: Option<String>,
    pub result_json: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RunFinish {
    pub run_id: Uuid,
    pub now_ms: i64,
    pub desired_status: RunStatus,
    pub reason: String,
    pub result_json: Option<String>,
    pub error_json: Option<String>,
    pub assistant: Option<NewMessage>,
    pub model_request_id: Uuid,
    pub model_status: String,
    pub provider_request_id: Option<String>,
    pub response_metadata_json: Option<String>,
    pub latency_ms: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cached_tokens: i64,
    pub reasoning_tokens: i64,
    pub cost_microunits: i64,
    pub currency: String,
    pub model_error_json: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RunFinishResult {
    pub run: RunRecord,
    pub assistant_message: Option<MessageRecord>,
    pub status_applied: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    pub interrupted: Vec<Uuid>,
    pub unknown: Vec<Uuid>,
    pub orphaned_pending: Vec<Uuid>,
}

const RUN_SELECT: &str = "
SELECT id, agent_id, agent_version_id, thread_id, task_id, task_step_id, parent_run_id,
       fork_type, trigger_type, status, wait_reason, input_json, result_json, error_json,
       created_at, updated_at, started_at, finished_at, execution_revision
FROM agent_runs
";

pub async fn insert_run(db: &Database, new_run: NewRun) -> Result<RunRecord, AppError> {
    validate_fork(&new_run.fork_type)?;
    validate_trigger(&new_run.trigger_type)?;
    if let Some(json) = &new_run.input_json {
        serde_json::from_str::<serde_json::Value>(json).map_err(|_| AppError::Validation {
            message: "input_json 不是有效的 JSON".into(),
        })?;
    }
    let id = new_id();
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                let mut tx = conn.begin().await?;
                sqlx::query(
                    "INSERT INTO agent_runs (
                        id, agent_id, agent_version_id, thread_id, task_id, task_step_id,
                        parent_run_id, fork_type, trigger_type, status, wait_reason, input_json,
                        result_json, error_json, created_at, updated_at, started_at, finished_at,
                        execution_revision
                    ) VALUES (
                        ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'pending', NULL, ?10,
                        NULL, NULL, ?11, ?11, NULL, NULL, 0
                    )",
                )
                .bind(id.to_string())
                .bind(new_run.agent_id.to_string())
                .bind(new_run.agent_version_id.to_string())
                .bind(new_run.thread_id.to_string())
                .bind(new_run.task_id.map(|value| value.to_string()))
                .bind(new_run.task_step_id.map(|value| value.to_string()))
                .bind(new_run.parent_run_id.map(|value| value.to_string()))
                .bind(&new_run.fork_type)
                .bind(&new_run.trigger_type)
                .bind(&new_run.input_json)
                .bind(new_run.created_at)
                .execute(tx.as_mut())
                .await?;
                insert_transition(
                    &mut tx,
                    id,
                    None,
                    RunStatus::Pending,
                    None,
                    new_run.created_at,
                )
                .await?;
                tx.commit().await?;
                load_run_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(record)
}

pub async fn get_run(db: &Database, id: Uuid) -> Result<RunRecord, AppError> {
    let row = sqlx::query(&format!("{RUN_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_run(&row))
        .transpose()?
        .ok_or_else(|| AppError::NotFound {
            resource: "Agent Run",
            id: id.to_string(),
        })
}

pub async fn latest_run_for_step(
    db: &Database,
    step_id: Uuid,
) -> Result<Option<RunRecord>, AppError> {
    let row = sqlx::query(&format!(
        "{RUN_SELECT} WHERE task_step_id = ?1 ORDER BY created_at DESC LIMIT 1"
    ))
    .bind(step_id.to_string())
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    row.map(|row| map_run(&row))
        .transpose()
        .map_err(AppError::from)
}

pub async fn list_runs_for_task(db: &Database, task_id: Uuid) -> Result<Vec<RunRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{RUN_SELECT} WHERE task_id = ?1 ORDER BY created_at ASC"
    ))
    .bind(task_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_run)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn list_runs(
    db: &Database,
    thread_id: Option<Uuid>,
    limit: i64,
    offset: i64,
) -> Result<Vec<RunRecord>, AppError> {
    let rows = match thread_id {
        Some(thread_id) => {
            sqlx::query(&format!(
                "{RUN_SELECT} WHERE thread_id = ?1 ORDER BY created_at DESC LIMIT ?2 OFFSET ?3"
            ))
            .bind(thread_id.to_string())
            .bind(limit)
            .bind(offset)
            .fetch_all(db.read_pool())
            .await
        }
        None => {
            sqlx::query(&format!(
                "{RUN_SELECT} ORDER BY created_at DESC LIMIT ?1 OFFSET ?2"
            ))
            .bind(limit)
            .bind(offset)
            .fetch_all(db.read_pool())
            .await
        }
    }
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_run)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn list_transitions(
    db: &Database,
    run_id: Uuid,
) -> Result<Vec<TransitionRecord>, AppError> {
    let rows = sqlx::query(
        "SELECT id, agent_run_id, from_status, to_status, reason, created_at
         FROM run_state_transitions
         WHERE agent_run_id = ?1
         ORDER BY created_at ASC, id ASC",
    )
    .bind(run_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_transition)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn transition_run(
    db: &Database,
    id: Uuid,
    transition: Transition,
) -> Result<RunRecord, AppError> {
    validate_optional_json(transition.error_json.as_deref(), "error_json")?;
    validate_optional_json(transition.result_json.as_deref(), "result_json")?;
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                let mut tx = conn.begin().await?;
                let current = load_run_tx(&mut tx, id).await?;
                apply_transition(&mut tx, &current, &transition).await?;
                tx.commit().await?;
                load_run_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(record)
}

pub async fn finish_run(db: &Database, finish: RunFinish) -> Result<RunFinishResult, AppError> {
    if !matches!(
        finish.model_status.as_str(),
        "succeeded" | "failed" | "unknown"
    ) {
        return Err(AppError::Validation {
            message: "模型请求完成状态无效".into(),
        });
    }
    validate_optional_json(finish.result_json.as_deref(), "result_json")?;
    validate_optional_json(finish.error_json.as_deref(), "error_json")?;
    validate_optional_json(finish.model_error_json.as_deref(), "model_error_json")?;
    validate_optional_json(
        finish.response_metadata_json.as_deref(),
        "response_metadata_json",
    )?;
    let run_id = finish.run_id;
    let result = db
        .write(move |mut conn| async move {
            let result = finish_in(&mut conn, finish).await;
            (conn, result)
        })
        .await
        .map_err(|err| match err {
            DbError::NotFound => AppError::NotFound {
                resource: "Agent Run",
                id: run_id.to_string(),
            },
            other => other.into(),
        })?;
    Ok(result)
}

#[derive(Debug, Clone)]
pub struct ModelSettlement {
    pub run_id: Uuid,
    pub model_request_id: Uuid,
    pub now_ms: i64,
    pub status: String,
    pub provider_request_id: Option<String>,
    pub response_metadata_json: Option<String>,
    pub latency_ms: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cached_tokens: i64,
    pub reasoning_tokens: i64,
    pub cost_microunits: i64,
    pub currency: String,
    pub error_json: Option<String>,
}

/// 结束一次已经返回的模型请求，但让 Run 继续。工具循环用它保存中间轮次。
pub async fn settle_model_request(
    db: &Database,
    settlement: ModelSettlement,
) -> Result<(), AppError> {
    if !matches!(
        settlement.status.as_str(),
        "succeeded" | "failed" | "unknown"
    ) {
        return Err(AppError::Validation {
            message: "模型请求完成状态无效".into(),
        });
    }
    validate_optional_json(
        settlement.response_metadata_json.as_deref(),
        "response_metadata_json",
    )?;
    validate_optional_json(settlement.error_json.as_deref(), "error_json")?;
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            let current = load_run_tx(&mut tx, settlement.run_id).await?;
            sqlx::query(
                "UPDATE model_requests
                 SET status = ?1, provider_request_id = ?2, response_metadata_json = ?3,
                     input_tokens = ?4, output_tokens = ?5, cached_tokens = ?6, reasoning_tokens = ?7,
                     cost_microunits = ?8, currency = ?9, latency_ms = ?10, error_json = ?11,
                     finished_at = ?12
                 WHERE id = ?13 AND agent_run_id = ?14 AND status = 'started'",
            )
            .bind(&settlement.status)
            .bind(&settlement.provider_request_id)
            .bind(&settlement.response_metadata_json)
            .bind(settlement.input_tokens)
            .bind(settlement.output_tokens)
            .bind(settlement.cached_tokens)
            .bind(settlement.reasoning_tokens)
            .bind(settlement.cost_microunits)
            .bind(&settlement.currency)
            .bind(settlement.latency_ms)
            .bind(&settlement.error_json)
            .bind(settlement.now_ms)
            .bind(settlement.model_request_id.to_string())
            .bind(settlement.run_id.to_string())
            .execute(tx.as_mut())
            .await?;
            let updated_rows = sqlx::query_scalar::<_, i64>("SELECT changes()")
                .fetch_one(tx.as_mut())
                .await?;
            if updated_rows != 1 {
                return Err(DbError::Conflict(
                    "模型请求不存在，或不处于 started 状态".into(),
                ));
            }
            insert_usage(
                &mut tx,
                &current,
                &settlement.model_request_id,
                "input_tokens",
                settlement.input_tokens,
                "token",
                0,
                &settlement.currency,
                settlement.now_ms,
            )
            .await?;
            insert_usage(
                &mut tx,
                &current,
                &settlement.model_request_id,
                "output_tokens",
                settlement.output_tokens,
                "token",
                0,
                &settlement.currency,
                settlement.now_ms,
            )
            .await?;
            sqlx::query(
                "UPDATE agent_runs
                 SET execution_revision = execution_revision + 1, updated_at = ?1
                 WHERE id = ?2",
            )
            .bind(settlement.now_ms)
            .bind(settlement.run_id.to_string())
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

pub async fn recover_incomplete_runs(
    db: &Database,
    now_ms: i64,
) -> Result<RecoveryReport, AppError> {
    let report = db
        .write(move |mut conn| async move {
            let result = recover_in(&mut conn, now_ms).await;
            (conn, result)
        })
        .await?;
    Ok(report)
}

async fn finish_in(
    conn: &mut SqliteConnection,
    finish: RunFinish,
) -> Result<RunFinishResult, DbError> {
    let mut tx = conn.begin().await?;
    let current = load_run_tx(&mut tx, finish.run_id).await?;
    let apply = if current.status == RunStatus::Running {
        if !can_transition_run(current.status, finish.desired_status) {
            return Err(DbError::Conflict(format!(
                "不能把 Run 从 running 改为 {}",
                finish.desired_status.as_str()
            )));
        }
        true
    } else if current.status == RunStatus::Cancelled {
        false
    } else {
        return Err(DbError::Conflict(format!(
            "Run 当前状态为 {}，不能写入完成结果",
            current.status.as_str()
        )));
    };

    sqlx::query(
        "UPDATE model_requests
         SET status = ?1, provider_request_id = ?2, response_metadata_json = ?3,
             input_tokens = ?4, output_tokens = ?5, cached_tokens = ?6, reasoning_tokens = ?7,
             cost_microunits = ?8, currency = ?9, latency_ms = ?10, error_json = ?11,
             finished_at = ?12
         WHERE id = ?13 AND agent_run_id = ?14 AND status = 'started'",
    )
    .bind(&finish.model_status)
    .bind(&finish.provider_request_id)
    .bind(&finish.response_metadata_json)
    .bind(finish.input_tokens)
    .bind(finish.output_tokens)
    .bind(finish.cached_tokens)
    .bind(finish.reasoning_tokens)
    .bind(finish.cost_microunits)
    .bind(&finish.currency)
    .bind(finish.latency_ms)
    .bind(&finish.model_error_json)
    .bind(finish.now_ms)
    .bind(finish.model_request_id.to_string())
    .bind(finish.run_id.to_string())
    .execute(tx.as_mut())
    .await?;
    let updated_rows = sqlx::query_scalar::<_, i64>("SELECT changes()")
        .fetch_one(tx.as_mut())
        .await?;
    if updated_rows != 1 {
        return Err(DbError::Conflict(
            "模型请求不存在，或不处于 started 状态".into(),
        ));
    }

    insert_usage(
        &mut tx,
        &current,
        &finish.model_request_id,
        "input_tokens",
        finish.input_tokens,
        "token",
        0,
        &finish.currency,
        finish.now_ms,
    )
    .await?;
    insert_usage(
        &mut tx,
        &current,
        &finish.model_request_id,
        "output_tokens",
        finish.output_tokens,
        "token",
        0,
        &finish.currency,
        finish.now_ms,
    )
    .await?;
    if finish.cost_microunits != 0 {
        insert_usage(
            &mut tx,
            &current,
            &finish.model_request_id,
            "model_cost",
            finish.cost_microunits,
            "microunit",
            finish.cost_microunits,
            &finish.currency,
            finish.now_ms,
        )
        .await?;
    }

    let assistant_message = if let Some(mut assistant) = finish.assistant {
        assistant.agent_run_id = Some(finish.run_id);
        assistant.thread_id = current.thread_id;
        assistant.agent_id = current.agent_id;
        Some(insert_message_tx(&mut tx, assistant).await?)
    } else {
        None
    };

    let finishes = matches!(
        finish.desired_status,
        RunStatus::Succeeded | RunStatus::Failed | RunStatus::Cancelled | RunStatus::Unknown
    );
    sqlx::query(
        "UPDATE agent_runs
         SET execution_revision = execution_revision + 1,
             updated_at = ?1,
             status = CASE WHEN ?2 = 1 THEN ?3 ELSE status END,
             finished_at = CASE WHEN ?2 = 1 AND ?4 = 1 THEN ?1 ELSE finished_at END,
             result_json = COALESCE(?5, result_json),
             error_json = COALESCE(?6, error_json),
             wait_reason = CASE WHEN ?2 = 1 THEN NULL ELSE wait_reason END
         WHERE id = ?7",
    )
    .bind(finish.now_ms)
    .bind(i64::from(apply))
    .bind(finish.desired_status.as_str())
    .bind(i64::from(finishes))
    .bind(&finish.result_json)
    .bind(&finish.error_json)
    .bind(finish.run_id.to_string())
    .execute(tx.as_mut())
    .await?;

    if apply {
        insert_transition(
            &mut tx,
            finish.run_id,
            Some(current.status),
            finish.desired_status,
            Some(finish.reason),
            finish.now_ms,
        )
        .await?;
    }
    let run = load_run_tx(&mut tx, finish.run_id).await?;
    tx.commit().await?;
    Ok(RunFinishResult {
        run,
        assistant_message,
        status_applied: apply,
    })
}

async fn recover_in(conn: &mut SqliteConnection, now_ms: i64) -> Result<RecoveryReport, DbError> {
    let mut tx = conn.begin().await?;
    let running = sqlx::query(
        "SELECT id,
                (SELECT COUNT(*) FROM model_requests m
                 WHERE m.agent_run_id = agent_runs.id AND m.status = 'started') AS started_count
         FROM agent_runs
         WHERE status = 'running'",
    )
    .fetch_all(tx.as_mut())
    .await?;
    let mut interrupted = Vec::new();
    let mut unknown = Vec::new();
    for row in running {
        let id = row_uuid(&row, "id")?;
        let started_count: i64 = row.try_get("started_count")?;
        let running_tools: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tool_calls WHERE agent_run_id = ?1 AND status = 'running'",
        )
        .bind(id.to_string())
        .fetch_one(tx.as_mut())
        .await?;
        let current = load_run_tx(&mut tx, id).await?;
        if started_count > 0 || running_tools > 0 {
            if started_count > 0 {
                sqlx::query(
                    "UPDATE model_requests
                     SET status = 'unknown', finished_at = ?1,
                         error_json = '{\"code\":\"UNKNOWN_SIDE_EFFECT\",\"message\":\"进程在模型请求发出后中断\"}'
                     WHERE agent_run_id = ?2 AND status = 'started'",
                )
                .bind(now_ms)
                .bind(id.to_string())
                .execute(tx.as_mut())
                .await?;
            }
            sqlx::query(
                "UPDATE tool_calls
                 SET status = 'unknown', finished_at = ?1,
                     error_json = '{\"code\":\"UNKNOWN_SIDE_EFFECT\",\"message\":\"进程在工具执行过程中中断\"}'
                 WHERE agent_run_id = ?2 AND status = 'running'",
            )
            .bind(now_ms)
            .bind(id.to_string())
            .execute(tx.as_mut())
            .await?;
            let (reason, message) = if started_count > 0 {
                (
                    "进程在模型请求发出后中断",
                    "进程在模型请求发出后中断，不能确认供应商是否已经处理",
                )
            } else {
                (
                    "进程在工具执行过程中中断",
                    "进程在工具执行过程中中断，不能确认工具是否已经产生副作用",
                )
            };
            apply_transition(
                &mut tx,
                &current,
                &Transition {
                    to: RunStatus::Unknown,
                    reason: reason.into(),
                    now_ms,
                    wait_reason: None,
                    error_json: Some(format!(
                        "{{\"code\":\"UNKNOWN_SIDE_EFFECT\",\"message\":\"{message}\"}}"
                    )),
                    result_json: None,
                },
            )
            .await?;
            unknown.push(id);
        } else {
            apply_transition(
                &mut tx,
                &current,
                &Transition {
                    to: RunStatus::Failed,
                    reason: "进程在模型请求发出前中断".into(),
                    now_ms,
                    wait_reason: None,
                    error_json: Some(
                        "{\"code\":\"INTERRUPTED\",\"message\":\"进程在模型请求发出前中断，没有未确认的外部副作用\"}"
                            .into(),
                    ),
                    result_json: None,
                },
            )
            .await?;
            interrupted.push(id);
        }
    }
    let pending_rows = sqlx::query("SELECT id FROM agent_runs WHERE status = 'pending'")
        .fetch_all(tx.as_mut())
        .await?;
    let mut orphaned_pending = Vec::new();
    for row in pending_rows {
        orphaned_pending.push(row_uuid(&row, "id")?);
    }
    tx.commit().await?;
    Ok(RecoveryReport {
        interrupted,
        unknown,
        orphaned_pending,
    })
}

pub(crate) async fn apply_transition(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    current: &RunRecord,
    transition: &Transition,
) -> Result<(), DbError> {
    if !can_transition_run(current.status, transition.to) {
        return Err(DbError::Conflict(format!(
            "不能把 Run 从 {} 改为 {}",
            current.status.as_str(),
            transition.to.as_str()
        )));
    }
    let waiting = transition.to == RunStatus::Waiting;
    let started = if transition.to == RunStatus::Running {
        Some(transition.now_ms)
    } else {
        None
    };
    let finished = matches!(
        transition.to,
        RunStatus::Succeeded | RunStatus::Failed | RunStatus::Cancelled | RunStatus::Unknown
    )
    .then_some(transition.now_ms);
    sqlx::query(
        "UPDATE agent_runs
         SET status = ?1,
             wait_reason = CASE WHEN ?2 = 1 THEN ?3 ELSE NULL END,
             updated_at = ?4,
             started_at = COALESCE(started_at, ?5),
             finished_at = CASE WHEN ?6 IS NULL THEN finished_at ELSE ?6 END,
             error_json = COALESCE(?7, error_json),
             result_json = COALESCE(?8, result_json)
         WHERE id = ?9",
    )
    .bind(transition.to.as_str())
    .bind(i64::from(waiting))
    .bind(
        transition
            .wait_reason
            .map(|reason| reason.as_str().to_string()),
    )
    .bind(transition.now_ms)
    .bind(started)
    .bind(finished)
    .bind(&transition.error_json)
    .bind(&transition.result_json)
    .bind(current.id.to_string())
    .execute(tx.as_mut())
    .await?;
    insert_transition(
        tx,
        current.id,
        Some(current.status),
        transition.to,
        Some(transition.reason.clone()),
        transition.now_ms,
    )
    .await
}

async fn insert_transition(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    run_id: Uuid,
    from: Option<RunStatus>,
    to: RunStatus,
    reason: Option<String>,
    now_ms: i64,
) -> Result<(), DbError> {
    sqlx::query(
        "INSERT INTO run_state_transitions (
            id, agent_run_id, from_status, to_status, reason, created_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
    )
    .bind(new_id().to_string())
    .bind(run_id.to_string())
    .bind(from.map(|status| status.as_str().to_string()))
    .bind(to.as_str())
    .bind(reason)
    .bind(now_ms)
    .execute(tx.as_mut())
    .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn insert_usage(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    run: &RunRecord,
    model_request_id: &Uuid,
    usage_type: &str,
    quantity: i64,
    unit: &str,
    cost_microunits: i64,
    currency: &str,
    now_ms: i64,
) -> Result<(), DbError> {
    if quantity == 0 {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO usage_ledger (
            id, agent_id, agent_run_id, model_request_id, usage_type, quantity, unit,
            cost_microunits, currency, created_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
    )
    .bind(new_id().to_string())
    .bind(run.agent_id.to_string())
    .bind(run.id.to_string())
    .bind(model_request_id.to_string())
    .bind(usage_type)
    .bind(quantity)
    .bind(unit)
    .bind(cost_microunits)
    .bind(currency)
    .bind(now_ms)
    .execute(tx.as_mut())
    .await?;
    Ok(())
}

pub(crate) async fn load_run_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    id: Uuid,
) -> Result<RunRecord, DbError> {
    let row = sqlx::query(&format!("{RUN_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(tx.as_mut())
        .await?;
    match row {
        Some(row) => map_run(&row),
        None => Err(DbError::NotFound),
    }
}

pub(crate) async fn load_run_conn(
    conn: &mut SqliteConnection,
    id: Uuid,
) -> Result<RunRecord, DbError> {
    let row = sqlx::query(&format!("{RUN_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(&mut *conn)
        .await?;
    match row {
        Some(row) => map_run(&row),
        None => Err(DbError::NotFound),
    }
}

fn map_run(row: &sqlx::sqlite::SqliteRow) -> Result<RunRecord, DbError> {
    let status_text: String = row.try_get("status")?;
    let status = RunStatus::parse(&status_text)
        .ok_or_else(|| DbError::Invalid(format!("未知的 Run 状态：{status_text}")))?;
    let wait_text: Option<String> = row.try_get("wait_reason")?;
    let wait_reason = match wait_text {
        Some(value) => Some(
            WaitReason::parse(&value)
                .ok_or_else(|| DbError::Invalid(format!("未知的等待原因：{value}")))?,
        ),
        None => None,
    };
    Ok(RunRecord {
        id: row_uuid(row, "id")?,
        agent_id: row_uuid(row, "agent_id")?,
        agent_version_id: row_uuid(row, "agent_version_id")?,
        thread_id: row_uuid(row, "thread_id")?,
        task_id: row_opt_uuid(row, "task_id")?,
        task_step_id: row_opt_uuid(row, "task_step_id")?,
        parent_run_id: row_opt_uuid(row, "parent_run_id")?,
        fork_type: row.try_get("fork_type")?,
        trigger_type: row.try_get("trigger_type")?,
        status,
        wait_reason,
        input_json: row.try_get("input_json")?,
        result_json: row.try_get("result_json")?,
        error_json: row.try_get("error_json")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
        execution_revision: row.try_get("execution_revision")?,
    })
}

fn map_transition(row: &sqlx::sqlite::SqliteRow) -> Result<TransitionRecord, DbError> {
    Ok(TransitionRecord {
        id: row_uuid(row, "id")?,
        agent_run_id: row_uuid(row, "agent_run_id")?,
        from_status: row.try_get("from_status")?,
        to_status: row.try_get("to_status")?,
        reason: row.try_get("reason")?,
        created_at: row.try_get("created_at")?,
    })
}

fn validate_fork(value: &str) -> Result<(), AppError> {
    match value {
        "normal" | "reflection" | "review" | "delegation" => Ok(()),
        _ => Err(AppError::Validation {
            message: format!("不支持的 fork_type：{value}"),
        }),
    }
}

fn validate_trigger(value: &str) -> Result<(), AppError> {
    match value {
        "user" | "agent" | "schedule" | "event" | "reflection" | "system" => Ok(()),
        _ => Err(AppError::Validation {
            message: format!("不支持的 trigger_type：{value}"),
        }),
    }
}

fn validate_optional_json(value: Option<&str>, field: &str) -> Result<(), AppError> {
    if let Some(value) = value {
        serde_json::from_str::<serde_json::Value>(value).map_err(|_| AppError::Validation {
            message: format!("{field} 不是有效的 JSON"),
        })?;
    }
    Ok(())
}
