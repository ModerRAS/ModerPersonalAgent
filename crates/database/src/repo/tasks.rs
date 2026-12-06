//! 任务和步骤的持久化。执行循环在 Runtime 里。
//! 依赖必须属于同一个任务，并且不能形成环。

use personal_agent_common::{has_cycle, new_id, AppError, RunStatus, Uuid};
use serde::Serialize;
use serde_json::{json, Value};
use sqlx::{Connection, Row};

use super::util::{row_opt_uuid, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone, Serialize)]
pub struct TaskRecord {
    pub id: Uuid,
    pub title: String,
    pub description: String,
    pub status: RunStatus,
    pub priority: i64,
    pub failure_policy: String,
    pub created_by_agent_id: Option<Uuid>,
    pub assigned_agent_id: Option<Uuid>,
    pub parent_task_id: Option<Uuid>,
    pub idempotency_key: Option<String>,
    pub input_json: Option<String>,
    pub result_json: Option<String>,
    pub error_json: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StepRecord {
    pub id: Uuid,
    pub task_id: Uuid,
    pub step_index: i64,
    pub name: String,
    pub description: String,
    pub status: String,
    pub assigned_agent_id: Option<Uuid>,
    pub agent_run_id: Option<Uuid>,
    pub input_json: Option<String>,
    pub result_json: Option<String>,
    pub retry_count: i64,
    pub max_retries: i64,
    pub created_at: i64,
    pub updated_at: i64,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StepDependency {
    pub task_step_id: Uuid,
    pub depends_on_step_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct NewTaskStep {
    pub name: String,
    pub content: String,
    pub max_retries: i64,
    pub depends_on: Vec<usize>,
}

#[derive(Debug, Clone)]
pub struct NewTask {
    pub title: String,
    pub description: String,
    pub failure_policy: String,
    pub assigned_agent_id: Uuid,
    pub idempotency_key: Option<String>,
    pub thread_id: Uuid,
    pub now_ms: i64,
    pub steps: Vec<NewTaskStep>,
}

#[derive(Debug, Clone)]
pub struct CreatedTask {
    pub task: TaskRecord,
    pub steps: Vec<StepRecord>,
    pub created: bool,
}

const TASK_SELECT: &str = "
SELECT id, title, description, status, priority, failure_policy, created_by_agent_id,
       assigned_agent_id, parent_task_id, idempotency_key, input_json, result_json, error_json,
       created_at, updated_at, started_at, finished_at
FROM tasks
";

const STEP_SELECT: &str = "
SELECT id, task_id, step_index, name, description, status, assigned_agent_id, agent_run_id,
       input_json, result_json, retry_count, max_retries, created_at, updated_at, started_at,
       finished_at
FROM task_steps
";

pub async fn create_task(db: &Database, mut new_task: NewTask) -> Result<CreatedTask, AppError> {
    if new_task
        .idempotency_key
        .as_deref()
        .map(str::trim)
        .unwrap_or("")
        .is_empty()
    {
        new_task.idempotency_key = None;
    } else if let Some(key) = new_task.idempotency_key.as_mut() {
        *key = key.trim().to_string();
    }
    validate_new_task(&new_task)?;
    let task_id = new_id();
    let step_ids: Vec<Uuid> = new_task.steps.iter().map(|_| new_id()).collect();
    let created = db
        .write(move |mut conn| async move {
            let result = async {
                if let Some(existing) = find_task_key(&mut conn, new_task.idempotency_key.as_deref()).await? {
                    let steps = load_steps_conn(&mut conn, existing.id).await?;
                    return Ok(CreatedTask {
                        task: existing,
                        steps,
                        created: false,
                    });
                }
                let mut tx = conn.begin().await?;
                let input_json = json!({ "thread_id": new_task.thread_id }).to_string();
                sqlx::query(
                    "INSERT INTO tasks (
                        id, title, description, status, priority, failure_policy, created_by_agent_id,
                        assigned_agent_id, parent_task_id, idempotency_key, input_json, result_json,
                        error_json, created_at, updated_at, started_at, finished_at
                    ) VALUES (
                        ?1, ?2, ?3, 'pending', 0, ?4, NULL,
                        ?5, NULL, ?6, ?7, NULL,
                        NULL, ?8, ?8, NULL, NULL
                    )",
                )
                .bind(task_id.to_string())
                .bind(&new_task.title)
                .bind(&new_task.description)
                .bind(&new_task.failure_policy)
                .bind(new_task.assigned_agent_id.to_string())
                .bind(&new_task.idempotency_key)
                .bind(&input_json)
                .bind(new_task.now_ms)
                .execute(tx.as_mut())
                .await?;
                for (index, step) in new_task.steps.iter().enumerate() {
                    let ready = step.depends_on.is_empty();
                    let input = json!({ "content": step.content }).to_string();
                    sqlx::query(
                        "INSERT INTO task_steps (
                            id, task_id, step_index, name, description, status, assigned_agent_id,
                            agent_run_id, input_json, result_json, retry_count, max_retries,
                            created_at, updated_at, started_at, finished_at
                        ) VALUES (
                            ?1, ?2, ?3, ?4, '', ?5, ?6,
                            NULL, ?7, NULL, 0, ?8,
                            ?9, ?9, NULL, NULL
                        )",
                    )
                    .bind(step_ids[index].to_string())
                    .bind(task_id.to_string())
                    .bind(index as i64)
                    .bind(&step.name)
                    .bind(if ready { "ready" } else { "pending" })
                    .bind(new_task.assigned_agent_id.to_string())
                    .bind(&input)
                    .bind(step.max_retries)
                    .bind(new_task.now_ms)
                    .execute(tx.as_mut())
                    .await?;
                }
                for (index, step) in new_task.steps.iter().enumerate() {
                    for dependency in &step.depends_on {
                        sqlx::query(
                            "INSERT INTO task_step_dependencies (
                                task_step_id, depends_on_step_id, task_id
                            ) VALUES (?1, ?2, ?3)",
                        )
                        .bind(step_ids[index].to_string())
                        .bind(step_ids[*dependency].to_string())
                        .bind(task_id.to_string())
                        .execute(tx.as_mut())
                        .await?;
                    }
                }
                tx.commit().await?;
                let task = load_task_conn(&mut conn, task_id).await?;
                let steps = load_steps_conn(&mut conn, task_id).await?;
                Ok(CreatedTask {
                    task,
                    steps,
                    created: true,
                })
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(created)
}

pub async fn find_task_by_idempotency(
    db: &Database,
    key: &str,
) -> Result<Option<TaskRecord>, AppError> {
    let key = key.trim();
    if key.is_empty() {
        return Ok(None);
    }
    let row = sqlx::query(&format!("{TASK_SELECT} WHERE idempotency_key = ?1"))
        .bind(key)
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_task(&row))
        .transpose()
        .map_err(AppError::from)
}

pub async fn get_task(db: &Database, id: Uuid) -> Result<TaskRecord, AppError> {
    let row = sqlx::query(&format!("{TASK_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_task(&row))
        .transpose()?
        .ok_or_else(|| AppError::NotFound {
            resource: "Task",
            id: id.to_string(),
        })
}

pub async fn list_tasks(
    db: &Database,
    limit: i64,
    offset: i64,
) -> Result<Vec<TaskRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{TASK_SELECT} ORDER BY created_at DESC LIMIT ?1 OFFSET ?2"
    ))
    .bind(limit)
    .bind(offset)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_task)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn list_running_tasks(db: &Database) -> Result<Vec<TaskRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{TASK_SELECT} WHERE status = 'running' ORDER BY created_at ASC"
    ))
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_task)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn list_steps(db: &Database, task_id: Uuid) -> Result<Vec<StepRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{STEP_SELECT} WHERE task_id = ?1 ORDER BY step_index ASC"
    ))
    .bind(task_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_step)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn list_dependencies(
    db: &Database,
    task_id: Uuid,
) -> Result<Vec<StepDependency>, AppError> {
    let rows = sqlx::query(
        "SELECT task_step_id, depends_on_step_id FROM task_step_dependencies WHERE task_id = ?1",
    )
    .bind(task_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(|row| {
            Ok(StepDependency {
                task_step_id: row_uuid(row, "task_step_id")?,
                depends_on_step_id: row_uuid(row, "depends_on_step_id")?,
            })
        })
        .collect::<Result<Vec<_>, DbError>>()
        .map_err(AppError::from)
}

pub async fn transition_task(
    db: &Database,
    id: Uuid,
    from: RunStatus,
    to: RunStatus,
    now_ms: i64,
    error_json: Option<String>,
    result_json: Option<String>,
) -> Result<TaskRecord, AppError> {
    if !personal_agent_common::can_transition_run(from, to) {
        return Err(AppError::Conflict {
            message: format!("不能把任务从 {} 改为 {}", from.as_str(), to.as_str()),
        });
    }
    validate_optional_json(error_json.as_deref())?;
    validate_optional_json(result_json.as_deref())?;
    let finished = matches!(
        to,
        RunStatus::Succeeded | RunStatus::Failed | RunStatus::Cancelled | RunStatus::Unknown
    );
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                let changed = sqlx::query(
                    "UPDATE tasks
                     SET status = ?1,
                         updated_at = ?2,
                         started_at = CASE WHEN ?1 = 'running' THEN COALESCE(started_at, ?2) ELSE started_at END,
                         finished_at = CASE WHEN ?3 = 1 THEN ?2 ELSE finished_at END,
                         error_json = COALESCE(?4, error_json),
                         result_json = COALESCE(?5, result_json)
                     WHERE id = ?6 AND status = ?7",
                )
                .bind(to.as_str())
                .bind(now_ms)
                .bind(i64::from(finished))
                .bind(&error_json)
                .bind(&result_json)
                .bind(id.to_string())
                .bind(from.as_str())
                .execute(&mut conn)
                .await?;
                if changed.rows_affected() != 1 {
                    return Err(DbError::Conflict("任务状态已经变化".into()));
                }
                load_task_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await
        .map_err(conflict_or_storage)?;
    Ok(record)
}

#[allow(clippy::too_many_arguments)]
pub async fn transition_step(
    db: &Database,
    id: Uuid,
    from: &str,
    to: &str,
    now_ms: i64,
    agent_run_id: Option<Uuid>,
    result_json: Option<String>,
    bump_retry: bool,
) -> Result<StepRecord, AppError> {
    if !can_transition_step(from, to) {
        return Err(AppError::Conflict {
            message: format!("不能把步骤从 {from} 改为 {to}"),
        });
    }
    validate_optional_json(result_json.as_deref())?;
    let terminal = matches!(
        to,
        "succeeded" | "failed" | "cancelled" | "unknown" | "skipped"
    );
    let clear_finished = to == "ready";
    let from = from.to_string();
    let to = to.to_string();
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                let changed = sqlx::query(
                    "UPDATE task_steps
                     SET status = ?1,
                         updated_at = ?2,
                         agent_run_id = COALESCE(?3, agent_run_id),
                         result_json = COALESCE(?4, result_json),
                         retry_count = retry_count + ?5,
                         started_at = CASE WHEN ?1 = 'running' THEN COALESCE(started_at, ?2) ELSE started_at END,
                         finished_at = CASE
                             WHEN ?6 = 1 THEN ?2
                             WHEN ?7 = 1 THEN NULL
                             ELSE finished_at
                         END
                     WHERE id = ?8 AND status = ?9",
                )
                .bind(&to)
                .bind(now_ms)
                .bind(agent_run_id.map(|value| value.to_string()))
                .bind(&result_json)
                .bind(i64::from(bump_retry))
                .bind(i64::from(terminal))
                .bind(i64::from(clear_finished))
                .bind(id.to_string())
                .bind(from)
                .execute(&mut conn)
                .await?;
                if changed.rows_affected() != 1 {
                    return Err(DbError::Conflict("步骤状态已经变化".into()));
                }
                load_step_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await
        .map_err(conflict_or_storage)?;
    Ok(record)
}

pub fn task_thread_id(task: &TaskRecord) -> Result<Uuid, AppError> {
    let raw = task.input_json.as_deref().unwrap_or("{}");
    let value: Value = serde_json::from_str(raw).map_err(|_| AppError::Validation {
        message: "任务 input_json 不是有效的 JSON".into(),
    })?;
    let text = value
        .get("thread_id")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::Validation {
            message: "任务没有绑定对话".into(),
        })?;
    Uuid::parse_str(text).map_err(|_| AppError::Validation {
        message: "任务绑定的对话 ID 无效".into(),
    })
}

pub fn step_content(step: &StepRecord) -> Result<String, AppError> {
    let raw = step.input_json.as_deref().unwrap_or("{}");
    let value: Value = serde_json::from_str(raw).map_err(|_| AppError::Validation {
        message: "步骤 input_json 不是有效的 JSON".into(),
    })?;
    value
        .get("content")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
        .ok_or_else(|| AppError::Validation {
            message: "步骤缺少要发送的内容".into(),
        })
}

fn validate_new_task(task: &NewTask) -> Result<(), AppError> {
    if task.title.trim().is_empty() {
        return Err(AppError::Validation {
            message: "任务标题不能为空".into(),
        });
    }
    if !matches!(
        task.failure_policy.as_str(),
        "fail_fast" | "continue_on_error" | "retry_then_fail" | "manual_recovery"
    ) {
        return Err(AppError::Validation {
            message: "failure_policy 无效".into(),
        });
    }
    if task.steps.is_empty() {
        return Err(AppError::Validation {
            message: "任务至少要有一个步骤".into(),
        });
    }
    let mut edges = Vec::new();
    for (index, step) in task.steps.iter().enumerate() {
        if step.name.trim().is_empty() {
            return Err(AppError::Validation {
                message: "步骤名称不能为空".into(),
            });
        }
        if step.content.trim().is_empty() {
            return Err(AppError::Validation {
                message: format!("步骤 {} 的内容不能为空", step.name),
            });
        }
        if step.max_retries < 0 {
            return Err(AppError::Validation {
                message: "max_retries 不能小于 0".into(),
            });
        }
        let mut seen = Vec::new();
        for dependency in &step.depends_on {
            if *dependency >= task.steps.len() {
                return Err(AppError::Validation {
                    message: format!("步骤 {} 依赖了不存在的步骤", step.name),
                });
            }
            if *dependency == index {
                return Err(AppError::Validation {
                    message: format!("步骤 {} 不能依赖自己", step.name),
                });
            }
            if seen.contains(dependency) {
                return Err(AppError::Validation {
                    message: format!("步骤 {} 有重复依赖", step.name),
                });
            }
            seen.push(*dependency);
            edges.push((index, *dependency));
        }
    }
    if has_cycle(&edges) {
        return Err(AppError::Validation {
            message: "任务步骤依赖存在环".into(),
        });
    }
    Ok(())
}

pub fn can_transition_step(from: &str, to: &str) -> bool {
    matches!(
        (from, to),
        ("pending", "ready")
            | ("pending", "cancelled")
            | ("pending", "skipped")
            | ("ready", "running")
            | ("ready", "cancelled")
            | ("ready", "skipped")
            | ("running", "succeeded")
            | ("running", "failed")
            | ("running", "cancelled")
            | ("running", "unknown")
            | ("running", "waiting")
            | ("running", "ready")
            | ("waiting", "running")
            | ("waiting", "succeeded")
            | ("waiting", "failed")
            | ("waiting", "cancelled")
            | ("waiting", "unknown")
            | ("failed", "ready")
    )
}

fn validate_optional_json(value: Option<&str>) -> Result<(), AppError> {
    if let Some(value) = value {
        serde_json::from_str::<Value>(value).map_err(|_| AppError::Validation {
            message: "任务中的 JSON 字段无效".into(),
        })?;
    }
    Ok(())
}

fn conflict_or_storage(err: DbError) -> AppError {
    match err {
        DbError::Conflict(message) => AppError::Conflict { message },
        other => other.into(),
    }
}

async fn find_task_key(
    conn: &mut sqlx::SqliteConnection,
    key: Option<&str>,
) -> Result<Option<TaskRecord>, DbError> {
    let Some(key) = key.filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    let row = sqlx::query(&format!("{TASK_SELECT} WHERE idempotency_key = ?1"))
        .bind(key)
        .fetch_optional(&mut *conn)
        .await?;
    row.map(|row| map_task(&row)).transpose()
}

async fn load_task_conn(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
) -> Result<TaskRecord, DbError> {
    let row = sqlx::query(&format!("{TASK_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(&mut *conn)
        .await?;
    match row {
        Some(row) => map_task(&row),
        None => Err(DbError::NotFound),
    }
}

async fn load_steps_conn(
    conn: &mut sqlx::SqliteConnection,
    task_id: Uuid,
) -> Result<Vec<StepRecord>, DbError> {
    let rows = sqlx::query(&format!(
        "{STEP_SELECT} WHERE task_id = ?1 ORDER BY step_index ASC"
    ))
    .bind(task_id.to_string())
    .fetch_all(&mut *conn)
    .await?;
    rows.iter().map(map_step).collect()
}

async fn load_step_conn(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
) -> Result<StepRecord, DbError> {
    let row = sqlx::query(&format!("{STEP_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(&mut *conn)
        .await?;
    match row {
        Some(row) => map_step(&row),
        None => Err(DbError::NotFound),
    }
}

fn map_task(row: &sqlx::sqlite::SqliteRow) -> Result<TaskRecord, DbError> {
    let status_text: String = row.try_get("status")?;
    let status = RunStatus::parse(&status_text)
        .ok_or_else(|| DbError::Invalid(format!("未知的任务状态：{status_text}")))?;
    Ok(TaskRecord {
        id: row_uuid(row, "id")?,
        title: row.try_get("title")?,
        description: row.try_get("description")?,
        status,
        priority: row.try_get("priority")?,
        failure_policy: row.try_get("failure_policy")?,
        created_by_agent_id: row_opt_uuid(row, "created_by_agent_id")?,
        assigned_agent_id: row_opt_uuid(row, "assigned_agent_id")?,
        parent_task_id: row_opt_uuid(row, "parent_task_id")?,
        idempotency_key: row.try_get("idempotency_key")?,
        input_json: row.try_get("input_json")?,
        result_json: row.try_get("result_json")?,
        error_json: row.try_get("error_json")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
    })
}

fn map_step(row: &sqlx::sqlite::SqliteRow) -> Result<StepRecord, DbError> {
    Ok(StepRecord {
        id: row_uuid(row, "id")?,
        task_id: row_uuid(row, "task_id")?,
        step_index: row.try_get("step_index")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        status: row.try_get("status")?,
        assigned_agent_id: row_opt_uuid(row, "assigned_agent_id")?,
        agent_run_id: row_opt_uuid(row, "agent_run_id")?,
        input_json: row.try_get("input_json")?,
        result_json: row.try_get("result_json")?,
        retry_count: row.try_get("retry_count")?,
        max_retries: row.try_get("max_retries")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
    })
}
