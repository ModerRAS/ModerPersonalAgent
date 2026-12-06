//! 工具定义、Schema 子集校验和工具调用记录。
//! 执行器在 Runtime 里。这里只保证定义不可变、调用可追溯。

use personal_agent_common::{new_id, sha256_hex, AppError, RunStatus, Uuid, WaitReason};
use serde::Serialize;
use serde_json::Value;
use sqlx::{Connection, Row, SqliteConnection};

use super::runs::{apply_transition, load_run_tx, Transition};
use super::util::{row_opt_uuid, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone, Serialize)]
pub struct ToolVersionRecord {
    pub id: Uuid,
    pub tool_id: Uuid,
    pub name: String,
    pub description: String,
    pub version: i64,
    pub execution_location: String,
    pub input_schema_json: String,
    pub output_schema_json: String,
    pub permission_policy: String,
    pub timeout_ms: i64,
    pub idempotency: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ToolCallRecord {
    pub id: Uuid,
    pub model_request_id: Uuid,
    pub agent_run_id: Uuid,
    pub call_index: i64,
    pub provider_call_id: Option<String>,
    pub tool_name: String,
    pub tool_version: Option<i64>,
    pub execution_location: String,
    pub status: String,
    pub arguments_json: String,
    pub result_json: Option<String>,
    pub idempotency_key: Option<String>,
    pub created_at: i64,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
    pub error_json: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NewTool {
    pub name: String,
    pub description: String,
    pub execution_location: String,
    pub input_schema_json: String,
    pub output_schema_json: String,
    pub permission_policy: String,
    pub timeout_ms: i64,
    pub idempotency: String,
    pub now_ms: i64,
}

#[derive(Debug, Clone)]
pub struct NewToolCall {
    pub model_request_id: Uuid,
    pub agent_run_id: Uuid,
    pub call_index: i64,
    pub provider_call_id: Option<String>,
    pub tool_name: String,
    pub tool_version: Option<i64>,
    pub execution_location: String,
    pub status: String,
    pub arguments_json: String,
    pub result_json: Option<String>,
    pub idempotency_key: Option<String>,
    pub created_at: i64,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
    pub error_json: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ToolCallUpdate {
    pub id: Uuid,
    pub expected_status: String,
    pub status: String,
    pub result_json: Option<String>,
    pub error_json: Option<String>,
    pub finished_at: i64,
}

const TOOL_SELECT: &str = "
SELECT v.id, v.tool_id, d.name, d.description, d.execution_location, v.version,
       v.input_schema_json, v.output_schema_json, v.permission_policy, v.timeout_ms, v.idempotency
FROM tool_versions v
JOIN tool_definitions d ON d.id = v.tool_id
";

const CALL_SELECT: &str = "
SELECT id, model_request_id, agent_run_id, call_index, provider_call_id, tool_name, tool_version,
       execution_location, status, arguments_json, result_json, idempotency_key, created_at,
       started_at, finished_at, error_json
FROM tool_calls
";

pub fn validate_json_schema(schema: &Value, instance: &Value) -> Result<(), String> {
    let schema_type = schema
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| "schema 缺少 type".to_string())?;
    match schema_type {
        "object" => validate_object(schema, instance),
        "array" => validate_array(schema, instance),
        "string" => instance
            .as_str()
            .map(|_| ())
            .ok_or_else(|| "期望字符串".to_string()),
        "integer" => {
            if is_integer(instance) {
                Ok(())
            } else {
                Err("期望整数".to_string())
            }
        }
        "number" => instance
            .as_f64()
            .map(|_| ())
            .ok_or_else(|| "期望数字".to_string()),
        "boolean" => instance
            .as_bool()
            .map(|_| ())
            .ok_or_else(|| "期望布尔值".to_string()),
        "null" => {
            if instance.is_null() {
                Ok(())
            } else {
                Err("期望 null".to_string())
            }
        }
        other => Err(format!("不支持的 schema 类型：{other}")),
    }
}

fn is_integer(value: &Value) -> bool {
    value.as_i64().is_some() || value.as_u64().is_some()
}

fn validate_object(schema: &Value, instance: &Value) -> Result<(), String> {
    let object = instance.as_object().ok_or_else(|| "期望对象".to_string())?;
    let properties = schema.get("properties").and_then(Value::as_object);
    let additional = schema
        .get("additionalProperties")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if let Some(required) = schema.get("required").and_then(Value::as_array) {
        for name in required {
            let name = name
                .as_str()
                .ok_or_else(|| "required 里有非字符串".to_string())?;
            if !object.contains_key(name) {
                return Err(format!("缺少字段 {name}"));
            }
        }
    }
    for (key, value) in object {
        match properties.and_then(|props| props.get(key)) {
            Some(property_schema) => validate_json_schema(property_schema, value)
                .map_err(|err| format!("{key}: {err}"))?,
            None if additional => {}
            None => return Err(format!("不允许字段 {key}")),
        }
    }
    Ok(())
}

fn validate_array(schema: &Value, instance: &Value) -> Result<(), String> {
    let items = instance.as_array().ok_or_else(|| "期望数组".to_string())?;
    if let Some(item_schema) = schema.get("items") {
        for (index, item) in items.iter().enumerate() {
            validate_json_schema(item_schema, item).map_err(|err| format!("[{index}]: {err}"))?;
        }
    }
    Ok(())
}

pub fn canonical_json(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let body = keys
                .into_iter()
                .map(|key| {
                    format!(
                        "{}:{}",
                        serde_json::to_string(key).unwrap_or_else(|_| "\"\"".into()),
                        canonical_json(&map[key])
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            format!("{{{body}}}")
        }
        Value::Array(items) => {
            let body = items
                .iter()
                .map(canonical_json)
                .collect::<Vec<_>>()
                .join(",");
            format!("[{body}]")
        }
        other => other.to_string(),
    }
}

pub fn idempotency_key(
    idempotency: &str,
    name: &str,
    version: i64,
    arguments: &Value,
    run_id: Uuid,
    provider_call_id: &str,
    call_index: i64,
) -> String {
    let canonical = canonical_json(arguments);
    let material = if idempotency == "idempotent" {
        format!("idempotent|{name}|{version}|{canonical}")
    } else {
        format!("once|{run_id}|{provider_call_id}|{call_index}|{name}|{version}|{canonical}")
    };
    sha256_hex(material.as_bytes())
}

pub async fn ensure_builtin_tools(
    db: &Database,
    now_ms: i64,
    echo_policy: &str,
) -> Result<(), AppError> {
    let echo_schema = r#"{"type":"object","additionalProperties":false,"required":["text"],"properties":{"text":{"type":"string"}}}"#;
    let clock_input = r#"{"type":"object","additionalProperties":false,"properties":{}}"#;
    let clock_output = r#"{"type":"object","additionalProperties":false,"required":["unix_ms"],"properties":{"unix_ms":{"type":"integer"}}}"#;
    let delegate_input = r#"{"type":"object","additionalProperties":false,"required":["agent_name","instruction"],"properties":{"agent_name":{"type":"string"},"instruction":{"type":"string"},"idempotency_key":{"type":"string"}}}"#;
    let delegate_output = r#"{"type":"object","additionalProperties":false,"required":["agent_name","status","reply","receiver_run_id"],"properties":{"agent_name":{"type":"string"},"status":{"type":"string"},"reply":{"type":"string"},"receiver_run_id":{"type":"string"}}}"#;
    let remember_input = r#"{"type":"object","additionalProperties":false,"required":["title","content"],"properties":{"title":{"type":"string"},"content":{"type":"string"},"category":{"type":"string"},"scope":{"type":"string"}}}"#;
    let remember_output = r#"{"type":"object","additionalProperties":false,"required":["memory_id","version","content_hash","created"],"properties":{"memory_id":{"type":"string"},"version":{"type":"integer"},"content_hash":{"type":"string"},"created":{"type":"boolean"}}}"#;
    ensure_one(
        db,
        NewTool {
            name: "echo".into(),
            description: "原样返回传入的文本。云端只读，不修改数据。".into(),
            execution_location: "cloud".into(),
            input_schema_json: echo_schema.into(),
            output_schema_json: echo_schema.into(),
            permission_policy: echo_policy.into(),
            timeout_ms: 5_000,
            idempotency: "idempotent".into(),
            now_ms,
        },
    )
    .await?;
    ensure_one(
        db,
        NewTool {
            name: "clock".into(),
            description: "返回当前 UTC 毫秒时间。云端只读，不修改数据。".into(),
            execution_location: "cloud".into(),
            input_schema_json: clock_input.into(),
            output_schema_json: clock_output.into(),
            permission_policy: "auto".into(),
            timeout_ms: 1_000,
            idempotency: "unknown".into(),
            now_ms,
        },
    )
    .await?;
    ensure_one(
        db,
        NewTool {
            name: "delegate".into(),
            description:
                "把一条指令交给另一个 Agent，只收回它的回复。不会读取对方的历史或私有记忆。".into(),
            execution_location: "cloud".into(),
            input_schema_json: delegate_input.into(),
            output_schema_json: delegate_output.into(),
            permission_policy: "auto".into(),
            timeout_ms: 120_000,
            idempotency: "non_idempotent".into(),
            now_ms,
        },
    )
    .await?;
    ensure_one(
        db,
        NewTool {
            name: "remember".into(),
            description: "为当前 Agent 或当前对话用户保存一条记忆。不能写入其他 Agent 的私有记忆。"
                .into(),
            execution_location: "cloud".into(),
            input_schema_json: remember_input.into(),
            output_schema_json: remember_output.into(),
            permission_policy: "auto".into(),
            timeout_ms: 5_000,
            idempotency: "non_idempotent".into(),
            now_ms,
        },
    )
    .await?;
    let local_schema = r#"{"type":"object","additionalProperties":false,"required":["text"],"properties":{"text":{"type":"string"}}}"#;
    ensure_one(
        db,
        NewTool {
            name: "local_echo".into(),
            description: "把文本交给本地 Worker 原样返回。云端不执行。".into(),
            execution_location: "worker".into(),
            input_schema_json: local_schema.into(),
            output_schema_json: local_schema.into(),
            permission_policy: "auto".into(),
            timeout_ms: 30_000,
            idempotency: "idempotent".into(),
            now_ms,
        },
    )
    .await?;
    let fs_input = r#"{"type":"object","additionalProperties":false,"required":["op","path"],"properties":{"op":{"type":"string"},"path":{"type":"string"}}}"#;
    let fs_output = r#"{"type":"object","additionalProperties":false,"required":["op","path"],"properties":{"op":{"type":"string"},"path":{"type":"string"},"content":{"type":"string"},"entries":{"type":"array","items":{"type":"string"}}}}"#;
    ensure_one(
        db,
        NewTool {
            name: "local_fs".into(),
            description: "让本地 Worker 在工作目录内读取或列出文件。云端不访问这些文件。".into(),
            execution_location: "worker".into(),
            input_schema_json: fs_input.into(),
            output_schema_json: fs_output.into(),
            permission_policy: "auto".into(),
            timeout_ms: 15_000,
            idempotency: "idempotent".into(),
            now_ms,
        },
    )
    .await?;
    let write_input = r#"{"type":"object","additionalProperties":false,"required":["path","content"],"properties":{"path":{"type":"string"},"content":{"type":"string"}}}"#;
    let write_output = r#"{"type":"object","additionalProperties":false,"required":["path","bytes"],"properties":{"path":{"type":"string"},"bytes":{"type":"integer"}}}"#;
    ensure_one(
        db,
        NewTool {
            name: "local_fs_write".into(),
            description: "让本地 Worker 在工作目录内写入文件。需要审批，云端不写文件。".into(),
            execution_location: "worker".into(),
            input_schema_json: write_input.into(),
            output_schema_json: write_output.into(),
            permission_policy: "approval".into(),
            timeout_ms: 15_000,
            idempotency: "non_idempotent".into(),
            now_ms,
        },
    )
    .await?;
    let shell_input = r#"{"type":"object","additionalProperties":false,"required":["argv"],"properties":{"argv":{"type":"array","items":{"type":"string"}}}}"#;
    let shell_output = r#"{"type":"object","additionalProperties":false,"required":["exit_code","stdout","stderr"],"properties":{"exit_code":{"type":"integer"},"stdout":{"type":"string"},"stderr":{"type":"string"}}}"#;
    ensure_one(
        db,
        NewTool {
            name: "local_shell".into(),
            description: "让本地 Worker 按参数数组运行允许的命令，不经过 shell 解释。需要审批。"
                .into(),
            execution_location: "worker".into(),
            input_schema_json: shell_input.into(),
            output_schema_json: shell_output.into(),
            permission_policy: "approval".into(),
            timeout_ms: 20_000,
            idempotency: "non_idempotent".into(),
            now_ms,
        },
    )
    .await?;
    let browser_input = r#"{"type":"object","additionalProperties":false,"required":["url"],"properties":{"url":{"type":"string"}}}"#;
    let browser_output = r#"{"type":"object","additionalProperties":false,"required":["title","text"],"properties":{"title":{"type":"string"},"text":{"type":"string"}}}"#;
    ensure_one(
        db,
        NewTool {
            name: "local_browser".into(),
            description:
                "让本地 Worker 用无头浏览器打开 http 或 https 页面并返回标题和正文。需要审批。"
                    .into(),
            execution_location: "worker".into(),
            input_schema_json: browser_input.into(),
            output_schema_json: browser_output.into(),
            permission_policy: "approval".into(),
            timeout_ms: 20_000,
            idempotency: "non_idempotent".into(),
            now_ms,
        },
    )
    .await?;
    Ok(())
}

async fn ensure_one(db: &Database, tool: NewTool) -> Result<(), AppError> {
    if find_tool(db, &tool.name).await?.is_some() {
        return Ok(());
    }
    insert_tool(db, tool).await?;
    Ok(())
}

pub async fn insert_tool(db: &Database, tool: NewTool) -> Result<ToolVersionRecord, AppError> {
    validate_tool_spec(&tool)?;
    let tool_id = new_id();
    let version_id = new_id();
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                let mut tx = conn.begin().await?;
                sqlx::query(
                    "INSERT INTO tool_definitions (
                        id, name, execution_location, description, created_at, updated_at
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?5)",
                )
                .bind(tool_id.to_string())
                .bind(&tool.name)
                .bind(&tool.execution_location)
                .bind(&tool.description)
                .bind(tool.now_ms)
                .execute(tx.as_mut())
                .await?;
                sqlx::query(
                    "INSERT INTO tool_versions (
                        id, tool_id, version, input_schema_json, output_schema_json,
                        permission_policy, timeout_ms, idempotency, created_at
                    ) VALUES (?1, ?2, 1, ?3, ?4, ?5, ?6, ?7, ?8)",
                )
                .bind(version_id.to_string())
                .bind(tool_id.to_string())
                .bind(&tool.input_schema_json)
                .bind(&tool.output_schema_json)
                .bind(&tool.permission_policy)
                .bind(tool.timeout_ms)
                .bind(&tool.idempotency)
                .bind(tool.now_ms)
                .execute(tx.as_mut())
                .await?;
                tx.commit().await?;
                load_tool_conn(&mut conn, &tool.name).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(record)
}

pub async fn find_tool(db: &Database, name: &str) -> Result<Option<ToolVersionRecord>, AppError> {
    let row = sqlx::query(&format!(
        "{TOOL_SELECT} WHERE d.name = ?1 ORDER BY v.version DESC LIMIT 1"
    ))
    .bind(name)
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    row.map(|row| map_tool(&row))
        .transpose()
        .map_err(AppError::from)
}

pub async fn insert_tool_call(
    db: &Database,
    call: NewToolCall,
) -> Result<ToolCallRecord, AppError> {
    validate_call(&call)?;
    let id = new_id();
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                sqlx::query(
                    "INSERT INTO tool_calls (
                        id, model_request_id, agent_run_id, task_step_id, call_index,
                        provider_call_id, tool_name, tool_version, execution_location, status,
                        arguments_json, result_json, idempotency_key, created_at, started_at,
                        finished_at, error_json
                    ) VALUES (
                        ?1, ?2, ?3, NULL, ?4,
                        ?5, ?6, ?7, ?8, ?9,
                        ?10, ?11, ?12, ?13, ?14,
                        ?15, ?16
                    )",
                )
                .bind(id.to_string())
                .bind(call.model_request_id.to_string())
                .bind(call.agent_run_id.to_string())
                .bind(call.call_index)
                .bind(&call.provider_call_id)
                .bind(&call.tool_name)
                .bind(call.tool_version)
                .bind(&call.execution_location)
                .bind(&call.status)
                .bind(&call.arguments_json)
                .bind(&call.result_json)
                .bind(&call.idempotency_key)
                .bind(call.created_at)
                .bind(call.started_at)
                .bind(call.finished_at)
                .bind(&call.error_json)
                .execute(&mut conn)
                .await?;
                load_call_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(record)
}

pub async fn update_tool_call(
    db: &Database,
    update: ToolCallUpdate,
) -> Result<ToolCallRecord, AppError> {
    validate_optional_json(update.result_json.as_deref())?;
    validate_optional_json(update.error_json.as_deref())?;
    let id = update.id;
    let record = db
        .write(move |mut conn| async move {
            let result = async {
                let changed = sqlx::query(
                    "UPDATE tool_calls
                     SET status = ?1, result_json = ?2, error_json = ?3, finished_at = ?4
                     WHERE id = ?5 AND status = ?6",
                )
                .bind(&update.status)
                .bind(&update.result_json)
                .bind(&update.error_json)
                .bind(update.finished_at)
                .bind(update.id.to_string())
                .bind(&update.expected_status)
                .execute(&mut conn)
                .await?;
                if changed.rows_affected() != 1 {
                    return Err(DbError::Conflict("工具调用不存在，或状态已经变化".into()));
                }
                load_call_conn(&mut conn, update.id).await
            }
            .await;
            (conn, result)
        })
        .await
        .map_err(|err| match err {
            DbError::Conflict(message) => AppError::Conflict { message },
            other => other.into(),
        })?;
    let _ = id;
    Ok(record)
}

pub async fn find_tool_call_by_idempotency(
    db: &Database,
    key: &str,
) -> Result<Option<ToolCallRecord>, AppError> {
    let row = sqlx::query(&format!("{CALL_SELECT} WHERE idempotency_key = ?1"))
        .bind(key)
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_call(&row))
        .transpose()
        .map_err(AppError::from)
}

pub async fn get_tool_call(db: &Database, id: Uuid) -> Result<ToolCallRecord, AppError> {
    let row = sqlx::query(&format!("{CALL_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_call(&row))
        .transpose()?
        .ok_or_else(|| AppError::NotFound {
            resource: "ToolCall",
            id: id.to_string(),
        })
}

pub async fn list_tool_calls(db: &Database, run_id: Uuid) -> Result<Vec<ToolCallRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{CALL_SELECT} WHERE agent_run_id = ?1 ORDER BY call_index ASC, created_at ASC"
    ))
    .bind(run_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_call)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn insert_approval(
    db: &Database,
    agent_id: Uuid,
    run_id: Uuid,
    description: String,
    request_json: String,
    payload_hash: String,
    now_ms: i64,
) -> Result<Uuid, AppError> {
    serde_json::from_str::<Value>(&request_json).map_err(|_| AppError::Validation {
        message: "审批请求不是有效的 JSON".into(),
    })?;
    let id = new_id();
    db.write(move |mut conn| async move {
        let result = sqlx::query(
            "INSERT INTO approvals (
                id, requested_by_agent_id, agent_run_id, action_type, action_description,
                request_json, payload_hash, status, decided_by, decision_reason, created_at,
                expires_at, decided_at, consumed_at
            ) VALUES (
                ?1, ?2, ?3, 'tool_call', ?4,
                ?5, ?6, 'pending', NULL, NULL, ?7,
                NULL, NULL, NULL
            )",
        )
        .bind(id.to_string())
        .bind(agent_id.to_string())
        .bind(run_id.to_string())
        .bind(&description)
        .bind(&request_json)
        .bind(&payload_hash)
        .bind(now_ms)
        .execute(&mut conn)
        .await
        .map(|_| id)
        .map_err(DbError::from);
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

#[derive(Debug, Clone, Serialize)]
pub struct ApprovalRecord {
    pub id: Uuid,
    pub requested_by_agent_id: Option<Uuid>,
    pub agent_run_id: Option<Uuid>,
    pub action_type: String,
    pub action_description: String,
    pub request_json: String,
    pub payload_hash: String,
    pub status: String,
    pub decided_by: Option<String>,
    pub decision_reason: Option<String>,
    pub created_at: i64,
    pub expires_at: Option<i64>,
    pub decided_at: Option<i64>,
    pub consumed_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct ClaimedApproval {
    pub effect: String,
    pub run: super::runs::RunRecord,
    pub call: ToolCallRecord,
}

const APPROVAL_SELECT: &str = "
SELECT id, requested_by_agent_id, agent_run_id, action_type, action_description, request_json,
       payload_hash, status, decided_by, decision_reason, created_at, expires_at, decided_at,
       consumed_at
FROM approvals
";

pub async fn get_approval(db: &Database, id: Uuid) -> Result<ApprovalRecord, AppError> {
    let row = sqlx::query(&format!("{APPROVAL_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_approval(&row))
        .transpose()?
        .ok_or_else(|| AppError::NotFound {
            resource: "Approval",
            id: id.to_string(),
        })
}

pub async fn list_approvals(
    db: &Database,
    status: Option<&str>,
    limit: i64,
    offset: i64,
) -> Result<Vec<ApprovalRecord>, AppError> {
    let (sql, status) = match status {
        Some(status) => (
            format!(
                "{APPROVAL_SELECT} WHERE status = ?1 ORDER BY created_at ASC LIMIT ?2 OFFSET ?3"
            ),
            Some(status.to_string()),
        ),
        None => (
            format!("{APPROVAL_SELECT} ORDER BY created_at ASC LIMIT ?1 OFFSET ?2"),
            None,
        ),
    };
    let rows = match status {
        Some(status) => sqlx::query(&sql)
            .bind(status)
            .bind(limit)
            .bind(offset)
            .fetch_all(db.read_pool())
            .await
            .map_err(DbError::from)?,
        None => sqlx::query(&sql)
            .bind(limit)
            .bind(offset)
            .fetch_all(db.read_pool())
            .await
            .map_err(DbError::from)?,
    };
    rows.iter()
        .map(map_approval)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

#[allow(clippy::too_many_arguments)]
pub async fn claim_approval(
    db: &Database,
    approval_id: Uuid,
    tool_call_id: Uuid,
    arguments_json: &str,
    payload_hash: &str,
    decision: &str,
    decided_by: &str,
    reason: &str,
    now_ms: i64,
) -> Result<ClaimedApproval, AppError> {
    if decision != "approve" && decision != "reject" {
        return Err(AppError::Validation {
            message: "审批决定只能是 approve 或 reject".into(),
        });
    }
    let arguments_json = arguments_json.to_string();
    let payload_hash = payload_hash.to_string();
    let decision = decision.to_string();
    let decided_by = decided_by.to_string();
    let reason = reason.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            let approval = load_approval_conn(tx.as_mut(), approval_id).await?;
            if approval.status != "pending" {
                return Err(DbError::Conflict("审批已经处理".into()));
            }
            if approval.payload_hash != payload_hash {
                return Err(DbError::Invalid(
                    "审批的 payload hash 与记录不一致，没有执行".into(),
                ));
            }
            let Some(run_id) = approval.agent_run_id else {
                return Err(DbError::Conflict("审批没有关联 Run".into()));
            };
            let call = load_call_conn(tx.as_mut(), tool_call_id).await?;
            if call.agent_run_id != run_id
                || call.status != "awaiting_approval"
                || call.arguments_json != arguments_json
            {
                return Err(DbError::Invalid(
                    "工具参数与待审批记录不一致，没有执行".into(),
                ));
            }
            let run = load_run_tx(&mut tx, run_id).await?;
            if run.status != RunStatus::Waiting || run.wait_reason != Some(WaitReason::Approval) {
                return Err(DbError::Conflict("Run 不在等待审批".into()));
            }
            let expired = approval.expires_at.is_some_and(|expires| now_ms > expires);
            let (
                approval_status,
                tool_status,
                run_status,
                consume,
                tool_error,
                run_error,
                run_reason,
            ) = if expired {
                (
                    "expired",
                    "failed",
                    RunStatus::Failed,
                    false,
                    Some(approval_error(
                        "APPROVAL_EXPIRED",
                        "审批已过期，工具没有执行",
                    )),
                    Some(approval_error(
                        "APPROVAL_EXPIRED",
                        "审批已过期，工具没有执行",
                    )),
                    "审批已过期，工具没有执行",
                )
            } else if decision == "reject" {
                (
                    "rejected",
                    "failed",
                    RunStatus::Failed,
                    false,
                    Some(approval_error(
                        "APPROVAL_REJECTED",
                        "审批被拒绝，工具没有执行",
                    )),
                    Some(approval_error(
                        "APPROVAL_REJECTED",
                        "审批被拒绝，工具没有执行",
                    )),
                    "审批被拒绝，工具没有执行",
                )
            } else {
                (
                    "approved",
                    "running",
                    RunStatus::Running,
                    true,
                    None,
                    None,
                    "审批已通过，开始执行工具",
                )
            };
            let changed = sqlx::query(
                "UPDATE approvals
                 SET status = ?1, decided_by = ?2, decision_reason = ?3, decided_at = ?4,
                     consumed_at = ?5
                 WHERE id = ?6 AND status = 'pending' AND payload_hash = ?7",
            )
            .bind(approval_status)
            .bind(&decided_by)
            .bind(&reason)
            .bind(now_ms)
            .bind(consume.then_some(now_ms))
            .bind(approval_id.to_string())
            .bind(&payload_hash)
            .execute(tx.as_mut())
            .await?;
            if changed.rows_affected() != 1 {
                return Err(DbError::Conflict("审批状态已经变化".into()));
            }
            let changed = if tool_status == "running" {
                sqlx::query(
                    "UPDATE tool_calls
                     SET status = 'running', started_at = COALESCE(started_at, ?1)
                     WHERE id = ?2 AND status = 'awaiting_approval' AND arguments_json = ?3",
                )
                .bind(now_ms)
                .bind(tool_call_id.to_string())
                .bind(&arguments_json)
                .execute(tx.as_mut())
                .await?
            } else {
                sqlx::query(
                    "UPDATE tool_calls
                     SET status = 'failed', error_json = ?1, finished_at = ?2
                     WHERE id = ?3 AND status = 'awaiting_approval' AND arguments_json = ?4",
                )
                .bind(&tool_error)
                .bind(now_ms)
                .bind(tool_call_id.to_string())
                .bind(&arguments_json)
                .execute(tx.as_mut())
                .await?
            };
            if changed.rows_affected() != 1 {
                return Err(DbError::Conflict("工具调用状态已经变化".into()));
            }
            apply_transition(
                &mut tx,
                &run,
                &Transition {
                    to: run_status,
                    reason: run_reason.into(),
                    now_ms,
                    wait_reason: None,
                    error_json: run_error,
                    result_json: None,
                },
            )
            .await?;
            if approval_status == "approved" {
                sqlx::query("UPDATE agent_runs SET error_json = NULL WHERE id = ?1")
                    .bind(run_id.to_string())
                    .execute(tx.as_mut())
                    .await?;
            }
            let run = load_run_tx(&mut tx, run_id).await?;
            let call = load_call_conn(tx.as_mut(), tool_call_id).await?;
            tx.commit().await?;
            Ok(ClaimedApproval {
                effect: approval_status.to_string(),
                run,
                call,
            })
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

fn approval_error(code: &str, message: &str) -> String {
    format!("{{\"code\":\"{code}\",\"message\":\"{message}\"}}")
}

fn validate_tool_spec(tool: &NewTool) -> Result<(), AppError> {
    if tool.name.trim().is_empty() {
        return Err(AppError::Validation {
            message: "工具名称不能为空".into(),
        });
    }
    if !matches!(
        tool.execution_location.as_str(),
        "cloud" | "worker" | "external"
    ) {
        return Err(AppError::Validation {
            message: "工具执行位置无效".into(),
        });
    }
    if !matches!(
        tool.permission_policy.as_str(),
        "auto" | "approval" | "deny"
    ) {
        return Err(AppError::Validation {
            message: "工具权限策略无效".into(),
        });
    }
    if !matches!(
        tool.idempotency.as_str(),
        "idempotent" | "non_idempotent" | "unknown"
    ) {
        return Err(AppError::Validation {
            message: "工具幂等类别无效".into(),
        });
    }
    if tool.timeout_ms <= 0 {
        return Err(AppError::Validation {
            message: "工具超时必须大于 0".into(),
        });
    }
    parse_schema(&tool.input_schema_json, "input_schema_json")?;
    parse_schema(&tool.output_schema_json, "output_schema_json")?;
    Ok(())
}

fn parse_schema(raw: &str, field: &str) -> Result<Value, AppError> {
    let value: Value = serde_json::from_str(raw).map_err(|_| AppError::Validation {
        message: format!("{field} 不是有效的 JSON"),
    })?;
    if value.get("type").and_then(Value::as_str).is_none() {
        return Err(AppError::Validation {
            message: format!("{field} 缺少 type"),
        });
    }
    Ok(value)
}

fn validate_call(call: &NewToolCall) -> Result<(), AppError> {
    serde_json::from_str::<Value>(&call.arguments_json).map_err(|_| AppError::Validation {
        message: "工具参数不是有效的 JSON".into(),
    })?;
    validate_optional_json(call.result_json.as_deref())?;
    validate_optional_json(call.error_json.as_deref())?;
    if !matches!(
        call.status.as_str(),
        "pending"
            | "running"
            | "succeeded"
            | "failed"
            | "cancelled"
            | "unknown"
            | "awaiting_approval"
    ) {
        return Err(AppError::Validation {
            message: "工具调用状态无效".into(),
        });
    }
    Ok(())
}

fn validate_optional_json(value: Option<&str>) -> Result<(), AppError> {
    if let Some(value) = value {
        serde_json::from_str::<Value>(value).map_err(|_| AppError::Validation {
            message: "工具调用中的 JSON 字段无效".into(),
        })?;
    }
    Ok(())
}

async fn load_tool_conn(
    conn: &mut SqliteConnection,
    name: &str,
) -> Result<ToolVersionRecord, DbError> {
    let row = sqlx::query(&format!(
        "{TOOL_SELECT} WHERE d.name = ?1 ORDER BY v.version DESC LIMIT 1"
    ))
    .bind(name)
    .fetch_optional(&mut *conn)
    .await?;
    match row {
        Some(row) => map_tool(&row),
        None => Err(DbError::NotFound),
    }
}

async fn load_call_conn(conn: &mut SqliteConnection, id: Uuid) -> Result<ToolCallRecord, DbError> {
    let row = sqlx::query(&format!("{CALL_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(&mut *conn)
        .await?;
    match row {
        Some(row) => map_call(&row),
        None => Err(DbError::NotFound),
    }
}

fn map_tool(row: &sqlx::sqlite::SqliteRow) -> Result<ToolVersionRecord, DbError> {
    Ok(ToolVersionRecord {
        id: row_uuid(row, "id")?,
        tool_id: row_uuid(row, "tool_id")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        version: row.try_get("version")?,
        execution_location: row.try_get("execution_location")?,
        input_schema_json: row.try_get("input_schema_json")?,
        output_schema_json: row.try_get("output_schema_json")?,
        permission_policy: row.try_get("permission_policy")?,
        timeout_ms: row.try_get("timeout_ms")?,
        idempotency: row.try_get("idempotency")?,
    })
}

async fn load_approval_conn(
    conn: &mut SqliteConnection,
    id: Uuid,
) -> Result<ApprovalRecord, DbError> {
    let row = sqlx::query(&format!("{APPROVAL_SELECT} WHERE id = ?1"))
        .bind(id.to_string())
        .fetch_optional(&mut *conn)
        .await?;
    match row {
        Some(row) => map_approval(&row),
        None => Err(DbError::NotFound),
    }
}

fn map_approval(row: &sqlx::sqlite::SqliteRow) -> Result<ApprovalRecord, DbError> {
    Ok(ApprovalRecord {
        id: row_uuid(row, "id")?,
        requested_by_agent_id: row_opt_uuid(row, "requested_by_agent_id")?,
        agent_run_id: row_opt_uuid(row, "agent_run_id")?,
        action_type: row.try_get("action_type")?,
        action_description: row.try_get("action_description")?,
        request_json: row.try_get("request_json")?,
        payload_hash: row.try_get("payload_hash")?,
        status: row.try_get("status")?,
        decided_by: row.try_get("decided_by")?,
        decision_reason: row.try_get("decision_reason")?,
        created_at: row.try_get("created_at")?,
        expires_at: row.try_get("expires_at")?,
        decided_at: row.try_get("decided_at")?,
        consumed_at: row.try_get("consumed_at")?,
    })
}

fn map_call(row: &sqlx::sqlite::SqliteRow) -> Result<ToolCallRecord, DbError> {
    Ok(ToolCallRecord {
        id: row_uuid(row, "id")?,
        model_request_id: row_uuid(row, "model_request_id")?,
        agent_run_id: row_uuid(row, "agent_run_id")?,
        call_index: row.try_get("call_index")?,
        provider_call_id: row.try_get("provider_call_id")?,
        tool_name: row.try_get("tool_name")?,
        tool_version: row.try_get("tool_version")?,
        execution_location: row.try_get("execution_location")?,
        status: row.try_get("status")?,
        arguments_json: row.try_get("arguments_json")?,
        result_json: row.try_get("result_json")?,
        idempotency_key: row.try_get("idempotency_key")?,
        created_at: row.try_get("created_at")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
        error_json: row.try_get("error_json")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn object_schema_rejects_missing_required_and_extra_fields() {
        let schema = json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["text"],
            "properties": { "text": { "type": "string" } }
        });
        assert!(validate_json_schema(&schema, &json!({"text": "你好"})).is_ok());
        assert!(validate_json_schema(&schema, &json!({})).is_err());
        assert!(validate_json_schema(&schema, &json!({"text": 1})).is_err());
        assert!(validate_json_schema(&schema, &json!({"text": "a", "extra": true})).is_err());
    }

    #[test]
    fn canonical_json_sorts_object_keys() {
        let left = canonical_json(&json!({"b": 1, "a": {"d": true, "c": "x"}}));
        let right = canonical_json(&json!({"a": {"c": "x", "d": true}, "b": 1}));
        assert_eq!(left, right);
    }
}
