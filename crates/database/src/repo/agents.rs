use personal_agent_common::{can_transition_agent, new_id, AgentStatus, AppError, Uuid};
use serde::Serialize;
use sqlx::{Connection, SqliteConnection};

use super::util::{not_found, require_json, row_opt_uuid, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone, Serialize)]
pub struct AgentRecord {
    pub id: Uuid,
    pub name: String,
    pub description: String,
    pub agent_type: String,
    pub status: AgentStatus,
    pub is_system: bool,
    pub is_temporary: bool,
    pub created_at: i64,
    pub updated_at: i64,
    pub archived_at: Option<i64>,
    pub active_version_id: Uuid,
    pub version: i64,
    pub system_prompt: String,
    pub default_model_profile_id: Option<Uuid>,
    pub tool_permissions_json: String,
    pub skill_bindings_json: String,
    pub runtime_config_json: String,
    pub budget_config_json: String,
    pub version_created_at: i64,
    pub created_by: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentVersionRecord {
    pub id: Uuid,
    pub agent_id: Uuid,
    pub version: i64,
    pub system_prompt: String,
    pub default_model_profile_id: Option<Uuid>,
    pub tool_permissions_json: String,
    pub skill_bindings_json: String,
    pub runtime_config_json: String,
    pub budget_config_json: String,
    pub created_at: i64,
    pub created_by: String,
}

#[derive(Debug, Clone)]
pub struct NewAgent {
    pub name: String,
    pub description: String,
    pub agent_type: String,
    pub system_prompt: String,
    pub model_profile_id: Option<Uuid>,
    pub is_system: bool,
    pub is_temporary: bool,
    pub created_by: String,
    pub tool_permissions_json: String,
    pub skill_bindings_json: String,
    pub runtime_config_json: String,
    pub budget_config_json: String,
    pub now_ms: i64,
}

#[derive(Debug, Clone)]
pub struct NewAgentVersion {
    pub system_prompt: String,
    pub model_profile_id: Option<Uuid>,
    pub tool_permissions_json: String,
    pub skill_bindings_json: String,
    pub runtime_config_json: String,
    pub budget_config_json: String,
    pub created_by: String,
    pub now_ms: i64,
}

#[derive(Debug, Clone)]
pub struct AgentProfilePatch {
    pub name: Option<String>,
    pub description: Option<String>,
    pub now_ms: i64,
}

const AGENT_SELECT: &str = "
SELECT a.id, a.name, a.description, a.agent_type, a.status, a.is_system, a.is_temporary,
       a.created_at, a.updated_at, a.archived_at,
       v.id AS version_id, v.version, v.system_prompt, v.default_model_profile_id,
       v.tool_permissions_json, v.skill_bindings_json, v.runtime_config_json, v.budget_config_json,
       v.created_at AS version_created_at, v.created_by
FROM agents a
JOIN agent_active_versions av ON av.agent_id = a.id
JOIN agent_versions v ON v.id = av.version_id
";

pub async fn insert_agent(db: &Database, new_agent: NewAgent) -> Result<AgentRecord, AppError> {
    validate_agent_type(&new_agent.agent_type)?;
    validate_name(&new_agent.name)?;
    require_json(&new_agent.tool_permissions_json, "tool_permissions_json")?;
    require_json(&new_agent.skill_bindings_json, "skill_bindings_json")?;
    require_json(&new_agent.runtime_config_json, "runtime_config_json")?;
    require_json(&new_agent.budget_config_json, "budget_config_json")?;
    let id = new_id();
    let version_id = new_id();
    let temporary = new_agent.is_temporary || new_agent.agent_type == "temporary";
    let result = db
        .write(move |mut conn| async move {
            let result = async {
                let mut tx = conn.begin().await?;
                sqlx::query(
                    "INSERT INTO agents (
                        id, name, description, agent_type, status, is_system, is_temporary,
                        created_at, updated_at, archived_at
                    ) VALUES (?1, ?2, ?3, ?4, 'active', ?5, ?6, ?7, ?7, NULL)",
                )
                .bind(id.to_string())
                .bind(&new_agent.name)
                .bind(&new_agent.description)
                .bind(&new_agent.agent_type)
                .bind(i64::from(new_agent.is_system))
                .bind(i64::from(temporary))
                .bind(new_agent.now_ms)
                .execute(tx.as_mut())
                .await?;
                sqlx::query(
                    "INSERT INTO agent_versions (
                        id, agent_id, version, system_prompt, default_model_profile_id,
                        tool_permissions_json, skill_bindings_json, runtime_config_json,
                        budget_config_json, created_at, created_by
                    ) VALUES (?1, ?2, 1, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                )
                .bind(version_id.to_string())
                .bind(id.to_string())
                .bind(&new_agent.system_prompt)
                .bind(new_agent.model_profile_id.map(|value| value.to_string()))
                .bind(&new_agent.tool_permissions_json)
                .bind(&new_agent.skill_bindings_json)
                .bind(&new_agent.runtime_config_json)
                .bind(&new_agent.budget_config_json)
                .bind(new_agent.now_ms)
                .bind(&new_agent.created_by)
                .execute(tx.as_mut())
                .await?;
                sqlx::query(
                    "INSERT INTO agent_active_versions (agent_id, version_id) VALUES (?1, ?2)",
                )
                .bind(id.to_string())
                .bind(version_id.to_string())
                .execute(tx.as_mut())
                .await?;
                tx.commit().await?;
                load_agent_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(result)
}

pub async fn get_agent(db: &Database, id: Uuid) -> Result<AgentRecord, AppError> {
    let row = sqlx::query(&format!("{AGENT_SELECT} WHERE a.id = ?1"))
        .bind(id.to_string())
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_agent(&row))
        .transpose()?
        .ok_or_else(|| not_found("Agent", id))
}

pub async fn list_active_agents_by_name(
    db: &Database,
    name: &str,
) -> Result<Vec<AgentRecord>, AppError> {
    let rows = sqlx::query(&format!(
        "{AGENT_SELECT} WHERE a.name = ?1 AND a.status = 'active' ORDER BY a.created_at ASC"
    ))
    .bind(name)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_agent)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn list_agents(
    db: &Database,
    status: Option<AgentStatus>,
    limit: i64,
    offset: i64,
) -> Result<Vec<AgentRecord>, AppError> {
    let rows = match status {
        Some(status) => {
            sqlx::query(&format!(
                "{AGENT_SELECT} WHERE a.status = ?1 ORDER BY a.created_at DESC LIMIT ?2 OFFSET ?3"
            ))
            .bind(status.as_str())
            .bind(limit)
            .bind(offset)
            .fetch_all(db.read_pool())
            .await
        }
        None => {
            sqlx::query(&format!(
                "{AGENT_SELECT} ORDER BY a.created_at DESC LIMIT ?1 OFFSET ?2"
            ))
            .bind(limit)
            .bind(offset)
            .fetch_all(db.read_pool())
            .await
        }
    }
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_agent)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn update_agent_profile(
    db: &Database,
    id: Uuid,
    patch: AgentProfilePatch,
) -> Result<AgentRecord, AppError> {
    if let Some(name) = &patch.name {
        validate_name(name)?;
    }
    let updated = db
        .write(move |mut conn| async move {
            let result = async {
                let existing = load_agent_conn(&mut conn, id).await?;
                if existing.status == AgentStatus::Archived {
                    return Err(DbError::Conflict("已归档的 Agent 不能修改".into()));
                }
                let name = patch.name.unwrap_or(existing.name);
                let description = patch.description.unwrap_or(existing.description);
                sqlx::query(
                    "UPDATE agents SET name = ?1, description = ?2, updated_at = ?3 WHERE id = ?4",
                )
                .bind(name)
                .bind(description)
                .bind(patch.now_ms)
                .bind(id.to_string())
                .execute(&mut conn)
                .await?;
                load_agent_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(updated)
}

pub async fn set_agent_status(
    db: &Database,
    id: Uuid,
    to: AgentStatus,
    now_ms: i64,
) -> Result<AgentRecord, AppError> {
    let updated = db
        .write(move |mut conn| async move {
            let result = async {
                let existing = load_agent_conn(&mut conn, id).await?;
                if !can_transition_agent(existing.status, to) {
                    return Err(DbError::Conflict(format!(
                        "不能把 Agent 从 {} 改为 {}",
                        existing.status.as_str(),
                        to.as_str()
                    )));
                }
                let archived_at = if to == AgentStatus::Archived {
                    Some(now_ms)
                } else {
                    None
                };
                sqlx::query(
                    "UPDATE agents
                     SET status = ?1, updated_at = ?2, archived_at = ?3
                     WHERE id = ?4",
                )
                .bind(to.as_str())
                .bind(now_ms)
                .bind(archived_at)
                .bind(id.to_string())
                .execute(&mut conn)
                .await?;
                load_agent_conn(&mut conn, id).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(updated)
}

pub async fn insert_agent_version(
    db: &Database,
    agent_id: Uuid,
    new_version: NewAgentVersion,
) -> Result<AgentRecord, AppError> {
    require_json(&new_version.tool_permissions_json, "tool_permissions_json")?;
    require_json(&new_version.skill_bindings_json, "skill_bindings_json")?;
    require_json(&new_version.runtime_config_json, "runtime_config_json")?;
    require_json(&new_version.budget_config_json, "budget_config_json")?;
    let version_id = new_id();
    let updated = db
        .write(move |mut conn| async move {
            let result = async {
                let existing = load_agent_conn(&mut conn, agent_id).await?;
                if existing.status == AgentStatus::Archived {
                    return Err(DbError::Conflict("已归档的 Agent 不能创建新版本".into()));
                }
                let mut tx = conn.begin().await?;
                let next_version: i64 = sqlx::query_scalar(
                    "SELECT COALESCE(MAX(version), 0) + 1 FROM agent_versions WHERE agent_id = ?1",
                )
                .bind(agent_id.to_string())
                .fetch_one(tx.as_mut())
                .await?;
                sqlx::query(
                    "INSERT INTO agent_versions (
                        id, agent_id, version, system_prompt, default_model_profile_id,
                        tool_permissions_json, skill_bindings_json, runtime_config_json,
                        budget_config_json, created_at, created_by
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                )
                .bind(version_id.to_string())
                .bind(agent_id.to_string())
                .bind(next_version)
                .bind(&new_version.system_prompt)
                .bind(new_version.model_profile_id.map(|value| value.to_string()))
                .bind(&new_version.tool_permissions_json)
                .bind(&new_version.skill_bindings_json)
                .bind(&new_version.runtime_config_json)
                .bind(&new_version.budget_config_json)
                .bind(new_version.now_ms)
                .bind(&new_version.created_by)
                .execute(tx.as_mut())
                .await?;
                sqlx::query("UPDATE agent_active_versions SET version_id = ?1 WHERE agent_id = ?2")
                    .bind(version_id.to_string())
                    .bind(agent_id.to_string())
                    .execute(tx.as_mut())
                    .await?;
                sqlx::query("UPDATE agents SET updated_at = ?1 WHERE id = ?2")
                    .bind(new_version.now_ms)
                    .bind(agent_id.to_string())
                    .execute(tx.as_mut())
                    .await?;
                tx.commit().await?;
                load_agent_conn(&mut conn, agent_id).await
            }
            .await;
            (conn, result)
        })
        .await?;
    Ok(updated)
}

pub async fn list_agent_versions(
    db: &Database,
    agent_id: Uuid,
) -> Result<Vec<AgentVersionRecord>, AppError> {
    let _ = get_agent(db, agent_id).await?;
    let rows = sqlx::query(
        "SELECT id, agent_id, version, system_prompt, default_model_profile_id,
                tool_permissions_json, skill_bindings_json, runtime_config_json,
                budget_config_json, created_at, created_by
         FROM agent_versions
         WHERE agent_id = ?1
         ORDER BY version ASC",
    )
    .bind(agent_id.to_string())
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_version)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub(crate) async fn load_agent_conn(
    conn: &mut SqliteConnection,
    id: Uuid,
) -> Result<AgentRecord, DbError> {
    let row = sqlx::query(&format!("{AGENT_SELECT} WHERE a.id = ?1"))
        .bind(id.to_string())
        .fetch_optional(&mut *conn)
        .await?;
    match row {
        Some(row) => map_agent(&row),
        None => Err(DbError::NotFound),
    }
}

fn map_agent(row: &sqlx::sqlite::SqliteRow) -> Result<AgentRecord, DbError> {
    use sqlx::Row;
    let status_text: String = row.try_get("status")?;
    let status = AgentStatus::parse(&status_text)
        .ok_or_else(|| DbError::Invalid(format!("未知的 Agent 状态：{status_text}")))?;
    Ok(AgentRecord {
        id: row_uuid(row, "id")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        agent_type: row.try_get("agent_type")?,
        status,
        is_system: row.try_get::<i64, _>("is_system")? != 0,
        is_temporary: row.try_get::<i64, _>("is_temporary")? != 0,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        archived_at: row.try_get("archived_at")?,
        active_version_id: row_uuid(row, "version_id")?,
        version: row.try_get("version")?,
        system_prompt: row.try_get("system_prompt")?,
        default_model_profile_id: row_opt_uuid(row, "default_model_profile_id")?,
        tool_permissions_json: row.try_get("tool_permissions_json")?,
        skill_bindings_json: row.try_get("skill_bindings_json")?,
        runtime_config_json: row.try_get("runtime_config_json")?,
        budget_config_json: row.try_get("budget_config_json")?,
        version_created_at: row.try_get("version_created_at")?,
        created_by: row.try_get("created_by")?,
    })
}

fn map_version(row: &sqlx::sqlite::SqliteRow) -> Result<AgentVersionRecord, DbError> {
    use sqlx::Row;
    Ok(AgentVersionRecord {
        id: row_uuid(row, "id")?,
        agent_id: row_uuid(row, "agent_id")?,
        version: row.try_get("version")?,
        system_prompt: row.try_get("system_prompt")?,
        default_model_profile_id: row_opt_uuid(row, "default_model_profile_id")?,
        tool_permissions_json: row.try_get("tool_permissions_json")?,
        skill_bindings_json: row.try_get("skill_bindings_json")?,
        runtime_config_json: row.try_get("runtime_config_json")?,
        budget_config_json: row.try_get("budget_config_json")?,
        created_at: row.try_get("created_at")?,
        created_by: row.try_get("created_by")?,
    })
}

fn validate_agent_type(value: &str) -> Result<(), AppError> {
    match value {
        "router" | "specialist" | "temporary" => Ok(()),
        _ => Err(AppError::Validation {
            message: format!("不支持的 Agent 类型：{value}"),
        }),
    }
}

fn validate_name(name: &str) -> Result<(), AppError> {
    if name.trim().is_empty() {
        return Err(AppError::Validation {
            message: "Agent 名称不能为空".into(),
        });
    }
    if name.chars().count() > 120 {
        return Err(AppError::Validation {
            message: "Agent 名称不能超过 120 个字符".into(),
        });
    }
    Ok(())
}
