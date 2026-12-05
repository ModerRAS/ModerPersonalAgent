//! 记忆归属只有 user 或 agent。读取和写入都要经过拥有者或 memory_grants，协作本身不授权。

use personal_agent_common::{new_id, sha256_hex, AppError, Uuid};
use serde::Serialize;
use sqlx::{Connection, Row};

use super::get_agent;
use super::util::{not_found, row_uuid};
use crate::{Database, DbError};

#[derive(Debug, Clone)]
pub struct MemoryViewer {
    pub agent_id: Option<Uuid>,
    pub user_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NewMemory {
    pub owner_type: String,
    pub owner_id: String,
    pub category: String,
    pub title: String,
    pub content: String,
    pub importance: i64,
    pub source_type: String,
    pub source_ref: Option<String>,
    pub now_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MemoryView {
    pub id: Uuid,
    pub owner_type: String,
    pub owner_id: String,
    pub category: String,
    pub title: String,
    pub importance: i64,
    pub status: String,
    pub version: i64,
    pub content: String,
    pub content_hash: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MemoryWrite {
    pub memory: MemoryView,
    pub created: bool,
    pub changed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct MemoryGrantRecord {
    pub id: Uuid,
    pub memory_id: Uuid,
    pub grantee_type: String,
    pub grantee_id: String,
    pub permission: String,
    pub created_at: i64,
}

const MEMORY_SELECT: &str = "
SELECT m.id, m.owner_type, m.owner_id, m.category, m.title, m.importance, m.status,
       m.created_at, m.updated_at, v.version, v.content, v.content_hash
FROM memories m
JOIN memory_versions v ON v.memory_id = m.id AND v.version = m.current_version
";

const VISIBLE: &str = "
(
    (?1 IS NOT NULL AND m.owner_type = 'agent' AND m.owner_id = ?1)
    OR (?2 IS NOT NULL AND m.owner_type = 'user' AND m.owner_id = ?2)
    OR EXISTS (
        SELECT 1 FROM memory_grants g
        WHERE g.memory_id = m.id
          AND (
            (?1 IS NOT NULL AND g.grantee_type = 'agent' AND g.grantee_id = ?1)
            OR (?2 IS NOT NULL AND g.grantee_type = 'user' AND g.grantee_id = ?2)
          )
    )
)
";

pub async fn save_memory(db: &Database, draft: NewMemory) -> Result<MemoryWrite, AppError> {
    let draft = normalize_draft(draft)?;
    if draft.owner_type == "agent" {
        let _ = get_agent(db, parse_agent_id(&draft.owner_id)?).await?;
    }
    write_memory(db, draft).await
}

pub async fn save_memory_for_viewer(
    db: &Database,
    viewer: &MemoryViewer,
    draft: NewMemory,
) -> Result<MemoryWrite, AppError> {
    let draft = normalize_draft(draft)?;
    if !viewer_owns(viewer, &draft.owner_type, &draft.owner_id) {
        return Err(AppError::Permission {
            message: "不能写入不属于当前身份的记忆".into(),
        });
    }
    if draft.owner_type == "agent" {
        let _ = get_agent(db, parse_agent_id(&draft.owner_id)?).await?;
    }
    write_memory(db, draft).await
}

pub async fn append_memory(
    db: &Database,
    memory_id: Uuid,
    content: String,
    source_type: String,
    source_ref: Option<String>,
    now_ms: i64,
) -> Result<MemoryWrite, AppError> {
    let content = normalize_content(content)?;
    validate_source(&source_type)?;
    let current = get_memory(db, memory_id).await?;
    if current.status != "active" {
        return Err(AppError::Conflict {
            message: "归档或删除的记忆不能追加版本".into(),
        });
    }
    let hash = sha256_hex(content.as_bytes());
    if current.content_hash == hash {
        return Ok(MemoryWrite {
            memory: current,
            created: false,
            changed: false,
        });
    }
    append_version(db, current, content, hash, source_type, source_ref, now_ms).await
}

pub async fn append_memory_for_viewer(
    db: &Database,
    viewer: &MemoryViewer,
    memory_id: Uuid,
    content: String,
    source_type: String,
    source_ref: Option<String>,
    now_ms: i64,
) -> Result<MemoryWrite, AppError> {
    let current = get_memory(db, memory_id).await?;
    if !can_read(db, viewer, &current).await? {
        return Err(not_found("记忆", memory_id));
    }
    if !can_write(db, viewer, &current).await? {
        return Err(AppError::Permission {
            message: "当前身份只能读取这条记忆，不能修改".into(),
        });
    }
    append_memory(db, memory_id, content, source_type, source_ref, now_ms).await
}

pub async fn set_memory_status(
    db: &Database,
    id: Uuid,
    status: &str,
    now_ms: i64,
) -> Result<MemoryView, AppError> {
    validate_status(status)?;
    let status = status.to_string();
    db.write(move |mut conn| async move {
        let result = async {
            let updated =
                sqlx::query("UPDATE memories SET status = ?1, updated_at = ?2 WHERE id = ?3")
                    .bind(&status)
                    .bind(now_ms)
                    .bind(id.to_string())
                    .execute(&mut conn)
                    .await?;
            if updated.rows_affected() != 1 {
                return Err(DbError::NotFound);
            }
            let row = sqlx::query(&format!("{MEMORY_SELECT} WHERE m.id = ?1"))
                .bind(id.to_string())
                .fetch_one(&mut conn)
                .await?;
            map_memory(&row)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

pub async fn grant_memory(
    db: &Database,
    memory_id: Uuid,
    grantee_type: &str,
    grantee_id: &str,
    permission: &str,
    now_ms: i64,
) -> Result<MemoryGrantRecord, AppError> {
    validate_owner_type(grantee_type)?;
    validate_permission(permission)?;
    let grantee_id = grantee_id.trim().to_string();
    if grantee_id.is_empty() || grantee_id.chars().count() > 200 {
        return Err(AppError::Validation {
            message: "授权对象无效".into(),
        });
    }
    if grantee_type == "agent" {
        let _ = get_agent(db, parse_agent_id(&grantee_id)?).await?;
    }
    let _ = get_memory(db, memory_id).await?;
    if let Some(existing) = find_grant(db, memory_id, grantee_type, &grantee_id, permission).await?
    {
        return Ok(existing);
    }
    let id = new_id();
    let grantee_type = grantee_type.to_string();
    let permission = permission.to_string();
    let record = MemoryGrantRecord {
        id,
        memory_id,
        grantee_type: grantee_type.clone(),
        grantee_id: grantee_id.clone(),
        permission: permission.clone(),
        created_at: now_ms,
    };
    db.write(move |mut conn| async move {
        let result = sqlx::query(
            "INSERT INTO memory_grants (
                id, memory_id, grantee_type, grantee_id, permission, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )
        .bind(id.to_string())
        .bind(memory_id.to_string())
        .bind(&grantee_type)
        .bind(&grantee_id)
        .bind(&permission)
        .bind(now_ms)
        .execute(&mut conn)
        .await
        .map(|_| ())
        .map_err(DbError::from);
        (conn, result)
    })
    .await
    .map_err(AppError::from)?;
    Ok(record)
}

pub async fn revoke_memory_grant(
    db: &Database,
    memory_id: Uuid,
    grant_id: Uuid,
) -> Result<MemoryGrantRecord, AppError> {
    let existing = get_grant(db, grant_id).await?;
    if existing.memory_id != memory_id {
        return Err(not_found("记忆授权", grant_id));
    }
    db.write(move |mut conn| async move {
        let result = sqlx::query("DELETE FROM memory_grants WHERE id = ?1")
            .bind(grant_id.to_string())
            .execute(&mut conn)
            .await
            .map(|_| ())
            .map_err(DbError::from);
        (conn, result)
    })
    .await
    .map_err(AppError::from)?;
    Ok(existing)
}

pub async fn get_memory(db: &Database, id: Uuid) -> Result<MemoryView, AppError> {
    let row = sqlx::query(&format!("{MEMORY_SELECT} WHERE m.id = ?1"))
        .bind(id.to_string())
        .fetch_optional(db.read_pool())
        .await
        .map_err(DbError::from)?;
    row.map(|row| map_memory(&row))
        .transpose()?
        .ok_or_else(|| not_found("记忆", id))
}

pub async fn list_visible_memories(
    db: &Database,
    viewer: &MemoryViewer,
    limit: i64,
) -> Result<Vec<MemoryView>, AppError> {
    let (agent_id, user_id) = viewer_binds(viewer);
    let rows = sqlx::query(&format!(
        "{MEMORY_SELECT}
         WHERE m.status = 'active' AND {VISIBLE}
         ORDER BY m.importance DESC, m.updated_at DESC
         LIMIT ?3"
    ))
    .bind(agent_id)
    .bind(user_id)
    .bind(limit)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_memory)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

pub async fn search_visible_memories(
    db: &Database,
    viewer: &MemoryViewer,
    query: &str,
    limit: i64,
) -> Result<Vec<MemoryView>, AppError> {
    let match_query = super::fts_match_query(query)?;
    let (agent_id, user_id) = viewer_binds(viewer);
    let rows = sqlx::query(&format!(
        "{MEMORY_SELECT}
         JOIN memory_versions_fts ON memory_versions_fts.rowid = v.rowid
         WHERE m.status = 'active' AND memory_versions_fts MATCH ?3 AND {VISIBLE}
         ORDER BY m.importance DESC, m.updated_at DESC
         LIMIT ?4"
    ))
    .bind(agent_id)
    .bind(user_id)
    .bind(match_query)
    .bind(limit)
    .fetch_all(db.read_pool())
    .await
    .map_err(DbError::from)?;
    rows.iter()
        .map(map_memory)
        .collect::<Result<Vec<_>, _>>()
        .map_err(AppError::from)
}

async fn write_memory(db: &Database, draft: NewMemory) -> Result<MemoryWrite, AppError> {
    let hash = sha256_hex(draft.content.as_bytes());
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            let existing = sqlx::query(&format!(
                "{MEMORY_SELECT}
                 WHERE m.status = 'active' AND m.owner_type = ?1 AND m.owner_id = ?2
                   AND m.category = ?3 AND m.title = ?4
                 ORDER BY m.created_at ASC
                 LIMIT 1"
            ))
            .bind(&draft.owner_type)
            .bind(&draft.owner_id)
            .bind(&draft.category)
            .bind(&draft.title)
            .fetch_optional(tx.as_mut())
            .await?;
            let write = if let Some(row) = existing {
                let current = map_memory(&row)?;
                if current.content_hash == hash {
                    MemoryWrite {
                        memory: current,
                        created: false,
                        changed: false,
                    }
                } else {
                    insert_version(
                        tx.as_mut(),
                        &current,
                        &draft.content,
                        &hash,
                        &draft.source_type,
                        draft.source_ref.clone(),
                        draft.now_ms,
                    )
                    .await?
                }
            } else {
                insert_memory(tx.as_mut(), &draft, &hash).await?
            };
            tx.commit().await?;
            Ok(write)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

async fn append_version(
    db: &Database,
    current: MemoryView,
    content: String,
    hash: String,
    source_type: String,
    source_ref: Option<String>,
    now_ms: i64,
) -> Result<MemoryWrite, AppError> {
    db.write(move |mut conn| async move {
        let result = async {
            let mut tx = conn.begin().await?;
            let write = insert_version(
                tx.as_mut(),
                &current,
                &content,
                &hash,
                &source_type,
                source_ref.clone(),
                now_ms,
            )
            .await?;
            tx.commit().await?;
            Ok(write)
        }
        .await;
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

async fn insert_memory(
    conn: &mut sqlx::SqliteConnection,
    draft: &NewMemory,
    hash: &str,
) -> Result<MemoryWrite, DbError> {
    let id = new_id();
    let version_id = new_id();
    sqlx::query(
        "INSERT INTO memories (
            id, owner_type, owner_id, category, title, current_version, importance, status,
            created_at, updated_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6, 'active', ?7, ?7)",
    )
    .bind(id.to_string())
    .bind(&draft.owner_type)
    .bind(&draft.owner_id)
    .bind(&draft.category)
    .bind(&draft.title)
    .bind(draft.importance)
    .bind(draft.now_ms)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO memory_versions (
            id, memory_id, version, content, content_hash, source_type, source_ref, confidence,
            metadata_json, created_at
        ) VALUES (?1, ?2, 1, ?3, ?4, ?5, ?6, NULL, '{}', ?7)",
    )
    .bind(version_id.to_string())
    .bind(id.to_string())
    .bind(&draft.content)
    .bind(hash)
    .bind(&draft.source_type)
    .bind(&draft.source_ref)
    .bind(draft.now_ms)
    .execute(&mut *conn)
    .await?;
    let row = sqlx::query(&format!("{MEMORY_SELECT} WHERE m.id = ?1"))
        .bind(id.to_string())
        .fetch_one(&mut *conn)
        .await?;
    Ok(MemoryWrite {
        memory: map_memory(&row)?,
        created: true,
        changed: true,
    })
}

#[allow(clippy::too_many_arguments)]
async fn insert_version(
    conn: &mut sqlx::SqliteConnection,
    current: &MemoryView,
    content: &str,
    hash: &str,
    source_type: &str,
    source_ref: Option<String>,
    now_ms: i64,
) -> Result<MemoryWrite, DbError> {
    let next = current.version + 1;
    let version_id = new_id();
    sqlx::query(
        "INSERT INTO memory_versions (
            id, memory_id, version, content, content_hash, source_type, source_ref, confidence,
            metadata_json, created_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, '{}', ?8)",
    )
    .bind(version_id.to_string())
    .bind(current.id.to_string())
    .bind(next)
    .bind(content)
    .bind(hash)
    .bind(source_type)
    .bind(source_ref)
    .bind(now_ms)
    .execute(&mut *conn)
    .await?;
    sqlx::query("UPDATE memories SET current_version = ?1, updated_at = ?2 WHERE id = ?3")
        .bind(next)
        .bind(now_ms)
        .bind(current.id.to_string())
        .execute(&mut *conn)
        .await?;
    let row = sqlx::query(&format!("{MEMORY_SELECT} WHERE m.id = ?1"))
        .bind(current.id.to_string())
        .fetch_one(&mut *conn)
        .await?;
    Ok(MemoryWrite {
        memory: map_memory(&row)?,
        created: false,
        changed: true,
    })
}

async fn can_read(
    db: &Database,
    viewer: &MemoryViewer,
    memory: &MemoryView,
) -> Result<bool, AppError> {
    if viewer_owns(viewer, &memory.owner_type, &memory.owner_id) {
        return Ok(true);
    }
    has_grant(db, memory.id, viewer, None).await
}

async fn can_write(
    db: &Database,
    viewer: &MemoryViewer,
    memory: &MemoryView,
) -> Result<bool, AppError> {
    if viewer_owns(viewer, &memory.owner_type, &memory.owner_id) {
        return Ok(true);
    }
    has_grant(db, memory.id, viewer, Some("write")).await
}

async fn has_grant(
    db: &Database,
    memory_id: Uuid,
    viewer: &MemoryViewer,
    permission: Option<&str>,
) -> Result<bool, AppError> {
    let (agent_id, user_id) = viewer_binds(viewer);
    let count: i64 = if let Some(permission) = permission {
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM memory_grants
             WHERE memory_id = ?4
               AND permission = ?3
               AND (
                 (?1 IS NOT NULL AND grantee_type = 'agent' AND grantee_id = ?1)
                 OR (?2 IS NOT NULL AND grantee_type = 'user' AND grantee_id = ?2)
               )",
        )
        .bind(agent_id)
        .bind(user_id)
        .bind(permission)
        .bind(memory_id.to_string())
        .fetch_one(db.read_pool())
        .await
    } else {
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM memory_grants
             WHERE memory_id = ?3
               AND (
                 (?1 IS NOT NULL AND grantee_type = 'agent' AND grantee_id = ?1)
                 OR (?2 IS NOT NULL AND grantee_type = 'user' AND grantee_id = ?2)
               )",
        )
        .bind(agent_id)
        .bind(user_id)
        .bind(memory_id.to_string())
        .fetch_one(db.read_pool())
        .await
    }
    .map_err(DbError::from)?;
    Ok(count > 0)
}

async fn find_grant(
    db: &Database,
    memory_id: Uuid,
    grantee_type: &str,
    grantee_id: &str,
    permission: &str,
) -> Result<Option<MemoryGrantRecord>, AppError> {
    let row = sqlx::query(
        "SELECT id, memory_id, grantee_type, grantee_id, permission, created_at
         FROM memory_grants
         WHERE memory_id = ?1 AND grantee_type = ?2 AND grantee_id = ?3 AND permission = ?4",
    )
    .bind(memory_id.to_string())
    .bind(grantee_type)
    .bind(grantee_id)
    .bind(permission)
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    row.map(|row| map_grant(&row))
        .transpose()
        .map_err(AppError::from)
}

async fn get_grant(db: &Database, id: Uuid) -> Result<MemoryGrantRecord, AppError> {
    let row = sqlx::query(
        "SELECT id, memory_id, grantee_type, grantee_id, permission, created_at
         FROM memory_grants WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_optional(db.read_pool())
    .await
    .map_err(DbError::from)?;
    row.map(|row| map_grant(&row))
        .transpose()?
        .ok_or_else(|| not_found("记忆授权", id))
}

fn viewer_binds(viewer: &MemoryViewer) -> (Option<String>, Option<String>) {
    (
        viewer.agent_id.map(|id| id.to_string()),
        viewer
            .user_id
            .as_ref()
            .filter(|value| !value.is_empty())
            .cloned(),
    )
}

fn viewer_owns(viewer: &MemoryViewer, owner_type: &str, owner_id: &str) -> bool {
    match owner_type {
        "agent" => viewer.agent_id.map(|id| id.to_string()).as_deref() == Some(owner_id),
        "user" => viewer.user_id.as_deref() == Some(owner_id),
        _ => false,
    }
}

fn normalize_draft(mut draft: NewMemory) -> Result<NewMemory, AppError> {
    draft.owner_type = draft.owner_type.trim().to_string();
    draft.owner_id = draft.owner_id.trim().to_string();
    draft.category = draft.category.trim().to_string();
    draft.title = draft.title.trim().to_string();
    draft.content = normalize_content(draft.content)?;
    draft.source_type = draft.source_type.trim().to_string();
    validate_owner_type(&draft.owner_type)?;
    if draft.owner_id.is_empty() || draft.owner_id.chars().count() > 200 {
        return Err(AppError::Validation {
            message: "记忆拥有者无效".into(),
        });
    }
    if draft.owner_type == "agent" {
        let _ = parse_agent_id(&draft.owner_id)?;
    }
    if draft.category.is_empty() || draft.category.chars().count() > 64 {
        return Err(AppError::Validation {
            message: "记忆分类无效".into(),
        });
    }
    if draft.title.is_empty() || draft.title.chars().count() > 200 {
        return Err(AppError::Validation {
            message: "记忆标题无效".into(),
        });
    }
    if !(0..=100).contains(&draft.importance) {
        return Err(AppError::Validation {
            message: "记忆重要度必须在 0 到 100 之间".into(),
        });
    }
    validate_source(&draft.source_type)?;
    Ok(draft)
}

fn normalize_content(content: String) -> Result<String, AppError> {
    let content = content.trim().to_string();
    if content.is_empty() {
        return Err(AppError::Validation {
            message: "记忆内容不能为空".into(),
        });
    }
    if content.chars().count() > 20_000 {
        return Err(AppError::Validation {
            message: "记忆内容超过长度上限".into(),
        });
    }
    Ok(content)
}

fn validate_owner_type(value: &str) -> Result<(), AppError> {
    match value {
        "user" | "agent" => Ok(()),
        _ => Err(AppError::Validation {
            message: "记忆归属只能是 user 或 agent".into(),
        }),
    }
}

fn validate_source(value: &str) -> Result<(), AppError> {
    match value {
        "user" | "agent" | "system" | "tool" => Ok(()),
        _ => Err(AppError::Validation {
            message: "记忆来源无效".into(),
        }),
    }
}

fn validate_status(value: &str) -> Result<(), AppError> {
    match value {
        "active" | "archived" | "tombstone" => Ok(()),
        _ => Err(AppError::Validation {
            message: "记忆状态无效".into(),
        }),
    }
}

fn validate_permission(value: &str) -> Result<(), AppError> {
    match value {
        "read" | "write" => Ok(()),
        _ => Err(AppError::Validation {
            message: "记忆权限只能是 read 或 write".into(),
        }),
    }
}

fn parse_agent_id(value: &str) -> Result<Uuid, AppError> {
    Uuid::parse_str(value).map_err(|_| AppError::Validation {
        message: "Agent 记忆的拥有者必须是 Agent ID".into(),
    })
}

fn map_memory(row: &sqlx::sqlite::SqliteRow) -> Result<MemoryView, DbError> {
    Ok(MemoryView {
        id: row_uuid(row, "id")?,
        owner_type: row.try_get("owner_type")?,
        owner_id: row.try_get("owner_id")?,
        category: row.try_get("category")?,
        title: row.try_get("title")?,
        importance: row.try_get("importance")?,
        status: row.try_get("status")?,
        version: row.try_get("version")?,
        content: row.try_get("content")?,
        content_hash: row.try_get("content_hash")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn map_grant(row: &sqlx::sqlite::SqliteRow) -> Result<MemoryGrantRecord, DbError> {
    Ok(MemoryGrantRecord {
        id: row_uuid(row, "id")?,
        memory_id: row_uuid(row, "memory_id")?,
        grantee_type: row.try_get("grantee_type")?,
        grantee_id: row.try_get("grantee_id")?,
        permission: row.try_get("permission")?,
        created_at: row.try_get("created_at")?,
    })
}
