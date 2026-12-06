//! 用 SQLite backup API 的 `VACUUM INTO` 做一致性快照，并复制产物目录。
//! 不复制 WAL 文件。恢复只写入尚不存在的数据库和空的产物目录。

use std::fs;
use std::path::{Path, PathBuf};

use personal_agent_common::{now_ms, AppError};
use serde::Serialize;

use crate::Database;

#[derive(Debug, Clone, Serialize)]
pub struct BackupManifest {
    pub format: u32,
    pub created_at_ms: i64,
    pub artifact_files: u64,
    pub artifact_bytes: u64,
}

pub async fn create_backup(
    db: &Database,
    artifact_root: &Path,
    destination: &Path,
) -> Result<BackupManifest, AppError> {
    if destination.as_os_str().is_empty() {
        return Err(AppError::Validation {
            message: "备份目录不能为空".into(),
        });
    }
    fs::create_dir_all(destination).map_err(|_| AppError::Storage {
        message: "无法创建备份目录".into(),
    })?;
    ensure_not_nested(artifact_root, destination)?;
    let database_path = destination.join("agent.db");
    if database_path.exists() {
        return Err(AppError::Conflict {
            message: "备份目录里已经有数据库快照".into(),
        });
    }
    vacuum_into(db, &database_path).await?;
    let artifact_dest = destination.join("artifacts");
    let (artifact_files, artifact_bytes) = if artifact_root.exists() {
        copy_tree(artifact_root, &artifact_dest)?
    } else {
        fs::create_dir_all(&artifact_dest).map_err(|_| AppError::Storage {
            message: "无法创建备份中的产物目录".into(),
        })?;
        (0, 0)
    };
    let manifest = BackupManifest {
        format: 1,
        created_at_ms: now_ms(),
        artifact_files,
        artifact_bytes,
    };
    let body = serde_json::to_vec_pretty(&manifest).map_err(|_| AppError::Internal {
        message: "无法写入备份清单".into(),
    })?;
    fs::write(destination.join("manifest.json"), body).map_err(|_| AppError::Storage {
        message: "无法写入备份清单".into(),
    })?;
    Ok(manifest)
}

pub fn restore_backup(
    source: &Path,
    database_path: &Path,
    artifact_root: &Path,
) -> Result<(), AppError> {
    let snapshot = source.join("agent.db");
    if !snapshot.is_file() {
        return Err(AppError::Validation {
            message: "备份里没有数据库快照".into(),
        });
    }
    if database_path.exists()
        || wal_sidecar(database_path).exists()
        || shm_sidecar(database_path).exists()
    {
        return Err(AppError::Conflict {
            message: "目标数据库已经存在，恢复不会覆盖现有数据".into(),
        });
    }
    if artifact_root.exists() && directory_not_empty(artifact_root)? {
        return Err(AppError::Conflict {
            message: "目标产物目录不是空的，恢复不会覆盖现有文件".into(),
        });
    }
    if let Some(parent) = database_path.parent() {
        fs::create_dir_all(parent).map_err(|_| AppError::Storage {
            message: "无法创建数据库目录".into(),
        })?;
    }
    fs::copy(&snapshot, database_path).map_err(|_| AppError::Storage {
        message: "无法恢复数据库快照".into(),
    })?;
    let stored = source.join("artifacts");
    if stored.exists() {
        copy_tree(&stored, artifact_root)?;
    } else {
        fs::create_dir_all(artifact_root).map_err(|_| AppError::Storage {
            message: "无法创建产物目录".into(),
        })?;
    }
    Ok(())
}

async fn vacuum_into(db: &Database, destination: &Path) -> Result<(), AppError> {
    let literal = sql_path(destination)?;
    let statement = format!("VACUUM INTO {literal}");
    db.write(move |mut conn| async move {
        let result = sqlx::query(&statement)
            .execute(&mut conn)
            .await
            .map(|_| ())
            .map_err(|err| crate::DbError::Io(format!("在线备份失败：{err}")));
        (conn, result)
    })
    .await
    .map_err(AppError::from)
}

fn sql_path(path: &Path) -> Result<String, AppError> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|_| AppError::Storage {
                message: "无法解析备份路径".into(),
            })?
            .join(path)
    };
    let text = absolute.to_str().ok_or_else(|| AppError::Validation {
        message: "备份路径含有无法表示的字符".into(),
    })?;
    if text.contains('\0') || text.contains('\n') || text.contains('\r') {
        return Err(AppError::Validation {
            message: "备份路径无效".into(),
        });
    }
    Ok(format!("'{}'", text.replace('\'', "''")))
}

fn copy_tree(source: &Path, destination: &Path) -> Result<(u64, u64), AppError> {
    fs::create_dir_all(destination).map_err(|_| AppError::Storage {
        message: "无法创建产物目录".into(),
    })?;
    let mut files = 0u64;
    let mut bytes = 0u64;
    copy_tree_inner(source, destination, &mut files, &mut bytes)?;
    Ok((files, bytes))
}

fn copy_tree_inner(
    source: &Path,
    destination: &Path,
    files: &mut u64,
    bytes: &mut u64,
) -> Result<(), AppError> {
    for entry in fs::read_dir(source).map_err(|_| AppError::Storage {
        message: "无法读取产物目录".into(),
    })? {
        let entry = entry.map_err(|_| AppError::Storage {
            message: "无法读取产物目录".into(),
        })?;
        let file_type = entry.file_type().map_err(|_| AppError::Storage {
            message: "无法识别产物文件".into(),
        })?;
        if file_type.is_symlink() {
            return Err(AppError::Validation {
                message: "产物目录不能包含符号链接".into(),
            });
        }
        let target = destination.join(entry.file_name());
        if file_type.is_dir() {
            fs::create_dir_all(&target).map_err(|_| AppError::Storage {
                message: "无法创建产物子目录".into(),
            })?;
            copy_tree_inner(&entry.path(), &target, files, bytes)?;
        } else if file_type.is_file() {
            let copied = fs::copy(entry.path(), &target).map_err(|_| AppError::Storage {
                message: "无法复制产物".into(),
            })?;
            *files += 1;
            *bytes += copied;
        }
    }
    Ok(())
}

fn ensure_not_nested(artifact_root: &Path, destination: &Path) -> Result<(), AppError> {
    if artifact_root.as_os_str().is_empty() || !artifact_root.exists() {
        return Ok(());
    }
    let root = fs::canonicalize(artifact_root).map_err(|_| AppError::Storage {
        message: "无法解析产物目录".into(),
    })?;
    let dest = fs::canonicalize(destination).map_err(|_| AppError::Storage {
        message: "无法解析备份目录".into(),
    })?;
    if dest.starts_with(&root) || root.starts_with(&dest) {
        return Err(AppError::Validation {
            message: "备份目录不能和产物目录互相包含".into(),
        });
    }
    Ok(())
}

fn directory_not_empty(path: &Path) -> Result<bool, AppError> {
    let mut entries = fs::read_dir(path).map_err(|_| AppError::Storage {
        message: "无法读取产物目录".into(),
    })?;
    Ok(entries.next().is_some())
}

fn wal_sidecar(path: &Path) -> PathBuf {
    let mut text = path.as_os_str().to_os_string();
    text.push("-wal");
    PathBuf::from(text)
}

fn shm_sidecar(path: &Path) -> PathBuf {
    let mut text = path.as_os_str().to_os_string();
    text.push("-shm");
    PathBuf::from(text)
}
