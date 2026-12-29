//! 用 SQLite backup API 的 `VACUUM INTO` 做一致性快照，并复制产物目录。
//! 不复制 WAL 文件。恢复只写入尚不存在的数据库和空的产物目录。

use std::ffi::OsString;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use personal_agent_common::{new_id, now_ms, AppError};
use serde::{Deserialize, Serialize};

use crate::Database;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupManifest {
    pub format: u32,
    pub created_at_ms: i64,
    pub artifact_files: u64,
    pub artifact_bytes: u64,
}

/// 先在同一父目录的临时 staging 目录里完成全部内容，再原子改名发布。
/// 目标已存在时只接受空目录，非空目录（含已有 agent.db/artifacts/manifest 或无关文件）一律拒绝。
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
    // ---- 路径与目标预检：在任何写入/创建目录之前完成 ----
    let destination = absolute_lexical(destination)?;
    let mut destination_existed = false;
    match fs::symlink_metadata(&destination) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(AppError::Conflict {
                    message: "备份目标已存在且不是普通目录".into(),
                });
            }
            if directory_not_empty(&destination)? {
                return Err(AppError::Conflict {
                    message: "备份目标目录非空，拒绝覆盖已有数据".into(),
                });
            }
            destination_existed = true;
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => {
            return Err(AppError::Storage {
                message: "无法检查备份目标目录".into(),
            });
        }
    }
    ensure_not_nested(artifact_root, &destination)?;
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .ok_or_else(|| AppError::Validation {
            message: "备份目录无效".into(),
        })?
        .to_path_buf();
    let existing_ancestor = nearest_existing_ancestor(&parent);
    if fs::create_dir_all(&parent).is_err() {
        cleanup_empty_ancestors(&parent, existing_ancestor.as_deref());
        return Err(AppError::Storage {
            message: "无法创建备份父目录".into(),
        });
    }

    // ---- staging：所有写入都发生在这里，不触碰目标目录 ----
    let staging = parent.join(format!(".pa-backup-staging-{}", new_id()));
    if fs::create_dir(&staging).is_err() {
        cleanup_empty_ancestors(&parent, existing_ancestor.as_deref());
        return Err(AppError::Storage {
            message: "无法创建备份暂存目录".into(),
        });
    }
    let manifest = match build_backup_staging(db, artifact_root, &staging).await {
        Ok(manifest) => manifest,
        Err(err) => {
            let _ = fs::remove_dir_all(&staging);
            cleanup_empty_ancestors(&parent, existing_ancestor.as_deref());
            return Err(err);
        }
    };
    if let Err(err) = publish_backup(&staging, &destination, destination_existed) {
        let _ = fs::remove_dir_all(&staging);
        cleanup_empty_ancestors(&parent, existing_ancestor.as_deref());
        return Err(err);
    }
    Ok(manifest)
}

async fn build_backup_staging(
    db: &Database,
    artifact_root: &Path,
    staging: &Path,
) -> Result<BackupManifest, AppError> {
    vacuum_into(db, &staging.join("agent.db")).await?;
    let artifact_dest = staging.join("artifacts");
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
    let mut file = File::create(staging.join("manifest.json")).map_err(|_| AppError::Storage {
        message: "无法写入备份清单".into(),
    })?;
    file.write_all(&body)
        .and_then(|_| file.sync_all())
        .map_err(|_| AppError::Storage {
            message: "无法写入备份清单".into(),
        })?;
    Ok(manifest)
}

fn publish_backup(
    staging: &Path,
    destination: &Path,
    destination_existed: bool,
) -> Result<(), AppError> {
    if destination_existed {
        // 预检时目标为空目录；删除前再次确认它仍是空目录，绝不删除有内容的目录。
        match fs::symlink_metadata(destination) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    return Err(AppError::Conflict {
                        message: "备份目标在发布前发生变化".into(),
                    });
                }
                if directory_not_empty(destination)? {
                    return Err(AppError::Conflict {
                        message: "备份目标在发布前出现新内容，拒绝覆盖".into(),
                    });
                }
                fs::remove_dir(destination).map_err(|_| AppError::Storage {
                    message: "无法替换空的备份目标目录".into(),
                })?;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => {
                return Err(AppError::Storage {
                    message: "无法检查备份目标目录".into(),
                });
            }
        }
    } else if fs::symlink_metadata(destination).is_ok() {
        return Err(AppError::Conflict {
            message: "备份目标在发布前出现新内容，拒绝覆盖".into(),
        });
    }
    match rename_directory_with_retry(staging, destination) {
        Ok(()) => Ok(()),
        Err(_) => {
            if destination_existed {
                let _ = fs::create_dir(destination);
            }
            Err(AppError::Storage {
                message: "无法原子发布备份目录".into(),
            })
        }
    }
}

fn rename_directory_with_retry(staging: &Path, destination: &Path) -> std::io::Result<()> {
    retry_transient_rename(|| fs::rename(staging, destination))
}

/// Windows 上杀毒扫描或短暂文件句柄可让目录改名暂时返回 5/32/33。
/// 只在发布阶段对这些 OS 瞬态错误短退避重试，其他错误与最终失败原样返回。
fn retry_transient_rename(mut rename: impl FnMut() -> std::io::Result<()>) -> std::io::Result<()> {
    const MAX_ATTEMPTS: u32 = 8;
    let mut delay_ms = 10;
    for attempt in 1..=MAX_ATTEMPTS {
        match rename() {
            Ok(()) => return Ok(()),
            Err(err)
                if attempt < MAX_ATTEMPTS && matches!(err.raw_os_error(), Some(5 | 32 | 33)) =>
            {
                std::thread::sleep(Duration::from_millis(delay_ms));
                delay_ms = (delay_ms * 2).min(80);
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!("rename loop always returns")
}

/// 恢复前校验清单、快照和产物真实计数；全部通过后才写入目标。
pub fn restore_backup(
    source: &Path,
    database_path: &Path,
    artifact_root: &Path,
) -> Result<(), AppError> {
    if database_path.as_os_str().is_empty() || artifact_root.as_os_str().is_empty() {
        return Err(AppError::Validation {
            message: "恢复目标不能为空".into(),
        });
    }
    // ---- 全部预检在写入任何目标文件之前完成 ----
    let manifest = read_manifest(source)?;
    let snapshot = source.join("agent.db");
    require_regular_file(
        &snapshot,
        "备份里没有数据库快照",
        "备份的数据库快照不是普通文件",
    )?;
    let stored = source.join("artifacts");
    validate_stored_artifacts(&stored, &manifest)?;
    if path_occupied(database_path)
        || path_occupied(&wal_sidecar(database_path))
        || path_occupied(&shm_sidecar(database_path))
    {
        return Err(AppError::Conflict {
            message: "目标数据库已经存在，恢复不会覆盖现有数据".into(),
        });
    }
    let artifact_root_existed = match fs::symlink_metadata(artifact_root) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(AppError::Conflict {
                    message: "目标产物路径已存在且不是普通目录，恢复不会覆盖".into(),
                });
            }
            if directory_not_empty(artifact_root)? {
                return Err(AppError::Conflict {
                    message: "目标产物目录不是空的，恢复不会覆盖现有文件".into(),
                });
            }
            true
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => {
            return Err(AppError::Storage {
                message: "无法检查目标产物目录".into(),
            });
        }
    };

    // ---- 预检通过，开始写入 ----
    let parent = database_path
        .parent()
        .filter(|path| !path.as_os_str().is_empty());
    let existing_ancestor = parent.and_then(nearest_existing_ancestor);
    if let Some(parent) = parent {
        if fs::create_dir_all(parent).is_err() {
            cleanup_empty_ancestors(parent, existing_ancestor.as_deref());
            return Err(AppError::Storage {
                message: "无法创建数据库目录".into(),
            });
        }
    }
    if fs::copy(&snapshot, database_path).is_err() {
        let _ = fs::remove_file(database_path);
        if let Some(parent) = parent {
            cleanup_empty_ancestors(parent, existing_ancestor.as_deref());
        }
        return Err(AppError::Storage {
            message: "无法恢复数据库快照".into(),
        });
    }
    #[cfg(test)]
    if let Err(err) = run_restore_after_snapshot_hook(artifact_root, &stored) {
        cleanup_failed_restore(database_path, artifact_root, artifact_root_existed);
        if let Some(parent) = parent {
            cleanup_empty_ancestors(parent, existing_ancestor.as_deref());
        }
        return Err(err);
    }
    let copied = match copy_tree(&stored, artifact_root) {
        Ok(counts) if counts == (manifest.artifact_files, manifest.artifact_bytes) => Ok(()),
        Ok(_) => Err(AppError::Validation {
            message: "恢复后的产物数量与备份清单不一致".into(),
        }),
        Err(err) => Err(err),
    };
    if let Err(err) = copied {
        cleanup_failed_restore(database_path, artifact_root, artifact_root_existed);
        if let Some(parent) = parent {
            cleanup_empty_ancestors(parent, existing_ancestor.as_deref());
        }
        return Err(err);
    }
    Ok(())
}

fn cleanup_failed_restore(database_path: &Path, artifact_root: &Path, artifact_root_existed: bool) {
    let _ = fs::remove_file(database_path);
    if artifact_root_existed {
        // 目标目录原先存在（空目录）：清掉本次复制的内容后恢复为空目录。
        let _ = fs::remove_dir_all(artifact_root);
        let _ = fs::create_dir_all(artifact_root);
    } else {
        let _ = fs::remove_dir_all(artifact_root);
    }
}

fn read_manifest(source: &Path) -> Result<BackupManifest, AppError> {
    let manifest_path = source.join("manifest.json");
    match fs::symlink_metadata(&manifest_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(AppError::Validation {
                    message: "备份清单 manifest.json 不是普通文件".into(),
                });
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(AppError::Validation {
                message: "备份里缺少清单文件 manifest.json".into(),
            });
        }
        Err(_) => {
            return Err(AppError::Storage {
                message: "无法读取备份清单".into(),
            });
        }
    }
    let body = fs::read(&manifest_path).map_err(|_| AppError::Storage {
        message: "无法读取备份清单".into(),
    })?;
    let manifest: BackupManifest =
        serde_json::from_slice(&body).map_err(|_| AppError::Validation {
            message: "无法解析备份清单 manifest.json".into(),
        })?;
    if manifest.format != 1 {
        return Err(AppError::Validation {
            message: format!("不支持的备份清单格式：{}", manifest.format),
        });
    }
    Ok(manifest)
}

fn require_regular_file(
    path: &Path,
    missing_message: &str,
    invalid_message: &str,
) -> Result<(), AppError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if !meta.file_type().is_symlink() && meta.is_file() => Ok(()),
        Ok(_) => Err(AppError::Validation {
            message: invalid_message.into(),
        }),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Err(AppError::Validation {
            message: missing_message.into(),
        }),
        Err(_) => Err(AppError::Storage {
            message: "无法读取备份内容".into(),
        }),
    }
}

fn validate_stored_artifacts(stored: &Path, manifest: &BackupManifest) -> Result<(), AppError> {
    let meta = match fs::symlink_metadata(stored) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(AppError::Validation {
                message: "备份里缺少 artifacts 产物目录".into(),
            });
        }
        Err(_) => {
            return Err(AppError::Storage {
                message: "无法读取备份产物目录".into(),
            });
        }
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(AppError::Validation {
            message: "备份产物路径不是普通目录（不能是符号链接、联接或文件）".into(),
        });
    }
    let mut files = 0u64;
    let mut bytes = 0u64;
    measure_tree(stored, &mut files, &mut bytes)?;
    if files != manifest.artifact_files || bytes != manifest.artifact_bytes {
        return Err(AppError::Validation {
            message: format!(
                "备份产物与清单不一致：清单记录 {} 个文件 / {} 字节，实际 {} 个文件 / {} 字节",
                manifest.artifact_files, manifest.artifact_bytes, files, bytes
            ),
        });
    }
    Ok(())
}

fn measure_tree(dir: &Path, files: &mut u64, bytes: &mut u64) -> Result<(), AppError> {
    for entry in fs::read_dir(dir).map_err(|_| AppError::Storage {
        message: "无法读取备份产物目录".into(),
    })? {
        let entry = entry.map_err(|_| AppError::Storage {
            message: "无法读取备份产物目录".into(),
        })?;
        let file_type = entry.file_type().map_err(|_| AppError::Storage {
            message: "无法识别备份产物文件".into(),
        })?;
        if file_type.is_symlink() {
            return Err(AppError::Validation {
                message: "备份产物目录不能包含符号链接或联接".into(),
            });
        }
        if file_type.is_dir() {
            measure_tree(&entry.path(), files, bytes)?;
        } else if file_type.is_file() {
            let len = entry
                .metadata()
                .map_err(|_| AppError::Storage {
                    message: "无法读取备份产物文件信息".into(),
                })?
                .len();
            *files = files.checked_add(1).ok_or_else(|| AppError::Validation {
                message: "备份产物数量溢出".into(),
            })?;
            *bytes = bytes.checked_add(len).ok_or_else(|| AppError::Validation {
                message: "备份产物大小溢出".into(),
            })?;
        } else {
            return Err(AppError::Validation {
                message: "备份产物目录包含不支持的文件类型".into(),
            });
        }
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
            *files = files.checked_add(1).ok_or_else(|| AppError::Validation {
                message: "产物数量溢出".into(),
            })?;
            *bytes = bytes
                .checked_add(copied)
                .ok_or_else(|| AppError::Validation {
                    message: "产物大小溢出".into(),
                })?;
        } else {
            return Err(AppError::Validation {
                message: "产物目录只能包含普通文件和目录".into(),
            });
        }
    }
    Ok(())
}

fn ensure_not_nested(artifact_root: &Path, destination: &Path) -> Result<(), AppError> {
    if artifact_root.as_os_str().is_empty() {
        return Ok(());
    }
    if let Err(err) = fs::symlink_metadata(artifact_root) {
        return if err.kind() == std::io::ErrorKind::NotFound {
            Ok(())
        } else {
            Err(AppError::Storage {
                message: "无法解析产物目录".into(),
            })
        };
    }
    let root = fs::canonicalize(artifact_root).map_err(|_| AppError::Storage {
        message: "无法解析产物目录".into(),
    })?;
    // 目标可以尚不存在：解析最近的存在祖先并拼回缺失部分，再比较规范化路径。
    let dest = resolve_path(destination)?;
    if dest.starts_with(&root) || root.starts_with(&dest) {
        return Err(AppError::Validation {
            message: "备份目录不能和产物目录互相包含".into(),
        });
    }
    Ok(())
}

/// 词法绝对化并消去 `.`/`..`，不访问文件系统。
fn absolute_lexical(path: &Path) -> Result<PathBuf, AppError> {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|_| AppError::Storage {
                message: "无法解析备份路径".into(),
            })?
            .join(path)
    };
    let mut normalized = PathBuf::new();
    for component in joined.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            Component::Normal(part) => normalized.push(part),
        }
    }
    Ok(normalized)
}

/// 解析路径：最近的存在祖先 canonicalize 后拼回尚不存在的后缀（不创建任何东西）。
fn resolve_path(path: &Path) -> Result<PathBuf, AppError> {
    let absolute = absolute_lexical(path)?;
    let mut existing = absolute.as_path();
    let mut missing: Vec<OsString> = Vec::new();
    loop {
        match fs::symlink_metadata(existing) {
            Ok(_) => break,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let Some(name) = existing.file_name() else {
                    return Err(AppError::Storage {
                        message: "无法解析备份路径".into(),
                    });
                };
                missing.push(name.to_os_string());
                let Some(parent) = existing.parent() else {
                    return Err(AppError::Storage {
                        message: "无法解析备份路径".into(),
                    });
                };
                existing = parent;
            }
            Err(_) => {
                return Err(AppError::Storage {
                    message: "无法解析备份路径".into(),
                });
            }
        }
    }
    let mut resolved = fs::canonicalize(existing).map_err(|_| AppError::Storage {
        message: "无法解析备份路径".into(),
    })?;
    for name in missing.iter().rev() {
        resolved.push(name);
    }
    Ok(resolved)
}

fn nearest_existing_ancestor(path: &Path) -> Option<PathBuf> {
    let mut current = Some(path);
    while let Some(candidate) = current {
        if fs::symlink_metadata(candidate).is_ok() {
            return Some(candidate.to_path_buf());
        }
        current = candidate.parent();
    }
    None
}

/// 删除本次失败流程中新建出来的空父目录，直到流程开始前已存在的祖先为止。
fn cleanup_empty_ancestors(parent: &Path, existing_before: Option<&Path>) {
    let Some(stop) = existing_before else {
        return;
    };
    let mut current = parent;
    while current != stop && current.starts_with(stop) {
        if fs::remove_dir(current).is_err() {
            break;
        }
        let Some(next) = current.parent() else {
            break;
        };
        current = next;
    }
}

fn path_occupied(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

fn directory_not_empty(path: &Path) -> Result<bool, AppError> {
    let mut entries = fs::read_dir(path).map_err(|_| AppError::Storage {
        message: "无法读取目录".into(),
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

// 仅供测试注入“快照复制完成后、产物复制前”的失败，用来验证恢复失败后的 best-effort 清理。
#[cfg(test)]
type RestoreAfterSnapshotHook = Box<dyn FnOnce(&Path, &Path) -> Result<(), AppError> + 'static>;

#[cfg(test)]
thread_local! {
    static RESTORE_AFTER_SNAPSHOT_HOOK: std::cell::RefCell<Option<RestoreAfterSnapshotHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_restore_after_snapshot_hook(
    hook: impl FnOnce(&Path, &Path) -> Result<(), AppError> + 'static,
) {
    RESTORE_AFTER_SNAPSHOT_HOOK.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(hook));
    });
}

#[cfg(test)]
fn run_restore_after_snapshot_hook(artifact_root: &Path, stored: &Path) -> Result<(), AppError> {
    let hook = RESTORE_AFTER_SNAPSHOT_HOOK.with(|slot| slot.borrow_mut().take());
    match hook {
        Some(hook) => hook(artifact_root, stored),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::retry_transient_rename;

    #[test]
    fn transient_publish_error_is_retried() {
        let mut attempts = 0;
        let result = retry_transient_rename(|| {
            attempts += 1;
            if attempts < 3 {
                Err(std::io::Error::from_raw_os_error(32))
            } else {
                Ok(())
            }
        });
        assert!(result.is_ok());
        assert_eq!(attempts, 3);
    }

    #[test]
    fn permanent_publish_error_is_not_retried() {
        let mut attempts = 0;
        let result = retry_transient_rename(|| {
            attempts += 1;
            Err(std::io::Error::from_raw_os_error(2))
        });
        assert!(result.is_err());
        assert_eq!(attempts, 1);
    }
}
