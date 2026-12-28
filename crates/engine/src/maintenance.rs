//! Offline maintenance for a V2 data directory: consistent backups, strict
//! restore validation and conservative object garbage collection.
//!
//! These routines assume that all writers have been quiesced. For a live
//! in-process [`Engine`], hold the [`crate::MaintenanceWriteGuard`] returned by
//! [`Engine::begin_maintenance`] across the whole backup, restore or GC call:
//! it drains admitted Engine writes and blocks new ones. These functions do
//! not acquire that guard themselves, so callers may compose them under one
//! guard. The guard is in-process only; for other processes or another
//! `Engine::open` of the same directory, acquire an exclusive
//! [`crate::MaintenanceLease`] before opening the Engine. Engine exposes no
//! public raw database, object-store or thread-path handles; access opened
//! independently of Engine (including via [`Engine::data_dir`]) bypasses the
//! guard and must not run concurrently. Backups are integrity-protected with
//! SHA-256 and are not signatures: they do not prove who produced a manifest.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::UNIX_EPOCH;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

use crate::engine::Engine;
use crate::error::EngineError;
use crate::thread::{now_ms, ContentPart, ThreadLog, ThreadRecord, THREAD_FORMAT_VERSION};

/// On-disk backup format version written into the manifest.
pub const BACKUP_FORMAT_VERSION: u32 = 1;
/// Fixed manifest filename at the root of a published backup.
pub const BACKUP_MANIFEST_NAME: &str = "manifest.json";
/// Explicit schema marker for an object whose `object_refs` are GC edges.
pub const OBJECT_GRAPH_SCHEMA: &str = "personal-agent.object.v1";

/// One file in a backup manifest. `path` is always a `/`-separated relative path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupFile {
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
}

/// Manifest published as the final file inside a backup directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupManifest {
    pub format_version: u32,
    pub created_at: i64,
    pub database_sha256: String,
    pub files: Vec<BackupFile>,
}

/// Result of a successful backup publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupReport {
    pub target: PathBuf,
    pub manifest: BackupManifest,
}

/// Result of a successfully validated and published restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    pub destination: PathBuf,
    pub manifest: BackupManifest,
}

/// Policy for [`collect_garbage`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcOptions {
    /// Unreferenced objects modified within this many milliseconds are kept.
    pub grace_ms: u64,
    /// When true, compute and return the deletion audit without removing files.
    pub dry_run: bool,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            grace_ms: 3_600_000,
            dry_run: false,
        }
    }
}

/// One deleted (or, for a dry run, deletable) content-addressed object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcObject {
    pub sha256: String,
    pub bytes: u64,
    pub modified_ms: i64,
}

/// Result of an object GC pass. The report itself is the caller's audit record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcReport {
    pub dry_run: bool,
    pub scanned_objects: usize,
    pub reachable_objects: usize,
    pub retained_recent_objects: usize,
    pub deleted_objects: Vec<GcObject>,
    pub reclaimed_bytes: u64,
}

fn integrity(detail: impl Into<String>) -> EngineError {
    EngineError::Integrity(detail.into())
}

/// Create a complete backup at `target` outside the data directory.
///
/// The backup runs `VACUUM INTO` on the SQLite connection, copies committed
/// thread JSONL and content-addressed objects, validates the staged tree, writes
/// the manifest last and only then renames staging into place. The caller must
/// quiesce writers. A non-empty target is never overwritten.
pub async fn backup_engine(
    engine: &Engine,
    target: impl AsRef<Path>,
) -> Result<BackupReport, EngineError> {
    let source = fs::canonicalize(engine.data_dir())?;
    let raw_target = target.as_ref();
    let (target_abs, existed_empty) = absolute_destination(raw_target)?;
    if paths_overlap_case_insensitive(&source, &target_abs) {
        return Err(EngineError::Conflict(
            "backup target must not overlap the source data directory".into(),
        ));
    }
    if existed_empty && read_dir_nonempty(&target_abs)? {
        return Err(EngineError::Conflict(
            "backup target directory is not empty".into(),
        ));
    }
    let staging = unique_sibling(&target_abs, "backup");
    fs::create_dir(&staging)?;
    match backup_into(engine, &source, &target_abs, existed_empty, &staging).await {
        Ok(report) => Ok(report),
        Err(error) => {
            let _ = fs::remove_dir_all(&staging);
            Err(error)
        }
    }
}

async fn backup_into(
    engine: &Engine,
    source: &Path,
    target: &Path,
    existed_empty: bool,
    staging: &Path,
) -> Result<BackupReport, EngineError> {
    let intents: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM log_intents WHERE state IN ('prepared', 'appended')",
    )
    .fetch_one(engine.db())
    .await?;
    if intents != 0 {
        return Err(EngineError::Conflict(format!(
            "cannot back up while {intents} recovery log intents are unfinished"
        )));
    }
    let staging_dir = source.join("staging");
    ensure_plain_dir(&staging_dir)?;
    if read_dir_nonempty(&staging_dir)? {
        return Err(EngineError::Conflict(
            "cannot back up while staging contains unfinished data".into(),
        ));
    }
    // A single VACUUM INTO statement produces a transactionally consistent
    // snapshot including committed rows still present in the source WAL.
    let db_target = staging.join("agent.db");
    sqlx::query("VACUUM INTO ?")
        .bind(db_target.to_string_lossy().into_owned())
        .execute(engine.db())
        .await?;
    OpenOptions::new()
        .write(true)
        .open(&db_target)?
        .sync_all()?;
    // `objects` may legitimately contain no files yet; the restore validator
    // still requires the fixed directories to exist in the staged tree.
    fs::create_dir_all(staging.join("threads"))?;
    fs::create_dir_all(staging.join("objects"))?;
    let mut manifest_files = vec![BackupFile {
        path: "agent.db".into(),
        bytes: fs::metadata(&db_target)?.len(),
        sha256: hash_file(&db_target)?,
    }];
    for (folder, required, skip_tmp) in [
        ("threads", true, false),
        ("objects", true, true),
        ("artifacts", false, false),
    ] {
        let root = source.join(folder);
        match fs::symlink_metadata(&root) {
            Ok(meta) => {
                if !is_plain_dir(&meta) {
                    return Err(integrity(format!(
                        "{} is not a plain directory",
                        root.display()
                    )));
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && !required => continue,
            Err(error) => return Err(error.into()),
        }
        let mut files = Vec::new();
        walk_files(&root, Path::new(""), skip_tmp, &mut files)?;
        for (relative, absolute) in files {
            let rel_string = manifest_path(&Path::new(folder).join(&relative))?;
            let dest = staging.join(folder).join(&relative);
            let (bytes, sha256) = copy_and_hash(&absolute, &dest)?;
            manifest_files.push(BackupFile {
                path: rel_string,
                bytes,
                sha256,
            });
        }
    }
    manifest_files.sort_by(|a, b| a.path.cmp(&b.path));
    let database_sha256 = manifest_files
        .iter()
        .find(|f| f.path == "agent.db")
        .map(|f| f.sha256.clone())
        .ok_or_else(|| integrity("backup manifest lacks agent.db"))?;
    let manifest = BackupManifest {
        format_version: BACKUP_FORMAT_VERSION,
        created_at: now_ms(),
        database_sha256,
        files: manifest_files,
    };
    validate_data_tree(staging).await?;
    let encoded = serde_json::to_vec_pretty(&manifest)?;
    let manifest_path = staging.join(BACKUP_MANIFEST_NAME);
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&manifest_path)?;
        file.write_all(&encoded)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
    }
    if existed_empty {
        fs::remove_dir(target)?;
    }
    if let Err(error) = fs::rename(staging, target) {
        if existed_empty {
            let _ = fs::create_dir(target);
        }
        return Err(error.into());
    }
    sync_parent_best_effort(target);
    Ok(BackupReport {
        target: target.to_path_buf(),
        manifest,
    })
}

/// Verify a published backup without modifying it.
pub async fn verify_backup(backup: impl AsRef<Path>) -> Result<BackupManifest, EngineError> {
    let backup = backup.as_ref();
    let root_meta = fs::symlink_metadata(backup)?;
    if !is_plain_dir(&root_meta) {
        return Err(integrity(format!(
            "backup {} is not a plain directory",
            backup.display()
        )));
    }
    let manifest_file = backup.join(BACKUP_MANIFEST_NAME);
    let manifest_meta = fs::symlink_metadata(&manifest_file)?;
    if !manifest_meta.is_file() || is_link_like(&manifest_meta) {
        return Err(integrity("backup manifest must be a regular file"));
    }
    let manifest: BackupManifest = serde_json::from_slice(&fs::read(&manifest_file)?)?;
    validate_manifest_shape(&manifest)?;
    let mut actual = Vec::new();
    walk_files(backup, Path::new(""), false, &mut actual)?;
    let mut actual_set: BTreeMap<String, PathBuf> = BTreeMap::new();
    for (relative, absolute) in actual {
        let rel = manifest_path(&relative)?;
        if rel == BACKUP_MANIFEST_NAME {
            continue;
        }
        if actual_set
            .insert(rel.to_ascii_lowercase(), absolute)
            .is_some()
        {
            return Err(integrity(format!("backup contains duplicate path {rel}")));
        }
    }
    if actual_set.len() != manifest.files.len() {
        return Err(integrity(format!(
            "backup file count mismatch: manifest {}, actual {}",
            manifest.files.len(),
            actual_set.len()
        )));
    }
    for file in &manifest.files {
        let Some(path) = actual_set.remove(&file.path.to_ascii_lowercase()) else {
            return Err(integrity(format!("backup is missing {}", file.path)));
        };
        verify_file(&path, file)?;
    }
    if !actual_set.is_empty() {
        return Err(integrity("backup contains files not listed in manifest"));
    }
    validate_data_tree(backup).await?;
    Ok(manifest)
}

/// Restore a verified backup into an absent or empty destination.
///
/// Every source file is copied into a sibling staging directory while being
/// hashed; manifest shape, all hashes, SQLite integrity, JSONL tails, control
/// rows, object layout and explicit object references are validated before the
/// staging tree is atomically renamed into place. On failure destination and
/// staging artifacts are left as they were before the call (except the caller's
/// own pre-existing empty destination is never removed until publish).
pub async fn restore_backup(
    backup: impl AsRef<Path>,
    destination: impl AsRef<Path>,
) -> Result<RestoreReport, EngineError> {
    let backup = fs::canonicalize(backup.as_ref())?;
    let (destination_abs, existed_empty) = absolute_destination(destination.as_ref())?;
    if paths_overlap_case_insensitive(&backup, &destination_abs) {
        return Err(EngineError::Conflict(
            "restore destination must not overlap the backup directory".into(),
        ));
    }
    if existed_empty && read_dir_nonempty(&destination_abs)? {
        return Err(EngineError::Conflict(
            "restore destination directory is not empty".into(),
        ));
    }
    let manifest = verify_backup(&backup).await?;
    let staging = unique_sibling(&destination_abs, "restore");
    fs::create_dir(&staging)?;
    match restore_into(
        &backup,
        &destination_abs,
        existed_empty,
        &staging,
        &manifest,
    )
    .await
    {
        Ok(report) => Ok(report),
        Err(error) => {
            let _ = fs::remove_dir_all(&staging);
            Err(error)
        }
    }
}

async fn restore_into(
    backup: &Path,
    destination: &Path,
    existed_empty: bool,
    staging: &Path,
    manifest: &BackupManifest,
) -> Result<RestoreReport, EngineError> {
    for folder in ["threads", "objects", "staging", "artifacts"] {
        fs::create_dir_all(staging.join(folder))?;
    }
    for file in &manifest.files {
        let rel = safe_relative_path(&file.path)?;
        let source = backup.join(&rel);
        let source_meta = fs::symlink_metadata(&source)?;
        if !source_meta.is_file() || is_link_like(&source_meta) {
            return Err(integrity(format!(
                "backup entry {} is not a regular file",
                file.path
            )));
        }
        let dest = staging.join(&rel);
        let (bytes, sha256) = copy_and_hash(&source, &dest)?;
        if bytes != file.bytes || sha256 != file.sha256 {
            return Err(integrity(format!(
                "backup entry {} changed while copying",
                file.path
            )));
        }
    }
    // Revalidate the copy, not only the source directory.
    for file in &manifest.files {
        verify_file(&staging.join(safe_relative_path(&file.path)?), file)?;
    }
    validate_data_tree(staging).await?;
    if existed_empty {
        fs::remove_dir(destination)?;
    }
    if let Err(error) = fs::rename(staging, destination) {
        if existed_empty {
            let _ = fs::create_dir(destination);
        }
        return Err(error.into());
    }
    sync_parent_best_effort(destination);
    Ok(RestoreReport {
        destination: destination.to_path_buf(),
        manifest: manifest.clone(),
    })
}

/// Delete unreferenced, older-than-grace objects, or report what would be deleted.
///
/// Live roots are explicit `ArtifactRef.sha256` references in complete Thread
/// JSONL entries (including tool results) plus `extra_roots` supplied by the
/// caller for artifacts/control rows. An object is interpreted as a graph node
/// only when its JSON top level declares
/// `{"object_schema":"personal-agent.object.v1","object_refs":[...]}`; each
/// `object_refs` item is either a 64-hex string or `{"sha256": "..."}`. Binary or
/// other JSON objects are opaque leaves. A missing/malformed root, edge or
/// corrupt object aborts the pass before deletion. The caller must quiesce all
/// writers; see the module caveat. Deletions are reported in the returned audit.
pub async fn collect_garbage(
    engine: &Engine,
    extra_roots: &[String],
    options: GcOptions,
) -> Result<GcReport, EngineError> {
    let data_dir = fs::canonicalize(engine.data_dir())?;
    let scan = validate_data_tree(&data_dir).await?;
    let objects = scan.objects;
    let mut roots = scan.thread_roots;
    for root in extra_roots {
        roots.insert(normalize_sha256(root)?);
    }
    let mut reachable = BTreeSet::new();
    let mut stack: Vec<String> = roots.into_iter().collect();
    while let Some(sha) = stack.pop() {
        if !reachable.insert(sha.clone()) {
            continue;
        }
        let Some(info) = objects.get(&sha) else {
            return Err(integrity(format!("referenced object {sha} is missing")));
        };
        stack.extend(info.children.iter().cloned());
    }
    let now = now_ms();
    let cutoff = now.saturating_sub(i64::try_from(options.grace_ms).unwrap_or(i64::MAX));
    let mut candidates = Vec::new();
    let mut recent = 0usize;
    for (sha, info) in &objects {
        if reachable.contains(sha) {
            continue;
        }
        if info.modified_ms > cutoff {
            recent += 1;
        } else {
            candidates.push((sha.clone(), info));
        }
    }
    candidates.sort_by(|a, b| a.0.cmp(&b.0));
    let mut deleted_objects = Vec::new();
    let mut reclaimed_bytes = 0u64;
    for (sha, info) in candidates {
        let object = GcObject {
            sha256: sha.clone(),
            bytes: info.bytes,
            modified_ms: info.modified_ms,
        };
        if !options.dry_run {
            let path = data_dir.join("objects").join(&sha[..2]).join(&sha);
            fs::remove_file(&path)?;
            sync_parent_best_effort(&path);
            tracing::info!(target: "engine.gc", sha256 = %sha, bytes = info.bytes, "deleted unreferenced object");
        }
        reclaimed_bytes += info.bytes;
        deleted_objects.push(object);
    }
    Ok(GcReport {
        dry_run: options.dry_run,
        scanned_objects: objects.len(),
        reachable_objects: reachable.len(),
        retained_recent_objects: recent,
        deleted_objects,
        reclaimed_bytes,
    })
}

#[derive(Debug)]
struct ObjectInfo {
    bytes: u64,
    modified_ms: i64,
    children: Vec<String>,
}

struct DataScan {
    objects: BTreeMap<String, ObjectInfo>,
    thread_roots: BTreeSet<String>,
}

async fn validate_data_tree(root: &Path) -> Result<DataScan, EngineError> {
    let db_path = root.join("agent.db");
    let db_meta = fs::symlink_metadata(&db_path)?;
    if !db_meta.is_file() || is_link_like(&db_meta) {
        return Err(integrity("agent.db must be a regular file"));
    }
    let threads_dir = root.join("threads");
    let objects_dir = root.join("objects");
    ensure_plain_dir(&threads_dir)?;
    ensure_plain_dir(&objects_dir)?;
    let options = SqliteConnectOptions::new()
        .filename(&db_path)
        .read_only(true)
        .create_if_missing(false);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    let result = validate_database_and_threads(&pool, root).await;
    pool.close().await;
    let (expected_threads, thread_roots) = result?;
    let mut actual_threads = BTreeMap::new();
    let mut thread_files = Vec::new();
    walk_files(&threads_dir, Path::new(""), false, &mut thread_files)?;
    for (relative, absolute) in thread_files {
        let rel = manifest_path(&relative)?;
        if actual_threads.insert(rel.clone(), absolute).is_some() {
            return Err(integrity(format!("duplicate thread log {rel}")));
        }
    }
    for (id, file_name) in &expected_threads {
        if !actual_threads.contains_key(file_name) {
            return Err(integrity(format!(
                "thread {id} is missing JSONL file {file_name}"
            )));
        }
    }
    for rel in actual_threads.keys() {
        if !expected_threads.values().any(|v| v == rel) {
            return Err(integrity(format!("thread log {rel} has no row in threads")));
        }
    }
    let objects = scan_objects(&objects_dir)?;
    for object in objects.values() {
        for child in &object.children {
            if !objects.contains_key(child) {
                return Err(integrity(format!(
                    "object graph edge references missing object {child}"
                )));
            }
        }
    }
    // Thread refs were collected as (sha256 -> optional declared byte length).
    for (sha, expected_bytes) in &thread_roots {
        let Some(info) = objects.get(sha) else {
            return Err(integrity(format!(
                "thread log references missing object {sha}"
            )));
        };
        if let Some(bytes) = expected_bytes {
            if *bytes != info.bytes {
                return Err(integrity(format!(
                    "thread artifact reference {sha} declares {bytes} bytes, object has {}",
                    info.bytes
                )));
            }
        }
    }
    Ok(DataScan {
        objects,
        thread_roots: thread_roots.into_keys().collect(),
    })
}

type ThreadRoots = BTreeMap<String, Option<u64>>;

async fn validate_database_and_threads(
    pool: &sqlx::SqlitePool,
    root: &Path,
) -> Result<(BTreeMap<String, String>, ThreadRoots), EngineError> {
    let checks: Vec<String> = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_all(pool)
        .await?;
    if checks != ["ok".to_string()] {
        return Err(integrity(format!(
            "SQLite integrity_check failed: {checks:?}"
        )));
    }
    let fk_rows = sqlx::query("PRAGMA foreign_key_check")
        .fetch_all(pool)
        .await?;
    if !fk_rows.is_empty() {
        return Err(integrity(format!(
            "SQLite foreign_key_check reported {} violation(s)",
            fk_rows.len()
        )));
    }
    let version: i64 = sqlx::query_scalar("SELECT version FROM schema_meta")
        .fetch_one(pool)
        .await?;
    if version != 1 {
        return Err(integrity(format!(
            "unsupported V2 schema version {version}"
        )));
    }
    let intents: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM log_intents WHERE state IN ('prepared', 'appended')",
    )
    .fetch_one(pool)
    .await?;
    if intents != 0 {
        return Err(integrity(format!(
            "database has {intents} unfinished log intents"
        )));
    }
    let rows: Vec<(String, i64, Option<String>)> =
        sqlx::query_as("SELECT id, head_seq, head_entry_id FROM threads ORDER BY id")
            .fetch_all(pool)
            .await?;
    let threads_dir = root.join("threads");
    let mut expected = BTreeMap::new();
    let mut roots: ThreadRoots = BTreeMap::new();
    for (id, head_seq, head_id) in rows {
        if !is_safe_component(&id) {
            return Err(integrity(format!("unsafe thread id {id:?} in database")));
        }
        let file_name = format!("{id}.jsonl");
        let path = threads_dir.join(&file_name);
        let meta = fs::symlink_metadata(&path)?;
        if !meta.is_file() || is_link_like(&meta) {
            return Err(integrity(format!(
                "thread log {file_name} is not a regular file"
            )));
        }
        let bytes = fs::read(&path)?;
        if bytes.is_empty() || !bytes.ends_with(b"\n") {
            return Err(integrity(format!(
                "thread log {file_name} is not newline-terminated (unrecovered tail)"
            )));
        }
        let records = ThreadLog::attach(&path, &id).read_committed()?;
        let mut last_seq = 0u64;
        let mut last_id: Option<String> = None;
        for record in &records {
            match record {
                ThreadRecord::Header(header) => {
                    if header.version != THREAD_FORMAT_VERSION {
                        return Err(integrity(format!(
                            "unsupported thread format {}",
                            header.version
                        )));
                    }
                }
                ThreadRecord::Message(message) => {
                    last_seq = message.seq;
                    last_id = Some(message.id.clone());
                    collect_parts(&message.content, &mut roots)?;
                }
            }
        }
        if last_seq != u64::try_from(head_seq).unwrap_or(u64::MAX) || last_id != head_id {
            return Err(integrity(format!(
                "thread {id} control head does not match JSONL tail"
            )));
        }
        expected.insert(id, file_name);
    }
    Ok((expected, roots))
}

fn collect_parts(parts: &[ContentPart], roots: &mut ThreadRoots) -> Result<(), EngineError> {
    for part in parts {
        match part {
            ContentPart::ArtifactRef {
                sha256: Some(sha),
                bytes,
                ..
            } => {
                let sha = normalize_sha256(sha)?;
                let declared = roots.entry(sha.clone()).or_insert(None);
                if let Some(bytes) = bytes {
                    if let Some(previous) = declared {
                        if previous != bytes {
                            return Err(integrity(format!(
                                "conflicting declared size for object {sha}"
                            )));
                        }
                    }
                    *declared = Some(*bytes);
                }
            }
            ContentPart::ToolResult { content, .. } => collect_parts(content, roots)?,
            _ => {}
        }
    }
    Ok(())
}

fn scan_objects(objects_dir: &Path) -> Result<BTreeMap<String, ObjectInfo>, EngineError> {
    let mut objects = BTreeMap::new();
    for entry in fs::read_dir(objects_dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if name == ".tmp" {
            if !is_plain_dir(&meta) {
                return Err(integrity("objects/.tmp is not a plain directory"));
            }
            continue;
        }
        if !is_plain_dir(&meta) || name.len() != 2 || !is_lower_hex(&name) {
            return Err(integrity(format!("unexpected object store entry {name}")));
        }
        for file in fs::read_dir(&path)? {
            let file = file?;
            let sha = file.file_name().to_string_lossy().into_owned();
            let file_path = file.path();
            let file_meta = fs::symlink_metadata(&file_path)?;
            if !file_meta.is_file() || is_link_like(&file_meta) {
                return Err(integrity(format!(
                    "object entry {sha} is not a regular file"
                )));
            }
            if sha.len() != 64 || !is_lower_hex(&sha) || sha[..2] != name {
                return Err(integrity(format!("invalid object filename {name}/{sha}")));
            }
            let bytes = fs::read(&file_path)?;
            if hex::encode(Sha256::digest(&bytes)) != sha {
                return Err(integrity(format!(
                    "object {name}/{sha} content hash mismatch"
                )));
            }
            let children = object_children(&bytes, &sha)?;
            let modified_ms = file_meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
                .unwrap_or(0);
            objects.insert(
                sha,
                ObjectInfo {
                    bytes: bytes.len() as u64,
                    modified_ms,
                    children,
                },
            );
        }
    }
    Ok(objects)
}

fn object_children(bytes: &[u8], sha: &str) -> Result<Vec<String>, EngineError> {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(bytes) else {
        return Ok(Vec::new());
    };
    let Some(object) = value.as_object() else {
        return Ok(Vec::new());
    };
    if object.get("object_schema").and_then(|v| v.as_str()) != Some(OBJECT_GRAPH_SCHEMA) {
        return Ok(Vec::new());
    }
    let mut children = Vec::new();
    if let Some(refs) = object.get("object_refs") {
        let list = refs
            .as_array()
            .ok_or_else(|| integrity(format!("object {sha}: object_refs must be an array")))?;
        for item in list {
            let raw = item
                .as_str()
                .or_else(|| item.get("sha256").and_then(|v| v.as_str()))
                .ok_or_else(|| integrity(format!("object {sha}: malformed object_refs entry")))?;
            children.push(normalize_sha256(raw)?);
        }
    }
    Ok(children)
}

fn validate_manifest_shape(manifest: &BackupManifest) -> Result<(), EngineError> {
    if manifest.format_version != BACKUP_FORMAT_VERSION {
        return Err(integrity(format!(
            "unsupported backup format version {}",
            manifest.format_version
        )));
    }
    if manifest.files.is_empty() {
        return Err(integrity("backup manifest has no files"));
    }
    let mut seen = BTreeSet::new();
    let mut db_hash = None;
    for file in &manifest.files {
        let rel = safe_relative_path(&file.path)?;
        if file.sha256.len() != 64 || !is_lower_hex(&file.sha256) {
            return Err(integrity(format!(
                "manifest has invalid SHA-256 for {}",
                file.path
            )));
        }
        let key = manifest_path(&rel)?.to_ascii_lowercase();
        if !seen.insert(key) {
            return Err(integrity(format!(
                "manifest has duplicate path {}",
                file.path
            )));
        }
        if file.path == BACKUP_MANIFEST_NAME {
            return Err(integrity("manifest must not list itself"));
        }
        if file.path == "agent.db" {
            db_hash = Some(file.sha256.clone());
        }
    }
    if db_hash.as_deref() != Some(manifest.database_sha256.as_str()) {
        return Err(integrity(
            "manifest database_sha256 does not match agent.db entry",
        ));
    }
    Ok(())
}

fn verify_file(path: &Path, expected: &BackupFile) -> Result<(), EngineError> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() || is_link_like(&meta) {
        return Err(integrity(format!(
            "manifest entry {} is not a regular file",
            expected.path
        )));
    }
    let actual_bytes = meta.len();
    let actual_hash = hash_file(path)?;
    if actual_bytes != expected.bytes || actual_hash != expected.sha256 {
        return Err(integrity(format!(
            "checksum or size mismatch for {}",
            expected.path
        )));
    }
    Ok(())
}

fn absolute_destination(raw: &Path) -> Result<(PathBuf, bool), EngineError> {
    let meta = match fs::symlink_metadata(raw) {
        Ok(meta) => Some(meta),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    if let Some(meta) = meta {
        if !is_plain_dir(&meta) {
            return Err(EngineError::Conflict(format!(
                "{} is not a plain directory",
                raw.display()
            )));
        }
        return Ok((fs::canonicalize(raw)?, true));
    }
    let name = raw.file_name().ok_or_else(|| {
        EngineError::Conflict(format!("destination {} has no file name", raw.display()))
    })?;
    if !is_safe_component(&name.to_string_lossy()) {
        return Err(EngineError::Conflict(format!(
            "unsafe destination name {}",
            raw.display()
        )));
    }
    let parent = raw
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let parent = fs::canonicalize(parent)?;
    Ok((parent.join(name), false))
}

fn unique_sibling(target: &Path, kind: &str) -> PathBuf {
    let parent = target.parent().unwrap_or(Path::new("."));
    let name = target.file_name().unwrap_or_default().to_string_lossy();
    parent.join(format!(".{name}.{kind}-{}.tmp", uuid::Uuid::now_v7()))
}

fn read_dir_nonempty(path: &Path) -> Result<bool, EngineError> {
    Ok(fs::read_dir(path)?.next().transpose()?.is_some())
}

fn paths_overlap_case_insensitive(a: &Path, b: &Path) -> bool {
    // Normalize separators to '/' and compare at path-component boundaries.
    // The previous Windows-style PathBuf comparison treated a '/'-rooted
    // Unix path as one relative backslash component, so backup/restore overlap
    // checks silently failed on Linux. String-prefix checks also avoid relying
    // on host Path parsing for either separator style.
    let normalize = |path: &Path| {
        path.to_string_lossy()
            .replace('\\', "/")
            .trim_end_matches('/')
            .to_lowercase()
    };
    let a = normalize(a);
    let b = normalize(b);
    if a.is_empty() || b.is_empty() {
        // Root overlaps every path.
        return true;
    }
    a == b || a.starts_with(&format!("{b}/")) || b.starts_with(&format!("{a}/"))
}

fn ensure_plain_dir(path: &Path) -> Result<(), EngineError> {
    let meta = fs::symlink_metadata(path)?;
    if !is_plain_dir(&meta) {
        return Err(integrity(format!(
            "{} is not a plain directory",
            path.display()
        )));
    }
    Ok(())
}

#[cfg(windows)]
fn is_link_like(meta: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    meta.file_type().is_symlink() || (meta.file_attributes() & 0x400) != 0
}

#[cfg(not(windows))]
fn is_link_like(meta: &fs::Metadata) -> bool {
    meta.file_type().is_symlink()
}

fn is_plain_dir(meta: &fs::Metadata) -> bool {
    meta.is_dir() && !is_link_like(meta)
}

fn is_lower_hex(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn normalize_sha256(raw: &str) -> Result<String, EngineError> {
    if raw.len() != 64 || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(integrity(format!(
            "invalid object reference / SHA-256 {raw:?}"
        )));
    }
    Ok(raw.to_ascii_lowercase())
}

fn is_safe_component(name: &str) -> bool {
    if name.is_empty() || name == "." || name == ".." {
        return false;
    }
    if name.ends_with('.') || name.ends_with(' ') {
        return false;
    }
    if name
        .chars()
        .any(|c| c == '/' || c == '\\' || c == ':' || c.is_control())
    {
        return false;
    }
    let stem = name.split('.').next().unwrap_or("").to_ascii_uppercase();
    !matches!(
        stem.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

fn safe_relative_path(rel: &str) -> Result<PathBuf, EngineError> {
    if rel.is_empty() || rel.starts_with('/') || rel.contains('\\') {
        return Err(integrity(format!("unsafe manifest path {rel:?}")));
    }
    let mut path = PathBuf::new();
    let mut first = true;
    for part in rel.split('/') {
        if !is_safe_component(part) {
            return Err(integrity(format!("unsafe manifest path {rel:?}")));
        }
        if first {
            if !matches!(part, "agent.db" | "threads" | "objects" | "artifacts") {
                return Err(integrity(format!(
                    "unexpected manifest top-level entry {rel:?}"
                )));
            }
            first = false;
        } else if rel.starts_with("agent.db/") || rel == "agent.db" {
            return Err(integrity(format!("unexpected manifest entry {rel:?}")));
        }
        path.push(part);
    }
    if rel == "agent.db" {
        return Ok(path);
    }
    if rel.split('/').count() < 2 {
        return Err(integrity(format!(
            "manifest entry {rel:?} is not a file path"
        )));
    }
    Ok(path)
}

fn manifest_path(relative: &Path) -> Result<String, EngineError> {
    let mut pieces = Vec::new();
    for component in relative.components() {
        match component {
            Component::Normal(name) => {
                let name = name
                    .to_str()
                    .ok_or_else(|| integrity("manifest path is not UTF-8"))?;
                if !is_safe_component(name) {
                    return Err(integrity(format!(
                        "unsafe relative path component {name:?}"
                    )));
                }
                pieces.push(name.to_string());
            }
            Component::CurDir => {}
            _ => {
                return Err(integrity(format!(
                    "unsafe relative path {}",
                    relative.display()
                )))
            }
        }
    }
    if pieces.is_empty() {
        return Err(integrity("empty relative path"));
    }
    Ok(pieces.join("/"))
}

fn walk_files(
    root: &Path,
    relative: &Path,
    skip_tmp: bool,
    out: &mut Vec<(PathBuf, PathBuf)>,
) -> Result<(), EngineError> {
    let current = root.join(relative);
    let mut entries: Vec<_> = fs::read_dir(&current)?.collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let name = entry.file_name();
        let name_string = name.to_string_lossy();
        if skip_tmp && relative.as_os_str().is_empty() && name_string == ".tmp" {
            let meta = fs::symlink_metadata(entry.path())?;
            if !is_plain_dir(&meta) {
                return Err(integrity("objects/.tmp is not a plain directory"));
            }
            continue;
        }
        let rel = relative.join(&name);
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if is_link_like(&meta) {
            return Err(integrity(format!(
                "refusing link/reparse point {}",
                path.display()
            )));
        }
        if meta.is_dir() {
            walk_files(root, &rel, skip_tmp, out)?;
        } else if meta.is_file() {
            out.push((rel, path));
        } else {
            return Err(integrity(format!(
                "refusing special file {}",
                path.display()
            )));
        }
    }
    Ok(())
}

fn copy_and_hash(source: &Path, destination: &Path) -> Result<(u64, String), EngineError> {
    let meta = fs::symlink_metadata(source)?;
    if !meta.is_file() || is_link_like(&meta) {
        return Err(integrity(format!(
            "{} is not a regular file",
            source.display()
        )));
    }
    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut input = File::open(source)?;
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)?;
    let mut hasher = Sha256::new();
    let mut bytes = 0u64;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = input.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        output.write_all(&buffer[..read])?;
        bytes += read as u64;
    }
    output.sync_all()?;
    Ok((bytes, hex::encode(hasher.finalize())))
}

fn hash_file(path: &Path) -> Result<String, EngineError> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() || is_link_like(&meta) {
        return Err(integrity(format!(
            "{} is not a regular file",
            path.display()
        )));
    }
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn sync_parent_best_effort(path: &Path) {
    #[cfg(unix)]
    {
        if let Some(parent) = path.parent() {
            if let Ok(dir) = File::open(parent) {
                let _ = dir.sync_all();
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlap_detection_handles_unix_and_windows_separators_at_component_boundaries() {
        assert!(paths_overlap_case_insensitive(
            Path::new("/tmp/data"),
            Path::new("/tmp/data/backup-inside")
        ));
        assert!(paths_overlap_case_insensitive(
            Path::new("/tmp/data/backup-inside"),
            Path::new("/tmp/data")
        ));
        assert!(paths_overlap_case_insensitive(
            Path::new(r"C:\Data"),
            Path::new(r"c:\data\Backup")
        ));
        assert!(paths_overlap_case_insensitive(
            Path::new(r"\\?\C:\Data"),
            Path::new(r"\\?\c:\data")
        ));
        assert!(paths_overlap_case_insensitive(
            Path::new("/"),
            Path::new("/tmp/data")
        ));
        assert!(!paths_overlap_case_insensitive(
            Path::new("/tmp/data"),
            Path::new("/tmp/data-backup")
        ));
        assert!(!paths_overlap_case_insensitive(
            Path::new(r"C:\Data"),
            Path::new(r"C:\Data2\Backup")
        ));
        assert!(!paths_overlap_case_insensitive(
            Path::new("/tmp/data"),
            Path::new("/var/backups/data")
        ));
    }
}
