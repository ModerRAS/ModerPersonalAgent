//! V2 control-plane engine: clean SQLite schema, append-only thread logs, content-
//! addressed objects, durable log intents and effect attempts.
//!
//! This crate is intentionally independent from the frozen V1 database/runtime.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{FromRow, SqlitePool};
use tokio::sync::Mutex;

use crate::error::EngineError;
use crate::gate::{MaintenanceWriteGuard, OperationAdmission, WriteGate};
use crate::model::*;
use crate::objects::ObjectStore;
use crate::thread::{
    encode_line, now_ms, sha256_hex, EntryStatus, MessageEntry, ThreadHeader, ThreadLog,
    ThreadRecord, THREAD_FORMAT_VERSION,
};

const MAX_INLINE_NAME: usize = 256;
const MAX_METADATA_JSON: usize = 4096;

#[derive(Debug, Clone)]
pub struct EngineOptions {
    pub data_dir: PathBuf,
}

impl EngineOptions {
    pub fn new(data_dir: impl AsRef<Path>) -> Self {
        Self {
            data_dir: data_dir.as_ref().to_path_buf(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Engine {
    inner: Arc<EngineInner>,
}

#[derive(Debug)]
struct EngineInner {
    data_dir: PathBuf,
    db: SqlitePool,
    thread_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    gate: Arc<WriteGate>,
}

impl Engine {
    /// Open or initialize a V2 data directory. Existing V1 databases are
    /// rejected rather than upgraded.
    pub async fn open(options: EngineOptions) -> Result<Self, EngineError> {
        let data_dir = options.data_dir;
        std::fs::create_dir_all(&data_dir)?;
        std::fs::create_dir_all(data_dir.join("threads"))?;
        std::fs::create_dir_all(data_dir.join("staging"))?;
        // Materialise the canonical directory for controlled maintenance APIs.
        // Engine deliberately keeps no raw ObjectStore accessor for embedders.
        ObjectStore::open(data_dir.join("objects"))?;
        let db_path = data_dir.join("agent.db");
        let connect_options = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(connect_options)
            .await?;
        let has_v2 = table_exists(&db, "schema_meta").await?;
        if !has_v2
            && (table_exists(&db, "_sqlx_migrations").await? || table_exists(&db, "agents").await?)
        {
            return Err(EngineError::Conflict(
                "data directory contains a legacy or foreign database; V2 requires a clean data directory".into(),
            ));
        }
        if has_v2 && !table_exists(&db, "effect_attempts").await? {
            return Err(EngineError::Integrity(
                "V2 schema_meta exists without V2 tables".into(),
            ));
        }
        sqlx::migrate!("./migrations").run(&db).await?;
        let engine = Self {
            inner: Arc::new(EngineInner {
                data_dir,
                db,
                thread_locks: Mutex::new(HashMap::new()),
                gate: Arc::new(WriteGate::new()),
            }),
        };
        engine.recover_all_threads().await?;
        Ok(engine)
    }

    pub fn data_dir(&self) -> &Path {
        &self.inner.data_dir
    }

    /// Raw SQLite pool for trusted engine modules and unit tests only.
    /// External health checks use [`Engine::health_check`]; persistence uses
    /// typed Engine methods, and graceful shutdown uses [`Engine::close`].
    pub(crate) fn db(&self) -> &SqlitePool {
        &self.inner.db
    }

    /// Close the shared SQLite pool for this Engine and all of its clones.
    ///
    /// Waits for checked-out connections to return; calling it again is
    /// harmless. Later database operations, including [`Engine::health_check`],
    /// fail with [`EngineError::Database`]. This is only a connection lifecycle
    /// operation: it does not acquire the maintenance write gate, drain an
    /// [`ActorManager`](crate::ActorManager), cancel Runs, delete data, or close
    /// callers' independent database or object-store handles.
    pub async fn close(&self) {
        self.inner.db.close().await;
    }

    /// Perform a read-only liveness probe against this Engine's existing
    /// SQLite pool.
    ///
    /// The probe executes only `SELECT 1`. It does not acquire the maintenance
    /// write gate, wait for a cross-process maintenance lease, write, repair or
    /// inspect application rows. It is therefore available while an in-process
    /// maintenance window is held, but says nothing about write availability.
    /// A closed or unavailable pool returns [`EngineError::Database`]; a
    /// database that answers with an unexpected value returns
    /// [`EngineError::Integrity`].
    pub async fn health_check(&self) -> Result<(), EngineError> {
        match sqlx::query_scalar::<_, i64>("SELECT 1")
            .fetch_one(&self.inner.db)
            .await?
        {
            1 => Ok(()),
            other => Err(EngineError::Integrity(format!(
                "unexpected database health probe result: {other}"
            ))),
        }
    }

    /// Enter an in-process maintenance window for this Engine instance and
    /// all clones sharing its storage.
    ///
    /// Once this returns, no supported `Engine` write method is in flight and
    /// new write calls wait. Each public persistence method acquires an
    /// ordinary admission before touching SQLite, a thread JSONL log, staging,
    /// or an object, so it is counted here until it returns or is cancelled.
    /// Cold read methods are not gated and may run during maintenance.
    ///
    /// If another maintenance window is already claimed (including one still
    /// draining), this returns [`EngineError::Conflict`] immediately. If this
    /// future is cancelled while draining, the claim is released and waiting
    /// writes are woken. Dropping the returned guard reopens the gate.
    ///
    /// Admission is per public Engine write call. Actor and driver cycles are
    /// not wrapped as one admission: they pass through the gate on each
    /// durable call, so maintenance may begin between their model/tool steps
    /// or cold reads. Dropping an already-admitted write future releases its
    /// admission, but is not a rollback: I/O already handed to SQLite or the
    /// filesystem may still run. Cancel operations while they are waiting for
    /// admission, not after they have started writing.
    ///
    /// The gate is in-process only. It does not replace
    /// [`crate::MaintenanceLease`] for cross-process exclusion. Engine exposes
    /// no public raw database, object-store or thread-path handles, but a
    /// second `Engine::open` or files opened independently via
    /// [`Engine::data_dir`] still bypass it. Hold this guard while calling `backup_engine` or
    /// `collect_garbage` for a live Engine; those functions themselves keep
    /// their existing offline contract and do not take this gate.
    pub async fn begin_maintenance(&self) -> Result<MaintenanceWriteGuard, EngineError> {
        self.inner.gate.begin_maintenance().await
    }

    /// Shared admission for one supported persistence operation. It must be
    /// the first thing a public write method does, before taking a thread lock
    /// or a database transaction, and no public write method may be called
    /// while it is held (internal helpers are ungated and only call cold
    /// reads). This keeps the gate free of self-deadlock and lets maintenance
    /// drain in-flight work.
    pub(crate) async fn begin_write(&self) -> OperationAdmission {
        self.inner.gate.admit().await
    }

    async fn thread_lock(&self, thread_id: &str) -> Arc<Mutex<()>> {
        let mut locks = self.inner.thread_locks.lock().await;
        locks
            .entry(thread_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// Canonical JSONL path for trusted engine modules and unit tests only.
    /// External readers use [`Engine::read_thread_messages`] or its paged form.
    pub(crate) fn thread_path(&self, thread_id: &str) -> PathBuf {
        self.inner
            .data_dir
            .join("threads")
            .join(format!("{thread_id}.jsonl"))
    }

    pub async fn create_agent(&self, name: &str) -> Result<Agent, EngineError> {
        let _write = self.begin_write().await;
        let name = name.trim();
        if name.is_empty() || name.len() > MAX_INLINE_NAME {
            return Err(EngineError::Conflict(
                "agent name must be non-empty and at most 256 bytes".into(),
            ));
        }
        let id = uuid::Uuid::now_v7().to_string();
        let now = now_ms();
        sqlx::query("INSERT INTO agents(id, name, status, created_at, updated_at) VALUES (?, ?, 'active', ?, ?)")
            .bind(&id)
            .bind(name)
            .bind(now)
            .bind(now)
            .execute(&self.inner.db)
            .await?;
        self.get_agent(&id).await
    }

    pub async fn get_agent(&self, id: &str) -> Result<Agent, EngineError> {
        sqlx::query_as::<_, Agent>(
            "SELECT id, name, status, created_at, updated_at FROM agents WHERE id = ?",
        )
        .bind(id)
        .fetch_optional(&self.inner.db)
        .await?
        .ok_or_else(|| EngineError::NotFound(format!("agent {id}")))
    }

    /// Bounded keyset page of agents ordered by `(created_at, id)` ascending.
    /// `after` is the position of the last item of the previous page; rows
    /// strictly after it are returned. At most `limit` items are returned and
    /// at most `limit + 1` rows are fetched to report `has_more`. `limit` must
    /// be in `1..=MAX_LIST_PAGE_LIMIT`.
    pub async fn list_agents_page(
        &self,
        after: Option<&ListCursor>,
        limit: usize,
    ) -> Result<ListPage<Agent>, EngineError> {
        validate_list_limit(limit)?;
        let fetch = (limit + 1) as i64;
        let rows = match after {
            Some(cursor) => {
                sqlx::query_as::<_, Agent>(
                    "SELECT id, name, status, created_at, updated_at FROM agents WHERE (created_at > ? OR (created_at = ? AND id > ?)) ORDER BY created_at, id LIMIT ?",
                )
                .bind(cursor.at)
                .bind(cursor.at)
                .bind(&cursor.id)
                .bind(fetch)
                .fetch_all(&self.inner.db)
                .await?
            }
            None => {
                sqlx::query_as::<_, Agent>(
                    "SELECT id, name, status, created_at, updated_at FROM agents ORDER BY created_at, id LIMIT ?",
                )
                .bind(fetch)
                .fetch_all(&self.inner.db)
                .await?
            }
        };
        finish_list_page(rows, limit, Ok)
    }

    pub async fn create_thread(
        &self,
        owner_agent_id: &str,
        purpose: Option<&str>,
    ) -> Result<ThreadInfo, EngineError> {
        self.create_thread_with_metadata(owner_agent_id, purpose, &serde_json::json!({}))
            .await
    }

    pub async fn create_thread_with_metadata(
        &self,
        owner_agent_id: &str,
        purpose: Option<&str>,
        metadata: &serde_json::Value,
    ) -> Result<ThreadInfo, EngineError> {
        let _write = self.begin_write().await;
        let metadata_json = serde_json::to_string(metadata)?;
        if metadata_json.len() > MAX_METADATA_JSON {
            return Err(EngineError::Conflict(
                "thread metadata exceeds 4096 bytes".into(),
            ));
        }
        if purpose.is_some_and(|p| p.is_empty() || p.len() > 128) {
            return Err(EngineError::Conflict("invalid thread purpose".into()));
        }
        let mut tx = self.inner.db.begin().await?;
        let agent_status: Option<String> =
            sqlx::query_scalar("SELECT status FROM agents WHERE id = ?")
                .bind(owner_agent_id)
                .fetch_optional(&mut *tx)
                .await?;
        match agent_status.as_deref() {
            Some("active") => {}
            Some(_) => return Err(EngineError::Conflict("agent is not active".into())),
            None => return Err(EngineError::NotFound(format!("agent {owner_agent_id}"))),
        }
        if let Some(purpose) = purpose {
            let exists: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM threads WHERE owner_agent_id = ? AND purpose = ?",
            )
            .bind(owner_agent_id)
            .bind(purpose)
            .fetch_one(&mut *tx)
            .await?;
            if exists != 0 {
                return Err(EngineError::Conflict(format!(
                    "agent {owner_agent_id} already has a thread with purpose {purpose}"
                )));
            }
        }
        let id = uuid::Uuid::now_v7().to_string();
        let now = now_ms();
        let header = ThreadHeader {
            version: THREAD_FORMAT_VERSION,
            thread_id: id.clone(),
            owner_agent_id: owner_agent_id.to_string(),
            created_at: now,
        };
        let path = self.thread_path(&id);
        let _log = ThreadLog::create(&path, &header)?;
        let insert = sqlx::query(
            "INSERT INTO threads(id, owner_agent_id, purpose, metadata_json, head_entry_id, head_seq, next_seq, revision, created_at) VALUES (?, ?, ?, ?, NULL, 0, 1, 0, ?)"
        )
        .bind(&id)
        .bind(owner_agent_id)
        .bind(purpose)
        .bind(&metadata_json)
        .bind(now)
        .execute(&mut *tx)
        .await;
        if let Err(error) = insert {
            drop(tx);
            let _ = std::fs::remove_file(&path);
            return Err(error.into());
        }
        if let Err(error) = tx.commit().await {
            let _ = std::fs::remove_file(&path);
            return Err(error.into());
        }
        self.get_thread(&id).await
    }

    pub async fn get_thread(&self, thread_id: &str) -> Result<ThreadInfo, EngineError> {
        sqlx::query_as::<_, ThreadRow>(
            "SELECT id, owner_agent_id, purpose, metadata_json, head_entry_id, head_seq, next_seq, revision, created_at FROM threads WHERE id = ?"
        )
        .bind(thread_id)
        .fetch_optional(&self.inner.db)
        .await?
        .ok_or_else(|| EngineError::NotFound(format!("thread {thread_id}")))?
        .into_info()
    }

    pub async fn list_threads(&self, owner_agent_id: &str) -> Result<Vec<ThreadInfo>, EngineError> {
        let rows = sqlx::query_as::<_, ThreadRow>(
            "SELECT id, owner_agent_id, purpose, metadata_json, head_entry_id, head_seq, next_seq, revision, created_at FROM threads WHERE owner_agent_id = ? ORDER BY created_at, id"
        )
        .bind(owner_agent_id)
        .fetch_all(&self.inner.db)
        .await?;
        rows.into_iter().map(ThreadRow::into_info).collect()
    }

    /// Bounded keyset page of threads owned by `owner_agent_id`, ordered by
    /// `(created_at, id)` ascending. `after` is the position of the last item
    /// of the previous page; rows strictly after it are returned. At most
    /// `limit` items are returned and at most `limit + 1` rows are fetched to
    /// report `has_more`. `limit` must be in `1..=MAX_LIST_PAGE_LIMIT`.
    pub async fn list_threads_page(
        &self,
        owner_agent_id: &str,
        after: Option<&ListCursor>,
        limit: usize,
    ) -> Result<ListPage<ThreadInfo>, EngineError> {
        validate_list_limit(limit)?;
        let fetch = (limit + 1) as i64;
        let rows = match after {
            Some(cursor) => {
                sqlx::query_as::<_, ThreadRow>(
                    "SELECT id, owner_agent_id, purpose, metadata_json, head_entry_id, head_seq, next_seq, revision, created_at FROM threads WHERE owner_agent_id = ? AND (created_at > ? OR (created_at = ? AND id > ?)) ORDER BY created_at, id LIMIT ?"
                )
                .bind(owner_agent_id)
                .bind(cursor.at)
                .bind(cursor.at)
                .bind(&cursor.id)
                .bind(fetch)
                .fetch_all(&self.inner.db)
                .await?
            }
            None => {
                sqlx::query_as::<_, ThreadRow>(
                    "SELECT id, owner_agent_id, purpose, metadata_json, head_entry_id, head_seq, next_seq, revision, created_at FROM threads WHERE owner_agent_id = ? ORDER BY created_at, id LIMIT ?"
                )
                .bind(owner_agent_id)
                .bind(fetch)
                .fetch_all(&self.inner.db)
                .await?
            }
        };
        finish_list_page(rows, limit, ThreadRow::into_info)
    }

    pub async fn read_thread_messages(
        &self,
        thread_id: &str,
    ) -> Result<Vec<MessageEntry>, EngineError> {
        let info = self.get_thread(thread_id).await?;
        let log = ThreadLog::attach(self.thread_path(&info.id), &info.id);
        let records = log.read_committed()?;
        Ok(records
            .into_iter()
            .filter_map(|r| match r {
                ThreadRecord::Message(m) => Some(m),
                ThreadRecord::Header(_) => None,
            })
            .collect())
    }

    /// Read one bounded page of committed transcript messages in ascending
    /// `seq` order, starting strictly after `after_seq` (from seq 1 when
    /// `None`), with at most `limit` messages returned.
    ///
    /// The JSONL log is scanned incrementally from the start with a buffered
    /// reader; the whole file is never materialised in memory. Only
    /// newline-terminated records count: a trailing partial line is ignored,
    /// and validation matches [`Engine::read_thread_messages`] / recovery
    /// (`read_committed`): a malformed complete record, a non-contiguous `seq`
    /// or a duplicate entry id is an integrity error, including corruption
    /// after the requested page. Only the first `limit` eligible messages are
    /// retained; scanning continues to EOF to validate the log and to report
    /// `has_more` accurately without keeping later messages.
    ///
    /// Each call is an independent read, not a snapshot: messages appended
    /// after a page can appear in the next page. `limit` must be in
    /// `1..=MAX_MESSAGE_PAGE_LIMIT`; the HTTP layer rejects other values with
    /// 400 before calling this method.
    pub async fn read_thread_messages_page(
        &self,
        thread_id: &str,
        after_seq: Option<u64>,
        limit: usize,
    ) -> Result<MessagePage, EngineError> {
        if limit == 0 || limit > MAX_MESSAGE_PAGE_LIMIT {
            return Err(EngineError::Conflict(format!(
                "message page limit must be between 1 and {MAX_MESSAGE_PAGE_LIMIT}"
            )));
        }
        let info = self.get_thread(thread_id).await?;
        let log = ThreadLog::attach(self.thread_path(&info.id), &info.id);
        let mut messages = Vec::with_capacity(limit.min(MAX_MESSAGE_PAGE_LIMIT));
        let mut has_more = false;
        log.scan_committed_messages(|message| {
            if after_seq.is_none_or(|after| message.seq > after) {
                if messages.len() < limit {
                    messages.push(message);
                } else {
                    has_more = true;
                }
            }
            Ok(())
        })?;
        let next_after_seq = if has_more {
            messages.last().map(|message| message.seq)
        } else {
            None
        };
        Ok(MessagePage {
            messages,
            next_after_seq,
            has_more,
        })
    }

    /// Append one complete message through a durable log intent.
    pub async fn append_message(
        &self,
        thread_id: &str,
        draft: MessageDraft,
    ) -> Result<MessageEntry, EngineError> {
        let _write = self.begin_write().await;
        let lock = self.thread_lock(thread_id).await;
        let _guard = lock.lock().await;
        let _ = self.recover_thread_locked(thread_id).await?;
        let prepared = self
            .prepare_append_locked(thread_id, draft, "message", None)
            .await?;
        let log = ThreadLog::attach(self.thread_path(thread_id), thread_id);
        let appended = log.append_message(&prepared.entry)?;
        if appended.base_offset != prepared.base_offset
            || appended.bytes != prepared.entry_bytes
            || appended.sha256 != prepared.entry_hash
        {
            return Err(EngineError::Integrity(
                "append result does not match prepared intent".into(),
            ));
        }
        self.commit_prepared(&prepared).await?;
        Ok(prepared.entry)
    }

    /// Persist a user prompt and its pending Run through one durable intent.
    pub async fn submit_user_message(
        &self,
        thread_id: &str,
        text: impl Into<String>,
    ) -> Result<SubmittedMessage, EngineError> {
        let _write = self.begin_write().await;
        let lock = self.thread_lock(thread_id).await;
        let _guard = lock.lock().await;
        let _ = self.recover_thread_locked(thread_id).await?;
        let run_id = uuid::Uuid::now_v7().to_string();
        let draft = MessageDraft::user(text);
        let prepared = self
            .prepare_append_locked(thread_id, draft, "user_message_run", Some(&run_id))
            .await?;
        let log = ThreadLog::attach(self.thread_path(thread_id), thread_id);
        let appended = log.append_message(&prepared.entry)?;
        if appended.base_offset != prepared.base_offset
            || appended.bytes != prepared.entry_bytes
            || appended.sha256 != prepared.entry_hash
        {
            return Err(EngineError::Integrity(
                "append result does not match prepared intent".into(),
            ));
        }
        self.commit_prepared(&prepared).await?;
        Ok(SubmittedMessage {
            message: prepared.entry,
            run_id,
        })
    }

    async fn prepare_append_locked(
        &self,
        thread_id: &str,
        draft: MessageDraft,
        kind: &str,
        run_id_for_action: Option<&str>,
    ) -> Result<PreparedAppend, EngineError> {
        let thread = self.get_thread(thread_id).await?;
        let id = draft.id.unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
        if id.is_empty() || id.len() > 256 {
            return Err(EngineError::Conflict("invalid entry id".into()));
        }
        let entry = MessageEntry {
            id,
            parent_id: thread.head_entry_id.clone(),
            seq: thread.next_seq,
            timestamp: now_ms(),
            run_id: draft
                .run_id
                .or_else(|| run_id_for_action.map(str::to_string)),
            role: draft.role,
            message_type: draft.message_type,
            source_type: draft.source_type,
            source_id: draft.source_id,
            status: draft.status,
            content: draft.content,
            metadata: draft.metadata,
        };
        let line = encode_line(&entry)?;
        let entry_hash = sha256_hex(&line);
        let base_offset = std::fs::metadata(self.thread_path(thread_id))?.len();
        let intent_id = uuid::Uuid::now_v7().to_string();
        let now = now_ms();
        sqlx::query(
            "INSERT INTO log_intents(id, thread_id, run_id, kind, entry_id, base_seq, base_offset, entry_hash, entry_bytes, state, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'prepared', ?, ?)"
        )
        .bind(&intent_id)
        .bind(thread_id)
        .bind(run_id_for_action)
        .bind(kind)
        .bind(&entry.id)
        .bind(thread.head_seq as i64)
        .bind(base_offset as i64)
        .bind(&entry_hash)
        .bind(line.len() as i64)
        .bind(now)
        .bind(now)
        .execute(&self.inner.db)
        .await?;
        Ok(PreparedAppend {
            intent_id,
            thread_id: thread_id.to_string(),
            kind: kind.to_string(),
            run_id: run_id_for_action.map(str::to_string),
            entry,
            base_seq: thread.head_seq,
            base_offset,
            entry_hash,
            entry_bytes: line.len() as u64,
        })
    }

    async fn commit_prepared(&self, prepared: &PreparedAppend) -> Result<(), EngineError> {
        let now = now_ms();
        let mut tx = self.inner.db.begin().await?;
        self.apply_intent_commit(&mut tx, prepared, now).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn apply_intent_commit(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        prepared: &PreparedAppend,
        now: i64,
    ) -> Result<(), EngineError> {
        let next_seq = prepared.entry.seq as i64;
        let result = sqlx::query(
            "UPDATE threads SET head_entry_id = ?, head_seq = ?, next_seq = ?, revision = revision + 1 WHERE id = ? AND head_seq = ? AND next_seq = ?"
        )
        .bind(&prepared.entry.id)
        .bind(next_seq)
        .bind(next_seq + 1)
        .bind(&prepared.thread_id)
        .bind(prepared.base_seq as i64)
        .bind(prepared.base_seq as i64 + 1)
        .execute(&mut **tx)
        .await?;
        if result.rows_affected() != 1 {
            return Err(EngineError::Conflict(format!(
                "thread {} no longer at base seq {}",
                prepared.thread_id, prepared.base_seq
            )));
        }
        if prepared.kind == "user_message_run" {
            let run_id = prepared
                .run_id
                .as_deref()
                .ok_or_else(|| EngineError::Integrity("user_message_run missing run id".into()))?;
            let existing: Option<String> =
                sqlx::query_scalar("SELECT prompt_entry_id FROM runs WHERE id = ?")
                    .bind(run_id)
                    .fetch_optional(&mut **tx)
                    .await?;
            match existing {
                Some(prompt) if prompt == prepared.entry.id => {}
                Some(_) => {
                    return Err(EngineError::Conflict(
                        "run id already bound to a different message".into(),
                    ))
                }
                None => {
                    sqlx::query(
                        "INSERT INTO runs(id, thread_id, status, trigger_type, prompt_entry_id, base_entry_id, base_seq, created_at, updated_at) VALUES (?, ?, 'pending', 'user', ?, ?, ?, ?, ?)"
                    )
                    .bind(run_id)
                    .bind(&prepared.thread_id)
                    .bind(&prepared.entry.id)
                    .bind(&prepared.entry.id)
                    .bind(next_seq)
                    .bind(now)
                    .bind(now)
                    .execute(&mut **tx)
                    .await?;
                }
            }
        }
        let result = sqlx::query(
            "UPDATE log_intents SET state = 'committed', updated_at = ? WHERE id = ? AND state IN ('prepared', 'appended')"
        )
        .bind(now)
        .bind(&prepared.intent_id)
        .execute(&mut **tx)
        .await?;
        if result.rows_affected() != 1 {
            return Err(EngineError::Integrity(format!(
                "intent {} was not open",
                prepared.intent_id
            )));
        }
        Ok(())
    }

    pub async fn recover_all_threads(&self) -> Result<Vec<(String, ThreadRecovery)>, EngineError> {
        let _write = self.begin_write().await;
        let ids: Vec<String> = sqlx::query_scalar("SELECT id FROM threads ORDER BY created_at, id")
            .fetch_all(&self.inner.db)
            .await?;
        let mut reports = Vec::with_capacity(ids.len());
        for id in ids {
            let lock = self.thread_lock(&id).await;
            let _guard = lock.lock().await;
            reports.push((id.clone(), self.recover_thread_locked(&id).await?));
        }
        Ok(reports)
    }

    pub async fn recover_thread(&self, thread_id: &str) -> Result<ThreadRecovery, EngineError> {
        let _write = self.begin_write().await;
        let lock = self.thread_lock(thread_id).await;
        let _guard = lock.lock().await;
        self.recover_thread_locked(thread_id).await
    }

    async fn recover_thread_locked(&self, thread_id: &str) -> Result<ThreadRecovery, EngineError> {
        let thread = self.get_thread(thread_id).await?;
        let path = self.thread_path(thread_id);
        let (log, report) = ThreadLog::open_and_recover(&path, thread_id)?;
        let open: Vec<IntentRow> = sqlx::query_as(
            "SELECT id, thread_id, run_id, kind, entry_id, base_seq, base_offset, entry_hash, entry_bytes FROM log_intents WHERE thread_id = ? AND state IN ('prepared', 'appended') ORDER BY created_at, id"
        )
        .bind(thread_id)
        .fetch_all(&self.inner.db)
        .await?;
        if open.len() > 1 {
            return Err(EngineError::Integrity(format!(
                "thread {thread_id} has {} open log intents; at most one is valid",
                open.len()
            )));
        }
        let mut rolled_forward = 0usize;
        let mut rolled_back = 0usize;
        for intent in open {
            let bytes = std::fs::read(&path)?;
            let base = intent.base_offset as usize;
            let expected_len = intent.entry_bytes as usize;
            if base > bytes.len() {
                return Err(EngineError::Integrity(format!(
                    "intent {} offset {base} exceeds file size {}",
                    intent.id,
                    bytes.len()
                )));
            }
            let expected_end = base.checked_add(expected_len).ok_or_else(|| {
                EngineError::Integrity(format!("intent {} length overflow", intent.id))
            })?;
            let appended = expected_end <= bytes.len()
                && sha256_hex(&bytes[base..expected_end]) == intent.entry_hash;
            if appended {
                if expected_end != bytes.len() {
                    return Err(EngineError::Integrity(format!(
                        "intent {} matched but file has unexplained bytes after it",
                        intent.id
                    )));
                }
                let now = now_ms();
                let current = self.get_thread(thread_id).await?;
                if current.head_seq == intent.base_seq as u64 + 1
                    && current.head_entry_id.as_deref() == Some(&intent.entry_id)
                {
                    sqlx::query(
                        "UPDATE log_intents SET state = 'committed', updated_at = ? WHERE id = ?",
                    )
                    .bind(now)
                    .bind(&intent.id)
                    .execute(&self.inner.db)
                    .await?;
                } else if current.head_seq == intent.base_seq as u64 {
                    let prepared = PreparedAppend {
                        intent_id: intent.id.clone(),
                        thread_id: thread_id.to_string(),
                        kind: intent.kind.clone(),
                        run_id: intent.run_id.clone(),
                        entry: MessageEntry {
                            id: intent.entry_id.clone(),
                            parent_id: current.head_entry_id.clone(),
                            seq: intent.base_seq as u64 + 1,
                            timestamp: now,
                            run_id: intent.run_id.clone(),
                            role: crate::thread::MessageRole::System,
                            message_type: "recovered".into(),
                            source_type: "recovery".into(),
                            source_id: None,
                            status: EntryStatus::Complete,
                            content: vec![],
                            metadata: None,
                        },
                        base_seq: intent.base_seq as u64,
                        base_offset: intent.base_offset as u64,
                        entry_hash: intent.entry_hash.clone(),
                        entry_bytes: intent.entry_bytes as u64,
                    };
                    let mut tx = self.inner.db.begin().await?;
                    self.apply_intent_commit(&mut tx, &prepared, now).await?;
                    tx.commit().await?;
                } else {
                    return Err(EngineError::Integrity(format!(
                        "intent {} cannot be applied over head seq {}",
                        intent.id, current.head_seq
                    )));
                }
                rolled_forward += 1;
            } else {
                if thread.head_seq != intent.base_seq as u64 {
                    return Err(EngineError::Integrity(format!(
                        "unapplied intent {} does not match thread head {}",
                        intent.id, thread.head_seq
                    )));
                }
                log.truncate_to(intent.base_offset as u64)?;
                sqlx::query(
                    "UPDATE log_intents SET state = 'aborted', updated_at = ? WHERE id = ?",
                )
                .bind(now_ms())
                .bind(&intent.id)
                .execute(&self.inner.db)
                .await?;
                rolled_back += 1;
            }
        }
        Ok(ThreadRecovery {
            log: report,
            rolled_forward,
            rolled_back,
        })
    }

    pub async fn begin_next_run(
        &self,
        thread_id: &str,
        lease_owner: &str,
        lease_ms: i64,
    ) -> Result<Option<Run>, EngineError> {
        let _write = self.begin_write().await;
        if lease_owner.is_empty() || lease_ms <= 0 {
            return Err(EngineError::Conflict("invalid lease".into()));
        }
        let now = now_ms();
        let mut tx = self.inner.db.begin().await?;
        let executing: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM runs WHERE thread_id = ? AND status IN ('running','waiting','cancelling')"
        )
        .bind(thread_id)
        .fetch_one(&mut *tx)
        .await?;
        if executing != 0 {
            return Ok(None);
        }
        let candidate: Option<String> = sqlx::query_scalar(
            "SELECT id FROM runs WHERE thread_id = ? AND status = 'pending' ORDER BY created_at, id LIMIT 1"
        )
        .bind(thread_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(run_id) = candidate else {
            return Ok(None);
        };
        // Pin the input watermark when the Run actually starts. A queued Run may
        // have been created before the previous Run committed its final messages;
        // those committed entries are part of its history. Messages committed
        // after this claim remain for later Runs and never leak into this one.
        let changed = sqlx::query(
            "UPDATE runs SET status = 'running', base_seq = (SELECT head_seq FROM threads WHERE id = runs.thread_id), base_entry_id = (SELECT head_entry_id FROM threads WHERE id = runs.thread_id), lease_owner = ?, lease_expires_at = ?, started_at = COALESCE(started_at, ?), updated_at = ? WHERE id = ? AND status = 'pending'"
        )
        .bind(lease_owner)
        .bind(now + lease_ms)
        .bind(now)
        .bind(now)
        .bind(&run_id)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(EngineError::Conflict("run claim raced".into()));
        }
        tx.commit().await?;
        self.get_run(&run_id).await.map(Some)
    }

    pub async fn get_run(&self, run_id: &str) -> Result<Run, EngineError> {
        let sql = format!("SELECT {RUN_COLUMNS} FROM runs WHERE id = ?");
        let row = sqlx::query_as::<_, RunRow>(&sql)
            .bind(run_id)
            .fetch_optional(&self.inner.db)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("run {run_id}")))?;
        row.into_run()
    }

    pub async fn list_runs(&self, thread_id: &str) -> Result<Vec<Run>, EngineError> {
        let sql =
            format!("SELECT {RUN_COLUMNS} FROM runs WHERE thread_id = ? ORDER BY created_at, id");
        let rows = sqlx::query_as::<_, RunRow>(&sql)
            .bind(thread_id)
            .fetch_all(&self.inner.db)
            .await?;
        rows.into_iter().map(RunRow::into_run).collect()
    }

    /// Bounded keyset page of runs for `thread_id`, ordered by `(created_at,
    /// id)` ascending. `after` is the position of the previous page's last
    /// item; rows strictly after it are returned. `limit` must be in
    /// `1..=MAX_LIST_PAGE_LIMIT`.
    pub async fn list_runs_page(
        &self,
        thread_id: &str,
        after: Option<&ListCursor>,
        limit: usize,
    ) -> Result<ListPage<Run>, EngineError> {
        validate_list_limit(limit)?;
        let fetch = (limit + 1) as i64;
        let sql = match after {
            Some(_) => format!(
                "SELECT {RUN_COLUMNS} FROM runs WHERE thread_id = ? AND (created_at > ? OR (created_at = ? AND id > ?)) ORDER BY created_at, id LIMIT ?"
            ),
            None => format!(
                "SELECT {RUN_COLUMNS} FROM runs WHERE thread_id = ? ORDER BY created_at, id LIMIT ?"
            ),
        };
        let rows = match after {
            Some(cursor) => {
                sqlx::query_as::<_, RunRow>(&sql)
                    .bind(thread_id)
                    .bind(cursor.at)
                    .bind(cursor.at)
                    .bind(&cursor.id)
                    .bind(fetch)
                    .fetch_all(&self.inner.db)
                    .await?
            }
            None => {
                sqlx::query_as::<_, RunRow>(&sql)
                    .bind(thread_id)
                    .bind(fetch)
                    .fetch_all(&self.inner.db)
                    .await?
            }
        };
        finish_list_page(rows, limit, RunRow::into_run)
    }

    /// Bounded keyset page of all runs, optionally filtered by thread and/or
    /// status. Ordered by `(created_at, id)` ascending; `after` is the position
    /// of the previous page's last item. Unknown status values and empty
    /// thread filters are rejected, and `limit` must be in
    /// `1..=MAX_LIST_PAGE_LIMIT`.
    pub async fn list_runs_global_page(
        &self,
        thread_id: Option<&str>,
        status: Option<&str>,
        after: Option<&ListCursor>,
        limit: usize,
    ) -> Result<ListPage<Run>, EngineError> {
        validate_list_limit(limit)?;
        if let Some(status) = status {
            if !matches!(
                status,
                "pending"
                    | "running"
                    | "waiting"
                    | "cancelling"
                    | "completed"
                    | "failed"
                    | "cancelled"
                    | "unknown"
            ) {
                return Err(EngineError::Conflict(
                    "run status must be pending, running, waiting, cancelling, completed, failed, cancelled or unknown"
                        .into(),
                ));
            }
        }
        if thread_id.is_some_and(|value| value.trim().is_empty()) {
            return Err(EngineError::Conflict(
                "thread_id filter must not be empty".into(),
            ));
        }
        let fetch = (limit + 1) as i64;
        let sql = format!(
            "SELECT {RUN_COLUMNS} FROM runs WHERE (?1 IS NULL OR thread_id = ?1) AND (?2 IS NULL OR status = ?2) AND (?3 IS NULL OR created_at > ?3 OR (created_at = ?3 AND id > ?4)) ORDER BY created_at, id LIMIT ?5"
        );
        let rows = sqlx::query_as::<_, RunRow>(&sql)
            .bind(thread_id)
            .bind(status)
            .bind(after.map(|cursor| cursor.at))
            .bind(after.map(|cursor| cursor.id.as_str()))
            .bind(fetch)
            .fetch_all(&self.inner.db)
            .await?;
        finish_list_page(rows, limit, RunRow::into_run)
    }

    pub async fn renew_run_lease(
        &self,
        run_id: &str,
        lease_owner: &str,
        lease_ms: i64,
    ) -> Result<Run, EngineError> {
        let _write = self.begin_write().await;
        let now = now_ms();
        let changed = sqlx::query(
            "UPDATE runs SET lease_expires_at = ?, updated_at = ? WHERE id = ? AND status = 'running' AND lease_owner = ?"
        )
        .bind(now + lease_ms)
        .bind(now)
        .bind(run_id)
        .bind(lease_owner)
        .execute(&self.inner.db)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(EngineError::Conflict(format!(
                "run {run_id} is not a running lease owned by {lease_owner}"
            )));
        }
        self.get_run(run_id).await
    }

    /// Move an owned running Run into a durable wait.
    pub async fn wait_run(
        &self,
        run_id: &str,
        lease_owner: &str,
        wait_kind: WaitKind,
        wait_ref: Option<&str>,
        deadline_at: Option<i64>,
    ) -> Result<Run, EngineError> {
        let _write = self.begin_write().await;
        let now = now_ms();
        let changed = sqlx::query(
            "UPDATE runs SET status = 'waiting', lease_owner = NULL, lease_expires_at = NULL, wait_kind = ?, wait_ref = ?, wait_deadline_at = ?, wait_generation = wait_generation + 1, updated_at = ? WHERE id = ? AND status = 'running' AND lease_owner = ? AND cancel_requested = 0"
        )
        .bind(wait_kind.as_str())
        .bind(wait_ref)
        .bind(deadline_at)
        .bind(now)
        .bind(run_id)
        .bind(lease_owner)
        .execute(&self.inner.db)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(EngineError::Conflict(format!(
                "run {run_id} is not a running lease owned by {lease_owner}"
            )));
        }
        self.get_run(run_id).await
    }

    /// Re-enter `Waiting(Approval)` after a crash claimed a previously waiting
    /// Run but died before completing tool dispatch/re-resolution. Recovery only
    /// calls this when no pending call has a `Dispatched`/`Unknown` effect and the
    /// Run is not cancelled. Incrementing the wait generation invalidates the
    /// abandoned claimant; clearing the lease makes the wait claimable again.
    pub async fn restore_approval_wait(
        &self,
        run_id: &str,
        expected_generation: i64,
        wait_ref: Option<&str>,
        wait_deadline_at: Option<i64>,
    ) -> Result<Run, EngineError> {
        let _write = self.begin_write().await;
        let now = now_ms();
        let changed = sqlx::query(
            "UPDATE runs SET status = 'waiting', wait_kind = 'approval', wait_ref = ?, wait_deadline_at = ?, lease_owner = NULL, lease_expires_at = NULL, wait_generation = wait_generation + 1, updated_at = ? WHERE id = ? AND status = 'running' AND wait_generation = ? AND cancel_requested = 0",
        )
        .bind(wait_ref)
        .bind(wait_deadline_at)
        .bind(now)
        .bind(run_id)
        .bind(expected_generation)
        .execute(&self.inner.db)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(EngineError::Conflict(format!(
                "run {run_id} is not a running approval claim at generation {expected_generation}"
            )));
        }
        self.get_run(run_id).await
    }

    pub async fn resume_waiting_run(
        &self,
        run_id: &str,
        expected_generation: i64,
        lease_owner: &str,
        lease_ms: i64,
    ) -> Result<Run, EngineError> {
        let _write = self.begin_write().await;
        let now = now_ms();
        let changed = sqlx::query(
            "UPDATE runs SET status = 'running', wait_kind = NULL, wait_ref = NULL, wait_deadline_at = NULL, lease_owner = ?, lease_expires_at = ?, updated_at = ? WHERE id = ? AND status = 'waiting' AND wait_generation = ? AND cancel_requested = 0"
        )
        .bind(lease_owner)
        .bind(now + lease_ms)
        .bind(now)
        .bind(run_id)
        .bind(expected_generation)
        .execute(&self.inner.db)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(EngineError::Conflict(format!(
                "run {run_id} wait generation changed or is not waiting"
            )));
        }
        self.get_run(run_id).await
    }

    pub async fn due_waits(&self, now: i64) -> Result<Vec<Run>, EngineError> {
        let sql = format!(
            "SELECT {RUN_COLUMNS} FROM runs WHERE status = 'waiting' AND wait_deadline_at IS NOT NULL AND wait_deadline_at <= ? ORDER BY wait_deadline_at, id"
        );
        let rows = sqlx::query_as::<_, RunRow>(&sql)
            .bind(now)
            .fetch_all(&self.inner.db)
            .await?;
        rows.into_iter().map(RunRow::into_run).collect()
    }

    /// Prepare an external effect. Same key + payload returns the existing row.
    pub async fn prepare_effect(
        &self,
        run_id: &str,
        kind: EffectKind,
        idempotency_key: &str,
        target_key: Option<&str>,
        payload_hash: &str,
    ) -> Result<EffectAttempt, EngineError> {
        let _write = self.begin_write().await;
        if idempotency_key.is_empty() || idempotency_key.len() > 256 {
            return Err(EngineError::Conflict("invalid idempotency key".into()));
        }
        if payload_hash.len() != 64 || !payload_hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(EngineError::Conflict(
                "payload hash must be sha256 hex".into(),
            ));
        }
        let run = self.get_run(run_id).await?;
        if run.status.is_terminal() {
            return Err(EngineError::Conflict(format!(
                "cannot prepare effect for terminal run {run_id}"
            )));
        }
        if run.cancel_requested {
            return Err(EngineError::Conflict(format!(
                "run {run_id} has cancellation requested"
            )));
        }
        let mut tx = self.inner.db.begin().await?;
        let sql = format!(
            "SELECT {EFFECT_COLUMNS} FROM effect_attempts WHERE kind = ? AND idempotency_key = ?"
        );
        let existing = sqlx::query_as::<_, EffectRow>(&sql)
            .bind(kind.as_str())
            .bind(idempotency_key)
            .fetch_optional(&mut *tx)
            .await?;
        if let Some(row) = existing {
            let effect = row.into_effect()?;
            if effect.target_key.as_deref() != target_key || effect.payload_hash != payload_hash {
                return Err(EngineError::Conflict(format!(
                    "idempotency key {idempotency_key} reused with a different payload or target"
                )));
            }
            tx.commit().await?;
            return Ok(effect);
        }
        let id = uuid::Uuid::now_v7().to_string();
        let now = now_ms();
        sqlx::query(
            "INSERT INTO effect_attempts(id, run_id, thread_id, kind, idempotency_key, target_key, payload_hash, status, attempt_no, fence_epoch, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, 'prepared', 1, 0, ?, ?)"
        )
        .bind(&id)
        .bind(run_id)
        .bind(&run.thread_id)
        .bind(kind.as_str())
        .bind(idempotency_key)
        .bind(target_key)
        .bind(payload_hash)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.get_effect(&id).await
    }

    pub async fn get_effect(&self, attempt_id: &str) -> Result<EffectAttempt, EngineError> {
        let sql = format!("SELECT {EFFECT_COLUMNS} FROM effect_attempts WHERE id = ?");
        let row = sqlx::query_as::<_, EffectRow>(&sql)
            .bind(attempt_id)
            .fetch_optional(&self.inner.db)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("effect attempt {attempt_id}")))?;
        row.into_effect()
    }

    pub async fn effects_for_run(&self, run_id: &str) -> Result<Vec<EffectAttempt>, EngineError> {
        let sql = format!(
            "SELECT {EFFECT_COLUMNS} FROM effect_attempts WHERE run_id = ? ORDER BY created_at, id"
        );
        let rows = sqlx::query_as::<_, EffectRow>(&sql)
            .bind(run_id)
            .fetch_all(&self.inner.db)
            .await?;
        rows.into_iter().map(EffectRow::into_effect).collect()
    }

    /// Linearize the dispatch boundary against cancellation. Once this returns
    /// `Dispatched`, recovery must treat the external outcome as unknown unless
    /// a matching terminal record exists.
    pub async fn mark_effect_dispatched(
        &self,
        attempt_id: &str,
        fence_epoch: i64,
    ) -> Result<EffectAttempt, EngineError> {
        let _write = self.begin_write().await;
        if fence_epoch < 0 {
            return Err(EngineError::Conflict("negative fence epoch".into()));
        }
        let mut tx = self.inner.db.begin().await?;
        let sql = format!("SELECT {EFFECT_COLUMNS} FROM effect_attempts WHERE id = ?");
        let effect = sqlx::query_as::<_, EffectRow>(&sql)
            .bind(attempt_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("effect attempt {attempt_id}")))?
            .into_effect()?;
        if effect.status == EffectStatus::Dispatched {
            tx.commit().await?;
            if effect.fence_epoch == fence_epoch {
                return Ok(effect);
            }
            return Err(EngineError::Conflict(
                "attempt already dispatched under a different fence".into(),
            ));
        }
        if effect.status != EffectStatus::Prepared {
            return Err(EngineError::InvalidTransition(format!(
                "effect {attempt_id} is {:?}, not prepared",
                effect.status
            )));
        }
        let cancel_requested: i64 =
            sqlx::query_scalar("SELECT cancel_requested FROM runs WHERE id = ?")
                .bind(&effect.run_id)
                .fetch_one(&mut *tx)
                .await?;
        if cancel_requested != 0 {
            return Err(EngineError::Conflict(format!(
                "run {} has cancellation requested; effect {attempt_id} cannot be dispatched",
                effect.run_id
            )));
        }
        let now = now_ms();
        let changed = sqlx::query(
            "UPDATE effect_attempts SET status = 'dispatched', fence_epoch = ?, dispatched_at = ?, updated_at = ? WHERE id = ? AND status = 'prepared'"
        )
        .bind(fence_epoch)
        .bind(now)
        .bind(now)
        .bind(attempt_id)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(EngineError::Conflict("effect dispatch raced".into()));
        }
        tx.commit().await?;
        self.get_effect(attempt_id).await
    }

    pub async fn finish_effect(
        &self,
        attempt_id: &str,
        outcome: EffectOutcome,
        result_hash: Option<&str>,
        error_code: Option<&str>,
    ) -> Result<EffectAttempt, EngineError> {
        let _write = self.begin_write().await;
        if let Some(code) = error_code {
            if code.len() > 1024 {
                return Err(EngineError::Conflict(
                    "error code exceeds 1024 bytes".into(),
                ));
            }
        }
        if let Some(hash) = result_hash {
            if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(EngineError::Conflict(
                    "result hash must be sha256 hex".into(),
                ));
            }
        }
        let effect = self.get_effect(attempt_id).await?;
        let target = outcome.status();
        if effect.status.is_terminal() {
            if effect.status == target
                && effect.result_hash.as_deref() == result_hash
                && effect.error_code.as_deref() == error_code
            {
                return Ok(effect);
            }
            return Err(EngineError::Conflict(format!(
                "effect {attempt_id} already reached conflicting terminal outcome {:?}",
                effect.status
            )));
        }
        if target == EffectStatus::Succeeded && effect.status != EffectStatus::Dispatched {
            return Err(EngineError::InvalidTransition(
                "cannot succeed an effect that was never dispatched".into(),
            ));
        }
        let now = now_ms();
        let changed = sqlx::query(
            "UPDATE effect_attempts SET status = ?, result_hash = ?, error_code = ?, finished_at = ?, updated_at = ? WHERE id = ? AND status IN ('prepared', 'dispatched')"
        )
        .bind(target.as_str())
        .bind(result_hash)
        .bind(error_code)
        .bind(now)
        .bind(now)
        .bind(attempt_id)
        .execute(&self.inner.db)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(EngineError::Conflict("effect finalization raced".into()));
        }
        self.get_effect(attempt_id).await
    }

    /// Finish a Run only after all effects it prepared have terminal outcomes.
    pub async fn finish_run(
        &self,
        run_id: &str,
        status: RunStatus,
        reason: Option<&str>,
    ) -> Result<Run, EngineError> {
        let _write = self.begin_write().await;
        if !status.is_terminal() || status == RunStatus::Pending {
            return Err(EngineError::InvalidTransition(
                "finish_run requires a terminal status".into(),
            ));
        }
        if let Some(reason) = reason {
            if reason.len() > 8192 {
                return Err(EngineError::Conflict(
                    "terminal reason exceeds 8 KiB".into(),
                ));
            }
        }
        let now = now_ms();
        let mut tx = self.inner.db.begin().await?;
        let sql = format!("SELECT {RUN_COLUMNS} FROM runs WHERE id = ?");
        let current = sqlx::query_as::<_, RunRow>(&sql)
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("run {run_id}")))?
            .into_run()?;
        if current.status.is_terminal() {
            if current.status == status && current.terminal_reason.as_deref() == reason {
                tx.commit().await?;
                return Ok(current);
            }
            return Err(EngineError::Conflict(format!(
                "run {run_id} already terminal as {:?}",
                current.status
            )));
        }
        let unresolved: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM effect_attempts WHERE run_id = ? AND status IN ('prepared', 'dispatched')"
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;
        if unresolved != 0 {
            return Err(EngineError::Conflict(format!(
                "run {run_id} has {unresolved} unresolved effect attempt(s)"
            )));
        }
        // A terminal Run can never leave an approval that a later operator could
        // mistakenly treat as authorizing a new dispatch.
        sqlx::query(
            "UPDATE approvals SET status = 'cancelled', decided_at = ? WHERE run_id = ? AND status = 'pending'",
        )
        .bind(now)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;
        let changed = sqlx::query(
            "UPDATE runs SET status = ?, terminal_reason = ?, lease_owner = NULL, lease_expires_at = NULL, wait_kind = NULL, wait_ref = NULL, wait_deadline_at = NULL, finished_at = ?, updated_at = ? WHERE id = ? AND status IN ('pending', 'running', 'waiting', 'cancelling')"
        )
        .bind(status.as_str())
        .bind(reason)
        .bind(now)
        .bind(now)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(EngineError::Conflict("run finalization raced".into()));
        }
        tx.commit().await?;
        self.get_run(run_id).await
    }

    /// Create or idempotently return the approval bound to one exact tool call.
    /// Approval is for a future external dispatch only; it does not dispatch a Job.
    #[allow(clippy::too_many_arguments)]
    pub async fn request_approval(
        &self,
        run_id: &str,
        tool_call_id: &str,
        tool_name: &str,
        worker_id: Option<&str>,
        working_dir: Option<&str>,
        payload_hash: &str,
        policy_version: &str,
        expires_at: Option<i64>,
    ) -> Result<Approval, EngineError> {
        let _write = self.begin_write().await;
        if tool_call_id.is_empty() || tool_call_id.len() > 256 {
            return Err(EngineError::Conflict(
                "invalid tool_call_id for approval".into(),
            ));
        }
        if tool_name.is_empty() || tool_name.len() > 256 {
            return Err(EngineError::Conflict(
                "invalid tool name for approval".into(),
            ));
        }
        if payload_hash.len() != 64 || !payload_hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(EngineError::Conflict(
                "approval payload hash must be sha256 hex".into(),
            ));
        }
        if policy_version.is_empty() || policy_version.len() > 128 {
            return Err(EngineError::Conflict(
                "invalid approval policy version".into(),
            ));
        }
        let mut tx = self.inner.db.begin().await?;
        let sql = format!("SELECT {RUN_COLUMNS} FROM runs WHERE id = ?");
        let run = sqlx::query_as::<_, RunRow>(&sql)
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("run {run_id}")))?
            .into_run()?;
        if run.status.is_terminal() {
            return Err(EngineError::Conflict(format!(
                "run {run_id} is already terminal"
            )));
        }
        if run.cancel_requested {
            return Err(EngineError::Conflict(format!("run {run_id} is cancelling")));
        }
        let existing_sql = format!(
            "SELECT {APPROVAL_COLUMNS} FROM approvals WHERE run_id = ? AND tool_call_id = ?"
        );
        if let Some(row) = sqlx::query_as::<_, ApprovalRow>(&existing_sql)
            .bind(run_id)
            .bind(tool_call_id)
            .fetch_optional(&mut *tx)
            .await?
        {
            let existing = row.into_approval()?;
            if existing.tool_name == tool_name
                && existing.worker_id.as_deref() == worker_id
                && existing.working_dir.as_deref() == working_dir
                && existing.payload_hash == payload_hash
                && existing.policy_version == policy_version
            {
                tx.commit().await?;
                return Ok(existing);
            }
            return Err(EngineError::Conflict(format!(
                "approval for tool call {tool_call_id} already bound to a different action"
            )));
        }
        let id = uuid::Uuid::now_v7().to_string();
        let now = now_ms();
        if expires_at.is_some_and(|deadline| deadline <= now) {
            return Err(EngineError::Conflict(
                "approval deadline is already in the past".into(),
            ));
        }
        sqlx::query(
            "INSERT INTO approvals(id, run_id, tool_call_id, tool_name, worker_id, working_dir, payload_hash, policy_version, status, requested_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)",
        )
        .bind(&id)
        .bind(run_id)
        .bind(tool_call_id)
        .bind(tool_name)
        .bind(worker_id)
        .bind(working_dir)
        .bind(payload_hash)
        .bind(policy_version)
        .bind(now)
        .bind(expires_at)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.get_approval(&id).await
    }

    pub async fn get_approval(&self, approval_id: &str) -> Result<Approval, EngineError> {
        let sql = format!("SELECT {APPROVAL_COLUMNS} FROM approvals WHERE id = ?");
        let row = sqlx::query_as::<_, ApprovalRow>(&sql)
            .bind(approval_id)
            .fetch_optional(&self.inner.db)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("approval {approval_id}")))?;
        row.into_approval()
    }

    pub async fn approvals_for_run(&self, run_id: &str) -> Result<Vec<Approval>, EngineError> {
        let sql = format!(
            "SELECT {APPROVAL_COLUMNS} FROM approvals WHERE run_id = ? ORDER BY requested_at, id"
        );
        let rows = sqlx::query_as::<_, ApprovalRow>(&sql)
            .bind(run_id)
            .fetch_all(&self.inner.db)
            .await?;
        rows.into_iter().map(ApprovalRow::into_approval).collect()
    }

    /// Bounded keyset page of approvals for `run_id`, ordered by
    /// `(requested_at, id)` ascending. `after` is the position of the previous
    /// page's last item; rows strictly after it are returned. `limit` must be
    /// in `1..=MAX_LIST_PAGE_LIMIT`.
    pub async fn approvals_for_run_page(
        &self,
        run_id: &str,
        after: Option<&ListCursor>,
        limit: usize,
    ) -> Result<ListPage<Approval>, EngineError> {
        validate_list_limit(limit)?;
        let fetch = (limit + 1) as i64;
        let sql = match after {
            Some(_) => format!(
                "SELECT {APPROVAL_COLUMNS} FROM approvals WHERE run_id = ? AND (requested_at > ? OR (requested_at = ? AND id > ?)) ORDER BY requested_at, id LIMIT ?"
            ),
            None => format!(
                "SELECT {APPROVAL_COLUMNS} FROM approvals WHERE run_id = ? ORDER BY requested_at, id LIMIT ?"
            ),
        };
        let rows = match after {
            Some(cursor) => {
                sqlx::query_as::<_, ApprovalRow>(&sql)
                    .bind(run_id)
                    .bind(cursor.at)
                    .bind(cursor.at)
                    .bind(&cursor.id)
                    .bind(fetch)
                    .fetch_all(&self.inner.db)
                    .await?
            }
            None => {
                sqlx::query_as::<_, ApprovalRow>(&sql)
                    .bind(run_id)
                    .bind(fetch)
                    .fetch_all(&self.inner.db)
                    .await?
            }
        };
        finish_list_page(rows, limit, ApprovalRow::into_approval)
    }

    /// Bounded keyset page of all approvals, optionally filtered to one
    /// status. Ordered by `(requested_at, id)` ascending; `after` is the
    /// position of the previous page's last item. Unknown status values are
    /// rejected, and `limit` must be in `1..=MAX_LIST_PAGE_LIMIT`.
    pub async fn list_approvals_page(
        &self,
        status: Option<&str>,
        after: Option<&ListCursor>,
        limit: usize,
    ) -> Result<ListPage<Approval>, EngineError> {
        validate_list_limit(limit)?;
        if let Some(status) = status {
            if !matches!(
                status,
                "pending" | "approved" | "denied" | "expired" | "cancelled"
            ) {
                return Err(EngineError::Conflict(
                    "approval status must be pending, approved, denied, expired or cancelled"
                        .into(),
                ));
            }
        }
        let fetch = (limit + 1) as i64;
        let rows = match (status, after) {
            (Some(status), Some(cursor)) => {
                let sql = format!(
                    "SELECT {APPROVAL_COLUMNS} FROM approvals WHERE status = ? AND (requested_at > ? OR (requested_at = ? AND id > ?)) ORDER BY requested_at, id LIMIT ?"
                );
                sqlx::query_as::<_, ApprovalRow>(&sql)
                    .bind(status)
                    .bind(cursor.at)
                    .bind(cursor.at)
                    .bind(&cursor.id)
                    .bind(fetch)
                    .fetch_all(&self.inner.db)
                    .await?
            }
            (Some(status), None) => {
                let sql = format!(
                    "SELECT {APPROVAL_COLUMNS} FROM approvals WHERE status = ? ORDER BY requested_at, id LIMIT ?"
                );
                sqlx::query_as::<_, ApprovalRow>(&sql)
                    .bind(status)
                    .bind(fetch)
                    .fetch_all(&self.inner.db)
                    .await?
            }
            (None, Some(cursor)) => {
                let sql = format!(
                    "SELECT {APPROVAL_COLUMNS} FROM approvals WHERE (requested_at > ? OR (requested_at = ? AND id > ?)) ORDER BY requested_at, id LIMIT ?"
                );
                sqlx::query_as::<_, ApprovalRow>(&sql)
                    .bind(cursor.at)
                    .bind(cursor.at)
                    .bind(&cursor.id)
                    .bind(fetch)
                    .fetch_all(&self.inner.db)
                    .await?
            }
            (None, None) => {
                let sql = format!(
                    "SELECT {APPROVAL_COLUMNS} FROM approvals ORDER BY requested_at, id LIMIT ?"
                );
                sqlx::query_as::<_, ApprovalRow>(&sql)
                    .bind(fetch)
                    .fetch_all(&self.inner.db)
                    .await?
            }
        };
        finish_list_page(rows, limit, ApprovalRow::into_approval)
    }

    /// Decide a pending approval exactly once. Expiry is checked at the decision
    /// boundary, so an approval whose deadline elapsed can never authorize a new Job.
    pub async fn decide_approval(
        &self,
        approval_id: &str,
        approve: bool,
        decided_by: &str,
    ) -> Result<Approval, EngineError> {
        let _write = self.begin_write().await;
        let decided_by = decided_by.trim();
        if decided_by.is_empty() || decided_by.len() > 128 {
            return Err(EngineError::Conflict(
                "approval decider must be 1..=128 bytes".into(),
            ));
        }
        let now = now_ms();
        let mut tx = self.inner.db.begin().await?;
        let sql = format!("SELECT {APPROVAL_COLUMNS} FROM approvals WHERE id = ?");
        let approval = sqlx::query_as::<_, ApprovalRow>(&sql)
            .bind(approval_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("approval {approval_id}")))?
            .into_approval()?;
        let target = if approve {
            ApprovalStatus::Approved
        } else {
            ApprovalStatus::Denied
        };
        match approval.status {
            ApprovalStatus::Approved | ApprovalStatus::Denied if approval.status == target => {
                tx.commit().await?;
                return Ok(approval);
            }
            ApprovalStatus::Pending => {}
            other => {
                return Err(EngineError::Conflict(format!(
                    "approval {approval_id} is already {other:?}"
                )));
            }
        }
        if approval.expires_at.is_some_and(|deadline| deadline <= now) {
            sqlx::query("UPDATE approvals SET status = 'expired', decided_at = ? WHERE id = ? AND status = 'pending'")
                .bind(now)
                .bind(approval_id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            return Err(EngineError::Conflict(format!(
                "approval {approval_id} has expired"
            )));
        }
        let changed = sqlx::query(
            "UPDATE approvals SET status = ?, decided_at = ?, decided_by = ? WHERE id = ? AND status = 'pending'",
        )
        .bind(target.as_str())
        .bind(now)
        .bind(decided_by)
        .bind(approval_id)
        .execute(&mut *tx)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(EngineError::Conflict(format!(
                "approval {approval_id} was decided concurrently"
            )));
        }
        tx.commit().await?;
        self.get_approval(approval_id).await
    }

    /// Expire pending approvals whose deadline passed. Idempotent; callers can
    /// re-run after restart to wake waiting work through durable state.
    pub async fn expire_due_approvals(&self, now: i64) -> Result<Vec<Approval>, EngineError> {
        let _write = self.begin_write().await;
        let mut tx = self.inner.db.begin().await?;
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT id FROM approvals WHERE status = 'pending' AND expires_at IS NOT NULL AND expires_at <= ? ORDER BY expires_at, id",
        )
        .bind(now)
        .fetch_all(&mut *tx)
        .await?;
        for id in &ids {
            sqlx::query("UPDATE approvals SET status = 'expired', decided_at = ? WHERE id = ? AND status = 'pending'")
                .bind(now)
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        let mut result = Vec::with_capacity(ids.len());
        for id in ids {
            result.push(self.get_approval(&id).await?);
        }
        Ok(result)
    }

    /// Request cancellation. Pending Runs and Runs with no dispatched external
    /// effect are finalized immediately after cancelling their prepared attempts.
    /// Once an attempt was dispatched, the Run stays `cancelling` until its
    /// effect reaches a real terminal outcome; cancellation never proves that
    /// an external process or model request stopped.
    pub async fn request_cancel(&self, run_id: &str) -> Result<Run, EngineError> {
        let _write = self.begin_write().await;
        let mut tx = self.inner.db.begin().await?;
        let sql = format!("SELECT {RUN_COLUMNS} FROM runs WHERE id = ?");
        let run = sqlx::query_as::<_, RunRow>(&sql)
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("run {run_id}")))?
            .into_run()?;
        if run.status == RunStatus::Cancelled {
            tx.commit().await?;
            return Ok(run);
        }
        if run.status.is_terminal() {
            return Err(EngineError::Conflict(format!(
                "run {run_id} is already terminal as {:?}",
                run.status
            )));
        }
        if run.status == RunStatus::Cancelling {
            tx.commit().await?;
            return Ok(run);
        }
        let now = now_ms();
        // Cancellation wins over every still-pending approval for this Run.
        sqlx::query(
            "UPDATE approvals SET status = 'cancelled', decided_at = ? WHERE run_id = ? AND status = 'pending'",
        )
        .bind(now)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;
        let dispatched: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM effect_attempts WHERE run_id = ? AND status = 'dispatched'",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;
        if dispatched == 0 {
            sqlx::query(
                "UPDATE effect_attempts SET status = 'cancelled', error_code = 'run_cancelled_before_dispatch', finished_at = ?, updated_at = ? WHERE run_id = ? AND status = 'prepared'",
            )
            .bind(now)
            .bind(now)
            .bind(run_id)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE runs SET status = 'cancelled', cancel_requested = 1, terminal_reason = 'cancelled', lease_owner = NULL, lease_expires_at = NULL, wait_kind = NULL, wait_ref = NULL, wait_deadline_at = NULL, finished_at = ?, updated_at = ? WHERE id = ?",
            )
            .bind(now)
            .bind(now)
            .bind(run_id)
            .execute(&mut *tx)
            .await?;
        } else {
            sqlx::query(
                "UPDATE runs SET status = 'cancelling', cancel_requested = 1, updated_at = ? WHERE id = ?",
            )
            .bind(now)
            .bind(run_id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        self.get_run(run_id).await
    }

    /// Atomically reserve budget against the global cap. Unsettled reservations
    /// remain counted until explicitly settled or proven not charged and released.
    pub async fn reserve_budget(
        &self,
        run_id: &str,
        attempt_id: Option<&str>,
        pricing_version: &str,
        reserved_micros: i64,
        budget_limit_micros: i64,
    ) -> Result<BudgetReservation, EngineError> {
        let id = uuid::Uuid::now_v7().to_string();
        Ok(self
            .reserve_budget_with_id(
                &id,
                None,
                run_id,
                attempt_id,
                pricing_version,
                reserved_micros,
                budget_limit_micros,
            )
            .await?
            .0)
    }

    /// Idempotently reserve budget against the global cap using a stable
    /// caller-supplied key. Repeating the same key and reservation identity
    /// returns the original durable reservation in its current state without
    /// rechecking the cap or changing timestamps; the bool is true when this
    /// call created it and false when it replayed an existing reservation.
    /// Reusing a key with a different run, attempt, pricing version or reserved
    /// amount is a conflict. budget_limit_micros is checked only on creation:
    /// it is not stored and therefore not part of replay identity. A rejected
    /// creation leaves no row, so retrying its key is a fresh attempt.
    pub async fn reserve_budget_idempotent(
        &self,
        idempotency_key: &str,
        run_id: &str,
        attempt_id: Option<&str>,
        pricing_version: &str,
        reserved_micros: i64,
        budget_limit_micros: i64,
    ) -> Result<(BudgetReservation, bool), EngineError> {
        if idempotency_key.is_empty() || idempotency_key.len() > 256 {
            return Err(EngineError::Conflict(
                "budget idempotency key must be between 1 and 256 bytes".into(),
            ));
        }
        // Namespace and domain-separate the caller key so it cannot collide
        // with uuid reservation ids or with another idempotency namespace.
        let digest = sha256_hex(
            format!("personal-agent/budget-reservation/v1\0{idempotency_key}").as_bytes(),
        );
        let id = format!("budget-idem-v1:{digest}");
        self.reserve_budget_with_id(
            &id,
            Some(idempotency_key),
            run_id,
            attempt_id,
            pricing_version,
            reserved_micros,
            budget_limit_micros,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn reserve_budget_with_id(
        &self,
        id: &str,
        idempotency_key: Option<&str>,
        run_id: &str,
        attempt_id: Option<&str>,
        pricing_version: &str,
        reserved_micros: i64,
        budget_limit_micros: i64,
    ) -> Result<(BudgetReservation, bool), EngineError> {
        let _write = self.begin_write().await;
        let mut tx = self.inner.db.begin().await?;
        // Replay must happen before mutable-run/cap checks and must not write:
        // a reservation that succeeded may now be settled, released, or have
        // its Run terminal while the same idempotent retry still needs its
        // original answer. The write gate serializes racing first attempts.
        if let Some(key) = idempotency_key {
            let sql = format!("SELECT {BUDGET_COLUMNS} FROM budget_reservations WHERE id = ?");
            if let Some(existing) = sqlx::query_as::<_, BudgetRow>(&sql)
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?
            {
                let current = existing.into_reservation()?;
                if current.run_id != run_id
                    || current.attempt_id.as_deref() != attempt_id
                    || current.pricing_version != pricing_version
                    || current.reserved_micros != reserved_micros
                    || current.category != "model"
                {
                    return Err(EngineError::Conflict(format!(
                        "budget idempotency key {key} reused with a different reservation request"
                    )));
                }
                tx.commit().await?;
                return Ok((current, false));
            }
        }
        if reserved_micros < 0 || budget_limit_micros < 0 {
            return Err(EngineError::Conflict(
                "budget amounts must be non-negative".into(),
            ));
        }
        if pricing_version.is_empty() || pricing_version.len() > 128 {
            return Err(EngineError::Conflict("invalid pricing version".into()));
        }
        let sql = format!("SELECT {RUN_COLUMNS} FROM runs WHERE id = ?");
        let run = sqlx::query_as::<_, RunRow>(&sql)
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("run {run_id}")))?
            .into_run()?;
        if run.status.is_terminal() || run.cancel_requested {
            return Err(EngineError::Conflict(
                "cannot reserve budget for a terminal or cancelling run".into(),
            ));
        }
        if let Some(attempt_id) = attempt_id {
            let attempt_run: Option<String> =
                sqlx::query_scalar("SELECT run_id FROM effect_attempts WHERE id = ?")
                    .bind(attempt_id)
                    .fetch_optional(&mut *tx)
                    .await?;
            if attempt_run.as_deref() != Some(run_id) {
                return Err(EngineError::NotFound(format!(
                    "effect attempt {attempt_id} for run {run_id}"
                )));
            }
        }
        let committed: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(CASE WHEN state = 'reserved' THEN reserved_micros WHEN state = 'settled' THEN settled_micros ELSE 0 END), 0) FROM budget_reservations",
        )
        .fetch_one(&mut *tx)
        .await?;
        if committed.saturating_add(reserved_micros) > budget_limit_micros {
            return Err(EngineError::Conflict(format!(
                "budget exceeded: committed/reserved {committed} + requested {reserved_micros} > limit {budget_limit_micros}"
            )));
        }
        let now = now_ms();
        sqlx::query(
            "INSERT INTO budget_reservations(id, run_id, attempt_id, category, pricing_version, reserved_micros, state, created_at, updated_at) VALUES (?, ?, ?, 'model', ?, ?, 'reserved', ?, ?)",
        )
        .bind(id)
        .bind(run_id)
        .bind(attempt_id)
        .bind(pricing_version)
        .bind(reserved_micros)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok((self.get_budget_reservation(id).await?, true))
    }

    pub async fn get_budget_reservation(&self, id: &str) -> Result<BudgetReservation, EngineError> {
        let sql = format!("SELECT {BUDGET_COLUMNS} FROM budget_reservations WHERE id = ?");
        let row = sqlx::query_as::<_, BudgetRow>(&sql)
            .bind(id)
            .fetch_optional(&self.inner.db)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("budget reservation {id}")))?;
        row.into_reservation()
    }

    /// Bounded keyset page of budget reservations ordered by
    /// (created_at, id) ascending. Optional run_id and state filters are
    /// combined with AND; None means no filter for that dimension. after is
    /// the last item of the previous page and only rows strictly after it are
    /// returned. limit must be in 1..=MAX_LIST_PAGE_LIMIT. This is a
    /// read-only observation: it never checks out a write admission or
    /// changes timestamps, states or amounts.
    pub async fn list_budget_reservations_page(
        &self,
        run_id: Option<&str>,
        state: Option<BudgetState>,
        after: Option<&ListCursor>,
        limit: usize,
    ) -> Result<ListPage<BudgetReservation>, EngineError> {
        validate_list_limit(limit)?;
        let fetch = (limit + 1) as i64;
        let sql = format!(
            "SELECT {BUDGET_COLUMNS} FROM budget_reservations
             WHERE (?1 IS NULL OR run_id = ?1)
               AND (?2 IS NULL OR state = ?2)
               AND (?3 IS NULL OR created_at > ?3 OR (created_at = ?3 AND id > ?4))
             ORDER BY created_at, id LIMIT ?5"
        );
        let rows = sqlx::query_as::<_, BudgetRow>(&sql)
            .bind(run_id)
            .bind(state.map(BudgetState::as_str))
            .bind(after.map(|cursor| cursor.at))
            .bind(after.map(|cursor| cursor.id.as_str()))
            .bind(fetch)
            .fetch_all(&self.inner.db)
            .await?;
        finish_list_page(rows, limit, BudgetRow::into_reservation)
    }

    /// Settle a reservation with actual usage. Repeated identical settlement is
    /// idempotent; a released or differently settled reservation conflicts.
    pub async fn settle_budget(
        &self,
        reservation_id: &str,
        actual_micros: i64,
    ) -> Result<BudgetReservation, EngineError> {
        let _write = self.begin_write().await;
        if actual_micros < 0 {
            return Err(EngineError::Conflict(
                "actual cost must be non-negative".into(),
            ));
        }
        let mut tx = self.inner.db.begin().await?;
        let sql = format!("SELECT {BUDGET_COLUMNS} FROM budget_reservations WHERE id = ?");
        let current = sqlx::query_as::<_, BudgetRow>(&sql)
            .bind(reservation_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("budget reservation {reservation_id}")))?
            .into_reservation()?;
        if current.state == BudgetState::Settled && current.settled_micros == Some(actual_micros) {
            tx.commit().await?;
            return Ok(current);
        }
        if current.state != BudgetState::Reserved {
            return Err(EngineError::Conflict(format!(
                "budget reservation {reservation_id} is {:?} and cannot be settled again",
                current.state
            )));
        }
        let now = now_ms();
        sqlx::query("UPDATE budget_reservations SET state = 'settled', settled_micros = ?, updated_at = ? WHERE id = ? AND state = 'reserved'")
            .bind(actual_micros)
            .bind(now)
            .bind(reservation_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        self.get_budget_reservation(reservation_id).await
    }

    /// Release a reservation only after proving the provider/biller did not
    /// charge it. Unknown or cancelled-after-dispatch usage must stay reserved.
    pub async fn release_budget(
        &self,
        reservation_id: &str,
    ) -> Result<BudgetReservation, EngineError> {
        let _write = self.begin_write().await;
        let current = self.get_budget_reservation(reservation_id).await?;
        if current.state == BudgetState::Released {
            return Ok(current);
        }
        if current.state != BudgetState::Reserved {
            return Err(EngineError::Conflict(format!(
                "budget reservation {reservation_id} is {:?} and cannot be released",
                current.state
            )));
        }
        sqlx::query("UPDATE budget_reservations SET state = 'released', updated_at = ? WHERE id = ? AND state = 'reserved'")
            .bind(now_ms())
            .bind(reservation_id)
            .execute(&self.inner.db)
            .await?;
        self.get_budget_reservation(reservation_id).await
    }

    /// Return `(reserved_exposure, settled_cost)` across all runs.
    pub async fn budget_outstanding(&self) -> Result<(i64, i64), EngineError> {
        let row = sqlx::query(
            "SELECT COALESCE(SUM(CASE WHEN state = 'reserved' THEN reserved_micros ELSE 0 END), 0) AS reserved, COALESCE(SUM(CASE WHEN state = 'settled' THEN settled_micros ELSE 0 END), 0) AS settled FROM budget_reservations",
        )
        .fetch_one(&self.inner.db)
        .await?;
        use sqlx::Row;
        Ok((row.get::<i64, _>("reserved"), row.get::<i64, _>("settled")))
    }
    pub async fn shrink_thread_locks(&self) -> usize {
        let mut locks = self.inner.thread_locks.lock().await;
        let before = locks.len();
        locks.retain(|_, lock| Arc::strong_count(lock) > 1);
        before - locks.len()
    }
}

async fn table_exists(pool: &SqlitePool, name: &str) -> Result<bool, EngineError> {
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind(name)
            .fetch_one(pool)
            .await?;
    Ok(count != 0)
}

struct PreparedAppend {
    intent_id: String,
    thread_id: String,
    kind: String,
    run_id: Option<String>,
    entry: MessageEntry,
    base_seq: u64,
    base_offset: u64,
    entry_hash: String,
    entry_bytes: u64,
}

#[derive(FromRow)]
struct IntentRow {
    id: String,
    #[allow(dead_code)]
    thread_id: String,
    run_id: Option<String>,
    kind: String,
    entry_id: String,
    base_seq: i64,
    base_offset: i64,
    entry_hash: String,
    entry_bytes: i64,
}

/// Hash arbitrary request bytes for effect payload identity.
pub fn payload_hash(bytes: &[u8]) -> String {
    sha256_hex(bytes)
}

/// Hash a JSON value with deterministic canonical storage (serde_json map order rules apply).
pub fn sha256_json<T: serde::Serialize>(value: &T) -> Result<String, EngineError> {
    Ok(sha256_hex(&serde_json::to_vec(value)?))
}

fn validate_list_limit(limit: usize) -> Result<(), EngineError> {
    if limit == 0 || limit > MAX_LIST_PAGE_LIMIT {
        return Err(EngineError::Conflict(format!(
            "list page limit must be between 1 and {MAX_LIST_PAGE_LIMIT}"
        )));
    }
    Ok(())
}

/// Turn an over-fetched (`limit + 1`) ordered row set into one bounded page.
fn finish_list_page<T, R>(
    mut rows: Vec<R>,
    limit: usize,
    map: impl FnMut(R) -> Result<T, EngineError>,
) -> Result<ListPage<T>, EngineError> {
    let has_more = rows.len() > limit;
    rows.truncate(limit);
    let items = rows.into_iter().map(map).collect::<Result<Vec<_>, _>>()?;
    Ok(ListPage { items, has_more })
}
