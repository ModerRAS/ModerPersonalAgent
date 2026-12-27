//! Durable SQLite store for the optional restart-safe Brain gRPC runtime.
//!
//! This module is an implementation detail of
//! [crate::grpc::BrainGrpcServer::open] /
//! [crate::grpc::BrainGrpcServer::open_durable]. The public API is the
//! builder [crate::grpc::BrainGrpcConfig::with_state_path] plus those two
//! constructors. A server built with [crate::grpc::BrainGrpcServer::new]
//! never touches this module and stays purely in memory.
//!
//! ## Schema (SQLite, PRAGMA user_version = 1)
//!
//! * meta(key, value) - fence_epoch, next_auto_worker_id (u64 as text).
//! * brain_state(id = 1, snapshot, updated_at_ms) - one JSON
//!   BrainStateSnapshot per committed mutation: fence epoch, every
//!   AttemptRecord (JobSpec, attempt lifecycle state, start token/sent flag,
//!   cancellation flag, deadline, terminal outcome and, for accepted natural
//!   completions, the retained JobResultRecord with its bounded payload) and
//!   every Worker FIFO queue / in-flight slot. The snapshot is written in the
//!   same transaction as the transition it records, before any frame is handed
//!   to a Worker. Snapshot format 2 adds the optional retained result; legacy
//!   format-1 snapshots still load (with no retained results).
//! * credentials(credential_hash PRIMARY KEY, worker_id, created_at_ms) -
//!   only a domain-separated SHA-256 verifier of the long-lived credential is
//!   stored; the plaintext credential is never written to disk.
//! * pairings(code_hash PRIMARY KEY, assigned_worker_id, consumed,
//!   consumed_worker_id, consumed_at_ms) - only a SHA-256 verifier of the
//!   single-use pairing code; consumed survives restarts so a code cannot be
//!   replayed against a reopened Brain even if the embedder configures it
//!   again.
//! * artifacts(... bytes BLOB) - finalized artifact metadata and content,
//!   written atomically when an upload finishes and reloaded (with a SHA-256
//!   and size integrity check) when the store opens. In-progress uploads are
//!   volatile and are discarded by a crash.
//! * attempt_events(...) - append-only audit trail of persisted attempt
//!   lifecycle transitions (state, terminal kind, attempt id, fence epoch).
//!
//! WAL journaling and synchronous = FULL are enabled, one connection is
//! pooled, and every multi-statement change is a single transaction. One live
//! Brain server per database file is assumed: there is no cross-process lease.
//!
//! ## Recovery cutoff
//!
//! Only an attempt persisted as Queued is dispatchable after a restart.
//! BrainState::recover_after_restart bumps the fence epoch, re-keys those
//! queued attempts to the new epoch and keeps their FIFO order. Anything
//! persisted as Dispatched, Accepted, StartCommitted or Running may already
//! have had JobStart handed to the transport at the moment of the crash, so it
//! is restored as terminal Unknown with reason BrainEpochSuperseded and is
//! never auto-dispatched again. Terminal attempts keep their persisted
//! outcome. Workers are offline until they reconnect with a persisted
//! credential.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Mutex as StdMutex;
use std::time::Duration;

use sha2::{Digest, Sha256};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Row, SqlitePool};

use crate::artifact_upload::StoredArtifact;
use crate::grpc::unix_ms_now;
use crate::pb;
use crate::routing::{AttemptState, BrainStateSnapshot, TerminalOutcome};

/// Schema version stored in PRAGMA user_version.
pub(crate) const SCHEMA_VERSION: i64 = 1;

const SCHEMA_STATEMENTS: &[&str] = &[
    "CREATE TABLE meta (
        key TEXT PRIMARY KEY NOT NULL,
        value TEXT NOT NULL
    )",
    "CREATE TABLE brain_state (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        snapshot TEXT NOT NULL,
        updated_at_ms INTEGER NOT NULL
    )",
    "CREATE TABLE credentials (
        credential_hash TEXT PRIMARY KEY NOT NULL,
        worker_id TEXT NOT NULL,
        created_at_ms INTEGER NOT NULL
    )",
    "CREATE INDEX credentials_by_worker ON credentials(worker_id)",
    "CREATE TABLE pairings (
        code_hash TEXT PRIMARY KEY NOT NULL,
        assigned_worker_id TEXT,
        consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed IN (0, 1)),
        consumed_worker_id TEXT,
        consumed_at_ms INTEGER
    )",
    "CREATE TABLE artifacts (
        artifact_id TEXT PRIMARY KEY NOT NULL,
        sha256_hex TEXT NOT NULL,
        size_bytes INTEGER NOT NULL,
        worker_id TEXT NOT NULL,
        upload_id TEXT NOT NULL,
        job_id TEXT NOT NULL,
        attempt_id TEXT NOT NULL,
        attempt_no INTEGER NOT NULL,
        fence_epoch INTEGER NOT NULL,
        content_type TEXT NOT NULL,
        created_at_ms INTEGER NOT NULL,
        bytes BLOB NOT NULL
    )",
    "CREATE TABLE attempt_events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id TEXT NOT NULL,
        attempt_id TEXT NOT NULL,
        attempt_no INTEGER NOT NULL,
        state TEXT NOT NULL,
        terminal_kind TEXT,
        fence_epoch INTEGER NOT NULL,
        recorded_at_ms INTEGER NOT NULL
    )",
];

const REQUIRED_TABLES: &[&str] = &[
    "meta",
    "brain_state",
    "credentials",
    "pairings",
    "artifacts",
    "attempt_events",
];

/// Domain-separated SHA-256 verifier of a long-lived Worker credential.
pub(crate) fn credential_digest(credential: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"personal-agent-worker-v2/persisted-credential/v1\0");
    digest.update(credential.as_bytes());
    hex::encode(digest.finalize())
}

/// Domain-separated SHA-256 verifier of a single-use pairing code.
pub(crate) fn pairing_code_digest(code: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"personal-agent-worker-v2/pairing-code/v1\0");
    digest.update(code.as_bytes());
    hex::encode(digest.finalize())
}

/// Constant-time equality of two byte strings. Differences in length are
/// folded into the result instead of returning early; the common prefix is
/// compared without a data-dependent branch.
pub(crate) fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut difference = (left.len() ^ right.len()) as u8;
    let common = left.len().min(right.len());
    for index in 0..common {
        difference |= left[index] ^ right[index];
    }
    // Fold in the bytes beyond the shorter slice so length differences alone
    // can never produce a match.
    for byte in &left[common..] {
        difference |= *byte;
    }
    for byte in &right[common..] {
        difference |= *byte;
    }
    difference == 0
}

/// One persisted pairing-code row (verifier only, never the raw code).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PairingRow {
    pub(crate) code_hash: String,
    pub(crate) assigned_worker_id: Option<String>,
    pub(crate) consumed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AttemptLogEntry {
    attempt_id: String,
    state: &'static str,
    terminal_kind: Option<&'static str>,
    fence_epoch: u64,
}

#[derive(Debug, Clone)]
struct AttemptEvent {
    job_id: String,
    attempt_id: String,
    attempt_no: u32,
    state: &'static str,
    terminal_kind: Option<&'static str>,
    fence_epoch: u64,
    entry: AttemptLogEntry,
}

/// Handle to the SQLite database plus the in-process attempt-transition cache
/// used to append attempt_events rows. Cheap to hold behind an Arc.
#[derive(Debug)]
pub(crate) struct DurableStore {
    pool: SqlitePool,
    attempt_log: StdMutex<HashMap<String, AttemptLogEntry>>,
}

fn db_error(context: &str, error: impl std::fmt::Display) -> String {
    format!("{context}: {error}")
}

fn db_i64(value: u64) -> Result<i64, String> {
    i64::try_from(value).map_err(|_| format!("value {value} does not fit a SQLite INTEGER"))
}

fn db_u64(value: i64) -> Result<u64, String> {
    u64::try_from(value).map_err(|_| format!("negative SQLite INTEGER {value}"))
}

fn db_u32(value: i64) -> Result<u32, String> {
    u32::try_from(value).map_err(|_| format!("SQLite INTEGER {value} does not fit a u32"))
}

fn state_name(state: AttemptState) -> &'static str {
    match state {
        AttemptState::Queued => "Queued",
        AttemptState::Dispatched => "Dispatched",
        AttemptState::Accepted => "Accepted",
        AttemptState::StartCommitted => "StartCommitted",
        AttemptState::Running => "Running",
        AttemptState::Terminal => "Terminal",
    }
}

fn terminal_kind(outcome: Option<&TerminalOutcome>) -> Option<&'static str> {
    match outcome {
        Some(TerminalOutcome::Completed { .. }) => Some("Completed"),
        Some(TerminalOutcome::Failed { .. }) => Some("Failed"),
        Some(TerminalOutcome::Cancelled) => Some("Cancelled"),
        Some(TerminalOutcome::Unknown { .. }) => Some("Unknown"),
        None => None,
    }
}

fn log_entry(
    attempt_id: &str,
    state: AttemptState,
    terminal: Option<&TerminalOutcome>,
    fence_epoch: u64,
) -> AttemptLogEntry {
    AttemptLogEntry {
        attempt_id: attempt_id.to_owned(),
        state: state_name(state),
        terminal_kind: terminal_kind(terminal),
        fence_epoch,
    }
}

impl DurableStore {
    /// Open (creating when missing) the SQLite database at path and make
    /// sure it carries schema version 1. A newer/unknown version, a foreign
    /// user_version or a version-1 database missing required tables is
    /// rejected before any state is read.
    pub(crate) async fn open(path: &Path) -> Result<Self, String> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|error| {
                    db_error(
                        &format!("create durable state directory {}", parent.display()),
                        error,
                    )
                })?;
            }
        }
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(15));
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            // Opening a fresh SQLite file on Windows can stall for many seconds
            // behind filesystem/antivirus activity under load. Wait generously
            // instead of turning a slow open into a spurious persistence error.
            .acquire_timeout(Duration::from_secs(60))
            .connect_with(options)
            .await
            .map_err(|error| db_error(&format!("open durable state {}", path.display()), error))?;
        let store = Self {
            pool,
            attempt_log: StdMutex::new(HashMap::new()),
        };
        match store.prepare_schema(path).await {
            Ok(()) => Ok(store),
            Err(error) => {
                store.pool.close().await;
                Err(error)
            }
        }
    }

    async fn prepare_schema(&self, path: &Path) -> Result<(), String> {
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&self.pool)
            .await
            .map_err(|error| {
                db_error(
                    &format!("read durable state schema version from {}", path.display()),
                    error,
                )
            })?;
        match version {
            0 => {
                let mut tx = self.pool.begin().await.map_err(|error| {
                    db_error("begin durable state schema transaction", error)
                })?;
                for statement in SCHEMA_STATEMENTS {
                    sqlx::query(statement)
                        .execute(&mut *tx)
                        .await
                        .map_err(|error| db_error("create durable state schema", error))?;
                }
                sqlx::query("PRAGMA user_version = 1")
                    .execute(&mut *tx)
                    .await
                    .map_err(|error| db_error("set durable state schema version", error))?;
                tx.commit()
                    .await
                    .map_err(|error| db_error("commit durable state schema", error))?;
                Ok(())
            }
            1 => {
                let rows = sqlx::query("SELECT name FROM sqlite_master WHERE type = 'table'")
                    .fetch_all(&self.pool)
                    .await
                    .map_err(|error| db_error("inspect durable state schema", error))?;
                let mut names = HashSet::new();
                for row in &rows {
                    let name: String = row
                        .try_get("name")
                        .map_err(|error| db_error("read durable state table name", error))?;
                    names.insert(name);
                }
                for required in REQUIRED_TABLES {
                    if !names.contains(*required) {
                        return Err(format!(
                            "durable state {} declares schema version 1 but is missing required table {required:?}; refusing to guess at a corrupt or incomplete schema",
                            path.display()
                        ));
                    }
                }
                Ok(())
            }
            other => Err(format!(
                "unsupported durable state schema version {other} in {}; this build supports version {SCHEMA_VERSION}",
                path.display()
            )),
        }
    }

    async fn read_meta(&self, key: &str) -> Result<Option<String>, String> {
        sqlx::query_scalar("SELECT value FROM meta WHERE key = ?")
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|error| db_error(&format!("read durable state meta {key:?}"), error))
    }

    async fn read_meta_u64(&self, key: &str) -> Result<u64, String> {
        match self.read_meta(key).await? {
            None => Ok(0),
            Some(text) => text
                .parse::<u64>()
                .map_err(|_| format!("durable state meta {key:?} is not an unsigned integer")),
        }
    }

    /// Load the last committed routing snapshot, if the database has one.
    pub(crate) async fn load_snapshot(&self) -> Result<Option<BrainStateSnapshot>, String> {
        let row = sqlx::query("SELECT snapshot FROM brain_state WHERE id = 1")
            .fetch_optional(&self.pool)
            .await
            .map_err(|error| db_error("read durable brain_state snapshot", error))?;
        let Some(row) = row else { return Ok(None) };
        let snapshot: String = row
            .try_get("snapshot")
            .map_err(|error| db_error("read durable brain_state snapshot column", error))?;
        let snapshot: BrainStateSnapshot = serde_json::from_str(&snapshot)
            .map_err(|error| db_error("parse durable brain_state snapshot", error))?;
        Ok(Some(snapshot))
    }

    /// Fence epoch recorded by the last committed open, or 0 for a fresh DB.
    pub(crate) async fn persisted_fence_epoch(&self) -> Result<u64, String> {
        self.read_meta_u64("fence_epoch").await
    }

    /// Monotonic counter used for pairing codes that do not name a Worker.
    pub(crate) async fn load_next_auto_worker_id(&self) -> Result<u64, String> {
        self.read_meta_u64("next_auto_worker_id").await
    }

    /// Commit the epoch bump and recovered snapshot of a BrainGrpcServer::open.
    /// The attempt audit log is reset to the recovered state and one event per
    /// attempt is recorded. Runs as one transaction: either the new epoch and
    /// recovered snapshot are durable together or neither is.
    pub(crate) async fn checkpoint_open(
        &self,
        snapshot: &BrainStateSnapshot,
    ) -> Result<(), String> {
        let serialized = serde_json::to_string(snapshot)
            .map_err(|error| db_error("serialize durable brain_state snapshot", error))?;
        let now = unix_ms_now();
        let fence_epoch = snapshot.fence_epoch;
        let events: Vec<AttemptEvent> = snapshot
            .attempts
            .iter()
            .map(|(job_id, attempt)| AttemptEvent {
                job_id: job_id.clone(),
                attempt_id: attempt.attempt_id.clone(),
                attempt_no: attempt.attempt_no,
                state: state_name(attempt.state),
                terminal_kind: terminal_kind(attempt.terminal.as_ref()),
                fence_epoch: attempt.fence_epoch,
                entry: log_entry(
                    &attempt.attempt_id,
                    attempt.state,
                    attempt.terminal.as_ref(),
                    attempt.fence_epoch,
                ),
            })
            .collect();
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|error| db_error("begin durable open transaction", error))?;
        sqlx::query(
            "INSERT INTO meta(key, value) VALUES ('fence_epoch', ?)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )
        .bind(fence_epoch.to_string())
        .execute(&mut *tx)
        .await
        .map_err(|error| db_error("persist fence_epoch", error))?;
        sqlx::query(
            "INSERT INTO brain_state(id, snapshot, updated_at_ms) VALUES (1, ?, ?)
             ON CONFLICT(id) DO UPDATE SET snapshot = excluded.snapshot, updated_at_ms = excluded.updated_at_ms",
        )
        .bind(&serialized)
        .bind(db_i64(now)?)
        .execute(&mut *tx)
        .await
        .map_err(|error| db_error("persist recovered brain_state", error))?;
        for event in &events {
            insert_attempt_event(&mut tx, event, now).await?;
        }
        tx.commit()
            .await
            .map_err(|error| db_error("commit durable open transaction", error))?;
        let mut log = self
            .attempt_log
            .lock()
            .map_err(|_| "durable attempt log lock poisoned".to_owned())?;
        log.clear();
        for (job_id, attempt) in &snapshot.attempts {
            log.insert(
                job_id.clone(),
                log_entry(
                    &attempt.attempt_id,
                    attempt.state,
                    attempt.terminal.as_ref(),
                    attempt.fence_epoch,
                ),
            );
        }
        Ok(())
    }

    /// Durably commit one routing-state mutation. The caller must only adopt
    /// the mutated in-memory state and send frames after this returns Ok.
    /// One transaction writes the complete snapshot and any changed
    /// attempt_events rows.
    pub(crate) async fn save_state(&self, snapshot: &BrainStateSnapshot) -> Result<(), String> {
        let serialized = serde_json::to_string(snapshot)
            .map_err(|error| db_error("serialize durable brain_state snapshot", error))?;
        let now = unix_ms_now();
        let events = {
            let log = self
                .attempt_log
                .lock()
                .map_err(|_| "durable attempt log lock poisoned".to_owned())?;
            let mut events = Vec::new();
            for (job_id, attempt) in &snapshot.attempts {
                let entry = log_entry(
                    &attempt.attempt_id,
                    attempt.state,
                    attempt.terminal.as_ref(),
                    attempt.fence_epoch,
                );
                if log.get(job_id) != Some(&entry) {
                    events.push(AttemptEvent {
                        job_id: job_id.clone(),
                        attempt_id: attempt.attempt_id.clone(),
                        attempt_no: attempt.attempt_no,
                        state: entry.state,
                        terminal_kind: entry.terminal_kind,
                        fence_epoch: entry.fence_epoch,
                        entry,
                    });
                }
            }
            events
        };
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|error| db_error("begin durable state transaction", error))?;
        let result =
            sqlx::query("UPDATE brain_state SET snapshot = ?, updated_at_ms = ? WHERE id = 1")
                .bind(&serialized)
                .bind(db_i64(now)?)
                .execute(&mut *tx)
                .await
                .map_err(|error| db_error("persist brain_state snapshot", error))?;
        if result.rows_affected() != 1 {
            return Err(
                "durable brain_state row is missing; the database was not opened with BrainGrpcServer::open".to_owned(),
            );
        }
        for event in &events {
            insert_attempt_event(&mut tx, event, now).await?;
        }
        tx.commit()
            .await
            .map_err(|error| db_error("commit durable state transaction", error))?;
        let mut log = self
            .attempt_log
            .lock()
            .map_err(|_| "durable attempt log lock poisoned".to_owned())?;
        for event in events {
            log.insert(event.job_id, event.entry);
        }
        Ok(())
    }

    /// Seed embedder-supplied credentials and pairing codes. Verifiers are
    /// inserted with first-write-wins semantics: a credential or pairing binding
    /// already persisted survives a restart even if the new config omits or
    /// re-binds it, and a consumed pairing stays consumed.
    pub(crate) async fn seed_config(
        &self,
        credentials: &[(String, String)],
        pairings: &[(String, Option<String>)],
    ) -> Result<(), String> {
        let now = db_i64(unix_ms_now())?;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|error| db_error("begin durable config seed transaction", error))?;
        for (credential_hash, worker_id) in credentials {
            sqlx::query(
                "INSERT INTO credentials(credential_hash, worker_id, created_at_ms) VALUES (?, ?, ?)
                 ON CONFLICT(credential_hash) DO NOTHING",
            )
            .bind(credential_hash)
            .bind(worker_id)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(|error| db_error("seed durable credential verifier", error))?;
        }
        for (code_hash, assigned_worker_id) in pairings {
            sqlx::query(
                "INSERT INTO pairings(code_hash, assigned_worker_id, consumed) VALUES (?, ?, 0)
                 ON CONFLICT(code_hash) DO NOTHING",
            )
            .bind(code_hash)
            .bind(assigned_worker_id)
            .execute(&mut *tx)
            .await
            .map_err(|error| db_error("seed durable pairing verifier", error))?;
        }
        tx.commit()
            .await
            .map_err(|error| db_error("commit durable config seed transaction", error))
    }

    /// Load every persisted credential verifier and its owning Worker.
    pub(crate) async fn load_credentials(&self) -> Result<Vec<(String, String)>, String> {
        let rows = sqlx::query("SELECT credential_hash, worker_id FROM credentials")
            .fetch_all(&self.pool)
            .await
            .map_err(|error| db_error("load durable credential verifiers", error))?;
        let mut credentials = Vec::with_capacity(rows.len());
        for row in &rows {
            let hash: String = row
                .try_get("credential_hash")
                .map_err(|error| db_error("read durable credential verifier", error))?;
            let worker_id: String = row
                .try_get("worker_id")
                .map_err(|error| db_error("read durable credential owner", error))?;
            credentials.push((hash, worker_id));
        }
        Ok(credentials)
    }

    /// Load every persisted pairing row (verifiers only).
    pub(crate) async fn load_pairings(&self) -> Result<Vec<PairingRow>, String> {
        let rows = sqlx::query("SELECT code_hash, assigned_worker_id, consumed FROM pairings")
            .fetch_all(&self.pool)
            .await
            .map_err(|error| db_error("load durable pairing rows", error))?;
        let mut pairings = Vec::with_capacity(rows.len());
        for row in &rows {
            let code_hash: String = row
                .try_get("code_hash")
                .map_err(|error| db_error("read durable pairing verifier", error))?;
            let assigned_worker_id: Option<String> = row
                .try_get("assigned_worker_id")
                .map_err(|error| db_error("read durable pairing binding", error))?;
            let consumed: i64 = row
                .try_get("consumed")
                .map_err(|error| db_error("read durable pairing consumed flag", error))?;
            pairings.push(PairingRow {
                code_hash,
                assigned_worker_id,
                consumed: consumed != 0,
            });
        }
        Ok(pairings)
    }

    /// Atomically consume a pairing code verifier and install the freshly
    /// minted credential verifier (revoking the Worker's previous verifiers,
    /// mirroring the in-memory credential map). next_auto_worker_id is
    /// committed in the same transaction so auto-assigned ids stay monotonic.
    pub(crate) async fn consume_pairing(
        &self,
        code_hash: &str,
        worker_id: &str,
        credential_hash: &str,
        next_auto_worker_id: u64,
    ) -> Result<bool, String> {
        let now = db_i64(unix_ms_now())?;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|error| db_error("begin durable pairing transaction", error))?;
        let updated = sqlx::query(
            "UPDATE pairings SET consumed = 1, consumed_worker_id = ?, consumed_at_ms = ?
             WHERE code_hash = ? AND consumed = 0",
        )
        .bind(worker_id)
        .bind(now)
        .bind(code_hash)
        .execute(&mut *tx)
        .await
        .map_err(|error| db_error("consume durable pairing verifier", error))?;
        if updated.rows_affected() != 1 {
            return Ok(false);
        }
        sqlx::query("DELETE FROM credentials WHERE worker_id = ?")
            .bind(worker_id)
            .execute(&mut *tx)
            .await
            .map_err(|error| db_error("revoke durable credential verifiers", error))?;
        sqlx::query(
            "INSERT INTO credentials(credential_hash, worker_id, created_at_ms) VALUES (?, ?, ?)",
        )
        .bind(credential_hash)
        .bind(worker_id)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|error| db_error("persist durable credential verifier", error))?;
        sqlx::query(
            "INSERT INTO meta(key, value) VALUES ('next_auto_worker_id', ?)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )
        .bind(next_auto_worker_id.to_string())
        .execute(&mut *tx)
        .await
        .map_err(|error| db_error("persist next_auto_worker_id", error))?;
        tx.commit()
            .await
            .map_err(|error| db_error("commit durable pairing transaction", error))?;
        Ok(true)
    }

    /// Durably store one finalized artifact (metadata + exact bytes). Must
    /// succeed before the Brain acknowledges ArtifactUploadComplete.
    pub(crate) async fn insert_artifact(&self, stored: &StoredArtifact) -> Result<(), String> {
        let size_bytes = db_i64(stored.reference.size_bytes)?;
        let attempt_no = i64::from(stored.attempt_no);
        let fence_epoch = db_i64(stored.fence_epoch)?;
        let created_at_ms = db_i64(unix_ms_now())?;
        sqlx::query(
            "INSERT INTO artifacts(artifact_id, sha256_hex, size_bytes, worker_id, upload_id,
                job_id, attempt_id, attempt_no, fence_epoch, content_type, created_at_ms, bytes)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&stored.reference.artifact_id)
        .bind(&stored.reference.sha256_hex)
        .bind(size_bytes)
        .bind(&stored.worker_id)
        .bind(&stored.upload_id)
        .bind(&stored.job_id)
        .bind(&stored.attempt_id)
        .bind(attempt_no)
        .bind(fence_epoch)
        .bind(&stored.content_type)
        .bind(created_at_ms)
        .bind(stored.bytes.as_slice())
        .execute(&self.pool)
        .await
        .map_err(|error| db_error("persist durable artifact", error))?;
        Ok(())
    }

    /// Load and integrity-check every persisted artifact. A row whose bytes no
    /// longer match its recorded size or SHA-256 rejects the whole open.
    pub(crate) async fn load_artifacts(&self) -> Result<Vec<StoredArtifact>, String> {
        let rows = sqlx::query(
            "SELECT artifact_id, sha256_hex, size_bytes, worker_id, upload_id, job_id,
                    attempt_id, attempt_no, fence_epoch, content_type, bytes
             FROM artifacts ORDER BY artifact_id",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|error| db_error("load durable artifacts", error))?;
        let mut artifacts = Vec::with_capacity(rows.len());
        for row in &rows {
            let artifact_id: String = row
                .try_get("artifact_id")
                .map_err(|error| db_error("read durable artifact id", error))?;
            let sha256_hex: String = row
                .try_get("sha256_hex")
                .map_err(|error| db_error("read durable artifact digest", error))?;
            let size_bytes = db_u64(
                row.try_get::<i64, _>("size_bytes")
                    .map_err(|error| db_error("read durable artifact size", error))?,
            )?;
            let attempt_no = db_u32(
                row.try_get::<i64, _>("attempt_no")
                    .map_err(|error| db_error("read durable artifact attempt_no", error))?,
            )?;
            let fence_epoch = db_u64(
                row.try_get::<i64, _>("fence_epoch")
                    .map_err(|error| db_error("read durable artifact fence_epoch", error))?,
            )?;
            let bytes: Vec<u8> = row
                .try_get("bytes")
                .map_err(|error| db_error("read durable artifact bytes", error))?;
            let actual_digest = hex::encode(Sha256::digest(&bytes));
            if bytes.len() as u64 != size_bytes || actual_digest != sha256_hex {
                return Err(format!(
                    "persisted artifact {artifact_id:?} failed its size/SHA-256 integrity check"
                ));
            }
            artifacts.push(StoredArtifact {
                reference: pb::ArtifactRef {
                    artifact_id,
                    size_bytes,
                    sha256_hex,
                },
                bytes,
                upload_id: row
                    .try_get("upload_id")
                    .map_err(|error| db_error("read durable artifact upload_id", error))?,
                job_id: row
                    .try_get("job_id")
                    .map_err(|error| db_error("read durable artifact job_id", error))?,
                attempt_id: row
                    .try_get("attempt_id")
                    .map_err(|error| db_error("read durable artifact attempt_id", error))?,
                attempt_no,
                fence_epoch,
                worker_id: row
                    .try_get("worker_id")
                    .map_err(|error| db_error("read durable artifact worker_id", error))?,
                content_type: row
                    .try_get("content_type")
                    .map_err(|error| db_error("read durable artifact content_type", error))?,
            });
        }
        Ok(artifacts)
    }
}

async fn insert_attempt_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    event: &AttemptEvent,
    now: u64,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO attempt_events(job_id, attempt_id, attempt_no, state, terminal_kind, fence_epoch, recorded_at_ms)
         VALUES (?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&event.job_id)
    .bind(&event.attempt_id)
    .bind(i64::from(event.attempt_no))
    .bind(event.state)
    .bind(event.terminal_kind)
    .bind(db_i64(event.fence_epoch)?)
    .bind(db_i64(now)?)
    .execute(&mut **tx)
    .await
    .map_err(|error| db_error("append attempt lifecycle event", error))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing::{BrainState, JobSpec, UnknownReason};

    fn enqueue(state: &mut BrainState, job_id: &str, worker_id: &str) {
        state
            .enqueue(JobSpec::new(job_id, worker_id, "echo", "{}", 10_000))
            .expect("enqueue");
    }

    fn accepted(state: &mut BrainState, worker_id: &str) -> pb::JobDispatch {
        let dispatch = state
            .dispatch_next(worker_id, 1_000)
            .expect("dispatch")
            .expect("a queued job to dispatch");
        state
            .accept_dispatch(&pb::JobAccepted {
                job_id: dispatch.job_id.clone(),
                attempt_id: dispatch.attempt_id.clone(),
                attempt_no: dispatch.attempt_no,
                fence_epoch: dispatch.fence_epoch,
                worker_id: worker_id.to_owned(),
            })
            .expect("accept");
        dispatch
    }

    fn started(state: &mut BrainState, worker_id: &str) -> pb::JobStart {
        let dispatch = accepted(state, worker_id);
        let committed = state
            .commit_start(
                worker_id,
                &dispatch.job_id,
                &dispatch.attempt_id,
                dispatch.fence_epoch,
            )
            .expect("commit_start");
        let start = state.take_job_start(&committed).expect("take_job_start");
        state
            .on_job_started(&pb::JobStarted {
                job_id: start.job_id.clone(),
                attempt_id: start.attempt_id.clone(),
                attempt_no: start.attempt_no,
                fence_epoch: start.fence_epoch,
                worker_id: worker_id.to_owned(),
                start_token: start.start_token,
                started_at_ms: 1_100,
            })
            .expect("JobStarted");
        start
    }

    #[test]
    fn recovery_cutoff_keeps_only_queued_attempts_dispatchable() {
        let mut state = BrainState::new(5);
        enqueue(&mut state, "job-queued", "w-queued");
        enqueue(&mut state, "job-dispatched", "w-dispatched");
        enqueue(&mut state, "job-accepted", "w-accepted");
        enqueue(&mut state, "job-start-committed", "w-start-committed");
        enqueue(&mut state, "job-running", "w-running");
        enqueue(&mut state, "job-terminal", "w-terminal");

        let _ = state
            .dispatch_next("w-dispatched", 1_000)
            .expect("dispatch");
        let _ = accepted(&mut state, "w-accepted");
        let dispatch = accepted(&mut state, "w-start-committed");
        let _committed = state
            .commit_start(
                "w-start-committed",
                &dispatch.job_id,
                &dispatch.attempt_id,
                dispatch.fence_epoch,
            )
            .expect("commit_start");
        let start = started(&mut state, "w-running");
        let terminal_start = started(&mut state, "w-terminal");
        state
            .on_job_result(&pb::JobResult {
                job_id: terminal_start.job_id.clone(),
                attempt_id: terminal_start.attempt_id.clone(),
                attempt_no: terminal_start.attempt_no,
                fence_epoch: terminal_start.fence_epoch,
                worker_id: "w-terminal".to_owned(),
                start_token: terminal_start.start_token,
                terminal_id: "terminal-1".to_owned(),
                payload: Some(pb::job_result::Payload::InlineJson(
                    "{\"ok\":true}".to_owned(),
                )),
            })
            .expect("JobResult");
        assert_eq!(start.job_id, "job-running");
        assert_eq!(
            state.attempt("job-dispatched").expect("attempt").state,
            AttemptState::Dispatched
        );
        assert_eq!(
            state.attempt("job-accepted").expect("attempt").state,
            AttemptState::Accepted
        );
        let committed = state.attempt("job-start-committed").expect("attempt");
        assert_eq!(committed.state, AttemptState::StartCommitted);
        assert!(!committed.start_sent);
        assert_eq!(
            state.attempt("job-running").expect("attempt").state,
            AttemptState::Running
        );
        assert_eq!(
            state.attempt("job-terminal").expect("attempt").state,
            AttemptState::Terminal
        );

        let queued_before = state.attempt("job-queued").expect("queued attempt");
        let queued_before_attempt_id = queued_before.attempt_id.clone();
        let queued_before_attempt_no = queued_before.attempt_no;
        let terminal_before = state.attempt("job-terminal").expect("terminal attempt");
        let terminal_before_terminal = terminal_before.terminal.clone();
        let terminal_before_attempt_id = terminal_before.attempt_id.clone();
        let terminal_before_fence_epoch = terminal_before.fence_epoch;
        assert_eq!(state.recover_after_restart().expect("recover"), 6);
        assert_eq!(state.fence_epoch(), 6);

        // Only the persisted Queued attempt stays dispatchable, re-keyed to the new epoch.
        let queued_after = state.attempt("job-queued").expect("queued attempt");
        assert_eq!(queued_after.state, AttemptState::Queued);
        assert_eq!(queued_after.fence_epoch, 6);
        let queued_after_attempt_id = queued_after.attempt_id.clone();
        assert_ne!(queued_after_attempt_id, queued_before_attempt_id);
        assert_eq!(queued_after.attempt_no, queued_before_attempt_no);
        assert_eq!(queued_after.terminal, None);
        assert!(queued_after.start_token.is_none());
        assert!(!queued_after.start_sent);
        assert!(!queued_after.cancel_requested);
        assert_eq!(
            state.worker_snapshot("w-queued").queued_jobs,
            vec!["job-queued".to_owned()]
        );
        assert_eq!(state.worker_snapshot("w-queued").in_flight_job, None);

        // Anything that may have been dispatched or started becomes terminal Unknown.
        for job_id in [
            "job-dispatched",
            "job-accepted",
            "job-start-committed",
            "job-running",
        ] {
            let attempt = state.attempt(job_id).expect("attempt after recovery");
            assert_eq!(attempt.state, AttemptState::Terminal, "{job_id}");
            assert_eq!(
                attempt.terminal,
                Some(TerminalOutcome::Unknown {
                    reason: UnknownReason::BrainEpochSuperseded
                }),
                "{job_id}"
            );
            let snapshot = state.worker_snapshot(&attempt.target_worker_id);
            assert_eq!(snapshot.in_flight_job, None, "{job_id}");
            assert!(snapshot.queued_jobs.is_empty(), "{job_id}");
        }

        // A durable terminal outcome keeps its identity and its original epoch.
        let terminal_after = state.attempt("job-terminal").expect("terminal attempt");
        assert_eq!(terminal_after.terminal, terminal_before_terminal);
        assert_eq!(terminal_after.attempt_id, terminal_before_attempt_id);
        assert_eq!(terminal_after.fence_epoch, terminal_before_fence_epoch);

        // The survivor dispatches under the new epoch with its re-keyed attempt id.
        let dispatch = state
            .dispatch_next("w-queued", 10_000)
            .expect("dispatch")
            .expect("the recovered Queued attempt is dispatchable");
        assert_eq!(dispatch.job_id, "job-queued");
        assert_eq!(dispatch.attempt_id, queued_after_attempt_id);
        assert_eq!(dispatch.fence_epoch, 6);
        assert_eq!(
            state.attempt("job-queued").expect("attempt").state,
            AttemptState::Dispatched
        );
    }

    #[test]
    fn snapshot_roundtrip_and_validation() {
        let mut state = BrainState::new(9);
        enqueue(&mut state, "job-a", "w-a");
        answer_queued(&mut state, "w-a");
        let snapshot = state.export_snapshot();
        let json = serde_json::to_string(&snapshot).expect("serialize snapshot");
        let decoded: BrainStateSnapshot =
            serde_json::from_str(&json).expect("deserialize snapshot");
        let restored = BrainState::from_snapshot(decoded).expect("valid snapshot");
        assert_eq!(
            serde_json::to_value(restored.export_snapshot()).expect("value"),
            serde_json::to_value(&snapshot).expect("value")
        );

        let mut wrong_version = state.export_snapshot();
        wrong_version.format_version = 99;
        assert!(BrainState::from_snapshot(wrong_version)
            .expect_err("foreign snapshot version")
            .contains("unsupported brain-state snapshot format"));

        let mut missing_slot = state.export_snapshot();
        missing_slot.workers.clear();
        assert!(BrainState::from_snapshot(missing_slot)
            .expect_err("non-terminal attempt without its worker slot")
            .contains("no worker slot"));
    }

    fn answer_queued(state: &mut BrainState, worker_id: &str) {
        let dispatch = state
            .dispatch_next(worker_id, 1_000)
            .expect("dispatch")
            .expect("queued job");
        state
            .accept_dispatch(&pb::JobAccepted {
                job_id: dispatch.job_id,
                attempt_id: dispatch.attempt_id,
                attempt_no: dispatch.attempt_no,
                fence_epoch: dispatch.fence_epoch,
                worker_id: worker_id.to_owned(),
            })
            .expect("accept");
    }

    #[test]
    fn verifiers_are_hashed_domain_separated_and_compared_without_early_exit() {
        assert_eq!(credential_digest("secret"), credential_digest("secret"));
        assert_ne!(credential_digest("secret"), credential_digest("secret2"));
        assert_eq!(credential_digest("secret").len(), 64);
        assert_eq!(pairing_code_digest("secret").len(), 64);
        assert_ne!(credential_digest("same"), pairing_code_digest("same"));
        assert_ne!(credential_digest("secret"), "secret");

        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
        assert!(!constant_time_eq(b"", b"a"));
        assert!(constant_time_eq(b"", b""));
    }
}
