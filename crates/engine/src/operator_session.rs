//! Durable operator-session rows for the V2 HTTP API, owned by the Engine.
//!
//! The table stores only SHA-256 hex hashes of opaque session and CSRF tokens,
//! never the raw token values. Schema creation, login persistence (prune +
//! insert in one transaction), and revocation all take an ordinary Engine
//! operation admission so an in-process maintenance window waits for them and
//! they wait for a held maintenance guard. The lookup is a cold read and is
//! not gated; callers decide revocation, expiry and constant-time hash
//! comparison themselves.

use sqlx::Row;

use crate::{Engine, EngineError};

/// One stored operator-session row.
///
/// `token_hash` and `csrf_hash` are lowercase SHA-256 hex digests of the raw
/// tokens. `revoked_at` is `None` for a row that has not been revoked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorSessionRecord {
    pub token_hash: String,
    pub csrf_hash: String,
    pub operator: String,
    pub created_at: i64,
    pub expires_at: i64,
    pub revoked_at: Option<i64>,
}

impl Engine {
    /// Create the operator-session table and its expiry index if missing.
    ///
    /// Idempotent. Both DDL statements are committed in one transaction and
    /// the whole call holds an operation admission, so schema creation waits
    /// for a maintenance guard and blocks a maintenance request while it runs.
    pub async fn ensure_operator_session_schema(&self) -> Result<(), EngineError> {
        let _write = self.begin_write().await;
        let mut tx = self.db().begin().await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS v2_operator_sessions (token_hash TEXT PRIMARY KEY NOT NULL, csrf_hash TEXT NOT NULL, operator TEXT NOT NULL, created_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, revoked_at INTEGER)",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_v2_operator_sessions_expires_at ON v2_operator_sessions (expires_at)",
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Persist a new operator session and prune rows that expired at or
    /// before `prune_before` in a single transaction.
    ///
    /// The delete and insert commit together (or roll back together), so a
    /// maintenance window or a failed insert cannot leave the prune applied
    /// without its replacement row. Both statements run under one operation
    /// admission taken before either touches SQLite. `revoked_at` starts as
    /// `NULL`.
    pub async fn create_operator_session_and_prune(
        &self,
        token_hash: &str,
        csrf_hash: &str,
        operator: &str,
        created_at: i64,
        expires_at: i64,
        prune_before: i64,
    ) -> Result<(), EngineError> {
        let _write = self.begin_write().await;
        let mut tx = self.db().begin().await?;
        sqlx::query("DELETE FROM v2_operator_sessions WHERE expires_at <= ?")
            .bind(prune_before)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO v2_operator_sessions (token_hash, csrf_hash, operator, created_at, expires_at, revoked_at) VALUES (?, ?, ?, ?, ?, NULL)",
        )
        .bind(token_hash)
        .bind(csrf_hash)
        .bind(operator)
        .bind(created_at)
        .bind(expires_at)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Revoke a session row by token hash at `revoked_at`.
    ///
    /// Idempotent: the `revoked_at IS NULL` predicate keeps the first
    /// revocation timestamp and later calls change nothing. An unknown hash is
    /// also a successful no-op. Runs under one operation admission, so logout
    /// waits for and blocks maintenance like any other Engine write.
    pub async fn revoke_operator_session(
        &self,
        token_hash: &str,
        revoked_at: i64,
    ) -> Result<(), EngineError> {
        let _write = self.begin_write().await;
        sqlx::query(
            "UPDATE v2_operator_sessions SET revoked_at = ? WHERE token_hash = ? AND revoked_at IS NULL",
        )
        .bind(revoked_at)
        .bind(token_hash)
        .execute(self.db())
        .await?;
        Ok(())
    }

    /// Look up one stored operator-session row by token hash, including
    /// revoked or expired rows.
    ///
    /// This is a cold read: it does not take the write gate and may run while
    /// maintenance is in progress. Revocation, expiry and constant-time hash
    /// comparison are left to the caller.
    pub async fn find_operator_session(
        &self,
        token_hash: &str,
    ) -> Result<Option<OperatorSessionRecord>, EngineError> {
        let row = sqlx::query(
            "SELECT token_hash, csrf_hash, operator, created_at, expires_at, revoked_at FROM v2_operator_sessions WHERE token_hash = ?",
        )
        .bind(token_hash)
        .fetch_optional(self.db())
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        Ok(Some(OperatorSessionRecord {
            token_hash: row.try_get("token_hash")?,
            csrf_hash: row.try_get("csrf_hash")?,
            operator: row.try_get("operator")?,
            created_at: row.try_get("created_at")?,
            expires_at: row.try_get("expires_at")?,
            revoked_at: row.try_get("revoked_at")?,
        }))
    }
}
