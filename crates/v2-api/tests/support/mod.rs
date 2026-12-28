//! Independent SQLite/JSONL observers for integration tests.
//!
//! They operate on the persisted data directory rather than borrowing Engine's
//! crate-private pool/path helpers, so the production surface stays narrow.

use std::path::PathBuf;
use std::time::Duration;

use personal_agent_engine::Engine;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use sqlx::SqlitePool;

#[allow(dead_code)]
pub trait TestStorage {
    fn test_db(&self) -> SqlitePool;
    fn test_thread_path(&self, thread_id: &str) -> PathBuf;
}

impl TestStorage for Engine {
    fn test_db(&self) -> SqlitePool {
        let options = SqliteConnectOptions::new()
            .filename(self.data_dir().join("agent.db"))
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(5));
        SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(options)
    }

    fn test_thread_path(&self, thread_id: &str) -> PathBuf {
        self.data_dir()
            .join("threads")
            .join(format!("{thread_id}.jsonl"))
    }
}
