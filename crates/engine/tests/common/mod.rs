//! Test-only access to Engine's on-disk fixtures without widening the public API.
//!
//! These helpers open an independent SQLite pool or ObjectStore over the same
//! data directory. They are not Engine handles and do not acquire Engine gates.

use std::path::PathBuf;
use std::time::Duration;

use personal_agent_engine::{Engine, ObjectStore};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use sqlx::SqlitePool;

#[allow(dead_code)]
pub trait TestStorage {
    fn test_objects(&self) -> ObjectStore;
    fn test_thread_path(&self, thread_id: &str) -> PathBuf;
    fn test_db(&self) -> SqlitePool;
}

impl TestStorage for Engine {
    fn test_objects(&self) -> ObjectStore {
        ObjectStore::open(self.data_dir().join("objects")).unwrap()
    }

    fn test_thread_path(&self, thread_id: &str) -> PathBuf {
        self.data_dir()
            .join("threads")
            .join(format!("{thread_id}.jsonl"))
    }

    fn test_db(&self) -> SqlitePool {
        let options = SqliteConnectOptions::new()
            .filename(self.data_dir().join("agent.db"))
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(5));
        SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(options)
    }
}
