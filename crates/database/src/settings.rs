use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct DatabaseSettings {
    pub path: PathBuf,
    pub synchronous: String,
    pub busy_timeout_ms: u64,
    pub wal_autocheckpoint_pages: i64,
    pub writer_queue_capacity: usize,
    pub read_pool_size: u32,
}
