use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct DatabaseSettings {
    pub path: PathBuf,
    pub synchronous: String,
    pub busy_timeout_ms: u64,
    pub wal_autocheckpoint_pages: i64,
    pub writer_queue_capacity: usize,
    pub read_pool_size: u32,
    /// 一次从写入队列连续取走的上限。每个任务仍是自己的事务。
    pub batch_size: usize,
    /// 队列暂时为空时，最多再等多久来凑满这一批。0 表示不等待。
    pub batch_interval_ms: u64,
}
