-- Worker 取消请求与终态分离：Brain 先登记取消请求，Worker 确认进程树退出后才把任务置为 cancelled。
CREATE TABLE IF NOT EXISTS worker_job_cancels (
    worker_job_id TEXT PRIMARY KEY REFERENCES worker_jobs(id) ON DELETE CASCADE,
    requested_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS worker_job_cancels_requested_idx
    ON worker_job_cancels (requested_at);
