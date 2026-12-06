-- 不在 workers 表保存长期凭据明文。worker_id 在排队、尚未选中执行节点时可以为空。

CREATE TABLE workers (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    platform TEXT NOT NULL,
    version TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pairing', 'online', 'offline', 'disabled', 'revoked')),
    capabilities_json TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(capabilities_json)),
    permissions_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(permissions_json)),
    last_seen_at INTEGER,
    registered_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE worker_jobs (
    id TEXT PRIMARY KEY,
    worker_id TEXT,
    tool_call_id TEXT,
    task_step_id TEXT,
    status TEXT NOT NULL CHECK (status IN (
        'queued', 'dispatched', 'acknowledged', 'running', 'succeeded', 'failed', 'cancelled', 'unknown'
    )),
    request_json TEXT NOT NULL CHECK (json_valid(request_json)),
    result_json TEXT CHECK (result_json IS NULL OR json_valid(result_json)),
    idempotency_key TEXT,
    lease_until INTEGER,
    dispatched_at INTEGER,
    started_at INTEGER,
    finished_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    error_json TEXT CHECK (error_json IS NULL OR json_valid(error_json)),
    FOREIGN KEY (worker_id) REFERENCES workers (id),
    FOREIGN KEY (tool_call_id) REFERENCES tool_calls (id),
    FOREIGN KEY (task_step_id) REFERENCES task_steps (id)
);

CREATE UNIQUE INDEX worker_jobs_idempotency_uidx
    ON worker_jobs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX worker_jobs_status_idx ON worker_jobs (status, lease_until);

CREATE TABLE worker_job_attempts (
    id TEXT PRIMARY KEY,
    worker_job_id TEXT NOT NULL,
    attempt_number INTEGER NOT NULL CHECK (attempt_number >= 1),
    worker_id TEXT,
    status TEXT NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    error_json TEXT CHECK (error_json IS NULL OR json_valid(error_json)),
    created_at INTEGER NOT NULL,
    UNIQUE (worker_job_id, attempt_number),
    FOREIGN KEY (worker_job_id) REFERENCES worker_jobs (id),
    FOREIGN KEY (worker_id) REFERENCES workers (id)
);
