CREATE TABLE events (
    id TEXT PRIMARY KEY,
    source_type TEXT NOT NULL CHECK (source_type IN (
        'user', 'github', 'webhook', 'scheduler', 'reconciliation', 'worker', 'agent', 'system'
    )),
    source_name TEXT NOT NULL,
    event_type TEXT NOT NULL,
    external_event_id TEXT,
    payload_json TEXT NOT NULL CHECK (json_valid(payload_json)),
    payload_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('received', 'processing', 'processed', 'failed', 'ignored')),
    received_at INTEGER NOT NULL,
    processed_at INTEGER,
    error_json TEXT CHECK (error_json IS NULL OR json_valid(error_json))
);

CREATE UNIQUE INDEX events_external_uidx
    ON events (source_name, external_event_id)
    WHERE external_event_id IS NOT NULL;

CREATE INDEX events_status_idx ON events (status, received_at);

CREATE TABLE triggers (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    trigger_type TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('enabled', 'disabled')),
    target_agent_id TEXT,
    rule_json TEXT NOT NULL CHECK (json_valid(rule_json)),
    task_template_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(task_template_json)),
    approval_policy TEXT NOT NULL DEFAULT 'none' CHECK (approval_policy IN ('none', 'required')),
    rate_limit_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(rate_limit_json)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    FOREIGN KEY (target_agent_id) REFERENCES agents (id)
);

CREATE TABLE trigger_deliveries (
    id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    trigger_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('matched', 'dispatched', 'succeeded', 'failed', 'skipped')),
    matched_at INTEGER NOT NULL,
    task_id TEXT,
    error_json TEXT CHECK (error_json IS NULL OR json_valid(error_json)),
    UNIQUE (event_id, trigger_id),
    FOREIGN KEY (event_id) REFERENCES events (id),
    FOREIGN KEY (trigger_id) REFERENCES triggers (id),
    FOREIGN KEY (task_id) REFERENCES tasks (id)
);

CREATE TABLE subscriptions (
    id TEXT PRIMARY KEY,
    trigger_id TEXT,
    provider TEXT NOT NULL,
    external_resource TEXT NOT NULL DEFAULT '',
    config_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(config_json)),
    secret_ref TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (status IN ('active', 'disabled')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    FOREIGN KEY (trigger_id) REFERENCES triggers (id)
);

CREATE TABLE scheduled_jobs (
    id TEXT PRIMARY KEY,
    trigger_id TEXT,
    schedule_type TEXT NOT NULL CHECK (schedule_type IN ('once', 'interval', 'cron')),
    schedule_expression TEXT NOT NULL,
    timezone TEXT NOT NULL,
    misfire_policy TEXT NOT NULL CHECK (misfire_policy IN ('skip', 'fire_once', 'fire_all')),
    next_run_at INTEGER,
    last_run_at INTEGER,
    status TEXT NOT NULL CHECK (status IN ('active', 'paused', 'completed', 'disabled')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    FOREIGN KEY (trigger_id) REFERENCES triggers (id),
    CHECK (length(timezone) > 0)
);

CREATE TABLE scheduled_occurrences (
    id TEXT PRIMARY KEY,
    scheduled_job_id TEXT NOT NULL,
    scheduled_for INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'fired', 'skipped', 'failed')),
    task_id TEXT,
    created_at INTEGER NOT NULL,
    completed_at INTEGER,
    UNIQUE (scheduled_job_id, scheduled_for),
    FOREIGN KEY (scheduled_job_id) REFERENCES scheduled_jobs (id),
    FOREIGN KEY (task_id) REFERENCES tasks (id)
);

CREATE INDEX scheduled_jobs_due_idx ON scheduled_jobs (status, next_run_at);
