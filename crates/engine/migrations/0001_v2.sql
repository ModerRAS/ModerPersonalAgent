-- V2 clean initial schema. No V1 rows or compatibility migration.
CREATE TABLE schema_meta (
    version INTEGER PRIMARY KEY CHECK (version = 1),
    applied_at INTEGER NOT NULL
);
INSERT INTO schema_meta(version, applied_at) VALUES (1, unixepoch('subsec') * 1000);

CREATE TABLE agents (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled', 'archived')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE threads (
    id TEXT PRIMARY KEY,
    owner_agent_id TEXT NOT NULL REFERENCES agents(id),
    purpose TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}' CHECK (length(metadata_json) <= 4096),
    head_entry_id TEXT,
    head_seq INTEGER NOT NULL DEFAULT 0 CHECK (head_seq >= 0),
    next_seq INTEGER NOT NULL DEFAULT 1 CHECK (next_seq >= 1),
    revision INTEGER NOT NULL DEFAULT 0 CHECK (revision >= 0),
    created_at INTEGER NOT NULL,
    CHECK (next_seq = head_seq + 1),
    CHECK ((head_seq = 0 AND head_entry_id IS NULL) OR (head_seq > 0 AND head_entry_id IS NOT NULL))
);
CREATE UNIQUE INDEX threads_owner_purpose_unique
    ON threads(owner_agent_id, purpose) WHERE purpose IS NOT NULL;

CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(id),
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'waiting', 'cancelling', 'completed', 'failed', 'cancelled', 'unknown')),
    trigger_type TEXT NOT NULL DEFAULT 'user',
    prompt_entry_id TEXT,
    base_entry_id TEXT,
    base_seq INTEGER NOT NULL DEFAULT 0 CHECK (base_seq >= 0),
    lease_owner TEXT,
    lease_expires_at INTEGER,
    wait_kind TEXT CHECK (wait_kind IS NULL OR wait_kind IN ('approval', 'worker', 'continuation', 'timer', 'delegation')),
    wait_ref TEXT,
    wait_generation INTEGER NOT NULL DEFAULT 0 CHECK (wait_generation >= 0),
    wait_deadline_at INTEGER,
    cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK (cancel_requested IN (0, 1)),
    terminal_reason TEXT,
    terminal_entry_id TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    CHECK (length(coalesce(terminal_reason, '')) <= 8192)
);
CREATE INDEX runs_thread_pending_idx ON runs(thread_id, created_at, id) WHERE status = 'pending';
CREATE UNIQUE INDEX runs_one_executing_per_thread ON runs(thread_id)
    WHERE status IN ('running', 'waiting', 'cancelling');
CREATE INDEX runs_wait_deadline_idx ON runs(wait_deadline_at) WHERE wait_deadline_at IS NOT NULL;

CREATE TABLE log_intents (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(id),
    -- Deliberately not a foreign key: a user_message_run intent names the Run it
    -- will create when the durable intent commits. That Run does not exist yet.
    run_id TEXT,
    kind TEXT NOT NULL CHECK (kind IN ('message', 'user_message_run', 'finalize_run')),
    entry_id TEXT NOT NULL,
    base_seq INTEGER NOT NULL,
    base_offset INTEGER NOT NULL CHECK (base_offset >= 0),
    entry_hash TEXT NOT NULL CHECK (length(entry_hash) = 64),
    entry_bytes INTEGER NOT NULL CHECK (entry_bytes > 0),
    state TEXT NOT NULL CHECK (state IN ('prepared', 'appended', 'committed', 'aborted')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX log_intents_entry_unique ON log_intents(thread_id, entry_id);
CREATE INDEX log_intents_open_idx ON log_intents(thread_id, created_at) WHERE state IN ('prepared', 'appended');

CREATE TABLE effect_attempts (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(id),
    thread_id TEXT NOT NULL REFERENCES threads(id),
    kind TEXT NOT NULL CHECK (kind IN ('model', 'worker', 'approval', 'delegation', 'delivery', 'tool', 'internal')),
    idempotency_key TEXT NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 256),
    target_key TEXT,
    payload_hash TEXT NOT NULL CHECK (length(payload_hash) = 64),
    status TEXT NOT NULL CHECK (status IN ('prepared', 'dispatched', 'succeeded', 'failed', 'cancelled', 'unknown')),
    attempt_no INTEGER NOT NULL DEFAULT 1 CHECK (attempt_no >= 1),
    fence_epoch INTEGER NOT NULL DEFAULT 0 CHECK (fence_epoch >= 0),
    result_hash TEXT,
    error_code TEXT CHECK (error_code IS NULL OR length(error_code) <= 1024),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    dispatched_at INTEGER,
    finished_at INTEGER
);
CREATE UNIQUE INDEX effect_attempts_idempotency_unique ON effect_attempts(kind, idempotency_key);
CREATE INDEX effect_attempts_run_idx ON effect_attempts(run_id, created_at);
CREATE INDEX effect_attempts_inflight_idx ON effect_attempts(status) WHERE status IN ('prepared', 'dispatched');

CREATE TABLE agent_deliveries (
    delivery_id TEXT PRIMARY KEY,
    sender_agent_id TEXT NOT NULL REFERENCES agents(id),
    idempotency_key TEXT NOT NULL,
    source_run_id TEXT NOT NULL REFERENCES runs(id),
    source_tool_call_id TEXT NOT NULL,
    target_agent_id TEXT NOT NULL REFERENCES agents(id),
    target_thread_id TEXT NOT NULL REFERENCES threads(id),
    payload_hash TEXT NOT NULL CHECK (length(payload_hash) = 64),
    sender_entry_id TEXT,
    target_entry_id TEXT,
    target_seq INTEGER,
    target_run_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('accepted', 'run_bound', 'delivered', 'duplicate', 'rejected')),
    rejection_code TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE(sender_agent_id, idempotency_key)
);

CREATE TABLE approvals (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(id),
    tool_call_id TEXT NOT NULL CHECK (length(tool_call_id) BETWEEN 1 AND 256),
    tool_name TEXT NOT NULL CHECK (length(tool_name) BETWEEN 1 AND 256),
    worker_id TEXT,
    working_dir TEXT,
    payload_hash TEXT NOT NULL CHECK (length(payload_hash) = 64),
    policy_version TEXT NOT NULL CHECK (length(policy_version) BETWEEN 1 AND 128),
    status TEXT NOT NULL CHECK (status IN ('pending', 'approved', 'denied', 'expired', 'cancelled')),
    requested_at INTEGER NOT NULL,
    expires_at INTEGER,
    decided_at INTEGER,
    decided_by TEXT CHECK (decided_by IS NULL OR length(decided_by) <= 128),
    UNIQUE(run_id, tool_call_id)
);
CREATE INDEX approvals_pending_deadline_idx ON approvals(expires_at) WHERE status = 'pending';
CREATE INDEX approvals_run_idx ON approvals(run_id, requested_at);

CREATE TABLE budget_reservations (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(id),
    attempt_id TEXT REFERENCES effect_attempts(id),
    category TEXT NOT NULL DEFAULT 'model',
    pricing_version TEXT NOT NULL,
    reserved_micros INTEGER NOT NULL CHECK (reserved_micros >= 0),
    settled_micros INTEGER CHECK (settled_micros IS NULL OR settled_micros >= 0),
    state TEXT NOT NULL CHECK (state IN ('reserved', 'settled', 'released')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX budget_reservations_open_idx ON budget_reservations(run_id) WHERE state = 'reserved';
