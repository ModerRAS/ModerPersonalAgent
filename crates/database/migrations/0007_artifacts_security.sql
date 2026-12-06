CREATE TABLE artifacts (
    id TEXT PRIMARY KEY,
    artifact_type TEXT NOT NULL,
    filename TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    storage_path TEXT NOT NULL,
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    content_hash TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(metadata_json)),
    status TEXT NOT NULL CHECK (status IN ('ready', 'pending', 'missing', 'deleted')),
    created_at INTEGER NOT NULL
);

CREATE INDEX artifacts_hash_idx ON artifacts (content_hash);

CREATE TABLE artifact_links (
    id TEXT PRIMARY KEY,
    artifact_id TEXT NOT NULL,
    owner_type TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    relation_type TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    FOREIGN KEY (artifact_id) REFERENCES artifacts (id)
);

CREATE INDEX artifact_links_owner_idx ON artifact_links (owner_type, owner_id);

CREATE TABLE approvals (
    id TEXT PRIMARY KEY,
    requested_by_agent_id TEXT,
    agent_run_id TEXT,
    action_type TEXT NOT NULL,
    action_description TEXT NOT NULL,
    request_json TEXT NOT NULL CHECK (json_valid(request_json)),
    payload_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'approved', 'rejected', 'expired', 'cancelled')),
    decided_by TEXT,
    decision_reason TEXT,
    created_at INTEGER NOT NULL,
    expires_at INTEGER,
    decided_at INTEGER,
    consumed_at INTEGER,
    FOREIGN KEY (requested_by_agent_id) REFERENCES agents (id),
    FOREIGN KEY (agent_run_id) REFERENCES agent_runs (id)
);

CREATE INDEX approvals_status_idx ON approvals (status, created_at);

CREATE TABLE audit_logs (
    id TEXT PRIMARY KEY,
    actor_type TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    action TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    details_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(details_json)),
    created_at INTEGER NOT NULL
);

CREATE INDEX audit_logs_resource_idx ON audit_logs (resource_type, resource_id, created_at);

CREATE TRIGGER audit_logs_no_update
BEFORE UPDATE ON audit_logs
BEGIN
    SELECT RAISE(ABORT, 'audit_logs are append-only');
END;

CREATE TRIGGER audit_logs_no_delete
BEFORE DELETE ON audit_logs
BEGIN
    SELECT RAISE(ABORT, 'audit_logs are append-only');
END;

CREATE TABLE outbox (
    id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    payload_json TEXT NOT NULL CHECK (json_valid(payload_json)),
    status TEXT NOT NULL CHECK (status IN ('pending', 'leased', 'delivered', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    available_at INTEGER NOT NULL,
    lease_until INTEGER,
    created_at INTEGER NOT NULL,
    delivered_at INTEGER,
    last_error TEXT
);

CREATE INDEX outbox_pending_idx ON outbox (status, available_at);

CREATE TABLE usage_ledger (
    id TEXT PRIMARY KEY,
    agent_id TEXT,
    agent_run_id TEXT,
    model_request_id TEXT,
    usage_type TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit TEXT NOT NULL,
    cost_microunits INTEGER NOT NULL DEFAULT 0,
    currency TEXT NOT NULL DEFAULT 'USD',
    created_at INTEGER NOT NULL,
    FOREIGN KEY (agent_id) REFERENCES agents (id),
    FOREIGN KEY (agent_run_id) REFERENCES agent_runs (id),
    FOREIGN KEY (model_request_id) REFERENCES model_requests (id)
);

CREATE INDEX usage_ledger_agent_time_idx ON usage_ledger (agent_id, created_at);
CREATE INDEX usage_ledger_created_idx ON usage_ledger (created_at);
