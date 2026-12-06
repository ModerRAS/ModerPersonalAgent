CREATE TABLE run_state_transitions (
    id TEXT PRIMARY KEY,
    agent_run_id TEXT NOT NULL,
    from_status TEXT,
    to_status TEXT NOT NULL,
    reason TEXT,
    created_at INTEGER NOT NULL,
    FOREIGN KEY (agent_run_id) REFERENCES agent_runs (id)
);

CREATE INDEX run_state_transitions_run_idx ON run_state_transitions (agent_run_id, created_at);

CREATE TABLE agent_messages (
    id TEXT PRIMARY KEY,
    sender_agent_id TEXT NOT NULL,
    receiver_agent_id TEXT NOT NULL,
    sender_run_id TEXT,
    receiver_run_id TEXT,
    message_type TEXT NOT NULL CHECK (message_type IN (
        'message', 'request', 'delegation', 'notification', 'approval_request', 'artifact_share', 'reply'
    )),
    subject TEXT NOT NULL DEFAULT '',
    content TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(payload_json)),
    correlation_id TEXT,
    reply_to_message_id TEXT,
    idempotency_key TEXT,
    status TEXT NOT NULL CHECK (status IN ('pending', 'delivered', 'read', 'failed')),
    created_at INTEGER NOT NULL,
    delivered_at INTEGER,
    read_at INTEGER,
    FOREIGN KEY (sender_agent_id) REFERENCES agents (id),
    FOREIGN KEY (receiver_agent_id) REFERENCES agents (id),
    FOREIGN KEY (sender_run_id) REFERENCES agent_runs (id),
    FOREIGN KEY (receiver_run_id) REFERENCES agent_runs (id),
    FOREIGN KEY (reply_to_message_id) REFERENCES agent_messages (id)
);

CREATE UNIQUE INDEX agent_messages_idempotency_uidx
    ON agent_messages (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX agent_messages_receiver_idx ON agent_messages (receiver_agent_id, created_at);

CREATE TABLE reflections (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    parent_run_id TEXT NOT NULL,
    base_revision INTEGER NOT NULL,
    base_context_snapshot_id TEXT NOT NULL,
    reflection_type TEXT NOT NULL CHECK (reflection_type IN ('planning', 'continuous', 'final', 'memory')),
    findings_json TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(findings_json)),
    suggested_actions_json TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(suggested_actions_json)),
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'stale', 'cancelled')),
    decision TEXT CHECK (decision IS NULL OR decision IN ('accept', 'reject', 'defer', 'request_more')),
    reviewed_at INTEGER,
    created_at INTEGER NOT NULL,
    FOREIGN KEY (run_id) REFERENCES agent_runs (id),
    FOREIGN KEY (parent_run_id) REFERENCES agent_runs (id),
    FOREIGN KEY (base_context_snapshot_id) REFERENCES context_snapshots (id)
);

CREATE INDEX reflections_parent_idx ON reflections (parent_run_id, created_at);
