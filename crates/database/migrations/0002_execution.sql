-- 任务、执行、消息、模型请求和工具调用。
-- task_steps.agent_run_id 与 agent_runs 互相引用。SQLite 不能在建表时形成环状外键，
-- 因此只在 agent_runs 上约束“步骤必须属于同一个任务”。反向指针由应用层维护。

CREATE TABLE tasks (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'waiting', 'succeeded', 'failed', 'cancelled', 'unknown')),
    priority INTEGER NOT NULL DEFAULT 0,
    failure_policy TEXT NOT NULL DEFAULT 'fail_fast' CHECK (failure_policy IN ('fail_fast', 'continue_on_error', 'retry_then_fail', 'manual_recovery')),
    created_by_agent_id TEXT,
    assigned_agent_id TEXT,
    parent_task_id TEXT,
    idempotency_key TEXT,
    input_json TEXT CHECK (input_json IS NULL OR json_valid(input_json)),
    result_json TEXT CHECK (result_json IS NULL OR json_valid(result_json)),
    error_json TEXT CHECK (error_json IS NULL OR json_valid(error_json)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    FOREIGN KEY (created_by_agent_id) REFERENCES agents (id),
    FOREIGN KEY (assigned_agent_id) REFERENCES agents (id),
    FOREIGN KEY (parent_task_id) REFERENCES tasks (id)
);

CREATE UNIQUE INDEX tasks_idempotency_uidx
    ON tasks (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX tasks_status_idx ON tasks (status, updated_at);

CREATE TABLE task_steps (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    step_index INTEGER NOT NULL,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (status IN ('pending', 'ready', 'running', 'waiting', 'succeeded', 'failed', 'cancelled', 'unknown', 'skipped')),
    assigned_agent_id TEXT,
    agent_run_id TEXT,
    input_json TEXT CHECK (input_json IS NULL OR json_valid(input_json)),
    result_json TEXT CHECK (result_json IS NULL OR json_valid(result_json)),
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    max_retries INTEGER NOT NULL DEFAULT 0 CHECK (max_retries >= 0),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    UNIQUE (task_id, id),
    UNIQUE (task_id, step_index),
    FOREIGN KEY (task_id) REFERENCES tasks (id),
    FOREIGN KEY (assigned_agent_id) REFERENCES agents (id)
);

CREATE TABLE task_step_dependencies (
    task_step_id TEXT NOT NULL,
    depends_on_step_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    PRIMARY KEY (task_step_id, depends_on_step_id),
    CHECK (task_step_id <> depends_on_step_id),
    FOREIGN KEY (task_id, task_step_id) REFERENCES task_steps (task_id, id),
    FOREIGN KEY (task_id, depends_on_step_id) REFERENCES task_steps (task_id, id)
);

CREATE TABLE agent_runs (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL,
    agent_version_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    task_id TEXT,
    task_step_id TEXT,
    parent_run_id TEXT,
    fork_type TEXT NOT NULL DEFAULT 'normal' CHECK (fork_type IN ('normal', 'reflection', 'review', 'delegation')),
    trigger_type TEXT NOT NULL CHECK (trigger_type IN ('user', 'agent', 'schedule', 'event', 'reflection', 'system')),
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'waiting', 'succeeded', 'failed', 'cancelled', 'unknown')),
    wait_reason TEXT CHECK (wait_reason IS NULL OR wait_reason IN ('model', 'tool', 'approval', 'event', 'worker')),
    input_json TEXT CHECK (input_json IS NULL OR json_valid(input_json)),
    result_json TEXT CHECK (result_json IS NULL OR json_valid(result_json)),
    error_json TEXT CHECK (error_json IS NULL OR json_valid(error_json)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    execution_revision INTEGER NOT NULL DEFAULT 0 CHECK (execution_revision >= 0),
    UNIQUE (id, agent_id, thread_id),
    FOREIGN KEY (agent_id, agent_version_id) REFERENCES agent_versions (agent_id, id),
    FOREIGN KEY (thread_id, agent_id) REFERENCES threads (id, owner_agent_id),
    FOREIGN KEY (parent_run_id) REFERENCES agent_runs (id),
    FOREIGN KEY (task_id) REFERENCES tasks (id),
    FOREIGN KEY (task_id, task_step_id) REFERENCES task_steps (task_id, id) DEFERRABLE INITIALLY DEFERRED
);

CREATE INDEX agent_runs_status_idx ON agent_runs (status, updated_at);
CREATE INDEX agent_runs_thread_idx ON agent_runs (thread_id, created_at);
CREATE INDEX agent_runs_agent_idx ON agent_runs (agent_id, status);

CREATE TABLE messages (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    agent_run_id TEXT,
    sequence INTEGER NOT NULL CHECK (sequence >= 1),
    role TEXT NOT NULL CHECK (role IN ('system', 'user', 'assistant', 'tool')),
    message_type TEXT NOT NULL CHECK (message_type IN (
        'user', 'assistant', 'system', 'tool_call', 'tool_result',
        'agent_message', 'context_injection', 'event', 'approval', 'reflection'
    )),
    content TEXT NOT NULL,
    content_json TEXT CHECK (content_json IS NULL OR json_valid(content_json)),
    source_type TEXT NOT NULL,
    source_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('complete', 'streaming', 'failed')),
    created_at INTEGER NOT NULL,
    completed_at INTEGER,
    UNIQUE (thread_id, sequence),
    FOREIGN KEY (thread_id, agent_id) REFERENCES threads (id, owner_agent_id),
    FOREIGN KEY (agent_run_id, agent_id, thread_id) REFERENCES agent_runs (id, agent_id, thread_id)
);

CREATE INDEX messages_run_idx ON messages (agent_run_id);

CREATE TRIGGER messages_immutable_content
BEFORE UPDATE OF content, content_json, role, message_type, sequence, thread_id, agent_id ON messages
WHEN OLD.status = 'complete'
BEGIN
    SELECT RAISE(ABORT, 'completed messages are immutable');
END;

CREATE TABLE message_parts (
    id TEXT PRIMARY KEY,
    message_id TEXT NOT NULL,
    part_index INTEGER NOT NULL CHECK (part_index >= 0),
    part_type TEXT NOT NULL,
    text_content TEXT,
    artifact_id TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(metadata_json)),
    UNIQUE (message_id, part_index),
    FOREIGN KEY (message_id) REFERENCES messages (id)
);

CREATE TABLE context_snapshots (
    id TEXT PRIMARY KEY,
    agent_run_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision >= 1),
    builder_version TEXT NOT NULL,
    prompt_hash TEXT NOT NULL,
    context_manifest_json TEXT NOT NULL CHECK (json_valid(context_manifest_json)),
    rendered_context_artifact_id TEXT,
    model_parameters_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(model_parameters_json)),
    token_count INTEGER NOT NULL CHECK (token_count >= 0),
    content_hash TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE (agent_run_id, revision),
    UNIQUE (agent_run_id, id),
    FOREIGN KEY (agent_run_id) REFERENCES agent_runs (id)
);

CREATE TABLE model_requests (
    id TEXT PRIMARY KEY,
    agent_run_id TEXT NOT NULL,
    context_snapshot_id TEXT NOT NULL,
    logical_call_id TEXT NOT NULL,
    attempt_number INTEGER NOT NULL CHECK (attempt_number >= 1),
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    provider_request_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('pending', 'started', 'succeeded', 'failed', 'unknown')),
    request_manifest_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(request_manifest_json)),
    response_metadata_json TEXT CHECK (response_metadata_json IS NULL OR json_valid(response_metadata_json)),
    input_tokens INTEGER NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    output_tokens INTEGER NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    cached_tokens INTEGER NOT NULL DEFAULT 0 CHECK (cached_tokens >= 0),
    reasoning_tokens INTEGER NOT NULL DEFAULT 0 CHECK (reasoning_tokens >= 0),
    cost_microunits INTEGER NOT NULL DEFAULT 0,
    currency TEXT NOT NULL DEFAULT 'USD',
    latency_ms INTEGER,
    error_json TEXT CHECK (error_json IS NULL OR json_valid(error_json)),
    created_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    UNIQUE (logical_call_id, attempt_number),
    UNIQUE (id, agent_run_id),
    FOREIGN KEY (agent_run_id) REFERENCES agent_runs (id),
    FOREIGN KEY (agent_run_id, context_snapshot_id) REFERENCES context_snapshots (agent_run_id, id)
);

CREATE INDEX model_requests_run_idx ON model_requests (agent_run_id, attempt_number);

CREATE TABLE tool_definitions (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    execution_location TEXT NOT NULL CHECK (execution_location IN ('cloud', 'worker', 'external')),
    description TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE tool_versions (
    id TEXT PRIMARY KEY,
    tool_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    input_schema_json TEXT NOT NULL CHECK (json_valid(input_schema_json)),
    output_schema_json TEXT NOT NULL CHECK (json_valid(output_schema_json)),
    permission_policy TEXT NOT NULL CHECK (permission_policy IN ('auto', 'approval', 'deny')),
    timeout_ms INTEGER NOT NULL CHECK (timeout_ms > 0),
    idempotency TEXT NOT NULL CHECK (idempotency IN ('idempotent', 'non_idempotent', 'unknown')),
    created_at INTEGER NOT NULL,
    UNIQUE (tool_id, version),
    UNIQUE (tool_id, id),
    FOREIGN KEY (tool_id) REFERENCES tool_definitions (id)
);

CREATE TRIGGER tool_versions_no_update
BEFORE UPDATE ON tool_versions
BEGIN
    SELECT RAISE(ABORT, 'tool_versions are immutable');
END;

CREATE TABLE tool_calls (
    id TEXT PRIMARY KEY,
    model_request_id TEXT NOT NULL,
    agent_run_id TEXT NOT NULL,
    task_step_id TEXT,
    call_index INTEGER NOT NULL CHECK (call_index >= 0),
    provider_call_id TEXT,
    tool_name TEXT NOT NULL,
    tool_version INTEGER,
    execution_location TEXT NOT NULL CHECK (execution_location IN ('cloud', 'worker', 'external')),
    status TEXT NOT NULL CHECK (status IN (
        'pending', 'running', 'succeeded', 'failed', 'cancelled', 'unknown', 'awaiting_approval'
    )),
    arguments_json TEXT NOT NULL CHECK (json_valid(arguments_json)),
    result_json TEXT CHECK (result_json IS NULL OR json_valid(result_json)),
    idempotency_key TEXT,
    created_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    error_json TEXT CHECK (error_json IS NULL OR json_valid(error_json)),
    UNIQUE (model_request_id, call_index),
    FOREIGN KEY (model_request_id, agent_run_id) REFERENCES model_requests (id, agent_run_id),
    FOREIGN KEY (task_step_id) REFERENCES task_steps (id)
);

CREATE UNIQUE INDEX tool_calls_idempotency_uidx
    ON tool_calls (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX tool_calls_run_idx ON tool_calls (agent_run_id, created_at);
