-- Agent 定义、不可变版本、当前版本指针、对话容器。
-- model_profiles 放在本迁移中，是为了让 agent_versions 能建立真正的外键。

CREATE TABLE model_profiles (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    provider TEXT NOT NULL,
    endpoint TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL,
    secret_ref TEXT NOT NULL DEFAULT '',
    parameters_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(parameters_json)),
    capabilities_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(capabilities_json)),
    timeout_ms INTEGER NOT NULL CHECK (timeout_ms > 0),
    max_context_tokens INTEGER NOT NULL CHECK (max_context_tokens > 0),
    status TEXT NOT NULL CHECK (status IN ('active', 'disabled')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE agents (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    agent_type TEXT NOT NULL CHECK (agent_type IN ('router', 'specialist', 'temporary')),
    status TEXT NOT NULL CHECK (status IN ('active', 'disabled', 'archived')),
    is_system INTEGER NOT NULL DEFAULT 0 CHECK (is_system IN (0, 1)),
    is_temporary INTEGER NOT NULL DEFAULT 0 CHECK (is_temporary IN (0, 1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    archived_at INTEGER,
    CHECK (status != 'archived' OR archived_at IS NOT NULL)
);

CREATE TABLE agent_versions (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    system_prompt TEXT NOT NULL,
    default_model_profile_id TEXT,
    tool_permissions_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(tool_permissions_json)),
    skill_bindings_json TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(skill_bindings_json)),
    runtime_config_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(runtime_config_json)),
    budget_config_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(budget_config_json)),
    created_at INTEGER NOT NULL,
    created_by TEXT NOT NULL,
    UNIQUE (agent_id, version),
    UNIQUE (agent_id, id),
    FOREIGN KEY (agent_id) REFERENCES agents (id),
    FOREIGN KEY (default_model_profile_id) REFERENCES model_profiles (id)
);

CREATE TRIGGER agent_versions_no_update
BEFORE UPDATE ON agent_versions
BEGIN
    SELECT RAISE(ABORT, 'agent_versions are immutable');
END;

CREATE TRIGGER agent_versions_no_delete
BEFORE DELETE ON agent_versions
BEGIN
    SELECT RAISE(ABORT, 'agent_versions are immutable');
END;

CREATE TABLE agent_active_versions (
    agent_id TEXT PRIMARY KEY,
    version_id TEXT NOT NULL,
    FOREIGN KEY (agent_id) REFERENCES agents (id),
    FOREIGN KEY (agent_id, version_id) REFERENCES agent_versions (agent_id, id)
);

CREATE TABLE threads (
    id TEXT PRIMARY KEY,
    owner_agent_id TEXT NOT NULL,
    user_id TEXT,
    title TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (status IN ('active', 'archived')),
    visibility TEXT NOT NULL DEFAULT 'private' CHECK (visibility IN ('private', 'shared')),
    metadata_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(metadata_json)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    archived_at INTEGER,
    UNIQUE (id, owner_agent_id),
    FOREIGN KEY (owner_agent_id) REFERENCES agents (id),
    CHECK (status != 'archived' OR archived_at IS NOT NULL)
);

CREATE INDEX threads_owner_idx ON threads (owner_agent_id, updated_at DESC);
