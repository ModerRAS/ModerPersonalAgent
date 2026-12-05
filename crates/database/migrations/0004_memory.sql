-- 记忆归属只有 user 或 agent。共享通过 memory_grants 显式授权，不因为协作自动共享。

CREATE TABLE memories (
    id TEXT PRIMARY KEY,
    owner_type TEXT NOT NULL CHECK (owner_type IN ('user', 'agent')),
    owner_id TEXT NOT NULL,
    category TEXT NOT NULL,
    title TEXT NOT NULL,
    current_version INTEGER NOT NULL DEFAULT 0 CHECK (current_version >= 0),
    importance INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('active', 'archived', 'tombstone')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX memories_owner_idx ON memories (owner_type, owner_id, status);

CREATE TABLE memory_versions (
    id TEXT PRIMARY KEY,
    memory_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    content TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    source_type TEXT NOT NULL,
    source_ref TEXT,
    confidence REAL,
    metadata_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(metadata_json)),
    created_at INTEGER NOT NULL,
    UNIQUE (memory_id, version),
    FOREIGN KEY (memory_id) REFERENCES memories (id)
);

CREATE TRIGGER memory_versions_no_update
BEFORE UPDATE ON memory_versions
BEGIN
    SELECT RAISE(ABORT, 'memory_versions are immutable');
END;

CREATE TRIGGER memory_versions_no_delete
BEFORE DELETE ON memory_versions
BEGIN
    SELECT RAISE(ABORT, 'memory_versions are immutable');
END;

CREATE TABLE memory_grants (
    id TEXT PRIMARY KEY,
    memory_id TEXT NOT NULL,
    grantee_type TEXT NOT NULL CHECK (grantee_type IN ('agent', 'user')),
    grantee_id TEXT NOT NULL,
    permission TEXT NOT NULL CHECK (permission IN ('read', 'write')),
    created_at INTEGER NOT NULL,
    UNIQUE (memory_id, grantee_type, grantee_id, permission),
    FOREIGN KEY (memory_id) REFERENCES memories (id)
);
