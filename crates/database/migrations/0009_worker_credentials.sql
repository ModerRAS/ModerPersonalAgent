-- 配对码和长期凭据只保存哈希。workers 表继续不放明文。

CREATE TABLE worker_pairing_codes (
    id TEXT PRIMARY KEY,
    code_hash TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    consumed_at INTEGER,
    worker_id TEXT,
    created_at INTEGER NOT NULL,
    FOREIGN KEY (worker_id) REFERENCES workers (id)
);

CREATE TABLE worker_credentials (
    id TEXT PRIMARY KEY,
    worker_id TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK (status IN ('active', 'revoked')),
    created_at INTEGER NOT NULL,
    revoked_at INTEGER,
    FOREIGN KEY (worker_id) REFERENCES workers (id)
);

CREATE INDEX worker_credentials_worker_idx ON worker_credentials (worker_id, status);
