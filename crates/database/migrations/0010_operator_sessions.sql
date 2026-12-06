-- 登录会话只保存令牌哈希。密码留在环境变量里，不进数据库。

CREATE TABLE operator_sessions (
    id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    csrf_hash TEXT NOT NULL,
    operator_name TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    revoked_at INTEGER
);

CREATE INDEX operator_sessions_expires_idx ON operator_sessions (expires_at);
