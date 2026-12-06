-- 产物共享用已有的 artifact_links。同一归属只保留一条，避免重复共享变成第二份文件。
CREATE UNIQUE INDEX artifact_links_owner_uidx
    ON artifact_links (artifact_id, owner_type, owner_id, relation_type);

-- 只保存环境变量名。没有密钥列，更新会把名字改成别的引用，因此拒绝更新。
CREATE TABLE secret_refs (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    purpose TEXT NOT NULL CHECK (purpose IN (
        'model', 'webhook', 'http', 'operator', 'master', 'other'
    )),
    created_at INTEGER NOT NULL,
    CHECK (length(name) > 0 AND length(name) <= 128)
);

CREATE TRIGGER secret_refs_no_update
BEFORE UPDATE ON secret_refs
BEGIN
    SELECT RAISE(ABORT, 'secret_refs are append-only references');
END;
