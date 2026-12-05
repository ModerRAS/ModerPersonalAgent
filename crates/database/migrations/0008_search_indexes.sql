-- FTS5 是派生索引。使用表自身的 INTEGER rowid，不把 UUID 当作 rowid。
-- trigram 才能检索中文；unicode61 不会做中文分词。

CREATE VIRTUAL TABLE messages_fts USING fts5(
    content,
    content = 'messages',
    content_rowid = 'rowid',
    tokenize = 'trigram case_sensitive 0'
);

CREATE TRIGGER messages_fts_ai AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts (rowid, content) VALUES (new.rowid, new.content);
END;

CREATE TRIGGER messages_fts_ad AFTER DELETE ON messages BEGIN
    INSERT INTO messages_fts (messages_fts, rowid, content) VALUES ('delete', old.rowid, old.content);
END;

CREATE TRIGGER messages_fts_au AFTER UPDATE OF content ON messages BEGIN
    INSERT INTO messages_fts (messages_fts, rowid, content) VALUES ('delete', old.rowid, old.content);
    INSERT INTO messages_fts (rowid, content) VALUES (new.rowid, new.content);
END;

CREATE VIRTUAL TABLE memory_versions_fts USING fts5(
    content,
    content = 'memory_versions',
    content_rowid = 'rowid',
    tokenize = 'trigram case_sensitive 0'
);

CREATE TRIGGER memory_versions_fts_ai AFTER INSERT ON memory_versions BEGIN
    INSERT INTO memory_versions_fts (rowid, content) VALUES (new.rowid, new.content);
END;

CREATE TRIGGER memory_versions_fts_ad AFTER DELETE ON memory_versions BEGIN
    INSERT INTO memory_versions_fts (memory_versions_fts, rowid, content) VALUES ('delete', old.rowid, old.content);
END;
