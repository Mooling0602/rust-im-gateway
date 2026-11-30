-- 数据库身份：凭据临时文件携带它，收尾时用于证明文件属于本库的未完成初始化。
CREATE TABLE db_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
INSERT INTO db_meta (key, value) VALUES ('db_uuid', lower(hex(randomblob(16))));
