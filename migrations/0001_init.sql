-- v0.1 新基线：网关进程内持有上游通道，不保存账号、租户与节点。
-- 时间统一用 Unix 毫秒整数；payload 只存密文。
-- 出口任务是短期投递状态，过期或投递结束后删除。

CREATE TABLE IF NOT EXISTS client_tokens (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL,
    last_used_at INTEGER,
    revoked_at INTEGER
);

CREATE TABLE IF NOT EXISTS outbound_jobs (
    id TEXT PRIMARY KEY,
    client_token_id TEXT NOT NULL,
    platform TEXT NOT NULL,
    account TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    target TEXT NOT NULL,
    payload_nonce BLOB NOT NULL,
    payload_ciphertext BLOB NOT NULL,
    state TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    UNIQUE (client_token_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_outbound_jobs_due ON outbound_jobs (state, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_outbound_jobs_client ON outbound_jobs (client_token_id, created_at DESC);

CREATE TABLE IF NOT EXISTS admin_sessions (
    id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    admin_user TEXT NOT NULL,
    csrf_token TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_log (
    id TEXT PRIMARY KEY,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT,
    detail TEXT,
    created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_log_created ON audit_log (created_at DESC);
