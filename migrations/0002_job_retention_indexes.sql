-- 终态任务 GC 与 per-token inflight 计数索引。
CREATE INDEX IF NOT EXISTS idx_outbound_jobs_terminal_cleanup
    ON outbound_jobs (state, updated_at);

CREATE INDEX IF NOT EXISTS idx_outbound_jobs_client_state
    ON outbound_jobs (client_token_id, state);
