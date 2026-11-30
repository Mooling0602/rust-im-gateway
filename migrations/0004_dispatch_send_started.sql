-- 记录发送是否已交给上游：0 表示未发送，>0 表示结果未知。
-- 旧版本没有这个记录：升级时已存在的在途任务一律按"结果未知"回填，
-- 避免把可能已经发给上游的任务当成未发送而自动重发。
ALTER TABLE outbound_jobs ADD COLUMN send_started_at INTEGER NOT NULL DEFAULT 0;
UPDATE outbound_jobs SET send_started_at = 1 WHERE state = 'DISPATCHED';
