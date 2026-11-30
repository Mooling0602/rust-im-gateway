-- 旧版本没有发送起点记录：升级时已存在的在途任务一律按"结果未知"回填，
-- 避免把可能已经发给上游的任务当成未发送而自动重发。
UPDATE outbound_jobs SET send_started_at = 1 WHERE state = 'DISPATCHED';
