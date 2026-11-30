-- 记录发送是否已交给上游：停机排空超时后，确定未发送的任务重启时可以直接回队。
ALTER TABLE outbound_jobs ADD COLUMN send_started_at INTEGER NOT NULL DEFAULT 0;
