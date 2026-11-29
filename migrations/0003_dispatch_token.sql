-- 每次领取生成唯一标识；旧领取的回执不能命中重开后的任务。
ALTER TABLE outbound_jobs ADD COLUMN dispatch_token TEXT NOT NULL DEFAULT '';
