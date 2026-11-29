# ADR 0006：出口任务保留窗口与幂等语义

- 状态：已接受
- 日期：2026-11-30
- 相关：ADR 0003、协议 v1alpha4

## 背景

出口任务只是短期投递状态，不是聊天历史或审计存储。旧实现没有删除 `outbound_jobs` 的路径，`SENT`/`FAILED`/`EXPIRED` 会永久堆积；同时幂等键在任务进入终态后仍永久占用，客户端无法用同一个 key 重试失败任务。

## 决策

- 新增 `gateway.terminal_retention_secs`，默认 300 秒。任务进入 `SENT`/`FAILED`/`EXPIRED` 后从终态时间开始保留该窗口，由 dispatcher 定期删除整行；保留窗口与 `job_ttl_secs` 解耦，TTL 只限制任务在 `QUEUED`/`DISPATCHED` 的等待时间。
- 进入终态时清空 `payload_nonce` 与 `payload_ciphertext`，不再保留消息密文；`target` 作为调度和短期 WebUI 展示所需的路由元数据保留到整行删除。
- 同一 client token 的幂等键命中 `QUEUED`/`DISPATCHED`/`SENT` 时返回已有任务；命中 `FAILED`/`EXPIRED` 时复用同一 `job_id` 原地重开为 `QUEUED`，以本次请求的 payload、路由和 TTL 覆盖旧值，`attempts` 归零。任务行被 GC 删除后，同一个 key 才会创建新任务。
- 每次领取写入不复用的 `dispatch_token`；worker 回执、入队失败恢复、超时重试和失败更新都按该 token 守卫，旧领取不能覆盖重开后的任务。worker 调用上游前和过期扫描的最终更新都会复核领取身份与 `expires_at`。
- 协议升级为 v1alpha4，明确终态保留窗口、幂等重开、`request.too_many_inflight`、WebSocket 心跳/帧上限和 `session.resync`。

## 后果

- 数据库占用有上界；`message.status` 只在终态保留窗口内可用，窗口后返回 `job.not_found`。
- 幂等保证是有界窗口，不是永久保证；GC 之后重试可能造成重复发送，协议仍按 at-least-once 描述。
- 失败/过期任务重开复用 `job_id`，不新增幂等表，也不需要部分唯一索引；事件订阅者会看到同一 `job_id` 的 `QUEUED` 事件。
- `target` 明文是刻意的路由字段，真正的消息内容只以密文短暂存在。
