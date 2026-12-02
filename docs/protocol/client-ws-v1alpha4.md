# 客户端 WebSocket 协议 v1alpha4

- 状态：历史版本，已被 v1alpha5 取代
- 日期：2026-11-30
- 子协议：`im-gateway.client.v1alpha4`
- 传输：`ws://`（开发）或 `wss://`（生产）
- 编码：UTF-8 JSON 文本帧

本协议是公开的、语言无关的客户端契约。网关不提供官方客户端、SDK 或账号管理页面；任何语言的客户端都可以按本规范接入。

## 1. 连接与鉴权

端点：`GET /v1/connect`

请求头：

```http
Authorization: Bearer <client_token>
```

`client_token` 只用于客户端鉴权，不关联租户，也不决定使用哪个上游账号。网关首次启动时会生成一次性 bootstrap token，写成数据目录下 0600 的 `bootstrap-client-token` 文件，日志只记录路径；生产环境应通过配置或数据库自行管理 token。

成功升级后，网关立即发送：

```json
{
  "type": "hello_ok",
  "payload": {
    "session_id": "019...",
    "protocol": "im-gateway.client.v1alpha4",
    "server_time": 1790000000000,
    "heartbeat_interval_ms": 15000,
    "max_inflight": 16,
    "last_event_seq": 0
  }
}
```

鉴权失败返回 HTTP `401`，不会升级 WebSocket。

## 2. 帧格式

单帧和单条消息的原始字节上限都是 512 KiB；`content.text` 解码后仍不得超过 64 KiB。网关读取硬上限为 2 MiB：512 KiB 到 2 MiB 的超限帧会完整读入后以 WebSocket `1009` 关闭；超过 2 MiB 时网关会尽力发送 `1009`，但底层可能直接以连接重置结束，客户端应以连接关闭为准。超过文本上限时返回 `request.too_large`。二进制帧不使用。

请求：

```json
{
  "id": "019...",
  "type": "request",
  "method": "message.send",
  "params": {}
}
```

成功结果：

```json
{
  "id": "019...",
  "type": "result",
  "ok": true,
  "result": {}
}
```

失败结果：

```json
{
  "id": "019...",
  "type": "result",
  "ok": false,
  "error": {
    "code": "request.invalid",
    "message": "..."
  }
}
```

网关主动事件：

```json
{
  "type": "event",
  "seq": 1,
  "event": "job.updated",
  "payload": {},
  "ts": 1790000000000
}
```

`seq` 是当前连接内的事件序号；本版本不提供事件重放，重连后以 `message.status` 查询任务最终状态。

## 3. message.send

发送一条文本消息到指定上游通道。

```json
{
  "id": "019...",
  "type": "request",
  "method": "message.send",
  "params": {
    "platform": "mock",
    "account": "mock-a",
    "target": "chat-1",
    "content": { "text": "hello" },
    "idempotency_key": "order-123-notify-1",
    "ttl_secs": 3600
  }
}
```

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `platform` | 是 | 平台标识，1–32 位小写字母、数字、`_` 或 `-` |
| `account` | 是 | 平台内账号标识，1–128 个字符，不允许空白和控制字符；与网关配置精确匹配 |
| `target` | 是 | 平台内的会话或用户标识，最长 512 字符 |
| `content.text` | 是 | 文本内容，最大 64 KiB |
| `idempotency_key` | 是 | 1–256 个字符；在同一 client token 内唯一 |
| `ttl_secs` | 否 | 任务在 `QUEUED`/`DISPATCHED` 状态的最长等待时间；默认取服务端 `gateway.job_ttl_secs`，不超过服务端上限 |

成功：

```json
{
  "id": "019...",
  "type": "result",
  "ok": true,
  "result": {
    "job_id": "019...",
    "state": "QUEUED",
    "accepted_at": 1790000000000
  }
}
```

`platform`/`account` 是网关配置中的路由键，不是账号数据库：

- 未配置的路由返回 `route.not_found`。
- 已配置但被禁用的路由返回 `route.unavailable`。
- 已配置但暂时离线时仍返回 `QUEUED`；网关在 TTL 内等待通道恢复，超过 TTL 变为 `EXPIRED`。

相同 client token 和相同 `idempotency_key` 的行为：

- 已有任务处于 `QUEUED`/`DISPATCHED`/`SENT` 时返回原 `job_id` 和当前状态，不会重复入队。
- 已有任务处于 `FAILED`/`EXPIRED` 时用同一 `job_id` 重开为 `QUEUED`，payload、路由和 TTL 以本次请求为准，`attempts` 归零。
- 任务行被 GC 删除后，同一个 key 才可能创建新的 `job_id`；因此幂等保证有明确的服务端保留窗口。

不同 token 使用相同 `idempotency_key` 互不影响。每个 token 同时处于 `QUEUED`/`DISPATCHED` 的任务数受 `max_inflight` 限制，超过时返回可重试的 `request.too_many_inflight`。

## 4. message.status

查询当前 token 创建的任务。

```json
{
  "id": "019...",
  "type": "request",
  "method": "message.status",
  "params": { "job_id": "019..." }
}
```

```json
{
  "id": "019...",
  "type": "result",
  "ok": true,
  "result": {
    "job_id": "019...",
    "state": "SENT",
    "attempts": 1,
    "last_error": null,
    "created_at": 1790000000000,
    "updated_at": 1790000000100
  }
}
```

其他 token 创建的任务按 `job.not_found` 处理，避免泄露任务是否存在。

状态机：

| 状态 | 含义 |
| --- | --- |
| `QUEUED` | 已持久化，等待通道或重试 |
| `DISPATCHED` | 已交给通道 worker，等待结果 |
| `SENT` | 上游发送成功 |
| `FAILED` | 最终失败，`last_error` 给出原因 |
| `EXPIRED` | 超过 TTL 未完成 |

`DISPATCHED` 超时会按服务端策略重试，最多 3 次；最终结果不保证 exactly-once。

终态任务（`SENT`/`FAILED`/`EXPIRED`）只保留服务端配置的短期窗口（默认 300 秒），随后整行删除，payload 密文在进入终态时即清空。窗口结束后 `message.status` 返回 `job.not_found`；客户端不应把本协议当作投递历史存储。

## 5. 事件

### job.updated

任务状态变化：

```json
{
  "type": "event",
  "seq": 2,
  "event": "job.updated",
  "payload": {
    "job_id": "019...",
    "state": "SENT",
    "error": null
  },
  "ts": 1790000000100
}
```

事件只推送给创建该任务的 client token。客户端仍应以 `message.status` 为最终依据。

### session.resync

事件广播积压超过服务端缓冲时，网关发送：

```json
{
  "type": "event",
  "seq": 3,
  "event": "session.resync",
  "payload": {
    "reason": "event backlog lagged",
    "skipped": 12
  },
  "ts": 1790000000200
}
```

收到后客户端应丢弃依赖增量事件的本地任务状态，重新用 `message.status` 查询关心任务的最终状态。`skipped` 是本次丢失的事件数量；`seq` 仍按当前连接递增。

## 6. ping

可以直接发送请求：

```json
{
  "id": "019...",
  "type": "request",
  "method": "ping",
  "params": {}
}
```

返回：

```json
{
  "id": "019...",
  "type": "result",
  "ok": true,
  "result": { "server_time": 1790000000000 }
}
```

也可以发送顶层 `{ "type": "ping" }`，网关返回 `{ "type": "pong", "ts": ... }`。

除应用层 ping 外，网关每 `heartbeat_interval_ms`（默认 15000 毫秒）发送 WebSocket Ping 控制帧。客户端必须按要求回复 Pong；连续 45 秒没有收到任何入站帧时，网关以 `1001` 关闭连接。客户端的 WebSocket 库通常会自动回复 Ping，不需要业务代码处理。

网关进程停机时会停止下发新任务，并以 `1001`（reason `server shutting down`）主动关闭全部客户端连接；客户端收到后应断开并按退避重连。停机前排队的任务不保证发送，客户端重连后可用 `message.status` 确认，仍处 `FAILED` 的任务用相同幂等键重发。

## 7. 错误码

| 错误码 | 可重试 | 说明 |
| --- | --- | --- |
| `auth.invalid_token` | 否 | token 无效或已吊销 |
| `request.invalid` | 否 | 字段缺失或格式错误 |
| `request.too_large` | 否 | 内容超过 64 KiB |
| `request.too_many_inflight` | 是 | 当前 token 的排队/下发任务达到 `max_inflight` |
| `route.not_found` | 否 | `platform/account` 未配置 |
| `route.unavailable` | 是 | 路由已配置但被禁用 |
| `job.not_found` | 否 | 任务不存在或不属于当前 token |
| `internal.error` | 是 | 未知内部错误 |

`auth.invalid_token` 会先返回错误结果帧，然后关闭连接；客户端必须换用有效 token 重新建连。

## 8. 范围说明

- 网关不提供账号创建、账号列表、扫码登录或账号状态接口；通道由网关配置提供。
- 网关不提供聊天历史、入站消息或事件重放；出口任务是短期投递状态。
- 上游凭据与会话只存在于网关进程及其通道适配器内，客户端永远拿不到。
- 生产环境必须使用 TLS；client token 只能放在 `Authorization` 头，禁止拼入 URL、日志或前端页面。

## 9. 变更记录

| 版本 | 日期 | 变更 |
| --- | --- | --- |
| v1alpha4 | 2026-11-30 | 加入帧上限、心跳、inflight 限制、终态保留、幂等重开和 `session.resync`；明确吊销后关闭连接与网关停机以 1001 关闭 |
| v1alpha3 | 2026-11-29 | 新基线：去掉账号、租户、节点；客户端按 platform/account 选择网关配置的通道 |
