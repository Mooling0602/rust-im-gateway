# 客户端 WebSocket 协议 v1alpha3

- 状态：当前版本
- 日期：2026-11-29
- 子协议：`im-gateway.client.v1alpha3`
- 传输：`ws://`（开发）或 `wss://`（生产）
- 编码：UTF-8 JSON 文本帧

本协议是公开的、语言无关的客户端契约。网关不提供官方客户端、SDK 或账号管理页面；任何语言的客户端都可以按本规范接入。

## 1. 连接与鉴权

端点：`GET /v1/connect`

请求头：

```http
Authorization: Bearer <client_token>
```

`client_token` 只用于客户端鉴权，不关联租户，也不决定使用哪个上游账号。网关首次启动时会生成一次性 bootstrap token 并打印到日志；生产环境应通过配置或数据库自行管理 token。

成功升级后，网关立即发送：

```json
{
  "type": "hello_ok",
  "payload": {
    "session_id": "019...",
    "protocol": "im-gateway.client.v1alpha3",
    "server_time": 1790000000000,
    "heartbeat_interval_ms": 15000,
    "max_inflight": 16,
    "last_event_seq": 0
  }
}
```

鉴权失败返回 HTTP `401`，不会升级 WebSocket。

## 2. 帧格式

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
| `ttl_secs` | 否 | 任务保留时间；默认取服务端 `gateway.job_ttl_secs`，不超过服务端上限 |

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

相同 client token 和相同 `idempotency_key` 重试会返回已有任务的 `job_id`，不会创建新任务。不同 token 使用相同 `idempotency_key` 互不影响。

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

## 7. 错误码

| 错误码 | 可重试 | 说明 |
| --- | --- | --- |
| `auth.invalid_token` | 否 | token 无效或已吊销 |
| `request.invalid` | 否 | 字段缺失或格式错误 |
| `request.too_large` | 否 | 内容超过 64 KiB |
| `route.not_found` | 否 | `platform/account` 未配置 |
| `route.unavailable` | 是 | 路由已配置但被禁用 |
| `job.not_found` | 否 | 任务不存在或不属于当前 token |
| `internal.error` | 是 | 未知内部错误 |

## 8. 范围说明

- 网关不提供账号创建、账号列表、扫码登录或账号状态接口；通道由网关配置提供。
- 网关不提供聊天历史、入站消息或事件重放；出口任务是短期投递状态。
- 上游凭据与会话只存在于网关进程及其通道适配器内，客户端永远拿不到。
- 生产环境必须使用 TLS；client token 只能放在 `Authorization` 头，禁止拼入 URL、日志或前端页面。

## 9. 变更记录

| 版本 | 日期 | 变更 |
| --- | --- | --- |
| v1alpha3 | 2026-11-29 | 新基线：去掉账号、租户、节点；客户端按 platform/account 选择网关配置的通道 |
