# 客户端 WS 协议 v1alpha2

- 状态：草案
- 日期：2026-11-28
- 适用：服务/PC 客户端 ↔ 中心网关
- 关联：ADR 0002、`docs/protocol/v1alpha2.md`（节点控制面）

## 1. 范围

定义下游服务如何通过一条出站 WebSocket 让网关代为向上游 IM 通道发送消息、查询投递状态、管理账号与扫码登录。上游凭据、cookie、平台协议不出网关；客户端永远拿不到。

不包含：节点之间通信、平台 API 细节、计费与运营后台。

## 2. 传输与鉴权

- 地址：`wss://<gateway>/v1/connect`
- 鉴权：HTTP 头 `Authorization: Bearer <client_token>`，禁止把 token 放进查询参数。
- 子协议：`im-gateway.client.v1alpha2`
- 帧：UTF-8 JSON 文本帧；二进制帧保留，v1alpha2 不使用。
- token 由中心签发，服务端只存 SHA-256 摘要；吊销后连接在下一次请求或心跳时关闭。
- 生产必须 TLS 1.2 以上；明文只允许 loopback 调试。

鉴权失败在升级前返回 HTTP 401；升级后协议错误用 `error` 帧并关闭连接。

## 3. 帧格式

通用信封：

```json
{
  "id": "01932f6a-7c1e-7a2b-9f00-3d5c1b2a4e60",
  "type": "request",
  "method": "message.send",
  "params": {}
}
```

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | string | 请求 ID，UUIDv7；`result` 复用同一个 ID |
| `type` | string | `hello`、`request`、`result`、`event`、`ack`、`ping`、`pong`、`error` |
| `method` | string | 仅 `request` 使用 |
| `params` | object | 仅 `request` 使用 |
| `ok` | bool | 仅 `result` 使用 |
| `result` | object | 成功结果 |
| `error` | object | 失败结果，含 `code`、`message` |
| `seq` | uint64 | 仅 `event` 与 `ack` 使用 |
| `ts` | int64 | Unix 毫秒 |

## 4. 握手

1. 客户端建立 WS，携带 Bearer token 与子协议。
2. 中心鉴权成功后立即发送 `hello_ok`：

```json
{
  "type": "hello_ok",
  "payload": {
    "session_id": "01932f6a-...",
    "protocol": "im-gateway.client.v1alpha2",
    "server_time": 1790000000000,
    "heartbeat_interval_ms": 15000,
    "max_inflight": 16,
    "last_event_seq": 0
  }
}
```

3. 客户端可发送 `hello` 恢复会话：

```json
{
  "type": "hello",
  "payload": {
    "client_version": "pc-app/0.1.0",
    "resume": {
      "session_id": "01932f6a-...",
      "last_event_seq": 41
    }
  }
}
```

4. 中心重放 `seq > last_event_seq` 的事件；断档超过 256 条或会话过期时发送 `session.resync` 事件，客户端清空本地状态并重新拉取账号列表。

请求不重放；客户端重连后用同一个 `idempotency_key` 重试。

## 5. 客户端请求

### 5.1 message.send

```json
{
  "id": "01932f6a-...",
  "type": "request",
  "method": "message.send",
  "params": {
    "account_id": "01932f6b-...",
    "target": "chat-or-user-id",
    "content": { "text": "hello" },
    "idempotency_key": "order-123-notify-1",
    "ttl_secs": 3600
  }
}
```

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `account_id` | 是 | 必须是该客户端租户下的账号 |
| `target` | 是 | 平台内的会话或用户标识，最长 512 字符 |
| `content.text` | 是 | v1alpha2 只支持文本，最大 64 KiB |
| `idempotency_key` | 是 | 租户内唯一；相同键重试返回同一个 `job_id` |
| `ttl_secs` | 否 | 任务保留时间，默认取服务端 `gateway.job_ttl_secs`（默认 604800），上限同配置 |

成功结果：

```json
{
  "id": "01932f6a-...",
  "type": "result",
  "ok": true,
  "result": { "job_id": "01932f6c-...", "state": "QUEUED", "accepted_at": 1790000000000 }
}
```

`QUEUED` 表示任务已持久化，客户端可以断线；最终结果通过 `job.updated` 事件或 `message.status` 查询。

### 5.2 message.status

参数 `{ "job_id": "..." }`，返回 `job_id`、`state`、`attempts`、`last_error`、`created_at`、`updated_at`。

### 5.3 account.list

无参数，返回该租户的账号数组，每项含 `id`、`platform`、`display_name`、`state`。

### 5.4 account.login.start

参数 `{ "account_id": "..." }`。中心向上游发起扫码登录，返回：

```json
{
  "login_id": "01932f6d-...",
  "qr_svg": "<svg ...>",
  "qr_text": "https://...",
  "expires_at": 1790000300000
}
```

`qr_svg` 是可直接嵌入页面的 SVG 字符串；`qr_text` 供非图形客户端使用。上游 cookie/token 不会出现在响应里。

### 5.5 account.login.poll

参数 `{ "login_id": "..." }`，返回 `state`：`PENDING`、`SCANNED`、`CONFIRMED`、`EXPIRED`、`FAILED`，以及可选的 `account_id`。登录成功后账号状态变为 `ACTIVE`。

## 6. 服务端事件

事件帧：

```json
{ "type": "event", "seq": 42, "event": "job.updated", "payload": {}, "ts": 1790000000000 }
```

| 事件 | payload | 说明 |
| --- | --- | --- |
| `job.updated` | `job_id`、`state`、`error` | 任务最终或中间状态 |
| `account.updated` | `account_id`、`state` | 账号状态变化 |
| `inbound.message` | `event_id`、`account_id`、`content` | 上游入站消息 |
| `session.resync` | `reason` | 事件断档，客户端需重建本地状态 |

客户端用 `ack` 确认：`{ "type": "ack", "seq": 42 }`。中心每会话保留最近 256 个事件，未确认的事件在重连后重放。

## 7. 流控与错误

- 单连接在途请求上限 16；超过返回 `quota.inflight`。
- 每租户有消息速率与队列上限；超过返回 `quota.exceeded` 或 `rate_limited`。
- 错误帧：

```json
{
  "id": "01932f6a-...",
  "type": "result",
  "ok": false,
  "error": { "code": "account.not_found", "message": "account does not belong to this tenant" }
}
```

| 错误码 | 可重试 | 说明 |
| --- | --- | --- |
| `auth.invalid_token` | 否 | token 错误或已吊销 |
| `request.invalid` | 否 | 字段缺失或格式错误 |
| `request.too_large` | 否 | 超过 64 KiB |
| `account.not_found` | 否 | 账号不存在或不属于该租户 |
| `account.not_active` | 是 | 预留；v0.1 只校验归属，不强制 ACTIVE |
| `quota.inflight` | 是 | 在途请求过多 |
| `quota.exceeded` | 是 | 租户队列已满 |
| `rate_limited` | 是 | 触发限流，按 `retry_after_ms` 退避 |
| `job.not_found` | 否 | 任务不存在 |
| `internal.error` | 是 | 未知内部错误 |

## 8. 投递语义

- `message.send` 返回 `QUEUED` 后任务落库，中心在 TTL 内至少尝试一次；平台不保证幂等，重复投递按 `idempotency_key` 在网关侧去重。
- 最终状态为 `SENT`、`FAILED`、`EXPIRED` 之一；`FAILED` 附 `last_error`。
- 不承诺 exactly-once；客户端应以 `job_id` 或业务幂等键做最终去重。
- 入站事件为至多一次；重连重放可能重复，客户端按 `event_id` 去重。

## 9. 安全

- 客户端 token 只出现在 Authorization 头，禁止拼进 URL、日志或前端页面。
- 上游凭据、cookie、平台 token 只存在于网关；客户端只拿二维码内容与登录状态。
- 内容与目标写入日志前脱敏；默认不记录消息正文。
- 单客户端只能访问自己租户的账号与任务；跨租户查询返回 `account.not_found`。

## 10. 变更记录

| 版本 | 日期 | 变更 |
| --- | --- | --- |
| v1alpha1 | 2026-11-28 | 初稿：握手、消息、账号、登录、事件、错误码、投递语义 |
| v1alpha2 | 2026-11-28 | 统一命名空间为 `im-gateway`，子协议升级为 `im-gateway.client.v1alpha2` |

## 11. v0.1 实现范围

当前代码已实现：握手、`message.send`（幂等 + 落库）、`message.status`、`account.list`、`job.updated`/`inbound.message` 事件、`ping`/`pong`。

尚未实现：`account.login.start`/`account.login.poll`、`session.resync`/事件重放、`ack` 落库、`quota.inflight`/`rate_limited` 限流。客户端在 v0.1 不要依赖这些语义；后续实现后再更新本节。
