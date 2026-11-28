# 节点 WS 协议 v1alpha2

- 状态：草案
- 日期：2026-11-28
- 适用：中心 ↔ connector 节点
- 关联：ADR 0002、`docs/protocol/client-ws-v1alpha2.md`

## 1. 范围

中心通过一条节点主动拨号的 WebSocket 向 connector 下发出口任务、接收结果与心跳。节点持有上游账号会话；中心只派发已经绑定 lease 的账号任务。

节点控制面的注册、配置、路由、票据仍参考 `docs/protocol/v1alpha2.md`，本规范只覆盖 v0.1 的数据面。

## 2. 传输与鉴权

- 地址：`ws://<center>/v1/node/connect`，生产用 `wss://`。
- 鉴权：HTTP 头 `Authorization: Bearer <node_token>`。
- 节点 token 来自配置 `node.token`，或中心首次启动生成并写入 `node.token_file`（默认 `data/node.token`，0600）。
- 中心只接受配置中的 token；多节点部署应改为每节点独立 token 与 `nodes.token_hash` 校验，v0.1 先共享静态 token。
- 帧：UTF-8 JSON 文本帧。

## 3. 帧

### 3.1 node.hello（节点 → 中心）

```json
{
  "type": "node.hello",
  "node_id": "node-local",
  "platforms": ["mock"],
  "advertise_addr": "grpc://127.0.0.1:7444"
}
```

中心校验 token 后写 `nodes` 表（state=ONLINE、last_seen_at），把连接注册进内存节点表，返回 `hello_ok`：

```json
{
  "type": "hello_ok",
  "node_id": "node-local",
  "heartbeat_interval_ms": 15000,
  "server_time": 1790000000000
}
```

同一 `node_id` 重复连接时，新连接替换旧连接；旧连接收到 close 并退出。

### 3.2 heartbeat（节点 → 中心）

```json
{ "type": "heartbeat", "state": "ONLINE" }
```

中心更新 `nodes.last_seen_at`；超过 3 个心跳周期未收到的节点视为离线，其账号 lease 到期后可被其他节点抢占。

### 3.3 job.dispatch（中心 → 节点）

```json
{
  "type": "job.dispatch",
  "job_id": "01932f6c-...",
  "account_id": "01932f6b-...",
  "platform": "mock",
  "target": "chat-or-user-id",
  "payload": { "target": "chat-or-user-id", "text": "hello" },
  "attempts": 1
}
```

`payload` 是中心解密后的任务内容；节点收到后执行上游发送。中心在发送前已把任务状态改为 `DISPATCHED`，并把账号 lease 续到 `now + lease_ttl`。

### 3.4 job.result（节点 → 中心）

```json
{ "type": "job.result", "job_id": "01932f6c-...", "status": "SENT" }
```

失败：

```json
{
  "type": "job.result",
  "job_id": "01932f6c-...",
  "status": "FAILED",
  "error": "upstream rate limited"
}
```

中心更新任务状态并广播 `job.updated`；节点不需要重试，重试由中心按 attempts 与退避策略决定。

### 3.5 ping / pong

中心可发 `{ "type": "ping", "ts": 1790000000000 }`，节点回 `{ "type": "pong", "ts": 1790000000000 }`。节点也可主动发 heartbeat；二者独立。

## 4. 投递与 lease 语义

- 中心只为 `channel_accounts` 中 lease 属于该节点、且未过期的账号派发任务。
- 账号没有有效 lease 时，中心从在线节点中按 `platforms` 选一个，先抢 lease（fencing_token+1），再派发。
- 节点断线后，中心可把 `DISPATCHED` 超时任务重新入队；节点侧必须按 `job_id` 去重，避免重复发送。
- 上游平台不保证幂等；最终一致性由网关的幂等键与 attempts 控制，不承诺 exactly-once。
- 故障切换可能导致重新扫码；节点重连后应上报实际账号状态，中心据此更新 `channel_accounts.state`。

## 5. 关闭与错误

| close code | 含义 |
| --- | --- |
| 4401 | token 缺失或错误 |
| 4409 | node_id 冲突且新连接接管 |
| 1011 | 中心内部错误 |

协议错误用 close 前的一条文本帧 `{ "type": "error", "error": { "code": "...", "message": "..." } }` 说明；错误码在 v0.1 不单独列表，先复用 `internal.error`、`request.invalid`。

## 6. 安全

- 节点 token 只出现在 Authorization 头，不写 URL、不写日志。
- 任务 payload 在中心落库时加密；节点内存中只保留执行所需字段，不落盘。
- 生产建议 mTLS 或每节点独立 token；v0.1 共享静态 token 只适合单机/内网。
- 节点地址与 token 禁止提交到仓库；示例配置只用假值。

## 7. 变更记录

| 版本 | 日期 | 变更 |
| --- | --- | --- |
| v1alpha1 | 2026-11-28 | 初稿：节点 WS 数据面 |
| v1alpha2 | 2026-11-28 | 统一命名空间为 `im-gateway`，协议版本升级到 v1alpha2 |
