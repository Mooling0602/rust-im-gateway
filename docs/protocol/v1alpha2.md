# 协议规范 v1alpha2（控制面）

> 注：产品主场景已转为出口代理（ADR 0002）。本规范仅保留节点控制面参考；客户端协议见 [client-ws v1alpha2](client-ws-v1alpha2.md)。

- 状态：草案，待评审
- 日期：2026-11-28
- 协议版本：`v1alpha2`
- 适用：中心网关 ↔ 节点

## 1. 范围

v1alpha2 定义控制面：节点注册与生命周期、心跳、配置同步、路由查询、直连票据、WebSocket 下行推送、中继降级、错误与重试约定，以及一条最小的跨节点投递契约。

不包含：客户端接入协议、消息信封与序号、离线消息、群聊语义、多中心。这些留给 v1beta1。

## 2. 术语

| 术语 | 含义 |
| --- | --- |
| Center | 中心网关，负责控制面与路由，不持久化聊天消息 |
| Node | 分布式节点，承载客户端连接与消息数据面 |
| Session | 一次节点注册产生的中心侧会话，连接断开后保留 30 秒宽限 |
| Route | `user_id → node_id` 的映射，分静态兜底与动态覆盖 |
| Ticket | 中心签发的 EdDSA JWT，授权源节点向目标节点投递某用户的消息 |
| Relay | 直连失败时的中心内存中转通道，重启即丢 |

## 3. 拓扑与端口

| 接口 | 默认地址 | 方向 | 说明 |
| --- | --- | --- | --- |
| 中心 gRPC | `:7443` | 节点 → 中心 | 注册、心跳、配置、路由、票据、中继 |
| 中心 HTTP/WS | `:7080` | 节点 → 中心 | WebSocket 下行推送，另提供健康检查与运维接口 |
| 节点数据面 | `:7444` | 节点 → 节点 | 直连投递，凭票据鉴权 |

端口均可配置。生产环境必须启用 TLS；明文只允许 loopback，或在调试配置中显式开启并记录告警。

两条中心连接都由节点主动发起，中心不主动拨号节点。

## 4. 通用约定

### 4.1 编码与命名

- gRPC 使用 protobuf，包名 `im_gateway.control.v1alpha2`。
- WebSocket 使用 UTF-8 JSON，字段名统一 `snake_case`。
- 时间是 Unix 毫秒，类型 `int64`；JWT 标准字段 `iat`、`exp` 例外，使用秒。
- ID 是 UUIDv7 字符串，36 个字符，小写。
- 枚举在 JSON 中是大写下划线字符串，例如 `READY`、`TICKET_EXPIRED`。

### 4.2 版本协商

- 注册请求必须携带 `protocol_version`，当前固定为 `v1alpha2`。
- 版本不匹配返回 `protocol.version_unsupported`，节点不得降级重试。
- alpha 阶段允许新增字段与新增枚举值，不允许删除字段或改变既有语义；破坏性变更必须升版本。

### 4.3 幂等与请求标识

- 所有写请求携带 `request_id`（UUIDv7），中心对同一 `request_id` 在 30 秒内返回缓存结果。
- `RegisterNode` 以 `(node_id, boot_id)` 作为天然幂等键，网络重试不会产生重复会话。
- `ReportPresence` 的事件以 `event_id` 去重，保留窗口 10 分钟。
- `RelayMessage` 以 `relay_id` 去重，保留窗口等于中继 TTL。

## 5. 节点生命周期

| 状态 | 含义 | 进入条件 | 离开条件 |
| --- | --- | --- | --- |
| `STARTING` | 进程启动，加载配置 | 进程启动 | 配置加载完成 |
| `REGISTERED` | 已注册，未就绪 | 注册成功 | 首次心跳成功且配置已应用 |
| `READY` | 可接收路由与票据 | 配置应用完成 | 进入排空或失联 |
| `SUSPECT` | 心跳超 2 个周期 | `last_seen` 超过 20 秒 | 恢复心跳或超时下线 |
| `DRAINING` | 排空中，不再接新连接 | 收到 `node.drain` 或主动下线 | 排空完成 |
| `OFFLINE` | 已下线 | 心跳超 30 秒或 `DeregisterNode` | 重新注册 |

### 5.1 注册流程

1. 节点加载配置：中心地址、`node_id`、静态 token、`advertise_addr`、标签与容量。
2. 节点同时建立 gRPC 连接与 WebSocket 连接，两条连接都携带同一个 token。
3. 节点调用 `RegisterNode`，上报 `node_id`、`boot_id`、协议版本、`advertise_addr`、标签、容量。
4. 中心校验 token 与节点白名单，校验 `advertise_addr` 落在允许的 CIDR 与端口范围内。
5. 中心创建会话，返回 `session_id`、心跳参数、当前配置版本、票据验签公钥。
6. 节点调用 `GetConfig` 拉取配置并应用；首次心跳携带已应用版本后，中心把节点标记为 `READY`。
7. WebSocket 返回 `hello` 帧，节点开始接收下行事件。

同一 `(node_id, boot_id)` 重复注册时，中心返回已有会话，不重复创建。同一 `node_id` 换 `boot_id` 视为进程重启：旧会话已超时或已下线时直接作废并接受新注册；旧会话仍活跃时返回 `node.already_registered`，节点等待宽限结束或运维踢下线后重试。

### 5.2 心跳与失联判定

- 节点每 10 秒调用一次 `Heartbeat`，携带状态、已应用配置版本、最后收到的 WS 序号、负载。
- 中心在 `last_seen` 超过 20 秒时标记 `SUSPECT`，停止向该节点签发新票据。
- 超过 30 秒标记 `OFFLINE`，清除该节点的动态路由、关闭 WS 连接、丢弃未投递的中继消息。
- 心跳返回 `drain=true` 时，节点必须停止接受新客户端连接并进入 `DRAINING`。

### 5.3 优雅下线

1. 运维或缩容操作触发 `node.drain` 事件，携带 `deadline_ms`。
2. 节点停止接受新连接，向已连接客户端发送迁移提示，等待在途请求完成。
3. 节点调用 `DeregisterNode`，然后关闭两条中心连接。
4. 中心立即移除路由并关闭会话；超过 `deadline_ms` 未完成时强制下线。

### 5.4 重连与宽限

- 中心在连接断开后保留会话 30 秒，期间同一 `boot_id` 重连可复用会话。
- 重连后节点必须重新调用 `RegisterNode`，再根据 `hello.last_seq` 决定是否需要 `resync_required`。
- `node.kick` 之后，节点在 `retry_after_ms` 之前不得重连。

## 6. gRPC 上行接口

```proto
syntax = "proto3";
package im_gateway.control.v1alpha2;

service ControlService {
  rpc RegisterNode(RegisterNodeRequest) returns (RegisterNodeResponse);
  rpc Heartbeat(HeartbeatRequest) returns (HeartbeatResponse);
  rpc GetConfig(GetConfigRequest) returns (ConfigSnapshot);
  rpc ResolveRoute(ResolveRouteRequest) returns (ResolveRouteResponse);
  rpc ReportPresence(ReportPresenceRequest) returns (ReportPresenceResponse);
  rpc RelayMessage(RelayMessageRequest) returns (RelayMessageResponse);
  rpc AckRelay(AckRelayRequest) returns (AckRelayResponse);
  rpc DeregisterNode(DeregisterNodeRequest) returns (DeregisterNodeResponse);
}
```

鉴权通过 gRPC metadata 传递：`authorization: Bearer <node_token>`。token 只属于单个 `node_id`，中心以 SHA-256 摘要比对。

### 6.1 RegisterNode

请求：

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `request_id` | string | 是 | UUIDv7，幂等键 |
| `node_id` | string | 是 | 节点稳定标识，UUIDv7，进程重启不变 |
| `boot_id` | string | 是 | 本次进程启动的 UUIDv7 |
| `protocol_version` | string | 是 | 固定 `v1alpha2` |
| `advertise_addr` | string | 是 | 形如 `grpc://10.0.0.5:7444` |
| `region` | string | 否 | 机房或区域标签 |
| `labels` | map<string,string> | 否 | 运维标签，最大 32 对 |
| `capacity` | Capacity | 否 | 最大连接数、最大用户数 |
| `started_at` | int64 | 是 | 进程启动时间，Unix 毫秒 |

响应：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `session_id` | string | UUIDv7 |
| `server_time` | int64 | 中心时间，节点据此校正时钟偏移 |
| `heartbeat_interval_ms` | uint32 | 默认 10000 |
| `heartbeat_timeout_ms` | uint32 | 默认 30000 |
| `config_version` | string | 当前配置版本 |
| `ticket_keys` | repeated TicketKey | 验签公钥，可多把用于轮换 |
| `drain` | bool | 注册时即处于排空状态 |
| `capabilities` | repeated string | 中心支持的能力，如 `relay.v1`、`ticket.eddsa.v1` |

`TicketKey` 字段：`kid`、`alg`（固定 `EdDSA`）、`public_key`（Ed25519 raw 32 字节，base64url 无填充）。

错误：`auth.token_invalid`、`auth.node_forbidden`、`node.advertise_addr_rejected`、`node.already_registered`、`protocol.version_unsupported`。

### 6.2 Heartbeat

请求：`request_id`、`node_id`、`session_id`、`state`、`applied_config_version`、`last_event_seq`、`load`、`sent_at`。

`load` 字段：`connections`、`users`、`cpu_percent`、`memory_bytes`。

响应：`server_time`、`config_version`、`drain`、`next_heartbeat_ms`、`route_epoch`。

中心可在响应中下发 `drain=true`，语义等同 `node.drain` 事件。

错误：`node.unknown`、`node.session_expired`、`internal.error`。

### 6.3 GetConfig

请求：`request_id`、`node_id`、`session_id`、`known_version`。

响应：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `version` | string | 单调递增的版本号，建议 `日期-序号` |
| `etag` | string | `sha256:<hex>`，内容摘要 |
| `payload` | bytes | JSON 配置快照，UTF-8，最大 1 MiB |
| `issued_at` | int64 | 签发时间，Unix 毫秒 |

`known_version` 与当前一致时返回 `etag` 与版本、`payload` 为空，节点保持现有配置；未知的 `known_version` 视为过期，返回完整快照。

配置内容由中心定义，至少包含：心跳参数、票据 TTL、路由 TTL 与缓存上限、中继开关与上限、票据公钥、限流参数。

错误：`node.unknown`、`node.session_expired`、`internal.error`。

### 6.4 ResolveRoute

请求：`request_id`、`node_id`、`session_id`、`user_id`、`need_ticket`。

响应：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `target_node_id` | string | 目标节点 |
| `advertise_addr` | string | 目标节点直连地址 |
| `source` | enum | `DYNAMIC` 或 `STATIC` |
| `route_epoch` | uint64 | 路由表纪元，中心节点成员变化时递增 |
| `ticket` | string | JWT，`need_ticket=false` 时为空 |
| `ticket_expires_at` | int64 | 票据过期时间，Unix 毫秒 |

路由算法见第 8 节。无可用节点返回 `route.no_target`；动态条目指向未就绪节点时忽略该条目并回退静态路由。

### 6.5 ReportPresence

请求：`request_id`、`node_id`、`session_id`、`full`、`snapshot_id`、`page`、`total_pages`、`events`。

`events` 单条字段：`event_id`、`user_id`、`state`（`ONLINE` 或 `OFFLINE`）、`occurred_at`。

- 增量上报：`full=false`，每批最多 1000 条，建议 1 秒聚合一次。
- 全量对账：`full=true`，同一 `snapshot_id` 分页上报，最后一页到达后中心替换该节点的在线集合。
- 全量对账默认每 300 秒一次，用于修复丢事件。

响应：`accepted_count`、`rejected`（`event_id` + `code` 列表）。

错误：`presence.rate_limited`、`presence.event_too_old`、`internal.error`。

### 6.6 RelayMessage

请求：`request_id`、`relay_id`、`target_node_id`、`user_id`、`envelope`、`ttl_ms`。

响应：`accepted`、`expires_at`、`duplicate`。

中心只校验来源、目标、大小上限与目标节点状态，不解析 `envelope`。目标节点离线、中继关闭或缓冲满时分别返回 `relay.disabled`、`relay.buffer_full`。

### 6.7 AckRelay

请求：`request_id`、`relay_id`、`status`、`reason`。`status` 取值 `DELIVERED`、`REJECTED`、`EXPIRED`。

响应：`ok`。重复确认按幂等处理。

### 6.8 DeregisterNode

请求：`request_id`、`node_id`、`session_id`、`reason`。

响应：`ok`。中心立即清除路由与会话，不再接受该会话的后续请求。

## 7. WebSocket 下行推送

### 7.1 连接与鉴权

- 地址：`wss://<center>:7080/v1/node/events?node_id=<id>&session_id=<id>`。
- 鉴权头：`Authorization: Bearer <node_token>`，禁止把 token 放在查询参数。
- 子协议：`im-gateway.events.v1alpha2`。
- 连接建立后中心立即发送 `hello` 帧；30 秒内未完成鉴权绑定则断开。

### 7.2 帧格式

```json
{
  "id": "01932f6a-7c1e-7a2b-9f00-3d5c1b2a4e60",
  "seq": 42,
  "type": "config.changed",
  "ts": 1790000000000,
  "payload": {}
}
```

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | string | 事件 ID，UUIDv7 |
| `seq` | uint64 | 会话内单调递增序号，从 1 开始 |
| `type` | string | 事件类型 |
| `ts` | int64 | 中心发出时间，Unix 毫秒 |
| `payload` | object | 事件负载，与类型相关 |

客户端确认帧：`{"type":"ack","seq":42}`。节点建议每 10 条或每秒确认一次；中心据此裁剪重放缓冲。

### 7.3 事件类型

| 类型 | payload | 语义 |
| --- | --- | --- |
| `hello` | `session_id`、`server_time`、`heartbeat_interval_ms`、`config_version`、`last_seq`、`resync_required` | 连接建立后的首帧 |
| `config.changed` | `version`、`etag` | 配置有更新，节点回拉 |
| `node.drain` | `deadline_ms`、`reason` | 开始排空 |
| `node.kick` | `reason`、`retry_after_ms` | 强制断开，期间禁止重连 |
| `route.invalidate` | `user_ids`、`epoch` | 用户路由变化，清理本地缓存 |
| `relay.request` | `relay_id`、`src_node_id`、`user_id`、`envelope_base64`、`expires_at` | 中继投递请求 |
| `relay.cancel` | `relay_id`、`reason` | 取消尚未确认的中继 |
| `error` | `code`、`message`、`retryable` | 协议错误，随后关闭连接 |

所有下行事件都是至多一次；`config.changed`、`node.drain`、`node.kick` 幂等，`relay.request` 可能丢失，丢后由中继 TTL 兜底。

### 7.4 序号与重连补偿

- 中心为每个会话保留最近 256 个事件的环形缓冲。
- 节点重连时在 `hello` 中带上 `last_seq`，中心重放 `seq > last_seq` 的事件。
- 序号断档或超出缓冲时，`hello.resync_required=true`，节点必须清空路由缓存、重新 `GetConfig`，并视未重放的中继消息为已丢失。

### 7.5 心跳与背压

- 中心每 15 秒发送 WebSocket Ping；45 秒内未收到 Pong 则关闭连接。
- 每个节点发送队列上限 1024 个事件或 8 MiB；按优先级丢弃：先 `route.invalidate`，再合并 `config.changed`，最后丢最老的 `relay.request`；`node.kick` 与 `node.drain` 不丢。
- 队列持续满载时中心可主动断开节点，让节点重连并重新同步。

## 8. 路由

### 8.1 路由键与来源

路由键是 `user_id`。路由来源优先级：动态覆盖 > 静态兜底。

- 动态覆盖：节点通过 `ReportPresence` 上报在线用户，中心记录 `user_id → node_id`，TTL 60 秒。
- 静态兜底：按 Rendezvous 哈希在 `READY` 节点中为 `user_id` 选一个节点，只在动态条目不存在或过期时使用。

### 8.2 静态分片

Rendezvous 哈希：对每个候选节点计算 `hash(user_id + node_id)`，取最高分的节点。节点增减时只影响约 `1/N` 的用户；支持给节点配置权重，权重参与打分。

候选集合仅包含 `READY` 节点；节点进入 `SUSPECT`、`DRAINING`、`OFFLINE` 后立即移出候选集。

### 8.3 动态覆盖与 TTL

- 用户上线、下线由节点上报，中心写入或删除动态条目。
- 动态条目 TTL 60 秒；节点对活跃用户每 30 秒刷新一次，未刷新的条目自然过期并回退到静态路由。
- 节点失联时中心立即删除该节点的全部动态条目。
- 全量对账每 300 秒一次，用于修复丢失的上线、下线事件。

### 8.4 路由缓存与失效

- 节点可以缓存 `user_id → (target_node_id, advertise_addr, route_epoch)`，最长 5 秒。
- 缓存命中不发 `ResolveRoute`，票据按需重新申请或在 30 秒有效期内复用。
- 中心在动态条目变化时推送 `route.invalidate`；丢失时依赖 5 秒缓存上限兜底。
- 目标节点收到不属于本节点的用户消息时返回 `route.misdirected`，源节点清除缓存并重试一次。

### 8.5 失败降级

1. 优先直连目标节点的数据面端口。
2. 连接失败或 2 秒内无响应，且中继已开启时，改用 `RelayMessage`。
3. 中继也失败时，源节点向消息层返回投递失败；客户端错误格式由 v1beta1 定义。

## 9. 直连票据

### 9.1 格式

JWT，头部 `{"alg":"EdDSA","kid":"<kid>","typ":"JWT"}`。

| 声明 | 含义 |
| --- | --- |
| `iss` | 固定 `im-gateway` |
| `sub` | 源节点 `node_id` |
| `aud` | 目标节点 `node_id` |
| `uid` | 用户 ID |
| `jti` | UUIDv7，票据唯一标识 |
| `iat` | 签发时间，秒 |
| `exp` | 过期时间，秒，默认 `iat + 30` |
| `epoch` | 签发时的路由纪元 |
| `ver` | 协议版本 `v1alpha2` |

### 9.2 签发

- 中心使用 Ed25519 私钥签名，私钥只保存在中心，建议交给 KMS 或受限权限文件托管。
- 票据随 `ResolveRoute` 返回，有效期 30 秒。
- 同一 `(源节点, 目标节点, 用户)` 在有效期内可以复用一个票据；票据不是一次性凭据。
- 票据数量与来源节点绑定，不能跨节点转用。

### 9.3 校验

目标节点本地校验，不回调中心：

1. `kid` 在本地公钥集合内，签名有效。
2. `aud` 等于自身 `node_id`。
3. `exp` 未过期，`iat` 与本地时钟偏差不超过 5 秒。
4. `jti` 可复用；目标节点把已验证票据缓存到 `exp`，避免每条消息重复验签。票据不承诺单次使用，重放防护依赖 TLS 与 30 秒有效期。

校验失败返回 `ticket.invalid`、`ticket.expired` 或 `ticket.unknown_key`。

### 9.4 轮换

- 中心可同时公布新旧两把公钥，新票据使用新 `kid`。
- 旧公钥在轮换后保留 24 小时，之后移除。
- 公钥通过 `RegisterNode` 响应与配置快照下发；节点收到 `config.changed` 后更新。

## 10. 中继降级

### 10.1 触发条件

- 直连失败或超时 2 秒。
- 目标节点处于 `READY`，但源节点到目标节点的网络不通。
- 中继开关开启，且消息大小不超过 512 KiB。

### 10.2 缓冲与 TTL

- 中心按目标节点维护内存队列，单节点上限 10000 条或 64 MiB。
- 消息 TTL 60 秒，过期丢弃并记录指标，不另行通知发送方。
- 队列满时返回 `relay.buffer_full`，源节点退避后重试或上报失败。
- 中心重启、节点离线、会话过期都会丢失在途消息，不做持久化。

### 10.3 顺序与语义

- 中继是至多一次，可能丢失、重复或乱序；消息层必须自行去重并排序。
- 中继与直连可能同时到达，目标节点按 `relay_id` 与消息 ID 去重。
- 规范不承诺中继路径的延迟上限，只承诺 TTL 内尽力投递。

## 11. 错误码

gRPC 使用状态码加 trailer：

- `im-gateway-error-code`：应用错误码。
- `im-gateway-retryable`：`true` 或 `false`。
- `im-gateway-retry-after-ms`：建议退避时间，可选。

| 错误码 | gRPC 状态 | 可重试 | 说明 |
| --- | --- | --- | --- |
| `auth.missing_token` | UNAUTHENTICATED | 否 | 缺少鉴权头 |
| `auth.token_invalid` | UNAUTHENTICATED | 否 | token 错误或已吊销 |
| `auth.node_forbidden` | PERMISSION_DENIED | 否 | 节点不在白名单 |
| `node.unknown` | NOT_FOUND | 否 | 节点未注册 |
| `node.session_expired` | UNAUTHENTICATED | 是 | 会话过期，需重新注册 |
| `node.not_ready` | FAILED_PRECONDITION | 是 | 节点尚未就绪 |
| `node.advertise_addr_rejected` | INVALID_ARGUMENT | 否 | 地址不在允许范围 |
| `node.already_registered` | ALREADY_EXISTS | 否 | 同 node_id 存在其他活跃 boot_id |
| `protocol.version_unsupported` | FAILED_PRECONDITION | 否 | 协议版本不匹配 |
| `route.no_target` | NOT_FOUND | 是 | 无可用节点 |
| `route.misdirected` | FAILED_PRECONDITION | 是 | 消息投递到了错误节点 |
| `ticket.invalid` | UNAUTHENTICATED | 否 | 票据签名或声明错误 |
| `ticket.expired` | UNAUTHENTICATED | 是 | 票据过期，可重新申请 |
| `ticket.unknown_key` | UNAUTHENTICATED | 是 | 未知 kid，等待公钥更新 |
| `presence.rate_limited` | RESOURCE_EXHAUSTED | 是 | 上报过快 |
| `presence.event_too_old` | INVALID_ARGUMENT | 否 | 事件超出保留窗口 |
| `relay.disabled` | FAILED_PRECONDITION | 否 | 中继未开启 |
| `relay.buffer_full` | RESOURCE_EXHAUSTED | 是 | 中继队列满 |
| `relay.too_large` | INVALID_ARGUMENT | 否 | 超过 512 KiB |
| `relay.unknown` | NOT_FOUND | 否 | relay_id 不存在或已过期 |
| `envelope.too_large` | INVALID_ARGUMENT | 否 | 直连信封超过 512 KiB |
| `peer.overloaded` | RESOURCE_EXHAUSTED | 是 | 目标节点过载 |
| `internal.error` | INTERNAL | 是 | 未知内部错误 |

## 12. 重试策略

| 操作 | 策略 |
| --- | --- |
| `RegisterNode` | 指数退避 1 到 30 秒，带 ±20% 抖动，直到成功 |
| `Heartbeat` | 按间隔发送；`UNAVAILABLE` 重试 3 次后转入重连流程 |
| `GetConfig` | 退避 3 次；失败保留旧配置并继续心跳 |
| `ResolveRoute` | 100 毫秒退避重试 2 次，仍失败走中继 |
| `ReportPresence` | 批量重试 3 次；持续失败依赖全量对账修复 |
| `RelayMessage` | 收到 `relay.buffer_full` 时退避 1 秒重试 2 次，其余不自动重试 |
| `AckRelay` | 重试 3 次；目标节点本地记录待确认即可 |
| `Deliver` | 不自动重试，由消息层按 `request_id` 幂等决定 |
| WebSocket | 无限重连，退避 1 到 30 秒，重连后按 `last_seq` 补偿 |

## 13. 安全

- 生产环境中心与节点之间必须 TLS 1.2 以上；中心对节点可选 mTLS，作为第二阶段。
- 节点 token 至少 32 字节随机值，中心只存 SHA-256 摘要；泄露后走配置轮换。
- `advertise_addr` 必须落在允许的 CIDR 与端口范围内，防止节点把流量引到任意地址。
- 票据私钥不落日志、不入库明文；公钥可以公开。
- 日志、指标、错误消息中禁止出现 token、Authorization 头与完整票据。
- 管理接口（健康检查除外）默认只监听 loopback，或要求独立的管理 token。

## 14. 默认参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| 心跳间隔 | 10 秒 | `heartbeat_interval_ms` |
| 心跳超时 | 30 秒 | 超过即 `OFFLINE` |
| 可疑阈值 | 20 秒 | 2 个心跳周期 |
| 会话宽限 | 30 秒 | 断线后可复用 |
| 票据 TTL | 30 秒 | `exp - iat` |
| 动态路由 TTL | 60 秒 | 未刷新即过期 |
| 活跃刷新间隔 | 30 秒 | 在线用户续期 |
| 全量 presence 对账 | 300 秒 | 修复丢事件 |
| 路由缓存上限 | 5 秒 | 节点本地缓存 |
| 直连超时 | 2 秒 | 超时转中继 |
| 中继 TTL | 60 秒 | 过期丢弃 |
| 中继负载上限 | 512 KiB | 超过拒绝 |
| 中继队列 | 10000 条 / 64 MiB | 单目标节点 |
| WS Ping | 15 秒 | 45 秒无 Pong 断开 |
| WS 重放缓冲 | 256 条 | 每会话 |
| WS 发送队列 | 1024 条 / 8 MiB | 单节点 |
| 配置快照上限 | 1 MiB | `GetConfig` |
| 注册限流 | 5 次/分钟/IP | 防刷 |
| 时钟偏差容忍 | 5 秒 | 票据校验 |

## 15. 观测

中心至少暴露以下指标：

- `im_gateway_nodes{state}`：各状态节点数。
- `im_gateway_node_last_seen_seconds{node_id}`：最近心跳距今秒数。
- `im_gateway_routes_dynamic{node_id}`：动态路由条目数。
- `im_gateway_tickets_issued_total{result}`、`im_gateway_tickets_verify_failed_total{reason}`。
- `im_gateway_relay_enqueued_total`、`im_gateway_relay_dropped_total{reason}`、`im_gateway_relay_queue_depth{node_id}`。
- `im_gateway_ws_connections{node_id}`、`im_gateway_ws_send_queue_depth{node_id}`、`im_gateway_ws_reconnects_total`。
- `im_gateway_grpc_requests_total{method,code}`、`im_gateway_grpc_latency_seconds{method}`。

日志统一结构化 JSON，包含 `request_id`、`node_id`、`session_id`、`method`、`code`、`latency_ms`；敏感字段脱敏。

## 16. 最小直连投递契约

v1alpha2 只定义信封转发的传输层契约，不定义消息语义；消息 ID、类型、顺序、ACK 在 v1beta1 定义。

```proto
syntax = "proto3";
package im_gateway.data.v1alpha2;

service PeerService {
  rpc Deliver(DeliverRequest) returns (DeliverResponse);
}
```

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `request_id` | string | 幂等键，30 秒内去重 |
| `ticket` | string | 中心签发的 JWT |
| `envelope` | bytes | 不透明消息信封，最大 512 KiB |
| `sent_at` | int64 | 发送时间，Unix 毫秒 |

响应：`accepted`、`message_id`、`suggest_relay`、`retry_after_ms`、`reason`。

- `accepted=true` 只表示目标节点已接收，不表示投递成功。
- 目标节点验票失败返回第 11 节对应错误；用户不归属本节点返回 `route.misdirected`。
- 目标节点过载返回 `peer.overloaded`，并可置 `suggest_relay=true` 建议改走中继。

## 17. 未决问题

1. 单节点在线用户超过 5 万时，presence 刷新与全量对账的批量策略是否需要改成分片或摘要。
2. 最小直连投递契约放在 v1alpha2 是否过早，是否整体推迟到 v1beta1。
3. 中继 envelope 是否需要节点间端到端加密，以及密钥轮换方案。
4. 多中心、跨区域路由与票据互认。
5. 客户端接入协议与消息信封格式。
6. 票据私钥托管方式：本地文件、环境变量还是 KMS。

## 18. 变更记录

| 版本 | 日期 | 变更 |
| --- | --- | --- |
| v1alpha1 | 2026-11-28 | 初稿：控制面、路由、票据、WS 推送、中继、错误码、最小投递契约 |
| v1alpha2 | 2026-11-28 | 统一命名空间为 `im-gateway`，protobuf 包、JWT issuer、HTTP 头与指标名同步更新 |
