# ADR 0008：真实通道生命周期、发送结果分类与统一状态快照

- 状态：已接受
- 日期：2026-12-01
- 相关：ADR 0003、ADR 0006、ADR 0007、客户端协议 v1alpha5

## 背景

当前 `ChannelAdapter` 只有 `send`，通道在构造成功后立即标记 `Online`，发送结果只有 `ok` 与可选文本。mock 不访问网络，因此该模型可以工作；真实 IM 需要认证、连接、重连、限流、超时、优雅关闭和结构化错误，继续把构造成功当作可用会把未连接通道错误地暴露给调度器。

同时，不同平台的错误码、限流和回复上下文差异很大，但队列、TTL、幂等、任务状态和运维状态必须由网关统一掌握，不能由每个 adapter 各自写库或实现无界重试。

## 决策

### 1. adapter 只负责平台协议

- `ChannelAdapter` 提供异步 `init`、`shutdown` 和 `send`；`init` 与 `shutdown` 默认成功，mock 与其他无连接平台可以只实现 `send`。有状态连接通过 `events()` 订阅运行时事件：`ChannelEvent::Disconnected` 表示必须停止领取、取消旧 worker、关闭旧会话并退避重建；`ChannelEvent::Reconnecting` / `Reconnected` 表示 adapter 正在原 supervisor 内自行恢复，supervisor 只更新运行状态并保留 worker 与发送端，不重建 adapter。软事件在 Hold、Draining、代次不符或停机窗口内不得发布假 `ONLINE`，需要清理时沿用既有停止和回滚路径。
- `init` 不写任务数据库、不启动 dispatcher、不实现无限重试；supervisor 负责初始化、退避、重建队列和关闭。
- adapter 不直接访问 `AppState` 或 SQLite，不持有 client token，不决定任务 TTL、attempts、幂等和最终状态。
- 平台目标语法由 adapter 层的静态校验函数处理，在入队前拒绝非法目标；校验不访问网络。mock 保持原有不透明目标行为。该校验机制是后续 QQ adapter 的验收要求；当前 S2 工厂仍只支持 mock，QQ adapter 与目标校验尚未实现。
- 构造 adapter 只做静态配置解析，不获取 token、不建立连接；`check` 保持离线、快速和脱敏。

### 2. 结构化错误与发送结果

新增 `ChannelErrorKind`，统一表示 `Authentication`、`Authorization`、`RateLimited`、`Timeout`、`Unavailable`、`InvalidRequest`、`Rejected`、`Internal`、`Unknown`；JSON 序列化值与稳定标识统一为 snake_case，例如 `rate_limited`。错误详情只允许携带 adapter 已脱敏的可诊断文本，禁止包含凭据、认证头、目标 ID、消息正文或原始平台响应。

`send` 返回 `SendOutcome`，不再返回裸 `anyhow::Result`：

- `Accepted`：上游明确接受，可携带上游消息 ID 与 trace ID；网关标为 `SENT`，不表示用户已读。
- `Rejected`：明确失败，重试不会改变结果；网关标为 `FAILED`，不自动重试。
- `Retryable`：尚未发送或平台保证可以安全重试；网关按退避与 TTL 回队，消耗本次 dispatch attempt，达到上限后 `FAILED`。
- `Unknown`：请求可能已到达上游但结果无法确认；网关标为 `FAILED` 并提示使用相同幂等键重开，绝不自动重发。

网关根据结构化分类映射任务状态，不解析错误文案。adapter 内部可以有一次有界 token 刷新重试，但不得实现无界发送重试。

### 3. 通道生命周期由 supervisor 管理

统一通道状态为 `DISABLED`、`CONNECTING`、`ONLINE`、`RECONNECTING`、`ERROR`、`DRAINING`：

- 启用通道先注册为 `CONNECTING`，初始化成功后才进入 `ONLINE` 并允许 dispatcher 领取。
- 临时初始化失败进入 `RECONNECTING` 并按指数退避重试；认证、授权、静态配置等非临时错误进入 `ERROR`，不无限重连。
- worker panic 或不可恢复退出时标记 `ERROR`，关闭旧队列，退避后重新初始化；普通发送失败不退出 worker。
- 运行期断线必须由 adapter 显式发布事件：需要重建的临时断线发布 `Disconnected`，进入 `RECONNECTING` 并重建；认证、授权等非临时错误进入 `ERROR` 并停止 supervisor；可内部恢复的连接发布 `Reconnecting` / `Reconnected`，只切换 `RECONNECTING` / `ONLINE`，保留同一 worker 和发送端。普通 `Retryable` 只表示当前消息可重试，不自动推断整个连接已断开。初始化错误可携带平台 `retry_after`，supervisor 按该等待退避且允许停机打断，等待不占用通用初始化超时。
- 停机时通道进入 `DRAINING`，停止接收新任务；supervisor 在既有 5 秒排空预算内调用 adapter `shutdown`，单次关闭最多等待 2 秒，重复调用必须安全。
- 排空超时后主动 abort 所有 supervisor，并最多等待 250 毫秒确认取消；随后并发补调用 adapter `shutdown`，总预算 500 毫秒。数据库连接池关闭最多等待 500 毫秒，整个收尾不让未完成任务无限延长。
- 排空超时后只取消并等待尚未完成的 supervisor，已完成的 `JoinHandle` 不得再次轮询，避免多通道混合快慢时触发 Tokio panic。
- 初始化与发送调用使用网关配置的超时：`gateway.channel_init_timeout_ms` 默认 10000，`gateway.channel_send_timeout_ms` 默认 30000，均允许 100–300000 毫秒。关闭仍受现有 `CHANNEL_DRAIN` 总预算约束，不额外延长 systemd 停机窗口。
- 通道启动先完成全部静态校验与 adapter 构造，再启动 supervisor；HTTP 监听地址先于通道绑定，配置或端口失败不能留下已启动的上游连接。
- dispatcher 的领取超时至少为单次发送超时加 5 秒余量，默认 35 秒，避免 worker 尚未回写结果就被扫描器提前判为未知失败。
- worker 落 `send_started_at` 时同步刷新 `updated_at`；超时扫描以实际发送起点而不是 claim 起点计算已开始任务，避免串行队列等待时间被算入上游发送耗时。

### 4. 重试与未知结果边界

- dispatcher 继续拥有 claim、`dispatch_token`、TTL、attempts 和恢复逻辑；worker 在调用上游前继续落 `send_started_at`。
- `Retryable` 回队时清空 `dispatch_token` 与 `send_started_at`，保留密文和已消耗的 attempt，按 `retry_after` 或现有退避延迟重试。
- `Rejected` 与 `Unknown` 进入终态并清空密文；`Unknown` 的错误提示必须包含“使用相同幂等键重开”。
- 任务进入终态或由客户端重开时清空 `dispatch_token` 与 `send_started_at`；只有已开始且尚未解决的在途任务可以保留发送标记。
- 启动恢复清除旧版本遗留在 `QUEUED` 行上的发送标记与领取令牌；`QUEUED` 不存在当前进程的有效领取或 worker 发送，不能因残留标记跳过 TTL。该不变量不保证上游没有旧请求仍在处理，也不承诺 exactly-once。TTL 扫描只保护 `DISPATCHED + send_started_at > 0` 的任务，`QUEUED` 即使带有旧标记也必须按时过期；过期不会自动重开，仍须客户端显式使用相同幂等键重试。
- 进程崩溃、发送超时扫描和迟到回执继续遵循 ADR 0007：已开始发送但结果未知的任务不自动重发。
- TTL 扫描把所有 `QUEUED` 与 `send_started_at = 0` 的 `DISPATCHED` 标为 `EXPIRED`；已开始发送的 `DISPATCHED` 即使越过 TTL，也保留领取令牌，直到有界发送/领取超时将其按结果未知标为 `FAILED`，防止客户端通过 `EXPIRED` 重开而在第一次请求仍在途时重复投递。

### 5. 统一状态快照

新增平台无关的 `StatusSnapshot`，由进程启动时间、数据库、dispatcher 健康标记和通道注册表汇总：

- 公共字段为版本、运行时长、`database`、`dispatcher`、`upstream_health` 与 `upstreams`。
- `upstream_health` 只聚合启用通道；禁用通道仍列出，但不代表上游故障，没有启用通道时为 `unavailable`。
- 每个上游条目只包含 `platform`、配置别名 `account`、通道状态、可选积压数、最近错误类别和最近成功时间。
- 不包含消息正文、目标 ID、openid、凭据、内部路径或实例 ID。
- 数据库与积压查询有超时；查询失败时积压为未知，不让状态接口永久阻塞。
- `/readyz` 继续只表示数据库与 dispatcher 的进程级就绪，单个上游离线不改变其语义。
- 快照是 Rust API，供 WebUI、后续 IM `/status` 和监控复用；本 ADR 不新增公开 HTTP `/status` 路由，也不新增客户端 WebSocket 方法。

### 6. 客户端协议

客户端协议升级为 v1alpha5，新增 QQ 目标前缀约定：`c2c:<user_openid>` 与 `group:<group_openid>`。这是后续 QQ adapter 的约定，当前尚未实现该 adapter 与入队前目标校验。其他 adapter 的 `target` 继续视为不透明平台目标。协议不新增通用入站事件，`SENT` 仍只表示上游接受。

## 后果

- 真实 adapter 可以复用同一套生命周期、调度和状态展示，后续平台不需要修改网关核心。
- mock 需要迁移到新接口，但行为保持不变；现有队列、幂等、TTL 和恢复测试必须继续通过。
- adapter 必须更明确地分类错误，短期失败可以安全回队，结果未知仍保持失败关闭。
- 状态快照为 `/status` 与监控提供统一数据源，但不会扩大客户端协议或公开 HTTP 攻击面。
- 本决策不引入新依赖，不改变数据库 schema，也不实现 QQ 网络协议。

## 备选方案

- 让每个 adapter 自己重连并直接写库：会重复实现生命周期，破坏 `dispatch_token`、TTL 与未知结果边界，拒绝。
- 保留 `Result<SendOutcome { ok }>`：无法区分明确失败、可重试与结果未知，会导致真实网络下误重发，拒绝。
- 为每个平台增加独立状态接口：会破坏 `/status` 跨平台一致性，并扩大公开接口，拒绝。
