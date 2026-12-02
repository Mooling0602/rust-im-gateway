# QQ 官方机器人专项路线图

- 状态：S2 进行中（S0/S1 已确认；真实 QQ 网络 adapter 尚未实现）
- 基线：`67de15d`
- 验证基线：72 个单元测试、39 个集成测试通过，1 项文档测试忽略；真实上游、生产部署与故障验收尚未完成。
- 更新日期：2026-12-01
- 总阶段：S2 进行中（S0/S1 已确认）
- 总路线图：[docs/roadmap.md](roadmap.md)（跨平台阶段、进度与统一规范）

## 1. 目标与边界

用原生 Rust 补齐第一个真实上游 **QQ 官方机器人**，形成“客户端请求 → 持久队列 → QQ 实际送达 → 状态可查”的 MVP，并完成真实故障与生产部署验收。应用代码不得复用 Python、Node、Go 等非 Rust SDK，也不得通过外部 CLI 调用平台；允许使用 Rust crate，但新增依赖必须说明用途、体积和 feature 影响。

首个版本覆盖以下范围：

- QQ 群聊与 QQ 单聊的主动文本消息。
- 客户端 `target` 使用 `c2c:<user_openid>` 或 `group:<group_openid>`，明确区分两种场景。
- QQ WebSocket 入站仅处理 `/status`，被动回复全平台统一的基础健康摘要；不实现通用入站消息、聊天历史、富媒体或频道消息。
- `/status` 对任何可触达机器人的人开放，返回内容不含消息正文、凭据、内部路径和实例 ID。
- 生产部署同时验收 systemd user + TLS 反向代理与 NixOS 模块；部署组件可以单独选型，不强制使用 Rust。

继续沿用当前架构：单 crate、单 daemon、进程内 adapter、SQLite 短期密文队列、按 `(platform, account)` 路由、按 client token 隔离任务。入站能力不等于开放完整客户端协议，不引入账号池、租户、节点或租约。

本阶段不承诺 exactly-once。QQ 官方明确相同 `msg_id` 可能重复推送；成功响应只说明上游接受发送，不代表用户已读。断网、超时、进程崩溃与客户端重试仍可能造成重复，必须通过状态与人工核对处理。

## 2. 当前完成度与缺口

| 能力 | 当前状态 | 后续重点 |
| --- | --- | --- |
| 客户端 WS、token 鉴权、幂等、TTL、短期保留 | 已具备，协议已升级为 v1alpha5 | 实现 QQ 目标前缀校验与 adapter |
| 持久队列、公平调度、失败重试、中断恢复 | 已具备，mock 与本地服务验证通过 | 用真实网络故障验证语义 |
| 单实例锁、bootstrap 凭据恢复、有界停机 | 已具备 | 纳入真实部署回归 |
| 真实 adapter | 缺失，工厂只接受 mock；共享生命周期已实现 | 实现 QQ 网络协议与目标校验 |
| 上游在线状态 | 已区分配置禁用、连接中、在线、重连退避、错误与停机排空 | 用 QQ 真实连接验证 |
| 入站 | 未实现；统一状态快照已具备 | 仅实现 `/status`，不做通用入站事件 |
| 生产运维 | 只有早期脚本与模块 | TLS、备份恢复、监控、容量与灰度验收 |
| 文档一致性 | README、v1alpha5 与 Nix 文档均使用 `<数据库名>.bootstrap-token`；历史协议保留原文 | 后续协议继续使用数据库命名规则 |

## 3. 平台无关设计

本节是 QQ 对[总路线图第 5 节](roadmap.md#5-统一适配器规范)的落地说明。通用字段、状态、重试、安全与可观测性规则以总路线图为准；两者冲突时先修总路线图或 ADR，再同步本专项计划。

### 3.1 通道生命周期

将“构造适配器”和“适配器可用”分离，避免真实网络尚未连接就错误上报 Online：

- 配置解析阶段完成静态校验，不访问网络；`check` 继续保持离线、快速和脱敏。
- 新增异步初始化/关闭接口，由通道 supervisor 负责首次连接、认证、健康检查、退避重连与关闭。
- 通道状态至少区分配置禁用、初始化中、在线、暂时离线/重连退避、错误；具体展示文案由 WebUI 统一映射。
- 上游暂时不可用时保留 `QUEUED`，直到 TTL 或通道恢复；不要让 worker 因普通网络错误反复退出。
- 每个 HTTP/WS 调用都有连接与读写超时；关闭时停止接收新任务，取消或等待在途调用必须有明确上界。
- 共享状态增加最近错误类别、最近成功时间和积压数，作为 WebUI、日志与 `/status` 的统一数据源。

`/readyz` 继续表示进程能否提供服务，检查数据库与 dispatcher；不能因单个上游离线就判定整个进程不可用。上游健康单独暴露在 `/status` 与监控中，避免部署探针把可排队但暂时离线的通道误判为进程故障。

### 3.2 统一运行状态

新增平台无关的 `StatusSnapshot`，由现有健康标记、数据库和通道注册表汇总，供 QQ `/status`、后续 adapter 和 WebUI 复用：

- 程序版本、进程运行时长。
- `database`、`dispatcher`、`upstreams` 三个总体健康项；首版 `upstreams` 对应 QQ 连接，后续平台沿用同一字段。
- 各路由的启用状态、连接状态、当前积压数。
- 全平台固定字段与渲染格式，不包含 AppID、AppSecret、access token、client token、消息内容、内部路径或实例 ID。
- 状态读取必须有上界；任何单一查询失败都不能让 `/status` 永久阻塞。
- `/status` 不经过客户端 token 鉴权，因为入口是 QQ 入站事件；访问范围按用户确认开放，但必须限流、去重并拒绝超长或异常输入。

### 3.3 发送结果与重试

保留 `SendOutcome`，增加结构化分类，至少覆盖：

- 成功：记录上游消息 ID 与 trace ID，`SENT` 只表示上游接受。
- 明确失败：参数、权限、目标不存在、内容违规、拒收、主动消息额度耗尽等，不自动重试。
- 暂时失败：429、限流、部分 5xx、连接重置等，按 `Retry-After` 与退避策略重试，仍受任务 TTL 和最大尝试次数约束。
- 结果未知：请求可能已到达上游但响应丢失，或进程在标记前崩溃；沿用现有 `FAILED` 提示客户端用相同幂等键重开的策略，不能自动重发。

QQ 的 `msg_id + msg_seq` 是平台去重机制，但不能替代本网关的幂等键；被动回复的 `msg_seq` 必须对同一事件单调分配，并在补发时保持稳定。主动文本没有与网关幂等键等价的持久去重保证，因此真实故障验收必须明确这一点。

## 4. QQ 官方机器人实现

### 4.1 凭据与连接

- 使用开放平台 AppID 与 AppSecret 获取 access token；请求为 `POST https://api.bot.qq.com/app/getAppAccessToken`，失败可能返回 HTTP 200，必须检查响应体业务码。
- access token 当前生命周期通常为 7200 秒，在过期前主动刷新；并发刷新只允许一个请求，刷新失败进入有界退避。
- API 使用 `Authorization: QQBot <access_token>`；沙箱与正式环境使用不同基座，必须由配置明确选择，禁止按错误码猜测环境。
- 上游凭据只保存在进程内，不写入 SQLite、日志、WebUI 或 `check` 输出；NixOS 通过 `environmentFile` 注入，普通部署通过权限 0600 的环境文件注入。
- 配置校验不解析或打印秘密；无效配置只报告字段名与原因，不回显秘密值。

### 4.2 主动文本发送

- 群聊：`POST /v2/groups/{group_openid}/messages`。
- 单聊：`POST /v2/users/{user_openid}/messages`。
- 请求使用 `msg_type = 0` 与 `content`，不启用 Markdown、媒体、卡片、互动召回或流式参数。
- 客户端 `target` 严格解析为 `c2c:<openid>` 或 `group:<openid>`；openid 必须进行 URL 路径编码，拒绝空值、额外前缀、控制字符与超长值。
- 尊重主动消息的 Bot、接收方与每日额度；首版采用保守的串行发送与本地限流，收到 429 时按平台 `Retry-After` 或固定退避让出 worker。
- 不因为限流把任务标为最终失败；等待期间状态保持 `QUEUED`，超过 TTL 才 `EXPIRED`。
- 将 HTTP 状态与 `err_code` 组合分类；不得依赖可能变化的 `message` 文本识别错误。
- 记录平台 `trace_id` 与消息 ID，但日志只记录任务 ID、路由、错误类别和 trace ID，不记录正文、openid 或凭据。

### 4.3 入站 `/status`

- 原生 Rust 连接 QQ WebSocket Gateway，实现 Hello、Identify、Heartbeat/ACK、Reconnect、Resume 和 Invalid Session。
- 只订阅 `GROUP_AND_C2C_EVENT`（`1 << 25`），使用 `[0, 1]` 单分片；未获得该 intent 权限时明确报错，不静默降级。
- 处理 `GROUP_AT_MESSAGE_CREATE` 与 `C2C_MESSAGE_CREATE`，忽略附件、ARK、引用和非文本消息。
- 只对去除首尾空白后等于 `/status` 的文本回复；其他消息不产生业务动作，也不记录正文。
- 群聊使用事件中的 `group_openid` 与 `msg_id` 回复；单聊使用 `author.user_openid` 与 `msg_id` 回复；`msg_seq` 固定为 1。
- 以事件 ID 或消息去重键做短期内存去重，补发时复用原回复序号；重连恢复窗口有限，过期事件直接忽略。
- `/status` 回复也经过发送限流；失败只记录错误类别，不循环重发，不创建出口任务或聊天历史。
- 机器人被下架、封禁、失去 intent 权限或鉴权失败时停止重连并显示明确错误，避免无限重试。

## 5. 协议与配置变更

客户端协议从 v1alpha4 升到 **v1alpha5**，代码常量、文档、测试与握手同步更新：

- `message.send` 的通用结构不变；协议文档新增 QQ 的 `target` 前缀约定。
- 明确 QQ 主动文本只支持 `c2c:` 与 `group:`，不支持频道、富媒体或 Markdown；其他 adapter 可继续使用原有纯 `target`。
- `SENT` 含义继续明确为“上游接受”，不承诺已读或 exactly-once。
- 保留现有错误码；只有新增不可兼容的错误语义时才新增错误码。
- 不增加通用入站事件或 `/status` 的客户端 WS 方法；QQ `/status` 是上游机器人命令，不是下游协议。

QQ 通道配置放在现有 `options` 中，字段保持简单且可静态校验：

- `app_id`：非秘密，但也不在运行状态中展示。
- `app_secret_env`：环境变量名，默认 `IM_GATEWAY_QQ_APP_SECRET`；值只从进程环境读取。
- `environment`：`sandbox` 或 `production`，默认 `sandbox`，避免误发真实消息。
- 可选 `api_base` / `gateway_url` 仅供 Rust 本地契约测试或显式网络代理使用；生产校验限制为 HTTPS/WSS 或 loopback HTTP/WS，并禁止将秘密发送到非官方地址。
- 可配置发送超时与限流参数，但必须设置上下界；默认值偏保守。

修复文档中 bootstrap 文件名：协议、README、Nix 文档统一为数据库旁 0600 的 `<数据库名>.bootstrap-token`，不再使用 `bootstrap-client-token`。

## 6. 里程碑与验收

### M0：范围冻结与文档契约

交付：QQ adapter ADR、统一状态模型说明、v1alpha5 协议差异、配置示例与文档纠偏。

验收：用户审核 ADR 和协议原文；`cargo fmt --all --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test` 通过；文档不包含真实 AppID、AppSecret、openid 或真实地址。

### M1：真实通道生命周期

交付：异步 Initialize/Shutdown、连接状态机、重连退避、调用超时、结构化发送结果、统一状态快照与 WebUI 展示；`/readyz` 保持进程级语义。

当前进度：最小实现已完成；在途超时、重开、TTL 与旧版遗留队列的发送标记不变量已修复，待 QQ 真实连接继续验证。

验收：模拟连接失败、退避、恢复、关闭、超时与慢调用；mock 回归全绿；单通道离线不会拖垮 dispatcher 或其他通道；关闭有明确上界；状态查询不会泄漏秘密。

### M2：QQ 群聊与单聊主动发送

当前状态：共享生命周期与协议握手已完成，QQ 网络 adapter、access token 与目标前缀校验尚未实现。

交付：原生 Rust HTTP 客户端封装、token 刷新、openid 前缀解析、文本发送、限流、错误分类与契约测试。

验收：本地 Rust HTTP 服务覆盖 token 业务错误、HTTP 200 失败体、群聊/单聊路径、路径编码、429、401 刷新、5xx、超时、错误 JSON 与 trace ID；无真实网络也可运行；依赖与 TLS feature 经用户确认；`cargo test` 全绿。

### M3：入站 `/status`

交付：QQ WebSocket 连接、心跳、Identify/Resume、事件去重、`/status` 被动回复与限流；后续平台直接复用 `StatusSnapshot`。

验收：本地 Rust WS 服务覆盖 Hello、鉴权、心跳超时、Resume、Invalid Session、重复事件、非 `/status` 忽略、群聊/单聊回复、回复失败与无限重连防护；真实 QQ 群聊和单聊各收到一次 `/status` 健康摘要；响应不含秘密、正文、路径或实例 ID。

### M4：真实故障验收与灰度

在用户提供的真实 QQ 测试凭据、测试群和测试用户上执行，所有消息带可识别测试标识：

1. 客户端发送群聊与单聊文本，核对 QQ 实际接收，再以相同幂等键重发，确认没有第二次入队。
2. 注入断网、DNS 失败、连接超时、响应丢失与进程 SIGKILL，验证确定未发送回队、结果未知失败、恢复后可查询和人工重开。
3. 触发 429、每日额度或权限错误，验证退避、TTL 到期、最终错误分类和日志可诊断性。
4. 执行正常重启与频繁重启，验证 dispatcher、QQ 连接、token 刷新、WebSocket Resume 和凭据文件。
5. 小流量灰度至少 24 小时，记录送达延迟、积压、错误分类、重复情况与数据库增长；未达预期不扩大范围。

验收：每个场景有测试记录与证据；没有自动重发结果未知任务；真实 `/status` 与监控一致；失败原因能由错误类别和 trace ID 定位；不把 mock 的 `SENT` 当作真实送达证明。

### M5：生产部署与运维闭环

交付：systemd 与 NixOS 两套可复现部署说明、TLS 反代示例、QQ 秘密注入、日志脱敏、备份恢复、监控告警、容量与升级回滚流程。

验收：

- 生产配置强制 HTTPS/WSS；WebUI 启用安全 cookie；裸 HTTP 不暴露到公网。
- `check`、unit 日志、Nix store 和错误信息均不含秘密；配置文件权限正确。
- 同时备份 SQLite 与 master key，在隔离目录恢复并验证队列、token 和 `/status`。
- 监控覆盖进程存活、数据库、dispatcher、QQ 连接、积压、TTL 过期、失败类别与 429；告警可通过测试事件触发。
- 在 systemd 与 NixOS 上分别完成启动、停止、升级、回滚和恢复演练；记录实测结果，不以仅求值代替部署验收。
- 用保守容量样本验证 SQLite WAL、队列积压、内存与日志增长，给出可复现的容量上界。

## 7. 依赖策略

- 不使用非 Rust SDK、外部 bot 进程、Python/Node/Go 包或平台 CLI。
- 优先复用现有 Rust 依赖：`tokio-tungstenite` 用于 QQ WebSocket；HTTP 客户端优先评估 `reqwest` 的 `rustls` 与 `json` feature，避免引入 OpenSSL。
- 新增依赖前在对应里程碑说明用途、编译时间、运行时体积与 feature；由用户审核后更新 `Cargo.toml` 和 `Cargo.lock`。
- TLS 证书校验不得关闭；测试注入通过受控的 Rust 本地服务或显式测试配置完成，不修改生产验证逻辑。
- Nix 同步锁定依赖并验证运行时闭包；若引入原生 TLS 或系统库，必须更新构建输入与说明。

## 8. 风险与待确认项

- QQ 开放平台接口、错误码和 intent 权限会变化；实现时以当时官方文档与真实账号权限为准，保留可升级的解析层。
- 主动消息受认证类型、接收方开关、每日额度和平台风控影响；本地限流不能保证平台一定接受。
- `/status` 公开可访问，必须限制响应大小、频率和数据字段，不能成为探测内部拓扑的接口。
- 入站补发与被动回复次数有限，不能把 QQ 事件当作可靠消息队列。
- systemd 与 NixOS 的真实部署验收需要目标主机或虚拟机；当前本机验证不能替代 NixOS 启动验收。
- 真实凭据、AppID、openid 和测试目标只在用户提供的安全环境中使用，不写入仓库、日志或计划文档。

## 9. 每轮交付规则

每轮按“实现 → 审查 → 修复 → fmt/clippy/test → 用户审核提交信息 → 提交（不推送）→ 构建与部署验证”的顺序推进。涉及协议、状态字段、数据库 schema 或架构边界的变更先完成 ADR 与协议文档；提交信息使用英文 Conventional Commits，少于 100 词。真实服务重启和故障注入单独征求用户确认，不将测试注入直接作用于生产实例。

## 10. 官方参考

- [获取访问凭证](https://bot.qq.com/wiki/develop/api-v2/dev-prepare/access-token.html)
- [API 调用指南](https://bot.qq.com/wiki/develop/api-v2/dev-prepare/api-call-guide.html)
- [消息收发概述](https://bot.qq.com/wiki/develop/api-v2/server-inter/message/overview.html)
- [发送群聊消息](https://bot.qq.com/wiki/develop/api-v2/autogen/api/v2_groups_group_openid_messages.post.html)
- [发送单聊消息](https://bot.qq.com/wiki/develop/api-v2/autogen/api/v2_users_user_openid_messages.post.html)
- [WebSocket 方式](https://bot.qq.com/wiki/develop/api-v2/dev-prepare/event-emit/websocket.html)
- [通用数据结构与 Intents](https://bot.qq.com/wiki/develop/api-v2/dev-prepare/event-emit/payload.html)
- [错误与调试](https://bot.qq.com/wiki/develop/api-v2/openapi/error/error.html)
