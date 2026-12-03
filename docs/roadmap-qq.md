# QQ 官方机器人专项路线图

- 状态：S2 本地实现完成，待验收（S0/S1 已确认；真实 QQ 端到端与生产验收未开始）
- 基线：`a1df885`（QQ 实现尚未提交）
- 验证基线：232 个单元测试、114 个集成测试与 22 个前端脚本测试通过，1 项文档测试忽略；51 项 QQ 离线契约与 21 项 WebUI QQ 集成测试包含在集成测试中。真实上游、生产部署与故障验收尚未完成。
- 更新日期：2026-12-03
- 总阶段：S2 本地实现完成，待验收（S0/S1 已确认）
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
| 客户端 WS、token 鉴权、幂等、TTL、短期保留 | 已具备，协议保持 v1alpha5；QQ 目标入队前校验已实现 | 真实 QQ 发送与故障验收 |
| 持久队列、公平调度、失败重试、中断恢复 | 已具备，mock 与本地服务验证通过 | 用真实网络故障验证语义 |
| 单实例锁、bootstrap 凭据恢复、有界停机 | 已具备 | 纳入真实部署回归 |
| 真实 adapter | 原生 Rust QQ HTTP/WS、token、限流、重连与目标编码已实现 | 真实 QQ 连接与故障矩阵 |
| 上游在线状态 | 已区分配置禁用、连接中、在线、重连退避、错误与停机排空 | 用 QQ 真实连接验证 |
| 入站 `/status` | QQ WebSocket、去重、60 分钟被动回复窗口与统一状态快照已实现 | 真实群聊/单聊各验收一次 |
| WebUI QQ 凭据 | 官方扫码、App ID/Secret 手动配置、撤销 tombstone 与热更新已实现 | 真实扫码绑定与运维演练 |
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

- 使用开放平台 AppID 与 AppSecret 获取 access token；请求为 `POST https://api.bot.qq.com/app/getAppAccessToken`，失败可能返回 HTTP 200，必须检查响应体业务码。当前官方 `sandbox` 与 `production` 共用 `https://api.bot.qq.com` 基座，environment 只作为账号权限语义标记。
- access token 当前生命周期通常为 7200 秒，在过期前主动刷新；并发刷新只允许一个请求，刷新失败进入有界退避。
- Gateway 发现接口收到 401 时也使对应旧 token 失效，单次刷新后重试一次；第二次 401 明确进入认证错误，其他非 200 不触发刷新。普通重连与 Resume 降级重新发现 Gateway 时保留该分类，终态错误立即上报断开并停止重连。可重试的发现错误优先遵守 `retry_after`，等待可被关闭中断。
- token 缓存代次随获取时的 token 一起传递，成功发布即递增；迟到旧 401 只有同时匹配 token 值与缓存代次才能使其失效，同值刷新不会误清新缓存。
- API 使用 `Authorization: QQBot <access_token>`；显式端点只允许官方 HTTPS/WSS 或 loopback HTTP/WS，禁止按错误码猜测环境。
- 上游凭据不写入 SQLite、日志、WebUI 或 `check` 输出。初始秘密可由 NixOS `environmentFile` 或权限 0600 的环境文件注入；WebUI 绑定后保存到 canonical 数据库路径派生的 0700 专用目录下 0600 记录，运行期记录优先于 static/env，disabled tombstone 在重启后仍优先。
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

- 原生 Rust 连接 QQ WebSocket Gateway，实现 Hello、Identify、Heartbeat/ACK、Reconnect、Resume 和 Invalid Session。Hello 与 READY/RESUMED 等待阶段的 Close 帧同样按关闭码分类，终态错误立即停止；Identify/Resume 握手取 token 临时失败保留会话并在退避后重试，首次握手向 supervisor 保留平台等待时间；Resume 降级 Identify 前重新发现 Gateway 并检查额度，替代连接完成 READY 前临时失败仍保留旧会话供下次 Resume。
- 兼容官方 `RESUMED.d = ""`，握手期间处理补发事件并推进序号；Resume 降级 Identify 后继续使用新连接。普通重连通过进程内软事件更新 `RECONNECTING` / `ONLINE`，不重建 worker；Gateway 额度按毫秒等待，首次长等待由 supervisor 退避且可被停机打断。
- 只订阅 `GROUP_AND_C2C_EVENT`（`1 << 25`），使用 `[0, 1]` 单分片；未获得该 intent 权限时明确报错，不静默降级。
- 处理 `GROUP_AT_MESSAGE_CREATE` 与 `C2C_MESSAGE_CREATE`，忽略附件、ARK、引用和非文本消息。
- 只对去除首尾空白后等于 `/status` 的文本回复；其他消息不产生业务动作，也不记录正文。
- 群聊使用事件中的 `group_openid` 与 `msg_id` 回复；单聊使用 `author.user_openid` 与 `msg_id` 回复；`msg_seq` 固定为 1。
- 以 `d.id` 做短期内存去重，固定 `msg_seq = 1`；事件必须含 RFC3339 `timestamp`，拒绝缺失、非法、超过 60 分钟或明显未来时间，不改发主动消息。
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

- `app_id`：非秘密元数据；运行期记录中的 AppID 覆盖静态值，首次绑定可省略静态 AppID。
- `app_secret_env`：环境变量名，默认 `IM_GATEWAY_QQ_APP_SECRET`；仅在没有运行期记录时读取。
- `environment`：`sandbox` 或 `production`，默认 `production`；两者共用当前官方基座。
- 可选 `api_base` / `gateway_url` 仅供 Rust 本地契约测试；只允许官方 HTTPS/WSS 或 loopback HTTP/WS，禁止将秘密发送到其他地址。
- 可配置发送超时与限流参数，但必须设置上下界；默认值偏保守。

修复文档中 bootstrap 文件名：协议、README、Nix 文档统一为数据库旁 0600 的 `<数据库名>.bootstrap-token`，不再使用 `bootstrap-client-token`。

## 6. 里程碑与验收

### M0：范围冻结与文档契约

交付：QQ adapter ADR、统一状态模型说明、v1alpha5 协议差异、配置示例与文档纠偏。

验收：用户审核 ADR 和协议原文；`cargo fmt --all --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test` 通过；文档不包含真实 AppID、AppSecret、openid 或真实地址。

### M1：真实通道生命周期

交付：异步 Initialize/Shutdown、连接状态机、重连退避、调用超时、结构化发送结果、统一状态快照与 WebUI 展示；`/readyz` 保持进程级语义。

当前进度：共享生命周期、分代次热更新与提交门禁已完成；扫码由服务端后台自动提交，最终 lease 授权与凭据原子改名线性化；在途超时、重开、TTL、旧版遗留队列、发送起点/停止线性化、会话失效与单路由恢复均有离线测试。

验收：模拟连接失败、退避、恢复、关闭、超时与慢调用；mock 回归全绿；单通道离线不会拖垮 dispatcher 或其他通道；关闭有明确上界；状态查询不会泄漏秘密。

### M2：QQ 群聊与单聊主动发送

当前状态：原生 Rust HTTP/WS adapter、access token、目标前缀校验、限流与错误分类已实现；51 项 QQ 离线契约测试通过，待真实 QQ 验收。

交付：原生 Rust HTTP 客户端封装、token 刷新、openid 前缀解析、文本发送、限流、错误分类与契约测试。

验收：本地 Rust HTTP 服务覆盖 token 业务错误、HTTP 200 失败体、群聊/单聊路径、路径编码、429、401 刷新、5xx、超时、错误 JSON 与 trace ID；无真实网络也可运行；依赖与 TLS feature 经用户确认；`cargo test` 全绿。

### M3：入站 `/status`

交付：QQ WebSocket 连接、心跳、Identify/Resume、事件去重、`/status` 被动回复与限流；后续平台直接复用 `StatusSnapshot`。

当前状态：离线实现与契约测试已完成；真实群聊和单聊 `/status` 尚未验证。

验收：本地 Rust WS 服务覆盖 Hello、鉴权、心跳超时、Resume、Invalid Session、重复事件、非 `/status` 忽略、群聊/单聊回复、回复失败与无限重连防护；真实 QQ 群聊和单聊各收到一次 `/status` 健康摘要；响应不含秘密、正文、路径或实例 ID。

### 4.4 WebUI 扫码凭据生命周期

- 手机确认属于用户明确选择的绑定动作；服务端后台轮询器在独立任务中获取、验证并保存凭据，不依赖页面保持打开、可见或浏览器定时器继续执行。扫码前已提示可能断服并轮换旧 Secret，已有绑定的换绑确认在生成二维码时提交，并覆盖本次任务。
- 创建时保存会话 ID、CSRF 摘要、管理员名、路由、revision、会话绝对到期时间与停机订阅，不保存原始 CSRF。后台提交复核会话、任务归属、路由 revision 和撤销状态；严格 Origin 与动作 CSRF 已在创建请求中校验，凭据只在服务端解密，不返回浏览器。
- 页面只读展示 `saving` 与安全错误；失败后仅在管理员显式点击时重试，普通轮询不会重复请求上游。验证失败保留旧绑定与 TTL 内完成凭据；并发提交互斥，成功落盘后才清除任务。已完成且提交失败、但已不在提交中的任务可由管理员显式重新生成二维码；等待或保存中的任务不可替换。
- token 验证后在会话读锁内重新读取会话存在性、到期时间与 CSRF 摘要，覆盖验证期间自然过期；会话查询故障归类为内部错误，不能误报为注销。lease 的最终 TTL、会话到期、停机与一次性提交许可检查在 `COMMIT_LOCK` 内、临时文件写入与 `fsync` 完成后、原子 rename 前同步完成。检查通过后必须向前提交，logout、停机或请求取消不能回滚已改名记录。授权拒绝清理临时秘密并完整恢复旧绑定；提交后的前向恢复只取消 revision 早于提交结果的旧任务，保护新 revision 下刚创建的二维码。
- 临时秘密在授权前已经 durable，不能把临时文件存在视为提交证据。授权成功后、rename 前写入绑定数据库身份、路由、revision、临时内容与替换前正式内容摘要的 0600 sidecar；无匹配 sidecar 的临时内容在重启时销毁且绝不提升，损坏或不匹配的 sidecar 保留证据并 fail closed。授权到 sidecar durable 之间崩溃只丢失这次未标记写入，不能绕过会话、TTL、停机或提交许可。
- 扫码创建槽位必须随创建 future 的取消、中止、超时或失败可靠释放，不能依赖 future 继续执行到清理分支；后续创建可立即重试，创建限流仍按实际尝试计数。旧创建的迟到响应不得清除新槽位、写入新任务或覆盖绑定。
- 无浏览器请求、页面关闭或冻结时完成扫码必须由服务端自动保存；失败重试、验证中 logout、会话过期、停机、最终提交跨越 TTL 与替代任务竞争必须纳入回归；过期或失败任务仍由管理员显式重新生成，不能无期限刷新。

### M5：真实故障验收与灰度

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

本次新增或提升的直接依赖：

| 依赖 | 用途 | feature 与体积影响 |
| --- | --- | --- |
| `reqwest 0.12` | QQ HTTP 与 token | 仅 `rustls-tls`、`json`，关闭默认 feature、压缩、cookie、代理与原生 TLS；引入 Rustls 运行时闭包 |
| `tokio-tungstenite 0.29` | QQ WebSocket | 从开发依赖提升为运行时依赖，启用 `rustls-tls-webpki-roots`；复用既有 tungstenite 类型 |
| `aes-gcm 0.10` | 扫码 AppSecret 解密 | 纯 Rust，无系统加密库 |
| `qrcodegen 1.8` | 服务端二维码 SVG | 纯 Rust，避免图片库与外部二维码服务 |
| `bytes 1` | HTTP 请求体持有零化 owner | 复用 reqwest 已有依赖，避免秘密正文的额外非零化副本 |
| `zeroize 1` | 秘密与临时缓冲区清零 | 复用锁文件已有 crate |

2026-12-03 本机 x86_64-linux 证据：`cargo fmt --all --check`、`cargo clippy --locked --all-targets --offline -- -D warnings`、`cargo test --locked --offline`、`node --test tests/frontend/*.test.mjs` 与 `cargo build --release --locked --offline` 全部通过；232 个单元测试、114 个集成测试与 22 个前端脚本测试通过，1 项文档测试忽略；最终 `target/release/im-gateway` 为 16,793,784 字节（未剥离符号）。`cargo tree -e normal --depth 1 --offline` 与 reqwest feature 图确认仅上述直接依赖变化，TLS 路径为 Rustls，无 OpenSSL 或非 Rust SDK。

仓库自带 `.nix-portable/bin/nix` 可用；`flake metadata --offline` 与最终源码副本的 `packages.x86_64-linux.default.drvPath` 求值通过。完整 `nix build` 仍受本机环境阻塞：portable Nix 数据库把输入登记为 `/nix/store/...`，宿主 `/nix` 不存在或不可写；改为仓库 store 绝对路径时 Nix 又无法匹配锁文件中的规范路径，尝试在一次性 bwrap/tmpfs 命名空间映射 `/nix` 则被 `mkdir`/`mount proc` 权限拒绝。该阻塞不影响 Cargo 门禁，但不宣称 Nix 构建或运行时闭包已通过；需在可写 `/nix` 或允许用户命名空间的 Nix 主机复跑，真实部署仍属 S4/S5 验收。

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

## 11. 变更记录

| 日期 | 变更 |
| --- | --- |
| 2026-12-01 | 建立 QQ 专项计划，冻结 S0/S1 范围与协议契约 |
| 2026-12-02 | ADR 0009 获批；QQ HTTP/WS、目标校验、`/status`、WebUI 扫码/手动凭据、运行期秘密与分代次热更新完成本地实现；177 单测、85 集成测试通过，含 36 项 QQ 契约与 7 项 WebUI QQ 测试，S2 待验收，S3–S5 未开始；Nix 派生求值通过，完整构建受本机 `/nix` 与命名空间权限阻塞 |
| 2026-12-02 | 修复独立复审的六项 WebSocket 问题：`RESUMED` 空 payload、补发事件与序号、Identify 降级连接所有权、首次 Invalid Session 后的初始化通知、Gateway 毫秒额度与长等待、普通重连状态；新增软重连生命周期事件及 Hold/停机/代次回归测试 |
| 2026-12-02 | 修复握手失败处理：Hello/READY/RESUMED 阶段按关闭码分类并停止终态重试，Resume 降级前重新发现并检查 Gateway 额度，保留失败会话、隔离降级状态；补充终态关闭码与额度耗尽回归测试 |
| 2026-12-02 | 修复 Gateway 发现接口 401 后不刷新缓存 token 的问题；复用 single-flight 单次刷新重试，第二次 401 明确认证失败；缓存代次随 token 传递并每次发布递增，迟到旧 401 不能误失效同值新刷新；补充刷新成功、重复 401、非 401 不回退与同值刷新并发契约测试 |
| 2026-12-02 | 修复普通重连与 Resume 降级重新发现 Gateway 时终态认证错误仍被无限重试的问题；终态错误上报 `Disconnected` 并退出 runner，补充刷新后仍返回 401 的两条生命周期回归测试 |
| 2026-12-03 | 修复 Identify/Resume 握手取 token 临时失败丢失可恢复会话的问题，首次握手保留可重试错误与 `retry_after`；Gateway 发现重试优先遵守平台等待且可被关闭中断；补充令牌刷新失败与等待中断回归测试 |
| 2026-12-03 | 按用户确认将手机扫码后的自动凭据获取、验证与保存定为正式语义；换绑确认在生成二维码前完成，自动轮询不再二次确认；同步 ADR、README 与 WebUI 提示。修复扫码创建 future 取消后槽位永久占用的 P2，取消时同步释放创建许可，迟到结果不得污染新任务；补充创建取消后重建与后台先完成再轮询的回归测试 |
| 2026-12-03 | 修复后台页面跳过自动提交与非 2xx 静默停止：仍打开的页面在后台继续提交，关闭页面不承诺自动保存；提交失败显示脱敏错误和重试入口，验证失败保留完成凭据，并发提交互斥且成功落盘后才清理任务；补充前端、提交失败恢复与 lease 生命周期回归 |
| 2026-12-03 | 修复浏览器后台或冻结导致自动保存不可靠：服务端轮询完成后由独立任务验证保存，页面只读状态并在显式重试时提交；修复最终检查到 rename 的 TTL 竞态、手动重试网络失败静默停止与非认证错误误报拒绝；失败任务可显式重建，新 revision 二维码不被旧提交清理，未授权临时凭据在崩溃恢复时不得转正；补充隐藏页面、最终授权竞态、会话到期与错误分类回归 |
| 2026-12-03 | 收口扫码复审边界：授权 sidecar 删除失败时截断并 fsync，避免已报告失败的写入被恢复；路由恢复失败仍清理旧 revision 扫码任务；上游过期状态不再被只读视图误报为等待；修复 IPv6 Origin/Host 规范化导致敏感 POST 全部拒绝的问题；补充崩溃恢复、恢复失败、上游过期与 IPv6 同源回归 |
