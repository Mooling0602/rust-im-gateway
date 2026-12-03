# ADR 0009：QQ 官方机器人适配器与 WebUI 单账号登录

- 状态：已接受（2026-12-02 用户明确批准）
- 日期：2026-12-02
- 修订：2026-12-03 明确手机确认后由服务端后台任务自动提交、原子落盘前的最终授权、扫码创建请求的取消安全要求、扫码区域的 JSON 增量轮询、会话过期主动清理、扫码登记与 logout 的原子边界以及无凭据存储时拒绝扫码、手动配置与撤销
- 相关：ADR 0003、ADR 0006、ADR 0007、ADR 0008、客户端协议 v1alpha5、QQ 专项路线图

## 背景

共享生命周期、发送结果分类、持久队列和统一状态快照已经实现，但真实 QQ 网络协议、扫码绑定和凭据管理仍然缺失。用户要求首版同时支持 QQ 群聊与单聊主动文本、入站 `/status`，并在 WebUI 中同时提供官方扫码登录和 App ID/App Secret 配置；所有应用代码必须是原生 Rust，不引入非 Rust SDK、外部 bot 进程或平台 CLI。

真实平台暂定单平台单账号：`mock` 可以配置多个账号，其他平台在同一份配置中只能有一个账号。QQ 的账号配置别名、AppID、AppSecret 和 openid 是不同概念，不能互相替代。首版不实现多账号池、租户、节点或租约。

## 决策

### 1. 单账号与配置边界

- 非 `mock` 平台的账号唯一性以 `platform` 为准，不按 adapter 名称或凭据判定；配置校验在启动前拒绝重复平台，`check` 与 `server` 使用同一规则。
- QQ 路由继续使用现有 `platform = "qq"`、`account = "<配置别名>"`、`adapter = "qq"` 和 `options`，不新增账号数据库表。运行期 WebUI 只修改这一条 QQ 路由的凭据与启用状态，不创建或删除其他平台路由。
- `options` 只保存非秘密元数据：`app_id`、`app_secret_env`、`environment`、发送与重连参数、显式测试端点。AppSecret 的实际值不进入 `Config`、`ChannelConfig.options`、SQLite、日志、`check` 输出或 WebUI 响应。
- 显式 `api_base` / `gateway_url` 只允许官方 HTTPS/WSS 基座或 loopback HTTP/WS 契约服务；拒绝其他远端覆盖地址，避免把凭据发送到用户配置的第三方主机，也不能通过该配置关闭生产 TLS 校验。
- 当前官方文档自 2026-08-10 起统一使用 `https://api.bot.qq.com`，不再把旧沙箱域名作为默认地址。`environment = "sandbox" | "production"` 保留为语义标记，但两者使用同一现行官方基座；是否启用测试机器人由账号权限决定。若平台重新提供独立官方沙箱域名，再显式增加映射。
- `app_secret_env` 默认 `IM_GATEWAY_QQ_APP_SECRET`，用于无 WebUI 秘密文件时的环境变量注入。秘密文件是 WebUI 绑定后的运行期来源，按数据库身份隔离，不写入 Nix store。
- QQ 路由可以处于“未绑定”状态：没有运行期记录、AppID 或环境变量秘密时注册为 `DISABLED`，WebUI 仍可发起首次绑定；有 AppID 但缺少秘密时注册为 `ERROR`。重新绑定或手动启用会覆盖禁用记录，恢复为启用状态。
- `check`、`server` 与 WebUI 使用同一份 typed validator；按 platform 拒绝两个及以上非 mock 账号，要求 `platform = "qq"` 与 `adapter = "qq"` 配对。QQ options 使用 typed schema 与 `deny_unknown_fields`，明确拒绝 `app_secret`、`token` 等秘密键，并校验 AppID、环境变量名、枚举与数值边界；`check` 只解析静态配置，不读取秘密值、不联网。

### 2. WebUI 单 QQ 账号登录

- 仅已认证管理员可访问 QQ 账号页面和操作；所有变更要求有效管理员会话、匹配的 CSRF 令牌和严格同源校验，并复用登录限流与审计机制。敏感 POST 必须有且仅有一个非 `null` Origin，其规范化 scheme、host、port 与预期公开来源一致：优先使用非秘密配置 `webui.public_origin`，否则由 `secure_cookies` 选择 `https` 或 `http` 并与 Host、默认端口规范化后比较；非 loopback 的敏感变更禁止明文 HTTP。缺少或畸形 Origin 拒绝，不修改现有登录接口对非浏览器客户端的兼容规则。QQ 页面与所有变更响应设置 `Cache-Control: no-store`。
- 页面提供两种互斥入口：官方扫码绑定与手动填写 App ID/App Secret。扫码和手动保存最终写入同一份秘密记录、触发同一条换绑流程。
- 扫码、手动绑定与撤销都要求文件数据库提供持久化凭据存储。使用内存数据库时页面不展示扫码创建、手动配置与撤销入口；直接提交创建、手动或撤销请求也在暂停路由、访问上游或写入撤销记录之前被拒绝，避免操作完成后才发现无法保存。
- 手动保存前调用 QQ token 接口验证凭据；验证通过才替换当前凭据。验证失败时保留旧绑定与旧通道，不回显秘密或平台原始错误。
- 扫码可能轮换机器人 AppSecret，已有绑定时页面必须在生成二维码前明确提示“继续操作会断开当前服务并接入所选机器人”，并要求管理员确认；确认覆盖本次扫码任务。手机确认后，daemon 的后台轮询器在独立任务中自动获取凭据、验证并保存，不再要求二次点击，也不依赖浏览器页面保持打开、可见或定时器继续执行；页面关闭、冻结或浏览器丢弃都不影响服务端提交。页面只负责展示状态与提供显式重试。不承诺扫码不会重置旧密钥。
- 扫码任务只保存在 daemon 内存并绑定发起管理员会话：每路由最多 1 个活动任务，全进程最多 1 个，每 10 分钟最多创建 3 个任务，每 2 秒轮询一次，单任务 TTL 10 分钟；过期或取消后必须由管理员显式重新发起，不无期限刷新。创建请求被调用方取消、中止、超时或失败时，创建槽位必须随 future 的取消可靠释放，后续管理员可重新创建；创建限流仍按实际尝试计数，迟到的创建响应不得清除新槽位或覆盖新任务。二维码由服务端用纯 Rust 生成 SVG，不依赖第三方二维码图片服务；AES 密钥只留在服务端，AppSecret 解密后直接进入秘密存储，不返回浏览器。
- 扫码页普通状态请求使用 `Accept: application/json`，返回 `{revision, qr}`；页面只更新扫码状态区域，不整页刷新，不重置手动配置表单的输入、确认勾选、焦点或选择范围。二维码以服务端生成的 `data:image/svg+xml;base64` data URL 通过 `<img>` 呈现，不把 SVG 当文本或注入 DOM；状态、保存中、失败、可重试性、过期与版本变化都必须有安全展示。显式重试保持原提交流程并返回 HTML 成功页，只有显式重试成功才允许整页刷新；无 JSON 能力的旧客户端仍使用 HTML 响应。任务成功自动保存后显示“可能已保存”并提示刷新，revision 变化时停止旧版本轮询，避免隐藏字段永久陈旧。
- 会话绝对到期时间由创建时捕获。活动任务与正在创建的请求各自持有按会话到期时间触发的 watchdog，无需浏览器或数据库请求即可移除过期任务、作废提交许可、停止 poller 并释放槽位；TTL 先到仍保留 `Expired` 状态视图，会话到期则移除任务。watchdog 只按内部任务身份与取消代次匹配，不得误删同会话的新任务。保存中到期不中止已启动的提交任务，由最终门禁拒绝或在已取得提交权后向前完成。
- 扫码协议采用腾讯官方 connector 公开的 create/poll 流程，以 `@tencent-connect/qqbot-connector 1.2.0` 的发布产物为取证基线，仅记录线协议，不复制或复用其代码：`POST https://q.qq.com/lite/create_bind_task` 发送 `{"key":"<base64 的 32 随机字节>"}`，要求 HTTP 200、`retcode = 0` 且 `data.task_id` 非空；二维码为 `https://q.qq.com/qqbot/openclaw/connect.html?task_id=<编码值>&source=<编码值>&_wv=2`；`POST https://q.qq.com/lite/poll_bind_result` 发送 `{"task_id":"..."}`，`data.status` 的 `0/1` 继续等待、`2` 完成、`3` 过期。完成时要求非空 `bot_appid` 与 `bot_encrypt_secret`，`user_openid` 可忽略；AES-256-GCM 密文 base64 解码后为 12 字节 nonce、密文、16 字节 tag，无 AAD，解密结果为 UTF-8 AppSecret。
- 该底层接口没有稳定的官方公开文档，因此解析层必须隔离并锁定参考版本；只忽略未知附加字段，关键字段缺失、未知状态、认证失败、非法 base64/UTF-8 或认证标签失败都 fail closed。扫码凭据与手动配置一样先通过 token 验证，每个上游任务最多成功提交一次；验证或提交请求失败、被取消时，仍在 TTL 内的原任务保留完成凭据，允许管理员显式重试，且同时只能有一次在途提交。后台任务与页面共用同一个 lease 和提交许可，普通页面轮询只读状态、不得自动重复提交失败任务。取消、过期或被新任务取代后，迟到的成功结果不得覆盖当前绑定；最终提交门禁必须复核 lease 的任务身份、会话归属、revision、完成状态与 TTL，token 验证期间跨越 TTL 不得落盘。提交失败必须停止静默轮询并显示脱敏错误与恢复入口；仅当服务端明确返回 `retryable=true` 时保留手动重试，`false`、字段缺失或非法、非 JSON 与解析失败都必须停止轮询并锁住当前页面的重试和表单提交入口，避免旧按钮误导或残留事件绕过门禁。会话失效、过期与内部错误不得误报为 QQ 凭据拒绝，上游凭据验证失败保留手动配置入口，不把扫码当作唯一登录方式。
- 自动提交在 token 验证后、最终 rename 前的会话读锁内重新读取管理员会话的存在性、绝对到期时间与 CSRF 摘要，不能只依赖创建时捕获的到期时间；因此验证期间发生自然到期也会被拒绝。已完成但提交失败且不在提交中的任务允许管理员显式重新生成二维码，仍在轮询或保存中的任务不得被替换。
- 创建扫码时只保存会话 ID、CSRF 的 SHA-256 摘要、管理员名、路由、revision、会话绝对到期时间与停机订阅，不保存原始 CSRF。Origin 与提交动作 CSRF 已在创建请求中校验，后台任务不接收浏览器表单；自动提交前复核会话仍存在、未过期且摘要未变。logout 在删除会话前取得会话提交写锁，后台提交只持有读锁覆盖最终门禁与 rename，因此 logout 要么先取消提交，要么等待已授权提交完成后删除会话。
- 扫码创建的会话复核与 `PendingCreation` 登记必须位于同一个临界区：调用方在首次授权后取得 `session_commit_gate` 读锁，再取得扫码管理器锁，在锁内查询会话存在性、CSRF 与绝对到期时间，检查冲突和限流并登记创建槽位；联网前释放读锁。logout 保持写锁、删除会话、取消任务的顺序，因此旧创建请求要么先完成登记再被 logout 取消，要么在锁内发现会话失效而拒绝，不能登出后残留任务。数据库错误只映射为内部错误，会话失效返回禁止访问，均不得误报为 QQ 凭据拒绝。
- 每次绑定、手动启用、换绑或撤销都递增该路由的运行期 revision，并在操作开始时取消该路由全部扫码任务。换绑确认只在生成二维码时采集并覆盖该任务；自动完成只重新校验发起会话仍存在且未过期、CSRF 摘要、路由 revision 未变且当前未被撤销，不重复要求确认。logout、会话过期、全局停机、新绑定或撤销在最终授权之前使旧任务不可提交；创建冲突返回明确错误，不静默替换仍在轮询或保存中的任务。提交后的前向恢复只取消 revision 早于本次提交结果的旧任务，不能删除管理员在新 revision 下刚创建的二维码。后台提交使用隔离的扫码状态以避免能力引用环，但该状态必须保留真实扫码管理器的弱引用；前向恢复通过它清理真实任务槽位，不能只清理隔离状态，否则旧任务过期后以旧 revision 新建的二维码可能残留并阻止再次创建。清理时还必须在该路由记录已提交 revision 的下界，即使当时没有活动任务也不能跳过；在管理器锁内先检查下界再占用创建槽位，拒绝前向清理之后才进入的旧 revision 创建请求，但不能影响新 revision。
- 扫码与手动绑定使用同一个 revision 门禁；任一路由的绑定、换绑或撤销开始时先关闭提交门，再进行凭据验证和落盘。落盘后的 revision 继续用于阻止旧 poller 回写；revision 校验必须与文件改名在同一管理临界区内完成，不能只依赖内存检查。
- 扫码 lease 的最终授权与正式文件原子改名必须线性化：在同一个 commit 锁内，完成磁盘 revision、临时文件内容、写入、`fsync` 与 inode 身份复核后，先同步检查任务 TTL、会话绝对到期、停机状态与一次性提交许可，再执行 rename。检查与 rename 之间不得释放可被过期、取消或替代任务插入的空隙；授权被拒绝时清理临时秘密并返回未提交，旧绑定完整恢复。授权一旦成功就必须继续 rename 与前向恢复，后续停机、logout 或请求取消只能等待或继续完成已授权提交，不能把已改名记录回滚。授权回调 panic 按拒绝处理，不能误判为已提交。
- 临时秘密在最终授权前已经 durable，因此“临时文件存在”不能被当作已提交证据。授权成功后、rename 前写入仅含数据库身份、路由、revision、临时内容长度与 SHA-256 摘要以及替换时正式内容摘要的 0600 授权 sidecar；sidecar 必须 `create_new`、写入并 `fsync`，目录也需 `fsync`。授权拒绝或 rename 失败必须同时作废本次 sidecar；删除 sidecar 失败时必须复核原 inode 的所有者与权限、截断并 `fsync`，不能留下以后可恢复已报告失败写入的有效 marker。sidecar 创建或写入失败只能记录为后续提交错误候选，不能阻止已授权的 rename。授权成功到 sidecar durable 之间崩溃属于无法进一步缩小的窗口：重启丢弃该未标记临时内容，绝不提升，也不把已返回失败的写入转正。
- 撤销先持久化禁用标记并停止旧通道，重启后不会因为静态配置重新出现而复活；已有任务沿用 TTL 过期，不创建聊天历史。
- 撤销记录是同版本记录中的 `disabled` tombstone，秘密字段删除并清零；删除文件不等于撤销。disabled 永久优先于 static/env，重新绑定或显式启用才能覆盖它。

### 3. 秘密存储与生命周期

- WebUI 秘密保存在 canonical 数据库路径派生的专用 0700 目录中，记录文件权限 0600；不修改数据库父目录权限，路径各组件拒绝符号链接。同目录临时文件以 `create_new` 创建，写入并 `fsync` 文件后原子改名，再 `fsync` 目录。记录含版本标记、数据库 UUID、精确路由键、revision、AppID、AppSecret、来源、更新时间和完整性校验，不含 access token 或消息数据；完整性校验只用于发现损坏，不替代文件权限和 owner 校验。
- 加载与写入都拒绝符号链接和非普通文件；Unix 上校验文件与专用目录 owner 及 0600/0700 权限。启动时先完成数据库身份读取，再同时校验版本、数据库身份和路由键。有效正式文件优先；残留 sidecar 不能阻止已提交正式记录读取。临时文件只有同时具有身份、路由、revision、长度、临时摘要与替换前正式摘要全部匹配的授权 sidecar 时，才能完成校验、`fsync` 和原子恢复；无 sidecar 的临时内容一律销毁且绝不提升，sidecar 损坏、陈旧或不匹配时保留证据并 fail closed，不能覆盖可能已变化的正式记录。损坏正式文件或身份不符同样 fail closed，绝不回退 static/env，只报告字段与路径而不回显秘密。主密钥不是该文件的加密密钥，备份说明必须同时覆盖 SQLite、master key 和整个记录目录。
- 非 QQ 路由不得读取或写入这份 QQ 专用记录；mock 与 QQ 共存时，只有精确的 QQ 路由进入该存储，避免单文件记录被误解释为其他平台凭据。
- 运行期记录覆盖同路由静态配置；禁用记录优先于静态启用配置。环境变量只作为没有运行期记录时的初始秘密来源，不覆盖 WebUI 已绑定的记录。
- 内存中的 AppSecret、access token、扫码 AES 密钥及临时明文/请求头副本使用可清零容器，禁止派生 `Debug`、`Serialize` 或 `Clone`；日志和审计只记录路由、动作、结果类别与脱敏错误。扫码密文、nonce 与 tag 必须有长度上界并拒绝重用；平台协议没有 AAD，不能擅自添加 AAD 或用 task/session 替代认证字段。
- 绑定的提交点是正式文件原子改名完成，随后目录 `fsync` 失败仍按已提交向前恢复。提交前完成凭据验证、adapter 静态构造和临时文件写入；最终授权后还必须让匹配的授权 sidecar durable，才能作为崩溃恢复依据，但 sidecar 的失败不撤销已经取得的提交权。提交临界区持有该路由的发送起点门禁，在 `DRAINING` 前捕获用于回滚的旧状态/发送端/代次快照，然后执行改名；改名失败时恢复关门后的快照，旧通道继续运行，改名成功才递增 revision、释放门禁并停止旧 supervisor。提交错误必须显式携带是否已经完成 rename，不得仅凭磁盘 revision 推断提交结果。提交后必须启动新代次或进入 `ERROR`/`RECONNECTING`，绝不回滚，也不能让旧通道在磁盘已换绑后继续 `ONLINE`。WebUI 成功只表示已持久化提交，不表示已上线；提交后崩溃重启使用新记录。

### 4. 单路由热更新

- 新增进程内 `ChannelManager`，持有各路由的 supervisor、代次、非秘密配置与凭据来源标记。`state.channels` 仍是 dispatcher 和 WebUI 的唯一运行状态来源，manager 不复制状态或发送端。
- 管理操作串行化；停止、排空、数据库恢复和初始化期间不持有状态注册表写锁。dispatcher 不依赖 manager，单个 QQ 换绑不能阻塞其他路由。
- 每次启动、换绑或恢复分配递增代次。`ChannelHandle` 与 `ChannelCommand::Send` 携带代次；旧 supervisor 的状态写入必须匹配代次，旧 worker 的发送与回执同时受代次和 `dispatch_token` 隔离。
- 换绑时先把旧路由标为 `DRAINING` 并清空发送端，停止领取下一条命令，只等待当前发送完成，不排空整个 mpsc 积压。worker 在落发送起点前必须复核 `DISPATCHED`、`dispatch_token` 与当前代次；该代次检查与停止门禁必须由同一线性化顺序保证，不能出现停止后才成功标记发送起点并调用上游。当前发送结束后丢弃积压并退出。停止预算复用现有 5 秒，超时后 abort supervisor 与 worker，再有界关闭 adapter。
- dispatcher 在 claim 后、`try_send` 前重新读取并复核路由代次；代次变化则撤销本次 claim 并回队。adapter `shutdown` 必须取消并等待其 detached 网络任务，避免关闭后仍有请求写入；停止或发送超时后，已开始发送按结果未知失败关闭。
- 旧 supervisor 完全停止后执行路由级恢复：未开始发送的 `DISPATCHED` 回 `QUEUED`、撤销本次 attempts、保留密文；已开始且没有回执的任务转 `FAILED`、清空密文与令牌、提示相同幂等键重开；既有 `QUEUED` 不动。绝不调用全局恢复函数误处理其他路由。
- 新 supervisor 使用预先静态构造的新 adapter 启动；只有提交点之前的构造或落盘失败才保持旧绑定与旧通道，提交后失败按上一节的 `ERROR`/`RECONNECTING` 语义处理。全局停机由 manager 统一关闭所有 supervisor，替代 `server::run` 的局部 vector；停机后禁止新提交，单实例锁覆盖秘密记录与 manager 的完整生命周期。

### 5. QQ 协议与发送语义

- HTTP 使用 `reqwest`，TLS 使用 rustls，启用 `json`，关闭默认 feature、压缩、cookie、系统代理和原生 TLS；请求总数、连接数和响应大小均有上界：token 与普通 HTTP 请求总超时默认 10 秒、允许 1–30 秒，单连接空闲超时默认 10 秒、允许 1–30 秒，响应体上限默认 256 KiB、允许 64 KiB–1 MiB，池最多 4 条空闲连接、允许 1–16 条。
- token 使用 `POST /app/getAppAccessToken`，检查 HTTP 状态和业务 `code`；`expires_in` 兼容数字与字符串。在过期前 60 秒刷新，并发刷新合并为一次有界请求。
- token 成功要求非空 `access_token` 和 1–86400 秒的整数 `expires_in`；HTTP 200 同时含非零 `code` 时一律失败，不能因响应夹带 token 而覆盖旧凭据。`100001` 映射限流，`100007/100016/10004` 映射不可重试的认证错误；缺失、负数、零、溢出或畸形字段映射为协议错误，不刷新 token。
- 普通 API 与 Gateway 发现 `/gateway/bot` 使用 `Authorization: QQBot <access_token>`，结合 HTTP 状态与响应体业务码分类，不依赖 `message` 文案。Gateway 发现收到明确 401 时同样使对应旧 token 失效，并通过同一条 single-flight 路径刷新后重试一次；第二次 401 返回不可重试的认证错误，其他非 200 响应仍按暂时不可用处理。已连接后的普通重连与 Resume 降级重新发现 Gateway 时同样按可重试性分类，终态错误立即上报断开并停止 runner。普通 API 请求写入后的超时、重置或无法证明未处理的 5xx 返回 `Unknown`，绝不自动重发。
- token 刷新按 adapter 代次 single-flight，旧代次的迟到响应不能覆盖新 token。缓存代次在每次成功发布时递增，401 失效同时匹配 token 值与获取时的缓存代次；即使平台返回同值 token，迟到的旧 401 也不能清掉新缓存。第二次 401 不再刷新；刷新失败不发布新 token。普通 API 的成功必须有字符串 `id`，缺失时视为结果未知；trace ID 优先取 `trace_id`，回退到 `X-Tps-trace-ID` 响应头，两者都只用于诊断。
- Identify 与 Resume 握手取 token 时，限流、超时、不可用与内部错误按可重试处理，保留原 session 与序号等待下一轮重连；认证等终态错误仍立即停止。首次握手失败向 supervisor 返回原始可重试错误及其 `retry_after`，不能降级成无等待信息的通用不可用错误。Resume 超时后降级 Identify 尚未完成 READY 前，替代连接的任何可重试失败同样保留旧 session 与序号，不能因进入降级分支就提前丢弃恢复能力。
- 分类表固定为：连接尚未写入请求时失败可 `Retryable`；写入后的超时、重置、模糊 5xx、HTTP 200 畸形体或未知业务码为 `Unknown`；429 为 `Retryable`；400/404/405、明确的目标无效、权限、内容或去重错误为 `Rejected`；401 仅触发上述一次刷新。普通 API 只识别 `err_code`，扫码只识别 `retcode`，token 只识别 `code`。
- 群聊与单聊分别使用 `POST /v2/groups/{group_openid}/messages` 与 `POST /v2/users/{user_openid}/messages`。主动文本只发送 `msg_type = 0` 与 `content`，不启用 Markdown、媒体、卡片或流式参数。
- `target` 精确解析为 `c2c:<user_openid>` 或 `group:<group_openid>`；openid 为 1–256 字节的非空 UTF-8，不含空白、控制字符、`: / \\ ? # %`，且不等于 `.` 或 `..`。校验在入队前完成，非法目标返回 `request.invalid`，不会创建任务；发送路径按 RFC 3986 单段百分号编码，仅保留非保留字符，禁止 URL 库规范化或路径拼接。
- 每个 QQ 账号默认串行发送。认证状态未知时按未认证限制执行：全局单聊 5 QPS 与 30 QPM、群聊 30 QPM，单接收方最小间隔 3 秒、20 QPM、每日最多 900 条；主动与被动回复共享这些滑动窗口桶。每日计数是进程内 best-effort，重启清零，不宣称跨重启额度安全。
- 新增 claim 前的 adapter 准入预检；预检只计算下一可发送时刻并立即返回，由 dispatcher 更新 `next_attempt_at`，不在调度循环中睡眠，也不消耗 attempts 或写 `send_started_at`。429 返回 `Retryable`；`Retry-After` 缺失、非法或负数时退避 5 秒，合法值封顶 60 秒。任务保持 `QUEUED` 并继续受 TTL 与最大尝试次数约束；平台 5xx 按共享契约处理，不因限流直接终态失败。
- 成功只表示上游接受，记录平台消息 ID 与 trace ID，不承诺已读或 exactly-once。

### 6. QQ WebSocket 与统一 `/status`

- 使用 `tokio-tungstenite` 的 rustls 连接，通过 `/gateway/bot` 获取地址；只订阅 `GROUP_AND_C2C_EVENT`（`1 << 25`），单分片 `[0,1]`，无权限时明确报错。
- 实现 Hello、Identify、Ready、Heartbeat/ACK、Reconnect、Resume 和 Invalid Session。Hello、Identify 与 Resume 各最多等待 10 秒；心跳周期钳制在 5–60 秒，ACK 超时为 `max(10 秒, 2 个心跳周期)`。重连采用 1、2、4 秒至 30 秒上限的指数退避与抖动，遵守 `/gateway/bot` 的 `remaining/reset_after/max_concurrency`。每次实际建连前都使用新发现结果检查额度；额度耗尽后等待 `reset_after` 毫秒，再重新发现，不能沿用旧的 `remaining`。`reset_after` 不截断为 300 秒；首次额度耗尽返回带 `retry_after` 的可重试初始化错误，由 supervisor 在 `RECONNECTING` 状态执行可被停机打断的等待，不受通用 10 秒初始化超时影响；初始化成功后的额度等待仍由 runner 管理。Gateway 发现的可重试错误优先等待错误携带的 `retry_after`，无该信息时才使用内部指数退避，等待同样必须能被关闭中断。
- op7 完全忽略 `d` 并保留 session 重连；op9 完全忽略 `d`、清除 session 后 Identify，连续 op9 进入 `ERROR`。close code `4001/4002/4010/4011/4012/4013/4014/4914/4915` 停止重连；`4006/4007` 与 `4900–4913` 清除 session 后 Identify；`4008/4009` 可 Resume。Resume 每次重连最多一次，仅携带非空 `session_id` 与最后已处理的 `s`，超时或失败后降级 Identify。
- `RESUMED` 的 `d` 按官方示例允许为空字符串，恢复时沿用已有 session ID；补发事件先于 `RESUMED` 到达，握手阶段必须像在线阶段一样处理、去重并推进最后已处理的 `s`，不能丢弃。Hello 与 READY/RESUMED 等待阶段收到带关闭码的 Close 帧时使用同一套关闭码分类；终态关闭码直接返回错误并停止重连，不能按普通断线处理。Resume 超时降级 Identify 前必须重新发现 Gateway 并检查额度，不能复用首次发现结果。降级 Identify 使用独立会话状态，只有新连接完成 READY 才提交新会话与序号，可重试失败仍保留旧会话供下次 Resume；平台明确要求清会话重建的关闭码与终态错误仍按既有分类处理。新建连接的所有权交给后续事件循环，不能继续使用已废弃的 Resume socket。
- 首次 READY 前的 Invalid Session 保留初始化通知；只要仍有待通知的接收端，后续 Identify 成功就必须完成初始化，不能因不是首次尝试而超时。
- 心跳首次发送 `d = null`，之后携带最后已处理的 `s`；只有当前连接的 op11 才确认 ACK，旧连接 ACK 不能确认新连接，ACK 超时必须关闭并重连。入站帧上限 64 KiB、消息上限 64 KiB，超限关闭连接；状态查询与 `/status` 发送在独立有界任务中执行，不得阻塞 WS 心跳。
- QQ 普通断线由 runner 在原 supervisor 内重连，发布进程内 `ChannelEvent::Reconnecting` / `Reconnected` 更新统一状态，不停止 worker、不重建 adapter；`Disconnected` 只用于致命会话错误。软事件在同代次且门禁开放时把状态切为 `RECONNECTING` / `ONLINE` 并刷新恢复时间，保留发送端和最近错误类别；Hold、Draining、代次变化或停机期间不能留下假 `ONLINE`，需清理时走既有停止与回滚路径。`ChannelEvent` 不参与客户端线协议，客户端协议仍为 v1alpha5。
- 官方未完整定义 op7/op9 的 `d` 结构，控制流只按 opcode 与 close code 决定，不套用其他平台协议。事件消息 ID 使用 `d.id`，不使用外层事件 ID；对 `GROUP_AT_MESSAGE_CREATE` 与 `C2C_MESSAGE_CREATE` 只处理 `message_type = 0`，并显式忽略附件、ARK 与引用元素。
- 仅当去除首尾空白后的文本精确等于 `/status` 时，使用 `d.group_openid` 或 `d.author.user_openid` 与 `d.id`、固定 `msg_seq = 1` 被动回复；其他内容不执行、不记录正文。被动回复有效期为 60 分钟，群聊每条消息最多 5 次（开发者管理员为群主/管理员时 50 次），单聊最多 4 次；首版每条 `d.id` 只做一次逻辑回复，过期或次数错误不得改发主动消息。
- 去重在异步处理前标记 `InFlight`，容量固定 1024、TTL 固定 2 小时，淘汰最旧记录；Resume 重放与进程重启后仍依赖平台 `msg_id + msg_seq` 去重，不承诺跨重启 exactly-once。回复队列容量固定 16，溢出丢弃并记录类别；旧代次或 `DRAINING` 后不得回复，单次回复总超时固定 10 秒。软重连保留 worker 时，尚未开始发送的已领取命令必须立即撤销领取并回队、撤销本次 attempt，不能等待扫描器或在断线期间消耗重试次数。
- `/status` 内容由共享 `StatusSnapshot` 统一渲染，字段和格式跨平台固定，最多列出 32 个上游、文本最多 8 KiB，不含 AppID、AppSecret、openid、正文、内部路径或实例 ID。回复复用同一发送限流，不创建出口任务、不无限重发、不保存聊天历史。

### 7. 依赖与构建影响

- 新增 `reqwest 0.12`：仅 `rustls`、`json`，提供 QQ HTTP 与 token 调用；不引入 OpenSSL。
- 将现有 `tokio-tungstenite 0.29` 从开发依赖提升为运行时依赖，启用 `rustls`；使用已有 `tungstenite` 协议类型，不引入第二套 WebSocket 实现。
- 新增 `aes-gcm 0.10`：解密官方扫码任务返回的 AppSecret；纯 Rust，无系统加密库。
- 新增 `qrcodegen 1.8`：在服务端生成二维码 SVG，避免图片库、Canvas 或外部二维码服务；crate 源文件约 15 KiB。
- 新增直接依赖 `bytes 1`：复用 reqwest 的既有字节容器，让 HTTP 请求体持有可清零 owner，避免额外复制非零化秘密正文。
- 新增直接依赖 `zeroize 1`：复用锁文件中已有 crate，为内存秘密提供清零能力。
- 所有 crate 均为纯 Rust 或 Rustls 实现；`Cargo.lock` 随实现提交，Nix 继续使用 `cargoLock.lockFile`。实现后重新测量 release 体积与运行时闭包，不以估算值作为验收证据。

### 8. 公共接口与协议影响

- 不修改客户端 WebSocket 子协议、帧格式、错误码、任务状态或幂等语义，因此客户端协议保持 v1alpha5。
- `ChannelAdapter`、`SendOutcome` 和 `StatusSnapshot` 的既有公共语义不变；仅增加 claim 前的可选准入预检，manager、代次字段和运行期秘密记录属于内部实现边界。
- 客户端线格式与子协议保持 v1alpha5，但公开协议中“不提供账号页面/扫码”“凭据仅在进程内”的范围说明必须修正为“客户端协议不提供账号管理；管理员 WebUI 提供 QQ 单账号凭据管理，秘密保存在进程与 0600 运行期记录中”。`/readyz` 仍是进程级探针，不因 QQ 离线而失败。

## 验收标准

- 配置校验拒绝两个及以上非 mock 平台账号，mock 多账号行为保持不变；`check` 保持离线且脱敏。
- 本地 Rust HTTP/WS 契约服务覆盖 token 业务错误、HTTP 200 失败体、群聊/单聊、路径编码、429、401 刷新、5xx、超时、错误 JSON、Hello/Identify/心跳、Resume、Invalid Session、重复事件与无限重连防护。
- WebUI 覆盖未登录、CSRF、同源、限流、扫码会话归属/并发/过期、创建请求取消后可重建、无浏览器请求时服务端自动保存、失败显式重试、验证中 logout 与会话过期、最终提交跨越 TTL、替代任务不误删、手动验证失败保留旧绑定、扫码可能轮换密钥提示、秘密不回传、撤销 tombstone 和重启恢复。
- 热更新覆盖未发送任务回队、在途结果未知失败关闭、旧代次不能更新新状态、新凭据失败不破坏旧绑定、单路由停止不阻塞其他 mock 路由。
- `fmt`、`clippy`、全部单元/集成测试通过；日志、WebUI、`check` 与 `/status` 均无秘密、正文、目标 ID 或实例 ID。
- 秘密文件测试覆盖 symlink、权限与 owner、损坏/身份不符、无授权 sidecar 的临时文件、授权 sidecar 匹配恢复、sidecar 与临时内容或正式内容不匹配、revision 陈旧、disabled tombstone 和重启加载；第二实例不能改写记录。测试配置只使用显式假秘密与 loopback 端点，测试收尾等待 supervisor、扫码 poller、网络任务并清理临时目录。
- 真实 QQ 发送、故障矩阵和 systemd/NixOS 部署仍是后续 S3–S5 验收，本地 mock 或契约测试不能替代。

## 后果与限制

- 单账号约束简化了凭据、限流和会话管理，但同一平台暂时不能通过多个配置别名分摊配额；后续扩展需要单独评审账号注册表和凭据共享策略。
- 热更新引入内部代次与单路由恢复逻辑，必须保持与现有 `dispatch_token`、TTL 和未知结果规则一致，不能为了快速换绑牺牲投递安全。
- WebUI 保存秘密后，运维必须备份运行期记录；丢失记录不会泄露历史消息，但需要重新绑定 QQ。
- 扫码底层协议缺少稳定公开文档，平台变更可能要求更新解析层；手动 App ID/Secret 配置始终作为等价入口保留。

## 备选方案

- 只支持环境变量并要求手动重启：实现较小，但无法满足 WebUI 扫码后立即使用，也会增加秘密拷贝与运维步骤，拒绝。
- WebUI 动态增删所有平台路由：超出当前单账号范围，并会扩大配置持久化和权限模型，推迟。
- 在浏览器解密扫码 Secret：会把 AES 密钥和 AppSecret 暴露给前端，拒绝。
- 换绑时排空整个发送队列：串行队列可能在预算内无法完成，并增加结果未知任务数量，拒绝。
- 扫码失败即回滚旧凭据：可能恢复已失效的旧 Secret，掩盖轮换事实，拒绝。

## 参考

- [QQ 获取访问凭证](https://bot.qq.com/wiki/develop/api-v2/dev-prepare/access-token.html)
- [QQ API 调用指南](https://bot.qq.com/wiki/develop/api-v2/dev-prepare/api-call-guide.html)
- [QQ WebSocket 方式](https://bot.qq.com/wiki/develop/api-v2/dev-prepare/event-emit/websocket.html)
- [QQ 发送群聊消息](https://bot.q.qq.com/wiki/develop/api-v2/autogen/api/v2_groups_group_openid_messages.post.html)
- [QQ 发送单聊消息](https://bot.q.qq.com/wiki/develop/api-v2/autogen/api/v2_users_user_openid_messages.post.html)
- [QQ 官方 Agent 扫码接入](https://bot.qq.com/wiki/agent-qqbot/)
- [QQ 官方变更记录](https://bot.qq.com/wiki/develop/api-v2/changelog.html)
