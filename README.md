# rust-im-gateway

IM 出口代理。网关进程直接连接上游 IM 通道、独占凭据与会话，下游服务只用 client token 连接一条 WebSocket，并按平台和账号提交出口消息。

- 状态：v0.1 开发中；已内置 mock 与原生 Rust QQ 官方机器人 adapter，支持 QQ 群聊/单聊主动文本、入站 `/status` 与 WebUI 扫码/手动凭据管理；真实 QQ 端到端、故障矩阵与生产验收尚未完成。
- 对外契约：[客户端 WebSocket 协议 v1alpha5](docs/protocol/client-ws-v1alpha5.md)。项目不提供官方客户端或 SDK，任何语言都可以按协议实现客户端。
- 路线图：[跨 IM 总路线图](docs/roadmap.md)（阶段、进度与统一规范）、[QQ 专项路线图](docs/roadmap-qq.md)。
- 架构决策：[ADR 0009](docs/decisions/0009-qq-adapter-and-login.md)（QQ adapter、WebUI 单账号登录与运行期秘密）、[ADR 0008](docs/decisions/0008-channel-lifecycle.md)（真实 adapter 生命周期、发送结果分类与统一状态快照）、[ADR 0006](docs/decisions/0006-job-retention-and-idempotency.md)（任务保留/幂等）、[ADR 0005](docs/decisions/0005-xdg-global-paths.md)（XDG 路径）、[ADR 0004](docs/decisions/0004-nixos-module.md)（NixOS 部署）、[ADR 0003](docs/decisions/0003-in-process-channels.md)（当前）、[ADR 0002](docs/decisions/0002-egress-proxy-pivot.md)（历史）、[ADR 0001](docs/decisions/0001-center-gateway-architecture.md)（历史）。

## 架构

```text
[服务 / 任意语言客户端] --WSS--> [网关] --进程内 adapter--> [上游 IM 通道 A]
    只持有 client token          鉴权、队列、路由          [上游 IM 通道 B]
                                  WebUI
```

- 网关启动时读取 `[[channels]]`，为每条启用通道创建一个 adapter 和发送 worker。
- 网关是唯一的常驻 daemon；WebUI 由 daemon 提供，`client-token` 等 CLI 是短命令。
- adapter 直接连接上游平台，凭据和会话只在网关进程内；没有独立 node/connector 进程。QQ AppSecret 可保存在数据库旁 0700 专用目录的 0600 运行期记录中，不写入 SQLite 或 Nix store。
- 客户端建连只用 client token；`message.send` 用 `(platform, account)` 选择已配置通道。
- 不维护账号池、租户、租约或 fencing token；通道来自配置，WebUI 只管理已配置 QQ 路由的凭据与启用状态。非 mock 平台按 platform 限制单账号，mock 可配置多个账号。
- 出口任务密文落库，带 TTL 与幂等键；进入终态后清空密文，并在短期保留窗口结束后删除整行，不保存聊天历史。

## 快速开始

```sh
APP_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/rust-im-gateway"
install -d -m 700 "$APP_DIR"
cp im-gateway.example.toml "$APP_DIR/im-gateway.toml"
cargo run -- server
```

首次启动会在全局目录创建 `im-gateway.db`、`master.key`，并把生成的一次性 bootstrap client token 写成数据库旁 0600 的 `im-gateway.db.bootstrap-token` 文件（日志只记录路径，不回显明文；首行是来源标记，第二行是数据库身份，第三行才是令牌）。打开 `http://127.0.0.1:7080/ui` 查看通道和任务；未配置管理员密码时也会打印一次性 WebUI 密码。

示例配置内置两个 mock 通道 `mock/mock-a` 和 `mock/mock-b`。用任意语言的 WebSocket 客户端连接 `ws://127.0.0.1:7080/v1/connect`，在 `Authorization: Bearer <client_token>` 中带上 token，按[协议文档](docs/protocol/client-ws-v1alpha5.md)发送 `message.send`。

## 后台运行

`server` 是唯一的常驻 daemon；WebUI 由它提供，CLI 是一次性进程。当前提供 systemd user service，不需要 root：

```sh
git clone <仓库地址> rust-im-gateway   # 已有仓库可跳过
cd rust-im-gateway
cargo build --release
APP_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/rust-im-gateway"
install -d -m 700 "$APP_DIR"
cp im-gateway.example.toml "$APP_DIR/im-gateway.toml"
# 编辑 $APP_DIR/im-gateway.toml，至少检查监听地址、通道和管理员密码

./deploy/install-systemd-user.sh
```

脚本按当前仓库的绝对路径定位二进制，并在 `${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/im-gateway.service` 生成指向 XDG 全局目录的 unit，然后执行 `daemon-reload`、`enable`、`restart`，并尝试 `loginctl enable-linger "$USER"`。因此仓库可以 clone 到任意无空格、且路径不含 `%` 的位置，不依赖 `~/Workspace/rust-im-gateway`。

- 当前没有预编译发行包，其他用户需要安装 Rust 工具链后从源码构建；脚本要求先完成 `cargo build --release`。

- 需要 systemd 和可用的 user manager；要保证退出登录、重启后仍运行，用户需要 linger（脚本会尝试开启）。
- 如果已经手动启动了 `server`，先停掉，避免端口冲突。
- 升级或移动仓库后，重新 `cargo build --release` 再运行脚本；脚本会覆盖 `~/.config/systemd/user/im-gateway.service` 并重启服务。
- 状态、日志和重启：`systemctl --user status im-gateway`、`journalctl --user -u im-gateway -f`、`systemctl --user restart im-gateway`。日志也包含首次打开 WebUI 登录页时生成的一次性密码；生产环境应配置 `webui.admin_password_hash`，不要依赖一次性密码。
- 网关按单实例设计；daemon 启动时对数据库取文件锁，同一数据库的第二个实例会直接启动失败。不要让两个 daemon 同时使用同一个端口。
- `client-token` 命令直接使用 SQLite WAL 连接，可在 daemon 运行时执行；新 token 在下一次 WS 鉴权立即可用，吊销也在下一次请求时生效，不需要重启 daemon。
- WebUI 与 CLI 共享同一个 daemon/数据库；token 管理入口在 CLI，WebUI 负责登录、状态、任务与 QQ 凭据管理。
- 默认配置、SQLite 和 master key 都在 `${XDG_CONFIG_HOME:-$HOME/.config}/rust-im-gateway/`；生产环境可以把 `database.url` 和 `master_key_file` 改到独立的持久目录。不要把真实凭据提交到仓库。
- 这是用户级服务；系统级服务需要自行把 unit 放到 `/etc/systemd/system` 并设置 `User`/`Group` 与目录权限，当前不提供一键脚本。

## 配置

无参数时读取 `${XDG_CONFIG_HOME:-$HOME/.config}/rust-im-gateway/im-gateway.toml`；`--config <PATH>` 或 `IM_GATEWAY_CONFIG` 可覆盖。`XDG_CONFIG_HOME` 必须是绝对路径，否则回退到 `$HOME/.config`。

复制示例并按需修改：

```sh
APP_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/rust-im-gateway"
install -d -m 700 "$APP_DIR"
cp im-gateway.example.toml "$APP_DIR/im-gateway.toml"
cargo run -- check
```

`check` 输出会脱敏主密钥、管理员口令、bootstrap token 和通道 `options`，可以安全贴到排障记录中。

示例配置省略了数据库和主密钥路径，默认使用同一全局目录。若配置里显式写相对路径，仍相对于当前工作目录；要从任意目录运行，请写绝对路径。

通道示例：

```toml
[[channels]]
platform = "mock"
account = "mock-a"
display_name = "Mock A"
adapter = "mock"
enabled = true
```

QQ 配置使用同一结构，但 `platform` 与 `adapter` 都必须是 `qq`；首版只允许一条 QQ 路由。`options.app_id` 可省略，由 WebUI 首次扫码或手动绑定时写入运行期记录；AppSecret 通过 `app_secret_env` 指定的环境变量或 WebUI 提供：

```toml
[[channels]]
platform = "qq"
account = "primary"
display_name = "QQ primary"
adapter = "qq"
enabled = true

[channels.options]
app_secret_env = "IM_GATEWAY_QQ_APP_SECRET"
environment = "production"
```

WebUI 的 QQ 页面同时提供官方扫码与 App ID/App Secret 手动配置。扫码由服务端保管 AES key，每 2 秒自动轮询；手机确认后由独立后台任务获取凭据、调用 QQ token 接口验证并保存，无需浏览器继续运行，页面进入后台或关闭都不影响服务端提交。换绑的断服提示与确认在生成二维码前完成；后台任务只持有创建时通过同源、CSRF 与确认校验的能力，在 token 验证后重新读取会话存在性、到期时间与 CSRF 摘要，并复核路由版本、任务身份和有效期。任务 TTL 为 10 分钟且不能超过会话有效期，停机或过期仍可能阻止保存；在原子落盘点取得提交权后，即使随后退出登录或停机也会完成已授权的持久化与恢复，不能把已经改名的记录回滚。验证或保存失败会保留旧绑定与 TTL 内的完成凭据，页面显示脱敏错误和恢复入口；只有显式点击才重新提交，不会每 2 秒自动重复请求上游。已结束的失败任务可显式重新生成二维码，正在等待或保存的任务不可替换；提交后的清理不会取消新 revision 下刚创建的二维码。凭据临时文件在最终授权后带持久授权标记，重启只恢复标记与内容全部匹配的写入，未授权临时内容不会被自动转正。运行期记录覆盖静态 AppID/环境变量秘密，撤销后的 disabled tombstone 在重启后仍优先于静态配置。

QQ 客户端目标精确使用 `c2c:<user_openid>` 或 `group:<group_openid>`；非法目标在入队前返回 `request.invalid`。主动文本只支持纯文本，入站只对 `/status` 做一次被动回复，不保存聊天历史。

敏感项优先用环境变量覆盖：`IM_GATEWAY_MASTER_KEY`、`IM_GATEWAY_ADMIN_PASSWORD`、`IM_GATEWAY_ADMIN_PASSWORD_HASH`、`IM_GATEWAY_CLIENT_TOKEN`、`IM_GATEWAY_DATABASE_URL`。

生成管理员密码哈希：

```sh
read -rsp 'Password: ' PASSWORD; echo
printf '%s' "$PASSWORD" | cargo run -- hash-password
```

当前是早期开发基线。协议 v1alpha5 是破坏性升级，旧客户端需要更新子协议；数据库会通过 sqlx 自动应用 0002 索引迁移，升级前仍建议备份 `im-gateway.db`、`master.key` 与整个 `<数据库名>.credentials/` 目录。丢失 QQ 运行期记录后需要重新绑定，但不会泄露历史消息。

### 从仓库旧布局迁移

旧版本把配置放在仓库根目录、数据放在 `data/`。需要保留现有数据时，先停服务再复制：

```sh
systemctl --user stop im-gateway
APP_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/rust-im-gateway"
install -d -m 700 "$APP_DIR"
cp -a data/. "$APP_DIR/"
cp -a im-gateway.toml "$APP_DIR/im-gateway.toml"
```

然后编辑 `$APP_DIR/im-gateway.toml`，删除 `database.url` 和 `gateway.master_key_file` 两行（或改成绝对路径），再执行 `./deploy/install-systemd-user.sh`。旧目录可以保留作为回滚副本，确认无误后自行删除。

## 常用命令

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo test --test webui_qq_flow
node --test tests/frontend/*.test.mjs
cargo run -- server
cargo run -- migrate
cargo run -- check
cargo run -- client-token create --name rewards-monitor
cargo run -- client-token list
cargo run -- client-token revoke <id>
```

`client-token create` 把原始 token 只写到 stdout，id/name 和一次性提示写到 stderr；数据库只保存 SHA-256。`list` 不显示哈希，`revoke` 按 id 吊销。token 管理命令不依赖 daemon 运行，因为 SQLite 使用 WAL 并设置了 busy timeout；默认与 daemon 使用同一个全局配置。若 daemon 显式指定了 `--config`，CLI 也要传同一个配置，确保 `database.url` 一致；数据库不存在时 `client-token` 直接报错而不是新建，避免悄悄另建一份库。

## Nix

提供 `flake.nix`、`flake.lock`、`nix develop` 开发环境与 `nixosModules.default`，详见 [docs/nix.md](docs/nix.md)。flake 求值、`nix develop`、`nix build`、完整 `nix flake check`、`nix run` 与 NixOS 模块求值已在 x86_64-linux 验证。NixOS 用户可在配置中导入模块并设置 `services.rust-im-gateway.enable = true`。

## 目录

- `src/`：网关、进程内通道适配器、WebUI 与存储
- `migrations/`：SQLite 新基线
- `templates/`、`static/`：WebUI 模板与静态资源
- `tests/`：集成测试与最小测试客户端
- `docs/decisions/`：ADR
- `docs/protocol/`：公开协议规范
- `deploy/`：systemd 等部署文件
- `nix/`：NixOS 模块

## 安全

- 生产必须使用 TLS；上游凭据与会话只存在于网关进程及权限受限的 QQ 运行期记录中，禁止把 token、密钥或真实上游地址提交到仓库。
- 出口任务 payload 使用 XChaCha20-Poly1305 信封加密；client token 只存 SHA-256 摘要。
- 管理员密码用 Argon2id；登录同源校验只对 loopback Host 兼容 Android WebView 的 `Origin: null`。QQ 敏感 POST 必须有且仅有一个非 `null` Origin，并匹配公开来源或 Host，同时校验会话 CSRF 与动作绑定 CSRF；扫码换绑在生成二维码前确认，之后由服务端后台任务自动提交，不再要求二次点击。后台任务不保存原始 CSRF，只保存创建时校验得到的摘要与会话归属，并在最终原子改名前同步复核提交许可。
- 网关按单实例设计；多实例会重复登录同一上游账号。QQ 登录、重连、限流与故障切换由 adapter 与共享生命周期处理，真实平台故障验收仍需单独执行。

## 许可

MIT，详见 [LICENSE](LICENSE)。
