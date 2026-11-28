# ADR 0005：默认配置与运行数据使用 XDG 全局目录

- 状态：已接受
- 日期：2026-11-29
- 决策者：项目维护者
- 关联：ADR 0003、ADR 0004

## 背景

此前默认配置是相对于当前工作目录的 `im-gateway.toml`，SQLite 和主密钥也默认在 `data/`。从家目录或其他目录运行 CLI 会静默改用内置默认值，在错误位置创建数据库；systemd 单元又依赖仓库路径。用户要求接入 XDG 桌面规范，让无参数命令自动定位。

## 决策

- 应用全局目录为 `$XDG_CONFIG_HOME/rust-im-gateway`；`XDG_CONFIG_HOME` 未设置、为空或不是绝对路径时，回退 `$HOME/.config/rust-im-gateway`。
- 按项目要求，配置、SQLite、主密钥和日志统一放在该目录，不拆分到 `XDG_DATA_HOME` 或 `XDG_STATE_HOME`。
- 无参数时读取 `$GLOBAL/im-gateway.toml`；`--config` 与 `IM_GATEWAY_CONFIG` 仍可覆盖。
- 配置缺失时使用内置默认值，数据库和主密钥指向 `$GLOBAL/im-gateway.db` 与 `$GLOBAL/master.key`。
- 全局目录以 0700 创建，避免 SQLite 和主密钥被其他本机用户读取。
- 配置里的显式相对路径仍相对当前工作目录；需要从任意目录复用时，写绝对路径或不覆盖默认路径。
- NixOS 模块继续使用 `/etc/rust-im-gateway.toml` 和 `/var/lib/rust-im-gateway`，因为它由系统服务用户运行，不依赖桌面用户 HOME。
- 不自动迁移旧仓库数据；升级时按 README 的手动步骤复制并调整配置。

## 后果

- 无参数 CLI 在任何目录都命中同一全局配置和数据库，减少误建数据。
- 数据没有遵循 XDG 的 data/state 分离；这是当前项目的明确取舍，未来若拆分需要迁移。
- 迁移旧数据需要短暂停服务；配置中的相对路径要改成绝对路径或删除以使用默认值。
