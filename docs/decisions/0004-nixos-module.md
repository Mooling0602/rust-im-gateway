# ADR 0004：用 NixOS 模块承载声明式部署

- 状态：已接受
- 日期：2026-11-29
- 决策者：项目维护者
- 关联：ADR 0003

## 背景

flake 目前只提供 `packages.default`、`apps.default` 和开发环境。NixOS 用户要让网关常驻，只能自己写 systemd unit，容易漏掉 `WorkingDirectory`、数据目录权限、SQLite 与 master key 的绝对路径、服务用户和敏感环境变量；源码树的 `deploy/install-systemd-user.sh` 依赖 `target/release`，不能直接指向 Nix store 路径。

## 决策

- flake 增加 `nixosModules.default`，提供 `services.rust-im-gateway` 选项，默认使用本 flake 的 `packages.<system>.default`。
- 模块创建系统服务 `rust-im-gateway`，默认系统用户和组为 `rust-im-gateway`，数据目录为 `/var/lib/rust-im-gateway`，配置固定安装到 `/etc/rust-im-gateway.toml`。
- 配置可以来自 `settings`（模块用 `pkgs.formats.toml` 生成）或完整的 `configFile`，两者互斥；`settings` 会与 SQLite、master key 和监听地址的默认值递归合并。
- 敏感值只通过运行时 `environmentFile` 注入；模块拒绝在 `settings` 中设置 `gateway.master_key`、`gateway.bootstrap_client_token` 和 `webui.admin_password`，避免进入 Nix store。
- 服务以单实例设计运行，启用 systemd 权限收紧；不自动配置防火墙、TLS、反向代理或上游通道凭据。
- 模块不改变客户端协议、进程内通道架构或 SQLite 基线；非 NixOS 主机继续使用源码树的 systemd user service。

## 后果

- 新增一个需要维护的部署接口；后续修改模块选项时要同步更新 `docs/nix.md` 和示例。
- NixOS 用户可以声明式升级、回滚和查看日志，但数据库与 master key 仍由管理员备份。
- 模块的验证边界是求值、生成配置和服务单元检查；完整的 NixOS VM 启动测试不在本仓库 CI 中。
