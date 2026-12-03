# Nix 开发环境

本仓库提供 [flake.nix](../flake.nix)、[flake.lock](../flake.lock) 与 [.envrc](../.envrc)：用 `nix develop` 得到可复现的 Rust 开发环境，用 `nix build` 构建发布产物，用 `nixosModules.default` 在 NixOS 上声明式托管服务。`flake.lock` 已生成；已在 x86_64-linux 上实际完成 `nix develop`、`nix build`、完整 `nix flake check`、`nix run` 和 NixOS 模块求值，并确认运行时闭包不含 openssl。其他平台按文末清单在对应机器上复验。

## 提供的输出

flake 支持 `x86_64-linux`、`aarch64-linux`、`x86_64-darwin`、`aarch64-darwin`，提供以下输出：

| 输出 | 内容 |
| --- | --- |
| `devShells.<system>.default` | rust-overlay `stable.latest` 工具链（`cargo`/`rustc` 随工具链提供，附 `rust-src`、`clippy`、`rustfmt` 扩展）以及 `sqlite`、`pkg-config`、`cacert`、`just`；`shellHook` 导出 `RUST_BACKTRACE=1` 与 `SSL_CERT_FILE`，创建 XDG 全局目录并打印常用命令 |
| `packages.<system>.default` | `rustPlatform.buildRustPackage` 构建的 `rust-im-gateway`；`cargoLock.lockFile = ./Cargo.lock`，`buildInputs = [ sqlite ]`，`nativeBuildInputs = [ pkg-config ]`，不依赖 openssl |
| `apps.<system>.default` | `nix run` 直接启动网关 `server` |
| `nixosModules.default` | NixOS 模块，声明 `services.rust-im-gateway.enable = true` 后以系统服务托管网关 |
| `checks.<system>.default` | 与 `packages.<system>.default` 相同，供 `nix flake check` 构建 |

`pname`、`version` 与二进制名从 `Cargo.toml` 读取：包名是 `rust-im-gateway`，`[[bin]]` 显式声明二进制名为 `im-gateway`，所以产物在 `result/bin/im-gateway`。开发环境与构建产物使用同一 rust-overlay stable 版本（开发环境额外挂 clippy/rustfmt/rust-src），不会出现两套 `rustc`/`cargo` 版本。

## 前置条件

- 安装 Nix（2.20 及以上；本仓库 `flake.lock` 为 version 7）并启用 flakes：在 `/etc/nix/nix.conf` 或 `~/.config/nix/nix.conf` 写入 `experimental-features = nix-command flakes`。
- 本仓库是 Git 仓库，而 Nix 只会读取 Git 已跟踪的文件；仓库尚无首次提交时，先执行 `git add -A` 让文件进入索引（提交仍需先审核提交信息）；实测只需索引即可，无需先创建提交。若目标环境仍报找不到文件，可先做一次本地提交，或把项目复制到一个非 Git 目录再操作。
- 首次使用需要网络：下载 nixpkgs、rust-overlay、Rust 工具链与 crates.io 依赖。

## 首次使用

`flake.lock` 已锁定 nixpkgs 与 rust-overlay，直接校验并进入开发环境：

```sh
nix flake metadata   # 确认 inputs 与锁文件，可选
nix develop
```

需要更新 inputs 时执行 `nix flake update`，更新后重新按文末清单验证；不要在没有验证的情况下提交新的锁文件。

`shellHook` 会导出 `RUST_BACKTRACE=1`、创建 `$XDG_CONFIG_HOME/rust-im-gateway`（未设置时用 `$HOME/.config/rust-im-gateway`），并提示可用命令；它不会设置或覆盖你的 `CARGO_HOME`。退出 shell 用 `exit`。

使用 direnv 时，在仓库根目录执行一次 `direnv allow`，之后进入目录会自动执行 `.envrc` 中的 `use flake`；未安装 direnv 可忽略 `.envrc`，直接用 `nix develop`。

## 开发命令

进入 `nix develop` 后，按 [AGENTS.md](../AGENTS.md) 的要求执行：

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo run -- server
cargo run -- check
cargo run -- client-token --help
cargo run -- client-token list
```

裸二进制默认读取 `$XDG_CONFIG_HOME/rust-im-gateway/im-gateway.toml`（未设置时用 `$HOME/.config`），SQLite 和主密钥也默认在该目录；可用 `IM_GATEWAY_CONFIG`、`IM_GATEWAY_DATABASE_URL`、`IM_GATEWAY_HTTP_ADDR` 等环境变量覆盖，完整列表见 [README](../README.md)。NixOS 模块例外：配置固定为 `/etc/rust-im-gateway.toml`，数据目录为 `/var/lib/rust-im-gateway`。

## 构建与运行

```sh
nix build                 # 等价于 nix build .#default，生成 ./result
nix build --no-link       # 不生成仓库根目录的 result 软链

./result/bin/im-gateway --help
./result/bin/im-gateway check   # 打印解析后的配置，不监听端口
./result/bin/im-gateway client-token --help

nix run .#default -- check           # 用 apps.default 运行打包产物
nix run .#default -- server          # 启动网关，默认监听 127.0.0.1:7080
nix run .#default -- client-token list
```

`packages.default` 默认会执行 `cargo test`（`rustPlatform.buildRustPackage` 的 `doCheck = true`）；现有测试只用内存 SQLite，不依赖外部服务。

`nix build` 会在仓库根目录产生 `result` 软链；`.gitignore` 已忽略 `/result` 与 `/result-*`，日常也建议用 `--no-link`。

## 后台运行

`server` 是唯一常驻进程，`client-token` 等 CLI 是短命令。非 NixOS 主机可继续使用源码树的 [deploy/install-systemd-user.sh](../deploy/install-systemd-user.sh)；它要求先 `cargo build --release`，不能直接套用 Nix store 里的二进制，详见 [README](../README.md)。

### NixOS 模块

模块的部署边界记录在 [ADR 0004](decisions/0004-nixos-module.md)。flake 提供 `nixosModules.default`，在 NixOS 配置中导入后可用 `services.rust-im-gateway.enable` 声明式托管：

```nix
{
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-im-gateway.url = "github:your-name/rust-im-gateway";
  };

  outputs = { self, nixpkgs, rust-im-gateway, ... }: {
    nixosConfigurations.gateway = nixpkgs.lib.nixosSystem {
      system = "x86_64-linux";
      modules = [
        rust-im-gateway.nixosModules.default
        {
          system.stateVersion = "25.11";
          services.rust-im-gateway = {
            enable = true;
            settings = {
              server.http_addr = "127.0.0.1:7080";
              channels = [
                {
                  platform = "mock";
                  account = "mock-a";
                  display_name = "Mock A";
                  adapter = "mock";
                  enabled = true;
                }
              ];
            };
            environmentFile = "/run/secrets/rust-im-gateway.env";
          };
        }
      ];
    };
  };
}
```

`settings` 会与模块默认值递归合并，再由 `pkgs.formats.toml` 生成 `/etc/rust-im-gateway.toml`。默认值如下：

| 配置 | 默认值 |
| --- | --- |
| `server.http_addr` | `127.0.0.1:7080` |
| `database.url` | `sqlite:///var/lib/rust-im-gateway/im-gateway.db?mode=rwc` |
| `database.auto_migrate` | `true` |
| `gateway.master_key_file` | `/var/lib/rust-im-gateway/master.key` |
| `logging.filter` | 由应用内建默认值决定（`info`） |

模块默认使用系统用户和组 `rust-im-gateway`，数据目录 `/var/lib/rust-im-gateway`，并以 `ProtectSystem=strict`、`ProtectHome=true`、`ReadWritePaths` 等选项收紧权限。数据目录不能位于 `/home` 或 `/root`，否则服务无法写入。需要自定义时：

| 选项 | 默认值 | 说明 |
| --- | --- | --- |
| `enable` | `false` | 是否启用服务 |
| `package` | 本 flake 的 `packages.<system>.default` | 网关包；可覆盖为自定义构建 |
| `settings` | `{}` | 生成 TOML 的配置集合，与 `configFile` 互斥 |
| `configFile` | `null` | 直接提供完整配置文件；会复制到 `/etc/rust-im-gateway.toml` |
| `environmentFile` | `null` | 运行时环境变量文件路径，不会复制进 Nix store |
| `dataDir` | `/var/lib/rust-im-gateway` | SQLite、master key、QQ 运行期凭据记录与运行期文件目录 |
| `user` / `group` | `rust-im-gateway` | 服务用户和组；改成其他值时需自行创建 |

`settings` 不要放 `gateway.master_key`、`gateway.bootstrap_client_token` 或 `webui.admin_password`；模块会拒绝这些配置，避免密钥进入 Nix store。敏感值通过 `environmentFile` 注入，文件内容示例：

```sh
IM_GATEWAY_MASTER_KEY=<base64 的 32 字节密钥>
IM_GATEWAY_ADMIN_PASSWORD_HASH=<Argon2id 哈希>
IM_GATEWAY_QQ_APP_SECRET=<首次启动用的 QQ AppSecret；已在 WebUI 绑定时可省略>
```

该文件必须对服务用户可读，例如创建后设置权限：

```sh
sudo chown root:rust-im-gateway /run/secrets/rust-im-gateway.env
sudo chmod 0440 /run/secrets/rust-im-gateway.env
```

也可以用 sops-nix、agenix 等工具在 activation 阶段生成；不要用 `configFile` 或 `settings` 保存密钥。`IM_GATEWAY_DATABASE_URL` 等环境变量若在 `environmentFile` 中覆盖了数据库路径，用 CLI 时也要加载同一个文件。

模块安装的配置路径固定为 `/etc/rust-im-gateway.toml`，并把网关二进制和 `im-gateway-cli` 包装器加入系统 PATH。包装器固定模块配置路径并切换到 `dataDir` 工作目录（切换失败即退出），相对数据库路径与服务解析到同一处；配置了 `environmentFile` 时包装器按 systemd 语义的受限子集逐行解析：跳过空行与 `#` 注释行，忽略键前与 `=` 后的空白，按第一个 `=` 拆分；值可整体加单/双引号（引号内是字面量，不做展开、不处理转义），值内其他位置的引号与反斜杠转义不受支持，遇到即拒绝；键必须是字母、数字与下划线组成且不以数字开头的 shell 标识符。无效行拒绝时只报告文件与行号，不回显行内容；任何错误都在执行管理命令前退出，管理命令与 daemon 读到同一个 `IM_GATEWAY_DATABASE_URL`。用服务用户身份管理 token，避免 root 创建属于 root 的 SQLite WAL 文件：

```sh
sudo -u rust-im-gateway im-gateway-cli client-token create --name rewards-monitor
sudo -u rust-im-gateway im-gateway-cli client-token list
```

服务管理：

```sh
systemctl status rust-im-gateway
journalctl -u rust-im-gateway -f
systemctl restart rust-im-gateway
```

首次启动生成的 bootstrap client token 写入 `dataDir` 下 0600 的 `im-gateway.db.bootstrap-token` 文件（按数据库命名；首行是来源标记，第二行是数据库身份，第三行才是令牌），日志只记录路径；未配置管理员密码时的一次性 WebUI 密码写入 journal。默认只监听 `127.0.0.1:7080`；如果改监听 `0.0.0.0`，需要同时配置 `networking.firewall.allowedTCPPorts = [ 7080 ]`，并自行在前面放 TLS 反向代理。模块不创建通道凭据、TLS 证书或反向代理。

默认 `settings.channels` 为空时，网关会使用应用内建的 `mock/mock-bot` 通道；生产环境应显式配置真实通道。QQ 通道的 `platform` 与 `adapter` 均为 `qq`，`options.app_id` 可省略，由 WebUI 首次扫码或手动绑定写入运行期记录；AppSecret 通过 `environmentFile` 或 WebUI 提供，不要写进 `settings` 或 `configFile`。运行期记录位于 `dataDir` 下 `<数据库名>.credentials/`，目录 0700、文件 0600，由服务用户持有；WebUI 撤销后的 disabled tombstone 在重启后仍优先于静态配置。

早期开发基线不提供历史数据库兼容迁移；0002 迁移只新增索引，可直接升级。遇到破坏性 schema 变化时仍需停止服务、备份后重建数据库。备份时同时保留 `im-gateway.db`、`master.key` 与整个 `<数据库名>.credentials/` 目录；master key 丢失后已入队任务无法解密，QQ 运行期记录丢失后需要重新绑定，但不会泄露历史消息。

## 检查

```sh
nix flake check --no-build   # 只求值与校验，不构建
nix flake check              # 求值并构建当前系统的 checks.default
nix flake show               # 列出 packages / devShells / apps / nixosModules
```

`nix flake check` 默认只检查当前系统；其他平台请在对应机器上分别执行。`--all-systems` 会额外求值其他平台，但本地构建异平台产物通常不可行（需要对应平台或远程构建器）。

## 本机验证记录

验证环境：Debian 13（trixie）x86_64，宿主未安装系统级 Nix；使用 nix-portable v012 自带的 Nix 2.20.6，通过 bwrap 运行（仅用于本机验证，不是仓库的运行要求）。`flake.lock` 锁定 nixpkgs `58d0d3e9d527ca7263be6a45d1f86eacdc700dab`（2026-11-24）与 rust-overlay `f88aa8dea8f4136a0897fd7baddb3a07481f29f6`（2026-11-28）。

已通过：

- `nix flake metadata`；
- `nix flake show --json`，四个平台的 packages 与 devShells、以及 `nixosModules.default` 均完成求值；
- `nix flake check --no-build`（在包含未跟踪新文件的临时非 Git 副本中求值），NixOS 模块通过结构检查；
- `nix develop -c cargo fmt --all --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`：该次变更后 35 个单测 + 19 个集成测试全绿；
- 复审修复后在本机复跑上述三项 cargo 检查：40 个单测 + 20 个集成测试全绿；Nix 构建未重新执行；
- `nix build --print-build-logs`：本次变更后尚未在开发机复跑完整构建；`nix flake check --no-build` 求值通过；
- `nix run .#default -- client-token --help`：打包产物包含 token 管理 CLI；
- `nix run .#default -- check`、`nix run .#default -- server` 的启动路径仍可用；
- 完整 `nix flake check`：`checks.default` 实际构建成功；
- `nix path-info -r`：运行时闭包不含 openssl；
- 用 `nixos/lib/eval-config.nix` 求值最小 NixOS 配置：默认值、`settings` 合并、`configFile` 路径、系统用户/组、`EnvironmentFile`、生成的 TOML 与 systemd 单元均符合预期；
- 用 `target/release/im-gateway check` 解析模块生成的 TOML，并用临时绝对路径 SQLite URL 执行 `migrate`，均成功；
- 生成的 systemd 单元通过 `systemd-analyze verify`（宿主的 Nix store 路径不可见，验证时把 `ExecStart` 临时替换为 `/bin/true`）。

未覆盖：aarch64-linux、x86_64-darwin、aarch64-darwin 的实际构建；这些平台只完成求值，需在对应机器上复验。

结论：x86_64-linux 上的 flake、开发环境、构建、测试、运行、运行时闭包与 NixOS 模块求值均已实际验证；NixOS 模块的验证不包含虚拟机启动，部署到真实主机后仍需检查 systemd、权限、journal 与端口。

## 在普通主机上复验

以下命令已在本机 x86_64-linux 实际执行；换到普通主机或其他平台时按此清单复验。

```sh
# 0. 让 Nix 看到文件（实测只需索引；提交仍需先审核提交信息）
#    新增但未跟踪的源文件（例如 src/client_token.rs）在 git add 前不会进入 flake 源。
git add -A

# 1. 确认锁文件
nix flake metadata

# 2. 求值与结构检查
nix flake show
nix flake check --no-build
nix flake check

# 3. 开发环境
nix develop -c rustc --version
nix develop -c cargo --version
nix develop -c sqlite3 --version
nix develop -c just --version
nix develop -c bash -c 'cargo fmt --all --check && cargo clippy --all-targets -- -D warnings && cargo test'

# 4. 构建与运行
nix build --print-build-logs
./result/bin/im-gateway --help
./result/bin/im-gateway check
./result/bin/im-gateway client-token --help
nix run .#default -- check
nix run .#default -- client-token --help

# 5. NixOS 模块：在 NixOS 主机上把上面的示例加入 configuration.nix 后
sudo nixos-rebuild switch
systemctl status rust-im-gateway
journalctl -u rust-im-gateway -n 50 --no-pager

# 6. 确认运行时闭包不含 openssl
nix path-info -r ./result | grep -i openssl || echo 'runtime closure 不含 openssl'
```

本机已完成 x86_64-linux 验证；若 inputs 有变更，更新 `flake.lock` 后重新执行本节。
