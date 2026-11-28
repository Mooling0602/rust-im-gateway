# Nix 开发环境

本仓库提供 [flake.nix](../flake.nix)、[flake.lock](../flake.lock) 与 [.envrc](../.envrc)：用 `nix develop` 得到可复现的 Rust 开发环境，用 `nix build` 构建发布产物。`flake.lock` 已生成；已在 x86_64-linux 上实际完成 `nix develop`、`nix build`、完整 `nix flake check` 与 `nix run`，并确认运行时闭包不含 openssl。其他平台按文末清单在对应机器上复验。

## 提供的输出

flake 支持 `x86_64-linux`、`aarch64-linux`、`x86_64-darwin`、`aarch64-darwin`，每个平台提供：

| 输出 | 内容 |
| --- | --- |
| `devShells.<system>.default` | rust-overlay `stable.latest` 工具链（`cargo`/`rustc` 随工具链提供，附 `rust-src`、`clippy`、`rustfmt` 扩展）以及 `sqlite`、`pkg-config`、`cacert`、`just`；`shellHook` 导出 `RUST_BACKTRACE=1` 与 `SSL_CERT_FILE`，创建 `data/` 并打印常用命令 |
| `packages.<system>.default` | `rustPlatform.buildRustPackage` 构建的 `rust-im-gateway`；`cargoLock.lockFile = ./Cargo.lock`，`buildInputs = [ sqlite ]`，`nativeBuildInputs = [ pkg-config ]`，不依赖 openssl |
| `apps.<system>.default` | `nix run` 直接启动中心 `server` |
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

`shellHook` 会导出 `RUST_BACKTRACE=1`、创建 `data/`，并提示可用命令；它不会设置或覆盖你的 `CARGO_HOME`。退出 shell 用 `exit`。

使用 direnv 时，在仓库根目录执行一次 `direnv allow`，之后进入目录会自动执行 `.envrc` 中的 `use flake`；未安装 direnv 可忽略 `.envrc`，直接用 `nix develop`。

## 开发命令

进入 `nix develop` 后，按 [AGENTS.md](../AGENTS.md) 的要求执行：

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo run -- server
cargo run -- check
```

默认读取仓库根目录的 `im-gateway.toml`（不存在时用内置默认值），SQLite 数据库默认 `data/im-gateway.db`、主密钥默认 `data/master.key`；可用 `IM_GATEWAY_CONFIG`、`IM_GATEWAY_DATABASE_URL`、`IM_GATEWAY_HTTP_ADDR` 等环境变量覆盖，完整列表见 [README](../README.md)。

## 构建与运行

```sh
nix build                 # 等价于 nix build .#default，生成 ./result
nix build --no-link       # 不生成仓库根目录的 result 软链

./result/bin/im-gateway --help
./result/bin/im-gateway check   # 打印解析后的配置，不监听端口

nix run .#default -- check           # 用 apps.default 运行打包产物
nix run .#default -- server          # 启动中心，默认监听 127.0.0.1:7080
```

`packages.default` 默认会执行 `cargo test`（`rustPlatform.buildRustPackage` 的 `doCheck = true`）；现有测试只用内存 SQLite，不依赖外部服务。

`nix build` 会在仓库根目录产生 `result` 软链；`.gitignore` 已忽略 `/result` 与 `/result-*`，日常也建议用 `--no-link`。

## 检查

```sh
nix flake check --no-build   # 只求值与校验，不构建
nix flake check              # 求值并构建当前系统的 checks.default
nix flake show               # 列出各平台的 packages / devShells / apps
```

`nix flake check` 默认只检查当前系统；其他平台请在对应机器上分别执行。`--all-systems` 会额外求值其他平台，但本地构建异平台产物通常不可行（需要对应平台或远程构建器）。

## 本机验证记录

验证环境：Debian 13（trixie）x86_64，宿主未安装系统级 Nix；使用 nix-portable v012 自带的 Nix 2.20.6，通过 bwrap 运行（仅用于本机验证，不是仓库的运行要求）。`flake.lock` 锁定 nixpkgs `58d0d3e9d527ca7263be6a45d1f86eacdc700dab`（2026-11-24）与 rust-overlay `f88aa8dea8f4136a0897fd7baddb3a07481f29f6`（2026-11-28）。

已通过：

- `nix flake metadata`；
- `nix flake show --json`，四个平台的 packages 与 devShells 均完成求值；
- `nix flake check --no-build`；
- 在真实仓库执行 `git add -A` 后，`nix flake metadata` 与 `nix flake check --no-build` 通过（Nix 只提示 Git tree dirty，未提交不影响求值）；
- `nix develop -c rustc --version`、`cargo --version`、`sqlite3 --version`、`just --version`：rustc/cargo 1.100.1，sqlite3 3.54.0，just 1.59.0；
- 在 `nix develop` 中运行 `cargo fmt --all --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`：12 个单测 + 3 个集成测试全绿；
- `nix build --print-build-logs`：成功构建 `result`，构建过程执行 `cargo test`（12 + 3 全绿）；
- `./result/bin/im-gateway --help`、`./result/bin/im-gateway check` 与 `nix run .#default -- check`；
- 完整 `nix flake check`：`checks.default` 实际构建成功；
- `nix path-info -r ./result`：运行时闭包不含 openssl。

未覆盖：aarch64-linux、x86_64-darwin、aarch64-darwin 的实际构建；这些平台只完成求值，需在对应机器上复验。

结论：x86_64-linux 上的 flake、开发环境、构建、测试、运行与运行时闭包均已实际验证，可按下一节在目标主机复验。

## 在普通主机上复验

以下命令已在本机 x86_64-linux 实际执行；换到普通主机或其他平台时按此清单复验。

```sh
# 0. 让 Nix 看到文件（实测只需索引；提交仍需先审核提交信息）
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
nix run .#default -- check

# 5. 确认运行时闭包不含 openssl
nix path-info -r ./result | grep -i openssl || echo 'runtime closure 不含 openssl'
```

本机已完成 x86_64-linux 验证；若 inputs 有变更，更新 `flake.lock` 后重新执行本节。
