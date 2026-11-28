# rust-im-gateway

IM 出口代理。服务或 PC 客户端通过一条出站 WebSocket 连接中心，由网关独占上游 IM 通道的凭据与会话，客户端不需要扫码、不需要保存上游 token。

- 状态：v0.1 开发中，协议与表结构还会变；当前只接了 mock 通道，真实上游 connector 待选型实现。
- 架构决策：[ADR 0001](docs/decisions/0001-center-gateway-architecture.md)、[ADR 0002](docs/decisions/0002-egress-proxy-pivot.md)
- 客户端协议：[client-ws v1alpha2](docs/protocol/client-ws-v1alpha2.md)
- 节点控制面：[v1alpha2](docs/protocol/v1alpha2.md)（出口代理主场景下大部分延期）

## 架构

```
[服务 / PC 客户端] --WSS--> [中心] --任务/状态--> [节点] --平台协议--> [上游 IM]
    只持有 client token      接入、鉴权、租户/账号         connector、上游会话
                             租约、出口任务队列
```

- 中心：客户端 WS、鉴权、账号注册、租约、SQLite 持久队列、入站事件 fan-out、WebUI。
- 节点：运行 connector，持有上游登录态；单账号同一时刻只有一个活跃 connector。
- 出口任务密文落库，带 TTL 与幂等键；投递完成或过期删除，不保存聊天历史。

## 快速开始

```sh
# 1. 启动中心（首次会创建 data/im-gateway.db、data/master.key，并打印一次性 bootstrap client token）
cargo run -- server

# 2. 打开 WebUI
# http://127.0.0.1:7080/ui
# 未配置管理员密码时会生成一次性密码并打印到日志

# 3. 另开终端启动 mock 节点（自动读取中心生成的 data/node.token）
cargo run -- mock
```

首次启动日志中的 `client_token` 只打印一次；客户端用它连接 `ws://127.0.0.1:7080/v1/connect`。节点 token 会以 0600 权限写入 `data/node.token`，同机 node/mock 自动读取；异机部署用 `IM_GATEWAY_NODE_TOKEN` 注入。

## 配置

复制示例并按需修改：

```sh
cp im-gateway.example.toml im-gateway.toml
cargo run -- check          # 打印解析后的配置
```

敏感项优先用环境变量覆盖：`IM_GATEWAY_MASTER_KEY`、`IM_GATEWAY_ADMIN_PASSWORD`、`IM_GATEWAY_ADMIN_PASSWORD_HASH`、`IM_GATEWAY_NODE_TOKEN`、`IM_GATEWAY_DATABASE_URL`。

生成管理员密码哈希：

```sh
cargo run -- hash-password 'your-password'
```

## 常用命令

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo run -- server
cargo run -- mock
cargo run -- migrate
cargo run -- check
```

发送一条测试消息（`IM_GATEWAY_CLIENT_TOKEN` 用首次启动日志里的 bootstrap token，`IM_GATEWAY_ACCOUNT_ID` 可在 WebUI 账号页新建后获取）：

```sh
IM_GATEWAY_CLIENT_TOKEN=<token> IM_GATEWAY_ACCOUNT_ID=<account-id> cargo run --example send
```

## Nix

提供 `flake.nix`、`flake.lock` 与 `nix develop` 开发环境，详见 [docs/nix.md](docs/nix.md)。flake 求值、`nix develop`、`nix build`、完整 `nix flake check` 与 `nix run` 已在 x86_64-linux 验证。

## 目录

- `src/`：单 crate，中心、节点、WebUI 与存储
- `migrations/`：SQLite 迁移
- `templates/`、`static/`：WebUI 模板与静态资源
- `tests/`：集成测试与 mock 节点
- `examples/send.rs`：最小客户端示例
- `docs/decisions/`：ADR
- `docs/protocol/`：协议规范

## 安全

- 生产必须 TLS；上游凭据与任务 payload 使用 XChaCha20-Poly1305 信封加密。
- 管理员密码用 Argon2id；客户端 token 只存 SHA-256 摘要。
- 禁止把真实 token、密钥、节点地址提交到仓库；示例配置只用假值。
- WebUI 同源校验只对 loopback Host 兼容 Android WebView 的 `Origin: null`；其他 Origin 仍拒绝。
- 单点上游账号故障切换可能需要重新扫码，产品不承诺无感切换。

## 许可

MIT，详见 [LICENSE](LICENSE)。
