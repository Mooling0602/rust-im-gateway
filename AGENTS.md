# AGENTS.md

本文件是给在本仓库工作的 AI agent 的操作手册；全局与上级目录的 AGENTS.md 仍适用，冲突时以本文件为最高优先级。

## 项目

rust-im-gateway 是 IM 出口代理：服务或 PC 客户端通过一条出站 WebSocket 连接中心，网关独占上游通道凭据与会话；中心负责接入、鉴权、租户与账号、租约、出口任务持久队列，节点运行 connector 并承载上游会话。当前为单 crate，稳定后再拆 workspace。架构背景见 ADR 0002。

## 目录

- `src/`：中心、节点、WebUI 与存储实现（单 crate）
- `tests/`：集成测试与 mock 节点
- `examples/`：最小客户端示例
- `migrations/`：SQLite 迁移
- `templates/`、`static/`：WebUI 模板与静态资源
- `docs/protocol/`：协议规范，按版本维护（如 v1alpha2）
- `docs/decisions/`：架构决策记录（ADR）
- `proto/`：协议源文件；生成物禁止手改

## 命令

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo run -- server
cargo run -- mock
# cargo run -- node  # 真实 connector 待接；v0.1 用 mock 联调
```

上面三条检查全绿后才能提交。

## 硬约束

1. 中心不持久化聊天历史；出口任务与入站事件只作为短期投递状态保存（密文、TTL、幂等键），投递完成或过期即删除，不提供历史检索。
2. 协议先行：改字段、事件、错误码必须同步改 `docs/protocol/` 并升版本，代码跟随规范。
3. 架构决策写 ADR，不留在聊天记录或 commit 正文里。
4. 新增依赖或改 feature 要说明理由与体积影响。
5. 禁止提交密钥、token、证书和真实节点地址；示例配置只用假值。
6. proto、迁移等生成物禁止手改，改源文件重新生成。

## 写作

- 文档优先中文，有外部需要再补英文。
- 代码注释用标准文档注释（`///`、模块级 `//!`），内容中文；行内注释也用中文，只写“为什么”，不复述代码。
- Markdown、提交信息、Issue/PR/Discussion 正文一律不折行，规则见 `.markdownlint.json`。
- 特例：Git 提交信息和 PR 标题用英文，遵循 Conventional Commits；提交信息少于 100 词，文档类少于 50 词。

## 审核与推送

- 每次 Git 提交信息、Issue/PR/Discussion 内容，必须先给用户审核原文，通过后才能提交或发送，不得跳过。
- 推送默认由用户操作；只有用户明确说“推送”后，才能直接 push。

## 每轮收尾

- 每轮代码修改完成后，按所有注入的 AGENTS.md（全局、上级目录、本仓库）逐条自查。
- 冲突时以本仓库 AGENTS.md 为最高优先级。
- 自查通过不必汇报；发现问题当轮直接修完。

## 自主权

- 内部实现、模块拆分、命名、测试可自主重构。
- 涉及架构边界、对外协议、公共接口时，先写 ADR 并确认；依赖变更按硬约束说明理由。
