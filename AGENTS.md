# AGENTS.md

本文件是给在本仓库工作的 AI agent 的操作手册；全局与上级目录的 AGENTS.md 仍适用，冲突时以本文件为最高优先级。

## 项目

rust-im-gateway 是 IM 出口代理：下游服务通过一条出站 WebSocket 连接网关，网关进程内直接承载上游通道 adapter、凭据与会话；网关负责鉴权、按 `(platform, account)` 路由、出口任务持久队列与 WebUI。当前为单 crate，不保留独立 node/connector 进程、账号池、租户或租约。架构背景见 ADR 0003。

## 目录

- `src/`：网关、进程内通道 adapter、WebUI 与存储实现（单 crate）
- `tests/`：集成测试与最小测试客户端
- `migrations/`：SQLite 新基线
- `templates/`、`static/`：WebUI 模板与静态资源
- `docs/protocol/`：公开、语言无关的协议规范
- `docs/decisions/`：架构决策记录（ADR）
- `proto/`：协议源文件；生成物禁止手改

## 命令

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo run -- server
cargo run -- migrate
cargo run -- check
```

上面三条检查全绿后才能提交。

## 硬约束

1. 网关不持久化聊天历史；出口任务只作为短期投递状态保存（密文、TTL、幂等键），投递完成或过期即删除，不提供历史检索。
2. 协议先行：改字段、事件、错误码必须同步改 `docs/protocol/` 并升版本，代码跟随规范。
3. 架构决策写 ADR，不留在聊天记录或 commit 正文里。
4. 新增依赖或改 feature 要说明理由与体积影响。
5. 禁止提交密钥、token、证书和真实上游地址；示例配置只用假值。
6. proto 等生成物禁止手改；迁移在当前早期基线阶段可整体重置，不提供历史兼容升级。

## 写作

- 文档优先中文，有外部需要再补英文。
- 代码注释用标准文档注释（`///`、模块级 `//!`），内容中文；行内注释也用中文，只写“为什么”，不复述代码。
- Markdown、提交信息、Issue/PR/Discussion 正文一律不折行，规则见 `.markdownlint.json`。
- 特例：Git 提交信息和 PR 标题用英文，遵循 Conventional Commits；提交信息少于 100 词，文档类少于 50 词。

## 审核与推送

- 每次 Git 提交信息、Issue/PR/Discussion 内容，必须先给用户审核原文，通过后才能提交或发送，不得跳过。
- 推送默认由用户操作；只有用户明确说“推送”后，才能直接 push。
- Git 提交、推送、重置、重启服务等会改变仓库或运行状态的操作完成后，必须立即向用户报告执行结果；提交需给出提交哈希与工作区状态，推送需明确是否成功，失败需说明阻塞原因及是否已产生部分变更，不得只执行不回报。

## 每轮收尾

- 每轮代码修改完成后，按所有注入的 AGENTS.md（全局、上级目录、本仓库）逐条自查。
- 冲突时以本仓库 AGENTS.md 为最高优先级。
- 自查通过不必汇报；发现问题当轮直接修完。

## 自主权

- 内部实现、模块拆分、命名、测试可自主重构。
- 涉及架构边界、对外协议、公共接口时，先写 ADR 并确认；依赖变更按硬约束说明理由。
