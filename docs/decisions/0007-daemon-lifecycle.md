# ADR 0007：daemon 停机收尾、单实例锁与凭据落盘

- 状态：已接受
- 日期：2026-11-30
- 相关：ADR 0003、ADR 0006、协议 v1alpha4

## 背景

早期实现的 `server` 收到 SIGTERM 后几乎立即退出：dispatcher 与通道 worker 被直接丢弃，正在下发的任务永远停在 `DISPATCHED`，下一个进程要等 30 秒超时才恢复，且"发送结果未知"的任务会被自动重发，可能造成上游重复投递。同时，同一个 SQLite 数据库可以被多个 daemon 同时打开而没有告警；`client-token` 指错配置路径时会悄悄新建一份空库；首次启动生成的 bootstrap client token 只打印一次日志，错过就永久丢失，而且明文进入了常驻日志文件。

## 决策

- 停机顺序固定为：先 abort dispatcher 停止新的领取；再广播进程内关闭信号，WS 会话以 `1001`（reason `server shutting down`）主动关闭，axum 停止接入新连接；最后对通道 worker 做有界排空（默认 5 秒）：在途发送自然完成并回写结果，队列中已领取未发送的命令尽力执行。超时后放弃等待，由进程退出收尾。
- 进程启动时把所有遗留的 `DISPATCHED` 任务标记为 `FAILED`，错误信息提示客户端用相同幂等键重发；服务端按 ADR 0006 复用原 `job_id` 原地重开。发送结果未知（可能已到达上游）的任务不做自动重试，宁可让客户端显式重发。
- daemon 在写库与通道初始化之前，对数据库文件旁的 `<db>.lock` 取进程级排他文件锁（标准库 `flock`，无新依赖），持有到退出；同一数据库的第二个实例直接启动失败。内存库（测试场景）跳过加锁，CLI 短命令不加锁。
- 显式 `--config` 指向的文件缺失时启动必须失败；只有未指定参数时的默认路径缺失才退回内建默认值。配置校验加入已知 adapter 名单（`config::KNOWN_ADAPTERS`，与 `channel::build_adapter` 有测试互锁），`check` 与 `server` 共用，坏配置在安装预检阶段就被拦截。
- `client-token` 等管理命令打开"必须已存在"的数据库：库文件缺失时报错并提示与 daemon 用同一份 `--config`，而不是新建空库。`migrate` 仍是允许建库的初始化命令。
- 首次启动生成的 bootstrap client token 写入数据库旁 0600 的 `bootstrap-client-token` 文件，日志只记录路径，任何情况下不回显明文；由配置或环境变量提供的 token 不落盘、不回显。
- systemd user unit 固定 `XDG_CONFIG_HOME` 并把日志交给 journal（不再追加到无轮转的文件）；安装脚本在重启前运行 `check` 预检，重启后限时等待 `/readyz`。NixOS 模块提供 `im-gateway-cli` 包装器，固定模块配置路径。

## 后果

- 停机总时长有界（WS 关闭等待 3 秒 + 通道排空 5 秒），小于 systemd `TimeoutStopSec`，不会被 SIGKILL 打断；代价是极端情况下个别在途发送可能被放弃，进入与崩溃相同的"启动标 FAILED"路径。
- 遗留 `DISPATCHED` 一律按失败处理：客户端必须重发。发送结果真正未知时不会重复投递上游，这是宁可重发、不冒重复风险的有意取舍。
- `<db>.lock` 文件在进程退出后残留，属预期；文件锁由操作系统释放，不阻碍下次启动。
- `--config` 缺失行为变严：依赖"路径打错仍用默认值"的用法会开始报错，这是修复目标本身。
