use std::path::PathBuf;

use clap::{Parser, Subcommand};

/// 命令行入口。
#[derive(Debug, Parser)]
#[command(name = "rig", version, about = "IM egress gateway")]
pub struct Cli {
    /// 配置文件路径；不存在时使用默认值。
    #[arg(long, global = true, env = "RIG_CONFIG", default_value = "rig.toml")]
    pub config: PathBuf,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// 启动中心服务（HTTP、WebSocket 与 WebUI）。
    Server,
    /// 启动 connector 节点。
    Node,
    /// 启动本地 mock 节点，用于联调。
    Mock,
    /// 打印解析后的配置。
    Check,
    /// 执行数据库迁移。
    Migrate,
    /// 生成 Argon2 密码哈希。
    HashPassword { password: String },
}
