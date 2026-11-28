use std::path::PathBuf;

use clap::{Parser, Subcommand};

/// 命令行入口。
#[derive(Debug, Parser)]
#[command(name = "im-gateway", version, about = "IM egress gateway")]
pub struct Cli {
    /// 配置文件路径；默认从 `$XDG_CONFIG_HOME/rust-im-gateway/im-gateway.toml` 读取，未设置时用 `$HOME/.config`。
    #[arg(long, global = true, env = "IM_GATEWAY_CONFIG", value_name = "PATH")]
    pub config: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// 启动网关服务（HTTP、WebSocket、WebUI 与进程内通道）。
    Server,
    /// 打印解析后的配置。
    Check,
    /// 执行数据库迁移。
    Migrate,
    /// 生成 Argon2 密码哈希。
    HashPassword { password: String },
    /// 管理下游客户端 token。
    ClientToken {
        #[command(subcommand)]
        command: ClientTokenCommand,
    },
}

/// `client-token` 子命令。
#[derive(Debug, Subcommand)]
pub enum ClientTokenCommand {
    /// 创建一个 token；原始值只输出一次。
    Create {
        /// 便于识别的名称，不参与鉴权；例如 rewards-monitor。
        #[arg(long)]
        name: String,
    },
    /// 列出 token（不显示哈希）。
    List,
    /// 吊销一个 token；用 list 看到的 id。
    Revoke { id: String },
}
