//! 进程内共享状态：数据库、加密器、事件总线与通道注册表。

use std::{collections::HashMap, sync::Arc};

use sqlx::SqlitePool;
use tokio::sync::{RwLock, broadcast, mpsc};

use crate::{config::Config, crypto::Crypto};

/// 客户端路由键：平台 + 上游账号。
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct RouteKey {
    pub platform: String,
    pub account: String,
}

impl RouteKey {
    /// 构造路由键。
    pub fn new(platform: impl Into<String>, account: impl Into<String>) -> Self {
        Self {
            platform: platform.into(),
            account: account.into(),
        }
    }
}

/// 通道运行时状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelState {
    /// 可接收任务。
    Online,
    /// 已配置但暂不可用。
    Offline,
    /// 已配置但被禁用。
    Disabled,
    /// 适配器启动或运行失败。
    Error,
}

impl ChannelState {
    /// 用于 WebUI 和日志的展示值。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Online => "ONLINE",
            Self::Offline => "OFFLINE",
            Self::Disabled => "DISABLED",
            Self::Error => "ERROR",
        }
    }
}

/// 一个通道的进程内句柄。
#[derive(Clone)]
pub struct ChannelHandle {
    pub platform: String,
    pub account: String,
    pub display_name: String,
    pub state: ChannelState,
    pub tx: Option<mpsc::Sender<ChannelCommand>>,
    pub connected_at: i64,
    pub last_seen_at: i64,
}

/// 调度器投递给通道 worker 的命令。
#[derive(Clone, Debug)]
pub enum ChannelCommand {
    /// 执行一次上游发送。
    Send {
        job_id: String,
        client_token_id: String,
        target: String,
        payload: Vec<u8>,
    },
}

/// 需要推送给客户端或 WebUI 的事件。
#[derive(Clone, Debug)]
pub enum GatewayEvent {
    /// 出口任务状态变化。
    JobUpdated {
        client_token_id: String,
        job_id: String,
        state: String,
        error: Option<String>,
    },
}

/// axum handler 共享状态。
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub pool: SqlitePool,
    pub crypto: Arc<Crypto>,
    pub events: broadcast::Sender<GatewayEvent>,
    pub channels: Arc<RwLock<HashMap<RouteKey, ChannelHandle>>>,
}

impl AppState {
    pub fn new(config: Config, pool: SqlitePool, crypto: Crypto) -> Self {
        let (events, _) = broadcast::channel(256);
        Self {
            config: Arc::new(config),
            pool,
            crypto: Arc::new(crypto),
            events,
            channels: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}
