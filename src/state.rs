//! 进程内共享状态：数据库、加密器、事件总线与节点连接表。

use std::{collections::HashMap, sync::Arc};

use sqlx::SqlitePool;
use tokio::sync::{RwLock, broadcast, mpsc};

use crate::{config::Config, crypto::Crypto};

/// 需要推送给客户端或 WebUI 的事件。
#[derive(Clone, Debug)]
pub enum GatewayEvent {
    /// 出口任务状态变化。
    JobUpdated {
        tenant_id: String,
        job_id: String,
        state: String,
        error: Option<String>,
    },
    /// 上游入站消息。
    Inbound {
        tenant_id: String,
        event_id: String,
        account_id: String,
        payload: String,
    },
}

/// 中心下发给节点的命令。
#[derive(Clone, Debug)]
pub enum NodeCommand {
    /// 执行一次出口投递。
    Dispatch(serde_json::Value),
    /// 连接保活。
    Ping,
}

/// 节点连接句柄。
#[derive(Clone)]
pub struct NodeHandle {
    pub node_id: String,
    pub platforms: Vec<String>,
    pub tx: mpsc::Sender<NodeCommand>,
}

/// axum handler 共享状态。
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub pool: SqlitePool,
    pub crypto: Arc<Crypto>,
    pub events: broadcast::Sender<GatewayEvent>,
    pub nodes: Arc<RwLock<HashMap<String, NodeHandle>>>,
}

impl AppState {
    pub fn new(config: Config, pool: SqlitePool, crypto: Crypto) -> Self {
        let (events, _) = broadcast::channel(256);
        Self {
            config: Arc::new(config),
            pool,
            crypto: Arc::new(crypto),
            events,
            nodes: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}
