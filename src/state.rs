//! 进程内共享状态：数据库、加密器、事件总线与通道注册表。

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Instant,
};

use sqlx::SqlitePool;
use tokio::sync::{RwLock, broadcast, mpsc, watch};
use uuid::Uuid;

use crate::{config::Config, crypto::Crypto, throttle::LoginThrottle};

/// 平台无关的通道错误类别。
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ChannelErrorKind {
    Authentication,
    Authorization,
    RateLimited,
    Timeout,
    Unavailable,
    InvalidRequest,
    Rejected,
    Internal,
    Unknown,
}

impl ChannelErrorKind {
    /// 用于日志与状态的稳定标识，不依赖平台错误文案。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Authentication => "authentication",
            Self::Authorization => "authorization",
            Self::RateLimited => "rate_limited",
            Self::Timeout => "timeout",
            Self::Unavailable => "unavailable",
            Self::InvalidRequest => "invalid_request",
            Self::Rejected => "rejected",
            Self::Internal => "internal",
            Self::Unknown => "unknown",
        }
    }

    /// 初始化失败是否可以在退避后重试。
    pub fn is_retryable(self) -> bool {
        matches!(
            self,
            Self::RateLimited | Self::Timeout | Self::Unavailable | Self::Internal
        )
    }
}

#[cfg(test)]
mod tests {
    use super::ChannelErrorKind;

    #[test]
    fn error_kind_serialization_matches_its_stable_identifier() {
        for kind in [
            ChannelErrorKind::Authentication,
            ChannelErrorKind::Authorization,
            ChannelErrorKind::RateLimited,
            ChannelErrorKind::Timeout,
            ChannelErrorKind::Unavailable,
            ChannelErrorKind::InvalidRequest,
            ChannelErrorKind::Rejected,
            ChannelErrorKind::Internal,
            ChannelErrorKind::Unknown,
        ] {
            let rendered = serde_json::to_value(kind).expect("serialize error kind");
            assert_eq!(
                rendered,
                serde_json::Value::String(kind.as_str().to_owned())
            );
        }
    }
}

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
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ChannelState {
    /// 正在初始化上游认证与连接。
    Connecting,
    /// 可接收任务。
    Online,
    /// 临时不可用，正在退避重连。
    Reconnecting,
    /// 已配置但被禁用。
    Disabled,
    /// 适配器启动或运行失败。
    Error,
    /// 正在停机，不再接收新任务。
    Draining,
}

impl ChannelState {
    /// 用于 WebUI 和日志的展示值。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Connecting => "CONNECTING",
            Self::Online => "ONLINE",
            Self::Reconnecting => "RECONNECTING",
            Self::Disabled => "DISABLED",
            Self::Error => "ERROR",
            Self::Draining => "DRAINING",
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
    /// 最近一次结构化错误类别，不包含秘密或平台原始响应。
    pub last_error: Option<ChannelErrorKind>,
    /// 最近一次上游明确接受发送的时间。
    pub last_success_at: Option<i64>,
}

/// 调度器投递给通道 worker 的命令。
#[derive(Clone, Debug)]
pub enum ChannelCommand {
    /// 执行一次上游发送。
    Send {
        job_id: String,
        client_token_id: String,
        /// 本次领取的唯一标识；回执必须带上它，旧领取不能覆盖新领取。
        dispatch_token: String,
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

/// 进程内解耦的健康标记；由后台任务更新，由 `/readyz` 读取。
#[derive(Default)]
pub struct Health {
    /// dispatcher 最近一次完成 tick 的 Unix 毫秒时间；0 表示尚未启动。
    pub dispatcher_last_tick_ms: AtomicI64,
}

impl Health {
    /// 记录 dispatcher 的一次 tick。
    pub fn mark_dispatcher_tick(&self, now_ms: i64) {
        self.dispatcher_last_tick_ms
            .store(now_ms, Ordering::Relaxed);
    }

    /// 标记 dispatcher 当前不健康；`/readyz` 会立即返回未就绪。
    pub fn mark_dispatcher_failure(&self) {
        self.dispatcher_last_tick_ms.store(0, Ordering::Relaxed);
    }

    /// dispatcher 是否在配置允许的窗口内完成过 tick。
    pub fn dispatcher_is_fresh(&self, now_ms: i64, tick_ms: u64) -> bool {
        let last_tick = self.dispatcher_last_tick_ms.load(Ordering::Relaxed);
        let tick_ms = i64::try_from(tick_ms).unwrap_or(i64::MAX);
        let stale_after_ms = tick_ms.saturating_mul(3).max(1_000);
        last_tick > 0 && now_ms.saturating_sub(last_tick) <= stale_after_ms
    }
}

/// 等待关闭广播；发送端被丢弃时按已关闭处理，避免调用方永久挂起。
pub async fn wait_for_shutdown(mut receiver: watch::Receiver<bool>) {
    let _ = receiver.wait_for(|shutting| *shutting).await;
}

/// axum handler 共享状态。
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub pool: SqlitePool,
    pub crypto: Arc<Crypto>,
    pub events: broadcast::Sender<GatewayEvent>,
    pub channels: Arc<RwLock<HashMap<RouteKey, ChannelHandle>>>,
    /// WebUI 登录失败退避；只由 WebUI handler 使用。
    pub login_throttle: Arc<LoginThrottle>,
    /// 后台任务健康标记。
    pub health: Arc<Health>,
    /// 本次进程的实例标识；`/readyz` 返回它，部署脚本用来确认应答者身份。
    pub instance_id: String,
    /// 进程启动时间；运行时长使用单调时钟，避免系统时间回拨影响。
    pub started_at: Instant,
    /// 关闭广播；置 true 后 WS 会话与通道 worker 尽快退出。
    shutdown: Arc<watch::Sender<bool>>,
}

impl AppState {
    pub fn new(config: Config, pool: SqlitePool, crypto: Crypto) -> Self {
        let (events, _) = broadcast::channel(256);
        let (shutdown, _) = watch::channel(false);
        Self {
            config: Arc::new(config),
            pool,
            crypto: Arc::new(crypto),
            events,
            channels: Arc::new(RwLock::new(HashMap::new())),
            login_throttle: Arc::new(LoginThrottle::new()),
            health: Arc::new(Health::default()),
            instance_id: Uuid::now_v7().to_string(),
            started_at: Instant::now(),
            shutdown: Arc::new(shutdown),
        }
    }

    /// 订阅关闭通知；每个 WS 会话与通道 worker 各持一个接收端。
    pub fn shutdown_receiver(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    /// 广播关闭；在途发送自然完成，新的领取与下发随即停止。
    pub fn begin_shutdown(&self) {
        // send_replace 即使当前没有接收者也保留关闭值，避免 supervisor 尚未
        // 进入退避等待时丢失停机信号，把正常排空误判为 worker 异常。
        self.shutdown.send_replace(true);
    }

    /// 是否已进入关闭流程。
    pub fn is_shutting_down(&self) -> bool {
        *self.shutdown.borrow()
    }
}
