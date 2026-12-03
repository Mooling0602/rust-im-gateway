//! 进程内共享状态：数据库、加密器、事件总线与通道注册表。

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicI64, Ordering},
    },
    time::Instant,
};

use sqlx::SqlitePool;
use tokio::sync::{Notify, RwLock, broadcast, mpsc, watch};
use uuid::Uuid;

use crate::{channel::ChannelAdapter, config::Config, crypto::Crypto, throttle::LoginThrottle};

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
    use super::{ChannelAdmission, ChannelErrorKind, RouteKey, SendStartGuard};
    use std::time::Duration;

    #[tokio::test]
    async fn send_start_guard_releases_on_timeout_and_cancellation() {
        let admission = ChannelAdmission::default();
        let key = RouteKey::new("qq", "test");
        let result = tokio::time::timeout(Duration::from_millis(10), async {
            let _guard = SendStartGuard::reserve(&admission, &key).expect("reserve");
            std::future::pending::<()>().await;
        })
        .await;
        assert!(result.is_err());
        tokio::time::timeout(Duration::from_secs(1), admission.wait_send_starts(&key))
            .await
            .expect("timed-out send start must be released");

        let guard = SendStartGuard::reserve(&admission, &key).expect("reserve again");
        drop(guard);
        tokio::time::timeout(Duration::from_secs(1), admission.wait_all())
            .await
            .expect("dropped send start must be released");
    }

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
    /// 当前运行代次；旧 supervisor 与旧 worker 不能覆盖新代次。
    pub generation: u64,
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
        /// 投递时对应的通道代次。
        generation: u64,
        job_id: String,
        client_token_id: String,
        /// 本次领取的唯一标识；回执必须带上它，旧领取不能覆盖新领取。
        dispatch_token: String,
        target: String,
        payload: Vec<u8>,
    },
    /// 唤醒空闲 worker，使其在热更新关门后丢弃积压并退出。
    Stop { generation: u64 },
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

type ChannelAdapterRegistry = HashMap<RouteKey, (u64, Arc<dyn ChannelAdapter>)>;

/// 命令未进入 worker 的原因；不保留可能含消息内容的命令。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ChannelSendError {
    Full,
    Closed,
}

/// axum handler 共享状态。
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub pool: SqlitePool,
    pub crypto: Arc<Crypto>,
    pub events: broadcast::Sender<GatewayEvent>,
    pub channels: Arc<RwLock<HashMap<RouteKey, ChannelHandle>>>,
    /// 各路由发送准入与停机策略；只协调瞬时状态，不保存通道快照。
    pub(crate) channel_admission: Arc<ChannelAdmission>,
    /// dispatcher 只读的 adapter 副本；代次与 `channels` 一起复核。
    pub(crate) channel_adapters: Arc<RwLock<ChannelAdapterRegistry>>,
    /// 单路由生命周期与秘密提交的管理器。
    pub channel_manager: Arc<crate::channel::ChannelManager>,
    /// QQ 扫码任务的会话级生命周期；不持有秘密记录。
    pub qq_login: Arc<crate::qq::login::LoginManager>,
    /// 后台提交状态对真实扫码管理器的弱引用；前向恢复必须清理真实任务槽位。
    qq_login_cleanup: Option<Weak<crate::qq::login::LoginManager>>,
    /// 敏感提交与会话失效互斥；读锁覆盖校验到原子 rename 的完整临界区。
    pub(crate) session_commit_gate: Arc<RwLock<()>>,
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
            channel_admission: Arc::new(ChannelAdmission::default()),
            channel_adapters: Arc::new(RwLock::new(HashMap::new())),
            channel_manager: Arc::new(crate::channel::ChannelManager::new()),
            qq_login: Arc::new(crate::qq::login::LoginManager::new()),
            qq_login_cleanup: None,
            session_commit_gate: Arc::new(RwLock::new(())),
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

    /// 后台扫码提交使用同一运行期注册表，但隔离扫码管理器，避免能力引用环。
    /// 隔离状态保留真实管理器的弱引用，供提交后的前向恢复清理旧 revision 任务。
    pub(crate) fn for_scan_submission(&self) -> Self {
        Self {
            config: Arc::clone(&self.config),
            pool: self.pool.clone(),
            crypto: Arc::clone(&self.crypto),
            events: self.events.clone(),
            channels: Arc::clone(&self.channels),
            channel_admission: Arc::clone(&self.channel_admission),
            channel_adapters: Arc::clone(&self.channel_adapters),
            channel_manager: Arc::clone(&self.channel_manager),
            qq_login: Arc::new(crate::qq::login::LoginManager::new()),
            qq_login_cleanup: Some(Arc::downgrade(&self.qq_login)),
            session_commit_gate: Arc::clone(&self.session_commit_gate),
            login_throttle: Arc::clone(&self.login_throttle),
            health: Arc::clone(&self.health),
            instance_id: self.instance_id.clone(),
            started_at: self.started_at,
            shutdown: Arc::clone(&self.shutdown),
        }
    }

    /// 前向恢复使用的扫码管理器；隔离提交状态失效时回退到自身的空管理器。
    pub(crate) fn qq_login_for_route_cleanup(&self) -> Arc<crate::qq::login::LoginManager> {
        self.qq_login_cleanup
            .as_ref()
            .and_then(|manager| manager.upgrade())
            .unwrap_or_else(|| Arc::clone(&self.qq_login))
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

    /// 停机广播后等待已开始的敏感提交完成；新提交会在读锁内复查 shutdown 并拒绝。
    pub(crate) async fn wait_for_session_commits(&self) {
        let _guard = self.session_commit_gate.write().await;
    }
}

/// 热更新丢弃积压，全局关机则保留原有队列排空语义。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum QueuePolicy {
    Accept,
    /// 提交临界期：已有队列等待，但不允许新发送起点。
    Hold,
    Drain,
    Drop,
}

/// 每个路由独立的发送起点门禁；锁内不得等待网络或持有注册表写锁。
pub(crate) struct ChannelAdmission {
    routes: Mutex<HashMap<RouteKey, Arc<RouteAdmission>>>,
}

impl Default for ChannelAdmission {
    fn default() -> Self {
        Self {
            routes: Mutex::new(HashMap::new()),
        }
    }
}

impl ChannelAdmission {
    pub(crate) fn route(&self, key: &RouteKey) -> Arc<RouteAdmission> {
        let mut routes = self.routes.lock().unwrap_or_else(|err| err.into_inner());
        routes
            .entry(key.clone())
            .or_insert_with(|| Arc::new(RouteAdmission::default()))
            .clone()
    }

    /// 停止接收新发送；已经预留发送起点的临界区允许完成。
    pub(crate) fn stop(&self, key: &RouteKey, policy: QueuePolicy) {
        let admission = self.route(key);
        admission
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .policy = policy;
        admission.policy_tx.send_replace(policy);
        admission.changed.notify_one();
    }

    /// 预留一次发送起点；热更新已关门时拒绝，全局排空仍允许已有队列。
    pub(crate) fn reserve_send_start(&self, key: &RouteKey) -> bool {
        let admission = self.route(key);
        let mut state = admission
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if matches!(state.policy, QueuePolicy::Hold | QueuePolicy::Drop) {
            return false;
        }
        state.pending_send_starts = state.pending_send_starts.saturating_add(1);
        true
    }

    /// 发送端投递与停止共用短锁；调用方只传注册表快照，锁内不等待。
    pub(crate) fn try_send(
        &self,
        key: &RouteKey,
        generation: u64,
        channels: &HashMap<RouteKey, ChannelHandle>,
        command: ChannelCommand,
    ) -> std::result::Result<(), ChannelSendError> {
        let admission = self.route(key);
        let state = admission
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if !matches!(state.policy, QueuePolicy::Accept | QueuePolicy::Drain) {
            return Err(ChannelSendError::Closed);
        }
        let Some(handle) = channels.get(key) else {
            return Err(ChannelSendError::Closed);
        };
        if handle.generation != generation
            || handle.state != ChannelState::Online
            || handle.tx.is_none()
        {
            return Err(ChannelSendError::Closed);
        }
        handle
            .tx
            .as_ref()
            .expect("checked above")
            .try_send(command)
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => ChannelSendError::Full,
                mpsc::error::TrySendError::Closed(_) => ChannelSendError::Closed,
            })
    }

    pub(crate) fn release_send_start(&self, key: &RouteKey) {
        let admission = self.route(key);
        let mut state = admission
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        state.pending_send_starts = state.pending_send_starts.saturating_sub(1);
        drop(state);
        admission.changed.notify_one();
    }

    pub(crate) async fn wait_send_starts(&self, key: &RouteKey) {
        let admission = self.route(key);
        loop {
            let changed = admission.changed.notified();
            {
                let state = admission
                    .state
                    .lock()
                    .unwrap_or_else(|err| err.into_inner());
                if state.pending_send_starts == 0 {
                    return;
                }
            }
            changed.await;
        }
    }

    pub(crate) async fn wait_all(&self) {
        let admissions = self
            .routes
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .values()
            .cloned()
            .collect::<Vec<_>>();
        futures_util::future::join_all(admissions.into_iter().map(|admission| async move {
            loop {
                let changed = admission.changed.notified();
                {
                    let state = admission
                        .state
                        .lock()
                        .unwrap_or_else(|err| err.into_inner());
                    if state.pending_send_starts == 0 {
                        return;
                    }
                }
                changed.await;
            }
        }))
        .await;
    }

    pub(crate) fn policy(&self, key: &RouteKey) -> QueuePolicy {
        self.route(key)
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .policy
    }

    pub(crate) fn subscribe(&self, key: &RouteKey) -> watch::Receiver<QueuePolicy> {
        self.route(key).policy_tx.subscribe()
    }

    /// Hold 必须等到提交成功或回滚；Drop 则立即丢弃当前代次积压。
    pub(crate) async fn wait_dispatchable(&self, key: &RouteKey) -> bool {
        let mut policy = self.subscribe(key);
        loop {
            if *policy.borrow_and_update() == QueuePolicy::Accept {
                return true;
            }
            if matches!(*policy.borrow(), QueuePolicy::Accept | QueuePolicy::Drain) {
                return true;
            }
            if *policy.borrow() == QueuePolicy::Drop {
                return false;
            }
            if policy.changed().await.is_err() {
                return false;
            }
        }
    }

    pub(crate) fn open(&self, key: &RouteKey) {
        let admission = self.route(key);
        admission
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .policy = QueuePolicy::Accept;
        admission.policy_tx.send_replace(QueuePolicy::Accept);
    }
}

/// 门禁预留与停止共用一把短锁；DB 写入在锁外进行，停止等待预留归零。
pub(crate) struct RouteAdmission {
    state: Mutex<RouteAdmissionState>,
    pub(crate) changed: Notify,
    policy_tx: watch::Sender<QueuePolicy>,
}

impl Default for RouteAdmission {
    fn default() -> Self {
        let (policy_tx, _) = watch::channel(QueuePolicy::Accept);
        Self {
            state: Mutex::new(RouteAdmissionState::default()),
            changed: Notify::new(),
            policy_tx,
        }
    }
}

pub(crate) struct RouteAdmissionState {
    pub(crate) policy: QueuePolicy,
    pub(crate) pending_send_starts: usize,
}

impl Default for RouteAdmissionState {
    fn default() -> Self {
        Self {
            policy: QueuePolicy::Accept,
            pending_send_starts: 0,
        }
    }
}

/// 发送起点预留的 RAII 守卫；超时、取消或 panic 都会释放，避免永久阻塞 Hold/停机。
pub(crate) struct SendStartGuard {
    admission: Arc<RouteAdmission>,
}

impl SendStartGuard {
    pub(crate) fn reserve(admission: &ChannelAdmission, key: &RouteKey) -> Option<Self> {
        admission.reserve_send_start(key).then(|| {
            let route = admission.route(key);
            Self { admission: route }
        })
    }
}

impl Drop for SendStartGuard {
    fn drop(&mut self) {
        let mut state = self
            .admission
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.pending_send_starts = state.pending_send_starts.saturating_sub(1);
        drop(state);
        self.admission.changed.notify_one();
    }
}
