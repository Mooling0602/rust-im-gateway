//! WebUI 扫码任务：单活动任务、TTL、会话归属与 revision 门禁。
//!
//! 创建后由有界后台任务每 2 秒轮询一次；取消、会话失效或停机通过代次通知与
//! abort 立即停止，迟到的上游结果不能写入新任务或覆盖当前绑定。

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    pin::Pin,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use sqlx::SqlitePool;
use tokio::{
    sync::{Mutex, watch},
    task::JoinHandle,
    time::Instant,
};

use crate::{
    channel::ChannelErrorKind,
    state::{AppState, RouteKey},
};

use super::{
    binding::{BindPoll, BindTask, create_bind_task_at},
    http::{BoundCredentials, QqError},
};
use crate::web::auth::Session;

const TASK_TTL: Duration = Duration::from_secs(10 * 60);
const CREATE_WINDOW: Duration = Duration::from_secs(10 * 60);
const CREATE_LIMIT: usize = 3;
const POLL_INTERVAL: Duration = Duration::from_secs(2);
const SESSION_WATCHDOG_INTERVAL: Duration = Duration::from_secs(1);

/// 页面展示的扫码状态；不含 task_id、AES key、会话或秘密。
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "PascalCase")]
pub enum QrStatus {
    Waiting,
    Complete,
    Expired,
    Failed,
}

impl std::fmt::Display for QrStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Waiting => "等待扫码",
            Self::Complete => "已完成",
            Self::Expired => "已过期",
            Self::Failed => "失败",
        })
    }
}

impl QrStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Waiting => "Waiting",
            Self::Complete => "Complete",
            Self::Expired => "Expired",
            Self::Failed => "Failed",
        }
    }
}

impl QrStatus {
    /// 是否仍应由页面自动轮询。
    pub fn is_waiting(self) -> bool {
        self == Self::Waiting
    }

    /// 扫码已成功解密，等待自动或手动提交。
    pub fn is_complete(self) -> bool {
        self == Self::Complete
    }

    /// 终态必须由管理员显式重新发起。
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Expired | Self::Failed)
    }
}

/// 可供 WebUI 渲染的任务快照；路由与会话归属只保留在管理器内部。
#[derive(Clone, Debug, serde::Serialize)]
pub struct QrTaskView {
    pub qr_data_url: String,
    pub status: QrStatus,
    pub expires_in_secs: u64,
    /// 服务端提交结果；只含固定脱敏文案，不含秘密或原始上游错误。
    pub error: Option<&'static str>,
    pub error_retryable: bool,
    pub saving: bool,
}

struct ActiveTask {
    id: u64,
    route: RouteKey,
    session_id: String,
    revision: u64,
    view: QrTaskView,
    created_at: Instant,
    session_expires_at_ms: Option<i64>,
    expiration: Option<JoinHandle<()>>,
    bind: Option<Arc<BindTask>>,
    credentials: Option<BoundCredentials>,
    error: Option<ChannelErrorKind>,
    poller: Option<JoinHandle<()>>,
    submitting: Option<Arc<SubmissionPermit>>,
    /// 创建时已校验的提交授权；后台任务只持有能力，不接收浏览器提交。
    submit: Option<Arc<ScanSubmission>>,
}

/// 一次扫码提交的上下文；创建时完成 Origin、CSRF 与换绑确认校验。
pub struct ScanSubmission {
    pub(crate) manager: Weak<LoginManager>,
    pub(crate) session_id: String,
    pub(crate) csrf_fingerprint: String,
    pub(crate) admin_user: String,
    pub(crate) route: RouteKey,
    pub(crate) revision: u64,
    pub(crate) session_expires_at_ms: i64,
    pub(crate) shutdown: watch::Receiver<bool>,
}

impl ScanSubmission {
    /// 仅在 WebUI 完成 Origin、动作 CSRF、提交 CSRF、会话与换绑确认校验后构造。
    pub(crate) fn new(
        state: &AppState,
        manager: &Arc<LoginManager>,
        session: &Session,
        route: RouteKey,
        revision: u64,
    ) -> Self {
        Self {
            manager: Arc::downgrade(manager),
            session_id: session.id.clone(),
            csrf_fingerprint: crate::hash::sha256_hex(&session.csrf_token),
            admin_user: session.admin_user.clone(),
            route,
            revision,
            session_expires_at_ms: session.expires_at_ms,
            shutdown: state.shutdown_receiver(),
        }
    }
}

/// 提交许可的线性化状态；取消与最终 rename 前授权共用同一把短锁。
struct SubmissionPermit {
    state: std::sync::Mutex<PermitState>,
}

#[derive(Default)]
struct PermitState {
    active: bool,
    authorized: bool,
}

impl SubmissionPermit {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(PermitState {
                active: true,
                authorized: false,
            }),
        })
    }

    pub(crate) fn is_active(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .active
    }

    pub(crate) fn cancel(&self) {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .active = false;
    }

    /// 原子取得提交权；返回 false 表示取消或过期先于提交获胜。
    pub(crate) fn authorize(&self) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if !state.active || state.authorized {
            return false;
        }
        state.authorized = true;
        true
    }

    fn release(&self) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.active = false;
    }
}

/// WebUI 安装的后台提交器；LoginManager 只持 Weak，避免与 AppState 形成引用环。
pub trait ScanAutoSubmitter: Send + Sync {
    fn submit(
        &self,
        submission: Arc<ScanSubmission>,
        lease: CredentialLease,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

/// 原子登记边界上的受控异步暂停；只接受进程内测试安装。
#[doc(hidden)]
pub type ScanSessionCheckHook =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// 创建登记的会话复核上下文；包含共享提交门，调用方不必分别复制数据库与锁。
#[doc(hidden)]
pub struct ScanSessionRegistration {
    pub pool: SqlitePool,
    pub session_id: String,
    pub csrf_token: String,
    pub commit_gate: Arc<tokio::sync::RwLock<()>>,
}

struct SessionRegistration {
    pool: SqlitePool,
    session_id: String,
    csrf_token: String,
    commit_gate: Arc<tokio::sync::RwLock<()>>,
}

impl From<ScanSessionRegistration> for SessionRegistration {
    fn from(registration: ScanSessionRegistration) -> Self {
        Self {
            pool: registration.pool,
            session_id: registration.session_id,
            csrf_token: registration.csrf_token,
            commit_gate: registration.commit_gate,
        }
    }
}

struct PendingCreation {
    route: RouteKey,
    session_id: String,
    revision: u64,
    epoch: u64,
    slot: Arc<AtomicBool>,
    /// 创建请求也必须受会话绝对到期时间约束。
    session_expires_at_ms: Option<i64>,
    expiration: Option<JoinHandle<()>>,
}

/// 创建请求的同步 RAII 许可；调用方 future 被取消时也会释放槽位。
struct CreationPermit {
    slot: Arc<AtomicBool>,
}

impl Drop for CreationPermit {
    fn drop(&mut self) {
        self.slot.store(false, Ordering::Release);
    }
}

/// 一次扫码提交的凭据访问与并发许可；失败或请求取消时只释放许可，不清掉可重试凭据。
pub struct CredentialLease {
    manager: Weak<Mutex<State>>,
    id: u64,
    route: RouteKey,
    session_id: String,
    revision: u64,
    submitting: Arc<SubmissionPermit>,
    deadline: Instant,
    session_expires_at_ms: i64,
    shutdown: watch::Receiver<bool>,
}

impl CredentialLease {
    pub async fn credentials(&self) -> Result<(String, zeroize::Zeroizing<String>), QqError> {
        self.validate_session_expiry()?;
        if self.deadline <= Instant::now() {
            return Err(QqError::new(
                ChannelErrorKind::Timeout,
                "QR task expired; create a new task",
            ));
        }
        let Some(manager) = self.manager.upgrade() else {
            return Err(QqError::new(
                ChannelErrorKind::Unavailable,
                "QR task manager is shutting down",
            ));
        };
        let state = manager.lock().await;
        let task = state.active.as_ref().ok_or_else(|| {
            QqError::new(ChannelErrorKind::Rejected, "QR task is no longer active")
        })?;
        Self::validate_active(task, self)?;
        let credentials = task.credentials.as_ref().ok_or_else(|| {
            QqError::new(
                ChannelErrorKind::Unavailable,
                "QR credentials are unavailable",
            )
        })?;
        Ok((credentials.app_id.clone(), credentials.app_secret.clone()))
    }

    /// 最终提交前复核归属、TTL 与提交许可，防止 token 验证跨越任务有效期。
    pub async fn validate_for_submission(&self) -> Result<(), QqError> {
        self.validate().await
    }

    async fn validate(&self) -> Result<(), QqError> {
        self.validate_session_expiry()?;
        if self.deadline <= Instant::now() {
            return Err(QqError::new(
                ChannelErrorKind::Timeout,
                "QR task expired; create a new task",
            ));
        }
        let Some(manager) = self.manager.upgrade() else {
            return Err(QqError::new(
                ChannelErrorKind::Unavailable,
                "QR task manager is shutting down",
            ));
        };
        let state = manager.lock().await;
        let task = state.active.as_ref().ok_or_else(|| {
            QqError::new(ChannelErrorKind::Rejected, "QR task is no longer active")
        })?;
        Self::validate_active(task, self)
    }

    fn validate_session_expiry(&self) -> Result<(), QqError> {
        if self.session_expires_at_ms <= crate::timeutil::now_ms() {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "administrator session expired",
            ));
        }
        Ok(())
    }

    fn validate_active(task: &ActiveTask, lease: &CredentialLease) -> Result<(), QqError> {
        if remaining(task).is_zero() || lease.deadline <= Instant::now() {
            return Err(QqError::new(
                ChannelErrorKind::Timeout,
                "QR task expired; create a new task",
            ));
        }
        if !lease.submitting.is_active() {
            return Err(QqError::new(
                ChannelErrorKind::Rejected,
                "QR task submission was canceled",
            ));
        }
        if task.id != lease.id
            || task.route != lease.route
            || task.session_id != lease.session_id
            || task.revision != lease.revision
            || task
                .submitting
                .as_ref()
                .is_none_or(|submitting| !Arc::ptr_eq(submitting, &lease.submitting))
        {
            return Err(QqError::new(
                ChannelErrorKind::Rejected,
                "QR task ownership changed",
            ));
        }
        if status(task) != QrStatus::Complete {
            return Err(QqError::new(
                ChannelErrorKind::Unavailable,
                "QR task is no longer complete",
            ));
        }
        Ok(())
    }

    pub(crate) fn validate_at_commit(&self) -> Result<(), QqError> {
        if self.deadline <= Instant::now() {
            return Err(QqError::new(
                ChannelErrorKind::Timeout,
                "QR task expired before commit",
            ));
        }
        if self.session_expires_at_ms <= crate::timeutil::now_ms() {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "administrator session expired before commit",
            ));
        }
        if *self.shutdown.borrow() {
            return Err(QqError::new(
                ChannelErrorKind::Unavailable,
                "gateway is shutting down",
            ));
        }
        if !self.submitting.is_active() {
            return Err(QqError::new(
                ChannelErrorKind::Rejected,
                "QR task submission was canceled",
            ));
        }
        if !self.submitting.authorize() {
            return Err(QqError::new(
                ChannelErrorKind::Rejected,
                "QR task submission was canceled",
            ));
        }
        Ok(())
    }
}

impl Drop for CredentialLease {
    fn drop(&mut self) {
        self.submitting.release();
    }
}

#[derive(Default)]
struct State {
    next_id: u64,
    active: Option<ActiveTask>,
    creation: Option<PendingCreation>,
    /// 已提交 revision 的下界；阻止前向清理之后迟到的旧 revision 创建请求占槽。
    revision_floors: HashMap<RouteKey, u64>,
    creations: VecDeque<Instant>,
    shutting_down: bool,
    auto_tasks: Vec<JoinHandle<()>>,
}

/// 全进程仅一条扫码任务；创建、轮询结果与提交都在管理锁内线性化。
pub struct LoginManager {
    state: Arc<Mutex<State>>,
    client: reqwest::Client,
    auto_submit: OnceLock<Arc<dyn ScanAutoSubmitter>>,
    session_check_hook: OnceLock<ScanSessionCheckHook>,
    cancel: watch::Sender<u64>,
    bind_endpoints: OnceLock<(String, String)>,
}

impl Default for LoginManager {
    fn default() -> Self {
        Self::new()
    }
}

impl LoginManager {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(10))
            .build()
            .expect("build QR bind HTTP client");
        Self::with_client(client)
    }

    fn with_client(client: reqwest::Client) -> Self {
        let (cancel, _) = watch::channel(0);
        Self {
            state: Arc::new(Mutex::new(State::default())),
            client,
            auto_submit: OnceLock::new(),
            session_check_hook: OnceLock::new(),
            cancel,
            bind_endpoints: OnceLock::new(),
        }
    }

    /// 仅供离线测试注入 loopback 绑定端点。
    #[doc(hidden)]
    pub fn with_bind_endpoints(self, create_url: String, poll_url: String) -> Self {
        self.set_bind_endpoints(create_url, poll_url);
        self
    }

    /// 仅供进程内测试注入 loopback 端点，同时保留已安装的后台提交器。
    /// 首次配置允许在管理器已共享或已有弱引用后完成，不要求 Arc 唯一。
    #[doc(hidden)]
    pub fn set_bind_endpoints(&self, create_url: String, poll_url: String) {
        self.bind_endpoints
            .set((create_url, poll_url))
            .expect("QR bind endpoints already configured");
    }

    /// 安装 WebUI 自动保存回调；只有进程内 bootstrap 能设置，浏览器不能直接调用。
    /// 一次性配置不要求 Arc 唯一，因此提交状态可以安全保留真实管理器的弱引用。
    pub fn set_auto_submit(&self, submit: Arc<dyn ScanAutoSubmitter>) {
        self.auto_submit
            .set(submit)
            .unwrap_or_else(|_| panic!("QQ scan auto submitter already configured"));
    }

    /// 仅供进程内受控测试暂停首次会话校验与原子复核/登记之间的窗口。
    #[doc(hidden)]
    pub fn set_session_check_hook(&self, hook: ScanSessionCheckHook) {
        let _ = self.session_check_hook.set(hook);
    }

    fn bind_endpoints(&self) -> (&str, &str) {
        self.bind_endpoints
            .get()
            .map(|(create, poll)| (create.as_str(), poll.as_str()))
            .unwrap_or((super::http::BIND_CREATE_URL, super::http::BIND_POLL_URL))
    }

    /// 创建任务；调用方必须已校验管理员会话、CSRF、来源、确认与路由。
    pub async fn create(
        &self,
        route: RouteKey,
        session_id: String,
        revision: u64,
        source: &str,
        submission: Option<Arc<ScanSubmission>>,
    ) -> Result<QrTaskView, QqError> {
        self.create_inner(route, session_id, revision, source, submission, None)
            .await
    }

    /// 会话复核与创建槽位登记在同一个管理器锁内完成，logout 不能插入两者之间。
    /// 只读复核失败返回 Authentication，数据库错误返回 Internal。
    pub async fn create_with_session_check(
        &self,
        route: RouteKey,
        registration: ScanSessionRegistration,
        revision: u64,
        source: &str,
        submission: Option<Arc<ScanSubmission>>,
    ) -> Result<QrTaskView, QqError> {
        let session_id = registration.session_id.clone();
        self.create_inner(
            route,
            session_id,
            revision,
            source,
            submission,
            Some(registration.into()),
        )
        .await
    }

    async fn create_inner(
        &self,
        route: RouteKey,
        session_id: String,
        revision: u64,
        source: &str,
        submission: Option<Arc<ScanSubmission>>,
        registration: Option<SessionRegistration>,
    ) -> Result<QrTaskView, QqError> {
        if registration.is_some()
            && let Some(hook) = self.session_check_hook.get()
        {
            hook().await;
        }
        // 与 logout/最终提交共用 gate → manager → DB 锁序；读锁只覆盖复核与登记。
        let _session_guard = if let Some(registration) = &registration {
            Some(registration.commit_gate.clone().read_owned().await)
        } else {
            None
        };
        let mut state = self.state.lock().await;
        Self::prune(&mut state);
        if state.shutting_down {
            return Err(QqError::new(
                ChannelErrorKind::Unavailable,
                "qq login manager is shutting down",
            ));
        }
        if let Some(registration) = &registration
            && !crate::web::auth::session_active_in_pool(
                &registration.pool,
                &registration.session_id,
                &registration.csrf_token,
            )
            .await
            .map_err(|error| {
                tracing::warn!(error = %error, "QQ create session recheck failed");
                QqError::new(
                    ChannelErrorKind::Internal,
                    "administrator session check failed",
                )
            })?
        {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "administrator session is no longer active",
            ));
        }
        if state
            .revision_floors
            .get(&route)
            .is_some_and(|floor| revision < *floor)
        {
            return Err(QqError::new(
                ChannelErrorKind::Rejected,
                "QR route revision is stale",
            ));
        }
        if state
            .creation
            .as_ref()
            .is_some_and(|creation| creation.slot.load(Ordering::Acquire))
        {
            return Err(QqError::new(
                ChannelErrorKind::Unavailable,
                "another QR bind task is active",
            ));
        }
        if state.creations.len() >= CREATE_LIMIT {
            return Err(QqError::new(
                ChannelErrorKind::RateLimited,
                "QR bind creation rate limit",
            ));
        }
        let mut previous = match state.active.as_ref() {
            None => None,
            Some(task)
                if matches!(task.view.status, QrStatus::Expired | QrStatus::Failed)
                    || (task.view.status == QrStatus::Complete
                        && task.view.error.is_some()
                        && task
                            .submitting
                            .as_ref()
                            .is_none_or(|permit| !permit.is_active())) =>
            {
                state.active.take()
            }
            Some(_) => {
                return Err(QqError::new(
                    ChannelErrorKind::Unavailable,
                    "another QR bind task is active",
                ));
            }
        };
        if let Some(task) = previous.as_mut() {
            cancel_task_submission(task);
        }
        let epoch = *self.cancel.borrow();
        let slot = Arc::new(AtomicBool::new(true));
        let _creation_permit = CreationPermit {
            slot: Arc::clone(&slot),
        };
        state.creations.push_back(Instant::now());
        state.creation = Some(PendingCreation {
            route: route.clone(),
            session_id: session_id.clone(),
            revision,
            epoch,
            slot: Arc::clone(&slot),
            session_expires_at_ms: submission
                .as_ref()
                .map(|submit| submit.session_expires_at_ms),
            expiration: None,
        });
        if let Some(expires_at) = submission
            .as_ref()
            .map(|submit| submit.session_expires_at_ms)
            .filter(|expires| *expires < i64::MAX / 2)
        {
            let expiration = tokio::spawn(expire_at_deadline(
                Arc::downgrade(&self.state),
                self.cancel.clone(),
                None,
                epoch,
                true,
                expires_at,
            ));
            state
                .creation
                .as_mut()
                .expect("creation registered")
                .expiration = Some(expiration);
        }
        drop(_session_guard);
        drop(state);
        if let Some(previous) = previous {
            stop_poller(previous).await;
        }

        let (create_url, poll_url) = self.bind_endpoints();
        let mut canceled = self.cancel.subscribe();
        let result = tokio::select! {
            biased;
            _ = wait_for_cancel(&mut canceled, epoch) => Err(QqError::new(
                ChannelErrorKind::Authentication,
                "QR bind creation was canceled",
            )),
            result = create_bind_task_at(
                self.client.clone(),
                create_url,
                poll_url,
            ) => result,
        };

        let mut state = self.state.lock().await;
        if state
            .creation
            .as_ref()
            .is_some_and(|creation| creation.epoch == epoch && Arc::ptr_eq(&creation.slot, &slot))
        {
            clear_creation(&mut state);
        }
        if state.shutting_down || *self.cancel.borrow() != epoch {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "QR bind creation was canceled",
            ));
        }
        let bind: Arc<BindTask> = Arc::new(result?);
        if let Some(expires_at) = submission
            .as_ref()
            .map(|submit| submit.session_expires_at_ms)
            .filter(|expires| *expires < i64::MAX / 2)
            && expires_at <= crate::timeutil::now_ms()
        {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "administrator session is no longer active",
            ));
        }
        let session_expires_at_ms = submission
            .as_ref()
            .map_or(i64::MAX, |submit| submit.session_expires_at_ms);
        let created_at = Instant::now();
        if session_expires_at_ms <= crate::timeutil::now_ms() {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "administrator session is no longer active",
            ));
        }
        if submission.as_ref().is_some_and(|submission| {
            submission.route != route
                || submission.session_id != session_id
                || submission.revision != revision
        }) {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "QR submission authority does not match task",
            ));
        }
        let qr_svg = qr_svg(&bind.qr_url(source))?;
        let qr_data_url = format!(
            "data:image/svg+xml;base64,{}",
            base64::Engine::encode(
                &base64::engine::general_purpose::STANDARD,
                qr_svg.as_bytes(),
            )
        );
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        let view = QrTaskView {
            qr_data_url,
            status: QrStatus::Waiting,
            expires_in_secs: TASK_TTL.as_secs(),
            error: None,
            error_retryable: false,
            saving: false,
        };
        let weak = Arc::downgrade(&self.state);
        let poller_bind = Arc::clone(&bind);
        let poller_cancel = self.cancel.subscribe();
        let poller_submit = self.auto_submit.get().cloned();
        let poller = tokio::spawn(async move {
            poll_loop(weak, poller_bind, id, epoch, poller_cancel, poller_submit).await;
        });
        state.active = Some(ActiveTask {
            id,
            route,
            session_id,
            revision,
            view: view.clone(),
            created_at,
            session_expires_at_ms: submission
                .as_ref()
                .map(|submit| submit.session_expires_at_ms),
            expiration: None,
            bind: Some(bind),
            credentials: None,
            error: None,
            poller: Some(poller),
            submitting: None,
            submit: submission.clone(),
        });
        if let Some(expires_at) = submission
            .as_ref()
            .map(|submit| submit.session_expires_at_ms)
            .filter(|expires| *expires < i64::MAX / 2)
        {
            let expiration_task = tokio::spawn(expire_at_deadline(
                Arc::downgrade(&self.state),
                self.cancel.clone(),
                Some((id, revision)),
                epoch,
                false,
                expires_at,
            ));
            if let Some(task) = state.active.as_mut() {
                task.expiration = Some(expiration_task);
            }
        }
        Ok(view)
    }

    /// 只读当前视图，不发起上游轮询；后台 poller 独立更新状态。
    pub async fn view(
        &self,
        route: &RouteKey,
        session_id: &str,
        revision: u64,
    ) -> Result<Option<QrTaskView>, QqError> {
        let mut state = self.state.lock().await;
        Self::prune(&mut state);
        let Some(task) = state.active.as_mut() else {
            return Ok(None);
        };
        if task.route != *route || task.session_id != session_id {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "QR task session does not match",
            ));
        }
        if task.revision != revision {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "QR task revision does not match",
            ));
        }
        task.view.status = status(task);
        task.view.expires_in_secs = remaining(task).as_secs();
        task.view.saving = task
            .submitting
            .as_ref()
            .is_some_and(|permit| permit.is_active());
        if remaining(task).is_zero() {
            expire_task(task);
        }
        Ok(Some(task.view.clone()))
    }

    /// 返回后台结果；WebUI 在完成时自动或手动提交，成功落盘前保留凭据供重试。
    pub async fn poll(
        &self,
        route: &RouteKey,
        session_id: &str,
        revision: u64,
    ) -> Result<Option<QrTaskView>, QqError> {
        self.view(route, session_id, revision).await
    }

    /// 校验归属与 TTL，为一次验证借出完成凭据；失败或请求取消时只释放提交许可。
    pub async fn lease_credentials(
        &self,
        route: &RouteKey,
        session_id: &str,
        revision: u64,
    ) -> Result<Option<CredentialLease>, QqError> {
        let mut state = self.state.lock().await;
        Self::prune(&mut state);
        let Some(task) = state.active.as_mut() else {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "QR task is no longer active",
            ));
        };
        if task.route != *route || task.session_id != session_id {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "QR task session does not match",
            ));
        }
        if task.revision != revision {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "QR task revision does not match",
            ));
        }
        task.view.status = status(task);
        task.view.expires_in_secs = remaining(task).as_secs();
        task.view.saving = task
            .submitting
            .as_ref()
            .is_some_and(|permit| permit.is_active());
        if remaining(task).is_zero() {
            expire_task(task);
        }
        match task.view.status {
            QrStatus::Waiting => return Ok(None),
            QrStatus::Complete => {}
            QrStatus::Expired => {
                return Err(QqError::new(
                    ChannelErrorKind::Timeout,
                    "QR task expired; create a new task",
                ));
            }
            QrStatus::Failed => {
                return Err(QqError::new(
                    ChannelErrorKind::Unavailable,
                    "QR task failed; use manual configuration",
                ));
            }
        }
        if task
            .submitting
            .as_ref()
            .is_some_and(|permit| permit.is_active())
        {
            return Ok(None);
        }
        let submitting = SubmissionPermit::new();
        task.submitting = Some(Arc::clone(&submitting));
        task.view.error = None;
        task.view.error_retryable = false;
        task.view.saving = true;
        Ok(Some(CredentialLease {
            manager: Arc::downgrade(&self.state),
            id: task.id,
            route: task.route.clone(),
            session_id: task.session_id.clone(),
            revision: task.revision,
            submitting,
            deadline: Instant::now() + remaining(task),
            session_expires_at_ms: task
                .submit
                .as_ref()
                .map_or(i64::MAX, |submit| submit.session_expires_at_ms),
            shutdown: task.submit.as_ref().map_or_else(
                || {
                    let (_, shutdown) = watch::channel(false);
                    shutdown
                },
                |submit| submit.shutdown.clone(),
            ),
        }))
    }

    /// 凭据验证并持久化完成后清理对应任务；提交授权只由 validate_for_submission 负责。
    pub async fn finish_submission(&self, lease: &CredentialLease) -> Result<(), QqError> {
        let task = {
            let mut state = self.state.lock().await;
            Self::prune(&mut state);
            if let Some(task) = state.active.as_ref() {
                if task.id != lease.id {
                    // 成功换绑会取消旧任务；后续新建任务不能被本次清理误删或误报失败。
                    return Ok(());
                }
                if task.route != lease.route
                    || task.session_id != lease.session_id
                    || task.revision != lease.revision
                    || task
                        .submitting
                        .as_ref()
                        .is_none_or(|submitting| !Arc::ptr_eq(submitting, &lease.submitting))
                {
                    return Err(QqError::new(
                        ChannelErrorKind::Authentication,
                        "QR task ownership changed",
                    ));
                }
            } else {
                // 成功换绑会先取消本路由任务；清理必须是幂等的。
                return Ok(());
            }
            let mut task = state.active.take().expect("checked above");
            cancel_task_submission(&mut task);
            task
        };
        stop_poller(task).await;
        Ok(())
    }

    /// 后台提交结束后显示安全结果；不改动提交许可，由 lease 的 Drop 释放。
    pub async fn record_submission_result(
        &self,
        lease: &CredentialLease,
        error: Option<&'static str>,
        retryable: bool,
    ) {
        let mut state = self.state.lock().await;
        Self::prune(&mut state);
        let Some(task) = state.active.as_mut() else {
            return;
        };
        if task.id == lease.id
            && task
                .submitting
                .as_ref()
                .is_some_and(|submitting| Arc::ptr_eq(submitting, &lease.submitting))
        {
            task.view.error = error;
            task.view.error_retryable = retryable;
            task.view.saving = false;
        }
    }

    /// 会话失效、撤销或新绑定开始时取消任务并清零 AES key。
    pub async fn cancel_session(&self, session_id: &str) {
        self.cancel(Some(session_id), None, None).await;
    }

    /// 取消此路由的全部扫码任务，不受 revision 限制。
    pub async fn cancel_route(&self, route: &RouteKey) {
        self.cancel(None, Some(route), None).await;
    }

    /// 只取消 revision 严格早于已提交 revision 的扫码任务，保护同代次的新二维码。
    pub async fn cancel_route_before(&self, route: &RouteKey, revision: u64) {
        self.cancel(None, Some(route), Some(revision)).await;
    }

    /// 取消唯一活动任务与正在创建的请求，并等待 poller 退出。
    pub async fn shutdown(&self) {
        let active = {
            let mut state = self.state.lock().await;
            state.shutting_down = true;
            self.cancel
                .send_modify(|epoch| *epoch = epoch.wrapping_add(1));
            clear_creation(&mut state);
            let mut active = state.active.take();
            if let Some(task) = active.as_mut() {
                cancel_task_submission(task);
            }
            active
        };
        let auto_tasks = {
            let mut state = self.state.lock().await;
            std::mem::take(&mut state.auto_tasks)
        };
        for task in &auto_tasks {
            task.abort();
        }
        for task in auto_tasks {
            let _ = task.await;
        }
        if let Some(active) = active {
            stop_poller(active).await;
        }
    }

    async fn cancel(
        &self,
        session_id: Option<&str>,
        route: Option<&RouteKey>,
        before_revision: Option<u64>,
    ) {
        let active = {
            let mut state = self.state.lock().await;
            if let (Some(route), Some(before)) = (route, before_revision) {
                let floor = state.revision_floors.entry(route.clone()).or_default();
                *floor = (*floor).max(before);
            }
            let revision_matches =
                |revision: u64| before_revision.is_none_or(|before| revision < before);
            let active_matches = state.active.as_ref().is_some_and(|task| {
                session_id.is_none_or(|session| task.session_id == session)
                    && route.is_none_or(|route| task.route == *route)
                    && revision_matches(task.revision)
            });
            let creation_matches = state.creation.as_ref().is_some_and(|creation| {
                session_id.is_none_or(|session| creation.session_id == session)
                    && route.is_none_or(|route| creation.route == *route)
                    && revision_matches(creation.revision)
            });
            if !active_matches && !creation_matches {
                return;
            }
            self.cancel
                .send_modify(|epoch| *epoch = epoch.wrapping_add(1));
            if creation_matches {
                clear_creation(&mut state);
            }
            if active_matches {
                let mut active = state.active.take();
                if let Some(task) = active.as_mut() {
                    cancel_task_submission(task);
                    if let Some(expiration) = task.expiration.take() {
                        expiration.abort();
                    }
                }
                active
            } else {
                if let Some(creation) = state.creation.as_mut()
                    && let Some(expiration) = creation.expiration.take()
                {
                    expiration.abort();
                }
                None
            }
        };
        if let Some(active) = active {
            stop_poller(active).await;
        }
    }

    fn prune(state: &mut State) {
        state.auto_tasks.retain(|task| !task.is_finished());
        if state
            .creation
            .as_ref()
            .is_some_and(|creation| !creation.slot.load(Ordering::Acquire))
        {
            clear_creation(state);
        }
        let now = Instant::now();
        while state
            .creations
            .front()
            .is_some_and(|at| now.duration_since(*at) >= CREATE_WINDOW)
        {
            state.creations.pop_front();
        }
        if let Some(task) = state.active.as_mut()
            && remaining(task).is_zero()
        {
            // 会话 watchdog 独立于展示用的 TTL 状态，仍须在会话到期时移除任务。
            expire_task(task);
        }
    }
}

fn clear_creation(state: &mut State) {
    if let Some(creation) = state.creation.take() {
        if let Some(expiration) = creation.expiration {
            expiration.abort();
        }
        creation.slot.store(false, Ordering::Release);
    }
}

/// 将管理员会话的绝对到期时间换算为本地单调时钟；已经到期则立即返回。
fn session_deadline(session_expires_at_ms: i64) -> Option<Instant> {
    let remaining_ms = session_expires_at_ms.saturating_sub(crate::timeutil::now_ms());
    if remaining_ms <= 0 {
        return Some(Instant::now());
    }
    Instant::now().checked_add(Duration::from_millis(remaining_ms as u64))
}

/// watchdog 与任务/创建共用取消代次；只清理自己对应代次，不能误删后续二维码。
async fn expire_at_deadline(
    state: Weak<Mutex<State>>,
    cancel: watch::Sender<u64>,
    task: Option<(u64, u64)>,
    epoch: u64,
    creation: bool,
    session_expires_at_ms: i64,
) {
    loop {
        let Some(deadline) = session_deadline(session_expires_at_ms) else {
            return;
        };
        let wait = deadline
            .saturating_duration_since(Instant::now())
            .min(SESSION_WATCHDOG_INTERVAL);
        tokio::time::sleep(wait).await;
        // 周期性复核墙钟，避免系统时间向前跳变后仍按旧单调截止点休眠。
        if session_expires_at_ms <= crate::timeutil::now_ms() {
            break;
        }
    }
    let Some(shared) = state.upgrade() else {
        return;
    };
    let mut state = shared.lock().await;
    if *cancel.borrow() != epoch || state.shutting_down {
        return;
    }
    let now_ms = crate::timeutil::now_ms();
    if creation {
        if state.creation.as_ref().is_some_and(|pending| {
            pending.epoch == epoch
                && pending
                    .session_expires_at_ms
                    .is_some_and(|expires| expires <= now_ms)
        }) {
            // 当前 watchdog 不能 abort 自己的 JoinHandle。
            let _ = state
                .creation
                .as_mut()
                .and_then(|pending| pending.expiration.take());
            cancel.send_modify(|current| *current = current.wrapping_add(1));
            clear_creation(&mut state);
        }
        return;
    }
    let matches = state.active.as_ref().is_some_and(|active| {
        task.is_some_and(|(id, revision)| active.id == id && active.revision == revision)
            && active
                .session_expires_at_ms
                .is_some_and(|expires| expires <= now_ms)
    });
    if matches {
        let mut task = state.active.take().expect("checked above");
        cancel_task_submission(&mut task);
        // 当前 watchdog 已持有自己的 JoinHandle；丢弃句柄而非自 abort。
        let _ = task.expiration.take();
        cancel.send_modify(|current| *current = current.wrapping_add(1));
        drop(state);
        stop_poller(task).await;
    }
}

async fn poll_loop(
    state: Weak<Mutex<State>>,
    bind: Arc<BindTask>,
    id: u64,
    epoch: u64,
    mut canceled: watch::Receiver<u64>,
    auto_submit: Option<Arc<dyn ScanAutoSubmitter>>,
) {
    loop {
        let (delay, time_left) = {
            let Some(shared) = state.upgrade() else {
                return;
            };
            let mut state = shared.lock().await;
            let Some(task) = state.active.as_mut() else {
                return;
            };
            if task.id != id || task.view.status != QrStatus::Waiting || *canceled.borrow() != epoch
            {
                return;
            }
            let time_left = remaining(task);
            if time_left.is_zero() {
                expire_task(task);
                return;
            }
            (POLL_INTERVAL.min(time_left), time_left)
        };
        tokio::select! {
            biased;
            _ = wait_for_cancel(&mut canceled, epoch) => return,
            _ = tokio::time::sleep(delay) => {}
        }
        let result = tokio::select! {
            biased;
            _ = wait_for_cancel(&mut canceled, epoch) => return,
            _ = tokio::time::sleep(time_left) => return,
            result = bind.poll() => result,
        };
        let Some(shared_arc) = state.upgrade() else {
            return;
        };
        let mut state = shared_arc.lock().await;
        let Some(task) = state.active.as_mut() else {
            return;
        };
        let shared = Arc::downgrade(&shared_arc);
        if task.id != id || *canceled.borrow() != epoch {
            return;
        }
        if remaining(task).is_zero() {
            expire_task(task);
            return;
        }
        let mut auto_task = None;
        match result {
            Ok(BindPoll::Pending) => {}
            Ok(BindPoll::Expired) => {
                expire_task(task);
            }
            Ok(BindPoll::Complete(credentials)) => {
                task.bind = None;
                task.credentials = Some(credentials);
                task.view.status = QrStatus::Complete;
                if let (Some(submit), Some(auto_submit)) =
                    (task.submit.clone(), auto_submit.clone())
                {
                    let lease = CredentialLease {
                        manager: shared,
                        id: task.id,
                        route: task.route.clone(),
                        session_id: task.session_id.clone(),
                        revision: task.revision,
                        submitting: SubmissionPermit::new(),
                        deadline: Instant::now() + remaining(task),
                        session_expires_at_ms: submit.session_expires_at_ms,
                        shutdown: submit.shutdown.clone(),
                    };
                    task.submitting = Some(Arc::clone(&lease.submitting));
                    task.view.saving = true;
                    // 独立任务负责保存；poller 不等待提交，避免清理时 abort/await 自身。
                    auto_task = Some(tokio::spawn(async move {
                        auto_submit.submit(submit, lease).await;
                    }));
                }
            }
            Err(error) => {
                task.bind = None;
                task.error = Some(error.kind);
                task.view.status = QrStatus::Failed;
            }
        }
        task.view.expires_in_secs = remaining(task).as_secs();
        if task.view.status != QrStatus::Waiting {
            let auto_task = auto_task.take();
            if let Some(auto_task) = auto_task {
                state.auto_tasks.retain(|task| !task.is_finished());
                state.auto_tasks.push(auto_task);
            }
            return;
        }
        if let Some(auto_task) = auto_task {
            state.auto_tasks.retain(|task| !task.is_finished());
            state.auto_tasks.push(auto_task);
        }
    }
}

async fn wait_for_cancel(canceled: &mut watch::Receiver<u64>, epoch: u64) -> Result<(), QqError> {
    loop {
        if *canceled.borrow() != epoch {
            return Err(QqError::new(
                ChannelErrorKind::Authentication,
                "QR task was canceled",
            ));
        }
        if canceled.changed().await.is_err() {
            return Err(QqError::new(
                ChannelErrorKind::Unavailable,
                "QR cancellation channel closed",
            ));
        }
    }
}

async fn stop_poller(mut task: ActiveTask) {
    if let Some(expiration) = task.expiration.take() {
        expiration.abort();
    }
    if let Some(submitting) = task.submitting.take() {
        // 取消必须先于最终授权生效；已取得授权的工作则按已提交前向完成。
        submitting.cancel();
    }
    if let Some(poller) = task.poller.take() {
        poller.abort();
        let _ = poller.await;
    }
}

/// 在管理器锁内先取消提交许可，避免任务已移除但许可尚未失效的空隙。
fn cancel_task_submission(task: &mut ActiveTask) {
    if let Some(submitting) = task.submitting.take() {
        submitting.cancel();
    }
}

fn status(task: &ActiveTask) -> QrStatus {
    if task.view.status == QrStatus::Expired || remaining(task).is_zero() {
        QrStatus::Expired
    } else if task.error.is_some() {
        QrStatus::Failed
    } else if task.credentials.is_some() {
        QrStatus::Complete
    } else {
        QrStatus::Waiting
    }
}

fn expire_task(task: &mut ActiveTask) {
    task.bind = None;
    task.credentials = None;
    if let Some(submitting) = task.submitting.take() {
        submitting.cancel();
    }
    task.view.qr_data_url.clear();
    task.view.error = None;
    task.view.error_retryable = false;
    task.view.status = QrStatus::Expired;
    task.view.expires_in_secs = 0;
    task.view.saving = false;
}

fn remaining(task: &ActiveTask) -> Duration {
    TASK_TTL.saturating_sub(task.created_at.elapsed())
}

fn qr_svg(url: &str) -> Result<String, QqError> {
    let code = qrcodegen::QrCode::encode_text(url, qrcodegen::QrCodeEcc::Medium)
        .map_err(|_| QqError::new(ChannelErrorKind::InvalidRequest, "QR payload is too long"))?;
    let size = code.size();
    let quiet = 4;
    let dimension = size + quiet * 2;
    let mut path = String::new();
    for y in 0..size {
        for x in 0..size {
            if code.get_module(x, y) {
                path.push_str(&format!("M{} {}h1v1h-1z", x + quiet, y + quiet));
            }
        }
    }
    Ok(format!(
        "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 {dimension} {dimension}\" shape-rendering=\"crispEdges\" role=\"img\" aria-label=\"QQ 绑定二维码\"><rect width=\"100%\" height=\"100%\" fill=\"#fff\"/><path d=\"{path}\" fill=\"#000\"/></svg>"
    ))
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, fs, path::PathBuf, sync::mpsc};

    use std::net::SocketAddr;

    use crate::credentials::{CredentialRecord, CredentialSource, CredentialStore, SecretString};
    use axum::{Json, Router, extract::State, http::StatusCode, routing::post};
    use serde_json::{Value, json};
    use tokio::task::JoinHandle;
    use zeroize::Zeroizing;

    use super::*;

    #[test]
    fn ttl_and_poll_interval_match_the_adr() {
        assert_eq!(TASK_TTL, Duration::from_secs(600));
        assert_eq!(POLL_INTERVAL, Duration::from_secs(2));
    }

    #[test]
    fn qr_view_is_a_self_contained_svg_data_url() {
        use base64::Engine as _;

        let data_url = format!(
            "data:image/svg+xml;base64,{}",
            base64::engine::general_purpose::STANDARD.encode(
                qr_svg("https://q.qq.com/FAKE_QR_TASK_NOT_REAL")
                    .unwrap()
                    .as_bytes()
            )
        );
        assert!(data_url.starts_with("data:image/svg+xml;base64,"));
        assert!(!data_url.contains('<'));
        assert!(!data_url.contains('>'));
        assert!(!data_url.contains('\n'));
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(data_url.strip_prefix("data:image/svg+xml;base64,").unwrap())
            .unwrap();
        let svg = String::from_utf8(decoded).unwrap();
        assert!(svg.starts_with("<svg "));
        assert!(svg.ends_with("</svg>"));
        assert!(
            !svg.contains("FAKE_QR_TASK_NOT_REAL"),
            "二维码只编码图形路径"
        );
    }

    #[test]
    fn bind_endpoints_default_to_official_urls_and_allow_loopback_override() {
        let manager = LoginManager::new();
        assert_eq!(
            manager.bind_endpoints(),
            (
                super::super::http::BIND_CREATE_URL,
                super::super::http::BIND_POLL_URL
            )
        );
        let manager = manager.with_bind_endpoints(
            "http://127.0.0.1:1/create".to_owned(),
            "http://127.0.0.1:1/poll".to_owned(),
        );
        assert_eq!(
            manager.bind_endpoints(),
            ("http://127.0.0.1:1/create", "http://127.0.0.1:1/poll")
        );
    }

    fn scan_submission(
        manager: &Arc<LoginManager>,
        route: RouteKey,
        session_id: &str,
        session_expires_at_ms: i64,
    ) -> Arc<ScanSubmission> {
        let (_, shutdown) = watch::channel(false);
        Arc::new(ScanSubmission {
            manager: Arc::downgrade(manager),
            session_id: session_id.to_owned(),
            csrf_fingerprint: "FAKE_CSRF_FINGERPRINT_NOT_REAL".to_owned(),
            admin_user: "admin".to_owned(),
            route,
            revision: 1,
            session_expires_at_ms,
            shutdown,
        })
    }

    async fn wait_for_no_scan_task(manager: &LoginManager, label: &str) {
        wait_until(
            || {
                manager
                    .state
                    .try_lock()
                    .is_ok_and(|state| state.active.is_none() && state.creation.is_none())
            },
            label,
        )
        .await;
    }

    #[tokio::test]
    async fn session_expiry_removes_waiting_task_without_any_page_request() -> anyhow::Result<()> {
        let fixture = BindFixture::start(usize::MAX, None).await;
        let manager = Arc::new(fixture.manager());
        let route = RouteKey::new("qq", "primary");
        let expires_at = crate::timeutil::now_ms() + 150;
        let submission = scan_submission(&manager, route.clone(), "old-session", expires_at);
        let view = manager
            .create(
                route.clone(),
                "old-session".to_owned(),
                1,
                "rust-im-gateway",
                Some(submission),
            )
            .await?;
        assert_eq!(view.status, QrStatus::Waiting);
        assert_eq!(
            view.expires_in_secs, 600,
            "保留扫码 TTL 展示，会话到期由 watchdog 释放"
        );

        // 没有任何 view/poll/HTTP 请求，watchdog 也必须释放真实任务槽位。
        wait_for_no_scan_task(&manager, "session expiry removes waiting task").await;
        assert!(manager.view(&route, "old-session", 1).await?.is_none());

        let replacement = scan_submission(
            &manager,
            route.clone(),
            "new-session",
            crate::timeutil::now_ms() + 60_000,
        );
        manager
            .create(
                route,
                "new-session".to_owned(),
                1,
                "rust-im-gateway",
                Some(replacement),
            )
            .await?;
        assert_eq!(fixture.creates(), 2, "新会话不能旧任务阻塞");
        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn session_expiry_cancels_pending_creation_and_its_late_reply() -> anyhow::Result<()> {
        let create_gate = Arc::new(tokio::sync::Notify::new());
        let poll_gate = Arc::new(tokio::sync::Notify::new());
        let fixture = BindFixture::start(1, Some(Arc::clone(&poll_gate)))
            .await
            .with_create_scripts(vec![
                CreateScript {
                    task_id: "FAKE_EXPIRED_CREATE_NOT_REAL".to_owned(),
                    gate: Some(Arc::clone(&create_gate)),
                },
                CreateScript {
                    task_id: "FAKE_REPLACEMENT_CREATE_NOT_REAL".to_owned(),
                    gate: None,
                },
            ]);
        let manager = Arc::new(fixture.manager());
        let route = RouteKey::new("qq", "primary");
        let old_submission = scan_submission(
            &manager,
            route.clone(),
            "old-session",
            crate::timeutil::now_ms() + 500,
        );
        let creating_manager = Arc::clone(&manager);
        let creating_route = route.clone();
        let creating = tokio::spawn(async move {
            creating_manager
                .create(
                    creating_route,
                    "old-session".to_owned(),
                    1,
                    "rust-im-gateway",
                    Some(old_submission),
                )
                .await
        });
        wait_until(|| fixture.creates() == 1, "gated expiring QR create").await;
        wait_until(
            || {
                manager
                    .state
                    .try_lock()
                    .is_ok_and(|state| state.creation.is_none())
            },
            "session expiry clears pending creation",
        )
        .await;
        create_gate.notify_one();
        let error = tokio::time::timeout(Duration::from_secs(2), creating)
            .await
            .expect("create task timeout")
            .expect("create task join")
            .expect_err("expired creation must be canceled");
        assert_eq!(error.kind, ChannelErrorKind::Authentication);
        assert!(manager.view(&route, "old-session", 1).await?.is_none());

        let replacement = scan_submission(
            &manager,
            route.clone(),
            "new-session",
            crate::timeutil::now_ms() + 60_000,
        );
        manager
            .create(
                route,
                "new-session".to_owned(),
                1,
                "rust-im-gateway",
                Some(replacement),
            )
            .await?;
        assert_eq!(fixture.creates(), 2);
        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    fn task_at(created_at: Instant) -> ActiveTask {
        ActiveTask {
            id: 1,
            route: RouteKey::new("qq", "primary"),
            session_id: "session".to_owned(),
            revision: 1,
            view: QrTaskView {
                qr_data_url: "data:image/svg+xml;base64,PHN2Zz48L3N2Zz4=".to_owned(),
                status: QrStatus::Waiting,
                expires_in_secs: TASK_TTL.as_secs(),
                error: None,
                error_retryable: false,
                saving: false,
            },
            created_at,
            session_expires_at_ms: None,
            expiration: None,
            bind: None,
            credentials: None,
            error: None,
            poller: None,
            submitting: None,
            submit: None,
        }
    }

    #[test]
    fn completion_at_or_after_ttl_cannot_be_submitted() {
        let mut task = task_at(Instant::now() - TASK_TTL);
        task.credentials = Some(BoundCredentials {
            app_id: "FAKE_SCANNED_APP_ID_NOT_REAL".to_owned(),
            app_secret: Zeroizing::new("FAKE_SCANNED_SECRET_NOT_REAL".to_owned()),
        });
        task.view.status = QrStatus::Complete;
        assert_eq!(status(&task), QrStatus::Expired);
        let mut state = super::State {
            active: Some(task),
            ..Default::default()
        };
        LoginManager::prune(&mut state);
        let task = state.active.unwrap();
        assert!(task.credentials.is_none());
        assert_eq!(task.view.status, QrStatus::Expired);
        assert_eq!(task.view.expires_in_secs, 0);
    }

    fn complete_task_at(created_at: Instant) -> ActiveTask {
        let mut task = task_at(created_at);
        task.credentials = Some(BoundCredentials {
            app_id: "FAKE_SCANNED_APP_ID_NOT_REAL".to_owned(),
            app_secret: Zeroizing::new("FAKE_SCANNED_SECRET_NOT_REAL".to_owned()),
        });
        task.view.status = QrStatus::Complete;
        task
    }

    async fn complete_lease(manager: &LoginManager) -> CredentialLease {
        manager.state.lock().await.active = Some(complete_task_at(Instant::now()));
        manager
            .lease_credentials(&RouteKey::new("qq", "primary"), "session", 1)
            .await
            .expect("lease completed credentials")
            .expect("active credential lease")
    }

    #[test]
    fn expired_view_clears_credentials_image_and_error_before_serialization() {
        use serde_json::to_value;

        let mut task = complete_task_at(Instant::now());
        task.view.error =
            Some("QQ 拒绝了 App ID 或 App Secret；原任务仍保留，请重试或使用手动配置。");
        task.view.error_retryable = true;
        expire_task(&mut task);

        let value = to_value(&task.view).unwrap();
        assert_eq!(value["status"], "Expired");
        assert_eq!(value["qr_data_url"], "");
        assert_eq!(value["error"], Value::Null);
        assert_eq!(value["error_retryable"], false);
        assert_eq!(value["saving"], false);
        assert!(task.credentials.is_none());
        assert!(task.bind.is_none());
    }

    #[tokio::test]
    async fn revision_floor_rejects_late_stale_create_without_blocking_new_revision()
    -> Result<(), QqError> {
        let fixture = BindFixture::start(usize::MAX, None).await;
        let manager = fixture.manager();
        let route = RouteKey::new("qq", "primary");
        // 空管理器也要记录清理下界，不能因为没有 active/creation 就提前返回。
        manager.cancel_route_before(&route, 7).await;
        let error = manager
            .create(
                route.clone(),
                "session".to_owned(),
                6,
                "rust-im-gateway",
                None,
            )
            .await
            .expect_err("stale create must be rejected");
        assert_eq!(error.kind, ChannelErrorKind::Rejected);
        assert_eq!(fixture.creates(), 0);
        assert!(manager.state.lock().await.creation.is_none());
        assert!(manager.state.lock().await.creations.is_empty());

        let view = manager
            .create(
                route.clone(),
                "session".to_owned(),
                7,
                "rust-im-gateway",
                None,
            )
            .await?;
        assert_eq!(view.status, QrStatus::Waiting);
        assert_eq!(fixture.creates(), 1);
        // 普通会话/路由取消不提高提交 revision 下界，同 revision 仍可重建。
        manager.cancel_session("session").await;
        manager
            .create(
                route.clone(),
                "session".to_owned(),
                7,
                "rust-im-gateway",
                None,
            )
            .await?;
        manager.cancel_route(&route).await;
        manager
            .create(
                route.clone(),
                "session".to_owned(),
                7,
                "rust-im-gateway",
                None,
            )
            .await?;
        assert_eq!(fixture.creates(), 3);
        // 下界只能单调递增，旧恢复不能把已提交的新 revision 重新放开。
        manager.cancel_route_before(&route, 8).await;
        manager.cancel_route_before(&route, 6).await;
        assert_eq!(
            manager
                .create(route, "session".to_owned(), 7, "rust-im-gateway", None)
                .await
                .expect_err("monotonic floor must reject revision seven")
                .kind,
            ChannelErrorKind::Rejected
        );
        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    #[test]
    fn canceled_submission_permit_cannot_be_authorized() {
        let permit = SubmissionPermit::new();
        assert!(permit.is_active());

        permit.cancel();

        assert!(!permit.is_active());
        assert!(!permit.authorize());
        assert!(!permit.authorize());
    }

    #[test]
    fn submission_permit_can_only_be_authorized_once() {
        let permit = SubmissionPermit::new();

        assert!(permit.authorize());
        assert!(!permit.authorize());
        assert!(permit.is_active());

        permit.cancel();
        assert!(!permit.authorize());
    }

    #[tokio::test]
    async fn expired_deadline_does_not_consume_commit_authorization() {
        let manager = LoginManager::new();
        let mut lease = complete_lease(&manager).await;
        lease.deadline = Instant::now() - Duration::from_secs(1);

        assert_eq!(
            lease.validate_at_commit().unwrap_err().kind,
            ChannelErrorKind::Timeout
        );

        lease.deadline = Instant::now() + Duration::from_secs(60);
        lease.validate_at_commit().expect("corrected deadline");
        assert_eq!(
            lease.validate_at_commit().unwrap_err().kind,
            ChannelErrorKind::Rejected
        );
    }

    #[tokio::test]
    async fn expired_session_does_not_consume_commit_authorization() {
        let manager = LoginManager::new();
        let mut lease = complete_lease(&manager).await;
        lease.session_expires_at_ms = crate::timeutil::now_ms();

        assert_eq!(
            lease.validate_at_commit().unwrap_err().kind,
            ChannelErrorKind::Authentication
        );

        lease.session_expires_at_ms = crate::timeutil::now_ms() + 60_000;
        lease
            .validate_at_commit()
            .expect("corrected session expiry");
        assert_eq!(
            lease.validate_at_commit().unwrap_err().kind,
            ChannelErrorKind::Rejected
        );
    }

    #[tokio::test]
    async fn shutdown_does_not_consume_commit_authorization() {
        let manager = LoginManager::new();
        let mut lease = complete_lease(&manager).await;
        let (shutdown, receiver) = watch::channel(false);
        lease.shutdown = receiver;
        shutdown.send_replace(true);

        assert_eq!(
            lease.validate_at_commit().unwrap_err().kind,
            ChannelErrorKind::Unavailable
        );

        shutdown.send_replace(false);
        lease.validate_at_commit().expect("shutdown cleared");
        assert_eq!(
            lease.validate_at_commit().unwrap_err().kind,
            ChannelErrorKind::Rejected
        );
    }

    #[tokio::test]
    async fn authorized_lease_cannot_be_reauthorized_after_cancel() {
        let manager = LoginManager::new();
        let lease = complete_lease(&manager).await;

        lease.validate_at_commit().expect("initial authorization");
        lease.submitting.cancel();

        assert!(!lease.submitting.is_active());
        assert!(!lease.submitting.authorize());
        assert_eq!(
            lease.validate_at_commit().unwrap_err().kind,
            ChannelErrorKind::Rejected
        );
    }

    #[tokio::test]
    async fn submission_result_preserves_credentials_and_exposes_safe_retry_view()
    -> Result<(), QqError> {
        let manager = LoginManager::new();
        let lease = complete_lease(&manager).await;
        let detail = "QQ 验证暂时失败；原任务仍保留，请稍后重试或使用手动配置。";

        manager
            .record_submission_result(&lease, Some(detail), true)
            .await;

        {
            let state = manager.state.lock().await;
            let task = state.active.as_ref().expect("active QR task");
            assert_eq!(task.view.status, QrStatus::Complete);
            assert_eq!(task.view.error, Some(detail));
            assert!(task.view.error_retryable);
            assert!(!task.view.saving);
            let credentials = task.credentials.as_ref().expect("retained credentials");
            assert_eq!(credentials.app_id, "FAKE_SCANNED_APP_ID_NOT_REAL");
            assert_eq!(
                credentials.app_secret.as_str(),
                "FAKE_SCANNED_SECRET_NOT_REAL"
            );
            let rendered = format!("{:?}", task.view);
            assert!(!rendered.contains("FAKE_SCANNED_SECRET_NOT_REAL"));
            assert!(!rendered.contains("FAKE_SCANNED_APP_ID_NOT_REAL"));
        }
        assert_eq!(
            lease.credentials().await?.1.as_str(),
            "FAKE_SCANNED_SECRET_NOT_REAL"
        );
        Ok(())
    }

    #[tokio::test]
    async fn submission_result_ignores_a_replacement_with_the_same_id() -> Result<(), QqError> {
        let manager = LoginManager::new();
        let lease = complete_lease(&manager).await;
        {
            let mut state = manager.state.lock().await;
            let mut replacement = complete_task_at(Instant::now());
            replacement.id = lease.id;
            replacement.submitting = Some(SubmissionPermit::new());
            state.active = Some(replacement);
        }

        manager
            .record_submission_result(&lease, Some("stale failure"), true)
            .await;

        let view = manager
            .view(&RouteKey::new("qq", "primary"), "session", 1)
            .await?
            .expect("replacement view");
        assert_eq!(view.error, None);
        assert!(!view.error_retryable);
        assert!(view.saving);
        Ok(())
    }

    #[tokio::test]
    async fn submission_result_ignores_a_replacement_with_a_different_id() -> Result<(), QqError> {
        let manager = LoginManager::new();
        let lease = complete_lease(&manager).await;
        {
            let mut state = manager.state.lock().await;
            let mut replacement = complete_task_at(Instant::now());
            replacement.id = lease.id + 1;
            replacement.submitting = Some(Arc::clone(&lease.submitting));
            state.active = Some(replacement);
        }

        manager
            .record_submission_result(&lease, Some("stale failure"), true)
            .await;

        let view = manager
            .view(&RouteKey::new("qq", "primary"), "session", 1)
            .await?
            .expect("replacement view");
        assert_eq!(view.error, None);
        assert!(!view.error_retryable);
        assert!(view.saving);
        Ok(())
    }

    struct CommitRaceWorkspace {
        root: PathBuf,
    }

    impl CommitRaceWorkspace {
        fn new(label: &str) -> Self {
            let root = std::env::temp_dir()
                .join(format!("igc-qq-commit-{label}-{}", uuid::Uuid::now_v7()));
            fs::create_dir(&root).expect("create QQ commit test root");
            Self { root }
        }

        fn store(&self) -> CredentialStore {
            CredentialStore::new(
                &self.root.join("gateway.db"),
                "0195f47c-58ce-7b01-8ad4-a907cc59d2d0",
            )
            .expect("QQ commit test store")
        }

        fn route(&self) -> RouteKey {
            RouteKey::new("qq", "primary")
        }

        fn formal_path(&self) -> PathBuf {
            self.root.join("gateway.db.credentials").join("record.json")
        }

        fn temp_path(&self) -> PathBuf {
            self.root
                .join("gateway.db.credentials")
                .join("record.json.new")
        }
    }

    impl Drop for CommitRaceWorkspace {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn commit_test_record(revision: u64, app_id: &str, secret: &str) -> CredentialRecord {
        CredentialRecord {
            app_id: Some(app_id.to_owned()),
            secret: Some(SecretString::new(secret.to_owned())),
            disabled: false,
            revision,
            source: CredentialSource::WebUiScan,
            updated_at_ms: 1_800_000_000_000,
        }
    }

    struct ReleaseOnDrop(mpsc::Sender<()>);

    impl ReleaseOnDrop {
        fn release(&self) {
            let _ = self.0.send(());
        }
    }

    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum CommitRejection {
        ExpiredDeadline,
        CanceledPermit,
    }

    impl CommitRejection {
        fn expected_kind(self) -> ChannelErrorKind {
            match self {
                Self::ExpiredDeadline => ChannelErrorKind::Timeout,
                Self::CanceledPermit => ChannelErrorKind::Rejected,
            }
        }
    }

    async fn assert_prepared_commit_rejected(rejection: CommitRejection) {
        let workspace = CommitRaceWorkspace::new(match rejection {
            CommitRejection::ExpiredDeadline => "expired-lease",
            CommitRejection::CanceledPermit => "canceled-lease",
        });
        let store = workspace.store();
        let route = workspace.route();
        let old_record = commit_test_record(
            1,
            "FAKE_OLD_COMMIT_APP_ID_NOT_REAL",
            "FAKE_OLD_COMMIT_SECRET_NOT_REAL",
        );
        store
            .prepare_write(&route, 0, &old_record)
            .expect("prepare old record")
            .commit()
            .expect("commit old record");
        let old_bytes = fs::read(workspace.formal_path()).expect("read old record");
        let replacement = commit_test_record(
            2,
            "FAKE_NEW_COMMIT_APP_ID_NOT_REAL",
            "FAKE_NEW_COMMIT_SECRET_NOT_REAL",
        );
        let prepared = store
            .prepare_write(&route, 1, &replacement)
            .expect("prepare replacement");
        assert!(!workspace.temp_path().exists());

        let manager = LoginManager::new();
        let lease = Arc::new(std::sync::Mutex::new(complete_lease(&manager).await));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let result = std::thread::scope(|scope| {
            let release = ReleaseOnDrop(release_tx);
            let commit_lease = Arc::clone(&lease);
            let commit = scope.spawn(move || {
                prepared
                    .commit_with(|| {
                        entered_tx.send(()).expect("signal commit authorization");
                        release_rx.recv().expect("release commit authorization");
                        let lease = commit_lease
                            .lock()
                            .unwrap_or_else(|error| error.into_inner());
                        lease.validate_at_commit().map_err(anyhow::Error::new)?;
                        Ok(())
                    })
                    .map_err(|error| (error.after_rename(), error.into_inner()))
            });

            entered_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("commit authorization did not start");
            assert!(
                workspace.temp_path().exists(),
                "final authorization ran before durable temp content"
            );
            assert_eq!(
                fs::read(workspace.formal_path()).expect("read formal record during authorization"),
                old_bytes,
                "formal record changed before final authorization"
            );
            {
                let mut lease = lease.lock().unwrap_or_else(|error| error.into_inner());
                match rejection {
                    CommitRejection::ExpiredDeadline => {
                        lease.deadline = Instant::now() - Duration::from_secs(1);
                    }
                    CommitRejection::CanceledPermit => lease.submitting.cancel(),
                }
            }
            release.release();
            commit.join().expect("QQ commit test thread panicked")
        });

        let (after_rename, error) = result.expect_err("invalid lease must reject prepared commit");
        assert!(!after_rename, "rejected lease still renamed the record");
        assert_eq!(
            error
                .downcast_ref::<QqError>()
                .expect("commit preserved lease validation error")
                .kind,
            rejection.expected_kind()
        );
        assert!(!format!("{error:#}").contains("FAKE_NEW_COMMIT_SECRET_NOT_REAL"));
        assert!(
            !workspace.temp_path().exists(),
            "rejected lease left a recoverable temp record"
        );
        assert_eq!(
            fs::read(workspace.formal_path()).expect("read formal record after rejection"),
            old_bytes,
            "rejected lease changed the old record"
        );
        let loaded = store
            .load(&route)
            .expect("load after rejected commit")
            .expect("old record remains");
        assert_eq!(loaded.revision, 1);
        assert_eq!(
            loaded.app_id.as_deref(),
            Some("FAKE_OLD_COMMIT_APP_ID_NOT_REAL")
        );
        assert_eq!(
            loaded.secret.expect("old secret remains").expose_secret(),
            "FAKE_OLD_COMMIT_SECRET_NOT_REAL"
        );
    }

    #[tokio::test]
    async fn expired_lease_blocks_prepared_commit_before_rename() {
        assert_prepared_commit_rejected(CommitRejection::ExpiredDeadline).await;
    }

    #[tokio::test]
    async fn canceled_lease_blocks_prepared_commit_before_rename() {
        assert_prepared_commit_rejected(CommitRejection::CanceledPermit).await;
    }

    #[tokio::test]
    async fn authorized_lease_allows_prepared_commit_to_replace_old_record() {
        let workspace = CommitRaceWorkspace::new("authorized-lease");
        let store = workspace.store();
        let route = workspace.route();
        store
            .prepare_write(
                &route,
                0,
                &commit_test_record(
                    1,
                    "FAKE_OLD_COMMIT_APP_ID_NOT_REAL",
                    "FAKE_OLD_COMMIT_SECRET_NOT_REAL",
                ),
            )
            .expect("prepare old record")
            .commit()
            .expect("commit old record");
        let replacement = commit_test_record(
            2,
            "FAKE_NEW_COMMIT_APP_ID_NOT_REAL",
            "FAKE_NEW_COMMIT_SECRET_NOT_REAL",
        );
        let prepared = store
            .prepare_write(&route, 1, &replacement)
            .expect("prepare replacement");
        let manager = LoginManager::new();
        let lease = complete_lease(&manager).await;

        prepared
            .commit_with(|| lease.validate_at_commit().map_err(anyhow::Error::new))
            .expect("authorized lease commits replacement");

        assert!(!workspace.temp_path().exists());
        let loaded = store
            .load(&route)
            .expect("load after authorized commit")
            .expect("replacement record");
        assert_eq!(loaded.revision, 2);
        assert_eq!(
            loaded.app_id.as_deref(),
            Some("FAKE_NEW_COMMIT_APP_ID_NOT_REAL")
        );
        assert_eq!(
            loaded.secret.expect("replacement secret").expose_secret(),
            "FAKE_NEW_COMMIT_SECRET_NOT_REAL"
        );
    }

    #[tokio::test]
    async fn dropped_lease_preserves_credentials_and_serializes_retries() -> Result<(), QqError> {
        let manager = LoginManager::new();
        manager.state.lock().await.active = Some(complete_task_at(Instant::now()));
        let route = RouteKey::new("qq", "primary");
        let first = manager
            .lease_credentials(&route, "session", 1)
            .await
            .expect("lease")
            .expect("complete credentials");
        assert!(
            manager
                .lease_credentials(&route, "session", 1)
                .await?
                .is_none()
        );
        let (app_id, app_secret) = first.credentials().await?;
        assert_eq!(app_id, "FAKE_SCANNED_APP_ID_NOT_REAL");
        assert_eq!(app_secret.as_str(), "FAKE_SCANNED_SECRET_NOT_REAL");

        // 模拟请求在等待验证时被取消：lease 的 Drop 只释放许可。
        drop(first);
        let second = manager
            .lease_credentials(&route, "session", 1)
            .await?
            .expect("retry lease");
        assert_eq!(second.credentials().await?.1.as_str(), app_secret.as_str());
        manager.finish_submission(&second).await?;
        assert!(manager.state.lock().await.active.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn expired_lease_cannot_read_or_finish_after_validation() -> Result<(), QqError> {
        let manager = LoginManager::new();
        manager.state.lock().await.active = Some(complete_task_at(Instant::now()));
        let route = RouteKey::new("qq", "primary");
        let lease = manager
            .lease_credentials(&route, "session", 1)
            .await?
            .expect("lease");
        manager
            .state
            .lock()
            .await
            .active
            .as_mut()
            .expect("task")
            .created_at = Instant::now() - TASK_TTL;
        assert_eq!(
            lease.validate_for_submission().await.unwrap_err().kind,
            ChannelErrorKind::Timeout
        );
        assert!(lease.credentials().await.is_err());
        // 过期 lease 不能以“已保存清理”为由取得完成权。
        assert!(manager.finish_submission(&lease).await.is_err());
        assert!(manager.state.lock().await.active.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn pruned_expired_lease_reports_timeout_before_canceled_permit() -> Result<(), QqError> {
        let manager = LoginManager::new();
        let lease = complete_lease(&manager).await;
        manager
            .state
            .lock()
            .await
            .active
            .as_mut()
            .expect("task")
            .created_at = Instant::now() - TASK_TTL;
        {
            let mut state = manager.state.lock().await;
            LoginManager::prune(&mut state);
        }

        assert!(!lease.submitting.is_active());
        assert_eq!(
            lease.validate_for_submission().await.unwrap_err().kind,
            ChannelErrorKind::Timeout
        );
        assert!(lease.credentials().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn canceled_or_replaced_lease_is_rejected_not_a_session_logout() -> Result<(), QqError> {
        let manager = LoginManager::new();
        let lease = complete_lease(&manager).await;
        manager.cancel_route(&RouteKey::new("qq", "primary")).await;
        assert_eq!(
            lease.validate_for_submission().await.unwrap_err().kind,
            ChannelErrorKind::Rejected
        );

        let manager = LoginManager::new();
        let lease = complete_lease(&manager).await;
        {
            let mut state = manager.state.lock().await;
            let mut replacement = complete_task_at(Instant::now());
            replacement.id = lease.id + 1;
            state.active = Some(replacement);
        }
        assert_eq!(
            lease.validate_for_submission().await.unwrap_err().kind,
            ChannelErrorKind::Rejected
        );
        Ok(())
    }

    #[tokio::test]
    async fn finish_submission_cannot_remove_a_replacement_task() -> Result<(), QqError> {
        let manager = LoginManager::new();
        manager.state.lock().await.active = Some(complete_task_at(Instant::now()));
        let route = RouteKey::new("qq", "primary");
        let lease = manager
            .lease_credentials(&route, "session", 1)
            .await?
            .expect("lease");
        {
            let mut state = manager.state.lock().await;
            let mut replacement = complete_task_at(Instant::now());
            replacement.id = lease.id + 1;
            state.active = Some(replacement);
        }
        // 落盘后的清理是幂等的，既不能误删新任务，也不能把已保存误报为失败。
        manager.finish_submission(&lease).await?;
        assert_eq!(
            manager
                .state
                .lock()
                .await
                .active
                .as_ref()
                .expect("replacement task")
                .id,
            lease.id + 1
        );
        assert!(lease.credentials().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn expired_completion_is_discarded_before_taking_credentials() {
        let manager = LoginManager::new();
        {
            let mut state = manager.state.lock().await;
            let mut task = task_at(Instant::now() - TASK_TTL);
            task.credentials = Some(BoundCredentials {
                app_id: "FAKE_SCANNED_APP_ID_NOT_REAL".to_owned(),
                app_secret: Zeroizing::new("FAKE_SCANNED_SECRET_NOT_REAL".to_owned()),
            });
            task.view.status = QrStatus::Complete;
            state.active = Some(task);
        }
        let result = manager
            .lease_credentials(&RouteKey::new("qq", "primary"), "session", 1)
            .await;
        let error = match result {
            Ok(_) => panic!("expired credentials must not be submitted"),
            Err(error) => error,
        };
        assert_eq!(error.kind, ChannelErrorKind::Timeout);
        assert!(
            manager
                .state
                .lock()
                .await
                .active
                .as_ref()
                .unwrap()
                .credentials
                .is_none()
        );
        manager.shutdown().await;
    }

    #[derive(Default)]
    struct BindFixtureState {
        keys: std::sync::Mutex<HashMap<String, Zeroizing<Vec<u8>>>>,
        creates: std::sync::atomic::AtomicUsize,
        create_scripts: std::sync::Mutex<Vec<CreateScript>>,
        fallback_create_id: Option<String>,
        poll_task_ids: std::sync::Mutex<Vec<String>>,
        poll_arrivals: std::sync::atomic::AtomicUsize,
        poll_completions: std::sync::atomic::AtomicUsize,
        expire_polls: bool,
    }

    #[derive(Clone)]
    struct CreateScript {
        task_id: String,
        gate: Option<Arc<tokio::sync::Notify>>,
    }

    struct BindFixture {
        create_url: String,
        poll_url: String,
        state: Arc<std::sync::Mutex<BindFixtureState>>,
        server: JoinHandle<()>,
    }

    impl BindFixture {
        async fn start(complete_after: usize, poll_gate: Option<Arc<tokio::sync::Notify>>) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind QR test server");
            let addr: SocketAddr = listener.local_addr().expect("QR test address");
            let state = Arc::new(std::sync::Mutex::new(BindFixtureState {
                fallback_create_id: Some("FAKE_QR_TASK_NOT_REAL".to_owned()),
                ..Default::default()
            }));
            let app = Router::new()
                .route("/create", post(create_bind_reply))
                .route("/poll", post(poll_bind_reply))
                .with_state(ServerState {
                    inner: Arc::clone(&state),
                    gate: poll_gate.clone(),
                    complete_after,
                });
            let server = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            Self {
                create_url: format!("http://{addr}/create"),
                poll_url: format!("http://{addr}/poll"),
                state,
                server,
            }
        }

        fn with_create_scripts(self, scripts: Vec<CreateScript>) -> Self {
            {
                let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
                *state.create_scripts.lock().unwrap() = scripts;
                state.fallback_create_id = None;
            }
            self
        }

        fn expire_on_poll(self) -> Self {
            self.state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .expire_polls = true;
            self
        }

        fn manager(&self) -> LoginManager {
            let client = reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(1))
                .build()
                .expect("QR test client");
            LoginManager::with_client(client)
                .with_bind_endpoints(self.create_url.clone(), self.poll_url.clone())
        }

        fn creates(&self) -> usize {
            self.state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .creates
                .load(std::sync::atomic::Ordering::SeqCst)
        }

        fn poll_arrivals(&self) -> usize {
            self.state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .poll_arrivals
                .load(std::sync::atomic::Ordering::SeqCst)
        }

        fn poll_completions(&self) -> usize {
            self.state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .poll_completions
                .load(std::sync::atomic::Ordering::SeqCst)
        }

        fn poll_task_ids(&self) -> Vec<String> {
            self.state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .poll_task_ids
                .lock()
                .unwrap()
                .clone()
        }

        async fn shutdown(self) {
            self.server.abort();
            let _ = self.server.await;
        }
    }

    #[derive(Clone)]
    struct ServerState {
        inner: Arc<std::sync::Mutex<BindFixtureState>>,
        gate: Option<Arc<tokio::sync::Notify>>,
        complete_after: usize,
    }

    async fn create_bind_reply(
        State(state): State<ServerState>,
        Json(body): Json<Value>,
    ) -> anyhow::Result<Json<Value>, (StatusCode, Json<Value>)> {
        use base64::Engine as _;
        let encoded = body.get("key").and_then(Value::as_str).expect("QR key");
        let key = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .expect("QR key base64");
        assert_eq!(key.len(), 32);
        let script = {
            let shared = state
                .inner
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let arrival = shared
                .creates
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            shared
                .create_scripts
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .get(arrival)
                .cloned()
        };
        if let Some(gate) = script.as_ref().and_then(|script| script.gate.as_ref()) {
            gate.notified().await;
        }
        let task_id = script
            .map(|script| script.task_id)
            .or_else(|| state.inner.lock().unwrap().fallback_create_id.clone())
            .ok_or((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"retcode": -1})),
            ))?;
        let shared = state
            .inner
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        shared
            .keys
            .lock()
            .unwrap()
            .insert(task_id.clone(), Zeroizing::new(key));
        Ok(Json(json!({"retcode": 0, "data": {"task_id": task_id}})))
    }

    async fn poll_bind_reply(
        State(state): State<ServerState>,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        let task_id = body
            .get("task_id")
            .and_then(Value::as_str)
            .expect("QR task id");
        state
            .inner
            .lock()
            .unwrap()
            .poll_task_ids
            .lock()
            .unwrap()
            .push(task_id.to_owned());
        let arrival = state
            .inner
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .poll_arrivals
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(gate) = &state.gate {
            gate.notified().await;
        }
        let complete = arrival >= state.complete_after.saturating_sub(1);
        let expired = state
            .inner
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .expire_polls;
        let body = if expired {
            json!({"retcode": 0, "data": {"status": 3}})
        } else if complete {
            use aes_gcm::{
                Aes256Gcm, KeyInit,
                aead::{Aead, Payload},
            };
            use base64::Engine as _;
            let shared = state
                .inner
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let key = shared
                .keys
                .lock()
                .unwrap()
                .get(task_id)
                .cloned()
                .expect("QR key was created");
            let cipher = Aes256Gcm::new_from_slice(&key).expect("QR AES key");
            let nonce = [9u8; 12];
            let sealed = cipher
                .encrypt(
                    (&nonce).into(),
                    Payload {
                        msg: b"FAKE_SCANNED_SECRET_NOT_REAL",
                        aad: &[],
                    },
                )
                .expect("encrypt scanned secret");
            let mut encrypted = nonce.to_vec();
            encrypted.extend_from_slice(&sealed);
            json!({
                "retcode": 0,
                "data": {
                    "status": 2,
                    "bot_appid": "FAKE_SCANNED_APP_ID_NOT_REAL",
                    "bot_encrypt_secret": base64::engine::general_purpose::STANDARD.encode(encrypted),
                },
            })
        } else {
            json!({"retcode": 0, "data": {"status": 0}})
        };
        state
            .inner
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .poll_completions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        (StatusCode::OK, Json(body))
    }

    async fn wait_until(mut ready: impl FnMut() -> bool, label: &str) {
        tokio::time::timeout(Duration::from_secs(4), async {
            while !ready() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {label}"));
    }

    async fn wait_status(manager: &LoginManager, expected: QrStatus) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(view) = manager
                    .view(&RouteKey::new("qq", "primary"), "session", 1)
                    .await
                    .ok()
                    .flatten()
                    && view.status == expected
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("QR status did not change");
    }

    #[tokio::test]
    async fn background_poller_completes_once_and_guards_ownership() -> Result<(), QqError> {
        let fixture = BindFixture::start(2, None).await;
        let manager = fixture.manager();
        let route = RouteKey::new("qq", "primary");
        let view = manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await?;
        assert_eq!(view.status, QrStatus::Waiting);
        assert!(view.qr_data_url.starts_with("data:image/svg+xml;base64,"));
        assert!(
            manager
                .create(
                    route.clone(),
                    "session".to_owned(),
                    1,
                    "rust-im-gateway",
                    None
                )
                .await
                .is_err()
        );
        assert!(
            manager
                .view(&RouteKey::new("qq", "other"), "session", 1)
                .await
                .is_err()
        );
        assert!(manager.view(&route, "other-session", 1).await.is_err());
        assert!(manager.view(&route, "session", 2).await.is_err());
        wait_until(|| fixture.creates() == 1, "QR create").await;

        tokio::time::sleep(POLL_INTERVAL).await;
        wait_until(|| fixture.poll_completions() == 1, "first QR poll").await;
        assert_eq!(
            manager.view(&route, "session", 1).await?.unwrap().status,
            QrStatus::Waiting
        );
        tokio::time::sleep(POLL_INTERVAL).await;
        wait_until(|| fixture.poll_completions() == 2, "second QR poll").await;
        wait_status(&manager, QrStatus::Complete).await;

        let credentials = manager
            .lease_credentials(&route, "session", 1)
            .await?
            .expect("credentials");
        let (app_id, app_secret) = credentials.credentials().await?;
        assert_eq!(app_id, "FAKE_SCANNED_APP_ID_NOT_REAL");
        assert_eq!(app_secret.as_str(), "FAKE_SCANNED_SECRET_NOT_REAL");
        manager.finish_submission(&credentials).await?;
        assert!(
            manager
                .lease_credentials(&route, "session", 1)
                .await
                .is_err()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fixture.poll_completions(), 2);
        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn upstream_expired_status_survives_read_only_views_and_stops_polling()
    -> Result<(), QqError> {
        let fixture = BindFixture::start(1, None).await.expire_on_poll();
        let manager = fixture.manager();
        let route = RouteKey::new("qq", "primary");
        manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await?;
        wait_until(|| fixture.poll_arrivals() == 1, "expired QR poll").await;
        wait_status(&manager, QrStatus::Expired).await;

        tokio::time::sleep(POLL_INTERVAL + Duration::from_millis(50)).await;
        assert_eq!(
            fixture.poll_arrivals(),
            1,
            "upstream expiry must stop the background poller"
        );
        for _ in 0..3 {
            assert_eq!(
                manager.view(&route, "session", 1).await?.unwrap().status,
                QrStatus::Expired
            );
            assert_eq!(
                manager.poll(&route, "session", 1).await?.unwrap().status,
                QrStatus::Expired
            );
        }

        // 终态仍可由管理员显式重建，不能被只读视图误报为等待扫码。
        let recreated = manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await?;
        assert_eq!(recreated.status, QrStatus::Waiting);
        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn aborting_create_releases_slot_and_late_reply_cannot_replace_new_task()
    -> anyhow::Result<()> {
        let first_gate = Arc::new(tokio::sync::Notify::new());
        let poll_gate = Arc::new(tokio::sync::Notify::new());
        let fixture = BindFixture::start(1, Some(Arc::clone(&poll_gate)))
            .await
            .with_create_scripts(vec![
                CreateScript {
                    task_id: "FAKE_OLD_QR_TASK_NOT_REAL".to_owned(),
                    gate: Some(Arc::clone(&first_gate)),
                },
                CreateScript {
                    task_id: "FAKE_NEW_QR_TASK_NOT_REAL".to_owned(),
                    gate: None,
                },
            ]);
        let manager = fixture.manager();
        let route = RouteKey::new("qq", "primary");

        let manager = Arc::new(manager);
        let first_manager = Arc::clone(&manager);
        let first_route = route.clone();
        let mut first = tokio::spawn(async move {
            first_manager
                .create(
                    first_route,
                    "session".to_owned(),
                    1,
                    "rust-im-gateway",
                    None,
                )
                .await
        });
        tokio::select! {
            result = &mut first => panic!("first create returned before abort: {result:?}"),
            _ = wait_until(|| fixture.creates() == 1, "first gated QR create") => {}
        }
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());

        let second_view = manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await
            .map_err(|error| anyhow::anyhow!("create after abort: {error}"))?;
        assert_eq!(second_view.status, QrStatus::Waiting);
        assert_eq!(fixture.creates(), 2);
        first_gate.notify_one();
        wait_until(|| fixture.poll_arrivals() == 1, "second QR poll").await;

        assert!(manager.view(&route, "session", 1).await?.is_some());
        assert_eq!(fixture.poll_task_ids(), ["FAKE_NEW_QR_TASK_NOT_REAL"]);
        assert!(!second_view.qr_data_url.is_empty());
        {
            let state = manager.state.lock().await;
            assert!(state.creation.is_none());
            assert_eq!(
                state.active.as_ref().expect("new active QR task").id,
                0,
                "the aborted create must not consume a task id"
            );
        }

        poll_gate.notify_one();
        wait_until(
            || fixture.poll_completions() == 1,
            "second QR poll completion",
        )
        .await;
        wait_status(&manager, QrStatus::Complete).await;
        let credentials = manager
            .lease_credentials(&route, "session", 1)
            .await?
            .expect("new task credentials");
        let (_, app_secret) = credentials.credentials().await?;
        manager.finish_submission(&credentials).await?;
        assert_eq!(app_secret.as_str(), "FAKE_SCANNED_SECRET_NOT_REAL");
        assert_eq!(fixture.poll_task_ids(), ["FAKE_NEW_QR_TASK_NOT_REAL"]);

        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn canceling_create_releases_slot_before_old_future_finishes() -> anyhow::Result<()> {
        let first_gate = Arc::new(tokio::sync::Notify::new());
        let poll_gate = Arc::new(tokio::sync::Notify::new());
        let fixture = BindFixture::start(1, Some(Arc::clone(&poll_gate)))
            .await
            .with_create_scripts(vec![
                CreateScript {
                    task_id: "FAKE_CANCELED_QR_TASK_NOT_REAL".to_owned(),
                    gate: Some(Arc::clone(&first_gate)),
                },
                CreateScript {
                    task_id: "FAKE_REPLACEMENT_QR_TASK_NOT_REAL".to_owned(),
                    gate: None,
                },
            ]);
        let manager = fixture.manager();
        let route = RouteKey::new("qq", "primary");
        let manager = Arc::new(manager);
        let first_manager = Arc::clone(&manager);
        let first_route = route.clone();
        let first = tokio::spawn(async move {
            first_manager
                .create(
                    first_route,
                    "session".to_owned(),
                    1,
                    "rust-im-gateway",
                    None,
                )
                .await
        });
        let mut first = tokio::spawn(first);
        tokio::select! {
            result = &mut first => panic!("first create returned before cancellation: {result:?}"),
            _ = wait_until(|| fixture.creates() == 1, "canceled QR create") => {}
        }
        manager.cancel_session("session").await;

        manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await
            .map_err(|error| {
                anyhow::anyhow!("create while old HTTP request is pending: {error}")
            })?;
        assert_eq!(fixture.creates(), 2);
        first_gate.notify_one();
        let error = tokio::time::timeout(Duration::from_secs(2), &mut first)
            .await
            .expect("old create must finish")
            .map_err(|error| anyhow::anyhow!("join canceled create: {error}"))?
            .expect("old create task must not panic");
        let error = error.expect_err("canceled create must fail");
        assert_eq!(error.kind, ChannelErrorKind::Authentication);
        {
            let state = manager.state.lock().await;
            assert!(state.creation.is_none());
            assert_eq!(
                state.active.as_ref().expect("replacement QR task").id,
                0,
                "the canceled create must not consume a task id"
            );
        }

        wait_until(|| fixture.poll_arrivals() == 1, "replacement QR poll").await;
        assert_eq!(
            fixture.poll_task_ids(),
            ["FAKE_REPLACEMENT_QR_TASK_NOT_REAL"]
        );
        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn failed_complete_task_can_be_recreated_immediately() -> Result<(), QqError> {
        let fixture = BindFixture::start(usize::MAX, None).await;
        let manager = fixture.manager();
        let route = RouteKey::new("qq", "primary");
        let old_id = 7;
        {
            let mut state = manager.state.lock().await;
            let mut previous = complete_task_at(Instant::now());
            previous.id = old_id;
            state.next_id = old_id + 1;
            state.active = Some(previous);
        }

        let lease = manager
            .lease_credentials(&route, "session", 1)
            .await?
            .expect("failed task credentials");
        let old_permit = Arc::clone(&lease.submitting);
        let detail = "QQ 验证暂时失败；原任务仍保留，请稍后重试或使用手动配置。";
        manager
            .record_submission_result(&lease, Some(detail), false)
            .await;
        drop(lease);
        {
            let state = manager.state.lock().await;
            let previous = state.active.as_ref().expect("failed QR task");
            assert_eq!(previous.id, old_id);
            assert_eq!(previous.view.status, QrStatus::Complete);
            assert_eq!(previous.view.error, Some(detail));
            assert!(!previous.view.error_retryable);
            assert!(!previous.view.saving);
            assert!(
                previous
                    .submitting
                    .as_ref()
                    .is_some_and(|permit| !permit.is_active())
            );
        }

        let view = manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await?;
        assert_eq!(view.status, QrStatus::Waiting);
        assert!(view.qr_data_url.starts_with("data:image/svg+xml;base64,"));
        assert_eq!(view.error, None);
        assert!(!view.error_retryable);
        assert!(!view.saving);
        assert_eq!(fixture.creates(), 1);
        {
            let state = manager.state.lock().await;
            let current = state.active.as_ref().expect("replacement QR task");
            assert_eq!(current.id, old_id + 1);
            assert_ne!(current.id, old_id);
            assert_eq!(current.route, route);
            assert_eq!(current.session_id, "session");
            assert_eq!(current.revision, 1);
            assert_eq!(current.view.status, QrStatus::Waiting);
            assert!(current.credentials.is_none());
            assert!(current.error.is_none());
            assert!(current.submitting.is_none());
            assert!(current.bind.is_some());
            assert!(current.poller.is_some());
        }
        assert!(!old_permit.is_active());
        assert!(!old_permit.authorize());
        assert!(
            manager
                .lease_credentials(&route, "session", 1)
                .await?
                .is_none()
        );

        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn saving_complete_task_cannot_be_recreated() -> Result<(), QqError> {
        let fixture = BindFixture::start(usize::MAX, None).await;
        let manager = fixture.manager();
        let route = RouteKey::new("qq", "primary");
        let old_id = 7;
        let permit = SubmissionPermit::new();
        {
            let mut state = manager.state.lock().await;
            let mut previous = complete_task_at(Instant::now());
            previous.id = old_id;
            previous.submitting = Some(Arc::clone(&permit));
            previous.view.saving = true;
            state.next_id = old_id + 1;
            state.active = Some(previous);
        }

        let error = manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await
            .expect_err("saving task must block recreation");
        assert_eq!(error.kind, ChannelErrorKind::Unavailable);
        assert_eq!(fixture.creates(), 0);
        {
            let state = manager.state.lock().await;
            let previous = state.active.as_ref().expect("saving QR task");
            assert_eq!(previous.id, old_id);
            assert_eq!(previous.route, route);
            assert_eq!(previous.session_id, "session");
            assert_eq!(previous.revision, 1);
            assert_eq!(previous.view.status, QrStatus::Complete);
            assert!(previous.view.saving);
            assert_eq!(previous.view.error, None);
            assert!(!previous.view.error_retryable);
            let credentials = previous.credentials.as_ref().expect("saving credentials");
            assert_eq!(credentials.app_id, "FAKE_SCANNED_APP_ID_NOT_REAL");
            assert_eq!(
                credentials.app_secret.as_str(),
                "FAKE_SCANNED_SECRET_NOT_REAL"
            );
            assert!(
                previous
                    .submitting
                    .as_ref()
                    .is_some_and(|submitting| Arc::ptr_eq(submitting, &permit))
            );
            assert!(permit.is_active());
            assert_eq!(state.next_id, old_id + 1);
            assert!(state.creations.is_empty());
        }

        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn waiting_task_cannot_be_recreated() -> Result<(), QqError> {
        let fixture = BindFixture::start(usize::MAX, None).await;
        let manager = fixture.manager();
        let route = RouteKey::new("qq", "primary");
        manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await?;
        let old_id = manager
            .state
            .lock()
            .await
            .active
            .as_ref()
            .expect("waiting QR task")
            .id;

        let error = manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await
            .expect_err("waiting task must block recreation");
        assert_eq!(error.kind, ChannelErrorKind::Unavailable);
        assert_eq!(fixture.creates(), 1);
        {
            let state = manager.state.lock().await;
            let previous = state.active.as_ref().expect("waiting QR task");
            assert_eq!(previous.id, old_id);
            assert_eq!(previous.view.status, QrStatus::Waiting);
            assert!(previous.credentials.is_none());
            assert!(previous.submitting.is_none());
            assert!(previous.bind.is_some());
            assert!(previous.poller.is_some());
        }

        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn failed_create_releases_slot_for_rebuild() -> anyhow::Result<()> {
        let fixture = BindFixture::start(1, None)
            .await
            .with_create_scripts(vec![]);
        let manager = fixture.manager();
        let route = RouteKey::new("qq", "primary");
        let error = manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await
            .expect_err("create failure");
        assert_eq!(error.kind, ChannelErrorKind::Unavailable);
        assert!(manager.view(&route, "session", 1).await?.is_none());
        {
            let state = manager.state.lock().await;
            assert!(state.creation.is_none());
            assert!(state.active.is_none());
        }
        {
            let mut fixture_state = fixture
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            fixture_state.fallback_create_id = Some("FAKE_REBUILT_QR_TASK_NOT_REAL".to_owned());
        }
        manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await
            .map_err(|error| anyhow::anyhow!("rebuild after failure: {error}"))?;
        assert_eq!(fixture.creates(), 2);
        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn expiration_requires_explicit_recreation_and_creation_rate_is_bounded()
    -> anyhow::Result<()> {
        let fixture = BindFixture::start(usize::MAX, None).await;
        let manager = fixture.manager();
        let route = RouteKey::new("qq", "primary");
        manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await
            .map_err(|error| anyhow::anyhow!("create initial task: {error}"))?;
        {
            let mut state = manager.state.lock().await;
            let task = state.active.as_mut().expect("active QR task");
            task.created_at = Instant::now() - TASK_TTL;
        }
        let expired = manager
            .view(&route, "session", 1)
            .await?
            .expect("expired view");
        assert_eq!(expired.status, QrStatus::Expired);
        manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await
            .map_err(|error| anyhow::anyhow!("recreate expired task: {error}"))?;
        for _ in 0..1 {
            manager.cancel_route(&route).await;
            manager
                .create(
                    route.clone(),
                    "session".to_owned(),
                    1,
                    "rust-im-gateway",
                    None,
                )
                .await
                .map_err(|error| anyhow::anyhow!("create bounded task: {error}"))?;
        }
        manager.cancel_route(&route).await;
        let error = manager
            .create(route, "session".to_owned(), 1, "rust-im-gateway", None)
            .await
            .expect_err("rate limit");
        assert_eq!(error.kind, ChannelErrorKind::RateLimited);
        {
            let mut state = manager.state.lock().await;
            for created in &mut state.creations {
                *created = Instant::now() - CREATE_WINDOW - Duration::from_secs(1);
            }
        }
        manager
            .create(
                RouteKey::new("qq", "primary"),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await
            .map_err(|error| anyhow::anyhow!("create after rate window: {error}"))?;
        manager.shutdown().await;
        fixture.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn logout_and_shutdown_cancel_inflight_poll_and_drop_secrets() -> Result<(), QqError> {
        let gate = Arc::new(tokio::sync::Notify::new());
        let fixture = BindFixture::start(1, Some(Arc::clone(&gate))).await;
        let manager = fixture.manager();
        let route = RouteKey::new("qq", "primary");
        manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await?;
        tokio::time::sleep(POLL_INTERVAL).await;
        wait_until(|| fixture.poll_arrivals() == 1, "gated QR poll").await;
        manager.cancel_session("session").await;
        gate.notify_one();
        // 客户端取消会丢弃 HTTP future；服务端 handler 可能随连接一起结束，
        // 因此只要求迟到结果不能写回任务，不要求 handler 一定完成。
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fixture.poll_arrivals(), 1);
        assert!(manager.view(&route, "session", 1).await?.is_none());
        assert!(
            manager
                .lease_credentials(&route, "session", 1)
                .await
                .is_err()
        );

        let gate = Arc::new(tokio::sync::Notify::new());
        let fixture = BindFixture::start(1, Some(Arc::clone(&gate))).await;
        let manager = fixture.manager();
        manager
            .create(
                route.clone(),
                "session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await?;
        tokio::time::sleep(POLL_INTERVAL).await;
        wait_until(|| fixture.poll_arrivals() == 1, "shutdown QR poll").await;
        manager.shutdown().await;
        gate.notify_one();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fixture.poll_arrivals(), 1);
        assert!(manager.view(&route, "session", 1).await?.is_none());
        fixture.shutdown().await;
        Ok(())
    }
}
