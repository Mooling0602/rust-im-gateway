//! 进程内上游通道：适配器、启动与发送 worker。

pub mod mock;

use std::{
    collections::HashMap,
    panic::AssertUnwindSafe,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use futures_util::FutureExt;
use tokio::{
    sync::{OwnedMutexGuard, OwnedRwLockReadGuard, broadcast, mpsc, oneshot},
    task::JoinHandle,
};

use crate::{
    config::{ChannelConfig, valid_account, valid_platform},
    state::{
        AppState, ChannelCommand, ChannelHandle, ChannelState, GatewayEvent, QueuePolicy, RouteKey,
        wait_for_shutdown,
    },
    timeutil::now_ms,
};

pub use crate::state::ChannelErrorKind;

/// 单个 adapter 关闭的最长等待时间，必须小于通道排空总预算。
const ADAPTER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
/// 排空超时后取消 supervisor 的最长等待时间。
const ABORT_WAIT: Duration = Duration::from_millis(250);
/// 取消后关闭 adapter 的最长等待时间；并发执行，不叠加到每个通道。
const ABORT_CLOSE_TIMEOUT: Duration = Duration::from_millis(500);
/// 单路由停止与全局排空共用的最长时间。
const CHANNEL_DRAIN: Duration = Duration::from_secs(5);

/// 一个通道的 supervisor 与 adapter 句柄，供停机超时后主动取消并关闭。
pub struct ChannelSupervisor {
    adapter: Arc<dyn ChannelAdapter>,
    key: RouteKey,
    handle: JoinHandle<()>,
}

/// 单路由生命周期管理；运行状态与发送端始终以 `state.channels` 为准。
pub struct ChannelManager {
    store: std::sync::OnceLock<Option<crate::credentials::CredentialStore>>,
    mutations: Arc<tokio::sync::Mutex<()>>,
    routes: Arc<std::sync::Mutex<HashMap<RouteKey, ManagedRoute>>>,
    rate_limiters: std::sync::Mutex<HashMap<RouteKey, Arc<crate::qq::RateLimiter>>>,
    #[cfg(test)]
    commit_hook: std::sync::OnceLock<Arc<dyn Fn(CommitHookPhase) + Send + Sync>>,
}

struct ManagedRoute {
    supervisor: Option<ChannelSupervisor>,
}

type CommitResult = (
    std::result::Result<(), crate::credentials::CommitError>,
    bool,
);
type CommitJoin = JoinHandle<CommitResult>;

#[cfg(test)]
enum CommitHookPhase {
    Before,
    After,
}

/// 测试用阻塞门；接收者直接等待显式释放。
#[cfg(test)]
struct TestCommitGate {
    sender: std::sync::mpsc::SyncSender<()>,
    receiver: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    entered: Arc<tokio::sync::Notify>,
}

#[cfg(test)]
impl TestCommitGate {
    fn new() -> Arc<Self> {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let entered = Arc::new(tokio::sync::Notify::new());
        Arc::new(Self {
            sender,
            receiver: std::sync::Mutex::new(Some(receiver)),
            entered,
        })
    }

    fn wait(&self) {
        self.entered.notify_one();
        if let Ok(mut receiver) = self.receiver.lock()
            && let Some(receiver) = receiver.as_mut()
        {
            let _ = receiver.recv();
        }
    }

    fn release(&self) {
        let _ = self.sender.send(());
    }
}

/// durable commit 后必须完成的前向恢复上下文；不依赖请求 future 是否仍在轮询。
struct ForwardRoute {
    old: Option<ChannelHandle>,
    old_generation: u64,
    generation: u64,
    channel: ChannelConfig,
    record: crate::credentials::CredentialRecord,
    adapter: Option<Arc<dyn ChannelAdapter>>,
}

/// Hold 后到 commit 交接前的取消保护；Drop 时把回滚交给独立任务，并继续持有
/// mutation 锁，避免下一次替换或关机抢在回滚之前。
struct RollbackGuard {
    state: AppState,
    key: RouteKey,
    snapshot: Option<Option<ChannelHandle>>,
    mutation: Option<OwnedMutexGuard<()>>,
    commit_guard: Option<OwnedRwLockReadGuard<()>>,
    commit: Option<CommitJoin>,
    forward: Option<ForwardRoute>,
    armed: bool,
}

impl RollbackGuard {
    fn new(mutation: OwnedMutexGuard<()>, state: AppState, key: RouteKey) -> Self {
        Self {
            state,
            key,
            snapshot: None,
            mutation: Some(mutation),
            commit_guard: None,
            commit: None,
            forward: None,
            armed: true,
        }
    }

    async fn rollback(mut self) {
        rollback_route(&self.state, &self.key, self.snapshot.clone()).await;
        self.armed = false;
    }

    async fn await_commit(
        &mut self,
    ) -> std::result::Result<(), (crate::credentials::CommitError, bool)> {
        let joined = self.commit.as_mut().expect("commit task started").await;
        self.commit.take();
        match joined {
            Ok((Ok(()), _)) => Ok(()),
            Ok((Err(error), rejected)) => Err((error, rejected)),
            Err(error) => {
                // panic 无法提供 after_rename；按可能已提交处理，只向前恢复。
                tracing::error!(platform = %self.key.platform, account = %self.key.account, error = %error, "credential commit task panicked; continuing forward");
                Ok(())
            }
        }
    }

    async fn forward(mut self) -> std::result::Result<u64, RouteUpdateError> {
        let forward = self.forward.take().expect("forward context prepared");
        let generation = forward.generation;
        self.armed = false;
        let mutation = self.mutation.take().expect("rollback mutation guard");
        // commit 已裁决，logout/关机不必等待后续停止与启动。
        drop(self.commit_guard.take());
        let manager = Arc::clone(&self.state.channel_manager);
        let state = self.state.clone();
        let (completion, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let _mutation = mutation;
            let result = manager.forward_committed_route(&state, forward).await;
            let _ = completion.send(result);
        });
        match receiver.await {
            Ok(Ok(())) => Ok(generation),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(RouteUpdateError::new(
                RouteUpdateErrorKind::Recovery,
                "committed route recovery task stopped",
            )),
        }
    }
}

impl Drop for RollbackGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let mutation = self.mutation.take();
        let commit_guard = self.commit_guard.take();
        let commit = self.commit.take();
        let forward = self.forward.take();
        let snapshot = self.snapshot.take();
        let state = self.state.clone();
        let key = self.key.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let manager = Arc::clone(&state.channel_manager);
            runtime.spawn(async move {
                let _mutation = mutation;
                if let Some(commit) = commit {
                    let joined = commit.await;
                    // 先释放会话提交读锁，再让 shutdown 的写锁继续；mutation
                    // 仍由本任务持有，后续回滚/前向恢复不会与其他替换交错。
                    drop(commit_guard);
                    match joined {
                        Ok((Ok(()), _)) => {
                            if let Some(forward) = forward
                                && let Err(error) =
                                    manager.forward_committed_route(&state, forward).await
                            {
                                tracing::error!(platform = %key.platform, account = %key.account, error = %error, "committed route recovery failed after request cancellation");
                            }
                        }
                        Ok((Err(error), true)) if !error.after_rename() => {
                            rollback_route(&state, &key, snapshot).await;
                        }
                        Ok((Err(error), false)) if error.after_rename() => {
                            tracing::warn!(platform = %key.platform, account = %key.account, error = %error, "credential commit returned an error after durable rename; continuing forward after request cancellation");
                            if let Some(forward) = forward
                                && let Err(error) =
                                    manager.forward_committed_route(&state, forward).await
                            {
                                tracing::error!(platform = %key.platform, account = %key.account, error = %error, "committed route recovery failed after request cancellation");
                            }
                        }
                        // 授权已放行或未执行时，rename 前的错误只能回滚；已 rename
                        // 的错误已在上面分支向前恢复，不能重新覆盖新代次。
                        Ok((Err(_), _)) => rollback_route(&state, &key, snapshot).await,
                        Err(error) => {
                            tracing::error!(platform = %key.platform, account = %key.account, error = %error, "credential commit task stopped after request cancellation; continuing forward");
                            if let Some(forward) = forward
                                && let Err(error) =
                                    manager.forward_committed_route(&state, forward).await
                            {
                                tracing::error!(platform = %key.platform, account = %key.account, error = %error, "committed route recovery failed after request cancellation");
                            }
                        }
                    }
                    return;
                }
                let _commit_guard = commit_guard;
                if let Some(forward) = forward {
                    if let Err(error) = manager.forward_committed_route(&state, forward).await {
                        tracing::error!(platform = %key.platform, account = %key.account, error = %error, "committed route recovery failed after request cancellation");
                    }
                } else {
                    rollback_route(&state, &key, snapshot).await;
                }
            });
            return;
        }
        // 运行时已消失时无法再异步等待；仅尽力恢复，进程随后退出。
        drop(commit_guard);
        if commit.is_some() || forward.is_some() {
            tracing::error!(
                "runtime stopped during credential commit; outcome cannot be recovered"
            );
            return;
        }
        if let Ok(mut channels) = state.channels.try_write()
            && let Some(old) = snapshot
            && let Some(handle) = channels.get_mut(&key)
        {
            restore_handle(handle, &old);
        }
        state.channel_admission.open(&key);
    }
}

/// WebUI 只读路由快照；秘密容器不实现 Clone，由 manager 每次读取文件。
pub struct QqRoute {
    pub channel: ChannelConfig,
    pub record: crate::credentials::CredentialRecord,
    pub revision: u64,
    pub bound: bool,
}

/// 热更新失败类型；只暴露脱敏阶段，不回显记录或原始上游错误。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteUpdateErrorKind {
    Validation,
    Build,
    Commit,
    Stop,
    Recovery,
    Start,
    Shutdown,
}

#[derive(Debug)]
pub struct RouteUpdateError {
    pub kind: RouteUpdateErrorKind,
    /// 上游验证失败时的安全类别；写入准备或内部失败保持 None。
    pub(crate) cause: Option<ChannelErrorKind>,
    detail: Option<String>,
}

impl RouteUpdateError {
    pub(crate) fn new(kind: RouteUpdateErrorKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            cause: None,
            detail: Some(detail.into()),
        }
    }

    /// 包装已验证的上游错误类别，供 WebUI 区分认证拒绝、限流与暂时失败。
    pub(crate) fn validation(cause: ChannelErrorKind, detail: impl Into<String>) -> Self {
        Self {
            kind: RouteUpdateErrorKind::Validation,
            cause: Some(cause),
            detail: Some(detail.into()),
        }
    }
}

impl std::fmt::Display for RouteUpdateError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{:?}", self.kind)?;
        if let Some(detail) = &self.detail {
            write!(formatter, ": {detail}")?;
        }
        Ok(())
    }
}

impl std::error::Error for RouteUpdateError {}

impl std::fmt::Display for RouteUpdateErrorKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Validation => "validation",
            Self::Build => "build",
            Self::Commit => "commit",
            Self::Stop => "stop",
            Self::Recovery => "recovery",
            Self::Start => "start",
            Self::Shutdown => "shutdown",
        })
    }
}

impl From<anyhow::Error> for RouteUpdateError {
    fn from(err: anyhow::Error) -> Self {
        Self::new(RouteUpdateErrorKind::Start, format!("{err:#}"))
    }
}

impl ChannelManager {
    /// manager 自己的 shutdown 已持有 mutation 锁，不再重入。
    pub(crate) async fn drain_supervisors(&self, state: &AppState, drain: Duration) {
        state.begin_shutdown();
        state.wait_for_session_commits().await;
        let keys = state
            .channels
            .read()
            .await
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        for key in keys {
            state.channel_admission.stop(&key, QueuePolicy::Drain);
        }
        state.channel_admission.wait_all().await;
        {
            let mut channels = state.channels.write().await;
            for handle in channels.values_mut() {
                handle.state = ChannelState::Draining;
                handle.tx = None;
            }
        }
        let routes =
            std::mem::take(&mut *self.routes.lock().unwrap_or_else(|err| err.into_inner()));
        let _ = stop_supervisors(routes.into_values().collect(), drain).await;
    }

    /// 首次绑定校验：优先运行期记录；仅完全无记录时才读静态配置/环境变量。
    pub(crate) fn load_route_record(
        &self,
        state: &AppState,
        key: &RouteKey,
    ) -> Result<Option<crate::credentials::CredentialRecord>> {
        if key.platform != "qq" {
            return crate::credentials::load_config_record(&state.config, key);
        }
        if let Some(store) = self.credential_store()
            && let Some(record) = store.load(key)?
        {
            return Ok(Some(record));
        }
        crate::credentials::load_config_record(&state.config, key)
    }

    /// 读取 QQ 路由与当前 durable revision，供管理端 revision gate 使用。
    pub async fn qq_route(&self, state: &AppState, key: &RouteKey) -> Result<Option<QqRoute>> {
        if key.platform != "qq" {
            return Ok(None);
        }
        let channel = state
            .config
            .channels
            .iter()
            .find(|channel| channel.platform == key.platform && channel.account == key.account)
            .cloned()
            .context("QQ route is not present in configuration")?;
        let record = self
            .load_route_record(state, key)?
            .context("QQ route has no credential record")?;
        let revision = record.revision;
        let bound = !record.disabled
            && record.secret.is_some()
            && record
                .app_id
                .as_deref()
                .is_some_and(|value| !value.is_empty());
        Ok(Some(QqRoute {
            channel,
            record,
            revision,
            bound,
        }))
    }

    /// durable revision 优先于静态配置的 revision 0。
    pub async fn revision(&self, state: &AppState, key: &RouteKey) -> Result<u64> {
        if key.platform != "qq" {
            return Ok(0);
        }
        Ok(self
            .load_route_record(state, key)?
            .map_or(0, |record| record.revision))
    }

    /// 校验版本并准备写入；本函数不创建记录文件。
    pub async fn prepare_route_write(
        &self,
        state: &AppState,
        key: &RouteKey,
        record: &crate::credentials::CredentialRecord,
    ) -> Result<crate::credentials::PreparedWrite> {
        let _mutation = self.mutations.lock().await;
        let store = self
            .credential_store()
            .context("credential updates require a file-backed database")?;
        let expected = self.revision(state, key).await?;
        // prepare_write 内部会再次读取磁盘并核对 expected；首次写入由 store 建目录。
        store.prepare_write(key, expected, record)
    }

    /// 串行提交一个路由的新代次；commit 成功后任何失败都不能回滚旧绑定。
    pub async fn replace_route(
        &self,
        state: &AppState,
        key: &RouteKey,
        channel: &ChannelConfig,
        record: &crate::credentials::CredentialRecord,
        prepared: crate::credentials::PreparedWrite,
        validate: impl AsyncFnOnce() -> Result<()>,
    ) -> std::result::Result<u64, RouteUpdateError> {
        self.replace_route_inner(
            state,
            key,
            channel,
            async || {
                let record = crate::credentials::CredentialRecord {
                    app_id: record.app_id.clone(),
                    secret: record.secret.as_ref().map(|secret| {
                        crate::credentials::SecretString::new(secret.expose_secret().to_owned())
                    }),
                    disabled: record.disabled,
                    revision: record.revision,
                    source: record.source,
                    updated_at_ms: record.updated_at_ms,
                };
                Ok((record, prepared))
            },
            validate,
            None,
        )
        .await
    }

    /// 在同一个串行临界区内完成秘密验证、准备写入、复核与提交。
    pub async fn validate_and_replace_route(
        &self,
        state: &AppState,
        key: &RouteKey,
        channel: &ChannelConfig,
        prepare: impl AsyncFnOnce() -> Result<(
            crate::credentials::CredentialRecord,
            crate::credentials::PreparedWrite,
        )>,
        validate: impl AsyncFnOnce() -> Result<()>,
    ) -> std::result::Result<u64, RouteUpdateError> {
        self.validate_and_replace_route_with_commit(state, key, channel, prepare, validate, None)
            .await
    }

    /// 同 `validate_and_replace_route`，并在原子 rename 前同步复核最终提交许可。
    ///
    /// 回调被拒绝时按校验失败完整回滚；回调放行后的磁盘错误仍按提交失败处理，
    /// rename 已发生时只允许前向恢复。回调只应做短检查，不得等待异步 channel 操作。
    pub async fn validate_and_replace_route_with_commit(
        &self,
        state: &AppState,
        key: &RouteKey,
        channel: &ChannelConfig,
        prepare: impl AsyncFnOnce() -> Result<(
            crate::credentials::CredentialRecord,
            crate::credentials::PreparedWrite,
        )>,
        validate: impl AsyncFnOnce() -> Result<()>,
        commit_authorize: Option<Arc<dyn Fn() -> anyhow::Result<()> + Send + Sync>>,
    ) -> std::result::Result<u64, RouteUpdateError> {
        self.replace_route_inner(state, key, channel, prepare, validate, commit_authorize)
            .await
    }

    async fn replace_route_inner(
        &self,
        state: &AppState,
        key: &RouteKey,
        channel: &ChannelConfig,
        prepare: impl AsyncFnOnce() -> Result<(
            crate::credentials::CredentialRecord,
            crate::credentials::PreparedWrite,
        )>,
        validate: impl AsyncFnOnce() -> Result<()>,
        commit_authorize: Option<Arc<dyn Fn() -> anyhow::Result<()> + Send + Sync>>,
    ) -> std::result::Result<u64, RouteUpdateError> {
        let mutation = self.mutations.clone().lock_owned().await;
        if state.is_shutting_down() {
            return Err(RouteUpdateError::new(
                RouteUpdateErrorKind::Shutdown,
                "gateway is shutting down",
            ));
        }
        if key.platform != channel.platform || key.account != channel.account {
            return Err(RouteUpdateError::new(
                RouteUpdateErrorKind::Validation,
                "channel route does not match credential route",
            ));
        }
        let mut rollback = RollbackGuard::new(mutation, state.clone(), key.clone());
        // 先关提交门并等待已有发送起点，再在同一注册表写锁内捕获回滚快照并
        // 标记 DRAINING；等待期间的断线或代次变化不能被陈旧快照覆盖。
        // 代次溢出必须在关门与标记前退出，避免留下 DRAINING 或临时写入。
        state.channel_admission.stop(key, QueuePolicy::Hold);
        state.channel_admission.wait_send_starts(key).await;
        let old = {
            let mut channels = state.channels.write().await;
            let old = channels.get(key).cloned();
            let old_generation = old.as_ref().map_or(1, |handle| handle.generation);
            if old_generation.checked_add(1).is_none() {
                drop(channels);
                rollback.snapshot = Some(old);
                let error = RouteUpdateError::new(
                    RouteUpdateErrorKind::Start,
                    "channel generation overflow",
                );
                rollback.rollback().await;
                return Err(error);
            }
            if let Some(handle) = channels.get_mut(key) {
                handle.state = ChannelState::Draining;
                // 保留旧 tx：若提交失败，旧 worker 可以继续服务。
            }
            old
        };
        rollback.snapshot = Some(old.clone());
        let old_generation = old.as_ref().map_or(1, |handle| handle.generation);
        let new_generation = old_generation.checked_add(1).expect("generation checked");
        let (record, prepared) = match prepare().await {
            Ok(prepared) => prepared,
            Err(err) => {
                let cause = err
                    .downcast_ref::<RouteUpdateError>()
                    .and_then(|error| error.cause);
                rollback.rollback().await;
                return Err(match cause {
                    Some(cause) => RouteUpdateError::validation(cause, format!("{err:#}")),
                    None => {
                        RouteUpdateError::new(RouteUpdateErrorKind::Validation, format!("{err:#}"))
                    }
                });
            }
        };
        // 静态构造必须在提交前完成；失败时旧绑定完全不变。
        let adapter = match if record.disabled {
            Ok(None)
        } else {
            build_adapter_for_generation(
                Some(state),
                new_generation,
                channel,
                record.app_id.as_deref(),
                record.secret.as_ref(),
                Some(self.rate_limiter(key)),
            )
            .map(Some)
            .map_err(|err| RouteUpdateError::new(RouteUpdateErrorKind::Build, format!("{err:#}")))
        } {
            Ok(adapter) => adapter,
            Err(err) => {
                rollback.rollback().await;
                return Err(err);
            }
        };
        // 只锁住最终校验与原子 rename；token 验证期间 logout/过期可先删除会话，
        // 随后 validate 失败并完整回滚，不会出现 logout 等待整个上游请求。
        rollback.commit_guard = Some(state.session_commit_gate.clone().read_owned().await);
        if state.is_shutting_down() {
            rollback.rollback().await;
            return Err(RouteUpdateError::new(
                RouteUpdateErrorKind::Shutdown,
                "gateway is shutting down",
            ));
        }
        if let Err(err) = validate().await {
            rollback.rollback().await;
            return Err(RouteUpdateError::new(
                RouteUpdateErrorKind::Validation,
                format!("{err:#}"),
            ));
        }
        // 在启动 commit 前准备完整前向上下文：即使请求在 spawn 与裁决之间被取消，
        // Drop 也能凭同一上下文完成新代次恢复，不能重新读取可能已变化的秘密。
        rollback.forward = Some(ForwardRoute {
            old,
            old_generation,
            generation: new_generation,
            channel: channel.clone(),
            record,
            adapter,
        });
        // spawn_blocking 不会因请求 future 取消而停止；必须等它结束后才能裁决
        // 回滚或前向恢复，尤其不能把 after_rename 的错误误判为未提交。
        #[cfg(test)]
        let before_commit = self.commit_hook.get().cloned();
        #[cfg(test)]
        let after_commit = before_commit.clone();
        let rejected = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let authorize_rejected = rejected.clone();
        rollback.commit = Some(tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if let Some(hook) = before_commit {
                hook(CommitHookPhase::Before);
            }
            let result = match commit_authorize {
                Some(authorize) => prepared.commit_with(move || {
                    let result = std::panic::catch_unwind(AssertUnwindSafe(|| authorize()))
                        .unwrap_or_else(|_| {
                            Err(anyhow::anyhow!("credential commit authorization panicked"))
                        });
                    authorize_rejected.store(result.is_err(), Ordering::Release);
                    result
                }),
                None => prepared.commit(),
            };
            #[cfg(test)]
            if let Some(hook) = after_commit {
                hook(CommitHookPhase::After);
            }
            (result, rejected.load(Ordering::Acquire))
        }));
        let commit_result = rollback.await_commit().await;
        if let Err((err, rejected)) = commit_result {
            if rejected && !err.after_rename() {
                let error =
                    RouteUpdateError::new(RouteUpdateErrorKind::Validation, format!("{err:#}"));
                rollback.rollback().await;
                return Err(error);
            }
            if !err.after_rename() {
                let error = RouteUpdateError::new(RouteUpdateErrorKind::Commit, format!("{err:#}"));
                rollback.rollback().await;
                return Err(error);
            }
            tracing::warn!(platform = %key.platform, account = %key.account, "credential commit returned an error after durable rename; continuing with the new record");
        }
        rollback.forward().await
    }

    /// 调用方必须持有 `mutations` 锁，且不得在本函数内再次获取。
    async fn forward_committed_route(
        &self,
        state: &AppState,
        forward: ForwardRoute,
    ) -> std::result::Result<(), RouteUpdateError> {
        let ForwardRoute {
            old,
            old_generation,
            generation,
            channel,
            record,
            adapter,
        } = forward;
        let key = RouteKey::new(&channel.platform, &channel.account);
        // rename 已推进 revision；即使后续恢复失败，也不能让旧任务继续占用创建槽位。
        // 严格小于清理，保护管理员在新 revision 下刚创建的二维码。
        state
            .qq_login_for_route_cleanup()
            .cancel_route_before(&key, record.revision)
            .await;
        // durable commit 之后只向前：新代次立即可见，旧 worker 必须丢弃积压。
        // 即使关机已经开始，也必须完成代次切换、旧连接停止和任务恢复；不能
        // 让内存继续保留旧凭据的 generation/tx。
        state.channel_admission.wait_send_starts(&key).await;
        let old_route = self
            .routes
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(&key);
        {
            let mut channels = state.channels.write().await;
            if let Some(handle) = channels.get_mut(&key) {
                handle.generation = generation;
                handle.tx = None;
                handle.last_error = None;
                handle.display_name = channel.display_name.clone();
                handle.state = if record.disabled {
                    ChannelState::Disabled
                } else {
                    ChannelState::Connecting
                };
            } else {
                let now = now_ms();
                channels.insert(
                    key.clone(),
                    ChannelHandle {
                        generation,
                        platform: key.platform.clone(),
                        account: key.account.clone(),
                        display_name: channel.display_name.clone(),
                        state: if record.disabled {
                            ChannelState::Disabled
                        } else {
                            ChannelState::Connecting
                        },
                        tx: None,
                        connected_at: now,
                        last_seen_at: now,
                        last_error: None,
                        last_success_at: None,
                    },
                );
            }
        }
        state.channel_admission.stop(&key, QueuePolicy::Drop);
        if let Some(tx) = old.as_ref().and_then(|handle| handle.tx.clone()) {
            let _ = tx.try_send(ChannelCommand::Stop {
                generation: old_generation,
            });
        }
        let _ = stop_supervisor(
            old_route.and_then(|route| route.supervisor),
            &key,
            CHANNEL_DRAIN,
        )
        .await;
        let (failed, requeued) =
            match crate::gateway::dispatch::recover_route_jobs(&state.pool, &key).await {
                Ok(counts) => counts,
                Err(error) => {
                    if let Some(handle) = state.channels.write().await.get_mut(&key) {
                        handle.state = ChannelState::Error;
                        handle.last_error = Some(ChannelErrorKind::Internal);
                    }
                    state.channel_admission.stop(&key, QueuePolicy::Drop);
                    return Err(RouteUpdateError::new(
                        RouteUpdateErrorKind::Recovery,
                        format!("{error:#}"),
                    ));
                }
            };
        if failed > 0 || requeued > 0 {
            tracing::warn!(platform = %key.platform, account = %key.account, failed, requeued, "recovered route after credential replacement");
        }
        if state.is_shutting_down() {
            state.channel_adapters.write().await.remove(&key);
            state.channel_admission.stop(&key, QueuePolicy::Drop);
            return Ok(());
        }
        if record.disabled {
            state.channel_adapters.write().await.remove(&key);
            state.channel_admission.stop(&key, QueuePolicy::Drop);
            return Ok(());
        }
        let Some(adapter) = adapter else {
            state.channel_adapters.write().await.remove(&key);
            state.channel_admission.stop(&key, QueuePolicy::Drop);
            return Ok(());
        };
        if let Err(error) = self
            .start_managed(state, &key, channel, adapter, generation)
            .await
        {
            if state.is_shutting_down() {
                state.channel_adapters.write().await.remove(&key);
                state.channel_admission.stop(&key, QueuePolicy::Drop);
                return Ok(());
            }
            state.channel_admission.stop(&key, QueuePolicy::Drop);
            return Err(error);
        }
        if state.is_shutting_down() {
            // 停机与最后一个检查之间仍可能竞争；已创建的 supervisor 必须停止，
            // 不能重新打开门禁让它使用新绑定启动。
            let route = self
                .routes
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .remove(&key);
            let _ = stop_supervisor(
                route.and_then(|route| route.supervisor),
                &key,
                CHANNEL_DRAIN,
            )
            .await;
            state.channel_adapters.write().await.remove(&key);
            state.channel_admission.stop(&key, QueuePolicy::Drop);
            return Ok(());
        }
        state.channel_admission.open(&key);
        Ok(())
    }

    /// 当前路由已加载记录后重新启动；用于显式启用或故障恢复。
    pub async fn recover_route(&self, state: &AppState, key: &RouteKey) -> Result<u64> {
        let _mutation = self.mutations.lock().await;
        let channel = state
            .config
            .channels
            .iter()
            .find(|channel| channel.platform == key.platform && channel.account == key.account)
            .cloned()
            .context("channel route is not present in configuration")?;
        let record = self
            .load_route_record(state, key)?
            .context("channel route has no credential record")?;
        if record.disabled {
            self.disable_route(state, key, &channel).await?;
            return self.revision(state, key).await;
        }
        if record.secret.is_none() {
            anyhow::bail!("channel route has no AppSecret");
        }
        self.restart_route(state, key, &channel, &record).await
    }

    /// 启动配置中的全部通道；先完成校验与秘密加载，再启动任何 supervisor。
    pub async fn start_all(&self, state: &AppState) -> Result<()> {
        let _mutation = self.mutations.lock().await;
        let mut routes = Vec::with_capacity(state.config.channels.len());
        let mut seen = std::collections::HashSet::new();
        for channel in &state.config.channels {
            if !valid_platform(&channel.platform) || !valid_account(&channel.account) {
                bail!(
                    "invalid channel route {}/{}",
                    channel.platform,
                    channel.account
                );
            }
            if !matches!(channel.adapter.as_str(), "mock" | "qq") {
                bail!(
                    "unknown channel adapter `{}` for {}/{}",
                    channel.adapter,
                    channel.platform,
                    channel.account
                );
            }
            if channel.adapter == "qq" {
                channel.qq_options()?;
            }
            let key = RouteKey::new(&channel.platform, &channel.account);
            if !seen.insert(key.clone()) {
                bail!("duplicate channel route {}/{}", key.platform, key.account);
            }
            let record = self.load_route_record(state, &key)?;
            let disabled = record
                .as_ref()
                .map_or(!channel.enabled, |record| record.disabled);
            let has_app_id = record
                .as_ref()
                .is_some_and(|record| record.app_id.is_some());
            let unbound = channel.adapter == "qq"
                && !disabled
                && record
                    .as_ref()
                    .is_none_or(|record| record.secret.is_none() || record.app_id.is_none());
            if unbound || disabled {
                let state_kind = if disabled {
                    ChannelState::Disabled
                } else if has_app_id {
                    ChannelState::Error
                } else {
                    ChannelState::Disabled
                };
                routes.push((channel.clone(), key, None, state_kind));
                continue;
            }
            let adapter = build_adapter_for_generation(
                Some(state),
                1,
                channel,
                record.as_ref().and_then(|record| record.app_id.as_deref()),
                record.as_ref().and_then(|record| record.secret.as_ref()),
                Some(self.rate_limiter(&key)),
            )
            .with_context(|| format!("build channel {}/{}", key.platform, key.account))?;
            routes.push((
                channel.clone(),
                key,
                Some(adapter),
                ChannelState::Connecting,
            ));
        }

        for (channel, key, adapter, state_kind) in routes {
            let now = now_ms();
            state.channel_admission.open(&key);
            let handle = ChannelHandle {
                generation: 1,
                platform: key.platform.clone(),
                account: key.account.clone(),
                display_name: channel.display_name.clone(),
                state: state_kind,
                tx: None,
                connected_at: now,
                last_seen_at: now,
                last_error: (state_kind == ChannelState::Error)
                    .then_some(ChannelErrorKind::Authentication),
                last_success_at: None,
            };
            state.channels.write().await.insert(key.clone(), handle);
            let Some(adapter) = adapter else {
                state.channel_admission.stop(&key, QueuePolicy::Drop);
                continue;
            };
            self.start_managed(state, &key, channel, adapter, 1)
                .await
                .map_err(anyhow::Error::from)?;
            state.channel_admission.open(&key);
        }
        Ok(())
    }

    async fn start_managed(
        &self,
        state: &AppState,
        key: &RouteKey,
        _channel: ChannelConfig,
        adapter: Arc<dyn ChannelAdapter>,
        generation: u64,
    ) -> std::result::Result<(), RouteUpdateError> {
        state
            .channel_adapters
            .write()
            .await
            .insert(key.clone(), (generation, adapter.clone()));
        let supervisor = spawn_supervisor_for_generation(
            state.clone(),
            adapter.clone(),
            key.clone(),
            generation,
            Duration::from_millis(state.config.gateway.channel_init_timeout_ms),
        );
        self.routes
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .insert(
                key.clone(),
                ManagedRoute {
                    supervisor: Some(supervisor),
                },
            );
        Ok(())
    }

    async fn restart_route(
        &self,
        state: &AppState,
        key: &RouteKey,
        channel: &ChannelConfig,
        record: &crate::credentials::CredentialRecord,
    ) -> Result<u64> {
        let old = state.channels.read().await.get(key).cloned();
        let previous_generation = old.as_ref().map_or(1, |handle| handle.generation);
        let generation = previous_generation
            .checked_add(1)
            .context("channel generation overflow")?;
        let adapter = build_adapter_for_generation(
            Some(state),
            generation,
            channel,
            record.app_id.as_deref(),
            record.secret.as_ref(),
            Some(self.rate_limiter(key)),
        )?;
        state.channel_admission.stop(key, QueuePolicy::Drop);
        state.channel_admission.wait_send_starts(key).await;
        {
            let mut channels = state.channels.write().await;
            if let Some(handle) = channels.get_mut(key) {
                handle.state = ChannelState::Draining;
                handle.generation = generation;
                handle.tx = None;
                handle.display_name = channel.display_name.clone();
                handle.state = ChannelState::Connecting;
            }
        }
        let old_route = self
            .routes
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(key);
        if let Some(tx) = old.as_ref().and_then(|handle| handle.tx.clone()) {
            let _ = tx.try_send(ChannelCommand::Stop {
                generation: previous_generation,
            });
        }
        let _ = stop_supervisor(
            old_route.and_then(|route| route.supervisor),
            key,
            CHANNEL_DRAIN,
        )
        .await;
        let _ = crate::gateway::dispatch::recover_route_jobs(&state.pool, key).await?;
        self.start_managed(state, key, channel.clone(), adapter, generation)
            .await
            .map_err(anyhow::Error::from)?;
        state.channel_admission.open(key);
        Ok(generation)
    }

    async fn disable_route(
        &self,
        state: &AppState,
        key: &RouteKey,
        channel: &ChannelConfig,
    ) -> Result<()> {
        let old = state.channels.read().await.get(key).cloned();
        let previous_generation = old.as_ref().map_or(1, |handle| handle.generation);
        let generation = previous_generation
            .checked_add(1)
            .context("channel generation overflow")?;
        state.channel_admission.stop(key, QueuePolicy::Drop);
        state.channel_admission.wait_send_starts(key).await;
        {
            let mut channels = state.channels.write().await;
            if let Some(handle) = channels.get_mut(key) {
                handle.state = ChannelState::Disabled;
                handle.generation = generation;
                handle.tx = None;
                handle.display_name = channel.display_name.clone();
            }
        }
        let old_route = self
            .routes
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(key);
        if let Some(tx) = old.as_ref().and_then(|handle| handle.tx.clone()) {
            let _ = tx.try_send(ChannelCommand::Stop {
                generation: previous_generation,
            });
        }
        let _ = stop_supervisor(
            old_route.and_then(|route| route.supervisor),
            key,
            CHANNEL_DRAIN,
        )
        .await;
        let _ = crate::gateway::dispatch::recover_route_jobs(&state.pool, key).await?;
        state.channel_adapters.write().await.remove(key);
        Ok(())
    }

    /// 统一关闭所有 supervisor；停机后拒绝新的秘密提交。
    pub async fn shutdown_all(&self, state: &AppState, drain: Duration) {
        let _mutation = self.mutations.lock().await;
        self.drain_supervisors(state, drain).await;
    }

    pub fn new() -> Self {
        Self {
            store: std::sync::OnceLock::new(),
            mutations: Arc::new(tokio::sync::Mutex::new(())),
            routes: Arc::new(std::sync::Mutex::new(HashMap::new())),
            rate_limiters: std::sync::Mutex::new(HashMap::new()),
            #[cfg(test)]
            commit_hook: std::sync::OnceLock::new(),
        }
    }

    /// 文件数据库由 bootstrap 挂载；内存库保持 `None`，禁止静默落盘。
    pub fn attach_store(&self, store: Option<crate::credentials::CredentialStore>) {
        let _ = self.store.set(store);
    }

    pub fn credential_store(&self) -> Option<&crate::credentials::CredentialStore> {
        self.store.get().and_then(Option::as_ref)
    }

    fn rate_limiter(&self, key: &RouteKey) -> Arc<crate::qq::RateLimiter> {
        self.rate_limiters
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .entry(key.clone())
            .or_insert_with(|| Arc::new(crate::qq::RateLimiter::default()))
            .clone()
    }

    #[cfg(test)]
    fn set_test_commit_hook(&self, hook: Arc<dyn Fn(CommitHookPhase) + Send + Sync>) {
        let _ = self.commit_hook.set(hook);
    }
}

impl Default for ChannelManager {
    fn default() -> Self {
        Self::new()
    }
}

async fn rollback_route(state: &AppState, key: &RouteKey, snapshot: Option<Option<ChannelHandle>>) {
    if let Some(handle) = state.channels.write().await.get_mut(key)
        && let Some(old) = snapshot
    {
        restore_handle(handle, &old);
    }
    state.channel_admission.open(key);
}

fn restore_handle(handle: &mut ChannelHandle, old: &Option<ChannelHandle>) {
    let Some(old) = old else {
        handle.state = ChannelState::Error;
        handle.tx = None;
        return;
    };
    if old.generation != handle.generation {
        return;
    }
    let old_tx = old.tx.clone().filter(|tx| !tx.is_closed());
    handle.state = if old.state == ChannelState::Online && old_tx.is_none() {
        ChannelState::Reconnecting
    } else {
        old.state
    };
    handle.tx = old_tx;
}

/// adapter 已脱敏的通道错误；禁止携带凭据、目标 ID、消息正文或原始响应。
#[derive(Clone, Debug)]
pub struct ChannelError {
    pub kind: ChannelErrorKind,
    pub detail: Option<String>,
    /// 平台给出的初始化重试等待；只用于有界退避，不改变发送结果分类。
    pub retry_after: Option<Duration>,
}

impl ChannelError {
    /// 构造带可诊断说明的错误。
    pub fn new(kind: ChannelErrorKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            detail: Some(detail.into()),
            retry_after: None,
        }
    }

    /// 构造不含详细说明的错误。
    pub fn bare(kind: ChannelErrorKind) -> Self {
        Self {
            kind,
            detail: None,
            retry_after: None,
        }
    }

    pub(crate) fn with_retry_after(mut self, retry_after: Option<Duration>) -> Self {
        self.retry_after = retry_after;
        self
    }
}

impl std::fmt::Display for ChannelError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.detail {
            Some(detail) => write!(formatter, "{}: {detail}", self.kind.as_str()),
            None => formatter.write_str(self.kind.as_str()),
        }
    }
}

impl std::error::Error for ChannelError {}

/// 单次上游发送结果；网关负责把结果映射到持久任务状态。
#[derive(Clone, Debug)]
pub enum SendOutcome {
    /// 上游明确接受，不代表用户已读。
    Accepted {
        upstream_message_id: Option<String>,
        trace_id: Option<String>,
    },
    /// 明确失败，重试不会改变结果。
    Rejected(ChannelError),
    /// 尚未发送或平台保证可以安全重试。
    Retryable {
        error: ChannelError,
        retry_after: Option<Duration>,
    },
    /// 请求可能已到达上游，但结果无法确认。
    Unknown(ChannelError),
}

/// adapter 运行时事件；目前只用于显式报告会话断线。
#[derive(Clone, Debug)]
pub enum ChannelEvent {
    /// 适配器检测到连接或会话已不可用，supervisor 应停止领取并重建。
    Disconnected(ChannelError),
    /// 适配器仍在原 supervisor 内重连；只更新展示状态，不重建 worker。
    Reconnecting(ChannelError),
    /// 原 supervisor 已恢复上游连接；恢复 Online 并刷新连接时间。
    Reconnected,
}

impl SendOutcome {
    /// 构造不含上游标识的成功结果。
    pub fn accepted() -> Self {
        Self::Accepted {
            upstream_message_id: None,
            trace_id: None,
        }
    }

    /// 返回结果关联的错误，成功时为空。
    pub fn error(&self) -> Option<&ChannelError> {
        match self {
            Self::Accepted { .. } => None,
            Self::Rejected(error) | Self::Unknown(error) => Some(error),
            Self::Retryable { error, .. } => Some(error),
        }
    }
}

/// 上游平台适配器。
#[async_trait]
pub trait ChannelAdapter: Send + Sync + 'static {
    /// 返回不含秘密的 adapter 元数据，供状态与测试观察构造结果。
    fn app_id(&self) -> Option<&str> {
        None
    }

    /// 订阅运行时事件；必须在 `init` 前可调用，并返回覆盖新会话的稳定流。
    /// 无连接平台默认不产生事件；有状态适配器应在构造时创建事件通道。
    fn events(&self) -> Option<broadcast::Receiver<ChannelEvent>> {
        None
    }

    /// 立即计算下一接收方的准入等待；不消耗额度，也不访问网络。
    async fn admission(&self, _target: &str) -> Option<Duration> {
        None
    }

    /// 建立上游认证与连接；默认无连接平台不需要初始化。
    async fn init(&self) -> Result<(), ChannelError> {
        Ok(())
    }

    /// 释放上游连接与资源；必须在排空预算内返回，重复调用安全。
    async fn shutdown(&self) -> Result<(), ChannelError> {
        Ok(())
    }

    /// 发送一条文本消息；payload 是网关解密后的 JSON 字节。
    async fn send(&self, target: &str, payload: &[u8]) -> SendOutcome;
}

/// 按配置构造适配器。
pub fn build_adapter(config: &ChannelConfig) -> Result<Arc<dyn ChannelAdapter>> {
    build_adapter_with_credential(config, None)
}

/// 使用调用方已验证的秘密静态构造 adapter；不读取环境变量或运行期记录。
pub fn build_adapter_with_credential(
    config: &ChannelConfig,
    app_secret: Option<&crate::credentials::SecretString>,
) -> Result<Arc<dyn ChannelAdapter>> {
    if config.adapter == "qq" {
        return build_qq_adapter(config, None, app_secret, None, 1, None);
    }
    match config.adapter.as_str() {
        "mock" => Ok(Arc::new(mock::MockAdapter::new(config.clone()))),
        "qq" => build_qq_adapter(config, None, app_secret, None, 1, None),
        other => bail!(
            "unknown channel adapter `{other}` for {}/{}",
            config.platform,
            config.account
        ),
    }
}

fn build_qq_adapter(
    config: &ChannelConfig,
    record_app_id: Option<&str>,
    app_secret: Option<&crate::credentials::SecretString>,
    state: Option<&AppState>,
    generation: u64,
    limiter: Option<Arc<crate::qq::RateLimiter>>,
) -> Result<Arc<dyn ChannelAdapter>> {
    use zeroize::Zeroizing;
    let secret = app_secret
        .map(|secret| Zeroizing::new(secret.expose_secret().to_owned()))
        .ok_or_else(|| anyhow::anyhow!("QQ channel requires a bound AppSecret"))?;
    // 运行期记录优先于静态配置；未提供 AppID 时保留兼容的静态来源。
    let mut config = config.clone();
    if let Some(app_id) = record_app_id.filter(|app_id| !app_id.is_empty()) {
        config.options.insert("app_id".to_owned(), app_id.into());
    }
    let mut adapter = match limiter {
        Some(limiter) => crate::qq::QqAdapter::with_shared_limiter(&config, secret, limiter)?,
        None => crate::qq::QqAdapter::new(&config, secret)?,
    };
    if let Some(state) = state {
        adapter = adapter.with_state(state.clone());
    }
    adapter = adapter.with_generation(generation);
    Ok(Arc::new(adapter))
}

fn build_adapter_for_generation(
    state: Option<&AppState>,
    generation: u64,
    config: &ChannelConfig,
    record_app_id: Option<&str>,
    app_secret: Option<&crate::credentials::SecretString>,
    limiter: Option<Arc<crate::qq::RateLimiter>>,
) -> Result<Arc<dyn ChannelAdapter>> {
    if config.adapter == "qq" {
        return build_qq_adapter(
            config,
            record_app_id,
            app_secret,
            state,
            generation,
            limiter,
        );
    }
    build_adapter_with_credential(config, app_secret)
}

async fn stop_supervisor(
    supervisor: Option<ChannelSupervisor>,
    key: &RouteKey,
    drain: Duration,
) -> Result<()> {
    let Some(supervisor) = supervisor else {
        return Ok(());
    };
    let ChannelSupervisor {
        adapter: supervisor_adapter,
        mut handle,
        ..
    } = supervisor;
    let stopped = tokio::time::timeout(drain, &mut handle).await;
    if stopped.is_err() {
        tracing::warn!(platform = %key.platform, account = %key.account, "route supervisor drain timed out");
        handle.abort();
        let _ = tokio::time::timeout(ABORT_WAIT, &mut handle).await;
    }
    if !handle.is_finished() {
        handle.abort();
    }
    // supervisor 正常退出会自行关闭；取消或超时后必须再次有界关闭，避免旧
    // adapter 的 detached 网络任务在换绑后继续运行。重复调用必须安全。
    close_adapter_with_timeout(&supervisor_adapter, key, ABORT_CLOSE_TIMEOUT).await;
    drop(supervisor_adapter);
    Ok(())
}

async fn stop_supervisors(routes: Vec<ManagedRoute>, drain: Duration) -> Result<()> {
    let mut supervisors = routes
        .into_iter()
        .filter_map(|mut route| route.supervisor.take())
        .collect::<Vec<_>>();
    let drained = tokio::time::timeout(
        drain,
        futures_util::future::join_all(
            supervisors
                .iter_mut()
                .map(|supervisor| &mut supervisor.handle),
        ),
    )
    .await;
    if drained.is_err() {
        tracing::warn!("channel drain timed out; remaining supervisors aborted");
        let mut pending = Vec::with_capacity(supervisors.len());
        for supervisor in &mut supervisors {
            if !supervisor.handle.is_finished() {
                supervisor.handle.abort();
                pending.push(&mut supervisor.handle);
            }
        }
        let _ = tokio::time::timeout(ABORT_WAIT, futures_util::future::join_all(pending)).await;
        let _ = tokio::time::timeout(
            ABORT_CLOSE_TIMEOUT,
            futures_util::future::join_all(supervisors.iter().map(|supervisor| {
                close_adapter_with_timeout(
                    &supervisor.adapter,
                    &supervisor.key,
                    ABORT_CLOSE_TIMEOUT,
                )
            })),
        )
        .await;
    }
    Ok(())
}

/// 启动配置中的全部通道；禁用通道只注册状态，不启动 worker。
///
/// 返回每个通道 supervisor，供停机时有界排空与超时取消。
pub async fn start_all(state: &AppState) -> Result<Vec<ChannelSupervisor>> {
    let init_timeout = Duration::from_millis(state.config.gateway.channel_init_timeout_ms);
    let mut routes = Vec::with_capacity(state.config.channels.len());
    let mut seen = std::collections::HashSet::new();

    // 先完成全部静态校验与构造，再启动任何 supervisor，避免后半段配置错误
    // 留下已启动通道和认证资源。
    for channel in &state.config.channels {
        if !valid_platform(&channel.platform) || !valid_account(&channel.account) {
            bail!(
                "invalid channel route {}/{}",
                channel.platform,
                channel.account
            );
        }

        // 即使通道被禁用也先校验 adapter 名称，避免配置错误被静默掩盖。
        let adapter = build_adapter(channel)
            .with_context(|| format!("build channel {}/{}", channel.platform, channel.account))?;
        let key = RouteKey::new(&channel.platform, &channel.account);
        if !seen.insert(key.clone()) {
            bail!("duplicate channel route {}/{}", key.platform, key.account);
        }
        routes.push((channel.clone(), adapter, key));
    }

    let mut supervisors = Vec::with_capacity(routes.len());
    for (channel, adapter, key) in routes {
        let now = now_ms();
        state.channel_admission.open(&key);

        if channel.enabled {
            let handle = ChannelHandle {
                generation: 1,
                platform: channel.platform.clone(),
                account: channel.account.clone(),
                display_name: channel.display_name.clone(),
                state: ChannelState::Connecting,
                tx: None,
                connected_at: 0,
                last_seen_at: 0,
                last_error: None,
                last_success_at: None,
            };
            let mut channels = state.channels.write().await;
            channels.insert(key.clone(), handle);
            drop(channels);
            state
                .channel_adapters
                .write()
                .await
                .insert(key.clone(), (1, adapter.clone()));
            supervisors.push(spawn_supervisor(state.clone(), adapter, key, init_timeout));
        } else {
            let handle = ChannelHandle {
                generation: 1,
                platform: channel.platform.clone(),
                account: channel.account.clone(),
                display_name: channel.display_name.clone(),
                state: ChannelState::Disabled,
                tx: None,
                connected_at: now,
                last_seen_at: now,
                last_error: None,
                last_success_at: None,
            };
            let mut channels = state.channels.write().await;
            channels.insert(key.clone(), handle);
        }
    }
    Ok(supervisors)
}

/// 监督一个通道：先初始化，再运行 worker；退出或 panic 后退避重建。
fn spawn_supervisor(
    state: AppState,
    adapter: Arc<dyn ChannelAdapter>,
    key: RouteKey,
    init_timeout: Duration,
) -> ChannelSupervisor {
    let generation = state
        .channels
        .try_read()
        .ok()
        .and_then(|channels| channels.get(&key).map(|handle| handle.generation))
        .unwrap_or(1);
    spawn_supervisor_for_generation(state, adapter, key, generation, init_timeout)
}

fn spawn_supervisor_for_generation(
    state: AppState,
    adapter: Arc<dyn ChannelAdapter>,
    key: RouteKey,
    generation: u64,
    init_timeout: Duration,
) -> ChannelSupervisor {
    let supervisor_adapter = Arc::clone(&adapter);
    let supervisor_key = key.clone();
    let handle = tokio::spawn(async move {
        let mut backoff = Duration::from_secs(1);
        let shutdown = state.shutdown_receiver();
        loop {
            match wait_supervisor_gate(&state, &key).await {
                SupervisorGate::Open => {}
                SupervisorGate::Drop => return,
                SupervisorGate::Shutdown => {
                    close_adapter(&adapter, &key).await;
                    return;
                }
            }
            // 先订阅再初始化，覆盖“init 刚成功就断线”的窗口；初始化失败时
            // 丢弃这次订阅，下次重试重新订阅，避免把旧会话事件带入新连接。
            let mut events = adapter.events();
            set_channel_state(&state, &key, generation, ChannelState::Connecting, None).await;
            let init_result = tokio::select! {
                biased;
                _ = wait_for_shutdown(shutdown.clone()) => {
                    close_adapter(&adapter, &key).await;
                    return;
                }
                result = AssertUnwindSafe(tokio::time::timeout(init_timeout, adapter.init()))
                    .catch_unwind() => result,
            };
            let init_error = match init_result {
                Ok(Ok(Ok(()))) => None,
                Ok(Ok(Err(error))) => Some(error),
                Ok(Err(_)) => Some(ChannelError::new(
                    ChannelErrorKind::Timeout,
                    "channel initialization timed out",
                )),
                Err(_) => Some(ChannelError::new(
                    ChannelErrorKind::Internal,
                    "channel initialization panicked",
                )),
            };
            if let Some(error) = init_error {
                let retryable = error.kind.is_retryable();
                let retry_delay = error
                    .retry_after
                    .unwrap_or(backoff)
                    .max(Duration::from_secs(1));
                tracing::warn!(
                    platform = %key.platform,
                    account = %key.account,
                    error = %error,
                    retryable,
                    "channel initialization failed"
                );
                close_adapter(&adapter, &key).await;
                if state.is_shutting_down() {
                    return;
                }
                if !retryable {
                    match wait_supervisor_gate(&state, &key).await {
                        SupervisorGate::Open => {
                            set_channel_state(
                                &state,
                                &key,
                                generation,
                                ChannelState::Error,
                                Some(error.kind),
                            )
                            .await;
                            return;
                        }
                        SupervisorGate::Drop | SupervisorGate::Shutdown => return,
                    }
                }
                set_channel_state(
                    &state,
                    &key,
                    generation,
                    ChannelState::Reconnecting,
                    Some(error.kind),
                )
                .await;
                tokio::select! {
                    _ = tokio::time::sleep(retry_delay) => {}
                    _ = wait_for_shutdown(state.shutdown_receiver()) => {
                        return;
                    }
                };
                backoff = (backoff * 2).min(Duration::from_secs(30));
                continue;
            }
            let (tx, rx) = mpsc::channel(256);
            let mut tx = Some(tx);
            enum PublishDecision {
                Online,
                Wait,
                Stop,
            }
            loop {
                let decision = {
                    let mut channels = state.channels.write().await;
                    let Some(handle) = channels.get_mut(&key) else {
                        drop(channels);
                        close_adapter(&adapter, &key).await;
                        return;
                    };
                    if handle.generation != generation {
                        drop(channels);
                        close_adapter(&adapter, &key).await;
                        return;
                    }
                    if state.is_shutting_down() {
                        handle.state = ChannelState::Draining;
                        drop(channels);
                        close_adapter(&adapter, &key).await;
                        return;
                    }
                    match state.channel_admission.policy(&key) {
                        QueuePolicy::Accept => {
                            handle.state = ChannelState::Online;
                            handle.tx = tx.take();
                            handle.connected_at = now_ms();
                            handle.last_seen_at = now_ms();
                            PublishDecision::Online
                        }
                        QueuePolicy::Drop => PublishDecision::Stop,
                        QueuePolicy::Hold | QueuePolicy::Drain => PublishDecision::Wait,
                    }
                };
                match decision {
                    PublishDecision::Online => break,
                    PublishDecision::Stop => {
                        close_adapter(&adapter, &key).await;
                        return;
                    }
                    PublishDecision::Wait => match wait_supervisor_gate(&state, &key).await {
                        SupervisorGate::Open => {}
                        SupervisorGate::Drop | SupervisorGate::Shutdown => {
                            close_adapter(&adapter, &key).await;
                            return;
                        }
                    },
                }
            }
            // worker 由 supervisor 拥有：supervisor 被取消时，守卫会同步 abort
            // worker，避免孤儿发送与后续 adapter.shutdown 并发执行。
            let mut worker = WorkerGuard(tokio::task::spawn(run_worker(
                state.clone(),
                adapter.clone(),
                key.clone(),
                generation,
                rx,
            )));
            enum StopReason {
                Shutdown,
                Worker(ChannelError),
                Disconnected(ChannelError),
            }
            let reason = 'session: loop {
                break tokio::select! {
                    biased;
                    _ = wait_for_shutdown(shutdown.clone()) => StopReason::Shutdown,
                    result = &mut worker.0 => {
                        let error = match result {
                            Ok(()) => ChannelError::new(
                                ChannelErrorKind::Internal,
                                "channel worker exited",
                            ),
                            Err(_) => ChannelError::new(
                                ChannelErrorKind::Internal,
                                "channel worker panicked",
                            ),
                        };
                        StopReason::Worker(error)
                    }
                    event = async {
                        match events.as_mut() {
                            Some(events) => events.recv().await,
                            None => std::future::pending().await,
                        }
                    } => {
                        let error = match event {
                            Ok(ChannelEvent::Disconnected(error)) => error,
                            Ok(ChannelEvent::Reconnecting(error)) => {
                                let mut channels = state.channels.write().await;
                                let Some(handle) = channels.get_mut(&key) else {
                                    continue 'session;
                                };
                                if handle.generation != generation {
                                    continue 'session;
                                }
                                if handle.state == ChannelState::Draining
                                    || state.channel_admission.policy(&key) != QueuePolicy::Accept
                                    || state.is_shutting_down()
                                {
                                    error
                                } else {
                                    handle.state = ChannelState::Reconnecting;
                                    handle.last_error = Some(error.kind);
                                    // 软重连保留发送端和 worker；调度器看到非 Online 会暂停新领取。
                                    continue 'session;
                                }
                            }
                            Ok(ChannelEvent::Reconnected) => {
                                let mut channels = state.channels.write().await;
                                if let Some(handle) = channels.get_mut(&key)
                                    && handle.generation == generation
                                    && handle.state != ChannelState::Draining
                                    && state.channel_admission.policy(&key) == QueuePolicy::Accept
                                    && !state.is_shutting_down()
                                {
                                    handle.state = ChannelState::Online;
                                    handle.connected_at = now_ms();
                                    handle.last_seen_at = now_ms();
                                    continue 'session;
                                }
                                drop(channels);
                                // Hold/Drain 中保留健康连接会让回滚无法判断其已断线；
                                // 走统一清理路径，回滚观察到关闭的发送端后正常重连。
                                ChannelError::new(
                                    ChannelErrorKind::Unavailable,
                                    "channel reconnected during a lifecycle hold",
                                )
                            }
                            Err(_) => ChannelError::new(
                                ChannelErrorKind::Internal,
                                "channel event stream closed",
                            ),
                        };
                        StopReason::Disconnected(error)
                    }
                };
            };
            match reason {
                StopReason::Shutdown => {
                    // shutdown_all 已丢弃发送端；排空后关闭，整体仍受其总预算约束。
                    let _ = (&mut worker.0).await;
                    close_adapter(&adapter, &key).await;
                    tracing::info!(
                        platform = %key.platform,
                        account = %key.account,
                        "channel stopped for shutdown"
                    );
                    return;
                }
                StopReason::Worker(error) => {
                    if state.channel_admission.policy(&key) == QueuePolicy::Drop {
                        close_adapter(&adapter, &key).await;
                        return;
                    }
                    tracing::error!(
                        platform = %key.platform,
                        account = %key.account,
                        error = %error,
                        "channel worker stopped"
                    );
                    set_channel_state(
                        &state,
                        &key,
                        generation,
                        ChannelState::Error,
                        Some(error.kind),
                    )
                    .await;
                    close_adapter(&adapter, &key).await;
                }
                StopReason::Disconnected(error) => {
                    if state.channel_admission.policy(&key) == QueuePolicy::Drop {
                        worker.0.abort();
                        let _ = (&mut worker.0).await;
                        close_adapter(&adapter, &key).await;
                        return;
                    }
                    tracing::warn!(
                        platform = %key.platform,
                        account = %key.account,
                        error = %error,
                        "channel disconnected"
                    );
                    let retryable = error.kind.is_retryable();
                    let held = matches!(
                        state.channel_admission.policy(&key),
                        QueuePolicy::Hold | QueuePolicy::Drain
                    );
                    let next = if retryable || held {
                        ChannelState::Reconnecting
                    } else {
                        ChannelState::Error
                    };
                    set_channel_state(&state, &key, generation, next, Some(error.kind)).await;
                    worker.0.abort();
                    let _ = (&mut worker.0).await;
                    close_adapter(&adapter, &key).await;
                    if !retryable {
                        match wait_supervisor_gate(&state, &key).await {
                            SupervisorGate::Open => {
                                set_channel_state(
                                    &state,
                                    &key,
                                    generation,
                                    ChannelState::Error,
                                    Some(error.kind),
                                )
                                .await;
                                return;
                            }
                            SupervisorGate::Drop | SupervisorGate::Shutdown => return,
                        }
                    }
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = wait_for_shutdown(state.shutdown_receiver()) => {
                    return;
                }
            }
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    });
    ChannelSupervisor {
        adapter: supervisor_adapter,
        key: supervisor_key,
        handle,
    }
}

enum SupervisorGate {
    Open,
    Drop,
    Shutdown,
}

/// Hold 期间保留已初始化的连接与 supervisor；回滚后继续真实重连，Drop 才退出。
async fn wait_supervisor_gate(state: &AppState, key: &RouteKey) -> SupervisorGate {
    let mut policy = state.channel_admission.subscribe(key);
    loop {
        if state.is_shutting_down() {
            return SupervisorGate::Shutdown;
        }
        match *policy.borrow_and_update() {
            QueuePolicy::Accept => return SupervisorGate::Open,
            QueuePolicy::Drop => return SupervisorGate::Drop,
            QueuePolicy::Hold | QueuePolicy::Drain => {}
        }
        tokio::select! {
            _ = wait_for_shutdown(state.shutdown_receiver()) => return SupervisorGate::Shutdown,
            _ = policy.changed() => {}
        }
    }
}

/// supervisor 取消时同步取消 worker，防止孤儿发送与关闭流程重叠。
struct WorkerGuard(JoinHandle<()>);

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// 关闭失败只记录脱敏类别，不延长停机流程。
async fn close_adapter(adapter: &Arc<dyn ChannelAdapter>, key: &RouteKey) {
    close_adapter_with_timeout(adapter, key, ADAPTER_SHUTDOWN_TIMEOUT).await;
}

async fn close_adapter_with_timeout(
    adapter: &Arc<dyn ChannelAdapter>,
    key: &RouteKey,
    timeout: Duration,
) {
    let result = AssertUnwindSafe(tokio::time::timeout(timeout, adapter.shutdown()))
        .catch_unwind()
        .await;
    let error = match result {
        Ok(Ok(Ok(()))) => None,
        Ok(Ok(Err(error))) => Some(error),
        Ok(Err(_)) => Some(ChannelError::new(
            ChannelErrorKind::Timeout,
            "channel shutdown timed out",
        )),
        Err(_) => Some(ChannelError::new(
            ChannelErrorKind::Internal,
            "channel shutdown panicked",
        )),
    };
    if let Some(error) = error {
        tracing::warn!(
            platform = %key.platform,
            account = %key.account,
            error = %error,
            "channel shutdown failed"
        );
    }
}

/// 更新通道状态并关闭不再可用的发送端。
async fn set_channel_state(
    state: &AppState,
    key: &RouteKey,
    generation: u64,
    next: ChannelState,
    last_error: Option<ChannelErrorKind>,
) {
    let mut channels = state.channels.write().await;
    let Some(handle) = channels.get_mut(key) else {
        return;
    };
    if handle.generation != generation || handle.state == ChannelState::Draining {
        return;
    }
    if next == ChannelState::Online && state.is_shutting_down() {
        drop(channels);
        state.channel_admission.stop(key, QueuePolicy::Drop);
        return;
    }
    {
        handle.state = next;
        if next != ChannelState::Online {
            handle.tx = None;
        }
        if last_error.is_some() {
            handle.last_error = last_error;
        }
    }
}

async fn run_worker(
    state: AppState,
    adapter: Arc<dyn ChannelAdapter>,
    key: RouteKey,
    generation: u64,
    mut rx: mpsc::Receiver<ChannelCommand>,
) {
    run_worker_with_receiver(state, adapter, key, generation, &mut rx).await;
}

async fn run_worker_with_receiver(
    state: AppState,
    adapter: Arc<dyn ChannelAdapter>,
    key: RouteKey,
    generation: u64,
    rx: &mut mpsc::Receiver<ChannelCommand>,
) {
    // 停机时发送端被丢弃：这里把队列完整排空，直到 recv 返回 None 才退出，
    // 不因关闭广播提前放弃，保证预算内的排队任务全部完成发送。
    loop {
        let command = match rx.recv().await {
            Some(command) => command,
            None => break,
        };
        let ChannelCommand::Send {
            generation: command_generation,
            job_id,
            client_token_id,
            dispatch_token,
            target,
            payload,
        } = command
        else {
            break;
        };
        if command_generation != generation {
            continue;
        }
        // 命令可能在串行队列里等到超过 TTL；发送前必须确认本次领取仍有效。
        let claim: Option<(i64, i64)> = match sqlx::query_as(
            "SELECT expires_at, attempts FROM outbound_jobs \
             WHERE id = ? AND state = 'DISPATCHED' AND dispatch_token = ?",
        )
        .bind(&job_id)
        .bind(&dispatch_token)
        .fetch_optional(&state.pool)
        .await
        {
            Ok(row) => row,
            Err(err) => {
                tracing::error!(job_id = %job_id, error = %err, "check claimed job failed");
                continue;
            }
        };
        let Some((expires_at, attempt)) = claim else {
            tracing::debug!(job_id = %job_id, "stale channel command ignored");
            continue;
        };
        if expires_at <= now_ms() {
            expire_claim(&state, &job_id, &client_token_id, &dispatch_token).await;
            continue;
        }

        // Hold 期间等待提交结果；Drop 表示本代次必须丢弃积压。
        if !state.channel_admission.wait_dispatchable(&key).await {
            return;
        }
        // 预留与停止门禁共用顺序：停止要么看到本次预留并等待，要么先关门
        // 使本次预留失败；DRAINING 后不可能再出现新的发送起点。
        if !state.channel_admission.reserve_send_start(&key) {
            continue;
        }
        let current = state.channels.read().await.get(&key).cloned();
        let stale = current.as_ref().is_none_or(|handle| {
            handle.generation != generation
                || !matches!(handle.state, ChannelState::Online | ChannelState::Draining)
        });
        if stale {
            state.channel_admission.release_send_start(&key);
            let reconnecting = current.as_ref().is_some_and(|handle| {
                handle.generation == generation && handle.state == ChannelState::Reconnecting
            });
            if reconnecting {
                // 软重连尚未开始发送：立即撤销领取并回队，不等待扫描器，也不消耗 attempt。
                if let Err(error) = crate::gateway::dispatch::restore_queued(
                    &state,
                    &job_id,
                    &client_token_id,
                    attempt,
                    &dispatch_token,
                    "channel reconnecting before dispatch",
                )
                .await
                {
                    tracing::error!(job_id = %job_id, error = %error, "restore reconnecting claim failed");
                }
            }
            continue;
        }

        // 发送前落“已交给上游”标记：进程在此之后死亡时结果未知，启动恢复按
        // FAILED 处理；标记前还在队列里的命令则确定未发送，可直接回队重试。
        // 标记失败时不发送，宁可回队重试也不冒重复投递风险。
        let send_started_at = now_ms();
        let started = sqlx::query(
            "UPDATE outbound_jobs SET send_started_at = ?, updated_at = ? \
             WHERE id = ? AND state = 'DISPATCHED' AND dispatch_token = ?",
        )
        .bind(send_started_at)
        .bind(send_started_at)
        .bind(&job_id)
        .bind(&dispatch_token)
        .execute(&state.pool)
        .await;
        let can_send = match started {
            Ok(result) if result.rows_affected() == 1 => true,
            Ok(_) => {
                tracing::debug!(job_id = %job_id, "claim moved on before send; command dropped");
                false
            }
            Err(err) => {
                tracing::error!(job_id = %job_id, error = %err, "mark send start failed; skip send");
                false
            }
        };
        state.channel_admission.release_send_start(&key);
        if !can_send {
            continue;
        }

        let send_timeout = Duration::from_millis(state.config.gateway.channel_send_timeout_ms);
        let result = tokio::time::timeout(send_timeout, adapter.send(&target, &payload)).await;
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(_) => {
                // 调用可能已到达上游；超时不能当作确定未发送而自动重发。
                SendOutcome::Unknown(ChannelError::new(
                    ChannelErrorKind::Timeout,
                    "channel send timed out; result is unknown",
                ))
            }
        };
        let now = now_ms();
        {
            let mut channels = state.channels.write().await;
            if let Some(handle) = channels.get_mut(&key)
                && handle.generation == generation
                && handle.state != ChannelState::Draining
            {
                handle.last_seen_at = now;
                if let Some(error) = outcome.error() {
                    handle.last_error = Some(error.kind);
                }
            }
        }

        let completion = match &outcome {
            SendOutcome::Accepted {
                upstream_message_id,
                trace_id,
            } => {
                tracing::info!(
                    job_id = %job_id,
                    upstream_message_id = ?upstream_message_id,
                    trace_id = ?trace_id,
                    "channel accepted message"
                );
                {
                    let mut channels = state.channels.write().await;
                    if let Some(handle) = channels.get_mut(&key)
                        && handle.generation == generation
                        && handle.state != ChannelState::Draining
                    {
                        handle.last_success_at = Some(now);
                        handle.last_error = None;
                    }
                }
                crate::gateway::dispatch::finish_claimed_job(
                    &state,
                    &job_id,
                    &client_token_id,
                    &dispatch_token,
                    "SENT",
                    None,
                )
                .await
            }
            SendOutcome::Rejected(error) => {
                tracing::warn!(job_id = %job_id, error = %error, "channel rejected message");
                crate::gateway::dispatch::finish_claimed_job(
                    &state,
                    &job_id,
                    &client_token_id,
                    &dispatch_token,
                    "FAILED",
                    Some(&error.to_string()),
                )
                .await
            }
            SendOutcome::Retryable { error, retry_after } => {
                tracing::warn!(job_id = %job_id, error = %error, "channel send retryable");
                crate::gateway::dispatch::retry_claimed_job(
                    &state,
                    &job_id,
                    &client_token_id,
                    attempt,
                    &dispatch_token,
                    &error.to_string(),
                    *retry_after,
                )
                .await
            }
            SendOutcome::Unknown(error) => {
                tracing::warn!(job_id = %job_id, error = %error, "channel send result unknown");
                let detail =
                    format!("{error}; resend with the same idempotency key to confirm or retry");
                crate::gateway::dispatch::finish_claimed_job(
                    &state,
                    &job_id,
                    &client_token_id,
                    &dispatch_token,
                    "FAILED",
                    Some(&detail),
                )
                .await
            }
        };
        if let Err(err) = completion {
            tracing::error!(job_id = %job_id, error = %err, "update channel result failed");
        }
    }
}

/// 进程停机：停发新命令、排空队列，并等待各通道完成在途发送。
///
/// 等待有上界；超时后放弃，未回执的任务在下一次启动时被标记 FAILED，
/// 由客户端用幂等键重发，避免一次卡死的上游把停机拖过 systemd 限时。
/// 进程停机：停发新命令、排空队列，并等待各通道完成在途发送。
///
/// worker 会把队列处理到空再退出；本函数只提供预算上界。超时后放弃等待，
/// 已交给上游的任务在下次启动按结果未知标 FAILED，未发送的直接回队重试。
pub async fn shutdown_all(
    state: &AppState,
    mut supervisors: Vec<ChannelSupervisor>,
    drain: Duration,
) {
    state.begin_shutdown();
    let keys = state
        .channels
        .read()
        .await
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    for key in keys {
        state.channel_admission.stop(&key, QueuePolicy::Drain);
    }
    state.channel_admission.wait_all().await;
    {
        let mut channels = state.channels.write().await;
        for handle in channels.values_mut() {
            handle.state = ChannelState::Draining;
            handle.tx = None;
        }
    }
    let drained = tokio::time::timeout(
        drain,
        futures_util::future::join_all(
            supervisors
                .iter_mut()
                .map(|supervisor| &mut supervisor.handle),
        ),
    )
    .await;
    if drained.is_err() {
        tracing::warn!("channel drain timed out; remaining sends are abandoned");
        // 已完成的 JoinHandle 不能再次轮询，否则 Tokio 会 panic；只取消并等待
        // 仍然运行的任务，避免混合快慢通道时中断后续关闭流程。
        let mut pending = Vec::with_capacity(supervisors.len());
        for supervisor in &mut supervisors {
            if !supervisor.handle.is_finished() {
                supervisor.handle.abort();
                pending.push(&mut supervisor.handle);
            }
        }
        let _ = tokio::time::timeout(ABORT_WAIT, futures_util::future::join_all(pending)).await;
        // 取消不会运行 supervisor 的正常关闭分支；在这里并发补调用，且有总超时。
        let _ = tokio::time::timeout(
            ABORT_CLOSE_TIMEOUT,
            futures_util::future::join_all(supervisors.iter().map(|supervisor| {
                close_adapter_with_timeout(
                    &supervisor.adapter,
                    &supervisor.key,
                    ABORT_CLOSE_TIMEOUT,
                )
            })),
        )
        .await;
    }
}

/// worker 取出命令时任务已过 TTL：原地过期并广播，绝不调用上游。
async fn expire_claim(state: &AppState, job_id: &str, client_token_id: &str, dispatch_token: &str) {
    let now = now_ms();
    let result = sqlx::query(
        "UPDATE outbound_jobs SET state = 'EXPIRED', updated_at = ?, last_error = ?, \
         payload_nonce = ?, payload_ciphertext = ?, dispatch_token = '', send_started_at = 0 \
         WHERE id = ? AND state = 'DISPATCHED' AND dispatch_token = ? AND expires_at <= ?",
    )
    .bind(now)
    .bind("expired before send")
    .bind(Vec::<u8>::new())
    .bind(Vec::<u8>::new())
    .bind(job_id)
    .bind(dispatch_token)
    .bind(now)
    .execute(&state.pool)
    .await;
    match result {
        Ok(result) if result.rows_affected() == 1 => {
            let _ = state.events.send(GatewayEvent::JobUpdated {
                client_token_id: client_token_id.to_owned(),
                job_id: job_id.to_owned(),
                state: "EXPIRED".to_owned(),
                error: Some("expired before send".to_owned()),
            });
        }
        Ok(_) => tracing::debug!(job_id = %job_id, "expired claim already moved on"),
        Err(err) => tracing::error!(job_id = %job_id, error = %err, "expire claimed job failed"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::VecDeque,
        sync::{
            Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    use sqlx::{SqlitePool, sqlite::SqlitePoolOptions};
    use tokio::sync::Notify;

    use crate::{config::Config, crypto::Crypto};

    async fn seed_claimed_job(pool: &SqlitePool, job_id: &str, dispatch_token: &str) {
        let now = now_ms();
        sqlx::query(
            "INSERT INTO outbound_jobs \
             (id, client_token_id, platform, account, idempotency_key, target, \
              payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
              created_at, updated_at, expires_at, dispatch_token) \
             VALUES (?, 'token-1', 'mock', 'test', ?, 'chat', x'', x'', 'DISPATCHED', 1, 0, 0, 0, ?, ?)",
        )
        .bind(job_id)
        .bind(job_id)
        .bind(now + 60_000)
        .bind(dispatch_token)
        .execute(pool)
        .await
        .expect("seed claimed job");
    }

    async fn test_state() -> AppState {
        test_state_with(|_| {}).await
    }

    async fn test_state_with(configure: impl FnOnce(&mut Config)) -> AppState {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("connect");
        sqlx::migrate!().run(&pool).await.expect("migrate");
        let mut config = Config::default();
        config.channels.clear();
        configure(&mut config);
        AppState::new(config, pool, Crypto::from_key([7u8; 32]))
    }

    struct TestDirectory(std::path::PathBuf);

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    struct QrTestServer {
        server: Option<JoinHandle<()>>,
        create_url: String,
        poll_url: String,
        poll_arrivals: Arc<AtomicUsize>,
        expire_polls: Arc<AtomicBool>,
    }

    impl QrTestServer {
        async fn start() -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind QR test server");
            let address = listener.local_addr().expect("QR test address");
            let poll_arrivals = Arc::new(AtomicUsize::new(0));
            let poll_counter = Arc::clone(&poll_arrivals);
            let expire_polls = Arc::new(AtomicBool::new(false));
            let expire = Arc::clone(&expire_polls);
            let app = axum::Router::new()
                .route(
                    "/create",
                    axum::routing::post(|| async {
                        axum::Json(serde_json::json!({
                            "retcode": 0,
                            "data": {"task_id": "FAKE_QR_TASK_NOT_REAL"}
                        }))
                    }),
                )
                .route(
                    "/poll",
                    axum::routing::post(move || {
                        let poll_counter = Arc::clone(&poll_counter);
                        let expire = Arc::clone(&expire);
                        async move {
                            poll_counter.fetch_add(1, Ordering::SeqCst);
                            if expire.load(Ordering::SeqCst) {
                                return axum::Json(serde_json::json!({
                                    "retcode": 0,
                                    "data": {"status": 3}
                                }));
                            }
                            axum::Json(serde_json::json!({
                                "retcode": 0,
                                "data": {"status": 0}
                            }))
                        }
                    }),
                );
            let server = tokio::spawn(async move {
                if let Err(error) = axum::serve(listener, app).await {
                    panic!("QR test server failed: {error}");
                }
            });
            Self {
                server: Some(server),
                create_url: format!("http://{address}/create"),
                poll_url: format!("http://{address}/poll"),
                poll_arrivals,
                expire_polls,
            }
        }

        fn expire_polls(&self) {
            self.expire_polls.store(true, Ordering::SeqCst);
        }

        fn poll_arrivals(&self) -> usize {
            self.poll_arrivals.load(Ordering::SeqCst)
        }

        async fn shutdown(mut self) {
            if let Some(server) = self.server.take() {
                server.abort();
                let _ = server.await;
            }
        }
    }

    impl Drop for QrTestServer {
        fn drop(&mut self) {
            if let Some(server) = &self.server {
                server.abort();
            }
        }
    }

    async fn file_state(channel: ChannelConfig) -> (AppState, TestDirectory) {
        file_state_with_channels(vec![channel]).await
    }

    async fn file_state_with_channels(channels: Vec<ChannelConfig>) -> (AppState, TestDirectory) {
        use crate::credentials::{CredentialSource, CredentialStore};

        let directory = TestDirectory(
            std::env::temp_dir().join(format!("im-gateway-channel-{}", uuid::Uuid::now_v7())),
        );
        std::fs::create_dir(&directory.0).expect("create test directory");
        let db_path = directory.0.join("gateway.db");
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite://{}?mode=rwc", db_path.display()))
            .await
            .expect("connect file sqlite");
        sqlx::migrate!().run(&pool).await.expect("migrate");
        let db_uuid = crate::bootstrap::db_identity(&pool)
            .await
            .expect("database identity");
        let config = Config {
            channels,
            ..Config::default()
        };
        let state = AppState::new(config, pool, Crypto::from_key([7u8; 32]));
        state.channel_manager.attach_store(Some(
            CredentialStore::new(&db_path, &db_uuid).expect("credential store"),
        ));
        let _ = CredentialSource::WebUiManual;
        (state, directory)
    }

    fn route_record(revision: u64, disabled: bool) -> crate::credentials::CredentialRecord {
        crate::credentials::CredentialRecord {
            app_id: None,
            secret: None,
            disabled,
            revision,
            source: crate::credentials::CredentialSource::WebUiManual,
            updated_at_ms: now_ms(),
        }
    }

    async fn register_channel(state: &AppState, key: &RouteKey, channel_state: ChannelState) {
        state.channels.write().await.insert(
            key.clone(),
            ChannelHandle {
                generation: 1,
                platform: key.platform.clone(),
                account: key.account.clone(),
                display_name: "test".to_owned(),
                state: channel_state,
                tx: None,
                connected_at: 0,
                last_seen_at: 0,
                last_error: None,
                last_success_at: None,
            },
        );
    }

    struct ScriptedAdapter {
        events: Mutex<Option<broadcast::Sender<ChannelEvent>>>,
        init_results: Mutex<VecDeque<Result<(), ChannelError>>>,
        send_results: Mutex<VecDeque<SendOutcome>>,
        init_calls: AtomicUsize,
        send_calls: AtomicUsize,
        shutdown_calls: AtomicUsize,
        disconnect_during_init: std::sync::atomic::AtomicBool,
    }

    impl ScriptedAdapter {
        fn new(
            init_results: Vec<Result<(), ChannelError>>,
            send_results: Vec<SendOutcome>,
        ) -> Self {
            Self {
                events: Mutex::new(None),
                init_results: Mutex::new(init_results.into()),
                send_results: Mutex::new(send_results.into()),
                init_calls: AtomicUsize::new(0),
                send_calls: AtomicUsize::new(0),
                shutdown_calls: AtomicUsize::new(0),
                disconnect_during_init: std::sync::atomic::AtomicBool::new(false),
            }
        }

        /// 返回事件发送端；测试发送前 supervisor 已经订阅。
        fn event_sender(&self) -> broadcast::Sender<ChannelEvent> {
            self.events
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get_or_insert_with(|| broadcast::channel(8).0)
                .clone()
        }
    }

    #[async_trait]
    impl ChannelAdapter for ScriptedAdapter {
        fn events(&self) -> Option<broadcast::Receiver<ChannelEvent>> {
            Some(
                self.events
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .get_or_insert_with(|| broadcast::channel(8).0)
                    .subscribe(),
            )
        }

        async fn init(&self) -> Result<(), ChannelError> {
            self.init_calls.fetch_add(1, Ordering::SeqCst);
            if self.disconnect_during_init.swap(false, Ordering::SeqCst) {
                let _ = self
                    .event_sender()
                    .send(ChannelEvent::Disconnected(ChannelError::new(
                        ChannelErrorKind::Unavailable,
                        "lost during init",
                    )));
            }
            self.init_results
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .pop_front()
                .unwrap_or(Ok(()))
        }

        async fn shutdown(&self) -> Result<(), ChannelError> {
            self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn send(&self, _target: &str, _payload: &[u8]) -> SendOutcome {
            self.send_calls.fetch_add(1, Ordering::SeqCst);
            self.send_results
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .pop_front()
                .unwrap_or_else(SendOutcome::accepted)
        }
    }

    struct BlockingInitAdapter {
        started: Notify,
        init_calls: AtomicUsize,
        shutdown_calls: AtomicUsize,
    }

    #[async_trait]
    impl ChannelAdapter for BlockingInitAdapter {
        async fn init(&self) -> Result<(), ChannelError> {
            self.init_calls.fetch_add(1, Ordering::SeqCst);
            self.started.notify_one();
            std::future::pending::<()>().await;
            Ok(())
        }

        async fn shutdown(&self) -> Result<(), ChannelError> {
            self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn send(&self, _target: &str, _payload: &[u8]) -> SendOutcome {
            SendOutcome::accepted()
        }
    }

    struct BlockingSendAdapter {
        started: Notify,
        calls: AtomicUsize,
        shutdown_calls: AtomicUsize,
    }

    struct BlockingShutdownAdapter {
        shutdown_calls: AtomicUsize,
    }

    #[async_trait]
    impl ChannelAdapter for BlockingShutdownAdapter {
        async fn send(&self, _target: &str, _payload: &[u8]) -> SendOutcome {
            SendOutcome::accepted()
        }

        async fn shutdown(&self) -> Result<(), ChannelError> {
            self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<()>().await;
            Ok(())
        }
    }

    #[async_trait]
    impl ChannelAdapter for BlockingSendAdapter {
        async fn shutdown(&self) -> Result<(), ChannelError> {
            self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn send(&self, _target: &str, _payload: &[u8]) -> SendOutcome {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.started.notify_one();
            std::future::pending::<()>().await;
            SendOutcome::accepted()
        }
    }

    struct ControlledAdapter {
        calls: AtomicUsize,
        first_started: Notify,
        release_first: Notify,
    }

    struct SoftReconnectQueueAdapter {
        events: Mutex<Option<broadcast::Sender<ChannelEvent>>>,
        first_started: Notify,
        release_first: Notify,
        calls: AtomicUsize,
        shutdown_calls: AtomicUsize,
    }

    #[async_trait]
    impl ChannelAdapter for SoftReconnectQueueAdapter {
        fn events(&self) -> Option<broadcast::Receiver<ChannelEvent>> {
            Some(
                self.events
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .get_or_insert_with(|| broadcast::channel(8).0)
                    .subscribe(),
            )
        }

        async fn init(&self) -> Result<(), ChannelError> {
            Ok(())
        }

        async fn shutdown(&self) -> Result<(), ChannelError> {
            self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn send(&self, _target: &str, _payload: &[u8]) -> SendOutcome {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first_started.notify_one();
                self.release_first.notified().await;
            }
            SendOutcome::accepted()
        }
    }

    impl SoftReconnectQueueAdapter {
        fn new() -> Self {
            Self {
                events: Mutex::new(None),
                first_started: Notify::new(),
                release_first: Notify::new(),
                calls: AtomicUsize::new(0),
                shutdown_calls: AtomicUsize::new(0),
            }
        }

        fn event_sender(&self) -> broadcast::Sender<ChannelEvent> {
            self.events
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get_or_insert_with(|| broadcast::channel(8).0)
                .clone()
        }
    }

    #[async_trait]
    impl ChannelAdapter for ControlledAdapter {
        async fn send(&self, _target: &str, _payload: &[u8]) -> SendOutcome {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                self.first_started.notify_one();
                self.release_first.notified().await;
                return SendOutcome::Rejected(ChannelError::new(
                    ChannelErrorKind::Rejected,
                    "old failure",
                ));
            }
            SendOutcome::accepted()
        }
    }

    struct NoopAdapter {
        calls: AtomicUsize,
    }

    struct HoldRaceAdapter {
        events: Mutex<Option<broadcast::Sender<ChannelEvent>>>,
        init_started: Notify,
        release_init: Notify,
        init_results: Mutex<VecDeque<Result<(), ChannelError>>>,
        init_calls: AtomicUsize,
        send_calls: AtomicUsize,
        shutdown_calls: AtomicUsize,
    }

    #[async_trait]
    impl ChannelAdapter for HoldRaceAdapter {
        fn events(&self) -> Option<broadcast::Receiver<ChannelEvent>> {
            Some(
                self.events
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .get_or_insert_with(|| broadcast::channel(8).0)
                    .subscribe(),
            )
        }

        async fn init(&self) -> Result<(), ChannelError> {
            self.init_calls.fetch_add(1, Ordering::SeqCst);
            self.init_started.notify_one();
            self.release_init.notified().await;
            self.init_results
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .pop_front()
                .unwrap_or(Ok(()))
        }

        async fn shutdown(&self) -> Result<(), ChannelError> {
            self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn send(&self, _target: &str, _payload: &[u8]) -> SendOutcome {
            self.send_calls.fetch_add(1, Ordering::SeqCst);
            SendOutcome::accepted()
        }
    }

    impl HoldRaceAdapter {
        fn new(init_results: Vec<Result<(), ChannelError>>) -> Self {
            Self {
                events: Mutex::new(None),
                init_started: Notify::new(),
                release_init: Notify::new(),
                init_results: Mutex::new(init_results.into()),
                init_calls: AtomicUsize::new(0),
                send_calls: AtomicUsize::new(0),
                shutdown_calls: AtomicUsize::new(0),
            }
        }

        fn event_sender(&self) -> broadcast::Sender<ChannelEvent> {
            self.events
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get_or_insert_with(|| broadcast::channel(8).0)
                .clone()
        }
    }

    #[async_trait]
    impl ChannelAdapter for NoopAdapter {
        async fn send(&self, _target: &str, _payload: &[u8]) -> SendOutcome {
            self.calls.fetch_add(1, Ordering::SeqCst);
            SendOutcome::accepted()
        }
    }

    #[test]
    fn unknown_adapter_is_rejected() {
        let config = ChannelConfig {
            adapter: "not-installed".to_owned(),
            ..ChannelConfig::default()
        };
        assert!(build_adapter(&config).is_err());
    }

    #[test]
    fn every_known_adapter_builds() {
        // 名单与 build_adapter 的实现保持一致，避免 check 放过、server 才失败。
        for name in crate::config::KNOWN_ADAPTERS {
            let config = ChannelConfig {
                adapter: (*name).to_owned(),
                ..ChannelConfig::default()
            };
            if *name == "qq" {
                assert!(matches!(
                    build_adapter(&config),
                    Err(err) if err.to_string().contains("bound AppSecret")
                ));
            } else {
                build_adapter(&config).expect("known adapter must build");
            }
        }
    }

    fn qq_test_config() -> ChannelConfig {
        let mut config = ChannelConfig {
            platform: "qq".to_owned(),
            account: "qq-test".to_owned(),
            adapter: "qq".to_owned(),
            ..ChannelConfig::default()
        };
        config
            .options
            .insert("api_base".to_owned(), "http://127.0.0.1:1".into());
        config
            .options
            .insert("gateway_url".to_owned(), "ws://127.0.0.1:1".into());
        config
    }

    fn qq_test_record(app_id: Option<&str>) -> crate::credentials::CredentialRecord {
        crate::credentials::CredentialRecord {
            app_id: app_id.map(str::to_owned),
            secret: Some(crate::credentials::SecretString::new(
                "FAKE_QQ_APP_SECRET_NOT_REAL_0001".to_owned(),
            )),
            disabled: false,
            revision: 1,
            source: crate::credentials::CredentialSource::WebUiManual,
            updated_at_ms: now_ms(),
        }
    }

    #[test]
    fn qq_builder_prefers_runtime_app_id_and_preserves_static_fallback() {
        let mut config = qq_test_config();
        config
            .options
            .insert("app_id".to_owned(), "STATIC_APP_ID".into());
        let secret = qq_test_record(None).secret;
        for (runtime_app_id, expected) in [
            (Some("RUNTIME_APP_ID"), "RUNTIME_APP_ID"),
            (None, "STATIC_APP_ID"),
        ] {
            let adapter = build_adapter_for_generation(
                None,
                2,
                &config,
                runtime_app_id,
                secret.as_ref(),
                None,
            )
            .expect("build QQ adapter");
            assert_eq!(adapter.app_id(), Some(expected));
            assert_eq!(
                config.qq_options().unwrap().app_id.as_deref(),
                Some("STATIC_APP_ID")
            );
        }
    }

    #[tokio::test]
    async fn manager_qq_start_uses_runtime_app_id_without_static_override() -> Result<()> {
        let key = RouteKey::new("qq", "qq-test");
        let config = qq_test_config();
        let (state, _directory) = file_state(config).await;
        let record = qq_test_record(Some("RUNTIME_APP_ID"));
        state
            .channel_manager
            .credential_store()
            .unwrap()
            .prepare_write(&key, 0, &record)?
            .commit()?;

        state.channel_manager.start_all(&state).await?;
        let (_, adapter) = state
            .channel_adapters
            .read()
            .await
            .get(&key)
            .cloned()
            .expect("QQ adapter registered");
        assert_eq!(adapter.app_id(), Some("RUNTIME_APP_ID"));

        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn manager_qq_replace_and_recover_use_runtime_app_id() -> Result<()> {
        let key = RouteKey::new("qq", "qq-test");
        let (state, _directory) = file_state(qq_test_config()).await;
        state.channel_manager.start_all(&state).await?;

        let record = qq_test_record(Some("RUNTIME_APP_ID"));
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let generation = state
            .channel_manager
            .replace_route(
                &state,
                &key,
                &qq_test_config(),
                &record,
                prepared,
                async || Ok(()),
            )
            .await
            .expect("replace QQ route");
        let adapter = state
            .channel_adapters
            .read()
            .await
            .get(&key)
            .cloned()
            .expect("QQ adapter registered");
        assert_eq!(adapter.0, generation);
        assert_eq!(adapter.1.app_id(), Some("RUNTIME_APP_ID"));

        state.channels.write().await.get_mut(&key).unwrap().state = ChannelState::Error;
        let recovered = state.channel_manager.recover_route(&state, &key).await?;
        assert_eq!(recovered, generation + 1);
        let adapter = state
            .channel_adapters
            .read()
            .await
            .get(&key)
            .cloned()
            .expect("QQ adapter registered after recovery");
        assert_eq!(adapter.0, recovered);
        assert_eq!(adapter.1.app_id(), Some("RUNTIME_APP_ID"));

        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mixed_mock_and_bound_qq_start_and_restart_ignore_qq_store() -> Result<()> {
        let mock_key = RouteKey::new("mock", "test");
        let qq_key = RouteKey::new("qq", "qq-test");
        let (state, directory) = file_state_with_channels(vec![
            qq_test_config(),
            ChannelConfig {
                account: "test".to_owned(),
                ..ChannelConfig::default()
            },
        ])
        .await;
        let record = qq_test_record(Some("RUNTIME_APP_ID"));
        state
            .channel_manager
            .credential_store()
            .unwrap()
            .prepare_write(&qq_key, 0, &record)?
            .commit()?;

        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &mock_key, ChannelState::Online).await;
        assert_eq!(
            state
                .channel_adapters
                .read()
                .await
                .get(&qq_key)
                .expect("QQ adapter")
                .1
                .app_id(),
            Some("RUNTIME_APP_ID")
        );
        assert!(
            state
                .channel_manager
                .load_route_record(&state, &mock_key)?
                .is_none(),
            "mock must not load the QQ credential record"
        );
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;

        // 用相同文件数据库与绑定记录重建 manager，覆盖进程重启的读取路径。
        let db_path = directory.0.join("gateway.db");
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite://{}?mode=rwc", db_path.display()))
            .await?;
        let db_uuid = crate::bootstrap::db_identity(&pool).await?;
        let config = Config {
            channels: vec![
                qq_test_config(),
                ChannelConfig {
                    account: "test".to_owned(),
                    ..ChannelConfig::default()
                },
            ],
            ..Config::default()
        };
        let restarted = AppState::new(config, pool, Crypto::from_key([7u8; 32]));
        restarted
            .channel_manager
            .attach_store(Some(crate::credentials::CredentialStore::new(
                &db_path, &db_uuid,
            )?));
        restarted.channel_manager.start_all(&restarted).await?;
        wait_channel_state(&restarted, &mock_key, ChannelState::Online).await;
        assert_eq!(
            restarted
                .channel_adapters
                .read()
                .await
                .get(&qq_key)
                .expect("restarted QQ adapter")
                .1
                .app_id(),
            Some("RUNTIME_APP_ID")
        );
        assert!(
            restarted
                .channel_manager
                .load_route_record(&restarted, &mock_key)?
                .is_none()
        );
        restarted
            .channel_manager
            .shutdown_all(&restarted, Duration::from_secs(2))
            .await;
        restarted.pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn start_all_validates_every_channel_before_starting_any() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("connect");
        sqlx::migrate!().run(&pool).await.expect("migrate");
        let mut config = Config::default();
        config.channels.push(ChannelConfig {
            account: "broken".to_owned(),
            adapter: "not-installed".to_owned(),
            ..ChannelConfig::default()
        });
        let state = AppState::new(config, pool, Crypto::from_key([7u8; 32]));

        assert!(start_all(&state).await.is_err());
        assert!(state.channels.read().await.is_empty());
    }

    struct PanicOnceAdapter {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl ChannelAdapter for PanicOnceAdapter {
        async fn send(&self, _target: &str, _payload: &[u8]) -> SendOutcome {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                panic!("test adapter panic");
            }
            SendOutcome::accepted()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn supervisor_restarts_a_panicking_worker() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("connect");
        sqlx::migrate!().run(&pool).await.expect("migrate");
        let mut config = Config::default();
        config.channels.clear();
        let state = AppState::new(config, pool, Crypto::from_key([7u8; 32]));

        let key = RouteKey::new("mock", "test");
        state.channels.write().await.insert(
            key.clone(),
            ChannelHandle {
                generation: 1,
                platform: key.platform.clone(),
                account: key.account.clone(),
                display_name: "test".to_owned(),
                state: ChannelState::Connecting,
                tx: None,
                connected_at: 0,
                last_seen_at: 0,
                last_error: None,
                last_success_at: None,
            },
        );

        let adapter = Arc::new(PanicOnceAdapter {
            calls: AtomicUsize::new(0),
        });
        seed_claimed_job(&state.pool, "job-1", "token-1").await;
        spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_millis(state.config.gateway.channel_init_timeout_ms),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;

        let first_tx = state
            .channels
            .read()
            .await
            .get(&key)
            .and_then(|handle| handle.tx.clone())
            .expect("initial sender");
        first_tx
            .send(ChannelCommand::Send {
                generation: 1,
                job_id: "job-1".to_owned(),
                client_token_id: "token-1".to_owned(),
                dispatch_token: "token-1".to_owned(),
                target: "chat".to_owned(),
                payload: b"{}".to_vec(),
            })
            .await
            .expect("send first");

        wait_channel_state(&state, &key, ChannelState::Error).await;
        wait_channel_state(&state, &key, ChannelState::Online).await;

        let second_tx = state
            .channels
            .read()
            .await
            .get(&key)
            .and_then(|handle| handle.tx.clone())
            .expect("restarted sender");
        seed_claimed_job(&state.pool, "job-2", "token-2").await;
        second_tx
            .send(ChannelCommand::Send {
                generation: 1,
                job_id: "job-2".to_owned(),
                client_token_id: "token-1".to_owned(),
                dispatch_token: "token-2".to_owned(),
                target: "chat".to_owned(),
                payload: b"{}".to_vec(),
            })
            .await
            .expect("send second");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while adapter.calls.load(Ordering::SeqCst) < 2 {
            assert!(
                tokio::time::Instant::now() <= deadline,
                "restarted worker did not receive the second command"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stale_receipt_does_not_overwrite_a_new_claim() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        seed_claimed_job(&state.pool, "job-1", "old-token").await;
        let (tx, rx) = mpsc::channel(8);
        register_channel(&state, &key, ChannelState::Online).await;
        let adapter = Arc::new(ControlledAdapter {
            calls: AtomicUsize::new(0),
            first_started: Notify::new(),
            release_first: Notify::new(),
        });
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, 1, rx));

        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-1".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "old-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"old".to_vec(),
        })
        .await
        .expect("send old command");
        tokio::time::timeout(Duration::from_secs(2), adapter.first_started.notified())
            .await
            .expect("old send did not start");

        // 模拟任务被重开并由 dispatcher 重新领取：token 变了，attempts 仍是 1。
        sqlx::query(
            "UPDATE outbound_jobs SET dispatch_token = 'new-token', state = 'DISPATCHED', \
             attempts = 1, payload_nonce = x'', payload_ciphertext = x'', expires_at = ? \
             WHERE id = 'job-1'",
        )
        .bind(now_ms() + 60_000)
        .execute(&state.pool)
        .await
        .expect("reopen job");
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-1".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "new-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"new".to_vec(),
        })
        .await
        .expect("send new command");

        adapter.release_first.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            while adapter.calls.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("new claim was not sent");
        wait_for_job_state(&state.pool, "job-1", "SENT").await;

        let (nonce_len, ciphertext_len, dispatch_token): (i64, i64, String) = sqlx::query_as(
            "SELECT length(payload_nonce), length(payload_ciphertext), dispatch_token \
             FROM outbound_jobs WHERE id = 'job-1'",
        )
        .fetch_one(&state.pool)
        .await
        .expect("read job");
        assert_eq!((nonce_len, ciphertext_len), (0, 0));
        assert_eq!(dispatch_token, "");
        worker.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn expired_claim_is_not_sent() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        seed_claimed_job(&state.pool, "job-1", "token-1").await;
        sqlx::query("UPDATE outbound_jobs SET expires_at = ? WHERE id = 'job-1'")
            .bind(now_ms() - 1)
            .execute(&state.pool)
            .await
            .expect("expire job");
        let (tx, rx) = mpsc::channel(8);
        let adapter = Arc::new(NoopAdapter {
            calls: AtomicUsize::new(0),
        });
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, 1, rx));

        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-1".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "token-1".to_owned(),
            target: "chat".to_owned(),
            payload: b"expired".to_vec(),
        })
        .await
        .expect("send command");
        wait_for_job_state(&state.pool, "job-1", "EXPIRED").await;
        assert_eq!(adapter.calls.load(Ordering::SeqCst), 0);
        let (nonce_len, ciphertext_len): (i64, i64) = sqlx::query_as(
            "SELECT length(payload_nonce), length(payload_ciphertext) \
             FROM outbound_jobs WHERE id = 'job-1'",
        )
        .fetch_one(&state.pool)
        .await
        .expect("read job");
        assert_eq!((nonce_len, ciphertext_len), (0, 0));
        worker.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_drains_the_in_flight_send() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        seed_claimed_job(&state.pool, "job-1", "token-1").await;
        let adapter = Arc::new(ControlledAdapter {
            calls: AtomicUsize::new(0),
            first_started: Notify::new(),
            release_first: Notify::new(),
        });
        state.channels.write().await.insert(
            key.clone(),
            ChannelHandle {
                generation: 1,
                platform: key.platform.clone(),
                account: key.account.clone(),
                display_name: "test".to_owned(),
                state: ChannelState::Connecting,
                tx: None,
                connected_at: 0,
                last_seen_at: 0,
                last_error: None,
                last_success_at: None,
            },
        );
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_millis(state.config.gateway.channel_init_timeout_ms),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let tx = state
            .channels
            .read()
            .await
            .get(&key)
            .and_then(|handle| handle.tx.clone())
            .expect("initialized sender");
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-1".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "token-1".to_owned(),
            target: "chat".to_owned(),
            payload: b"in-flight".to_vec(),
        })
        .await
        .expect("send command");
        drop(tx);
        tokio::time::timeout(Duration::from_secs(2), adapter.first_started.notified())
            .await
            .expect("send did not start");

        // 关闭时在途发送应当完成并回写结果，而不是被无声丢弃。
        let drain_state = state.clone();
        let drain = tokio::spawn(async move {
            shutdown_all(&drain_state, vec![supervisor], Duration::from_secs(3)).await
        });
        adapter.release_first.notify_one();
        tokio::time::timeout(Duration::from_secs(5), drain)
            .await
            .expect("drain timed out")
            .expect("drain task panicked");
        wait_for_job_state(&state.pool, "job-1", "FAILED").await;
        assert_eq!(adapter.calls.load(Ordering::SeqCst), 1);
    }

    struct SlowAdapter {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl ChannelAdapter for SlowAdapter {
        async fn send(&self, _target: &str, _payload: &[u8]) -> SendOutcome {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(10)).await;
            SendOutcome::accepted()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_drains_queued_commands_before_exit() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        let adapter = Arc::new(SlowAdapter {
            calls: AtomicUsize::new(0),
        });
        state.channels.write().await.insert(
            key.clone(),
            ChannelHandle {
                generation: 1,
                platform: key.platform.clone(),
                account: key.account.clone(),
                display_name: "test".to_owned(),
                state: ChannelState::Connecting,
                tx: None,
                connected_at: 0,
                last_seen_at: 0,
                last_error: None,
                last_success_at: None,
            },
        );
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_millis(state.config.gateway.channel_init_timeout_ms),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let tx = state
            .channels
            .read()
            .await
            .get(&key)
            .and_then(|handle| handle.tx.clone())
            .expect("initialized sender");
        for index in 1..=3 {
            seed_claimed_job(
                &state.pool,
                &format!("job-{index}"),
                &format!("token-{index}"),
            )
            .await;
            tx.send(ChannelCommand::Send {
                generation: 1,
                job_id: format!("job-{index}"),
                client_token_id: "token-1".to_owned(),
                dispatch_token: format!("token-{index}"),
                target: "chat".to_owned(),
                payload: b"queued".to_vec(),
            })
            .await
            .expect("send command");
        }
        drop(tx);

        // 队列里的命令确定未发送，停机排空必须在退出前全部完成。
        let drain_state = state.clone();
        let drain = tokio::spawn(async move {
            shutdown_all(&drain_state, vec![supervisor], Duration::from_secs(3)).await
        });
        tokio::time::timeout(Duration::from_secs(5), drain)
            .await
            .expect("drain timed out")
            .expect("drain task panicked");
        for index in 1..=3 {
            wait_for_job_state(&state.pool, &format!("job-{index}"), "SENT").await;
        }
        assert_eq!(adapter.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn initialization_retries_before_marking_online() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(ScriptedAdapter::new(
            vec![Err(ChannelError::new(
                ChannelErrorKind::Unavailable,
                "temporary init failure",
            ))],
            Vec::new(),
        ));
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );

        wait_channel_state(&state, &key, ChannelState::Reconnecting).await;
        assert!(state.channels.read().await.get(&key).unwrap().tx.is_none());
        wait_channel_state(&state, &key, ChannelState::Online).await;
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 2);
        assert_eq!(adapter.send_calls.load(Ordering::SeqCst), 0);

        shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
        assert!(adapter.shutdown_calls.load(Ordering::SeqCst) >= 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn non_retryable_initialization_failure_stops_the_channel() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(ScriptedAdapter::new(
            vec![Err(ChannelError::new(
                ChannelErrorKind::Authentication,
                "invalid credentials",
            ))],
            Vec::new(),
        ));
        let mut supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );

        wait_channel_state(&state, &key, ChannelState::Error).await;
        tokio::time::timeout(Duration::from_secs(1), &mut supervisor.handle)
            .await
            .expect("supervisor did not stop")
            .expect("supervisor panicked");
        let channel = state.channels.read().await.get(&key).cloned().unwrap();
        assert!(channel.tx.is_none());
        assert_eq!(channel.last_error, Some(ChannelErrorKind::Authentication));
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 1);
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn runtime_disconnect_cancels_an_in_flight_send_before_reconnecting() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        // 提供运行时事件，同时让 send 保持阻塞。
        struct DisconnectingAdapter {
            inner: BlockingSendAdapter,
            events: Mutex<Option<broadcast::Sender<ChannelEvent>>>,
            init_calls: AtomicUsize,
        }
        #[async_trait]
        impl ChannelAdapter for DisconnectingAdapter {
            fn events(&self) -> Option<broadcast::Receiver<ChannelEvent>> {
                Some(
                    self.events
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .get_or_insert_with(|| broadcast::channel(8).0)
                        .subscribe(),
                )
            }

            async fn init(&self) -> Result<(), ChannelError> {
                self.init_calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }

            async fn shutdown(&self) -> Result<(), ChannelError> {
                self.inner.shutdown().await
            }

            async fn send(&self, target: &str, payload: &[u8]) -> SendOutcome {
                self.inner.send(target, payload).await
            }
        }
        let adapter = Arc::new(DisconnectingAdapter {
            inner: BlockingSendAdapter {
                started: Notify::new(),
                calls: AtomicUsize::new(0),
                shutdown_calls: AtomicUsize::new(0),
            },
            events: Mutex::new(None),
            init_calls: AtomicUsize::new(0),
        });
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        seed_claimed_job(&state.pool, "job-disconnect", "disconnect-token").await;
        let tx = state
            .channels
            .read()
            .await
            .get(&key)
            .and_then(|handle| handle.tx.clone())
            .expect("sender");
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-disconnect".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "disconnect-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"in-flight".to_vec(),
        })
        .await
        .expect("send command");
        tokio::time::timeout(Duration::from_secs(2), adapter.inner.started.notified())
            .await
            .expect("send did not start");
        adapter
            .events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .expect("event stream subscribed")
            .send(ChannelEvent::Disconnected(ChannelError::new(
                ChannelErrorKind::Unavailable,
                "connection lost",
            )))
            .expect("send disconnect");
        wait_channel_state(&state, &key, ChannelState::Reconnecting).await;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        assert_eq!(adapter.inner.shutdown_calls.load(Ordering::SeqCst), 1);
        let (job_state, dispatch_token): (String, String) = sqlx::query_as(
            "SELECT state, dispatch_token FROM outbound_jobs WHERE id = 'job-disconnect'",
        )
        .fetch_one(&state.pool)
        .await
        .expect("read job");
        assert_eq!(job_state, "DISPATCHED");
        assert_eq!(dispatch_token, "disconnect-token");
        shutdown_all(&state, vec![supervisor], Duration::from_secs(1)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn runtime_disconnect_reconnects_before_accepting_new_jobs() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(ScriptedAdapter::new(Vec::new(), Vec::new()));
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;

        let old_tx = state
            .channels
            .read()
            .await
            .get(&key)
            .and_then(|handle| handle.tx.clone())
            .expect("online sender");
        adapter
            .event_sender()
            .send(ChannelEvent::Disconnected(ChannelError::new(
                ChannelErrorKind::Unavailable,
                "connection lost",
            )))
            .expect("send disconnect");
        wait_channel_state(&state, &key, ChannelState::Reconnecting).await;
        assert!(state.channels.read().await.get(&key).unwrap().tx.is_none());
        assert!(old_tx.is_closed());

        wait_channel_state(&state, &key, ChannelState::Online).await;
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 2);
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
        let last_error = state.channels.read().await.get(&key).unwrap().last_error;
        assert_eq!(last_error, Some(ChannelErrorKind::Unavailable));

        shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn soft_reconnect_preserves_sender_worker_and_adapter_lifecycle() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(HoldRaceAdapter::new(Vec::new()));
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );
        adapter.release_init.notify_one();
        wait_channel_state(&state, &key, ChannelState::Online).await;

        let tx = {
            let mut channels = state.channels.write().await;
            let handle = channels.get_mut(&key).expect("online handle");
            handle.connected_at = 1;
            handle.last_success_at = Some(2);
            handle.tx.clone().expect("online sender")
        };
        adapter
            .event_sender()
            .send(ChannelEvent::Reconnecting(ChannelError::new(
                ChannelErrorKind::RateLimited,
                "temporary connection loss",
            )))
            .expect("send soft reconnect");
        wait_channel_state(&state, &key, ChannelState::Reconnecting).await;
        let reconnecting = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(
            reconnecting.state,
            ChannelState::Reconnecting,
            "init={}, shutdown={}, tx={:?}, generation={}, policy={:?}",
            adapter.init_calls.load(Ordering::SeqCst),
            adapter.shutdown_calls.load(Ordering::SeqCst),
            reconnecting.tx.is_some(),
            reconnecting.generation,
            state.channel_admission.policy(&key)
        );
        assert!(
            reconnecting
                .tx
                .as_ref()
                .expect("soft reconnect keeps sender")
                .same_channel(&tx)
        );
        assert!(
            !tx.is_closed(),
            "soft reconnect must keep the worker receiver"
        );
        assert_eq!(reconnecting.connected_at, 1);
        assert_eq!(reconnecting.last_success_at, Some(2));
        assert_eq!(reconnecting.last_error, Some(ChannelErrorKind::RateLimited));
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 1);
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 0);

        adapter
            .event_sender()
            .send(ChannelEvent::Reconnected)
            .expect("send soft recovery");
        wait_channel_state(&state, &key, ChannelState::Online).await;

        let online = state.channels.read().await.get(&key).cloned().unwrap();
        assert!(
            online
                .tx
                .as_ref()
                .expect("recovery keeps sender")
                .same_channel(&tx)
        );
        assert!(online.connected_at > 1);
        assert_eq!(online.last_error, Some(ChannelErrorKind::RateLimited));
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 1);
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 0);

        seed_claimed_job(&state.pool, "job-soft-reconnect", "soft-reconnect-token").await;
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-soft-reconnect".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "soft-reconnect-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("original worker receives command after recovery");
        wait_atomic(&adapter.send_calls, 1).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let (job_state,): (String,) =
                sqlx::query_as("SELECT state FROM outbound_jobs WHERE id = 'job-soft-reconnect'")
                    .fetch_one(&state.pool)
                    .await
                    .expect("read job state");
            if job_state == "SENT" {
                break;
            }
            assert!(
                tokio::time::Instant::now() <= deadline,
                "original worker did not send after recovery"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (send_started_at,): (i64,) = sqlx::query_as(
            "SELECT send_started_at FROM outbound_jobs WHERE id = 'job-soft-reconnect'",
        )
        .fetch_one(&state.pool)
        .await
        .expect("read send start");
        assert_eq!(
            send_started_at, 0,
            "successful completion clears the temporary send-start marker"
        );

        shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 1);
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
        state.pool.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn soft_reconnect_requeues_unsent_command_without_waiting_for_sweep() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        seed_claimed_job(&state.pool, "job-in-flight", "in-flight-token").await;
        seed_claimed_job(&state.pool, "job-queued", "queued-token").await;
        let adapter = Arc::new(SoftReconnectQueueAdapter::new());
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let tx = state
            .channels
            .read()
            .await
            .get(&key)
            .and_then(|handle| handle.tx.clone())
            .expect("online sender");

        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-in-flight".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "in-flight-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"in-flight".to_vec(),
        })
        .await
        .expect("send in-flight command");
        tokio::time::timeout(Duration::from_secs(2), adapter.first_started.notified())
            .await
            .expect("first send did not start");
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-queued".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "queued-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"queued".to_vec(),
        })
        .await
        .expect("queue second command before reconnect");

        adapter
            .event_sender()
            .send(ChannelEvent::Reconnecting(ChannelError::new(
                ChannelErrorKind::Unavailable,
                "temporary connection loss",
            )))
            .expect("send soft reconnect");
        wait_channel_state(&state, &key, ChannelState::Reconnecting).await;
        let queued_before_release: (String, i64, i64, String) = sqlx::query_as(
            "SELECT state, attempts, send_started_at, dispatch_token FROM outbound_jobs \
             WHERE id = 'job-queued'",
        )
        .fetch_one(&state.pool)
        .await
        .expect("read queued job before release");
        assert_eq!(
            queued_before_release,
            ("DISPATCHED".to_owned(), 1, 0, "queued-token".to_owned())
        );

        adapter.release_first.notify_one();
        wait_for_job_state(&state.pool, "job-in-flight", "SENT").await;
        wait_for_job_state(&state.pool, "job-queued", "QUEUED").await;
        let (queued_state, attempts, send_started_at, dispatch_token, last_error): (
            String,
            i64,
            i64,
            String,
            Option<String>,
        ) = sqlx::query_as(
            "SELECT state, attempts, send_started_at, dispatch_token, last_error \
             FROM outbound_jobs WHERE id = 'job-queued'",
        )
        .fetch_one(&state.pool)
        .await
        .expect("read restored job");
        assert_eq!(queued_state, "QUEUED");
        assert_eq!(attempts, 0, "an unsent command must not consume an attempt");
        assert_eq!(send_started_at, 0);
        assert_eq!(dispatch_token, "");
        assert_eq!(
            last_error.as_deref(),
            Some("channel reconnecting before dispatch")
        );
        assert_eq!(
            adapter.calls.load(Ordering::SeqCst),
            1,
            "the queued command must never reach the adapter"
        );
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 0);

        shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
        state.pool.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hold_soft_reconnect_events_roll_back_to_reconnecting_without_sender() -> Result<()> {
        for (name, event) in [
            (
                "reconnecting",
                ChannelEvent::Reconnecting(ChannelError::new(
                    ChannelErrorKind::Unavailable,
                    "connection lost during Hold",
                )),
            ),
            ("reconnected", ChannelEvent::Reconnected),
        ] {
            let key = RouteKey::new("mock", "test");
            let (state, _directory) = file_state(ChannelConfig {
                account: "test".to_owned(),
                ..ChannelConfig::default()
            })
            .await;
            register_channel(&state, &key, ChannelState::Connecting).await;
            let adapter = Arc::new(HoldRaceAdapter::new(Vec::new()));
            let supervisor = spawn_supervisor_for_generation(
                state.clone(),
                adapter.clone(),
                key.clone(),
                1,
                Duration::from_secs(2),
            );
            adapter.release_init.notify_one();
            wait_channel_state(&state, &key, ChannelState::Online).await;
            let old_tx = state
                .channels
                .read()
                .await
                .get(&key)
                .and_then(|handle| handle.tx.clone())
                .expect("online sender");
            let record = route_record(1, false);
            let prepared = state
                .channel_manager
                .prepare_route_write(&state, &key, &record)
                .await?;
            let replace_state = state.clone();
            let replace_key = key.clone();
            let validation_state = state.clone();
            let validation_key = key.clone();
            let channel = state.config.channels[0].clone();
            let validation_tx = old_tx.clone();
            let replace_adapter = Arc::clone(&adapter);
            let mut replace = tokio::spawn(async move {
                let outcome = replace_state
                    .channel_manager
                    .replace_route(
                        &replace_state,
                        &replace_key,
                        &channel,
                        &record,
                        prepared,
                        async move || {
                            assert_eq!(
                                validation_state
                                    .channels
                                    .read()
                                    .await
                                    .get(&validation_key)
                                    .expect("held handle")
                                    .state,
                                ChannelState::Draining,
                                "validation must run inside Hold"
                            );
                            replace_adapter
                                .event_sender()
                                .send(event)
                                .expect("send soft event during Hold");
                            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                            while !validation_tx.is_closed() {
                                assert!(
                                    tokio::time::Instant::now() <= deadline,
                                    "Hold did not close the soft-reconnected worker"
                                );
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                            anyhow::bail!("fake validation rejection")
                        },
                    )
                    .await
                    .map_err(|error| error.kind);
                outcome.map(Ok::<u64, anyhow::Error>)
            });

            let error = tokio::time::timeout(Duration::from_secs(3), &mut replace)
                .await?
                .expect("replace task panicked")
                .expect_err("validation must fail");
            assert_eq!(
                error,
                RouteUpdateErrorKind::Validation,
                "{name} event must reject validation and roll back"
            );
            let after = state.channels.read().await.get(&key).cloned().unwrap();
            assert_eq!(after.generation, 1);
            assert_eq!(after.state, ChannelState::Reconnecting);
            assert!(after.tx.is_none());
            assert!(old_tx.is_closed());
            assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 1);
            assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);

            adapter.release_init.notify_one();
            wait_channel_state(&state, &key, ChannelState::Online).await;
            assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 2);
            assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
            shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
            state.pool.close().await;
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_generation_soft_events_do_not_modify_the_new_handle() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(HoldRaceAdapter::new(Vec::new()));
        let supervisor = spawn_supervisor_for_generation(
            state.clone(),
            adapter.clone(),
            key.clone(),
            1,
            Duration::from_secs(2),
        );
        adapter.release_init.notify_one();
        wait_channel_state(&state, &key, ChannelState::Online).await;

        let (new_tx, new_rx) = mpsc::channel(1);
        let compared_tx = new_tx.clone();
        let old_tx = {
            let mut channels = state.channels.write().await;
            let old_tx = channels
                .get(&key)
                .and_then(|handle| handle.tx.clone())
                .expect("old sender");
            channels.insert(
                key.clone(),
                ChannelHandle {
                    generation: 2,
                    platform: key.platform.clone(),
                    account: key.account.clone(),
                    display_name: "new generation".to_owned(),
                    state: ChannelState::Online,
                    tx: Some(new_tx),
                    connected_at: 123,
                    last_seen_at: 456,
                    last_error: None,
                    last_success_at: Some(789),
                },
            );
            old_tx
        };

        adapter
            .event_sender()
            .send(ChannelEvent::Reconnecting(ChannelError::new(
                ChannelErrorKind::Unavailable,
                "stale reconnect",
            )))
            .expect("send stale reconnect");
        adapter
            .event_sender()
            .send(ChannelEvent::Reconnected)
            .expect("send stale recovery");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let current = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(current.generation, 2);
        assert_eq!(current.state, ChannelState::Online);
        assert_eq!(current.connected_at, 123);
        assert_eq!(current.last_seen_at, 456);
        assert_eq!(current.last_error, None);
        assert_eq!(current.last_success_at, Some(789));
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            adapter.shutdown_calls.load(Ordering::SeqCst),
            1,
            "the stale supervisor must close its own adapter"
        );
        assert!(
            current
                .tx
                .as_ref()
                .expect("new generation sender")
                .same_channel(&compared_tx)
        );
        assert!(!compared_tx.is_closed());

        drop(old_tx);
        shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
        drop(new_rx);
        state.pool.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn soft_events_during_shutdown_do_not_resurrect_the_channel() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(ScriptedAdapter::new(Vec::new(), Vec::new()));
        let mut supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let connected_at = state.channels.read().await.get(&key).unwrap().connected_at;

        state.begin_shutdown();
        state.channel_admission.stop(&key, QueuePolicy::Drain);
        {
            let mut channels = state.channels.write().await;
            let handle = channels.get_mut(&key).expect("draining handle");
            handle.state = ChannelState::Draining;
            handle.tx = None;
        }
        adapter
            .event_sender()
            .send(ChannelEvent::Reconnecting(ChannelError::new(
                ChannelErrorKind::Unavailable,
                "shutdown reconnect",
            )))
            .expect("send reconnect during shutdown");
        adapter
            .event_sender()
            .send(ChannelEvent::Reconnected)
            .expect("send recovery during shutdown");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.state, ChannelState::Draining);
        assert!(after.tx.is_none());
        assert_eq!(after.connected_at, connected_at);
        assert_eq!(after.last_error, None);
        tokio::time::timeout(Duration::from_secs(1), &mut supervisor.handle)
            .await
            .expect("shutdown did not stop supervisor")
            .expect("supervisor panicked");
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
        state.pool.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn initialization_retry_after_wait_is_interrupted_by_shutdown() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(ScriptedAdapter::new(
            vec![Err(ChannelError::new(
                ChannelErrorKind::RateLimited,
                "session quota exhausted",
            )
            .with_retry_after(Some(Duration::from_secs(3_600))))],
            Vec::new(),
        ));
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Reconnecting).await;
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 1);
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);

        let started = tokio::time::Instant::now();
        tokio::time::timeout(
            Duration::from_secs(1),
            shutdown_all(&state, vec![supervisor], Duration::from_secs(1)),
        )
        .await
        .expect("shutdown waited for the full retry_after delay");
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 1);
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            state.channels.read().await.get(&key).unwrap().state,
            ChannelState::Draining
        );
        state.pool.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnect_reported_during_init_is_not_missed() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(ScriptedAdapter::new(Vec::new(), Vec::new()));
        adapter.disconnect_during_init.store(true, Ordering::SeqCst);
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );

        wait_channel_state(&state, &key, ChannelState::Reconnecting).await;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 2);
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
        shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnected_channel_keeps_jobs_queued_until_reconnected() {
        let state = test_state_with(|config| config.gateway.dispatch_tick_ms = 25).await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(ScriptedAdapter::new(
            Vec::new(),
            vec![SendOutcome::Retryable {
                error: ChannelError::new(ChannelErrorKind::Unavailable, "not connected"),
                retry_after: Some(Duration::from_secs(1)),
            }],
        ));
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let now = now_ms();
        sqlx::query(
            "INSERT INTO outbound_jobs \
             (id, client_token_id, platform, account, idempotency_key, target, \
              payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
              created_at, updated_at, expires_at) \
             VALUES ('job-wait', 'token-1', 'mock', 'test', 'job-wait', 'chat', x'', x'', \
                     'QUEUED', 0, ?, ?, ?, ?)",
        )
        .bind(now)
        .bind(now)
        .bind(now)
        .bind(now + 60_000)
        .execute(&state.pool)
        .await
        .expect("seed job");

        adapter
            .event_sender()
            .send(ChannelEvent::Disconnected(ChannelError::new(
                ChannelErrorKind::Unavailable,
                "connection lost",
            )))
            .expect("send disconnect");
        wait_channel_state(&state, &key, ChannelState::Reconnecting).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (job_state, attempts): (String, i64) =
            sqlx::query_as("SELECT state, attempts FROM outbound_jobs WHERE id = 'job-wait'")
                .fetch_one(&state.pool)
                .await
                .expect("read job");
        assert_eq!(job_state, "QUEUED");
        assert_eq!(attempts, 0);

        wait_channel_state(&state, &key, ChannelState::Online).await;
        wait_for_job_state(&state.pool, "job-wait", "QUEUED").await;
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 2);
        shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn non_retryable_runtime_disconnect_stops_the_channel() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(ScriptedAdapter::new(Vec::new(), Vec::new()));
        let mut supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        adapter
            .event_sender()
            .send(ChannelEvent::Disconnected(ChannelError::new(
                ChannelErrorKind::Authentication,
                "session expired",
            )))
            .expect("send disconnect");
        wait_channel_state(&state, &key, ChannelState::Error).await;
        tokio::time::timeout(Duration::from_secs(1), &mut supervisor.handle)
            .await
            .expect("supervisor did not stop")
            .expect("supervisor panicked");
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 1);
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hold_runtime_disconnect_waits_for_rollback_then_reconnects() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(ScriptedAdapter::new(Vec::new(), Vec::new()));
        let supervisor = spawn_supervisor_for_generation(
            state.clone(),
            adapter.clone(),
            key.clone(),
            1,
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        state.channel_admission.stop(&key, QueuePolicy::Hold);
        adapter
            .event_sender()
            .send(ChannelEvent::Disconnected(ChannelError::new(
                ChannelErrorKind::Unavailable,
                "connection lost during Hold",
            )))
            .expect("send disconnect");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!supervisor.handle.is_finished());
        assert!(state.channels.read().await.get(&key).unwrap().tx.is_none());

        state.channel_admission.open(&key);
        wait_channel_state(&state, &key, ChannelState::Reconnecting).await;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 2);
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
        shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hold_terminal_runtime_disconnect_waits_for_rollback() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(ScriptedAdapter::new(Vec::new(), Vec::new()));
        let mut supervisor = spawn_supervisor_for_generation(
            state.clone(),
            adapter.clone(),
            key.clone(),
            1,
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        state.channel_admission.stop(&key, QueuePolicy::Hold);
        adapter
            .event_sender()
            .send(ChannelEvent::Disconnected(ChannelError::new(
                ChannelErrorKind::Authentication,
                "terminal disconnect during Hold",
            )))
            .expect("send disconnect");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!supervisor.handle.is_finished());
        assert_ne!(
            state.channels.read().await.get(&key).unwrap().state,
            ChannelState::Error
        );

        state.channel_admission.open(&key);
        wait_channel_state(&state, &key, ChannelState::Error).await;
        tokio::time::timeout(Duration::from_secs(1), &mut supervisor.handle)
            .await?
            .expect("supervisor panicked");
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_init_cannot_mark_new_generation_draining() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let state = test_state().await;
        register_channel(&state, &key, ChannelState::Online).await;
        let adapter = Arc::new(HoldRaceAdapter::new(Vec::new()));
        let mut supervisor = spawn_supervisor_for_generation(
            state.clone(),
            adapter.clone(),
            key.clone(),
            1,
            Duration::from_secs(2),
        );
        tokio::time::timeout(Duration::from_secs(2), adapter.init_started.notified())
            .await
            .expect("old init did not start");
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        state
            .channels
            .write()
            .await
            .get_mut(&key)
            .unwrap()
            .generation = 2;
        adapter.release_init.notify_one();
        tokio::time::timeout(Duration::from_secs(2), &mut supervisor.handle)
            .await?
            .expect("supervisor panicked");
        let handle = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(handle.generation, 2);
        assert_eq!(handle.state, before.state);
        assert!(handle.tx.is_none());
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn single_route_stop_timeout_closes_the_adapter() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let state = test_state().await;
        register_channel(&state, &key, ChannelState::Online).await;
        let adapter = Arc::new(BlockingShutdownAdapter {
            shutdown_calls: AtomicUsize::new(0),
        });
        let supervisor = spawn_supervisor_for_generation(
            state.clone(),
            adapter.clone(),
            key.clone(),
            1,
            Duration::from_secs(2),
        );
        state.channel_admission.stop(&key, QueuePolicy::Drop);
        let stop_started = std::time::Instant::now();
        tokio::time::timeout(
            Duration::from_secs(2),
            stop_supervisor(Some(supervisor), &key, Duration::from_millis(20)),
        )
        .await
        .expect("single-route stop exceeded its bounded budget")?;
        assert!(stop_started.elapsed() < Duration::from_secs(1));
        assert!(
            adapter.shutdown_calls.load(Ordering::SeqCst) >= 1,
            "timed-out supervisor's adapter must be closed"
        );
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn initialization_timeout_reconnects_and_shutdown_closes_adapter() {
        let state = test_state_with(|config| config.gateway.channel_init_timeout_ms = 100).await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(BlockingInitAdapter {
            started: Notify::new(),
            init_calls: AtomicUsize::new(0),
            shutdown_calls: AtomicUsize::new(0),
        });
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_millis(100),
        );
        tokio::time::timeout(Duration::from_secs(1), adapter.started.notified())
            .await
            .expect("init did not start");
        wait_channel_state(&state, &key, ChannelState::Reconnecting).await;
        shutdown_all(&state, vec![supervisor], Duration::from_secs(1)).await;
        assert_eq!(adapter.init_calls.load(Ordering::SeqCst), 1);
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_timeout_does_not_block_the_supervisor() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(BlockingShutdownAdapter {
            shutdown_calls: AtomicUsize::new(0),
        });
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        shutdown_all(&state, vec![supervisor], Duration::from_secs(3)).await;
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            state.channels.read().await.get(&key).unwrap().state,
            ChannelState::Draining
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retryable_send_requeues_without_losing_the_attempt() {
        let state = test_state_with(|config| config.gateway.dispatch_tick_ms = 25).await;
        let key = RouteKey::new("mock", "test");
        seed_claimed_job(&state.pool, "job-retry", "retry-token").await;
        sqlx::query(
            "UPDATE outbound_jobs SET payload_nonce = x'01', payload_ciphertext = x'02' \
             WHERE id = 'job-retry'",
        )
        .execute(&state.pool)
        .await
        .expect("seed payload");
        let (tx, rx) = mpsc::channel(8);
        register_channel(&state, &key, ChannelState::Online).await;
        let adapter = Arc::new(ScriptedAdapter::new(
            Vec::new(),
            vec![SendOutcome::Retryable {
                error: ChannelError::new(ChannelErrorKind::RateLimited, "slow down"),
                retry_after: Some(Duration::from_secs(2)),
            }],
        ));
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, 1, rx));
        let before = now_ms();
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-retry".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "retry-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("send command");
        drop(tx);
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .expect("worker did not stop")
            .expect("worker panicked");

        let (
            job_state,
            attempts,
            next_attempt_at,
            dispatch_token,
            send_started_at,
            nonce,
            ciphertext,
        ): (String, i64, i64, String, i64, Vec<u8>, Vec<u8>) = sqlx::query_as(
            "SELECT state, attempts, next_attempt_at, dispatch_token, send_started_at, \
             payload_nonce, payload_ciphertext FROM outbound_jobs WHERE id = 'job-retry'",
        )
        .fetch_one(&state.pool)
        .await
        .expect("read job");
        assert_eq!(job_state, "QUEUED");
        assert_eq!(attempts, 1);
        assert!(next_attempt_at >= before + 1_900);
        assert_eq!(dispatch_token, "");
        assert_eq!(send_started_at, 0);
        assert_eq!(nonce, vec![1]);
        assert_eq!(ciphertext, vec![2]);
        assert_eq!(adapter.send_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retryable_send_fails_after_the_attempt_limit() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        seed_claimed_job(&state.pool, "job-max-retry", "max-retry-token").await;
        sqlx::query("UPDATE outbound_jobs SET attempts = 3 WHERE id = 'job-max-retry'")
            .execute(&state.pool)
            .await
            .expect("set attempt limit");
        let (tx, rx) = mpsc::channel(8);
        register_channel(&state, &key, ChannelState::Online).await;
        let adapter = Arc::new(ScriptedAdapter::new(
            Vec::new(),
            vec![SendOutcome::Retryable {
                error: ChannelError::new(ChannelErrorKind::Unavailable, "still unavailable"),
                retry_after: None,
            }],
        ));
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, 1, rx));
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-max-retry".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "max-retry-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("send command");
        drop(tx);
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .expect("worker did not stop")
            .expect("worker panicked");

        let (job_state, attempts, error, dispatch_token): (String, i64, String, String) =
            sqlx::query_as(
                "SELECT state, attempts, last_error, dispatch_token \
                 FROM outbound_jobs WHERE id = 'job-max-retry'",
            )
            .fetch_one(&state.pool)
            .await
            .expect("read job");
        assert_eq!(job_state, "FAILED");
        assert_eq!(attempts, 3);
        assert!(error.contains("after 3 attempts"), "missing limit: {error}");
        assert_eq!(dispatch_token, "");
        assert_eq!(adapter.send_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_timeout_is_unknown_and_never_automatically_retried() {
        let state = test_state_with(|config| config.gateway.channel_send_timeout_ms = 100).await;
        let key = RouteKey::new("mock", "test");
        seed_claimed_job(&state.pool, "job-timeout", "timeout-token").await;
        let (tx, rx) = mpsc::channel(8);
        register_channel(&state, &key, ChannelState::Online).await;
        let adapter = Arc::new(BlockingSendAdapter {
            started: Notify::new(),
            calls: AtomicUsize::new(0),
            shutdown_calls: AtomicUsize::new(0),
        });
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, 1, rx));
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-timeout".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "timeout-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("send command");
        drop(tx);
        tokio::time::timeout(Duration::from_secs(2), adapter.started.notified())
            .await
            .expect("send did not start");
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .expect("worker did not stop")
            .expect("worker panicked");

        let (job_state, attempts, error, dispatch_token, send_started_at): (
            String,
            i64,
            String,
            String,
            i64,
        ) = sqlx::query_as(
            "SELECT state, attempts, last_error, dispatch_token, send_started_at \
             FROM outbound_jobs WHERE id = 'job-timeout'",
        )
        .fetch_one(&state.pool)
        .await
        .expect("read job");
        assert_eq!(job_state, "FAILED");
        assert_eq!(attempts, 1);
        assert!(error.contains("same idempotency key"));
        assert_eq!(dispatch_token, "");
        assert_eq!(send_started_at, 0);
        assert_eq!(adapter.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_aborts_a_stuck_send_and_closes_the_adapter() {
        let mut state = test_state().await;
        Arc::make_mut(&mut state.config)
            .gateway
            .channel_send_timeout_ms = 60_000;
        let key = RouteKey::new("mock", "test");
        seed_claimed_job(&state.pool, "job-stuck", "stuck-token").await;
        state.channels.write().await.insert(
            key.clone(),
            ChannelHandle {
                generation: 1,
                platform: key.platform.clone(),
                account: key.account.clone(),
                display_name: "test".to_owned(),
                state: ChannelState::Connecting,
                tx: None,
                connected_at: 0,
                last_seen_at: 0,
                last_error: None,
                last_success_at: None,
            },
        );
        let adapter = Arc::new(BlockingSendAdapter {
            started: Notify::new(),
            calls: AtomicUsize::new(0),
            shutdown_calls: AtomicUsize::new(0),
        });
        let supervisor = spawn_supervisor(
            state.clone(),
            adapter.clone(),
            key.clone(),
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let tx = state
            .channels
            .read()
            .await
            .get(&key)
            .and_then(|handle| handle.tx.clone())
            .expect("initialized sender");
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-stuck".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "stuck-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("send command");
        tokio::time::timeout(Duration::from_secs(2), adapter.started.notified())
            .await
            .expect("send did not start");

        let started = std::time::Instant::now();
        shutdown_all(&state, vec![supervisor], Duration::from_millis(100)).await;
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(adapter.shutdown_calls.load(Ordering::SeqCst), 1);
        let (job_state, dispatch_token): (String, String) = sqlx::query_as(
            "SELECT state, dispatch_token FROM outbound_jobs WHERE id = 'job-stuck'",
        )
        .fetch_one(&state.pool)
        .await
        .expect("read job");
        assert_eq!(job_state, "DISPATCHED");
        assert_eq!(dispatch_token, "stuck-token");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_timeout_does_not_repoll_completed_supervisors() {
        let state = test_state().await;
        let fast_key = RouteKey::new("mock", "fast");
        let stuck_key = RouteKey::new("mock", "stuck");
        register_channel(&state, &fast_key, ChannelState::Connecting).await;
        register_channel(&state, &stuck_key, ChannelState::Connecting).await;

        let fast_adapter = Arc::new(NoopAdapter {
            calls: AtomicUsize::new(0),
        });
        let stuck_adapter = Arc::new(BlockingSendAdapter {
            started: Notify::new(),
            calls: AtomicUsize::new(0),
            shutdown_calls: AtomicUsize::new(0),
        });
        let init_timeout = Duration::from_millis(state.config.gateway.channel_init_timeout_ms);
        let fast = spawn_supervisor(
            state.clone(),
            fast_adapter.clone(),
            fast_key.clone(),
            init_timeout,
        );
        let stuck = spawn_supervisor(
            state.clone(),
            stuck_adapter.clone(),
            stuck_key.clone(),
            init_timeout,
        );
        wait_channel_state(&state, &fast_key, ChannelState::Online).await;
        wait_channel_state(&state, &stuck_key, ChannelState::Online).await;

        seed_claimed_job(&state.pool, "job-mixed-drain", "mixed-token").await;
        let tx = state
            .channels
            .read()
            .await
            .get(&stuck_key)
            .and_then(|handle| handle.tx.clone())
            .expect("stuck sender");
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-mixed-drain".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "mixed-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"in-flight".to_vec(),
        })
        .await
        .expect("send command");
        tokio::time::timeout(Duration::from_secs(2), stuck_adapter.started.notified())
            .await
            .expect("stuck send did not start");

        // 快通道会在排空期间正常结束，慢通道超时；第二次等待不能再次轮询快通道。
        shutdown_all(&state, vec![fast, stuck], Duration::from_millis(250)).await;
        assert!(stuck_adapter.shutdown_calls.load(Ordering::SeqCst) >= 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_sweep_uses_the_send_start_instead_of_the_claim_time() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        seed_claimed_job(&state.pool, "job-slow-queue", "slow-token").await;
        sqlx::query(
            "UPDATE outbound_jobs SET attempts = 1, updated_at = ?, send_started_at = 0 \
             WHERE id = 'job-slow-queue'",
        )
        .bind(now_ms() - 60_000)
        .execute(&state.pool)
        .await
        .expect("simulate a long claim wait");
        let (tx, rx) = mpsc::channel(8);
        register_channel(&state, &key, ChannelState::Online).await;
        let adapter = Arc::new(ControlledAdapter {
            calls: AtomicUsize::new(0),
            first_started: Notify::new(),
            release_first: Notify::new(),
        });
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, 1, rx));
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-slow-queue".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "slow-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("send command");
        tokio::time::timeout(Duration::from_secs(2), adapter.first_started.notified())
            .await
            .expect("send did not start");

        crate::gateway::dispatch::sweep_stale(&state)
            .await
            .expect("sweep stale jobs");
        let (job_state, dispatch_token, send_started_at): (String, String, i64) = sqlx::query_as(
            "SELECT state, dispatch_token, send_started_at FROM outbound_jobs \
             WHERE id = 'job-slow-queue'",
        )
        .fetch_one(&state.pool)
        .await
        .expect("read job");
        assert_eq!(job_state, "DISPATCHED");
        assert_eq!(dispatch_token, "slow-token");
        assert!(send_started_at > now_ms() - 5_000);

        adapter.release_first.notify_one();
        drop(tx);
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .expect("worker did not stop")
            .expect("worker panicked");
        wait_for_job_state(&state.pool, "job-slow-queue", "FAILED").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_worker_command_cannot_start_a_send_after_generation_change() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        seed_claimed_job(&state.pool, "job-stale", "old-token").await;
        register_channel(&state, &key, ChannelState::Online).await;
        let (tx, rx) = mpsc::channel(8);
        let adapter = Arc::new(NoopAdapter {
            calls: AtomicUsize::new(0),
        });
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, 2, rx));
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-stale".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "old-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"old".to_vec(),
        })
        .await
        .expect("send stale command");
        drop(tx);
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .expect("worker did not stop")
            .expect("worker panicked");
        assert_eq!(adapter.calls.load(Ordering::SeqCst), 0);
        let (job_state, send_started_at, dispatch_token): (String, i64, String) = sqlx::query_as(
            "SELECT state, send_started_at, dispatch_token FROM outbound_jobs \
             WHERE id = 'job-stale'",
        )
        .fetch_one(&state.pool)
        .await
        .expect("read job");
        assert_eq!(job_state, "DISPATCHED");
        assert_eq!(send_started_at, 0);
        assert_eq!(dispatch_token, "old-token");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_generation_does_not_mark_send_started() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        seed_claimed_job(&state.pool, "job-drop", "drop-token").await;
        register_channel(&state, &key, ChannelState::Online).await;
        state.channel_admission.stop(&key, QueuePolicy::Drop);
        let (tx, rx) = mpsc::channel(8);
        let adapter = Arc::new(NoopAdapter {
            calls: AtomicUsize::new(0),
        });
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, 1, rx));
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-drop".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "drop-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"drop".to_vec(),
        })
        .await
        .expect("send command");
        drop(tx);
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .expect("worker did not stop")
            .expect("worker panicked");
        assert_eq!(adapter.calls.load(Ordering::SeqCst), 0);
        let send_started_at: i64 =
            sqlx::query_scalar("SELECT send_started_at FROM outbound_jobs WHERE id = 'job-drop'")
                .fetch_one(&state.pool)
                .await
                .expect("read job");
        assert_eq!(send_started_at, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hold_gate_waits_for_commit_then_resumes_the_old_worker() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        seed_claimed_job(&state.pool, "job-hold", "hold-token").await;
        register_channel(&state, &key, ChannelState::Online).await;
        let (tx, rx) = mpsc::channel(8);
        let adapter = Arc::new(NoopAdapter {
            calls: AtomicUsize::new(0),
        });
        let worker = tokio::spawn(run_worker(
            state.clone(),
            adapter.clone(),
            key.clone(),
            1,
            rx,
        ));
        state.channel_admission.stop(&key, QueuePolicy::Hold);
        tx.send(ChannelCommand::Send {
            generation: 1,
            job_id: "job-hold".to_owned(),
            client_token_id: "token-1".to_owned(),
            dispatch_token: "hold-token".to_owned(),
            target: "chat".to_owned(),
            payload: b"hold".to_vec(),
        })
        .await
        .expect("send command");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(adapter.calls.load(Ordering::SeqCst), 0);
        let send_started_at: i64 =
            sqlx::query_scalar("SELECT send_started_at FROM outbound_jobs WHERE id = 'job-hold'")
                .fetch_one(&state.pool)
                .await
                .expect("read job");
        assert_eq!(send_started_at, 0);

        state.channel_admission.open(&key);
        wait_for_job_state(&state.pool, "job-hold", "SENT").await;
        assert_eq!(adapter.calls.load(Ordering::SeqCst), 1);
        drop(tx);
        let _ = tokio::time::timeout(Duration::from_secs(2), worker).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn manager_replacement_recovers_only_its_route_and_restarts() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let old_generation = state.channels.read().await.get(&key).unwrap().generation;

        let now = now_ms();
        sqlx::query(
            "INSERT INTO client_tokens (id, name, token_hash, created_at) \
             VALUES ('manager-token', 'test', 'hash', ?)",
        )
        .bind(now)
        .execute(&state.pool)
        .await?;
        for (id, platform, account, started) in [
            ("manager-started", "mock", "test", 1),
            ("manager-unstarted", "mock", "test", 0),
            ("manager-other", "mock", "other", 1),
        ] {
            sqlx::query(
                "INSERT INTO outbound_jobs \
                 (id, client_token_id, platform, account, idempotency_key, target, \
                  payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
                  created_at, updated_at, expires_at, dispatch_token, send_started_at) \
                 VALUES (?, 'manager-token', ?, ?, ?, 'chat', x'01', x'02', \
                         'DISPATCHED', 1, 0, ?, ?, ?, ?, ?)",
            )
            .bind(id)
            .bind(platform)
            .bind(account)
            .bind(id)
            .bind(now)
            .bind(now)
            .bind(now + 60_000)
            .bind(format!("token-{id}"))
            .bind(started)
            .execute(&state.pool)
            .await?;
        }

        let channel = ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        };
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let generation = state
            .channel_manager
            .replace_route(&state, &key, &channel, &record, prepared, async || Ok(()))
            .await
            .expect("replace route");
        assert_eq!(generation, old_generation + 1);
        wait_channel_state(&state, &key, ChannelState::Online).await;

        let (started_state, started_nonce): (String, Vec<u8>) = sqlx::query_as(
            "SELECT state, payload_nonce FROM outbound_jobs WHERE id = 'manager-started'",
        )
        .fetch_one(&state.pool)
        .await?;
        assert_eq!(started_state, "FAILED");
        assert!(started_nonce.is_empty());
        let (unstarted_state, unstarted_attempts): (String, i64) = sqlx::query_as(
            "SELECT state, attempts FROM outbound_jobs WHERE id = 'manager-unstarted'",
        )
        .fetch_one(&state.pool)
        .await?;
        assert_eq!(unstarted_state, "QUEUED");
        assert_eq!(unstarted_attempts, 0);
        let other: (String, String) = sqlx::query_as(
            "SELECT state, dispatch_token FROM outbound_jobs WHERE id = 'manager-other'",
        )
        .fetch_one(&state.pool)
        .await?;
        assert_eq!(other.0, "DISPATCHED");
        assert_eq!(other.1, "token-manager-other");

        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_failure_restores_the_old_sender_and_generation() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        let channel = ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        };
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        // 模拟另一个已通过 manager 串行化入口的提交，使这份 prepared 失效。
        state
            .channel_manager
            .credential_store()
            .unwrap()
            .prepare_write(&key, 0, &record)?
            .commit()?;
        let error = state
            .channel_manager
            .replace_route(&state, &key, &channel, &record, prepared, async || Ok(()))
            .await
            .expect_err("stale prepared write must fail");
        assert_eq!(error.kind, RouteUpdateErrorKind::Commit);
        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.state, before.state);
        assert!(after.tx.is_some());
        assert!(
            before
                .tx
                .as_ref()
                .unwrap()
                .same_channel(after.tx.as_ref().unwrap())
        );

        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_authorization_rejection_is_validation_and_restores_the_old_route() -> Result<()>
    {
        let key = RouteKey::new("mock", "test");
        let (state, directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let authorize_calls = Arc::clone(&calls);
        let error = state
            .channel_manager
            .validate_and_replace_route_with_commit(
                &state,
                &key,
                &state.config.channels[0].clone(),
                async || Ok((route_record(1, false), prepared)),
                async || Ok(()),
                Some(Arc::new(move || {
                    authorize_calls.fetch_add(1, Ordering::SeqCst);
                    anyhow::bail!("fake submission permit revoked")
                })),
            )
            .await
            .expect_err("authorization must reject");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(error.kind, RouteUpdateErrorKind::Validation);
        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.state, before.state);
        assert!(
            before
                .tx
                .as_ref()
                .unwrap()
                .same_channel(after.tx.as_ref().unwrap())
        );
        assert!(
            state
                .channel_manager
                .credential_store()
                .unwrap()
                .load(&key)?
                .is_none()
        );
        let credential_directory = directory.0.join("gateway.db.credentials");
        assert!(!credential_directory.join("record.json").exists());
        assert!(!credential_directory.join("record.json.new").exists());

        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn accepted_commit_authorization_persists_and_starts_new_generation() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let authorize_calls = Arc::clone(&calls);
        let generation = state
            .channel_manager
            .validate_and_replace_route_with_commit(
                &state,
                &key,
                &state.config.channels[0].clone(),
                async || {
                    let record = route_record(1, false);
                    let prepared = state
                        .channel_manager
                        .credential_store()
                        .unwrap()
                        .prepare_write(&key, 0, &record)?;
                    Ok((record, prepared))
                },
                async || Ok(()),
                Some(Arc::new(move || {
                    authorize_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })),
            )
            .await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(generation, before.generation + 1);
        wait_channel_state(&state, &key, ChannelState::Online).await;
        assert_eq!(
            state
                .channel_manager
                .credential_store()
                .unwrap()
                .load(&key)?
                .expect("committed record")
                .revision,
            1
        );
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_error_before_authorization_is_commit_not_validation() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        // 其他提交使 prepared 过期；commit 在 temp/fsync 与授权之前失败。
        state
            .channel_manager
            .credential_store()
            .unwrap()
            .prepare_write(&key, 0, &record)?
            .commit()?;
        let calls = Arc::new(AtomicUsize::new(0));
        let authorize_calls = Arc::clone(&calls);
        let error = state
            .channel_manager
            .validate_and_replace_route_with_commit(
                &state,
                &key,
                &state.config.channels[0].clone(),
                async || Ok((route_record(1, false), prepared)),
                async || Ok(()),
                Some(Arc::new(move || {
                    authorize_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })),
            )
            .await
            .expect_err("stale prepared write must fail");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(error.kind, RouteUpdateErrorKind::Commit);
        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.state, before.state);
        assert!(
            before
                .tx
                .as_ref()
                .unwrap()
                .same_channel(after.tx.as_ref().unwrap())
        );
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disk_error_after_authorization_is_commit_not_validation() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let credential_directory = directory.0.join("gateway.db.credentials");
        let record_path = credential_directory.join("record.json");
        let blocking_path = record_path.clone();
        let error = state
            .channel_manager
            .validate_and_replace_route_with_commit(
                &state,
                &key,
                &state.config.channels[0].clone(),
                async || Ok((route_record(1, false), prepared)),
                async || Ok(()),
                Some(Arc::new(move || {
                    // 授权已放行后制造 rename 失败，必须归类为提交错误而非校验错误。
                    if let Err(error) = std::fs::create_dir(&blocking_path) {
                        return Err(error.into());
                    }
                    Ok(())
                })),
            )
            .await
            .expect_err("authorized rename must fail");
        assert_eq!(error.kind, RouteUpdateErrorKind::Commit);
        assert!(!credential_directory.join("record.json.new").exists());
        assert!(record_path.is_dir());
        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.state, before.state);
        assert!(
            before
                .tx
                .as_ref()
                .unwrap()
                .same_channel(after.tx.as_ref().unwrap())
        );
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_during_commit_authorization_waits_and_rolls_back() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        let authorization_started = Arc::new(Notify::new());
        let release_authorization = TestCommitGate::new();
        let hook_entered = release_authorization.entered.clone();
        let authorize_started = authorization_started.clone();
        let authorize_release = release_authorization.clone();
        let replace = tokio::spawn({
            let state = state.clone();
            let key = key.clone();
            async move {
                state
                    .channel_manager
                    .validate_and_replace_route_with_commit(
                        &state,
                        &key,
                        &state.config.channels[0].clone(),
                        async || {
                            let record = route_record(1, false);
                            let prepared = state
                                .channel_manager
                                .credential_store()
                                .unwrap()
                                .prepare_write(&key, 0, &record)?;
                            Ok((record, prepared))
                        },
                        async || Ok(()),
                        Some(Arc::new(move || {
                            authorize_started.notify_one();
                            authorize_release.wait();
                            anyhow::bail!("fake permit revoked while request was cancelled")
                        })),
                    )
                    .await
            }
        });
        authorization_started.notified().await;
        hook_entered.notified().await;
        replace.abort();
        assert!(replace.await.unwrap_err().is_cancelled());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(state.channel_admission.policy(&key), QueuePolicy::Hold);
        release_authorization.release();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if state.channel_admission.policy(&key) == QueuePolicy::Accept {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled authorization did not finish and roll back");
        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.state, before.state);
        assert!(
            before
                .tx
                .as_ref()
                .unwrap()
                .same_channel(after.tx.as_ref().unwrap())
        );
        assert!(
            state
                .channel_manager
                .credential_store()
                .unwrap()
                .load(&key)?
                .is_none()
        );
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn validation_failure_runs_after_draining_and_restores_the_old_route() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        let channel = ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        };
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let error = state
            .channel_manager
            .replace_route(&state, &key, &channel, &record, prepared, async || {
                assert_eq!(
                    state.channels.read().await.get(&key).unwrap().state,
                    ChannelState::Draining
                );
                anyhow::bail!("test validation failure")
            })
            .await
            .expect_err("validation must fail");
        assert_eq!(error.kind, RouteUpdateErrorKind::Validation);
        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.state, before.state);
        assert!(after.tx.is_some());
        assert!(
            before
                .tx
                .as_ref()
                .unwrap()
                .same_channel(after.tx.as_ref().unwrap())
        );

        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deferred_prepare_validation_failure_restores_the_old_binding() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        let channel = ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        };
        let error = state
            .channel_manager
            .validate_and_replace_route(
                &state,
                &key,
                &channel,
                async || {
                    assert_eq!(
                        state.channels.read().await.get(&key).unwrap().state,
                        ChannelState::Draining
                    );
                    let record = route_record(1, false);
                    let _write = state
                        .channel_manager
                        .credential_store()
                        .unwrap()
                        .prepare_write(&key, 0, &record)?;
                    anyhow::bail!("test credential validation failed")
                },
                async || Ok(()),
            )
            .await
            .expect_err("prepare must fail");
        assert_eq!(error.kind, RouteUpdateErrorKind::Validation);
        assert!(
            state
                .channel_manager
                .credential_store()
                .unwrap()
                .load(&key)?
                .is_none()
        );
        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.state, before.state);
        assert!(after.tx.is_some());
        assert!(
            before
                .tx
                .as_ref()
                .unwrap()
                .same_channel(after.tx.as_ref().unwrap())
        );

        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hold_supervisor_does_not_publish_init_completed_during_gate() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(HoldRaceAdapter::new(Vec::new()));
        let supervisor = spawn_supervisor_for_generation(
            state.clone(),
            adapter.clone(),
            key.clone(),
            1,
            Duration::from_secs(2),
        );
        tokio::time::timeout(Duration::from_secs(2), adapter.init_started.notified())
            .await
            .expect("second init did not start");

        state.channel_admission.stop(&key, QueuePolicy::Hold);
        adapter.release_init.notify_one();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            state.channels.read().await.get(&key).unwrap().state,
            ChannelState::Connecting
        );
        assert!(
            state.channels.read().await.get(&key).unwrap().tx.is_none(),
            "Hold must not publish a new sender"
        );
        assert!(!supervisor.handle.is_finished());

        state.channel_admission.open(&key);
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let live_tx = state
            .channels
            .read()
            .await
            .get(&key)
            .and_then(|handle| handle.tx.clone())
            .expect("sender published after rollback");
        assert!(!live_tx.is_closed());
        shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hold_terminal_init_error_waits_for_rollback_then_reconnects() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(HoldRaceAdapter::new(vec![Err(ChannelError::new(
            ChannelErrorKind::Authentication,
            "fake terminal init error",
        ))]));
        let mut supervisor = spawn_supervisor_for_generation(
            state.clone(),
            adapter.clone(),
            key.clone(),
            1,
            Duration::from_secs(2),
        );
        tokio::time::timeout(Duration::from_secs(2), adapter.init_started.notified())
            .await
            .expect("second init did not start");
        state.channel_admission.stop(&key, QueuePolicy::Hold);
        adapter.release_init.notify_one();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!supervisor.handle.is_finished());
        assert_ne!(
            state.channels.read().await.get(&key).unwrap().state,
            ChannelState::Error
        );

        state.channel_admission.open(&key);
        wait_channel_state(&state, &key, ChannelState::Error).await;
        tokio::time::timeout(Duration::from_secs(1), &mut supervisor.handle)
            .await?
            .expect("supervisor panicked");
        assert_eq!(
            state.channels.read().await.get(&key).unwrap().last_error,
            Some(ChannelErrorKind::Authentication)
        );

        let adapter = Arc::new(HoldRaceAdapter::new(Vec::new()));
        let supervisor = spawn_supervisor_for_generation(
            state.clone(),
            adapter.clone(),
            key.clone(),
            1,
            Duration::from_secs(2),
        );
        tokio::time::timeout(Duration::from_secs(2), adapter.init_started.notified())
            .await
            .expect("recovery init did not start");
        adapter.release_init.notify_one();
        wait_channel_state(&state, &key, ChannelState::Online).await;
        shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn validation_failure_after_disconnect_never_restores_dead_sender() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        register_channel(&state, &key, ChannelState::Connecting).await;
        let adapter = Arc::new(ScriptedAdapter::new(Vec::new(), Vec::new()));
        let supervisor = spawn_supervisor_for_generation(
            state.clone(),
            adapter.clone(),
            key.clone(),
            1,
            Duration::from_secs(2),
        );
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let replace_state = state.clone();
        let replace_key = key.clone();
        let channel = state.config.channels[0].clone();
        let mut replace = tokio::spawn(async move {
            replace_state
                .channel_manager
                .replace_route(
                    &replace_state,
                    &replace_key,
                    &channel,
                    &record,
                    prepared,
                    async move || {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        adapter
                            .event_sender()
                            .send(ChannelEvent::Disconnected(ChannelError::new(
                                ChannelErrorKind::Unavailable,
                                "connection lost during validation",
                            )))
                            .expect("send disconnect");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        anyhow::bail!("fake validation rejection")
                    },
                )
                .await
                .map_err(|error| error.kind)
        });
        wait_channel_state(&state, &key, ChannelState::Draining).await;
        let old_tx = state
            .channels
            .read()
            .await
            .get(&key)
            .and_then(|handle| handle.tx.clone())
            .expect("sender preserved during Hold");
        drop(old_tx);
        let error = tokio::time::timeout(Duration::from_secs(2), &mut replace)
            .await?
            .expect("replace task panicked")
            .expect_err("validation must fail");
        assert_eq!(error, RouteUpdateErrorKind::Validation);
        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.generation, 1);
        assert_eq!(after.state, ChannelState::Reconnecting);
        assert!(after.tx.is_none());
        wait_channel_state(&state, &key, ChannelState::Online).await;
        shutdown_all(&state, vec![supervisor], Duration::from_secs(2)).await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_during_validation_restores_sender_and_releases_gate() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        let channel = state.config.channels[0].clone();
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let validation_started = Arc::new(Notify::new());
        let replace = tokio::spawn({
            let state = state.clone();
            let key = key.clone();
            let channel = channel.clone();
            let validation_started = validation_started.clone();
            async move {
                let validation_state = state.clone();
                let validation_key = key.clone();
                state
                    .channel_manager
                    .replace_route(&state, &key, &channel, &record, prepared, async move || {
                        assert_eq!(
                            validation_state
                                .channels
                                .read()
                                .await
                                .get(&validation_key)
                                .unwrap()
                                .state,
                            ChannelState::Draining
                        );
                        validation_started.notify_one();
                        std::future::pending::<()>().await;
                        Ok(())
                    })
                    .await
            }
        });
        validation_started.notified().await;
        replace.abort();
        assert!(replace.await.unwrap_err().is_cancelled());

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if state.channel_admission.policy(&key) == QueuePolicy::Accept {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled replacement did not reopen admission");
        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.state, before.state);
        assert!(
            before
                .tx
                .as_ref()
                .unwrap()
                .same_channel(after.tx.as_ref().unwrap())
        );
        assert!(
            state
                .channel_manager
                .credential_store()
                .unwrap()
                .load(&key)?
                .is_none()
        );
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_after_commit_finishes_forward_recovery() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let committed = Arc::new(Notify::new());
        let release_commit = TestCommitGate::new();
        let hook_entered = release_commit.entered.clone();
        state.channel_manager.set_test_commit_hook(Arc::new({
            let committed = committed.clone();
            let release_commit = release_commit.clone();
            move |phase| match phase {
                CommitHookPhase::Before => {}
                CommitHookPhase::After => {
                    committed.notify_one();
                    release_commit.wait();
                }
            }
        }));
        let channel = state.config.channels[0].clone();
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let replace = tokio::spawn({
            let state = state.clone();
            let key = key.clone();
            async move {
                state
                    .channel_manager
                    .replace_route(&state, &key, &channel, &record, prepared, async || Ok(()))
                    .await
            }
        });
        committed.notified().await;
        hook_entered.notified().await;
        replace.abort();
        assert!(replace.await.unwrap_err().is_cancelled());
        // commit 已返回但恢复任务未收到：请求取消不能留下永久 Hold/DRAINING。
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            state.channels.read().await.get(&key).unwrap().state,
            ChannelState::Draining
        );
        release_commit.release();
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let handle = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(handle.generation, 2);
        assert!(handle.tx.as_ref().is_some_and(|tx| !tx.is_closed()));
        assert_eq!(state.channel_admission.policy(&key), QueuePolicy::Accept);
        assert_eq!(
            state
                .channel_manager
                .credential_store()
                .unwrap()
                .load(&key)?
                .expect("committed record")
                .revision,
            1
        );
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn committed_forward_preserves_qr_created_for_new_revision() -> Result<()> {
        const NEW_REVISION: u64 = 1;
        struct ReleaseCommitOnDrop<'a>(&'a TestCommitGate);

        impl Drop for ReleaseCommitOnDrop<'_> {
            fn drop(&mut self) {
                self.0.release();
            }
        }

        let key = RouteKey::new("mock", "test");
        let qr = QrTestServer::start().await;
        let (mut state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.qq_login = Arc::new(
            crate::qq::login::LoginManager::new()
                .with_bind_endpoints(qr.create_url.clone(), qr.poll_url.clone()),
        );
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let committed = Arc::new(Notify::new());
        let release_commit = TestCommitGate::new();
        let release_on_drop = ReleaseCommitOnDrop(&release_commit);
        let hook_entered = release_commit.entered.clone();
        state.channel_manager.set_test_commit_hook(Arc::new({
            let committed = committed.clone();
            let release_commit = release_commit.clone();
            move |phase| match phase {
                CommitHookPhase::Before => {}
                CommitHookPhase::After => {
                    committed.notify_one();
                    release_commit.wait();
                }
            }
        }));
        let channel = state.config.channels[0].clone();
        let record = route_record(NEW_REVISION, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        // After 门禁位于 rename 之后、forward 之前，确保新 QR 恰好命中旧清理的边界。
        let replace = tokio::spawn({
            let state = state.clone();
            let key = key.clone();
            async move {
                state
                    .channel_manager
                    .replace_route(&state, &key, &channel, &record, prepared, async || Ok(()))
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            committed.notified().await;
            hook_entered.notified().await;
        })
        .await
        .expect("commit hook did not reach After");
        assert_eq!(
            state
                .channel_manager
                .credential_store()
                .unwrap()
                .load(&key)?
                .expect("record renamed before After hook")
                .revision,
            NEW_REVISION
        );
        let view = state
            .qq_login
            .create(
                key.clone(),
                "test-session".to_owned(),
                NEW_REVISION,
                "rust-im-gateway",
                None,
            )
            .await?;
        assert_eq!(view.status, crate::qq::login::QrStatus::Waiting);
        drop(release_on_drop);
        let generation = tokio::time::timeout(Duration::from_secs(3), replace)
            .await
            .expect("committed forward did not finish")?
            .expect("replacement task panicked");
        assert_eq!(generation, 2);
        let view = state
            .qq_login
            .view(&key, "test-session", NEW_REVISION)
            .await?
            .expect("new QR must survive committed forward");
        assert_eq!(view.status, crate::qq::login::QrStatus::Waiting);
        tokio::time::timeout(Duration::from_secs(4), async {
            while qr.poll_arrivals() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("new QR poller was aborted during committed forward");
        let view = state
            .qq_login
            .view(&key, "test-session", NEW_REVISION)
            .await?
            .expect("new QR must remain active after polling");
        assert_eq!(view.status, crate::qq::login::QrStatus::Waiting);

        state.qq_login.shutdown().await;
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        qr.shutdown().await;
        Ok(())
    }

    async fn assert_scan_state_forward_cancels_stale_revision_qr(
        abort_replace: bool,
    ) -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let qr = QrTestServer::start().await;
        let (mut state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.qq_login = Arc::new(
            crate::qq::login::LoginManager::new()
                .with_bind_endpoints(qr.create_url.clone(), qr.poll_url.clone()),
        );
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        state
            .qq_login
            .create(
                key.clone(),
                "test-session".to_owned(),
                0,
                "rust-im-gateway",
                None,
            )
            .await?;
        // 自动提交捕获的是隔离状态；前向恢复必须经弱引用回到真实管理器。
        let scan_state = state.for_scan_submission();
        assert!(!Arc::ptr_eq(&scan_state.qq_login, &state.qq_login));
        assert!(Arc::ptr_eq(
            &scan_state.qq_login_for_route_cleanup(),
            &state.qq_login
        ));

        let committed = Arc::new(Notify::new());
        let release_commit = TestCommitGate::new();
        let hook_entered = release_commit.entered.clone();
        state.channel_manager.set_test_commit_hook(Arc::new({
            let committed = committed.clone();
            let release_commit = release_commit.clone();
            move |phase| match phase {
                CommitHookPhase::Before => {}
                CommitHookPhase::After => {
                    committed.notify_one();
                    release_commit.wait();
                }
            }
        }));
        let channel = state.config.channels[0].clone();
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let replace = tokio::spawn({
            let state = scan_state.clone();
            let key = key.clone();
            async move {
                state
                    .channel_manager
                    .replace_route(&state, &key, &channel, &record, prepared, async || Ok(()))
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            committed.notified().await;
            hook_entered.notified().await;
        })
        .await
        .expect("commit hook did not reach After");

        // 固定复审时序：创建请求已读取旧 revision；旧任务随后失去活动资格，
        // 新二维码仍以旧 revision 创建，而提交已经完成 rename、前向恢复尚未开始。
        qr.expire_polls();
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                if state
                    .qq_login
                    .view(&key, "test-session", 0)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|view| view.status == crate::qq::login::QrStatus::Expired)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("old QR task did not expire");
        let stale = state
            .qq_login
            .create(
                key.clone(),
                "test-session".to_owned(),
                0,
                "rust-im-gateway",
                None,
            )
            .await?;
        assert_eq!(stale.status, crate::qq::login::QrStatus::Waiting);
        if abort_replace {
            replace.abort();
            assert!(replace.await.unwrap_err().is_cancelled());
            release_commit.release();
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let handle = state.channels.read().await.get(&key).cloned().unwrap();
                    if handle.generation == 2
                        && state.channel_admission.policy(&key) == QueuePolicy::Accept
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("cancelled committed forward did not finish");
        } else {
            release_commit.release();
            let generation = tokio::time::timeout(Duration::from_secs(3), replace)
                .await
                .expect("committed forward did not finish")?
                .expect("replacement task panicked");
            assert_eq!(generation, 2);
        }
        assert!(
            state
                .qq_login
                .view(&key, "test-session", 0)
                .await?
                .is_none(),
            "scan-state forward must cancel a stale revision QR in the real manager"
        );
        let replacement = state
            .qq_login
            .create(
                key.clone(),
                "test-session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await?;
        assert_eq!(replacement.status, crate::qq::login::QrStatus::Waiting);
        // 清理完成后才进入的旧 revision 创建请求也必须被管理器下界拒绝。
        let stale_create = state
            .qq_login
            .create(
                key.clone(),
                "test-session".to_owned(),
                0,
                "rust-im-gateway",
                None,
            )
            .await
            .expect_err("late stale revision create must be rejected");
        assert_eq!(stale_create.kind, ChannelErrorKind::Rejected);
        assert!(Arc::ptr_eq(
            &scan_state.qq_login_for_route_cleanup(),
            &state.qq_login
        ));

        state.qq_login.shutdown().await;
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        qr.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn committed_forward_from_scan_state_cancels_stale_revision_qr() -> Result<()> {
        assert_scan_state_forward_cancels_stale_revision_qr(false).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn canceled_scan_state_forward_cancels_stale_revision_qr() -> Result<()> {
        assert_scan_state_forward_cancels_stale_revision_qr(true).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recovery_failure_still_cancels_qr_from_the_previous_revision() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let qr = QrTestServer::start().await;
        let (mut state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.qq_login = Arc::new(
            crate::qq::login::LoginManager::new()
                .with_bind_endpoints(qr.create_url.clone(), qr.poll_url.clone()),
        );
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let view = state
            .qq_login
            .create(
                key.clone(),
                "test-session".to_owned(),
                0,
                "rust-im-gateway",
                None,
            )
            .await?;
        assert_eq!(view.status, crate::qq::login::QrStatus::Waiting);

        // 正式记录已经改名后，若恢复队列失败，也必须清理旧 revision 的扫码任务。
        let channel = state.config.channels[0].clone();
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        // 关闭连接池让 recover_route_jobs 确定性失败，同时保持 SQLite 文件可读。
        state.pool.close().await;
        let error = state
            .channel_manager
            .replace_route(&state, &key, &channel, &record, prepared, async || Ok(()))
            .await
            .expect_err("route recovery failure must be reported");
        assert!(matches!(error.kind, RouteUpdateErrorKind::Recovery));
        assert_eq!(
            state
                .channel_manager
                .credential_store()
                .unwrap()
                .load(&key)?
                .expect("record renamed before recovery")
                .revision,
            1
        );
        assert!(
            state
                .qq_login
                .view(&key, "test-session", 0)
                .await?
                .is_none(),
            "recovery failure must not leave the previous revision QR occupying the task slot"
        );
        let replacement = state
            .qq_login
            .create(
                key.clone(),
                "test-session".to_owned(),
                1,
                "rust-im-gateway",
                None,
            )
            .await?;
        assert_eq!(replacement.status, crate::qq::login::QrStatus::Waiting);

        state.qq_login.shutdown().await;
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        qr.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_during_commit_waits_for_result_and_restores_old_route() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        let commit_started = Arc::new(Notify::new());
        let release_commit = TestCommitGate::new();
        let hook_entered = release_commit.entered.clone();
        state.channel_manager.set_test_commit_hook(Arc::new({
            let commit_started = commit_started.clone();
            let release_commit = release_commit.clone();
            move |phase| match phase {
                CommitHookPhase::Before => {
                    commit_started.notify_one();
                    release_commit.wait();
                }
                CommitHookPhase::After => {}
            }
        }));
        let channel = state.config.channels[0].clone();
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        // 先制造未提交错误；release 后 commit 会失败，验证取消也必须等结果再回滚。
        state
            .channel_manager
            .credential_store()
            .unwrap()
            .prepare_write(&key, 0, &record)?
            .commit()?;
        let replace = tokio::spawn({
            let state = state.clone();
            let key = key.clone();
            async move {
                state
                    .channel_manager
                    .replace_route(&state, &key, &channel, &record, prepared, async || Ok(()))
                    .await
            }
        });
        commit_started.notified().await;
        hook_entered.notified().await;
        replace.abort();
        assert!(replace.await.unwrap_err().is_cancelled());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(state.channel_admission.policy(&key), QueuePolicy::Hold);
        release_commit.release();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if state.channel_admission.policy(&key) == QueuePolicy::Accept {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled commit did not finish and roll back");
        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.state, before.state);
        assert!(
            before
                .tx
                .as_ref()
                .unwrap()
                .same_channel(after.tx.as_ref().unwrap())
        );
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_during_forward_stop_finishes_recovery() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        register_channel(&state, &key, ChannelState::Online).await;
        let (tx, mut rx) = mpsc::channel(1);
        state.channels.write().await.get_mut(&key).unwrap().tx = Some(tx);
        let release_supervisor = Arc::new(Notify::new());
        let old_supervisor = ChannelSupervisor {
            adapter: Arc::new(NoopAdapter {
                calls: AtomicUsize::new(0),
            }),
            key: key.clone(),
            handle: tokio::spawn({
                let release_supervisor = release_supervisor.clone();
                async move { release_supervisor.notified().await }
            }),
        };
        state.channel_manager.routes.lock().unwrap().insert(
            key.clone(),
            ManagedRoute {
                supervisor: Some(old_supervisor),
            },
        );
        let channel = state.config.channels[0].clone();
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let replace = tokio::spawn({
            let state = state.clone();
            let key = key.clone();
            async move {
                state
                    .channel_manager
                    .replace_route(&state, &key, &channel, &record, prepared, async || Ok(()))
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if state.channel_admission.policy(&key) == QueuePolicy::Drop
                    && state.channels.read().await.get(&key).unwrap().generation == 2
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("replacement did not enter forward stop");
        replace.abort();
        assert!(replace.await.unwrap_err().is_cancelled());
        release_supervisor.notify_one();
        wait_channel_state(&state, &key, ChannelState::Online).await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while rx.recv().await.is_some() {}
        })
        .await
        .expect("old sender was not closed");
        assert_eq!(state.channel_admission.policy(&key), QueuePolicy::Accept);
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn manager_preserves_rate_limits_across_generation_changes() -> Result<()> {
        let key = RouteKey::new("qq", "qq-test");
        let (state, _directory) = file_state(qq_test_config()).await;
        let limiter = state.channel_manager.rate_limiter(&key);
        limiter.try_acquire(&crate::qq::targets::Target::C2c("user".into()))?;
        let adapter = crate::qq::QqAdapter::with_shared_limiter(
            &qq_test_config(),
            zeroize::Zeroizing::new("FAKE_QQ_APP_SECRET_NOT_REAL_0001".into()),
            Arc::clone(&limiter),
        )?;
        assert!(adapter.admission("c2c:user").await.is_some());
        assert!(adapter.admission("group:group").await.is_none());
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn committed_forward_during_shutdown_never_restores_old_generation() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        let committed = Arc::new(Notify::new());
        let release_commit = TestCommitGate::new();
        let hook_entered = release_commit.entered.clone();
        state.channel_manager.set_test_commit_hook(Arc::new({
            let committed = committed.clone();
            let release_commit = release_commit.clone();
            move |phase| match phase {
                CommitHookPhase::Before => {}
                CommitHookPhase::After => {
                    committed.notify_one();
                    release_commit.wait();
                }
            }
        }));
        let channel = state.config.channels[0].clone();
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let replace = tokio::spawn({
            let state = state.clone();
            let key = key.clone();
            async move {
                state
                    .channel_manager
                    .replace_route(&state, &key, &channel, &record, prepared, async || Ok(()))
                    .await
            }
        });
        committed.notified().await;
        hook_entered.notified().await;
        state.begin_shutdown();
        release_commit.release();
        replace.await.expect("committed forward must finish")?;
        let handle = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(handle.generation, 2);
        assert!(handle.tx.is_none());
        assert_eq!(handle.state, ChannelState::Connecting);
        assert_eq!(state.channel_admission.policy(&key), QueuePolicy::Drop);
        assert!(state.channel_adapters.read().await.get(&key).is_none());
        assert_eq!(
            state
                .channel_manager
                .credential_store()
                .unwrap()
                .load(&key)?
                .expect("committed record")
                .revision,
            1
        );
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn generation_overflow_restores_sender_and_gate() -> Result<()> {
        let key = RouteKey::new("mock", "test");
        let (state, _directory) = file_state(ChannelConfig {
            account: "test".to_owned(),
            ..ChannelConfig::default()
        })
        .await;
        state.channel_manager.start_all(&state).await?;
        wait_channel_state(&state, &key, ChannelState::Online).await;
        state
            .channels
            .write()
            .await
            .get_mut(&key)
            .unwrap()
            .generation = u64::MAX;
        let before = state.channels.read().await.get(&key).cloned().unwrap();
        let record = route_record(1, false);
        let prepared = state
            .channel_manager
            .prepare_route_write(&state, &key, &record)
            .await?;
        let error = state
            .channel_manager
            .replace_route(
                &state,
                &key,
                &state.config.channels[0].clone(),
                &record,
                prepared,
                async || Ok(()),
            )
            .await
            .expect_err("generation overflow must fail");
        assert_eq!(error.kind, RouteUpdateErrorKind::Start);
        let after = state.channels.read().await.get(&key).cloned().unwrap();
        assert_eq!(after.state, before.state);
        assert!(
            before
                .tx
                .as_ref()
                .unwrap()
                .same_channel(after.tx.as_ref().unwrap())
        );
        assert_eq!(state.channel_admission.policy(&key), QueuePolicy::Accept);
        state
            .channels
            .write()
            .await
            .get_mut(&key)
            .unwrap()
            .generation = 1;
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
        Ok(())
    }

    async fn wait_for_job_state(pool: &SqlitePool, job_id: &str, expected: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let (state,): (String,) =
                sqlx::query_as("SELECT state FROM outbound_jobs WHERE id = ?")
                    .bind(job_id)
                    .fetch_one(pool)
                    .await
                    .expect("read job state");
            if state == expected {
                return;
            }
            assert!(
                tokio::time::Instant::now() <= deadline,
                "job did not reach {expected}, last state: {state}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn wait_channel_state(state: &AppState, key: &RouteKey, expected: ChannelState) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let current = state
                .channels
                .read()
                .await
                .get(key)
                .map(|handle| handle.state);
            if current == Some(expected) {
                return;
            }
            assert!(
                tokio::time::Instant::now() <= deadline,
                "channel did not reach {expected:?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn wait_atomic(counter: &AtomicUsize, expected: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while counter.load(Ordering::SeqCst) != expected {
            assert!(
                tokio::time::Instant::now() <= deadline,
                "counter did not reach {expected}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
