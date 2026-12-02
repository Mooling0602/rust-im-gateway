//! 进程内上游通道：适配器、启动与发送 worker。

pub mod mock;

use std::{panic::AssertUnwindSafe, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use futures_util::FutureExt;
use tokio::{
    sync::{broadcast, mpsc},
    task::JoinHandle,
};

use crate::{
    config::{ChannelConfig, valid_account, valid_platform},
    state::{
        AppState, ChannelCommand, ChannelHandle, ChannelState, GatewayEvent, RouteKey,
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

/// 一个通道的 supervisor 与 adapter 句柄，供停机超时后主动取消并关闭。
pub struct ChannelSupervisor {
    adapter: Arc<dyn ChannelAdapter>,
    key: RouteKey,
    handle: JoinHandle<()>,
}

/// adapter 已脱敏的通道错误；禁止携带凭据、目标 ID、消息正文或原始响应。
#[derive(Clone, Debug)]
pub struct ChannelError {
    pub kind: ChannelErrorKind,
    pub detail: Option<String>,
}

impl ChannelError {
    /// 构造带可诊断说明的错误。
    pub fn new(kind: ChannelErrorKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            detail: Some(detail.into()),
        }
    }

    /// 构造不含详细说明的错误。
    pub fn bare(kind: ChannelErrorKind) -> Self {
        Self { kind, detail: None }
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
pub trait ChannelAdapter: Send + Sync {
    /// 订阅运行时事件；必须在 `init` 前可调用，并返回覆盖新会话的稳定流。
    /// 无连接平台默认不产生事件；有状态适配器应在构造时创建事件通道。
    fn events(&self) -> Option<broadcast::Receiver<ChannelEvent>> {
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
    match config.adapter.as_str() {
        "mock" => Ok(Arc::new(mock::MockAdapter::new(config.clone()))),
        other => bail!(
            "unknown channel adapter `{other}` for {}/{}",
            config.platform,
            config.account
        ),
    }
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

        if channel.enabled {
            let handle = ChannelHandle {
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
            supervisors.push(spawn_supervisor(state.clone(), adapter, key, init_timeout));
        } else {
            let handle = ChannelHandle {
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
    let supervisor_adapter = Arc::clone(&adapter);
    let supervisor_key = key.clone();
    let handle = tokio::spawn(async move {
        let mut backoff = Duration::from_secs(1);
        let shutdown = state.shutdown_receiver();
        loop {
            // 先订阅再初始化，覆盖“init 刚成功就断线”的窗口；初始化失败时
            // 丢弃这次订阅，下次重试重新订阅，避免把旧会话事件带入新连接。
            let mut events = adapter.events();
            set_channel_state(&state, &key, ChannelState::Connecting, None).await;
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
                    set_channel_state(&state, &key, ChannelState::Error, Some(error.kind)).await;
                    return;
                }
                set_channel_state(&state, &key, ChannelState::Reconnecting, Some(error.kind)).await;
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = wait_for_shutdown(state.shutdown_receiver()) => {
                        return;
                    }
                }
                backoff = (backoff * 2).min(Duration::from_secs(30));
                continue;
            }
            let (tx, rx) = mpsc::channel(256);
            {
                let mut channels = state.channels.write().await;
                let Some(handle) = channels.get_mut(&key) else {
                    break;
                };
                if state.is_shutting_down() {
                    handle.state = ChannelState::Draining;
                    drop(channels);
                    close_adapter(&adapter, &key).await;
                    return;
                }
                handle.state = ChannelState::Online;
                handle.tx = Some(tx);
                handle.connected_at = now_ms();
                handle.last_seen_at = now_ms();
            }
            // worker 由 supervisor 拥有：supervisor 被取消时，守卫会同步 abort
            // worker，避免孤儿发送与后续 adapter.shutdown 并发执行。
            let mut worker = WorkerGuard(tokio::task::spawn(run_worker(
                state.clone(),
                adapter.clone(),
                key.clone(),
                rx,
            )));
            enum StopReason {
                Shutdown,
                Worker(ChannelError),
                Disconnected(ChannelError),
            }
            let reason = tokio::select! {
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
                        Err(_) => ChannelError::new(
                            ChannelErrorKind::Internal,
                            "channel event stream closed",
                        ),
                    };
                    StopReason::Disconnected(error)
                }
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
                    tracing::error!(
                        platform = %key.platform,
                        account = %key.account,
                        error = %error,
                        "channel worker stopped"
                    );
                    set_channel_state(&state, &key, ChannelState::Error, Some(error.kind)).await;
                    close_adapter(&adapter, &key).await;
                }
                StopReason::Disconnected(error) => {
                    tracing::warn!(
                        platform = %key.platform,
                        account = %key.account,
                        error = %error,
                        "channel disconnected"
                    );
                    let retryable = error.kind.is_retryable();
                    let next = if retryable {
                        ChannelState::Reconnecting
                    } else {
                        ChannelState::Error
                    };
                    set_channel_state(&state, &key, next, Some(error.kind)).await;
                    worker.0.abort();
                    let _ = (&mut worker.0).await;
                    close_adapter(&adapter, &key).await;
                    if !retryable {
                        return;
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
        close_adapter(&adapter, &key).await;
    });
    ChannelSupervisor {
        adapter: supervisor_adapter,
        key: supervisor_key,
        handle,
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
    next: ChannelState,
    last_error: Option<ChannelErrorKind>,
) {
    if let Some(handle) = state.channels.write().await.get_mut(key) {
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
    mut rx: mpsc::Receiver<ChannelCommand>,
) {
    run_worker_with_receiver(state, adapter, key, &mut rx).await;
}

async fn run_worker_with_receiver(
    state: AppState,
    adapter: Arc<dyn ChannelAdapter>,
    key: RouteKey,
    rx: &mut mpsc::Receiver<ChannelCommand>,
) {
    // 停机时发送端被丢弃：这里把队列完整排空，直到 recv 返回 None 才退出，
    // 不因关闭广播提前放弃，保证预算内的排队任务全部完成发送。
    while let Some(ChannelCommand::Send {
        job_id,
        client_token_id,
        dispatch_token,
        target,
        payload,
    }) = rx.recv().await
    {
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
        match started {
            Ok(result) if result.rows_affected() == 1 => {}
            Ok(_) => {
                tracing::debug!(job_id = %job_id, "claim moved on before send; command dropped");
                continue;
            }
            Err(err) => {
                tracing::error!(job_id = %job_id, error = %err, "mark send start failed; skip send");
                continue;
            }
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
            if let Some(handle) = channels.get_mut(&key) {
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
                    if let Some(handle) = channels.get_mut(&key) {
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
            atomic::{AtomicUsize, Ordering},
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

    async fn register_channel(state: &AppState, key: &RouteKey, channel_state: ChannelState) {
        state.channels.write().await.insert(
            key.clone(),
            ChannelHandle {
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
            build_adapter(&config).expect("known adapter must build");
        }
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
        let adapter = Arc::new(ControlledAdapter {
            calls: AtomicUsize::new(0),
            first_started: Notify::new(),
            release_first: Notify::new(),
        });
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, rx));

        tx.send(ChannelCommand::Send {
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
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, rx));

        tx.send(ChannelCommand::Send {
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
        let adapter = Arc::new(ScriptedAdapter::new(
            Vec::new(),
            vec![SendOutcome::Retryable {
                error: ChannelError::new(ChannelErrorKind::RateLimited, "slow down"),
                retry_after: Some(Duration::from_secs(2)),
            }],
        ));
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, rx));
        let before = now_ms();
        tx.send(ChannelCommand::Send {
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
        let adapter = Arc::new(ScriptedAdapter::new(
            Vec::new(),
            vec![SendOutcome::Retryable {
                error: ChannelError::new(ChannelErrorKind::Unavailable, "still unavailable"),
                retry_after: None,
            }],
        ));
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, rx));
        tx.send(ChannelCommand::Send {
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
        let adapter = Arc::new(BlockingSendAdapter {
            started: Notify::new(),
            calls: AtomicUsize::new(0),
            shutdown_calls: AtomicUsize::new(0),
        });
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, rx));
        tx.send(ChannelCommand::Send {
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
        let adapter = Arc::new(ControlledAdapter {
            calls: AtomicUsize::new(0),
            first_started: Notify::new(),
            release_first: Notify::new(),
        });
        let worker = tokio::spawn(run_worker(state.clone(), adapter.clone(), key, rx));
        tx.send(ChannelCommand::Send {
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
}
