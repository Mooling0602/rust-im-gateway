//! 进程内上游通道：适配器、启动与发送 worker。

pub mod mock;

use std::{panic::AssertUnwindSafe, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use futures_util::FutureExt;
use tokio::{sync::mpsc, task::JoinHandle};

use crate::{
    config::{ChannelConfig, valid_account, valid_platform},
    state::{
        AppState, ChannelCommand, ChannelHandle, ChannelState, GatewayEvent, RouteKey,
        wait_for_shutdown,
    },
    timeutil::now_ms,
};

/// 单次上游发送结果。
#[derive(Clone, Debug)]
pub struct SendOutcome {
    pub ok: bool,
    pub detail: Option<String>,
}

/// 上游平台适配器。
#[async_trait]
pub trait ChannelAdapter: Send + Sync {
    /// 发送一条文本消息；payload 是网关解密后的 JSON 字节。
    async fn send(&self, target: &str, payload: &[u8]) -> Result<SendOutcome>;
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
/// 返回每个通道 supervisor 的任务句柄，供停机时有界排空。
pub async fn start_all(state: &AppState) -> Result<Vec<JoinHandle<()>>> {
    let mut supervisors = Vec::new();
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
        let now = now_ms();

        if channel.enabled {
            let (tx, rx) = mpsc::channel(256);
            let handle = ChannelHandle {
                platform: channel.platform.clone(),
                account: channel.account.clone(),
                display_name: channel.display_name.clone(),
                state: ChannelState::Online,
                tx: Some(tx),
                connected_at: now,
                last_seen_at: now,
            };
            let mut channels = state.channels.write().await;
            if channels.insert(key.clone(), handle).is_some() {
                bail!("duplicate channel route {}/{}", key.platform, key.account);
            }
            drop(channels);
            supervisors.push(spawn_supervisor(state.clone(), adapter, key, rx));
        } else {
            let handle = ChannelHandle {
                platform: channel.platform.clone(),
                account: channel.account.clone(),
                display_name: channel.display_name.clone(),
                state: ChannelState::Disabled,
                tx: None,
                connected_at: now,
                last_seen_at: now,
            };
            let mut channels = state.channels.write().await;
            if channels.insert(key.clone(), handle).is_some() {
                bail!("duplicate channel route {}/{}", key.platform, key.account);
            }
        }
    }
    Ok(supervisors)
}

/// 监督一个通道 worker；worker 退出或 panic 后标记 ERROR、退避并重建队列。
fn spawn_supervisor(
    state: AppState,
    adapter: Arc<dyn ChannelAdapter>,
    key: RouteKey,
    initial_rx: mpsc::Receiver<ChannelCommand>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut rx = initial_rx;
        let mut backoff = Duration::from_secs(1);
        loop {
            let outcome =
                AssertUnwindSafe(run_worker(state.clone(), adapter.clone(), key.clone(), rx))
                    .catch_unwind()
                    .await;
            match outcome {
                Ok(()) => tracing::error!(
                    platform = %key.platform,
                    account = %key.account,
                    "channel worker exited"
                ),
                Err(_) => tracing::error!(
                    platform = %key.platform,
                    account = %key.account,
                    "channel worker panicked"
                ),
            }
            // 进程关闭导致的退出是预期行为：不记错误，也不再重建队列。
            if state.is_shutting_down() {
                tracing::info!(
                    platform = %key.platform,
                    account = %key.account,
                    "channel stopped for shutdown"
                );
                return;
            }
            mark_channel_error(&state, &key).await;
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = wait_for_shutdown(state.shutdown_receiver()) => return,
            }
            backoff = (backoff * 2).min(Duration::from_secs(30));

            let (tx, new_rx) = mpsc::channel(256);
            let mut channels = state.channels.write().await;
            let Some(handle) = channels.get_mut(&key) else {
                break;
            };
            handle.state = ChannelState::Online;
            handle.tx = Some(tx);
            handle.connected_at = now_ms();
            handle.last_seen_at = now_ms();
            drop(channels);
            rx = new_rx;
        }
    })
}

/// 把通道标记为 ERROR 并关闭旧队列，dispatcher 会保持任务在 QUEUED。
async fn mark_channel_error(state: &AppState, key: &RouteKey) {
    if let Some(handle) = state.channels.write().await.get_mut(key) {
        handle.state = ChannelState::Error;
        handle.tx = None;
    }
}

/// 每个通道一个串行发送 worker，避免调度器直接等待上游网络。
async fn run_worker(
    state: AppState,
    adapter: Arc<dyn ChannelAdapter>,
    key: RouteKey,
    mut rx: mpsc::Receiver<ChannelCommand>,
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
        let claim: Option<(i64,)> = match sqlx::query_as(
            "SELECT expires_at FROM outbound_jobs \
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
        let Some((expires_at,)) = claim else {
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
        let started = sqlx::query(
            "UPDATE outbound_jobs SET send_started_at = ? \
             WHERE id = ? AND state = 'DISPATCHED' AND dispatch_token = ?",
        )
        .bind(now_ms())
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

        let result = adapter.send(&target, &payload).await;
        if let Some(handle) = state.channels.write().await.get_mut(&key) {
            handle.last_seen_at = now_ms();
        }
        let (job_state, error) = match result {
            Ok(outcome) if outcome.ok => ("SENT".to_owned(), None),
            Ok(outcome) => (
                "FAILED".to_owned(),
                Some(
                    outcome
                        .detail
                        .unwrap_or_else(|| "channel send failed".to_owned()),
                ),
            ),
            Err(err) => {
                tracing::warn!(job_id = %job_id, error = %err, "channel send failed");
                ("FAILED".to_owned(), Some(err.to_string()))
            }
        };

        let updated = sqlx::query(
            "UPDATE outbound_jobs SET state = ?, last_error = ?, updated_at = ?, \
             payload_nonce = ?, payload_ciphertext = ?, dispatch_token = '' \
             WHERE id = ? AND state = 'DISPATCHED' AND dispatch_token = ?",
        )
        .bind(&job_state)
        .bind(&error)
        .bind(now_ms())
        .bind(Vec::<u8>::new())
        .bind(Vec::<u8>::new())
        .bind(&job_id)
        .bind(&dispatch_token)
        .execute(&state.pool)
        .await;

        match updated {
            Ok(result) if result.rows_affected() == 1 => {
                let _ = state.events.send(GatewayEvent::JobUpdated {
                    client_token_id,
                    job_id,
                    state: job_state,
                    error,
                });
            }
            Ok(_) => {
                tracing::debug!(job_id = %job_id, "channel result ignored; job moved on");
            }
            Err(err) => tracing::error!(job_id = %job_id, error = %err, "update job result failed"),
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
pub async fn shutdown_all(state: &AppState, supervisors: Vec<JoinHandle<()>>, drain: Duration) {
    state.begin_shutdown();
    {
        // 丢弃全部发送端：worker 排空队列后从 recv 收到 None 自然退出。
        let mut channels = state.channels.write().await;
        for handle in channels.values_mut() {
            handle.tx = None;
        }
    }
    if tokio::time::timeout(drain, futures_util::future::join_all(supervisors))
        .await
        .is_err()
    {
        tracing::warn!("channel drain timed out; remaining sends are abandoned");
    }
}

/// worker 取出命令时任务已过 TTL：原地过期并广播，绝不调用上游。
async fn expire_claim(state: &AppState, job_id: &str, client_token_id: &str, dispatch_token: &str) {
    let now = now_ms();
    let result = sqlx::query(
        "UPDATE outbound_jobs SET state = 'EXPIRED', updated_at = ?, last_error = ?, \
         payload_nonce = ?, payload_ciphertext = ?, dispatch_token = '' \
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
    use std::sync::atomic::{AtomicUsize, Ordering};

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
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("connect");
        sqlx::migrate!().run(&pool).await.expect("migrate");
        let mut config = Config::default();
        config.channels.clear();
        AppState::new(config, pool, Crypto::from_key([7u8; 32]))
    }

    struct ControlledAdapter {
        calls: AtomicUsize,
        first_started: Notify,
        release_first: Notify,
    }

    #[async_trait]
    impl ChannelAdapter for ControlledAdapter {
        async fn send(&self, _target: &str, _payload: &[u8]) -> Result<SendOutcome> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                self.first_started.notify_one();
                self.release_first.notified().await;
                return Ok(SendOutcome {
                    ok: false,
                    detail: Some("old failure".to_owned()),
                });
            }
            Ok(SendOutcome {
                ok: true,
                detail: None,
            })
        }
    }

    struct NoopAdapter {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl ChannelAdapter for NoopAdapter {
        async fn send(&self, _target: &str, _payload: &[u8]) -> Result<SendOutcome> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(SendOutcome {
                ok: true,
                detail: None,
            })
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

    struct PanicOnceAdapter {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl ChannelAdapter for PanicOnceAdapter {
        async fn send(&self, _target: &str, _payload: &[u8]) -> Result<SendOutcome> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                panic!("test adapter panic");
            }
            Ok(SendOutcome {
                ok: true,
                detail: None,
            })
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
        let (tx, rx) = mpsc::channel(8);
        state.channels.write().await.insert(
            key.clone(),
            ChannelHandle {
                platform: key.platform.clone(),
                account: key.account.clone(),
                display_name: "test".to_owned(),
                state: ChannelState::Online,
                tx: Some(tx),
                connected_at: now_ms(),
                last_seen_at: now_ms(),
            },
        );

        let adapter = Arc::new(PanicOnceAdapter {
            calls: AtomicUsize::new(0),
        });
        seed_claimed_job(&state.pool, "job-1", "token-1").await;
        spawn_supervisor(state.clone(), adapter.clone(), key.clone(), rx);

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
        let (tx, rx) = mpsc::channel(8);
        let adapter = Arc::new(ControlledAdapter {
            calls: AtomicUsize::new(0),
            first_started: Notify::new(),
            release_first: Notify::new(),
        });
        let supervisor = spawn_supervisor(state.clone(), adapter.clone(), key.clone(), rx);
        state.channels.write().await.insert(
            key.clone(),
            ChannelHandle {
                platform: key.platform.clone(),
                account: key.account.clone(),
                display_name: "test".to_owned(),
                state: ChannelState::Online,
                tx: Some(tx.clone()),
                connected_at: now_ms(),
                last_seen_at: now_ms(),
            },
        );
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
        async fn send(&self, _target: &str, _payload: &[u8]) -> Result<SendOutcome> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(10)).await;
            Ok(SendOutcome {
                ok: true,
                detail: None,
            })
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_drains_queued_commands_before_exit() {
        let state = test_state().await;
        let key = RouteKey::new("mock", "test");
        let (tx, rx) = mpsc::channel(8);
        let adapter = Arc::new(SlowAdapter {
            calls: AtomicUsize::new(0),
        });
        let supervisor = spawn_supervisor(state.clone(), adapter.clone(), key.clone(), rx);
        state.channels.write().await.insert(
            key.clone(),
            ChannelHandle {
                platform: key.platform.clone(),
                account: key.account.clone(),
                display_name: "test".to_owned(),
                state: ChannelState::Online,
                tx: Some(tx.clone()),
                connected_at: now_ms(),
                last_seen_at: now_ms(),
            },
        );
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
