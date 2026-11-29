//! 进程内上游通道：适配器、启动与发送 worker。

pub mod mock;

use std::{panic::AssertUnwindSafe, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use futures_util::FutureExt;
use tokio::sync::mpsc;

use crate::{
    config::{ChannelConfig, valid_account, valid_platform},
    state::{AppState, ChannelCommand, ChannelHandle, ChannelState, GatewayEvent, RouteKey},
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
pub async fn start_all(state: &AppState) -> Result<()> {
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
            spawn_supervisor(state.clone(), adapter, key, rx);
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
    Ok(())
}

/// 监督一个通道 worker；worker 退出或 panic 后标记 ERROR、退避并重建队列。
fn spawn_supervisor(
    state: AppState,
    adapter: Arc<dyn ChannelAdapter>,
    key: RouteKey,
    initial_rx: mpsc::Receiver<ChannelCommand>,
) {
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
            mark_channel_error(&state, &key).await;
            tokio::time::sleep(backoff).await;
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
    });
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
    while let Some(ChannelCommand::Send {
        job_id,
        client_token_id,
        attempt,
        target,
        payload,
    }) = rx.recv().await
    {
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
             payload_nonce = ?, payload_ciphertext = ? \
             WHERE id = ? AND state = 'DISPATCHED' AND attempts = ?",
        )
        .bind(&job_state)
        .bind(&error)
        .bind(now_ms())
        .bind(Vec::<u8>::new())
        .bind(Vec::<u8>::new())
        .bind(&job_id)
        .bind(attempt)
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use sqlx::sqlite::SqlitePoolOptions;

    use crate::{config::Config, crypto::Crypto};

    #[test]
    fn unknown_adapter_is_rejected() {
        let config = ChannelConfig {
            adapter: "not-installed".to_owned(),
            ..ChannelConfig::default()
        };
        assert!(build_adapter(&config).is_err());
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
                attempt: 1,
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
        second_tx
            .send(ChannelCommand::Send {
                job_id: "job-2".to_owned(),
                client_token_id: "token-1".to_owned(),
                attempt: 1,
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
