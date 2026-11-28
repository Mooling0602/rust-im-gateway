//! 进程内上游通道：适配器、启动与发送 worker。

pub mod mock;

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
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

        let handle = if channel.enabled {
            let (tx, rx) = mpsc::channel(256);
            tokio::spawn(run_worker(state.clone(), adapter, key.clone(), rx));
            ChannelHandle {
                platform: channel.platform.clone(),
                account: channel.account.clone(),
                display_name: channel.display_name.clone(),
                state: ChannelState::Online,
                tx: Some(tx),
                connected_at: now,
                last_seen_at: now,
            }
        } else {
            ChannelHandle {
                platform: channel.platform.clone(),
                account: channel.account.clone(),
                display_name: channel.display_name.clone(),
                state: ChannelState::Disabled,
                tx: None,
                connected_at: now,
                last_seen_at: now,
            }
        };

        let mut channels = state.channels.write().await;
        if channels.insert(key.clone(), handle).is_some() {
            bail!("duplicate channel route {}/{}", key.platform, key.account);
        }
    }
    Ok(())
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
            "UPDATE outbound_jobs SET state = ?, last_error = ?, updated_at = ? \
             WHERE id = ? AND state = 'DISPATCHED'",
        )
        .bind(&job_state)
        .bind(&error)
        .bind(now_ms())
        .bind(&job_id)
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

    #[test]
    fn unknown_adapter_is_rejected() {
        let config = ChannelConfig {
            adapter: "not-installed".to_owned(),
            ..ChannelConfig::default()
        };
        assert!(build_adapter(&config).is_err());
    }
}
