//! 进程内 mock 上游通道：不发真实网络请求，用于本地联调与测试。

use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;

use crate::config::ChannelConfig;

use super::{ChannelAdapter, SendOutcome};

/// 一个配置为 mock 的上游账号。
pub struct MockAdapter {
    platform: String,
    account: String,
}

impl MockAdapter {
    pub fn new(config: ChannelConfig) -> Self {
        Self {
            platform: config.platform,
            account: config.account,
        }
    }
}

#[async_trait]
impl ChannelAdapter for MockAdapter {
    async fn send(&self, target: &str, _payload: &[u8]) -> Result<SendOutcome> {
        // 模拟上游发送耗时，避免退化成同步回包。
        tokio::time::sleep(Duration::from_millis(20)).await;
        tracing::info!(
            platform = %self.platform,
            account = %self.account,
            target = %target,
            "mock channel sent"
        );
        Ok(SendOutcome {
            ok: true,
            detail: None,
        })
    }
}
