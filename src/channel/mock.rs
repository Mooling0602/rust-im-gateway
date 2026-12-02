//! 进程内 mock 上游通道：不发真实网络请求，用于本地联调与测试。

use std::time::Duration;

use async_trait::async_trait;

use crate::config::ChannelConfig;

use super::{ChannelAdapter, SendOutcome};

/// 一个配置为 mock 的上游账号。
pub struct MockAdapter {
    platform: String,
    account: String,
    delay: Duration,
    fail: bool,
}

impl MockAdapter {
    pub fn new(config: ChannelConfig) -> Self {
        let delay_ms = config
            .options
            .get("delay_ms")
            .and_then(toml::Value::as_integer)
            .unwrap_or(20)
            .clamp(0, 5_000);
        let fail = config
            .options
            .get("fail")
            .and_then(toml::Value::as_bool)
            .unwrap_or(false);
        Self {
            platform: config.platform,
            account: config.account,
            delay: Duration::from_millis(delay_ms as u64),
            fail,
        }
    }
}

#[async_trait]
impl ChannelAdapter for MockAdapter {
    async fn send(&self, _target: &str, _payload: &[u8]) -> SendOutcome {
        // 模拟上游发送耗时，避免退化成同步回包。
        tokio::time::sleep(self.delay).await;
        tracing::info!(
            platform = %self.platform,
            account = %self.account,
            "mock channel sent"
        );
        if self.fail {
            return SendOutcome::Rejected(super::ChannelError::new(
                super::ChannelErrorKind::Rejected,
                "mock adapter configured to fail",
            ));
        }
        SendOutcome::accepted()
    }
}
