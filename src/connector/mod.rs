//! 上游 connector：通道适配器与本地 mock 节点实现。

pub mod mock;

use async_trait::async_trait;

pub use mock::run_mock;

/// connector 发送结果。
#[derive(Clone, Debug)]
pub struct SendOutcome {
    pub ok: bool,
    pub detail: Option<String>,
}

/// 上游通道适配器。
#[async_trait]
pub trait ChannelConnector: Send + Sync {
    async fn send(&self, target: &str, payload: &[u8]) -> anyhow::Result<SendOutcome>;
}
