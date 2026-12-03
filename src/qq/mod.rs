//! QQ 官方机器人协议与进程内 adapter。

pub mod binding;
pub mod http;
pub mod login;
mod rate;
pub mod targets;
pub mod ws;

pub(crate) use rate::RateLimiter;

use std::sync::{Arc, OnceLock};

use anyhow::Result;
use zeroize::Zeroizing;

use crate::{
    channel::{ChannelAdapter, ChannelError, ChannelErrorKind, SendOutcome},
    config::{ChannelConfig, QqOptions},
    state::AppState,
};

pub use http::QqError;
use http::QqHttpClient;

/// QQ 官方机器人 adapter；每个实例对应一个运行代次。
pub struct QqAdapter {
    inner: Arc<Inner>,
}

struct Inner {
    config: ChannelConfig,
    options: QqOptions,
    http: Arc<QqHttpClient>,
    status_state: OnceLock<AppState>,
    generation: u64,
    websocket: tokio::sync::Mutex<Option<ws::QqGatewayConnection>>,
    events: tokio::sync::broadcast::Sender<crate::channel::ChannelEvent>,
}

impl QqAdapter {
    /// 静态构造 adapter，不联网、不读取环境变量。
    pub fn new(config: &ChannelConfig, app_secret: Zeroizing<String>) -> Result<Self> {
        Self::with_client(config, app_secret, None)
    }

    /// 使用调用方提供的 HTTP client；契约测试可注入短超时。
    pub fn with_client(
        config: &ChannelConfig,
        app_secret: Zeroizing<String>,
        client: Option<reqwest::Client>,
    ) -> Result<Self> {
        let options = config.qq_options()?;
        let http = Arc::new(QqHttpClient::new(&options, app_secret, client)?);
        Self::with_http(config, http)
    }

    /// manager 为同一路由跨代次注入共享限流器，换绑不得清空平台额度。
    pub(crate) fn with_shared_limiter(
        config: &ChannelConfig,
        app_secret: Zeroizing<String>,
        limiter: Arc<RateLimiter>,
    ) -> Result<Self> {
        let options = config.qq_options()?;
        let http = QqHttpClient::with_limiter(&options, app_secret, None, Some(limiter))?;
        Self::with_http(config, Arc::new(http))
    }

    fn with_http(config: &ChannelConfig, http: Arc<QqHttpClient>) -> Result<Self> {
        let options = config.qq_options()?;
        Ok(Self {
            inner: Arc::new(Inner {
                config: config.clone(),
                options,
                http,
                status_state: OnceLock::new(),
                generation: 1,
                websocket: tokio::sync::Mutex::new(None),
                events: tokio::sync::broadcast::channel(16).0,
            }),
        })
    }

    /// 绑定统一状态来源；必须在 supervisor 启动前调用。
    pub fn with_state(self, state: AppState) -> Self {
        let _ = self.inner.status_state.set(state);
        self
    }

    /// 绑定 manager 分配的代次；必须在 supervisor 启动前调用。
    pub fn with_generation(mut self, generation: u64) -> Self {
        Arc::get_mut(&mut self.inner)
            .expect("adapter not shared yet")
            .generation = generation;
        self
    }

    pub fn options(&self) -> &QqOptions {
        &self.inner.options
    }

    /// 返回 HTTP 协议客户端，供手动绑定验证与扫码提交复用。
    pub fn http(&self) -> &QqHttpClient {
        &self.inner.http
    }

    /// 建立 Gateway 连接并完成 Hello/Identify 或 Resume/Ready。
    pub async fn connect_gateway(&self) -> Result<ws::QqGatewayConnection, QqError> {
        ws::connect(self.ws_context()).await
    }
}

#[async_trait::async_trait]
impl ChannelAdapter for QqAdapter {
    fn app_id(&self) -> Option<&str> {
        self.options().app_id.as_deref()
    }

    fn events(&self) -> Option<tokio::sync::broadcast::Receiver<crate::channel::ChannelEvent>> {
        Some(self.inner.events.subscribe())
    }

    async fn admission(&self, target: &str) -> Option<std::time::Duration> {
        let target = crate::qq::targets::parse_target(target).ok()?;
        self.http().limiter().delay(&target)
    }

    async fn init(&self) -> std::result::Result<(), ChannelError> {
        ws::start(self).await.map_err(|error| {
            ChannelError::new(error.kind, "qq websocket initialization failed")
                .with_retry_after(error.retry_after)
        })
    }

    async fn shutdown(&self) -> std::result::Result<(), ChannelError> {
        ws::stop(self).await;
        Ok(())
    }

    async fn send(&self, target: &str, payload: &[u8]) -> SendOutcome {
        #[derive(serde::Deserialize)]
        struct TextPayload {
            target: String,
            text: String,
        }
        let Ok(parsed) = serde_json::from_slice::<TextPayload>(payload) else {
            return SendOutcome::Rejected(ChannelError::new(
                ChannelErrorKind::InvalidRequest,
                "qq payload must contain target and text",
            ));
        };
        if parsed.target != target {
            return SendOutcome::Rejected(ChannelError::new(
                ChannelErrorKind::InvalidRequest,
                "qq payload target does not match dispatch target",
            ));
        }
        match self.http().send_text(target, &parsed.text).await {
            Ok(outcome) => outcome,
            Err(error) => error.into_outcome(),
        }
    }
}

impl QqAdapter {
    pub(crate) fn ws_context(&self) -> ws::WsContext {
        ws::WsContext {
            http: Arc::clone(&self.inner.http),
            status_state: self.inner.status_state.get().cloned(),
            platform: self.inner.config.platform.clone(),
            account: self.inner.config.account.clone(),
            generation: self.inner.generation,
            event_sender: Some(self.inner.events.clone()),
        }
    }

    pub(crate) async fn install_websocket(&self, connection: ws::QqGatewayConnection) {
        *self.inner.websocket.lock().await = Some(connection);
    }

    pub(crate) async fn close_websocket(&self) {
        let connection = self.inner.websocket.lock().await.take();
        if let Some(connection) = connection {
            connection.close().await;
        }
    }
}
