//! 数据面：客户端 WS 与进程内通道调度。
//!
//! 客户端协议见 `docs/protocol/client-ws-v1alpha5.md`。

pub mod client;
pub mod dispatch;

use std::time::Duration;

use axum::{
    Router,
    extract::ws::Message,
    http::{HeaderMap, header::AUTHORIZATION},
    routing::get,
};
use futures_util::{Sink, SinkExt};

use crate::state::AppState;

pub use dispatch::spawn;

/// 客户端连接的建议心跳间隔（毫秒）。
pub(crate) const HEARTBEAT_INTERVAL_MS: u64 = 15_000;
/// 单次 WebSocket 写入的最长等待时间。
pub(crate) const SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// 返回挂载在 `/v1` 下的数据面路由。
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/connect", get(client::connect))
        .with_state(state)
}

/// 从 `Authorization` 头取 Bearer token；scheme 大小写不敏感。
pub(crate) fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    (!token.is_empty()).then_some(token)
}

pub(crate) use crate::hash::sha256_hex;

/// 发送一个 JSON 文本帧。
pub(crate) async fn send_json<S>(sink: &mut S, value: &serde_json::Value) -> Result<(), axum::Error>
where
    S: Sink<Message, Error = axum::Error> + Unpin,
{
    // Value 序列化失败只可能是内部构造错误，这里退化成空对象避免连接被打断。
    let text = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_owned());
    match tokio::time::timeout(SEND_TIMEOUT, sink.send(Message::Text(text.into()))).await {
        Ok(result) => result,
        Err(_) => Err(axum::Error::new(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "websocket send timeout",
        ))),
    }
}
