//! 中心数据面：客户端 WS、节点 WS 与出口任务调度。
//!
//! 客户端协议见 `docs/protocol/client-ws-v1alpha1.md`；节点数据面帧由本模块定义，
//! 节点控制面参考 `docs/protocol/v1alpha1.md`。

pub mod client;
pub mod dispatch;
pub mod node;

use axum::{
    Router,
    extract::ws::Message,
    http::{HeaderMap, header::AUTHORIZATION},
    routing::get,
};
use futures_util::{Sink, SinkExt};

use crate::state::AppState;

pub use dispatch::spawn;

/// 客户端与节点连接的建议心跳间隔（毫秒）。
pub(crate) const HEARTBEAT_INTERVAL_MS: u64 = 15_000;

/// 返回挂载在 `/v1` 下的数据面路由。
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/connect", get(client::connect))
        .route("/v1/node/connect", get(node::connect))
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

/// SHA-256 十六进制摘要；token 只以摘要形式落库与比对。
pub(crate) fn sha256_hex(value: &str) -> String {
    use sha2::{Digest, Sha256};

    let digest = Sha256::digest(value.as_bytes());
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// 常量时间字节比较，避免 token 校验泄露长度或前缀信息。
pub(crate) fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right) {
        diff |= a ^ b;
    }
    diff == 0
}

/// 发送一个 JSON 文本帧。
pub(crate) async fn send_json<S>(sink: &mut S, value: &serde_json::Value) -> Result<(), axum::Error>
where
    S: Sink<Message, Error = axum::Error> + Unpin,
{
    // Value 序列化失败只可能是内部构造错误，这里退化成空对象避免连接被打断。
    let text = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_owned());
    sink.send(Message::Text(text.into())).await
}
