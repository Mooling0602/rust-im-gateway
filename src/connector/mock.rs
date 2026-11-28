//! 本地 mock 节点：连中心节点 WS，收到 `job.dispatch` 后直接回 `job.result(SENT)`。
//!
//! 仅用于本地联调，不连接任何真实上游平台。

use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{ClientRequestBuilder, Message, http::Uri},
};

use crate::config::Config;

/// 循环运行 mock 节点：断线后固定间隔重连，直到进程退出。
pub async fn run_mock(config: Config) -> Result<()> {
    let token = config
        .node
        .token
        .clone()
        .context("node.token 未配置：请设置 IM_GATEWAY_NODE_TOKEN 或配置文件 node.token")?;

    loop {
        match run_once(&config, &token).await {
            Ok(()) => tracing::warn!("mock node disconnected, reconnecting"),
            Err(err) => tracing::warn!(error = %err, "mock node connection failed, reconnecting"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// 建立一次节点连接并处理下发；返回表示连接结束。
async fn run_once(config: &Config, token: &str) -> Result<()> {
    let uri: Uri = config
        .node
        .center_url
        .parse()
        .with_context(|| format!("invalid node.center_url: {}", config.node.center_url))?;
    let request =
        ClientRequestBuilder::new(uri).with_header("Authorization", format!("Bearer {token}"));
    let (mut socket, _) = connect_async(request)
        .await
        .context("connect to gateway node endpoint")?;

    let hello = json!({
        "type": "node.hello",
        "node_id": config.node.id,
        "platforms": config.node.platforms,
        "advertise_addr": config.node.advertise_addr,
    });
    socket
        .send(Message::text(hello.to_string()))
        .await
        .context("send node.hello")?;
    tracing::info!(
        node_id = %config.node.id,
        center = %config.node.center_url,
        "mock node connected"
    );

    while let Some(message) = socket.next().await {
        let message = message.context("read node frame")?;
        let Message::Text(text) = message else {
            continue;
        };
        let Ok(value) = serde_json::from_str::<Value>(text.as_str()) else {
            tracing::warn!(frame = %text, "mock node received non-JSON frame");
            continue;
        };
        match value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default()
        {
            "job.dispatch" => {
                let Some(job_id) = value.get("job_id").and_then(Value::as_str) else {
                    tracing::warn!(frame = %text, "job.dispatch missing job_id");
                    continue;
                };
                // 模拟上游发送耗时，避免退化成同步回包。
                tokio::time::sleep(Duration::from_millis(50)).await;
                let result = json!({
                    "type": "job.result",
                    "job_id": job_id,
                    "status": "SENT",
                });
                socket
                    .send(Message::text(result.to_string()))
                    .await
                    .context("send job.result")?;
                tracing::info!(job_id = %job_id, "mock node reported SENT");
            }
            "ping" => {
                let pong = json!({ "type": "pong", "ts": crate::timeutil::now_ms() });
                socket
                    .send(Message::text(pong.to_string()))
                    .await
                    .context("send pong")?;
            }
            "hello_ok" => tracing::info!("mock node hello accepted"),
            other => tracing::debug!(frame = other, "mock node ignored frame"),
        }
    }
    Ok(())
}
