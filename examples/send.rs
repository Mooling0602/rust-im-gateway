//! 最小客户端示例：连接中心、发送一条消息、查询一次状态。
//!
//! 用法：
//! ```sh
//! IM_GATEWAY_CLIENT_TOKEN=... IM_GATEWAY_ACCOUNT_ID=... cargo run --example send
//! ```
//! 可选环境变量：`IM_GATEWAY_URL`、`IM_GATEWAY_TARGET`、`IM_GATEWAY_TEXT`。

use std::env;

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url =
        env::var("IM_GATEWAY_URL").unwrap_or_else(|_| "ws://127.0.0.1:7080/v1/connect".to_owned());
    let token = env::var("IM_GATEWAY_CLIENT_TOKEN").context("set IM_GATEWAY_CLIENT_TOKEN")?;
    let account_id = env::var("IM_GATEWAY_ACCOUNT_ID").context("set IM_GATEWAY_ACCOUNT_ID")?;
    let target = env::var("IM_GATEWAY_TARGET").unwrap_or_else(|_| "smoke-target".to_owned());
    let text = env::var("IM_GATEWAY_TEXT").unwrap_or_else(|_| "hello from example".to_owned());

    let mut request = url.clone().into_client_request()?;
    request.headers_mut().insert(
        "Authorization",
        format!("Bearer {token}")
            .parse()
            .context("invalid token header")?,
    );
    let (mut socket, _) = tokio_tungstenite::connect_async(request)
        .await
        .context("connect websocket")?;
    println!("connected {url}");

    while let Some(message) = socket.next().await {
        let message = message?;
        if let Ok(value) = serde_json::from_str::<Value>(message.to_text()?)
            && value["type"] == "hello_ok"
        {
            println!("handshake: {value}");
            break;
        }
    }

    let request_id = uuid::Uuid::now_v7().to_string();
    let send = json!({
        "id": request_id,
        "type": "request",
        "method": "message.send",
        "params": {
            "account_id": account_id,
            "target": target,
            "content": { "text": text },
            "idempotency_key": format!("example-{}", uuid::Uuid::now_v7()),
        }
    });
    socket.send(Message::Text(send.to_string().into())).await?;

    let mut job_id = None;
    while let Some(message) = socket.next().await {
        let message = message?;
        let Ok(text) = message.to_text() else {
            continue;
        };
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            continue;
        };
        if value["type"] != "result" {
            continue;
        }
        println!("result: {value}");
        if value["ok"] != true {
            anyhow::bail!("send failed: {value}");
        }
        job_id = value["result"]["job_id"].as_str().map(str::to_owned);
        break;
    }
    let job_id = job_id.context("result missing job_id")?;

    for _ in 0..10 {
        let status_id = uuid::Uuid::now_v7().to_string();
        let status = json!({
            "id": status_id,
            "type": "request",
            "method": "message.status",
            "params": { "job_id": job_id }
        });
        socket
            .send(Message::Text(status.to_string().into()))
            .await?;

        let mut state = String::new();
        while let Some(message) = socket.next().await {
            let message = message?;
            let Ok(text) = message.to_text() else {
                continue;
            };
            let Ok(value) = serde_json::from_str::<Value>(text) else {
                continue;
            };
            if value["type"] == "result" {
                println!("status: {value}");
                state = value["result"]["state"].as_str().unwrap_or("").to_owned();
                break;
            }
        }
        if matches!(state.as_str(), "SENT" | "FAILED" | "EXPIRED") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    }

    Ok(())
}
