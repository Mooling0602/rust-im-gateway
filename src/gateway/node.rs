//! 节点 WS：鉴权、注册、心跳、任务结果回传，以及中心向节点下发任务。
//!
//! 节点数据面帧契约：
//! - 节点 → 中心：`node.hello`、`heartbeat`、`job.result`、`ping`/`pong`；
//! - 中心 → 节点：`hello_ok`、`job.dispatch`、`heartbeat_ok`、`ping`。

use std::time::Duration;

use axum::{
    extract::{
        Query, State,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::{
    state::{AppState, GatewayEvent, NodeCommand, NodeHandle},
    timeutil::now_ms,
};

/// 等待节点 hello 的最长时间。
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
/// 单节点下发队列容量；满时任务保持 QUEUED，等下一轮重试。
const NODE_QUEUE_CAPACITY: usize = 256;

/// 节点连接可携带的查询参数；节点也可以只靠 hello 帧注册。
#[derive(Debug, Deserialize)]
pub struct NodeQuery {
    node_id: Option<String>,
    platforms: Option<String>,
}

/// `GET /v1/node/connect`：校验节点 token 后升级为节点 WS。
pub async fn connect(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<NodeQuery>,
) -> Response {
    let Some(raw_token) = super::bearer_token(&headers) else {
        return (StatusCode::UNAUTHORIZED, "missing bearer token").into_response();
    };
    let Some(configured) = state.config.node.token.as_deref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "node.token is not configured; set node.token, IM_GATEWAY_NODE_TOKEN or node.token_file",
        )
            .into_response();
    };

    let mut authorized = super::constant_time_eq(raw_token.as_bytes(), configured.as_bytes());
    if !authorized && let Some(node_id) = query.node_id.as_deref() {
        // 兼容按节点单独注册 token 的部署：比对节点注册表里的摘要。
        authorized = token_matches_registered_node(&state, node_id, raw_token)
            .await
            .unwrap_or(false);
    }
    if !authorized {
        return (StatusCode::UNAUTHORIZED, "invalid node token").into_response();
    }

    let token_hash = super::sha256_hex(raw_token);
    ws.on_upgrade(move |socket| async move { serve(socket, state, query, token_hash).await })
}

/// 节点 token 是否与该节点注册表里的摘要一致。
async fn token_matches_registered_node(
    state: &AppState,
    node_id: &str,
    raw_token: &str,
) -> anyhow::Result<bool> {
    let expected = super::sha256_hex(raw_token);
    let row: Option<(String,)> = sqlx::query_as("SELECT token_hash FROM nodes WHERE id = ?")
        .bind(node_id)
        .fetch_optional(&state.pool)
        .await?;
    Ok(
        row.is_some_and(|(stored,)| {
            super::constant_time_eq(stored.as_bytes(), expected.as_bytes())
        }),
    )
}

/// 连接生命周期：hello 注册 → 心跳/结果上行 → 命令下行。
async fn serve(socket: WebSocket, state: AppState, query: NodeQuery, token_hash: String) {
    let (mut sink, mut stream) = socket.split();

    let Some(hello) = wait_for_hello(&state, &mut sink, &mut stream, &query).await else {
        return;
    };
    let (tx, mut rx) = mpsc::channel::<NodeCommand>(NODE_QUEUE_CAPACITY);
    if let Err(err) = register_node(
        &state,
        &hello.node_id,
        &token_hash,
        &hello.platforms,
        &hello.advertise_addr,
        tx.clone(),
    )
    .await
    {
        tracing::error!(error = %err, node_id = %hello.node_id, "register node failed");
        let frame =
            json!({ "type": "error", "code": "internal.error", "message": "register failed" });
        let _ = super::send_json(&mut sink, &frame).await;
        return;
    }

    if super::send_json(&mut sink, &hello_ok_frame(&hello.node_id))
        .await
        .is_err()
    {
        if unregister_node(&state, &hello.node_id, &tx).await {
            mark_node_offline(&state, &hello.node_id).await;
        }
        return;
    }

    // 同一 node_id 可能被新连接接管：周期性检查并把旧连接关掉。
    let mut current_check = tokio::time::interval(Duration::from_secs(2));
    current_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = current_check.tick() => {
                if !is_current_node(&state, &hello.node_id, &tx).await {
                    tracing::info!(node_id = %hello.node_id, "node connection replaced");
                    let close = CloseFrame {
                        code: 4409,
                        reason: "node connection replaced".into(),
                    };
                    let _ = sink.send(Message::Close(Some(close))).await;
                    break;
                }
            }
            incoming = stream.next() => {
                let Some(Ok(message)) = incoming else { break };
                match message {
                    Message::Text(text) => {
                        if !handle_node_frame(&state, &hello.node_id, &mut sink, text.as_str()).await {
                            break;
                        }
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            command = rx.recv() => {
                let Some(command) = command else { break };
                let frame = match command {
                    NodeCommand::Dispatch(value) => value,
                    NodeCommand::Ping => json!({ "type": "ping", "ts": now_ms() }),
                };
                if super::send_json(&mut sink, &frame).await.is_err() {
                    break;
                }
            }
        }
    }

    unregister_node(&state, &hello.node_id, &tx).await;
    if let Err(err) =
        sqlx::query("UPDATE nodes SET state = 'OFFLINE', last_seen_at = ? WHERE id = ?")
            .bind(now_ms())
            .bind(&hello.node_id)
            .execute(&state.pool)
            .await
    {
        tracing::warn!(error = %err, node_id = %hello.node_id, "mark node offline failed");
    }
    tracing::info!(node_id = %hello.node_id, "node disconnected");
}

/// 注册握手解析结果。
struct NodeHello {
    node_id: String,
    platforms: Vec<String>,
    advertise_addr: String,
}

/// 等待并解析节点的 hello 帧；超时或格式错误返回 `None`。
async fn wait_for_hello(
    state: &AppState,
    sink: &mut SplitSink<WebSocket, Message>,
    stream: &mut SplitStream<WebSocket>,
    query: &NodeQuery,
) -> Option<NodeHello> {
    let deadline = tokio::time::Instant::now() + HELLO_TIMEOUT;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let incoming = match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(message))) => message,
            Ok(Some(Err(err))) => {
                tracing::warn!(error = %err, "node ws error before hello");
                return None;
            }
            Ok(None) => return None,
            Err(_) => {
                let frame = json!({ "type": "error", "code": "node.hello_timeout", "message": "node hello not received in time" });
                let _ = super::send_json(sink, &frame).await;
                return None;
            }
        };

        let Message::Text(text) = incoming else {
            continue;
        };
        let Ok(value) = serde_json::from_str::<Value>(text.as_str()) else {
            let frame = json!({
                "type": "error",
                "error": { "code": "request.invalid", "message": "hello must be valid JSON" },
            });
            let _ = super::send_json(sink, &frame).await;
            return None;
        };
        if value.get("type").and_then(Value::as_str) != Some("node.hello") {
            let frame = json!({
                "type": "error",
                "error": { "code": "request.invalid", "message": "node.hello is required as the first frame" },
            });
            let _ = super::send_json(sink, &frame).await;
            return None;
        }

        let node_id = value
            .get("node_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| query.node_id.clone())
            .unwrap_or_else(|| state.config.node.id.clone());
        if node_id.is_empty() {
            let frame = json!({
                "type": "error",
                "error": { "code": "request.invalid", "message": "node_id is required" },
            });
            let _ = super::send_json(sink, &frame).await;
            return None;
        }

        let mut platforms: Vec<String> = value
            .get("platforms")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        if platforms.is_empty()
            && let Some(raw) = &query.platforms
        {
            platforms = split_platforms(raw);
        }
        if platforms.is_empty() {
            platforms = state.config.node.platforms.clone();
        }

        let advertise_addr = value
            .get("advertise_addr")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        return Some(NodeHello {
            node_id,
            platforms,
            advertise_addr,
        });
    }
}

/// 把 `a,b` 形式的查询参数拆成平台列表。
fn split_platforms(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_owned)
        .collect()
}

/// 写入节点注册表与进程内连接表。
async fn register_node(
    state: &AppState,
    node_id: &str,
    token_hash: &str,
    platforms: &[String],
    advertise_addr: &str,
    tx: mpsc::Sender<NodeCommand>,
) -> anyhow::Result<()> {
    let now = now_ms();
    let platforms_json = serde_json::to_string(platforms)?;
    sqlx::query(
        "INSERT INTO nodes (id, token_hash, advertise_addr, platforms, state, last_seen_at, created_at) \
         VALUES (?, ?, ?, ?, 'ONLINE', ?, ?) \
         ON CONFLICT (id) DO UPDATE SET \
           token_hash = excluded.token_hash, \
           advertise_addr = excluded.advertise_addr, \
           platforms = excluded.platforms, \
           state = 'ONLINE', \
           last_seen_at = excluded.last_seen_at",
    )
    .bind(node_id)
    .bind(token_hash)
    .bind(advertise_addr)
    .bind(&platforms_json)
    .bind(now)
    .bind(now)
    .execute(&state.pool)
    .await?;

    state.nodes.write().await.insert(
        node_id.to_owned(),
        NodeHandle {
            node_id: node_id.to_owned(),
            platforms: platforms.to_vec(),
            tx,
        },
    );
    tracing::info!(node_id = %node_id, platforms = ?platforms, "node registered");
    Ok(())
}

/// 连接断开时清理进程内连接表；返回是否移除了自己注册的那条连接。
async fn unregister_node(state: &AppState, node_id: &str, tx: &mpsc::Sender<NodeCommand>) -> bool {
    let mut nodes = state.nodes.write().await;
    if nodes
        .get(node_id)
        .is_some_and(|handle| handle.tx.same_channel(tx))
    {
        nodes.remove(node_id);
        true
    } else {
        false
    }
}

/// 当前进程内节点表里，这个连接是否仍代表该 node_id。
async fn is_current_node(state: &AppState, node_id: &str, tx: &mpsc::Sender<NodeCommand>) -> bool {
    state
        .nodes
        .read()
        .await
        .get(node_id)
        .is_some_and(|handle| handle.tx.same_channel(tx))
}

/// 把节点注册表标记为离线；只有确认没有新连接接管后调用。
async fn mark_node_offline(state: &AppState, node_id: &str) {
    if let Err(err) =
        sqlx::query("UPDATE nodes SET state = 'OFFLINE', last_seen_at = ? WHERE id = ?")
            .bind(now_ms())
            .bind(node_id)
            .execute(&state.pool)
            .await
    {
        tracing::warn!(error = %err, node_id = %node_id, "mark node offline failed");
    }
}

/// 构造节点 hello_ok 帧。
fn hello_ok_frame(node_id: &str) -> Value {
    json!({
        "type": "hello_ok",
        "node_id": node_id,
        "server_time": now_ms(),
        "heartbeat_interval_ms": super::HEARTBEAT_INTERVAL_MS,
    })
}

/// 处理节点上行帧；返回 `false` 表示应关闭连接。
async fn handle_node_frame(
    state: &AppState,
    node_id: &str,
    sink: &mut SplitSink<WebSocket, Message>,
    text: &str,
) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(text) else {
        tracing::warn!(node_id = %node_id, "node sent non-JSON frame");
        return true;
    };

    match value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
    {
        "heartbeat" | "node.heartbeat" => {
            let node_state = value
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("ONLINE");
            if let Err(err) =
                sqlx::query("UPDATE nodes SET state = ?, last_seen_at = ? WHERE id = ?")
                    .bind(node_state)
                    .bind(now_ms())
                    .bind(node_id)
                    .execute(&state.pool)
                    .await
            {
                tracing::warn!(error = %err, node_id = %node_id, "update node heartbeat failed");
            }
            let frame = json!({ "type": "heartbeat_ok", "server_time": now_ms() });
            super::send_json(sink, &frame).await.is_ok()
        }
        "job.result" | "node.result" => {
            if let Err(err) = handle_job_result(state, &value).await {
                tracing::warn!(error = %err, node_id = %node_id, "handle job.result failed");
            }
            true
        }
        "node.hello" => {
            // 重连或热更后重新上报平台；刷新连接表，不动任务状态。
            let platforms = value
                .get("platforms")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let advertise_addr = value
                .get("advertise_addr")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if !platforms.is_empty()
                && let Err(err) =
                    update_node_platforms(state, node_id, &platforms, advertise_addr).await
            {
                tracing::warn!(error = %err, node_id = %node_id, "update node platforms failed");
            }
            let frame = hello_ok_frame(node_id);
            super::send_json(sink, &frame).await.is_ok()
        }
        "ping" => {
            let frame = json!({ "type": "pong", "ts": now_ms() });
            super::send_json(sink, &frame).await.is_ok()
        }
        "pong" => true,
        other => {
            tracing::debug!(node_id = %node_id, frame = other, "ignore unknown node frame");
            true
        }
    }
}

/// 只刷新节点平台信息：注册表与进程内连接表都更新。
async fn update_node_platforms(
    state: &AppState,
    node_id: &str,
    platforms: &[String],
    advertise_addr: &str,
) -> anyhow::Result<()> {
    let platforms_json = serde_json::to_string(platforms)?;
    sqlx::query(
        "UPDATE nodes SET platforms = ?, advertise_addr = ?, last_seen_at = ? WHERE id = ?",
    )
    .bind(&platforms_json)
    .bind(advertise_addr)
    .bind(now_ms())
    .bind(node_id)
    .execute(&state.pool)
    .await?;
    let mut nodes = state.nodes.write().await;
    if let Some(handle) = nodes.get_mut(node_id) {
        handle.platforms = platforms.to_vec();
    }
    Ok(())
}

/// 处理 node 上报的 `job.result`，更新任务状态并广播。
async fn handle_job_result(state: &AppState, value: &Value) -> anyhow::Result<()> {
    let job_id = value
        .get("job_id")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("job.result missing job_id"))?;
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("job.result missing status"))?
        .to_ascii_uppercase();
    if status != "SENT" && status != "FAILED" {
        anyhow::bail!("unsupported job.result status: {status}");
    }
    let error = value
        .get("error")
        .and_then(Value::as_str)
        .filter(|item| !item.is_empty())
        .map(str::to_owned);

    let row: Option<(String,)> = sqlx::query_as("SELECT tenant_id FROM outbound_jobs WHERE id = ?")
        .bind(job_id)
        .fetch_optional(&state.pool)
        .await?;
    let Some((tenant_id,)) = row else {
        tracing::warn!(job_id = %job_id, "job.result for unknown job");
        return Ok(());
    };

    sqlx::query("UPDATE outbound_jobs SET state = ?, last_error = ?, updated_at = ? WHERE id = ?")
        .bind(&status)
        .bind(&error)
        .bind(now_ms())
        .bind(job_id)
        .execute(&state.pool)
        .await?;

    tracing::info!(job_id = %job_id, state = %status, "job result received");
    let _ = state.events.send(GatewayEvent::JobUpdated {
        tenant_id,
        job_id: job_id.to_owned(),
        state: status,
        error,
    });
    Ok(())
}
