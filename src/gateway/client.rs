//! 客户端 WS：鉴权、握手、请求分发与事件推送。
//!
//! 帧格式遵循 `docs/protocol/client-ws-v1alpha5.md`。

use std::{
    error::Error as _,
    time::{Duration, Instant},
};

use axum::{
    body::Bytes,
    extract::{
        State,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use futures_util::{SinkExt, StreamExt, stream::SplitSink};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::{
    config::{valid_account, valid_platform},
    state::{AppState, ChannelState, GatewayEvent, RouteKey},
    timeutil::now_ms,
};

/// 本端点支持的客户端子协议。
const PROTOCOL: &str = "im-gateway.client.v1alpha5";
/// 单条消息正文上限，与协议一致（64 KiB）。
const MAX_TEXT_BYTES: usize = 64 * 1024;
/// 单帧/单消息上限；为 64 KiB 正文的 JSON 转义留出空间。
const MAX_FRAME_BYTES: usize = 512 * 1024;
/// 读取硬上限；512 KiB–2 MiB 的帧会完整读入后回 1009，超过后只能尽力回 1009。
const MAX_FRAME_READ_BYTES: usize = 2 * 1024 * 1024;
/// target 最大字符数，与协议一致。
const MAX_TARGET_CHARS: usize = 512;
/// 连续没有入站帧多久后关闭连接。
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(45);

/// 一次已鉴权的客户端连接。
struct Session {
    /// 本连接会话 ID。
    session_id: String,
    client_token_id: String,
}

/// 协议层错误，最终渲染成 `ok:false` 的 result 帧。
struct ProtocolError {
    code: &'static str,
    message: String,
}

impl ProtocolError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new("request.invalid", message)
    }

    /// 内部错误只回通用信息，细节进日志。
    fn internal(err: impl std::fmt::Display) -> Self {
        tracing::error!(error = %err, "client request failed");
        Self::new("internal.error", "internal error")
    }
}

/// `GET /v1/connect`：鉴权后升级为客户端 WS。
pub async fn connect(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Response {
    let Some(raw_token) = super::bearer_token(&headers) else {
        return (StatusCode::UNAUTHORIZED, "missing bearer token").into_response();
    };
    let token_hash = super::sha256_hex(raw_token);
    match lookup_token(&state, &token_hash).await {
        Ok(Some(session)) => ws
            .protocols([PROTOCOL])
            .max_message_size(MAX_FRAME_READ_BYTES)
            .max_frame_size(MAX_FRAME_READ_BYTES)
            .on_upgrade(move |socket| async move { serve(socket, state, session).await }),
        Ok(None) => (StatusCode::UNAUTHORIZED, "invalid or revoked client token").into_response(),
        Err(err) => {
            tracing::error!(error = %err, "client token lookup failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response()
        }
    }
}

/// 用 SHA-256 摘要查未吊销的客户端 token。
async fn lookup_token(state: &AppState, token_hash: &str) -> anyhow::Result<Option<Session>> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT id FROM client_tokens WHERE token_hash = ? AND revoked_at IS NULL")
            .bind(token_hash)
            .fetch_optional(&state.pool)
            .await?;
    Ok(row.map(|(client_token_id,)| Session {
        session_id: Uuid::now_v7().to_string(),
        client_token_id,
    }))
}

/// 连接生命周期：发 hello_ok，然后同时处理客户端请求与网关事件。
async fn serve(socket: WebSocket, state: AppState, session: Session) {
    let (mut sink, mut stream) = socket.split();

    // 记录 token 最近使用时间；失败不影响连接。
    let _ = sqlx::query("UPDATE client_tokens SET last_used_at = ? WHERE id = ?")
        .bind(now_ms())
        .bind(&session.client_token_id)
        .execute(&state.pool)
        .await;

    let hello = hello_ok_frame(&state, &session.session_id);
    if super::send_json(&mut sink, &hello).await.is_err() {
        return;
    }

    let mut events = state.events.subscribe();
    let mut event_seq: u64 = 0;
    let mut last_inbound = Instant::now();
    let mut heartbeat = tokio::time::interval(Duration::from_millis(super::HEARTBEAT_INTERVAL_MS));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            incoming = stream.next() => {
                let message = match incoming {
                    Some(Ok(message)) => message,
                    Some(Err(err)) => {
                        if is_capacity_error(&err) {
                            tracing::warn!(
                                limit = MAX_FRAME_READ_BYTES,
                                "inbound frame exceeds read cap; sending 1009 is best effort"
                            );
                            send_close(&mut sink, 1009, "message too large").await;
                        }
                        break;
                    }
                    None => break,
                };
                last_inbound = Instant::now();
                match message {
                    Message::Text(text) => {
                        // 帧已完整读入，此时 1009 可以可靠送达。
                        if text.len() > MAX_FRAME_BYTES {
                            send_close(&mut sink, 1009, "message too large").await;
                            break;
                        }
                        let Ok(value) = serde_json::from_str::<Value>(text.as_str()) else {
                            let error = ProtocolError::invalid("frame must be valid JSON");
                            if send_protocol_error(&mut sink, None, error).await.is_err() { break; }
                            continue;
                        };
                        if !handle_frame(&state, &session, &mut sink, value).await {
                            break;
                        }
                    }
                    Message::Binary(bytes) => {
                        // 帧已完整读入，此时 1009 可以可靠送达。
                        if bytes.len() > MAX_FRAME_BYTES {
                            send_close(&mut sink, 1009, "message too large").await;
                            break;
                        }
                        let error = ProtocolError::invalid(format!(
                            "binary frames are not used in {PROTOCOL}"
                        ));
                        if send_protocol_error(&mut sink, None, error).await.is_err() { break; }
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            event = events.recv() => {
                match event {
                    Ok(event) => {
                        if let Some(frame) = event_frame(&session.client_token_id, &mut event_seq, event)
                            && super::send_json(&mut sink, &frame).await.is_err()
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        // 断档超过缓冲：要求客户端重建本地状态。
                        event_seq += 1;
                        let frame = resync_frame(event_seq, skipped);
                        if super::send_json(&mut sink, &frame).await.is_err() { break; }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            _ = heartbeat.tick() => {
                if heartbeat_expired(last_inbound, Instant::now()) {
                    send_close(&mut sink, 1001, "heartbeat timeout").await;
                    break;
                }
                let ping = Message::Ping(Bytes::new());
                if tokio::time::timeout(super::SEND_TIMEOUT, sink.send(ping)).await.is_err() {
                    break;
                }
            }
            _ = crate::state::wait_for_shutdown(state.shutdown_receiver()) => {
                // 停机时主动关闭会话，axum 的优雅停机不必等客户端先断开。
                let close = Message::Close(Some(CloseFrame {
                    code: 1001,
                    reason: "server shutting down".into(),
                }));
                let _ = tokio::time::timeout(super::SEND_TIMEOUT, sink.send(close)).await;
                break;
            }
        }
    }
}

/// 识别 tungstenite 的容量错误，按协议回送 1009 关闭码。
fn is_capacity_error(error: &axum::Error) -> bool {
    error
        .source()
        .and_then(|source| source.downcast_ref::<tungstenite::Error>())
        .is_some_and(|error| matches!(error, tungstenite::Error::Capacity(_)))
}

/// 尽力发送关闭帧；失败只记录，底层连接已不可用时不能继续恢复。
async fn send_close(sink: &mut SplitSink<WebSocket, Message>, code: u16, reason: &'static str) {
    let close = Message::Close(Some(CloseFrame {
        code,
        reason: reason.into(),
    }));
    match tokio::time::timeout(super::SEND_TIMEOUT, sink.send(close)).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => tracing::warn!(error = %err, code, "failed to send websocket close frame"),
        Err(_) => tracing::warn!(code, "timed out sending websocket close frame"),
    }
}

/// 构造断档重同步事件；原因和跳过数量必须让客户端能判断是否需要重建状态。
fn resync_frame(seq: u64, skipped: u64) -> Value {
    json!({
        "type": "event",
        "seq": seq,
        "event": "session.resync",
        "payload": { "reason": "event backlog lagged", "skipped": skipped },
        "ts": now_ms(),
    })
}

/// 判断距离最后一个入站帧是否已经超过心跳超时。
fn heartbeat_expired(last_inbound: Instant, now: Instant) -> bool {
    now.checked_duration_since(last_inbound).unwrap_or_default() >= HEARTBEAT_TIMEOUT
}

/// 处理一个已解析的入站帧；返回 `false` 表示应关闭连接。
async fn handle_frame(
    state: &AppState,
    session: &Session,
    sink: &mut SplitSink<WebSocket, Message>,
    value: Value,
) -> bool {
    let Some(object) = value.as_object() else {
        return send_protocol_error(
            sink,
            None,
            ProtocolError::invalid("frame must be a JSON object"),
        )
        .await
        .is_ok();
    };
    let frame_type = object.get("type").and_then(Value::as_str);
    let request_id = object.get("id").and_then(Value::as_str).map(str::to_owned);

    match frame_type {
        Some("request") => {
            // 协议要求吊销后在下一次请求时关闭连接。
            match token_active(state, &session.client_token_id).await {
                Ok(true) => {}
                Ok(false) => {
                    let error = ProtocolError::new("auth.invalid_token", "client token revoked");
                    let _ = send_protocol_error(sink, request_id, error).await;
                    return false;
                }
                Err(err) => {
                    let error = ProtocolError::internal(err);
                    let _ = send_protocol_error(sink, request_id, error).await;
                    return true;
                }
            }

            let Some(method) = object.get("method").and_then(Value::as_str) else {
                return send_protocol_error(
                    sink,
                    request_id,
                    ProtocolError::invalid("request missing method"),
                )
                .await
                .is_ok();
            };
            let params = object.get("params").cloned().unwrap_or(Value::Null);
            match handle_request(state, session, method, &params).await {
                Ok(result) => {
                    let frame = result_frame(request_id, result);
                    super::send_json(sink, &frame).await.is_ok()
                }
                Err(error) => send_protocol_error(sink, request_id, error).await.is_ok(),
            }
        }
        Some("hello") => {
            // v0.1 不缓存重放事件，hello 只用于确认会话。
            let frame = hello_ok_frame(state, &session.session_id);
            super::send_json(sink, &frame).await.is_ok()
        }
        Some("ping") => {
            let mut frame = json!({ "type": "pong", "ts": now_ms() });
            if let Some(id) = request_id {
                frame["id"] = Value::String(id);
            }
            super::send_json(sink, &frame).await.is_ok()
        }
        Some("ack") | Some("pong") => {
            // 本版本不回放事件，收到也无需处理。
            true
        }
        other => {
            let message = match other {
                Some(value) => format!("unsupported frame type `{value}`"),
                None => "frame missing type".to_owned(),
            };
            send_protocol_error(sink, request_id, ProtocolError::invalid(message))
                .await
                .is_ok()
        }
    }
}

/// 分发客户端请求方法。
async fn handle_request(
    state: &AppState,
    session: &Session,
    method: &str,
    params: &Value,
) -> Result<Value, ProtocolError> {
    match method {
        "message.send" => message_send(state, session, params).await,
        "message.status" => message_status(state, session, params).await,
        "ping" => Ok(json!({ "server_time": now_ms() })),
        other => Err(ProtocolError::invalid(format!("unknown method `{other}`"))),
    }
}

/// `message.send`：校验路由后落库出口任务（payload 加密），返回 `QUEUED`。
async fn message_send(
    state: &AppState,
    session: &Session,
    params: &Value,
) -> Result<Value, ProtocolError> {
    let platform = required_str(params, "platform")?;
    if !valid_platform(&platform) {
        return Err(ProtocolError::invalid(
            "platform must be 1-32 lowercase letters, digits, `_` or `-`",
        ));
    }
    let account = required_str(params, "account")?;
    if !valid_account(&account) {
        return Err(ProtocolError::invalid(
            "account must be 1-128 characters without whitespace or control characters",
        ));
    }
    let target = required_str(params, "target")?;
    if target.chars().count() > MAX_TARGET_CHARS {
        return Err(ProtocolError::invalid(format!(
            "target exceeds {MAX_TARGET_CHARS} characters"
        )));
    }
    if platform == "qq" {
        crate::qq::targets::parse_target(&target).map_err(|_| {
            ProtocolError::invalid("QQ target must be c2c:<openid> or group:<openid>")
        })?;
    }
    let text = params
        .get("content")
        .and_then(|content| content.get("text"))
        .and_then(Value::as_str)
        .ok_or_else(|| ProtocolError::invalid("missing field `content.text`"))?;
    if text.len() > MAX_TEXT_BYTES {
        return Err(ProtocolError::new(
            "request.too_large",
            "content.text exceeds 64 KiB",
        ));
    }
    let idempotency_key = required_str(params, "idempotency_key")?;
    if idempotency_key.is_empty() || idempotency_key.chars().count() > 256 {
        return Err(ProtocolError::invalid(
            "idempotency_key must be 1-256 characters",
        ));
    }

    let now = now_ms();
    let max_ttl_secs = state.config.gateway.job_ttl_secs.max(1);
    let ttl_secs = params
        .get("ttl_secs")
        .and_then(Value::as_i64)
        .unwrap_or(max_ttl_secs)
        .clamp(1, max_ttl_secs);
    let expires_at = now.saturating_add(ttl_secs.saturating_mul(1_000));

    let payload = serde_json::to_vec(&json!({ "target": target, "text": text }))
        .map_err(ProtocolError::internal)?;

    // 使用 BEGIN IMMEDIATE 把“查幂等键、检查 inflight、插入或重开”放在同一个写事务里。
    let mut tx = state
        .pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(ProtocolError::internal)?;
    let existing: Option<(String, String, i64)> = sqlx::query_as(
        "SELECT id, state, created_at FROM outbound_jobs \
         WHERE client_token_id = ? AND idempotency_key = ?",
    )
    .bind(&session.client_token_id)
    .bind(&idempotency_key)
    .fetch_optional(&mut *tx)
    .await
    .map_err(ProtocolError::internal)?;

    if let Some((existing_id, existing_state, created_at)) = existing {
        if matches!(existing_state.as_str(), "QUEUED" | "DISPATCHED" | "SENT") {
            tx.commit().await.map_err(ProtocolError::internal)?;
            tracing::info!(job_id = %existing_id, "message.send reused idempotent job");
            return Ok(job_accepted(existing_id, &existing_state, created_at));
        }

        ensure_route_available(state, &platform, &account).await?;
        ensure_inflight(state, &mut tx, &session.client_token_id).await?;
        // 重开必须复用已有 job_id 作为 AAD，不能用新生成的 UUID。
        let aad = format!("job:{existing_id}");
        let sealed = state
            .crypto
            .seal(aad.as_bytes(), &payload)
            .map_err(ProtocolError::internal)?;

        let updated = sqlx::query(
            "UPDATE outbound_jobs \
             SET platform = ?, account = ?, target = ?, payload_nonce = ?, payload_ciphertext = ?, \
                 state = 'QUEUED', attempts = 0, dispatch_token = '', send_started_at = 0, \
                 next_attempt_at = ?, last_error = NULL, \
                 created_at = ?, updated_at = ?, expires_at = ? \
             WHERE id = ? AND client_token_id = ? AND idempotency_key = ? \
               AND state IN ('FAILED', 'EXPIRED')",
        )
        .bind(&platform)
        .bind(&account)
        .bind(&target)
        .bind(&sealed.nonce)
        .bind(&sealed.ciphertext)
        .bind(now)
        .bind(now)
        .bind(now)
        .bind(expires_at)
        .bind(&existing_id)
        .bind(&session.client_token_id)
        .bind(&idempotency_key)
        .execute(&mut *tx)
        .await
        .map_err(ProtocolError::internal)?;
        if updated.rows_affected() == 1 {
            tx.commit().await.map_err(ProtocolError::internal)?;
            tracing::info!(job_id = %existing_id, "message.send reopened terminal job");
            super::dispatch::broadcast(
                state,
                &session.client_token_id,
                &existing_id,
                "QUEUED",
                None,
            );
            return Ok(job_accepted(existing_id, "QUEUED", now));
        }

        // 理论上 BEGIN IMMEDIATE 下不会发生；保留兜底以免返回错误的任务状态。
        let current: Option<(String, String, i64)> = sqlx::query_as(
            "SELECT id, state, created_at FROM outbound_jobs \
             WHERE client_token_id = ? AND idempotency_key = ?",
        )
        .bind(&session.client_token_id)
        .bind(&idempotency_key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(ProtocolError::internal)?;
        tx.commit().await.map_err(ProtocolError::internal)?;
        return current
            .map(|(id, job_state, accepted_at)| job_accepted(id, &job_state, accepted_at))
            .ok_or_else(|| ProtocolError::internal("idempotent job lookup failed"));
    }

    ensure_route_available(state, &platform, &account).await?;
    ensure_inflight(state, &mut tx, &session.client_token_id).await?;
    let job_id = Uuid::now_v7().to_string();
    let aad = format!("job:{job_id}");
    let sealed = state
        .crypto
        .seal(aad.as_bytes(), &payload)
        .map_err(ProtocolError::internal)?;

    sqlx::query(
        "INSERT INTO outbound_jobs \
         (id, client_token_id, platform, account, idempotency_key, target, payload_nonce, payload_ciphertext, \
          state, attempts, next_attempt_at, created_at, updated_at, expires_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'QUEUED', 0, ?, ?, ?, ?)",
    )
    .bind(&job_id)
    .bind(&session.client_token_id)
    .bind(&platform)
    .bind(&account)
    .bind(&idempotency_key)
    .bind(&target)
    .bind(&sealed.nonce)
    .bind(&sealed.ciphertext)
    .bind(now)
    .bind(now)
    .bind(now)
    .bind(expires_at)
    .execute(&mut *tx)
    .await
    .map_err(ProtocolError::internal)?;
    tx.commit().await.map_err(ProtocolError::internal)?;

    tracing::info!(
        job_id = %job_id,
        platform = %platform,
        account = %account,
        "message.send queued"
    );
    Ok(job_accepted(job_id, "QUEUED", now))
}

/// 只允许投递到未停机且未禁用的通道；暂时离线仍可持久排队。
async fn ensure_route_available(
    state: &AppState,
    platform: &str,
    account: &str,
) -> Result<(), ProtocolError> {
    let key = RouteKey::new(platform, account);
    let route = state.channels.read().await.get(&key).cloned();
    let Some(route) = route else {
        return Err(ProtocolError::new(
            "route.not_found",
            "platform/account is not configured",
        ));
    };
    if state.is_shutting_down() || route.state == ChannelState::Draining {
        return Err(ProtocolError::new(
            "route.unavailable",
            "gateway is shutting down",
        ));
    }
    if route.state == ChannelState::Disabled {
        return Err(ProtocolError::new(
            "route.unavailable",
            "platform/account is disabled",
        ));
    }
    Ok(())
}

/// 在发送事务内检查 per-token inflight 上限。
async fn ensure_inflight(
    state: &AppState,
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    client_token_id: &str,
) -> Result<(), ProtocolError> {
    let active: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM outbound_jobs \
         WHERE client_token_id = ? AND state IN ('QUEUED', 'DISPATCHED')",
    )
    .bind(client_token_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(ProtocolError::internal)?;
    let limit = state.config.gateway.max_inflight_per_client as i64;
    if active >= limit {
        return Err(ProtocolError::new(
            "request.too_many_inflight",
            "max_inflight limit reached",
        ));
    }
    Ok(())
}

/// 构造 `message.send` 的成功结果。
fn job_accepted(job_id: String, job_state: &str, accepted_at: i64) -> Value {
    json!({
        "job_id": job_id,
        "state": job_state,
        "accepted_at": accepted_at,
    })
}

/// `message.status`：按 client token 查询出口任务状态。
async fn message_status(
    state: &AppState,
    session: &Session,
    params: &Value,
) -> Result<Value, ProtocolError> {
    let job_id = required_str(params, "job_id")?;
    let row: Option<(String, String, i64, Option<String>, i64, i64)> = sqlx::query_as(
        "SELECT id, state, attempts, last_error, created_at, updated_at \
         FROM outbound_jobs WHERE id = ? AND client_token_id = ?",
    )
    .bind(&job_id)
    .bind(&session.client_token_id)
    .fetch_optional(&state.pool)
    .await
    .map_err(ProtocolError::internal)?;
    let Some((job_id, job_state, attempts, last_error, created_at, updated_at)) = row else {
        return Err(ProtocolError::new("job.not_found", "job not found"));
    };
    Ok(json!({
        "job_id": job_id,
        "state": job_state,
        "attempts": attempts,
        "last_error": last_error,
        "created_at": created_at,
        "updated_at": updated_at,
    }))
}

/// 从 params 里取必填字符串字段。
fn required_str(params: &Value, key: &str) -> Result<String, ProtocolError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| ProtocolError::invalid(format!("missing field `{key}`")))
}

/// 检查客户端 token 是否仍有效。
async fn token_active(state: &AppState, client_token_id: &str) -> anyhow::Result<bool> {
    let row: Option<(Option<i64>,)> =
        sqlx::query_as("SELECT revoked_at FROM client_tokens WHERE id = ?")
            .bind(client_token_id)
            .fetch_optional(&state.pool)
            .await?;
    Ok(matches!(row, Some((None,))))
}

/// 构造 hello_ok 帧。
fn hello_ok_frame(state: &AppState, session_id: &str) -> Value {
    json!({
        "type": "hello_ok",
        "payload": {
            "session_id": session_id,
            "protocol": PROTOCOL,
            "server_time": now_ms(),
            "heartbeat_interval_ms": super::HEARTBEAT_INTERVAL_MS,
            "max_inflight": state.config.gateway.max_inflight_per_client,
            "last_event_seq": 0,
        },
    })
}

/// 构造成功 result 帧。
fn result_frame(request_id: Option<String>, result: Value) -> Value {
    match request_id {
        Some(id) => json!({ "id": id, "type": "result", "ok": true, "result": result }),
        None => json!({ "type": "result", "ok": true, "result": result }),
    }
}

/// 构造失败 result 帧并打印原因。
async fn send_protocol_error(
    sink: &mut SplitSink<WebSocket, Message>,
    request_id: Option<String>,
    error: ProtocolError,
) -> Result<(), axum::Error> {
    tracing::debug!(code = error.code, message = %error.message, "client request rejected");
    let frame = match request_id {
        Some(id) => json!({
            "id": id,
            "type": "result",
            "ok": false,
            "error": { "code": error.code, "message": error.message },
        }),
        None => json!({
            "type": "result",
            "ok": false,
            "error": { "code": error.code, "message": error.message },
        }),
    };
    super::send_json(sink, &frame).await
}

/// 把网关事件转换成客户端事件帧；只发送给创建任务的 token。
fn event_frame(client_token_id: &str, event_seq: &mut u64, event: GatewayEvent) -> Option<Value> {
    match event {
        GatewayEvent::JobUpdated {
            client_token_id: event_token,
            job_id,
            state,
            error,
        } => {
            if event_token != client_token_id {
                return None;
            }
            *event_seq += 1;
            Some(json!({
                "type": "event",
                "seq": event_seq,
                "event": "job.updated",
                "payload": { "job_id": job_id, "state": state, "error": error },
                "ts": now_ms(),
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_expires_after_the_timeout() {
        let now = Instant::now();
        assert!(!heartbeat_expired(now, now));
        assert!(!heartbeat_expired(
            now,
            now + HEARTBEAT_TIMEOUT - Duration::from_millis(1)
        ));
        assert!(heartbeat_expired(now, now + HEARTBEAT_TIMEOUT));
    }

    #[test]
    fn resync_frame_has_the_protocol_shape() {
        let frame = resync_frame(7, 42);
        assert_eq!(frame["type"], "event");
        assert_eq!(frame["seq"], 7);
        assert_eq!(frame["event"], "session.resync");
        assert_eq!(frame["payload"]["reason"], "event backlog lagged");
        assert_eq!(frame["payload"]["skipped"], 42);
        assert!(frame["ts"].as_i64().is_some());
    }
}
