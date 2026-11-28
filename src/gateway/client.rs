//! 客户端 WS：鉴权、握手、请求分发与事件推送。
//!
//! 帧格式遵循 `docs/protocol/client-ws-v1alpha2.md`。

use axum::{
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use futures_util::{StreamExt, stream::SplitSink};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::{
    state::{AppState, GatewayEvent},
    timeutil::now_ms,
};

/// 本端点支持的客户端子协议。
const PROTOCOL: &str = "im-gateway.client.v1alpha2";
/// 单条消息正文上限，与协议一致（64 KiB）。
const MAX_TEXT_BYTES: usize = 64 * 1024;
/// target 最大字符数，与协议一致。
const MAX_TARGET_CHARS: usize = 512;

/// 一次已鉴权的客户端连接。
struct Session {
    /// 本连接会话 ID。
    session_id: String,
    tenant_id: String,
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
    let row: Option<(String, String)> = sqlx::query_as(
        "SELECT id, tenant_id FROM client_tokens WHERE token_hash = ? AND revoked_at IS NULL",
    )
    .bind(token_hash)
    .fetch_optional(&state.pool)
    .await?;
    Ok(row.map(|(client_token_id, tenant_id)| Session {
        session_id: Uuid::now_v7().to_string(),
        tenant_id,
        client_token_id,
    }))
}

/// 连接生命周期：发 hello_ok，然后同时处理客户端请求与中心事件。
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

    loop {
        tokio::select! {
            incoming = stream.next() => {
                let Some(Ok(message)) = incoming else { break };
                match message {
                    Message::Text(text) => {
                        let Ok(value) = serde_json::from_str::<Value>(text.as_str()) else {
                            let error = ProtocolError::invalid("frame must be valid JSON");
                            if send_protocol_error(&mut sink, None, error).await.is_err() { break; }
                            continue;
                        };
                        if !handle_frame(&state, &session, &mut sink, value).await {
                            break;
                        }
                    }
                    Message::Binary(_) => {
                        let error = ProtocolError::invalid("binary frames are not used in v1alpha2");
                        if send_protocol_error(&mut sink, None, error).await.is_err() { break; }
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            event = events.recv() => {
                match event {
                    Ok(event) => {
                        if let Some(frame) = event_frame(&session.tenant_id, &mut event_seq, event)
                            && super::send_json(&mut sink, &frame).await.is_err()
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        // 断档超过缓冲：要求客户端重建本地状态。
                        event_seq += 1;
                        let frame = json!({
                            "type": "event",
                            "seq": event_seq,
                            "event": "session.resync",
                            "payload": { "reason": "event backlog lagged", "skipped": skipped },
                            "ts": now_ms(),
                        });
                        if super::send_json(&mut sink, &frame).await.is_err() { break; }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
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
            // 本版本不回放事件，ack 仅保持协议兼容。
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
        "account.list" => account_list(state, session).await,
        "ping" => Ok(json!({ "server_time": now_ms() })),
        other => Err(ProtocolError::invalid(format!("unknown method `{other}`"))),
    }
}

/// `message.send`：校验账号归属后落库出口任务（payload 加密），返回 `QUEUED`。
async fn message_send(
    state: &AppState,
    session: &Session,
    params: &Value,
) -> Result<Value, ProtocolError> {
    let account_id = required_str(params, "account_id")?;
    let target = required_str(params, "target")?;
    if target.chars().count() > MAX_TARGET_CHARS {
        return Err(ProtocolError::invalid(format!(
            "target exceeds {MAX_TARGET_CHARS} characters"
        )));
    }
    // 协议用 content.text；同时兼容扁平 text，方便早期客户端。
    let text = params
        .get("content")
        .and_then(|content| content.get("text"))
        .and_then(Value::as_str)
        .or_else(|| params.get("text").and_then(Value::as_str))
        .ok_or_else(|| ProtocolError::invalid("missing field `content.text`"))?;
    if text.len() > MAX_TEXT_BYTES {
        return Err(ProtocolError::new(
            "request.too_large",
            "content.text exceeds 64 KiB",
        ));
    }
    let idempotency_key = required_str(params, "idempotency_key")?;
    if idempotency_key.is_empty() {
        return Err(ProtocolError::invalid("idempotency_key must not be empty"));
    }

    // 账号必须属于当前租户，否则按不存在处理，避免泄露其他租户信息。
    let account: Option<(String, String)> =
        sqlx::query_as("SELECT id, platform FROM channel_accounts WHERE id = ? AND tenant_id = ?")
            .bind(&account_id)
            .bind(&session.tenant_id)
            .fetch_optional(&state.pool)
            .await
            .map_err(ProtocolError::internal)?;
    let Some((account_id, _platform)) = account else {
        return Err(ProtocolError::new(
            "account.not_found",
            "account does not belong to this tenant",
        ));
    };

    let now = now_ms();
    let max_ttl_secs = state.config.gateway.job_ttl_secs.max(1);
    let ttl_secs = params
        .get("ttl_secs")
        .and_then(Value::as_i64)
        .unwrap_or(max_ttl_secs)
        .clamp(1, max_ttl_secs);
    let expires_at = now + ttl_secs * 1_000;

    let job_id = Uuid::now_v7().to_string();
    let payload = serde_json::to_vec(&json!({ "target": target, "text": text }))
        .map_err(ProtocolError::internal)?;
    let aad = format!("job:{job_id}");
    let sealed = state
        .crypto
        .seal(aad.as_bytes(), &payload)
        .map_err(ProtocolError::internal)?;

    // 幂等键冲突时不覆盖已有任务，直接复用已有 job_id。
    let inserted = sqlx::query(
        "INSERT INTO outbound_jobs \
         (id, tenant_id, account_id, client_token_id, idempotency_key, target, payload_nonce, payload_ciphertext, \
          state, attempts, next_attempt_at, created_at, updated_at, expires_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'QUEUED', 0, ?, ?, ?, ?) \
         ON CONFLICT (tenant_id, account_id, idempotency_key) DO NOTHING",
    )
    .bind(&job_id)
    .bind(&session.tenant_id)
    .bind(&account_id)
    .bind(&session.client_token_id)
    .bind(&idempotency_key)
    .bind(&target)
    .bind(&sealed.nonce)
    .bind(&sealed.ciphertext)
    .bind(now)
    .bind(now)
    .bind(now)
    .bind(expires_at)
    .execute(&state.pool)
    .await
    .map_err(ProtocolError::internal)?;

    if inserted.rows_affected() == 0 {
        let existing: Option<(String, String, i64)> = sqlx::query_as(
            "SELECT id, state, created_at FROM outbound_jobs \
             WHERE tenant_id = ? AND account_id = ? AND idempotency_key = ?",
        )
        .bind(&session.tenant_id)
        .bind(&account_id)
        .bind(&idempotency_key)
        .fetch_optional(&state.pool)
        .await
        .map_err(ProtocolError::internal)?;
        let Some((job_id, job_state, created_at)) = existing else {
            return Err(ProtocolError::internal("idempotent job lookup failed"));
        };
        tracing::info!(job_id = %job_id, "message.send reused idempotent job");
        return Ok(json!({
            "job_id": job_id,
            "state": job_state,
            "accepted_at": created_at,
        }));
    }

    tracing::info!(job_id = %job_id, account_id = %account_id, "message.send queued");
    Ok(json!({
        "job_id": job_id,
        "state": "QUEUED",
        "accepted_at": now,
    }))
}

/// `message.status`：按租户查询出口任务状态。
async fn message_status(
    state: &AppState,
    session: &Session,
    params: &Value,
) -> Result<Value, ProtocolError> {
    let job_id = required_str(params, "job_id")?;
    let row: Option<(String, String, i64, Option<String>, i64, i64)> = sqlx::query_as(
        "SELECT id, state, attempts, last_error, created_at, updated_at \
         FROM outbound_jobs WHERE id = ? AND tenant_id = ?",
    )
    .bind(&job_id)
    .bind(&session.tenant_id)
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

/// `account.list`：列出当前租户的账号。
async fn account_list(state: &AppState, session: &Session) -> Result<Value, ProtocolError> {
    let rows: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT id, platform, display_name, state FROM channel_accounts \
         WHERE tenant_id = ? ORDER BY created_at",
    )
    .bind(&session.tenant_id)
    .fetch_all(&state.pool)
    .await
    .map_err(ProtocolError::internal)?;
    let accounts: Vec<Value> = rows
        .into_iter()
        .map(|(id, platform, display_name, state)| {
            json!({
                "id": id,
                "platform": platform,
                "display_name": display_name,
                "state": state,
            })
        })
        .collect();
    Ok(json!({ "accounts": accounts }))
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

/// 把中心事件转换成客户端事件帧；租户不匹配时丢弃。
fn event_frame(tenant_id: &str, event_seq: &mut u64, event: GatewayEvent) -> Option<Value> {
    match event {
        GatewayEvent::JobUpdated {
            tenant_id: event_tenant,
            job_id,
            state,
            error,
        } => {
            if event_tenant != tenant_id {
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
        GatewayEvent::Inbound {
            tenant_id: event_tenant,
            event_id,
            account_id,
            payload,
        } => {
            if event_tenant != tenant_id {
                return None;
            }
            *event_seq += 1;
            // payload 是上游 JSON 字符串；解析失败时按字符串透传。
            let content = serde_json::from_str::<Value>(&payload).unwrap_or(Value::String(payload));
            Some(json!({
                "type": "event",
                "seq": event_seq,
                "event": "inbound.message",
                "payload": { "event_id": event_id, "account_id": account_id, "content": content },
                "ts": now_ms(),
            }))
        }
    }
}
