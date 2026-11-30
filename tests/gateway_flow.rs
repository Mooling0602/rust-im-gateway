//! 网关 + 进程内 mock 通道 + 最小测试客户端的端到端测试。
//!
//! 不依赖外部网络：SQLite 用内存库，HTTP/WS 服务监听 `127.0.0.1:0`。

use std::{net::SocketAddr, time::Duration};

use anyhow::{Context, Result, bail};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use sqlx::{SqlitePool, sqlite::SqlitePoolOptions};
use tokio::task::JoinHandle;
use tokio_tungstenite::{
    WebSocketStream, connect_async,
    tungstenite::{
        ClientRequestBuilder, Error as WsError, Message,
        error::ProtocolError,
        http::{StatusCode, Uri},
    },
};
use uuid::Uuid;

use rust_im_gateway::{
    channel,
    config::{ChannelConfig, Config},
    crypto::Crypto,
    gateway,
    hash::sha256_hex,
    state::AppState,
    timeutil::now_ms,
};

const CLIENT_TOKEN: &str = "dev-token";
const OTHER_TOKEN: &str = "other-token";
const PLATFORM: &str = "mock";

/// 一套跑在内存里的测试网关。
struct TestCenter {
    pool: SqlitePool,
    addr: SocketAddr,
    server: JoinHandle<()>,
    dispatcher: JoinHandle<()>,
    state: AppState,
}

impl TestCenter {
    /// 建库、插入 token、启动两个 mock 通道与网关。
    async fn start() -> Result<Self> {
        Self::start_with(|_| {}).await
    }

    /// 与 [`Self::start`] 相同，但允许测试覆盖配置。
    async fn start_with(configure: impl FnOnce(&mut Config)) -> Result<Self> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .context("connect in-memory sqlite")?;
        sqlx::migrate!()
            .run(&pool)
            .await
            .context("run migrations")?;

        let now = now_ms();
        for (name, token) in [("test-client", CLIENT_TOKEN), ("other-client", OTHER_TOKEN)] {
            sqlx::query(
                "INSERT INTO client_tokens (id, name, token_hash, created_at) VALUES (?, ?, ?, ?)",
            )
            .bind(Uuid::now_v7().to_string())
            .bind(name)
            .bind(sha256_hex(token))
            .bind(now)
            .execute(&pool)
            .await?;
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind test listener")?;
        let addr = listener.local_addr()?;

        let mut config = Config::default();
        config.gateway.dispatch_tick_ms = 25;
        config.gateway.job_ttl_secs = 3_600;
        config.channels = vec![
            channel_config("mock-a", true),
            channel_config("mock-b", true),
            channel_config("disabled", false),
        ];
        configure(&mut config);

        let state = AppState::new(config, pool.clone(), Crypto::from_key([7u8; 32]));
        channel::start_all(&state).await?;
        let server_state = state.clone();
        let server = tokio::spawn(async move {
            if let Err(err) = axum::serve(listener, gateway::router(server_state)).await {
                tracing::error!(error = %err, "test server stopped");
            }
        });
        let dispatcher = gateway::spawn(state.clone());

        Ok(Self {
            pool,
            addr,
            server,
            dispatcher,
            state,
        })
    }

    /// 收尾：停后台任务、关连接池。
    async fn shutdown(self) {
        self.dispatcher.abort();
        self.server.abort();
        self.pool.close().await;
    }
}

fn channel_config(account: &str, enabled: bool) -> ChannelConfig {
    ChannelConfig {
        account: account.to_owned(),
        display_name: format!("Mock {account}"),
        enabled,
        ..ChannelConfig::default()
    }
}

/// 超过读取硬上限时，允许传输层已断开或关闭握手未完成，但其他错误仍需失败。
fn is_expected_transport_close(error: &WsError) -> bool {
    match error {
        WsError::ConnectionClosed => true,
        WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake) => true,
        WsError::Io(error) => matches!(
            error.kind(),
            std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::UnexpectedEof
                | std::io::ErrorKind::ConnectionAborted
        ),
        _ => false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn message_send_reaches_sent_and_is_idempotent() -> Result<()> {
    let center = TestCenter::start().await?;

    let bad_request =
        ClientRequestBuilder::new(format!("ws://{}/v1/connect", center.addr).parse::<Uri>()?)
            .with_header("Authorization", "Bearer wrong-token");
    match connect_async(bad_request).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
        Err(err) => bail!("unexpected connect error: {err}"),
        Ok(_) => bail!("invalid client token was accepted"),
    }

    let mut client = connect_client(center.addr, CLIENT_TOKEN).await?;
    let params = json!({
        "platform": PLATFORM,
        "account": "mock-a",
        "target": "chat-1",
        "content": { "text": "hello from test" },
        "idempotency_key": "order-123-notify-1",
    });
    send_request(&mut client, "message.send", params.clone()).await?;
    let accepted = recv_result(&mut client).await?;
    assert_eq!(accepted["ok"], true, "message.send rejected: {accepted}");
    let job_id = accepted["result"]["job_id"]
        .as_str()
        .context("message.send result missing job_id")?
        .to_owned();
    assert_eq!(accepted["result"]["state"], "QUEUED");

    send_request(&mut client, "message.send", params).await?;
    let duplicate = recv_result(&mut client).await?;
    assert_eq!(duplicate["ok"], true);
    assert_eq!(duplicate["result"]["job_id"], job_id);

    wait_job_state(&center.pool, &job_id, "SENT").await?;
    let (platform, account): (String, String) =
        sqlx::query_as("SELECT platform, account FROM outbound_jobs WHERE id = ?")
            .bind(&job_id)
            .fetch_one(&center.pool)
            .await?;
    assert_eq!(platform, PLATFORM);
    assert_eq!(account, "mock-a");

    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routes_to_two_channels_and_rejects_unknown_routes() -> Result<()> {
    let center = TestCenter::start().await?;
    let mut client = connect_client(center.addr, CLIENT_TOKEN).await?;

    let mut job_ids = Vec::new();
    for (account, key) in [("mock-a", "route-a"), ("mock-b", "route-b")] {
        let params = json!({
            "platform": PLATFORM,
            "account": account,
            "target": "chat-1",
            "content": { "text": "hello" },
            "idempotency_key": key,
        });
        send_request(&mut client, "message.send", params).await?;
        let accepted = recv_result(&mut client).await?;
        assert_eq!(
            accepted["ok"], true,
            "send to {account} rejected: {accepted}"
        );
        job_ids.push(
            accepted["result"]["job_id"]
                .as_str()
                .context("missing job_id")?
                .to_owned(),
        );
    }
    for job_id in &job_ids {
        wait_job_state(&center.pool, job_id, "SENT").await?;
    }

    let rows: Vec<(String, String, String)> =
        sqlx::query_as("SELECT platform, account, state FROM outbound_jobs ORDER BY account")
            .fetch_all(&center.pool)
            .await?;
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|(_, _, state)| state == "SENT"), "{rows:?}");
    assert_eq!(rows[0].0, PLATFORM);
    assert_eq!(rows[0].1, "mock-a");
    assert_eq!(rows[1].1, "mock-b");

    let unknown = json!({
        "platform": PLATFORM,
        "account": "missing",
        "target": "chat-1",
        "content": { "text": "hello" },
        "idempotency_key": "unknown-route",
    });
    send_request(&mut client, "message.send", unknown).await?;
    let rejected = recv_result(&mut client).await?;
    assert_eq!(rejected["ok"], false);
    assert_eq!(rejected["error"]["code"], "route.not_found");

    let disabled = json!({
        "platform": PLATFORM,
        "account": "disabled",
        "target": "chat-1",
        "content": { "text": "hello" },
        "idempotency_key": "disabled-route",
    });
    send_request(&mut client, "message.send", disabled).await?;
    let rejected = recv_result(&mut client).await?;
    assert_eq!(rejected["ok"], false);
    assert_eq!(rejected["error"]["code"], "route.unavailable");

    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn job_status_is_scoped_to_the_creating_token() -> Result<()> {
    let center = TestCenter::start().await?;
    let mut first = connect_client(center.addr, CLIENT_TOKEN).await?;
    let params = json!({
        "platform": PLATFORM,
        "account": "mock-a",
        "target": "chat-1",
        "content": { "text": "private" },
        "idempotency_key": "private-job",
    });
    send_request(&mut first, "message.send", params).await?;
    let accepted = recv_result(&mut first).await?;
    let job_id = accepted["result"]["job_id"]
        .as_str()
        .context("missing job_id")?
        .to_owned();

    let mut second = connect_client(center.addr, OTHER_TOKEN).await?;
    send_request(&mut second, "message.status", json!({ "job_id": job_id })).await?;
    let result = recv_result(&mut second).await?;
    assert_eq!(result["ok"], false);
    assert_eq!(result["error"]["code"], "job.not_found");

    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dispatcher_retries_and_expires_jobs() -> Result<()> {
    let center = TestCenter::start().await?;
    let crypto = Crypto::from_key([7u8; 32]);
    let now = now_ms();

    let retry_job = seed_job(
        &center,
        &crypto,
        "mock-a",
        "DISPATCHED",
        1,
        now - 31_000,
        now + 3_600_000,
    )
    .await?;
    let failed_job = seed_job(
        &center,
        &crypto,
        "mock-a",
        "DISPATCHED",
        3,
        now - 31_000,
        now + 3_600_000,
    )
    .await?;
    let expired_job = seed_job(&center, &crypto, "mock-b", "QUEUED", 0, now, now - 1_000).await?;

    wait_job_state(&center.pool, &retry_job, "SENT").await?;
    wait_job_state(&center.pool, &failed_job, "FAILED").await?;
    wait_job_state(&center.pool, &expired_job, "EXPIRED").await?;

    let (attempts,): (i64,) = sqlx::query_as("SELECT attempts FROM outbound_jobs WHERE id = ?")
        .bind(&retry_job)
        .fetch_one(&center.pool)
        .await?;
    assert_eq!(attempts, 2, "timed-out job should be retried once");

    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unavailable_routes_do_not_starve_the_batch() -> Result<()> {
    let center = TestCenter::start().await?;
    let crypto = Crypto::from_key([7u8; 32]);
    let now = now_ms();
    for _ in 0..32 {
        seed_job(
            &center,
            &crypto,
            "disabled",
            "QUEUED",
            0,
            now,
            now + 3_600_000,
        )
        .await?;
    }
    let healthy = seed_job(
        &center,
        &crypto,
        "mock-a",
        "QUEUED",
        0,
        now,
        now + 3_600_000,
    )
    .await?;

    wait_job_state(&center.pool, &healthy, "SENT").await?;
    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_tick_does_not_starve_an_online_route() -> Result<()> {
    let center = TestCenter::start_with(|config| {
        config.gateway.dispatch_tick_ms = 6_000;
    })
    .await?;
    let crypto = Crypto::from_key([7u8; 32]);
    let now = now_ms();
    for _ in 0..32 {
        seed_job(
            &center,
            &crypto,
            "disabled",
            "QUEUED",
            0,
            now,
            now + 3_600_000,
        )
        .await?;
    }
    let healthy = seed_job(
        &center,
        &crypto,
        "mock-a",
        "QUEUED",
        0,
        now,
        now + 3_600_000,
    )
    .await?;

    wait_job_state(&center.pool, &healthy, "SENT").await?;
    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_channel_queue_backs_off_and_does_not_starve_other_routes() -> Result<()> {
    let center = TestCenter::start_with(|config| {
        config.channels[0]
            .options
            .insert("delay_ms".to_owned(), toml::Value::Integer(30_000));
    })
    .await?;
    let crypto = Crypto::from_key([7u8; 32]);
    let now = now_ms();
    for _ in 0..300 {
        seed_job(
            &center,
            &crypto,
            "mock-a",
            "QUEUED",
            0,
            now,
            now + 3_600_000,
        )
        .await?;
    }
    let healthy = seed_job(
        &center,
        &crypto,
        "mock-b",
        "QUEUED",
        0,
        now,
        now + 3_600_000,
    )
    .await?;

    wait_job_state(&center.pool, &healthy, "SENT").await?;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let (next_attempt_at,): (i64,) = loop {
        let row: Option<(i64,)> = sqlx::query_as(
            "SELECT next_attempt_at FROM outbound_jobs \
             WHERE state = 'QUEUED' AND last_error = 'channel queue full' LIMIT 1",
        )
        .fetch_optional(&center.pool)
        .await?;
        if let Some(row) = row {
            break row;
        }
        if tokio::time::Instant::now() > deadline {
            bail!("no job observed with a full channel queue");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert!(
        next_attempt_at >= now_ms() + 1_000,
        "full queue retry should be delayed, got {next_attempt_at}"
    );

    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_job_is_reopened_with_the_same_job_id() -> Result<()> {
    let center = TestCenter::start_with(|config| {
        config.gateway.dispatch_tick_ms = 1_000;
    })
    .await?;
    let crypto = Crypto::from_key([7u8; 32]);
    let now = now_ms();
    let job_id = seed_job(
        &center,
        &crypto,
        "mock-a",
        "FAILED",
        1,
        now,
        now + 3_600_000,
    )
    .await?;

    let mut client = connect_client(center.addr, CLIENT_TOKEN).await?;
    let params = json!({
        "platform": PLATFORM,
        "account": "mock-a",
        "target": "chat-1",
        "content": { "text": "retry after failure" },
        "idempotency_key": job_id,
    });
    send_request(&mut client, "message.send", params).await?;
    let mut accepted = None;
    let mut queued_event = false;
    while accepted.is_none() || !queued_event {
        let frame = recv_json(&mut client).await?;
        if frame["type"] == "result" {
            accepted = Some(frame);
        } else if frame["event"] == "job.updated"
            && frame["payload"]["job_id"] == job_id
            && frame["payload"]["state"] == "QUEUED"
        {
            queued_event = true;
        }
    }
    let accepted = accepted.context("missing message.send result")?;
    assert_eq!(accepted["ok"], true, "message.send rejected: {accepted}");
    assert_eq!(accepted["result"]["job_id"], job_id);
    assert_eq!(accepted["result"]["state"], "QUEUED");
    assert!(queued_event, "reopened job must broadcast QUEUED");

    wait_job_state(&center.pool, &job_id, "SENT").await?;
    let (attempts, nonce_len, ciphertext_len): (i64, i64, i64) = sqlx::query_as(
        "SELECT attempts, length(payload_nonce), length(payload_ciphertext) \
         FROM outbound_jobs WHERE id = ?",
    )
    .bind(&job_id)
    .fetch_one(&center.pool)
    .await?;
    assert_eq!(attempts, 1);
    assert_eq!((nonce_len, ciphertext_len), (0, 0));

    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sent_job_remains_idempotent() -> Result<()> {
    let center = TestCenter::start().await?;
    let mut client = connect_client(center.addr, CLIENT_TOKEN).await?;
    let params = json!({
        "platform": PLATFORM,
        "account": "mock-a",
        "target": "chat-1",
        "content": { "text": "already sent" },
        "idempotency_key": "sent-key",
    });
    send_request(&mut client, "message.send", params.clone()).await?;
    let accepted = recv_result(&mut client).await?;
    let job_id = accepted["result"]["job_id"]
        .as_str()
        .context("missing job_id")?
        .to_owned();
    wait_job_state(&center.pool, &job_id, "SENT").await?;

    send_request(&mut client, "message.send", params).await?;
    let duplicate = recv_result(&mut client).await?;
    assert_eq!(duplicate["ok"], true);
    assert_eq!(duplicate["result"]["job_id"], job_id);
    assert_eq!(duplicate["result"]["state"], "SENT");

    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inflight_limit_is_enforced_per_token() -> Result<()> {
    let center = TestCenter::start_with(|config| {
        config.gateway.max_inflight_per_client = 1;
    })
    .await?;
    let crypto = Crypto::from_key([7u8; 32]);
    let now = now_ms();
    let active = seed_job(
        &center,
        &crypto,
        "disabled",
        "QUEUED",
        0,
        now,
        now + 3_600_000,
    )
    .await?;

    let mut client = connect_client(center.addr, CLIENT_TOKEN).await?;
    let params = json!({
        "platform": PLATFORM,
        "account": "mock-a",
        "target": "chat-1",
        "content": { "text": "over limit" },
        "idempotency_key": "inflight-key",
    });
    send_request(&mut client, "message.send", params.clone()).await?;
    let rejected = recv_result(&mut client).await?;
    assert_eq!(rejected["ok"], false);
    assert_eq!(rejected["error"]["code"], "request.too_many_inflight");

    sqlx::query("UPDATE outbound_jobs SET state = 'EXPIRED' WHERE id = ?")
        .bind(&active)
        .execute(&center.pool)
        .await?;
    send_request(&mut client, "message.send", params).await?;
    let accepted = recv_result(&mut client).await?;
    assert_eq!(accepted["ok"], true, "message.send rejected: {accepted}");
    let job_id = accepted["result"]["job_id"]
        .as_str()
        .context("missing job_id")?
        .to_owned();
    wait_job_state(&center.pool, &job_id, "SENT").await?;

    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn terminal_jobs_are_collected() -> Result<()> {
    let center = TestCenter::start_with(|config| {
        config.gateway.terminal_retention_secs = 0;
    })
    .await?;
    let crypto = Crypto::from_key([7u8; 32]);
    let now = now_ms();
    let terminal = seed_job(
        &center,
        &crypto,
        "mock-a",
        "SENT",
        1,
        now - 1_000,
        now + 3_600_000,
    )
    .await?;
    let active = seed_job(
        &center,
        &crypto,
        "disabled",
        "QUEUED",
        0,
        now,
        now + 3_600_000,
    )
    .await?;

    wait_job_missing(&center.pool, &terminal).await?;
    let (active_exists,): (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM outbound_jobs WHERE id = ?")
            .bind(&active)
            .fetch_one(&center.pool)
            .await?;
    assert_eq!(active_exists, 1, "active jobs must survive GC");

    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_text_is_rejected() -> Result<()> {
    let center = TestCenter::start().await?;
    let mut client = connect_client(center.addr, CLIENT_TOKEN).await?;
    let params = json!({
        "platform": PLATFORM,
        "account": "mock-a",
        "target": "chat-1",
        "content": { "text": "x".repeat(64 * 1024 + 1) },
        "idempotency_key": "too-large",
    });
    send_request(&mut client, "message.send", params).await?;
    let rejected = recv_result(&mut client).await?;
    assert_eq!(rejected["ok"], false);
    assert_eq!(rejected["error"]["code"], "request.too_large");

    send_request(&mut client, "ping", json!({})).await?;
    let pong = recv_result(&mut client).await?;
    assert_eq!(pong["ok"], true, "connection should remain usable");
    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fast_failure_result_is_not_lost() -> Result<()> {
    let center = TestCenter::start_with(|config| {
        config.channels[0]
            .options
            .insert("delay_ms".to_owned(), toml::Value::Integer(0));
        config.channels[0]
            .options
            .insert("fail".to_owned(), toml::Value::Boolean(true));
    })
    .await?;
    let mut client = connect_client(center.addr, CLIENT_TOKEN).await?;
    let params = json!({
        "platform": PLATFORM,
        "account": "mock-a",
        "target": "chat-1",
        "content": { "text": "fast failure" },
        "idempotency_key": "fast-failure",
    });
    send_request(&mut client, "message.send", params).await?;
    let accepted = recv_result(&mut client).await?;
    let job_id = accepted["result"]["job_id"]
        .as_str()
        .context("missing job_id")?
        .to_owned();
    wait_job_state(&center.pool, &job_id, "FAILED").await?;
    let (attempts,): (i64,) = sqlx::query_as("SELECT attempts FROM outbound_jobs WHERE id = ?")
        .bind(&job_id)
        .fetch_one(&center.pool)
        .await?;
    assert_eq!(attempts, 1);
    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_frame_closes_the_connection() -> Result<()> {
    let center = TestCenter::start().await?;
    let mut client = connect_client(center.addr, CLIENT_TOKEN).await?;
    let frame = json!({
        "type": "request",
        "method": "message.send",
        "params": {
            "platform": PLATFORM,
            "account": "mock-a",
            "target": "chat-1",
            "content": { "text": "x".repeat(600 * 1024) },
            "idempotency_key": "too-large-frame",
        }
    });
    let _ = client.send(Message::text(frame.to_string())).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let next = tokio::time::timeout(remaining, client.next())
            .await
            .context("timed out waiting for close")?;
        match next {
            Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
            Some(Ok(Message::Close(Some(frame)))) => {
                assert_eq!(u16::from(frame.code), 1009);
                break;
            }
            other => bail!("unexpected frame after oversized message: {other:?}"),
        }
    }
    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_frame_beyond_read_cap_closes_the_connection() -> Result<()> {
    let center = TestCenter::start().await?;
    let mut client = connect_client(center.addr, CLIENT_TOKEN).await?;
    let frame = json!({
        "type": "request",
        "method": "message.send",
        "params": {
            "platform": PLATFORM,
            "account": "mock-a",
            "target": "chat-1",
            "content": { "text": "x".repeat(3 * 1024 * 1024) },
            "idempotency_key": "beyond-read-cap",
        }
    });
    let _ = client.send(Message::text(frame.to_string())).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let next = tokio::time::timeout(remaining, client.next())
            .await
            .context("timed out waiting for close")?;
        match next {
            Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
            Some(Ok(Message::Close(Some(frame)))) => {
                assert_eq!(u16::from(frame.code), 1009);
                break;
            }
            // 超过读取硬上限时只保证尽力发送 1009，传输层直接关闭也可接受。
            Some(Err(error)) if is_expected_transport_close(&error) => break,
            Some(Err(error)) => bail!("unexpected websocket error after oversized frame: {error}"),
            None => break,
            other => bail!("unexpected frame after oversized message: {other:?}"),
        }
    }
    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_closes_sessions_with_1001() -> Result<()> {
    let center = TestCenter::start().await?;
    let mut client = connect_client(center.addr, CLIENT_TOKEN).await?;
    center.state.begin_shutdown();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let next = tokio::time::timeout(remaining, client.next())
            .await
            .context("timed out waiting for shutdown close")?;
        match next {
            Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
            Some(Ok(Message::Close(Some(frame)))) => {
                assert_eq!(u16::from(frame.code), 1001);
                assert_eq!(frame.reason.as_str(), "server shutting down");
                break;
            }
            other => bail!("unexpected frame during shutdown: {other:?}"),
        }
    }
    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoked_token_sends_error_then_closes() -> Result<()> {
    let center = TestCenter::start().await?;
    let mut client = connect_client(center.addr, CLIENT_TOKEN).await?;
    sqlx::query("UPDATE client_tokens SET revoked_at = ? WHERE token_hash = ?")
        .bind(now_ms())
        .bind(sha256_hex(CLIENT_TOKEN))
        .execute(&center.pool)
        .await?;

    send_request(&mut client, "ping", json!({})).await?;
    let rejected = recv_json(&mut client).await?;
    assert_eq!(rejected["ok"], false);
    assert_eq!(rejected["error"]["code"], "auth.invalid_token");

    let next = tokio::time::timeout(Duration::from_secs(5), client.next())
        .await
        .context("timed out waiting for close")?;
    assert!(matches!(
        next,
        None | Some(Err(_)) | Some(Ok(Message::Close(_)))
    ));
    center.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idempotency_is_scoped_per_token() -> Result<()> {
    let center = TestCenter::start().await?;
    let mut first = connect_client(center.addr, CLIENT_TOKEN).await?;
    let mut second = connect_client(center.addr, OTHER_TOKEN).await?;
    let params = json!({
        "platform": PLATFORM,
        "account": "mock-a",
        "target": "chat-1",
        "content": { "text": "shared key" },
        "idempotency_key": "shared-key",
    });

    send_request(&mut first, "message.send", params.clone()).await?;
    let first_result = recv_result(&mut first).await?;
    send_request(&mut second, "message.send", params).await?;
    let second_result = recv_result(&mut second).await?;
    assert_eq!(first_result["ok"], true);
    assert_eq!(second_result["ok"], true);
    assert_ne!(
        first_result["result"]["job_id"],
        second_result["result"]["job_id"]
    );
    center.shutdown().await;
    Ok(())
}

/// 最小测试客户端：连接、发送 hello，返回 socket。
async fn connect_client(
    addr: SocketAddr,
    token: &str,
) -> Result<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>> {
    let request = ClientRequestBuilder::new(format!("ws://{addr}/v1/connect").parse::<Uri>()?)
        .with_header("Authorization", format!("Bearer {token}"));
    let (mut socket, _) = connect_async(request).await.context("connect client")?;
    let hello = recv_json(&mut socket).await?;
    assert_eq!(hello["type"], "hello_ok");
    assert_eq!(hello["payload"]["protocol"], "im-gateway.client.v1alpha4");
    assert!(
        hello["payload"]["session_id"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );
    Ok(socket)
}

/// 插入一条指定状态与时间的历史出口任务；payload 用测试主密钥加密。
async fn seed_job(
    center: &TestCenter,
    crypto: &Crypto,
    account: &str,
    state: &str,
    attempts: i64,
    updated_at: i64,
    expires_at: i64,
) -> Result<String> {
    let job_id = Uuid::now_v7().to_string();
    let aad = format!("job:{job_id}");
    let payload = serde_json::to_vec(&json!({ "target": "chat-1", "text": "seeded" }))?;
    let sealed = crypto.seal(aad.as_bytes(), &payload)?;
    sqlx::query(
        "INSERT INTO outbound_jobs \
         (id, client_token_id, platform, account, idempotency_key, target, payload_nonce, payload_ciphertext, \
          state, attempts, next_attempt_at, created_at, updated_at, expires_at) \
         VALUES (?, (SELECT id FROM client_tokens WHERE token_hash = ?), ?, ?, ?, 'chat-1', ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&job_id)
    .bind(sha256_hex(CLIENT_TOKEN))
    .bind(PLATFORM)
    .bind(account)
    .bind(&job_id)
    .bind(&sealed.nonce)
    .bind(&sealed.ciphertext)
    .bind(state)
    .bind(attempts)
    .bind(now_ms())
    .bind(now_ms())
    .bind(updated_at)
    .bind(expires_at)
    .execute(&center.pool)
    .await?;
    Ok(job_id)
}

/// 轮询直到任务到达预期状态。
async fn wait_job_state(pool: &SqlitePool, job_id: &str, expected: &str) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let row: Option<(String,)> = sqlx::query_as("SELECT state FROM outbound_jobs WHERE id = ?")
            .bind(job_id)
            .fetch_optional(pool)
            .await?;
        let state = row.map(|(state,)| state).unwrap_or_default();
        if state == expected {
            return Ok(());
        }
        if tokio::time::Instant::now() > deadline {
            bail!("job {job_id} did not reach state {expected}, last state: {state}");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// 轮询直到任务行被删除。
async fn wait_job_missing(pool: &SqlitePool, job_id: &str) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM outbound_jobs WHERE id = ?")
            .bind(job_id)
            .fetch_one(pool)
            .await?;
        if count == 0 {
            return Ok(());
        }
        if tokio::time::Instant::now() > deadline {
            bail!("job {job_id} was not collected");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// 发送一个 request 帧。
async fn send_request<S>(socket: &mut WebSocketStream<S>, method: &str, params: Value) -> Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let frame = json!({
        "id": Uuid::now_v7().to_string(),
        "type": "request",
        "method": method,
        "params": params,
    });
    socket
        .send(Message::text(frame.to_string()))
        .await
        .context("send request frame")
}

/// 读取下一个 JSON 文本帧，跳过 ping/pong。
async fn recv_json<S>(socket: &mut WebSocketStream<S>) -> Result<Value>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .context("timed out waiting for frame")?
            .context("websocket closed")??;
        match message {
            Message::Text(text) => return Ok(serde_json::from_str(text.as_str())?),
            Message::Ping(_) | Message::Pong(_) => continue,
            other => bail!("unexpected websocket frame: {other:?}"),
        }
    }
}

/// 读取下一个 result 帧，跳过服务端主动推送的 event。
async fn recv_result<S>(socket: &mut WebSocketStream<S>) -> Result<Value>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        let frame = recv_json(socket).await?;
        if frame["type"] == "result" {
            return Ok(frame);
        }
    }
}
