//! 中心 + mock 节点 + 客户端 WS 的端到端集成测试。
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
        ClientRequestBuilder, Message,
        http::{StatusCode, Uri},
    },
};
use uuid::Uuid;

use rust_im_gateway::{
    bootstrap::sha256_hex, config::Config, connector, crypto::Crypto, gateway, state::AppState,
    timeutil::now_ms,
};

const CLIENT_TOKEN: &str = "dev-token";
const NODE_TOKEN: &str = "node-token-test";
const PLATFORM: &str = "mock";

/// 一套跑在内存里的测试中心。
struct TestCenter {
    /// 中心配置；测试里的 mock 节点复用它。
    config: Config,
    pool: SqlitePool,
    addr: SocketAddr,
    tenant_id: String,
    account_id: String,
    server: JoinHandle<()>,
    dispatcher: JoinHandle<()>,
}

impl TestCenter {
    /// 建库、插测试数据、起中心与 dispatcher。
    async fn start() -> Result<Self> {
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
        let tenant_id = Uuid::now_v7().to_string();
        sqlx::query("INSERT INTO tenants (id, name, created_at) VALUES (?, ?, ?)")
            .bind(&tenant_id)
            .bind("test-tenant")
            .bind(now)
            .execute(&pool)
            .await?;
        sqlx::query(
            "INSERT INTO client_tokens (id, tenant_id, name, token_hash, created_at) \
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(&tenant_id)
        .bind("test-client")
        .bind(sha256_hex(CLIENT_TOKEN))
        .bind(now)
        .execute(&pool)
        .await?;
        let account_id = Uuid::now_v7().to_string();
        sqlx::query(
            "INSERT INTO channel_accounts \
             (id, tenant_id, platform, display_name, state, created_at, updated_at) \
             VALUES (?, ?, ?, ?, 'ACTIVE', ?, ?)",
        )
        .bind(&account_id)
        .bind(&tenant_id)
        .bind(PLATFORM)
        .bind("mock account")
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await?;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind test listener")?;
        let addr = listener.local_addr()?;

        let mut config = Config::default();
        config.node.id = "node-test".to_owned();
        config.node.token = Some(NODE_TOKEN.to_owned());
        config.node.platforms = vec![PLATFORM.to_owned()];
        config.node.center_url = format!("ws://{addr}/v1/node/connect");
        config.gateway.dispatch_tick_ms = 25;
        config.gateway.job_ttl_secs = 3_600;

        let state = AppState::new(config.clone(), pool.clone(), Crypto::from_key([7u8; 32]));
        let server_state = state.clone();
        let server = tokio::spawn(async move {
            if let Err(err) = axum::serve(listener, gateway::router(server_state)).await {
                tracing::error!(error = %err, "test server stopped");
            }
        });
        let dispatcher = gateway::spawn(state);

        Ok(Self {
            config,
            pool,
            addr,
            tenant_id,
            account_id,
            server,
            dispatcher,
        })
    }

    /// 收尾：停后台任务、关连接池。
    async fn shutdown(self) {
        self.dispatcher.abort();
        self.server.abort();
        self.pool.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn message_send_reaches_sent() -> Result<()> {
    let center = TestCenter::start().await?;

    // 1. 错误 token 在升级前被拒绝。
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

    // 2. 测试内自带一个 mock 节点并保持在线。
    let node_request =
        ClientRequestBuilder::new(format!("ws://{}/v1/node/connect", center.addr).parse::<Uri>()?)
            .with_header("Authorization", format!("Bearer {NODE_TOKEN}"));
    let (mut node_socket, _) = connect_async(node_request)
        .await
        .context("connect mock node")?;
    node_socket
        .send(Message::text(
            json!({ "type": "node.hello", "node_id": "node-test", "platforms": [PLATFORM] })
                .to_string(),
        ))
        .await?;
    let node_hello = recv_json(&mut node_socket).await?;
    assert_eq!(node_hello["type"], "hello_ok");
    let node_task = tokio::spawn(serve_mock_node(node_socket));

    // 3. 客户端跑通 send → status(SENT)。
    client_roundtrip(center.addr, &center.account_id).await?;

    node_task.abort();
    assert_queued_job_state(&center.pool, "SENT").await?;
    center.shutdown().await;
    Ok(())
}

/// 用 `connector::run_mock` 作为节点，验证本地联调入口可用。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_mock_delivers_job() -> Result<()> {
    let center = TestCenter::start().await?;

    let mock_config = center.config.clone();
    let mock = tokio::spawn(async move {
        if let Err(err) = connector::run_mock(mock_config).await {
            tracing::error!(error = %err, "run_mock stopped");
        }
    });

    client_roundtrip(center.addr, &center.account_id).await?;

    mock.abort();
    assert_queued_job_state(&center.pool, "SENT").await?;
    center.shutdown().await;
    Ok(())
}

/// 直接构造历史任务，验证 dispatcher 的超时重试与 TTL 过期。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dispatcher_retries_and_expires_jobs() -> Result<()> {
    let center = TestCenter::start().await?;
    let mock_config = center.config.clone();
    let mock = tokio::spawn(async move {
        if let Err(err) = connector::run_mock(mock_config).await {
            tracing::error!(error = %err, "run_mock stopped");
        }
    });
    let crypto = Crypto::from_key([7u8; 32]);
    let now = now_ms();

    // 下发超时且还有重试次数：应回到 QUEUED 并被重新下发到 SENT。
    let retry_job = seed_job(
        &center,
        &crypto,
        "DISPATCHED",
        1,
        now - 31_000,
        now + 3_600_000,
    )
    .await?;
    // 下发超时且已达最大尝试次数：应标记 FAILED。
    let failed_job = seed_job(
        &center,
        &crypto,
        "DISPATCHED",
        3,
        now - 31_000,
        now + 3_600_000,
    )
    .await?;
    // 队列里已过 TTL：应标记 EXPIRED，不再下发。
    let expired_job = seed_job(&center, &crypto, "QUEUED", 0, now, now - 1_000).await?;

    wait_job_state(&center.pool, &retry_job, "SENT").await?;
    wait_job_state(&center.pool, &failed_job, "FAILED").await?;
    wait_job_state(&center.pool, &expired_job, "EXPIRED").await?;

    let (attempts,): (i64,) = sqlx::query_as("SELECT attempts FROM outbound_jobs WHERE id = ?")
        .bind(&retry_job)
        .fetch_one(&center.pool)
        .await?;
    assert_eq!(attempts, 2, "timed-out job should be retried once");

    mock.abort();
    center.shutdown().await;
    Ok(())
}

/// 客户端连接、发送一条消息、验证幂等与最终状态。
async fn client_roundtrip(addr: SocketAddr, account_id: &str) -> Result<()> {
    let client_request =
        ClientRequestBuilder::new(format!("ws://{addr}/v1/connect").parse::<Uri>()?)
            .with_header("Authorization", format!("Bearer {CLIENT_TOKEN}"));
    let (mut client_socket, _) = connect_async(client_request)
        .await
        .context("connect client")?;
    let client_hello = recv_json(&mut client_socket).await?;
    assert_eq!(client_hello["type"], "hello_ok");
    assert!(
        client_hello["payload"]["session_id"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );

    let send_params = json!({
        "account_id": account_id,
        "target": "chat-1",
        "content": { "text": "hello from test" },
        "idempotency_key": "order-123-notify-1",
    });
    send_request(&mut client_socket, "message.send", send_params.clone()).await?;
    let accepted = recv_result(&mut client_socket).await?;
    assert_eq!(accepted["ok"], true, "message.send rejected: {accepted}");
    let job_id = accepted["result"]["job_id"]
        .as_str()
        .context("message.send result missing job_id")?
        .to_owned();
    assert_eq!(accepted["result"]["state"], "QUEUED");

    // 幂等键重复发送必须复用同一个 job_id。
    send_request(&mut client_socket, "message.send", send_params).await?;
    let duplicate = recv_result(&mut client_socket).await?;
    assert_eq!(duplicate["ok"], true);
    assert_eq!(duplicate["result"]["job_id"], job_id);
    assert!(
        matches!(
            duplicate["result"]["state"].as_str(),
            Some("QUEUED" | "DISPATCHED" | "SENT")
        ),
        "unexpected duplicate state: {duplicate}"
    );

    send_request(&mut client_socket, "account.list", json!({})).await?;
    let accounts = recv_result(&mut client_socket).await?;
    assert_eq!(accounts["result"]["accounts"][0]["id"], account_id);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut last_state = String::new();
    loop {
        if tokio::time::Instant::now() > deadline {
            bail!("job {job_id} not SENT in time, last state: {last_state}");
        }
        send_request(
            &mut client_socket,
            "message.status",
            json!({ "job_id": job_id }),
        )
        .await?;
        let status = recv_result(&mut client_socket).await?;
        assert_eq!(status["ok"], true, "message.status failed: {status}");
        last_state = status["result"]["state"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        if last_state == "SENT" {
            assert_eq!(status["result"]["attempts"], 1);
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// 测试用 mock 节点：收到 dispatch 后延迟回 SENT。
async fn serve_mock_node<S>(mut socket: WebSocketStream<S>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    while let Some(Ok(Message::Text(text))) = socket.next().await {
        let Ok(value) = serde_json::from_str::<Value>(text.as_str()) else {
            continue;
        };
        if value["type"] != "job.dispatch" {
            continue;
        }
        let Some(job_id) = value["job_id"].as_str() else {
            continue;
        };
        // 模拟上游发送耗时。
        tokio::time::sleep(Duration::from_millis(20)).await;
        let result = json!({ "type": "job.result", "job_id": job_id, "status": "SENT" });
        if socket
            .send(Message::text(result.to_string()))
            .await
            .is_err()
        {
            break;
        }
    }
}

/// 断言库里至少有一个任务到了预期状态。
async fn assert_queued_job_state(pool: &SqlitePool, expected: &str) -> Result<()> {
    let states: Vec<(String,)> =
        sqlx::query_as("SELECT state FROM outbound_jobs ORDER BY created_at")
            .fetch_all(pool)
            .await?;
    assert!(
        states.iter().any(|(state,)| state == expected),
        "no job reached state {expected}: {states:?}"
    );
    Ok(())
}

/// 插入一条指定状态与时间的历史出口任务；payload 用测试主密钥加密。
async fn seed_job(
    center: &TestCenter,
    crypto: &Crypto,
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
         (id, tenant_id, account_id, idempotency_key, target, payload_nonce, payload_ciphertext, \
          state, attempts, next_attempt_at, created_at, updated_at, expires_at) \
         VALUES (?, ?, ?, ?, 'chat-1', ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&job_id)
    .bind(&center.tenant_id)
    .bind(&center.account_id)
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
