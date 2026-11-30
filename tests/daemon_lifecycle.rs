//! daemon 生命周期端到端测试：中断恢复、单实例锁与按文档创建的 token 鉴权。
//!
//! 全部使用临时目录里的真实 SQLite 文件，不依赖外部服务。

use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::StreamExt;
use serde_json::Value;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{ClientRequestBuilder, Message, http::Uri},
};
use uuid::Uuid;

use rust_im_gateway::{bootstrap, client_token, config::Config, gateway, lock, server};

fn temp_dir() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("im-gateway-lifecycle-{}", Uuid::now_v7()));
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn file_config(dir: &Path) -> Config {
    let mut config = Config::default();
    config.database.url = format!("sqlite://{}/lifecycle.db?mode=rwc", dir.display());
    config.database.max_connections = 1;
    config.gateway.master_key = Some(STANDARD.encode([7u8; 32]));
    config
}

#[tokio::test]
async fn interrupted_dispatch_is_failed_at_startup() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let pool = bootstrap::open_database(&config).await?;
    sqlx::query("INSERT INTO client_tokens (id, name, token_hash, created_at) VALUES (?, ?, ?, ?)")
        .bind("t-1")
        .bind("test")
        .bind("hash")
        .bind(1)
        .execute(&pool)
        .await?;
    sqlx::query(
        "INSERT INTO outbound_jobs \
         (id, client_token_id, platform, account, idempotency_key, target, \
          payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
          created_at, updated_at, expires_at, dispatch_token) \
         VALUES ('job-1', 't-1', 'mock', 'a', 'key-1', 'chat', x'00', x'00', \
                 'DISPATCHED', 1, 0, 1, 1, 2, 'stale')",
    )
    .execute(&pool)
    .await?;

    let changed = gateway::dispatch::fail_interrupted_jobs(&pool).await?;
    assert_eq!(changed, 1);
    let (state, last_error, nonce_len, cipher_len, dispatch_token): (
        String,
        String,
        i64,
        i64,
        String,
    ) = sqlx::query_as(
        "SELECT state, last_error, length(payload_nonce), length(payload_ciphertext), \
         dispatch_token FROM outbound_jobs WHERE id = 'job-1'",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(state, "FAILED");
    assert!(
        last_error.contains("idempotency"),
        "hint missing: {last_error}"
    );
    assert_eq!((nonce_len, cipher_len), (0, 0));
    assert_eq!(dispatch_token, "");

    // 再次运行必须幂等：FAILED 不是遗留的在途状态。
    let again = gateway::dispatch::fail_interrupted_jobs(&pool).await?;
    assert_eq!(again, 0);
    pool.close().await;
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn second_instance_on_the_same_database_fails_to_start() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let url = config.database.url.clone();
    let _guard = lock::acquire_for_database(&url)?.context("file database must be locked")?;

    let err = server::run(config)
        .await
        .expect_err("second instance must fail");
    assert!(
        format!("{err:#}").contains("another im-gateway instance"),
        "unexpected error: {err:#}"
    );
    drop(_guard);
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn created_client_token_authenticates_on_the_service() -> Result<()> {
    let dir = temp_dir();
    let state = bootstrap::init(file_config(&dir)).await?;
    // 与文档一致：client-token create 生成原始 token，之后立即用于 WS 鉴权。
    let created = client_token::create_token(&state.pool, "rewards-monitor").await?;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server_state = state.clone();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, gateway::router(server_state)).await;
    });

    let request = ClientRequestBuilder::new(format!("ws://{addr}/v1/connect").parse::<Uri>()?)
        .with_header("Authorization", format!("Bearer {}", created.token));
    let (mut socket, _) = connect_async(request)
        .await
        .context("connect with created token")?;
    let first = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .context("no frame after connect")?;
    let frame = match first {
        Some(Ok(Message::Text(text))) => serde_json::from_str::<Value>(&text)?,
        other => bail!("unexpected first frame: {other:?}"),
    };
    assert_eq!(frame["type"], "hello_ok");

    server.abort();
    state.pool.close().await;
    fs::remove_dir_all(&dir)?;
    Ok(())
}
