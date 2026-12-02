//! daemon 生命周期端到端测试：中断恢复、单实例锁与按文档创建的 token 鉴权。
//!
//! 全部使用临时目录里的真实 SQLite 文件，不依赖外部服务。

use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::StreamExt;
use serde_json::Value;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{ClientRequestBuilder, Message, http::Uri},
};
use uuid::Uuid;

use rust_im_gateway::{bootstrap, config::Config, gateway, lock, server, timeutil::now_ms};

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
async fn upgrading_from_0003_marks_old_dispatch_as_unknown() -> Result<()> {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    // 建到 0003 为止的真实 schema，再应用 0004 迁移脚本，模拟从旧版本升级。
    for sql in [
        include_str!("../migrations/0001_init.sql"),
        include_str!("../migrations/0002_job_retention_indexes.sql"),
        include_str!("../migrations/0003_dispatch_token.sql"),
    ] {
        sqlx::raw_sql(sql).execute(&pool).await?;
    }
    sqlx::query("INSERT INTO client_tokens (id, name, token_hash, created_at) VALUES ('t-1', 'test', 'hash', 1)")
        .execute(&pool)
        .await?;
    // 0003 时代没有 send_started_at：旧进程可能已把这条任务发给上游。
    sqlx::query(
        "INSERT INTO outbound_jobs \
         (id, client_token_id, platform, account, idempotency_key, target, \
          payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
          created_at, updated_at, expires_at, dispatch_token) \
         VALUES ('job-1', 't-1', 'mock', 'a', 'key-1', 'chat', x'00', x'00', \
                 'DISPATCHED', 1, 0, 1, 1, 2, 'old')",
    )
    .execute(&pool)
    .await?;

    sqlx::raw_sql(include_str!("../migrations/0004_dispatch_send_started.sql"))
        .execute(&pool)
        .await?;
    sqlx::raw_sql(include_str!("../migrations/0005_backfill_send_started.sql"))
        .execute(&pool)
        .await?;

    // 升级必须把旧在途任务保守标为"结果未知"，启动恢复按 FAILED 处理，
    // 绝不能当成未发送回队自动重发。
    let (send_started,): (i64,) =
        sqlx::query_as("SELECT send_started_at FROM outbound_jobs WHERE id = 'job-1'")
            .fetch_one(&pool)
            .await?;
    assert!(send_started > 0);
    let (failed, requeued) = gateway::dispatch::recover_interrupted_jobs(&pool).await?;
    assert_eq!((failed, requeued), (1, 0));
    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn unclaimed_bootstrap_token_file_blocks_startup() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let token_path = dir.join("lifecycle.db.bootstrap-token");
    {
        let state = bootstrap::init(config.clone()).await?;
        assert!(token_path.exists(), "bootstrap token file must be created");
        state.pool.close().await;
    }
    // 同名库被移走重建：空表不能证明旁边的凭据文件属于本次初始化。
    let pool = bootstrap::open_database(&config).await?;
    sqlx::query("DELETE FROM client_tokens")
        .execute(&pool)
        .await?;
    pool.close().await;

    // 来源不明的文件必须保留并报出路径，不能被静默删除或覆盖。
    let err = match bootstrap::init(config).await {
        Ok(_) => bail!("unclaimed file must block startup"),
        Err(err) => err,
    };
    assert!(
        format!("{err:#}").contains("delete it manually"),
        "unexpected error: {err:#}"
    );
    assert!(token_path.exists(), "unclaimed file must be kept");
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn temp_file_without_token_record_blocks_startup() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let token_path = dir.join("lifecycle.db.bootstrap-token");
    let temp_path = dir.join("lifecycle.db.bootstrap-token.new");
    {
        let state = bootstrap::init(config.clone()).await?;
        state.pool.close().await;
    }
    // 模拟快照回滚：库回滚到创建 token 之前，数据库身份不变但没有对应行；
    // 旁边的 .new 可能是回滚前数据库唯一的明文凭据。
    let pool = bootstrap::open_database(&config).await?;
    let (db_uuid,): (String,) = sqlx::query_as("SELECT value FROM db_meta WHERE key = 'db_uuid'")
        .fetch_one(&pool)
        .await?;
    fs::remove_file(&token_path)?;
    sqlx::query("DELETE FROM client_tokens")
        .execute(&pool)
        .await?;
    pool.close().await;
    fs::write(
        &temp_path,
        format!("rust-im-gateway bootstrap client token v1\n{db_uuid}\naborted-token\n"),
    )?;

    // 身份一致也证明不了"从未对应已提交的凭据"：保留并报错，人工确认后处理。
    let err = match bootstrap::init(config).await {
        Ok(_) => bail!("temp file without token record must block startup"),
        Err(err) => err,
    };
    assert!(
        format!("{err:#}").contains("no matching token record"),
        "unexpected error: {err:#}"
    );
    assert!(temp_path.exists(), "temp file must be kept");
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn temp_file_with_wrong_hash_blocks_startup() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let token_path = dir.join("lifecycle.db.bootstrap-token");
    let temp_path = dir.join("lifecycle.db.bootstrap-token.new");
    let (db_uuid,): (String,) = {
        let state = bootstrap::init(config.clone()).await?;
        let (uuid,): (String,) = sqlx::query_as("SELECT value FROM db_meta WHERE key = 'db_uuid'")
            .fetch_one(&state.pool)
            .await?;
        state.pool.close().await;
        (uuid,)
    };
    // 模拟损坏或混入的旧凭据：身份一致但明文与库中行哈希不匹配，且正式文件
    // 缺失；此时服务即使启动也无法按正式路径领取可用 token。
    fs::remove_file(&token_path)?;
    fs::write(
        &temp_path,
        format!("rust-im-gateway bootstrap client token v1\n{db_uuid}\ncorrupted-token\n"),
    )?;

    // 保留文件并报错，让部署及时暴露需要人工处理的状态。
    let err = match bootstrap::init(config).await {
        Ok(_) => bail!("temp file with wrong hash must block startup"),
        Err(err) => err,
    };
    assert!(
        format!("{err:#}").contains("does not match the bootstrap record"),
        "unexpected error: {err:#}"
    );
    assert!(temp_path.exists(), "temp file must be kept");
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn foreign_temp_file_blocks_startup() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let token_path = dir.join("lifecycle.db.bootstrap-token");
    let temp_path = dir.join("lifecycle.db.bootstrap-token.new");
    {
        let state = bootstrap::init(config.clone()).await?;
        state.pool.close().await;
    }
    // 数据库重建后，不带标记的 .new 可能是旧库唯一的明文凭据：
    // 来源不明时必须保留并报错，不能自动删除。
    let pool = bootstrap::open_database(&config).await?;
    fs::remove_file(&token_path)?;
    sqlx::query("DELETE FROM client_tokens")
        .execute(&pool)
        .await?;
    pool.close().await;
    fs::write(&temp_path, "plaintext-from-an-old-database")?;

    let err = match bootstrap::init(config).await {
        Ok(_) => bail!("foreign temp file must block startup"),
        Err(err) => err,
    };
    assert!(
        format!("{err:#}").contains("unrecognized"),
        "unexpected error: {err:#}"
    );
    assert_eq!(
        fs::read_to_string(&temp_path)?,
        "plaintext-from-an-old-database"
    );
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn temp_file_from_another_database_blocks_startup() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let token_path = dir.join("lifecycle.db.bootstrap-token");
    let temp_path = dir.join("lifecycle.db.bootstrap-token.new");
    let old_uuid = {
        let state = bootstrap::init(config.clone()).await?;
        let (uuid,): (String,) = sqlx::query_as("SELECT value FROM db_meta WHERE key = 'db_uuid'")
            .fetch_one(&state.pool)
            .await?;
        state.pool.close().await;
        uuid
    };
    // 同路径重建数据库：旧库的正式凭据随旧库移走，新库身份不同。
    fs::remove_file(&token_path)?;
    for name in ["lifecycle.db", "lifecycle.db-wal", "lifecycle.db-shm"] {
        let _ = fs::remove_file(dir.join(name));
    }
    {
        let state = bootstrap::init(config.clone()).await?;
        state.pool.close().await;
    }
    let pool = bootstrap::open_database(&config).await?;
    let (new_uuid,): (String,) = sqlx::query_as("SELECT value FROM db_meta WHERE key = 'db_uuid'")
        .fetch_one(&pool)
        .await?;
    assert_ne!(
        new_uuid, old_uuid,
        "rebuilt database must get a new identity"
    );
    sqlx::query("DELETE FROM client_tokens")
        .execute(&pool)
        .await?;
    pool.close().await;
    fs::remove_file(&token_path)?;
    fs::write(
        &temp_path,
        format!("rust-im-gateway bootstrap client token v1\n{old_uuid}\nsome-token\n"),
    )?;

    let err = match bootstrap::init(config).await {
        Ok(_) => bail!("foreign-database temp file must block startup"),
        Err(err) => err,
    };
    assert!(
        format!("{err:#}").contains("different database"),
        "unexpected error: {err:#}"
    );
    assert!(
        temp_path.exists(),
        "foreign-database temp file must be kept"
    );
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn legacy_temp_file_is_promoted_when_hash_matches() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let token_path = dir.join("lifecycle.db.bootstrap-token");
    let temp_path = dir.join("lifecycle.db.bootstrap-token.new");
    let token = {
        let state = bootstrap::init(config.clone()).await?;
        let content = fs::read_to_string(&token_path)?;
        state.pool.close().await;
        // 更早版本的临时文件只有明文：取正式文件第三行的令牌来构造。
        content
            .lines()
            .nth(2)
            .context("token line missing")?
            .to_owned()
    };
    // 模拟父版本"入库已完成、改名被中断"：正式文件缺失，.new 只有明文。
    fs::remove_file(&token_path)?;
    fs::write(&temp_path, &token)?;

    // 再次启动：哈希与库中行匹配的旧版临时文件收紧为 0600 后转正。
    let state = bootstrap::init(config).await?;
    assert!(token_path.exists(), "legacy temp file must be promoted");
    assert!(!temp_path.exists());
    let mode = fs::metadata(&token_path)?.permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    state.pool.close().await;
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn parent_temp_file_is_promoted_when_hash_matches() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let token_path = dir.join("lifecycle.db.bootstrap-token");
    let temp_path = dir.join("lifecycle.db.bootstrap-token.new");
    let token = {
        let state = bootstrap::init(config.clone()).await?;
        let content = fs::read_to_string(&token_path)?;
        state.pool.close().await;
        // 直接父版本的临时文件是标记行 + 明文行两行：取明文来构造。
        content
            .lines()
            .nth(2)
            .context("token line missing")?
            .to_owned()
    };
    fs::remove_file(&token_path)?;
    fs::write(
        &temp_path,
        format!("rust-im-gateway bootstrap client token v1\n{token}\n"),
    )?;

    // 再次启动：哈希与库中行匹配的父版本临时文件收紧为 0600 后转正。
    let state = bootstrap::init(config).await?;
    assert!(token_path.exists(), "parent temp file must be promoted");
    assert!(!temp_path.exists());
    let mode = fs::metadata(&token_path)?.permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    state.pool.close().await;
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn completed_bootstrap_temp_file_is_promoted_by_hash() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let token_path = dir.join("lifecycle.db.bootstrap-token");
    let temp_path = dir.join("lifecycle.db.bootstrap-token.new");
    let content = {
        let state = bootstrap::init(config.clone()).await?;
        let content = fs::read_to_string(&token_path)?;
        state.pool.close().await;
        content
    };
    // 模拟"入库已完成、改名被中断"：正式文件缺失，.new 的哈希与库中行匹配；
    // 备份恢复常带宽松权限，转正时必须收紧为 0600。
    fs::remove_file(&token_path)?;
    fs::write(&temp_path, &content)?;
    fs::set_permissions(&temp_path, std::fs::Permissions::from_mode(0o644))?;

    // 再次启动：哈希匹配的临时文件转正为正式凭据文件。
    let state = bootstrap::init(config).await?;
    assert!(token_path.exists(), "temp file must be promoted");
    assert_eq!(fs::read_to_string(&token_path)?, content);
    assert!(!temp_path.exists());
    let mode = fs::metadata(&token_path)?.permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "promoted file must be restricted to 0600");
    state.pool.close().await;
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn conflicting_token_files_block_startup() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let token_path = dir.join("lifecycle.db.bootstrap-token");
    let temp_path = dir.join("lifecycle.db.bootstrap-token.new");
    let content = {
        let state = bootstrap::init(config.clone()).await?;
        let content = fs::read_to_string(&token_path)?;
        state.pool.close().await;
        content
    };
    // 两份文件内容不同：可能各自都是某个库唯一的明文凭据，即使 .new 与当前
    // 库哈希匹配也不能覆盖另一份，必须全部保留并报错，由用户裁决。
    fs::write(&token_path, "stale-backup")?;
    fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o644))?;
    fs::write(&temp_path, &content)?;
    fs::set_permissions(&temp_path, std::fs::Permissions::from_mode(0o644))?;

    let err = match bootstrap::init(config).await {
        Ok(_) => bail!("conflicting token files must block startup"),
        Err(err) => err,
    };
    assert!(
        format!("{err:#}").contains("different contents"),
        "unexpected error: {err:#}"
    );
    assert_eq!(fs::read_to_string(&token_path)?, "stale-backup");
    assert_eq!(fs::read_to_string(&temp_path)?, content);
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn duplicate_temp_file_is_removed_when_contents_match() -> Result<()> {
    let dir = temp_dir();
    let config = file_config(&dir);
    let token_path = dir.join("lifecycle.db.bootstrap-token");
    let temp_path = dir.join("lifecycle.db.bootstrap-token.new");
    let content = {
        let state = bootstrap::init(config.clone()).await?;
        let content = fs::read_to_string(&token_path)?;
        state.pool.close().await;
        content
    };
    // 两份文件内容相同：.new 只是同一凭据的副本；去重前正式文件的宽松权限
    // 要先收紧，收紧失败时副本必须保留。
    fs::write(&temp_path, &content)?;
    fs::set_permissions(&temp_path, std::fs::Permissions::from_mode(0o644))?;
    fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o644))?;
    let state = bootstrap::init(config).await?;
    assert_eq!(fs::read_to_string(&token_path)?, content);
    assert!(!temp_path.exists());
    let mode = fs::metadata(&token_path)?.permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "final file must be restricted before dedup");
    state.pool.close().await;
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn interrupted_deliveries_recover_by_send_state() -> Result<()> {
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
    // job-1 已交给上游，结果未知；job-2 还在队列里，确定未发送。
    sqlx::query(
        "INSERT INTO outbound_jobs \
         (id, client_token_id, platform, account, idempotency_key, target, \
          payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
          created_at, updated_at, expires_at, dispatch_token, send_started_at) \
         VALUES ('job-1', 't-1', 'mock', 'a', 'key-1', 'chat', x'00', x'00', \
                 'DISPATCHED', 1, 0, 1, 1, 2, 'stale', 1), \
                ('job-2', 't-1', 'mock', 'a', 'key-2', 'chat', x'00', x'00', \
                 'DISPATCHED', 2, 0, 1, 1, 2, 'fresh', 0)",
    )
    .execute(&pool)
    .await?;

    let (failed, requeued) = gateway::dispatch::recover_interrupted_jobs(&pool).await?;
    assert_eq!((failed, requeued), (1, 1));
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

    // 未发送的任务直接回队：payload 保留、撤销本次 attempts 计数。
    let (state, attempts, dispatch_token, send_started): (String, i64, String, i64) =
        sqlx::query_as(
            "SELECT state, attempts, dispatch_token, send_started_at \
             FROM outbound_jobs WHERE id = 'job-2'",
        )
        .fetch_one(&pool)
        .await?;
    assert_eq!(state, "QUEUED");
    assert_eq!(attempts, 1);
    assert_eq!(dispatch_token, "");
    assert_eq!(send_started, 0);

    // 再次运行必须幂等：QUEUED/FAILED 都不是遗留的在途状态。
    let again = gateway::dispatch::recover_interrupted_jobs(&pool).await?;
    assert_eq!(again, (0, 0));
    pool.close().await;
    fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upgraded_legacy_reopened_queue_expires_and_releases_inflight() -> Result<()> {
    let dir = temp_dir();
    let mut config = file_config(&dir);
    config.gateway.bootstrap_client_token = Some("legacy-test-token".to_owned());
    let now = now_ms();
    {
        let pool = bootstrap::open_database(&config).await?;
        sqlx::query(
            "INSERT INTO client_tokens (id, name, token_hash, created_at) \
             VALUES ('legacy-token', 'test', 'legacy-hash', ?)",
        )
        .bind(now)
        .execute(&pool)
        .await?;
        // 旧基线在线超时转 FAILED 时没有清发送标记，客户端重开也没有重置；
        // 升级前数据库可能已经留下这种 QUEUED 行。
        sqlx::query(
            "INSERT INTO outbound_jobs \
             (id, client_token_id, platform, account, idempotency_key, target, \
              payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
              created_at, updated_at, expires_at, dispatch_token, send_started_at) \
             VALUES ('legacy-queued', 'legacy-token', 'mock', 'a', 'legacy-key', 'chat', \
                     x'aa', x'bb', 'QUEUED', 1, ?, ?, ?, ?, 'stale-token', ?)",
        )
        .bind(now)
        .bind(now - 20_000)
        .bind(now - 10_000)
        .bind(now - 1)
        .bind(now - 10_000)
        .execute(&pool)
        .await?;
    }

    // 升级启动必须先恢复旧 QUEUED 标记；密文与 attempts 仍属于原任务。
    let state = bootstrap::init(config).await?;
    let (marker, dispatch_token, attempts, nonce, ciphertext): (
        i64,
        String,
        i64,
        Vec<u8>,
        Vec<u8>,
    ) = sqlx::query_as(
        "SELECT send_started_at, dispatch_token, attempts, payload_nonce, payload_ciphertext \
             FROM outbound_jobs WHERE id = 'legacy-queued'",
    )
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(marker, 0);
    assert_eq!(dispatch_token, "");
    assert_eq!(attempts, 1);
    assert_eq!(nonce, vec![0xaa]);
    assert_eq!(ciphertext, vec![0xbb]);

    let dispatcher = gateway::spawn(state.clone());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let row: Option<(String, i64, i64, i64, String)> = sqlx::query_as(
            "SELECT state, send_started_at, length(payload_nonce), length(payload_ciphertext), \
             dispatch_token FROM outbound_jobs WHERE id = 'legacy-queued'",
        )
        .fetch_optional(&state.pool)
        .await?;
        let Some((state, marker, nonce_len, ciphertext_len, dispatch_token)) = row else {
            bail!("legacy queued job disappeared before expiry was observed");
        };
        if state == "EXPIRED" {
            assert_eq!(marker, 0);
            assert_eq!((nonce_len, ciphertext_len), (0, 0));
            assert_eq!(dispatch_token, "");
            break;
        }
        assert!(
            tokio::time::Instant::now() <= deadline,
            "legacy queued job did not expire, last state: {state}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (active,): (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM outbound_jobs \
         WHERE client_token_id = 'legacy-token' AND state IN ('QUEUED', 'DISPATCHED')",
    )
    .fetch_one(&state.pool)
    .await?;
    assert_eq!(
        active, 0,
        "expired legacy job must release inflight capacity"
    );

    dispatcher.abort();
    let _ = dispatcher.await;
    state.pool.close().await;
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
    let config = file_config(&dir);
    let state = bootstrap::init(config.clone()).await?;
    // 与文档一致：用真正的 CLI 子进程创建 token，覆盖配置加载与库存在性检查。
    let config_path = dir.join("im-gateway.toml");
    fs::write(
        &config_path,
        format!(
            "[server]\nhttp_addr = \"127.0.0.1:9\"\n\n[database]\nurl = \"sqlite://{}/lifecycle.db?mode=rwc\"\n\n[gateway]\nmaster_key = \"{}\"\n\n[[channels]]\nplatform = \"mock\"\naccount = \"mock-a\"\ndisplay_name = \"Mock A\"\nadapter = \"mock\"\nenabled = true\n",
            dir.display(),
            config.gateway.master_key.as_deref().unwrap_or_default()
        ),
    )?;
    let output = Command::new(env!("CARGO_BIN_EXE_im-gateway"))
        .arg("--config")
        .arg(&config_path)
        .args(["client-token", "create", "--name", "rewards-monitor"])
        .output()
        .context("run client-token create")?;
    ensure!(
        output.status.success(),
        "client-token create failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let token = String::from_utf8(output.stdout)?.trim().to_owned();
    assert!(
        token.starts_with("im_gateway_"),
        "unexpected token: {token}"
    );

    // 拿这个 token 连接实际服务，完成从 CLI 到 WS 鉴权的回归。
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server_state = state.clone();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, gateway::router(server_state)).await;
    });

    let request = ClientRequestBuilder::new(format!("ws://{addr}/v1/connect").parse::<Uri>()?)
        .with_header("Authorization", format!("Bearer {token}"));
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
