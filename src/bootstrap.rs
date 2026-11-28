//! 启动引导：连接 SQLite、执行迁移、加载主密钥与初始化客户端 token。

use std::{fs, path::Path, str::FromStr, time::Duration};

use anyhow::{Context, Result};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use sha2::{Digest, Sha256};
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
};
use uuid::Uuid;

use crate::{config::Config, crypto::Crypto, state::AppState};

/// 连接数据库、跑迁移、确保默认数据存在，返回可用的共享状态。
pub async fn init(config: Config) -> Result<AppState> {
    let pool = open_database(&config).await?;
    seed_defaults(&pool, config.gateway.bootstrap_client_token.as_deref()).await?;
    let crypto = Crypto::load_or_create(&config.gateway)?;
    Ok(AppState::new(config, pool, crypto))
}

/// 为管理命令打开数据库；按配置决定是否自动迁移，不写默认数据。
pub async fn open_database(config: &Config) -> Result<SqlitePool> {
    let pool = connect(config).await?;
    if config.database.auto_migrate {
        run_migrations_on(&pool).await?;
    }
    Ok(pool)
}

/// 建立 SQLite 连接池；自动创建父目录、开启 WAL 与外键。
pub async fn connect(config: &Config) -> Result<SqlitePool> {
    if let Some(path) = sqlite_file_path(&config.database.url)
        && let Some(parent) = Path::new(path).parent()
        && !parent.as_os_str().is_empty()
    {
        // 全局目录存放主密钥，必须保持 0700；其他显式路径沿用调用方权限。
        if crate::xdg::global_dir().ok().as_deref() == Some(parent) {
            crate::xdg::ensure_global_dir()?;
        } else {
            fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
        }
    }

    let options = SqliteConnectOptions::from_str(&config.database.url)
        .with_context(|| format!("parse database url {}", config.database.url))?
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(5));

    SqlitePoolOptions::new()
        .max_connections(config.database.max_connections)
        .connect_with(options)
        .await
        .context("connect sqlite")
}

/// 只执行迁移，不写默认数据。
pub async fn run_migrations(config: &Config) -> Result<()> {
    let pool = connect(config).await?;
    run_migrations_on(&pool).await
}

async fn run_migrations_on(pool: &SqlitePool) -> Result<()> {
    sqlx::migrate!()
        .run(pool)
        .await
        .context("run database migrations")
}

/// 确保至少有一个可用的开发客户端 token。
async fn seed_defaults(pool: &SqlitePool, bootstrap_token: Option<&str>) -> Result<()> {
    let token_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM client_tokens")
        .fetch_one(pool)
        .await?;
    if token_count == 0 {
        let token = match bootstrap_token {
            Some(token) if !token.is_empty() => token.to_owned(),
            _ => generate_client_token()?,
        };
        let token_id = Uuid::now_v7().to_string();
        let now = crate::timeutil::now_ms();
        sqlx::query(
            "INSERT INTO client_tokens (id, name, token_hash, created_at) VALUES (?, ?, ?, ?)",
        )
        .bind(&token_id)
        .bind("bootstrap")
        .bind(sha256_hex(&token))
        .bind(now)
        .execute(pool)
        .await?;
        if bootstrap_token.is_some() {
            tracing::info!(token_id = %token_id, "seeded bootstrap client token from configuration");
        } else {
            tracing::warn!(
                client_token = %token,
                token_id = %token_id,
                "generated bootstrap client token; copy it now, it will not be printed again"
            );
        }
    }

    Ok(())
}

/// 生成一个新的高熵客户端 token。
pub fn generate_client_token() -> Result<String> {
    let mut random = [0u8; 32];
    getrandom::fill(&mut random).map_err(|err| anyhow::anyhow!("getrandom: {err}"))?;
    Ok(format!("im_gateway_{}", URL_SAFE_NO_PAD.encode(random)))
}

/// SHA-256 十六进制摘要，用于 token 与会话的落库比对。
pub fn sha256_hex(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn sqlite_file_path(url: &str) -> Option<&str> {
    let rest = url.strip_prefix("sqlite://")?;
    let path = rest.split('?').next()?;
    if path.is_empty() || path == ":memory:" {
        None
    } else {
        Some(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD;

    #[test]
    fn sha256_is_stable() {
        assert_eq!(
            sha256_hex("hello"),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
    }

    #[test]
    fn generated_client_token_has_prefix() {
        let token = generate_client_token().expect("generate token");
        assert!(token.starts_with("im_gateway_"));
        assert!(token.len() > 20);
    }

    #[tokio::test]
    async fn init_creates_schema_and_defaults() {
        let mut config = Config::default();
        config.database.url = "sqlite::memory:".to_owned();
        config.database.max_connections = 1;
        config.gateway.master_key = Some(STANDARD.encode([7u8; 32]));

        let state = init(config).await.expect("bootstrap");
        let tokens: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM client_tokens")
            .fetch_one(&state.pool)
            .await
            .expect("count tokens");
        let old_tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' \
             AND name IN ('tenants', 'channel_accounts', 'nodes', 'inbound_events')",
        )
        .fetch_one(&state.pool)
        .await
        .expect("count old tables");
        assert_eq!(tokens, 1);
        assert_eq!(old_tables, 0);
    }
}
