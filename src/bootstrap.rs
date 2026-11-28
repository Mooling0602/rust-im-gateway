//! 启动引导：连接 SQLite、执行迁移、加载主密钥、生成默认租户与开发 token。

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
pub async fn init(mut config: Config) -> Result<AppState> {
    if config.node.token.is_none() {
        let mut random = [0u8; 32];
        getrandom::fill(&mut random).map_err(|err| anyhow::anyhow!("getrandom: {err}"))?;
        let token = format!("nid_{}", URL_SAFE_NO_PAD.encode(random));
        persist_node_token(&config.node.token_file, &token)?;
        tracing::warn!(
            node_token = %token,
            token_file = %config.node.token_file,
            "generated node token; saved to the token file for node/mock"
        );
        config.node.token = Some(token);
    }

    let pool = connect(&config).await?;
    if config.database.auto_migrate {
        run_migrations_on(&pool).await?;
    }
    seed_defaults(&pool, config.gateway.bootstrap_client_token.as_deref()).await?;
    let crypto = Crypto::load_or_create(&config.gateway)?;
    Ok(AppState::new(config, pool, crypto))
}

/// 建立 SQLite 连接池；自动创建父目录、开启 WAL 与外键。
pub async fn connect(config: &Config) -> Result<SqlitePool> {
    if let Some(path) = sqlite_file_path(&config.database.url)
        && let Some(parent) = Path::new(path).parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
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

/// 确保至少有一个租户和一个可用的开发客户端 token。
async fn seed_defaults(pool: &SqlitePool, bootstrap_token: Option<&str>) -> Result<()> {
    let tenant: Option<(String,)> =
        sqlx::query_as("SELECT id FROM tenants ORDER BY created_at LIMIT 1")
            .fetch_optional(pool)
            .await?;

    let tenant_id = match tenant {
        Some((id,)) => id,
        None => {
            let id = Uuid::now_v7().to_string();
            sqlx::query("INSERT INTO tenants (id, name, created_at) VALUES (?, ?, ?)")
                .bind(&id)
                .bind("default")
                .bind(crate::timeutil::now_ms())
                .execute(pool)
                .await?;
            tracing::info!(tenant_id = %id, "created default tenant");
            id
        }
    };

    let token_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM client_tokens")
        .fetch_one(pool)
        .await?;
    if token_count == 0 {
        let token = match bootstrap_token {
            Some(token) if !token.is_empty() => token.to_owned(),
            _ => {
                let mut random = [0u8; 32];
                getrandom::fill(&mut random).map_err(|err| anyhow::anyhow!("getrandom: {err}"))?;
                format!("im_gateway_{}", URL_SAFE_NO_PAD.encode(random))
            }
        };
        let token_id = Uuid::now_v7().to_string();
        let now = crate::timeutil::now_ms();
        sqlx::query(
            "INSERT INTO client_tokens (id, tenant_id, name, token_hash, created_at) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&token_id)
        .bind(&tenant_id)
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

/// 把节点 token 写到 0600 文件，供同机 node/mock 读取。
fn persist_node_token(path: &str, token: &str) -> Result<()> {
    let path = Path::new(path);
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    fs::write(path, token).with_context(|| format!("write node token {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
            .with_context(|| format!("chmod node token {}", path.display()))?;
    }
    Ok(())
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

    #[tokio::test]
    async fn init_creates_schema_and_defaults() {
        let mut config = Config::default();
        config.database.url = "sqlite::memory:".to_owned();
        config.database.max_connections = 1;
        config.node.token = Some("test-node-token".to_owned());
        config.gateway.master_key = Some(STANDARD.encode([7u8; 32]));

        let state = init(config).await.expect("bootstrap");
        let tenants: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tenants")
            .fetch_one(&state.pool)
            .await
            .expect("count tenants");
        let tokens: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM client_tokens")
            .fetch_one(&state.pool)
            .await
            .expect("count tokens");
        assert_eq!(tenants, 1);
        assert_eq!(tokens, 1);
    }
}
