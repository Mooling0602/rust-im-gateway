//! 下游客户端 token 的本地管理命令。
//!
//! 这些命令直接操作共享 SQLite；网关 daemon 使用 WAL 并发读写，因此无需停止服务。

use anyhow::{Context, Result, bail};
use sqlx::SqlitePool;
use uuid::Uuid;

use crate::{
    bootstrap,
    cli::ClientTokenCommand,
    config::Config,
    timeutil::{format_ms, now_ms},
};

/// 新建 token 的结果；原始 token 只在这里出现一次。
#[derive(Debug, Clone)]
pub struct CreatedToken {
    pub id: String,
    pub name: String,
    pub token: String,
}

/// token 列表展示所需字段；不包含哈希和原始 token。
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TokenInfo {
    pub id: String,
    pub name: String,
    pub created_at: i64,
    pub last_used_at: Option<i64>,
    pub revoked_at: Option<i64>,
}

/// 执行 `client-token` 子命令。
pub async fn run(config: &Config, command: ClientTokenCommand) -> Result<()> {
    let pool = bootstrap::open_database(config).await?;
    match command {
        ClientTokenCommand::Create { name } => {
            let created = create_token(&pool, &name).await?;
            eprintln!(
                "created client token id={} name={}",
                created.id, created.name
            );
            eprintln!(
                "store it now: only the SHA-256 hash is saved, the token cannot be recovered"
            );
            println!("{}", created.token);
        }
        ClientTokenCommand::List => print_tokens(&list_tokens(&pool).await?),
        ClientTokenCommand::Revoke { id } => {
            let token = revoke_token(&pool, &id).await?;
            println!("revoked client token {} ({})", token.id, token.name);
        }
    }
    Ok(())
}

/// 创建 token；名称只用于展示，不参与鉴权。
pub async fn create_token(pool: &SqlitePool, name: &str) -> Result<CreatedToken> {
    let name = normalize_name(name)?;
    let token = bootstrap::generate_client_token()?;
    let id = Uuid::now_v7().to_string();
    let now = now_ms();

    sqlx::query("INSERT INTO client_tokens (id, name, token_hash, created_at) VALUES (?, ?, ?, ?)")
        .bind(&id)
        .bind(&name)
        .bind(bootstrap::sha256_hex(&token))
        .bind(now)
        .execute(pool)
        .await
        .context("insert client token")?;

    audit(
        pool,
        "client-token.create",
        &id,
        Some(format!("name={name}")),
    )
    .await;

    Ok(CreatedToken { id, name, token })
}

/// 列出全部 token，按创建时间倒序。
pub async fn list_tokens(pool: &SqlitePool) -> Result<Vec<TokenInfo>> {
    sqlx::query_as::<_, TokenInfo>(
        "SELECT id, name, created_at, last_used_at, revoked_at \
         FROM client_tokens ORDER BY created_at DESC, id DESC",
    )
    .fetch_all(pool)
    .await
    .context("list client tokens")
}

/// 吊销指定 id 的 token；已吊销或不存在时报错。
pub async fn revoke_token(pool: &SqlitePool, id: &str) -> Result<TokenInfo> {
    let id = id.trim();
    if id.is_empty() {
        bail!("client token id must not be empty");
    }

    let mut token = sqlx::query_as::<_, TokenInfo>(
        "SELECT id, name, created_at, last_used_at, revoked_at \
         FROM client_tokens WHERE id = ?",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
    .context("load client token")?
    .ok_or_else(|| anyhow::anyhow!("client token not found: {id}"))?;

    if token.revoked_at.is_some() {
        bail!("client token already revoked: {id}");
    }

    let now = now_ms();
    let result =
        sqlx::query("UPDATE client_tokens SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL")
            .bind(now)
            .bind(id)
            .execute(pool)
            .await
            .context("revoke client token")?;
    if result.rows_affected() == 0 {
        bail!("client token changed concurrently; reload and try again");
    }

    token.revoked_at = Some(now);
    audit(
        pool,
        "client-token.revoke",
        &token.id,
        Some(format!("name={}", token.name)),
    )
    .await;
    Ok(token)
}

fn normalize_name(name: &str) -> Result<String> {
    let name = name.trim();
    if name.is_empty() {
        bail!("client token name must not be empty");
    }
    if name.chars().count() > 128 {
        bail!("client token name must be at most 128 characters");
    }
    if name.chars().any(char::is_control) {
        bail!("client token name must not contain control characters");
    }
    Ok(name.to_owned())
}

fn print_tokens(tokens: &[TokenInfo]) {
    if tokens.is_empty() {
        println!("no client tokens");
        return;
    }

    println!(
        "{:<36}  {:<24}  {:<36}  {:<36}  REVOKED",
        "ID", "NAME", "CREATED", "LAST USED"
    );
    for token in tokens {
        println!(
            "{:<36}  {:<24}  {:<36}  {:<36}  {}",
            token.id,
            token.name,
            format_ms(token.created_at),
            format_optional_ms(token.last_used_at),
            format_optional_ms(token.revoked_at),
        );
    }
}

fn format_optional_ms(value: Option<i64>) -> String {
    value.map(format_ms).unwrap_or_else(|| "-".to_owned())
}

/// 写审计日志；失败只提示，不影响 token 操作本身。
async fn audit(pool: &SqlitePool, action: &str, target: &str, detail: Option<String>) {
    let result = sqlx::query(
        "INSERT INTO audit_log (id, actor, action, target, detail, created_at) \
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(Uuid::now_v7().to_string())
    .bind("cli")
    .bind(action)
    .bind(target)
    .bind(detail)
    .bind(now_ms())
    .execute(pool)
    .await;
    if let Err(err) = result {
        eprintln!("warning: failed to write audit log: {err}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;

    async fn test_pool() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("connect in-memory sqlite");
        sqlx::migrate!().run(&pool).await.expect("run migrations");
        pool
    }

    #[tokio::test]
    async fn create_list_and_revoke_roundtrip() {
        let pool = test_pool().await;
        let created = create_token(&pool, " rewards-monitor ")
            .await
            .expect("create token");
        assert_eq!(created.name, "rewards-monitor");
        assert!(created.token.starts_with("im_gateway_"));
        assert!(created.token.len() > 20);

        let stored_hash: String =
            sqlx::query_scalar("SELECT token_hash FROM client_tokens WHERE id = ?")
                .bind(&created.id)
                .fetch_one(&pool)
                .await
                .expect("load hash");
        assert_eq!(stored_hash, bootstrap::sha256_hex(&created.token));
        assert_ne!(stored_hash, created.token);

        let tokens = list_tokens(&pool).await.expect("list tokens");
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].id, created.id);
        assert!(tokens[0].revoked_at.is_none());

        let revoked = revoke_token(&pool, &created.id)
            .await
            .expect("revoke token");
        assert!(revoked.revoked_at.is_some());

        let tokens = list_tokens(&pool).await.expect("list tokens");
        assert!(tokens[0].revoked_at.is_some());
        assert!(revoke_token(&pool, &created.id).await.is_err());
    }

    #[tokio::test]
    async fn create_rejects_invalid_name() {
        let pool = test_pool().await;
        assert!(create_token(&pool, "").await.is_err());
        assert!(create_token(&pool, "bad\nname").await.is_err());
    }

    #[tokio::test]
    async fn revoke_rejects_unknown_id() {
        let pool = test_pool().await;
        assert!(revoke_token(&pool, "missing").await.is_err());
    }
}
