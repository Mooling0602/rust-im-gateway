//! 启动引导：连接 SQLite、执行迁移、加载主密钥与初始化客户端 token。

use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
};
use uuid::Uuid;

use crate::{config::Config, crypto::Crypto, hash::sha256_hex, state::AppState};

/// 连接数据库、跑迁移、确保默认数据存在，返回可用的共享状态。
pub async fn init(config: Config) -> Result<AppState> {
    let pool = open_database(&config).await?;
    // 上一进程的在途任务按是否已交给上游区分处理，见 recover_interrupted_jobs。
    let (failed, requeued) = crate::gateway::dispatch::recover_interrupted_jobs(&pool).await?;
    if failed > 0 || requeued > 0 {
        tracing::warn!(
            failed,
            requeued,
            "recovered interrupted deliveries from previous run"
        );
    }
    let db_path = sqlite_file_path(&config.database.url);
    let db_uuid = db_identity(&pool).await?;
    seed_defaults(
        &pool,
        config.gateway.bootstrap_client_token.as_deref(),
        db_path.as_deref(),
        &db_uuid,
    )
    .await?;
    let crypto = Crypto::load_or_create(&config.gateway)?;
    let state = AppState::new(config, pool, crypto);
    let store = db_path
        .as_deref()
        .map(|path| crate::credentials::CredentialStore::new(path, &db_uuid))
        .transpose()?;
    state.channel_manager.attach_store(store);
    let scan_state = state.for_scan_submission();
    state
        .qq_login
        .set_auto_submit(Arc::new(crate::web::qq::ScanAutoSubmitter {
            state: scan_state,
        }));
    Ok(state)
}

/// 读取数据库身份；迁移 0006 保证每个库创建时写入一次。
///
/// 凭据临时文件携带这个身份，收尾时用它证明文件属于本库而不是被重建前的
/// 旧库；没有它就无法区分"本库中断的初始化"和"旧库的遗留明文"。
pub(crate) async fn db_identity(pool: &SqlitePool) -> Result<String> {
    sqlx::query_scalar("SELECT value FROM db_meta WHERE key = 'db_uuid'")
        .fetch_one(pool)
        .await
        .with_context(|| {
            "database identity is missing from db_meta; run migrate and restart".to_owned()
        })
}

/// 为管理命令打开数据库；按配置决定是否自动迁移，不写默认数据。
pub async fn open_database(config: &Config) -> Result<SqlitePool> {
    let pool = connect(config).await?;
    if config.database.auto_migrate {
        run_migrations_on(&pool).await?;
    }
    Ok(pool)
}

/// 为管理命令打开已存在的数据库；库不存在时报错而不是新建。
///
/// `client-token` 指错路径时应当场失败，避免在不同目录悄悄另建一份库。
pub async fn open_existing(config: &Config) -> Result<SqlitePool> {
    if let Some(path) = sqlite_file_path(&config.database.url)
        && !path.exists()
    {
        bail!(
            "database not found: {}; start the gateway once or pass the same --config as the daemon",
            path.display()
        );
    }
    let pool = connect_inner(config, false).await?;
    if config.database.auto_migrate {
        run_migrations_on(&pool).await?;
    }
    Ok(pool)
}

/// 建立 SQLite 连接池；自动创建父目录、开启 WAL 与外键。
pub async fn connect(config: &Config) -> Result<SqlitePool> {
    connect_inner(config, true).await
}

/// `create` 控制库文件不存在时是创建还是报错。
async fn connect_inner(config: &Config, create: bool) -> Result<SqlitePool> {
    if let Some(path) = sqlite_file_path(&config.database.url)
        && let Some(parent) = path.parent()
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
        .create_if_missing(create)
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
///
/// 生成的 bootstrap token 写成数据库旁 0600 的 `<库名>.bootstrap-token`
/// 文件；日志只记录路径，不回显明文。先写文件成功后才入库，写失败时
/// 数据库保持为空，重启可以重新生成。
async fn seed_defaults(
    pool: &SqlitePool,
    bootstrap_token: Option<&str>,
    db_path: Option<&Path>,
    db_uuid: &str,
) -> Result<()> {
    // 先收尾上次中断的初始化：临时文件必须通过身份与哈希校验才参与自动收尾。
    if let Some(db_path) = db_path {
        finalize_bootstrap_token_file(pool, &bootstrap_token_path(db_path), db_uuid).await?;
    }
    let token_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM client_tokens")
        .fetch_one(pool)
        .await?;
    if token_count == 0 {
        let generated = !matches!(bootstrap_token, Some(token) if !token.is_empty());
        let token = match bootstrap_token {
            Some(token) if !token.is_empty() => token.to_owned(),
            _ => generate_client_token()?,
        };
        let token_id = Uuid::now_v7().to_string();
        let now = crate::timeutil::now_ms();
        // 两阶段落盘只在生成凭据时需要；入库对每个分支都必须执行。
        let token_file: Option<(PathBuf, PathBuf)> = if !generated {
            tracing::info!(token_id = %token_id, "seeded bootstrap client token from configuration");
            None
        } else if let Some(db_path) = db_path {
            let path = bootstrap_token_path(db_path);
            // 同名旧文件可能是重建前的旧库唯一凭据，来源不明时保留并报出路径，
            // 由用户确认后手动删除；不能因为表是空的就替用户做这个决定。
            if path.exists() {
                bail!(
                    "bootstrap token file {} already exists; it may belong to the previous database, delete it manually after checking",
                    path.display()
                );
            }
            let temp = bootstrap_token_temp_path(&path);
            // 走到这里说明收尾阶段已确认不存在来源不明的文件：带标记的遗留
            // 临时文件已被清理，这里独占创建，出现重名即报错而不是覆盖。
            write_secret_file(&temp, &bootstrap_token_file_content(db_uuid, &token))?;
            Some((temp, path))
        } else {
            tracing::warn!(
                token_id = %token_id,
                "generated bootstrap client token for an in-memory database; it is not persisted"
            );
            None
        };
        sqlx::query(
            "INSERT INTO client_tokens (id, name, token_hash, created_at) VALUES (?, ?, ?, ?)",
        )
        .bind(&token_id)
        .bind("bootstrap")
        .bind(sha256_hex(&token))
        .bind(now)
        .execute(pool)
        .await?;
        if let Some((temp, path)) = token_file {
            fs::rename(&temp, &path).with_context(|| format!("finalize {}", path.display()))?;
            tracing::warn!(
                path = %path.display(),
                token_id = %token_id,
                "generated bootstrap client token; saved with 0600 permissions"
            );
        }
    }

    Ok(())
}

/// 收尾上次中断的初始化：`.new` 临时文件只有通过校验才转正。
///
/// 带本程序标记的临时文件才能参与自动收尾；不带标记的内容来源不明，一律
/// 保留并报错。两份文件都在时先收紧正式文件权限再比较内容：相同则是同一
/// 凭据的副本，清理临时文件；不同则各自可能都是某个库唯一的明文凭据，仅
/// 凭当前库的哈希不足以裁决，两份都保留并报错，由用户确认后手动处理。
/// 正式文件缺失时才按格式收尾：当前格式（标记 + 身份 + 明文）要求身份一致
/// 且库中行哈希匹配；父版本两行格式与更早版本的纯明文没有身份声明，只有
/// 哈希匹配才转正；库中没有对应行时一律保留并报错——快照可能回滚到创建
/// token 之前，无法证明文件从未对应已提交的凭据。
async fn finalize_bootstrap_token_file(
    pool: &SqlitePool,
    path: &Path,
    db_uuid: &str,
) -> Result<()> {
    let temp = bootstrap_token_temp_path(path);
    if !temp.exists() {
        return Ok(());
    }
    // 只接受普通文件：符号链接等特殊文件可能指向库外，处理前必须拒绝。
    let meta = fs::symlink_metadata(&temp).with_context(|| format!("stat {}", temp.display()))?;
    if !meta.is_file() {
        bail!(
            "bootstrap token temp file {} is not a regular file; refusing to promote it",
            temp.display()
        );
    }
    if path.exists() {
        let final_meta =
            fs::symlink_metadata(path).with_context(|| format!("stat {}", path.display()))?;
        if !final_meta.is_file() {
            bail!(
                "bootstrap token file {} is not a regular file; resolve manually",
                path.display()
            );
        }
        // 去重前先收紧正式文件权限；收紧失败时两份都保留。
        #[cfg(unix)]
        restrict_permissions(path)?;
        let final_content =
            fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        let temp_content =
            fs::read_to_string(&temp).with_context(|| format!("read {}", temp.display()))?;
        if final_content == temp_content {
            fs::remove_file(&temp)
                .with_context(|| format!("remove duplicate {}", temp.display()))?;
            return Ok(());
        }
        bail!(
            "bootstrap token files {} and {} have different contents; resolve manually, one of them may be the only plaintext of the previous database",
            path.display(),
            temp.display()
        );
    }
    let temp_content =
        fs::read_to_string(&temp).with_context(|| format!("read {}", temp.display()))?;
    let row_hash: Option<String> = sqlx::query_scalar(
        "SELECT token_hash FROM client_tokens WHERE name = 'bootstrap' \
         ORDER BY created_at DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;
    match parse_bootstrap_token_file(&temp_content) {
        Some(MarkedTokenFile::WithIdentity {
            db_uuid: file_uuid,
            token,
        }) => {
            // 标记只证明格式，数据库身份才能证明归属：身份不一致的文件可能
            // 属于被移走或重建前的旧库，保留并报错。
            if file_uuid != db_uuid {
                bail!(
                    "bootstrap token temp file {} belongs to a different database; resolve manually",
                    temp.display()
                );
            }
            match row_hash {
                // 身份一致且库中行哈希匹配：本库未完成改名的初始化，转正。
                Some(row_hash) if sha256_hex(token.as_str()) == row_hash => {
                    promote_temp_file(&temp, path)?;
                }
                // 身份一致但哈希不匹配：可能是损坏或混入的旧凭据，保留并报错。
                Some(_) => bail!(
                    "bootstrap token temp file {} does not match the bootstrap record; resolve manually",
                    temp.display()
                ),
                // 身份一致但库里没有对应行：快照可能回滚到创建 token 之前，
                // 文件也许是回滚前数据库唯一的明文凭据，快照回滚与本库中断
                // 的初始化无法区分，保留并报错。
                None => bail!(
                    "bootstrap token temp file {} has no matching token record; it may be the only plaintext of a rolled-back database, resolve manually",
                    temp.display()
                ),
            }
        }
        // 父版本两行格式与更早版本的纯明文都没有身份声明：只有哈希与库中行
        // 匹配才转正；没有对应行时同样无法证明归属，保留并报错。
        other => {
            let token = match other {
                Some(MarkedTokenFile::WithMarker { token }) => token,
                _ => temp_content.trim_end_matches(['\r', '\n']).to_owned(),
            };
            if let Some(row_hash) = &row_hash
                && !token.is_empty()
                && sha256_hex(token.as_str()) == *row_hash
            {
                promote_temp_file(&temp, path)?;
            } else if row_hash.is_none() {
                bail!(
                    "unrecognized bootstrap token temp file {}; resolve manually",
                    temp.display()
                );
            } else {
                bail!(
                    "unrecognized bootstrap token temp file {}; does not match the bootstrap record, resolve manually",
                    temp.display()
                );
            }
        }
    }
    Ok(())
}

/// 把通过校验的临时文件收紧为 0600 后改名转正。
fn promote_temp_file(temp: &Path, path: &Path) -> Result<()> {
    #[cfg(unix)]
    restrict_permissions(temp)?;
    fs::rename(temp, path).with_context(|| format!("finalize {}", path.display()))?;
    tracing::warn!(
        path = %path.display(),
        "completed bootstrap token file from an interrupted init"
    );
    Ok(())
}

/// bootstrap token 文件的标记行：证明文件由本程序写入，可参与自动收尾。
const BOOTSTRAP_TOKEN_MARKER: &str = "rust-im-gateway bootstrap client token v1";

/// 组装凭据文件内容：标记行 + 数据库身份 + 明文；读取方据此确认来源与归属。
fn bootstrap_token_file_content(db_uuid: &str, token: &str) -> String {
    format!("{BOOTSTRAP_TOKEN_MARKER}\n{db_uuid}\n{token}\n")
}

/// 凭据临时文件中带标记的内容；不带标记的纯明文属于更早版本。
enum MarkedTokenFile {
    /// 当前格式：标记 + 数据库身份 + 明文，身份可用于归属裁决。
    WithIdentity { db_uuid: String, token: String },
    /// 父版本格式：标记 + 明文，没有身份声明。
    WithMarker { token: String },
}

/// 解析凭据临时文件；不是本程序格式返回 `None`。
fn parse_bootstrap_token_file(content: &str) -> Option<MarkedTokenFile> {
    let rest = content
        .strip_prefix(BOOTSTRAP_TOKEN_MARKER)?
        .strip_prefix('\n')?;
    // 尾部换行属于写盘格式，不参与内容判断。
    let rest = rest.strip_suffix('\n').unwrap_or(rest);
    let mut lines = rest.splitn(2, '\n');
    let first = lines.next()?.trim_end_matches('\r');
    match lines.next() {
        // 标记后还有两行：当前格式，第二行是数据库身份。
        Some(second) => Some(MarkedTokenFile::WithIdentity {
            db_uuid: first.trim().to_owned(),
            token: second.trim_end_matches('\r').to_owned(),
        }),
        // 标记后只有一行：父版本格式，第二行就是明文。
        None => Some(MarkedTokenFile::WithMarker {
            token: first.to_owned(),
        }),
    }
}

/// 把文件权限收紧到 0600；失败时让调用方保留现场并报错。
#[cfg(unix)]
fn restrict_permissions(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("restrict {}", path.display()))
}

/// 领取文件按数据库命名：`im-gateway.db` → `im-gateway.db.bootstrap-token`，
/// 同目录的多个数据库不会互相覆盖凭据。
fn bootstrap_token_path(db_path: &Path) -> PathBuf {
    let mut name = db_path.file_name().unwrap_or_default().to_os_string();
    name.push(".bootstrap-token");
    db_path.with_file_name(name)
}

/// 两阶段落盘的临时名：正式名加 `.new`，只在"写盘后、入库前"存在。
fn bootstrap_token_temp_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".new");
    path.with_file_name(name)
}

/// 独占创建 0600 的凭据文件；绝不覆盖既有目标。
///
/// `create_new` 让 0600 只作用在新文件上，恢复备份留下的旧文件不会被按原
/// 权限静默覆写；写入失败时调用方放弃入库，重启可重新生成。
fn write_secret_file(path: &Path, value: &str) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = match options.open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => bail!(
            "bootstrap token file {} already exists; it may belong to the previous database, delete it manually after checking",
            path.display()
        ),
        Err(err) => return Err(err).with_context(|| format!("create {}", path.display())),
    };
    file.write_all(value.as_bytes())
        .with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

/// 生成一个新的高熵客户端 token。
pub fn generate_client_token() -> Result<String> {
    let mut random = [0u8; 32];
    getrandom::fill(&mut random).map_err(|err| anyhow::anyhow!("getrandom: {err}"))?;
    Ok(format!("im_gateway_{}", URL_SAFE_NO_PAD.encode(random)))
}

pub(crate) fn sqlite_file_path(url: &str) -> Option<PathBuf> {
    let rest = url
        .trim_start_matches("sqlite://")
        .trim_start_matches("sqlite:");
    let mut parts = rest.splitn(2, '?');
    let database = parts.next().unwrap_or_default();
    let params = parts.next();
    // 与 sqlx 一致：`:memory:`、空文件名和 `mode=memory` 都不是磁盘库。
    if database == ":memory:" || database.is_empty() {
        return None;
    }
    if let Some(params) = params {
        for pair in params.split('&') {
            if pair == "mode=memory" {
                return None;
            }
        }
    }
    Some(PathBuf::from(decode_percent(database)?))
}

/// 按 sqlx 同样的规则百分号解码文件名；无效编码返回 `None`，由连接层报错。
fn decode_percent(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        // 按字节解码：str 切片可能落在多字节字符中间，不能直接下标切。
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let (Some(high), Some(low)) =
                (hex_value(bytes[index + 1]), hex_value(bytes[index + 2]))
        {
            out.push(high * 16 + low);
            index += 3;
            continue;
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8(out).ok()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod path_tests {
    use super::*;

    #[test]
    fn sqlite_urls_resolve_like_sqlx() {
        let resolve =
            |url: &str| sqlite_file_path(url).map(|path| path.to_string_lossy().into_owned());
        assert_eq!(resolve("sqlite::memory:"), None);
        assert_eq!(resolve("sqlite://?mode=memory"), None);
        assert_eq!(resolve("sqlite://a.db?mode=ro").as_deref(), Some("a.db"));
        assert_eq!(
            resolve("sqlite:/tmp/x.db?mode=rwc").as_deref(),
            Some("/tmp/x.db")
        );
        assert_eq!(
            resolve("sqlite:///abs/x.db?mode=rwc").as_deref(),
            Some("/abs/x.db")
        );
        assert_eq!(resolve("sqlite://x%2Fy.db").as_deref(), Some("x/y.db"));
        assert_eq!(resolve("sqlite:a.db?mode=memory"), None);
    }

    #[test]
    fn bootstrap_token_file_is_named_after_the_database() {
        let path = bootstrap_token_path(Path::new("/data/im-gateway.db"));
        assert_eq!(path, Path::new("/data/im-gateway.db.bootstrap-token"));
    }

    #[test]
    fn percent_decode_survives_multibyte_and_invalid_sequences() {
        let resolve =
            |url: &str| sqlite_file_path(url).map(|path| path.to_string_lossy().into_owned());
        assert_eq!(
            resolve("sqlite://%E4%B8%AD.db?mode=rwc").as_deref(),
            Some("中.db")
        );
        // 非十六进制跟在 % 后按字面量保留，与 sqlx 一致；此前字节切片会 panic。
        assert_eq!(resolve("sqlite://x%zz.db").as_deref(), Some("x%zz.db"));
        assert_eq!(
            resolve("sqlite://100%-中.db?mode=rwc").as_deref(),
            Some("100%-中.db")
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD;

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
