use std::{env, fs, path::Path};

use anyhow::{Context, Result, bail};
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use serde::{Deserialize, Serialize};

/// 顶层配置，来自 TOML 文件，敏感项可用环境变量覆盖。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub server: ServerConfig,
    pub database: DatabaseConfig,
    pub webui: WebUiConfig,
    pub gateway: GatewayConfig,
    pub channels: Vec<ChannelConfig>,
    pub logging: LoggingConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            database: DatabaseConfig::default(),
            webui: WebUiConfig::default(),
            gateway: GatewayConfig::default(),
            channels: vec![ChannelConfig::default()],
            logging: LoggingConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// HTTP、WebSocket 与 WebUI 的监听地址。
    pub http_addr: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_addr: "127.0.0.1:7080".to_owned(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DatabaseConfig {
    pub url: String,
    pub max_connections: u32,
    pub auto_migrate: bool,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            // HOME 不可用时退回相对路径，供不落盘的测试和纯配置校验使用。
            url: crate::xdg::database_url()
                .unwrap_or_else(|_| "sqlite://data/im-gateway.db?mode=rwc".to_owned()),
            max_connections: 8,
            auto_migrate: true,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WebUiConfig {
    pub enabled: bool,
    pub title: String,
    pub admin_user: String,
    /// 仅用于本地开发；生产应使用 `admin_password_hash`。
    pub admin_password: Option<String>,
    pub admin_password_hash: Option<String>,
    pub session_ttl_secs: i64,
    /// 反向代理已启用 HTTPS 时设为 true。
    pub secure_cookies: bool,
}

impl Default for WebUiConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            title: "rust-im-gateway".to_owned(),
            admin_user: "admin".to_owned(),
            admin_password: None,
            admin_password_hash: None,
            session_ttl_secs: 86_400,
            secure_cookies: false,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GatewayConfig {
    /// base64 编码的 32 字节主密钥；为空时从 master_key_file 读取或生成。
    pub master_key: Option<String>,
    pub master_key_file: String,
    /// 仅空库初始化时使用；便于本地脚本固定 client token。
    pub bootstrap_client_token: Option<String>,
    pub job_ttl_secs: i64,
    /// 终态任务保留时长；超过后由 GC 删除。
    pub terminal_retention_secs: i64,
    pub dispatch_tick_ms: u64,
    pub max_inflight_per_client: usize,
    /// 单个通道初始化的最长时间。
    pub channel_init_timeout_ms: u64,
    /// 单次上游发送的最长时间；超时按结果未知处理。
    pub channel_send_timeout_ms: u64,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            master_key: None,
            master_key_file: crate::xdg::master_key_file()
                .unwrap_or_else(|_| "data/master.key".to_owned()),
            bootstrap_client_token: None,
            job_ttl_secs: 604_800,
            terminal_retention_secs: 300,
            dispatch_tick_ms: 250,
            max_inflight_per_client: 16,
            channel_init_timeout_ms: 10_000,
            channel_send_timeout_ms: 30_000,
        }
    }
}

/// 网关进程内直接持有的一个上游通道。
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ChannelConfig {
    /// 上游平台标识，例如 mock、qq、telegram。
    pub platform: String,
    /// 平台内唯一的上游账号标识，也是客户端请求里的路由键。
    pub account: String,
    /// 展示名称。
    pub display_name: String,
    /// 适配器实现名，例如 mock。
    pub adapter: String,
    /// 是否接收出口任务。
    pub enabled: bool,
    /// 适配器专用配置；当前 mock 不使用。
    pub options: toml::Table,
}

impl Default for ChannelConfig {
    fn default() -> Self {
        Self {
            platform: "mock".to_owned(),
            account: "mock-bot".to_owned(),
            display_name: "Mock Bot".to_owned(),
            adapter: "mock".to_owned(),
            enabled: true,
            options: toml::Table::new(),
        }
    }
}

/// 当前编译进二进制的 adapter 名单；`channel::build_adapter` 必须与它保持一致，有测试守护。
pub const KNOWN_ADAPTERS: &[&str] = &["mock"];

/// 平台标识只允许小写字母、数字、下划线和连字符。
pub fn valid_platform(value: &str) -> bool {
    (1..=32).contains(&value.len())
        && value
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' || ch == '-')
}

/// 账号标识不允许空白和控制字符，长度 1–128。
pub fn valid_account(value: &str) -> bool {
    (1..=128).contains(&value.chars().count())
        && value
            .chars()
            .all(|ch| !ch.is_control() && !ch.is_whitespace())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub filter: String,
    pub json: bool,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            filter: "info".to_owned(),
            json: false,
        }
    }
}

impl Config {
    /// 从 TOML 文件加载配置并应用环境变量覆盖；文件缺失时直接报错。
    ///
    /// 显式传入的 `--config` 必须存在：配置路径打错时应当场失败。
    pub fn load(path: &Path) -> Result<Self> {
        let raw =
            fs::read_to_string(path).with_context(|| format!("read config {}", path.display()))?;
        let mut config: Config =
            toml::from_str(&raw).map_err(|err| config_parse_error(path, &raw, err))?;
        config.apply_env();
        config.validate()?;
        Ok(config)
    }

    /// 未显式指定 `--config` 时的加载方式：默认路径缺失时退回内建默认值。
    pub fn load_or_default(path: &Path) -> Result<Self> {
        if path.exists() {
            return Self::load(path);
        }
        eprintln!(
            "warning: config file {} not found, using defaults and environment overrides",
            path.display()
        );
        let mut config = Config::default();
        config.apply_env();
        config.validate()?;
        Ok(config)
    }

    fn apply_env(&mut self) {
        if let Some(value) = env_str("IM_GATEWAY_HTTP_ADDR") {
            self.server.http_addr = value;
        }
        if let Some(value) = env_str("IM_GATEWAY_DATABASE_URL") {
            self.database.url = value;
        }
        if let Some(value) = env_str("IM_GATEWAY_ADMIN_USER") {
            self.webui.admin_user = value;
        }
        if let Some(value) = env_str("IM_GATEWAY_ADMIN_PASSWORD") {
            self.webui.admin_password = Some(value);
        }
        if let Some(value) = env_str("IM_GATEWAY_ADMIN_PASSWORD_HASH") {
            self.webui.admin_password_hash = Some(value);
        }
        if let Some(value) = env_str("IM_GATEWAY_MASTER_KEY") {
            self.gateway.master_key = Some(value);
        }
        if let Some(value) = env_str("IM_GATEWAY_CLIENT_TOKEN") {
            self.gateway.bootstrap_client_token = Some(value);
        }
        if let Some(value) = env_str("IM_GATEWAY_MASTER_KEY_FILE") {
            self.gateway.master_key_file = value;
        }
        if let Some(value) = env_str("IM_GATEWAY_LOG") {
            self.logging.filter = value;
        }
        if let Ok(value) = env::var("IM_GATEWAY_LOG_JSON") {
            self.logging.json = matches!(value.as_str(), "1" | "true" | "TRUE");
        }
    }

    fn validate(&self) -> Result<()> {
        self.server
            .http_addr
            .parse::<std::net::SocketAddr>()
            .with_context(|| format!("invalid server.http_addr: {}", self.server.http_addr))?;
        if self.gateway.job_ttl_secs < 1 {
            bail!("gateway.job_ttl_secs must be at least 1");
        }
        if self.gateway.terminal_retention_secs < 0 {
            bail!("gateway.terminal_retention_secs must not be negative");
        }
        if self.gateway.dispatch_tick_ms < 10 {
            bail!("gateway.dispatch_tick_ms must be at least 10");
        }
        if self.gateway.max_inflight_per_client == 0 {
            bail!("gateway.max_inflight_per_client must be at least 1");
        }
        validate_channel_timeout(
            "gateway.channel_init_timeout_ms",
            self.gateway.channel_init_timeout_ms,
        )?;
        validate_channel_timeout(
            "gateway.channel_send_timeout_ms",
            self.gateway.channel_send_timeout_ms,
        )?;

        let mut routes = std::collections::HashSet::new();
        for channel in &self.channels {
            if !valid_platform(&channel.platform) {
                bail!(
                    "invalid channel platform `{}`: use 1-32 lowercase letters, digits, `_` or `-`",
                    channel.platform
                );
            }
            if !valid_account(&channel.account) {
                bail!(
                    "invalid channel account `{}`: use 1-128 characters without whitespace or control characters",
                    channel.account
                );
            }
            if !KNOWN_ADAPTERS.contains(&channel.adapter.as_str()) {
                bail!(
                    "unknown channel adapter `{}` for {}/{}: known adapters are {}",
                    channel.adapter,
                    channel.platform,
                    channel.account,
                    KNOWN_ADAPTERS.join(", ")
                );
            }
            if !routes.insert((channel.platform.clone(), channel.account.clone())) {
                bail!(
                    "duplicate channel route {}/{}",
                    channel.platform,
                    channel.account
                );
            }
        }

        Ok(())
    }

    /// 返回用于 `check` 输出的脱敏副本。
    ///
    /// 密钥、口令、bootstrap token 以及通道 `options` 的叶子值都替换为
    /// `<redacted>`；结构保持不变，便于确认字段是否配置。
    pub fn redacted(&self) -> Self {
        let mut redacted = self.clone();
        redacted.webui.admin_password = redact_option(&self.webui.admin_password);
        redacted.webui.admin_password_hash = redact_option(&self.webui.admin_password_hash);
        redacted.gateway.master_key = redact_option(&self.gateway.master_key);
        redacted.gateway.bootstrap_client_token =
            redact_option(&self.gateway.bootstrap_client_token);
        for channel in &mut redacted.channels {
            for (_, value) in channel.options.iter_mut() {
                redact_value(value);
            }
        }
        redacted
    }
}

/// 通道超时必须足够短以保持停机有界，同时允许真实网络完成握手。
fn validate_channel_timeout(field: &str, value: u64) -> Result<()> {
    if !(100..=300_000).contains(&value) {
        bail!("{field} must be between 100 and 300000 milliseconds");
    }
    Ok(())
}

/// 只保留 TOML 错误的行列位置，避免错误消息回显含凭据的源行。
fn config_parse_error(path: &Path, raw: &str, err: toml::de::Error) -> anyhow::Error {
    let location = err
        .span()
        .map(|span| {
            let before = raw.get(..span.start).unwrap_or_default();
            let line = before.bytes().filter(|byte| *byte == b'\n').count() + 1;
            let column = before
                .rsplit('\n')
                .next()
                .map_or(1, |line| line.chars().count() + 1);
            format!(" at line {line} column {column}")
        })
        .unwrap_or_default();
    anyhow::anyhow!("parse config {}: invalid TOML{}", path.display(), location)
}

fn redact_option(value: &Option<String>) -> Option<String> {
    value.as_ref().map(|_| "<redacted>".to_owned())
}

fn redact_value(value: &mut toml::Value) {
    match value {
        toml::Value::Table(table) => {
            for (_, nested) in table.iter_mut() {
                redact_value(nested);
            }
        }
        toml::Value::Array(values) => {
            for nested in values {
                redact_value(nested);
            }
        }
        _ => *value = toml::Value::String("<redacted>".to_owned()),
    }
}

impl std::fmt::Debug for WebUiConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WebUiConfig")
            .field("enabled", &self.enabled)
            .field("title", &self.title)
            .field("admin_user", &self.admin_user)
            .field("admin_password", &redacted_marker(&self.admin_password))
            .field(
                "admin_password_hash",
                &redacted_marker(&self.admin_password_hash),
            )
            .field("session_ttl_secs", &self.session_ttl_secs)
            .field("secure_cookies", &self.secure_cookies)
            .finish()
    }
}

impl std::fmt::Debug for GatewayConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GatewayConfig")
            .field("master_key", &redacted_marker(&self.master_key))
            .field("master_key_file", &self.master_key_file)
            .field(
                "bootstrap_client_token",
                &redacted_marker(&self.bootstrap_client_token),
            )
            .field("job_ttl_secs", &self.job_ttl_secs)
            .field("terminal_retention_secs", &self.terminal_retention_secs)
            .field("dispatch_tick_ms", &self.dispatch_tick_ms)
            .field("max_inflight_per_client", &self.max_inflight_per_client)
            .field("channel_init_timeout_ms", &self.channel_init_timeout_ms)
            .field("channel_send_timeout_ms", &self.channel_send_timeout_ms)
            .finish()
    }
}

impl std::fmt::Debug for ChannelConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ChannelConfig")
            .field("platform", &self.platform)
            .field("account", &self.account)
            .field("display_name", &self.display_name)
            .field("adapter", &self.adapter)
            .field("enabled", &self.enabled)
            .field("options", &"<redacted>")
            .finish()
    }
}

fn redacted_marker(value: &Option<String>) -> &'static str {
    if value.is_some() {
        "<redacted>"
    } else {
        "<unset>"
    }
}

fn env_str(key: &str) -> Option<String> {
    env::var(key).ok().filter(|value| !value.is_empty())
}

/// 用 Argon2id 生成 PHC 字符串格式的密码哈希。
pub fn hash_password(password: &str) -> Result<String> {
    let salt_bytes = random_bytes::<16>()?;
    let salt =
        SaltString::encode_b64(&salt_bytes).map_err(|err| anyhow::anyhow!("encode salt: {err}"))?;
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|hash| hash.to_string())
        .map_err(|err| anyhow::anyhow!("hash password: {err}"))
}

/// 校验密码；哈希格式非法时返回 false。
pub fn verify_password(password_hash: &str, password: &str) -> bool {
    let Ok(parsed) = PasswordHash::new(password_hash) else {
        return false;
    };
    Argon2::default()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

/// 生成密码学安全的随机字节。
pub fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).map_err(|err| anyhow::anyhow!("getrandom: {err}"))?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn password_hash_roundtrip() {
        let hash = hash_password("correct horse battery staple").expect("hash");
        assert!(verify_password(&hash, "correct horse battery staple"));
        assert!(!verify_password(&hash, "wrong password"));
    }

    #[test]
    fn invalid_hash_is_rejected() {
        assert!(!verify_password("not-a-phc-string", "anything"));
    }

    #[test]
    fn default_channel_is_valid() {
        let config = Config::default();
        config.validate().expect("default config");
        assert_eq!(config.channels.len(), 1);
        assert_eq!(config.channels[0].adapter, "mock");
    }

    #[test]
    fn invalid_channel_route_is_rejected() {
        let mut config = Config::default();
        config.channels[0].platform = "MOCK".to_owned();
        assert!(config.validate().is_err());

        config.channels[0].platform = "mock".to_owned();
        config.channels[0].account = "bad account".to_owned();
        assert!(config.validate().is_err());
    }

    #[test]
    fn duplicate_channel_routes_are_rejected() {
        let mut config = Config::default();
        config.channels.push(config.channels[0].clone());
        assert!(config.validate().is_err());
    }

    #[test]
    fn unknown_adapter_is_rejected_by_validation() {
        let mut config = Config::default();
        config.channels[0].adapter = "not-installed".to_owned();
        let err = config.validate().expect_err("unknown adapter must fail");
        assert!(format!("{err:#}").contains("known adapters"));
    }

    #[test]
    fn channel_timeouts_are_bounded() {
        let mut config = Config::default();
        config.gateway.channel_init_timeout_ms = 99;
        assert!(config.validate().is_err());
        config.gateway.channel_init_timeout_ms = 100;
        config.gateway.channel_send_timeout_ms = 300_001;
        assert!(config.validate().is_err());
        config.gateway.channel_send_timeout_ms = 300_000;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn missing_explicit_config_is_an_error() {
        let path =
            std::env::temp_dir().join(format!("im-gateway-missing-{}", uuid::Uuid::now_v7()));
        assert!(Config::load(&path).is_err());
        // 未显式指定 --config 时，默认路径缺失退回开发用默认值。
        assert!(Config::load_or_default(&path).is_ok());
    }

    #[test]
    fn redacted_output_hides_secrets() {
        let mut config = Config::default();
        config.webui.admin_password = Some("admin-secret-value".to_owned());
        config.webui.admin_password_hash = Some("hash-secret-value".to_owned());
        config.gateway.master_key = Some("master-secret-value".to_owned());
        config.gateway.bootstrap_client_token = Some("bootstrap-secret-value".to_owned());
        config.channels[0].options.insert(
            "token".to_owned(),
            toml::Value::String("channel-secret".to_owned()),
        );

        let rendered = toml::to_string_pretty(&config.redacted()).expect("redacted toml");
        let debug = format!("{config:?}");
        for secret in [
            "admin-secret-value",
            "hash-secret-value",
            "master-secret-value",
            "bootstrap-secret-value",
            "channel-secret",
        ] {
            assert!(!rendered.contains(secret), "redacted toml leaked {secret}");
            assert!(!debug.contains(secret), "debug leaked {secret}");
        }
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn parse_errors_do_not_echo_config_values() {
        let path = std::env::temp_dir().join(format!("im-gateway-config-{}", uuid::Uuid::now_v7()));
        fs::write(&path, "gateway = { master_key = \"super-secret-value\"\n")
            .expect("write config");

        let err = Config::load(&path).expect_err("invalid config must fail");
        let rendered = format!("{err:#}");
        assert!(!rendered.contains("super-secret-value"));
        assert!(rendered.contains("line 1"));
        fs::remove_file(path).expect("remove config");
    }
}
