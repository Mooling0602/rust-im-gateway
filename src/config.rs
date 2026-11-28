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

#[derive(Debug, Clone, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GatewayConfig {
    /// base64 编码的 32 字节主密钥；为空时从 master_key_file 读取或生成。
    pub master_key: Option<String>,
    pub master_key_file: String,
    /// 仅空库初始化时使用；便于本地脚本固定 client token。
    pub bootstrap_client_token: Option<String>,
    pub job_ttl_secs: i64,
    pub dispatch_tick_ms: u64,
    pub max_inflight_per_client: usize,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            master_key: None,
            master_key_file: crate::xdg::master_key_file()
                .unwrap_or_else(|_| "data/master.key".to_owned()),
            bootstrap_client_token: None,
            job_ttl_secs: 604_800,
            dispatch_tick_ms: 250,
            max_inflight_per_client: 16,
        }
    }
}

/// 网关进程内直接持有的一个上游通道。
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    /// 从 TOML 文件加载配置并应用环境变量覆盖。
    pub fn load(path: &Path) -> Result<Self> {
        let mut config = if path.exists() {
            let raw = fs::read_to_string(path)
                .with_context(|| format!("read config {}", path.display()))?;
            toml::from_str(&raw).with_context(|| format!("parse config {}", path.display()))?
        } else {
            eprintln!(
                "warning: config file {} not found, using defaults and environment overrides",
                path.display()
            );
            Config::default()
        };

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
            if channel.adapter.trim().is_empty() {
                bail!(
                    "channel {}/{} has an empty adapter name",
                    channel.platform,
                    channel.account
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
}
