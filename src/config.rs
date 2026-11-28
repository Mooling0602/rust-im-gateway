use std::{env, fs, path::Path};

use anyhow::{Context, Result};
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use serde::{Deserialize, Serialize};

/// 顶层配置，来自 TOML 文件，敏感项可用环境变量覆盖。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub server: ServerConfig,
    pub database: DatabaseConfig,
    pub webui: WebUiConfig,
    pub gateway: GatewayConfig,
    pub node: NodeConfig,
    pub logging: LoggingConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// HTTP、WebSocket 与 WebUI 的监听地址。
    pub http_addr: String,
    /// 预留给 gRPC 控制面的地址。
    pub grpc_addr: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_addr: "127.0.0.1:7080".to_owned(),
            grpc_addr: "127.0.0.1:7443".to_owned(),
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
            url: "sqlite://data/im-gateway.db?mode=rwc".to_owned(),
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
            master_key_file: "data/master.key".to_owned(),
            bootstrap_client_token: None,
            job_ttl_secs: 604_800,
            dispatch_tick_ms: 250,
            max_inflight_per_client: 16,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct NodeConfig {
    pub id: String,
    pub token: Option<String>,
    pub token_file: String,
    pub center_url: String,
    pub advertise_addr: String,
    pub platforms: Vec<String>,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            id: "node-local".to_owned(),
            token: None,
            token_file: "data/node.token".to_owned(),
            center_url: "ws://127.0.0.1:7080/v1/node/connect".to_owned(),
            advertise_addr: "grpc://127.0.0.1:7444".to_owned(),
            platforms: vec!["mock".to_owned()],
        }
    }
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
        config.resolve_node_token();
        config.validate()?;
        Ok(config)
    }

    /// 节点 token 未显式配置时，尝试从共享文件读取，方便中心与 mock 跨进程联调。
    fn resolve_node_token(&mut self) {
        if self.node.token.is_some() {
            return;
        }
        let path = Path::new(&self.node.token_file);
        if let Ok(raw) = fs::read_to_string(path) {
            let token = raw.trim();
            if !token.is_empty() {
                self.node.token = Some(token.to_owned());
            }
        }
    }

    fn apply_env(&mut self) {
        if let Some(value) = env_str("IM_GATEWAY_HTTP_ADDR") {
            self.server.http_addr = value;
        }
        if let Some(value) = env_str("IM_GATEWAY_GRPC_ADDR") {
            self.server.grpc_addr = value;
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
        if let Some(value) = env_str("IM_GATEWAY_NODE_ID") {
            self.node.id = value;
        }
        if let Some(value) = env_str("IM_GATEWAY_NODE_TOKEN") {
            self.node.token = Some(value);
        }
        if let Some(value) = env_str("IM_GATEWAY_CENTER_URL") {
            self.node.center_url = value;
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

        if self.webui.enabled
            && self.webui.admin_password_hash.is_none()
            && self.webui.admin_password.is_none()
        {
            // 启动时会生成一次性密码并打印到日志，这里只提示。
            eprintln!(
                "warning: webui has no admin password configured; a one-time password will be generated at startup"
            );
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
    fn node_token_is_read_from_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("node.token");
        fs::write(&path, "node-token-from-file\n").expect("write token");

        let mut config = Config::default();
        config.node.token_file = path.to_string_lossy().into_owned();
        config.resolve_node_token();
        assert_eq!(config.node.token.as_deref(), Some("node-token-from-file"));
    }
}
