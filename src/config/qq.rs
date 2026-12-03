//! QQ 非秘密配置：schema 明确拒绝秘密字段，错误只报告字段与约束。

use std::str::FromStr;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

/// sandbox 与 production 共用当前官方基座，仅作为账号权限的语义标记。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum QqEnvironment {
    Sandbox,
    #[default]
    Production,
}

impl QqEnvironment {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sandbox => "sandbox",
            Self::Production => "production",
        }
    }
}

impl FromStr for QqEnvironment {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "sandbox" => Ok(Self::Sandbox),
            "production" => Ok(Self::Production),
            _ => bail!("must be `sandbox` or `production`"),
        }
    }
}

/// 当前 QQ 官方 API 基座；新旧环境不再分域名。
pub const QQ_DEFAULT_API_BASE: &str = "https://api.bot.qq.com";
/// 获取通用 WSS 接入点的官方路径。
pub const QQ_GATEWAY_BOT_PATH: &str = "/gateway/bot";
/// 获取通用 WSS 接入点的官方基座，返回的 URL 仍须按官方地址校验。
pub const QQ_DEFAULT_GATEWAY_URL: &str = "wss://api.bot.qq.com";
pub const QQ_DEFAULT_APP_SECRET_ENV: &str = "IM_GATEWAY_QQ_APP_SECRET";

const MIN_TIMEOUT_MS: u64 = 1;
const MAX_TIMEOUT_MS: u64 = 30_000;
const MIN_RESPONSE_LIMIT_BYTES: usize = 65_536;
const MAX_RESPONSE_LIMIT_BYTES: usize = 1_048_576;
const MAX_POOL_IDLE_PER_HOST: usize = 16;

/// QQ 路由的 options 只包含非秘密元数据；AppSecret 由秘密记录或环境变量提供。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct QqOptions {
    pub app_id: Option<String>,
    pub app_secret_env: String,
    pub environment: QqEnvironment,
    pub request_timeout_ms: u64,
    pub pool_idle_timeout_ms: u64,
    pub response_limit_bytes: usize,
    pub pool_max_idle_per_host: usize,
    /// 仅用于显式测试覆盖；默认使用当前官方 HTTPS 基座。
    pub api_base: Option<String>,
    /// 仅用于显式测试覆盖；默认使用当前官方 WSS 基座。
    pub gateway_url: Option<String>,
}

impl Default for QqOptions {
    fn default() -> Self {
        Self {
            app_id: None,
            app_secret_env: QQ_DEFAULT_APP_SECRET_ENV.to_owned(),
            environment: QqEnvironment::Production,
            request_timeout_ms: 10_000,
            pool_idle_timeout_ms: 10_000,
            response_limit_bytes: 262_144,
            pool_max_idle_per_host: 4,
            api_base: None,
            gateway_url: None,
        }
    }
}

impl QqOptions {
    /// 从不保留秘密值的 TOML Table 解析；序列化错误原文可能含源行，不能传播。
    pub fn from_toml(table: &toml::Table) -> Result<Self> {
        reject_secret_keys(table)?;
        let options = Self::deserialize(toml::Value::Table(table.clone())).map_err(|_| {
            anyhow::anyhow!("invalid qq options: check field types and unknown fields")
        })?;
        options.validate()?;
        Ok(options)
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(app_id) = &self.app_id {
            validate_app_id(app_id)?;
        }
        validate_env_name(&self.app_secret_env)?;
        bounded(
            "request_timeout_ms",
            self.request_timeout_ms,
            MIN_TIMEOUT_MS,
            MAX_TIMEOUT_MS,
        )?;
        bounded(
            "pool_idle_timeout_ms",
            self.pool_idle_timeout_ms,
            MIN_TIMEOUT_MS,
            MAX_TIMEOUT_MS,
        )?;
        bounded(
            "response_limit_bytes",
            self.response_limit_bytes as u64,
            MIN_RESPONSE_LIMIT_BYTES as u64,
            MAX_RESPONSE_LIMIT_BYTES as u64,
        )?;
        bounded(
            "pool_max_idle_per_host",
            self.pool_max_idle_per_host as u64,
            1,
            MAX_POOL_IDLE_PER_HOST as u64,
        )?;
        if let Some(api_base) = &self.api_base {
            validate_endpoint("api_base", api_base, EndpointKind::Api)?;
        }
        if let Some(gateway_url) = &self.gateway_url {
            validate_endpoint("gateway_url", gateway_url, EndpointKind::Gateway)?;
        }
        Ok(())
    }

    /// adapter 使用的有效 API 基座。
    pub fn api_base(&self) -> String {
        self.api_base
            .as_deref()
            .unwrap_or(QQ_DEFAULT_API_BASE)
            .trim_end_matches('/')
            .to_owned()
    }

    /// adapter 获取 WSS 接入点时使用的有效基座。
    pub fn gateway_url(&self) -> String {
        self.gateway_url
            .as_deref()
            .unwrap_or(QQ_DEFAULT_GATEWAY_URL)
            .trim_end_matches('/')
            .to_owned()
    }
}

/// AppID 允许保守的 ASCII 标识符，但错误不包含其值。
pub fn validate_app_id(value: &str) -> Result<()> {
    if (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return Ok(());
    }
    bail!("app_id must be 1-128 ASCII letters, digits, `_` or `-`")
}

/// 只允许便携的环境变量名，不读取其值。
pub fn validate_env_name(value: &str) -> Result<()> {
    let mut bytes = value.bytes();
    let valid = bytes
        .next()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    if valid {
        Ok(())
    } else {
        bail!(
            "app_secret_env must be an environment variable name using ASCII letters, digits and `_`"
        )
    }
}

fn bounded(field: &str, value: u64, minimum: u64, maximum: u64) -> Result<()> {
    if (minimum..=maximum).contains(&value) {
        Ok(())
    } else {
        bail!("{field} must be between {minimum} and {maximum}")
    }
}

#[derive(Clone, Copy)]
enum EndpointKind {
    Api,
    Gateway,
}

impl EndpointKind {
    fn remote_schemes(self) -> &'static [&'static str] {
        match self {
            Self::Api => &["https"],
            Self::Gateway => &["wss"],
        }
    }

    fn loopback_schemes(self) -> &'static [&'static str] {
        match self {
            Self::Api => &["http"],
            Self::Gateway => &["ws"],
        }
    }
}

fn validate_endpoint(field: &str, value: &str, kind: EndpointKind) -> Result<()> {
    // 端点可能含用户配置的主机与路径，统一只报告字段，避免 URL 中夹带秘密。
    let rejected = || anyhow::anyhow!("{field} must use an allowed official or loopback base URL");
    if value.len() > 2048 || !value.is_ascii() || value.contains(['?', '#']) {
        return Err(rejected());
    }
    let (scheme, rest) = value.split_once("://").ok_or_else(rejected)?;
    let scheme = scheme.to_ascii_lowercase();
    let official = match scheme.as_str() {
        "https" => kind.remote_schemes() == ["https"],
        "wss" => kind.remote_schemes() == ["wss"],
        _ => false,
    };
    let loopback_scheme = kind.loopback_schemes().contains(&scheme.as_str());
    if !official && !loopback_scheme {
        return Err(rejected());
    }
    let (authority, _path) = rest.split_once('/').unwrap_or((rest, ""));
    if authority.is_empty() {
        return Err(rejected());
    }
    let (host, port) = if authority.starts_with('[') {
        let (host, suffix) = authority
            .strip_prefix('[')
            .and_then(|rest| rest.split_once(']'))
            .ok_or_else(rejected)?;
        if !suffix.is_empty() && !suffix.starts_with(':') {
            return Err(rejected());
        }
        (host, suffix.strip_prefix(':'))
    } else {
        match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    if host.is_empty() || host.contains(['@', '[', ']', '\\', '%']) {
        return Err(rejected());
    }
    if let Some(port) = port
        && (port.is_empty()
            || port.len() > 5
            || !port.bytes().all(|byte| byte.is_ascii_digit())
            || port.parse::<u16>().ok().filter(|port| *port != 0).is_none())
    {
        return Err(rejected());
    }
    if official {
        if host.eq_ignore_ascii_case("api.bot.qq.com") && port.is_none() {
            return Ok(());
        }
    } else if host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
    {
        return Ok(());
    }
    Err(rejected())
}

fn reject_secret_keys(table: &toml::Table) -> Result<()> {
    for key in table.keys() {
        if is_secret_key(key) {
            bail!("qq options contain a forbidden secret field");
        }
    }
    Ok(())
}

fn is_secret_key(key: &str) -> bool {
    let normalized = key
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .collect::<String>()
        .to_ascii_lowercase();
    [
        "appsecret",
        "secret",
        "token",
        "accesstoken",
        "clientsecret",
        "refreshtoken",
        "authorization",
        "password",
        "privatekey",
    ]
    .iter()
    .any(|forbidden| normalized == *forbidden)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_use_official_endpoints() {
        let options = QqOptions::default();
        assert_eq!(options.app_id, None);
        assert_eq!(options.app_secret_env, QQ_DEFAULT_APP_SECRET_ENV);
        assert_eq!(options.environment, QqEnvironment::Production);
        assert_eq!(options.request_timeout_ms, 10_000);
        assert_eq!(options.pool_idle_timeout_ms, 10_000);
        assert_eq!(options.response_limit_bytes, 262_144);
        assert_eq!(options.pool_max_idle_per_host, 4);
        assert_eq!(options.api_base(), QQ_DEFAULT_API_BASE);
        assert_eq!(options.gateway_url(), QQ_DEFAULT_GATEWAY_URL);
        options.validate().expect("defaults");
    }

    #[test]
    fn app_id_is_ascii_and_bounded() {
        for value in ["1", "App_ID-42", &"a".repeat(128)] {
            assert!(validate_app_id(value).is_ok(), "should accept {value}");
        }
        for value in ["", "123 456", "é", "abc/def", &"a".repeat(129)] {
            let err = validate_app_id(value).expect_err("invalid AppID");
            let rendered = format!("{err:#}");
            if !value.is_empty() {
                assert!(!rendered.contains(value), "error leaked AppID");
            }
            assert!(rendered.contains("app_id"));
        }
    }

    #[test]
    fn environment_name_is_validated_without_reading_a_value() {
        for value in ["IM_GATEWAY_QQ_APP_SECRET", "_QQ9", "a"] {
            validate_env_name(value).expect("valid env name");
        }
        for value in ["", "9QQ", "QQ-SECRET", "QQ SECRET", "QQ=SECRET"] {
            let err = validate_env_name(value).expect_err("invalid env name");
            if !value.is_empty() {
                assert!(!format!("{err:#}").contains(value));
            }
        }
    }

    #[test]
    fn unknown_and_secret_keys_are_rejected_without_values() {
        for (source, secret) in [
            ("unexpected = true", "unexpected"),
            ("app_secret = \"do-not-echo-this\"", "do-not-echo-this"),
            ("token = \"do-not-echo-this\"", "do-not-echo-this"),
            ("access_token = \"do-not-echo-this\"", "do-not-echo-this"),
            ("client_secret = \"do-not-echo-this\"", "do-not-echo-this"),
            ("appSecret = \"do-not-echo-this\"", "do-not-echo-this"),
            ("APP_SECRET = \"do-not-echo-this\"", "do-not-echo-this"),
        ] {
            let table = toml::from_str::<toml::Table>(source).expect("table");
            let err = QqOptions::from_toml(&table).expect_err("forbidden key");
            let rendered = format!("{err:#}");
            assert!(
                !rendered.contains(secret),
                "error leaked {secret}: {rendered}"
            );
        }
    }

    #[test]
    fn numeric_limits_are_checked() {
        for (field, valid, invalid) in [
            ("request_timeout_ms", 30_000, 30_001),
            ("pool_idle_timeout_ms", 1, 0),
            ("response_limit_bytes", 1_048_576, 1_048_577),
            ("pool_max_idle_per_host", 16, 17),
        ] {
            let source = format!("{field} = {valid}");
            let table = toml::from_str::<toml::Table>(&source).expect("valid table");
            assert!(QqOptions::from_toml(&table).is_ok(), "valid {field}");

            let source = format!("{field} = {invalid}");
            let table = toml::from_str::<toml::Table>(&source).expect("invalid table");
            let err = QqOptions::from_toml(&table).expect_err("out of range");
            assert!(format!("{err:#}").contains(field));
        }
    }

    #[test]
    fn malformed_option_errors_hide_toml_values() {
        let table = toml::from_str::<toml::Table>(
            "environment = \"do-not-echo-this\"\nrequest_timeout_ms = \"do-not-echo-this\"",
        )
        .expect("table");
        let err = QqOptions::from_toml(&table).expect_err("invalid typed options");
        assert!(!format!("{err:#}").contains("do-not-echo-this"));
    }

    #[test]
    fn official_endpoints_are_allowed() {
        for value in [
            "https://api.bot.qq.com",
            "https://api.bot.qq.com/",
            "HTTPS://API.BOT.QQ.COM/",
        ] {
            validate_endpoint("api_base", value, EndpointKind::Api).expect("official API base");
        }
        for value in [
            "wss://api.bot.qq.com",
            "wss://api.bot.qq.com/websocket",
            "WSS://API.BOT.QQ.COM/websocket",
        ] {
            validate_endpoint("gateway_url", value, EndpointKind::Gateway)
                .expect("official gateway base");
        }
    }

    #[test]
    fn endpoint_query_and_fragment_are_rejected_without_echoing_values() {
        for value in [
            "https://api.bot.qq.com?access_token=FAKE_SECRET",
            "https://api.bot.qq.com#FAKE_SECRET",
            "http://127.0.0.1:18080/v1?access_token=FAKE_SECRET",
            "ws://127.0.0.1:18081#FAKE_SECRET",
        ] {
            let error = validate_endpoint("api_base", value, EndpointKind::Api)
                .expect_err("query or fragment must be rejected");
            assert!(!format!("{error:#}").contains("FAKE_SECRET"));
        }
    }

    #[test]
    fn gateway_api_endpoint_kinds_cannot_be_swapped() {
        for value in ["wss://api.bot.qq.com", "ws://127.0.0.1:18081"] {
            assert!(validate_endpoint("api_base", value, EndpointKind::Api).is_err());
        }
        for value in ["https://api.bot.qq.com", "http://127.0.0.1:18080"] {
            assert!(validate_endpoint("gateway_url", value, EndpointKind::Gateway).is_err());
        }
    }

    #[test]
    fn environment_enum_is_strict() {
        for (value, expected) in [
            ("sandbox", QqEnvironment::Sandbox),
            ("production", QqEnvironment::Production),
        ] {
            let table = toml::from_str::<toml::Table>(&format!("environment = \"{value}\""))
                .expect("table");
            assert_eq!(
                QqOptions::from_toml(&table)
                    .expect("valid environment")
                    .environment,
                expected
            );
        }
        let table = toml::from_str::<toml::Table>("environment = \"Sandbox\"").expect("table");
        assert!(QqOptions::from_toml(&table).is_err());
    }

    #[test]
    fn loopback_endpoints_are_allowed_only_with_plaintext_schemes() {
        for (field, value, kind) in [
            ("api_base", "http://127.0.0.1:18080/v1", EndpointKind::Api),
            ("api_base", "http://localhost:18080", EndpointKind::Api),
            ("api_base", "HTTP://LOCALHOST:18080", EndpointKind::Api),
            ("api_base", "http://[::1]:18080", EndpointKind::Api),
            ("gateway_url", "ws://127.0.0.1:18081", EndpointKind::Gateway),
            ("gateway_url", "ws://localhost:18081", EndpointKind::Gateway),
            ("gateway_url", "WS://LOCALHOST:18081", EndpointKind::Gateway),
            (
                "gateway_url",
                "ws://[::1]:18081/websocket",
                EndpointKind::Gateway,
            ),
        ] {
            validate_endpoint(field, value, kind).expect("loopback endpoint");
        }
        assert!(
            validate_endpoint("api_base", "https://127.0.0.1:18080", EndpointKind::Api).is_err()
        );
        assert!(
            validate_endpoint(
                "gateway_url",
                "wss://localhost:18081",
                EndpointKind::Gateway
            )
            .is_err()
        );
    }

    #[test]
    fn remote_and_malformed_endpoints_are_rejected() {
        for value in [
            "http://api.bot.qq.com",
            "https://example.com",
            "https://api.bot.qq.com.evil.example",
            "https://api.bot.qq.com:443",
            "https://api.bot.qq.com/?query=must-be-rejected",
            "https://api.bot.qq.com/#do-not-echo-this",
            "https://user@api.bot.qq.com",
            "https://api.bot.qq.com@evil.example",
            "https://api.bot.qq.com\\@evil.example",
            "https://[::1]:18080",
            "https://api.bot.qq.com:0",
            "https://api.bot.qq.com:99999",
            "https://api.bot.qq.com:not-a-port",
        ] {
            assert!(
                validate_endpoint("api_base", value, EndpointKind::Api).is_err(),
                "must reject endpoint {value}"
            );
            let err = validate_endpoint("api_base", value, EndpointKind::Api)
                .expect_err("must reject endpoint");
            let rendered = format!("{err:#}");
            assert!(
                !rendered.contains(value),
                "error leaked endpoint: {rendered}"
            );
            assert!(!rendered.contains("do-not-echo-this"));
        }
        for value in ["https://127.0.0.1:18081", "wss://127.0.0.1:18081"] {
            assert!(
                validate_endpoint("gateway_url", value, EndpointKind::Gateway).is_err(),
                "must reject {value}"
            );
        }
    }
}
