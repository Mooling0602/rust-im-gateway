use std::fmt;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Deserializer};
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

use crate::{
    config::{Config, valid_account, valid_platform},
    state::RouteKey,
};

use super::validate_optional_fields;

pub(crate) const MAX_SECRET_BYTES: usize = 32 * 1024;

/// 秘密的零化容器；禁止 Debug/Serialize/Clone，避免日志或 API 意外复制秘密。
pub struct SecretString(Zeroizing<String>);

impl SecretString {
    /// 从调用方拥有的字符串创建秘密容器。
    pub fn new(value: String) -> Self {
        Self(Zeroizing::new(value))
    }

    /// 接管已有的零化容器，避免为构造记录复制一份非零化明文。
    pub(crate) fn from_zeroizing(value: Zeroizing<String>) -> Self {
        Self(value)
    }

    /// 只在必须交给上游协议的边界显式读取；返回的 `&str` 不得记录或缓存。
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for SecretString {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer).map(Self::new)
    }
}

impl Zeroize for SecretString {
    fn zeroize(&mut self) {
        self.0.zeroize();
    }
}

impl ZeroizeOnDrop for SecretString {}

/// 凭据来源；环境变量只是没有运行期记录时的初始来源。
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialSource {
    Static,
    Environment,
    WebUiManual,
    WebUiScan,
}

/// 一条非秘密元数据与可选秘密组成的运行期记录。
///
/// `revision` 是已经 durable commit 的版本号；`disabled` tombstone 不含秘密，
/// 且永久优先于静态配置与环境变量。
pub struct CredentialRecord {
    pub app_id: Option<String>,
    pub secret: Option<SecretString>,
    pub disabled: bool,
    pub revision: u64,
    pub source: CredentialSource,
    pub updated_at_ms: i64,
}

impl fmt::Debug for CredentialRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CredentialRecord")
            .field("app_id", &self.app_id.as_ref().map(|_| "<redacted>"))
            .field("secret", &super::secret_redacted(self))
            .field("disabled", &self.disabled)
            .field("revision", &self.revision)
            .field("source", &self.source)
            .field("updated_at_ms", &self.updated_at_ms)
            .finish()
    }
}

impl CredentialRecord {
    pub(crate) fn validate(&self) -> Result<()> {
        validate_optional_fields(
            self.app_id.as_deref(),
            self.secret.as_ref().map(|secret| secret.expose_secret()),
            self.disabled,
        )?;
        if self.revision == 0 {
            bail!("credential record revision must be greater than zero");
        }
        if self.updated_at_ms <= 0 {
            bail!("credential record updated_at_ms must be greater than zero");
        }
        Ok(())
    }
}

/// 校验精确路由键；平台与账号不修剪、不规范化。
pub fn validate_route_key(platform: &str, account: &str) -> Result<()> {
    if !valid_platform(platform) {
        bail!("credential record platform is invalid");
    }
    if !valid_account(account) {
        bail!("credential record account is invalid");
    }
    Ok(())
}

/// 从静态配置与 `app_secret_env` 构造初始记录；不读取任何运行期文件。
///
/// 调用方必须先尝试 [`super::CredentialStore::load`]。只有它返回 `Ok(None)`
/// 才能使用本函数，否则损坏或身份不符的运行期记录会被静默绕过。
/// 静态禁用路由不读取环境变量，避免为 tombstone 收集无用秘密。
pub fn load_config_record(config: &Config, route: &RouteKey) -> Result<Option<CredentialRecord>> {
    if route.platform != "qq" {
        return Ok(None);
    }
    let channel = match config
        .channels
        .iter()
        .find(|channel| channel.platform == route.platform && channel.account == route.account)
    {
        Some(channel) => channel,
        None => return Ok(None),
    };
    // typed validator 会拒绝 options 中的 app_secret/token 等秘密键。
    let options = channel
        .qq_options()
        .context("parse QQ credential options")?;
    let disabled = !channel.enabled;
    let secret = if disabled {
        None
    } else {
        match std::env::var(&options.app_secret_env) {
            Ok(value) if !value.is_empty() => Some(SecretString::new(value)),
            Ok(_) | Err(std::env::VarError::NotPresent) => None,
            Err(std::env::VarError::NotUnicode(_)) => bail!(
                "QQ AppSecret environment variable {} is not valid UTF-8",
                options.app_secret_env
            ),
        }
    };
    validate_optional_fields(
        options.app_id.as_deref(),
        secret.as_ref().map(|value| value.expose_secret()),
        disabled,
    )?;
    let source = if secret.is_some() {
        CredentialSource::Environment
    } else {
        CredentialSource::Static
    };
    Ok(Some(CredentialRecord {
        app_id: options.app_id,
        secret,
        disabled,
        revision: 0,
        source,
        updated_at_ms: 0,
    }))
}
