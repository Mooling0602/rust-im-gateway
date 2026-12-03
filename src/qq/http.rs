//! QQ HTTP：访问凭证、主动/被动文本、扫码绑定协议。

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use serde::{Deserialize, Deserializer, Serialize};
use zeroize::Zeroize;
use zeroize::Zeroizing;

use crate::{
    channel::{ChannelError, ChannelErrorKind, SendOutcome},
    config::QqOptions,
};

use super::{
    rate::RateLimiter,
    targets::{Target, encode_target_segment, parse_target},
};

const TOKEN_PATH: &str = "/app/getAppAccessToken";
const TOKEN_REFRESH_SKEW: Duration = Duration::from_secs(60);
const DEFAULT_RETRY_AFTER: Duration = Duration::from_secs(5);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60);
const MAX_BIND_SECRET_BYTES: usize = 8 * 1024;
pub(super) const BIND_CREATE_URL: &str = "https://q.qq.com/lite/create_bind_task";
pub(super) const BIND_POLL_URL: &str = "https://q.qq.com/lite/poll_bind_result";

/// 已脱敏的 QQ 协议错误；detail 只能是固定文案。
#[derive(Clone, Debug)]
pub struct QqError {
    pub kind: ChannelErrorKind,
    pub retry_after: Option<Duration>,
    detail: Option<&'static str>,
}

impl QqError {
    pub fn bare(kind: ChannelErrorKind) -> Self {
        Self {
            kind,
            retry_after: None,
            detail: None,
        }
    }

    pub fn new(kind: ChannelErrorKind, detail: &'static str) -> Self {
        Self {
            kind,
            retry_after: None,
            detail: Some(detail),
        }
    }

    pub fn rate_limited(retry_after: Option<Duration>) -> Self {
        Self {
            kind: ChannelErrorKind::RateLimited,
            retry_after,
            detail: Some("qq rate limit"),
        }
    }

    pub fn into_outcome(self) -> SendOutcome {
        match self.kind {
            ChannelErrorKind::RateLimited => SendOutcome::Retryable {
                error: ChannelError::new(self.kind, self.to_string()),
                retry_after: self.retry_after,
            },
            ChannelErrorKind::Timeout
            | ChannelErrorKind::Unavailable
            | ChannelErrorKind::Internal => SendOutcome::Retryable {
                error: ChannelError::new(self.kind, self.to_string()),
                retry_after: self.retry_after,
            },
            ChannelErrorKind::Unknown => {
                SendOutcome::Unknown(ChannelError::new(self.kind, self.to_string()))
            }
            _ => SendOutcome::Rejected(ChannelError::new(self.kind, self.to_string())),
        }
    }
}

impl std::fmt::Display for QqError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.detail.unwrap_or(self.kind.as_str()))
    }
}

impl std::error::Error for QqError {}

struct TokenEntry {
    token: Zeroizing<String>,
    expires_at: std::time::Instant,
}

/// token 与发布时的缓存代次；值相同的刷新也不能被迟到旧 401 失效。
struct AccessToken {
    value: Zeroizing<String>,
    epoch: u64,
}

struct TokenState {
    current: Option<TokenEntry>,
    epoch: u64,
}

/// 一个 adapter 代次的 HTTP 客户端与 token 缓存。
pub struct QqHttpClient {
    options: QqOptions,
    app_id: Zeroizing<String>,
    app_secret: Zeroizing<String>,
    client: reqwest::Client,
    request_timeout: Option<Duration>,
    token: tokio::sync::RwLock<TokenState>,
    refresh: tokio::sync::Mutex<()>,
    limiter: Arc<RateLimiter>,
}

impl QqHttpClient {
    pub fn new(
        options: &QqOptions,
        app_secret: Zeroizing<String>,
        client: Option<reqwest::Client>,
    ) -> anyhow::Result<Self> {
        Self::with_limiter(options, app_secret, client, None)
    }

    /// 注入跨代次共享限流器；未提供时使用独立参考实现。
    pub(crate) fn with_limiter(
        options: &QqOptions,
        app_secret: Zeroizing<String>,
        client: Option<reqwest::Client>,
        limiter: Option<Arc<RateLimiter>>,
    ) -> anyhow::Result<Self> {
        let request_timeout = Duration::from_millis(options.request_timeout_ms);
        let injected = client.is_some();
        let client = match client {
            Some(client) => client,
            None => reqwest::Client::builder()
                .no_proxy()
                .https_only(false)
                .redirect(reqwest::redirect::Policy::none())
                .timeout(request_timeout)
                .connect_timeout(request_timeout)
                .pool_idle_timeout(Duration::from_millis(options.pool_idle_timeout_ms))
                .pool_max_idle_per_host(options.pool_max_idle_per_host)
                .build()?,
        };
        Ok(Self {
            options: options.clone(),
            app_id: Zeroizing::new(options.app_id.clone().unwrap_or_default()),
            app_secret,
            client,
            request_timeout: (!injected).then_some(request_timeout),
            token: tokio::sync::RwLock::new(TokenState {
                current: None,
                epoch: 0,
            }),
            refresh: tokio::sync::Mutex::new(()),
            limiter: limiter.unwrap_or_else(|| Arc::new(RateLimiter::default())),
        })
    }

    /// 返回当前 access token；必要时执行代次内 single-flight 刷新。
    pub async fn access_token(&self) -> Result<Zeroizing<String>, QqError> {
        Ok(self.access_token_entry().await?.value)
    }

    /// 401 只让对应旧 token 失效；迟到的旧 401 不能清掉新 token。
    async fn invalidate_token(&self, old_token: &AccessToken) {
        let mut state = self.token.write().await;
        if state.current.as_ref().is_some_and(|entry| {
            entry.token.as_str() == old_token.value.as_str() && state.epoch == old_token.epoch
        }) {
            state.current = None;
            state.epoch = state.epoch.saturating_add(1);
        }
    }

    async fn access_token_entry(&self) -> Result<AccessToken, QqError> {
        if let Some(token) = self.cached_token(None).await {
            return Ok(token);
        }
        let _refresh = self.refresh.lock().await;
        if let Some(token) = self.cached_token(None).await {
            return Ok(token);
        }
        let epoch = self.token.read().await.epoch;
        let token = self.request_token().await?;
        let mut state = self.token.write().await;
        if state.epoch != epoch {
            return Err(QqError::bare(ChannelErrorKind::Authentication));
        }
        state.current = Some(TokenEntry {
            token: token.value.clone(),
            expires_at: token_expiry(token.ttl_secs),
        });
        // 每次成功发布都推进代次，即使平台返回同值 token，旧请求也不能失效新缓存。
        state.epoch = state.epoch.saturating_add(1);
        Ok(AccessToken {
            value: token.value,
            epoch: state.epoch,
        })
    }

    async fn cached_token(&self, expected_epoch: Option<u64>) -> Option<AccessToken> {
        let state = self.token.read().await;
        if expected_epoch.is_some_and(|epoch| epoch != state.epoch) {
            return None;
        }
        let entry = state.current.as_ref()?;
        (std::time::Instant::now() + TOKEN_REFRESH_SKEW < entry.expires_at).then(|| AccessToken {
            value: entry.token.clone(),
            epoch: state.epoch,
        })
    }

    async fn request_token(&self) -> Result<TokenResponse, QqError> {
        let mut body = Zeroizing::new(Vec::with_capacity(256));
        serde_json::to_writer(
            &mut body as &mut Vec<u8>,
            &TokenRequest {
                app_id: self.app_id.as_str(),
                client_secret: self.app_secret.as_str(),
            },
        )
        .map_err(|_| QqError::bare(ChannelErrorKind::Internal))?;
        body.shrink_to_fit();
        let response = self
            .client
            .post(format!(
                "{}{TOKEN_PATH}",
                self.options.api_base().trim_end_matches('/')
            ))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(bytes::Bytes::from_owner(body))
            .send()
            .await
            .map_err(map_token_transport)?;
        let status = response.status();
        let bytes = read_limited(response, self.options.response_limit_bytes)
            .await
            .map_err(|error| {
                if error.kind == ChannelErrorKind::Internal {
                    error
                } else {
                    QqError::bare(ChannelErrorKind::Unknown)
                }
            })?;
        if !status.is_success() {
            return Err(if status.as_u16() == 429 {
                QqError::rate_limited(Some(DEFAULT_RETRY_AFTER))
            } else if matches!(status.as_u16(), 401 | 403) {
                QqError::bare(ChannelErrorKind::Authentication)
            } else if status.as_u16() == 400 {
                QqError::bare(ChannelErrorKind::Internal)
            } else {
                QqError::bare(ChannelErrorKind::Unavailable)
            });
        }
        let parsed: TokenBody = serde_json::from_slice(&bytes)
            .map_err(|_| QqError::bare(ChannelErrorKind::Internal))?;
        let code = parse_code(parsed.code.as_ref())
            .ok_or_else(|| QqError::bare(ChannelErrorKind::Internal))?;
        if code != 0 {
            return Err(map_token_code(code));
        }
        let value = parsed
            .access_token
            .map(|value| value.0)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| QqError::bare(ChannelErrorKind::Internal))?;
        let ttl = parsed
            .expires_in
            .ok_or_else(|| QqError::bare(ChannelErrorKind::Internal))?
            .0;
        if !(1..=86_400).contains(&ttl) {
            return Err(QqError::bare(ChannelErrorKind::Internal));
        }
        Ok(TokenResponse {
            value,
            ttl_secs: ttl,
        })
    }

    /// 主动文本；401 最多刷新并重试一次，写后失败绝不自动重发。
    pub async fn send_text(&self, target: &str, content: &str) -> Result<SendOutcome, QqError> {
        let target = parse_target(target)?;
        if let Some(delay) = self.limiter.delay(&target) {
            return Err(QqError::retryable(delay));
        }
        let token = self.access_token_entry().await?;
        self.limiter.try_acquire(&target)?;
        let first = self
            .send_with_token(&target, content, token.value.clone(), None)
            .await?;
        if matches!(first, SendDisposition::Unauthorized) {
            self.invalidate_token(&token).await;
            let refreshed = self.access_token().await?;
            let second = self
                .send_with_token(&target, content, refreshed, None)
                .await?;
            if matches!(second, SendDisposition::Unauthorized) {
                return Err(QqError::new(
                    ChannelErrorKind::Authentication,
                    "qq authorization was rejected after token refresh",
                ));
            }
            return Ok(second.into_outcome());
        }
        Ok(first.into_outcome())
    }

    /// 被动回复复用同一限流；msg_id/msg_seq 由协议固定，失败不改发主动消息。
    pub async fn send_passive(
        &self,
        target: &Target,
        message_id: &str,
        content: &str,
    ) -> Result<SendOutcome, QqError> {
        if let Some(delay) = self.limiter.delay(target) {
            return Err(QqError::retryable(delay));
        }
        let token = self.access_token_entry().await?;
        self.limiter.try_acquire(target)?;
        let first = self
            .send_with_token(target, content, token.value.clone(), Some((message_id, 1)))
            .await?;
        if matches!(first, SendDisposition::Unauthorized) {
            self.invalidate_token(&token).await;
            let refreshed = self.access_token().await?;
            let second = self
                .send_with_token(target, content, refreshed, Some((message_id, 1)))
                .await?;
            if matches!(second, SendDisposition::Unauthorized) {
                return Err(QqError::new(
                    ChannelErrorKind::Authentication,
                    "qq passive authorization was rejected after token refresh",
                ));
            }
            return Ok(second.into_outcome());
        }
        Ok(first.into_outcome())
    }

    async fn send_with_token(
        &self,
        target: &Target,
        content: &str,
        token: Zeroizing<String>,
        passive: Option<(&str, i64)>,
    ) -> Result<SendDisposition, QqError> {
        let segment = encode_target_segment(target.openid())?;
        let path = if target.is_group() {
            format!("/v2/groups/{segment}/messages")
        } else {
            format!("/v2/users/{segment}/messages")
        };
        let mut body = serde_json::json!({ "msg_type": 0, "content": content });
        if let Some((msg_id, msg_seq)) = passive {
            body["msg_id"] = serde_json::Value::String(msg_id.to_owned());
            body["msg_seq"] = serde_json::json!(msg_seq);
        }
        let authorization = Zeroizing::new(format!("QQBot {}", token.as_str()));
        let mut request = self
            .client
            .post(format!(
                "{}{path}",
                self.options.api_base().trim_end_matches('/')
            ))
            .header(reqwest::header::AUTHORIZATION, authorization.as_str())
            .json(&body);
        if let Some(timeout) = self.request_timeout {
            request = request.timeout(timeout);
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                return Ok(SendDisposition::Outcome(
                    map_message_transport(error).into_outcome(),
                ));
            }
        };
        let status = response.status();
        let trace_id = trace_id(&response);
        let retry_after = parse_retry_after(&response);
        let bytes = read_limited(response, self.options.response_limit_bytes).await?;
        if status.as_u16() == 401 {
            return Ok(SendDisposition::Unauthorized);
        }
        if status.as_u16() == 429 {
            return Ok(SendDisposition::Outcome(
                QqError::rate_limited(retry_after.or(Some(DEFAULT_RETRY_AFTER))).into_outcome(),
            ));
        }
        if !status.is_success() {
            let kind = if status.is_client_error() {
                ChannelErrorKind::Rejected
            } else {
                ChannelErrorKind::Unknown
            };
            return Ok(SendDisposition::Outcome(QqError::bare(kind).into_outcome()));
        }
        let parsed: MessageBody =
            serde_json::from_slice(&bytes).map_err(|_| QqError::bare(ChannelErrorKind::Unknown))?;
        if let Some(code) = parsed.err_code {
            let code =
                parse_code(Some(&code)).ok_or_else(|| QqError::bare(ChannelErrorKind::Unknown))?;
            if code != 0 {
                return Ok(SendDisposition::Outcome(
                    map_message_code(code, retry_after).into_outcome(),
                ));
            }
        }
        let id = parsed
            .id
            .filter(|id| !id.is_empty())
            .ok_or_else(|| QqError::bare(ChannelErrorKind::Unknown))?;
        let trace_id = parsed
            .trace_id
            .filter(|value| !value.is_empty() && value.len() <= 256)
            .or(trace_id);
        Ok(SendDisposition::Outcome(SendOutcome::Accepted {
            upstream_message_id: Some(id),
            trace_id,
        }))
    }

    pub fn limiter(&self) -> &RateLimiter {
        &self.limiter
    }

    /// 获取通用 Gateway 接入点，并检查平台返回的连接与并发额度。
    /// 401 与普通 API 一样只使旧 token 失效并刷新重试一次。
    pub async fn gateway(&self) -> Result<GatewayInfo, QqError> {
        let token = self.access_token_entry().await?;
        let first = self.gateway_with_token(token.value.clone()).await?;
        if !matches!(first, GatewayResponse::Unauthorized) {
            return first.into_info();
        }
        self.invalidate_token(&token).await;
        let refreshed = self.access_token().await?;
        match self.gateway_with_token(refreshed).await? {
            GatewayResponse::Unauthorized => Err(QqError::new(
                ChannelErrorKind::Authentication,
                "qq gateway authorization was rejected after token refresh",
            )),
            response => response.into_info(),
        }
    }

    async fn gateway_with_token(
        &self,
        token: Zeroizing<String>,
    ) -> Result<GatewayResponse, QqError> {
        let authorization = Zeroizing::new(format!("QQBot {}", token.as_str()));
        let discovery_base = gateway_discovery_base(&self.options.gateway_url());
        let response = self
            .client
            .get(format!(
                "{discovery_base}{}",
                crate::config::qq::QQ_GATEWAY_BOT_PATH
            ))
            .header(reqwest::header::AUTHORIZATION, authorization.as_str())
            .send()
            .await
            .map_err(map_token_transport)?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            return Ok(GatewayResponse::Unauthorized);
        }
        if response.status() != reqwest::StatusCode::OK {
            return Err(QqError::bare(ChannelErrorKind::Unavailable));
        }
        let bytes = read_limited(response, self.options.response_limit_bytes)
            .await
            .map_err(|_| QqError::bare(ChannelErrorKind::Internal))?;
        let info: GatewayInfo = serde_json::from_slice(&bytes)
            .map_err(|_| QqError::bare(ChannelErrorKind::Internal))?;
        info.validate(&self.options)?;
        Ok(GatewayResponse::Ready(info))
    }
}

enum GatewayResponse {
    Ready(GatewayInfo),
    Unauthorized,
}

impl GatewayResponse {
    fn into_info(self) -> Result<GatewayInfo, QqError> {
        match self {
            Self::Ready(info) => Ok(info),
            Self::Unauthorized => Err(QqError::new(
                ChannelErrorKind::Authentication,
                "qq gateway authorization was rejected after token refresh",
            )),
        }
    }
}

fn gateway_discovery_base(gateway_url: &str) -> String {
    let Some((scheme, rest)) = gateway_url.split_once("://") else {
        return gateway_url.to_owned();
    };
    if scheme.eq_ignore_ascii_case("wss") {
        format!("https://{rest}")
    } else if scheme.eq_ignore_ascii_case("ws") {
        format!("http://{rest}")
    } else {
        gateway_url.to_owned()
    }
}

/// `/gateway/bot` 的非秘密返回；URL 不得包含查询参数或用户信息。
#[derive(Debug, Clone, Deserialize)]
pub struct GatewayInfo {
    pub url: String,
    pub session_start_limit: SessionStartLimit,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionStartLimit {
    pub remaining: u64,
    pub reset_after: u64,
    pub max_concurrency: u64,
}

impl GatewayInfo {
    fn validate(&self, options: &QqOptions) -> Result<(), QqError> {
        if self.session_start_limit.max_concurrency == 0 {
            return Err(QqError::bare(ChannelErrorKind::Authentication));
        }
        let mut validator = options.clone();
        validator.gateway_url = Some(self.url.clone());
        validator
            .validate()
            .map_err(|_| QqError::bare(ChannelErrorKind::Authentication))?;
        if self.url.contains(['?', '#', '@']) || self.url.len() > 2048 {
            return Err(QqError::bare(ChannelErrorKind::Authentication));
        }
        Ok(())
    }
}

enum SendDisposition {
    Unauthorized,
    Outcome(SendOutcome),
}

impl SendDisposition {
    fn into_outcome(self) -> SendOutcome {
        match self {
            Self::Unauthorized => {
                SendOutcome::Rejected(ChannelError::bare(ChannelErrorKind::Authentication))
            }
            Self::Outcome(outcome) => outcome,
        }
    }
}

struct TokenResponse {
    value: Zeroizing<String>,
    ttl_secs: u64,
}

impl Clone for TokenResponse {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
            ttl_secs: self.ttl_secs,
        }
    }
}

fn token_expiry(ttl_secs: u64) -> std::time::Instant {
    std::time::Instant::now() + Duration::from_secs(ttl_secs)
}

#[derive(Deserialize)]
struct TokenBody {
    code: Option<serde_json::Value>,
    access_token: Option<SecretJsonString>,
    expires_in: Option<ExpiresIn>,
}

/// JSON 秘密反序列化后立即进入零化容器，不保留第二份普通 String。
struct SecretJsonString(Zeroizing<String>);

impl<'de> Deserialize<'de> for SecretJsonString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(|value| Self(Zeroizing::new(value)))
    }
}

#[derive(Serialize)]
struct TokenRequest<'a> {
    #[serde(rename = "appId")]
    app_id: &'a str,
    #[serde(rename = "clientSecret")]
    client_secret: &'a str,
}

#[derive(Clone, Copy)]
struct ExpiresIn(u64);

impl<'de> Deserialize<'de> for ExpiresIn {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Value {
            Number(i64),
            String(String),
        }
        let value = Value::deserialize(deserializer)?;
        let parsed = match value {
            Value::Number(number) => Some(number),
            Value::String(text) => text.parse::<i64>().ok(),
        };
        parsed
            .and_then(|number| u64::try_from(number).ok())
            .filter(|number| (1..=86_400).contains(number))
            .map(Self)
            .ok_or_else(|| serde::de::Error::custom("invalid expires_in"))
    }
}

#[derive(Deserialize)]
struct MessageBody {
    err_code: Option<serde_json::Value>,
    id: Option<String>,
    trace_id: Option<String>,
}

fn parse_code(value: Option<&serde_json::Value>) -> Option<i64> {
    match value? {
        serde_json::Value::Number(number) => number.as_i64(),
        serde_json::Value::String(text) => text.parse().ok(),
        _ => None,
    }
}

fn map_token_code(code: i64) -> QqError {
    match code {
        100_001 => QqError::rate_limited(Some(DEFAULT_RETRY_AFTER)),
        100_007 | 100_016 | 10_004 => QqError::new(
            ChannelErrorKind::Authentication,
            "qq token credentials rejected",
        ),
        _ => QqError::bare(ChannelErrorKind::Internal),
    }
}

fn map_message_code(code: i64, retry_after: Option<Duration>) -> QqError {
    match code {
        // 平台明确限流；被动回复时间/次数耗尽属于终态，不能降级成主动消息。
        100_001 | 22009 | 400_34100 => {
            QqError::rate_limited(retry_after.or(Some(DEFAULT_RETRY_AFTER)))
        }
        // 目标、参数、内容、权限、去重与额度耗尽：重试不会改变结果。
        11_253 | 22_006 | 304_004 | 304_036 | 304_061 | 304_064 | 304_103 | 340_069 | 400_34005
        | 400_34006 | 400_34024 | 400_34025 | 400_34026 | 400_34027 | 400_34105 | 400_34122
        | 400_34127 | 400_34128 | 400_54002 | 400_54003 | 400_54004 | 400_54005 | 400_54007
        | 400_54010 | 400_54013 | 400_54018 => {
            QqError::new(ChannelErrorKind::Rejected, "qq message was rejected")
        }
        _ => QqError::bare(ChannelErrorKind::Unknown),
    }
}

fn map_token_transport(error: reqwest::Error) -> QqError {
    if error.is_timeout() {
        QqError::bare(ChannelErrorKind::Timeout)
    } else {
        QqError::bare(ChannelErrorKind::Unavailable)
    }
}

fn map_message_transport(error: reqwest::Error) -> QqError {
    if error.is_connect() {
        QqError::bare(ChannelErrorKind::Unavailable)
    } else {
        // 非 connect 错误可能发生在请求写入后；只能按结果未知处理，绝不自动重发。
        QqError::bare(ChannelErrorKind::Unknown)
    }
}

async fn read_limited(
    response: reqwest::Response,
    limit: usize,
) -> Result<Zeroizing<Vec<u8>>, QqError> {
    let mut response = response;
    let mut bytes = Zeroizing::new(Vec::with_capacity(limit.min(1024)));
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| QqError::bare(ChannelErrorKind::Unknown))?
    {
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(QqError::bare(ChannelErrorKind::Unknown));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn trace_id(response: &reqwest::Response) -> Option<String> {
    response
        .headers()
        .get("trace_id")
        .or_else(|| response.headers().get("X-Tps-trace-ID"))
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty() && value.len() <= 256)
        .map(str::to_owned)
}

fn parse_retry_after(response: &reqwest::Response) -> Option<Duration> {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(|seconds| Duration::from_secs(seconds.min(MAX_RETRY_AFTER.as_secs())))
}

/// 已提交的扫码秘密；禁止派生 Debug/Clone/Serialize。
pub struct BoundCredentials {
    pub app_id: String,
    pub app_secret: Zeroizing<String>,
}

/// 扫码轮询结果。
pub enum BindPoll {
    Pending,
    Expired,
    Complete(BoundCredentials),
}

/// 一个扫码任务；AES key 只在服务端内存中存在。
pub struct BindTask {
    task_id: String,
    key: Zeroizing<Vec<u8>>,
    client: reqwest::Client,
    poll_url: String,
    completed: AtomicBool,
}

impl BindTask {
    pub fn task_id(&self) -> &str {
        &self.task_id
    }

    pub fn qr_url(&self, source: &str) -> String {
        let task = percent_encode_component(&self.task_id);
        let source = percent_encode_component(source);
        format!("https://q.qq.com/qqbot/openclaw/connect.html?task_id={task}&source={source}&_wv=2")
    }

    pub async fn poll(&self) -> Result<BindPoll, QqError> {
        let response = self
            .client
            .post(&self.poll_url)
            .json(&serde_json::json!({ "task_id": self.task_id }))
            .send()
            .await
            .map_err(map_token_transport)?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(QqError::bare(ChannelErrorKind::Unavailable));
        }
        let bytes = read_limited(response, MAX_BIND_SECRET_BYTES).await?;
        let parsed: BindPollBody = serde_json::from_slice(&bytes)
            .map_err(|_| QqError::bare(ChannelErrorKind::Internal))?;
        if parsed.retcode != 0 {
            return Err(QqError::bare(ChannelErrorKind::Authentication));
        }
        match parsed.data.status {
            0 | 1 => Ok(BindPoll::Pending),
            3 => Ok(BindPoll::Expired),
            2 => {
                if self.completed.swap(true, Ordering::SeqCst) {
                    return Err(QqError::new(
                        ChannelErrorKind::Authentication,
                        "QR bind task was already consumed",
                    ));
                }
                let app_id = parsed
                    .data
                    .bot_appid
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| QqError::bare(ChannelErrorKind::Internal))?;
                let encrypted = parsed
                    .data
                    .bot_encrypt_secret
                    .ok_or_else(|| QqError::bare(ChannelErrorKind::Internal))?;
                let secret = decrypt_bind_secret(&self.key, &encrypted)?;
                Ok(BindPoll::Complete(BoundCredentials {
                    app_id,
                    app_secret: secret,
                }))
            }
            _ => Err(QqError::bare(ChannelErrorKind::Internal)),
        }
    }
}

/// 创建官方扫码任务；每个进程最多提交一次。
pub async fn create_bind_task(client: reqwest::Client) -> Result<BindTask, QqError> {
    create_bind_task_at(client, BIND_CREATE_URL, BIND_POLL_URL).await
}

/// 可注入 loopback 绑定端点的内部构造入口；生产调用只使用官方常量。
pub(super) async fn create_bind_task_at(
    client: reqwest::Client,
    create_url: &str,
    poll_url: &str,
) -> Result<BindTask, QqError> {
    let mut random = Zeroizing::new([0u8; 32]);
    getrandom::fill(random.as_mut_slice())
        .map_err(|_| QqError::bare(ChannelErrorKind::Internal))?;
    use base64::Engine as _;
    let key = Zeroizing::new(base64::engine::general_purpose::STANDARD.encode(random.as_slice()));
    // base64 只含安全字符；手工拼接并直接序列化到零化缓冲区，避免 json! 保留明文副本。
    let mut body = Zeroizing::new(Vec::with_capacity(key.len() + 16));
    body.extend_from_slice(b"{\"key\":\"");
    body.extend_from_slice(key.as_bytes());
    body.extend_from_slice(b"\"}");
    body.shrink_to_fit();
    let response = client
        .post(create_url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        // Bytes 持有零化 owner，网络缓冲与请求体生命周期结束后统一清零。
        .body(bytes::Bytes::from_owner(body))
        .send()
        .await
        .map_err(map_token_transport)?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(QqError::bare(ChannelErrorKind::Unavailable));
    }
    let bytes = read_limited(response, MAX_BIND_SECRET_BYTES).await?;
    let parsed: CreateBindBody =
        serde_json::from_slice(&bytes).map_err(|_| QqError::bare(ChannelErrorKind::Internal))?;
    if parsed.retcode != 0 {
        return Err(QqError::bare(ChannelErrorKind::Authentication));
    }
    let task_id = parsed
        .data
        .task_id
        .filter(|value| !value.is_empty())
        .ok_or_else(|| QqError::bare(ChannelErrorKind::Internal))?;
    Ok(BindTask {
        task_id,
        key: Zeroizing::new(random.to_vec()),
        client,
        poll_url: poll_url.to_owned(),
        completed: AtomicBool::new(false),
    })
}

#[derive(Deserialize)]
struct CreateBindBody {
    retcode: i64,
    data: CreateBindData,
}

#[derive(Deserialize)]
struct CreateBindData {
    task_id: Option<String>,
}

#[derive(Deserialize)]
struct BindPollBody {
    retcode: i64,
    data: BindPollData,
}

#[derive(Deserialize)]
struct BindPollData {
    status: i64,
    bot_appid: Option<String>,
    bot_encrypt_secret: Option<String>,
}

fn decrypt_bind_secret(key: &[u8], encoded: &str) -> Result<Zeroizing<String>, QqError> {
    use aes_gcm::{
        Aes256Gcm, KeyInit,
        aead::{Aead, Payload},
    };
    use base64::Engine as _;
    if encoded.len() > MAX_BIND_SECRET_BYTES * 2 {
        return Err(QqError::bare(ChannelErrorKind::Internal));
    }
    let bytes = Zeroizing::new(
        base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|_| QqError::bare(ChannelErrorKind::Internal))?,
    );
    if bytes.len() < 12 + 16 || bytes.len() > MAX_BIND_SECRET_BYTES {
        return Err(QqError::bare(ChannelErrorKind::Internal));
    }
    let cipher =
        Aes256Gcm::new_from_slice(key).map_err(|_| QqError::bare(ChannelErrorKind::Internal))?;
    let mut plaintext = cipher
        .decrypt(
            (&bytes[..12]).into(),
            Payload {
                msg: &bytes[12..],
                aad: &[],
            },
        )
        .map_err(|_| QqError::bare(ChannelErrorKind::Internal))?;
    match String::from_utf8(std::mem::take(&mut plaintext)) {
        Ok(secret) => Ok(Zeroizing::new(secret)),
        Err(error) => {
            let mut invalid = error.into_bytes();
            invalid.zeroize();
            Err(QqError::bare(ChannelErrorKind::Internal))
        }
    }
}

fn percent_encode_component(value: &str) -> String {
    let mut out = String::new();
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gateway_discovery_maps_websocket_schemes_case_insensitively() {
        assert_eq!(
            gateway_discovery_base("wss://api.bot.qq.com"),
            "https://api.bot.qq.com"
        );
        assert_eq!(
            gateway_discovery_base("WSS://api.bot.qq.com"),
            "https://api.bot.qq.com"
        );
        assert_eq!(
            gateway_discovery_base("ws://127.0.0.1:8080"),
            "http://127.0.0.1:8080"
        );
        assert_eq!(
            gateway_discovery_base("WS://127.0.0.1:8080"),
            "http://127.0.0.1:8080"
        );
    }

    #[test]
    fn expires_in_accepts_only_bounded_integers() {
        for (value, valid) in [
            (serde_json::json!(7200), true),
            (serde_json::json!("7200"), true),
            (serde_json::json!(0), false),
            (serde_json::json!(-1), false),
            (serde_json::json!(86401), false),
            (serde_json::json!(1.5), false),
            (serde_json::json!("1.5"), false),
        ] {
            let body: Result<TokenBody, _> = serde_json::from_value(serde_json::json!({
                "code": 0, "access_token": "fake", "expires_in": value,
            }));
            assert_eq!(body.is_ok(), valid, "value {value}");
        }
    }
}
