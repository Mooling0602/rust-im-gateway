//! WebUI 认证：管理员密码校验、服务端会话、CSRF 令牌与 Cookie 处理。
//!
//! 会话原始 token 只出现在浏览器 Cookie 中；数据库仅保存 `SHA-256` 十六进制摘要，
//! 这样即使数据库泄露也无法直接复用会话。

use std::sync::OnceLock;

use axum::http::{HeaderMap, header};
use sqlx::Row;
use uuid::Uuid;

use crate::{
    bootstrap::sha256_hex,
    config::{self, WebUiConfig, verify_password},
    error::AppError,
    state::AppState,
    timeutil::now_ms,
};

use super::WebErrorExt;

/// 会话 Cookie 名称。
const SESSION_COOKIE: &str = "im_gateway_session";

/// 未配置管理员密码时的一次性密码；只在首次使用时生成并打印一次。
static ONE_TIME_PASSWORD: OnceLock<String> = OnceLock::new();

/// 已认证的管理员会话（不含原始 token）。
#[derive(Clone, Debug)]
pub struct Session {
    /// `admin_sessions.id`。
    pub id: String,
    /// 管理员用户名。
    pub admin_user: String,
    /// 表单 CSRF 令牌。
    pub csrf_token: String,
}

/// 校验管理员用户名与密码。
///
/// 优先级：Argon2 哈希 → 开发用明文配置 → 进程内一次性随机密码。
pub fn verify_admin_password(webui: &WebUiConfig, user: &str, password: &str) -> bool {
    if !ct_eq(user.as_bytes(), webui.admin_user.as_bytes()) {
        return false;
    }
    if let Some(hash) = &webui.admin_password_hash {
        return verify_password(hash, password);
    }
    if let Some(plain) = &webui.admin_password {
        return ct_eq(plain.as_bytes(), password.as_bytes());
    }
    ct_eq(one_time_password().as_bytes(), password.as_bytes())
}

/// 返回未配置密码时的一次性密码，首次调用时生成并通过 `tracing::warn!` 输出。
pub fn one_time_password() -> &'static str {
    ONE_TIME_PASSWORD.get_or_init(|| {
        let password = match config::random_bytes::<18>() {
            Ok(bytes) => hex_encode(&bytes),
            Err(err) => {
                // getrandom 极少失败；退化为 UUID，保证仍然能登录。
                tracing::error!(%err, "webui: failed to generate one-time password");
                Uuid::now_v7().simple().to_string()
            }
        };
        tracing::warn!(
            password = %password,
            "webui has no admin password configured; use this one-time password to sign in"
        );
        password
    })
}

/// 会话有效期（秒）；限制在 1 分钟到 30 天之间，避免配置异常导致 Cookie 失效或长期有效。
pub fn session_ttl_secs(state: &AppState) -> i64 {
    state
        .config
        .webui
        .session_ttl_secs
        .clamp(60, 30 * 24 * 60 * 60)
}

/// 创建会话，写入 `admin_sessions`，返回（原始 token、会话）。
pub async fn create_session(
    state: &AppState,
    admin_user: &str,
) -> Result<(String, Session), AppError> {
    let raw_token = hex_encode(&config::random_bytes::<32>()?);
    let csrf_token = hex_encode(&config::random_bytes::<32>()?);
    let id = Uuid::now_v7().to_string();
    let now = now_ms();
    let expires_at = now.saturating_add(session_ttl_secs(state).saturating_mul(1000));

    // 顺手清理过期会话，避免表无限增长。
    sqlx::query("DELETE FROM admin_sessions WHERE expires_at <= ?")
        .bind(now)
        .execute(&state.pool)
        .await
        .web()?;
    sqlx::query(
        "INSERT INTO admin_sessions (id, token_hash, admin_user, csrf_token, created_at, expires_at)
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(&id)
    .bind(sha256_hex(&raw_token))
    .bind(admin_user)
    .bind(&csrf_token)
    .bind(now)
    .bind(expires_at)
    .execute(&state.pool)
    .await
    .web()?;

    Ok((
        raw_token,
        Session {
            id,
            admin_user: admin_user.to_owned(),
            csrf_token,
        },
    ))
}

/// 查当前请求对应的会话；Cookie 缺失、无效或已过期时返回 `None`。
pub async fn current_session(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Option<Session>, AppError> {
    let Some(raw_token) = cookie_value(headers, SESSION_COOKIE) else {
        return Ok(None);
    };
    let row = sqlx::query(
        "SELECT id, admin_user, csrf_token, expires_at FROM admin_sessions WHERE token_hash = ?",
    )
    .bind(sha256_hex(&raw_token))
    .fetch_optional(&state.pool)
    .await
    .web()?;
    let Some(row) = row else {
        return Ok(None);
    };

    let id: String = row.get("id");
    let expires_at: i64 = row.get("expires_at");
    if expires_at <= now_ms() {
        destroy_session(state, &id).await?;
        return Ok(None);
    }
    Ok(Some(Session {
        id,
        admin_user: row.get("admin_user"),
        csrf_token: row.get("csrf_token"),
    }))
}

/// 删除会话（退出登录）。
pub async fn destroy_session(state: &AppState, session_id: &str) -> Result<(), AppError> {
    sqlx::query("DELETE FROM admin_sessions WHERE id = ?")
        .bind(session_id)
        .execute(&state.pool)
        .await
        .web()?;
    Ok(())
}

/// 常量时间比较表单 CSRF 令牌，避免时序侧信道。
pub fn verify_csrf(session: &Session, submitted: &str) -> bool {
    ct_eq(session.csrf_token.as_bytes(), submitted.trim().as_bytes())
}

/// 生成登录成功后的 `Set-Cookie` 值。
pub fn session_cookie(webui: &WebUiConfig, raw_token: &str, ttl_secs: i64) -> String {
    let mut cookie =
        format!("{SESSION_COOKIE}={raw_token}; HttpOnly; SameSite=Lax; Path=/; Max-Age={ttl_secs}");
    if webui.secure_cookies {
        cookie.push_str("; Secure");
    }
    cookie
}

/// 生成退出登录时清空 Cookie 的 `Set-Cookie` 值。
pub fn clear_session_cookie(webui: &WebUiConfig) -> String {
    let mut cookie = format!(
        "{SESSION_COOKIE}=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0; Expires=Thu, 01 Jan 1970 00:00:00 GMT"
    );
    if webui.secure_cookies {
        cookie.push_str("; Secure");
    }
    cookie
}

/// 校验登录表单的 Origin 是否与 Host 同源；缺少 Origin 时放行（非浏览器客户端）。
///
/// Android WebView 提交表单时可能把 Origin 设为 `null`。仅当 Host 本身是
/// loopback 时接受这种请求；其他主机仍按同源校验拒绝，避免放开公网场景。
pub fn same_origin(headers: &HeaderMap) -> bool {
    let Some(origin) = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
    else {
        return true;
    };
    let Some(host) = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
    else {
        return true;
    };
    if origin.eq_ignore_ascii_case("null") {
        return host_is_loopback(host);
    }
    let authority = origin
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(origin)
        .split('/')
        .next()
        .unwrap_or_default();
    authority.eq_ignore_ascii_case(host)
}

/// 判断 Host 头是否是 loopback 地址，允许带端口。
fn host_is_loopback(host: &str) -> bool {
    let host = host.trim();
    let hostname = if let Some(rest) = host.strip_prefix('[') {
        let Some((addr, suffix)) = rest.split_once(']') else {
            return false;
        };
        if let Some(port) = suffix.strip_prefix(':') {
            if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
                return false;
            }
        } else if !suffix.is_empty() {
            return false;
        }
        format!("[{addr}]")
    } else if let Some((name, port)) = host.rsplit_once(':') {
        if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
            return false;
        }
        name.to_owned()
    } else {
        host.to_owned()
    };
    hostname == "127.0.0.1" || hostname.eq_ignore_ascii_case("localhost") || hostname == "[::1]"
}

/// 从 Cookie 请求头中读取指定名称的值。
fn cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let mut found = None;
    for value in headers.get_all(header::COOKIE) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        for pair in raw.split(';') {
            let Some((key, value)) = pair.trim().split_once('=') else {
                continue;
            };
            if key.trim() == name {
                let value = value.trim().trim_matches('"');
                if !value.is_empty() {
                    found = Some(value.to_owned());
                }
            }
        }
    }
    found
}

/// 把字节编码为小写十六进制。
fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// 常量时间比较，长度不同直接返回不相等。
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in a.iter().zip(b) {
        diff |= a ^ b;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn headers(origin: Option<&'static str>, host: &'static str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Some(origin) = origin {
            headers.insert(header::ORIGIN, HeaderValue::from_static(origin));
        }
        headers.insert(header::HOST, HeaderValue::from_static(host));
        headers
    }

    #[test]
    fn accepts_null_origin_from_loopback_webview() {
        for host in [
            "127.0.0.1:7081",
            "localhost:7081",
            "[::1]:7081",
            "127.0.0.1",
        ] {
            assert!(same_origin(&headers(Some("null"), host)), "{host}");
        }
    }

    #[test]
    fn rejects_null_origin_from_non_loopback_host() {
        for host in ["192.168.1.10:7081", "example.com", "127.0.0.1.example.com"] {
            assert!(!same_origin(&headers(Some("null"), host)), "{host}");
        }
    }

    #[test]
    fn rejects_null_origin_with_invalid_host_port() {
        assert!(!same_origin(&headers(Some("null"), "127.0.0.1:abc")));
    }

    #[test]
    fn still_requires_origin_host_match() {
        assert!(same_origin(&headers(
            Some("http://127.0.0.1:7081"),
            "127.0.0.1:7081"
        )));
        assert!(!same_origin(&headers(
            Some("http://localhost:7081"),
            "127.0.0.1:7081"
        )));
    }

    #[test]
    fn missing_origin_is_allowed() {
        assert!(same_origin(&headers(None, "127.0.0.1:7081")));
    }
}
