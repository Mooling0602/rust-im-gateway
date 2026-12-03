//! WebUI 页面与表单 handler。
//!
//! 直接查询 `state.pool`，不引入额外 store 抽象；所有时间列都以 Unix 毫秒存储，
//! 展示前统一用 [`crate::timeutil::format_ms`] 格式化。

use axum::{
    extract::{Form, Query, State, rejection::FormRejection},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Redirect, Response},
};
use serde::Deserialize;
use sqlx::Row;
use std::time::Instant;
use uuid::Uuid;

use crate::{
    error::AppError,
    state::{AppState, ChannelState},
    timeutil::{format_ms, now_ms},
};

use super::{
    WebErrorExt,
    auth::{self, Session},
    header_value, render, render_status,
    views::{
        ChannelRow, DashboardStats, DashboardTemplate, JobRow, JobsTemplate, LoginTemplate,
        PageContext, StateCount, state_badge,
    },
};

// ---------------------------------------------------------------------------
// 表单与查询参数
// ---------------------------------------------------------------------------

/// 登录表单。
#[derive(Debug, Deserialize)]
pub struct LoginForm {
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
}

/// 退出登录表单；只用于携带 CSRF 令牌。
#[derive(Debug, Deserialize)]
pub struct LogoutForm {
    #[serde(default)]
    pub csrf: Option<String>,
}

/// 登录页查询参数。
#[derive(Debug, Default, Deserialize)]
pub struct LoginQuery {
    #[serde(default)]
    pub logged_out: Option<String>,
}

// ---------------------------------------------------------------------------
// 页面 handler
// ---------------------------------------------------------------------------

/// GET /ui/login
pub async fn login_page(
    State(state): State<AppState>,
    headers: HeaderMap,
    query: Query<LoginQuery>,
) -> Result<Response, AppError> {
    if auth::current_session(&state, &headers).await?.is_some() {
        return Ok(redirect("/ui"));
    }
    ensure_one_time_password(&state);
    let flash = (query.logged_out.as_deref() == Some("1")).then(|| "已退出登录。".to_owned());
    let template = LoginTemplate {
        ctx: PageContext::new(&state, None, "login", "登录", flash, None),
        prefill_user: state.config.webui.admin_user.clone(),
    };
    render(&template)
}

/// POST /ui/login
pub async fn login_submit(
    State(state): State<AppState>,
    headers: HeaderMap,
    form: Result<Form<LoginForm>, FormRejection>,
) -> Result<Response, AppError> {
    if auth::current_session(&state, &headers).await?.is_some() {
        return Ok(redirect("/ui"));
    }
    if !auth::same_origin(&headers) {
        tracing::warn!(
            origin = ?headers.get(header::ORIGIN),
            host = ?headers.get(header::HOST),
            "webui login origin mismatch"
        );
        return Err(AppError::Forbidden);
    }

    let Ok(Form(form)) = form else {
        let template = login_template(
            &state,
            Some("表单格式无效，请重试。".to_owned()),
            state.config.webui.admin_user.clone(),
        );
        return render_status(StatusCode::BAD_REQUEST, &template);
    };
    let user = form.user.as_deref().unwrap_or_default().trim();
    let password = form.password.as_deref().unwrap_or_default();
    let now = Instant::now();
    if let Some(retry_after) = state.login_throttle.retry_after(now) {
        return Err(AppError::TooManyRequests {
            retry_after: retry_after.as_secs().max(1),
        });
    }

    if !auth::verify_admin_password(&state.config.webui, user, password) {
        let _ = state.login_throttle.record_failure(now);
        audit(
            &state,
            "anonymous",
            "webui.login_failed",
            Some(user),
            Some("invalid credentials".to_owned()),
        )
        .await;
        tracing::warn!(user = %user, "webui login rejected");
        let template = login_template(
            &state,
            Some("用户名或密码错误。".to_owned()),
            user.to_owned(),
        );
        return render_status(StatusCode::UNAUTHORIZED, &template);
    }

    state.login_throttle.record_success();
    let (raw_token, session) = auth::create_session(&state, &state.config.webui.admin_user).await?;
    audit(&state, &session.admin_user, "webui.login", None, None).await;
    let cookie = auth::session_cookie(
        &state.config.webui,
        &raw_token,
        auth::session_ttl_secs(&state),
    );
    redirect_with_cookie("/ui", &cookie)
}

/// POST /ui/logout
pub async fn logout(
    State(state): State<AppState>,
    headers: HeaderMap,
    form: Result<Form<LogoutForm>, FormRejection>,
) -> Result<Response, AppError> {
    let Some(session) = require_session(&state, &headers).await? else {
        let cookie = auth::clear_session_cookie(&state.config.webui);
        return redirect_with_cookie("/ui/login", &cookie);
    };
    let Ok(Form(form)) = form else {
        return Err(AppError::BadRequest("表单格式无效".to_owned()));
    };
    if !auth::verify_csrf(&session, form.csrf.as_deref().unwrap_or_default()) {
        return Err(AppError::Forbidden);
    }

    auth::destroy_session(&state, &session.id).await?;
    audit(&state, &session.admin_user, "webui.logout", None, None).await;
    let cookie = auth::clear_session_cookie(&state.config.webui);
    redirect_with_cookie("/ui/login?logged_out=1", &cookie)
}

/// GET /ui
pub async fn dashboard(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    let Some(session) = require_session(&state, &headers).await? else {
        return Ok(redirect_login());
    };

    let channels = fetch_channels(&state).await;
    let stats = fetch_dashboard_stats(&state, &channels).await?;
    let jobs = fetch_recent_jobs(&state, 10).await?;
    let has_channels = !channels.is_empty();
    let has_jobs = !jobs.is_empty();
    let template = DashboardTemplate {
        ctx: PageContext::new(&state, Some(&session), "dashboard", "仪表盘", None, None),
        stats,
        channels,
        has_channels,
        jobs,
        has_jobs,
    };
    render(&template)
}

/// GET /ui/jobs
pub async fn jobs_page(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    let Some(session) = require_session(&state, &headers).await? else {
        return Ok(redirect_login());
    };
    let jobs = fetch_recent_jobs(&state, 50).await?;
    let has_jobs = !jobs.is_empty();
    let template = JobsTemplate {
        ctx: PageContext::new(&state, Some(&session), "jobs", "出口任务", None, None),
        jobs,
        has_jobs,
    };
    render(&template)
}

// ---------------------------------------------------------------------------
// 共享辅助
// ---------------------------------------------------------------------------

/// 读取当前会话；无会话时由调用方重定向到登录页。
async fn require_session(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Option<Session>, AppError> {
    auth::current_session(state, headers).await
}

/// 未配置任何管理员密码时，确保一次性密码已生成并打印到日志。
fn ensure_one_time_password(state: &AppState) {
    if state.config.webui.admin_password_hash.is_none()
        && state.config.webui.admin_password.is_none()
    {
        let _ = auth::one_time_password();
    }
}

/// 构造登录页模板（用于成功渲染与失败回显）。
fn login_template(state: &AppState, error: Option<String>, prefill_user: String) -> LoginTemplate {
    LoginTemplate {
        ctx: PageContext::new(state, None, "login", "登录", None, error),
        prefill_user,
    }
}

fn redirect(path: &str) -> Response {
    Redirect::to(path).into_response()
}

fn redirect_login() -> Response {
    redirect("/ui/login")
}

/// 重定向并携带 `Set-Cookie`。
fn redirect_with_cookie(path: &str, cookie: &str) -> Result<Response, AppError> {
    let mut response = Redirect::to(path).into_response();
    response
        .headers_mut()
        .append(header::SET_COOKIE, header_value(cookie)?);
    Ok(response)
}

/// 写审计日志；失败只记录日志，不影响主流程。
pub(super) async fn audit(
    state: &AppState,
    actor: &str,
    action: &str,
    target: Option<&str>,
    detail: Option<String>,
) {
    let result = sqlx::query(
        "INSERT INTO audit_log (id, actor, action, target, detail, created_at) VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(Uuid::now_v7().to_string())
    .bind(actor)
    .bind(action)
    .bind(target)
    .bind(detail)
    .bind(now_ms())
    .execute(&state.pool)
    .await;
    if let Err(err) = result {
        tracing::warn!(%err, action, "failed to write audit log");
    }
}

// ---------------------------------------------------------------------------
// SQL 查询
// ---------------------------------------------------------------------------

async fn fetch_state_counts(
    state: &AppState,
    sql: &'static str,
) -> Result<Vec<StateCount>, AppError> {
    let rows = sqlx::query(sql).fetch_all(&state.pool).await.web()?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let state_value: String = row.get("state");
            StateCount {
                badge: state_badge(&state_value),
                state: state_value,
                count: row.get("count"),
            }
        })
        .collect())
}

async fn fetch_dashboard_stats(
    state: &AppState,
    channels: &[ChannelRow],
) -> Result<DashboardStats, AppError> {
    let job_states = fetch_state_counts(
        state,
        "SELECT state, COUNT(*) AS count FROM outbound_jobs GROUP BY state ORDER BY count DESC, state",
    )
    .await?;
    Ok(DashboardStats {
        channel_total: channels.len(),
        channel_online: channels
            .iter()
            .filter(|channel| channel.state == ChannelState::Online.as_str())
            .count(),
        has_job_states: !job_states.is_empty(),
        job_states,
    })
}

async fn fetch_recent_jobs(state: &AppState, limit: i64) -> Result<Vec<JobRow>, AppError> {
    let rows = sqlx::query(
        "SELECT id, platform, account, target, state, attempts, created_at, last_error
         FROM outbound_jobs
         ORDER BY created_at DESC
         LIMIT ?",
    )
    .bind(limit)
    .fetch_all(&state.pool)
    .await
    .web()?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let state_value: String = row.get("state");
            JobRow {
                badge: state_badge(&state_value),
                state: state_value,
                id: row.get("id"),
                platform: row.get("platform"),
                account: row.get("account"),
                target: row.get("target"),
                attempts: row.get("attempts"),
                created_at: format_ms(row.get("created_at")),
                last_error: row
                    .get::<Option<String>, _>("last_error")
                    .unwrap_or_else(|| "—".to_owned()),
            }
        })
        .collect())
}

async fn fetch_channels(state: &AppState) -> Vec<ChannelRow> {
    let status = crate::status::snapshot(state).await;
    let channels = state.channels.read().await;
    let queued: std::collections::HashMap<_, _> = status
        .upstreams
        .into_iter()
        .filter_map(|upstream| {
            upstream
                .queued
                .map(|count| ((upstream.platform, upstream.account), count))
        })
        .collect();
    let mut rows: Vec<ChannelRow> = channels
        .values()
        .map(|channel| {
            let state_value = channel.state.as_str();
            let route = (channel.platform.clone(), channel.account.clone());
            ChannelRow {
                platform: channel.platform.clone(),
                account: channel.account.clone(),
                display_name: channel.display_name.clone(),
                state: state_value.to_owned(),
                badge: state_badge(state_value),
                connected_at: format_ms(channel.connected_at),
                last_seen_at: format_ms(channel.last_seen_at),
                queued: queued.get(&route).copied(),
                last_error: channel
                    .last_error
                    .map(|error| error.as_str().to_owned())
                    .unwrap_or_else(|| "—".to_owned()),
                last_success_at: channel
                    .last_success_at
                    .map(format_ms)
                    .unwrap_or_else(|| "—".to_owned()),
            }
        })
        .collect();
    rows.sort_by(|left, right| {
        left.platform
            .cmp(&right.platform)
            .then_with(|| left.account.cmp(&right.account))
    });
    rows
}
