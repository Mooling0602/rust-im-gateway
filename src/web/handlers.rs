//! WebUI 页面与表单 handler。
//!
//! 直接查询 `state.pool`，不引入额外 store 抽象；所有时间列都以 Unix 毫秒存储，
//! 展示前统一用 [`crate::timeutil::format_ms`] 格式化。

use axum::{
    extract::{Form, Path, Query, State, rejection::FormRejection},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Redirect, Response},
};
use serde::Deserialize;
use sqlx::Row;
use uuid::Uuid;

use crate::{
    error::AppError,
    state::AppState,
    timeutil::{format_ms, now_ms},
};

use super::{
    WebErrorExt,
    auth::{self, Session},
    header_value, render, render_status,
    views::{
        AccountDetailTemplate, AccountDetailView, AccountFormView, AccountRow, AccountsTemplate,
        DashboardStats, DashboardTemplate, JobRow, JobsTemplate, LoginTemplate, NodeRow,
        NodesTemplate, PageContext, StateCount, TenantOption, state_badge,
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

/// 新建账号表单。
#[derive(Debug, Deserialize)]
pub struct CreateAccountForm {
    #[serde(default)]
    pub csrf: Option<String>,
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub platform: Option<String>,
    #[serde(default)]
    pub display_name: Option<String>,
}

/// 删除账号表单；`confirm` 必须显式为 `1`。
#[derive(Debug, Deserialize)]
pub struct DeleteAccountForm {
    #[serde(default)]
    pub csrf: Option<String>,
    #[serde(default)]
    pub confirm: Option<String>,
}

/// 账号列表查询参数。
#[derive(Debug, Default, Deserialize)]
pub struct AccountsQuery {
    #[serde(default)]
    pub deleted: Option<String>,
}

/// 登录页查询参数。
#[derive(Debug, Default, Deserialize)]
pub struct LoginQuery {
    #[serde(default)]
    pub logged_out: Option<String>,
}

/// 账号详情页查询参数。
#[derive(Debug, Default, Deserialize)]
pub struct DetailQuery {
    #[serde(default)]
    pub created: Option<String>,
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

    if !auth::verify_admin_password(&state.config.webui, user, password) {
        tracing::warn!(user = %user, "webui login rejected");
        let template = login_template(
            &state,
            Some("用户名或密码错误。".to_owned()),
            user.to_owned(),
        );
        return render_status(StatusCode::UNAUTHORIZED, &template);
    }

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

    let stats = fetch_dashboard_stats(&state).await?;
    let jobs = fetch_recent_jobs(&state, 10).await?;
    let has_jobs = !jobs.is_empty();
    let template = DashboardTemplate {
        ctx: PageContext::new(&state, Some(&session), "dashboard", "仪表盘", None, None),
        stats,
        jobs,
        has_jobs,
    };
    render(&template)
}

/// GET /ui/accounts
pub async fn accounts_page(
    State(state): State<AppState>,
    headers: HeaderMap,
    query: Query<AccountsQuery>,
) -> Result<Response, AppError> {
    let Some(session) = require_session(&state, &headers).await? else {
        return Ok(redirect_login());
    };
    let flash = (query.deleted.as_deref() == Some("1")).then(|| "账号已删除。".to_owned());
    let template =
        accounts_template(&state, &session, flash, None, AccountFormView::default()).await?;
    render(&template)
}

/// POST /ui/accounts
pub async fn accounts_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    form: Result<Form<CreateAccountForm>, FormRejection>,
) -> Result<Response, AppError> {
    let Some(session) = require_session(&state, &headers).await? else {
        return Ok(redirect_login());
    };
    let Ok(Form(form)) = form else {
        return Err(AppError::BadRequest("表单格式无效".to_owned()));
    };
    if !auth::verify_csrf(&session, form.csrf.as_deref().unwrap_or_default()) {
        return Err(AppError::Forbidden);
    }

    let tenant_id = form
        .tenant_id
        .as_deref()
        .unwrap_or_default()
        .trim()
        .to_owned();
    let platform = form
        .platform
        .as_deref()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let display_name = form
        .display_name
        .as_deref()
        .unwrap_or_default()
        .trim()
        .to_owned();

    let mut problems: Vec<String> = Vec::new();
    if tenant_id.is_empty() {
        problems.push("请选择租户".to_owned());
    } else if !tenant_exists(&state, &tenant_id).await? {
        problems.push("租户不存在".to_owned());
    }
    if platform.is_empty()
        || platform.len() > 32
        || !platform
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
    {
        problems.push("平台标识需为 1–32 位小写字母、数字、下划线或连字符".to_owned());
    }
    let display_len = display_name.chars().count();
    if !(1..=64).contains(&display_len) {
        problems.push("显示名称需为 1–64 个字符".to_owned());
    }

    if !problems.is_empty() {
        let template = accounts_template(
            &state,
            &session,
            None,
            Some(problems.join("；")),
            AccountFormView {
                tenant_id,
                platform,
                display_name,
            },
        )
        .await?;
        return render_status(StatusCode::BAD_REQUEST, &template);
    }

    let id = Uuid::now_v7().to_string();
    let now = now_ms();
    sqlx::query(
        "INSERT INTO channel_accounts (id, tenant_id, platform, display_name, state, fencing_token, created_at, updated_at)
         VALUES (?, ?, ?, ?, 'UNBOUND', 0, ?, ?)",
    )
    .bind(&id)
    .bind(&tenant_id)
    .bind(&platform)
    .bind(&display_name)
    .bind(now)
    .bind(now)
    .execute(&state.pool)
    .await
    .web()?;

    audit(
        &state,
        &session.admin_user,
        "account.create",
        Some(&id),
        Some(format!("tenant={tenant_id} platform={platform}")),
    )
    .await;
    Ok(redirect(&format!("/ui/accounts/{id}?created=1")))
}

/// GET /ui/accounts/{id}
pub async fn account_detail(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    query: Query<DetailQuery>,
) -> Result<Response, AppError> {
    let Some(session) = require_session(&state, &headers).await? else {
        return Ok(redirect_login());
    };

    let row = sqlx::query(
        "SELECT a.id, a.tenant_id, t.name AS tenant_name, a.platform, a.display_name, a.state,
                a.owner_node_id, a.lease_expires_at, a.fencing_token, a.last_seen_at,
                a.credential_ciphertext IS NOT NULL AS has_credentials,
                a.created_at, a.updated_at
         FROM channel_accounts a
         LEFT JOIN tenants t ON t.id = a.tenant_id
         WHERE a.id = ?",
    )
    .bind(&id)
    .fetch_optional(&state.pool)
    .await
    .web()?;
    let Some(row) = row else {
        return Err(AppError::NotFound);
    };

    let state_value: String = row.get("state");
    let has_credentials: i64 = row.get("has_credentials");
    let account = AccountDetailView {
        id: row.get("id"),
        tenant_id: row.get("tenant_id"),
        tenant_name: row
            .get::<Option<String>, _>("tenant_name")
            .unwrap_or_else(|| "-".to_owned()),
        platform: row.get("platform"),
        display_name: row.get("display_name"),
        badge: state_badge(&state_value),
        state: state_value,
        owner: row
            .get::<Option<String>, _>("owner_node_id")
            .unwrap_or_else(|| "—".to_owned()),
        lease_expires_at: format_optional_ms(row.get::<Option<i64>, _>("lease_expires_at")),
        last_seen_at: format_optional_ms(row.get::<Option<i64>, _>("last_seen_at")),
        fencing_token: row.get("fencing_token"),
        has_credentials: has_credentials != 0,
        created_at: format_ms(row.get("created_at")),
        updated_at: format_ms(row.get("updated_at")),
    };

    let flash = (query.created.as_deref() == Some("1")).then(|| "账号已创建。".to_owned());
    let template = AccountDetailTemplate {
        ctx: PageContext::new(
            &state,
            Some(&session),
            "accounts",
            format!("账号 {}", account.display_name),
            flash,
            None,
        ),
        account,
    };
    render(&template)
}

/// POST /ui/accounts/{id}/delete
pub async fn account_delete(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    form: Result<Form<DeleteAccountForm>, FormRejection>,
) -> Result<Response, AppError> {
    let Some(session) = require_session(&state, &headers).await? else {
        return Ok(redirect_login());
    };
    let Ok(Form(form)) = form else {
        return Err(AppError::BadRequest("表单格式无效".to_owned()));
    };
    if !auth::verify_csrf(&session, form.csrf.as_deref().unwrap_or_default()) {
        return Err(AppError::Forbidden);
    }
    if form.confirm.as_deref() != Some("1") {
        return Err(AppError::BadRequest("请先勾选确认删除".to_owned()));
    }

    let row = sqlx::query("SELECT tenant_id, platform, state FROM channel_accounts WHERE id = ?")
        .bind(&id)
        .fetch_optional(&state.pool)
        .await
        .web()?;
    let Some(row) = row else {
        return Err(AppError::NotFound);
    };
    let tenant_id: String = row.get("tenant_id");
    let platform: String = row.get("platform");
    let state_value: String = row.get("state");

    if !delete_account_data(&state.pool, &id).await? {
        return Err(AppError::NotFound);
    }
    audit(
        &state,
        &session.admin_user,
        "account.delete",
        Some(&id),
        Some(format!(
            "tenant={tenant_id} platform={platform} state={state_value}"
        )),
    )
    .await;
    Ok(redirect("/ui/accounts?deleted=1"))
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

/// GET /ui/nodes
pub async fn nodes_page(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    let Some(session) = require_session(&state, &headers).await? else {
        return Ok(redirect_login());
    };

    let rows = sqlx::query(
        "SELECT id, state, platforms, last_seen_at, advertise_addr
         FROM nodes
         ORDER BY last_seen_at DESC
         LIMIT 200",
    )
    .fetch_all(&state.pool)
    .await
    .web()?;
    let nodes: Vec<NodeRow> = rows
        .into_iter()
        .map(|row| {
            let state_value: String = row.get("state");
            let platforms: String = row.get("platforms");
            NodeRow {
                badge: state_badge(&state_value),
                state: state_value,
                id: row.get("id"),
                platforms: parse_platforms(&platforms),
                last_seen_at: format_ms(row.get("last_seen_at")),
                advertise_addr: row.get("advertise_addr"),
            }
        })
        .collect();
    let node_total = scalar_i64(&state, "SELECT COUNT(*) FROM nodes").await?;
    let node_online =
        scalar_i64(&state, "SELECT COUNT(*) FROM nodes WHERE state = 'ONLINE'").await?;
    let has_nodes = !nodes.is_empty();

    let template = NodesTemplate {
        ctx: PageContext::new(&state, Some(&session), "nodes", "节点", None, None),
        nodes,
        has_nodes,
        node_total,
        node_online,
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

/// 构造账号列表模板；`error` 用于新建账号校验失败时回显。
async fn accounts_template(
    state: &AppState,
    session: &Session,
    flash: Option<String>,
    error: Option<String>,
    form: AccountFormView,
) -> Result<AccountsTemplate, AppError> {
    let tenants = fetch_tenants(state).await?;
    let accounts = fetch_accounts(state).await?;
    let has_tenants = !tenants.is_empty();
    let has_accounts = !accounts.is_empty();
    Ok(AccountsTemplate {
        ctx: PageContext::new(state, Some(session), "accounts", "账号", flash, error),
        tenants,
        accounts,
        has_tenants,
        has_accounts,
        form,
        platform_options: state.config.node.platforms.clone(),
    })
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

/// 写审计日志；失败只记日志，不影响主流程。
async fn audit(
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

/// 删除账号及其关联的短期投递状态；返回账号是否存在。
async fn delete_account_data(pool: &sqlx::SqlitePool, account_id: &str) -> Result<bool, AppError> {
    let mut tx = pool.begin().await.web()?;
    sqlx::query("DELETE FROM outbound_jobs WHERE account_id = ?")
        .bind(account_id)
        .execute(&mut *tx)
        .await
        .web()?;
    sqlx::query("DELETE FROM inbound_events WHERE account_id = ?")
        .bind(account_id)
        .execute(&mut *tx)
        .await
        .web()?;
    let result = sqlx::query("DELETE FROM channel_accounts WHERE id = ?")
        .bind(account_id)
        .execute(&mut *tx)
        .await
        .web()?;
    if result.rows_affected() == 0 {
        tx.rollback().await.web()?;
        return Ok(false);
    }
    tx.commit().await.web()?;
    Ok(true)
}

/// 格式化可空毫秒时间戳。
fn format_optional_ms(value: Option<i64>) -> String {
    value.map(format_ms).unwrap_or_else(|| "—".to_owned())
}

/// 把节点 `platforms` JSON 数组转成可读文本；解析失败时保留原值。
fn parse_platforms(raw: &str) -> String {
    match serde_json::from_str::<Vec<String>>(raw) {
        Ok(platforms) if !platforms.is_empty() => platforms.join(", "),
        Ok(_) => "—".to_owned(),
        Err(_) => raw.to_owned(),
    }
}

// ---------------------------------------------------------------------------
// SQL 查询
// ---------------------------------------------------------------------------

async fn scalar_i64(state: &AppState, sql: &'static str) -> Result<i64, AppError> {
    sqlx::query_scalar::<_, i64>(sql)
        .fetch_one(&state.pool)
        .await
        .web()
}

async fn tenant_exists(state: &AppState, tenant_id: &str) -> Result<bool, AppError> {
    let count = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM tenants WHERE id = ?")
        .bind(tenant_id)
        .fetch_one(&state.pool)
        .await
        .web()?;
    Ok(count > 0)
}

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

async fn fetch_dashboard_stats(state: &AppState) -> Result<DashboardStats, AppError> {
    let tenant_count = scalar_i64(state, "SELECT COUNT(*) FROM tenants").await?;
    let account_total = scalar_i64(state, "SELECT COUNT(*) FROM channel_accounts").await?;
    let node_total = scalar_i64(state, "SELECT COUNT(*) FROM nodes").await?;
    let node_online =
        scalar_i64(state, "SELECT COUNT(*) FROM nodes WHERE state = 'ONLINE'").await?;
    let account_states = fetch_state_counts(
        state,
        "SELECT state, COUNT(*) AS count FROM channel_accounts GROUP BY state ORDER BY count DESC, state",
    )
    .await?;
    let job_states = fetch_state_counts(
        state,
        "SELECT state, COUNT(*) AS count FROM outbound_jobs GROUP BY state ORDER BY count DESC, state",
    )
    .await?;
    Ok(DashboardStats {
        tenant_count,
        account_total,
        node_total,
        node_online,
        has_account_states: !account_states.is_empty(),
        has_job_states: !job_states.is_empty(),
        account_states,
        job_states,
    })
}

async fn fetch_recent_jobs(state: &AppState, limit: i64) -> Result<Vec<JobRow>, AppError> {
    let rows = sqlx::query(
        "SELECT j.id, t.name AS tenant_name, a.display_name AS account_name,
                j.target, j.state, j.attempts, j.created_at, j.last_error
         FROM outbound_jobs j
         LEFT JOIN tenants t ON t.id = j.tenant_id
         LEFT JOIN channel_accounts a ON a.id = j.account_id
         ORDER BY j.created_at DESC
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
                tenant_name: row
                    .get::<Option<String>, _>("tenant_name")
                    .unwrap_or_else(|| "-".to_owned()),
                account_name: row
                    .get::<Option<String>, _>("account_name")
                    .unwrap_or_else(|| "-".to_owned()),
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

async fn fetch_tenants(state: &AppState) -> Result<Vec<TenantOption>, AppError> {
    let rows = sqlx::query("SELECT id, name FROM tenants ORDER BY name LIMIT 200")
        .fetch_all(&state.pool)
        .await
        .web()?;
    Ok(rows
        .into_iter()
        .map(|row| TenantOption {
            id: row.get("id"),
            name: row.get("name"),
        })
        .collect())
}

async fn fetch_accounts(state: &AppState) -> Result<Vec<AccountRow>, AppError> {
    let rows = sqlx::query(
        "SELECT a.id, t.name AS tenant_name, a.platform, a.display_name,
                a.state, a.owner_node_id, a.updated_at
         FROM channel_accounts a
         LEFT JOIN tenants t ON t.id = a.tenant_id
         ORDER BY a.updated_at DESC
         LIMIT 200",
    )
    .fetch_all(&state.pool)
    .await
    .web()?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let state_value: String = row.get("state");
            AccountRow {
                badge: state_badge(&state_value),
                state: state_value,
                id: row.get("id"),
                tenant_name: row
                    .get::<Option<String>, _>("tenant_name")
                    .unwrap_or_else(|| "-".to_owned()),
                platform: row.get("platform"),
                display_name: row.get("display_name"),
                owner: row
                    .get::<Option<String>, _>("owner_node_id")
                    .unwrap_or_else(|| "—".to_owned()),
                updated_at: format_ms(row.get("updated_at")),
            }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;
    use uuid::Uuid;

    #[tokio::test]
    async fn delete_account_data_removes_related_rows() -> anyhow::Result<()> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::migrate!().run(&pool).await?;

        let now = now_ms();
        let tenant_id = Uuid::now_v7().to_string();
        let account_id = Uuid::now_v7().to_string();
        let job_id = Uuid::now_v7().to_string();
        let event_id = Uuid::now_v7().to_string();

        sqlx::query("INSERT INTO tenants (id, name, created_at) VALUES (?, ?, ?)")
            .bind(&tenant_id)
            .bind("delete-test")
            .bind(now)
            .execute(&pool)
            .await?;
        sqlx::query(
            "INSERT INTO channel_accounts
             (id, tenant_id, platform, display_name, state, created_at, updated_at)
             VALUES (?, ?, 'mock', 'delete-test', 'ACTIVE', ?, ?)",
        )
        .bind(&account_id)
        .bind(&tenant_id)
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO outbound_jobs
             (id, tenant_id, account_id, idempotency_key, target, payload_nonce,
              payload_ciphertext, state, next_attempt_at, created_at, updated_at, expires_at)
             VALUES (?, ?, ?, 'test', 'target', ?, ?, 'QUEUED', ?, ?, ?, ?)",
        )
        .bind(&job_id)
        .bind(&tenant_id)
        .bind(&account_id)
        .bind(Vec::<u8>::new())
        .bind(Vec::<u8>::new())
        .bind(now)
        .bind(now)
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO inbound_events
             (id, tenant_id, account_id, seq, payload_nonce, payload_ciphertext, created_at, expires_at)
             VALUES (?, ?, ?, 1, ?, ?, ?, ?)",
        )
        .bind(&event_id)
        .bind(&tenant_id)
        .bind(&account_id)
        .bind(Vec::<u8>::new())
        .bind(Vec::<u8>::new())
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await?;

        assert!(delete_account_data(&pool, &account_id).await?);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM channel_accounts")
                .fetch_one(&pool)
                .await?,
            0
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM outbound_jobs")
                .fetch_one(&pool)
                .await?,
            0
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM inbound_events")
                .fetch_one(&pool)
                .await?,
            0
        );
        assert!(!delete_account_data(&pool, &account_id).await?);
        Ok(())
    }
}
