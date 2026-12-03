//! WebUI 模板上下文与视图模型。
//!
//! 模板结构体只承载已排版好的展示数据：数据库查询与时间格式化都在 handler 内完成，
//! 避免在 Askama 模板里做复杂逻辑。

use askama::Template;

use crate::state::AppState;

use super::auth::Session;

/// 所有页面共享的上下文，对应 `base.html` 的公共区域。
pub struct PageContext {
    /// 控制台标题（来自配置）。
    pub app_title: String,
    /// 程序版本。
    pub version: &'static str,
    /// 是否已登录，决定是否渲染导航。
    pub authenticated: bool,
    /// 当前登录管理员。
    pub admin_user: String,
    /// 表单 CSRF 令牌。
    pub csrf_token: String,
    /// 当前激活的导航项。
    pub active: &'static str,
    /// 页面标题。
    pub page_title: String,
    /// 操作成功提示。
    pub flash: Option<String>,
    /// 错误提示。
    pub error: Option<String>,
}

impl PageContext {
    /// 构造公共上下文；登录页没有会话，传 `None`。
    pub fn new(
        state: &AppState,
        session: Option<&Session>,
        active: &'static str,
        page_title: impl Into<String>,
        flash: Option<String>,
        error: Option<String>,
    ) -> Self {
        Self {
            app_title: state.config.webui.title.clone(),
            version: env!("CARGO_PKG_VERSION"),
            authenticated: session.is_some(),
            admin_user: session
                .map(|session| session.admin_user.clone())
                .unwrap_or_else(|| state.config.webui.admin_user.clone()),
            csrf_token: session
                .map(|session| session.csrf_token.clone())
                .unwrap_or_default(),
            active,
            page_title: page_title.into(),
            flash,
            error,
        }
    }
}

/// 状态值对应的徽标颜色类别。
pub fn state_badge(state: &str) -> &'static str {
    match state {
        "ONLINE" | "SENT" | "ACTIVE" => "ok",
        "QUEUED" | "DISPATCHED" | "CONNECTING" => "warn",
        "RECONNECTING" | "DRAINING" => "warn",
        "FAILED" | "ERROR" | "EXPIRED" => "bad",
        _ => "muted",
    }
}

/// 按状态聚合的计数。
pub struct StateCount {
    pub state: String,
    pub count: i64,
    pub badge: &'static str,
}

/// 仪表盘统计。
pub struct DashboardStats {
    pub channel_total: usize,
    pub channel_online: usize,
    pub job_states: Vec<StateCount>,
    pub has_job_states: bool,
}

/// 出口任务列表行。
pub struct JobRow {
    pub id: String,
    pub platform: String,
    pub account: String,
    pub target: String,
    pub state: String,
    pub badge: &'static str,
    pub attempts: i64,
    pub created_at: String,
    pub last_error: String,
}

/// 通道状态行。
pub struct ChannelRow {
    pub platform: String,
    pub account: String,
    pub display_name: String,
    pub state: String,
    pub badge: &'static str,
    pub connected_at: String,
    pub last_seen_at: String,
    pub queued: Option<u64>,
    pub last_error: String,
    pub last_success_at: String,
}

/// 登录页。
#[derive(Template)]
#[template(path = "login.html")]
pub struct LoginTemplate {
    pub ctx: PageContext,
    /// 回填的管理员用户名。
    pub prefill_user: String,
}

/// 仪表盘。
#[derive(Template)]
#[template(path = "dashboard.html")]
pub struct DashboardTemplate {
    pub ctx: PageContext,
    pub stats: DashboardStats,
    pub channels: Vec<ChannelRow>,
    pub has_channels: bool,
    pub jobs: Vec<JobRow>,
    pub has_jobs: bool,
}

/// 出口任务列表。
#[derive(Template)]
#[template(path = "jobs.html")]
pub struct JobsTemplate {
    pub ctx: PageContext,
    pub jobs: Vec<JobRow>,
    pub has_jobs: bool,
}

/// HTML 回退客户端的扫码快照；布尔字段避免模板承担状态机判断。
pub struct QrTemplateSnapshot {
    pub status: &'static str,
    pub qr_data_url: String,
    pub saving: bool,
    pub error: &'static str,
    pub has_error: bool,
    pub can_retry: bool,
    pub can_recreate: bool,
}

impl From<crate::qq::login::QrTaskView> for QrTemplateSnapshot {
    fn from(qr: crate::qq::login::QrTaskView) -> Self {
        let has_error = qr.error.is_some();
        Self {
            status: qr.status.as_str(),
            qr_data_url: qr.qr_data_url,
            saving: qr.saving,
            error: qr.error.unwrap_or(""),
            has_error,
            can_retry: has_error && qr.error_retryable && !qr.saving,
            can_recreate: matches!(
                qr.status,
                crate::qq::login::QrStatus::Failed | crate::qq::login::QrStatus::Expired
            ) || (has_error && !qr.saving),
        }
    }
}

/// QQ 单账号管理页；HTML 回退客户端可读取完整扫码快照。
#[derive(Template)]
#[template(path = "qq.html")]
pub struct QqTemplate {
    pub ctx: PageContext,
    pub configured: bool,
    pub account: String,
    pub state: String,
    pub badge: &'static str,
    pub app_id: Option<String>,
    pub source: String,
    pub revision: u64,
    pub bound: bool,
    pub disabled: bool,
    pub last_error: String,
    pub qr: Option<QrTemplateSnapshot>,
    pub credential_store_configured: bool,
    pub manual_csrf: String,
    pub qr_create_csrf: String,
    pub qr_submit_csrf: String,
    pub qr_poll_csrf: String,
    pub revoke_csrf: String,
}
