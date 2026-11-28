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
        "ONLINE" | "BOUND" | "SENT" | "ACTIVE" => "ok",
        "QUEUED" | "DISPATCHED" | "UNBOUND" | "PENDING" | "CONNECTING" | "DEGRADED" => "warn",
        "FAILED" | "OFFLINE" | "REVOKED" | "EXPIRED" | "ERROR" => "bad",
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
    pub tenant_count: i64,
    pub account_total: i64,
    pub node_total: i64,
    pub node_online: i64,
    pub account_states: Vec<StateCount>,
    pub job_states: Vec<StateCount>,
    pub has_account_states: bool,
    pub has_job_states: bool,
}

/// 出口任务列表行。
pub struct JobRow {
    pub id: String,
    pub tenant_name: String,
    pub account_name: String,
    pub target: String,
    pub state: String,
    pub badge: &'static str,
    pub attempts: i64,
    pub created_at: String,
    pub last_error: String,
}

/// 租户下拉选项。
pub struct TenantOption {
    pub id: String,
    pub name: String,
}

/// 账号列表行。
pub struct AccountRow {
    pub id: String,
    pub tenant_name: String,
    pub platform: String,
    pub display_name: String,
    pub state: String,
    pub badge: &'static str,
    pub owner: String,
    pub updated_at: String,
}

/// 新建账号表单的当前值（用于校验失败时回填）。
#[derive(Default)]
pub struct AccountFormView {
    pub tenant_id: String,
    pub platform: String,
    pub display_name: String,
}

/// 账号详情。
pub struct AccountDetailView {
    pub id: String,
    pub tenant_id: String,
    pub tenant_name: String,
    pub platform: String,
    pub display_name: String,
    pub state: String,
    pub badge: &'static str,
    pub owner: String,
    pub lease_expires_at: String,
    pub last_seen_at: String,
    pub fencing_token: i64,
    pub has_credentials: bool,
    pub created_at: String,
    pub updated_at: String,
}

/// 节点列表行。
pub struct NodeRow {
    pub id: String,
    pub state: String,
    pub badge: &'static str,
    pub platforms: String,
    pub last_seen_at: String,
    pub advertise_addr: String,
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
    pub jobs: Vec<JobRow>,
    pub has_jobs: bool,
}

/// 账号列表与新建表单。
#[derive(Template)]
#[template(path = "accounts.html")]
pub struct AccountsTemplate {
    pub ctx: PageContext,
    pub tenants: Vec<TenantOption>,
    pub accounts: Vec<AccountRow>,
    pub has_tenants: bool,
    pub has_accounts: bool,
    pub form: AccountFormView,
    /// 节点声明的平台，作为表单输入提示。
    pub platform_options: Vec<String>,
}

/// 账号详情。
#[derive(Template)]
#[template(path = "account_detail.html")]
pub struct AccountDetailTemplate {
    pub ctx: PageContext,
    pub account: AccountDetailView,
    /// 占位登录二维码 SVG；生成失败时为 `None`。
    pub qr_svg: Option<String>,
}

/// 出口任务列表。
#[derive(Template)]
#[template(path = "jobs.html")]
pub struct JobsTemplate {
    pub ctx: PageContext,
    pub jobs: Vec<JobRow>,
    pub has_jobs: bool,
}

/// 节点列表。
#[derive(Template)]
#[template(path = "nodes.html")]
pub struct NodesTemplate {
    pub ctx: PageContext,
    pub nodes: Vec<NodeRow>,
    pub has_nodes: bool,
    pub node_total: i64,
    pub node_online: i64,
}
