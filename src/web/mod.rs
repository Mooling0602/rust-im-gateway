//! WebUI 管理控制台。
//!
//! 与网关同进程，服务端渲染：`Askama 0.16` + axum，静态资源用 `rust-embed` 编进二进制，
//! 不依赖 Node 构建链、CDN 或外部字体。
//!
//! 路由以 `/ui` 为前缀，静态资源以 `/static` 为前缀，调用方在根路由上 `merge` 即可：
//!
//! ```ignore
//! let app = Router::new().merge(web::router(state));
//! ```

mod assets;
pub(crate) mod auth;
mod handlers;
pub(crate) mod qq;
mod views;

use askama::Template;
use axum::{
    Router,
    extract::Request,
    http::{HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
};

use crate::{error::AppError, state::AppState};

/// 构建 WebUI 与静态资源路由。
///
/// 路由路径自带 `/ui`、`/static` 前缀，供根路由直接 `merge`，不要再嵌套 `/ui`。
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(|| async { Redirect::to("/ui") }))
        .route("/ui", get(handlers::dashboard))
        .route("/ui/", get(handlers::dashboard))
        .route(
            "/ui/login",
            get(handlers::login_page).post(handlers::login_submit),
        )
        .route("/ui/logout", post(handlers::logout))
        .route("/ui/jobs", get(handlers::jobs_page))
        .route("/ui/qq", get(qq::page))
        .route("/ui/qq/qr/create", post(qq::qr_create))
        .route("/ui/qq/qr/poll", post(qq::qr_poll))
        .route("/ui/qq/manual", post(qq::manual))
        .route("/ui/qq/revoke", post(qq::revoke))
        .route("/static/{*path}", get(assets::serve))
        .layer(middleware::from_fn(security_headers))
        .with_state(state)
}

/// 渲染 Askama 模板为 HTML 响应。
pub(crate) fn render<T: Template>(template: &T) -> Result<Response, AppError> {
    Ok(Html(template.render().web()?).into_response())
}

/// 渲染模板并返回指定状态码，用于表单校验失败等场景。
pub(crate) fn render_status<T: Template>(
    status: StatusCode,
    template: &T,
) -> Result<Response, AppError> {
    Ok((status, Html(template.render().web()?)).into_response())
}

/// 构造响应头值；非法值按内部错误处理。
pub(crate) fn header_value(value: &str) -> Result<HeaderValue, AppError> {
    HeaderValue::from_str(value)
        .map_err(|err| AppError::Internal(anyhow::anyhow!("invalid header value: {err}")))
}

/// 为 WebUI 响应附加基础安全响应头。
async fn security_headers(request: Request, next: Next) -> Response {
    let no_store = request.uri().path().starts_with("/ui/qq");
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers
        .entry(header::X_CONTENT_TYPE_OPTIONS)
        .or_insert(HeaderValue::from_static("nosniff"));
    headers
        .entry(header::X_FRAME_OPTIONS)
        .or_insert(HeaderValue::from_static("DENY"));
    headers
        .entry(header::REFERRER_POLICY)
        .or_insert(HeaderValue::from_static("no-referrer"));
    headers
        .entry(header::CONTENT_SECURITY_POLICY)
        .or_insert(HeaderValue::from_static(
            "default-src 'self'; style-src 'self'; img-src 'self' data:; form-action 'self'; frame-ancestors 'none'; base-uri 'self'",
        ));
    if no_store {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    response
}

/// 把第三方错误统一转换为 500 内部错误。
///
/// 放在 WebUI 模块内，避免为共享的 [`AppError`] 增加可能与其它模块冲突的 trait 实现。
pub(crate) trait WebErrorExt<T> {
    fn web(self) -> Result<T, AppError>;
}

impl<T, E> WebErrorExt<T> for Result<T, E>
where
    E: Into<anyhow::Error>,
{
    fn web(self) -> Result<T, AppError> {
        self.map_err(|err| AppError::Internal(err.into()))
    }
}
