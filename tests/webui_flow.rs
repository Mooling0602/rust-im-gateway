//! WebUI 路由、登录会话与错误脱敏的集成测试。

use anyhow::{Context, Result};
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use sqlx::sqlite::SqlitePoolOptions;
use tower::ServiceExt;

use rust_im_gateway::{config::Config, crypto::Crypto, server, state::AppState, timeutil::now_ms};

const TEST_PASSWORD: &str = "correct-password";

async fn test_state(webui_enabled: bool) -> Result<AppState> {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .context("connect in-memory sqlite")?;
    sqlx::migrate!()
        .run(&pool)
        .await
        .context("run migrations")?;

    let mut config = Config::default();
    config.webui.enabled = webui_enabled;
    config.webui.admin_password = Some(TEST_PASSWORD.to_owned());
    config.channels.clear();
    Ok(AppState::new(config, pool, Crypto::from_key([7u8; 32])))
}

async fn body_text(response: axum::response::Response) -> Result<String> {
    let bytes = to_bytes(response.into_body(), 64 * 1024)
        .await
        .context("read body")?;
    String::from_utf8(bytes.to_vec()).context("utf-8 body")
}

fn form_request(uri: &str, body: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(body.to_owned()))
        .expect("form request")
}

fn login_form(password: &str) -> String {
    format!("user=admin&password={password}")
}

fn session_cookie(response: &axum::response::Response) -> Result<String> {
    let raw = response
        .headers()
        .get(header::SET_COOKIE)
        .context("missing Set-Cookie")?
        .to_str()
        .context("cookie is not utf-8")?;
    let value = raw.split(';').next().context("empty Set-Cookie")?.trim();
    Ok(value.to_owned())
}

fn raw_set_cookie(response: &axum::response::Response) -> Result<String> {
    response
        .headers()
        .get(header::SET_COOKIE)
        .context("missing Set-Cookie")?
        .to_str()
        .context("cookie is not utf-8")
        .map(str::to_owned)
}

#[tokio::test]
async fn login_dashboard_and_logout_flow() -> Result<()> {
    let state = test_state(true).await?;
    let app = server::app(state.clone());

    let login_page = app
        .clone()
        .oneshot(Request::get("/ui/login").body(Body::empty())?)
        .await?;
    assert_eq!(login_page.status(), StatusCode::OK);
    assert_eq!(login_page.headers()[header::X_FRAME_OPTIONS], "DENY");
    assert!(
        login_page
            .headers()
            .contains_key(header::CONTENT_SECURITY_POLICY)
    );
    let login_html = body_text(login_page).await?;
    assert!(login_html.contains("登录"));

    let rejected = app
        .clone()
        .oneshot(form_request("/ui/login", &login_form("wrong-password")))
        .await?;
    assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);

    let accepted = app
        .clone()
        .oneshot(form_request("/ui/login", &login_form(TEST_PASSWORD)))
        .await?;
    assert_eq!(accepted.status(), StatusCode::SEE_OTHER);
    let cookie = session_cookie(&accepted)?;

    let dashboard = app
        .clone()
        .oneshot(
            Request::get("/ui")
                .header(header::COOKIE, &cookie)
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(dashboard.status(), StatusCode::OK);

    let (csrf,): (String,) =
        sqlx::query_as("SELECT csrf_token FROM admin_sessions ORDER BY created_at DESC LIMIT 1")
            .fetch_one(&state.pool)
            .await?;
    let logout = app
        .clone()
        .oneshot(form_request("/ui/logout", &format!("csrf={csrf}")).with_cookie(&cookie))
        .await?;
    assert_eq!(logout.status(), StatusCode::SEE_OTHER);
    let cleared = raw_set_cookie(&logout)?;
    assert!(cleared.contains("Max-Age=0"));

    let after_logout = app
        .oneshot(
            Request::get("/ui")
                .header(header::COOKIE, &cookie)
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(after_logout.status(), StatusCode::SEE_OTHER);
    Ok(())
}

#[tokio::test]
async fn expired_session_is_deleted_and_redirected() -> Result<()> {
    let state = test_state(true).await?;
    let app = server::app(state.clone());
    let accepted = app
        .clone()
        .oneshot(form_request("/ui/login", &login_form(TEST_PASSWORD)))
        .await?;
    let cookie = session_cookie(&accepted)?;

    sqlx::query("UPDATE admin_sessions SET expires_at = 0")
        .execute(&state.pool)
        .await?;
    let response = app
        .oneshot(
            Request::get("/ui")
                .header(header::COOKIE, &cookie)
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    let (count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM admin_sessions")
        .fetch_one(&state.pool)
        .await?;
    assert_eq!(count, 0);
    Ok(())
}

#[tokio::test]
async fn webui_disabled_removes_all_ui_routes() -> Result<()> {
    let state = test_state(false).await?;
    let app = server::app(state);
    for uri in ["/ui", "/ui/login", "/static/style.css"] {
        let response = app
            .clone()
            .oneshot(Request::get(uri).body(Body::empty())?)
            .await?;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{uri}");
    }
    let health = app
        .oneshot(Request::get("/healthz").body(Body::empty())?)
        .await?;
    assert_eq!(health.status(), StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn internal_error_response_is_redacted() -> Result<()> {
    let state = test_state(true).await?;
    state.pool.close().await;
    let app = server::app(state);
    let response = app
        .oneshot(
            Request::get("/ui/login")
                .header(header::COOKIE, "im_gateway_session=anything")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = body_text(response).await?;
    assert_eq!(body, "internal error");
    assert!(!body.contains("no such table"));
    Ok(())
}

#[tokio::test]
async fn repeated_login_failures_are_rate_limited() -> Result<()> {
    let state = test_state(true).await?;
    let app = server::app(state);
    for _ in 0..3 {
        let response = app
            .clone()
            .oneshot(form_request(
                "/ui/login",
                "user=admin&password=wrong-password",
            ))
            .await?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
    let throttled = app
        .oneshot(form_request(
            "/ui/login",
            "user=admin&password=wrong-password",
        ))
        .await?;
    assert_eq!(throttled.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(throttled.headers()[header::RETRY_AFTER], "1");
    Ok(())
}

#[tokio::test]
async fn readyz_reports_database_and_dispatcher_health() -> Result<()> {
    let state = test_state(false).await?;
    state.health.mark_dispatcher_tick(now_ms());
    let app = server::app(state.clone());
    let ready = app
        .clone()
        .oneshot(Request::get("/readyz").body(Body::empty())?)
        .await?;
    assert_eq!(ready.status(), StatusCode::OK);

    state.health.mark_dispatcher_failure();
    let stale = app
        .clone()
        .oneshot(Request::get("/readyz").body(Body::empty())?)
        .await?;
    assert_eq!(stale.status(), StatusCode::SERVICE_UNAVAILABLE);

    state.pool.close().await;
    let unavailable = app
        .oneshot(Request::get("/readyz").body(Body::empty())?)
        .await?;
    assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
    Ok(())
}

trait RequestCookie {
    fn with_cookie(self, cookie: &str) -> Self;
}

impl RequestCookie for Request<Body> {
    fn with_cookie(mut self, cookie: &str) -> Self {
        self.headers_mut()
            .insert(header::COOKIE, cookie.parse().expect("cookie header"));
        self
    }
}
