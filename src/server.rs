use std::{net::SocketAddr, sync::atomic::Ordering, time::Duration};

use anyhow::Context;
use axum::{Json, Router, extract::State, http::StatusCode, response::IntoResponse, routing::get};
use serde_json::json;

use crate::{bootstrap, channel, config::Config, gateway, state::AppState, timeutil::now_ms, web};

/// 启动网关服务。
pub async fn run(config: Config) -> anyhow::Result<()> {
    let addr: SocketAddr = config
        .server
        .http_addr
        .parse()
        .with_context(|| format!("parse http addr {}", config.server.http_addr))?;

    if config.webui.enabled
        && config.webui.admin_password_hash.is_none()
        && config.webui.admin_password.is_none()
    {
        tracing::warn!(
            "webui has no admin password configured; a one-time password will be generated at startup"
        );
    }

    let state = bootstrap::init(config).await?;
    channel::start_all(&state).await?;
    let dispatcher = gateway::spawn(state.clone());

    let app = app(state);

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind {addr}"))?;
    tracing::info!(%addr, "http server listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("http server")?;
    dispatcher.abort();
    let _ = dispatcher.await;
    Ok(())
}

/// 构造完整 HTTP 路由；WebUI 关闭时不会挂载任何 `/ui` 或 `/static` 路由。
pub fn app(state: AppState) -> Router {
    let mut app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .with_state(state.clone());
    if state.config.webui.enabled {
        app = app.merge(web::router(state.clone()));
    }
    app.merge(gateway::router(state))
}

async fn healthz() -> Json<serde_json::Value> {
    Json(json!({
        "status": "ok",
        "service": "rust-im-gateway",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    let db_ok = tokio::time::timeout(
        Duration::from_secs(2),
        sqlx::query_scalar::<_, i64>("SELECT 1").fetch_one(&state.pool),
    )
    .await
    .is_ok_and(|result| result.is_ok());

    let last_tick = state.health.dispatcher_last_tick_ms.load(Ordering::Relaxed);
    let tick_ms = state.config.gateway.dispatch_tick_ms.max(10) as i64;
    let stale_after_ms = tick_ms.saturating_mul(3).max(1_000);
    let dispatcher_ok = last_tick > 0 && now_ms().saturating_sub(last_tick) <= stale_after_ms;
    let ready = db_ok && dispatcher_ok;
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let body = json!({
        "status": if ready { "ready" } else { "not_ready" },
        "database": if db_ok { "ok" } else { "unavailable" },
        "dispatcher": if dispatcher_ok { "ok" } else { "stale" },
    });
    (status, Json(body))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(%err, "install ctrl-c handler");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(err) => tracing::error!(%err, "install sigterm handler"),
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received");
}
