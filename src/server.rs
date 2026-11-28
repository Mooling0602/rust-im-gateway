use std::net::SocketAddr;

use anyhow::Context;
use axum::{Json, Router, routing::get};
use serde_json::json;

use crate::{bootstrap, channel, config::Config, gateway, web};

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
    let _dispatcher = gateway::spawn(state.clone());

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .merge(web::router(state.clone()))
        .merge(gateway::router(state.clone()));

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind {addr}"))?;
    tracing::info!(%addr, "http server listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("http server")?;
    Ok(())
}

async fn healthz() -> Json<serde_json::Value> {
    Json(json!({
        "status": "ok",
        "service": "rust-im-gateway",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn readyz() -> Json<serde_json::Value> {
    Json(json!({ "status": "ready" }))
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
