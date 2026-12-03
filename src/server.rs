use std::{net::SocketAddr, time::Duration};

use anyhow::Context;
use axum::{Json, Router, extract::State, http::StatusCode, response::IntoResponse, routing::get};
use serde_json::json;

use crate::{bootstrap, config::Config, gateway, state::AppState, web};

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

    // 实例锁在写库与通道初始化之前取得，并持有到进程退出。
    let _instance_lock = crate::lock::acquire_for_database(&config.database.url)?;
    let state = bootstrap::init(config).await?;
    // 先绑定监听地址，再启动通道和 dispatcher；端口冲突不能留下上游连接。
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind {addr}"))?;
    state.channel_manager.start_all(&state).await?;
    let dispatcher = gateway::spawn(state.clone());

    let app = app(state.clone());
    tracing::info!(%addr, "http server listening");

    let shutdown_receiver = state.shutdown_receiver();
    let serve = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                crate::state::wait_for_shutdown(shutdown_receiver).await;
            })
            .await
    });

    shutdown_signal().await;
    // 收尾顺序：先停 dispatcher 领取，再通知 WS 会话与通道 worker，最后有界排空。
    dispatcher.abort();
    let _ = dispatcher.await;
    state.begin_shutdown();
    state.wait_for_session_commits().await;
    state.qq_login.shutdown().await;
    match tokio::time::timeout(WS_CLOSE_WAIT, serve).await {
        Ok(Ok(result)) => result.context("http server")?,
        Ok(Err(join_error)) => return Err(anyhow::anyhow!("http server task: {join_error}")),
        Err(_) => tracing::warn!("http connections did not close in time; continuing shutdown"),
    }
    state
        .channel_manager
        .shutdown_all(&state, CHANNEL_DRAIN)
        .await;
    if tokio::time::timeout(POOL_CLOSE_TIMEOUT, state.pool.close())
        .await
        .is_err()
    {
        tracing::warn!("database pool close timed out; exiting with remaining tasks abandoned");
    }
    Ok(())
}

/// 信号触发后等待 HTTP/WS 连接退出的最长时间。
const WS_CLOSE_WAIT: Duration = Duration::from_secs(3);
/// 等待通道 worker 排空队列并完成在途发送的最长时间。
const CHANNEL_DRAIN: Duration = Duration::from_secs(5);
/// 所有通道取消后关闭数据库连接池的剩余预算。
const POOL_CLOSE_TIMEOUT: Duration = Duration::from_millis(500);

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

    let dispatcher_ok = state.health.dispatcher_is_fresh(
        crate::timeutil::now_ms(),
        state.config.gateway.dispatch_tick_ms.max(10),
    );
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
        "instance_id": state.instance_id,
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
