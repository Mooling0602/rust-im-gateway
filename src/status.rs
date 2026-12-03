//! 平台无关的运行状态快照，供 WebUI、IM `/status` 与监控复用。

use std::{collections::BTreeMap, time::Duration};

use serde::Serialize;
use sqlx::Row;

use crate::{
    state::{AppState, ChannelErrorKind, ChannelState},
    timeutil::now_ms,
};

/// 状态查询的最长时间，避免上游或数据库故障拖住调用方。
const STATUS_TIMEOUT: Duration = Duration::from_secs(2);

/// 进程与上游的公共健康状态，不包含消息、目标 ID、秘密或实例标识。
#[derive(Clone, Debug, Serialize)]
pub struct StatusSnapshot {
    pub version: &'static str,
    pub uptime_secs: u64,
    pub database: &'static str,
    pub dispatcher: &'static str,
    pub upstream_health: &'static str,
    pub upstreams: Vec<UpstreamStatus>,
}

/// 单个配置通道的公共状态。
#[derive(Clone, Debug, Serialize)]
pub struct UpstreamStatus {
    pub platform: String,
    pub account: String,
    pub state: ChannelState,
    pub queued: Option<u64>,
    pub last_error: Option<ChannelErrorKind>,
    pub last_success_at: Option<i64>,
}

/// 汇总当前状态；各查询独立超时，失败项保持不可用而不是让整体失败。
pub async fn snapshot(state: &AppState) -> StatusSnapshot {
    let database = if tokio::time::timeout(
        STATUS_TIMEOUT,
        sqlx::query_scalar::<_, i64>("SELECT 1").fetch_one(&state.pool),
    )
    .await
    .is_ok_and(|result| result.is_ok())
    {
        "ok"
    } else {
        "unavailable"
    };
    let dispatcher = if state
        .health
        .dispatcher_is_fresh(now_ms(), state.config.gateway.dispatch_tick_ms.max(10))
    {
        "ok"
    } else {
        "stale"
    };

    let mut channels: Vec<_> = state
        .channels
        .read()
        .await
        .values()
        .map(|channel| UpstreamStatus {
            platform: channel.platform.clone(),
            account: channel.account.clone(),
            state: channel.state,
            queued: None,
            last_error: channel.last_error,
            last_success_at: channel.last_success_at,
        })
        .collect();
    channels.sort_by(|left, right| {
        left.platform
            .cmp(&right.platform)
            .then_with(|| left.account.cmp(&right.account))
    });

    // 禁用通道是配置选择，不代表上游故障；总体健康只聚合启用通道。
    let enabled: Vec<_> = channels
        .iter()
        .filter(|channel| channel.state != ChannelState::Disabled)
        .collect();
    let upstream_health = if enabled.is_empty() {
        "unavailable"
    } else if enabled
        .iter()
        .all(|channel| channel.state == ChannelState::Online)
    {
        "ok"
    } else if enabled
        .iter()
        .any(|channel| channel.state == ChannelState::Error)
    {
        "error"
    } else {
        "degraded"
    };

    if database == "ok" {
        let queued = tokio::time::timeout(
            STATUS_TIMEOUT,
            sqlx::query(
                "SELECT platform, account, COUNT(*) AS count FROM outbound_jobs \
                 WHERE state IN ('QUEUED', 'DISPATCHED') \
                 GROUP BY platform, account",
            )
            .fetch_all(&state.pool),
        )
        .await;
        if let Ok(Ok(rows)) = queued {
            let mut counts = BTreeMap::new();
            for row in rows {
                counts.insert(
                    (
                        row.get::<String, _>("platform"),
                        row.get::<String, _>("account"),
                    ),
                    row.get::<i64, _>("count").max(0) as u64,
                );
            }
            for channel in &mut channels {
                channel.queued = Some(
                    counts
                        .get(&(channel.platform.clone(), channel.account.clone()))
                        .copied()
                        .unwrap_or(0),
                );
            }
        }
    }

    StatusSnapshot {
        version: env!("CARGO_PKG_VERSION"),
        uptime_secs: state.started_at.elapsed().as_secs(),
        database,
        dispatcher,
        upstream_health,
        upstreams: channels,
    }
}

/// 跨平台统一的 `/status` 文本；最多 32 条上游与 8 KiB。
pub fn render_text(snapshot: &StatusSnapshot) -> String {
    let mut text = format!(
        "rust-im-gateway v{}\nuptime_secs: {}\ndatabase: {}\ndispatcher: {}\nupstream_health: {}\nupstreams: {}\n",
        snapshot.version,
        snapshot.uptime_secs,
        snapshot.database,
        snapshot.dispatcher,
        snapshot.upstream_health,
        snapshot.upstreams.len().min(32),
    );
    for upstream in snapshot.upstreams.iter().take(32) {
        let line = format!(
            "- {}/{} state={} queued={} last_error={} last_success_at={}\n",
            upstream.platform,
            upstream.account,
            upstream.state.as_str(),
            upstream
                .queued
                .map_or_else(|| "unknown".to_owned(), |count| count.to_string()),
            upstream
                .last_error
                .map_or_else(|| "none".to_owned(), |kind| kind.as_str().to_owned()),
            upstream
                .last_success_at
                .map_or_else(|| "none".to_owned(), |value| value.to_string()),
        );
        if text.len().saturating_add(line.len()) > 8 * 1024 {
            break;
        }
        text.push_str(&line);
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Config,
        crypto::Crypto,
        state::{ChannelHandle, RouteKey},
    };
    use sqlx::sqlite::SqlitePoolOptions;

    async fn state() -> AppState {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("connect");
        sqlx::migrate!().run(&pool).await.expect("migrate");
        let state = AppState::new(Config::default(), pool, Crypto::from_key([7u8; 32]));
        state.health.mark_dispatcher_tick(now_ms());
        state
    }

    #[tokio::test]
    async fn snapshot_is_safe_and_reports_health() {
        let state = state().await;
        let key = RouteKey::new("mock", "public-alias");
        state.channels.write().await.insert(
            key.clone(),
            ChannelHandle {
                generation: 1,
                platform: key.platform.clone(),
                account: key.account.clone(),
                display_name: "Private display name".to_owned(),
                state: ChannelState::Online,
                tx: None,
                connected_at: now_ms(),
                last_seen_at: now_ms(),
                last_error: None,
                last_success_at: Some(now_ms()),
            },
        );

        let status = snapshot(&state).await;
        assert_eq!(status.database, "ok");
        assert_eq!(status.dispatcher, "ok");
        assert_eq!(status.upstream_health, "ok");
        assert_eq!(status.upstreams[0].account, "public-alias");
        assert_eq!(status.upstreams[0].queued, Some(0));

        let rendered = serde_json::to_string(&status).expect("serialize status");
        for forbidden in [
            state.instance_id.as_str(),
            "Private display name",
            "master.key",
            "client_token",
        ] {
            assert!(!rendered.contains(forbidden), "status leaked {forbidden}");
        }
        state.pool.close().await;
    }

    #[tokio::test]
    async fn snapshot_handles_database_failure() {
        let state = state().await;
        state.pool.close().await;
        let status = snapshot(&state).await;
        assert_eq!(status.database, "unavailable");
        assert_eq!(status.upstream_health, "unavailable");
        assert!(status.upstreams.is_empty());
    }

    #[tokio::test]
    async fn disabled_channels_do_not_degrade_upstream_health() {
        let state = state().await;
        let disabled_key = RouteKey::new("mock", "disabled");
        state.channels.write().await.insert(
            disabled_key.clone(),
            ChannelHandle {
                generation: 1,
                platform: disabled_key.platform.clone(),
                account: disabled_key.account.clone(),
                display_name: "disabled".to_owned(),
                state: ChannelState::Disabled,
                tx: None,
                connected_at: now_ms(),
                last_seen_at: now_ms(),
                last_error: None,
                last_success_at: None,
            },
        );
        let online_key = RouteKey::new("mock", "online");
        state.channels.write().await.insert(
            online_key.clone(),
            ChannelHandle {
                generation: 1,
                platform: online_key.platform.clone(),
                account: online_key.account.clone(),
                display_name: "online".to_owned(),
                state: ChannelState::Online,
                tx: None,
                connected_at: now_ms(),
                last_seen_at: now_ms(),
                last_error: None,
                last_success_at: None,
            },
        );

        assert_eq!(snapshot(&state).await.upstream_health, "ok");
        state
            .channels
            .write()
            .await
            .get_mut(&online_key)
            .unwrap()
            .state = ChannelState::Disabled;
        let status = snapshot(&state).await;
        assert_eq!(status.upstream_health, "unavailable");
        assert_eq!(status.upstreams.len(), 2);
        state.pool.close().await;
    }
}
