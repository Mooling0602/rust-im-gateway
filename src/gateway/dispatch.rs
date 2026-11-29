//! 出口任务调度：按 platform/account 投递到进程内通道 worker，处理超时重试与 TTL。

use std::{panic::AssertUnwindSafe, time::Duration};

use futures_util::FutureExt;
use tokio::{sync::mpsc::error::TrySendError, task::JoinHandle};
use uuid::Uuid;

use crate::{
    state::{AppState, ChannelCommand, ChannelState, GatewayEvent, RouteKey},
    timeutil::now_ms,
};

/// 单次下发等待通道回执的最长时间（毫秒）。
const DISPATCH_TIMEOUT_MS: i64 = 30_000;
/// 单个任务最大下发尝试次数。
const MAX_ATTEMPTS: i64 = 3;
/// 每轮最多领取的任务数，避免单轮占用过久。
const BATCH_SIZE: i64 = 32;
/// 路由暂不可用时推迟多久，避免老任务反复占满调度批次。
const ROUTE_RETRY_DELAY_MS: i64 = 5_000;

/// 启动 dispatcher 后台循环；`server` 启动时调用一次即可。
pub fn spawn(state: AppState) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let outcome = AssertUnwindSafe(dispatcher_loop(state.clone()))
                .catch_unwind()
                .await;
            match outcome {
                Ok(()) => tracing::error!("gateway dispatcher exited"),
                Err(_) => {
                    state.health.mark_dispatcher_failure();
                    tracing::error!("gateway dispatcher panicked; restarting");
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
}

/// dispatcher 的实际循环；panic 由外层捕获并重启。
async fn dispatcher_loop(state: AppState) {
    let tick_ms = state.config.gateway.dispatch_tick_ms.max(10);
    let mut interval = tokio::time::interval(Duration::from_millis(tick_ms));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tracing::info!(tick_ms, "gateway dispatcher started");
    loop {
        interval.tick().await;
        match tick(&state).await {
            Ok(()) => state.health.mark_dispatcher_tick(now_ms()),
            Err(err) => {
                state.health.mark_dispatcher_failure();
                tracing::error!(error = %err, "gateway dispatcher tick failed");
            }
        }
    }
}

/// 一轮调度：先收尾超时/过期任务，再领取到期 QUEUED 任务下发。
async fn tick(state: &AppState) -> anyhow::Result<()> {
    sweep_stale(state).await?;
    gc_terminal(state).await?;

    let now = now_ms();
    let jobs: Vec<DueJob> = sqlx::query_as(
        "SELECT id, client_token_id, platform, account, target, \
                payload_nonce, payload_ciphertext, attempts \
         FROM outbound_jobs \
         WHERE state = 'QUEUED' AND next_attempt_at <= ? AND expires_at > ? \
         ORDER BY created_at LIMIT ?",
    )
    .bind(now)
    .bind(now)
    .bind(BATCH_SIZE)
    .fetch_all(&state.pool)
    .await?;

    for job in jobs {
        if let Err(err) = dispatch_job(state, job).await {
            tracing::error!(error = %err, "dispatch job failed");
        }
    }
    Ok(())
}

/// 到期待下发的任务。
#[derive(sqlx::FromRow)]
struct DueJob {
    id: String,
    client_token_id: String,
    platform: String,
    account: String,
    target: String,
    payload_nonce: Vec<u8>,
    payload_ciphertext: Vec<u8>,
    attempts: i64,
}

/// 下发单个任务：查路由 → claim → 解密 → 投递 worker。
///
/// claim 必须在 `try_send` 之前完成，否则 worker 可能比 dispatcher 的
/// `DISPATCHED` 更新更早返回，导致结果被 `state='DISPATCHED'` 条件丢弃。
async fn dispatch_job(state: &AppState, job: DueJob) -> anyhow::Result<()> {
    let DueJob {
        id,
        client_token_id,
        platform,
        account,
        target,
        payload_nonce,
        payload_ciphertext,
        attempts,
    } = job;

    let key = RouteKey::new(&platform, &account);
    let Some(handle) = state.channels.read().await.get(&key).cloned() else {
        defer_unavailable(state, &id).await?;
        return Ok(());
    };
    if handle.state != ChannelState::Online {
        defer_unavailable(state, &id).await?;
        return Ok(());
    }
    let Some(tx) = handle.tx else {
        defer_unavailable(state, &id).await?;
        return Ok(());
    };

    let now = now_ms();
    let dispatch_token = Uuid::now_v7().to_string();
    let claimed = sqlx::query(
        "UPDATE outbound_jobs SET state = 'DISPATCHED', attempts = attempts + 1, \
         dispatch_token = ?, updated_at = ? \
         WHERE id = ? AND state = 'QUEUED' AND attempts = ?",
    )
    .bind(&dispatch_token)
    .bind(now)
    .bind(&id)
    .bind(attempts)
    .execute(&state.pool)
    .await?;
    if claimed.rows_affected() != 1 {
        return Ok(());
    }
    let attempt = attempts.saturating_add(1);

    let aad = format!("job:{id}");
    let payload = match state
        .crypto
        .open(aad.as_bytes(), &payload_nonce, &payload_ciphertext)
    {
        Ok(value) => value,
        Err(err) => {
            tracing::error!(job_id = %id, error = %err, "job payload decrypt failed");
            fail_job(
                state,
                &id,
                &client_token_id,
                attempt,
                &dispatch_token,
                "payload decrypt failed",
            )
            .await?;
            return Ok(());
        }
    };

    // claim 成功后才广播 DISPATCHED；worker 此时尚未拿到命令。
    broadcast(state, &client_token_id, &id, "DISPATCHED", None);

    match tx.try_send(ChannelCommand::Send {
        job_id: id.clone(),
        client_token_id: client_token_id.clone(),
        dispatch_token: dispatch_token.clone(),
        target,
        payload,
    }) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            restore_queued(
                state,
                &id,
                &client_token_id,
                attempt,
                &dispatch_token,
                "channel queue full",
            )
            .await?;
        }
        Err(TrySendError::Closed(_)) => {
            restore_queued(
                state,
                &id,
                &client_token_id,
                attempt,
                &dispatch_token,
                "channel worker closed",
            )
            .await?;
        }
    }
    Ok(())
}

/// 路由暂不可用时推迟任务，避免队首的不可用路由长期占满调度批次。
async fn defer_unavailable(state: &AppState, job_id: &str) -> anyhow::Result<()> {
    let next_attempt_at = now_ms().saturating_add(ROUTE_RETRY_DELAY_MS);
    sqlx::query(
        "UPDATE outbound_jobs SET next_attempt_at = ? \
         WHERE id = ? AND state = 'QUEUED'",
    )
    .bind(next_attempt_at)
    .bind(job_id)
    .execute(&state.pool)
    .await?;
    Ok(())
}

/// 入队失败时把已 claim 的任务放回 QUEUED，并撤销本次 attempts 计数。
async fn restore_queued(
    state: &AppState,
    job_id: &str,
    client_token_id: &str,
    attempt: i64,
    dispatch_token: &str,
    reason: &str,
) -> anyhow::Result<()> {
    let now = now_ms();
    let result = sqlx::query(
        "UPDATE outbound_jobs SET state = 'QUEUED', attempts = attempts - 1, dispatch_token = '', \
         next_attempt_at = ?, updated_at = ?, last_error = ? \
         WHERE id = ? AND state = 'DISPATCHED' AND attempts = ? AND dispatch_token = ?",
    )
    .bind(now)
    .bind(now)
    .bind(reason)
    .bind(job_id)
    .bind(attempt)
    .bind(dispatch_token)
    .execute(&state.pool)
    .await?;
    if result.rows_affected() == 1 {
        tracing::warn!(job_id = %job_id, reason, "dispatch requeued");
        broadcast(state, client_token_id, job_id, "QUEUED", Some(reason));
    } else {
        tracing::error!(job_id = %job_id, attempt, "failed to restore claimed job");
    }
    Ok(())
}

/// 标记任务最终失败并广播。
async fn fail_job(
    state: &AppState,
    job_id: &str,
    client_token_id: &str,
    attempt: i64,
    dispatch_token: &str,
    error: &str,
) -> anyhow::Result<()> {
    let result = sqlx::query(
        "UPDATE outbound_jobs SET state = 'FAILED', last_error = ?, updated_at = ?, \
         payload_nonce = ?, payload_ciphertext = ?, dispatch_token = '' \
         WHERE id = ? AND state = 'DISPATCHED' AND attempts = ? AND dispatch_token = ?",
    )
    .bind(error)
    .bind(now_ms())
    .bind(Vec::<u8>::new())
    .bind(Vec::<u8>::new())
    .bind(job_id)
    .bind(attempt)
    .bind(dispatch_token)
    .execute(&state.pool)
    .await?;
    if result.rows_affected() == 1 {
        broadcast(state, client_token_id, job_id, "FAILED", Some(error));
    } else {
        tracing::debug!(job_id = %job_id, attempt, "job failure ignored; job moved on");
    }
    Ok(())
}

/// 处理 DISPATCHED 超时重试与超过 TTL 的任务。
async fn sweep_stale(state: &AppState) -> anyhow::Result<()> {
    let now = now_ms();

    // 1. 下发超时：未到最大尝试次数则回到 QUEUED，否则 FAILED。
    let timed_out: Vec<(String, String, i64, String)> = sqlx::query_as(
        "SELECT id, client_token_id, attempts, dispatch_token FROM outbound_jobs \
         WHERE state = 'DISPATCHED' AND updated_at <= ?",
    )
    .bind(now - DISPATCH_TIMEOUT_MS)
    .fetch_all(&state.pool)
    .await?;
    for (job_id, client_token_id, attempts, dispatch_token) in timed_out {
        if attempts < MAX_ATTEMPTS {
            let result = sqlx::query(
                "UPDATE outbound_jobs \
                 SET state = 'QUEUED', next_attempt_at = ?, updated_at = ?, last_error = ?, \
                 dispatch_token = '' \
                 WHERE id = ? AND state = 'DISPATCHED' AND attempts = ? AND dispatch_token = ?",
            )
            .bind(now)
            .bind(now)
            .bind("dispatch timeout, retry scheduled")
            .bind(&job_id)
            .bind(attempts)
            .bind(&dispatch_token)
            .execute(&state.pool)
            .await?;
            if result.rows_affected() == 1 {
                tracing::warn!(job_id = %job_id, "dispatch timed out, job requeued");
                broadcast(
                    state,
                    &client_token_id,
                    &job_id,
                    "QUEUED",
                    Some("dispatch timeout"),
                );
            }
        } else {
            let error = format!("dispatch timeout after {attempts} attempts");
            let result = sqlx::query(
                "UPDATE outbound_jobs SET state = 'FAILED', updated_at = ?, last_error = ?, \
                 payload_nonce = ?, payload_ciphertext = ?, dispatch_token = '' \
                 WHERE id = ? AND state = 'DISPATCHED' AND attempts = ? AND dispatch_token = ?",
            )
            .bind(now)
            .bind(&error)
            .bind(Vec::<u8>::new())
            .bind(Vec::<u8>::new())
            .bind(&job_id)
            .bind(attempts)
            .bind(&dispatch_token)
            .execute(&state.pool)
            .await?;
            if result.rows_affected() == 1 {
                tracing::warn!(job_id = %job_id, "dispatch timed out, job failed");
                broadcast(state, &client_token_id, &job_id, "FAILED", Some(&error));
            }
        }
    }

    // 2. 超过 TTL 的任务标记 EXPIRED，不再下发。
    let expired: Vec<(String, String)> = sqlx::query_as(
        "SELECT id, client_token_id FROM outbound_jobs \
         WHERE expires_at <= ? AND state IN ('QUEUED', 'DISPATCHED')",
    )
    .bind(now)
    .fetch_all(&state.pool)
    .await?;
    for (job_id, client_token_id) in expired {
        let result = sqlx::query(
            "UPDATE outbound_jobs SET state = 'EXPIRED', updated_at = ?, last_error = ?, \
             payload_nonce = ?, payload_ciphertext = ?, dispatch_token = '' \
             WHERE id = ? AND state IN ('QUEUED', 'DISPATCHED') AND expires_at <= ?",
        )
        .bind(now)
        .bind("expired before delivery")
        .bind(Vec::<u8>::new())
        .bind(Vec::<u8>::new())
        .bind(&job_id)
        .bind(now)
        .execute(&state.pool)
        .await?;
        if result.rows_affected() == 1 {
            tracing::warn!(job_id = %job_id, "job expired before delivery");
            broadcast(
                state,
                &client_token_id,
                &job_id,
                "EXPIRED",
                Some("expired before delivery"),
            );
        }
    }
    Ok(())
}

/// 删除超过终态保留窗口的终态任务。
async fn gc_terminal(state: &AppState) -> anyhow::Result<()> {
    let now = now_ms();
    let retention_ms = state
        .config
        .gateway
        .terminal_retention_secs
        .max(0)
        .saturating_mul(1_000);
    let cutoff = now.saturating_sub(retention_ms);
    let result = sqlx::query(
        "DELETE FROM outbound_jobs \
         WHERE state IN ('SENT', 'FAILED', 'EXPIRED') AND updated_at <= ?",
    )
    .bind(cutoff)
    .execute(&state.pool)
    .await?;
    if result.rows_affected() > 0 {
        tracing::debug!(rows = result.rows_affected(), "terminal jobs collected");
    }
    Ok(())
}

/// 广播任务状态变化，供客户端 WS 与 WebUI 订阅。
pub(crate) fn broadcast(
    state: &AppState,
    client_token_id: &str,
    job_id: &str,
    job_state: &str,
    error: Option<&str>,
) {
    let _ = state.events.send(GatewayEvent::JobUpdated {
        client_token_id: client_token_id.to_owned(),
        job_id: job_id.to_owned(),
        state: job_state.to_owned(),
        error: error.map(str::to_owned),
    });
}
