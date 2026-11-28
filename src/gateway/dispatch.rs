//! 出口任务调度：按账号租约选择节点、下发任务、处理超时重试与状态广播。

use std::time::Duration;

use serde_json::json;
use tokio::{sync::mpsc::error::TrySendError, task::JoinHandle};

use crate::{
    state::{AppState, GatewayEvent, NodeCommand},
    timeutil::now_ms,
};

/// 单次下发等待节点回执的最长时间（毫秒）。
const DISPATCH_TIMEOUT_MS: i64 = 30_000;
/// 账号租约时长（毫秒）；必须大于下发超时，避免在途任务被其他实例抢走。
const LEASE_TTL_MS: i64 = 120_000;
/// 单个任务最大下发尝试次数。
const MAX_ATTEMPTS: i64 = 3;
/// 每轮最多领取的任务数，避免单轮占用过久。
const BATCH_SIZE: i64 = 32;

/// 启动 dispatcher 后台循环；`server` 启动时调用一次即可。
pub fn spawn(state: AppState) -> JoinHandle<()> {
    tokio::spawn(async move {
        let tick_ms = state.config.gateway.dispatch_tick_ms.max(10);
        let mut interval = tokio::time::interval(Duration::from_millis(tick_ms));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tracing::info!(tick_ms, "gateway dispatcher started");
        loop {
            interval.tick().await;
            if let Err(err) = tick(&state).await {
                tracing::error!(error = %err, "gateway dispatcher tick failed");
            }
        }
    })
}

/// 一轮调度：先处理超时/过期任务，再领取到期 QUEUED 任务下发。
async fn tick(state: &AppState) -> anyhow::Result<()> {
    sweep_stale(state).await?;

    let now = now_ms();
    let jobs: Vec<DueJob> = sqlx::query_as(
        "SELECT id, tenant_id, account_id, target, attempts, payload_nonce, payload_ciphertext \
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
    tenant_id: String,
    account_id: String,
    target: String,
    attempts: i64,
    payload_nonce: Vec<u8>,
    payload_ciphertext: Vec<u8>,
}

/// 下发单个任务：解密 → 校验账号租约 → 投递 NodeCommand → 标记 DISPATCHED。
async fn dispatch_job(state: &AppState, job: DueJob) -> anyhow::Result<()> {
    let now = now_ms();
    let aad = format!("job:{}", job.id);
    let plaintext =
        match state
            .crypto
            .open(aad.as_bytes(), &job.payload_nonce, &job.payload_ciphertext)
        {
            Ok(value) => value,
            Err(err) => {
                tracing::error!(job_id = %job.id, error = %err, "job payload decrypt failed");
                fail_job(state, &job, "payload decrypt failed").await?;
                return Ok(());
            }
        };
    let payload: serde_json::Value = match serde_json::from_slice(&plaintext) {
        Ok(value) => value,
        Err(err) => {
            tracing::error!(job_id = %job.id, error = %err, "job payload is not JSON");
            fail_job(state, &job, "payload is not valid JSON").await?;
            return Ok(());
        }
    };

    let account: Option<(String, Option<String>, Option<i64>)> = sqlx::query_as(
        "SELECT platform, owner_node_id, lease_expires_at FROM channel_accounts WHERE id = ?",
    )
    .bind(&job.account_id)
    .fetch_optional(&state.pool)
    .await?;
    let Some((platform, owner_node_id, lease_expires_at)) = account else {
        fail_job(state, &job, "account not found").await?;
        return Ok(());
    };

    // 优先复用仍然有效且仍在线（有 WS 连接）的 owner。
    let mut owner = None;
    if let (Some(node_id), Some(expires_at)) = (owner_node_id, lease_expires_at)
        && expires_at > now
    {
        let online = state.nodes.read().await.contains_key(&node_id);
        if online {
            owner = Some(node_id);
        }
    }

    if owner.is_none() {
        let candidate = {
            let nodes = state.nodes.read().await;
            nodes
                .values()
                .filter(|handle| handle.platforms.iter().any(|item| item == &platform))
                .map(|handle| handle.node_id.clone())
                .min()
        };
        let Some(node_id) = candidate else {
            // 没有可承载该平台的在线节点：保持 QUEUED，等下一轮。
            return Ok(());
        };

        // 抢租约：只有租约为空或已过期时才允许更新。
        let acquired = sqlx::query(
            "UPDATE channel_accounts \
             SET owner_node_id = ?, lease_expires_at = ?, fencing_token = fencing_token + 1 \
             WHERE id = ? AND (owner_node_id IS NULL OR lease_expires_at IS NULL OR lease_expires_at < ?)",
        )
        .bind(&node_id)
        .bind(now + LEASE_TTL_MS)
        .bind(&job.account_id)
        .bind(now)
        .execute(&state.pool)
        .await?;
        if acquired.rows_affected() == 1 {
            owner = Some(node_id);
        } else {
            // 其他实例抢到了租约，重新读取有效 owner。
            let current: Option<(Option<String>, Option<i64>)> = sqlx::query_as(
                "SELECT owner_node_id, lease_expires_at FROM channel_accounts WHERE id = ?",
            )
            .bind(&job.account_id)
            .fetch_optional(&state.pool)
            .await?;
            if let Some((Some(node_id), Some(expires_at))) = current
                && expires_at > now
            {
                let online = state.nodes.read().await.contains_key(&node_id);
                if online {
                    owner = Some(node_id);
                }
            }
        }
    }

    let Some(node_id) = owner else {
        return Ok(());
    };
    let handle = state.nodes.read().await.get(&node_id).cloned();
    let Some(handle) = handle else {
        return Ok(());
    };

    let command = NodeCommand::Dispatch(json!({
        "type": "job.dispatch",
        "job_id": job.id,
        "account_id": job.account_id,
        "platform": platform,
        "target": job.target,
        "payload": payload,
        "attempts": job.attempts + 1,
    }));

    match handle.tx.try_send(command) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            tracing::warn!(node_id = %node_id, job_id = %job.id, "node queue full, keep job queued");
            return Ok(());
        }
        Err(TrySendError::Closed(_)) => {
            tracing::warn!(node_id = %node_id, "node channel closed, keep job queued");
            return Ok(());
        }
    }

    let updated = sqlx::query(
        "UPDATE outbound_jobs SET state = 'DISPATCHED', attempts = attempts + 1, updated_at = ? \
         WHERE id = ? AND state = 'QUEUED'",
    )
    .bind(now_ms())
    .bind(&job.id)
    .execute(&state.pool)
    .await?;
    if updated.rows_affected() == 1 {
        broadcast(state, &job.tenant_id, &job.id, "DISPATCHED", None);
    }
    Ok(())
}

/// 标记任务最终失败并广播。
async fn fail_job(state: &AppState, job: &DueJob, error: &str) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE outbound_jobs SET state = 'FAILED', last_error = ?, updated_at = ? WHERE id = ?",
    )
    .bind(error)
    .bind(now_ms())
    .bind(&job.id)
    .execute(&state.pool)
    .await?;
    broadcast(state, &job.tenant_id, &job.id, "FAILED", Some(error));
    Ok(())
}

/// 处理 DISPATCHED 超时重试与超过 TTL 的任务。
async fn sweep_stale(state: &AppState) -> anyhow::Result<()> {
    let now = now_ms();

    // 1. 下发超时：未到最大尝试次数则回到 QUEUED，否则 FAILED。
    let timed_out: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT id, tenant_id, attempts FROM outbound_jobs \
         WHERE state = 'DISPATCHED' AND updated_at <= ?",
    )
    .bind(now - DISPATCH_TIMEOUT_MS)
    .fetch_all(&state.pool)
    .await?;
    for (job_id, tenant_id, attempts) in timed_out {
        if attempts < MAX_ATTEMPTS {
            let result = sqlx::query(
                "UPDATE outbound_jobs \
                 SET state = 'QUEUED', next_attempt_at = ?, updated_at = ?, last_error = ? \
                 WHERE id = ? AND state = 'DISPATCHED'",
            )
            .bind(now)
            .bind(now)
            .bind("dispatch timeout, retry scheduled")
            .bind(&job_id)
            .execute(&state.pool)
            .await?;
            if result.rows_affected() == 1 {
                tracing::warn!(job_id = %job_id, "dispatch timed out, job requeued");
                broadcast(
                    state,
                    &tenant_id,
                    &job_id,
                    "QUEUED",
                    Some("dispatch timeout"),
                );
            }
        } else {
            let error = format!("dispatch timeout after {attempts} attempts");
            let result = sqlx::query(
                "UPDATE outbound_jobs SET state = 'FAILED', updated_at = ?, last_error = ? \
                 WHERE id = ? AND state = 'DISPATCHED'",
            )
            .bind(now)
            .bind(&error)
            .bind(&job_id)
            .execute(&state.pool)
            .await?;
            if result.rows_affected() == 1 {
                tracing::warn!(job_id = %job_id, "dispatch timed out, job failed");
                broadcast(state, &tenant_id, &job_id, "FAILED", Some(&error));
            }
        }
    }

    // 2. 超过 TTL 的任务标记 EXPIRED，不再下发。
    let expired: Vec<(String, String)> = sqlx::query_as(
        "SELECT id, tenant_id FROM outbound_jobs \
         WHERE expires_at <= ? AND state IN ('QUEUED', 'DISPATCHED')",
    )
    .bind(now)
    .fetch_all(&state.pool)
    .await?;
    for (job_id, tenant_id) in expired {
        let result = sqlx::query(
            "UPDATE outbound_jobs SET state = 'EXPIRED', updated_at = ?, last_error = ? \
             WHERE id = ? AND state IN ('QUEUED', 'DISPATCHED')",
        )
        .bind(now)
        .bind("expired before delivery")
        .bind(&job_id)
        .execute(&state.pool)
        .await?;
        if result.rows_affected() == 1 {
            tracing::warn!(job_id = %job_id, "job expired before delivery");
            broadcast(
                state,
                &tenant_id,
                &job_id,
                "EXPIRED",
                Some("expired before delivery"),
            );
        }
    }
    Ok(())
}

/// 广播任务状态变化，供客户端 WS 与 WebUI 订阅。
fn broadcast(
    state: &AppState,
    tenant_id: &str,
    job_id: &str,
    job_state: &str,
    error: Option<&str>,
) {
    let _ = state.events.send(GatewayEvent::JobUpdated {
        tenant_id: tenant_id.to_owned(),
        job_id: job_id.to_owned(),
        state: job_state.to_owned(),
        error: error.map(str::to_owned),
    });
}
