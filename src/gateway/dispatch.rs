//! 出口任务调度：按 platform/account 投递到进程内通道 worker，处理超时重试与 TTL。

use std::{panic::AssertUnwindSafe, time::Duration};

use futures_util::FutureExt;
use sqlx::{QueryBuilder, Sqlite};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::{
    state::{AppState, ChannelCommand, ChannelSendError, ChannelState, GatewayEvent, RouteKey},
    timeutil::now_ms,
};

/// 单次下发等待通道回执的最长时间（毫秒）。
const DISPATCH_TIMEOUT_MS: i64 = 30_000;
/// 发送超时大于默认领取超时时，给 worker 回写结果留出的余量。
const DISPATCH_TIMEOUT_GRACE_MS: i64 = 5_000;
/// 单个任务最大下发尝试次数。
const MAX_ATTEMPTS: i64 = 3;
/// 每轮最多领取的任务数，避免单轮占用过久。
const BATCH_SIZE: i64 = 32;
/// 路由暂不可用或队列已满时的基础退避；必须长于调度周期，避免同一批任务反复占满下一轮。
const RETRY_DELAY_MS: i64 = 5_000;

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
    let mut route_cursor = None;
    loop {
        interval.tick().await;
        match tick(&state, &mut route_cursor).await {
            Ok(()) => state.health.mark_dispatcher_tick(now_ms()),
            Err(err) => {
                state.health.mark_dispatcher_failure();
                tracing::error!(error = %err, "gateway dispatcher tick failed");
            }
        }
    }
}

/// 一轮调度：先收尾超时/过期任务，再领取到期 QUEUED 任务下发。
async fn tick(state: &AppState, route_cursor: &mut Option<RouteKey>) -> anyhow::Result<()> {
    sweep_stale(state).await?;
    gc_terminal(state).await?;

    let now = now_ms();
    let jobs = due_jobs(state, now, route_cursor.as_ref()).await?;
    let next_cursor = jobs
        .last()
        .map(|job| RouteKey::new(job.platform.clone(), job.account.clone()));

    let selected = jobs.len();
    let mut failed = 0;
    for job in jobs {
        if let Err(err) = dispatch_job(state, job).await {
            failed += 1;
            tracing::error!(error = %err, "dispatch job failed");
        }
    }
    if next_cursor.is_some() {
        *route_cursor = next_cursor;
    }
    ensure_batch_progress(selected, failed)
}

/// 按路由轮次领取到期任务，并保留全局批次上限。
///
/// 只领取当前在线路由；先按 `route_rank` 让每条路由取一条，有积压的路由
/// 再使用剩余名额。`route_cursor` 让下一轮从上一轮最后一条路由之后开始，
/// 避免处于队首的低优先级路由要等所有积压清空才获选。`LIMIT` 保证全局不超额。
async fn due_jobs(
    state: &AppState,
    now: i64,
    route_cursor: Option<&RouteKey>,
) -> anyhow::Result<Vec<DueJob>> {
    let mut online: Vec<(String, String)> = {
        let channels = state.channels.read().await;
        channels
            .values()
            .filter(|handle| handle.state == ChannelState::Online && handle.tx.is_some())
            .map(|handle| (handle.platform.clone(), handle.account.clone()))
            .collect()
    };
    if online.is_empty() {
        return Ok(Vec::new());
    }
    online.sort();
    if let Some(cursor) = route_cursor
        && let Some(index) = online.iter().position(|(platform, account)| {
            platform == &cursor.platform && account == &cursor.account
        })
    {
        let len = online.len();
        online.rotate_left((index + 1) % len);
    }

    let mut query =
        QueryBuilder::<Sqlite>::new("WITH routes(platform, account, route_order) AS (VALUES ");
    for (index, (platform, account)) in online.iter().enumerate() {
        if index > 0 {
            query.push(", ");
        }
        query
            .push("(")
            .push_bind(platform)
            .push(", ")
            .push_bind(account)
            .push(", ")
            .push_bind(i64::try_from(index).unwrap_or(i64::MAX));
        query.push(")");
    }
    query.push(
        "), due AS (SELECT j.id, j.client_token_id, j.platform, j.account, j.target, \
                j.payload_nonce, j.payload_ciphertext, j.attempts, j.next_attempt_at, \
                j.created_at, r.route_order, \
                ROW_NUMBER() OVER (PARTITION BY j.platform, j.account \
                    ORDER BY j.next_attempt_at, j.created_at, j.id) AS route_rank \
         FROM outbound_jobs j \
         JOIN routes r ON r.platform = j.platform AND r.account = j.account \
         WHERE j.state = 'QUEUED' AND j.next_attempt_at <= ",
    );
    query.push_bind(now);
    query.push(" AND j.expires_at > ").push_bind(now);
    query.push(
        ") SELECT id, client_token_id, platform, account, target, \
                payload_nonce, payload_ciphertext, attempts \
         FROM due ORDER BY route_rank, route_order, next_attempt_at, created_at, id LIMIT ",
    );
    query.push_bind(BATCH_SIZE);

    Ok(query
        .build_query_as::<DueJob>()
        .fetch_all(&state.pool)
        .await?)
}

/// 全批任务都失败才让 dispatcher 不健康；单条坏任务仍需与其他任务隔离。
fn ensure_batch_progress(selected: usize, failed: usize) -> anyhow::Result<()> {
    if selected > 0 && failed == selected {
        anyhow::bail!("all {selected} due jobs failed to dispatch");
    }
    Ok(())
}

/// 退避至少跨过两个调度周期，慢周期下也不会在下一轮立即重选同一批任务。
fn retry_delay_ms(tick_ms: u64) -> i64 {
    let tick_ms = i64::try_from(tick_ms).unwrap_or(i64::MAX);
    RETRY_DELAY_MS.max(tick_ms.saturating_mul(2))
}

/// 领取超时必须覆盖单次发送超时，否则慢发送会被扫描器提前标为失败。
fn dispatch_timeout_ms(state: &AppState) -> i64 {
    let send_timeout_ms =
        i64::try_from(state.config.gateway.channel_send_timeout_ms).unwrap_or(i64::MAX);
    DISPATCH_TIMEOUT_MS.max(send_timeout_ms.saturating_add(DISPATCH_TIMEOUT_GRACE_MS))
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

/// 下发单个任务：准入预检 → claim → 复核代次 → 解密 → 投递 worker。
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
    let handle = state.channels.read().await.get(&key).cloned();
    let adapter = state.channel_adapters.read().await.get(&key).cloned();
    let Some(handle) = handle else {
        defer_unavailable(state, &id).await?;
        return Ok(());
    };
    if handle.state != ChannelState::Online {
        defer_unavailable(state, &id).await?;
        return Ok(());
    }
    let Some(_tx) = handle.tx else {
        defer_unavailable(state, &id).await?;
        return Ok(());
    };

    if let Some((generation, adapter)) = adapter {
        if generation != handle.generation {
            defer_unavailable(state, &id).await?;
            return Ok(());
        }
        if let Some(delay) = adapter.admission(&target).await {
            defer_admission(state, &id, delay).await?;
            return Ok(());
        }
    }

    let now = now_ms();
    let dispatch_token = Uuid::now_v7().to_string();
    let claimed = sqlx::query(
        "UPDATE outbound_jobs SET state = 'DISPATCHED', attempts = attempts + 1, \
         dispatch_token = ?, updated_at = ?, send_started_at = 0 \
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

    // claim 与投递之间路由可能已换绑；旧代次必须撤销本次领取，不能把任务
    // 交给仍在关闭的旧发送端，也不能把新代次的任务错误标成已领取。
    let current = state.channels.read().await.get(&key).cloned();
    let Some(_current) = current.filter(|current| {
        current.generation == handle.generation
            && current.state == ChannelState::Online
            && current.tx.is_some()
    }) else {
        restore_queued(
            state,
            &id,
            &client_token_id,
            attempt,
            &dispatch_token,
            "route generation changed before dispatch",
        )
        .await?;
        return Ok(());
    };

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

    let command = ChannelCommand::Send {
        generation: handle.generation,
        job_id: id.clone(),
        client_token_id: client_token_id.clone(),
        dispatch_token: dispatch_token.clone(),
        target,
        payload,
    };
    let sent = {
        let channels = match state.channels.try_read() {
            Ok(channels) => channels,
            Err(_) => {
                restore_queued(
                    state,
                    &id,
                    &client_token_id,
                    attempt,
                    &dispatch_token,
                    "channel registry busy before dispatch",
                )
                .await?;
                return Ok(());
            }
        };
        state
            .channel_admission
            .try_send(&key, handle.generation, &channels, command)
    };
    match sent {
        Ok(()) => {}
        Err(ChannelSendError::Full) => {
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
        Err(ChannelSendError::Closed) => {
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

/// 准入等待不改变任务状态、attempts 或发送标记。
async fn defer_admission(state: &AppState, job_id: &str, delay: Duration) -> anyhow::Result<()> {
    let delay_ms = i64::try_from(delay.as_millis()).unwrap_or(i64::MAX);
    let now = now_ms();
    sqlx::query(
        "UPDATE outbound_jobs SET next_attempt_at = ?, updated_at = ? \
         WHERE id = ? AND state = 'QUEUED'",
    )
    .bind(now.saturating_add(delay_ms))
    .bind(now)
    .bind(job_id)
    .execute(&state.pool)
    .await?;
    Ok(())
}

/// 路由暂不可用时推迟任务，避免队首的不可用路由长期占满调度批次。
async fn defer_unavailable(state: &AppState, job_id: &str) -> anyhow::Result<()> {
    let next_attempt_at =
        now_ms().saturating_add(retry_delay_ms(state.config.gateway.dispatch_tick_ms));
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
pub(crate) async fn restore_queued(
    state: &AppState,
    job_id: &str,
    client_token_id: &str,
    attempt: i64,
    dispatch_token: &str,
    reason: &str,
) -> anyhow::Result<()> {
    let now = now_ms();
    let next_attempt_at = now.saturating_add(retry_delay_ms(state.config.gateway.dispatch_tick_ms));
    let result = sqlx::query(
        "UPDATE outbound_jobs SET state = 'QUEUED', attempts = attempts - 1, dispatch_token = '', \
         next_attempt_at = ?, updated_at = ?, last_error = ?, send_started_at = 0 \
        WHERE id = ? AND state = 'DISPATCHED' AND attempts = ? AND dispatch_token = ?",
    )
    .bind(next_attempt_at)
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
         payload_nonce = ?, payload_ciphertext = ?, dispatch_token = '', send_started_at = 0 \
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
pub(crate) async fn sweep_stale(state: &AppState) -> anyhow::Result<()> {
    let now = now_ms();

    // 1. 下发超时：未开始发送的领取按次数回队或失败；已开始发送的结果未知，
    //    不能安全地自动重发，一律 FAILED 提示幂等重发。
    let timed_out: Vec<(String, String, i64, String, i64)> = sqlx::query_as(
        "SELECT id, client_token_id, attempts, dispatch_token, send_started_at \
         FROM outbound_jobs WHERE state = 'DISPATCHED' AND updated_at <= ?",
    )
    .bind(now - dispatch_timeout_ms(state))
    .fetch_all(&state.pool)
    .await?;
    for (job_id, client_token_id, attempts, dispatch_token, send_started) in timed_out {
        if send_started == 0 && attempts < MAX_ATTEMPTS {
            let result = sqlx::query(
                "UPDATE outbound_jobs \
                 SET state = 'QUEUED', next_attempt_at = ?, updated_at = ?, last_error = ?, \
                 dispatch_token = '', send_started_at = 0 \
                WHERE id = ? AND state = 'DISPATCHED' AND attempts = ? AND dispatch_token = ? \
                   AND send_started_at = 0",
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
        } else if send_started > 0 {
            // 已开始发送：结果未知，迟到的成功回执也不能落库，标记 FAILED
            // 提示幂等重发；WHERE 复核标记，避免覆盖刚落笔的发送起点。
            let error =
                "delivery timed out after send started; resend with the same idempotency key";
            let result = sqlx::query(
                "UPDATE outbound_jobs SET state = 'FAILED', updated_at = ?, last_error = ?, \
                 payload_nonce = ?, payload_ciphertext = ?, dispatch_token = '', send_started_at = 0 \
                 WHERE id = ? AND state = 'DISPATCHED' AND attempts = ? AND dispatch_token = ? \
                    AND send_started_at > 0",
            )
            .bind(now)
            .bind(error)
            .bind(Vec::<u8>::new())
            .bind(Vec::<u8>::new())
            .bind(&job_id)
            .bind(attempts)
            .bind(&dispatch_token)
            .execute(&state.pool)
            .await?;
            if result.rows_affected() == 1 {
                tracing::warn!(job_id = %job_id, "dispatch timed out, job failed");
                broadcast(state, &client_token_id, &job_id, "FAILED", Some(error));
            }
        } else {
            // 未开始发送且到了尝试上限：普通超时失败；WHERE 复核发送标记，
            // worker 在扫描间隙标记并发送时，这条更新必须让位。
            let error = format!("dispatch timeout after {attempts} attempts");
            let result = sqlx::query(
                "UPDATE outbound_jobs SET state = 'FAILED', updated_at = ?, last_error = ?, \
                 payload_nonce = ?, payload_ciphertext = ?, dispatch_token = '', send_started_at = 0 \
                 WHERE id = ? AND state = 'DISPATCHED' AND attempts = ? AND dispatch_token = ? \
                    AND send_started_at = 0",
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

    // 2. 超过 TTL 的 QUEUED，以及尚未调用上游的 DISPATCHED，标记 EXPIRED。
    //    已开始发送的 DISPATCHED 继续等待有界超时，不能提前清掉领取令牌：
    //    否则客户端可用同一幂等键重开，而第一次请求仍可能被上游接受。
    let expired: Vec<(String, String)> = sqlx::query_as(
        "SELECT id, client_token_id FROM outbound_jobs \
         WHERE expires_at <= ? AND \
         (state = 'QUEUED' OR (state = 'DISPATCHED' AND send_started_at = 0))",
    )
    .bind(now)
    .fetch_all(&state.pool)
    .await?;
    for (job_id, client_token_id) in expired {
        let result = sqlx::query(
            "UPDATE outbound_jobs SET state = 'EXPIRED', updated_at = ?, last_error = ?, \
             payload_nonce = ?, payload_ciphertext = ?, dispatch_token = '', send_started_at = 0 \
             WHERE id = ? AND state IN ('QUEUED', 'DISPATCHED') AND expires_at <= ? \
             AND (state = 'QUEUED' OR send_started_at = 0)",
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

/// worker 确认上游接受或明确失败后落终态；dispatch_token 防止旧回执覆盖新领取。
pub(crate) async fn finish_claimed_job(
    state: &AppState,
    job_id: &str,
    client_token_id: &str,
    dispatch_token: &str,
    job_state: &str,
    error: Option<&str>,
) -> anyhow::Result<()> {
    let updated = sqlx::query(
        "UPDATE outbound_jobs SET state = ?, last_error = ?, updated_at = ?, \
         payload_nonce = ?, payload_ciphertext = ?, dispatch_token = '', send_started_at = 0 \
         WHERE id = ? AND state = 'DISPATCHED' AND dispatch_token = ?",
    )
    .bind(job_state)
    .bind(error)
    .bind(now_ms())
    .bind(Vec::<u8>::new())
    .bind(Vec::<u8>::new())
    .bind(job_id)
    .bind(dispatch_token)
    .execute(&state.pool)
    .await?;
    if updated.rows_affected() == 1 {
        broadcast(state, client_token_id, job_id, job_state, error);
    } else {
        tracing::debug!(job_id = %job_id, "channel result ignored; job moved on");
    }
    Ok(())
}

/// 可安全重试的发送结果回队；保留本次 attempt，避免无限重试。
pub(crate) async fn retry_claimed_job(
    state: &AppState,
    job_id: &str,
    client_token_id: &str,
    attempt: i64,
    dispatch_token: &str,
    error: &str,
    retry_after: Option<Duration>,
) -> anyhow::Result<()> {
    let now = now_ms();
    if attempt >= MAX_ATTEMPTS {
        let detail = format!("{error}; delivery failed after {attempt} attempts");
        return finish_claimed_job(
            state,
            job_id,
            client_token_id,
            dispatch_token,
            "FAILED",
            Some(&detail),
        )
        .await;
    }
    let delay = retry_after
        .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or_else(|| retry_delay_ms(state.config.gateway.dispatch_tick_ms));
    let next_attempt_at = now.saturating_add(delay);
    let updated = sqlx::query(
        "UPDATE outbound_jobs SET state = 'QUEUED', next_attempt_at = ?, updated_at = ?, \
         last_error = ?, dispatch_token = '', send_started_at = 0 \
         WHERE id = ? AND state = 'DISPATCHED' AND dispatch_token = ?",
    )
    .bind(next_attempt_at)
    .bind(now)
    .bind(error)
    .bind(job_id)
    .bind(dispatch_token)
    .execute(&state.pool)
    .await?;
    if updated.rows_affected() == 1 {
        tracing::warn!(job_id = %job_id, error, "channel send retry scheduled");
        broadcast(state, client_token_id, job_id, "QUEUED", Some(error));
    } else {
        tracing::debug!(job_id = %job_id, "channel retry ignored; job moved on");
    }
    Ok(())
}

/// 启动时恢复上一进程遗留的在途任务，返回（FAILED 数，回队数）。
///
/// 已交给上游（`send_started_at > 0`）的任务结果未知，不能安全地自动重试：
/// 标记 FAILED 并提示客户端用相同幂等键重发，服务端复用原 job_id 原地重开。
/// 仍停留在通道队列里、确定未发送的任务直接回 QUEUED 自动重试。
/// 旧版本可能在失败后重开时留下 `QUEUED + send_started_at > 0`；QUEUED 没有
/// 有效领取，启动时清除这类残留标记，避免它永远跳过 TTL 扫描。
pub async fn recover_interrupted_jobs(pool: &sqlx::SqlitePool) -> anyhow::Result<(u64, u64)> {
    let now = now_ms();
    let failed = sqlx::query(
        "UPDATE outbound_jobs SET state = 'FAILED', \
         last_error = 'gateway restarted while the delivery was in flight; \
         resend with the same idempotency key to retry', \
         updated_at = ?, payload_nonce = ?, payload_ciphertext = ?, \
         dispatch_token = '', send_started_at = 0 \
         WHERE state = 'DISPATCHED' AND send_started_at > 0",
    )
    .bind(now)
    .bind(Vec::<u8>::new())
    .bind(Vec::<u8>::new())
    .execute(pool)
    .await?
    .rows_affected();
    let requeued = sqlx::query(
        "UPDATE outbound_jobs SET state = 'QUEUED', attempts = attempts - 1, \
         next_attempt_at = ?, updated_at = ?, \
         last_error = 'gateway restarted before send; requeued', \
         dispatch_token = '', send_started_at = 0 \
         WHERE state = 'DISPATCHED' AND send_started_at = 0",
    )
    .bind(now)
    .bind(now)
    .execute(pool)
    .await?
    .rows_affected();
    let normalized = sqlx::query(
        "UPDATE outbound_jobs SET dispatch_token = '', send_started_at = 0 \
         WHERE state = 'QUEUED' AND send_started_at > 0",
    )
    .execute(pool)
    .await?
    .rows_affected();
    if normalized > 0 {
        tracing::warn!(normalized, "cleared legacy send markers from queued jobs");
    }
    Ok((failed, requeued))
}

/// 只恢复一个已完全停止的旧路由代次，绝不触碰其他路由的领取。
pub async fn recover_route_jobs(
    pool: &sqlx::SqlitePool,
    key: &RouteKey,
) -> anyhow::Result<(u64, u64)> {
    let now = now_ms();
    let failed = sqlx::query(
        "UPDATE outbound_jobs SET state = 'FAILED', \
         last_error = 'channel stopped after delivery started; \
         resend with the same idempotency key to retry', \
         updated_at = ?, payload_nonce = ?, payload_ciphertext = ?, \
         dispatch_token = '', send_started_at = 0 \
         WHERE platform = ? AND account = ? AND state = 'DISPATCHED' AND send_started_at > 0",
    )
    .bind(now)
    .bind(Vec::<u8>::new())
    .bind(Vec::<u8>::new())
    .bind(&key.platform)
    .bind(&key.account)
    .execute(pool)
    .await?
    .rows_affected();
    let requeued = sqlx::query(
        "UPDATE outbound_jobs SET state = 'QUEUED', attempts = MAX(0, attempts - 1), \
         next_attempt_at = ?, updated_at = ?, \
         last_error = 'channel stopped before send; requeued', \
         dispatch_token = '', send_started_at = 0 \
         WHERE platform = ? AND account = ? AND state = 'DISPATCHED' AND send_started_at = 0",
    )
    .bind(now)
    .bind(now)
    .bind(&key.platform)
    .bind(&key.account)
    .execute(pool)
    .await?
    .rows_affected();
    Ok((failed, requeued))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Config,
        crypto::Crypto,
        state::{ChannelHandle, ChannelState, RouteKey},
    };
    use anyhow::Result;
    use sqlx::sqlite::SqlitePoolOptions;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn route_recovery_preserves_other_routes_and_queued_jobs() -> Result<()> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::migrate!().run(&pool).await?;
        let now = now_ms();
        sqlx::query(
            "INSERT INTO client_tokens (id, name, token_hash, created_at) \
             VALUES ('recovery-token', 'test', 'hash', ?)",
        )
        .bind(now)
        .execute(&pool)
        .await?;
        for (id, platform, account, state, started, nonce) in [
            ("target-started", "qq", "a", "DISPATCHED", 1, vec![1u8]),
            ("target-queued-claim", "qq", "a", "DISPATCHED", 0, vec![2u8]),
            ("target-already-queued", "qq", "a", "QUEUED", 0, vec![3u8]),
            ("other-started", "mock", "b", "DISPATCHED", 1, vec![4u8]),
        ] {
            sqlx::query(
                "INSERT INTO outbound_jobs \
                 (id, client_token_id, platform, account, idempotency_key, target, \
                  payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
                  created_at, updated_at, expires_at, dispatch_token, send_started_at) \
                 VALUES (?, 'recovery-token', ?, ?, ?, 'chat', ?, x'aa', ?, 1, 0, ?, ?, ?, ?, ?)",
            )
            .bind(id)
            .bind(platform)
            .bind(account)
            .bind(id)
            .bind(&nonce)
            .bind(state)
            .bind(now)
            .bind(now)
            .bind(now + 60_000)
            .bind(format!("token-{id}"))
            .bind(started)
            .execute(&pool)
            .await?;
        }

        let (failed, requeued) = recover_route_jobs(&pool, &RouteKey::new("qq", "a")).await?;
        assert_eq!((failed, requeued), (1, 1));

        let target: Vec<(String, String, i64, Vec<u8>)> = sqlx::query_as(
            "SELECT state, dispatch_token, send_started_at, payload_nonce \
             FROM outbound_jobs WHERE platform = 'qq' AND account = 'a' ORDER BY id",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(target.len(), 3);
        let started = target
            .iter()
            .find(|row| row.0 == "FAILED")
            .expect("started delivery must fail closed");
        assert!(started.3.is_empty());
        let unstarted = target
            .iter()
            .find(|row| row.3 == vec![2])
            .expect("unstarted claim must retain ciphertext");
        assert_eq!(unstarted.0, "QUEUED");
        let queued = target
            .iter()
            .find(|row| row.3 == vec![3])
            .expect("existing queued job must remain");
        assert_eq!(queued.0, "QUEUED");
        assert!(started.1.is_empty() && started.2 == 0);
        assert!(unstarted.1.is_empty() && unstarted.2 == 0);
        assert_eq!(queued.1, "token-target-already-queued");
        assert_eq!(queued.2, 0);

        let other: (String, String, i64, Vec<u8>) = sqlx::query_as(
            "SELECT state, dispatch_token, send_started_at, payload_nonce \
             FROM outbound_jobs WHERE id = 'other-started'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(other.0, "DISPATCHED");
        assert_eq!(other.1, "token-other-started");
        assert_eq!(other.2, 1);
        assert_eq!(other.3, vec![4]);
        pool.close().await;
        Ok(())
    }

    #[test]
    fn retry_delay_is_longer_than_a_slow_tick() {
        assert_eq!(retry_delay_ms(25), RETRY_DELAY_MS);
        assert!(retry_delay_ms(6_000) > 6_000);
    }

    #[tokio::test]
    async fn dispatch_timeout_covers_a_longer_send_timeout() -> Result<()> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        let mut config = Config::default();
        config.gateway.channel_send_timeout_ms = 60_000;
        let state = AppState::new(config, pool, Crypto::from_key([7u8; 32]));
        assert_eq!(dispatch_timeout_ms(&state), 65_000);

        let mut config = Config::default();
        config.gateway.channel_send_timeout_ms = 20_000;
        let state = AppState::new(config, state.pool.clone(), Crypto::from_key([7u8; 32]));
        assert_eq!(dispatch_timeout_ms(&state), DISPATCH_TIMEOUT_MS);

        let config = Config::default();
        let state = AppState::new(config, state.pool.clone(), Crypto::from_key([7u8; 32]));
        assert_eq!(dispatch_timeout_ms(&state), 35_000);
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn sweep_fails_started_sends_and_requeues_unstarted_ones() -> Result<()> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::migrate!().run(&pool).await?;
        let state = AppState::new(Config::default(), pool, Crypto::from_key([7u8; 32]));

        let token_id = Uuid::now_v7().to_string();
        sqlx::query(
            "INSERT INTO client_tokens (id, name, token_hash, created_at) VALUES (?, ?, ?, ?)",
        )
        .bind(&token_id)
        .bind("test")
        .bind("hash")
        .bind(now_ms())
        .execute(&state.pool)
        .await?;
        let now = now_ms();
        for (job_id, started, attempts) in [
            ("job-started", 1, 1),
            ("job-unstarted", 0, 1),
            ("job-max-unstarted", 0, MAX_ATTEMPTS),
        ] {
            sqlx::query(
                "INSERT INTO outbound_jobs \
                 (id, client_token_id, platform, account, idempotency_key, target, \
                  payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
                  created_at, updated_at, expires_at, dispatch_token, send_started_at) \
                 VALUES (?, ?, 'mock', 'a', ?, 'chat', x'', x'', 'DISPATCHED', ?, 0, ?, ?, ?, ?, ?)",
            )
            .bind(job_id)
            .bind(&token_id)
            .bind(job_id)
            .bind(attempts)
            .bind(now - 60_000)
            .bind(now - 60_000)
            .bind(now + 60_000)
            .bind(format!("tok-{job_id}"))
            .bind(started)
            .execute(&state.pool)
            .await?;
        }

        sweep_stale(&state).await?;

        // 已开始发送：结果未知，不能自动重发，只能 FAILED 提示幂等重发。
        let (job_state, error, send_started_at): (String, String, i64) = sqlx::query_as(
            "SELECT state, last_error, send_started_at FROM outbound_jobs WHERE id = 'job-started'",
        )
        .fetch_one(&state.pool)
        .await?;
        assert_eq!(job_state, "FAILED");
        assert!(error.contains("resend"), "hint missing: {error}");
        assert_eq!(send_started_at, 0);

        // 确定未发送：回队并清掉本次领取。
        let (job_state, attempts, dispatch_token): (String, i64, String) = sqlx::query_as(
            "SELECT state, attempts, dispatch_token FROM outbound_jobs WHERE id = 'job-unstarted'",
        )
        .fetch_one(&state.pool)
        .await?;
        assert_eq!(job_state, "QUEUED");
        assert_eq!(attempts, 1);
        assert_eq!(dispatch_token, "");

        // 未发送且到了尝试上限：普通超时失败，WHERE 复核发送标记。
        let (job_state, error, send_started_at): (String, String, i64) = sqlx::query_as(
            "SELECT state, last_error, send_started_at FROM outbound_jobs WHERE id = 'job-max-unstarted'",
        )
            .fetch_one(&state.pool)
            .await?;
        assert_eq!(job_state, "FAILED");
        assert!(error.contains("dispatch timeout after 3 attempts"));
        assert_eq!(send_started_at, 0);
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn ttl_expiry_does_not_reopen_a_started_send() -> Result<()> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::migrate!().run(&pool).await?;
        let state = AppState::new(Config::default(), pool, Crypto::from_key([7u8; 32]));
        let now = now_ms();
        sqlx::query(
            "INSERT INTO client_tokens (id, name, token_hash, created_at) \
             VALUES ('token-ttl', 'test', 'hash-ttl', ?)",
        )
        .bind(now)
        .execute(&state.pool)
        .await?;
        for (job_id, started) in [("job-started-expired", 1), ("job-unstarted-expired", 0)] {
            sqlx::query(
                "INSERT INTO outbound_jobs \
                 (id, client_token_id, platform, account, idempotency_key, target, \
                  payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
                  created_at, updated_at, expires_at, dispatch_token, send_started_at) \
                 VALUES (?, 'token-ttl', 'mock', 'a', ?, 'chat', x'aa', x'bb', \
                         'DISPATCHED', 1, 0, ?, ?, ?, ?, ?)",
            )
            .bind(job_id)
            .bind(job_id)
            .bind(now - 10_000)
            .bind(now - 1_000)
            .bind(now - 1)
            .bind(format!("token-{job_id}"))
            .bind(started)
            .execute(&state.pool)
            .await?;
        }

        sweep_stale(&state).await?;

        let (started_state, started_token, started_nonce, started_error): (
            String,
            String,
            Vec<u8>,
            String,
        ) = sqlx::query_as(
            "SELECT state, dispatch_token, payload_nonce, last_error \
             FROM outbound_jobs WHERE id = 'job-started-expired'",
        )
        .fetch_one(&state.pool)
        .await?;
        assert_eq!(started_state, "DISPATCHED");
        assert_eq!(started_token, "token-job-started-expired");
        assert_eq!(started_nonce, vec![0xaa]);
        assert!(started_error.is_empty());

        let (unstarted_state, unstarted_token, unstarted_nonce): (String, String, Vec<u8>) =
            sqlx::query_as(
                "SELECT state, dispatch_token, payload_nonce \
                 FROM outbound_jobs WHERE id = 'job-unstarted-expired'",
            )
            .fetch_one(&state.pool)
            .await?;
        assert_eq!(unstarted_state, "EXPIRED");
        assert_eq!(unstarted_token, "");
        assert!(unstarted_nonce.is_empty());
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn ttl_expiry_accepts_legacy_queued_markers_without_startup_recovery() -> Result<()> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::migrate!().run(&pool).await?;
        let state = AppState::new(Config::default(), pool, Crypto::from_key([7u8; 32]));
        let now = now_ms();
        sqlx::query(
            "INSERT INTO client_tokens (id, name, token_hash, created_at) \
             VALUES ('token-legacy-queued', 'test', 'hash-legacy-queued', ?)",
        )
        .bind(now)
        .execute(&state.pool)
        .await?;
        for (job_id, job_state) in [
            ("legacy-queued-expired", "QUEUED"),
            ("started-dispatched-expired", "DISPATCHED"),
        ] {
            sqlx::query(
                "INSERT INTO outbound_jobs \
                 (id, client_token_id, platform, account, idempotency_key, target, \
                  payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
                  created_at, updated_at, expires_at, dispatch_token, send_started_at) \
                 VALUES (?, 'token-legacy-queued', 'mock', 'a', ?, 'chat', x'aa', x'bb', \
                         ?, 1, 0, ?, ?, ?, 'legacy-token', ?)",
            )
            .bind(job_id)
            .bind(job_id)
            .bind(job_state)
            .bind(now - 10_000)
            .bind(now - 1_000)
            .bind(now - 1)
            .bind(now - 1_000)
            .execute(&state.pool)
            .await?;
        }

        // 即使没有先执行启动恢复，旧 QUEUED 标记也不能阻止过期；真正在途的
        // DISPATCHED 仍保持原状态，等待有界发送超时失败关闭。
        sweep_stale(&state).await?;
        let (queued_state, queued_token, queued_nonce): (String, String, Vec<u8>) = sqlx::query_as(
            "SELECT state, dispatch_token, payload_nonce FROM outbound_jobs \
             WHERE id = 'legacy-queued-expired'",
        )
        .fetch_one(&state.pool)
        .await?;
        assert_eq!(queued_state, "EXPIRED");
        assert_eq!(queued_token, "");
        assert!(queued_nonce.is_empty());
        let (dispatched_state, dispatched_token): (String, String) = sqlx::query_as(
            "SELECT state, dispatch_token FROM outbound_jobs \
             WHERE id = 'started-dispatched-expired'",
        )
        .fetch_one(&state.pool)
        .await?;
        assert_eq!(dispatched_state, "DISPATCHED");
        assert_eq!(dispatched_token, "legacy-token");
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn ttl_expiry_cannot_race_with_a_new_send_start() -> Result<()> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::migrate!().run(&pool).await?;
        let state = AppState::new(Config::default(), pool, Crypto::from_key([7u8; 32]));
        let now = now_ms();
        sqlx::query(
            "INSERT INTO client_tokens (id, name, token_hash, created_at) \
             VALUES ('token-race', 'test', 'hash-race', ?)",
        )
        .bind(now)
        .execute(&state.pool)
        .await?;
        sqlx::query(
            "INSERT INTO outbound_jobs \
             (id, client_token_id, platform, account, idempotency_key, target, \
              payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
              created_at, updated_at, expires_at, dispatch_token, send_started_at) \
             VALUES ('job-race', 'token-race', 'mock', 'a', 'job-race', 'chat', x'aa', x'bb', \
                     'DISPATCHED', 1, 0, ?, ?, ?, 'race-token', 0)",
        )
        .bind(now)
        .bind(now)
        .bind(now - 1)
        .execute(&state.pool)
        .await?;

        // 模拟 worker 刚在扫描间隙落下发送起点；过期 UPDATE 必须复核该标记。
        sqlx::query("UPDATE outbound_jobs SET send_started_at = ? WHERE id = 'job-race'")
            .bind(now)
            .execute(&state.pool)
            .await?;
        sweep_stale(&state).await?;
        let (job_state, token): (String, String) =
            sqlx::query_as("SELECT state, dispatch_token FROM outbound_jobs WHERE id = 'job-race'")
                .fetch_one(&state.pool)
                .await?;
        assert_eq!(job_state, "DISPATCHED");
        assert_eq!(token, "race-token");
        state.pool.close().await;
        Ok(())
    }

    #[test]
    fn only_a_fully_failed_batch_trips_readiness() {
        assert!(ensure_batch_progress(0, 0).is_ok());
        assert!(ensure_batch_progress(3, 2).is_ok());
        assert!(ensure_batch_progress(1, 0).is_ok());
        assert!(ensure_batch_progress(3, 3).is_err());
    }

    #[tokio::test]
    async fn a_tick_where_every_dispatch_fails_returns_an_error() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("connect");
        sqlx::migrate!().run(&pool).await.expect("migrate");

        let state = AppState::new(Config::default(), pool, Crypto::from_key([7u8; 32]));
        let key = RouteKey::new("mock", "mock-a");
        let (tx, _rx) = mpsc::channel(8);
        state.channels.write().await.insert(
            key.clone(),
            ChannelHandle {
                generation: 1,
                platform: key.platform.clone(),
                account: key.account.clone(),
                display_name: "test".to_owned(),
                state: ChannelState::Online,
                tx: Some(tx),
                connected_at: now_ms(),
                last_seen_at: now_ms(),
                last_error: None,
                last_success_at: None,
            },
        );

        let now = now_ms();
        let token_id = Uuid::now_v7().to_string();
        sqlx::query(
            "INSERT INTO client_tokens (id, name, token_hash, created_at) VALUES (?, ?, ?, ?)",
        )
        .bind(&token_id)
        .bind("test")
        .bind("test-hash")
        .bind(now)
        .execute(&state.pool)
        .await
        .expect("insert token");
        let job_id = Uuid::now_v7().to_string();
        sqlx::query(
            "INSERT INTO outbound_jobs \
             (id, client_token_id, platform, account, idempotency_key, target, \
              payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
              created_at, updated_at, expires_at) \
             VALUES (?, ?, 'mock', 'mock-a', ?, 'chat-1', ?, ?, 'QUEUED', 0, ?, ?, ?, ?)",
        )
        .bind(&job_id)
        .bind(&token_id)
        .bind(&job_id)
        .bind(Vec::<u8>::new())
        .bind(Vec::<u8>::new())
        .bind(now)
        .bind(now)
        .bind(now)
        .bind(now + 3_600_000)
        .execute(&state.pool)
        .await
        .expect("insert job");
        sqlx::query(
            "CREATE TRIGGER fail_dispatch_claim BEFORE UPDATE ON outbound_jobs \
             WHEN OLD.state = 'QUEUED' BEGIN SELECT RAISE(ABORT, 'forced dispatch failure'); END",
        )
        .execute(&state.pool)
        .await
        .expect("create trigger");

        let mut cursor = None;
        assert!(tick(&state, &mut cursor).await.is_err());
        state.pool.close().await;
    }

    #[tokio::test]
    async fn backlogged_route_can_use_spare_batch_capacity() -> Result<()> {
        let (state, token_id, _receivers) = state_with_online_routes(32).await?;
        let now = now_ms();
        for _ in 0..BATCH_SIZE {
            insert_due_job(&state, &token_id, "route-00", now).await?;
        }

        let jobs = due_jobs(&state, now, None).await?;
        assert_eq!(jobs.len(), usize::try_from(BATCH_SIZE).expect("batch size"));
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn many_routes_cannot_exceed_the_global_batch_limit() -> Result<()> {
        let (state, token_id, _receivers) = state_with_online_routes(64).await?;
        let now = now_ms();
        for index in 0..64 {
            insert_due_job(&state, &token_id, &format!("route-{index:02}"), now).await?;
        }

        let jobs = due_jobs(&state, now, None).await?;
        assert_eq!(jobs.len(), usize::try_from(BATCH_SIZE).expect("batch size"));
        state.pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn route_rotation_reaches_the_next_route_in_the_second_round() -> Result<()> {
        let (state, token_id, _receivers) = state_with_online_routes(33).await?;
        let now = now_ms();
        for account in 0..32 {
            for _ in 0..4 {
                insert_due_job(&state, &token_id, &format!("route-{account:02}"), now).await?;
            }
        }
        let late = "route-32".to_owned();
        insert_due_job(&state, &token_id, &late, now + 1).await?;

        let first = due_jobs(&state, now + 10, None).await?;
        assert_eq!(
            first.len(),
            usize::try_from(BATCH_SIZE).expect("batch size")
        );
        assert!(
            !first.iter().any(|job| job.account == late.as_str()),
            "first round should not reach the late route"
        );
        let cursor = first
            .last()
            .map(|job| RouteKey::new(job.platform.clone(), job.account.clone()));
        let second = due_jobs(&state, now + 10, cursor.as_ref()).await?;
        assert!(
            second.iter().any(|job| job.account == late.as_str()),
            "late route should be selected in the second round"
        );
        state.pool.close().await;
        Ok(())
    }

    async fn state_with_online_routes(
        route_count: usize,
    ) -> Result<(AppState, String, Vec<mpsc::Receiver<ChannelCommand>>)> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::migrate!().run(&pool).await?;

        let state = AppState::new(Config::default(), pool, Crypto::from_key([7u8; 32]));
        let mut receivers = Vec::with_capacity(route_count);
        let mut channels = state.channels.write().await;
        for index in 0..route_count {
            let key = RouteKey::new("mock", format!("route-{index:02}"));
            let (tx, rx) = mpsc::channel(8);
            channels.insert(
                key.clone(),
                ChannelHandle {
                    generation: 1,
                    platform: key.platform.clone(),
                    account: key.account.clone(),
                    display_name: "test".to_owned(),
                    state: ChannelState::Online,
                    tx: Some(tx),
                    connected_at: now_ms(),
                    last_seen_at: now_ms(),
                    last_error: None,
                    last_success_at: None,
                },
            );
            receivers.push(rx);
        }
        drop(channels);

        let token_id = Uuid::now_v7().to_string();
        sqlx::query(
            "INSERT INTO client_tokens (id, name, token_hash, created_at) VALUES (?, ?, ?, ?)",
        )
        .bind(&token_id)
        .bind("test")
        .bind("test-hash")
        .bind(now_ms())
        .execute(&state.pool)
        .await?;
        Ok((state, token_id, receivers))
    }

    async fn insert_due_job(
        state: &AppState,
        token_id: &str,
        account: &str,
        now: i64,
    ) -> Result<()> {
        let job_id = Uuid::now_v7().to_string();
        sqlx::query(
            "INSERT INTO outbound_jobs \
             (id, client_token_id, platform, account, idempotency_key, target, \
              payload_nonce, payload_ciphertext, state, attempts, next_attempt_at, \
              created_at, updated_at, expires_at) \
             VALUES (?, ?, 'mock', ?, ?, 'chat-1', ?, ?, 'QUEUED', 0, ?, ?, ?, ?)",
        )
        .bind(&job_id)
        .bind(token_id)
        .bind(account)
        .bind(&job_id)
        .bind(Vec::<u8>::new())
        .bind(Vec::<u8>::new())
        .bind(now)
        .bind(now)
        .bind(now)
        .bind(now + 3_600_000)
        .execute(&state.pool)
        .await?;
        Ok(())
    }
}
