//! QQ Gateway：Hello、Identify、心跳、Resume 与 Invalid Session 状态机。

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    sync::{broadcast, oneshot, watch},
    task::JoinSet,
    time::Instant,
};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        protocol::{CloseFrame, WebSocketConfig},
    },
};

use crate::{
    channel::{ChannelError, ChannelErrorKind, ChannelEvent, SendOutcome},
    state::{AppState, ChannelState, RouteKey},
    status,
    timeutil::now_ms,
};

pub use super::http::QqError;
use super::http::{GatewayInfo, QqHttpClient};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const REPLY_TIMEOUT: Duration = Duration::from_secs(10);
const RUNNER_ABORT_WAIT: Duration = Duration::from_millis(250);
const MAX_FRAME_BYTES: usize = 64 * 1024;
const MAX_DEDUP: usize = 1024;
const DEDUP_TTL: Duration = Duration::from_secs(2 * 60 * 60);
const REPLY_QUEUE: usize = 16;
const INTENTS: u64 = 1 << 25;
const PASSIVE_REPLY_WINDOW: Duration = Duration::from_secs(60 * 60);
const MAX_FUTURE_SKEW: Duration = Duration::from_secs(60);
#[cfg(test)]
const TEST_IO_TIMEOUT: Duration = Duration::from_millis(150);

type WsSocket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;
type WsRequest = tokio_tungstenite::tungstenite::handshake::client::Request;

#[derive(Clone)]
pub(crate) struct WsContext {
    pub http: Arc<QqHttpClient>,
    pub status_state: Option<AppState>,
    pub platform: String,
    pub account: String,
    pub generation: u64,
    pub event_sender: Option<broadcast::Sender<ChannelEvent>>,
}

/// 已验证的 QQ 文本事件；故意不携带正文、AppID 或秘密。
#[derive(Clone, Debug)]
pub struct QqInboundEvent {
    pub message_id: String,
    /// 原始平台事件名，不用 `/status` 替换事件类型。
    pub event_type: String,
    pub group_openid: Option<String>,
    pub user_openid: Option<String>,
    /// 消息发送时间；被动回复只在此后 60 分钟内有效。
    pub timestamp_ms: i64,
}

/// 已建立 READY/RESUMED 的 Gateway 会话；close 会取消 runner 与回复任务。
pub struct QqGatewayConnection {
    events: Mutex<Option<broadcast::Receiver<QqInboundEvent>>>,
    event_sender: broadcast::Sender<QqInboundEvent>,
    runner: Mutex<Option<RunnerGuard>>,
}

/// connect 取消、初始化超时或 close 超时都持有并取消 runner，绝不留下脱离管理的任务。
struct RunnerGuard {
    runner: Option<tokio::task::JoinHandle<()>>,
    stop: watch::Sender<bool>,
}

impl RunnerGuard {
    fn new(runner: tokio::task::JoinHandle<()>, stop: watch::Sender<bool>) -> Self {
        Self {
            runner: Some(runner),
            stop,
        }
    }

    async fn shutdown(&mut self) {
        self.stop.send_replace(true);
        let Some(runner) = self.runner.as_mut() else {
            return;
        };
        if tokio::time::timeout(REPLY_TIMEOUT, &mut *runner)
            .await
            .is_err()
        {
            tracing::warn!("qq gateway runner did not stop in time; aborting");
            runner.abort();
            let _ = tokio::time::timeout(RUNNER_ABORT_WAIT, &mut *runner).await;
        }
        // 只有正常结束才取走句柄；shutdown future 自身被取消时 Drop 仍能 abort。
        if runner.is_finished() {
            self.runner.take();
        }
    }
}

impl Drop for RunnerGuard {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        if let Some(runner) = &self.runner {
            runner.abort();
        }
    }
}

impl QqGatewayConnection {
    pub fn events(&self) -> broadcast::Receiver<QqInboundEvent> {
        if let Some(receiver) = self
            .events
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
        {
            // 首个订阅者取走连接时创建的接收端，保留 READY 后立即到达的事件。
            return receiver;
        }
        self.event_sender.subscribe()
    }

    pub async fn close(&self) {
        let mut runner = self
            .runner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        if let Some(runner) = &mut runner {
            runner.shutdown().await;
        }
    }
}

impl Drop for QqGatewayConnection {
    fn drop(&mut self) {
        if let Some(runner) = self
            .runner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
        {
            drop(runner);
        }
    }
}

pub(crate) async fn start(adapter: &super::QqAdapter) -> Result<(), QqError> {
    let connection = connect(adapter.ws_context()).await?;
    adapter.install_websocket(connection).await;
    Ok(())
}

pub(crate) async fn stop(adapter: &super::QqAdapter) {
    adapter.close_websocket().await;
}

/// 获取接入点并等待首个 READY/RESUMED；后续重连由 runner 负责。
pub(crate) async fn connect(context: WsContext) -> Result<QqGatewayConnection, QqError> {
    let gateway = context.http.gateway().await?;
    if gateway.session_start_limit.remaining == 0 {
        // 首次额度等待交给 supervisor 的退避，避免被通用初始化超时取消。
        return Err(QqError::rate_limited(Some(
            Duration::from_millis(gateway.session_start_limit.reset_after)
                .max(Duration::from_secs(1)),
        )));
    }
    let (events, receiver) = broadcast::channel(64);
    let event_sender = events.clone();
    let (stop, _) = watch::channel(false);
    let (ready_tx, mut ready_rx) = oneshot::channel();
    let runner_context = RunnerContext {
        inner: context,
        events,
        stop: stop.subscribe(),
        ready: Some(ready_tx),
        first_gateway: Some(gateway),
        ever_ready: false,
    };
    let mut runner = RunnerGuard::new(tokio::spawn(run_forever(runner_context)), stop.clone());
    tokio::select! {
        ready = &mut ready_rx => match ready {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err(QqError::bare(ChannelErrorKind::Internal)),
        },
        result = runner.runner.as_mut().expect("runner guard is populated") => {
            // runner 可能先发送明确错误再立即退出；select 随机选中 JoinHandle
            // 时也必须优先返回已暂存的握手错误，不能降级成 Unavailable。
            if let Ok(Err(error)) = ready_rx.try_recv() {
                return Err(error);
            }
            return Err(match result {
                Ok(()) => QqError::bare(ChannelErrorKind::Unavailable),
                Err(_) => QqError::bare(ChannelErrorKind::Internal),
            });
        }
    }
    Ok(QqGatewayConnection {
        events: Mutex::new(Some(receiver)),
        event_sender,
        runner: Mutex::new(Some(runner)),
    })
}

struct RunnerContext {
    inner: WsContext,
    events: broadcast::Sender<QqInboundEvent>,
    stop: watch::Receiver<bool>,
    ready: Option<oneshot::Sender<Result<(), QqError>>>,
    first_gateway: Option<GatewayInfo>,
    ever_ready: bool,
}

struct SessionContext<'a> {
    runner: &'a RunnerContext,
    ready_in_session: Option<oneshot::Sender<Result<(), QqError>>>,
    ready_announced: bool,
}

impl SessionContext<'_> {
    fn announce_ready(&mut self) {
        if let Some(ready) = self.ready_in_session.take() {
            let _ = ready.send(Ok(()));
            self.ready_announced = true;
        }
    }
}

struct SessionState {
    session_id: Option<String>,
    sequence: Option<u64>,
    invalid_streak: u32,
}

enum SessionEnd {
    Reconnect { retain: bool, error: QqError },
    InvalidSession,
    Fatal(QqError),
    Stopped,
}

async fn run_forever(mut context: RunnerContext) {
    let dedup = Arc::new(Mutex::new(Dedup::default()));
    let mut state = SessionState {
        session_id: None,
        sequence: None,
        invalid_streak: 0,
    };
    let mut backoff = Duration::from_secs(1);
    loop {
        if *context.stop.borrow() {
            return;
        }
        let gateway = match context.first_gateway.take() {
            Some(gateway) => gateway,
            None => match wait_gateway(&context).await {
                Ok(gateway) => gateway,
                Err(error) => {
                    if context.ready.is_some() {
                        fail_ready(&mut context, error);
                        return;
                    }
                    if !error.kind.is_retryable() {
                        tracing::error!(route = %context.inner.account, error = %error, "qq gateway discovery stopped");
                        report_disconnected(&context.inner, error.kind);
                        return;
                    }
                    if context.ever_ready {
                        report_reconnecting(&context.inner, error.kind);
                    }
                    let delay = error.retry_after.unwrap_or(backoff);
                    tracing::warn!(route = %context.inner.account, error = %error, delay_ms = delay.as_millis(), "qq gateway discovery failed");
                    if !sleep_backoff(&context.stop, delay).await {
                        return;
                    }
                    backoff = next_backoff(backoff);
                    continue;
                }
            },
        };
        if gateway.session_start_limit.remaining == 0 {
            let delay = Duration::from_millis(gateway.session_start_limit.reset_after)
                .max(Duration::from_secs(1));
            if context.ready.is_some() {
                fail_ready(&mut context, QqError::rate_limited(Some(delay)));
                return;
            }
            if context.ever_ready {
                report_reconnecting(&context.inner, ChannelErrorKind::RateLimited);
            }
            tracing::warn!(
                reset_after = delay.as_millis(),
                "qq gateway session quota exhausted"
            );
            if !sleep_backoff(&context.stop, delay).await {
                return;
            }
            backoff = next_backoff(backoff);
            continue;
        }
        let prefer_resume = state.session_id.is_some() && state.sequence.is_some();
        let ready_in_session = context.ready.take();
        let mut session_context = SessionContext {
            runner: &context,
            ready_in_session,
            ready_announced: false,
        };
        let end = run_session(
            &mut session_context,
            &gateway,
            prefer_resume,
            &dedup,
            &mut state,
        )
        .await;
        let announced = session_context.ready_announced;
        match end {
            SessionEnd::Stopped => {
                if let Some(ready) = session_context.ready_in_session {
                    let _ = ready.send(Err(QqError::bare(ChannelErrorKind::Unavailable)));
                }
                return;
            }
            SessionEnd::Fatal(error) => {
                if let Some(ready) = session_context.ready_in_session {
                    let _ = ready.send(Err(error.clone()));
                }
                tracing::error!(route = %context.inner.account, error = %error, "qq gateway stopped");
                report_disconnected(&context.inner, error.kind);
                return;
            }
            SessionEnd::InvalidSession => {
                state.session_id = None;
                state.sequence = None;
                state.invalid_streak = state.invalid_streak.saturating_add(1);
                if state.invalid_streak >= 2 {
                    let error = QqError::new(
                        ChannelErrorKind::Authentication,
                        "qq repeatedly invalidated the session",
                    );
                    if let Some(ready) = session_context.ready_in_session {
                        let _ = ready.send(Err(QqError::bare(ChannelErrorKind::Authentication)));
                    }
                    report_disconnected(&context.inner, error.kind);
                    return;
                }
                // 首次 READY 前的 op9 也计入连续次数；保留 ready，第二次失败才返回。
                let ever_ready = context.ever_ready || announced;
                context.ready = session_context.ready_in_session;
                if ever_ready {
                    report_reconnecting(&context.inner, ChannelErrorKind::Authentication);
                }
                context.ever_ready |= announced;
            }
            SessionEnd::Reconnect { retain, error } => {
                if let Some(ready) = session_context.ready_in_session {
                    // 初始化失败由 supervisor 重试；保留可重试错误的平台等待时间。
                    let error = if error.kind.is_retryable() {
                        error
                    } else {
                        QqError::bare(ChannelErrorKind::Unavailable)
                    };
                    let _ = ready.send(Err(error));
                    return;
                }
                if !retain {
                    state.session_id = None;
                    state.sequence = None;
                }
                tracing::warn!(route = %context.inner.account, error = %error, "qq gateway reconnecting");
                report_reconnecting(&context.inner, error.kind);
                if let Some(delay) = error.retry_after {
                    if !sleep_backoff(&context.stop, delay).await {
                        return;
                    }
                    // 平台等待后必须重新发现额度，不能继续使用旧的 remaining。
                    backoff = next_backoff(backoff);
                    continue;
                }
            }
        }
        context.ever_ready |= announced;
        if !sleep_backoff(&context.stop, backoff).await {
            return;
        }
        backoff = next_backoff(backoff);
    }
}

fn fail_ready(context: &mut RunnerContext, error: QqError) {
    if let Some(ready) = context.ready.take() {
        let _ = ready.send(Err(error));
    }
}

async fn wait_gateway(context: &RunnerContext) -> Result<GatewayInfo, QqError> {
    let mut stop = context.stop.clone();
    tokio::select! {
        biased;
        _ = wait_for_stop(&mut stop) => Err(QqError::bare(ChannelErrorKind::Unavailable)),
        result = context.inner.http.gateway() => result,
    }
}

async fn run_session(
    context: &mut SessionContext<'_>,
    gateway: &GatewayInfo,
    prefer_resume: bool,
    dedup: &Arc<Mutex<Dedup>>,
    state: &mut SessionState,
) -> SessionEnd {
    let runner = context.runner;
    let mut replies = ReplyTasks::new();
    let request = match gateway.url.as_str().into_client_request() {
        Ok(request) => request,
        Err(_) => return SessionEnd::Fatal(QqError::bare(ChannelErrorKind::Authentication)),
    };
    let socket = match open_socket(request, runner).await {
        Ok(socket) => socket,
        Err(end) => {
            replies.shutdown().await;
            return end;
        }
    };
    let handshake = if prefer_resume {
        match resume_session(socket, runner, state, dedup, &mut replies).await {
            SessionAttempt::Ready(interval, session) => Ok((*session, interval)),
            SessionAttempt::Retry(error) => Err(SessionEnd::Reconnect {
                retain: true,
                error,
            }),
            SessionAttempt::Recreate(error) => Err(SessionEnd::Reconnect {
                retain: false,
                error,
            }),
            SessionAttempt::Fatal(error) => Err(SessionEnd::Fatal(error)),
            SessionAttempt::Stopped => Err(SessionEnd::Stopped),
            SessionAttempt::InvalidSession => Err(SessionEnd::InvalidSession),
        }
    } else {
        match identify_session(socket, runner, state, dedup, &mut replies).await {
            SessionAttempt::Ready(interval, session) => Ok((*session, interval)),
            SessionAttempt::Retry(error) => Err(SessionEnd::Reconnect {
                retain: false,
                error,
            }),
            SessionAttempt::Recreate(error) => Err(SessionEnd::Reconnect {
                retain: false,
                error,
            }),
            SessionAttempt::Fatal(error) => Err(SessionEnd::Fatal(error)),
            SessionAttempt::Stopped => Err(SessionEnd::Stopped),
            SessionAttempt::InvalidSession => Err(SessionEnd::InvalidSession),
        }
    };
    let (session, interval) = match handshake {
        Ok(ready) => ready,
        Err(end) => {
            replies.shutdown().await;
            return end;
        }
    };
    context.announce_ready();
    if context.runner.ever_ready {
        report_ready(&context.runner.inner);
    }
    active_session(session, interval, context.runner, state, dedup, replies).await
}

async fn open_socket(request: WsRequest, context: &RunnerContext) -> Result<WsSocket, SessionEnd> {
    let mut stop = context.stop.clone();
    let mut config = WebSocketConfig::default();
    config.max_message_size = Some(MAX_FRAME_BYTES);
    config.max_frame_size = Some(MAX_FRAME_BYTES);
    config.read_buffer_size = MAX_FRAME_BYTES;
    config.write_buffer_size = MAX_FRAME_BYTES;
    tokio::select! {
        biased;
        _ = wait_for_stop(&mut stop) => Err(SessionEnd::Stopped),
        result = tokio::time::timeout(HANDSHAKE_TIMEOUT, connect_async_with_config(request, Some(config), true)) => match result {
            Ok(Ok((socket, _))) => Ok(socket),
            Ok(Err(_)) | Err(_) => Err(SessionEnd::Reconnect { retain: true, error: QqError::bare(ChannelErrorKind::Unavailable) }),
        }
    }
}

enum SessionAttempt {
    Ready(u64, Box<WsSocket>),
    Retry(QqError),
    Recreate(QqError),
    InvalidSession,
    Fatal(QqError),
    Stopped,
}

impl SessionAttempt {
    fn retry_or_fatal(error: QqError) -> Self {
        if error.kind.is_retryable() {
            Self::Retry(error)
        } else {
            Self::Fatal(error)
        }
    }

    fn from_end(end: SessionEnd) -> Self {
        match end {
            SessionEnd::Reconnect {
                retain: true,
                error,
            } => Self::Retry(error),
            SessionEnd::Reconnect {
                retain: false,
                error,
            } => Self::Recreate(error),
            SessionEnd::Fatal(error) => Self::Fatal(error),
            SessionEnd::InvalidSession => Self::InvalidSession,
            SessionEnd::Stopped => Self::Stopped,
        }
    }
}

async fn identify_session(
    mut socket: WsSocket,
    context: &RunnerContext,
    state: &mut SessionState,
    dedup: &Arc<Mutex<Dedup>>,
    replies: &mut ReplyTasks,
) -> SessionAttempt {
    let token = match context.inner.http.access_token().await {
        Ok(token) => token,
        Err(error) => return SessionAttempt::retry_or_fatal(error),
    };
    let interval = match read_hello(&mut socket, context, state).await {
        Ok(interval) => interval,
        Err(error) => return error,
    };
    let frame = json!({
        "op": 2,
        "d": {
            "token": format!("QQBot {}", token.as_str()),
            "intents": INTENTS,
            "shard": [0, 1],
            "properties": { "$os": "linux", "$browser": "rust-im-gateway", "$device": "rust-im-gateway" },
        }
    });
    if !send_frame(&mut socket, &frame).await {
        return SessionAttempt::Retry(QqError::bare(ChannelErrorKind::Unavailable));
    }
    if let Err(other) = await_ready(&mut socket, context, state, dedup, replies).await {
        return other;
    }
    SessionAttempt::Ready(interval, Box::new(socket))
}

async fn resume_session(
    mut socket: WsSocket,
    context: &RunnerContext,
    state: &mut SessionState,
    dedup: &Arc<Mutex<Dedup>>,
    replies: &mut ReplyTasks,
) -> SessionAttempt {
    let token = match context.inner.http.access_token().await {
        Ok(token) => token,
        Err(error) => return SessionAttempt::retry_or_fatal(error),
    };
    let interval = match read_hello(&mut socket, context, state).await {
        Ok(interval) => interval,
        Err(error) => return error,
    };
    let frame = json!({
        "op": 6,
        "d": {
            "token": format!("QQBot {}", token.as_str()),
            "session_id": state.session_id.as_deref().unwrap_or_default(),
            "seq": state.sequence.unwrap_or(0),
        }
    });
    if !send_frame(&mut socket, &frame).await {
        return SessionAttempt::Retry(QqError::bare(ChannelErrorKind::Unavailable));
    }
    match await_ready(&mut socket, context, state, dedup, replies).await {
        Ok(()) => SessionAttempt::Ready(interval, Box::new(socket)),
        Err(SessionAttempt::Retry(_)) => {
            // Resume 每次重连最多一次；降级前必须重新发现并检查额度。
            drop(socket);
            let gateway = match wait_gateway(context).await {
                Ok(gateway) => gateway,
                Err(error) => return SessionAttempt::retry_or_fatal(error),
            };
            if gateway.session_start_limit.remaining == 0 {
                return SessionAttempt::Retry(QqError::rate_limited(Some(
                    Duration::from_millis(gateway.session_start_limit.reset_after)
                        .max(Duration::from_secs(1)),
                )));
            }
            let request = match gateway.url.as_str().into_client_request() {
                Ok(request) => request,
                Err(_) => {
                    return SessionAttempt::Fatal(QqError::bare(ChannelErrorKind::Authentication));
                }
            };
            let replacement = match open_socket(request, context).await {
                Ok(socket) => socket,
                Err(SessionEnd::Stopped) => return SessionAttempt::Stopped,
                Err(end) => return SessionAttempt::from_end(end),
            };
            // 新 Identify 使用独立状态，避免补发序号污染旧 session，或误接受 Identify 连接上的 RESUMED。
            let mut replacement_state = SessionState {
                session_id: None,
                sequence: None,
                invalid_streak: state.invalid_streak,
            };
            match identify_session(replacement, context, &mut replacement_state, dedup, replies)
                .await
            {
                SessionAttempt::Ready(interval, session) => {
                    // 只有新连接完成 READY 才提交新会话；发现或建连失败仍可 Resume。
                    *state = replacement_state;
                    SessionAttempt::Ready(interval, session)
                }
                SessionAttempt::Retry(error) => {
                    // 降级尚未完成，临时失败仍保留旧 session 供下一轮 Resume。
                    SessionAttempt::Retry(error)
                }
                other => other,
            }
        }
        Err(other) => other,
    }
}

async fn send_frame(socket: &mut WsSocket, frame: &Value) -> bool {
    send_bounded(socket, Message::Text(frame.to_string().into())).await
}

/// 所有 WS 写入都有界；超时按连接不可用处理，不让 runner 永久卡在 send。
async fn send_bounded(socket: &mut WsSocket, message: Message) -> bool {
    bounded_io(socket.send(message), test_io_timeout())
        .await
        .is_some_and(|result| result.is_ok())
}

async fn bounded_io<T>(
    operation: impl std::future::Future<Output = T>,
    timeout: Duration,
) -> Option<T> {
    tokio::time::timeout(timeout, operation).await.ok()
}

async fn close_bounded(socket: &mut WsSocket) {
    let _ = bounded_io(socket.close(None), test_io_timeout()).await;
}

#[cfg(test)]
fn test_io_timeout() -> Duration {
    TEST_IO_TIMEOUT
}

#[cfg(not(test))]
fn test_io_timeout() -> Duration {
    HANDSHAKE_TIMEOUT
}

async fn read_hello(
    socket: &mut WsSocket,
    context: &RunnerContext,
    state: &mut SessionState,
) -> Result<u64, SessionAttempt> {
    let mut stop = context.stop.clone();
    let frame = tokio::select! {
        biased;
        _ = wait_for_stop(&mut stop) => return Err(SessionAttempt::Stopped),
        result = tokio::time::timeout(HANDSHAKE_TIMEOUT, socket.next()) => match result {
            Ok(Some(Ok(Message::Text(text)))) => text.as_bytes().to_vec(),
            Ok(Some(Ok(Message::Binary(bytes)))) => bytes.to_vec(),
            Ok(Some(Ok(Message::Close(Some(frame))))) => {
                return Err(SessionAttempt::from_end(close_reason(frame, state)));
            }
            _ => {
                return Err(SessionAttempt::Retry(QqError::bare(
                    ChannelErrorKind::Unavailable,
                )));
            }
        }
    };
    let parsed = parse_frame(&frame)
        .map_err(|_| SessionAttempt::Retry(QqError::bare(ChannelErrorKind::Unavailable)))?;
    if parsed.op != 10 {
        return Err(SessionAttempt::Retry(QqError::bare(
            ChannelErrorKind::Unavailable,
        )));
    }
    parsed
        .d
        .get("heartbeat_interval")
        .and_then(Value::as_u64)
        .map(|interval| interval.clamp(5_000, 60_000))
        .ok_or(SessionAttempt::Retry(QqError::bare(
            ChannelErrorKind::Unavailable,
        )))
}

async fn await_ready(
    socket: &mut WsSocket,
    context: &RunnerContext,
    state: &mut SessionState,
    dedup: &Arc<Mutex<Dedup>>,
    replies: &mut ReplyTasks,
) -> Result<(), SessionAttempt> {
    let mut stop = context.stop.clone();
    let deadline = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        loop {
            let frame = tokio::select! {
                biased;
                _ = wait_for_stop(&mut stop) => return Err(SessionAttempt::Stopped),
                next = socket.next() => next,
            };
            let bytes = match frame {
                Some(Ok(Message::Text(text))) => text.as_bytes().to_vec(),
                Some(Ok(Message::Binary(bytes))) => bytes.to_vec(),
                Some(Ok(Message::Close(Some(frame)))) => {
                    return Err(SessionAttempt::from_end(close_reason(frame, state)));
                }
                Some(Ok(Message::Close(None))) | None => {
                    return Err(SessionAttempt::Retry(QqError::bare(
                        ChannelErrorKind::Unavailable,
                    )));
                }
                _ => continue,
            };
            if bytes.len() > MAX_FRAME_BYTES {
                return Err(SessionAttempt::Retry(QqError::bare(
                    ChannelErrorKind::Unknown,
                )));
            }
            let Ok(frame) = parse_frame(&bytes) else {
                continue;
            };
            if let Some(sequence) = frame.sequence {
                state.sequence = Some(sequence);
            }
            match frame.op {
                0 if frame.event_type.as_deref() == Some("READY") => {
                    let Some(session_id) = frame
                        .d
                        .get("session_id")
                        .and_then(Value::as_str)
                        .filter(|id| !id.is_empty())
                    else {
                        return Err(SessionAttempt::Retry(QqError::bare(
                            ChannelErrorKind::Unavailable,
                        )));
                    };
                    state.session_id = Some(session_id.to_owned());
                    state.invalid_streak = 0;
                    return Ok(());
                }
                0 if frame.event_type.as_deref() == Some("RESUMED") => {
                    // 官方 RESUMED 的 d 为空字符串；沿用恢复前保存的 session_id。
                    if state.session_id.as_ref().is_none_or(|id| id.is_empty()) {
                        return Err(SessionAttempt::Retry(QqError::bare(
                            ChannelErrorKind::Unavailable,
                        )));
                    }
                    state.invalid_streak = 0;
                    return Ok(());
                }
                0 => process_event_frame(&frame, context, dedup, replies),
                9 => return Err(SessionAttempt::InvalidSession),
                7 => {
                    return Err(SessionAttempt::Retry(QqError::new(
                        ChannelErrorKind::Unavailable,
                        "qq requested reconnect",
                    )));
                }
                _ => {}
            }
        }
    })
    .await;
    match deadline {
        Ok(Ok(())) => Ok(()),
        Ok(Err(result)) => Err(result),
        Err(_) => Err(SessionAttempt::Retry(QqError::bare(
            ChannelErrorKind::Unavailable,
        ))),
    }
}

async fn active_session(
    socket: WsSocket,
    interval_ms: u64,
    context: &RunnerContext,
    state: &mut SessionState,
    dedup: &Arc<Mutex<Dedup>>,
    mut replies: ReplyTasks,
) -> SessionEnd {
    let result =
        active_session_inner(socket, interval_ms, context, state, dedup, &mut replies).await;
    // 任何 early return 都统一取消并等待回复任务，避免旧代次 HTTP 请求遗留。
    replies.shutdown().await;
    result
}

async fn active_session_inner(
    mut socket: WsSocket,
    interval_ms: u64,
    context: &RunnerContext,
    state: &mut SessionState,
    dedup: &Arc<Mutex<Dedup>>,
    replies: &mut ReplyTasks,
) -> SessionEnd {
    let interval = Duration::from_millis(interval_ms);
    // interval 的第一个 tick 立即完成；协议要求连接后先等待一个周期再发心跳。
    let mut heartbeat = tokio::time::interval_at(Instant::now() + interval, interval);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut first_heartbeat = true;
    let mut ack_deadline: Option<Instant> = None;
    let mut stop = context.stop.clone();
    loop {
        if *context.stop.borrow() {
            close_bounded(&mut socket).await;
            return SessionEnd::Stopped;
        }
        tokio::select! {
            _ = wait_for_stop(&mut stop) => {
                close_bounded(&mut socket).await;
                return SessionEnd::Stopped;
            }
            next = socket.next() => {
                let message = match next {
                    Some(Ok(Message::Text(text))) => text.as_bytes().to_vec(),
                    Some(Ok(Message::Binary(bytes))) => bytes.to_vec(),
                    Some(Ok(Message::Ping(payload))) => {
                        if !send_bounded(&mut socket, Message::Pong(payload)).await {
                            return SessionEnd::Reconnect { retain: true, error: QqError::bare(ChannelErrorKind::Unavailable) };
                        }
                        continue;
                    }
                    Some(Ok(Message::Close(Some(frame)))) => {
                        return close_reason(frame, state);
                    }
                    Some(Ok(Message::Close(None))) | None => return SessionEnd::Reconnect { retain: true, error: QqError::bare(ChannelErrorKind::Unavailable) },
                    Some(Err(_)) => return SessionEnd::Reconnect { retain: true, error: QqError::bare(ChannelErrorKind::Unavailable) },
                    _ => continue,
                };
                if message.len() > MAX_FRAME_BYTES {
                    return SessionEnd::Reconnect { retain: true, error: QqError::bare(ChannelErrorKind::Unknown) };
                }
                let Ok(frame) = parse_frame(&message) else { continue };
                if let Some(sequence) = frame.sequence {
                    state.sequence = Some(sequence);
                }
                match frame.op {
                    11 => ack_deadline = None,
                    0 => process_event_frame(&frame, context, dedup, replies),
                    1 => {
                        let frame = json!({"op": 1, "d": state.sequence});
                        if !send_bounded(&mut socket, Message::Text(frame.to_string().into())).await {
                            return SessionEnd::Reconnect { retain: true, error: QqError::bare(ChannelErrorKind::Unavailable) };
                        }
                    }
                    7 => {
                        return SessionEnd::Reconnect { retain: true, error: QqError::new(ChannelErrorKind::Unavailable, "qq requested reconnect") };
                    }
                    9 => {
                        return SessionEnd::InvalidSession;
                    }
                    _ => {}
                }
            }
            _ = heartbeat.tick() => {
                let sequence = if first_heartbeat {
                    first_heartbeat = false;
                    serde_json::Value::Null
                } else {
                    serde_json::json!(state.sequence)
                };
                let frame = json!({"op": 1, "d": sequence});
                if !send_bounded(&mut socket, Message::Text(frame.to_string().into())).await {
                    return SessionEnd::Reconnect { retain: true, error: QqError::bare(ChannelErrorKind::Unavailable) };
                }
                if ack_deadline.is_none() {
                    ack_deadline = Some(Instant::now() + Duration::from_secs(10).max(interval * 2));
                }
            }
            _ = async {
                match ack_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => {
                return SessionEnd::Reconnect { retain: true, error: QqError::new(ChannelErrorKind::Timeout, "qq heartbeat ack timed out") };
            }
            _ = async {
                match &context.inner.status_state {
                    Some(state) => crate::state::wait_for_shutdown(state.shutdown_receiver()).await,
                    None => std::future::pending().await,
                }
            } => {
                return SessionEnd::Stopped;
            }
        }
    }
}

/// READY 前补发与在线事件共用去重和被动回复路径；序列号由调用方先行推进。
fn process_event_frame(
    frame: &Frame,
    context: &RunnerContext,
    dedup: &Arc<Mutex<Dedup>>,
    replies: &mut ReplyTasks,
) {
    if !matches!(
        frame.event_type.as_deref(),
        Some("GROUP_AT_MESSAGE_CREATE" | "C2C_MESSAGE_CREATE")
    ) {
        return;
    }
    let Some(event) = parse_inbound(frame) else {
        return;
    };
    if !dedup
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .insert(event.message_id.clone())
    {
        return;
    }
    let _ = context.events.send(event.clone());
    if context.inner.status_state.is_some() {
        if !replies.has_capacity(REPLY_QUEUE) {
            tracing::warn!("qq status reply queue full; event ignored");
            return;
        }
        let reply_context = ReplyContext {
            http: Arc::clone(&context.inner.http),
            status_state: context.inner.status_state.clone(),
            platform: context.inner.platform.clone(),
            account: context.inner.account.clone(),
            generation: context.inner.generation,
        };
        replies.spawn(reply_context, event);
    }
}

impl ReplyTasks {
    fn has_capacity(&mut self, capacity: usize) -> bool {
        self.len() < capacity
    }
}

fn close_reason(frame: CloseFrame, state: &mut SessionState) -> SessionEnd {
    let code: u16 = frame.code.into();
    if matches!(code, 4001 | 4002 | 4010..=4014 | 4914 | 4915) {
        return SessionEnd::Fatal(QqError::new(
            ChannelErrorKind::Authentication,
            "qq gateway rejected the session",
        ));
    }
    if matches!(code, 4006 | 4007 | 4900..=4913) {
        state.session_id = None;
        state.sequence = None;
        return SessionEnd::Reconnect {
            retain: false,
            error: QqError::new(
                ChannelErrorKind::Authentication,
                "qq session must be recreated",
            ),
        };
    }
    SessionEnd::Reconnect {
        retain: true,
        error: QqError::new(
            ChannelErrorKind::Unavailable,
            "qq gateway closed the connection",
        ),
    }
}

async fn wait_for_stop(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stopped| *stopped).await;
}

async fn sleep_backoff(stop: &watch::Receiver<bool>, delay: Duration) -> bool {
    let mut stop = stop.clone();
    tokio::select! {
        biased;
        _ = wait_for_stop(&mut stop) => false,
        _ = tokio::time::sleep(delay) => true,
    }
}

fn next_backoff(delay: Duration) -> Duration {
    let millis = delay.as_millis().saturating_mul(2).clamp(1_000, 30_000);
    let jitter = uuid::Uuid::now_v7().as_u128() % 250;
    Duration::from_millis(millis as u64 + jitter as u64).min(Duration::from_secs(30))
}

fn report_disconnected(context: &WsContext, kind: ChannelErrorKind) {
    if let Some(sender) = &context.event_sender {
        let _ = sender.send(ChannelEvent::Disconnected(ChannelError::new(
            kind,
            "qq gateway stopped",
        )));
    }
}

fn report_reconnecting(context: &WsContext, kind: ChannelErrorKind) {
    if let Some(sender) = &context.event_sender {
        let _ = sender.send(ChannelEvent::Reconnecting(ChannelError::new(
            kind,
            "qq gateway reconnecting",
        )));
    }
}

fn report_ready(context: &WsContext) {
    if let Some(sender) = &context.event_sender {
        let _ = sender.send(ChannelEvent::Reconnected);
    }
}

struct ReplyContext {
    http: Arc<QqHttpClient>,
    status_state: Option<AppState>,
    platform: String,
    account: String,
    generation: u64,
}

/// 同一代次回复任务共享取消；会话关闭、换绑或停机时立即丢弃等待中的 HTTP 请求。
struct ReplyTasks {
    tasks: JoinSet<()>,
    stop: watch::Sender<bool>,
}

impl ReplyTasks {
    fn new() -> Self {
        let (stop, _) = watch::channel(false);
        Self {
            tasks: JoinSet::new(),
            stop,
        }
    }

    fn spawn(&mut self, context: ReplyContext, event: QqInboundEvent) {
        let mut stop = self.stop.subscribe();
        self.tasks.spawn(async move {
            tokio::select! {
                biased;
                _ = wait_for_stop(&mut stop) => {}
                _ = reply_status(context, event) => {}
            }
        });
    }

    fn len(&mut self) -> usize {
        // 已完成但未 join 的任务也占 JoinSet 容量；先回收，避免成功回复累计后误判队列满。
        while !self.tasks.is_empty() {
            match self.tasks.try_join_next() {
                Some(Ok(_)) | Some(Err(_)) => {}
                None => break,
            }
        }
        self.tasks.len()
    }

    async fn shutdown(&mut self) {
        self.stop.send_replace(true);
        self.tasks.abort_all();
        while self.tasks.join_next().await.is_some() {}
    }
}

impl Drop for ReplyTasks {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        self.tasks.abort_all();
    }
}

/// 真正写入 HTTP 前再次复核代次与年龄，避免 token 获取/限流等待跨越换绑。
async fn reply_is_current(context: &ReplyContext, event: &QqInboundEvent) -> bool {
    let Some(state) = &context.status_state else {
        return false;
    };
    if !state
        .channels
        .read()
        .await
        .get(&RouteKey::new(&context.platform, &context.account))
        .is_some_and(|handle| {
            handle.generation == context.generation
                && !matches!(
                    handle.state,
                    ChannelState::Draining | ChannelState::Disabled
                )
        })
    {
        return false;
    }
    event_age_is_current(event.timestamp_ms, now_ms())
}

fn event_age_is_current(timestamp_ms: i64, now_ms: i64) -> bool {
    let age_ms = now_ms.checked_sub(timestamp_ms).unwrap_or(i64::MAX);
    let window_ms = i64::try_from(PASSIVE_REPLY_WINDOW.as_millis()).unwrap_or(i64::MAX);
    let skew_ms = i64::try_from(MAX_FUTURE_SKEW.as_millis()).unwrap_or(60_000);
    (-skew_ms..=window_ms).contains(&age_ms)
}

async fn reply_status(context: ReplyContext, event: QqInboundEvent) {
    if !reply_is_current(&context, &event).await {
        return;
    }
    let snapshot = status::snapshot(context.status_state.as_ref().expect("checked above")).await;
    let content = status::render_text(&snapshot);
    if !reply_is_current(&context, &event).await {
        return;
    }
    let target = if let Some(ref openid) = event.group_openid {
        super::targets::Target::Group(openid.clone())
    } else if let Some(ref openid) = event.user_openid {
        super::targets::Target::C2c(openid.clone())
    } else {
        return;
    };
    let result = tokio::time::timeout(REPLY_TIMEOUT, async {
        // 获取 token 与限流检查仍可能等待；每次真正发送前再验证一次。
        if !reply_is_current(&context, &event).await {
            return Ok(SendOutcome::Rejected(ChannelError::new(
                ChannelErrorKind::Unavailable,
                "qq passive reply is no longer current",
            )));
        }
        let key = RouteKey::new(&context.platform, &context.account);
        let state = context.status_state.as_ref().expect("checked above");
        // 预留发送起点：换绑 Hold 会等待此临界区完成，保证检查后不会新启旧代次请求。
        let Some(_send_start) =
            crate::state::SendStartGuard::reserve(&state.channel_admission, &key)
        else {
            return Ok(SendOutcome::Rejected(ChannelError::new(
                ChannelErrorKind::Unavailable,
                "qq passive reply admission is closed",
            )));
        };
        context
            .http
            .send_passive(&target, &event.message_id, &content)
            .await
    })
    .await;
    match result {
        Ok(Ok(outcome)) if outcome.error().is_none() => tracing::info!("qq status reply accepted"),
        Ok(Ok(outcome)) => {
            tracing::warn!(error = ?outcome.error().map(|error| error.kind), "qq status reply failed")
        }
        Ok(Err(error)) => tracing::warn!(error = %error, "qq status reply failed"),
        Err(_) => tracing::warn!("qq status reply timed out"),
    }
}

struct Frame {
    op: u64,
    d: Value,
    event_type: Option<String>,
    sequence: Option<u64>,
}

fn parse_frame(bytes: &[u8]) -> Result<Frame, QqError> {
    let value: Value =
        serde_json::from_slice(bytes).map_err(|_| QqError::bare(ChannelErrorKind::Internal))?;
    let object = value
        .as_object()
        .ok_or_else(|| QqError::bare(ChannelErrorKind::Internal))?;
    Ok(Frame {
        op: object
            .get("op")
            .and_then(Value::as_u64)
            .ok_or_else(|| QqError::bare(ChannelErrorKind::Internal))?,
        d: object.get("d").cloned().unwrap_or(Value::Null),
        event_type: object.get("t").and_then(Value::as_str).map(str::to_owned),
        sequence: object.get("s").and_then(Value::as_u64),
    })
}

#[derive(Deserialize)]
struct InboundMessage {
    id: String,
    message_type: u8,
    content: Option<String>,
    group_openid: Option<String>,
    author: Option<Author>,
    timestamp: String,
}

#[derive(Deserialize)]
struct Author {
    user_openid: Option<String>,
}

fn parse_inbound(frame: &Frame) -> Option<QqInboundEvent> {
    let message: InboundMessage = serde_json::from_value(frame.d.clone()).ok()?;
    if message.message_type != 0 || message.id.is_empty() || message.id.len() > 256 {
        return None;
    }
    let content = message.content?;
    if content.len() > MAX_FRAME_BYTES || content.trim() != "/status" {
        return None;
    }
    let (group_openid, user_openid) = match frame.event_type.as_deref()? {
        "GROUP_AT_MESSAGE_CREATE" => (message.group_openid, None),
        "C2C_MESSAGE_CREATE" => (None, message.author.and_then(|author| author.user_openid)),
        _ => return None,
    };
    let timestamp = time::OffsetDateTime::parse(
        &message.timestamp,
        &time::format_description::well_known::Rfc3339,
    )
    .ok()?;
    let timestamp_ms = i64::try_from(timestamp.unix_timestamp_nanos() / 1_000_000).ok()?;
    Some(QqInboundEvent {
        message_id: message.id,
        event_type: frame.event_type.clone()?,
        group_openid,
        user_openid,
        timestamp_ms,
    })
}

#[derive(Default)]
struct Dedup {
    entries: VecDeque<(String, Instant)>,
}

impl Dedup {
    fn insert(&mut self, message_id: String) -> bool {
        let now = Instant::now();
        while self
            .entries
            .front()
            .is_some_and(|(_, at)| now.duration_since(*at) >= DEDUP_TTL)
        {
            self.entries.pop_front();
        }
        if self.entries.iter().any(|(id, _)| id == &message_id) {
            return false;
        }
        self.entries.push_back((message_id, now));
        if self.entries.len() > MAX_DEDUP {
            self.entries.pop_front();
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn future_events_keep_negative_age_and_are_rejected() {
        let now = 1_800_000_000_000;
        assert!(event_age_is_current(now - 60_000, now));
        assert!(event_age_is_current(now - 3_600_000, now));
        assert!(!event_age_is_current(now - 3_600_001, now));
        assert!(!event_age_is_current(now + 60_001, now));
    }

    #[tokio::test]
    async fn completed_reply_tasks_are_reaped_before_queue_capacity_is_checked() {
        let mut replies = ReplyTasks::new();
        for _ in 0..REPLY_QUEUE * 2 {
            replies.tasks.spawn(async {});
        }
        tokio::task::yield_now().await;
        assert_eq!(replies.len(), 0);
    }

    #[test]
    fn duplicate_events_are_bounded_by_capacity() {
        let mut dedup = Dedup::default();
        for index in 0..MAX_DEDUP + 1 {
            assert!(dedup.insert(format!("id-{index}")));
        }
        assert_eq!(dedup.entries.len(), MAX_DEDUP);
        assert!(!dedup.insert("id-1".into()));
    }

    #[tokio::test(start_paused = true)]
    async fn runner_guard_cancel_and_close_never_detach_a_blocked_runner() {
        struct NotifyOnDrop(Option<oneshot::Sender<()>>);
        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() {
                    let _ = sender.send(());
                }
            }
        }

        let (stop, _) = watch::channel(false);
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let (dropped_tx, dropped_rx) = oneshot::channel();
        let runner = tokio::spawn(async move {
            let _ = started_tx.send(());
            // 必须持续可取消，但永远不响应 stop；验证超时后的 abort 路径。
            let _notify = NotifyOnDrop(Some(dropped_tx));
            std::future::pending::<()>().await;
        });
        let mut guard = RunnerGuard::new(runner, stop);
        started_rx.await.expect("runner did not start");

        {
            let close = guard.shutdown();
            tokio::pin!(close);
            tokio::select! {
                biased;
                _ = &mut close => panic!("blocked runner must hit the close timeout"),
                _ = tokio::task::yield_now() => {}
            }
            close.as_mut().await;
        }
        assert!(dropped_rx.await.is_ok());

        let (stop, _) = watch::channel(false);
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let (dropped_tx, dropped_rx) = oneshot::channel();
        let runner = tokio::spawn(async move {
            let _ = started_tx.send(());
            let _notify = NotifyOnDrop(Some(dropped_tx));
            std::future::pending::<()>().await;
        });
        let mut guard = RunnerGuard::new(runner, stop);
        started_rx.await.expect("runner did not start");
        {
            let close = guard.shutdown();
            tokio::pin!(close);
            tokio::select! {
                biased;
                _ = &mut close => panic!("blocked runner must hit the close timeout"),
                _ = tokio::task::yield_now() => {}
            }
        }
        drop(guard);
        assert!(dropped_rx.await.is_ok(), "guard Drop must abort its runner");
    }

    #[test]
    fn close_codes_follow_the_adr() {
        let mut state = SessionState {
            session_id: Some("session".into()),
            sequence: Some(1),
            invalid_streak: 0,
        };
        assert!(matches!(
            close_reason(
                CloseFrame {
                    code: 4001.into(),
                    reason: "".into()
                },
                &mut state
            ),
            SessionEnd::Fatal(_)
        ));
        assert!(matches!(
            close_reason(
                CloseFrame {
                    code: 4008.into(),
                    reason: "".into()
                },
                &mut state
            ),
            SessionEnd::Reconnect { retain: true, .. }
        ));
        assert!(matches!(
            close_reason(
                CloseFrame {
                    code: 4009.into(),
                    reason: "".into()
                },
                &mut state
            ),
            SessionEnd::Reconnect { retain: true, .. }
        ));
        assert!(matches!(
            close_reason(
                CloseFrame {
                    code: 4900.into(),
                    reason: "".into()
                },
                &mut state
            ),
            SessionEnd::Reconnect { retain: false, .. }
        ));
        assert!(state.session_id.is_none());
    }
}
