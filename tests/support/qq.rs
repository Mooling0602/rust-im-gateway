//! QQ 离线契约服务：只监听 loopback，所有凭据与标识都是显式假值。

use std::{
    collections::VecDeque,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use axum::{
    Router,
    extract::{DefaultBodyLimit, OriginalUri, State, WebSocketUpgrade, ws::Message as AxumMessage},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::any,
};
use futures_util::SinkExt;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use zeroize::Zeroizing;

use rust_im_gateway::{config::ChannelConfig, qq::QqAdapter};

pub const FAKE_APP_ID: &str = "FAKE_QQ_APP_ID_NOT_REAL";
pub const FAKE_APP_SECRET: &str = "FAKE_QQ_APP_SECRET_NOT_REAL_0001";
pub const FAKE_ACCESS_TOKEN: &str = "FAKE_QQ_ACCESS_TOKEN_NOT_REAL_0001";
pub const FAKE_REFRESHED_TOKEN: &str = "FAKE_QQ_ACCESS_TOKEN_NOT_REAL_0002";
pub const FAKE_USER_OPENID: &str = "FAKE_USER_OPENID_NOT_REAL";
pub const FAKE_GROUP_OPENID: &str = "FAKE_GROUP_OPENID_NOT_REAL";

const TEST_TIMEOUT: Duration = Duration::from_secs(30);

fn shared_mutex<T>(value: T) -> Arc<Mutex<T>> {
    Arc::new(Mutex::new(value))
}

/// 记录请求时不保留真实秘密；测试只读取路径、请求体与诊断头。
#[derive(Clone, Debug)]
pub struct RecordedRequest {
    pub method: String,
    pub path: String,
    pub query: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl RecordedRequest {
    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body must be JSON")
    }

    pub fn authorization(&self) -> Option<&str> {
        self.headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .map(|(_, value)| value.as_str())
    }
}

/// 一个可脚本化的 HTTP 响应；延迟用于证明写后超时不会自动重发。
pub enum Reply {
    /// 等测试确认两个并发请求都已到达后，再释放响应，避免依赖线程调度顺序。
    Gated {
        gate: Arc<Notify>,
        reply: Box<Reply>,
    },
    Json {
        status: StatusCode,
        body: Value,
        headers: Vec<(&'static str, String)>,
        delay: Duration,
    },
    Raw {
        status: StatusCode,
        body: String,
        headers: Vec<(&'static str, String)>,
    },
    WebSocket(WsScript),
}

impl Reply {
    pub fn json(body: Value) -> Self {
        Self::Json {
            status: StatusCode::OK,
            body,
            headers: vec![("content-type", "application/json".to_owned())],
            delay: Duration::ZERO,
        }
    }

    pub fn http(status: StatusCode, body: Value) -> Self {
        Self::Json {
            status,
            body,
            headers: vec![("content-type", "application/json".to_owned())],
            delay: Duration::ZERO,
        }
    }

    pub fn raw(status: StatusCode, body: impl Into<String>) -> Self {
        Self::Raw {
            status,
            body: body.into(),
            headers: vec![("content-type", "application/json".to_owned())],
        }
    }

    pub fn gated(gate: Arc<Notify>, reply: Reply) -> Self {
        Self::Gated {
            gate,
            reply: Box::new(reply),
        }
    }

    pub fn with_header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.apply_header(name, value.into());
        self
    }

    fn apply_header(&mut self, name: &'static str, value: String) {
        let headers = match self {
            Self::Json { headers, .. } | Self::Raw { headers, .. } => headers,
            Self::Gated { reply, .. } => {
                reply.apply_header(name, value);
                return;
            }
            Self::WebSocket(_) => panic!("HTTP header cannot be attached to a WS script"),
        };
        headers.push((name, value));
    }

    pub fn delayed(mut self, delay: Duration) -> Self {
        self.apply_delay(delay);
        self
    }

    fn apply_delay(&mut self, delay: Duration) {
        match self {
            Self::Json { delay: current, .. } => *current = delay,
            Self::Gated { reply, .. } => {
                reply.apply_delay(delay);
            }
            Self::Raw { .. } | Self::WebSocket(_) => {
                panic!("only JSON replies support an explicit delay")
            }
        }
    }
}

/// 新连接期望收到的第一个客户端帧。
#[derive(Clone, Debug)]
pub enum WsExpectation {
    Identify { token: String },
    Resume { session_id: String, sequence: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeartbeatAck {
    Current,
    Missing,
}

/// 在 Ready/事件之后执行的控制动作。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WsControl {
    Reconnect,
    InvalidSession,
    InvalidSessionBeforeReady,
    CloseForResume,
    CloseWithoutReady,
}

/// 一条 WS 连接脚本；发送事件后短暂停留，便于测试在重连前观察去重结果。
pub struct WsScript {
    pub hello: Value,
    pub expect: WsExpectation,
    pub ready: Value,
    pub heartbeat_ack: HeartbeatAck,
    pub events: Vec<Value>,
    /// 在 READY/RESUMED 之前补发，模拟 Resume 握手窗口内的遗漏事件。
    pub pre_ready_events: Vec<Value>,
    pub control: Option<WsControl>,
    pub control_code: Option<u16>,
    pub hold_after_events: Duration,
}

impl WsScript {
    pub fn identify(token: impl Into<String>) -> Self {
        Self {
            hello: json!({"op": 10, "d": {"heartbeat_interval": 5_000}}),
            expect: WsExpectation::Identify {
                token: token.into(),
            },
            ready: json!({
                "op": 0,
                "t": "READY",
                "s": 1,
                "d": {"session_id": "FAKE_SESSION_NOT_REAL_0001"}
            }),
            heartbeat_ack: HeartbeatAck::Current,
            events: Vec::new(),
            pre_ready_events: Vec::new(),
            control: None,
            control_code: None,
            hold_after_events: Duration::from_millis(150),
        }
    }

    pub fn resume(session_id: impl Into<String>, sequence: u64) -> Self {
        let session_id = session_id.into();
        Self {
            hello: json!({"op": 10, "d": {"heartbeat_interval": 5_000}}),
            expect: WsExpectation::Resume {
                session_id: session_id.clone(),
                sequence,
            },
            ready: json!({
                "op": 0,
                "t": "RESUMED",
                "s": sequence + 1,
                "d": ""
            }),
            heartbeat_ack: HeartbeatAck::Current,
            events: Vec::new(),
            pre_ready_events: Vec::new(),
            control: None,
            control_code: None,
            hold_after_events: Duration::from_millis(150),
        }
    }
}

#[derive(Clone, Debug)]
pub struct WsConnectionResult {
    pub frames: Vec<Value>,
    pub error: Option<String>,
}

#[derive(Default)]
struct FixtureState {
    requests: Vec<RecordedRequest>,
    replies: VecDeque<Reply>,
    ws_results: Vec<WsConnectionResult>,
    ws_handshakes: Vec<WsConnectionResult>,
    ws_tasks: Vec<JoinHandle<()>>,
    ws_requests: usize,
    last_ws_sequence: u64,
}

/// 单个 loopback HTTP/WS 契约服务的观察句柄；响应按队列消费，未脚本化请求立即失败。
/// 克隆只共享状态，只有最后一份持有者负责主动关闭服务。
pub struct Fixture {
    addr: SocketAddr,
    server: Arc<JoinHandle<()>>,
    state: Arc<Mutex<FixtureState>>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if Arc::strong_count(&self.server) == 1 && Arc::strong_count(&self.state) == 1 {
            self.server.abort();
        }
    }
}

impl Fixture {
    pub async fn start() -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind QQ contract listener")?;
        let addr = listener.local_addr()?;
        let state = shared_mutex(FixtureState::default());
        let router = Router::new()
            .route("/gateway", axum::routing::get(handle_websocket))
            .fallback(any(handle_request))
            .layer(DefaultBodyLimit::max(1024 * 1024))
            .with_state(Arc::clone(&state));
        let server = tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, router).await {
                tracing::error!(%error, "QQ contract server stopped");
            }
        });
        Ok(Self {
            addr,
            server: Arc::new(server),
            state,
        })
    }

    pub fn api_base(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn gateway_url(&self) -> String {
        format!("ws://{}", self.addr)
    }

    /// Gateway 发现响应中的实际 WebSocket 地址。
    pub fn websocket_url(&self) -> String {
        format!("ws://{}/gateway", self.addr)
    }

    /// 脚本化 `/gateway/bot` 发现响应，返回同一个 loopback WebSocket 服务。
    pub fn enqueue_gateway(&self) {
        self.enqueue_gateway_url(self.websocket_url());
    }

    /// 发现响应可指向另一个 loopback 服务，用于悬挂的 HTTP 握手。
    pub fn enqueue_gateway_url(&self, url: impl Into<String>) {
        self.enqueue_gateway_with_limit(url.into(), 100, 1);
    }

    pub fn enqueue_gateway_with_limit(
        &self,
        url: impl Into<String>,
        remaining: u64,
        reset_after: u64,
    ) {
        self.enqueue(Reply::json(json!({
            "url": url.into(),
            "session_start_limit": {
                "remaining": remaining,
                "reset_after": reset_after,
                "max_concurrency": 1
            }
        })));
    }

    pub fn enqueue(&self, reply: Reply) {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .replies
            .push_back(reply);
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .requests
            .clone()
    }

    pub fn token_requests(&self) -> Vec<RecordedRequest> {
        self.requests()
            .into_iter()
            .filter(|request| request.path == "/app/getAppAccessToken")
            .collect()
    }

    /// 悬挂握手不会升级为 WebSocket，因此不应留下 fixture 连接任务。
    pub fn ws_task_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .ws_tasks
            .len()
    }

    pub fn message_requests(&self) -> Vec<RecordedRequest> {
        self.requests()
            .into_iter()
            .filter(|request| request.path.starts_with("/v2/"))
            .collect()
    }

    /// WebSocket 升级请求数；终态握手失败后不应继续建连。
    pub fn websocket_request_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .ws_requests
    }

    /// 等待一条连接脚本执行完毕；脚本自身也记录错误而不是污染服务任务。
    pub async fn ws_result(&self, index: usize) -> WsConnectionResult {
        self.try_ws_result(index, TEST_TIMEOUT)
            .await
            .unwrap_or_else(|| panic!("WS script {index} did not finish"))
    }

    /// 只观察握手帧，不为验证第三条连接额外制造断线。
    pub async fn wait_ws_handshake(&self, index: usize) -> Result<WsConnectionResult> {
        tokio::time::timeout(TEST_TIMEOUT, async {
            loop {
                let result = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .ws_handshakes
                    .get(index)
                    .cloned();
                if let Some(result) = result {
                    return Ok(result);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .context("timed out waiting for QQ WS handshake")?
    }

    /// 等待指定连接脚本已完成，超时只作为错误返回，便于测试控制重连等待。
    pub async fn try_ws_result(
        &self,
        index: usize,
        timeout: Duration,
    ) -> Option<WsConnectionResult> {
        if timeout.is_zero() {
            return self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .ws_results
                .get(index)
                .cloned();
        }
        tokio::time::timeout(timeout, async {
            loop {
                let result = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .ws_results
                    .get(index)
                    .cloned();
                if let Some(result) = result {
                    return result;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .ok()
    }

    /// 主动停止服务及其升级任务，避免测试在后台留下连接。
    pub async fn shutdown(self) {
        self.server.abort();
        let tasks = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            std::mem::take(&mut state.ws_tasks)
        };
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }
}

/// Linux 原始 TCP 服务：完整读取请求后发送 RST，复现消息可能已被上游处理的结果未知。
#[cfg(target_os = "linux")]
pub struct ResetAfterReadServer {
    addr: SocketAddr,
    state: Arc<Mutex<ResetAfterReadState>>,
    server: JoinHandle<()>,
}

#[cfg(target_os = "linux")]
#[derive(Default)]
struct ResetAfterReadState {
    requests: Vec<RecordedRequest>,
    tasks: Vec<JoinHandle<()>>,
    reset_sent: bool,
    error: Option<String>,
}

#[cfg(target_os = "linux")]
impl ResetAfterReadServer {
    pub async fn start() -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind QQ reset contract listener")?;
        let addr = listener.local_addr()?;
        let state = shared_mutex(ResetAfterReadState::default());
        let server = tokio::spawn({
            let state = Arc::clone(&state);
            async move {
                loop {
                    let (stream, _) = match listener.accept().await {
                        Ok(accepted) => accepted,
                        Err(error) => {
                            state
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .error =
                                Some(format!("accept QQ reset contract connection: {error}"));
                            return;
                        }
                    };
                    let task_state = Arc::clone(&state);
                    let task = tokio::spawn(async move {
                        if let Err(error) =
                            serve_reset_connection(stream, Arc::clone(&task_state)).await
                        {
                            task_state
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .error = Some(format!("{error:#}"));
                        }
                    });
                    state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .tasks
                        .push(task);
                }
            }
        });
        Ok(Self {
            addr,
            state,
            server,
        })
    }

    pub fn api_base(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn gateway_url(&self) -> String {
        format!("ws://{}", self.addr)
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .requests
            .clone()
    }

    pub fn reset_sent(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .reset_sent
    }

    pub fn error(&self) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .error
            .clone()
    }

    pub async fn shutdown(self) {
        self.server.abort();
        let _ = self.server.await;
        let tasks = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            std::mem::take(&mut state.tasks)
        };
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }
}

/// 只记录 HTTP Upgrade 请求并等待客户端关闭，不发送任何握手响应。
/// 克隆仅共享观察状态，最后一份持有者关闭服务。
pub struct HangingHandshakeServer {
    addr: SocketAddr,
    state: Arc<Mutex<HangingHandshakeState>>,
    server: Arc<JoinHandle<()>>,
}

impl Drop for HangingHandshakeServer {
    fn drop(&mut self) {
        if Arc::strong_count(&self.server) == 1 && Arc::strong_count(&self.state) == 1 {
            self.server.abort();
        }
    }
}

#[derive(Default)]
struct HangingHandshakeState {
    requests: Vec<RecordedRequest>,
    started: bool,
    closed: bool,
    error: Option<String>,
}

impl HangingHandshakeServer {
    pub async fn start() -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind QQ hanging handshake listener")?;
        let addr = listener.local_addr()?;
        let state = shared_mutex(HangingHandshakeState::default());
        let server = tokio::spawn({
            let state = Arc::clone(&state);
            async move {
                let result = async {
                    let (mut stream, _) = listener
                        .accept()
                        .await
                        .context("accept hanging handshake")?;
                    observe_hanging_connection(&mut stream, Arc::clone(&state)).await
                }
                .await;
                if let Err(error) = result {
                    state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .error = Some(format!("{error:#}"));
                }
            }
        });
        Ok(Self {
            addr,
            state,
            server: Arc::new(server),
        })
    }

    pub fn gateway_url(&self) -> String {
        format!("ws://{}/gateway", self.addr)
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .requests
            .clone()
    }

    pub fn error(&self) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .error
            .clone()
    }

    pub async fn wait_started(&self) {
        tokio::time::timeout(TEST_TIMEOUT, async {
            while !self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .started
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "QQ hanging handshake did not start: error={:?}",
                self.error()
            )
        });
    }

    pub async fn wait_closed(&self) {
        tokio::time::timeout(TEST_TIMEOUT, async {
            while !self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .closed
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "QQ hanging handshake did not close: error={:?}",
                self.error()
            )
        });
    }

    pub async fn shutdown(self) {
        self.server.abort();
        let _ = &self.server;
    }
}

impl Clone for Fixture {
    fn clone(&self) -> Self {
        Self {
            addr: self.addr,
            server: Arc::clone(&self.server),
            state: Arc::clone(&self.state),
        }
    }
}

impl Clone for HangingHandshakeServer {
    fn clone(&self) -> Self {
        Self {
            addr: self.addr,
            state: Arc::clone(&self.state),
            server: Arc::clone(&self.server),
        }
    }
}

#[cfg(target_os = "linux")]
async fn serve_reset_connection(
    mut stream: tokio::net::TcpStream,
    state: Arc<Mutex<ResetAfterReadState>>,
) -> Result<()> {
    use tokio::io::AsyncWriteExt;

    loop {
        let request = read_http_request(&mut stream).await?;
        let is_message = request.path.starts_with("/v2/");
        state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .requests
            .push(request);
        if is_message {
            reset_connection(&stream)?;
            state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .reset_sent = true;
            return Ok(());
        }
        anyhow::ensure!(
            request_is_token(&state),
            "reset fixture only accepts token and message requests"
        );
        let body = json!({
            "code": 0,
            "access_token": FAKE_ACCESS_TOKEN,
            "expires_in": 7_199,
        })
        .to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: keep-alive\r\n\r\n{body}",
            body.len()
        );
        stream
            .write_all(response.as_bytes())
            .await
            .context("write fake QQ token response")?;
        stream
            .flush()
            .await
            .context("flush fake QQ token response")?;
    }
}

#[cfg(target_os = "linux")]
fn request_is_token(state: &Arc<Mutex<ResetAfterReadState>>) -> bool {
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .requests
        .last()
        .is_some_and(|request| request.path == "/app/getAppAccessToken")
}

/// 设置 SO_LINGER=0 后关闭 socket，确保已读请求的对端观察到 RST 而不是正常 EOF。
#[cfg(target_os = "linux")]
fn reset_connection(stream: &tokio::net::TcpStream) -> std::io::Result<()> {
    use std::{
        ffi::{c_int, c_uint, c_void},
        os::fd::AsRawFd,
    };

    #[repr(C)]
    struct Linger {
        onoff: c_int,
        linger: c_int,
    }

    unsafe extern "C" {
        fn setsockopt(
            socket: c_int,
            level: c_int,
            option_name: c_int,
            option_value: *const c_void,
            option_len: c_uint,
        ) -> c_int;
    }

    const SOL_SOCKET: c_int = 1;
    const SO_LINGER: c_int = 13;
    let linger = Linger {
        onoff: 1,
        linger: 0,
    };
    // SAFETY: fd 来自仍存活的 TcpStream，选项指针与长度都指向当前调用栈上的 Linger。
    let result = unsafe {
        setsockopt(
            stream.as_raw_fd(),
            SOL_SOCKET,
            SO_LINGER,
            (&linger as *const Linger).cast(),
            std::mem::size_of_val(&linger) as c_uint,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Result<RecordedRequest> {
    use tokio::io::AsyncReadExt;

    let mut raw = Vec::new();
    loop {
        let mut byte = [0_u8; 1];
        stream
            .read_exact(&mut byte)
            .await
            .context("read QQ fixture request line")?;
        raw.push(byte[0]);
        if raw.ends_with(b"\r\n\r\n") {
            break;
        }
        anyhow::ensure!(
            raw.len() <= 32 * 1024,
            "QQ fixture request headers are too large"
        );
    }
    let text = std::str::from_utf8(&raw).context("decode QQ fixture request headers")?;
    let mut lines = text.split("\r\n");
    let request_line = lines.next().context("missing QQ fixture request line")?;
    let mut parts = request_line.split_whitespace();
    let method = parts
        .next()
        .context("missing QQ fixture method")?
        .to_owned();
    let target = parts
        .next()
        .context("missing QQ fixture request target")?
        .to_owned();
    let (path, query) = target
        .split_once('?')
        .map_or((target.as_str(), ""), |(path, query)| (path, query));
    let mut headers = Vec::new();
    let mut content_length = 0_usize;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim().to_owned();
        if name.eq_ignore_ascii_case("content-length") {
            content_length = value.parse().context("invalid fixture Content-Length")?;
            anyhow::ensure!(
                content_length <= 1024 * 1024,
                "QQ fixture request body is too large"
            );
        }
        headers.push((name.to_owned(), value));
    }
    let mut body = vec![0_u8; content_length];
    stream
        .read_exact(&mut body)
        .await
        .context("read complete QQ fixture request body")?;
    Ok(RecordedRequest {
        method,
        path: path.to_owned(),
        query: query.to_owned(),
        headers,
        body,
    })
}

async fn observe_hanging_connection(
    stream: &mut tokio::net::TcpStream,
    state: Arc<Mutex<HangingHandshakeState>>,
) -> Result<()> {
    use tokio::io::AsyncReadExt;

    let request = read_http_request(stream).await?;
    {
        let mut state = state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.requests.push(request);
        state.started = true;
    }
    let mut byte = [0_u8; 1];
    loop {
        match stream.read(&mut byte).await {
            Ok(0) => break,
            Ok(_) => continue,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::UnexpectedEof
                        | std::io::ErrorKind::ConnectionAborted
                ) =>
            {
                break;
            }
            Err(error) => return Err(error).context("observe hanging handshake close"),
        }
    }
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .closed = true;
    Ok(())
}

async fn handle_request(
    State(state): State<Arc<Mutex<FixtureState>>>,
    OriginalUri(uri): OriginalUri,
    method: axum::http::Method,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let reply = record_request(&state, uri, method, headers, body);
    respond(reply, None, state).await
}

async fn handle_websocket(
    State(state): State<Arc<Mutex<FixtureState>>>,
    OriginalUri(uri): OriginalUri,
    upgrade: WebSocketUpgrade,
) -> Response {
    let reply = record_request(
        &state,
        uri,
        axum::http::Method::GET,
        axum::http::HeaderMap::new(),
        axum::body::Bytes::new(),
    );
    respond(reply, Some(upgrade), state).await
}

fn record_request(
    state: &Arc<Mutex<FixtureState>>,
    uri: axum::http::Uri,
    method: axum::http::Method,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> Reply {
    let recorded = RecordedRequest {
        method: method.to_string(),
        path: uri.path().to_owned(),
        query: uri.query().unwrap_or_default().to_owned(),
        headers: headers
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    value.to_str().unwrap_or_default().to_owned(),
                )
            })
            .collect(),
        body: body.to_vec(),
    };
    let mut state = state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    state.requests.push(recorded);
    state.replies.pop_front().unwrap_or_else(|| {
        Reply::raw(
            StatusCode::INTERNAL_SERVER_ERROR,
            "unscripted QQ contract request",
        )
    })
}

/// 发送一个已脚本化响应；gate 在调用前等待，HTTP/WS 各自完成升级或写回。
async fn respond(
    reply: Reply,
    upgrade: Option<WebSocketUpgrade>,
    state: Arc<Mutex<FixtureState>>,
) -> Response {
    match reply {
        Reply::Json {
            status,
            body,
            headers,
            delay,
        } => {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let body = serde_json::to_vec(&body).expect("serialize fixture JSON");
            let mut response = (status, body).into_response();
            for (name, value) in headers {
                response.headers_mut().insert(
                    axum::http::HeaderName::from_bytes(name.as_bytes())
                        .expect("valid fixture header name"),
                    value.parse().expect("valid fixture header value"),
                );
            }
            response
        }
        Reply::Raw {
            status,
            body,
            headers,
        } => {
            let mut response = (status, body).into_response();
            for (name, value) in headers {
                response.headers_mut().insert(
                    axum::http::HeaderName::from_bytes(name.as_bytes())
                        .expect("valid fixture header name"),
                    value.parse().expect("valid fixture header value"),
                );
            }
            response
        }
        Reply::WebSocket(script) => {
            let Some(upgrade) = upgrade else {
                return StatusCode::UPGRADE_REQUIRED.into_response();
            };
            state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .ws_requests += 1;
            let task_state = Arc::clone(&state);
            upgrade.on_upgrade(move |socket| async move {
                // 连接任务由 Fixture 持有，测试收尾会统一取消并等待。
                let task = tokio::spawn(run_ws(socket, script, task_state));
                let mut shared = state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                // JoinHandle 不在 Drop 时取消任务；这里只交出所有权，由 Fixture 收尾。
                shared.ws_tasks.push(task);
                drop(shared);
            })
        }
        Reply::Gated { gate, reply } => {
            gate.notified().await;
            let delay = match &*reply {
                Reply::Json { delay, .. } => *delay,
                _ => Duration::ZERO,
            };
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            Box::pin(respond(*reply, upgrade, state)).await
        }
    }
}

/// 构造指向 loopback 契约服务的完整 QQ 路由配置。
pub fn channel_config(fixture: &Fixture) -> ChannelConfig {
    channel_config_for(fixture.api_base(), fixture.gateway_url())
}

/// 允许把 API 与 Gateway 分别指向不同的 loopback 契约服务。
pub fn channel_config_for(api_base: String, gateway_url: String) -> ChannelConfig {
    let mut options = toml::Table::new();
    options.insert("app_id".into(), FAKE_APP_ID.into());
    options.insert(
        "app_secret_env".into(),
        "IM_GATEWAY_QQ_FAKE_TEST_SECRET".into(),
    );
    options.insert("environment".into(), "sandbox".into());
    options.insert("api_base".into(), api_base.into());
    options.insert("gateway_url".into(), gateway_url.into());
    options.insert("request_timeout_ms".into(), 200_i64.into());
    options.insert("pool_idle_timeout_ms".into(), 200_i64.into());
    options.insert("response_limit_bytes".into(), 65_536_i64.into());
    options.insert("pool_max_idle_per_host".into(), 1_i64.into());
    ChannelConfig {
        platform: "qq".to_owned(),
        account: "qq-contract-test".to_owned(),
        display_name: "QQ contract test".to_owned(),
        adapter: "qq".to_owned(),
        enabled: true,
        options,
    }
}

/// 禁用代理并注入短超时；生产 client 能力由 with_client 保持可替换。
pub fn adapter(fixture: &Fixture) -> Result<QqAdapter> {
    adapter_with_config(&channel_config(fixture))
}

/// 使用完整配置构造 adapter，便于原始 TCP 契约服务注入自定义 API 地址。
pub fn adapter_with_config(config: &ChannelConfig) -> Result<QqAdapter> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_millis(100))
        .timeout(Duration::from_millis(200))
        .build()
        .context("build loopback QQ client")?;
    QqAdapter::with_client(
        config,
        Zeroizing::new(FAKE_APP_SECRET.to_owned()),
        Some(client),
    )
    .context("construct QQ adapter")
}

/// 统一读取下一帧，避免测试在网络错误上无限等待。
pub async fn next_json_frame(
    socket: &mut axum::extract::ws::WebSocket,
    context: &str,
) -> Result<Value> {
    let frame = tokio::time::timeout(TEST_TIMEOUT, socket.recv())
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {context}"))
        .transpose()?;
    let frame = frame.ok_or_else(|| anyhow::anyhow!("WS closed while waiting for {context}"))?;
    match frame {
        AxumMessage::Text(text) => {
            serde_json::from_str(&text).with_context(|| format!("decode {context} JSON"))
        }
        other => bail!("expected JSON text for {context}, got {other:?}"),
    }
}

/// 向已连接的契约客户端发送文本帧。
pub async fn send_json(socket: &mut axum::extract::ws::WebSocket, value: Value) -> Result<()> {
    socket
        .send(AxumMessage::Text(value.to_string().into()))
        .await
        .context("send WS fixture frame")
}

/// 执行一条服务端 WS 脚本，并把握手帧与任何契约偏差返回测试。
async fn run_ws(
    mut socket: axum::extract::ws::WebSocket,
    script: WsScript,
    state: Arc<Mutex<FixtureState>>,
) {
    let mut frames = Vec::new();
    let mut error = None;
    let mut last_sequence = None;

    let result = async {
        send_json(&mut socket, script.hello).await?;
        let handshake = next_json_frame(&mut socket, "QQ Identify/Resume").await?;
        frames.push(handshake.clone());
        state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .ws_handshakes
            .push(WsConnectionResult {
                frames: vec![handshake.clone()],
                error: None,
            });
        match &script.expect {
            WsExpectation::Identify { token } => {
                ensure_frame(&handshake, 2, "opcode 2 Identify")?;
                let actual = handshake
                    .pointer("/d/token")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if actual != format!("QQBot {token}") {
                    bail!("Identify authorization does not match the expected fake token");
                }
                if handshake.pointer("/d/intents").and_then(Value::as_u64) != Some(1_u64 << 25) {
                    bail!("Identify must subscribe only to GROUP_AND_C2C_EVENT");
                }
                if handshake.pointer("/d/shard") != Some(&json!([0, 1])) {
                    bail!("Identify must use the single shard [0, 1]");
                }
            }
            WsExpectation::Resume {
                session_id,
                sequence,
            } => {
                ensure_frame(&handshake, 6, "opcode 6 Resume")?;
                if handshake.pointer("/d/session_id").and_then(Value::as_str)
                    != Some(session_id.as_str())
                {
                    bail!("Resume session_id does not match READY");
                }
                if handshake.pointer("/d/seq").and_then(Value::as_u64) != Some(*sequence) {
                    bail!("Resume seq must be the last processed server sequence");
                }
            }
        }

        if script.control == Some(WsControl::InvalidSessionBeforeReady) {
            send_json(&mut socket, json!({"op": 9, "d": false})).await?;
            let hold = tokio::time::sleep(script.hold_after_events);
            tokio::pin!(hold);
            loop {
                let frame = socket.recv().await;
                if matches!(&frame, Some(Ok(AxumMessage::Close(_))) | None) {
                    break;
                }
                if hold.is_elapsed() {
                    break;
                }
            }
            return Ok(());
        }
        if script.control == Some(WsControl::CloseWithoutReady) {
            use axum::extract::ws::CloseFrame;
            socket
                .send(AxumMessage::Close(Some(CloseFrame {
                    code: script.control_code.unwrap_or(4008),
                    reason: "FAKE close before READY".into(),
                })))
                .await?;
            let hold = tokio::time::sleep(script.hold_after_events);
            tokio::pin!(hold);
            loop {
                tokio::select! {
                    _ = &mut hold => break,
                    frame = socket.recv() => {
                        if frame.is_none() || matches!(frame, Some(Ok(AxumMessage::Close(_)))) {
                            break;
                        }
                    }
                }
            }
            return Ok(());
        }
        let ready_sequence = script.ready.get("s").and_then(Value::as_u64);
        let mut sequence = ready_sequence.map(|sequence| sequence.saturating_sub(1));
        for event in script.pre_ready_events.clone() {
            sequence = Some(sequence.unwrap_or(0) + 1);
            let mut event = event;
            if let Some(object) = event.as_object_mut() {
                object.insert("s".to_owned(), json!(sequence));
            }
            send_json(&mut socket, event).await?;
        }
        send_json(&mut socket, script.ready).await?;
        last_sequence = Some(state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .last_ws_sequence);
        if let Some(sequence) = ready_sequence {
            last_sequence = Some(sequence);
            state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .last_ws_sequence = sequence;
        }
        if let WsExpectation::Resume { sequence, .. } = &script.expect {
            last_sequence = Some(*sequence);
        }
        let mut sequence = last_sequence.unwrap_or(0);
        for event in script.events {
            sequence += 1;
            state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .last_ws_sequence = sequence;
            let mut event = event;
            if let Some(object) = event.as_object_mut() {
                object.insert("s".to_owned(), json!(sequence));
            }
            send_json(&mut socket, event).await?;
        }

        // 控制帧先于关闭发送，确保客户端能区分 Reconnect/Invalid Session 与普通断线。
        if let Some(control) = script.control {
            match control {
                WsControl::Reconnect => {
                    send_json(&mut socket, json!({"op": 7, "d": null})).await?;
                }
                WsControl::InvalidSession => {
                    send_json(&mut socket, json!({"op": 9, "d": false})).await?;
                }
                WsControl::InvalidSessionBeforeReady => {
                    unreachable!("handled before READY")
                }
                WsControl::CloseForResume => {
                    use axum::extract::ws::CloseFrame;
                    socket
                        .send(AxumMessage::Close(Some(CloseFrame {
                            code: script.control_code.unwrap_or(4008),
                            reason: "FAKE resume requested".into(),
                        })))
                        .await?;
                    return Ok(());
                }
                WsControl::CloseWithoutReady => unreachable!("handled before READY"),
            }
        }
        let hold = tokio::time::sleep(script.hold_after_events);
        tokio::pin!(hold);
        loop {
            tokio::select! {
                _ = &mut hold => break,
                frame = socket.recv() => {
                    let Some(frame) = frame else {
                        // 客户端按契约主动关闭或重连属于正常控制流。
                        break;
                    };
                    let frame = match frame.context("receive client WS frame") {
                        Ok(frame) => frame,
                        Err(error) => {
                            // 控制帧触发重连时客户端可能直接 reset；不能把预期控制流当契约错误。
                            if script.control.is_some() {
                                break;
                            }
                            return Err(error);
                        }
                    };
                    if matches!(frame, AxumMessage::Close(_)) {
                        break;
                    }
                    let AxumMessage::Text(text) = frame else {
                        continue;
                    };
                    let value: Value = serde_json::from_str(&text).context("decode client WS JSON")?;
                    frames.push(value.clone());
                    if value.get("op").and_then(Value::as_u64) == Some(1) {
                        state
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .last_ws_sequence = value.get("d").and_then(Value::as_u64).unwrap_or(0);
                        if script.heartbeat_ack == HeartbeatAck::Current {
                            send_json(&mut socket, json!({"op": 11, "d": value.get("d").cloned().unwrap_or(Value::Null)})).await?;
                        } else {
                            // 已收到心跳且故意不 ACK；立即结束脚本，让客户端自己的 ACK 超时触发重连。
                            break;
                        }
                    }
                }
            }
        }
        Ok::<(), anyhow::Error>(())
    }
    .await;
    if let Err(failure) = result {
        error = Some(format!("{failure:#}"));
    }
    let _ = socket.close().await;
    if script.control.is_none()
        && script.heartbeat_ack == HeartbeatAck::Missing
        && frames
            .iter()
            .any(|frame| frame.get("op").and_then(Value::as_u64) == Some(1))
    {
        // ACK 超时后客户端直接 reset 是被验证的控制流，不是服务端契约错误。
        error = None;
    }
    let mut state = state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    state.ws_results.push(WsConnectionResult { frames, error });
}

fn ensure_frame(value: &Value, opcode: u64, context: &str) -> Result<()> {
    if value.get("op").and_then(Value::as_u64) == Some(opcode) {
        Ok(())
    } else {
        bail!("expected {context}, got {value}")
    }
}
