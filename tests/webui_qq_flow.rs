//! WebUI QQ 安全与秘密生命周期集成测试。
//!
//! 全部请求只走进程内 axum Router 与 127.0.0.1 QQ 契约服务；凭据均为显式假值。

#[path = "support/qq.rs"]
#[allow(dead_code)]
mod support;

use std::{
    collections::BTreeMap,
    fs,
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail};
use axum::{
    body::{Body, Bytes, to_bytes},
    extract::State,
    http::{Request, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use rust_im_gateway::{
    config::{ChannelConfig, Config},
    credentials::{CredentialRecord, CredentialSource, SecretString},
    qq::login::{QrStatus, QrTaskView},
    server,
    state::{AppState, ChannelState, RouteKey},
    timeutil::now_ms,
};
use serde::Deserialize;
use serde_json::json;
use tokio::{sync::Notify, task::JoinHandle};
use tower::ServiceExt;
use zeroize::Zeroizing;

use support::{FAKE_APP_ID, FAKE_APP_SECRET, Fixture, Reply};

const TEST_PASSWORD: &str = "FAKE_WEBUI_ADMIN_PASSWORD";
const SECOND_SECRET: &str = "FAKE_QQ_APP_SECRET_NOT_REAL_0002";
const SCANNED_APP_ID: &str = "FAKE_SCANNED_APP_ID_NOT_REAL";
const SCANNED_SECRET: &str = "FAKE_SCANNED_SECRET_NOT_REAL";
const SCANNED_ACCESS_TOKEN: &str = "FAKE_SCANNED_ACCESS_TOKEN_NOT_REAL";
const QR_TASK_ID: &str = "FAKE_QR_TASK_NOT_REAL";
const ROUTE_ACCOUNT: &str = "primary";
const ACTION_MANUAL: &str = "qq:manual";
const ACTION_REVOKE: &str = "qq:revoke";
const ACTION_QR_CREATE: &str = "qq:qr:create";
const ACTION_QR_POLL: &str = "qq:qr:poll";
const ACTION_QR_SUBMIT: &str = "qq:qr:submit";
const OLD_ACCESS_TOKEN: &str = "FAKE_ACCESS_TOKEN_BINDING_1";
const SCAN_REJECTION_DETAIL: &str =
    "QQ 拒绝了 App ID 或 App Secret；原任务仍保留，请重试或使用手动配置。";
const SCAN_RATE_LIMIT_DETAIL: &str = "QQ 请求过于频繁，请稍后重试。";
const SCAN_TEMPORARY_DETAIL: &str = "QQ 验证暂时失败；原任务仍保留，请稍后重试或使用手动配置。";
const TEST_ORIGIN: &str = "http://127.0.0.1:7080";
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

struct TestEnv {
    root: PathBuf,
    config: Config,
    state: Option<AppState>,
    fixture: Option<Fixture>,
    qr: Option<QrFixture>,
    instance_lock: Option<rust_im_gateway::lock::InstanceLock>,
}

impl TestEnv {
    fn attach_qr_fixture(state: AppState, qr: &QrFixture) -> AppState {
        // 只替换 loopback 端点，保留 bootstrap 已安装的服务端自动保存提交器。
        state
            .qq_login
            .set_bind_endpoints(qr.create_url(), qr.poll_url());
        state
    }

    async fn new(configure: impl FnOnce(&mut Config, &Fixture)) -> Result<Self> {
        let root = std::env::temp_dir().join(format!("ig-webui-qq-{}", uuid::Uuid::now_v7()));
        fs::create_dir(&root)?;
        let fixture = Fixture::start().await?;
        let mut config = Config::default();
        config.server.http_addr = "127.0.0.1:0".to_owned();
        config.database.url = format!("sqlite://{}/gateway.db?mode=rwc", root.display());
        config.database.max_connections = 1;
        config.webui.enabled = true;
        config.webui.admin_user = "admin".to_owned();
        config.webui.admin_password = Some(TEST_PASSWORD.to_owned());
        config.webui.admin_password_hash = None;
        config.webui.session_ttl_secs = 60;
        config.webui.secure_cookies = false;
        config.webui.public_origin = Some("http://127.0.0.1:7080".to_owned());
        config.gateway.master_key = None;
        config.gateway.master_key_file = root.join("master.key").display().to_string();
        config.gateway.bootstrap_client_token = Some("FAKE_CLIENT_TOKEN".to_owned());
        config.channels = vec![ChannelConfig {
            platform: "qq".to_owned(),
            account: ROUTE_ACCOUNT.to_owned(),
            display_name: "QQ test".to_owned(),
            adapter: "qq".to_owned(),
            enabled: true,
            options: toml::Table::new(),
        }];
        configure(&mut config, &fixture);
        let instance_lock = rust_im_gateway::lock::acquire_for_database(&config.database.url)?;
        let qr = QrFixture::start().await?;
        let state = match rust_im_gateway::bootstrap::init(config.clone()).await {
            Ok(state) => Self::attach_qr_fixture(state, &qr),
            Err(error) => {
                fixture.shutdown().await;
                qr.shutdown().await;
                let _ = fs::remove_dir_all(&root);
                return Err(error);
            }
        };
        Ok(Self {
            root,
            config,
            state: Some(state),
            fixture: Some(fixture),
            qr: Some(qr),
            // 锁必须覆盖 state、manager 与秘密文件的完整生命周期。
            instance_lock,
        })
    }

    fn state(&self) -> &AppState {
        self.state.as_ref().expect("test state")
    }

    fn fixture(&self) -> &Fixture {
        self.fixture.as_ref().expect("QQ fixture")
    }

    fn qr(&self) -> &QrFixture {
        self.qr.as_ref().expect("QR fixture")
    }

    fn route(&self) -> RouteKey {
        RouteKey::new("qq", ROUTE_ACCOUNT)
    }

    async fn shutdown(&mut self) -> Result<()> {
        self.shutdown_inner().await
    }

    async fn shutdown_state(state: &AppState) {
        let state = state.clone();
        state.begin_shutdown();
        // shutdown_all 先取得 mutations 锁，确保在途最终提交先裁决，再 abort 任务或关池。
        state.qq_login.shutdown().await;
        state
            .channel_manager
            .shutdown_all(&state, Duration::from_secs(2))
            .await;
        state.pool.close().await;
    }

    async fn shutdown_inner(&mut self) -> Result<()> {
        if let Some(state) = self.state.take() {
            Self::shutdown_state(&state).await;
        }
        if let Some(fixture) = self.fixture.take() {
            fixture.shutdown().await;
        }
        if let Some(qr) = self.qr.take() {
            qr.shutdown().await;
        }
        self.instance_lock = None;
        Ok(())
    }

    async fn restart(&mut self) -> Result<()> {
        self.shutdown().await?;
        let fixture = Fixture::start().await?;
        let qr = QrFixture::start().await?;
        let mut config = self.config.clone();
        config.channels[0].options = qq_options(&fixture);
        let instance_lock = rust_im_gateway::lock::acquire_for_database(&config.database.url)?
            .context("file database must acquire an instance lock")?;
        let state = match rust_im_gateway::bootstrap::init(config.clone()).await {
            Ok(state) => Self::attach_qr_fixture(state, &qr),
            Err(error) => {
                fixture.shutdown().await;
                qr.shutdown().await;
                return Err(error);
            }
        };
        self.config.channels[0].options = qq_options(&fixture);
        self.fixture = Some(fixture);
        self.qr = Some(qr);
        self.state = Some(state);
        self.instance_lock = Some(instance_lock);
        Ok(())
    }

    async fn seed_binding(&self) -> Result<()> {
        let store = self
            .state()
            .channel_manager
            .credential_store()
            .context("credential store")?;
        let record = CredentialRecord {
            app_id: Some(FAKE_APP_ID.to_owned()),
            secret: Some(SecretString::new(FAKE_APP_SECRET.to_owned())),
            disabled: false,
            revision: 1,
            source: CredentialSource::WebUiManual,
            updated_at_ms: now_ms(),
        };
        store.prepare_write(&self.route(), 0, &record)?.commit()?;
        Ok(())
    }
}

async fn run_test<C, F>(configure: C, body: F) -> Result<()>
where
    C: FnOnce(&mut Config, &Fixture),
    F: for<'a> FnOnce(&'a mut TestEnv) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>,
{
    let mut env = TestEnv::new(configure).await?;
    // 正常与错误返回都关闭后台任务；断言 panic 时由 TestEnv::Drop 释放锁和目录。
    let result = body(&mut env).await;
    let shutdown = env.shutdown().await;
    result.and(shutdown)
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        // 后台任务只在显式 shutdown 中等待；失败路径至少释放锁与删除临时目录。
        self.instance_lock = None;
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct Session {
    cookie: Zeroizing<String>,
    csrf: Zeroizing<String>,
    id: Zeroizing<String>,
}

impl Session {
    fn action(&self, action: &str) -> String {
        rust_im_gateway::hash::sha256_hex(&format!("{}:{action}", self.csrf.as_str()))
    }
}

async fn login(env: &TestEnv) -> Result<Session> {
    let app = server::app(env.state().clone());
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/ui/login")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from(format!("user=admin&password={TEST_PASSWORD}")))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    let cookie = response
        .headers()
        .get(header::SET_COOKIE)
        .context("missing session cookie")?
        .to_str()?
        .split(';')
        .next()
        .context("empty cookie")?
        .to_owned();
    let (id, csrf): (String, String) =
        sqlx::query_as("SELECT id, csrf_token FROM admin_sessions WHERE token_hash = ?")
            .bind(rust_im_gateway::hash::sha256_hex(
                cookie
                    .split_once('=')
                    .context("session cookie assignment")?
                    .1,
            ))
            .fetch_one(&env.state().pool)
            .await?;
    Ok(Session {
        cookie: Zeroizing::new(cookie),
        csrf: Zeroizing::new(csrf),
        id: Zeroizing::new(id),
    })
}

fn qq_options(fixture: &Fixture) -> toml::Table {
    let mut options = toml::Table::new();
    options.insert(
        "api_base".to_owned(),
        toml::Value::String(fixture.api_base()),
    );
    options.insert(
        "gateway_url".to_owned(),
        toml::Value::String(fixture.gateway_url()),
    );
    options.insert(
        "app_secret_env".to_owned(),
        toml::Value::String("IM_GATEWAY_WEBUI_QQ_TEST_UNSET_SECRET".to_owned()),
    );
    options
}

fn form(session: &Session, action: &str, revision: u64, extra: &str) -> String {
    format!(
        "csrf={}&action_csrf={}&expected_revision={revision}{extra}",
        session.csrf.as_str(),
        session.action(action),
    )
}

fn manual_form(session: &Session, revision: u64, secret: &str) -> String {
    form(
        session,
        ACTION_MANUAL,
        revision,
        &format!("&app_id={FAKE_APP_ID}&app_secret={secret}&confirm_replace=1"),
    )
}

async fn request(
    env: &TestEnv,
    session: Option<&Session>,
    method: &str,
    uri: &str,
    body: String,
    origin: Option<&str>,
) -> Result<Response> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "127.0.0.1:7080");
    if let Some(session) = session {
        builder = builder.header(header::COOKIE, session.cookie.as_str());
    }
    if !body.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
    }
    if let Some(origin) = origin {
        builder = builder.header(header::ORIGIN, origin);
    }
    let request = builder.body(Body::from(body))?;
    server::app(env.state().clone())
        .oneshot(request)
        .await
        .map_err(Into::into)
}

async fn request_with_accept(
    env: &TestEnv,
    session: &Session,
    uri: &str,
    body: String,
    accept: &str,
) -> Result<Response> {
    server::app(env.state().clone())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header(header::HOST, "127.0.0.1:7080")
                .header(header::COOKIE, session.cookie.as_str())
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .header(header::ORIGIN, TEST_ORIGIN)
                .header(header::ACCEPT, accept)
                .body(Body::from(body))?,
        )
        .await
        .map_err(Into::into)
}

async fn poll_json(env: &TestEnv, session: &Session, poll: &PollForm) -> Result<serde_json::Value> {
    let response = request_with_accept(
        env,
        session,
        &poll.action,
        poll.encode(),
        "application/json",
    )
    .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .context("poll JSON content type")?
        .to_str()?
        .to_owned();
    assert!(
        content_type.starts_with("application/json"),
        "{content_type}"
    );
    let headers = format!("{:?}", response.headers());
    let body = text(response).await?;
    assert_no_secret(&headers, &body);
    Ok(serde_json::from_str(&body)?)
}

async fn poll_html(env: &TestEnv, session: &Session, poll: &PollForm) -> Result<String> {
    let response =
        request_with_accept(env, session, &poll.action, poll.encode(), "text/html").await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let headers = format!("{:?}", response.headers());
    let body = text(response).await?;
    assert_no_secret(&headers, &body);
    assert_unique_html_ids(&body);
    Ok(body)
}

async fn text(response: Response) -> Result<String> {
    let bytes = to_bytes(response.into_body(), 256 * 1024).await?;
    Ok(String::from_utf8(bytes.to_vec())?)
}

async fn wait_online(env: &TestEnv) -> Result<()> {
    let result = tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let snapshot = env.state().channels.read().await.clone();
            if env
                .state()
                .channels
                .read()
                .await
                .get(&env.route())
                .is_some_and(|handle| handle.state == ChannelState::Online)
            {
                return Ok(());
            }
            if let Some(handle) = snapshot.get(&env.route())
                && handle.state == ChannelState::Error
            {
                bail!(
                    "QQ channel entered Error: {:?}; requests={:?}",
                    handle.last_error,
                    env.fixture().requests()
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let outcome = result.with_context(|| {
        format!(
            "QQ channel did not become online; state={:?}; requests={:?}",
            env.state().channels.try_read().map(|channels| {
                channels.get(&env.route()).map(|handle| {
                    (
                        handle.state,
                        handle.last_error,
                        handle.tx.is_some(),
                        handle.generation,
                    )
                })
            }),
            env.fixture().requests()
        )
    });
    outcome?
}

async fn wait_for_token_request(fixture: &Fixture, expected: usize) -> Result<()> {
    let result = tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            if fixture.token_requests().len() >= expected {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let outcome = result.with_context(|| {
        format!(
            "QQ fixture did not receive token request {expected}; requests={:?}",
            fixture.requests()
        )
    });
    outcome?
}

async fn revision(env: &TestEnv) -> Result<u64> {
    env.state()
        .channel_manager
        .revision(env.state(), &env.route())
        .await
}

fn assert_no_secret(headers: &str, body: &str) {
    assert_response_has_no_secret(headers, body);
}

fn assert_body_has_no_secret(body: &str) {
    assert_response_has_no_secret("", body);
}

fn assert_response_has_no_secret(headers: &str, body: &str) {
    for secret in [
        FAKE_APP_SECRET,
        SECOND_SECRET,
        SCANNED_SECRET,
        SCANNED_ACCESS_TOKEN,
    ] {
        assert!(!body.contains(secret), "response body leaked secret");
        assert!(!headers.contains(secret), "response headers leaked secret");
    }
    assert!(
        !body.contains(&env_secret_name()),
        "response leaked env name"
    );
}

fn env_secret_name() -> String {
    "IM_GATEWAY_WEBUI_QQ_TEST_UNSET_SECRET".to_owned()
}

#[derive(Default)]
struct QrState {
    key: Mutex<Option<Zeroizing<Vec<u8>>>>,
    creates: AtomicUsize,
    arrivals: AtomicUsize,
    completions: AtomicUsize,
}

/// 与生产 LoginManager 真实交互的扫码服务；AES key 只用于加密显式假秘密。
struct QrFixture {
    state: Arc<QrState>,
    create_url: String,
    poll_url: String,
    server: JoinHandle<()>,
}

impl QrFixture {
    async fn start() -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind QR loopback listener")?;
        let addr = listener.local_addr()?;
        let state = Arc::new(QrState::default());
        let app = axum::Router::new()
            .route("/create", post(qr_create))
            .route("/poll", post(qr_poll))
            .with_state(Arc::clone(&state));
        let server = tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, app).await {
                tracing::error!(%error, "QR loopback server stopped");
            }
        });
        Ok(Self {
            state,
            create_url: format!("http://{addr}/create"),
            poll_url: format!("http://{addr}/poll"),
            server,
        })
    }

    fn create_url(&self) -> String {
        self.create_url.clone()
    }

    fn poll_url(&self) -> String {
        self.poll_url.clone()
    }

    fn creates(&self) -> usize {
        self.state.creates.load(Ordering::SeqCst)
    }

    fn poll_arrivals(&self) -> usize {
        self.state.arrivals.load(Ordering::SeqCst)
    }

    fn poll_completions(&self) -> usize {
        self.state.completions.load(Ordering::SeqCst)
    }

    async fn shutdown(self) {
        self.server.abort();
        let _ = self.server.await;
    }
}

async fn qr_create(State(state): State<Arc<QrState>>, body: Bytes) -> axum::response::Response {
    use base64::Engine as _;

    let request: serde_json::Value =
        serde_json::from_slice(&body).expect("QR create request must be JSON");
    let encoded = request
        .get("key")
        .and_then(|key| key.as_str())
        .expect("QR key");
    let key = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .expect("QR key base64");
    assert_eq!(key.len(), 32);
    *state
        .key
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Zeroizing::new(key));
    state.creates.fetch_add(1, Ordering::SeqCst);
    (
        [(header::CONTENT_TYPE, "application/json")],
        json!({"retcode": 0, "data": {"task_id": QR_TASK_ID}}).to_string(),
    )
        .into_response()
}

async fn qr_poll(State(state): State<Arc<QrState>>, body: Bytes) -> axum::response::Response {
    use aes_gcm::{
        Aes256Gcm, KeyInit,
        aead::{Aead, Payload},
    };
    use base64::Engine as _;

    state.arrivals.fetch_add(1, Ordering::SeqCst);
    let request: serde_json::Value =
        serde_json::from_slice(&body).expect("QR poll request must be JSON");
    assert_eq!(request, json!({"task_id": QR_TASK_ID}));
    let key = state
        .key
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
        .expect("QR key was created");
    let cipher = Aes256Gcm::new_from_slice(key.as_slice()).expect("QR AES key");
    let nonce = [7_u8; 12];
    let sealed = cipher
        .encrypt(
            (&nonce).into(),
            Payload {
                msg: SCANNED_SECRET.as_bytes(),
                aad: &[],
            },
        )
        .expect("encrypt fake scanned secret");
    let mut encrypted = nonce.to_vec();
    encrypted.extend_from_slice(&sealed);
    state.completions.fetch_add(1, Ordering::SeqCst);
    (
        [(header::CONTENT_TYPE, "application/json")],
        json!({
            "retcode": 0,
            "data": {
                "status": 2,
                "bot_appid": SCANNED_APP_ID,
                "bot_encrypt_secret": base64::engine::general_purpose::STANDARD.encode(encrypted),
            }
        })
        .to_string(),
    )
        .into_response()
}

/// 读取起始标签中的布尔属性或普通属性值。
fn html_attr<'a>(tag: &'a str, name: &str) -> Option<&'a str> {
    tag.split_whitespace()
        .filter_map(|attribute| attribute.split_once('='))
        .find_map(|(key, value)| (key == name).then_some(value.trim_matches(['"', '\''])))
        .or_else(|| {
            tag.split_whitespace()
                .any(|attribute| attribute == name)
                .then_some("")
        })
}

#[derive(Clone)]
struct PollForm {
    action: String,
    fields: BTreeMap<String, String>,
}

fn assert_unique_html_ids(page: &str) {
    let mut ids = std::collections::BTreeSet::new();
    for tag in page.split('<').skip(1) {
        let Some(tag) = tag.split_once('>').map(|(tag, _)| tag) else {
            continue;
        };
        if let Some(id) = html_attr(tag, "id") {
            assert!(ids.insert(id), "duplicate HTML id {id}");
        }
    }
}

fn parse_poll_form(page: &str) -> PollForm {
    let (start, end) = page
        .match_indices("<form")
        .find_map(|(start, _)| {
            let tag = page[start..].split_once('>').expect("form tag").0;
            html_attr(tag, "data-qq-poll")?;
            let end = page[start..].find("</form>").map(|offset| start + offset)?;
            Some((start, end))
        })
        .unwrap_or_else(|| panic!("create response has no data-qq-poll form"));
    let tag = page[start..].split_once('>').expect("form tag").0;
    let action = html_attr(tag, "action").expect("poll form action");
    assert_eq!(action, "/ui/qq/qr/poll");
    let mut fields = BTreeMap::new();
    for input in page[start..end].split("<input").skip(1) {
        let tag = input.split_once('>').expect("input tag").0;
        if html_attr(tag, "type") != Some("hidden") {
            continue;
        }
        let name = html_attr(tag, "name").expect("hidden input name");
        let value = html_attr(tag, "value").unwrap_or_default();
        assert!(
            fields.insert(name.to_owned(), value.to_owned()).is_none(),
            "duplicate poll field {name}"
        );
    }
    PollForm {
        action: action.to_owned(),
        fields,
    }
}

impl PollForm {
    fn encode(&self) -> String {
        let mut url = reqwest::Url::parse(TEST_ORIGIN).expect("test origin");
        let mut serializer = url.query_pairs_mut();
        for (name, value) in &self.fields {
            serializer.append_pair(name, value);
        }
        drop(serializer);
        url.query().expect("encoded query").to_owned()
    }

    fn assert_submit_tokens(&self, session: &Session) {
        assert_eq!(self.fields.get("retry").map(String::as_str), Some("0"));
        assert_eq!(
            self.fields.get("csrf").map(String::as_str),
            Some(session.csrf.as_str())
        );
        assert_eq!(
            self.fields.get("action_csrf").map(String::as_str),
            Some(session.action(ACTION_QR_POLL).as_str())
        );
        assert_eq!(
            self.fields.get("submit_csrf").map(String::as_str),
            Some(session.action(ACTION_QR_SUBMIT).as_str())
        );
        assert!(
            !self.fields.contains_key("confirm_replace"),
            "create 后的轮询必须沿用创建确认，不能要求第二次确认"
        );
    }
}

impl PollForm {
    fn with_retry(&self, retry: &str) -> Self {
        let mut poll = self.clone();
        poll.fields.insert("retry".to_owned(), retry.to_owned());
        poll
    }
}

#[derive(Deserialize)]
struct ScanTokenRequest {
    #[serde(rename = "appId")]
    app_id: String,
    #[serde(rename = "clientSecret")]
    client_secret: String,
}

fn assert_scanned_token_request(env: &TestEnv) {
    let value = env
        .fixture()
        .token_requests()
        .pop()
        .expect("scan save must verify credentials upstream")
        .json();
    let request: ScanTokenRequest = serde_json::from_value(value).expect("scan token request JSON");
    assert_eq!(request.app_id, SCANNED_APP_ID);
    assert_eq!(request.client_secret, SCANNED_SECRET);
}

fn queue_scan_startup(env: &TestEnv) {
    for _ in 0..4 {
        env.fixture().enqueue(Reply::json(json!({
            "code": 0,
            "access_token": SCANNED_ACCESS_TOKEN,
            "expires_in": 7200
        })));
        env.fixture().enqueue_gateway();
        let mut script = support::WsScript::identify(SCANNED_ACCESS_TOKEN);
        script.hold_after_events = Duration::from_secs(30);
        env.fixture().enqueue(Reply::WebSocket(script));
    }
    // 第一份 token 供自动验证；随后新 adapter 消费 token → gateway → WS 启动序列。
    env.fixture().enqueue(Reply::json(json!({
        "code": 0,
        "access_token": SCANNED_ACCESS_TOKEN,
        "expires_in": 7200
    })));
}

async fn create_scan_form(
    env: &TestEnv,
    session: &Session,
    revision: u64,
    confirm_replace: bool,
) -> Result<PollForm> {
    let creates_before = env.qr().creates();
    let body = format!(
        "csrf={}&action_csrf={}&submit_csrf={}&expected_revision={revision}{}",
        session.csrf.as_str(),
        session.action(ACTION_QR_CREATE),
        session.action(ACTION_QR_SUBMIT),
        if confirm_replace {
            "&confirm_replace=1"
        } else {
            ""
        },
    );
    let response = request(
        env,
        Some(session),
        "POST",
        "/ui/qq/qr/create",
        body,
        Some(TEST_ORIGIN),
    )
    .await?;
    if response.status() != StatusCode::OK {
        let status = response.status();
        let headers = format!("{:?}", response.headers());
        let page = text(response).await?;
        panic!("QR create failed: status={status}; headers={headers}; body={page}");
    }
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let headers = format!("{:?}", response.headers());
    let page = text(response).await?;
    assert_no_secret(&headers, &page);
    assert_unique_html_ids(&page);
    assert!(
        page.contains("data:image/svg+xml;base64,"),
        "HTML 客户端创建后必须直接看到二维码"
    );
    assert!(page.contains("状态：Waiting"), "HTML 回退必须显示扫码状态");
    let poll = parse_poll_form(&page);
    poll.assert_submit_tokens(session);
    assert_eq!(
        poll.fields.get("expected_revision").map(String::as_str),
        Some(revision.to_string().as_str())
    );
    assert_eq!(poll.fields.len(), 5);
    assert_eq!(env.qr().creates(), creates_before + 1);
    Ok(poll)
}

async fn scan_view(env: &TestEnv, session: &Session, revision: u64) -> Result<Option<QrTaskView>> {
    env.state()
        .qq_login
        .view(&env.route(), session.id.as_str(), revision)
        .await
        .context("read QR task view")
}

async fn wait_scan_view(
    env: &TestEnv,
    session: &Session,
    revision: u64,
    ready: impl Fn(&QrTaskView) -> bool,
    description: &str,
) -> Result<QrTaskView> {
    let result = tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            if let Some(view) = scan_view(env, session, revision).await?
                && ready(&view)
            {
                return Ok(view);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let view = scan_view(env, session, revision).await.ok().flatten();
    let outcome = result.with_context(|| {
        format!(
            "background QR poller did not reach {description}; arrivals={}; completions={}; token_requests={}; view={:?}; requests={:?}",
            env.qr().poll_arrivals(),
            env.qr().poll_completions(),
            env.fixture().token_requests().len(),
            view,
            env.fixture().requests()
        )
    });
    outcome?
}

async fn wait_scan_error(
    env: &TestEnv,
    session: &Session,
    revision: u64,
    detail: &str,
) -> Result<()> {
    wait_scan_view(
        env,
        session,
        revision,
        |view| {
            view.status == QrStatus::Complete
                && !view.saving
                && view.error == Some(detail)
                && view.error_retryable
        },
        &format!("retryable error {detail:?}"),
    )
    .await?;
    Ok(())
}

async fn wait_scan_saving(env: &TestEnv, session: &Session, revision: u64) -> Result<()> {
    wait_scan_view(
        env,
        session,
        revision,
        |view| view.status == QrStatus::Complete && view.saving,
        "saving",
    )
    .await?;
    Ok(())
}

async fn submit_scan_poll(env: &TestEnv, session: &Session, poll: &PollForm) -> Result<String> {
    let response = request(
        env,
        Some(session),
        "POST",
        &poll.action,
        poll.encode(),
        Some(TEST_ORIGIN),
    )
    .await?;
    let decoded: BTreeMap<String, String> =
        reqwest::Url::parse(&format!("{TEST_ORIGIN}/?{}", poll.encode()))
            .expect("decode poll form")
            .query_pairs()
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
    assert_eq!(
        decoded, poll.fields,
        "encoded form must preserve every field"
    );
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let headers = format!("{:?}", response.headers());
    let body = text(response).await?;
    assert_no_secret(&headers, &body);
    Ok(body)
}

async fn audit_count(env: &TestEnv, action: &str) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT COUNT(*) FROM audit_log WHERE actor = 'admin' AND action = ?")
            .bind(action)
            .fetch_one(&env.state().pool)
            .await?,
    )
}

async fn assert_no_scan_activity(env: &TestEnv, token_requests: usize) -> Result<()> {
    // 给后台任务一次运行机会，避免把“尚未检查会话”误判为已安全停止。
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(env.fixture().token_requests().len(), token_requests);
    assert_eq!(revision(env).await?, 0);
    assert_eq!(audit_count(env, "webui.qq.scan_saved").await?, 0);
    Ok(())
}

async fn create_scan_denied_before_network(
    env: &TestEnv,
    session: &Session,
    body: String,
    origin: Option<&str>,
    label: &str,
) -> Result<()> {
    let response = request(env, Some(session), "POST", "/ui/qq/qr/create", body, origin).await?;
    assert!(response.status().is_client_error(), "{label}");
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    assert_body_has_no_secret(&text(response).await?);
    assert_eq!(env.qr().creates(), 0, "{label}: 不得联网创建二维码");
    assert!(env.fixture().requests().is_empty(), "{label}: 不得访问 QQ");
    Ok(())
}

async fn qq_page(env: &TestEnv, session: &Session) -> Result<String> {
    let response = request(env, Some(session), "GET", "/ui/qq", String::new(), None).await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let headers = format!("{:?}", response.headers());
    let body = text(response).await?;
    assert_no_secret(&headers, &body);
    assert_unique_html_ids(&body);
    Ok(body)
}

async fn assert_complete_without_submission(env: &TestEnv, session: &Session) -> Result<()> {
    let page = request(env, Some(session), "GET", "/ui/qq", String::new(), None).await?;
    assert_eq!(page.status(), StatusCode::OK);
    assert_eq!(page.headers()[header::CACHE_CONTROL], "no-store");
    let headers = format!("{:?}", page.headers());
    let html = text(page).await?;
    assert_no_secret(&headers, &html);
    assert_unique_html_ids(&html);
    assert!(
        html.contains("状态：Complete"),
        "HTML 回退必须显示已完成的扫码状态"
    );
    parse_poll_form(&html).assert_submit_tokens(session);
    Ok(())
}

async fn submit_scan_ok(env: &TestEnv, session: &Session, poll: &PollForm) -> Result<String> {
    let body = submit_scan_poll(env, session, poll).await?;
    assert!(!body.contains("请核对"), "扫码完成后不应要求第二次确认");
    assert!(body.contains("扫码绑定已保存"));
    Ok(body)
}

/// 先建立手动绑定并上线，返回旧通道身份及记录字节，供失败回滚断言。
async fn start_seeded_binding(env: &TestEnv) -> Result<(u64, u64, Vec<u8>)> {
    env.seed_binding().await?;
    env.state().channel_manager.start_all(env.state()).await?;
    env.fixture().enqueue(Reply::json(json!({
        "code": 0,
        "access_token": OLD_ACCESS_TOKEN,
        "expires_in": 7200
    })));
    env.fixture().enqueue_gateway();
    let mut old_script = support::WsScript::identify(OLD_ACCESS_TOKEN);
    old_script.hold_after_events = Duration::from_secs(30);
    env.fixture().enqueue(Reply::WebSocket(old_script));
    wait_online(env).await?;
    let old_revision = revision(env).await?;
    assert_eq!(old_revision, 1);
    let old_generation = env
        .state()
        .channels
        .read()
        .await
        .get(&env.route())
        .map(|handle| handle.generation)
        .context("old channel generation")?;
    let store = env
        .state()
        .channel_manager
        .credential_store()
        .context("credential store")?;
    let record_path = store.directory().join("record.json");
    Ok((old_revision, old_generation, fs::read(record_path)?))
}

/// 拒绝必须发生在 Hold 后的回滚路径，不能误停旧通道或丢掉可重试凭据。
async fn assert_seeded_binding_unchanged(
    env: &TestEnv,
    old_revision: u64,
    old_generation: u64,
    old_record_bytes: &[u8],
) -> Result<()> {
    assert_eq!(revision(env).await?, old_revision);
    let store = env
        .state()
        .channel_manager
        .credential_store()
        .context("credential store")?;
    assert_eq!(
        fs::read(store.directory().join("record.json"))?,
        old_record_bytes
    );
    let current = store
        .load(&env.route())?
        .context("old binding disappeared")?;
    assert_eq!(current.app_id.as_deref(), Some(FAKE_APP_ID));
    assert_eq!(
        current.secret.as_ref().map(|secret| secret.expose_secret()),
        Some(FAKE_APP_SECRET)
    );
    assert!(!current.disabled);
    assert_eq!(current.source, CredentialSource::WebUiManual);
    let handle = env
        .state()
        .channels
        .read()
        .await
        .get(&env.route())
        .cloned()
        .context("old channel disappeared")?;
    assert_eq!(handle.state, ChannelState::Online);
    assert_eq!(handle.generation, old_generation);
    assert!(handle.tx.is_some());
    assert_eq!(env.qr().poll_completions(), 1);
    assert_eq!(audit_count(env, "webui.qq.scan_saved").await?, 0);
    assert_eq!(audit_count(env, "webui.qq.scan_failed").await?, 1);
    Ok(())
}

async fn assert_scan_bound(env: &TestEnv, expected_revision: u64) -> Result<()> {
    assert_eq!(revision(env).await?, expected_revision);
    let route = env
        .state()
        .channel_manager
        .qq_route(env.state(), &env.route())
        .await?
        .context("saved QQ route")?;
    assert!(route.bound);
    assert!(!route.record.disabled);
    assert_eq!(route.record.app_id.as_deref(), Some(SCANNED_APP_ID));
    assert_eq!(route.record.source, CredentialSource::WebUiScan);
    assert_eq!(
        route
            .record
            .secret
            .as_ref()
            .map(|secret| secret.expose_secret()),
        Some(SCANNED_SECRET)
    );
    assert_eq!(
        env.qr().poll_completions(),
        1,
        "complete 后后台不得重复解密提交"
    );
    wait_online(env).await?;
    let online = env
        .state()
        .channels
        .read()
        .await
        .get(&env.route())
        .cloned()
        .context("online QQ channel")?;
    assert_eq!(online.state, ChannelState::Online);
    assert!(online.tx.is_some());
    let saved = env
        .state()
        .channel_manager
        .credential_store()
        .context("credential store")?
        .load(&env.route())?
        .context("durable scan record")?;
    assert_eq!(saved.revision, expected_revision);
    assert_eq!(saved.source, CredentialSource::WebUiScan);
    Ok(())
}

async fn scan_flow(
    env: &TestEnv,
    session: &Session,
    initial_revision: u64,
    confirm_replace: bool,
) -> Result<()> {
    create_scan_form(env, session, initial_revision, confirm_replace).await?;
    // 页面加载后不请求 poll：先由后台 poller 独立完成扫码结果。
    assert_eq!(env.qr().poll_arrivals(), 0);
    let token_requests_before = env.fixture().token_requests().len();
    // QR Complete 后立即自动请求 token，完整启动序列必须先入队。
    queue_scan_startup(env);
    wait_for_token_request(env.fixture(), token_requests_before + 1).await?;
    // 上游 token 验证完成后，新 adapter 还会独立获取启动 token。
    wait_for_token_request(env.fixture(), token_requests_before + 2).await?;
    assert_scanned_token_request(env);
    assert_eq!(
        env.fixture().token_requests().len(),
        token_requests_before + 2,
        "无浏览器请求也必须完成验证与 adapter 启动"
    );
    assert!(
        scan_view(env, session, initial_revision).await?.is_none(),
        "自动保存成功后必须清除扫码任务"
    );
    assert_scan_bound(env, initial_revision + 1).await?;
    assert_eq!(audit_count(env, "webui.qq.scan_saved").await?, 1);
    // 旧任务的迟到 cleanup 不得取消提交后新建的下一代二维码。
    let replacement = create_scan_form(env, session, initial_revision + 1, true).await?;
    let view = scan_view(env, session, initial_revision + 1)
        .await?
        .expect("replacement QR task");
    assert_eq!(view.status, QrStatus::Waiting);
    assert!(!view.saving);
    assert_eq!(
        replacement.fields.get("retry").map(String::as_str),
        Some("0")
    );
    Ok(())
}

#[tokio::test]
async fn scan_flow_auto_completes_after_background_poller_for_first_binding() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                assert_eq!(revision(env).await?, 0);
                scan_flow(env, &session, 0, false).await
            })
        },
    )
    .await
}

#[tokio::test]
async fn scan_flow_auto_completes_rebinding_with_create_time_confirmation() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                env.seed_binding().await?;
                env.state().channel_manager.start_all(env.state()).await?;
                env.fixture().enqueue(Reply::json(json!({
                    "code": 0,
                    "access_token": "FAKE_ACCESS_TOKEN_BINDING_1",
                    "expires_in": "7200"
                })));
                env.fixture().enqueue_gateway();
                let mut old_script = support::WsScript::identify("FAKE_ACCESS_TOKEN_BINDING_1");
                old_script.hold_after_events = Duration::from_secs(30);
                env.fixture().enqueue(Reply::WebSocket(old_script));
                wait_online(env).await?;
                let old_generation = env
                    .state()
                    .channels
                    .read()
                    .await
                    .get(&env.route())
                    .map(|handle| handle.generation)
                    .context("old channel generation")?;

                let missing_confirmation = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/qr/create",
                    format!(
                        "csrf={}&action_csrf={}&submit_csrf={}&expected_revision=1",
                        session.csrf.as_str(),
                        session.action(ACTION_QR_CREATE),
                        session.action(ACTION_QR_SUBMIT)
                    ),
                    Some(TEST_ORIGIN),
                )
                .await?;
                assert_eq!(missing_confirmation.status(), StatusCode::BAD_REQUEST);
                assert_body_has_no_secret(&text(missing_confirmation).await?);
                assert_eq!(env.qr().creates(), 0, "缺少创建确认不得联网生成二维码");

                scan_flow(env, &session, 1, true).await?;
                let new_generation = env
                    .state()
                    .channels
                    .read()
                    .await
                    .get(&env.route())
                    .map(|handle| handle.generation)
                    .context("new channel generation")?;
                assert!(new_generation > old_generation);
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn rejected_scan_submission_preserves_complete_credentials_for_retry() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                let (old_revision, old_generation, old_record) = start_seeded_binding(env).await?;
                let poll = create_scan_form(env, &session, old_revision, true).await?;
                // 首次自动提交：服务端验证明确拒绝，不能消费后台已完成的凭据。
                env.fixture().enqueue(Reply::json(json!({
                    "code": 100007,
                    "message": "FAKE upstream rejection must not be echoed"
                })));
                wait_scan_error(env, &session, old_revision, SCAN_REJECTION_DETAIL).await?;
                assert_scanned_token_request(env);
                assert_eq!(env.fixture().token_requests().len(), 2);
                assert_seeded_binding_unchanged(env, old_revision, old_generation, &old_record)
                    .await?;

                // 普通自动/手动轮询都不得隐式重试；页面仍显示 Complete 与错误详情。
                let ordinary = poll_json(env, &session, &poll).await?;
                assert_eq!(ordinary["qr"]["status"], "Complete");
                assert_eq!(ordinary["qr"]["error"], SCAN_REJECTION_DETAIL);
                assert_eq!(ordinary["qr"]["error_retryable"], true);
                assert_eq!(poll.fields.get("retry").map(String::as_str), Some("0"));
                let view = scan_view(env, &session, old_revision)
                    .await?
                    .expect("failed submission preserves task");
                assert_eq!(view.status, QrStatus::Complete);
                assert!(!view.saving);
                assert_eq!(view.error, Some(SCAN_REJECTION_DETAIL));
                assert!(view.error_retryable);
                assert_eq!(env.fixture().token_requests().len(), 2);
                let html = poll_html(env, &session, &poll).await?;
                assert!(html.contains(SCAN_REJECTION_DETAIL));
                assert!(html.contains("状态：Complete"));
                assert_complete_without_submission(env, &session).await?;
                assert_seeded_binding_unchanged(env, old_revision, old_generation, &old_record)
                    .await?;

                // 只有显式 retry=1 才重新验证；完整启动序列须在请求前预置。
                queue_scan_startup(env);
                assert_eq!(env.fixture().token_requests().len(), 2);
                submit_scan_ok(env, &session, &poll.with_retry("1")).await?;
                assert_scanned_token_request(env);
                assert_eq!(env.fixture().token_requests().len(), 4);
                assert_scan_bound(env, old_revision + 1).await?;
                assert_eq!(audit_count(env, "webui.qq.scan_saved").await?, 1);
                let page = qq_page(env, &session).await?;
                assert!(page.contains("id=\"qq-poll-create\""), "保存后可再次生成");
                assert!(!page.contains("data-qq-poll"));
                assert!(audit_count(env, "webui.qq.scan_failed").await? <= 1);
                assert!(
                    env.state()
                        .qq_login
                        .view(&env.route(), session.id.as_str(), old_revision + 1)
                        .await?
                        .is_none(),
                    "成功提交后不得再暴露旧凭据"
                );
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn rejected_scan_submission_cannot_be_retried_after_logout() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                let (old_revision, old_generation, old_record) = start_seeded_binding(env).await?;
                let poll = create_scan_form(env, &session, old_revision, true).await?;
                env.fixture().enqueue(Reply::json(json!({
                    "code": 100007,
                    "message": "FAKE upstream rejection must not be echoed"
                })));
                wait_scan_error(env, &session, old_revision, SCAN_REJECTION_DETAIL).await?;
                assert_scanned_token_request(env);
                assert_seeded_binding_unchanged(env, old_revision, old_generation, &old_record)
                    .await?;

                let logout = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/logout",
                    format!("csrf={}", session.csrf.as_str()),
                    Some(TEST_ORIGIN),
                )
                .await?;
                assert_eq!(logout.status(), StatusCode::SEE_OTHER);
                assert_eq!(env.qr().poll_completions(), 1);
                let retry = request(
                    env,
                    Some(&session),
                    "POST",
                    &poll.action,
                    poll.encode(),
                    Some(TEST_ORIGIN),
                )
                .await?;
                assert_eq!(retry.status(), StatusCode::FORBIDDEN);
                assert_eq!(retry.headers()[header::CACHE_CONTROL], "no-store");
                assert_body_has_no_secret(&text(retry).await?);
                assert_eq!(env.fixture().token_requests().len(), 2);
                assert_eq!(revision(env).await?, old_revision);
                assert_eq!(
                    fs::read(
                        env.state()
                            .channel_manager
                            .credential_store()
                            .context("credential store")?
                            .directory()
                            .join("record.json")
                    )?,
                    old_record
                );
                assert_eq!(audit_count(env, "webui.qq.scan_saved").await?, 0);
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn scan_flow_completion_cannot_bypass_csrf_origin_or_session_guards() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                let create_body = format!(
                    "csrf={}&action_csrf={}&submit_csrf={}&expected_revision=0",
                    session.csrf.as_str(),
                    session.action(ACTION_QR_CREATE),
                    session.action(ACTION_QR_SUBMIT)
                );
                let denied = [
                    ("no session", None, create_body.clone(), Some(TEST_ORIGIN)),
                    (
                        "missing csrf",
                        Some(&session),
                        create_body.replace(&format!("csrf={}", session.csrf.as_str()), "csrf="),
                        Some(TEST_ORIGIN),
                    ),
                    (
                        "cross action",
                        Some(&session),
                        format!(
                            "csrf={}&action_csrf={}&expected_revision=0",
                            session.csrf.as_str(),
                            session.action(ACTION_REVOKE)
                        ),
                        Some(TEST_ORIGIN),
                    ),
                    (
                        "missing submit csrf",
                        Some(&session),
                        format!(
                            "csrf={}&action_csrf={}&expected_revision=0",
                            session.csrf.as_str(),
                            session.action(ACTION_QR_CREATE)
                        ),
                        Some(TEST_ORIGIN),
                    ),
                    ("missing origin", Some(&session), create_body.clone(), None),
                    (
                        "cross origin",
                        Some(&session),
                        create_body.clone(),
                        Some("http://evil.example"),
                    ),
                ];
                for (label, requester, body, origin) in denied {
                    if requester.is_none() {
                        let response =
                            request(env, None, "POST", "/ui/qq/qr/create", body, origin).await?;
                        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{label}");
                        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
                        assert_body_has_no_secret(&text(response).await?);
                        assert_eq!(env.qr().creates(), 0);
                        assert!(env.fixture().requests().is_empty());
                        continue;
                    }
                    create_scan_denied_before_network(
                        env,
                        requester.expect("session checked above"),
                        body,
                        origin,
                        label,
                    )
                    .await?;
                }

                let poll = create_scan_form(env, &session, 0, false).await?;
                // 合法创建已包含授权；轮询缺少 CSRF 或 Origin 不影响服务端保存。
                let no_csrf = "expected_revision=0&retry=0".to_owned();
                for (body, origin) in [
                    (poll.encode(), None),
                    (no_csrf.clone(), None),
                    (no_csrf.clone(), Some(TEST_ORIGIN)),
                ] {
                    let response =
                        request(env, Some(&session), "POST", &poll.action, body, origin).await?;
                    assert_eq!(response.status(), StatusCode::FORBIDDEN);
                    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
                    assert_body_has_no_secret(&text(response).await?);
                    assert_eq!(revision(env).await?, 0);
                    assert!(env.fixture().token_requests().is_empty());
                    assert_eq!(env.qr().poll_completions(), 0);
                }
                // 错误 revision 只返回状态页，不能触发提交或取消后台任务。
                let wrong_revision = poll
                    .encode()
                    .replace("expected_revision=0", "expected_revision=1");
                let response = request(
                    env,
                    Some(&session),
                    "POST",
                    &poll.action,
                    wrong_revision,
                    Some(TEST_ORIGIN),
                )
                .await?;
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
                assert_body_has_no_secret(&text(response).await?);
                assert!(env.fixture().token_requests().is_empty());
                assert!(scan_view(env, &session, 0).await?.is_some());

                // 此后无需任何浏览器 POST、CSRF 或 Origin，服务端轮询独立保存。
                queue_scan_startup(env);
                wait_for_token_request(env.fixture(), 1).await?;
                wait_for_token_request(env.fixture(), 2).await?;
                assert_scanned_token_request(env);
                assert_eq!(env.fixture().token_requests().len(), 2);
                assert_scan_bound(env, 1).await?;
                assert_eq!(audit_count(env, "webui.qq.scan_saved").await?, 1);
                let _ = poll;
                assert!(
                    scan_view(env, &session, 0).await?.is_none(),
                    "保存后不能保留扫码凭据"
                );
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn unauthenticated_and_csrf_origin_guards_fail_closed() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| Box::pin(async move {
            let page = request(env, None, "GET", "/ui/qq", String::new(), None).await?;
            assert_eq!(page.status(), StatusCode::SEE_OTHER);
            assert_eq!(page.headers()[header::LOCATION], "/ui/login");
            assert_eq!(page.headers()[header::CACHE_CONTROL], "no-store");

            let no_login = request(
                env,
                None,
                "POST",
                "/ui/qq/manual",
                "expected_revision=0".to_owned(),
                Some("http://127.0.0.1:7080"),
            )
            .await?;
            assert_eq!(no_login.status(), StatusCode::FORBIDDEN);

            let session = login(env).await?;
            let good = manual_form(&session, 0, FAKE_APP_SECRET);
            let cases = [
                (
                    "missing csrf",
                    good.replace(&format!("csrf={}", session.csrf.as_str()), "csrf="),
                ),
                (
                    "wrong csrf",
                    good.replace(session.csrf.as_str(), "wrong-csrf"),
                ),
                (
                    "cross action",
                    form(
                        &session,
                        ACTION_REVOKE,
                        0,
                        &format!(
                            "&app_id={FAKE_APP_ID}&app_secret={FAKE_APP_SECRET}&confirm_replace=1"
                        ),
                    ),
                ),
            ];
            for (label, body) in cases {
                let response = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/manual",
                    body,
                    Some("http://127.0.0.1:7080"),
                )
                .await?;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{label}");
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    }

    // 扫码创建也要求动作令牌与提交令牌；缺失/跨动作均在联网前拒绝。
    let qr_create = |submit_csrf: Option<String>| {
        form(
            &session,
            "qq:qr:create",
            0,
            &submit_csrf.map_or(String::new(), |value| format!("&submit_csrf={value}")),
        )
    };
    for submit in [None, Some(session.action(ACTION_REVOKE))] {
        let response = request(
            env,
            Some(&session),
            "POST",
            "/ui/qq/qr/create",
            qr_create(submit),
            Some("http://127.0.0.1:7080"),
        )
        .await?;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    }
    assert!(env.fixture().requests().is_empty());

            let origin_cases = [
                (None, false),
                (Some("http://evil.example"), false),
                (Some("null"), false),
                (Some("https://127.0.0.1:7080"), false),
                (Some("http://127.0.0.1:7080"), true),
            ];
            for (origin, allowed) in origin_cases {
                let response = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/manual",
                    manual_form(&session, 0, FAKE_APP_SECRET),
                    origin,
                )
                .await?;
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        if allowed {
            let body = text(response).await?;
            assert!(
                !body.contains("internal error"),
                "valid origin reached an internal error"
            );
        } else {
            assert!(
                matches!(
                    response.status(),
                    StatusCode::FORBIDDEN | StatusCode::BAD_REQUEST
                ),
                "origin {origin:?} status {}",
                response.status()
            );
        }
                if allowed {
                    break;
                }
            }

            // 重复 Origin 必须拒绝，即使其中一个正确。
            let duplicate = Request::builder()
                .method("POST")
                .uri("/ui/qq/manual")
                .header(header::HOST, "127.0.0.1:7080")
                .header(header::COOKIE, session.cookie.as_str())
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .header(header::ORIGIN, "http://127.0.0.1:7080")
                .header(header::ORIGIN, "http://127.0.0.1:7080")
                .body(Body::from(manual_form(&session, 1, FAKE_APP_SECRET)))?;
            let response = server::app(env.state().clone()).oneshot(duplicate).await?;
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            Ok(())
        }),
    )
    .await
}

#[tokio::test]
async fn qq_page_offers_scan_creation_before_any_task_exists() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                let page = qq_page(env, &session).await?;
                assert!(
                    page.contains("id=\"qq-poll-create\""),
                    "首次绑定必须有生成入口"
                );
                assert!(page.contains("action=\"/ui/qq/qr/create\""));
                assert!(page.contains("当前没有进行中的扫码任务"));
                assert!(!page.contains("data-qq-poll"));
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn scan_creation_without_credential_store_is_rejected_before_network() -> Result<()> {
    run_test(
        |config, _fixture| config.database.url = "sqlite::memory:".to_owned(),
        |env| {
            Box::pin(async move {
                assert!(env.state().channel_manager.credential_store().is_none());
                let session = login(env).await?;
                let page = qq_page(env, &session).await?;
                assert!(!page.contains("id=\"qq-poll-create\""));
                assert!(!page.contains("action=\"/ui/qq/qr/create\""));
                assert!(!page.contains("data-qq-poll"));
                assert!(page.contains("当前数据库未配置凭据存储"));

                let expected = revision(env).await?;
                let body = format!(
                    "csrf={}&action_csrf={}&submit_csrf={}&expected_revision={expected}",
                    session.csrf.as_str(),
                    session.action(ACTION_QR_CREATE),
                    session.action(ACTION_QR_SUBMIT),
                );
                let response = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/qr/create",
                    body,
                    Some(TEST_ORIGIN),
                )
                .await?;
                assert_eq!(response.status(), StatusCode::BAD_REQUEST);
                assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
                let headers = format!("{:?}", response.headers());
                let body = text(response).await?;
                assert_no_secret(&headers, &body);
                assert!(body.contains("当前数据库未配置凭据存储"));

                assert_eq!(env.qr().creates(), 0, "不得联网创建二维码");
                assert_eq!(env.qr().poll_arrivals(), 0, "不得启动二维码轮询");
                assert!(env.fixture().requests().is_empty(), "不得访问 QQ");
                assert!(scan_view(env, &session, expected).await?.is_none());
                assert_eq!(revision(env).await?, expected);
                assert_eq!(audit_count(env, "webui.qq.qr_created").await?, 0);
                assert_eq!(audit_count(env, "webui.qq.qr_create_failed").await?, 1);
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn manual_and_revoke_without_credential_store_are_rejected_before_network() -> Result<()> {
    run_test(
        |config, fixture| {
            config.database.url = "sqlite::memory:".to_owned();
            // 若存储门禁回退，凭据验证必须命中本地 fixture 而不是真实 QQ。
            config.channels[0].options = qq_options(fixture);
        },
        |env| {
            Box::pin(async move {
                assert!(env.state().channel_manager.credential_store().is_none());
                let session = login(env).await?;
                let page = qq_page(env, &session).await?;
                assert!(!page.contains("action=\"/ui/qq/manual\""));
                assert!(!page.contains("data-qq-manual-config"));
                assert!(!page.contains("action=\"/ui/qq/revoke\""));
                assert!(page.contains("当前数据库未配置凭据存储"));
                assert!(page.contains("手动配置、官方扫码和撤销绑定均不可用"));

                let expected = revision(env).await?;
                let manual = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/manual",
                    manual_form(&session, expected, FAKE_APP_SECRET),
                    Some(TEST_ORIGIN),
                )
                .await?;
                assert_eq!(manual.status(), StatusCode::BAD_REQUEST);
                assert_eq!(manual.headers()[header::CACHE_CONTROL], "no-store");
                let headers = format!("{:?}", manual.headers());
                let body = text(manual).await?;
                assert_no_secret(&headers, &body);
                assert!(body.contains("当前数据库未配置凭据存储"));

                let revoke = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/revoke",
                    form(&session, ACTION_REVOKE, expected, ""),
                    Some(TEST_ORIGIN),
                )
                .await?;
                assert_eq!(revoke.status(), StatusCode::BAD_REQUEST);
                assert_eq!(revoke.headers()[header::CACHE_CONTROL], "no-store");
                let headers = format!("{:?}", revoke.headers());
                let body = text(revoke).await?;
                assert_no_secret(&headers, &body);
                assert!(body.contains("当前数据库未配置凭据存储"));

                assert!(env.fixture().requests().is_empty(), "不得访问 QQ");
                assert_eq!(env.qr().creates(), 0);
                assert_eq!(env.qr().poll_arrivals(), 0);
                assert_eq!(revision(env).await?, expected);
                assert_eq!(audit_count(env, "webui.qq.manual_failed").await?, 1);
                assert_eq!(audit_count(env, "webui.qq.revoke_failed").await?, 1);
                assert_eq!(audit_count(env, "webui.qq.manual_saved").await?, 0);
                assert_eq!(audit_count(env, "webui.qq.revoked").await?, 0);
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn non_loopback_http_origin_is_rejected() -> Result<()> {
    run_test(
        |config, fixture| {
            config.channels[0].options = qq_options(fixture);
            config.webui.public_origin = Some("http://gateway.example:7080".to_owned());
            config.webui.secure_cookies = false;
        },
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                let response = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/manual",
                    manual_form(&session, 0, FAKE_APP_SECRET),
                    Some("http://gateway.example:7080"),
                )
                .await?;
                assert_eq!(response.status(), StatusCode::FORBIDDEN);
                assert_eq!(revision(env).await?, 0);
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn failed_manual_verification_preserves_binding_revision_and_sender() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                env.seed_binding().await?;
                env.state().channel_manager.start_all(env.state()).await?;
                env.fixture().enqueue(Reply::json(json!({
                    "code": 0,
                    "access_token": "FAKE_ACCESS_TOKEN_BINDING_1",
                    "expires_in": "7200"
                })));
                env.fixture().enqueue_gateway();
                env.fixture()
                    .enqueue(Reply::WebSocket(support::WsScript::identify(
                        "FAKE_ACCESS_TOKEN_BINDING_1",
                    )));
                wait_online(env).await?;
                let old_revision = revision(env).await?;
                let old_sender = env
                    .state()
                    .channels
                    .read()
                    .await
                    .get(&env.route())
                    .and_then(|handle| handle.tx.clone())
                    .context("old sender missing")?;
                let old_record = env
                    .state()
                    .channel_manager
                    .credential_store()
                    .context("credential store")?
                    .load(&env.route())?
                    .context("bound record")?;

                env.fixture().enqueue(Reply::http(
                    StatusCode::OK,
                    json!({"code": 100007, "message": "FAKE rejection must not be echoed"}),
                ));
                let response = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/manual",
                    manual_form(&session, old_revision, SECOND_SECRET),
                    Some("http://127.0.0.1:7080"),
                )
                .await?;
                assert_eq!(response.status(), StatusCode::BAD_REQUEST);
                let body = text(response).await?;
                assert_body_has_no_secret(&body);
                assert!(!body.contains("FAKE rejection"));
                assert_eq!(revision(env).await?, old_revision);
                let new_sender = env
                    .state()
                    .channels
                    .read()
                    .await
                    .get(&env.route())
                    .and_then(|handle| handle.tx.clone())
                    .context("sender missing after rejection")?;
                assert!(old_sender.same_channel(&new_sender));
                let new_record = env
                    .state()
                    .channel_manager
                    .credential_store()
                    .unwrap()
                    .load(&env.route())?
                    .unwrap();
                assert_eq!(new_record.revision, old_record.revision);
                assert_eq!(
                    new_record.secret.as_ref().unwrap().expose_secret(),
                    old_record.secret.as_ref().unwrap().expose_secret()
                );
                assert_eq!(new_record.source, CredentialSource::WebUiManual);
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn logout_during_token_verification_rejects_manual_without_touching_binding() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                env.seed_binding().await?;
                env.state().channel_manager.start_all(env.state()).await?;
                env.fixture().enqueue(Reply::json(json!({
                    "code": 0,
                    "access_token": "FAKE_ACCESS_TOKEN_BINDING_1",
                    "expires_in": "7200"
                })));
                env.fixture().enqueue_gateway();
                let mut script = support::WsScript::identify("FAKE_ACCESS_TOKEN_BINDING_1");
                script.hold_after_events = Duration::from_secs(30);
                env.fixture().enqueue(Reply::WebSocket(script));
                wait_online(env).await?;
                let old_revision = revision(env).await?;
                let old_sender = env
                    .state()
                    .channels
                    .read()
                    .await
                    .get(&env.route())
                    .and_then(|handle| handle.tx.clone())
                    .context("old sender missing")?;
                let store = env
                    .state()
                    .channel_manager
                    .credential_store()
                    .context("credential store")?;
                let credential_path = store.directory().join("record.json");
                let temp_path = store.directory().join("record.json.new");
                let old_record_bytes = fs::read(&credential_path)?;
                let old_record = store.load(&env.route())?.context("bound record")?;
                let token_requests_before = env.fixture().token_requests().len();
                let gate = Arc::new(Notify::new());
                env.fixture().enqueue(Reply::gated(
                    Arc::clone(&gate),
                    Reply::json(json!({
                        "code": 0,
                        "access_token": "FAKE_ACCESS_TOKEN_LOGOUT_RACE",
                        "expires_in": "7200"
                    })),
                ));

                let manual = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/manual",
                    manual_form(&session, old_revision, SECOND_SECRET),
                    Some("http://127.0.0.1:7080"),
                );
                tokio::pin!(manual);
                tokio::select! {
                    biased;
                    result = &mut manual => {
                        gate.notify_one();
                        let response = result?;
                        bail!(
                            "manual completed before the token response was released: {}",
                            response.status()
                        );
                    }
                    result = wait_for_token_request(
                        env.fixture(),
                        token_requests_before + 1,
                    ) => result?,
                };
                // logout 必须只等待最终提交门，不能等待仍被 fixture 阻塞的 token 验证。
                let logout = tokio::select! {
                    biased;
                    result = &mut manual => {
                        gate.notify_one();
                        let response = result?;
                        bail!(
                            "manual completed before logout: {}",
                            response.status()
                        );
                    }
                    result = tokio::time::timeout(
                        Duration::from_secs(2),
                        request(
                            env,
                            Some(&session),
                            "POST",
                            "/ui/logout",
                            format!("csrf={}", session.csrf.as_str()),
                            Some("http://127.0.0.1:7080"),
                        ),
                    ) => result,
                };
                gate.notify_one();
                let manual_response = tokio::time::timeout(Duration::from_secs(5), manual)
                    .await
                    .context("manual did not finish after releasing token response")??;
                let logout_response = logout
                    .context("logout did not complete while token verification was waiting")??;

                assert_eq!(logout_response.status(), StatusCode::SEE_OTHER);
                assert_eq!(manual_response.status(), StatusCode::FORBIDDEN);
                assert_eq!(manual_response.headers()[header::CACHE_CONTROL], "no-store");
                assert_body_has_no_secret(&text(manual_response).await?);
                assert_eq!(revision(env).await?, old_revision);
                assert_eq!(fs::read(&credential_path)?, old_record_bytes);
                assert!(
                    !temp_path.exists(),
                    "failed update left a credential temp file"
                );
                let current = store.load(&env.route())?.context("binding disappeared")?;
                assert_eq!(current.revision, old_record.revision);
                assert_eq!(
                    current.secret.as_ref().unwrap().expose_secret(),
                    old_record.secret.as_ref().unwrap().expose_secret()
                );
                let new_sender = env
                    .state()
                    .channels
                    .read()
                    .await
                    .get(&env.route())
                    .and_then(|handle| handle.tx.clone())
                    .context("old sender disappeared")?;
                assert!(old_sender.same_channel(&new_sender));
                assert_eq!(
                    env.fixture().token_requests().len(),
                    token_requests_before + 1
                );
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn logout_during_scan_validation_returns_session_error_without_saving() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                let (old_revision, old_generation, old_record) = start_seeded_binding(env).await?;
                let poll = create_scan_form(env, &session, old_revision, true).await?;
                let token_requests_before = env.fixture().token_requests().len();
                let gate = Arc::new(Notify::new());
                env.fixture().enqueue(Reply::gated(
                    Arc::clone(&gate),
                    Reply::json(json!({
                        "code": 0,
                        "access_token": SCANNED_ACCESS_TOKEN,
                        "expires_in": 7200
                    })),
                ));
                wait_for_token_request(env.fixture(), token_requests_before + 1).await?;
                let logout = tokio::time::timeout(
                    TEST_TIMEOUT,
                    request(
                        env,
                        Some(&session),
                        "POST",
                        "/ui/logout",
                        format!("csrf={}", session.csrf.as_str()),
                        Some(TEST_ORIGIN),
                    ),
                )
                .await;
                gate.notify_one();
                assert_eq!(
                    logout
                        .context("logout blocked on scan token validation")??
                        .status(),
                    StatusCode::SEE_OTHER
                );
                let logout_response = request(
                    env,
                    Some(&session),
                    "POST",
                    &poll.action,
                    poll.encode(),
                    Some(TEST_ORIGIN),
                )
                .await?;
                assert_eq!(logout_response.status(), StatusCode::FORBIDDEN);
                assert_eq!(logout_response.headers()[header::CACHE_CONTROL], "no-store");
                assert_body_has_no_secret(&text(logout_response).await?);
                assert!(
                    scan_view(env, &session, old_revision).await?.is_none(),
                    "logout 必须清除旧任务，迟到 token 响应不能恢复它"
                );
                // 后台提交在最终门禁复核会话，迟到响应只留下失败审计，不能落盘。
                tokio::time::timeout(TEST_TIMEOUT, async {
                    while audit_count(env, "webui.qq.scan_failed").await? == 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Ok::<(), anyhow::Error>(())
                })
                .await
                .context("logout did not settle the automatic scan submission")??;
                assert_seeded_binding_unchanged(env, old_revision, old_generation, &old_record)
                    .await?;
                assert_eq!(audit_count(env, "webui.qq.scan_saved").await?, 0);
                assert_eq!(
                    env.fixture().token_requests().len(),
                    token_requests_before + 1
                );
                Ok(())
            })
        },
    )
    .await
}

/// 429 与业务码 100001 都是可重试限流，不能误报为认证拒绝。
async fn scan_auto_error_classification(
    env: &TestEnv,
    reply: Reply,
    expected_detail: &str,
) -> Result<()> {
    let session = login(env).await?;
    let poll = create_scan_form(env, &session, 0, false).await?;
    env.fixture().enqueue(reply);
    wait_scan_error(env, &session, 0, expected_detail).await?;
    assert_scanned_token_request(env);
    assert_eq!(env.fixture().token_requests().len(), 1);
    assert_eq!(revision(env).await?, 0);
    assert_eq!(audit_count(env, "webui.qq.scan_saved").await?, 0);
    assert_eq!(audit_count(env, "webui.qq.scan_failed").await?, 1);
    assert_eq!(poll.fields.get("retry").map(String::as_str), Some("0"));

    // 普通轮询只呈现安全错误，不重新请求 token。
    let ordinary = poll_json(env, &session, &poll).await?;
    assert_eq!(ordinary["qr"]["status"], "Complete");
    assert_eq!(ordinary["qr"]["error"], expected_detail);
    assert_eq!(ordinary["qr"]["error_retryable"], true);
    assert_ne!(ordinary["qr"]["error"], SCAN_REJECTION_DETAIL);
    assert_eq!(env.fixture().token_requests().len(), 1);
    Ok(())
}

#[tokio::test]
async fn automatic_scan_submission_classifies_http_rate_limit_as_retryable() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                scan_auto_error_classification(
                    env,
                    Reply::http(
                        StatusCode::TOO_MANY_REQUESTS,
                        json!({"code": 100001, "message": "FAKE rate limit"}),
                    ),
                    SCAN_RATE_LIMIT_DETAIL,
                )
                .await
            })
        },
    )
    .await
}

#[tokio::test]
async fn automatic_scan_submission_classifies_business_rate_limit_as_retryable() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                scan_auto_error_classification(
                    env,
                    Reply::json(json!({"code": 100001, "message": "FAKE rate limit"})),
                    SCAN_RATE_LIMIT_DETAIL,
                )
                .await
            })
        },
    )
    .await
}

#[tokio::test]
async fn automatic_scan_submission_classifies_server_error_as_temporary() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                scan_auto_error_classification(
                    env,
                    Reply::http(
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({"message": "FAKE upstream unavailable"}),
                    ),
                    SCAN_TEMPORARY_DETAIL,
                )
                .await
            })
        },
    )
    .await
}

#[tokio::test]
async fn automatic_scan_submission_classifies_token_timeout_as_temporary() -> Result<()> {
    run_test(
        |config, fixture| {
            let mut options = qq_options(fixture);
            options.insert("request_timeout_ms".to_owned(), toml::Value::Integer(50));
            config.channels[0].options = options;
        },
        |env| {
            Box::pin(async move {
                scan_auto_error_classification(
                    env,
                    Reply::json(json!({"code": 0})).delayed(Duration::from_secs(1)),
                    SCAN_TEMPORARY_DETAIL,
                )
                .await
            })
        },
    )
    .await
}

#[tokio::test]
async fn automatic_scan_submission_stops_after_session_expires_before_qr_completion() -> Result<()>
{
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                // 捕获到短会话到期时间，watchdog 无需任何后续请求即可释放任务。
                sqlx::query("UPDATE admin_sessions SET expires_at = ? WHERE id = ?")
                    .bind(now_ms() + 500)
                    .bind(session.id.as_str())
                    .execute(&env.state().pool)
                    .await?;
                create_scan_form(env, &session, 0, false).await?;
                // 会话自然到期必须由 watchdog 主动释放任务，不能等待下一次页面请求或 TTL。
                tokio::time::timeout(TEST_TIMEOUT, async {
                    while scan_view(env, &session, 0).await?.is_some() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Ok::<(), anyhow::Error>(())
                })
                .await
                .context("expired administrator session did not release QR task")??;
                assert_no_scan_activity(env, 0).await?;
                assert_eq!(audit_count(env, "webui.qq.scan_failed").await?, 0);
                assert_eq!(audit_count(env, "webui.qq.scan_saved").await?, 0);
                assert_eq!(env.qr().poll_completions(), 0);
                let page =
                    request(env, Some(&session), "GET", "/ui/qq", String::new(), None).await?;
                assert_eq!(page.status(), StatusCode::SEE_OTHER);
                assert_eq!(page.headers()[header::LOCATION], "/ui/login");
                assert!(scan_view(env, &session, 0).await?.is_none());
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn expired_session_releases_qr_slot_for_a_new_login_without_page_poll() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let old_session = login(env).await?;
                sqlx::query("UPDATE admin_sessions SET expires_at = ? WHERE id = ?")
                    .bind(now_ms() + 500)
                    .bind(old_session.id.as_str())
                    .execute(&env.state().pool)
                    .await?;
                create_scan_form(env, &old_session, 0, false).await?;
                tokio::time::timeout(TEST_TIMEOUT, async {
                    while scan_view(env, &old_session, 0).await?.is_some() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Ok::<(), anyhow::Error>(())
                })
                .await
                .context("watchdog did not remove expired session task")??;

                // 不读取旧页面；新管理员直接创建二维码，证明真实槽位已经释放。
                let new_session = login(env).await?;
                create_scan_form(env, &new_session, 0, false).await?;
                assert!(scan_view(env, &new_session, 0).await?.is_some());
                assert_eq!(env.qr().creates(), 2);
                assert_eq!(env.fixture().token_requests().len(), 0);
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn logout_between_authorize_and_atomic_registration_cannot_leave_a_qr_task() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                let entered = Arc::new(Notify::new());
                let release = Arc::new(Notify::new());
                let paused = Arc::new(AtomicUsize::new(0));
                env.state().qq_login.set_session_check_hook(Arc::new({
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    let paused = Arc::clone(&paused);
                    move || {
                        let entered = Arc::clone(&entered);
                        let release = Arc::clone(&release);
                        let paused = Arc::clone(&paused);
                        Box::pin(async move {
                            if paused.fetch_add(1, Ordering::SeqCst) == 0 {
                                entered.notify_one();
                                release.notified().await;
                            }
                        })
                    }
                }));
                let body = format!(
                    "csrf={}&action_csrf={}&submit_csrf={}&expected_revision=0",
                    session.csrf.as_str(),
                    session.action(ACTION_QR_CREATE),
                    session.action(ACTION_QR_SUBMIT),
                );
                let create = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/qr/create",
                    body,
                    Some(TEST_ORIGIN),
                );
                tokio::pin!(create);
                tokio::select! {
                    result = &mut create => panic!("create reached registration before test hook: {result:?}"),
                    _ = entered.notified() => {}
                }

                let logout = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/logout",
                    format!("csrf={}", session.csrf.as_str()),
                    Some(TEST_ORIGIN),
                )
                .await?;
                assert_eq!(logout.status(), StatusCode::SEE_OTHER);
                assert_eq!(env.qr().creates(), 0);
                assert!(scan_view(env, &session, 0).await?.is_none());

                release.notify_one();
                let late_create = tokio::time::timeout(TEST_TIMEOUT, create)
                    .await
                    .context("late create did not finish after logout")??;
                assert_eq!(late_create.status(), StatusCode::FORBIDDEN);
                assert_eq!(late_create.headers()[header::CACHE_CONTROL], "no-store");
                assert_body_has_no_secret(&text(late_create).await?);
                assert_eq!(env.qr().creates(), 0, "登出后的旧请求不得联网");
                assert!(scan_view(env, &session, 0).await?.is_none());

                let new_session = login(env).await?;
                create_scan_form(env, &new_session, 0, false).await?;
                assert_eq!(env.qr().creates(), 1);
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn scan_create_session_recheck_database_failure_is_internal_not_credential_rejection()
-> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                let entered = Arc::new(Notify::new());
                let release = Arc::new(Notify::new());
                let paused = Arc::new(AtomicUsize::new(0));
                env.state().qq_login.set_session_check_hook(Arc::new({
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    let paused = Arc::clone(&paused);
                    move || {
                        let entered = Arc::clone(&entered);
                        let release = Arc::clone(&release);
                        let paused = Arc::clone(&paused);
                        Box::pin(async move {
                            if paused.fetch_add(1, Ordering::SeqCst) == 0 {
                                entered.notify_one();
                                release.notified().await;
                            }
                        })
                    }
                }));
                let body = format!(
                    "csrf={}&action_csrf={}&submit_csrf={}&expected_revision=0",
                    session.csrf.as_str(),
                    session.action(ACTION_QR_CREATE),
                    session.action(ACTION_QR_SUBMIT),
                );
                let create = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/qr/create",
                    body,
                    Some(TEST_ORIGIN),
                );
                tokio::pin!(create);
                tokio::select! {
                    result = &mut create => panic!("create reached session recheck before hook: {result:?}"),
                    _ = entered.notified() => {}
                }
                env.state().pool.close().await;
                release.notify_one();
                let response = tokio::time::timeout(TEST_TIMEOUT, create)
                    .await
                    .context("session recheck failure did not return")??;
                assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
                assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
                let headers = format!("{:?}", response.headers());
                let body = text(response).await?;
                assert_no_secret(&headers, &body);
                assert_eq!(body, "internal error");
                assert_eq!(env.qr().creates(), 0, "数据库复核失败不得联网");
                assert!(scan_view(env, &session, 0).await?.is_none());
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn session_expiry_during_scan_token_validation_blocks_final_save() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                let poll = create_scan_form(env, &session, 0, false).await?;
                let html = poll_html(env, &session, &poll).await?;
                assert!(html.contains("状态：Waiting"));
                assert!(html.contains("data:image/svg+xml;base64,"));
                let waiting = poll_json(env, &session, &poll).await?;
                assert_eq!(waiting["qr"]["status"], "Waiting");
                assert_eq!(waiting["revision"], 0);
                let gate = Arc::new(Notify::new());
                env.fixture().enqueue(Reply::gated(
                    Arc::clone(&gate),
                    Reply::json(json!({
                        "code": 0,
                        "access_token": SCANNED_ACCESS_TOKEN,
                        "expires_in": 7200
                    })),
                ));
                wait_scan_saving(env, &session, 0).await?;
                wait_for_token_request(env.fixture(), 1).await?;
                sqlx::query("UPDATE admin_sessions SET expires_at = 0 WHERE id = ?")
                    .bind(session.id.as_str())
                    .execute(&env.state().pool)
                    .await?;
                gate.notify_one();
                // 这里只改数据库到期时间，任务保留创建时捕获的绝对到期时间；
                // 最终提交仍必须重新读取数据库并拒绝保存。
                let view = wait_scan_view(
                    env,
                    &session,
                    0,
                    |view| {
                        view.status == QrStatus::Complete && !view.saving && view.error.is_some()
                    },
                    "session expiry during token validation",
                )
                .await?;
                assert_eq!(
                    view.error,
                    Some("管理员会话已失效；请重新登录并显式生成二维码。")
                );
                assert!(!view.error_retryable);
                assert_eq!(revision(env).await?, 0);
                assert_eq!(audit_count(env, "webui.qq.scan_saved").await?, 0);
                assert_eq!(audit_count(env, "webui.qq.scan_failed").await?, 1);
                assert_eq!(env.fixture().token_requests().len(), 1);
                assert!(!env.fixture().requests().iter().any(|request| {
                    request.path == "/gateway/bot" || request.path == "/gateway"
                }));
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn canceled_scan_with_advanced_revision_reports_revision_not_session_expiry() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                env.seed_binding().await?;
                let old_revision = revision(env).await?;
                create_scan_form(env, &session, old_revision, true).await?;
                let gate = Arc::new(Notify::new());
                env.fixture().enqueue(Reply::gated(
                    Arc::clone(&gate),
                    Reply::json(json!({
                        "code": 0,
                        "access_token": SCANNED_ACCESS_TOKEN,
                        "expires_in": 7200
                    })),
                ));
                wait_scan_saving(env, &session, old_revision).await?;
                wait_for_token_request(env.fixture(), 1).await?;
                // 直接推进 durable revision 并取消任务，模拟另一个已获胜的路由更新；
                // 最终 prepare 必须发现陈旧 expected 并归类为 revision，而不是会话失效。
                let store = env
                    .state()
                    .channel_manager
                    .credential_store()
                    .context("credential store")?;
                let tombstone = CredentialRecord {
                    app_id: None,
                    secret: None,
                    disabled: true,
                    revision: old_revision + 1,
                    source: CredentialSource::WebUiManual,
                    updated_at_ms: now_ms(),
                };
                store
                    .prepare_write(&env.route(), old_revision, &tombstone)?
                    .commit()?;
                env.state().qq_login.cancel_route(&env.route()).await;
                gate.notify_one();
                tokio::time::timeout(TEST_TIMEOUT, async {
                    loop {
                        let detail: Option<Option<String>> = sqlx::query_scalar(
                            "SELECT detail FROM audit_log WHERE actor = 'admin' AND action = 'webui.qq.scan_failed' ORDER BY created_at DESC LIMIT 1",
                        )
                        .fetch_optional(&env.state().pool)
                        .await?;
                        if let Some(Some(detail)) = detail {
                            assert_eq!(detail, "Revision");
                            return Ok::<(), anyhow::Error>(());
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .context("canceled scan did not settle after revision change")??;
                assert_eq!(revision(env).await?, old_revision + 1);
                assert_eq!(audit_count(env, "webui.qq.scan_saved").await?, 0);
                assert!(audit_count(env, "webui.qq.scan_failed").await? <= 1);
                assert_eq!(env.fixture().token_requests().len(), 1);
                let record = env
                    .state()
                    .channel_manager
                    .credential_store()
                    .context("credential store")?
                    .load(&env.route())?
                    .context("revoke tombstone")?;
                assert!(record.disabled);
                assert!(record.secret.is_none());
                assert!(
                    tokio::time::timeout(TEST_TIMEOUT, async {
                        while scan_view(env, &session, old_revision).await?.is_some() {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        Ok::<(), anyhow::Error>(())
                    })
                    .await
                    .context("logout did not eventually release scan task")?
                    .is_ok()
                );
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn shutdown_during_scan_token_validation_never_saves_or_hangs() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                create_scan_form(env, &session, 0, false).await?;
                let state = env.state().clone();
                let store = env
                    .state()
                    .channel_manager
                    .credential_store()
                    .context("credential store")?;
                let record = CredentialRecord {
                    app_id: Some(SCANNED_APP_ID.to_owned()),
                    secret: Some(SecretString::new(SCANNED_SECRET.to_owned())),
                    disabled: false,
                    revision: 1,
                    source: CredentialSource::WebUiScan,
                    updated_at_ms: now_ms(),
                };
                store.prepare_write(&env.route(), 0, &record)?;
                let record_path = store.directory().join("record.json");
                let fixture = env.fixture().clone();
                let gate = Arc::new(Notify::new());
                env.fixture().enqueue(Reply::gated(
                    Arc::clone(&gate),
                    Reply::json(json!({
                        "code": 0,
                        "access_token": SCANNED_ACCESS_TOKEN,
                        "expires_in": 7200
                    })),
                ));
                wait_scan_saving(env, &session, 0).await?;
                wait_for_token_request(env.fixture(), 1).await?;
                let shutdown_runner = tokio::spawn(async move {
                    let state = state.clone();
                    state.begin_shutdown();
                    state.qq_login.shutdown().await;
                    state
                        .channel_manager
                        .shutdown_all(&state, Duration::from_secs(2))
                        .await;
                    state.pool.close().await;
                });
                // token handler 已阻塞在 gate；停机必须 abort 提交器并先于该响应完成。
                tokio::time::timeout(TEST_TIMEOUT, shutdown_runner)
                    .await
                    .context("shutdown hung on blocked token validation")?
                    .context("shutdown runner panicked after releasing token")?;
                gate.notify_one();
                // abort 会丢弃 lease；迟到 token 响应不能让后台任务恢复提交。
                tokio::time::sleep(Duration::from_millis(100)).await;
                assert_eq!(fixture.token_requests().len(), 1);
                assert!(!record_path.exists(), "停机后的迟到 token 响应不得留下凭据");
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn successful_manual_save_never_returns_secret_and_swap_keeps_online() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                env.seed_binding().await?;
                env.state().channel_manager.start_all(env.state()).await?;
                env.fixture().enqueue(Reply::json(json!({
                    "code": 0,
                    "access_token": "FAKE_ACCESS_TOKEN_BINDING_1",
                    "expires_in": "7200"
                })));
                env.fixture().enqueue_gateway();
                let mut first_script = support::WsScript::identify("FAKE_ACCESS_TOKEN_BINDING_1");
                first_script.hold_after_events = Duration::from_secs(30);
                env.fixture().enqueue(Reply::WebSocket(first_script));
                wait_online(env).await?;
                let first_revision = revision(env).await?;

                env.fixture().enqueue(Reply::json(json!({
                    "code": 0,
                    "access_token": "FAKE_ACCESS_TOKEN_BINDING_2",
                    "expires_in": 7200
                })));
                // 第一份 token2 只供手动验证；验证器不会请求 gateway/WS。
                // 随后新 adapter 按 token → gateway → WS 顺序消费完整启动序列。
                for _ in 0..4 {
                    env.fixture().enqueue(Reply::json(json!({
                        "code": 0,
                        "access_token": "FAKE_ACCESS_TOKEN_BINDING_2",
                        "expires_in": 7200
                    })));
                    env.fixture().enqueue_gateway();
                    let mut script = support::WsScript::identify("FAKE_ACCESS_TOKEN_BINDING_2");
                    script.hold_after_events = Duration::from_secs(30);
                    env.fixture().enqueue(Reply::WebSocket(script));
                }
                let response = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/manual",
                    manual_form(&session, first_revision, SECOND_SECRET),
                    Some("http://127.0.0.1:7080"),
                )
                .await?;
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
                let headers = format!("{:?}", response.headers());
                let body = text(response).await?;
                assert_no_secret(&headers, &body);
                assert_eq!(revision(env).await?, first_revision + 1);
                wait_online(env).await?;
                let record = env
                    .state()
                    .channel_manager
                    .credential_store()
                    .unwrap()
                    .load(&env.route())?
                    .unwrap();
                assert_eq!(record.secret.unwrap().expose_secret(), SECOND_SECRET);
                assert_eq!(record.source, CredentialSource::WebUiManual);
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn revoke_tombstone_survives_restart_without_upstream_requests() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                env.seed_binding().await?;
                env.state().channel_manager.start_all(env.state()).await?;
                env.fixture().enqueue(Reply::json(json!({
                    "code": 0,
                    "access_token": "FAKE_ACCESS_TOKEN_BINDING_1",
                    "expires_in": "7200"
                })));
                env.fixture().enqueue_gateway();
                env.fixture()
                    .enqueue(Reply::WebSocket(support::WsScript::identify(
                        "FAKE_ACCESS_TOKEN_BINDING_1",
                    )));
                wait_online(env).await?;
                let bound_revision = revision(env).await?;
                let response = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/revoke",
                    form(&session, ACTION_REVOKE, bound_revision, ""),
                    Some("http://127.0.0.1:7080"),
                )
                .await?;
                assert_eq!(response.status(), StatusCode::OK);
                let headers = format!("{:?}", response.headers());
                let body = text(response).await?;
                assert_no_secret(&headers, &body);
                let disabled_revision = revision(env).await?;
                assert_eq!(disabled_revision, bound_revision + 1);
                let tombstone = env
                    .state()
                    .channel_manager
                    .credential_store()
                    .unwrap()
                    .load(&env.route())?
                    .unwrap();
                assert!(tombstone.disabled);
                assert!(tombstone.secret.is_none());
                assert!(
                    !fs::read_to_string(
                        env.state()
                            .channel_manager
                            .credential_store()
                            .unwrap()
                            .directory()
                            .join("record.json")
                    )?
                    .contains(FAKE_APP_SECRET)
                );
                env.restart().await?;
                let fixture = env.fixture();
                let state = env.state();
                state.channel_manager.start_all(state).await?;
                tokio::time::sleep(Duration::from_millis(150)).await;
                let handle = state
                    .channels
                    .read()
                    .await
                    .get(&env.route())
                    .cloned()
                    .context("disabled route missing after restart")?;
                assert_eq!(handle.state, ChannelState::Disabled);
                assert!(handle.tx.is_none());
                assert!(
                    fixture.requests().is_empty(),
                    "disabled restart contacted upstream"
                );
                let restored = state
                    .channel_manager
                    .credential_store()
                    .unwrap()
                    .load(&env.route())?
                    .unwrap();
                assert!(restored.disabled);
                assert_eq!(restored.revision, disabled_revision);
                assert!(restored.secret.is_none());
                state.begin_shutdown();
                state.qq_login.shutdown().await;
                state
                    .channel_manager
                    .shutdown_all(state, Duration::from_secs(2))
                    .await;
                state.pool.close().await;
                Ok(())
            })
        },
    )
    .await
}

#[tokio::test]
async fn expired_and_logged_out_sessions_cannot_submit() -> Result<()> {
    run_test(
        |config, fixture| config.channels[0].options = qq_options(fixture),
        |env| {
            Box::pin(async move {
                let session = login(env).await?;
                sqlx::query("UPDATE admin_sessions SET expires_at = 0")
                    .execute(&env.state().pool)
                    .await?;
                let expired = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/manual",
                    manual_form(&session, 0, FAKE_APP_SECRET),
                    Some("http://127.0.0.1:7080"),
                )
                .await?;
                assert_eq!(expired.status(), StatusCode::FORBIDDEN);
                assert_eq!(revision(env).await?, 0);

                let session = login(env).await?;
                let logout = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/logout",
                    format!("csrf={}", session.csrf.as_str()),
                    Some("http://127.0.0.1:7080"),
                )
                .await?;
                assert_eq!(logout.status(), StatusCode::SEE_OTHER);
                let after_logout = request(
                    env,
                    Some(&session),
                    "POST",
                    "/ui/qq/manual",
                    manual_form(&session, 0, FAKE_APP_SECRET),
                    Some("http://127.0.0.1:7080"),
                )
                .await?;
                assert_eq!(after_logout.status(), StatusCode::FORBIDDEN);
                assert_eq!(revision(env).await?, 0);
                assert!(env.fixture().requests().is_empty());
                Ok(())
            })
        },
    )
    .await
}
