//! QQ 单账号管理：严格来源、动作绑定 CSRF、扫码与手动绑定。

use anyhow::anyhow;
use axum::{
    Json,
    extract::{Form, State, rejection::FormRejection},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Redirect, Response},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use zeroize::Zeroizing;

use crate::{
    channel::{ChannelErrorKind, QqRoute, RouteUpdateError, RouteUpdateErrorKind},
    credentials::{CredentialRecord, CredentialSource, SecretString},
    error::AppError,
    qq::{
        QqAdapter,
        http::QqError,
        login::{CredentialLease, QrStatus, QrTaskView, ScanSubmission},
    },
    state::{AppState, RouteKey},
    timeutil::now_ms,
};

use super::{
    WebErrorExt, auth,
    views::{PageContext, QqTemplate, state_badge},
};

const SCAN_SESSION_ERROR: &str = "管理员会话已失效；请重新登录并显式生成二维码。";
const SCAN_SHUTDOWN_ERROR: &str = "网关正在停机，本次扫码未保存；请恢复服务后显式重新生成二维码。";
const SCAN_EXPIRED_ERROR: &str = "扫码任务已过期，本次未保存；请显式重新生成二维码。";
const SCAN_REVISION_ERROR: &str = "路由版本已变化；请刷新页面查看最新绑定状态。";
const SCAN_INTERNAL_ERROR: &str = "网关内部检查失败；请刷新页面确认状态，或使用手动配置。";
const SCAN_REJECTION_ERROR: &str =
    "QQ 拒绝了 App ID 或 App Secret；原任务仍保留，请重试或使用手动配置。";
const SCAN_RATE_LIMIT_ERROR: &str = "QQ 请求过于频繁，请稍后重试。";
const SCAN_TEMPORARY_ERROR: &str = "QQ 验证暂时失败；原任务仍保留，请稍后重试或使用手动配置。";
const SCAN_PREPARE_ERROR: &str =
    "凭据写入准备失败，原绑定保持不变；请刷新页面确认状态，或稍后重试。";
const SCAN_COMMIT_ERROR: &str =
    "凭据保存失败；请刷新页面确认最新绑定状态，不要假定旧 Secret 仍有效，也可使用手动配置。";
const SCAN_INVALID_CONFIG_ERROR: &str =
    "QQ 配置校验失败；请检查 App ID 与 App Secret，或使用手动配置。";
const CREDENTIAL_STORE_UNAVAILABLE: &str =
    "当前数据库未配置凭据存储，无法保存或撤销 QQ 凭据；请改用文件数据库后重启网关。";

#[derive(Serialize)]
struct ScanPollResponse {
    revision: u64,
    qr: Option<QrTaskView>,
}

#[derive(Default, Deserialize)]
pub(crate) struct QqForm {
    #[serde(default)]
    csrf: Option<String>,
    #[serde(default)]
    action_csrf: Option<String>,
    #[serde(default)]
    submit_csrf: Option<String>,
    #[serde(default)]
    expected_revision: Option<String>,
    #[serde(default)]
    app_id: Option<String>,
    #[serde(default)]
    app_secret: Option<ZeroizingSecret>,
    #[serde(default)]
    confirm_replace: Option<String>,
    #[serde(default)]
    retry: Option<String>,
}

struct ZeroizingSecret(Zeroizing<String>);

#[derive(Serialize)]
struct ScanSubmitError {
    error: &'static str,
    detail: &'static str,
    retryable: bool,
}

#[derive(Clone, Copy, Debug)]
enum ScanGateFailure {
    Validation,
    Session,
    Shutdown,
    Expired,
    Revision,
    Internal,
}

impl ScanGateFailure {
    fn response(self) -> Response {
        match self {
            Self::Session => scan_submit_error(StatusCode::FORBIDDEN, SCAN_SESSION_ERROR, false),
            Self::Shutdown => {
                scan_submit_error(StatusCode::SERVICE_UNAVAILABLE, SCAN_SHUTDOWN_ERROR, false)
            }
            Self::Expired => scan_submit_error(StatusCode::BAD_REQUEST, SCAN_EXPIRED_ERROR, false),
            Self::Revision => scan_submit_error(StatusCode::CONFLICT, SCAN_REVISION_ERROR, false),
            Self::Internal => scan_submit_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                SCAN_INTERNAL_ERROR,
                false,
            ),
            Self::Validation => {
                scan_submit_error(StatusCode::BAD_REQUEST, SCAN_PREPARE_ERROR, false)
            }
        }
    }
}

fn scan_submit_error(status: StatusCode, detail: &'static str, retryable: bool) -> Response {
    let mut response = Json(ScanSubmitError {
        error: "scan_submission_failed",
        detail,
        retryable,
    })
    .into_response();
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        "x-qq-retryable",
        HeaderValue::from_static(if retryable { "true" } else { "false" }),
    );
    response
}

impl<'de> Deserialize<'de> for ZeroizingSecret {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(|value| Self(Zeroizing::new(value)))
    }
}

impl QqForm {
    fn csrf(&self, session: &auth::Session, action: &str) -> Result<u64, AppError> {
        if !auth::verify_csrf(session, self.csrf.as_deref().unwrap_or_default())
            || !auth::verify_action_csrf(
                session,
                action,
                self.action_csrf.as_deref().unwrap_or_default(),
            )
        {
            return Err(AppError::Forbidden);
        }
        self.expected_revision
            .as_deref()
            .unwrap_or_default()
            .parse::<u64>()
            .map_err(|_| AppError::BadRequest("版本号无效".to_owned()))
    }
}

/// 仅保存创建时校验过的能力；后台提交不依赖浏览器继续执行脚本。
pub struct ScanAutoSubmitter {
    pub(crate) state: AppState,
}

impl crate::qq::login::ScanAutoSubmitter for ScanAutoSubmitter {
    fn submit(
        &self,
        submission: Arc<ScanSubmission>,
        lease: CredentialLease,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(submit_scan(self.state.clone(), submission, lease))
    }
}

/// GET /ui/qq
pub async fn page(State(state): State<AppState>, headers: HeaderMap) -> Result<Response, AppError> {
    let Some(session) = auth::current_session(&state, &headers).await? else {
        return Ok(Redirect::to("/ui/login").into_response());
    };
    let key = qq_key(&state);
    let Some(key) = key else {
        return render_page(&state, &session, None, None, None, None).await;
    };
    let route = state.channel_manager.qq_route(&state, &key).await.web()?;
    let qr = state
        .qq_login
        .view(
            &key,
            &session.id,
            route.as_ref().map_or(0, |route| route.revision),
        )
        .await
        .ok()
        .flatten();
    render_page(&state, &session, Some(key), route.as_ref(), qr, None).await
}

/// POST /ui/qq/qr/create
pub async fn qr_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    form: Result<Form<QqForm>, FormRejection>,
) -> Result<Response, AppError> {
    let (session, expected, form) = authorize_scan_create(&state, &headers, form).await?;
    let key = qq_key(&state).ok_or_else(|| AppError::BadRequest("未配置 QQ 路由".to_owned()))?;
    let route = state
        .channel_manager
        .qq_route(&state, &key)
        .await
        .web()?
        .ok_or_else(|| AppError::BadRequest("QQ 路由不存在".to_owned()))?;
    if route.revision != expected {
        return render_page(&state, &session, Some(key), Some(&route), None, None).await;
    }
    require_submit_csrf(&session, &form)?;
    if route.bound && form.confirm_replace.as_deref() != Some("1") {
        return Err(AppError::BadRequest(
            "扫码换绑前必须确认服务会断开".to_owned(),
        ));
    }
    require_credential_store(&state, &session, &key, "webui.qq.qr_create_failed").await?;
    let submission = Arc::new(ScanSubmission::new(
        &state,
        &state.qq_login,
        &session,
        key.clone(),
        expected,
    ));
    match state
        .qq_login
        .create_with_session_check(
            key.clone(),
            crate::qq::login::ScanSessionRegistration {
                pool: state.pool.clone(),
                session_id: session.id.clone(),
                csrf_token: session.csrf_token.clone(),
                commit_gate: state.session_commit_gate.clone(),
            },
            expected,
            "rust-im-gateway",
            Some(submission),
        )
        .await
    {
        Ok(qr) => {
            super::handlers::audit(
                &state,
                &session.admin_user,
                "webui.qq.qr_created",
                Some(&key.account),
                None,
            )
            .await;
            render_page(&state, &session, Some(key), Some(&route), Some(qr), None).await
        }
        Err(error) => {
            super::handlers::audit(
                &state,
                &session.admin_user,
                "webui.qq.qr_create_failed",
                Some(&key.account),
                Some(error.kind.as_str().to_owned()),
            )
            .await;
            Err(scan_create_error(error))
        }
    }
}

async fn authorize_scan_create(
    state: &AppState,
    headers: &HeaderMap,
    form: Result<Form<QqForm>, FormRejection>,
) -> Result<(auth::Session, u64, QqForm), AppError> {
    let result = authorize_inner(state, headers, form, "qq:qr:create").await;
    if let Err(error) = &result {
        super::handlers::audit(
            state,
            "anonymous",
            "qq:qr:create_denied",
            None,
            Some(format!("{error:?}")),
        )
        .await;
    }
    result
}

/// POST /ui/qq/qr/poll；读取后台状态，并允许对失败任务显式重试。
pub async fn qr_poll(
    State(state): State<AppState>,
    headers: HeaderMap,
    form: Result<Form<QqForm>, FormRejection>,
) -> Result<Response, AppError> {
    let (session, expected, form) = authorize(&state, &headers, form, "qq:qr:poll").await?;
    let key = qq_key(&state).ok_or_else(|| AppError::BadRequest("未配置 QQ 路由".to_owned()))?;
    let route = state
        .channel_manager
        .qq_route(&state, &key)
        .await
        .web()?
        .ok_or_else(|| AppError::BadRequest("QQ 路由不存在".to_owned()))?;
    if route.revision != expected {
        if accepts_json(&headers) && form.retry.as_deref() != Some("1") {
            return Ok(Json(ScanPollResponse {
                revision: route.revision,
                qr: None,
            })
            .into_response());
        }
        return render_page(&state, &session, Some(key), Some(&route), None, None).await;
    }
    let qr = state
        .qq_login
        .poll(&key, &session.id, expected)
        .await
        .web()?;
    // 显式重试必须继续走提交流程；JSON 仅用于普通只读轮询。
    if accepts_json(&headers) && form.retry.as_deref() != Some("1") {
        return Ok(Json(ScanPollResponse {
            revision: route.revision,
            qr,
        })
        .into_response());
    }
    if qr
        .as_ref()
        .is_some_and(|qr| qr.status == QrStatus::Complete)
    {
        let retryable = qr.as_ref().is_some_and(|qr| {
            qr.error_retryable && qr.error.is_some() && form.retry.as_deref() == Some("1")
        });
        if retryable {
            require_submit_csrf(&session, &form)?;
            let credentials = match state
                .qq_login
                .lease_credentials(&key, &session.id, expected)
                .await
            {
                Ok(Some(credentials)) => credentials,
                Ok(None) => {
                    return render_page(&state, &session, Some(key), Some(&route), None, None)
                        .await;
                }
                Err(error) => return Ok(scan_credential_error(error)),
            };
            let credentials = Arc::new(credentials);
            let session_fingerprint = crate::hash::sha256_hex(&session.csrf_token);
            let result = submit_credentials(
                &state,
                &key,
                &route.channel,
                expected,
                CredentialSource::WebUiScan,
                Arc::clone(&credentials),
                Some((session.id.as_str(), session_fingerprint.as_str())),
            )
            .await
            .map(|_| ());
            if let Err(failure) = result {
                let ScanFailure {
                    gate,
                    detail,
                    retryable,
                } = failure;
                let status = match gate {
                    ScanGateFailure::Session => StatusCode::FORBIDDEN,
                    ScanGateFailure::Shutdown => StatusCode::SERVICE_UNAVAILABLE,
                    ScanGateFailure::Revision => StatusCode::CONFLICT,
                    ScanGateFailure::Expired => StatusCode::BAD_REQUEST,
                    ScanGateFailure::Internal => StatusCode::INTERNAL_SERVER_ERROR,
                    ScanGateFailure::Validation => {
                        if retryable && detail == SCAN_RATE_LIMIT_ERROR {
                            StatusCode::TOO_MANY_REQUESTS
                        } else {
                            StatusCode::BAD_REQUEST
                        }
                    }
                };
                state
                    .qq_login
                    .record_submission_result(&credentials, Some(detail), retryable)
                    .await;
                super::handlers::audit(
                    &state,
                    &session.admin_user,
                    "webui.qq.scan_failed",
                    Some(&key.account),
                    Some(format!("{gate:?}")),
                )
                .await;
                return Ok(scan_submit_error(status, detail, retryable));
            }
            state.qq_login.finish_submission(&credentials).await.web()?;
            let flash = Some("扫码绑定已保存；新通道正在连接。".to_owned());
            super::handlers::audit(
                &state,
                &session.admin_user,
                "webui.qq.scan_saved",
                Some(&key.account),
                None,
            )
            .await;
            return render_flash(&state, &session, &key, flash).await;
        }
    }
    render_page(&state, &session, Some(key), Some(&route), qr, None).await
}

fn accepts_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.to_ascii_lowercase().contains("application/json"))
}

fn scan_create_error(error: QqError) -> AppError {
    match error.kind {
        ChannelErrorKind::Authentication => AppError::Forbidden,
        ChannelErrorKind::Rejected if error.to_string().contains("stale") => AppError::Conflict,
        ChannelErrorKind::Internal => {
            AppError::Internal(anyhow::anyhow!("QQ create session recheck failed"))
        }
        _ => AppError::BadRequest(public_error(error).to_owned()),
    }
}

/// POST /ui/qq/manual
pub async fn manual(
    State(state): State<AppState>,
    headers: HeaderMap,
    form: Result<Form<QqForm>, FormRejection>,
) -> Result<Response, AppError> {
    let (session, expected, form) = authorize(&state, &headers, form, "qq:manual").await?;
    let key = qq_key(&state).ok_or_else(|| AppError::BadRequest("未配置 QQ 路由".to_owned()))?;
    let route = state
        .channel_manager
        .qq_route(&state, &key)
        .await
        .web()?
        .ok_or_else(|| AppError::BadRequest("QQ 路由不存在".to_owned()))?;
    if route.revision != expected {
        return render_page(&state, &session, Some(key), Some(&route), None, None).await;
    }
    if route.bound && form.confirm_replace.as_deref() != Some("1") {
        return Err(AppError::BadRequest("换绑前必须确认服务会断开".to_owned()));
    }
    require_credential_store(&state, &session, &key, "webui.qq.manual_failed").await?;
    let app_id = form.app_id.unwrap_or_default();
    let app_secret = form.app_secret.map(|secret| secret.0).unwrap_or_default();
    let replacement = route.channel.clone();
    let binding_state = state.clone();
    let binding_key = key.clone();
    let binding_channel = replacement.clone();
    let result = state
        .channel_manager
        .validate_and_replace_route(
            &state,
            &key,
            &replacement,
            || async move {
                validate_binding(
                    &binding_state,
                    &binding_key,
                    &binding_channel,
                    app_id,
                    app_secret,
                    expected,
                    CredentialSource::WebUiManual,
                )
                .await
            },
            || async { revalidate_session(&state, &session, expected).await },
        )
        .await;
    map_update(&state, &session, "webui.qq.manual_failed", result).await?;
    super::handlers::audit(
        &state,
        &session.admin_user,
        "webui.qq.manual_saved",
        Some(&key.account),
        None,
    )
    .await;
    render_flash(
        &state,
        &session,
        &key,
        Some("凭据已保存；新通道正在连接。".to_owned()),
    )
    .await
}

/// POST /ui/qq/revoke
pub async fn revoke(
    State(state): State<AppState>,
    headers: HeaderMap,
    form: Result<Form<QqForm>, FormRejection>,
) -> Result<Response, AppError> {
    let (session, expected, _) = authorize(&state, &headers, form, "qq:revoke").await?;
    let key = qq_key(&state).ok_or_else(|| AppError::BadRequest("未配置 QQ 路由".to_owned()))?;
    let route = state
        .channel_manager
        .qq_route(&state, &key)
        .await
        .web()?
        .ok_or_else(|| AppError::BadRequest("QQ 路由不存在".to_owned()))?;
    if route.revision != expected {
        return render_page(&state, &session, Some(key), Some(&route), None, None).await;
    }
    require_credential_store(&state, &session, &key, "webui.qq.revoke_failed").await?;
    let record = CredentialRecord {
        app_id: None,
        secret: None,
        disabled: true,
        revision: expected.saturating_add(1),
        source: route.record.source,
        updated_at_ms: now_ms(),
    };
    let prepared = state
        .channel_manager
        .prepare_route_write(&state, &key, &record)
        .await
        .web()?;
    state.qq_login.cancel_route(&key).await;
    let result = state
        .channel_manager
        .replace_route(&state, &key, &route.channel, &record, prepared, || async {
            revalidate_session(&state, &session, expected).await
        })
        .await;
    map_update(&state, &session, "webui.qq.revoke_failed", result).await?;
    super::handlers::audit(
        &state,
        &session.admin_user,
        "webui.qq.revoked",
        Some(&key.account),
        None,
    )
    .await;
    render_flash(
        &state,
        &session,
        &key,
        Some("QQ 绑定已撤销；重启后仍保持禁用。".to_owned()),
    )
    .await
}

async fn authorize(
    state: &AppState,
    headers: &HeaderMap,
    form: Result<Form<QqForm>, FormRejection>,
    action: &str,
) -> Result<(auth::Session, u64, QqForm), AppError> {
    let result = authorize_inner(state, headers, form, action).await;
    if let Err(error) = &result {
        super::handlers::audit(
            state,
            "anonymous",
            &format!("{action}_denied"),
            None,
            Some(format!("{error:?}")),
        )
        .await;
    }
    result
}

async fn authorize_inner(
    state: &AppState,
    headers: &HeaderMap,
    form: Result<Form<QqForm>, FormRejection>,
    action: &str,
) -> Result<(auth::Session, u64, QqForm), AppError> {
    if !auth::sensitive_origin(&state.config.webui, headers) {
        return Err(AppError::Forbidden);
    }
    let Ok(Form(form)) = form else {
        return Err(AppError::BadRequest("表单格式无效".to_owned()));
    };
    let session = auth::current_session(state, headers)
        .await?
        .ok_or(AppError::Forbidden)?;
    let expected = form.csrf(&session, action)?;
    Ok((session, expected, form))
}

async fn revalidate_session(
    state: &AppState,
    session: &auth::Session,
    expected: u64,
) -> anyhow::Result<()> {
    if state.is_shutting_down() {
        anyhow::bail!("gateway is shutting down");
    }
    if !auth::session_active_by_id(state, &session.id, &session.csrf_token).await? {
        anyhow::bail!("administrator session is no longer active");
    }
    let key = qq_key(state).ok_or_else(|| anyhow::anyhow!("QQ route is no longer configured"))?;
    if state.channel_manager.revision(state, &key).await? != expected {
        anyhow::bail!("QQ route revision changed");
    }
    Ok(())
}

async fn revalidate_scan_session(
    state: &AppState,
    submission: &ScanSubmission,
    expected: u64,
) -> std::result::Result<(), ScanGateFailure> {
    if state.is_shutting_down() {
        return Err(ScanGateFailure::Shutdown);
    }
    scan_session_result(
        auth::session_active_by_id_fingerprint(
            state,
            &submission.session_id,
            &submission.csrf_fingerprint,
        )
        .await,
    )?;
    let Some(key) = qq_key(state) else {
        return Err(ScanGateFailure::Revision);
    };
    match state.channel_manager.revision(state, &key).await {
        Ok(revision) if revision == expected => Ok(()),
        Ok(_) => Err(ScanGateFailure::Revision),
        Err(_) => Err(ScanGateFailure::Internal),
    }
}

/// 独立后台任务与页面手动重试共用同一条验证、门禁与原子提交流程。
async fn submit_scan(state: AppState, submission: Arc<ScanSubmission>, lease: CredentialLease) {
    let key = submission.route.clone();
    let lease = Arc::new(lease);
    let manager = submission.manager.upgrade();
    let result = submit_scan_inner(&state, &submission, &lease).await;
    match result {
        Ok(()) => {
            if let Some(manager) = &manager
                && let Err(error) = manager.finish_submission(&lease).await
            {
                tracing::warn!(error = %error, account = %key.account, "saved QR task cleanup failed");
            }
            super::handlers::audit(
                &state,
                &submission.admin_user,
                "webui.qq.scan_saved",
                Some(&key.account),
                None,
            )
            .await;
        }
        Err(failure) => {
            if let Some(manager) = &manager {
                manager
                    .record_submission_result(&lease, Some(failure.detail), failure.retryable)
                    .await;
            }
            super::handlers::audit(
                &state,
                &submission.admin_user,
                "webui.qq.scan_failed",
                Some(&key.account),
                Some(format!("{:?}", failure.gate)),
            )
            .await;
        }
    }
}

async fn submit_scan_inner(
    state: &AppState,
    submission: &ScanSubmission,
    lease: &Arc<CredentialLease>,
) -> Result<(), ScanFailure> {
    if let Err(failure) = revalidate_scan_session(state, submission, submission.revision).await {
        return Err(ScanFailure::gate(failure));
    }
    let route = state
        .channel_manager
        .qq_route(state, &submission.route)
        .await
        .map_err(|_| ScanFailure::gate(ScanGateFailure::Internal))?
        .ok_or_else(|| ScanFailure::gate(ScanGateFailure::Revision))?;
    submit_credentials(
        state,
        &submission.route,
        &route.channel,
        submission.revision,
        CredentialSource::WebUiScan,
        Arc::clone(lease),
        Some((
            submission.session_id.as_str(),
            submission.csrf_fingerprint.as_str(),
        )),
    )
    .await
}

struct ScanFailure {
    gate: ScanGateFailure,
    detail: &'static str,
    retryable: bool,
}

impl ScanFailure {
    fn gate(gate: ScanGateFailure) -> Self {
        let detail = match gate {
            ScanGateFailure::Session => SCAN_SESSION_ERROR,
            ScanGateFailure::Shutdown => SCAN_SHUTDOWN_ERROR,
            ScanGateFailure::Expired => SCAN_EXPIRED_ERROR,
            ScanGateFailure::Revision => SCAN_REVISION_ERROR,
            ScanGateFailure::Internal => SCAN_INTERNAL_ERROR,
            ScanGateFailure::Validation => SCAN_PREPARE_ERROR,
        };
        Self {
            gate,
            detail,
            retryable: false,
        }
    }

    fn update(error: RouteUpdateError) -> Self {
        let (gate, detail, retryable) = scan_update_failure(error);
        Self {
            gate,
            detail,
            retryable,
        }
    }
}

async fn submit_credentials(
    state: &AppState,
    key: &RouteKey,
    channel: &crate::config::ChannelConfig,
    expected: u64,
    source: CredentialSource,
    lease: Arc<CredentialLease>,
    session_fingerprint: Option<(&str, &str)>,
) -> Result<(), ScanFailure> {
    let (app_id, app_secret) = lease
        .credentials()
        .await
        .map_err(|error| ScanFailure::gate(scan_lease_failure(&error)))?;
    let binding_state = state.clone();
    let binding_key = key.clone();
    let binding_channel = channel.clone();
    let gate_failure = std::sync::OnceLock::new();
    let commit_failure = Arc::new(std::sync::OnceLock::new());
    let result = state
        .channel_manager
        .validate_and_replace_route_with_commit(
            state,
            key,
            channel,
            || async move {
                validate_binding(
                    &binding_state,
                    &binding_key,
                    &binding_channel,
                    app_id,
                    app_secret,
                    expected,
                    source,
                )
                .await
            },
            || async {
                if let Some((session_id, csrf_fingerprint)) = session_fingerprint
                    && let Err(failure) = scan_session_result(
                        auth::session_active_by_id_fingerprint(state, session_id, csrf_fingerprint)
                            .await,
                    )
                {
                    let _ = gate_failure.set(failure);
                    return Err(anyhow!("administrator session check failed"));
                }
                if let Err(error) = lease.as_ref().validate_for_submission().await {
                    let _ = gate_failure.set(scan_lease_failure(&error));
                    return Err(anyhow!("scan task is no longer submittable"));
                }
                Ok(())
            },
            {
                let lease = Arc::clone(&lease);
                let commit_failure = Arc::clone(&commit_failure);
                Some(Arc::new(move || {
                    lease
                        .as_ref()
                        .validate_at_commit()
                        .map(|_| ())
                        .map_err(|error| {
                            let _ = commit_failure.set(scan_lease_failure(&error));
                            anyhow!(error.to_string())
                        })
                }))
            },
        )
        .await;
    if let Err(error) = result {
        if let Some(failure) = gate_failure.get() {
            return Err(ScanFailure::gate(*failure));
        }
        if let Some(failure) = commit_failure.get() {
            return Err(ScanFailure::gate(*failure));
        }
        if matches!(error.kind, RouteUpdateErrorKind::Recovery) {
            tracing::warn!(account = %key.account, error = %error, "QR credentials committed but route recovery failed");
            return Ok(());
        }
        if matches!(error.kind, RouteUpdateErrorKind::Validation)
            && let Ok(revision) = state.channel_manager.revision(state, key).await
            && revision != expected
        {
            return Err(ScanFailure::gate(ScanGateFailure::Revision));
        }
        return Err(ScanFailure::update(error));
    }
    Ok(())
}

fn scan_lease_failure(error: &QqError) -> ScanGateFailure {
    match error.kind {
        ChannelErrorKind::Timeout => ScanGateFailure::Expired,
        ChannelErrorKind::Authentication => ScanGateFailure::Session,
        ChannelErrorKind::Rejected => ScanGateFailure::Revision,
        ChannelErrorKind::Unavailable if error.to_string() == "gateway is shutting down" => {
            ScanGateFailure::Shutdown
        }
        ChannelErrorKind::Unavailable => ScanGateFailure::Shutdown,
        _ => ScanGateFailure::Internal,
    }
}

fn scan_session_result(result: std::result::Result<bool, AppError>) -> Result<(), ScanGateFailure> {
    match result {
        Ok(true) => Ok(()),
        Ok(false) => Err(ScanGateFailure::Session),
        Err(_) => Err(ScanGateFailure::Internal),
    }
}

fn scan_update_failure(error: RouteUpdateError) -> (ScanGateFailure, &'static str, bool) {
    match error.kind {
        RouteUpdateErrorKind::Validation => match error.cause {
            Some(ChannelErrorKind::Authentication) => {
                (ScanGateFailure::Validation, SCAN_REJECTION_ERROR, true)
            }
            Some(ChannelErrorKind::RateLimited) => {
                (ScanGateFailure::Validation, SCAN_RATE_LIMIT_ERROR, true)
            }
            Some(
                ChannelErrorKind::Timeout
                | ChannelErrorKind::Unavailable
                | ChannelErrorKind::Internal
                | ChannelErrorKind::Unknown,
            ) => (ScanGateFailure::Validation, SCAN_TEMPORARY_ERROR, true),
            Some(ChannelErrorKind::InvalidRequest) => (
                ScanGateFailure::Validation,
                SCAN_INVALID_CONFIG_ERROR,
                false,
            ),
            Some(ChannelErrorKind::Authorization | ChannelErrorKind::Rejected) => {
                (ScanGateFailure::Validation, SCAN_TEMPORARY_ERROR, true)
            }
            None => (ScanGateFailure::Validation, SCAN_PREPARE_ERROR, false),
        },
        RouteUpdateErrorKind::Shutdown => (ScanGateFailure::Shutdown, SCAN_SHUTDOWN_ERROR, false),
        RouteUpdateErrorKind::Commit => (ScanGateFailure::Internal, SCAN_COMMIT_ERROR, false),
        _ => (ScanGateFailure::Internal, SCAN_INTERNAL_ERROR, false),
    }
}

fn scan_credential_error(error: QqError) -> Response {
    match error.kind {
        ChannelErrorKind::RateLimited => scan_submit_error(
            StatusCode::TOO_MANY_REQUESTS,
            "QQ 请求过于频繁，请稍后重试。",
            true,
        ),
        _ => scan_lease_failure(&error).response(),
    }
}

async fn validate_binding(
    state: &AppState,
    key: &RouteKey,
    channel: &crate::config::ChannelConfig,
    app_id: String,
    app_secret: Zeroizing<String>,
    expected: u64,
    source: CredentialSource,
) -> anyhow::Result<(CredentialRecord, crate::credentials::PreparedWrite)> {
    if app_id.is_empty() || app_secret.is_empty() {
        anyhow::bail!("App ID 与 App Secret 均必填");
    }
    if state.channel_manager.credential_store().is_none() {
        return Err(RouteUpdateError::new(
            RouteUpdateErrorKind::Validation,
            CREDENTIAL_STORE_UNAVAILABLE,
        )
        .into());
    }
    let mut channel = channel.clone();
    channel
        .options
        .insert("app_id".to_owned(), app_id.clone().into());
    let verifier = QqAdapter::new(&channel, app_secret.clone())
        .map_err(|_| AppError::BadRequest("QQ 配置无效".to_owned()))?;
    verifier
        .http()
        .access_token()
        .await
        .map_err(|error| RouteUpdateError::validation(error.kind, public_error(error)))?;
    let record_secret = SecretString::from_zeroizing(app_secret);
    let record = CredentialRecord {
        app_id: Some(app_id),
        secret: Some(record_secret),
        disabled: false,
        revision: expected.saturating_add(1),
        source,
        updated_at_ms: now_ms(),
    };
    let prepared = state
        .channel_manager
        .credential_store()
        .ok_or_else(|| {
            RouteUpdateError::new(
                RouteUpdateErrorKind::Validation,
                "扫码与手动绑定需要文件数据库",
            )
        })?
        .prepare_write(key, expected, &record)
        .map_err(|error| {
            RouteUpdateError::new(RouteUpdateErrorKind::Validation, format!("{error:#}"))
        })?;
    Ok((record, prepared))
}

fn require_submit_csrf(session: &auth::Session, form: &QqForm) -> Result<(), AppError> {
    if !auth::verify_action_csrf(
        session,
        "qq:qr:submit",
        form.submit_csrf.as_deref().unwrap_or_default(),
    ) {
        return Err(AppError::Forbidden);
    }
    Ok(())
}

async fn require_credential_store(
    state: &AppState,
    session: &auth::Session,
    key: &RouteKey,
    failure_action: &str,
) -> Result<(), AppError> {
    if state.channel_manager.credential_store().is_some() {
        return Ok(());
    }
    super::handlers::audit(
        state,
        &session.admin_user,
        failure_action,
        Some(&key.account),
        Some("storage_unavailable".to_owned()),
    )
    .await;
    Err(AppError::BadRequest(
        CREDENTIAL_STORE_UNAVAILABLE.to_owned(),
    ))
}

fn public_error(error: QqError) -> &'static str {
    match error.kind {
        ChannelErrorKind::Authentication => "QQ 拒绝了 App ID 或 App Secret。",
        ChannelErrorKind::RateLimited => "QQ 请求过于频繁，请稍后重试。",
        ChannelErrorKind::InvalidRequest => "QQ 配置或目标无效。",
        ChannelErrorKind::Rejected => "QQ 拒绝了本次请求；旧绑定保持不变。",
        _ => "QQ 验证暂时失败；旧绑定保持不变。",
    }
}

async fn update_error(
    state: &AppState,
    session: &auth::Session,
    error: crate::channel::RouteUpdateError,
) -> AppError {
    match error.kind {
        crate::channel::RouteUpdateErrorKind::Shutdown => {
            AppError::BadRequest("网关正在停机，未提交变更。".to_owned())
        }
        crate::channel::RouteUpdateErrorKind::Validation => {
            if state.is_shutting_down()
                || !auth::session_active_by_id(state, &session.id, &session.csrf_token)
                    .await
                    .unwrap_or(false)
            {
                AppError::Forbidden
            } else {
                AppError::BadRequest("QQ 绑定验证失败；旧绑定保持不变。".to_owned())
            }
        }
        _ => AppError::Internal(anyhow::anyhow!("QQ route update failed: {}", error.kind)),
    }
}

async fn map_update<T>(
    state: &AppState,
    session: &auth::Session,
    action: &str,
    result: std::result::Result<T, crate::channel::RouteUpdateError>,
) -> Result<T, AppError> {
    match result {
        Ok(value) => Ok(value),
        Err(error) => {
            super::handlers::audit(
                state,
                &session.admin_user,
                action,
                None,
                Some(error.kind.to_string()),
            )
            .await;
            Err(update_error(state, session, error).await)
        }
    }
}

fn qq_key(state: &AppState) -> Option<RouteKey> {
    state
        .config
        .channels
        .iter()
        .find(|channel| channel.platform == "qq")
        .map(|channel| RouteKey::new("qq", &channel.account))
}

async fn render_page(
    state: &AppState,
    session: &auth::Session,
    key: Option<RouteKey>,
    route: Option<&QqRoute>,
    qr: Option<QrTaskView>,
    flash: Option<String>,
) -> Result<Response, AppError> {
    let configured = key.is_some();
    let (account, status, app_id, source, revision, bound, disabled, last_error) = match route {
        Some(route) => {
            let status = state
                .channels
                .read()
                .await
                .get(&RouteKey::new("qq", &route.channel.account))
                .map(|handle| handle.state.as_str().to_owned())
                .unwrap_or_else(|| "UNKNOWN".to_owned());
            let source = match route.record.source {
                CredentialSource::Static => "静态配置".to_owned(),
                CredentialSource::Environment => "环境变量".to_owned(),
                CredentialSource::WebUiManual => "WebUI 手动".to_owned(),
                CredentialSource::WebUiScan => "WebUI 扫码".to_owned(),
            };
            (
                route.channel.account.clone(),
                status,
                route.record.app_id.clone(),
                source,
                route.revision,
                route.bound,
                route.record.disabled,
                route
                    .record
                    .secret
                    .as_ref()
                    .map_or("无 AppSecret".to_owned(), |_| {
                        "AppSecret 已配置".to_owned()
                    }),
            )
        }
        None => (
            "未配置".to_owned(),
            "未配置".to_owned(),
            None,
            "—".to_owned(),
            0,
            false,
            false,
            "—".to_owned(),
        ),
    };
    let template = QqTemplate {
        ctx: PageContext::new(state, Some(session), "qq", "QQ 机器人", flash, None),
        configured,
        account,
        state: status.clone(),
        badge: state_badge(&status),
        app_id,
        source,
        revision,
        bound,
        disabled,
        last_error,
        qr: qr.map(Into::into),
        credential_store_configured: state.channel_manager.credential_store().is_some(),
        manual_csrf: auth::action_csrf(session, "qq:manual"),
        qr_create_csrf: auth::action_csrf(session, "qq:qr:create"),
        qr_submit_csrf: auth::action_csrf(session, "qq:qr:submit"),
        qr_poll_csrf: auth::action_csrf(session, "qq:qr:poll"),
        revoke_csrf: auth::action_csrf(session, "qq:revoke"),
    };
    let mut response = super::render(&template)?.into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

async fn render_flash(
    state: &AppState,
    session: &auth::Session,
    key: &RouteKey,
    flash: Option<String>,
) -> Result<Response, AppError> {
    let route = state.channel_manager.qq_route(state, key).await.web()?;
    let mut response = render_page(
        state,
        session,
        Some(key.clone()),
        route.as_ref(),
        None,
        flash,
    )
    .await?;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bound_page_hides_credential_mutations_without_store() {
        use askama::Template;

        let template = QqTemplate {
            ctx: PageContext {
                app_title: "test".to_owned(),
                version: env!("CARGO_PKG_VERSION"),
                authenticated: true,
                admin_user: "admin".to_owned(),
                csrf_token: "FAKE_CSRF_NOT_REAL".to_owned(),
                active: "qq",
                page_title: "QQ 机器人".to_owned(),
                flash: None,
                error: None,
            },
            configured: true,
            account: "primary".to_owned(),
            state: "ONLINE".to_owned(),
            badge: "ok",
            app_id: Some("FAKE_APP_ID_NOT_REAL".to_owned()),
            source: "环境变量".to_owned(),
            revision: 1,
            bound: true,
            disabled: false,
            last_error: "—".to_owned(),
            qr: None,
            credential_store_configured: false,
            manual_csrf: "FAKE_MANUAL_CSRF_NOT_REAL".to_owned(),
            qr_create_csrf: "FAKE_QR_CREATE_CSRF_NOT_REAL".to_owned(),
            qr_submit_csrf: "FAKE_QR_SUBMIT_CSRF_NOT_REAL".to_owned(),
            qr_poll_csrf: "FAKE_QR_POLL_CSRF_NOT_REAL".to_owned(),
            revoke_csrf: "FAKE_REVOKE_CSRF_NOT_REAL".to_owned(),
        };
        let page = template.render().expect("render QQ page");

        assert!(page.contains("当前数据库未配置凭据存储"));
        assert!(!page.contains("action=\"/ui/qq/manual\""));
        assert!(!page.contains("action=\"/ui/qq/revoke\""));
        assert!(!page.contains("action=\"/ui/qq/qr/create\""));
    }

    #[test]
    fn canceled_and_expired_leases_do_not_claim_the_session_expired() {
        assert!(matches!(
            scan_lease_failure(&QqError::new(
                ChannelErrorKind::Rejected,
                "FAKE_LEASE_FAILURE_NOT_REAL"
            )),
            ScanGateFailure::Revision
        ));
        assert!(matches!(
            scan_lease_failure(&QqError::new(
                ChannelErrorKind::Timeout,
                "FAKE_LEASE_FAILURE_NOT_REAL"
            )),
            ScanGateFailure::Expired
        ));
        assert!(matches!(
            scan_lease_failure(&QqError::new(
                ChannelErrorKind::Authentication,
                "administrator session expired"
            )),
            ScanGateFailure::Session
        ));
    }

    #[tokio::test]
    async fn session_lookup_failure_is_internal_not_a_logout_hint() {
        use axum::body::to_bytes;

        let failure = scan_session_result(Err(AppError::Internal(anyhow::anyhow!(
            "FAKE_DATABASE_FAILURE_WITH_INTERNAL_PATH"
        ))))
        .expect_err("database failure must not look like logout");
        assert!(matches!(failure, ScanGateFailure::Internal));
        let response = failure.response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = to_bytes(response.into_body(), 1024).await.expect("body");
        let payload: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(payload["detail"], SCAN_INTERNAL_ERROR);
        assert_eq!(payload["retryable"], false);
        assert!(!String::from_utf8_lossy(&body).contains("FAKE_DATABASE_FAILURE"));

        assert!(matches!(
            scan_session_result(Ok(false)),
            Err(ScanGateFailure::Session)
        ));
        assert!(scan_session_result(Ok(true)).is_ok());
    }

    #[test]
    fn authentication_and_rate_limit_failures_remain_retryable() {
        let (gate, detail, retryable) = scan_update_failure(RouteUpdateError::validation(
            ChannelErrorKind::Authentication,
            "FAKE_UPSTREAM_AUTH_DETAIL_NOT_REAL",
        ));
        assert!(matches!(gate, ScanGateFailure::Validation));
        assert_eq!(detail, SCAN_REJECTION_ERROR);
        assert!(retryable);

        let (gate, detail, retryable) = scan_update_failure(RouteUpdateError::validation(
            ChannelErrorKind::RateLimited,
            "FAKE_UPSTREAM_RATE_LIMIT_DETAIL_NOT_REAL",
        ));
        assert!(matches!(gate, ScanGateFailure::Validation));
        assert_eq!(detail, SCAN_RATE_LIMIT_ERROR);
        assert!(retryable);
    }

    #[test]
    fn temporary_validation_failures_remain_retryable() {
        for cause in [
            ChannelErrorKind::Timeout,
            ChannelErrorKind::Unavailable,
            ChannelErrorKind::Internal,
            ChannelErrorKind::Unknown,
            ChannelErrorKind::Authorization,
            ChannelErrorKind::Rejected,
        ] {
            let (gate, detail, retryable) =
                scan_update_failure(RouteUpdateError::validation(cause, "FAKE_UPSTREAM_DETAIL"));
            assert!(matches!(gate, ScanGateFailure::Validation), "{cause:?}");
            assert_eq!(detail, SCAN_TEMPORARY_ERROR, "{cause:?}");
            assert!(retryable, "{cause:?}");
        }
    }

    #[test]
    fn invalid_configuration_is_not_retryable() {
        let (gate, detail, retryable) = scan_update_failure(RouteUpdateError::validation(
            ChannelErrorKind::InvalidRequest,
            "FAKE_UPSTREAM_DETAIL_NOT_REAL",
        ));

        assert!(matches!(gate, ScanGateFailure::Validation));
        assert_eq!(
            detail,
            "QQ 配置校验失败；请检查 App ID 与 App Secret，或使用手动配置。"
        );
        assert!(!retryable);
    }

    #[test]
    fn preparation_failure_is_not_misclassified_as_authentication() {
        let (gate, detail, retryable) = scan_update_failure(RouteUpdateError::new(
            RouteUpdateErrorKind::Validation,
            "FAKE_PREPARE_DETAIL_WITH_SECRET_NOT_REAL",
        ));

        assert!(matches!(gate, ScanGateFailure::Validation));
        assert_eq!(detail, SCAN_PREPARE_ERROR);
        assert!(!retryable);
    }

    #[test]
    fn commit_failure_requires_refresh_and_is_not_retryable() {
        let (gate, detail, retryable) = scan_update_failure(RouteUpdateError::new(
            RouteUpdateErrorKind::Commit,
            "FAKE_COMMIT_DETAIL_WITH_SECRET_NOT_REAL",
        ));

        assert!(matches!(gate, ScanGateFailure::Internal));
        assert_eq!(detail, SCAN_COMMIT_ERROR);
        assert!(!retryable);
    }

    #[test]
    fn shutdown_failure_is_terminal() {
        let (gate, detail, retryable) = scan_update_failure(RouteUpdateError::new(
            RouteUpdateErrorKind::Shutdown,
            "FAKE_SHUTDOWN_DETAIL_NOT_REAL",
        ));

        assert!(matches!(gate, ScanGateFailure::Shutdown));
        assert_eq!(detail, SCAN_SHUTDOWN_ERROR);
        assert!(!retryable);
    }

    #[test]
    fn other_update_failures_use_the_sanitized_internal_message() {
        for kind in [
            RouteUpdateErrorKind::Build,
            RouteUpdateErrorKind::Stop,
            RouteUpdateErrorKind::Recovery,
            RouteUpdateErrorKind::Start,
        ] {
            let (gate, detail, retryable) =
                scan_update_failure(RouteUpdateError::new(kind, "FAKE_INTERNAL_DETAIL_NOT_REAL"));
            assert!(matches!(gate, ScanGateFailure::Internal), "{kind}");
            assert_eq!(detail, SCAN_INTERNAL_ERROR, "{kind}");
            assert!(!retryable, "{kind}");
        }
    }
}
