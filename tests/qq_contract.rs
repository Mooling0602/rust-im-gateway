//! QQ 官方协议离线契约测试：HTTP、目标编码与 loopback WebSocket。
//!
//! 只连接测试进程内的 127.0.0.1 服务，凭据、token 和 openid 都是显式假值。

#[path = "support/qq.rs"]
mod support;

use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use axum::http::StatusCode;
use rust_im_gateway::{
    channel::{ChannelAdapter, ChannelError, ChannelErrorKind, ChannelEvent, SendOutcome},
    qq::{
        QqAdapter,
        http::QqError,
        targets::{Target, encode_target_segment, parse_target},
    },
};
use serde_json::json;
use tokio::sync::Notify;
use zeroize::Zeroizing;

use support::{
    FAKE_ACCESS_TOKEN, FAKE_APP_ID, FAKE_APP_SECRET, FAKE_GROUP_OPENID, FAKE_REFRESHED_TOKEN,
    FAKE_USER_OPENID, Fixture, Reply, adapter,
};

/// token 请求必须使用 appId/clientSecret，不能接受缺字段或 HTTP 失败体。
fn assert_token_request(request: &support::RecordedRequest) {
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/app/getAppAccessToken");
    assert_eq!(request.query, "");
    assert_eq!(
        request.json(),
        json!({"appId": FAKE_APP_ID, "clientSecret": FAKE_APP_SECRET})
    );
}

fn assert_unknown(outcome: SendOutcome) {
    match outcome {
        SendOutcome::Unknown(error) => assert_eq!(error.kind, ChannelErrorKind::Unknown),
        other => panic!("expected Unknown, got {other:?}"),
    }
}

fn assert_rejected(outcome: SendOutcome, expected: ChannelErrorKind) {
    match outcome {
        SendOutcome::Rejected(error) => assert_eq!(error.kind, expected),
        other => panic!("expected Rejected({expected:?}), got {other:?}"),
    }
}

/// 明确拒绝只需终态分类；错误 kind 可区分参数、认证或平台拒收。
fn assert_send_rejected(outcome: SendOutcome) {
    match outcome {
        SendOutcome::Rejected(_) => {}
        other => panic!("expected Rejected, got {other:?}"),
    }
}

/// 把适配器 API 的 Result 统一成 outcome，让协议断言不依赖调用层错误类型。
fn send_outcome(result: Result<SendOutcome, QqError>) -> SendOutcome {
    result.unwrap_or_else(|error| match error.kind {
        ChannelErrorKind::Unknown => SendOutcome::Unknown(ChannelError::bare(error.kind)),
        ChannelErrorKind::RateLimited => SendOutcome::Retryable {
            error: ChannelError::bare(error.kind),
            retry_after: error.retry_after,
        },
        _ => SendOutcome::Rejected(ChannelError::bare(error.kind)),
    })
}

#[test]
fn target_parser_accepts_group_c2c_and_percent_encodes_openid() {
    assert_eq!(
        parse_target("group:FAKE_GROUP_OPENID_NOT_REAL").expect("group target"),
        Target::Group(FAKE_GROUP_OPENID.to_owned())
    );
    assert_eq!(
        parse_target("c2c:FAKE_USER_OPENID_NOT_REAL").expect("c2c target"),
        Target::C2c(FAKE_USER_OPENID.to_owned())
    );

    // 合法非保留字符保持原样，UTF-8 按 RFC 3986 单段百分号编码。
    assert_eq!(
        encode_target_segment("abcXYZ019-._~").expect("unreserved openid"),
        "abcXYZ019-._~"
    );
    assert_eq!(
        encode_target_segment("中文假标识").expect("UTF-8 openid"),
        "%E4%B8%AD%E6%96%87%E5%81%87%E6%A0%87%E8%AF%86"
    );
}

#[test]
fn target_parser_rejects_empty_bad_prefix_and_forbidden_openid() {
    for target in [
        "",
        "group",
        "group:",
        "c2c:",
        ":FAKE",
        "other:FAKE",
        "GROUP:FAKE",
        "C2C:FAKE",
        "group:FAKE:EXTRA",
        " group:FAKE",
        "group:FAKE\n",
    ] {
        assert!(
            parse_target(target).is_err(),
            "target {target:?} must be rejected before enqueueing"
        );
    }
    for openid in [
        "",
        ".",
        "..",
        "fake openid",
        "fake\topenid",
        "fake\nopenid",
        "fake\u{0}openid",
        "fake/openid",
        "fake\\openid",
        "fake:openid",
        "fake?openid",
        "fake#openid",
        "fake%openid",
        "fake\u{7f}openid",
    ] {
        assert!(
            parse_target(&format!("group:{openid}")).is_err(),
            "forbidden group openid {openid:?} must be rejected"
        );
        assert!(
            parse_target(&format!("c2c:{openid}")).is_err(),
            "forbidden user openid {openid:?} must be rejected"
        );
        assert!(encode_target_segment(openid).is_err());
    }

    // 边界按 UTF-8 字节计数，多字节字符不能绕过 256 字节上限。
    assert!(parse_target(&format!("c2c:{}", "a".repeat(256))).is_ok());
    assert!(parse_target(&format!("c2c:{}", "a".repeat(257))).is_err());
    assert!(parse_target(&format!("group:{}", "中".repeat(85))).is_ok());
    assert!(parse_target(&format!("group:{}", "中".repeat(86))).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_accepts_numeric_and_string_expires_and_caches_within_refresh_window() -> Result<()> {
    for expires in [json!(7_199), json!("7199"), json!(86_400), json!("86400")] {
        let fixture = Fixture::start().await?;
        fixture.enqueue(Reply::json(json!({
            "code": 0,
            "access_token": FAKE_ACCESS_TOKEN,
            "expires_in": expires,
        })));
        let qq = adapter(&fixture)?;

        let first = qq.http().access_token().await.expect("numeric token");
        assert_eq!(&*first, FAKE_ACCESS_TOKEN);
        let second = qq.http().access_token().await.expect("cached token");
        assert_eq!(&*second, FAKE_ACCESS_TOKEN);
        let requests = fixture.token_requests();
        assert_eq!(requests.len(), 1, "valid token must be reused");
        assert_token_request(&requests[0]);
        assert!(fixture.message_requests().is_empty());
        fixture.shutdown().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_business_error_codes_do_not_publish_access_token() -> Result<()> {
    for (code, expected) in [
        (100_001, ChannelErrorKind::RateLimited),
        (100_007, ChannelErrorKind::Authentication),
        (100_016, ChannelErrorKind::Authentication),
        (10_004, ChannelErrorKind::Authentication),
        (12_345, ChannelErrorKind::Internal),
    ] {
        let fixture = Fixture::start().await?;
        fixture.enqueue(Reply::json(json!({
            "code": code,
            "message": "FAKE upstream business error must not determine classification",
            "access_token": FAKE_ACCESS_TOKEN,
            "expires_in": 7_199,
        })));
        let qq = adapter(&fixture)?;

        let error = qq
            .http()
            .access_token()
            .await
            .expect_err("business code must fail");
        assert_eq!(error.kind, expected, "business code {code}");
        assert_token_request(&fixture.token_requests()[0]);
        assert!(fixture.message_requests().is_empty());
        fixture.shutdown().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_http_and_json_errors_never_fall_back() -> Result<()> {
    for reply in [
        Reply::raw(StatusCode::SERVICE_UNAVAILABLE, "FAKE unavailable"),
        Reply::raw(StatusCode::OK, "{FAKE malformed token JSON"),
    ] {
        let fixture = Fixture::start().await?;
        fixture.enqueue(reply);
        let qq = adapter(&fixture)?;
        let error = qq
            .http()
            .access_token()
            .await
            .expect_err("invalid token response must fail");
        assert_ne!(error.kind, ChannelErrorKind::RateLimited);
        assert_ne!(error.kind, ChannelErrorKind::Authentication);
        assert_eq!(fixture.token_requests().len(), 1);
        assert!(fixture.message_requests().is_empty());
        fixture.shutdown().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_rejects_malformed_json_and_invalid_expiry_fields() -> Result<()> {
    let invalid_tokens = vec![
        json!({"access_token": FAKE_ACCESS_TOKEN, "expires_in": 7_199}),
        json!({"code": 0, "access_token": FAKE_ACCESS_TOKEN}),
        json!({"code": 0, "expires_in": 7_199}),
        json!({"code": 0, "access_token": "", "expires_in": 7_199}),
        json!({"code": 0, "access_token": 42, "expires_in": 7_199}),
        json!({"code": 0, "access_token": FAKE_ACCESS_TOKEN, "expires_in": -1}),
        json!({"code": 0, "access_token": FAKE_ACCESS_TOKEN, "expires_in": 0}),
        json!({"code": 0, "access_token": FAKE_ACCESS_TOKEN, "expires_in": 86_401}),
        json!({"code": 0, "access_token": FAKE_ACCESS_TOKEN, "expires_in": 1.5}),
        json!({"code": 0, "access_token": FAKE_ACCESS_TOKEN, "expires_in": "7.199"}),
        json!({"code": 0, "access_token": FAKE_ACCESS_TOKEN, "expires_in": "184467440737095516160"}),
        json!({"code": 0, "access_token": FAKE_ACCESS_TOKEN, "expires_in": null}),
    ];

    let fixture = Fixture::start().await?;
    let invalid_token_count = invalid_tokens.len();
    for token in invalid_tokens {
        fixture.enqueue(Reply::json(token));
    }
    fixture.enqueue(Reply::raw(StatusCode::OK, "{FAKE malformed token JSON"));
    let qq = adapter(&fixture)?;
    for index in 0..=invalid_token_count {
        let error = qq
            .http()
            .access_token()
            .await
            .expect_err("invalid token must fail");
        assert_eq!(error.kind, ChannelErrorKind::Internal, "case {index}");
        assert!(!format!("{error}").contains(FAKE_ACCESS_TOKEN));
    }
    let requests = fixture.token_requests();
    assert_eq!(requests.len(), invalid_token_count + 1);
    for request in &requests {
        assert_token_request(request);
    }
    assert!(fixture.message_requests().is_empty());
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_refreshes_before_expiry_without_waiting_for_full_ttl() -> Result<()> {
    let fixture = Fixture::start().await?;
    for token in [FAKE_ACCESS_TOKEN, FAKE_REFRESHED_TOKEN] {
        fixture.enqueue(Reply::json(json!({
            "code": 0,
            "access_token": token,
            // 61 秒寿命在 60 秒刷新窗口之后仅剩 1 秒可缓存时间。
            "expires_in": 61,
        })));
    }
    let qq = adapter(&fixture)?;
    assert_eq!(
        &*qq.http().access_token().await.expect("initial token"),
        FAKE_ACCESS_TOKEN
    );
    assert_eq!(fixture.token_requests().len(), 1);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(
        &*qq.http().access_token().await.expect("refreshed token"),
        FAKE_REFRESHED_TOKEN
    );
    assert_eq!(fixture.token_requests().len(), 2);
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_precheck_is_non_consuming_and_enforces_recipient_spacing() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::json(json!({"id": "FAKE_MESSAGE_ID_NOT_REAL"})));
    let qq = adapter(&fixture)?;
    let target = format!("c2c:{FAKE_USER_OPENID}");

    assert_eq!(ChannelAdapter::admission(&qq, &target).await, None);
    assert!(
        fixture.requests().is_empty(),
        "admission must not read the network"
    );
    assert!(matches!(
        qq.http().send_text(&target, "FAKE text").await,
        Ok(SendOutcome::Accepted { .. })
    ));
    let delay = ChannelAdapter::admission(&qq, &target)
        .await
        .expect("same recipient must require spacing");
    assert!((Duration::from_millis(2_500)..=Duration::from_secs(3)).contains(&delay));

    // 预检不占额度，第二个接收方仍可立即发送。
    assert_eq!(
        ChannelAdapter::admission(&qq, "group:FAKE_GROUP_OPENID_OTHER_NOT_REAL").await,
        None
    );
    assert_eq!(fixture.message_requests().len(), 1);
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_refresh_is_single_flight_after_unauthorized_send() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    // 两个 send 都先看到 401，再共享一次刷新；gate 消除线程调度顺序差异。
    let gate = Arc::new(Notify::new());
    fixture.enqueue(Reply::gated(
        gate.clone(),
        Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})),
    ));
    fixture.enqueue(Reply::gated(
        gate.clone(),
        Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})),
    ));
    // 刷新请求也稍作延迟，让第二个 401 确定已进入同一次刷新等待。
    let refresh_gate = Arc::new(Notify::new());
    fixture.enqueue(Reply::gated(
        refresh_gate.clone(),
        Reply::json(json!({
            "code": 0,
            "access_token": FAKE_REFRESHED_TOKEN,
            "expires_in": 7_199,
        })),
    ));
    fixture.enqueue(Reply::json(json!({"id": "FAKE_MESSAGE_ID_GROUP_NOT_REAL"})));
    fixture.enqueue(Reply::json(json!({"id": "FAKE_MESSAGE_ID_USER_NOT_REAL"})));
    let qq = Arc::new(adapter(&fixture)?);
    let first_qq = Arc::clone(&qq);
    let second_qq = Arc::clone(&qq);
    let first_send = tokio::spawn(async move {
        first_qq
            .http()
            .send_text(&format!("group:{FAKE_GROUP_OPENID}"), "FAKE group text")
            .await
    });
    let second_send = tokio::spawn(async move {
        second_qq
            .http()
            .send_text(&format!("c2c:{FAKE_USER_OPENID}"), "FAKE direct text")
            .await
    });

    // 两个 401 都到达服务端后才放行，覆盖“刷新完成前第二个 401 已返回”的交错。
    tokio::time::timeout(Duration::from_secs(1), async {
        while fixture.requests().len() < 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("two unauthorized sends did not reach the fixture")?;
    // notify_one 会保存 permit，避免服务端已记录请求但尚未进入 wait 时丢通知。
    gate.notify_one();
    gate.notify_one();
    // 两个旧 401 都已返回，刷新请求才到达；保持刷新未完成以确定共享等待。
    tokio::time::timeout(Duration::from_secs(1), async {
        while fixture.requests().len() < 4 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("shared token refresh did not reach the fixture")?;
    refresh_gate.notify_one();
    let first = send_outcome(first_send.await.context("first send task")?);
    let second = send_outcome(second_send.await.context("second send task")?);
    assert!(
        matches!(first, SendOutcome::Accepted { .. }),
        "group send: {first:?}"
    );
    assert!(
        matches!(second, SendOutcome::Accepted { .. }),
        "C2C send: {second:?}"
    );
    let tokens = fixture.token_requests();
    assert_eq!(tokens.len(), 2, "two 401s must share one token refresh");
    assert_token_request(&tokens[0]);
    assert_token_request(&tokens[1]);
    let message_requests = fixture.message_requests();
    // 每个 send 只允许自己那一次 401 触发重试；共享刷新仍只增加一次 token 请求。
    assert_eq!(message_requests.len(), 4);
    let group = message_requests
        .iter()
        .filter(|request| request.path == format!("/v2/groups/{FAKE_GROUP_OPENID}/messages"))
        .collect::<Vec<_>>();
    let direct = message_requests
        .iter()
        .filter(|request| request.path == format!("/v2/users/{FAKE_USER_OPENID}/messages"))
        .collect::<Vec<_>>();
    assert_eq!(group.len(), 2);
    assert_eq!(direct.len(), 2);
    for attempts in [&group, &direct] {
        assert_eq!(
            attempts[0].authorization(),
            Some(format!("QQBot {FAKE_ACCESS_TOKEN}").as_str())
        );
        assert_eq!(
            attempts[1].authorization(),
            Some(format!("QQBot {FAKE_REFRESHED_TOKEN}").as_str())
        );
    }
    assert_eq!(
        group[0].json(),
        json!({"msg_type": 0, "content": "FAKE group text"})
    );
    assert_eq!(
        direct[0].json(),
        json!({"msg_type": 0, "content": "FAKE direct text"})
    );
    // 刷新后的 token 已发布，后续调用使用新值且不再请求 token 接口。
    fixture.enqueue(Reply::json(json!({"id": "FAKE_MESSAGE_ID_NEXT_NOT_REAL"})));
    assert!(matches!(
        send_outcome(
            qq.http()
                .send_text("group:FAKE_GROUP_OPENID_NEXT_NOT_REAL", "FAKE next text")
                .await
        ),
        SendOutcome::Accepted { .. }
    ));
    assert_eq!(fixture.token_requests().len(), 2);
    assert_eq!(
        fixture.message_requests()[2].authorization(),
        Some(format!("QQBot {FAKE_REFRESHED_TOKEN}").as_str())
    );
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_401_is_rejected_without_another_token_refresh() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_REFRESHED_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));
    let qq = adapter(&fixture)?;

    assert_rejected(
        send_outcome(
            qq.http()
                .send_text(&format!("group:{FAKE_GROUP_OPENID}"), "FAKE text")
                .await,
        ),
        ChannelErrorKind::Authentication,
    );
    assert_eq!(fixture.token_requests().len(), 2);
    assert_eq!(fixture.message_requests().len(), 2);
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_token_refresh_does_not_publish_a_new_token_or_resend() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));
    fixture.enqueue(Reply::json(json!({
        "code": 100_016,
        "access_token": FAKE_REFRESHED_TOKEN,
        "expires_in": 7_199,
    })));
    let qq = adapter(&fixture)?;

    assert_rejected(
        send_outcome(
            qq.http()
                .send_text(&format!("group:{FAKE_GROUP_OPENID}"), "FAKE text")
                .await,
        ),
        ChannelErrorKind::Authentication,
    );
    assert_eq!(fixture.message_requests().len(), 1);
    assert_eq!(fixture.token_requests().len(), 2);
    // 失败刷新不会替换旧 token；下一次调用仍从 token 接口重新认证，而不是偷偷重发上一条。
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_REFRESHED_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::json(json!({"id": "FAKE_MESSAGE_ID_NOT_REAL"})));
    assert!(matches!(
        send_outcome(
            qq.http()
                .send_text("group:FAKE_GROUP_OPENID_NEXT_NOT_REAL", "FAKE next text")
                .await
        ),
        SendOutcome::Accepted { .. }
    ));
    assert_eq!(fixture.token_requests().len(), 3);
    assert_eq!(fixture.message_requests().len(), 2);
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_401_refreshes_the_cached_token_once() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_REFRESHED_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let qq = adapter(&fixture)?;

    let gateway = qq.http().gateway().await.context("Gateway discovery")?;
    assert_eq!(gateway.url, fixture.websocket_url());
    let discoveries = fixture
        .requests()
        .into_iter()
        .filter(|request| request.path == "/gateway/bot")
        .collect::<Vec<_>>();
    assert_eq!(discoveries.len(), 2);
    assert_eq!(
        discoveries[0].authorization(),
        Some(format!("QQBot {FAKE_ACCESS_TOKEN}").as_str())
    );
    assert_eq!(
        discoveries[1].authorization(),
        Some(format!("QQBot {FAKE_REFRESHED_TOKEN}").as_str())
    );
    assert_eq!(fixture.token_requests().len(), 2);
    fixture.enqueue_gateway();
    qq.http()
        .gateway()
        .await
        .context("cached Gateway discovery")?;
    assert_eq!(fixture.token_requests().len(), 2);
    let discoveries = fixture
        .requests()
        .into_iter()
        .filter(|request| request.path == "/gateway/bot")
        .collect::<Vec<_>>();
    assert_eq!(
        discoveries[2].authorization(),
        Some(format!("QQBot {FAKE_REFRESHED_TOKEN}").as_str())
    );
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_late_old_401_does_not_invalidate_a_same_value_refresh() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    // 第一个 401 放行后触发刷新；第二个旧 401 必须等刷新发布后再返回。
    let first_401 = Arc::new(Notify::new());
    let late_401 = Arc::new(Notify::new());
    let refreshed = Arc::new(Notify::new());
    fixture.enqueue(Reply::gated(
        first_401.clone(),
        Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})),
    ));
    fixture.enqueue(Reply::gated(
        late_401.clone(),
        Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})),
    ));
    fixture.enqueue(Reply::gated(
        refreshed.clone(),
        Reply::json(json!({
            "code": 0,
            "access_token": FAKE_ACCESS_TOKEN,
            "expires_in": 7_199,
        })),
    ));
    fixture.enqueue_gateway();
    fixture.enqueue_gateway();
    let qq = Arc::new(adapter(&fixture)?);
    let first_qq = Arc::clone(&qq);
    let second_qq = Arc::clone(&qq);
    let first = tokio::spawn(async move { first_qq.http().gateway().await });
    let second = tokio::spawn(async move { second_qq.http().gateway().await });

    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.requests().len() < 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("two unauthorized Gateway discoveries did not reach the fixture")?;
    first_401.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.requests().len() < 4 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("token refresh did not reach the fixture")?;
    refreshed.notify_one();
    // 首次刷新后的 Gateway 重试到达，证明同值 token 已发布，再放行迟到的旧 401。
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.requests().len() < 5 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("refreshed Gateway retry did not reach the fixture")?;
    late_401.notify_one();
    first.await.context("first Gateway task")??;
    second.await.context("second Gateway task")??;
    assert_eq!(
        fixture.token_requests().len(),
        2,
        "late old 401 must not invalidate the same-value refresh"
    );
    assert_eq!(fixture.websocket_request_count(), 0);
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_late_old_401_does_not_invalidate_an_expired_same_value_refresh() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        // 61 秒寿命只在 60 秒刷新窗口后保留约 1 秒缓存。
        "expires_in": 61,
    })));
    let late_401 = Arc::new(Notify::new());
    fixture.enqueue(Reply::gated(
        late_401.clone(),
        Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})),
    ));
    // 旧 Gateway 请求在途时，另一调用因缓存过期主动刷新同值 token。
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 61,
    })));
    fixture.enqueue_gateway();
    let config = support::channel_config(&fixture);
    let client = reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(1))
        .timeout(Duration::from_secs(5))
        .build()?;
    let qq = Arc::new(QqAdapter::with_client(
        &config,
        Zeroizing::new(FAKE_APP_SECRET.to_owned()),
        Some(client),
    )?);
    let gateway_qq = Arc::clone(&qq);
    let old_gateway = tokio::spawn(async move { gateway_qq.http().gateway().await });

    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.requests().len() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("old Gateway request did not reach the fixture")?;
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(
        &*qq.http()
            .access_token()
            .await
            .context("active token refresh")?,
        FAKE_ACCESS_TOKEN
    );
    assert_eq!(fixture.token_requests().len(), 2, "cache must have expired");
    late_401.notify_one();
    old_gateway
        .await
        .context("old Gateway task")?
        .context("old Gateway retry")?;
    assert_eq!(
        fixture.token_requests().len(),
        2,
        "late old 401 must not invalidate an actively refreshed same-value token"
    );
    let discoveries = fixture
        .requests()
        .into_iter()
        .filter(|request| request.path == "/gateway/bot")
        .collect::<Vec<_>>();
    assert_eq!(discoveries.len(), 2);
    assert!(discoveries.iter().all(|request| {
        request.authorization() == Some(format!("QQBot {FAKE_ACCESS_TOKEN}").as_str())
    }));
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_second_401_is_authentication_without_another_refresh() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_REFRESHED_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));
    let qq = adapter(&fixture)?;

    let error = qq
        .http()
        .gateway()
        .await
        .expect_err("second 401 must not fall back to a temporary error");
    assert_eq!(error.kind, ChannelErrorKind::Authentication);
    assert_eq!(fixture.token_requests().len(), 2);
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|request| request.path == "/gateway/bot")
            .count(),
        2
    );
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_non_401_failure_does_not_refresh_the_token() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::http(
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"code": 503}),
    ));
    let qq = adapter(&fixture)?;

    let error = qq
        .http()
        .gateway()
        .await
        .expect_err("503 must remain a temporary Gateway failure");
    assert_eq!(error.kind, ChannelErrorKind::Unavailable);
    assert_eq!(fixture.token_requests().len(), 1);
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|request| request.path == "/gateway/bot")
            .count(),
        1
    );
    fixture.shutdown().await;
    Ok(())
}

/// 已连接后重连发现 Gateway 仍返回 401 时，必须上报终态断开，不能继续退避重试。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_reconnect_gateway_second_401_stops_with_authentication() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.ready["s"] = json!(7);
    first.control = Some(support::WsControl::Reconnect);
    first.hold_after_events = Duration::from_millis(100);
    fixture.enqueue(Reply::WebSocket(first));
    // 长寿命缓存直接用于重连发现；首次 401 失效后刷新，第二次 401 必须停止。
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_REFRESHED_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));

    let qq = Arc::new(adapter(&fixture)?);
    let connection = qq.connect_gateway().await.context("initial connect")?;
    let _events = connection.events();
    let mut lifecycle = ChannelAdapter::events(qq.as_ref()).expect("QQ lifecycle events");
    let disconnected = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match lifecycle.recv().await {
                Ok(event @ ChannelEvent::Disconnected(_)) => break event,
                Ok(ChannelEvent::Reconnecting(_) | ChannelEvent::Reconnected) => {}
                Err(error) => panic!("QQ lifecycle stream closed: {error}"),
            }
        }
    })
    .await
    .expect("second 401 did not stop the reconnect loop");
    assert!(matches!(
        disconnected,
        ChannelEvent::Disconnected(ref error) if error.kind == ChannelErrorKind::Authentication
    ));
    assert!(fixture.ws_result(0).await.error.is_none());
    assert_eq!(fixture.token_requests().len(), 2);
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|request| request.path == "/gateway/bot")
            .count(),
        3,
        "second 401 must not trigger another Gateway discovery"
    );
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(fixture.websocket_request_count(), 1);
    tokio::time::timeout(Duration::from_secs(2), connection.close())
        .await
        .context("close after terminal discovery error failed")?;
    fixture.shutdown().await;
    Ok(())
}

/// Resume 降级重新发现 Gateway 仍返回 401 时，同样必须终态断开。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_resume_fallback_gateway_second_401_stops_with_authentication() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.ready["s"] = json!(7);
    first.control = Some(support::WsControl::Reconnect);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue_gateway();
    let mut resume = support::WsScript::resume("FAKE_SESSION_NOT_REAL_0001", 7);
    resume.control = Some(support::WsControl::CloseWithoutReady);
    resume.control_code = Some(4009);
    fixture.enqueue(Reply::WebSocket(resume));
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_REFRESHED_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));

    let qq = Arc::new(adapter(&fixture)?);
    let connection = qq.connect_gateway().await.context("initial connect")?;
    let _events = connection.events();
    let mut lifecycle = ChannelAdapter::events(qq.as_ref()).expect("QQ lifecycle events");
    let disconnected = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match lifecycle.recv().await {
                Ok(event @ ChannelEvent::Disconnected(_)) => break event,
                Ok(ChannelEvent::Reconnecting(_) | ChannelEvent::Reconnected) => {}
                Err(error) => panic!("QQ lifecycle stream closed: {error}"),
            }
        }
    })
    .await
    .expect("Resume fallback second 401 did not stop the reconnect loop");
    assert!(matches!(
        disconnected,
        ChannelEvent::Disconnected(ref error) if error.kind == ChannelErrorKind::Authentication
    ));
    assert!(fixture.ws_result(0).await.error.is_none());
    assert!(fixture.ws_result(1).await.error.is_none());
    assert_eq!(fixture.token_requests().len(), 2);
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|request| request.path == "/gateway/bot")
            .count(),
        4,
        "Resume fallback must rediscover Gateway, then stop after the second 401"
    );
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(fixture.websocket_request_count(), 2);
    tokio::time::timeout(Duration::from_secs(2), connection.close())
        .await
        .context("close after terminal Resume fallback error failed")?;
    fixture.shutdown().await;
    Ok(())
}

/// 首次 Identify 取 token 遇到限流时，必须把平台等待时间返回给 supervisor。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_initial_identify_token_rate_limit_preserves_retry_after() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 1,
    })));
    fixture.enqueue_gateway();
    fixture.enqueue(Reply::WebSocket(support::WsScript::identify(
        FAKE_ACCESS_TOKEN,
    )));
    fixture.enqueue(Reply::http(
        StatusCode::TOO_MANY_REQUESTS,
        json!({"code": 429}),
    ));

    let qq = adapter(&fixture)?;
    let error = match tokio::time::timeout(Duration::from_secs(5), qq.connect_gateway()).await {
        Ok(Err(error)) => error,
        Ok(Ok(_)) => panic!("rate-limited token refresh unexpectedly connected"),
        Err(error) => panic!("rate-limited token refresh left connect pending: {error}"),
    };
    assert_eq!(error.kind, ChannelErrorKind::RateLimited);
    assert_eq!(error.retry_after, Some(Duration::from_secs(5)));
    assert_eq!(fixture.token_requests().len(), 2);
    assert_eq!(fixture.websocket_request_count(), 1);
    fixture.shutdown().await;
    Ok(())
}

/// Resume 握手取 token 临时失败时必须保留 session，下一轮仍以原序号 Resume。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_resume_handshake_token_temporary_failure_keeps_session() -> Result<()> {
    let fixture = Fixture::start().await?;
    // 60 秒寿命无法越过刷新窗口，Identify 前必须再次取 token；无需等待真实时间。
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 60,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.ready["s"] = json!(7);
    first.control = Some(support::WsControl::Reconnect);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 60,
    })));

    // op7 后先重新发现 Gateway；随后 Resume 的握手 token 才遇到临时失败。
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_REFRESHED_TOKEN,
        "expires_in": 60,
    })));
    fixture.enqueue_gateway();
    fixture.enqueue(Reply::WebSocket(support::WsScript::resume(
        "FAKE_SESSION_NOT_REAL_0001",
        7,
    )));
    fixture.enqueue(Reply::http(
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"code": 503}),
    ));

    // 下一轮仍需重新发现 Gateway，并以原 session/seq 恢复。
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 60,
    })));
    fixture.enqueue_gateway();
    fixture.enqueue(Reply::WebSocket(support::WsScript::resume(
        "FAKE_SESSION_NOT_REAL_0001",
        7,
    )));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 60,
    })));

    let qq = Arc::new(adapter(&fixture)?);
    let connection = tokio::time::timeout(Duration::from_secs(5), qq.connect_gateway())
        .await
        .context("initial connect stayed pending")?
        .map_err(|error| {
            anyhow::anyhow!(
                "initial connect failed: {error:?}; requests={:?}",
                fixture.requests()
            )
        })?;
    let _events = connection.events();
    let mut lifecycle = ChannelAdapter::events(qq.as_ref()).expect("QQ lifecycle events");

    // Resume WS 已升级，但握手 token 的 503 必须使 runner 回到发现流程，而非终止。
    let failed_resume = fixture.ws_result(1).await;
    assert!(
        failed_resume.error.is_some() && failed_resume.frames.is_empty(),
        "503 must occur after the Resume socket upgrades but before any handshake frame: {failed_resume:?}"
    );
    let mut events = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match lifecycle.recv().await {
                Ok(event @ ChannelEvent::Reconnected) => {
                    events.push(event);
                    break;
                }
                Ok(event @ ChannelEvent::Reconnecting(_)) => events.push(event),
                Ok(ChannelEvent::Disconnected(error)) => {
                    panic!("temporary Resume token failure disconnected QQ: {error:?}")
                }
                Err(error) => panic!("QQ lifecycle stream closed: {error}"),
            }
        }
    })
    .await
    .expect("Resume recovery did not publish Reconnected");
    assert!(
        events
            .iter()
            .filter(|event| matches!(event, ChannelEvent::Reconnecting(_)))
            .count()
            == 2,
        "op7 and the Resume token 503 must each retry without Disconnected: {events:?}"
    );

    let handshake =
        match tokio::time::timeout(Duration::from_secs(10), fixture.wait_ws_handshake(1)).await {
            Ok(Ok(handshake)) => handshake,
            Ok(Err(error)) => panic!("read Resume retry handshake failed: {error:?}"),
            Err(error) => panic!("Resume retry handshake timed out: {error:?}"),
        };
    assert_eq!(handshake.error, None);
    assert_eq!(handshake.frames[0]["op"], 6);
    assert_eq!(
        handshake.frames[0]["d"]["session_id"],
        "FAKE_SESSION_NOT_REAL_0001"
    );
    assert_eq!(handshake.frames[0]["d"]["seq"], 7);
    assert!(fixture.ws_result(0).await.error.is_none());
    let recovered_resume = fixture.ws_result(2).await;
    assert!(
        recovered_resume.error.is_none(),
        "recovered Resume: {:?}",
        recovered_resume.error
    );
    assert_eq!(fixture.token_requests().len(), 6);
    assert_eq!(fixture.websocket_request_count(), 3);
    let request_paths: Vec<_> = fixture
        .requests()
        .into_iter()
        .map(|request| request.path)
        .collect();
    assert_eq!(
        request_paths,
        vec![
            "/app/getAppAccessToken",
            "/gateway/bot",
            "/gateway",
            "/app/getAppAccessToken",
            "/app/getAppAccessToken",
            "/gateway/bot",
            "/gateway",
            "/app/getAppAccessToken",
            "/app/getAppAccessToken",
            "/gateway/bot",
            "/gateway",
            "/app/getAppAccessToken",
        ],
        "the global FIFO script must align exactly with every token and discovery request"
    );
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|request| request.path == "/gateway/bot")
            .count(),
        3,
        "each reconnect must rediscover Gateway before opening a socket"
    );
    tokio::time::timeout(Duration::from_secs(2), connection.close())
        .await
        .context("close after Resume recovery failed")?;
    fixture.shutdown().await;
    Ok(())
}

/// Resume 失败后的降级 Identify 取 token 临时失败，仍须保留旧 session 供下次 Resume。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_resume_fallback_identify_token_temporary_failure_keeps_session() -> Result<()> {
    let fixture = Fixture::start().await?;
    // 1 秒寿命使每次 Gateway 发现与握手都必定刷新，避免依赖真实到期时间。
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 1,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.ready["s"] = json!(7);
    first.control = Some(support::WsControl::CloseForResume);
    first.control_code = Some(4009);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 1,
    })));

    // 首次重连的发现与 Resume 握手各自刷新 token。
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 1,
    })));
    fixture.enqueue_gateway();
    let mut timed_out_resume = support::WsScript::resume("FAKE_SESSION_NOT_REAL_0001", 7);
    timed_out_resume.control = Some(support::WsControl::CloseWithoutReady);
    timed_out_resume.control_code = Some(4009);
    fixture.enqueue(Reply::WebSocket(timed_out_resume));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 1,
    })));
    // 降级前重新发现 Gateway，同样需要刷新 token。
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 1,
    })));
    fixture.enqueue_gateway();
    fixture.enqueue(Reply::WebSocket(support::WsScript::identify(
        FAKE_ACCESS_TOKEN,
    )));
    fixture.enqueue(Reply::http(
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"code": 503}),
    ));

    // 降级尚未 READY，下一轮必须重新发现并继续使用原 session/seq。
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 1,
    })));
    fixture.enqueue_gateway();
    fixture.enqueue(Reply::WebSocket(support::WsScript::resume(
        "FAKE_SESSION_NOT_REAL_0001",
        7,
    )));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 1,
    })));

    let qq = Arc::new(adapter(&fixture)?);
    let connection = tokio::time::timeout(Duration::from_secs(5), qq.connect_gateway())
        .await
        .context("initial connect stayed pending")?
        .map_err(|error| anyhow::anyhow!("initial connect failed: {error:?}"))?;
    let _events = connection.events();
    let mut lifecycle = ChannelAdapter::events(qq.as_ref()).expect("QQ lifecycle events");

    let failed_identify = match tokio::time::timeout(Duration::from_secs(20), fixture.ws_result(2))
        .await
    {
        Ok(result) => result,
        Err(error) => panic!(
            "fallback Identify did not consume the 503 response: {error:?}; requests={:?}; ws0={:?}; ws1={:?}; ws2={:?}",
            fixture.requests(),
            fixture.try_ws_result(0, Duration::ZERO).await,
            fixture.try_ws_result(1, Duration::ZERO).await,
            fixture.try_ws_result(2, Duration::ZERO).await
        ),
    };
    assert!(
        failed_identify.error.is_some() && failed_identify.frames.is_empty(),
        "fallback Identify must fail before sending op2: {failed_identify:?}"
    );
    let mut reconnects = 0;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match lifecycle.recv().await {
                Ok(event @ ChannelEvent::Reconnected) => {
                    assert_eq!(
                        reconnects, 2,
                        "expected Resume close and fallback token retries"
                    );
                    break event;
                }
                Ok(ChannelEvent::Reconnecting(_)) => reconnects += 1,
                Ok(ChannelEvent::Disconnected(error)) => {
                    panic!("temporary fallback token failure disconnected QQ: {error:?}")
                }
                Err(error) => panic!("QQ lifecycle stream closed: {error}"),
            }
        }
    })
    .await
    .expect("fallback Identify retry did not publish Reconnected");

    // 未握手的降级连接不占握手索引，成功恢复帧位于索引 2。
    let handshake = fixture.wait_ws_handshake(2).await?;
    assert_eq!(handshake.error, None);
    assert_eq!(handshake.frames[0]["op"], 6);
    assert_eq!(
        handshake.frames[0]["d"]["session_id"],
        "FAKE_SESSION_NOT_REAL_0001"
    );
    assert_eq!(handshake.frames[0]["d"]["seq"], 7);
    assert!(fixture.ws_result(0).await.error.is_none());
    assert!(fixture.ws_result(1).await.error.is_none());
    assert!(fixture.ws_result(2).await.error.is_some());
    assert!(fixture.ws_result(3).await.error.is_none());
    assert_eq!(fixture.token_requests().len(), 8);
    assert_eq!(fixture.websocket_request_count(), 4);
    let request_paths: Vec<_> = fixture
        .requests()
        .into_iter()
        .map(|request| request.path)
        .collect();
    assert_eq!(
        request_paths,
        [
            "/app/getAppAccessToken",
            "/gateway/bot",
            "/gateway",
            "/app/getAppAccessToken",
            "/app/getAppAccessToken",
            "/gateway/bot",
            "/gateway",
            "/app/getAppAccessToken",
            "/app/getAppAccessToken",
            "/gateway/bot",
            "/gateway",
            "/app/getAppAccessToken",
            "/app/getAppAccessToken",
            "/gateway/bot",
            "/gateway",
            "/app/getAppAccessToken",
        ],
        "fallback Identify must rediscover Gateway and the next attempt must Resume"
    );
    tokio::time::timeout(Duration::from_secs(2), connection.close())
        .await
        .context("close after fallback token recovery failed")?;
    fixture.shutdown().await;
    Ok(())
}

/// Resume 握手取 token 遇到 401 时必须终态断开，不能继续发现 Gateway 或打开新连接。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_resume_handshake_token_unauthorized_stops_with_authentication() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 60,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.ready["s"] = json!(7);
    first.control = Some(support::WsControl::Reconnect);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 60,
    })));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_REFRESHED_TOKEN,
        "expires_in": 60,
    })));
    fixture.enqueue_gateway();
    fixture.enqueue(Reply::WebSocket(support::WsScript::resume(
        "FAKE_SESSION_NOT_REAL_0001",
        7,
    )));

    // 60 秒寿命使发现与握手各自刷新；Resume 升级后的这次刷新必定返回 401。
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));
    fixture.enqueue_gateway();
    fixture.enqueue(Reply::WebSocket(support::WsScript::resume(
        "FAKE_SESSION_NOT_REAL_0001",
        7,
    )));

    let qq = Arc::new(adapter(&fixture)?);
    let connection = qq.connect_gateway().await.context("initial connect")?;
    let _events = connection.events();
    let mut lifecycle = ChannelAdapter::events(qq.as_ref()).expect("QQ lifecycle events");
    let disconnected = match tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match lifecycle.recv().await {
                Ok(event @ ChannelEvent::Disconnected(_)) => break event,
                Ok(ChannelEvent::Reconnecting(_) | ChannelEvent::Reconnected) => {}
                Err(error) => panic!("QQ lifecycle stream closed: {error}"),
            }
        }
    })
    .await
    {
        Ok(event) => event,
        Err(error) => {
            panic!(
                "Resume token 401 did not stop the runner: {error:?}; requests={:?}; ws0={:?}; ws1={:?}",
                fixture.requests(),
                fixture.try_ws_result(0, Duration::ZERO).await,
                fixture.try_ws_result(1, Duration::ZERO).await
            )
        }
    };
    assert!(matches!(
        disconnected,
        ChannelEvent::Disconnected(ref error) if error.kind == ChannelErrorKind::Authentication
    ));
    assert!(fixture.ws_result(0).await.error.is_none());
    assert_eq!(fixture.websocket_request_count(), 2);
    assert_eq!(
        fixture.token_requests().len(),
        4,
        "terminal token failure must not trigger another refresh"
    );
    let request_paths: Vec<_> = fixture
        .requests()
        .into_iter()
        .map(|request| request.path)
        .collect();
    assert_eq!(
        request_paths,
        [
            "/app/getAppAccessToken",
            "/gateway/bot",
            "/gateway",
            "/app/getAppAccessToken",
            "/app/getAppAccessToken",
            "/gateway/bot",
            "/gateway",
            "/app/getAppAccessToken",
        ],
        "terminal Resume token failure must not rediscover Gateway or reopen a socket"
    );
    tokio::time::timeout(Duration::from_secs(2), connection.close())
        .await
        .context("close after terminal Resume token error failed")?;
    fixture.shutdown().await;
    Ok(())
}

/// Gateway 发现遇到 token 限流时必须等待 retry_after，且关闭操作可立即中断等待。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_gateway_discovery_retry_after_is_observed_and_interruptible() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 1,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.control = Some(support::WsControl::Reconnect);
    first.hold_after_events = Duration::from_millis(100);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 1,
    })));
    fixture.enqueue(Reply::http(
        StatusCode::TOO_MANY_REQUESTS,
        json!({"code": 429}),
    ));

    let qq = Arc::new(adapter(&fixture)?);
    let connection = qq.connect_gateway().await.context("initial connect")?;
    let _events = connection.events();
    let mut lifecycle = ChannelAdapter::events(qq.as_ref()).expect("QQ lifecycle events");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match lifecycle.recv().await {
                Ok(ChannelEvent::Reconnecting(ref error))
                    if error.kind == ChannelErrorKind::RateLimited =>
                {
                    break;
                }
                Ok(ChannelEvent::Disconnected(error)) => {
                    panic!("Gateway discovery rate limit disconnected QQ: {error:?}")
                }
                Ok(_) => {}
                Err(error) => panic!("QQ lifecycle stream closed: {error}"),
            }
        }
    })
    .await
    .expect("Gateway discovery did not report token rate limit");
    // 普通重连在发现 429 后约 2 秒就会用默认退避重试；3 秒窗口可区分该错误实现，
    // 同时仍短于平台要求的 5 秒 retry_after。
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        fixture.token_requests().len(),
        3,
        "discovery retry must wait for the token retry_after instead of the reconnect backoff"
    );
    assert_eq!(
        fixture.websocket_request_count(),
        1,
        "an ignored retry_after must not open a Resume socket before the platform wait expires"
    );
    tokio::time::timeout(Duration::from_secs(1), connection.close())
        .await
        .context("close did not interrupt the Gateway discovery retry wait")?;
    assert_eq!(fixture.token_requests().len(), 3);
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rate_limit_retry_after_is_capped_and_invalid_header_uses_default() -> Result<()> {
    for (header, expected) in [
        (Some("7"), Duration::from_secs(7)),
        (Some("120"), Duration::from_secs(60)),
        (Some("-1"), Duration::from_secs(5)),
        (Some("not-a-number"), Duration::from_secs(5)),
        (None, Duration::from_secs(5)),
    ] {
        let fixture = Fixture::start().await?;
        fixture.enqueue(Reply::json(json!({
            "code": 0,
            "access_token": FAKE_ACCESS_TOKEN,
            "expires_in": 7_199,
        })));
        let mut reply = Reply::http(
            StatusCode::TOO_MANY_REQUESTS,
            json!({"code": 429, "err_code": 429, "message": "FAKE rate limit"}),
        );
        if let Some(value) = header {
            reply = reply.with_header("retry-after", value);
        }
        fixture.enqueue(reply);
        let qq = adapter(&fixture)?;

        match send_outcome(
            qq.http()
                .send_text(&format!("c2c:{FAKE_USER_OPENID}"), "FAKE text")
                .await,
        ) {
            SendOutcome::Retryable { error, retry_after } => {
                assert_eq!(error.kind, ChannelErrorKind::RateLimited);
                assert_eq!(retry_after, Some(expected), "Retry-After {header:?}");
            }
            other => panic!("expected Retryable rate limit, got {other:?}"),
        }
        assert_eq!(fixture.token_requests().len(), 1);
        assert_eq!(fixture.message_requests().len(), 1);
        fixture.shutdown().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ambiguous_failures_are_unknown_and_never_automatically_resent() -> Result<()> {
    let cases = [
        // 平台处理完成后响应丢失；写后超时不能安全重发。
        Reply::json(json!({"id": "FAKE_LATE_ID_NOT_REAL"})).delayed(Duration::from_millis(500)),
        Reply::http(StatusCode::BAD_GATEWAY, json!({"err_code": 502})),
        Reply::http(StatusCode::SERVICE_UNAVAILABLE, json!({"err_code": 503})),
        Reply::raw(StatusCode::OK, "{FAKE malformed message JSON"),
        Reply::json(json!({"message": "FAKE success without id"})),
        Reply::json(json!({"id": 123})),
        Reply::json(json!({"err_code": 99_999, "message": "FAKE unknown business code"})),
        // 普通 API 的未知业务码包括认证文案码，不能根据 message 猜测结果类别。
        Reply::json(json!({"err_code": 100_004, "message": "FAKE authentication"})),
    ];
    for reply in cases {
        let fixture = Fixture::start().await?;
        fixture.enqueue(Reply::json(json!({
            "code": 0,
            "access_token": FAKE_ACCESS_TOKEN,
            "expires_in": 7_199,
        })));
        fixture.enqueue(reply);
        let qq = adapter(&fixture)?;
        assert_unknown(send_outcome(
            qq.http()
                .send_text(&format!("group:{FAKE_GROUP_OPENID}"), "FAKE text")
                .await,
        ));
        assert_eq!(
            fixture.message_requests().len(),
            1,
            "unknown result must not trigger an automatic resend"
        );
        assert_eq!(fixture.token_requests().len(), 1);
        fixture.shutdown().await;
    }
    Ok(())
}

/// 服务端已完整读取消息后发送 RST；写后结果未知，重试可能造成重复消息。
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn message_reset_after_complete_request_is_unknown_and_not_resent() -> Result<()> {
    use support::{ResetAfterReadServer, adapter_with_config};

    let server = ResetAfterReadServer::start().await?;
    let config = support::channel_config_for(server.api_base(), server.gateway_url());
    let qq = adapter_with_config(&config)?;
    let started = std::time::Instant::now();

    let outcome = send_outcome(
        tokio::time::timeout(
            Duration::from_secs(2),
            qq.http().send_text(
                &format!("group:{FAKE_GROUP_OPENID}"),
                "FAKE text before reset",
            ),
        )
        .await
        .context("send after a complete request reset did not settle")?,
    );
    assert!(
        server.reset_sent(),
        "fixture did not reset the message connection"
    );
    assert_unknown(outcome);
    let requests = server.requests();
    let messages = requests
        .iter()
        .filter(|request| request.path == format!("/v2/groups/{FAKE_GROUP_OPENID}/messages"))
        .collect::<Vec<_>>();
    assert_eq!(messages.len(), 1, "write-after reset must never be resent");
    assert_eq!(
        messages[0].json(),
        json!({"msg_type": 0, "content": "FAKE text before reset"})
    );
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path == "/app/getAppAccessToken")
            .count(),
        1
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "reset failure should settle promptly, not wait for a retry backoff"
    );
    assert!(
        server.error().is_none(),
        "reset fixture error: {:?}",
        server.error()
    );
    server.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_bad_request_and_business_auth_errors_are_rejected() -> Result<()> {
    for (status, body, expected) in [
        (
            StatusCode::BAD_REQUEST,
            json!({"err_code": 400}),
            ChannelErrorKind::Rejected,
        ),
        (
            StatusCode::NOT_FOUND,
            json!({"err_code": 404}),
            ChannelErrorKind::Rejected,
        ),
        (
            StatusCode::METHOD_NOT_ALLOWED,
            json!({"err_code": 405}),
            ChannelErrorKind::Rejected,
        ),
    ] {
        let fixture = Fixture::start().await?;
        fixture.enqueue(Reply::json(json!({
            "code": 0,
            "access_token": FAKE_ACCESS_TOKEN,
            "expires_in": 7_199,
        })));
        fixture.enqueue(Reply::http(status, body));
        let qq = adapter(&fixture)?;
        assert_rejected(
            send_outcome(
                qq.http()
                    .send_text(&format!("group:{FAKE_GROUP_OPENID}"), "FAKE text")
                    .await,
            ),
            expected,
        );
        assert_eq!(fixture.message_requests().len(), 1);
        fixture.shutdown().await;
    }

    // 平台明确目标无效只承诺 Rejected 终态，不把 kind 与 HTTP 400 的 kind 混同。
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::http(
        StatusCode::OK,
        json!({"err_code": 11_253, "message": "FAKE target invalid"}),
    ));
    let qq = adapter(&fixture)?;
    assert_send_rejected(send_outcome(
        qq.http()
            .send_text(&format!("group:{FAKE_GROUP_OPENID}"), "FAKE text")
            .await,
    ));
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_permission_content_quota_and_duplicate_codes_are_rejected() -> Result<()> {
    for code in [304_004, 304_061, 400_34122, 400_34128, 400_54005, 400_54007] {
        let fixture = Fixture::start().await?;
        fixture.enqueue(Reply::json(json!({
            "code": 0,
            "access_token": FAKE_ACCESS_TOKEN,
            "expires_in": 7_199,
        })));
        fixture.enqueue(Reply::json(json!({
            "err_code": code,
            "message": "FAKE platform message must not affect classification",
        })));
        let qq = adapter(&fixture)?;
        assert_rejected(
            send_outcome(
                qq.http()
                    .send_text(&format!("group:{FAKE_GROUP_OPENID}"), "FAKE text")
                    .await,
            ),
            ChannelErrorKind::Rejected,
        );
        assert_eq!(fixture.message_requests().len(), 1);
        fixture.shutdown().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_targets_never_reach_token_or_message_endpoint() -> Result<()> {
    let fixture = Fixture::start().await?;
    let qq = adapter(&fixture)?;
    for target in ["group:", "c2c:fake openid", "group:../FAKE", "user:FAKE"] {
        assert_rejected(
            send_outcome(qq.http().send_text(target, "FAKE text").await),
            ChannelErrorKind::InvalidRequest,
        );
    }
    assert!(
        fixture.requests().is_empty(),
        "validation must happen before token I/O"
    );
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_response_id_falls_back_to_trace_header_only_when_id_is_valid() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    // trace 头不能弥补缺失的消息 ID；成功体仍然必须给出字符串 id。
    fixture.enqueue(
        Reply::json(json!({"trace_id": "FAKE_TRACE_ID_NOT_REAL"}))
            .with_header("x-tps-trace-id", "FAKE_HEADER_TRACE_NOT_REAL"),
    );
    let qq = adapter(&fixture)?;
    assert_unknown(send_outcome(
        qq.http()
            .send_text(&format!("group:{FAKE_GROUP_OPENID}"), "FAKE text")
            .await,
    ));

    // 有效成功体优先使用 JSON trace_id，不回退到响应头。
    fixture.enqueue(
        Reply::json(
            json!({"id": "FAKE_MESSAGE_ID_NOT_REAL", "trace_id": "FAKE_TRACE_ID_NOT_REAL"}),
        )
        .with_header("x-tps-trace-id", "FAKE_HEADER_TRACE_NOT_REAL"),
    );
    match send_outcome(
        qq.http()
            .send_text("group:FAKE_GROUP_OPENID_NEXT_NOT_REAL", "FAKE next text")
            .await,
    ) {
        SendOutcome::Accepted { trace_id, .. } => {
            assert_eq!(trace_id.as_deref(), Some("FAKE_TRACE_ID_NOT_REAL"));
        }
        other => panic!("expected accepted message, got {other:?}"),
    }

    // JSON 没有 trace_id 时才使用 X-Tps-trace-ID。
    fixture.enqueue(
        Reply::json(json!({"id": "FAKE_MESSAGE_ID_NOT_REAL"}))
            .with_header("x-tps-trace-id", "FAKE_HEADER_TRACE_NOT_REAL"),
    );
    match send_outcome(
        qq.http()
            .send_text("group:FAKE_GROUP_OPENID_THIRD_NOT_REAL", "FAKE third text")
            .await,
    ) {
        SendOutcome::Accepted { trace_id, .. } => {
            assert_eq!(trace_id.as_deref(), Some("FAKE_HEADER_TRACE_NOT_REAL"));
        }
        other => panic!("expected accepted message, got {other:?}"),
    }
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_and_c2c_active_text_use_distinct_encoded_paths_and_minimal_body() -> Result<()> {
    for (target, expected_path) in [
        (
            "group:FAKE_GROUP_ID-_~".to_owned(),
            "/v2/groups/FAKE_GROUP_ID-_~/messages",
        ),
        (
            "c2c:FAKE_USER_ID-_~".to_owned(),
            "/v2/users/FAKE_USER_ID-_~/messages",
        ),
    ] {
        let fixture = Fixture::start().await?;
        fixture.enqueue(Reply::json(json!({
            "code": 0,
            "access_token": FAKE_ACCESS_TOKEN,
            "expires_in": 7_199,
        })));
        fixture.enqueue(
            Reply::json(json!({
                "id": "FAKE_MESSAGE_ID_NOT_REAL",
                "trace_id": "FAKE_TRACE_ID_NOT_REAL",
            }))
            .with_header("x-tps-trace-id", "FAKE_HEADER_TRACE_NOT_REAL"),
        );
        let qq = adapter(&fixture)?;
        match send_outcome(qq.http().send_text(&target, "FAKE text\n第二行").await) {
            SendOutcome::Accepted {
                upstream_message_id,
                trace_id,
            } => {
                assert_eq!(
                    upstream_message_id.as_deref(),
                    Some("FAKE_MESSAGE_ID_NOT_REAL")
                );
                assert_eq!(trace_id.as_deref(), Some("FAKE_TRACE_ID_NOT_REAL"));
            }
            other => panic!("expected accepted message, got {other:?}"),
        }
        let request = &fixture.message_requests()[0];
        assert_eq!(request.method, "POST");
        assert_eq!(request.path, expected_path);
        assert_eq!(request.query, "");
        assert_eq!(
            request.json(),
            json!({"msg_type": 0, "content": "FAKE text\n第二行"})
        );
        assert_eq!(
            request.authorization(),
            Some(format!("QQBot {FAKE_ACCESS_TOKEN}").as_str())
        );
        fixture.shutdown().await;
    }

    // 目标编码与消息路径相同，不能靠路径拼接引入目录片段。
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::json(json!({"id": "FAKE_MESSAGE_ID_NOT_REAL"})));
    let qq = adapter(&fixture)?;
    assert!(matches!(
        send_outcome(qq.http().send_text("group:FAKE_ID-._~", "FAKE text").await),
        SendOutcome::Accepted { .. }
    ));
    assert_eq!(
        fixture.message_requests()[0].path,
        "/v2/groups/FAKE_ID-._~/messages"
    );
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn channel_adapter_send_parses_payload_without_relaxing_target_validation() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::json(json!({"id": "FAKE_MESSAGE_ID_NOT_REAL"})));
    let qq = adapter(&fixture)?;
    let outcome = ChannelAdapter::send(
        &qq,
        &format!("c2c:{FAKE_USER_OPENID}"),
        json!({"target": format!("c2c:{FAKE_USER_OPENID}"), "text": "FAKE adapter text"})
            .to_string()
            .as_bytes(),
    )
    .await;
    assert!(
        matches!(outcome, SendOutcome::Accepted { .. }),
        "{outcome:?}"
    );
    assert_eq!(
        fixture.message_requests()[0].json(),
        json!({"msg_type": 0, "content": "FAKE adapter text"})
    );

    let before = fixture.requests().len();
    let outcome = ChannelAdapter::send(
        &qq,
        "c2c:fake openid",
        br#"{"target":"c2c:fake openid","text":"FAKE"}"#,
    )
    .await;
    assert_rejected(outcome, ChannelErrorKind::InvalidRequest);
    assert_eq!(fixture.requests().len(), before);
    fixture.shutdown().await;
    Ok(())
}

/// 等一个 InboundEvent，同时允许 READY 等控制事件先行到达。
async fn next_inbound(
    events: &mut tokio::sync::broadcast::Receiver<rust_im_gateway::qq::ws::QqInboundEvent>,
) -> rust_im_gateway::qq::ws::QqInboundEvent {
    tokio::time::timeout(Duration::from_secs(3), async {
        match events.recv().await {
            Ok(event) => event,
            Err(tokio::sync::broadcast::error::RecvError::Lagged(count)) => {
                panic!("QQ inbound event stream lagged by {count}");
            }
            Err(error) => panic!("QQ inbound event stream closed: {error}"),
        }
    })
    .await
    .expect("timed out waiting for QQ inbound event")
}

/// 群事件只带 group_openid，单聊只带 author.user_openid。
fn status_event(event_type: &str, message_id: &str, target: &str) -> serde_json::Value {
    let timestamp = time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .expect("format current RFC3339 timestamp");
    let mut value = json!({
        "op": 0,
        "t": event_type,
        "d": {
            "id": message_id,
            "content": "/status",
            "message_type": 0,
            "timestamp": timestamp
        }
    });
    if event_type == "GROUP_AT_MESSAGE_CREATE" {
        value["d"]["group_openid"] = json!(target);
    } else {
        value["d"]["author"] = json!({"user_openid": target});
    }
    value
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_hello_identify_and_heartbeat_are_observable_over_loopback() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut script = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    // 使用 ADR 允许的最小心跳周期，验证真实 loopback I/O 与首帧/后续序列。
    script.hello = json!({"op": 10, "d": {"heartbeat_interval": 5_000}});
    script.hold_after_events = Duration::from_millis(11_000);
    fixture.enqueue(Reply::WebSocket(script));
    let qq = Arc::new(adapter(&fixture)?);
    let connection = match qq.connect_gateway().await {
        Ok(connection) => connection,
        Err(error) => {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let result = fixture.try_ws_result(0, Duration::ZERO).await;
            anyhow::bail!(
                "connect QQ gateway: {error:?}; fixture requests={:?}; ws_results={result:?}; options={:?}",
                fixture.requests(),
                qq.options()
            )
        }
    };
    let mut events = connection.events();

    let script = tokio::time::timeout(Duration::from_secs(15), fixture.ws_result(0))
        .await
        .expect("WS script did not finish before heartbeat test timeout");
    assert!(
        script.error.is_none(),
        "WS contract error: {:?}",
        script.error
    );
    let handshake = &script.frames[0];
    assert_eq!(handshake["op"], 2);
    assert_eq!(
        handshake["d"]["token"],
        format!("QQBot {FAKE_ACCESS_TOKEN}")
    );
    assert_eq!(handshake["d"]["intents"], 1_u64 << 25);
    assert_eq!(handshake["d"]["shard"], json!([0, 1]));
    let heartbeats: Vec<_> = script
        .frames
        .iter()
        .filter(|frame| frame["op"] == 1)
        .collect();
    assert!(!heartbeats.is_empty(), "server never received heartbeat");
    assert_eq!(heartbeats[0]["d"], serde_json::Value::Null);
    assert!(
        heartbeats[1..].iter().all(|frame| frame["d"] == json!(1)),
        "later heartbeats must carry the last processed READY sequence"
    );
    assert!(
        events.try_recv().is_err(),
        "READY must not become a chat event"
    );
    connection.close().await;
    fixture.shutdown().await;
    Ok(())
}

/// 首次 READY 前 op9 不能消费掉初始化通知；第二次 Identify 成功必须完成连接。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_ready_after_initial_invalid_session_completes_connect() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.control = Some(support::WsControl::InvalidSessionBeforeReady);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue_gateway();
    let second = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    fixture.enqueue(Reply::WebSocket(second));

    let qq = adapter(&fixture)?;
    let connection = tokio::time::timeout(Duration::from_secs(15), qq.connect_gateway())
        .await
        .context("connect stayed pending after the first handshake op9")?
        .context("connect after the first handshake op9")?;
    let second = fixture.ws_result(1).await;
    assert!(
        second.error.is_none(),
        "second handshake: {:?}",
        second.error
    );
    assert_eq!(second.frames[0]["op"], 2);
    connection.close().await;
    fixture.shutdown().await;
    Ok(())
}

/// Resume 成功只代表握手完成，事件循环必须继续使用该 socket。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_resumed_empty_payload_keeps_session_and_delivers_replayed_event() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.ready["s"] = json!(40);
    first.control = Some(support::WsControl::CloseForResume);
    first.control_code = Some(4009);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue_gateway();
    let replayed = status_event(
        "GROUP_AT_MESSAGE_CREATE",
        "FAKE_PRE_READY_RESUME_MESSAGE_NOT_REAL",
        FAKE_GROUP_OPENID,
    );
    let mut second = support::WsScript::resume("FAKE_SESSION_NOT_REAL_0001", 40);
    second.ready["s"] = json!(43);
    second.pre_ready_events = vec![replayed];
    second.hold_after_events = Duration::from_millis(11_000);
    fixture.enqueue(Reply::WebSocket(second));
    fixture.enqueue_gateway();
    let mut third = support::WsScript::resume("FAKE_SESSION_NOT_REAL_0001", 43);
    third.hold_after_events = Duration::from_millis(500);
    fixture.enqueue(Reply::WebSocket(third));

    let qq = Arc::new(adapter(&fixture)?);
    let connection = qq.connect_gateway().await.context("initial connect")?;
    let mut events = connection.events();
    let mut lifecycle = ChannelAdapter::events(qq.as_ref()).expect("QQ lifecycle events");
    let event = next_inbound(&mut events).await;
    assert_eq!(event.message_id, "FAKE_PRE_READY_RESUME_MESSAGE_NOT_REAL");
    assert_eq!(event.group_openid.as_deref(), Some(FAKE_GROUP_OPENID));
    let reconnecting = tokio::time::timeout(Duration::from_secs(15), lifecycle.recv())
        .await
        .expect("QQ reconnect lifecycle event timed out")
        .expect("QQ lifecycle stream closed");
    assert!(matches!(reconnecting, ChannelEvent::Reconnecting(_)));
    let reconnected = tokio::time::timeout(Duration::from_secs(15), lifecycle.recv())
        .await
        .expect("QQ reconnected lifecycle event timed out")
        .expect("QQ lifecycle stream closed");
    assert!(matches!(reconnected, ChannelEvent::Reconnected));
    let second = fixture.ws_result(1).await;
    assert!(second.error.is_none(), "Resume: {:?}", second.error);
    assert_eq!(second.frames[0]["op"], 6);
    assert_eq!(second.frames[0]["d"]["seq"], 40);
    assert!(second.frames.iter().any(|frame| frame["op"] == 1));
    let third = fixture.wait_ws_handshake(2).await?;
    assert_eq!(third.frames[0]["op"], 6);
    assert_eq!(
        third.frames[0]["d"]["session_id"],
        "FAKE_SESSION_NOT_REAL_0001"
    );
    assert_eq!(third.frames[0]["d"]["seq"], 43);
    connection.close().await;
    fixture.shutdown().await;
    Ok(())
}

/// Resume 超时降级 Identify 后，READY 事件与心跳必须来自新建连接而非废弃 Resume socket。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_resume_timeout_falls_back_to_the_replacement_connection() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.control = Some(support::WsControl::CloseForResume);
    first.control_code = Some(4009);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue_gateway();
    let mut stalled = support::WsScript::resume("FAKE_SESSION_NOT_REAL_0001", 1);
    stalled.control = Some(support::WsControl::CloseWithoutReady);
    stalled.hold_after_events = Duration::from_secs(30);
    fixture.enqueue(Reply::WebSocket(stalled));
    fixture.enqueue_gateway();
    let event = status_event(
        "C2C_MESSAGE_CREATE",
        "FAKE_IDENTIFY_FALLBACK_EVENT_NOT_REAL",
        FAKE_USER_OPENID,
    );
    let mut replacement = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    replacement.events = vec![event];
    replacement.hold_after_events = Duration::from_millis(500);
    fixture.enqueue(Reply::WebSocket(replacement));
    fixture.enqueue_gateway();
    let mut final_session = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    final_session.hold_after_events = Duration::from_millis(500);
    fixture.enqueue(Reply::WebSocket(final_session));

    let qq = Arc::new(adapter(&fixture)?);
    let connection = qq.connect_gateway().await.context("initial connect")?;
    let mut events = connection.events();
    let replacement = fixture.ws_result(2).await;
    assert!(
        replacement.error.is_none(),
        "replacement Identify: {:?}",
        replacement.error
    );
    assert_eq!(replacement.frames[0]["op"], 2);
    let event = next_inbound(&mut events).await;
    assert_eq!(event.message_id, "FAKE_IDENTIFY_FALLBACK_EVENT_NOT_REAL");
    assert_eq!(event.user_openid.as_deref(), Some(FAKE_USER_OPENID));
    connection.close().await;
    fixture.shutdown().await;
    Ok(())
}

/// Identify 后的终态关闭码必须返回认证错误并停止，不能被当成普通断线反复重试。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_terminal_close_before_ready_stops_retrying() -> Result<()> {
    for (code, reason) in [(4_014, "intent"), (4_915, "bot banned")] {
        let fixture = Fixture::start().await?;
        fixture.enqueue(Reply::json(json!({
            "code": 0,
            "access_token": FAKE_ACCESS_TOKEN,
            "expires_in": 7_199,
        })));
        fixture.enqueue_gateway();
        let mut script = support::WsScript::identify(FAKE_ACCESS_TOKEN);
        script.control = Some(support::WsControl::CloseWithoutReady);
        script.control_code = Some(code);
        fixture.enqueue(Reply::WebSocket(script));

        let qq = Arc::new(adapter(&fixture)?);
        let mut lifecycle = ChannelAdapter::events(qq.as_ref()).expect("QQ lifecycle events");
        let error = match tokio::time::timeout(Duration::from_secs(5), qq.connect_gateway()).await {
            Ok(Err(error)) => error,
            Ok(Ok(_)) => panic!("terminal close {code} unexpectedly connected"),
            Err(error) => panic!("terminal close {code} left connect pending: {error}"),
        };
        assert_eq!(error.kind, ChannelErrorKind::Authentication, "{reason}");
        let disconnected = tokio::time::timeout(Duration::from_secs(5), lifecycle.recv())
            .await
            .expect("terminal close did not publish a lifecycle event")
            .expect("QQ lifecycle stream closed");
        assert!(matches!(
            disconnected,
            ChannelEvent::Disconnected(ref error) if error.kind == ChannelErrorKind::Authentication
        ));
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        assert_eq!(fixture.websocket_request_count(), 1, "{reason} close code");
        fixture.shutdown().await;
    }
    Ok(())
}

/// READY 前 Invalid Session 后再发现 Gateway 仍返回 401 时，初始化必须收到原始认证错误。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_initial_invalid_session_then_gateway_second_401_is_authentication() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.control = Some(support::WsControl::InvalidSessionBeforeReady);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_REFRESHED_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue(Reply::http(StatusCode::UNAUTHORIZED, json!({"code": 401})));

    let qq = adapter(&fixture)?;
    let error = match tokio::time::timeout(Duration::from_secs(5), qq.connect_gateway()).await {
        Ok(Err(error)) => error,
        Ok(Ok(_)) => panic!("terminal Gateway discovery unexpectedly connected"),
        Err(error) => panic!("terminal Gateway discovery left connect pending: {error}"),
    };
    assert_eq!(error.kind, ChannelErrorKind::Authentication);
    assert!(fixture.ws_result(0).await.error.is_none());
    assert_eq!(fixture.token_requests().len(), 2);
    assert_eq!(fixture.websocket_request_count(), 1);
    fixture.shutdown().await;
    Ok(())
}

/// 首次额度耗尽必须在通用初始化超时前返回可重试等待，不能用错误单位缩短平台冷却。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_initial_gateway_quota_returns_platform_millisecond_delay() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    let url = fixture.websocket_url();
    fixture.enqueue_gateway_with_limit(url, 0, 86_400_000);
    let qq = adapter(&fixture)?;
    let started = std::time::Instant::now();
    let error = match qq.connect_gateway().await {
        Ok(_) => panic!("exhausted quota unexpectedly connected"),
        Err(error) => error,
    };
    assert_eq!(error.kind, ChannelErrorKind::RateLimited);
    assert_eq!(error.retry_after, Some(Duration::from_secs(86_400)));
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(
        fixture
            .requests()
            .iter()
            .all(|request| request.path != "/gateway"),
        "quota wait must not open a WebSocket"
    );
    fixture.shutdown().await;
    Ok(())
}

/// Resume 降级前必须重新发现额度；remaining=1 已被 Resume 消耗，不能再打开第三条连接。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_resume_fallback_rechecks_gateway_quota() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    let url = fixture.websocket_url();
    fixture.enqueue_gateway_with_limit(url.clone(), 1, 86_400_000);
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.ready["s"] = json!(7);
    first.control = Some(support::WsControl::CloseForResume);
    first.control_code = Some(4009);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue_gateway_with_limit(url.clone(), 1, 86_400_000);
    let mut stalled = support::WsScript::resume("FAKE_SESSION_NOT_REAL_0001", 7);
    stalled.control = Some(support::WsControl::CloseWithoutReady);
    stalled.control_code = Some(4009);
    fixture.enqueue(Reply::WebSocket(stalled));
    fixture.enqueue_gateway_with_limit(url, 0, 86_400_000);

    let qq = Arc::new(adapter(&fixture)?);
    let connection = qq.connect_gateway().await.context("initial connect")?;
    let _events = connection.events();
    let mut lifecycle = ChannelAdapter::events(qq.as_ref()).expect("QQ lifecycle events");
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match lifecycle.recv().await {
                Ok(ChannelEvent::Reconnecting(ref error))
                    if error.kind == ChannelErrorKind::RateLimited =>
                {
                    break;
                }
                Ok(_) => {}
                Err(error) => panic!("QQ lifecycle stream closed: {error}"),
            }
        }
    })
    .await
    .expect("Resume fallback did not report exhausted Gateway quota");
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(fixture.websocket_request_count(), 2);
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|request| request.path == "/gateway/bot")
            .count(),
        3,
        "Resume fallback must rediscover Gateway quota"
    );
    tokio::time::timeout(Duration::from_secs(2), connection.close())
        .await
        .context("close did not interrupt the platform quota wait")?;
    fixture.shutdown().await;
    Ok(())
}

/// 首次 op9 后保留初始化通知时，第二次发现额度耗尽也必须把平台等待交给 supervisor。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_quota_after_initial_invalid_session_returns_retry_after() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.control = Some(support::WsControl::InvalidSessionBeforeReady);
    fixture.enqueue(Reply::WebSocket(first));
    let url = fixture.websocket_url();
    fixture.enqueue_gateway_with_limit(url, 0, 86_400_000);

    let qq = adapter(&fixture)?;
    let error = match tokio::time::timeout(Duration::from_secs(15), qq.connect_gateway()).await {
        Ok(Err(error)) => error,
        Ok(Ok(_)) => panic!("quota exhaustion unexpectedly connected"),
        Err(error) => panic!("quota initialization stayed pending: {error}"),
    };
    assert_eq!(error.kind, ChannelErrorKind::RateLimited);
    assert_eq!(error.retry_after, Some(Duration::from_secs(86_400)));
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|request| request.path == "/gateway")
            .count(),
        1
    );
    fixture.shutdown().await;
    Ok(())
}

/// 生产 shutdown 必须等待已安装连接关闭，不能只 take 后依赖 Drop 异步 abort。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adapter_shutdown_waits_for_installed_websocket_to_close() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut script = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    script.hold_after_events = Duration::from_secs(30);
    fixture.enqueue(Reply::WebSocket(script));
    let qq = adapter(&fixture)?;
    qq.init().await.context("initialize QQ adapter")?;

    tokio::time::timeout(Duration::from_secs(2), qq.shutdown())
        .await
        .context("adapter shutdown did not settle")?
        .context("adapter shutdown failed")?;
    let result = fixture.ws_result(0).await;
    assert!(
        result.error.is_none(),
        "server did not observe an orderly client close: {:?}",
        result.error
    );
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_duplicate_events_are_deduplicated_before_inbound_delivery() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let event = status_event(
        "GROUP_AT_MESSAGE_CREATE",
        "FAKE_MESSAGE_ID_NOT_REAL",
        FAKE_GROUP_OPENID,
    );
    let mut script = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    script.ready["s"] = json!(10);
    script.events = vec![event.clone(), event];
    script.hold_after_events = Duration::from_millis(150);
    fixture.enqueue(Reply::WebSocket(script));
    let qq = Arc::new(adapter(&fixture)?);
    let connection = match qq.connect_gateway().await {
        Ok(connection) => connection,
        Err(error) => {
            let result = fixture.try_ws_result(0, Duration::ZERO).await;
            anyhow::bail!(
                "connect QQ gateway: {error:?}; requests={:?}; ws_result={result:?}",
                fixture.requests()
            )
        }
    };
    let mut events = connection.events();

    let event = next_inbound(&mut events).await;
    assert_eq!(event.event_type, "GROUP_AT_MESSAGE_CREATE");
    assert_eq!(event.message_id, "FAKE_MESSAGE_ID_NOT_REAL");
    assert_eq!(event.group_openid.as_deref(), Some(FAKE_GROUP_OPENID));
    assert!(event.user_openid.is_none());
    let script = fixture.ws_result(0).await;
    assert!(
        script.error.is_none(),
        "WS contract error: {:?}",
        script.error
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(250), events.recv())
            .await
            .is_err(),
        "duplicate event id must not be delivered twice"
    );
    connection.close().await;
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn ws_missing_heartbeat_ack_closes_and_reconnects() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.heartbeat_ack = support::HeartbeatAck::Missing;
    // 收到第一个心跳且不 ACK 后 fixture 立即结束脚本，让客户端自己的 ACK 超时触发重连。
    first.hold_after_events = Duration::from_secs(8);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue_gateway();
    let second = support::WsScript::resume("FAKE_SESSION_NOT_REAL_0001", 1);
    fixture.enqueue(Reply::WebSocket(second));

    let qq = Arc::new(adapter(&fixture)?);
    let connection = qq.connect_gateway().await.context("connect QQ gateway")?;
    let _events = connection.events();
    // 服务端关闭不代表 ACK 超时；至少再等一个心跳周期，重连应由客户端 ACK deadline 触发。
    let first = fixture.ws_result(0).await;
    assert!(
        first.error.is_none(),
        "first WS contract error: {:?}",
        first.error
    );
    let second = tokio::time::timeout(Duration::from_secs(25), fixture.ws_result(1))
        .await
        .expect("ACK timeout did not reconnect");
    assert!(
        second.error.is_none(),
        "Resume contract error: {:?}; frames={:?}",
        second.error,
        second.frames
    );
    assert_eq!(second.frames[0]["op"], 6);
    assert_eq!(
        second.frames[0]["d"]["session_id"],
        "FAKE_SESSION_NOT_REAL_0001"
    );
    assert_eq!(second.frames[0]["d"]["seq"], 1);
    assert!(first.frames.iter().any(|frame| frame["op"] == 1));
    connection.close().await;
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_reconnect_uses_resume_with_last_processed_sequence() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let event = status_event(
        "C2C_MESSAGE_CREATE",
        "FAKE_MESSAGE_ID_RESUME_NOT_REAL",
        FAKE_USER_OPENID,
    );
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.ready["s"] = json!(20);
    first.events = vec![event.clone()];
    first.control = Some(support::WsControl::CloseForResume);
    first.control_code = Some(4008);
    first.hold_after_events = Duration::from_millis(100);
    fixture.enqueue(Reply::WebSocket(first));
    // 第二次连接服务端断线，避免测试依赖固定重连时长；runner 的退避只决定何时到达。
    let mut second = support::WsScript::resume("FAKE_SESSION_NOT_REAL_0001", 21);
    second.control = Some(support::WsControl::Reconnect);
    second.hold_after_events = Duration::from_millis(100);
    fixture.enqueue_gateway();
    fixture.enqueue(Reply::WebSocket(second));
    // 第三次仍 Resume，并重放同一事件验证跨连接去重。
    let mut third = support::WsScript::resume("FAKE_SESSION_NOT_REAL_0001", 22);
    third.events = vec![event];
    third.hold_after_events = Duration::from_millis(500);
    fixture.enqueue_gateway();
    fixture.enqueue(Reply::WebSocket(third));

    let qq = Arc::new(adapter(&fixture)?);
    let connection = qq.connect_gateway().await.context("connect QQ gateway")?;
    let mut events = connection.events();
    let event = next_inbound(&mut events).await;
    assert_eq!(event.event_type, "C2C_MESSAGE_CREATE");
    assert_eq!(event.user_openid.as_deref(), Some(FAKE_USER_OPENID));

    let first = tokio::time::timeout(Duration::from_secs(10), fixture.ws_result(0))
        .await
        .expect("first WS script did not close");
    assert!(
        first.error.is_none(),
        "first WS contract error: {:?}",
        first.error
    );
    let second = tokio::time::timeout(Duration::from_secs(15), fixture.ws_result(1))
        .await
        .expect("runner did not reconnect for Resume");
    assert!(
        second.error.is_none(),
        "Resume contract error: {:?}; frames={:?}",
        second.error,
        second.frames
    );
    assert_eq!(second.frames[0]["op"], 6);
    assert_eq!(
        second.frames[0]["d"]["session_id"],
        "FAKE_SESSION_NOT_REAL_0001"
    );
    assert_eq!(second.frames[0]["d"]["seq"], 21);
    let third =
        match tokio::time::timeout(Duration::from_secs(15), fixture.wait_ws_handshake(2)).await {
            Ok(third) => third,
            Err(error) => {
                let result = fixture.try_ws_result(0, Duration::ZERO).await;
                panic!(
                    "third WS handshake did not arrive: {error}; requests={:?}; results={result:?}",
                    fixture.requests()
                )
            }
        };
    let third = third?;
    assert_eq!(third.frames[0]["op"], 6);
    assert_eq!(third.frames[0]["d"]["seq"], 22);
    assert!(
        tokio::time::timeout(Duration::from_millis(250), events.recv())
            .await
            .is_err(),
        "Resume replay of the same message id must not be delivered again"
    );
    connection.close().await;
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_invalid_session_clears_session_and_identifies_again() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut first = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    first.control = Some(support::WsControl::InvalidSession);
    first.hold_after_events = Duration::from_millis(100);
    fixture.enqueue(Reply::WebSocket(first));
    fixture.enqueue_gateway();
    let second = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    fixture.enqueue(Reply::WebSocket(second));
    fixture.enqueue_gateway();
    let third = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    fixture.enqueue(Reply::WebSocket(third));

    let qq = Arc::new(adapter(&fixture)?);
    let connection = qq.connect_gateway().await.context("connect QQ gateway")?;
    let _events = connection.events();
    let first = tokio::time::timeout(Duration::from_secs(10), fixture.ws_result(0))
        .await
        .expect("first WS script did not finish");
    assert!(
        first.error.is_none(),
        "Invalid Session contract error: {:?}",
        first.error
    );
    let second = tokio::time::timeout(Duration::from_secs(15), fixture.ws_result(1))
        .await
        .expect("runner did not Identify after Invalid Session");
    assert!(
        second.error.is_none(),
        "Identify contract error: {:?}",
        second.error
    );
    assert_eq!(
        second.frames[0]["op"], 2,
        "op9 must clear session and Identify"
    );
    connection.close().await;
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_consecutive_invalid_sessions_stop_reconnecting_without_spin() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    for index in 0..2 {
        if index > 0 {
            fixture.enqueue_gateway();
        }
        let mut script = support::WsScript::identify(FAKE_ACCESS_TOKEN);
        script.control = Some(support::WsControl::InvalidSession);
        script.hold_after_events = Duration::from_millis(100);
        fixture.enqueue(Reply::WebSocket(script));
    }
    let qq = Arc::new(adapter(&fixture)?);
    let connection = qq.connect_gateway().await.context("connect QQ gateway")?;
    let _events = connection.events();
    let first = fixture.ws_result(0).await;
    let second = fixture.ws_result(1).await;
    assert!(
        first.error.is_none(),
        "first WS contract error: {:?}",
        first.error
    );
    assert!(
        second.error.is_none(),
        "second WS contract error: {:?}",
        second.error
    );
    // 连续两次 op9 后必须停止，不能再出现第三条 Identify 连接。
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert!(
        fixture
            .try_ws_result(2, Duration::from_millis(500))
            .await
            .is_none()
    );
    let connections = fixture
        .requests()
        .into_iter()
        .filter(|request| request.path == "/gateway")
        .count();
    assert_eq!(
        connections, 2,
        "consecutive op9 must not start another socket"
    );
    connection.close().await;
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_invalid_session_before_ready_is_counted_and_stops() -> Result<()> {
    let fixture = Fixture::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    for index in 0..2 {
        if index > 0 {
            fixture.enqueue_gateway();
        }
        let mut script = support::WsScript::identify(FAKE_ACCESS_TOKEN);
        script.control = Some(support::WsControl::InvalidSessionBeforeReady);
        fixture.enqueue(Reply::WebSocket(script));
    }
    let qq = adapter(&fixture)?;
    let result = qq.connect_gateway().await;
    let error = match result {
        Ok(_) => panic!(
            "two handshake op9 frames must fail authentication; requests={:?}; results={:?}",
            fixture.requests(),
            fixture.try_ws_result(0, Duration::ZERO).await
        ),
        Err(error) => error,
    };
    if error.kind != ChannelErrorKind::Authentication {
        panic!(
            "expected Authentication, got {error:?}; requests={:?}; first={:?}; second={:?}",
            fixture.requests(),
            fixture.try_ws_result(0, Duration::ZERO).await,
            fixture.try_ws_result(1, Duration::ZERO).await
        );
    }
    assert_eq!(error.kind, ChannelErrorKind::Authentication);
    let first = fixture.ws_result(0).await;
    let second = fixture.ws_result(1).await;
    assert!(
        first.error.is_none(),
        "first handshake error: {:?}",
        first.error
    );
    assert!(
        second.error.is_none(),
        "second handshake error: {:?}",
        second.error
    );
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert!(
        fixture
            .try_ws_result(2, Duration::from_millis(500))
            .await
            .is_none(),
        "handshake op9 must not cause an unbounded Identify loop"
    );
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|request| request.path == "/gateway")
            .count(),
        2
    );
    fixture.shutdown().await;
    Ok(())
}

/// 取消悬挂的 WS HTTP 握手必须回收连接与 pre-READY runner，不能留下孤儿任务。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aborting_pending_ws_handshake_closes_connection_and_cancels_runner() -> Result<()> {
    let fixture = Fixture::start().await?;
    let handshake = support::HangingHandshakeServer::start().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway_url(handshake.gateway_url());
    let config = support::channel_config_for(fixture.api_base(), fixture.gateway_url());
    let qq = std::sync::Arc::new(support::adapter_with_config(&config)?);
    let connection = tokio::spawn(async move {
        let mut connect = Box::pin(qq.connect_gateway());
        std::future::poll_fn(|context| {
            use std::task::Poll;

            Poll::Ready(connect.as_mut().poll(context).is_pending())
        })
        .await;
        connect.await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if fixture.requests().len() >= 2 && handshake.requests().len() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .map_err(|error| {
        anyhow::anyhow!(
            "QQ handshake request did not reach the hanging fixture: {error}; requests={:?}; handshake_requests={:?}; handshake_error={:?}",
            fixture.requests(),
            handshake.requests(),
            handshake.error()
        )
    })?;
    handshake.wait_started().await;
    assert!(!connection.is_finished());

    connection.abort();
    let result = tokio::time::timeout(Duration::from_secs(1), connection)
        .await
        .context("aborting the pending handshake future did not settle promptly")?;
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("aborted connect task returned a connection"),
    };
    assert!(error.is_cancelled(), "connect join error: {error}");
    tokio::time::timeout(Duration::from_secs(1), handshake.wait_closed())
        .await
        .context("cancelling the handshake left the loopback connection open")?;

    let requests = fixture.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path == "/app/getAppAccessToken")
            .count(),
        1,
        "cancellation must not start a second discovery"
    );
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path == "/gateway/bot")
            .count(),
        1
    );
    assert_eq!(handshake.requests().len(), 1);
    assert_eq!(
        fixture.ws_task_count(),
        0,
        "cancellation must not leave a pre-READY WS runner task"
    );
    assert!(
        fixture
            .try_ws_result(0, Duration::from_millis(250))
            .await
            .is_none()
    );
    assert!(
        handshake.error().is_none(),
        "hanging fixture error: {:?}",
        handshake.error()
    );
    handshake.shutdown().await;
    fixture.shutdown().await;
    Ok(())
}

/// 为入站 `/status` 回复准备共享状态与 Online 路由；不启动 supervisor 或真实 daemon。
async fn inbound_state() -> Result<(
    support::Fixture,
    Arc<rust_im_gateway::qq::QqAdapter>,
    rust_im_gateway::state::AppState,
)> {
    use rust_im_gateway::{
        config::Config,
        crypto::Crypto,
        state::{ChannelHandle, ChannelState, RouteKey},
    };

    let fixture = support::Fixture::start().await?;
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    sqlx::migrate!().run(&pool).await?;
    let state =
        rust_im_gateway::state::AppState::new(Config::default(), pool, Crypto::from_key([7u8; 32]));
    let key = RouteKey::new("qq", "qq-contract-test");
    state.channels.write().await.insert(
        key,
        ChannelHandle {
            generation: 1,
            platform: "qq".to_owned(),
            account: "qq-contract-test".to_owned(),
            display_name: "QQ contract test".to_owned(),
            state: ChannelState::Online,
            tx: None,
            connected_at: 0,
            last_seen_at: 0,
            last_error: None,
            last_success_at: None,
        },
    );
    let qq = Arc::new(adapter(&fixture)?.with_state(state.clone()));
    Ok((fixture, qq, state))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_reply_uses_passive_message_id_and_fixed_sequence() -> Result<()> {
    let (fixture, qq, state) = inbound_state().await?;
    fixture.enqueue(Reply::json(json!({
        "code": 0,
        "access_token": FAKE_ACCESS_TOKEN,
        "expires_in": 7_199,
    })));
    fixture.enqueue_gateway();
    let mut script = support::WsScript::identify(FAKE_ACCESS_TOKEN);
    script.events = vec![status_event(
        "GROUP_AT_MESSAGE_CREATE",
        "FAKE_STATUS_MESSAGE_ID_NOT_REAL",
        FAKE_GROUP_OPENID,
    )];
    script.hold_after_events = Duration::from_millis(500);
    fixture.enqueue(Reply::WebSocket(script));
    fixture.enqueue(Reply::json(json!({"id": "FAKE_STATUS_REPLY_ID_NOT_REAL"})));
    let connection = match qq.connect_gateway().await {
        Ok(connection) => connection,
        Err(error) => {
            let result = fixture.try_ws_result(0, Duration::ZERO).await;
            anyhow::bail!(
                "connect QQ gateway: {error:?}; requests={:?}; ws_result={result:?}",
                fixture.requests()
            )
        }
    };
    let mut events = connection.events();
    let event = next_inbound(&mut events).await;
    assert_eq!(event.message_id, "FAKE_STATUS_MESSAGE_ID_NOT_REAL");
    assert!(event.timestamp_ms > 0);
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.message_requests().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("valid /status did not produce a passive reply")?;
    let request = &fixture.message_requests()[0];
    assert_eq!(
        request.path,
        format!("/v2/groups/{FAKE_GROUP_OPENID}/messages")
    );
    let body = request.json();
    assert_eq!(body["msg_type"], 0);
    assert_eq!(body["msg_id"], "FAKE_STATUS_MESSAGE_ID_NOT_REAL");
    assert_eq!(body["msg_seq"], 1);
    assert!(
        body["content"]
            .as_str()
            .is_some_and(|text| text.contains("rust-im-gateway v"))
    );
    for forbidden in [
        FAKE_APP_ID,
        FAKE_APP_SECRET,
        FAKE_ACCESS_TOKEN,
        FAKE_GROUP_OPENID,
    ] {
        assert!(
            !body["content"]
                .as_str()
                .unwrap_or_default()
                .contains(forbidden)
        );
    }
    let _ = connection.close().await;
    state.pool.close().await;
    fixture.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_reply_rejects_expired_future_and_missing_timestamps() -> Result<()> {
    for timestamp in [
        Some(time::OffsetDateTime::now_utc() - time::Duration::minutes(61)),
        Some(time::OffsetDateTime::now_utc() + time::Duration::minutes(2)),
        None,
    ] {
        let (fixture, qq, state) = inbound_state().await?;
        fixture.enqueue(Reply::json(json!({
            "code": 0,
            "access_token": FAKE_ACCESS_TOKEN,
            "expires_in": 7_199,
        })));
        fixture.enqueue_gateway();
        let mut script = support::WsScript::identify(FAKE_ACCESS_TOKEN);
        let mut event = status_event(
            "C2C_MESSAGE_CREATE",
            "FAKE_INVALID_TIME_MESSAGE_ID_NOT_REAL",
            FAKE_USER_OPENID,
        );
        if let Some(timestamp) = timestamp {
            event["d"]["timestamp"] = json!(
                timestamp
                    .format(&time::format_description::well_known::Rfc3339)
                    .expect("format test timestamp")
            );
        } else {
            event["d"]
                .as_object_mut()
                .expect("event object")
                .remove("timestamp");
        }
        script.events = vec![event];
        script.hold_after_events = Duration::from_millis(200);
        fixture.enqueue(Reply::WebSocket(script));
        let connection = qq.connect_gateway().await.context("connect QQ gateway")?;
        let _events = connection.events();
        let result = fixture.ws_result(0).await;
        assert!(
            result.error.is_none(),
            "WS contract error: {:?}",
            result.error
        );
        let _ = connection.close().await;
        assert!(
            fixture.message_requests().is_empty(),
            "invalid timestamp must never produce a passive reply"
        );
        state.pool.close().await;
        fixture.shutdown().await;
    }
    Ok(())
}
