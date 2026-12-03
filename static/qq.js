// 服务端独立轮询并自动保存；只读请求只更新扫码区域，只有显式重试成功才重载页面。
(() => {
  const form = document.querySelector("form[data-qq-poll]");
  if (!form) return;
  const status = document.querySelector("#qq-poll-status");
  const detail = document.querySelector("#qq-poll-detail");
  const qrContainer = document.querySelector("#qq-poll-qr");
  const successBox = document.querySelector("#qq-poll-success");
  const revisionChangeBox = document.querySelector("#qq-poll-revision-change");
  const errorBox = document.querySelector("#qq-poll-error");
  const errorMessage = document.querySelector("#qq-poll-error-message");
  const networkBox = document.querySelector("#qq-poll-network-error");
  const networkMessage = document.querySelector("#qq-poll-network-message");
  const serverErrorBox = document.querySelector("#qq-poll-server-error");
  const serverErrorMessage = document.querySelector("#qq-poll-server-error-message");
  const recreate = document.querySelector("#qq-poll-recreate");
  const serverRetry = document.querySelector("#qq-poll-retry");
  const retryableRetry = document.querySelector("#qq-poll-retryable");
  const retryInput = form.querySelector('input[name="retry"]');
  const revisionInput = form.querySelector('input[name="expected_revision"]');
  const terminalStatuses = new Set(["Expired", "Failed"]);
  let running = false;
  let timer = null;
  let pageActive = true;
  let httpFailure = false;
  let retryGateOpen = true;
  const stop = () => {
    if (timer !== null) window.clearInterval(timer);
    timer = null;
  };
  const retryControls = [serverRetry, retryableRetry].filter(Boolean);
  const retryButtons = new Set(
    retryControls.filter((control) => control.tagName === "BUTTON"),
  );
  const setRetryAvailable = (available) => {
    for (const control of retryControls) {
      control.hidden = !available;
      if (retryButtons.has(control)) control.disabled = !available;
    }
  };
  const setServerRetryAvailable = (available) => {
    if (!serverRetry) return;
    serverRetry.hidden = !available;
    serverRetry.disabled = !available;
  };
  const canRetry = () => retryGateOpen;
  const setFormDisabled = (disabled) => {
    for (const control of form.querySelectorAll("input, button, select, textarea")) {
      control.disabled = disabled;
    }
  };
  const setRetryRequested = (requested) => {
    if (retryInput) retryInput.value = requested ? "1" : "0";
  };
  const clearNetworkError = () => {
    if (networkMessage) networkMessage.textContent = "";
    if (networkBox) networkBox.hidden = true;
  };
  const showNetworkError = () => {
    if (networkMessage) {
      networkMessage.textContent = "网络异常，扫码状态未更新。请检查网络后重试；页面会继续自动检查。";
    }
    if (networkBox) networkBox.hidden = false;
  };
  const setText = (element, text) => {
    if (element) element.textContent = text;
  };
  const qrDataUrlPrefix = "data:image/svg+xml;base64,";
  const base64Pattern = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;
  const isQrDataUrl = (value) => {
    if (!value.startsWith(qrDataUrlPrefix)) return false;
    const encoded = value.slice(qrDataUrlPrefix.length);
    return encoded.length > 0 && base64Pattern.test(encoded);
  };
  const setQrSource = (source) => {
    if (!qrContainer) return;
    if (source) {
      qrContainer.src = source;
    } else {
      qrContainer.removeAttribute("src");
    }
    qrContainer.hidden = source.length === 0;
  };
  const describeQr = (qr) => {
    const remaining = qr.expires_in_secs;
    const suffix = ` · 剩余 ${remaining} 秒`;
    if (qr.status === "Waiting") {
      return `等待扫码${suffix}。服务端会自动轮询并在手机确认后验证保存。`;
    }
    if (qr.status === "Complete") {
      if (qr.saving) return `手机确认已完成${suffix}；服务端正在验证并保存凭据，请稍候。`;
      if (qr.error !== null) return `扫码已确认${suffix}；服务端保存失败，请按上方安全详情显式重试、重新生成二维码或手动配置。`;
      return `手机确认已完成${suffix}；服务端将自动验证并保存凭据。`;
    }
    if (terminalStatuses.has(qr.status)) {
      return `状态：${qr.status}。任务已结束，请显式重新生成二维码或手动配置。`;
    }
    throw new Error("invalid scan status");
  };
  const parseQr = (value) => {
    if (!value || typeof value !== "object" || Array.isArray(value)) {
      throw new Error("missing scan state");
    }
    const { status: qrStatus, qr_data_url: qrDataUrl, expires_in_secs: expires, saving } = value;
    if (
      !["Waiting", "Complete", "Expired", "Failed"].includes(qrStatus) ||
      typeof qrDataUrl !== "string" ||
      typeof expires !== "number" ||
      !Number.isSafeInteger(expires) ||
      expires < 0 ||
      typeof saving !== "boolean" ||
      (value.error !== null && typeof value.error !== "string") ||
      typeof value.error_retryable !== "boolean" ||
      (qrStatus !== "Complete" && value.error !== null) ||
      (qrStatus !== "Complete" && value.error_retryable) ||
      (qrStatus !== "Complete" && saving)
    ) {
      throw new Error("invalid scan state");
    }
    if (qrDataUrl.length > 0 && !isQrDataUrl(qrDataUrl)) {
      throw new Error("invalid QR image");
    }
    return {
      status: qrStatus,
      qr_data_url: qrDataUrl,
      expires_in_secs: expires,
      saving,
      error: value.error,
      error_retryable: value.error_retryable,
    };
  };
  const renderQr = (qr) => {
    const serverError = qr.status === "Complete" && qr.error !== null;
    const retryableServerError = serverError && qr.error_retryable && !qr.saving;
    const canRecreate = terminalStatuses.has(qr.status) || (serverError && !qr.saving);
    return {
      serverError,
      retryableServerError,
      render() {
        setText(status, describeQr(qr));
        setText(detail, `状态：${qr.status}`);
        if (detail) detail.hidden = false;
        setQrSource(qr.qr_data_url);
        setText(serverErrorMessage, serverError ? qr.error : "");
        if (serverErrorBox) serverErrorBox.hidden = !serverError;
        if (recreate) recreate.hidden = !canRecreate;
      },
    };
  };
  const showStateError = (message) => {
    httpFailure = true;
    retryGateOpen = false;
    setRetryAvailable(false);
    setText(errorMessage, message);
    if (errorBox) errorBox.hidden = false;
    setFormDisabled(true);
    stop();
  };
  const showRevisionChange = (revision) => {
    const expected = Number(revisionInput?.value);
    setText(status, "服务端配置版本已更新，扫码任务已失效。请刷新页面查看最新状态。");
    setText(detail, `状态：配置版本 ${Number.isSafeInteger(expected) ? expected : "未知"} → ${revision}`);
    if (detail) detail.hidden = false;
    setQrSource("");
    setText(serverErrorMessage, "");
    if (serverErrorBox) serverErrorBox.hidden = true;
    setServerRetryAvailable(false);
    if (recreate) recreate.hidden = true;
    if (successBox) successBox.hidden = true;
    clearNetworkError();
    retryGateOpen = false;
    httpFailure = true;
    setRetryAvailable(false);
    if (errorBox) errorBox.hidden = true;
    if (revisionChangeBox) revisionChangeBox.hidden = false;
    setFormDisabled(true);
    stop();
  };
  const applyPollPayload = (payload) => {
    if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
      throw new Error("missing poll response");
    }
    if (typeof payload.revision !== "number" || !Number.isSafeInteger(payload.revision) || payload.revision < 0) {
      throw new Error("invalid poll revision");
    }
    if (!Object.hasOwn(payload, "qr")) throw new Error("missing scan state");
    const expectedRevision = Number(revisionInput?.value);
    if (!Number.isSafeInteger(expectedRevision)) throw new Error("missing expected revision");
    if (payload.revision !== expectedRevision) {
      showRevisionChange(payload.revision);
      return;
    }
    if (payload.qr === null) {
      setText(status, "扫码任务已结束；服务端可能已自动保存绑定，请刷新页面查看最新状态。");
      setText(detail, "状态：无进行中的任务");
      if (detail) detail.hidden = false;
      setQrSource("");
      setText(serverErrorMessage, "");
      if (serverErrorBox) serverErrorBox.hidden = true;
      setServerRetryAvailable(false);
      if (recreate) recreate.hidden = true;
    if (successBox) successBox.hidden = false;
    if (revisionChangeBox) revisionChangeBox.hidden = true;
    clearNetworkError();
    httpFailure = true;
    } else {
      const state = renderQr(parseQr(payload.qr));
      state.render();
      if (successBox) successBox.hidden = true;
      if (revisionChangeBox) revisionChangeBox.hidden = true;
      clearNetworkError();
      retryGateOpen = true;
      httpFailure = false;
      setRetryAvailable(false);
      setServerRetryAvailable(state.retryableServerError);
      if (errorBox) errorBox.hidden = true;
      setFormDisabled(false);
      return;
    }
    retryGateOpen = false;
    setRetryAvailable(false);
    if (errorBox) errorBox.hidden = true;
    setFormDisabled(true);
    stop();
  };
  const enableRetry = () => {
    httpFailure = false;
    if (errorBox) errorBox.hidden = true;
    setFormDisabled(false);
  };
  const refresh = async (manualRetry = false) => {
    if (running || !form.isConnected || !canRetry()) return;
    running = true;
    const requestedManualRetry = manualRetry;
    try {
      // 网络重试的下一周期必须回到只读轮询，不能携带前一次的重试标记。
      setRetryRequested(requestedManualRetry);
      const response = await fetch(form.action, {
        method: "POST",
        headers: { Accept: "application/json" },
        body: new URLSearchParams(new FormData(form)),
        credentials: "same-origin",
        redirect: "follow",
      });
      if (!response.ok) {
        const contentType = response.headers.get("content-type") || "";
        let detail = "";
        let retryable = false;
        if (contentType.toLowerCase().includes("application/json")) {
          try {
            const payload = await response.json();
            if (payload && typeof payload === "object") {
              if (typeof payload.detail === "string") detail = payload.detail;
              retryable = payload.retryable === true;
            }
          } catch {
            // 非 JSON 错误不展示原始响应，避免泄露页面内容。
          }
        }
        // 缺失或非法 retryable 一律按不可重试处理，避免残留入口绕过门禁。
        retryGateOpen = retryable;
        httpFailure = true;
        setText(errorMessage, `扫码状态检查失败（HTTP ${response.status}）。${detail || "请重新加载页面查看状态，或使用手动配置。"}`);
        if (errorBox) errorBox.hidden = false;
        setRetryAvailable(retryable);
        setFormDisabled(true);
        stop();
        return;
      }
      const contentType = (response.headers.get("content-type") || "").toLowerCase();
      if (requestedManualRetry && contentType.includes("text/html")) {
        // 旧后端在显式提交成功时返回完整页面；仅此路径允许整页重载。
        stop();
        if (pageActive) window.location.reload();
        return;
      }
      if (!pageActive) return;
      if (!contentType.includes("application/json")) {
        showStateError("扫码状态响应格式无效。请重新加载页面查看状态，或使用手动配置。");
        return;
      }
      try {
        applyPollPayload(await response.json());
      } catch {
        // 不展示解析异常或响应正文，避免泄露内容并破坏手动配置。
        showStateError("扫码状态响应无效。请重新加载页面查看状态，或使用手动配置。");
      }
    } catch {
      if (requestedManualRetry) {
        // HTTP 失败会停止计时器；手动重试遇到网络异常时必须恢复下一周期。
        showNetworkError();
        // 下一周期仍是只读 POST，需要保留 CSRF 等隐藏字段可序列化。
        setFormDisabled(false);
        httpFailure = false;
        if (pageActive) start();
      }
      else if (!httpFailure) {
        // 网络异常与服务端错误分区展示，不触碰手动配置；下一周期继续。
        showNetworkError();
        if (serverRetry) serverRetry.disabled = false;
      }
    } finally {
      setRetryRequested(false);
      running = false;
    }
  };
  const start = () => {
    if (!pageActive || timer !== null || !canRetry()) return;
    // 间隔回调不接收浏览器传入的参数，避免被误当成手动重试。
    timer = window.setInterval(() => refresh(false), 2000);
  };
  const restart = () => {
    // bfcache 恢复不能重新触发已停止的 HTTP 失败轮询。
    if (!httpFailure) start();
  };
  window.addEventListener("pagehide", () => {
    pageActive = false;
    stop();
  });
  window.addEventListener("pageshow", (event) => {
    if (event.persisted) {
      pageActive = true;
      restart();
    }
  });
  if (retryableRetry) {
    retryableRetry.addEventListener("click", () => {
      if (!canRetry()) return;
      enableRetry();
      clearNetworkError();
      setRetryAvailable(true);
      refresh(true);
    });
  }
  if (serverRetry) {
    serverRetry.addEventListener("click", () => {
      if (!canRetry()) return;
      enableRetry();
      clearNetworkError();
      setRetryAvailable(true);
      refresh(true);
    });
  }
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    if (!canRetry()) return;
    enableRetry();
    clearNetworkError();
    refresh(false);
  });
  if (form.isConnected) {
    start();
  } else {
    enableRetry();
  }
})();
