import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const source = readFileSync(new URL("../../static/qq.js", import.meta.url), "utf8");

class MockEventTarget {
  #listeners = new Map();

  addEventListener(type, listener, options = {}) {
    const listeners = this.#listeners.get(type) ?? [];
    listeners.push({ listener, once: options.once === true });
    this.#listeners.set(type, listeners);
  }

  removeEventListener(type, listener) {
    const listeners = this.#listeners.get(type) ?? [];
    this.#listeners.set(
      type,
      listeners.filter((entry) => entry.listener !== listener),
    );
  }

  focus() {
    if (this.ownerDocument) this.ownerDocument.activeElement = this;
    this.focused = true;
  }

  async dispatch(type, properties = {}) {
    const event = {
      type,
      target: this,
      currentTarget: this,
      defaultPrevented: false,
      preventDefault() {
        this.defaultPrevented = true;
      },
      ...properties,
    };
    const propertyListener = this[`on${type}`];
    if (typeof propertyListener === "function") {
      await propertyListener.call(this, event);
    }
    const listeners = this.#listeners.get(type) ?? [];
    this.#listeners.set(
      type,
      listeners.filter((entry) => !entry.once),
    );
    for (const { listener } of listeners) {
      await listener.call(this, event);
    }
    return event;
  }

  appendChild(node) {
    node.parentNode = this;
    return node;
  }

  replaceChildren(...nodes) {
    for (const node of this.children) {
      node.parentNode = null;
    }
    this.children = [];
    for (const node of nodes) {
      this.appendChild(node);
    }
  }

}

const escapeHtml = (value) =>
  String(value).replace(
    /[&<>"']/g,
    (character) =>
      ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;",
      })[character],
  );

class MockElement extends MockEventTarget {
  constructor(tagName, properties = {}) {
    super();
    this.tagName = tagName.toUpperCase();
    this.id = properties.id ?? "";
    this.name = properties.name ?? "";
    this.value = properties.value ?? "";
    this.type = properties.type ?? "";
    this.checked = properties.checked ?? false;
    this.selectionStart = properties.selectionStart ?? null;
    this.selectionEnd = properties.selectionEnd ?? null;
    this.focused = properties.focused ?? false;
    this.disabled = false;
    this.isConnected = true;
    this.children = [];
    this.style = {};
    this.attributes = new Map();
    this.hidden = properties.hidden ?? false;
  }

  get src() {
    return this.attributes.get("src") ?? "";
  }

  set src(value) {
    this.attributes.set("src", String(value));
  }

  get textContent() {
    if (this.children.length === 0) return this.#textContent;
    return this.children.map((node) => node.textContent).join("");
  }

  set textContent(value) {
    this.#textContent = String(value);
    this.children = [];
  }

  #textContent = "";

  get innerHTML() {
    return escapeHtml(this.textContent);
  }

  set innerHTML(value) {
    const html = String(value);
    this.#textContent = html
      .replace(/<[^>]*>/g, "")
      .replace(/&lt;/g, "<")
      .replace(/&gt;/g, ">")
      .replace(/&quot;/g, '"')
      .replace(/&#39;/g, "'")
      .replace(/&amp;/g, "&");
  }

  querySelector(selector) {
    const match = selector.match(/^input\[name="([^"]+)"\]$/);
    if (!match) return null;
    return (
      this.controls?.find(
        (control) =>
          control.tagName === "INPUT" && control.name === match[1],
      ) ?? null
    );
  }

  querySelectorAll(selector) {
    if (this.tagName === "FORM" && this.controls) return this.controls;
    return [];
  }

  removeAttribute(name) {
    this.attributes.delete(name);
  }

  hasAttribute(name) {
    return this.attributes.has(name);
  }

  get hidden() {
    return this.attributes.has("hidden");
  }

  set hidden(value) {
    if (value) {
      this.attributes.set("hidden", "");
    } else {
      this.attributes.delete("hidden");
    }
  }

  async click() {
    if (this.disabled) return;
    this.clicked = true;
    const event = await this.dispatch("click");
    this.clicked = false;
    if (
      !event.defaultPrevented &&
      this.type === "submit" &&
      this.form
    ) {
      await this.form.dispatch("submit");
    }
    return event;
  }
}

class MockFormData {
  constructor(form) {
    this.fields = form.controls
      .filter(
        (control) =>
          control.name &&
          !control.disabled &&
          (control.type !== "submit" || control.clicked),
      )
      .map((control) => [control.name, control.value]);
  }

  entries() {
    return this.fields[Symbol.iterator]();
  }

  toString() {
    return new URLSearchParams(this.fields).toString();
  }
}

class MockURLSearchParams extends URLSearchParams {
  constructor(formData) {
    super();
    for (const [name, value] of formData.entries()) {
      this.append(name, value);
    }
  }
}

const jsonResponse = (status, detail = "", retryable = false) => ({
  ok: status >= 200 && status < 300,
  status,
  statusText: status === 503 ? "Service Unavailable" : "",
  headers: new Map([["content-type", "application/json; charset=utf-8"]]),
  renderedText: "",
  async json() {
    return { error: "scan_submission_failed", detail, retryable };
  },
  async text() {
    return this.renderedText || JSON.stringify({ detail });
  },
});

const qrSnapshot = (overrides = {}) => ({
  status: "Waiting",
  qr_data_url: `data:image/svg+xml;base64,${Buffer.from('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 2 2"><path d="M0 0h2v2H0z"/></svg>').toString("base64")}`,
  expires_in_secs: 480,
  error: null,
  error_retryable: false,
  saving: false,
  ...overrides,
});

const pollResponse = (qr = qrSnapshot(), revision = 7) => ({
  ok: true,
  status: 200,
  headers: new Map([["content-type", "application/json; charset=utf-8"]]),
  renderedText: "",
  async json() {
    return { revision, qr };
  },
  async text() {
    return JSON.stringify({ revision, qr });
  },
});

const malformedJsonResponse = (status) => ({
  ...jsonResponse(status),
  async json() {
    throw new SyntaxError("invalid json");
  },
});

const malformedPollResponse = (renderedText = "invalid json: internal/path/secret") => ({
  ...pollResponse(),
  renderedText,
  async json() {
    throw new SyntaxError(renderedText);
  },
  async text() {
    return renderedText;
  },
});

const invalidPollResponse = (payload) => ({
  ...pollResponse(),
  async json() {
    return payload;
  },
});

const renderedHttpResponse = (status, text) => ({
  ok: status >= 200 && status < 300,
  status,
  headers: new Map([["content-type", "text/html"]]),
  renderedText: text,
});

const deferred = () => {
  let resolve;
  let reject;
  const promise = new Promise((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
};

const flush = () => new Promise((resolve) => setImmediate(resolve));

function createHarness({
  hidden = false,
  retryable = false,
  responses = [],
  retryError = null,
  connected = true,
} = {}) {
  const csrf = new MockElement("input", {
    name: "csrf",
    value: "test-csrf",
    type: "hidden",
  });
  const actionCsrf = new MockElement("input", {
    name: "action_csrf",
    value: "test-action-csrf",
    type: "hidden",
  });
  const submitCsrf = new MockElement("input", {
    name: "submit_csrf",
    value: "test-submit-csrf",
    type: "hidden",
  });
  const revision = new MockElement("input", {
    name: "expected_revision",
    value: "7",
    type: "hidden",
  });
  const retry = new MockElement("input", {
    name: "retry",
    value: "0",
    type: "hidden",
  });
  const submit = new MockElement("button", { type: "submit" });
  submit.value = "poll";
  const form = new MockElement("form");
  form.action = "/ui/qq/qr/poll";
  form.method = "post";
  form.controls = [csrf, actionCsrf, submitCsrf, revision, retry, submit];
  form.elements = form.controls;
  form.querySelectorAll = () => form.controls;
  form.isConnected = connected;
  for (const control of form.controls) control.form = form;

  const error = new MockElement("div", { id: "qq-poll-error", hidden: true });
  const errorMessage = new MockElement("p", { id: "qq-poll-error-message" });
  const retryableReload = new MockElement("button", {
    id: "qq-poll-retryable",
    type: "button",
  });
  retryableReload.value = "retry";
  retryableReload.hidden = !retryable;
  retryableReload.disabled = !retryable;
  const serverRetry = new MockElement("button", {
    id: "qq-poll-retry",
    type: "button",
  });
  serverRetry.value = "retry";
  serverRetry.hidden = retryError === null;
  serverRetry.disabled = retryError === null;
  const status = new MockElement("p", { id: "qq-poll-status" });
  status.textContent = retryError ?? "等待扫码";
  const detail = new MockElement("p", { id: "qq-poll-detail", hidden: true });
  const qr = new MockElement("img", { id: "qq-poll-qr", hidden: true });
  const network = new MockElement("div", { id: "qq-poll-network-error", hidden: true });
  const networkMessage = new MockElement("p", { id: "qq-poll-network-message" });
  const serverError = new MockElement("div", { id: "qq-poll-server-error", hidden: true });
  const serverErrorMessage = new MockElement("p", { id: "qq-poll-server-error-message" });
  const recreate = new MockElement("form", { id: "qq-poll-recreate", hidden: true });
  const success = new MockElement("div", { id: "qq-poll-success", hidden: true });
  const revisionChange = new MockElement("div", { id: "qq-poll-revision-change", hidden: true });

  const scanState = new MockElement("div", { id: "qq-scan-state" });
  const manualForm = new MockElement("form");
  const appId = new MockElement("input", {
    name: "app_id",
    value: "draft-app-id",
    selectionStart: 3,
    selectionEnd: 7,
  });
  const appSecret = new MockElement("input", {
    name: "app_secret",
    type: "password",
    value: "draft-secret",
  });
  const confirmReplace = new MockElement("input", {
    name: "confirm_replace",
    type: "checkbox",
    value: "1",
    checked: true,
  });
  manualForm.controls = [appId, appSecret, confirmReplace];
  manualForm.querySelectorAll = () => manualForm.controls;
  for (const control of manualForm.controls) control.form = manualForm;
  manualForm.isConnected = connected;
  const elements = new Map([
    ["form[data-qq-poll]", form],
    ["#qq-scan-state", scanState],
    ["#qq-poll-error", error],
    ["#qq-poll-error-message", errorMessage],
    ["#qq-poll-retryable", retryableReload],
    ["#qq-poll-retry", serverRetry],
    ["#qq-poll-status", status],
    ["#qq-poll-detail", detail],
    ["#qq-poll-qr", qr],
    ["#qq-poll-network-error", network],
    ["#qq-poll-network-message", networkMessage],
    ["#qq-poll-server-error", serverError],
    ["#qq-poll-server-error-message", serverErrorMessage],
    ["#qq-poll-recreate", recreate],
    ["#qq-poll-success", success],
    ["#qq-poll-revision-change", revisionChange],
    ["form[data-qq-manual-config]", manualForm],
  ]);
  const document = {
    hidden,
    activeElement: appId,
    createTextNode(text) {
      return { nodeType: 3, textContent: String(text) };
    },
    querySelector(selector) {
      const element = elements.get(selector) ?? null;
      return element?.isConnected ? element : null;
    },
    getElementById(id) {
      const element = elements.get(`#${id}`) ?? null;
      return element?.isConnected ? element : null;
    },
  };

  const window = new MockEventTarget();
  const intervals = new Map();
  const clearedIntervals = [];
  const reloadCalls = [];
  const fetchCalls = [];
  let nextIntervalId = 0;

  window.location = {
    reload() {
      reloadCalls.push(true);
    },
  };
  window.setInterval = (callback, delay) => {
    const id = ++nextIntervalId;
    intervals.set(id, { id, callback, delay, active: true });
    return id;
  };
  window.clearInterval = (id) => {
    clearedIntervals.push(id);
    const interval = intervals.get(id);
    if (interval) interval.active = false;
  };

  const fetch = (input, options) => {
    fetchCalls.push({ input, options });
    options.body.constructor = MockFormData;
    const response =
      responses.length > 1
        ? responses.shift()
        : (responses[0] ?? pollResponse());
    return Promise.resolve(typeof response === "function" ? response() : response);
  };

  error.ownerDocument = document;
  errorMessage.ownerDocument = document;
  form.ownerDocument = document;
  appId.ownerDocument = document;
  appId.focus();
  vm.runInNewContext(
    source,
    {
      document,
      window,
      FormData: MockFormData,
      URLSearchParams: MockURLSearchParams,
      fetch,
    },
    { filename: "static/qq.js" },
  );

  const activeInterval = () =>
    [...intervals.values()].find((interval) => interval.active);

  return {
    document,
    window,
    form,
    formControls: form.controls,
    error,
    errorMessage,
    submit,
    retry,
    retryableReload,
    serverRetry,
    status,
    detail,
    qr,
    network,
    networkMessage,
  serverError,
    serverErrorMessage,
    recreate,
    success,
    revisionChange,
    manualForm,
    manualControls: manualForm.controls,
    appId,
    appSecret,
    confirmReplace,
    reloadCalls,
    fetchCalls,
    intervals,
    clearedIntervals,
    activeInterval,
    async tick() {
      const interval = activeInterval();
      if (interval) await interval.callback();
    },
    requestFields(index = -1) {
      const request = this.fetchCalls.at(index);
      return Object.fromEntries(request.options.body.entries());
    },
    manualSnapshot() {
      return this.manualControls.map((control) => ({
        name: control.name,
        value: control.value,
        checked: control.checked,
        disabled: control.disabled,
        focused: control.focused,
        selectionStart: control.selectionStart,
        selectionEnd: control.selectionEnd,
      }));
    },
    assertManualConfigPreserved(before) {
      assert.deepEqual(this.manualSnapshot(), before);
      assert.equal(this.document.activeElement, this.appId);
      assert.equal(this.appId.focused, true);
      assert.equal(this.appId.selectionStart, 3);
      assert.equal(this.appId.selectionEnd, 7);
      assert.equal(this.appSecret.value, "draft-secret");
      assert.equal(this.confirmReplace.checked, true);
    },
  };
}

test("connected poll form keeps read-only polling while the document is hidden", async () => {
  const harness = createHarness({ hidden: true });

  assert.equal(harness.form.isConnected, true);
  assert.equal(harness.activeInterval()?.delay, 2000);
  await harness.tick();

  assert.equal(harness.fetchCalls.length, 1);
  const request = harness.fetchCalls[0];
  assert.equal(request.input, harness.form.action);
  assert.equal(request.options.method, "POST");
  assert.equal(request.options.credentials, "same-origin");
  assert.equal(request.options.redirect, "follow");
  assert.equal(request.options.headers.Accept, "application/json");
  assert.deepEqual(
    [...request.options.body].map(([name, value]) => [name, value]),
    [
      ["csrf", "test-csrf"],
      ["action_csrf", "test-action-csrf"],
      ["submit_csrf", "test-submit-csrf"],
      ["expected_revision", "7"],
      ["retry", "0"],
    ],
  );
  assert.equal(harness.retry.value, "0");
  assert.match(harness.status.textContent, /等待扫码 · 剩余 480 秒/);
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.activeInterval());
});

test("retryable server error offers explicit retry and only an HTML retry response reloads", async () => {
  const detail = "QQ 验证暂时失败，请稍后重试。";
  const harness = createHarness({
    retryable: true,
    retryError: detail,
    responses: [
      jsonResponse(503, detail, true),
      renderedHttpResponse(200, "<html>saved</html>"),
    ],
  });

  await harness.tick();

  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.requestFields().retry, "0");
  assert.equal(harness.retry.value, "0");
  assert.equal(harness.activeInterval(), undefined);
  assert.equal(harness.status.textContent, detail);
  assert.equal(harness.error.hidden, false);
  assert.match(harness.errorMessage.textContent, /503/);
  assert.equal(harness.serverRetry.hidden, false);
  assert.equal(harness.retryableReload.hidden, false);
  assert.equal(harness.reloadCalls.length, 0);

  const retry = harness.serverRetry.click();

  assert.equal(harness.fetchCalls.length, 2);
  assert.deepEqual(harness.requestFields(), {
    csrf: "test-csrf",
    action_csrf: "test-action-csrf",
    submit_csrf: "test-submit-csrf",
    expected_revision: "7",
    retry: "1",
  });
  assert.equal(harness.retry.value, "1");
  await retry;
  await flush();

  assert.equal(harness.reloadCalls.length, 1);
  assert.equal(harness.retry.value, "0");
});

test("HTTP failure stops polling, shows a safe error, and offers an immediate retry", async () => {
  const retryResponse = deferred();
  const detail = '验证失败：<img src=x onerror="alert(1)">，请稍后重试。';
  const harness = createHarness({
    retryable: true,
    responses: [
      jsonResponse(503, detail, true),
      () => retryResponse.promise,
    ],
  });

  await harness.tick();

  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.requestFields().retry, "0");
  assert.equal(harness.activeInterval(), undefined);
  assert.deepEqual(harness.clearedIntervals, [1]);
  assert.equal(harness.error.hidden, false);
  assert.match(harness.errorMessage.textContent, /503/);
  assert.match(harness.errorMessage.textContent, /验证失败/);
  assert.doesNotMatch(harness.errorMessage.innerHTML, /<(img|script)\b/i);
  assert.ok(harness.formControls.every((control) => control.disabled));
  assert.equal(harness.retryableReload.disabled, false);
  assert.equal(harness.formControls.some((control) => control.type === "button"), false);
  assert.equal(harness.reloadCalls.length, 0);

  const retry = harness.retryableReload.click();

  assert.equal(harness.fetchCalls.length, 2);
  assert.equal(harness.requestFields().retry, "1");
  assert.equal(harness.retry.value, "1");
  assert.equal(harness.error.hidden, true);
  assert.ok(harness.formControls.every((control) => !control.disabled));
  retryResponse.resolve(renderedHttpResponse(200, "<html>saved</html>"));
  await retry;
  await flush();

  assert.equal(harness.reloadCalls.length, 1);
  assert.equal(harness.error.hidden, true);
});

test("non-retryable HTTP failure disables explicit retry controls", async () => {
  const harness = createHarness({
    responses: [jsonResponse(403, "管理员会话已失效；请重新登录。", false)],
  });

  await harness.tick();

  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.activeInterval(), undefined);
  assert.equal(harness.error.hidden, false);
  assert.match(harness.errorMessage.textContent, /403/);
  assert.match(harness.errorMessage.textContent, /会话已失效/);
  assert.ok(harness.formControls.every((control) => control.disabled));
  assert.equal(harness.formControls.some((control) => control.type === "button"), false);
  assert.equal(harness.serverRetry.hidden, true);
});

const nonRetryableResponses = [
  ["false", jsonResponse(403, "管理员会话已失效；请重新登录。", false)],
  [
    "missing",
    {
      ...jsonResponse(403, "会话无效。"),
      async json() {
        return { detail: "会话无效。" };
      },
    },
  ],
  ["string", jsonResponse(400, "会话无效。", "true")],
  ["null", jsonResponse(400, "会话无效。", null)],
  ["number", jsonResponse(400, "会话无效。", 1)],
  ["malformed", malformedJsonResponse(400)],
];

for (const [name, response] of nonRetryableResponses) {
  test(`a non-retryable ${name} JSON response hides existing retry controls and gates submission`, async () => {
    const harness = createHarness({
      retryable: true,
      retryError: "QQ 验证暂时失败，请稍后重试。",
      responses: [response],
    });

    assert.equal(harness.serverRetry.hidden, false);
    assert.equal(harness.retryableReload.hidden, false);
    const staleInterval = harness.activeInterval();

    await harness.tick();

    assert.equal(harness.activeInterval(), undefined);
    assert.equal(harness.error.hidden, false);
    assert.equal(harness.serverRetry.hidden, true);
    assert.equal(harness.serverRetry.disabled, true);
    assert.equal(harness.retryableReload.hidden, true);
    assert.equal(harness.retryableReload.disabled, true);
    assert.ok(harness.formControls.every((control) => control.disabled));

    for (const selector of ["#qq-poll-retry", "#qq-poll-retryable"]) {
      const control = harness.document.querySelector(selector);
      control.disabled = false;
      await control.dispatch("click");
    }
    await harness.form.dispatch("submit");
    await harness.window.dispatch("pagehide");
    await harness.window.dispatch("pageshow", { persisted: true });
    // 即使浏览器已排队的旧 interval 回调迟到，也不能再次发出请求。
    await staleInterval.callback();

    assert.equal(harness.fetchCalls.length, 1);
    assert.equal(harness.activeInterval(), undefined);
    assert.equal(harness.reloadCalls.length, 0);
  });
}

test("a retryable JSON response keeps existing manual retry controls usable", async () => {
  const harness = createHarness({
    retryable: true,
    retryError: "QQ 验证暂时失败，请稍后重试。",
    responses: [jsonResponse(503, "暂时无法验证", true)],
  });

  await harness.tick();
  assert.equal(harness.serverRetry.hidden, false);
  assert.equal(harness.serverRetry.disabled, false);
  assert.equal(harness.retryableReload.hidden, false);
  assert.equal(harness.retryableReload.disabled, false);
});

test("submitting the poll form performs a read-only refresh without reloading", async () => {
  const harness = createHarness({ responses: [pollResponse()] });
  const before = harness.manualSnapshot();

  const submit = harness.submit.click();
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.fetchCalls[0].options.headers.Accept, "application/json");
  assert.deepEqual([...harness.fetchCalls[0].options.body.entries()], [
    ["csrf", "test-csrf"],
    ["action_csrf", "test-action-csrf"],
    ["submit_csrf", "test-submit-csrf"],
    ["expected_revision", "7"],
    ["retry", "0"],
  ]);
  assert.equal(harness.requestFields().retry, "0");
  assert.equal(harness.reloadCalls.length, 0);
  assert.deepEqual(harness.manualSnapshot(), before);
  assert.ok(harness.activeInterval());
  await submit;
});

test("a poll form disconnected during initialization never starts fetching", async () => {
  const harness = createHarness({ connected: false });

  assert.equal(harness.form.isConnected, false);
  assert.equal(harness.activeInterval(), undefined);
  await harness.tick();
  assert.equal(harness.fetchCalls.length, 0);
});

test("malformed JSON errors fall back to a safe message and stop polling", async () => {
  const harness = createHarness({
    responses: [malformedJsonResponse(500)],
  });

  await harness.tick();

  assert.equal(harness.activeInterval(), undefined);
  assert.equal(harness.error.hidden, false);
  assert.match(harness.errorMessage.textContent, /500/);
  assert.doesNotMatch(harness.errorMessage.textContent, /invalid json/);
  assert.equal(harness.serverRetry.hidden, true);
  assert.equal(harness.serverRetry.disabled, true);
  assert.equal(harness.retryableReload.hidden, true);
  assert.equal(harness.retryableReload.disabled, true);
});

test("hidden form controls remain in the POST body", async () => {
  const harness = createHarness();

  harness.form.querySelectorAll = () => [];
  await harness.tick();

  assert.deepEqual([...harness.fetchCalls[0].options.body.entries()], [
    ["csrf", "test-csrf"],
    ["action_csrf", "test-action-csrf"],
    ["submit_csrf", "test-submit-csrf"],
    ["expected_revision", "7"],
    ["retry", "0"],
  ]);
  assert.equal(harness.requestFields().retry, "0");
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.activeInterval());
});

test("server-rendered retryable errors do not trigger upstream retries on page load", async () => {
  const harness = createHarness({
    retryable: true,
    retryError: "QQ 请求过于频繁，请稍后重试。",
    responses: [
      pollResponse(
        qrSnapshot({
          status: "Complete",
          error: "QQ 请求过于频繁，请稍后重试。",
          error_retryable: true,
        }),
      ),
    ],
  });

  assert.equal(harness.fetchCalls.length, 0);
  await harness.tick();

  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.requestFields().retry, "0");
  assert.equal(harness.serverError.hidden, false);
  assert.equal(harness.serverErrorMessage.textContent, "QQ 请求过于频繁，请稍后重试。");
  assert.equal(harness.serverRetry.hidden, false);
  assert.equal(harness.error.hidden, true);
  assert.equal(harness.reloadCalls.length, 0);
});

test("successful polling updates status without stopping or reloading", async () => {
  const harness = createHarness();

  await harness.tick();

  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.requestFields().retry, "0");
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.activeInterval());
  assert.equal(harness.error.hidden, true);
  assert.ok(harness.formControls.every((control) => !control.disabled));
});

test("a non-JSON HTTP error does not expose the rendered response body", async () => {
  const harness = createHarness({
    responses: [
      renderedHttpResponse(
        502,
        '<html><body>internal/path/secret.html</body></html>',
      ),
    ],
  });

  await harness.tick();

  assert.equal(harness.activeInterval(), undefined);
  assert.equal(harness.error.hidden, false);
  assert.match(harness.errorMessage.textContent, /502/);
  assert.doesNotMatch(harness.errorMessage.textContent, /internal\/path|secret\.html/);
  assert.equal(harness.serverRetry.hidden, true);
  assert.equal(harness.serverRetry.disabled, true);
  assert.equal(harness.retryableReload.hidden, true);
  assert.equal(harness.retryableReload.disabled, true);
});

test("pagehide stops polling and a persisted pageshow restarts it", async () => {
  const harness = createHarness();
  const firstIntervalId = harness.activeInterval()?.id;

  await harness.window.dispatch("pagehide");

  assert.deepEqual(harness.clearedIntervals, [firstIntervalId]);
  assert.equal(harness.activeInterval(), undefined);
  await harness.tick();
  assert.equal(harness.fetchCalls.length, 0);

  await harness.window.dispatch("pageshow", { persisted: false });
  assert.equal(harness.activeInterval(), undefined);

  await harness.window.dispatch("pageshow", { persisted: true });
  assert.equal(harness.activeInterval()?.delay, 2000);
  await harness.tick();

  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.requestFields().retry, "0");
});

test("an in-flight request is not submitted again by another interval", async () => {
  const response = deferred();
  const harness = createHarness({ responses: [() => response.promise] });

  const firstTick = harness.tick();
  await flush();
  await harness.tick();

  assert.equal(harness.fetchCalls.length, 1);
  response.resolve(pollResponse());
  await firstTick;
  await flush();

  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.activeInterval());
});

test("manual retry is deduplicated while a retry request is in flight", async () => {
  const response = deferred();
  const harness = createHarness({
    retryable: true,
    responses: [jsonResponse(503, "暂时无法验证", true), () => response.promise],
  });

  await harness.tick();
  const firstRetry = harness.retryableReload.click();
  const secondRetry = harness.serverRetry.click();

  assert.equal(harness.fetchCalls.length, 2);
  assert.equal(harness.requestFields().retry, "1");
  response.resolve(renderedHttpResponse(200, "<html>saved</html>"));
  await Promise.all([firstRetry, secondRetry]);
  await flush();

  assert.equal(harness.reloadCalls.length, 1);
});

test("template describes server-side auto-save and does not prefill raw errors", () => {
  const template = readFileSync(
    new URL("../../templates/qq.html", import.meta.url),
    "utf8",
  );

  assert.match(template, /服务端每 2 秒轮询/);
  assert.match(template, /独立后台任务自动验证并保存/);
  assert.match(template, /页面可进入后台或关闭/);
  assert.match(template, /10 分钟/);
  assert.match(template, /会话有效期/);
  assert.match(template, /停机仍可能阻止保存/);
  assert.match(template, /id="qq-scan-state"/);
  assert.match(
    template,
    /<img id="qq-poll-qr" class="qr" alt="QQ 绑定二维码"[\s\S]*?width="280" height="280">/,
  );
  assert.match(template, /\/static\/qq\.js\?v=2/);
  assert.match(template, /id="qq-poll-detail"/);
  assert.match(template, /id="qq-poll-success"/);
  assert.match(template, /id="qq-poll-revision-change"/);
  assert.match(template, /id="qq-poll-network-error"/);
  assert.match(template, /id="qq-poll-server-error"/);
  assert.match(template, /id="qq-poll-retryable"/);
  assert.match(template, /id="qq-poll-retry"/);
  assert.match(template, /id="qq-poll-recreate"/);
  assert.match(template, /不刷新整页/);
  assert.match(template, /不重置.*手动配置/);
  assert.match(template, /服务端正在验证并保存/);
  assert.match(template, /name="retry" value="0"/);
  assert.match(template, /id="qq-poll-create"/);
  assert.match(template, /id="qq-poll-recreate"/);
  assert.match(template, /重新生成二维码/);
  assert.doesNotMatch(template, /请保持此页面打开|关闭页面后不保证自动保存/);
  assert.doesNotMatch(
    template,
    /id="qq-poll-error-message"[^>]*>\s*\{\{/,
    "the network-error slot must not prefill dynamic server errors",
  );
});

test("template hides credential mutations when storage is unavailable", () => {
  const template = readFileSync(
    new URL("../../templates/qq.html", import.meta.url),
    "utf8",
  );
  const storageUnavailable = template.match(
    /{% else %}\s*<div id="qq-scan-state">([\s\S]*?)<\/div>\s*{% endif %}/,
  )?.[1];

  assert.ok(storageUnavailable, "missing credential-storage fallback");
  assert.match(storageUnavailable, /当前数据库未配置凭据存储/);
  assert.match(storageUnavailable, /无法创建扫码任务/);
  assert.doesNotMatch(storageUnavailable, /<form|生成二维码/);
  assert.match(
    template,
    /{% if !credential_store_configured %}\s*<div class="alert"[\s\S]*?无法保存或撤销 QQ 凭据/,
  );
  assert.match(
    template,
    /{% if credential_store_configured %}\s*<form method="post" action="\/ui\/qq\/manual"/,
  );
  assert.match(
    template,
    /{% if bound && !disabled && credential_store_configured %}\s*<form[^>]*action="\/ui\/qq\/revoke"/,
  );
});

test("network rejection keeps polling and retries on the next interval", async () => {
  const harness = createHarness({
    responses: [() => Promise.reject(new Error("offline")), pollResponse()],
  });
  const before = harness.manualSnapshot();

  await harness.tick();

  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.clearedIntervals.length, 0);
  assert.ok(harness.activeInterval());
  assert.equal(harness.error.hidden, true);
  assert.equal(harness.network.hidden, false);
  assert.match(harness.networkMessage.textContent, /网络异常/);
  assert.equal(harness.reloadCalls.length, 0);
  assert.deepEqual(harness.manualSnapshot(), before);

  await harness.tick();

  assert.equal(harness.fetchCalls.length, 2);
  assert.equal(harness.network.hidden, true);
  assert.equal(harness.reloadCalls.length, 0);
  assert.deepEqual(harness.manualSnapshot(), before);
});

test("manual retry after HTTP failure restores polling when the network fails", async () => {
  const retryResponse = deferred();
  const harness = createHarness({
    retryable: true,
    responses: [
      jsonResponse(503, "暂时无法验证", true),
      () => retryResponse.promise,
      pollResponse(),
    ],
  });
  const before = harness.manualSnapshot();

  await harness.tick();
  assert.equal(harness.activeInterval(), undefined);
  assert.equal(harness.error.hidden, false);

  const retry = harness.retryableReload.click();
  retryResponse.reject(new Error("offline: internal/path/secret"));
  await retry;
  await flush();

  assert.equal(harness.fetchCalls.length, 2);
  assert.equal(harness.error.hidden, true);
  assert.equal(harness.network.hidden, false);
  assert.match(harness.networkMessage.textContent, /网络异常/);
  assert.doesNotMatch(harness.networkMessage.textContent, /offline|internal\/path|secret/);
  assert.equal(harness.activeInterval()?.delay, 2000);
  assert.ok(harness.formControls.every((control) => !control.disabled));
  assert.equal(harness.retryableReload.disabled, false);
  assert.equal(harness.reloadCalls.length, 0);
  assert.deepEqual(harness.manualSnapshot(), before);

  await harness.tick();

  assert.equal(harness.fetchCalls.length, 3);
  assert.deepEqual(harness.requestFields(1), {
    csrf: "test-csrf",
    action_csrf: "test-action-csrf",
    submit_csrf: "test-submit-csrf",
    expected_revision: "7",
    retry: "1",
  });
  assert.deepEqual(harness.requestFields(), {
    csrf: "test-csrf",
    action_csrf: "test-action-csrf",
    submit_csrf: "test-submit-csrf",
    expected_revision: "7",
    retry: "0",
  });
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.activeInterval());
});

test("disconnecting the form suppresses polling without a fetch", async () => {
  const harness = createHarness();

  harness.form.isConnected = false;
  await harness.tick();

  assert.equal(harness.fetchCalls.length, 0);
  assert.ok(harness.activeInterval());
});

test("an HTTP failure on a hidden page remains stopped after bfcache restore", async () => {
  const harness = createHarness({
    hidden: true,
    retryable: true,
    responses: [jsonResponse(503, "暂时无法验证", true)],
  });

  await harness.window.dispatch("pagehide");
  await harness.tick();
  assert.equal(harness.fetchCalls.length, 0);

  await harness.window.dispatch("pageshow", { persisted: true });
  await harness.tick();
  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.activeInterval(), undefined);
  assert.equal(harness.error.hidden, false);

  await harness.window.dispatch("pagehide");
  await harness.window.dispatch("pageshow", { persisted: true });
  await harness.tick();

  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.error.hidden, false);
  assert.equal(harness.retry.value, "0");
});

test("a manual retry rejected after pagehide resumes only after bfcache restore", async () => {
  const retryResponse = deferred();
  const harness = createHarness({
    retryable: true,
    responses: [
      jsonResponse(503, "暂时无法验证", true),
      () => retryResponse.promise,
      pollResponse(),
    ],
  });

  await harness.tick();
  const retry = harness.retryableReload.click();
  await harness.window.dispatch("pagehide");
  retryResponse.reject(new Error("offline"));
  await retry;
  await flush();

  assert.equal(harness.error.hidden, true);
  assert.equal(harness.network.hidden, false);
  assert.match(harness.networkMessage.textContent, /网络异常/);
  assert.equal(harness.activeInterval(), undefined);
  assert.equal(harness.retry.value, "0");

  await harness.window.dispatch("pageshow", { persisted: true });
  assert.equal(harness.activeInterval()?.delay, 2000);
  await harness.tick();

  assert.equal(harness.fetchCalls.length, 3);
  assert.equal(harness.requestFields().retry, "0");
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.activeInterval());
});

test("a successful in-flight response after pagehide waits for bfcache restore", async () => {
  const response = deferred();
  const harness = createHarness({ responses: [() => response.promise, pollResponse()] });

  await harness.window.dispatch("pagehide");
  const first = harness.form.dispatch("submit");
  response.resolve(pollResponse());
  await first;
  await flush();

  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.reloadCalls.length, 0);
  assert.equal(harness.activeInterval(), undefined);

  await harness.window.dispatch("pageshow", { persisted: true });
  assert.equal(harness.activeInterval()?.delay, 2000);
  await harness.tick();

  assert.equal(harness.fetchCalls.length, 2);
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.activeInterval());
});

test("network failure during an automatic poll preserves the next read-only retry", async () => {
  const harness = createHarness({
    retryable: true,
    responses: [
      () => Promise.reject(new Error("offline")),
      pollResponse(),
    ],
  });

  await harness.tick();
  assert.equal(harness.requestFields().retry, "0");
  assert.equal(harness.retry.value, "0");
  assert.ok(harness.activeInterval());

  await harness.tick();
  assert.equal(harness.requestFields().retry, "0");
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.activeInterval());
});

test("consecutive Waiting and Complete polls preserve manual inputs, focus, and selection", async () => {
  const harness = createHarness({
    responses: [
      pollResponse(qrSnapshot({ expires_in_secs: 480 })),
      pollResponse(qrSnapshot({ expires_in_secs: 478 })),
      pollResponse(qrSnapshot({ status: "Complete", saving: true, expires_in_secs: 120 })),
      pollResponse(qrSnapshot({ status: "Complete", error: "QQ 请求过于频繁，请稍后重试。", error_retryable: true, expires_in_secs: 100 })),
    ],
  });
  const before = harness.manualSnapshot();

  for (let index = 0; index < 4; index += 1) {
    await harness.tick();
    assert.equal(harness.fetchCalls.length, index + 1);
    assert.equal(harness.requestFields().retry, "0");
    assert.equal(harness.reloadCalls.length, 0);
    assert.ok(harness.activeInterval());
    harness.assertManualConfigPreserved(before);
  }

  assert.match(harness.status.textContent, /保存失败/);
  assert.match(harness.status.textContent, /剩余 100 秒/);
  assert.equal(harness.qr.src, qrSnapshot().qr_data_url);
  assert.match(harness.qr.src, /^data:image\/svg\+xml;base64,[A-Za-z0-9+/]+=*$/);
  assert.match(
    Buffer.from(harness.qr.src.split(",", 2)[1], "base64").toString("utf8"),
    /^<svg\b/,
  );
  assert.equal(harness.qr.hidden, false);
  assert.equal(harness.serverError.hidden, false);
  assert.equal(harness.serverErrorMessage.textContent, "QQ 请求过于频繁，请稍后重试。");
  assert.equal(harness.serverRetry.hidden, false);
  assert.equal(harness.serverRetry.disabled, false);
  assert.equal(harness.recreate.hidden, false);
  assert.equal(harness.error.hidden, true);
});

test("scan state progresses from Waiting through saving and failure to Expired", async () => {
  const harness = createHarness({
    responses: [
      pollResponse(qrSnapshot({ expires_in_secs: 480 })),
      pollResponse(qrSnapshot({ status: "Complete", saving: true, expires_in_secs: 30 })),
      pollResponse(qrSnapshot({ status: "Complete", error: "QQ 请求过于频繁，请稍后重试。", error_retryable: true, expires_in_secs: 20 })),
      pollResponse(qrSnapshot({ status: "Complete", error: "QQ 请求过于频繁，请稍后重试。", error_retryable: false, expires_in_secs: 10 })),
      pollResponse(qrSnapshot({ status: "Expired", qr_data_url: "", expires_in_secs: 0 })),
    ],
  });
  const before = harness.manualSnapshot();

  await harness.tick();
  assert.match(harness.status.textContent, /等待扫码/);
  assert.equal(harness.detail.textContent, "状态：Waiting");
  assert.equal(harness.qr.src, qrSnapshot().qr_data_url);

  await harness.tick();
  assert.equal(harness.detail.textContent, "状态：Complete");
  assert.match(harness.status.textContent, /服务端正在验证并保存凭据/);
  assert.equal(harness.serverError.hidden, true);
  assert.equal(harness.serverRetry.hidden, true);
  assert.equal(harness.recreate.hidden, true);

  await harness.tick();
  assert.match(harness.status.textContent, /保存失败/);
  assert.equal(harness.serverError.hidden, false);
  assert.equal(harness.serverRetry.hidden, false);
  assert.equal(harness.recreate.hidden, false);

  await harness.tick();
  assert.equal(harness.serverRetry.hidden, true);
  assert.equal(harness.serverRetry.disabled, true);
  assert.equal(harness.recreate.hidden, false);

  await harness.tick();
  assert.match(harness.status.textContent, /Expired/);
  assert.equal(harness.detail.textContent, "状态：Expired");
  assert.equal(harness.qr.hidden, true);
  assert.equal(harness.qr.hasAttribute("src"), false);
  assert.equal(harness.serverError.hidden, true);
  assert.equal(harness.serverRetry.hidden, true);
  assert.equal(harness.recreate.hidden, false);
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.activeInterval());
  harness.assertManualConfigPreserved(before);
});

test("network rejection resumes polling and a later explicit retry reloads only on success", async () => {
  const retryResponse = deferred();
  const harness = createHarness({
    retryable: true,
    responses: [
      () => Promise.reject(new Error("offline: internal/path/secret")),
      () => retryResponse.promise,
    ],
  });
  const before = harness.manualSnapshot();

  await harness.tick();
  assert.equal(harness.network.hidden, false);
  assert.equal(harness.error.hidden, true);
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.activeInterval());
  harness.assertManualConfigPreserved(before);

  const retry = harness.serverRetry.click();
  assert.equal(harness.fetchCalls.length, 2);
  assert.equal(harness.requestFields().retry, "1");
  assert.equal(harness.reloadCalls.length, 0);
  retryResponse.resolve(renderedHttpResponse(200, "<html>saved</html>"));
  await retry;
  await flush();

  assert.equal(harness.reloadCalls.length, 1);
  assert.equal(harness.retry.value, "0");
  assert.equal(harness.error.hidden, true);
});

test("HTTP failure stops polling and only a later successful explicit retry reloads", async () => {
  const retryResponse = deferred();
  const harness = createHarness({
    retryable: true,
    responses: [
      jsonResponse(503, "暂时无法验证", true),
      () => retryResponse.promise,
    ],
  });
  const before = harness.manualSnapshot();

  await harness.tick();
  assert.equal(harness.error.hidden, false);
  assert.equal(harness.activeInterval(), undefined);
  assert.equal(harness.retryableReload.hidden, false);
  assert.equal(harness.retryableReload.disabled, false);
  assert.equal(harness.reloadCalls.length, 0);
  harness.assertManualConfigPreserved(before);

  const retry = harness.retryableReload.click();
  assert.equal(harness.fetchCalls.length, 2);
  assert.equal(harness.requestFields().retry, "1");
  assert.equal(harness.reloadCalls.length, 0);
  retryResponse.resolve(renderedHttpResponse(200, "<html>saved</html>"));
  await retry;
  await flush();

  assert.equal(harness.reloadCalls.length, 1);
  assert.equal(harness.retry.value, "0");
  assert.equal(harness.error.hidden, true);
});

const invalidPollPayloads = [
  ["null", null],
  ["array", []],
  ["missing revision", { qr: qrSnapshot() }],
  ["string revision", { revision: "7", qr: qrSnapshot() }],
  ["fractional revision", { revision: 7.5, qr: qrSnapshot() }],
  ["missing qr", { revision: 7 }],
  ["missing status", { revision: 7, qr: { ...qrSnapshot(), status: undefined } }],
  ["unknown status", { revision: 7, qr: qrSnapshot({ status: "Done" }) }],
  ["missing qr_data_url", { revision: 7, qr: { ...qrSnapshot(), qr_data_url: undefined } }],
  ["non-SVG image", { revision: 7, qr: qrSnapshot({ qr_data_url: "data:image/png;base64,AAAA" }) }],
  ["raw SVG", { revision: 7, qr: qrSnapshot({ qr_data_url: "<svg></svg>" }) }],
  ["invalid base64", { revision: 7, qr: qrSnapshot({ qr_data_url: "data:image/svg+xml;base64,%%%" }) }],
  ["invalid base64 padding", { revision: 7, qr: qrSnapshot({ qr_data_url: "data:image/svg+xml;base64,A" }) }],
  ["empty base64 payload", { revision: 7, qr: qrSnapshot({ qr_data_url: "data:image/svg+xml;base64," }) }],
  ["base64 with whitespace", { revision: 7, qr: qrSnapshot({ qr_data_url: "data:image/svg+xml;base64,AAAA\n" }) }],
  ["missing expiry", { revision: 7, qr: { ...qrSnapshot(), expires_in_secs: undefined } }],
  ["negative expiry", { revision: 7, qr: qrSnapshot({ expires_in_secs: -1 }) }],
  ["missing saving", { revision: 7, qr: { ...qrSnapshot(), saving: undefined } }],
  ["missing error", { revision: 7, qr: { ...qrSnapshot(), error: undefined } }],
  ["missing retryable", { revision: 7, qr: { ...qrSnapshot(), error_retryable: undefined } }],
  ["string retryable", { revision: 7, qr: qrSnapshot({ error_retryable: "true" }) }],
  ["waiting with error", { revision: 7, qr: qrSnapshot({ error: "unexpected" }) }],
  ["expired while saving", { revision: 7, qr: qrSnapshot({ status: "Expired", qr_data_url: "", expires_in_secs: 0, saving: true }) }],
];

for (const [name, payload] of invalidPollPayloads) {
  test(`invalid poll payload (${name}) stops safely without touching manual configuration`, async () => {
    const harness = createHarness({ responses: [invalidPollResponse(payload)] });
    const before = harness.manualSnapshot();
    const staleInterval = harness.activeInterval();

    await harness.tick();

    assert.equal(harness.fetchCalls.length, 1);
    assert.equal(harness.activeInterval(), undefined);
    assert.equal(harness.error.hidden, false);
    assert.match(harness.errorMessage.textContent, /响应无效/);
    assert.doesNotMatch(harness.errorMessage.textContent, /unexpected|alert|script/);
    assert.equal(harness.reloadCalls.length, 0);
    assert.ok(harness.formControls.every((control) => control.disabled));
    assert.equal(harness.serverRetry.hidden, true);
    assert.equal(harness.serverRetry.disabled, true);
    assert.equal(harness.retryableReload.hidden, true);
    assert.equal(harness.retryableReload.disabled, true);
    harness.assertManualConfigPreserved(before);

    await staleInterval.callback();
    await harness.form.dispatch("submit");
    await harness.window.dispatch("pagehide");
    await harness.window.dispatch("pageshow", { persisted: true });
    assert.equal(harness.fetchCalls.length, 1);
    assert.equal(harness.activeInterval(), undefined);
    harness.assertManualConfigPreserved(before);
  });
}

test("malformed successful poll JSON fails closed without leaking the response", async () => {
  const harness = createHarness({
    responses: [malformedPollResponse("invalid json: internal/path/secret")],
  });
  const before = harness.manualSnapshot();

  await harness.tick();

  assert.equal(harness.activeInterval(), undefined);
  assert.equal(harness.error.hidden, false);
  assert.match(harness.errorMessage.textContent, /响应无效/);
  assert.doesNotMatch(harness.errorMessage.textContent, /invalid json|internal\/path|secret/);
  assert.equal(harness.reloadCalls.length, 0);
  assert.equal(harness.serverRetry.hidden, true);
  assert.equal(harness.retryableReload.hidden, true);
  assert.ok(harness.formControls.every((control) => control.disabled));
  harness.assertManualConfigPreserved(before);
});

test("a null scan state shows possible save success and stops read-only polling", async () => {
  const harness = createHarness({
    retryable: true,
    retryError: "QQ 请求过于频繁，请稍后重试。",
    responses: [pollResponse(), pollResponse(null, 7)],
  });
  const before = harness.manualSnapshot();

  await harness.tick();
  assert.equal(harness.qr.src, qrSnapshot().qr_data_url);
  await harness.tick();

  assert.match(harness.status.textContent, /扫码任务已结束/);
  assert.match(harness.status.textContent, /可能已自动保存/);
  assert.equal(harness.detail.textContent, "状态：无进行中的任务");
  assert.equal(harness.success.hidden, false);
  assert.equal(harness.revisionChange.hidden, true);
  assert.equal(harness.qr.hidden, true);
  assert.equal(harness.qr.hasAttribute("src"), false);
  assert.equal(harness.serverError.hidden, true);
  assert.equal(harness.serverRetry.hidden, true);
  assert.equal(harness.serverRetry.disabled, true);
  assert.equal(harness.retryableReload.hidden, true);
  assert.equal(harness.recreate.hidden, true);
  assert.equal(harness.error.hidden, true);
  assert.equal(harness.reloadCalls.length, 0);
  assert.equal(harness.activeInterval(), undefined);
  assert.ok(harness.formControls.every((control) => control.disabled));
  harness.assertManualConfigPreserved(before);

  await harness.form.dispatch("submit");
  await harness.window.dispatch("pagehide");
  await harness.window.dispatch("pageshow", { persisted: true });
  assert.equal(harness.fetchCalls.length, 2);
  assert.equal(harness.activeInterval(), undefined);
  harness.assertManualConfigPreserved(before);
});

test("revision mismatch preserves manual inputs and stops stale-revision polling", async () => {
  const harness = createHarness({
    responses: [
      pollResponse(qrSnapshot({ expires_in_secs: 60 })),
      pollResponse(qrSnapshot({ expires_in_secs: 59 }), 8),
    ],
  });
  const before = harness.manualSnapshot();
  const staleInterval = harness.activeInterval();

  await harness.tick();
  assert.equal(harness.qr.src, qrSnapshot().qr_data_url);
  await harness.tick();

  assert.equal(harness.fetchCalls.length, 2);
  assert.equal(harness.requestFields().expected_revision, "7");
  assert.match(harness.status.textContent, /配置版本已更新/);
  assert.match(harness.status.textContent, /请刷新页面/);
  assert.equal(harness.detail.textContent, "状态：配置版本 7 → 8");
  assert.equal(harness.revisionChange.hidden, false);
  assert.equal(harness.success.hidden, true);
  assert.equal(harness.error.hidden, true);
  assert.equal(harness.qr.hidden, true);
  assert.equal(harness.qr.hasAttribute("src"), false);
  assert.equal(harness.serverRetry.hidden, true);
  assert.equal(harness.retryableReload.hidden, true);
  assert.equal(harness.activeInterval(), undefined);
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.formControls.every((control) => control.disabled));
  harness.assertManualConfigPreserved(before);

  await staleInterval.callback();
  await harness.form.dispatch("submit");
  await harness.window.dispatch("pagehide");
  await harness.window.dispatch("pageshow", { persisted: true });
  assert.equal(harness.fetchCalls.length, 2);
  assert.equal(harness.activeInterval(), undefined);
  harness.assertManualConfigPreserved(before);
});

test("a Failed terminal state remains visible without exposing retry controls", async () => {
  const harness = createHarness({
    responses: [
      pollResponse(qrSnapshot({ status: "Failed", qr_data_url: "", expires_in_secs: 0 })),
    ],
  });
  const before = harness.manualSnapshot();

  await harness.tick();

  assert.match(harness.status.textContent, /Failed/);
  assert.match(harness.status.textContent, /任务已结束/);
  assert.equal(harness.detail.textContent, "状态：Failed");
  assert.equal(harness.qr.hidden, true);
  assert.equal(harness.serverError.hidden, true);
  assert.equal(harness.serverRetry.hidden, true);
  assert.equal(harness.retryableReload.hidden, true);
  assert.equal(harness.recreate.hidden, false);
  assert.equal(harness.error.hidden, true);
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.activeInterval());
  harness.assertManualConfigPreserved(before);
});

test("terminal scan states expose only the recreate action without retrying", async () => {
  for (const status of ["Expired", "Failed"]) {
    const harness = createHarness({
      responses: [pollResponse(qrSnapshot({ status, qr_data_url: "", expires_in_secs: 0 }))],
    });
    const before = harness.manualSnapshot();

    await harness.tick();

    assert.equal(harness.recreate.hidden, false);
    assert.equal(harness.serverRetry.hidden, true);
    assert.equal(harness.retryableReload.hidden, true);
    assert.equal(harness.reloadCalls.length, 0);
    assert.deepEqual(harness.manualSnapshot(), before);
  }
});

test("a successful explicit retry returning HTML reloads the page", async () => {
  const harness = createHarness({
    responses: [
      pollResponse(
        qrSnapshot({
          status: "Complete",
          error: "QQ 请求过于频繁，请稍后重试。",
          error_retryable: true,
        }),
      ),
      renderedHttpResponse(200, "<html>saved</html>"),
    ],
  });
  const before = harness.manualSnapshot();

  await harness.tick();
  assert.equal(harness.serverRetry.hidden, false);
  assert.equal(harness.serverRetry.disabled, false);

  await harness.serverRetry.click();
  await flush();

  assert.equal(harness.fetchCalls.length, 2);
  assert.equal(harness.requestFields().retry, "1");
  assert.equal(harness.reloadCalls.length, 1);
  assert.equal(harness.activeInterval(), undefined);
  harness.assertManualConfigPreserved(before);
});

test("a successful explicit retry returning non-JSON HTML without reload support fails closed", async () => {
  const harness = createHarness({
    responses: [renderedHttpResponse(200, "<html>legacy client</html>")],
  });
  const before = harness.manualSnapshot();

  await harness.tick();

  assert.equal(harness.activeInterval(), undefined);
  assert.equal(harness.error.hidden, false);
  assert.match(harness.errorMessage.textContent, /响应格式无效/);
  assert.doesNotMatch(harness.errorMessage.textContent, /legacy client/);
  assert.equal(harness.reloadCalls.length, 0);
  assert.ok(harness.formControls.every((control) => control.disabled));
  harness.assertManualConfigPreserved(before);
});

test("manual configuration form remains native and is never serialized by polling", async () => {
  const harness = createHarness();
  const before = harness.manualSnapshot();

  await harness.tick();
  const event = await harness.manualForm.dispatch("submit");

  assert.equal(event.defaultPrevented, false);
  assert.equal(harness.fetchCalls.length, 1);
  assert.equal(harness.requestFields().app_id, undefined);
  assert.equal(harness.requestFields().app_secret, undefined);
  assert.equal(harness.requestFields().confirm_replace, undefined);
  harness.assertManualConfigPreserved(before);
});
