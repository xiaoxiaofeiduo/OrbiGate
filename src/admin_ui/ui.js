"use strict";

const $ = (id) => document.getElementById(id);
const apiRoot = "/v1/admin";
const panels = ["config", "requests", "usage"];
const priceFields = {
  "price-input": "input_micros_per_million",
  "price-cached": "cached_input_micros_per_million",
  "price-output": "output_micros_per_million",
};
let connection;
let active;
let knownVersions = [];
let historyVersion;
let validated;
let nextCursor;
let logRows = [];
let requestLookup = 0;

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function feedback(id, text = "", error = false) {
  $(id).textContent = text;
  $(id).dataset.error = String(error);
}

function listen(id, event, handler, status) {
  $(id).addEventListener(event, async (e) => {
    e.preventDefault();
    try {
      await handler(e);
    } catch (error) {
      if (error.name !== "AbortError") feedback(status, error.message, true);
    }
  });
}

async function request(path, {method = "GET", payload} = {}) {
  if (!connection) throw new Error("请先连接管理端。");
  const headers = {Authorization: "Bearer " + connection.key};
  if (payload !== undefined) headers["Content-Type"] = "application/json";
  const response = await fetch(apiRoot + path, {
    method, headers, body: payload === undefined ? undefined : JSON.stringify(payload),
    cache: "no-store", redirect: "error", signal: connection.controller.signal,
  });
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    const message = body.error?.message || `管理请求失败（HTTP ${response.status}）。`;
    const error = new Error(response.status === 409 ? "配置版本已变化。请刷新版本后重新比较并校验草稿。" : message);
    error.status = response.status;
    throw error;
  }
  return response;
}

async function api(path, options) {
  return (await request(path, options)).json();
}

async function optional(path) {
  try {
    return await api(path);
  } catch (error) {
    if (error.status !== 404) throw error;
    return null;
  }
}

function showPanel(name) {
  for (const panel of panels) $(panel + "-panel").hidden = panel !== name;
  for (const button of $("navigation").querySelectorAll("button")) {
    if (button.dataset.panel === name) button.setAttribute("aria-current", "page");
    else button.removeAttribute("aria-current");
  }
}

function disconnect() {
  connection?.controller.abort();
  connection = active = historyVersion = validated = nextCursor = undefined;
  requestLookup++;
  knownVersions = [];
  logRows = [];
  $("navigation").hidden = $("session").hidden = true;
  $("login").hidden = false;
  showPanel(null);
  for (const id of ["draft", "history", "history-meta", "diff", "logs", "request-summary", "attempts", "body-actions", "request-json", "body-preview", "usage-results", "tenants"]) {
    $(id).replaceChildren();
  }
  $("draft").value = "";
  $("request-id").value = "";
  $("request-detail").hidden = true;
  $("usage-form").reset();
  $("price-form").reset();
  for (const id of ["config-status", "request-status", "logs-status", "usage-status", "login-status"]) feedback(id);
}

function safeJson(text) {
  return JSON.parse(text, (_, value) => {
    if (typeof value === "number" && Number.isInteger(value) && !Number.isSafeInteger(value)) {
      throw new Error("配置含有超出页面精度的整数，请使用管理 API 修改。");
    }
    return value;
  });
}

function configText(value) {
  const text = JSON.stringify(value, null, 2);
  safeJson(text);
  return text;
}

function readDraft() {
  const value = safeJson($("draft").value);
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("配置草稿必须是 JSON 对象。");
  }
  return value;
}

function fieldPath(parent, name) {
  return parent + "/" + name.replaceAll("~", "~0").replaceAll("/", "~1");
}

function collectChanges(before, after, path, changes) {
  if (Object.is(before, after)) return;
  if (before && after && typeof before === "object" && typeof after === "object" &&
      Array.isArray(before) === Array.isArray(after)) {
    for (const key of [...new Set([...Object.keys(before), ...Object.keys(after)])].sort()) {
      collectChanges(Object.hasOwn(before, key) ? before[key] : undefined,
        Object.hasOwn(after, key) ? after[key] : undefined, fieldPath(path, key), changes);
    }
  } else {
    changes.push({path: path || "/", before, after});
  }
}

function renderDiff() {
  $("diff").replaceChildren();
  const changes = [];
  let before = active.config;
  let after;
  if (historyVersion) {
    before = historyVersion.config;
    after = active.config;
    $("diff-label").textContent = `历史 r${historyVersion.revision} → 当前 r${active.revision}`;
  } else {
    $("diff-label").textContent = `当前 r${active.revision} → 草稿`;
    try {
      after = readDraft();
    } catch (error) {
      $("diff").append(element("p", error.message, "muted"));
      return;
    }
  }
  collectChanges(before, after, "", changes);
  if (!changes.length) $("diff").append(element("p", "配置内容一致。", "muted"));
  for (const change of changes) {
    const entry = element("div", undefined, "diff-entry");
    const values = element("div", undefined, "diff-values");
    values.append(
      element("pre", "− " + (JSON.stringify(change.before, null, 2) ?? "未设置"), "before"),
      element("pre", "+ " + (JSON.stringify(change.after, null, 2) ?? "未设置"), "after"),
    );
    entry.append(element("code", change.path), values);
    $("diff").append(entry);
  }
}

function clearValidation() {
  validated = undefined;
  $("publish-draft").disabled = true;
}

function setDraft(config) {
  $("draft").value = configText(config);
  clearValidation();
  historyVersion = undefined;
  $("history").value = "";
  $("history-meta").textContent = "";
  $("restore-draft").disabled = true;
  renderDiff();
  refreshPriceModels();
}

function renderVersions(revisions) {
  knownVersions = revisions;
  const selection = $("history");
  selection.replaceChildren(new Option("与当前草稿比较", ""));
  for (const revision of revisions) {
    selection.append(new Option(`r${revision.revision}${revision.revision === active.revision ? " · 当前" : ""}`, revision.revision));
  }
  $("active-revision").textContent = `当前 r${active.revision}`;
  $("tenants").replaceChildren(...Object.keys(active.config.access?.tenants ?? {})
    .map((name) => new Option(name, name)));
}

async function loadVersions(preserveDraft) {
  const [revision, {revisions}] = await Promise.all([api("/config"), api("/config/revisions")]);
  configText(revision.config);
  const draft = active && $("draft").value !== configText(active.config) ? $("draft").value : null;
  active = revision;
  renderVersions(revisions);
  setDraft(active.config);
  if (preserveDraft && draft !== null) {
    $("draft").value = draft;
    renderDiff();
    refreshPriceModels();
    feedback("config-status", "已刷新当前版本，草稿已保留。请重新校验。");
  }
}

function refreshPriceModels() {
  const select = $("price-model");
  let draft;
  try {
    draft = readDraft();
  } catch {
    return;
  }
  const sources = draft?.upstream ? [draft.upstream] : Array.isArray(draft?.upstreams) ? draft.upstreams : [];
  const models = [...new Set(sources.flatMap((source) =>
    Array.isArray(source?.models) && source.models.length ? source.models : [source?.model]))]
    .filter((name) => typeof name === "string");
  const selected = select.value;
  select.replaceChildren(...models.map((name) => new Option(name, name)));
  if (models.includes(selected)) select.value = selected;
  fillPrices(draft);
}

function fillPrices(draft) {
  const prices = draft?.access?.model_prices;
  const model = $("price-model").value;
  const price = prices && Object.hasOwn(prices, model) ? prices[model] : undefined;
  $("price-currency").value = price?.currency ?? "";
  for (const [id, name] of Object.entries(priceFields)) $(id).value = price?.[name] ?? "";
}

listen("login-form", "submit", async () => {
  if (connection) return;
  const key = $("admin-key").value.trim();
  if (!key) return;
  connection = {key, controller: new AbortController()};
  $("admin-key").value = "";
  feedback("login-status", "正在连接…");
  try {
    await loadVersions(false);
  } catch (error) {
    disconnect();
    throw error;
  }
  $("login").hidden = true;
  $("navigation").hidden = $("session").hidden = false;
  showPanel("config");
}, "login-status");

$("disconnect").addEventListener("click", disconnect);
listen("navigation", "click", async (event) => {
  const name = event.target.closest("button")?.dataset.panel;
  if (!panels.includes(name)) return;
  showPanel(name);
  if (name === "requests") await loadLogs(true);
}, "logs-status");

listen("refresh-config", "click", async () => {
  feedback("config-status");
  await loadVersions(true);
}, "config-status");
listen("reset-draft", "click", () => {
  setDraft(active.config);
  feedback("config-status", "已载入当前配置。");
}, "config-status");
$("draft").addEventListener("input", () => {
  clearValidation();
  historyVersion = undefined;
  $("history").value = "";
  $("history-meta").textContent = "";
  $("restore-draft").disabled = true;
  feedback("config-status");
  renderDiff();
});
$("draft").addEventListener("change", refreshPriceModels);

listen("history", "change", async () => {
  const selected = $("history").value;
  historyVersion = undefined;
  $("history-meta").textContent = "";
  $("restore-draft").disabled = true;
  if (selected) {
    const version = await api("/config/revisions/" + encodeURIComponent(selected));
    if ($("history").value !== selected) return;
    configText(version.config);
    historyVersion = version;
    $("history-meta").textContent = `${version.activated_at} · ${version.activated_by}`;
    $("restore-draft").disabled = version.revision === active.revision;
  }
  renderDiff();
}, "config-status");
listen("restore-draft", "click", () => {
  if (!historyVersion) return;
  const version = historyVersion;
  setDraft(version.config);
  feedback("config-status", `已载入 r${version.revision} 的配置。校验并发布后将生成新版本。`);
}, "config-status");

listen("price-model", "change", () => fillPrices(readDraft()), "config-status");
listen("price-form", "submit", () => {
  const model = $("price-model").value;
  const draft = readDraft();
  const price = {currency: $("price-currency").value};
  for (const [id, name] of Object.entries(priceFields)) {
    const input = $(id);
    if (input.value !== "") price[name] = input.valueAsNumber;
  }
  draft.access ??= {};
  draft.access.model_prices = {...draft.access.model_prices, [model]: price};
  setDraft(draft);
  feedback("config-status", `已将 ${model} 的价格写入草稿。`);
}, "config-status");

listen("validate-draft", "click", async () => {
  const text = $("draft").value;
  const payload = {expected_revision: active.revision, config: readDraft()};
  clearValidation();
  feedback("config-status", "正在校验草稿…");
  await api("/config/validate", {method: "POST", payload});
  if ($("draft").value !== text || active.revision !== payload.expected_revision) return;
  validated = payload;
  $("publish-draft").disabled = false;
  feedback("config-status", `校验通过。草稿基于 r${payload.expected_revision}，可以发布。`);
}, "config-status");
listen("publish-draft", "click", async () => {
  if (!validated) return;
  const payload = validated;
  const submittedText = $("draft").value;
  clearValidation();
  const revision = await api("/config", {method: "PUT", payload});
  const editedAfterSubmit = $("draft").value !== submittedText ? $("draft").value : null;
  active = revision;
  renderVersions([revision, ...knownVersions].slice(0, 50));
  setDraft(active.config);
  if (editedAfterSubmit !== null) {
    $("draft").value = editedAfterSubmit;
    renderDiff();
    refreshPriceModels();
  }
  feedback("config-status", `已发布 r${revision.revision}。`);
}, "config-status");

function table(columns, rows) {
  const grid = element("table");
  const head = element("tr");
  for (const name of columns) head.append(element("th", name));
  grid.append(element("thead"));
  grid.tHead.append(head);
  const body = grid.createTBody();
  for (const row of rows) {
    const line = body.insertRow();
    for (const value of row) {
      const cell = line.insertCell();
      if (value instanceof Node) cell.append(value);
      else cell.textContent = value ?? "—";
    }
  }
  return grid;
}

const formatTime = (ms) => Number.isFinite(ms) ? new Date(ms).toLocaleString() : "—";
const timing = (seconds) => Number.isFinite(seconds) ? `${(seconds * 1000).toFixed(1)} ms` : "—";

function logLink(id) {
  const button = element("button", id);
  button.type = "button";
  button.addEventListener("click", async () => {
    $("request-id").value = id;
    $("request-form").scrollIntoView({block: "start"});
    await inspectRequest(id).catch((error) => {
      if (error.name !== "AbortError") feedback("request-status", error.message, true);
    });
  });
  return button;
}

async function loadLogs(reset) {
  feedback("logs-status");
  const cursor = reset ? undefined : nextCursor;
  const {logs, next_cursor} = await api("/logs?limit=25" + (cursor ? "&cursor=" + encodeURIComponent(cursor) : ""));
  logRows = reset ? logs : logRows.concat(logs);
  nextCursor = next_cursor;
  $("more-logs").hidden = !nextCursor;
  $("logs").replaceChildren(logRows.length ? table(
    ["请求 ID", "时间", "客户端", "模型", "状态", "结果"],
    logRows.map((log) => [logLink(log.request_id), formatTime(log.started_unix_ms), log.client, log.model, log.status, log.outcome]),
  ) : element("p", "暂无已入库请求。", "muted"));
}

listen("refresh-logs", "click", () => loadLogs(true), "logs-status");
listen("more-logs", "click", async () => {
  if ($("more-logs").disabled) return;
  $("more-logs").disabled = true;
  try { await loadLogs(false); } finally { $("more-logs").disabled = false; }
}, "logs-status");
listen("request-form", "submit", () => inspectRequest($("request-id").value.trim()), "request-status");

async function inspectRequest(id) {
  const lookup = ++requestLookup;
  const path = "/logs/" + encodeURIComponent(id);
  $("request-detail").hidden = true;
  feedback("request-status", "正在查询请求…");
  const [log, exchange] = await Promise.all([optional(path), optional(path + "/exchange")]);
  if (lookup !== requestLookup) return;
  if (!log && !exchange) {
    feedback("request-status", "未找到该请求的日志或归档。", true);
    return;
  }
  const record = log ?? exchange;
  const usage = record.usage ?? {};
  $("request-summary").replaceChildren();
  for (const [label, value] of Object.entries({
    客户端: record.client, 租户: record.tenant, 模型: record.model, 状态: record.status,
    结果: record.outcome, 用时: timing(record.duration_seconds),
    输入: usage.input, 缓存命中输入: usage.input_cache_hit, 输出: usage.output,
  })) {
    const item = element("div");
    item.append(element("dt", label), element("dd", value ?? "—"));
    $("request-summary").append(item);
  }
  const attempts = record.upstream_attempts ?? [];
  $("attempts").replaceChildren(attempts.length ? table(
    ["序号", "上游", "状态", "响应头耗时", "结果"],
    attempts.map((attempt, index) => [index + 1, attempt.upstream, attempt.status, timing(attempt.header_seconds), attempt.outcome]),
  ) : element("p", "该请求未发起上游调用。", "muted"));
  $("archive-state").textContent = exchange?.bodies_expired_at ? `正文已过期 · ${exchange.bodies_expired_at}` :
    exchange ? `归档状态 · ${exchange.archive_state}` : "该请求没有可读取的归档。";
  $("body-actions").replaceChildren();
  $("body-preview").hidden = true;
  $("body-preview").textContent = "";
  $("request-json").textContent = JSON.stringify({log, exchange}, null, 2);
  $("request-record").open = false;
  if (exchange && !exchange.bodies_expired_at) {
    for (const [leg, stage] of Object.entries(exchange.stages ?? {})) {
      if (!stage.body_file) continue;
      const labels = {client_request: "客户端请求", upstream_request: "上游请求", upstream_response: "上游响应", client_response: "客户端响应"};
      const button = element("button", labels[leg] ?? leg);
      button.type = "button";
      button.addEventListener("click", () => previewBody(path, leg, lookup));
      $("body-actions").append(button);
    }
  }
  $("request-detail").hidden = false;
  feedback("request-status");
}

let activePreview;
async function previewBody(path, leg, lookup) {
  const preview = Symbol();
  activePreview = preview;
  $("body-preview").hidden = false;
  $("body-preview").textContent = "正在读取正文…";
  try {
    const response = await request(path + "/bodies/" + encodeURIComponent(leg));
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let remaining = 64 * 1024;
    let text = "";
    while (remaining > 0) {
      const {done, value} = await reader.read();
      if (done) break;
      const part = value.subarray(0, remaining);
      text += decoder.decode(part, {stream: true});
      remaining -= part.length;
    }
    if (!remaining) await reader.cancel();
    text += decoder.decode();
    if (lookup === requestLookup && preview === activePreview) {
      $("body-preview").textContent = text + (remaining ? "" : "\n\n已达 64 KiB 预览上限。");
    }
  } catch (error) {
    if (lookup === requestLookup && preview === activePreview && error.name !== "AbortError") {
      $("body-preview").textContent = error.message;
    }
  }
}

listen("usage-form", "submit", async () => {
  const query = new URLSearchParams({tenant: $("usage-tenant").value.trim(), period: $("usage-period").value});
  const client = $("usage-client").value.trim();
  if (client) query.set("client", client);
  feedback("usage-status", "正在查询用量…");
  const report = await api("/usage?" + query);
  feedback("usage-status", `${report.tenant} · UTC ${report.window_start} 至 ${report.window_end}（不含截止日）`);
  $("usage-results").replaceChildren(report.usage.length ? table(
    ["模型", "请求", "输入", "缓存命中输入", "输出", "费用（微单位）", "未定价", "中断流"],
    report.usage.map((row) => [row.model, row.requests, row.input_tokens, row.input_cache_hit_tokens, row.output_tokens,
      row.currency ? `${row.currency} ${row.cost_micros}` : "—", row.unpriced_requests, row.interrupted_stream_requests]),
  ) : element("p", "该周期暂无用量。", "muted"));
}, "usage-status");
