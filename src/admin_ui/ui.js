import {$, el, box, button, tag, card, grid, amount, encode, parse} from "/admin/components.js";
import {resourcePages} from "/admin/resources.js";
import {operationPages} from "/admin/operations.js";

let session;
let active;
let draft;
let verified;
let currentPage;
let pageRun = 0;
let editing = false;

const context = {
  get active() { return active; },
  get draft() { return draft; },
  get changed() { return !same(active?.config, draft); },
  async load() {
    const original = session;
    const result = await api("/config");
    if (original !== session) return;
    if (!active || !context.changed) draft = structuredClone(result.config);
    active = result;
    verified = null;
    paintHeader();
  },
  async refreshNodes() {
    const original = session;
    const r = await api("/nodes");
    if (session !== original) return r;
    const live = r.nodes.filter((node) => node.online);
    const ready = live.filter((node) => node.revision === active?.revision && !node.blocked_revision);
    if (r.nodes.length) $("node-status").textContent = `节点已同步 ${ready.length}/${r.nodes.length}`;
    return r;
  },
  setDraft(next, label = "已保存草稿，等待发布。") {
    draft = next;
    verified = null;
    paintHeader();
    notify(label);
  },
  async commitDraft(next) {
    context.setDraft(next);
    closeDrawer();
    await navigate();
  },
  navigate, notify, request, api, drawer, closeDrawer,
};

function same(a, b) {
  if (Object.is(a, b)) return true;
  if (!a || !b || typeof a !== "object" || typeof b !== "object" || Array.isArray(a) !== Array.isArray(b)) return false;
  const keys = Object.keys(a);
  return keys.length === Object.keys(b).length && keys.every((key) => Object.hasOwn(b, key) && same(a[key], b[key]));
}

function notify(text, error = false, target = $("notice")) {
  target.textContent = text;
  target.hidden = !text;
  target.classList.toggle("error", error);
}

function paintHeader() {
  $("revision-status").textContent = active ? `生效版本 r${active.revision}` : "";
  $("draft-status").hidden = !context.changed;
  $("draft-status").textContent = context.changed ? "有待发布变更" : "";
}

async function request(path, {method = "GET", data, signal} = {}) {
  if (!session) throw new Error("请先连接管理台。");
  const options = {method, signal: signal || session.controller.signal, cache: "no-store", redirect: "error"};
  options.headers = {Authorization: "Bearer " + session.key};
  if (data !== undefined) {
    options.headers["Content-Type"] = "application/json";
    options.body = encode(data);
  }
  const response = await fetch("/v1/admin" + path, options);
  if (response.ok) return response;

  const body = await response.json().catch(() => ({}));
  const messages = {401: "管理密钥无效或已失效。", 409: "服务端版本已变化。请刷新版本，核对保留的草稿后重新校验。"};
  const error = new Error(messages[response.status] || body.error?.message || body.message || `管理请求失败（HTTP ${response.status}）。`);
  error.status = response.status;
  error.detail = body.error;
  throw error;
}

async function api(path, options) {
  return parse(await (await request(path, options)).text());
}

function closeDrawer() {
  if ($("editor").open) $("editor").close();
}
$("editor").addEventListener("close", () => {
  if (!$("editor").open) {
    $("editor-content").replaceChildren();
    editing = false;
  }
});
$("close-editor").addEventListener("click", closeDrawer);

function drawer(title, controls, submit, {label = "保存草稿", secondary = [], onRender} = {}) {
  if (editing) return;
  editing = true;
  const form = el("form");
  const feedback = el("div", "", "notice");
  feedback.setAttribute("role", "status");
  feedback.hidden = true;
  const primary = submit ? button(label, null, "primary", "submit") : null;
  const body = box("form-body", feedback, ...controls);
  const actionNodes = secondary.map(([text, action, style]) => button(text, async (event) => {
    const actionButton = event.currentTarget;
    actionButton.disabled = true;
    try { await action(form, feedback, body); }
    catch (error) { notify(error.message, true, feedback); }
    finally { actionButton.disabled = false; }
  }, style));
  form.append(body, box("form-footer", ...actionNodes, primary));
  if (submit) form.addEventListener("submit", async (event) => {
    event.preventDefault();
    primary.disabled = true;
    notify("", false, feedback);
    try { await submit(form, feedback, body); }
    catch (error) {
      const first = error.field ? form.elements.namedItem(error.field) : null;
      first?.setAttribute?.("aria-invalid", "true");
      first?.focus?.();
      notify(error.message, true, feedback);
    } finally { primary.disabled = false; }
  });
  form.addEventListener("input", (event) => event.target.removeAttribute("aria-invalid"));
  $("editor-title").textContent = title;
  $("editor-content").replaceChildren(form);
  $("editor").showModal();
  onRender?.(form, body, feedback);
}

function logout() {
  session?.controller.abort();
  session = active = draft = verified = undefined;
  pageRun++;
  closeDrawer();
  $("page").replaceChildren();
  $("navigation").hidden = $("session").hidden = $("console").hidden = true;
  $("login").hidden = false;
  $("admin-key").value = "";
  notify("", false, $("login-status"));
}

$("disconnect").addEventListener("click", logout);
$("login-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (session) return;
  session = {key: $("admin-key").value.trim(), controller: new AbortController()};
  $("admin-key").value = "";
  try {
    await context.load();
    $("login").hidden = true;
    $("navigation").hidden = $("session").hidden = $("console").hidden = false;
    await navigate();
    context.refreshNodes().catch(() => { $("node-status").textContent = "节点状态暂不可用"; });
  } catch (error) {
    logout();
    notify(error.message, true, $("login-status"));
  }
});

function changes(prior, edit) {
  const index = (items, key = "name") => Object.fromEntries((items || []).map((value) => [value[key] || "默认实例", value]));
  const sources = (config) => index(config.upstream ? [config.upstream] : config.upstreams);
  const groups = [
    ["上游实例", sources(prior), sources(edit)],
    ["客户端", index(prior.access?.clients), index(edit.access?.clients)],
    ["租户与配额", prior.access?.tenants, edit.access?.tenants],
    ["模型定价", prior.access?.model_prices, edit.access?.model_prices],
    ["路由策略", {策略: prior.resilience}, {策略: edit.resilience}],
  ];
  const labels = {
    base_url: "接口地址", anthropic_base_url: "Messages 地址", model: "绑定模型", models: "可用模型",
    api_key_env: "凭据环境变量", credential_id: "凭据引用", without_credential: "显式禁用凭据", protocols: "协议", timeout_secs: "请求超时",
    tenant: "租户", requests_per_second: "每秒请求数", max_concurrent_requests: "并发上限",
    quotas: "配额规则", input_micros_per_million: "输入单价（每百万 Token）",
    cached_input_micros_per_million: "缓存命中输入单价（每百万 Token）", output_micros_per_million: "输出单价（每百万 Token）",
    currency: "币种", max_attempts: "最多尝试次数", consecutive_failures: "摘除阈值", cooldown_secs: "冷却时间",
  };
  const rows = [];
  const display = (value, key) => {
    if (value == null) return "未设置";
    if (key === "quotas") return value.map((rule, index) => [
      rule.name || "规则 " + (index + 1), {day: "日", week: "周", month: "月", quarter: "季度"}[rule.period],
      rule.tokens == null ? null : numTokens(rule.tokens),
      rule.cost_micros == null ? null : `${amount(rule.cost_micros)} ${rule.currency}`,
      `客户端 ${rule.clients?.join("、") || "全部"}`, `模型 ${rule.models?.join("、") || "全部"}`,
      rule.aggregation === "each" ? "分别计算" : "合计计算",
      rule.mode === "enforce" ? "拦截" : "观测",
    ].filter(Boolean).join(" · ")).join("\n") || "无规则";
    if (key.endsWith("_micros_per_million")) return amount(value);
    if (Array.isArray(value) && value.every((x) => typeof x === "string")) return value.join("、") || "空";
    return typeof value === "object" ? encode(value, 2) : String(value);
  };
  for (const [group, before = {}, after = {}] of groups) {
    for (const name of new Set([...Object.keys(before), ...Object.keys(after)])) {
      const previous = Object.hasOwn(before, name) ? before[name] : undefined;
      const proposed = Object.hasOwn(after, name) ? after[name] : undefined;
      if (same(previous, proposed)) continue;
      const keys = new Set([...Object.keys(previous || {}), ...Object.keys(proposed || {})]);
      if (!keys.size) rows.push([group, name, "配置项", previous ? "已存在" : "无", proposed ? "已存在" : "无"]);
      for (const key of keys) {
        if (!same(previous?.[key], proposed?.[key])) {
          rows.push([group, name, labels[key] || key, el("div", display(previous?.[key], key), "diff-value"),
            el("div", display(proposed?.[key], key), "diff-value")]);
        }
      }
    }
  }
  return rows;
}

const numTokens = (count) => count.toLocaleString() + " Token";

async function release(view) {
  const publish = button("发布新版本", async () => {
    if (!verified || !same(verified.config, draft)) return;
    publish.disabled = true;
    try {
      const result = await api("/config", {method: "PUT", data: verified});
      active = result;
      draft = structuredClone(result.config);
      verified = null;
      paintHeader();
      $("node-status").textContent = "";
      context.refreshNodes().catch(() => { $("node-status").textContent = "节点状态暂不可用"; });
      notify(`已发布 r${result.revision}。`);
      await navigate();
    } catch (error) {
      verified = null;
      notify(error.message, true);
    }
  }, "primary");
  publish.disabled = !verified || !same(verified.config, draft);
  const validate = button("校验草稿", async () => {
    const value = {expected_revision: active.revision, config: structuredClone(draft)};
    validate.disabled = publish.disabled = true;
    try {
      await api("/config/validate", {method: "POST", data: value});
      if (same(draft, value.config) && active.revision === value.expected_revision) {
        verified = value;
        publish.disabled = false;
        notify(`基于 r${active.revision} 的草稿校验通过。`);
      }
    } catch (error) {
      verified = null;
      notify(error.message, true);
    } finally { validate.disabled = !context.changed; }
  });
  validate.disabled = !context.changed;
  const refresh = button("刷新生效版本", async () => {
    try {
      const dirty = context.changed;
      await context.load();
      await navigate();
      notify(dirty ? "已刷新生效版本，草稿已保留，请重新比较。" : "已刷新生效版本。");
    } catch (error) { notify(error.message, true); }
  });
  const reset = button("放弃草稿", () => drawer("放弃待发布变更", [
    el("p", "放弃后将载入当前生效的配置。"),
  ], async () => {
    await context.commitDraft(structuredClone(active.config));
    notify("已放弃草稿。");
  }, {label: "确认放弃"}));
  reset.disabled = !context.changed;
  view.heading("发布与历史", refresh, reset, validate, publish);
  view.main.append(card("待发布变更", grid(["资源", "名称", "字段", "当前值", "草稿值"],
    changes(active.config, draft), "当前没有待发布变更。")));
  const {revisions} = await api("/config/revisions");
  if (!view.current()) return;
  view.main.append(card("历史版本", grid(["版本", "时间", "来源", "操作"], revisions.map((revision) => [
    tag("r" + revision.revision, active.revision === revision.revision ? "info" : ""),
    revision.activated_at, revision.activated_by,
    box("actions", button("比较", async () => {
      try {
        const selected = await api("/config/revisions/" + revision.revision);
        if (!view.current()) return;
        drawer(`比较历史 r${revision.revision} 和当前 r${active.revision}`, [
          grid(["资源", "名称", "字段", "当前值", "历史值"], changes(active.config, selected.config), "两个版本内容相同。"),
        ]);
      } catch (error) { notify(error.message, true); }
    }, "text-button"), button("恢复到草稿", async () => {
      try {
        const selected = await api("/config/revisions/" + revision.revision);
        if (!view.current()) return;
        drawer(`恢复 r${revision.revision}`, [el("p", context.changed
          ? "载入历史配置会替换当前待发布草稿。完成校验和发布后会生成新版本。"
          : "完成校验和发布后会生成新版本。")],
          () => context.commitDraft(structuredClone(selected.config)), {label: "载入草稿"});
      } catch (error) { notify(error.message, true); }
    }, "text-button")),
  ]))));
}

const pages = {...resourcePages(context), ...operationPages(context), release};

async function navigate() {
  if (!session || !active) return;
  const route = location.hash.slice(1) || "overview";
  const selected = route.split("/")[0];
  const name = Object.hasOwn(pages, selected) ? selected : "overview";
  const run = ++pageRun;
  currentPage = name;
  for (const link of $("navigation").querySelectorAll("a[data-page]")) {
    if (link.dataset.page === currentPage) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  const main = box("stack");
  $("page").replaceChildren(main);
  const view = {
    main, route, current: () => pageRun === run && Boolean(session),
    heading(title, ...actions) {
      main.append(box("page-heading", el("h1", title), box("actions", ...actions)));
    },
  };
  try { await pages[name](view); }
  catch (error) {
    if (view.current() && error.name !== "AbortError") notify(error.message, true);
  }
}

window.addEventListener("hashchange", () => {
  if (!session) return;
  closeDrawer();
  notify("");
  navigate();
});
