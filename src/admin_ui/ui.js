import {$, el, box, button, tag, card, cardHead, grid, amount, encode, parse, utcDateTime} from "/admin/components.js";
import {t, locale, languages, setLocale, endpointName, formatList, formatNumber, tokenCategoryName, generationModeName} from "/admin/i18n.js";
import {resourcePages} from "/admin/resources.js";
import {nodeRollout, operationPages} from "/admin/operations.js";

let session;
let active;
let draft;
let verified;
let nodes;
let pageRun = 0;

const context = {
  get active() { return active; },
  get draft() { return draft; },
  get changed() { return !same(active?.config, draft); },
  can(role) { return session?.identity?.role === "owner" || session?.identity?.role === role; },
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
    if (session !== original || r.sampled_at_ms < nodes?.sampled_at_ms) return r;
    nodes = r;
    paintHeader();
    return r;
  },
  setDraft(next, label = t("draftSaved")) {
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
  $("revision-status").textContent = active ? t("activeRevisionNumber", {revision: active.revision}) : "";
  $("draft-status").hidden = !context.changed;
  $("draft-status").textContent = context.changed ? t("unpublishedChanges") : "";
  const total = nodes?.nodes.length ?? 0;
  const ready = nodes?.nodes.filter((node) => node.config_status === "applied").length ?? 0;
  $("node-status").textContent = total ? t("nodesSynced", {ready, total, revision: nodes.published_revision})
    : nodes === null ? t("nodeStatusUnavailable") : "";
}

function refreshNodeStatus() {
  const original = session;
  context.refreshNodes().catch(() => {
    if (original !== session) return;
    nodes = null;
    paintHeader();
  });
}

async function request(path, {method = "GET", data, signal} = {}) {
  if (!session) throw new Error(t("connectFirst"));
  const options = {method, signal: signal || session.controller.signal, cache: "no-store", redirect: "error"};
  options.headers = {Authorization: "Bearer " + session.key};
  if (data !== undefined) {
    options.headers["Content-Type"] = "application/json";
    options.body = encode(data);
  }
  const response = await fetch("/v1/admin" + path, options).catch((error) => {
    if (error.name === "AbortError") throw error;
    throw new Error(t("networkFailed"), {cause: error});
  });
  if (response.ok) return response;

  const body = await response.json().catch(() => ({}));
  const messages = {400: "invalidRequest", 401: "invalidAdminKey", 403: "forbidden", 404: "resourceNotFound",
    409: "revisionConflict", 503: "serviceUnavailable"};
  const errorKeys = {duplicate_operator: "duplicateOperator", quota_window_changed: "quotaWindowChanged",
    quota_reservation_not_releasable: "quotaReservationNotReleasable"};
  const code = body.error?.code;
  const key = Object.hasOwn(errorKeys, code) ? errorKeys[code] : messages[response.status];
  const detail = body.error?.message || body.message;
  const summary = key ? t(key) : t("requestFailed", {status: response.status});
  const error = new Error(detail && (!key || response.status === 400) ? `${summary} ${detail}` : summary);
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
  }
});
$("close-editor").addEventListener("click", closeDrawer);

function drawer(title, controls, submit, {label = t("saveDraft"), secondary = [], onRender} = {}) {
  if ($("editor").open) return;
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
  session = active = draft = verified = nodes = undefined;
  pageRun++;
  closeDrawer();
  $("page").replaceChildren();
  $("navigation").hidden = $("session").hidden = $("console").hidden = $("disconnect").hidden = true;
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
    session.identity = await api("/identity");
    await context.load();
    $("login").hidden = true;
    $("navigation").hidden = $("session").hidden = $("console").hidden = $("disconnect").hidden = false;
    await navigate();
    refreshNodeStatus();
  } catch (error) {
    logout();
    notify(error.message, true, $("login-status"));
  }
});

function changes(prior, edit) {
  const index = (items, key = "name") => Object.fromEntries((items || []).map((value) => [value[key] || t("defaultInstance"), value]));
  const sources = (config) => index(config.upstream ? [config.upstream] : config.upstreams);
  const groups = [
    [t("upstreamInstances"), sources(prior), sources(edit)],
    [t("modelRouting"), {[t("modelRouting")]: {suspended_models: prior.suspended_models, session_affinity_models: prior.session_affinity_models}},
      {[t("modelRouting")]: {suspended_models: edit.suspended_models, session_affinity_models: edit.session_affinity_models}}],
    [t("globalModelTrafficLimits"), prior.model_traffic_limits, edit.model_traffic_limits],
    [t("publicModelRequestLimits"), prior.model_request_limits, edit.model_request_limits],
    [t("client"), index(prior.access?.clients), index(edit.access?.clients)],
    [t("tenantsAndQuotas"), prior.access?.tenants, edit.access?.tenants],
    [t("modelPricing"), prior.access?.model_prices, edit.access?.model_prices],
    [t("routingPolicy"), {[t("routingPolicy")]: prior.resilience}, {[t("routingPolicy")]: edit.resilience}],
  ];
  const labels = {
    name: t("name"),
    suspended: t("trafficAccess"),
    base_url: t("baseUrl"), anthropic_base_url: t("messagesUrlShort"), model: t("boundModels"), models: t("availableModels"),
    model_aliases: t("modelAliases"), priority: t("upstreamPriority"),
    model_priorities: t("modelPriorities"),
    weight: t("upstreamWeight"), model_weights: t("modelWeights"),
    token_count_protocols: t("inputTokenCounting"), request_chat_stream_usage: t("requestChatStreamUsage"),
    recovery_probe_model: t("recoveryProbeModel"),
    isolate_model_failures: t("isolateModelFailures"),
    fallback_on_rate_limit: t("fallbackOnRateLimit"),
    retry_after_max_secs: t("retryAfterLimit"),
    retry_after_by_model: t("retryAfterScope"),
    api_key_env: t("credentialEnvironmentVariable"), credential_id: t("credentialReference"), without_credential: t("explicitlyDisableCredential"), protocols: t("protocol"), timeout_secs: t("requestTimeout"),
    rotation_api_key_env: t("rotationCredential"), rotation_credential_id: t("rotationCredential"),
    primary_key_expires_at: t("primaryKeyExpiresAt"), rotation_key_expires_at: t("rotationKeyExpiresAt"),
    tenant: t("tenant"), requests_per_second: t("requestsPerSecond"), max_concurrent_requests: t("concurrencyLimit"),
    traffic_scope: t("trafficLimitScope"),
    traffic_limits: t("tenantTrafficLimits"),
    model_traffic_limits: t("tenantModelTrafficLimits"),
    provider_model_traffic_limits: t("providerModelTrafficLimits"),
    request_limits: t("tenantRequestLimits"),
    allowed_source_cidrs: t("allowedSourceCidrs"),
    model_prices: t("tenantPricingOverride"),
    max_request_body_bytes: t("requestBodyBytesLimit"), max_output_tokens: t("requestOutputTokenLimit"),
    max_request_upload_secs: t("requestUploadLimit"), max_upstream_attempts: t("upstreamAttemptLimit"),
    max_stream_output_idle_secs: t("streamOutputIdleLimit"), max_stream_response_bytes: t("streamResponseBytesLimit"),
    model_output_limits: t("modelOutputLimits"),
    max_json_duration_secs: t("jsonDurationLimit"),
    max_json_response_bytes: t("jsonResponseBytesLimit"),
    model_json_response_limits: t("modelJsonResponseLimits"),
    model_json_duration_limits: t("modelJsonDurationLimits"),
    max_stream_duration_secs: t("streamDurationLimit"),
    model_stream_duration_limits: t("modelStreamDurationLimits"),
    max_stream_first_output_secs: t("streamFirstOutputLimit"),
    model_stream_first_output_limits: t("modelStreamFirstOutputLimits"),
    model_traffic: t("modelTrafficPolicies"),
    model_protocols: t("tenantModelProtocols"),
    suspended_models: t("pausedModels"),
    session_affinity_models: t("sessionAffinity"),
    model_generation_modes: t("modelGenerationModes"),
    model_upstreams: t("allowedUpstreams"),
    model_upstream_priorities: t("tenantUpstreamPriorities"),
    quotas: t("quotaRules"), input_micros_per_million: t("inputPricePerMillion"),
    cached_input_micros_per_million: t("cachedPricePerMillion"), output_micros_per_million: t("outputPricePerMillion"),
    currency: t("currency"), max_attempts: t("maximumAttempts"), consecutive_failures: t("ejectionThreshold"), cooldown_secs: t("cooldown"),
  };
  const rows = [];
  const display = (value, key) => {
    if (key === "isolate_model_failures" || key === "fallback_on_rate_limit") return t(value ? "enabled" : "disabled");
    if (key === "retry_after_by_model") return t(value ? "providerModelId" : "retryAfterInstanceScope");
    if (key === "suspended") return t(value ? "trafficPaused" : "trafficEnabled");
    if (key === "traffic_scope") return t(value === "cluster" ? "trafficScopeCluster" : "trafficScopeNode");
    if (key === "weight") return formatNumber(value ?? 1);
    if (value == null) return t("notSet");
    if (key === "primary_key_expires_at" || key === "rotation_key_expires_at") return utcDateTime(value) + "Z";
    if (key === "traffic_limits") return [
      `${t("requestsPerSecond")} · ${value.requests_per_second ?? t("unlimited")}`,
      `${t("concurrencyLimit")} · ${value.max_concurrent_requests ?? t("unlimited")}`,
    ].join("\n");
    if (key === "model_traffic_limits" || key === "provider_model_traffic_limits") return Object.entries(value).map(([model, limits]) =>
      `${model}\n${display(limits, "traffic_limits")}`).join("\n");
    if (key === "request_limits") {
      const {models, ...defaults} = value;
      return [[t("allModels"), defaults], ...Object.entries(models || {})].filter(([, limits]) => Object.keys(limits).length)
        .map(([scope, limits]) => scope + "\n" + Object.entries(limits).map(([name, limit]) =>
          `${labels[name]} · ${formatNumber(limit)}`).join("\n")).join("\n");
    }
    if (key === "model_prices") return Object.entries(value).map(([model, price]) =>
      `${model} · ${price.currency}\n${t("input")} ${amount(price.input_micros_per_million)} · ${t("cacheHitInput")} ${price.cached_input_micros_per_million == null ? t("sameAsInput") : amount(price.cached_input_micros_per_million)} · ${t("output")} ${amount(price.output_micros_per_million)}`).join("\n");
    if (key === "model_upstreams") return Object.entries(value).map(([model, names]) =>
      `${model} · ${formatList(names)}`).join("\n");
    if (key === "model_upstream_priorities") return Object.entries(value).map(([model, priorities]) =>
      `${model}\n${Object.entries(priorities).map(([name, priority]) =>
        `${name === "default" ? t("defaultInstance") : name} · ${t("upstreamPriorityValue", {priority: formatNumber(priority)})}`
      ).join("\n")}`).join("\n");
    if (key === "model_protocols") return Object.entries(value).map(([model, names]) =>
      `${model} · ${formatList(names.map(endpointName))}`).join("\n");
    if (key === "model_generation_modes") return Object.entries(value).map(([model, mode]) =>
      t("modelGenerationModeSummary", {model, mode: generationModeName(mode)})).join("\n");
    if (key === "model_priorities") return Object.entries(value).map(([model, priority]) =>
      `${model} · ${t("upstreamPriorityValue", {priority: formatNumber(priority)})}`).join("\n");
    if (key === "model_weights") return Object.entries(value).map(([model, weight]) =>
      `${model} · ${t("upstreamWeightValue", {weight: formatNumber(weight)})}`).join("\n");
    if (key === "model_stream_duration_limits") return Object.entries(value).map(([model, seconds]) =>
      t("modelStreamDurationSummary", {model, seconds: formatNumber(seconds)})).join("\n");
    if (key === "model_json_duration_limits") return Object.entries(value).map(([model, seconds]) =>
      t("modelJsonDurationSummary", {model, seconds: formatNumber(seconds)})).join("\n");
    if (key === "model_json_response_limits") return Object.entries(value).map(([model, count]) =>
      `${model} · ${t("jsonResponseBytesSummary", {count: formatNumber(count)})}`).join("\n");
    if (key === "model_stream_first_output_limits") return Object.entries(value).map(([model, seconds]) =>
      t("modelStreamFirstOutputSummary", {model, seconds: formatNumber(seconds)})).join("\n");
    if (key === "quotas") return value.map((rule, index) => [
      rule.name || t("numberedRule", {number: index + 1}), {day: t("day"), week: t("week"), month: t("month"), quarter: t("quarter")}[rule.period],
      rule.tokens == null ? null : `${tokenCategoryName(rule.token_category)} ${formatNumber(rule.tokens)}`,
      rule.requests == null ? null : t("quotaRequestCount", {count: formatNumber(rule.requests)}),
      rule.cost_micros == null ? null : `${amount(rule.cost_micros)} ${rule.currency}`,
      t("scopedClients", {names: scopeNames(rule.clients)}), t("scopedModels", {names: scopeNames(rule.models)}),
      rule.aggregation === "each" ? t("each") : t("combined"),
      t({enforce: "enforce", observe: "observe", reserve: "quotaReserve"}[rule.mode] ?? "observe"),
      rule.reserve_input_tokens == null ? null : t("quotaReserveInputAmount", {count: formatNumber(rule.reserve_input_tokens)}),
    ].filter(Boolean).join(" · ")).join("\n") || t("noRules");
    if (key.endsWith("_micros_per_million")) return amount(value);
    if (Array.isArray(value) && value.every((x) => typeof x === "string")) return formatList(value) || t("emptyValue");
    return typeof value === "object" ? encode(value, 2) : String(value);
  };
  for (const [group, before = {}, after = {}] of groups) {
    for (const name of new Set([...Object.keys(before), ...Object.keys(after)])) {
      const previous = Object.hasOwn(before, name) ? before[name] : undefined;
      const proposed = Object.hasOwn(after, name) ? after[name] : undefined;
      if (same(previous, proposed)) continue;
      const keys = new Set([...Object.keys(previous || {}), ...Object.keys(proposed || {})]);
      if (!keys.size) rows.push([group, name, t("configurationItem"), previous ? t("exists") : t("none"), proposed ? t("exists") : t("none")]);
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

const scopeNames = (items) => items?.length ? formatList(items) : t("all");

async function release(view) {
  const publish = button(t("publishNewRevision"), async () => {
    if (!verified || !same(verified.config, draft)) return;
    publish.disabled = true;
    try {
      const result = await api("/config", {method: "PUT", data: verified});
      active = result;
      draft = structuredClone(result.config);
      verified = null;
      nodes = undefined;
      paintHeader();
      if (!view.current()) refreshNodeStatus();
      notify(t("publishedRevision", {revision: result.revision}));
      await navigate();
    } catch (error) {
      verified = null;
      notify(error.message, true);
    }
  }, "primary");
  publish.disabled = !verified || !same(verified.config, draft);
  const validate = button(t("validateDraft"), async () => {
    const value = {expected_revision: active.revision, config: structuredClone(draft)};
    validate.disabled = publish.disabled = true;
    try {
      await api("/config/validate", {method: "POST", data: value});
      if (same(draft, value.config) && active.revision === value.expected_revision) {
        verified = value;
        publish.disabled = false;
        notify(t("validatedDraft", {revision: active.revision}));
      }
    } catch (error) {
      verified = null;
      notify(error.message, true);
    } finally { validate.disabled = !context.changed; }
  });
  validate.disabled = !context.changed;
  const refresh = button(t("refreshActiveRevision"), async () => {
    try {
      const dirty = context.changed;
      await context.load();
      await navigate();
      notify(dirty ? t("refreshedWithDraft") : t("refreshedRevision"));
    } catch (error) { notify(error.message, true); }
  });
  const reset = button(t("discardDraft"), () => drawer(t("discardUnpublishedChanges"), [
    el("p", t("discardDraftHelp")),
  ], async () => {
    await context.commitDraft(structuredClone(active.config));
    notify(t("draftDiscarded"));
  }, {label: t("confirmDiscardDraft")}));
  reset.disabled = !context.changed;
  view.heading(t("releasesAndHistory"), refresh, ...(context.can("editor") ? [draftPolicyAction(), reset, validate, publish] : []));
  view.main.append(card(t("pendingChanges"), grid([t("resource"), t("name"), t("field"), t("currentValue"), t("draftValue")],
    changes(active.config, draft), t("noPendingChanges"))));
  const rollout = box("stack", el("p", t("loadingRollout"), "muted"));
  let poll;
  const loadRollout = async () => {
    clearTimeout(poll);
    refreshRollout.disabled = true;
    try {
      const snapshot = await context.refreshNodes();
      if (!view.current()) return;
      rollout.replaceChildren(nodeRollout(snapshot));
      if (snapshot.nodes.some((node) => node.config_status === "pending")) {
        poll = setTimeout(() => { if (view.current()) void loadRollout(); }, 2000);
      }
    } catch (error) {
      if (view.current()) rollout.replaceChildren(el("p", error.message, "notice"));
    } finally {
      refreshRollout.disabled = false;
    }
  };
  const refreshRollout = button(t("refreshRollout"), loadRollout);
  view.main.append(card(null, cardHead(t("configurationRollout"), refreshRollout), rollout));
  void loadRollout();
  const {revisions} = await api("/config/revisions");
  if (!view.current()) return;
  view.main.append(card(t("revisionHistory"), grid([t("revision"), t("time"), t("source"), t("actions")], revisions.map((revision) => [
    tag("r" + revision.revision, active.revision === revision.revision ? "info" : ""),
    revision.activated_at, revision.activated_by,
    box("actions", button(t("compare"), async () => {
      try {
        const selected = await api("/config/revisions/" + revision.revision);
        if (!view.current()) return;
        drawer(t("compareRevisions", {historical: revision.revision, current: active.revision}), [
          grid([t("resource"), t("name"), t("field"), t("currentValue"), t("historicalValue")], changes(active.config, selected.config), t("sameRevisionContent")),
        ]);
      } catch (error) { notify(error.message, true); }
    }, "text-button"), context.can("owner") ? button(t("restoreToDraft"), async () => {
      try {
        const selected = await api("/config/revisions/" + revision.revision);
        if (!view.current()) return;
        drawer(t("restoreRevision", {revision: revision.revision}), [el("p", context.changed
          ? t("restoreReplacesDraft")
          : t("restoreCreatesRevision"))],
          () => context.commitDraft(structuredClone(selected.config)), {label: t("loadDraft")});
      } catch (error) { notify(error.message, true); }
    }, "text-button") : null),
  ]))));
}

const {draftPolicyAction, ...resourceViews} = resourcePages(context);
const pages = {...resourceViews, ...operationPages(context), release};

const filterSelector = ".filters :is(input, select)[name]";

async function navigate(filterValues) {
  if (!session || !active) return;
  const [route, query] = (location.hash.slice(1) || "overview").split("?", 2);
  const selected = route.split("/")[0];
  const name = Object.hasOwn(pages, selected) ? selected : "overview";
  const run = ++pageRun;
  for (const link of $("navigation").querySelectorAll("a[data-page]")) {
    if (link.dataset.page === name) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  const main = box("stack");
  $("page").replaceChildren(main);
  const view = {
    main, route, query: new URLSearchParams(query), current: () => pageRun === run && Boolean(session),
    heading(title, ...actions) {
      main.append(box("page-heading", el("h1", title), box("actions", ...actions)));
    },
  };
  function restoreFilters() {
    if (!filterValues || !view.current()) return;
    for (const field of main.querySelectorAll(filterSelector)) {
      if (!filterValues.has(field.name)) continue;
      const value = filterValues.get(field.name);
      filterValues.delete(field.name);
      if (field.value !== value) {
        field.value = value;
        field.dispatchEvent(new Event("input", {bubbles: true}));
      }
    }
  }
  try {
    const loading = pages[name](view);
    restoreFilters();
    await loading;
    restoreFilters();
  } catch (error) {
    if (view.current() && error.name !== "AbortError") notify(error.message, true);
  }
}

function renderLanguage() {
  document.documentElement.lang = locale;
  for (const node of document.querySelectorAll("[data-i18n]")) node.textContent = t(node.dataset.i18n);
  for (const node of document.querySelectorAll("[data-i18n-label]")) node.setAttribute("aria-label", t(node.dataset.i18nLabel));
  for (const option of $("language-options").children) {
    option.setAttribute("aria-pressed", option.lang === locale);
    if (option.lang === locale) {
      $("current-language").textContent = option.textContent;
      $("current-language").lang = locale;
    }
  }
  paintHeader();
}

const languageMenu = $("language");
function closeLanguageMenu() {
  languageMenu.open = false;
  $("language-toggle").focus();
}

for (const {code, name} of languages) {
  const option = button(name, () => {
    closeLanguageMenu();
    if (!setLocale(code)) return;
    const filters = new Map([...$("page").querySelectorAll(filterSelector)].map((field) => [field.name, field.value]));
    renderLanguage();
    notify("");
    notify("", false, $("login-status"));
    navigate(filters);
  });
  option.lang = code;
  $("language-options").append(option);
}
languageMenu.addEventListener("keydown", (event) => {
  if (languageMenu.open && event.key === "Escape") {
    event.preventDefault();
    closeLanguageMenu();
  }
});
document.addEventListener("click", (event) => {
  if (languageMenu.open && !languageMenu.contains(event.target)) languageMenu.open = false;
});
renderLanguage();

window.addEventListener("hashchange", () => {
  if (!session) return;
  closeDrawer();
  notify("");
  navigate();
});
