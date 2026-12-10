import {el, box, button, tag, card, cardHead, grid, field, read, metrics, amount, time, duration} from "/admin/components.js";

import {t, calendarPeriods, endpointName as protocolName, isTokenCountEndpoint, formatNumber as num, tokenCategoryName} from "/admin/i18n.js";

function downloadBlob(blob, filename) {
  const url = URL.createObjectURL(blob);
  const download = el("a");
  Object.assign(download, {href: url, download: filename});
  download.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

const states = {complete: "complete", partial: "partial", not_attempted: "notAttempted", not_observed: "notObserved",
  not_received: "notReceived", disabled: "disabled", expired: "expired", unavailable: "unavailable",
  queued: "archiveQueued", metadata_only: "metadataOnly", metadata_only_policy: "archiveMetadataOnlyByPolicy", failed: "archiveFailed"};
const baseLegs = ["client_request", "upstream_request", "upstream_response", "client_response"];
const legNames = ["clientRequest", "upstreamRequest", "upstreamResponse", "clientResponse"];
const roles = [["viewer", "roleViewer"], ["editor", "roleEditor"], ["archive", "roleArchive"], ["credentials", "roleCredentials"]];
const auditActions = {
  "operator.create": "addOperator", "operator.revoke": "revokeOperator", "config.publish": "publishNewRevision",
  "credential.create": "addCredential", "credential.revoke": "retireCredential", "archive.manifest": "readArchiveManifest",
  "archive.body": "readArchiveBody", "node.stage": "saveNodeSettings", "node.discard": "discardPendingSettings",
  "upstream.probe": "upstreamProbe",
  "quota.reservation.release": "releaseQuotaReservation",
};
const outcomes = {
  success: "success", upstream_timeout: "upstreamTimeout",
  client_cancelled: "clientCancelled", stream_truncated: "incompleteStream",
  unauthenticated: "unauthenticated", forbidden: "forbidden", upstream_4xx: "upstream4xx",
  client_credential_expired: "clientCredentialExpired",
  client_source_denied: "clientSourceDenied",
  tenant_source_denied: "tenantSourceDenied",
  configuration_stale: "configurationStale",
  configuration_unavailable: "configurationUnavailable",
  upstream_5xx: "upstream5xx", client_error: "clientError", gateway_error: "gatewayError",
  stream_timeout: "streamTimeout", upstream_stream_error: "upstreamStreamError",
  stream_duration_exceeded: "streamDurationExceeded",
  json_duration_exceeded: "jsonDurationExceeded",
  json_response_limit_exceeded: "jsonResponseLimitExceeded",
  request_upload_timeout: "requestUploadTimeout",
  stream_first_output_timeout: "streamFirstOutputTimeout",
  stream_output_idle_timeout: "streamOutputIdleTimeout",
  stream_response_limit_exceeded: "streamResponseLimitExceeded",
  upstream_incomplete: "upstreamIncomplete", quota_limited: "quotaLimited", rate_limited: "rateLimited",
  concurrency_limited: "concurrencyLimited", upstreams_unavailable: "serviceUnavailableOutcome",
  upstreams_busy: "upstreamCapacityReached",
  upstreams_paused: "upstreamsPaused",
  upstream_rate_limited: "upstreamRateLimit",
  upstreams_rate_limited: "upstreamsRateLimited",
  quota_unavailable: "quotaUnavailable", upstream_invalid_response: "invalidUpstreamResponse",
  upstream_connect_error: "upstreamConnectError", upstream_transport_error: "upstreamTransportError",
  request_body_limit_exceeded: "requestBodyLimitExceeded",
  invalid_json: "invalidRequestJson",
  invalid_model: "invalidRequestModel",
  invalid_messages: "invalidRequestMessages",
  invalid_stream: "invalidRequestStream",
  model_access_denied: "requestModelAccessDenied",
  model_not_found: "requestModelNotFound",
  model_protocol_unavailable: "requestModelProtocolUnavailable",
  cache_warmup_unavailable: "cacheWarmupUnavailable",
  output_token_limit_required: "outputTokenLimitRequired",
  invalid_output_token_limit: "invalidOutputTokenLimit",
  output_token_limit_exceeded: "outputTokenLimitExceeded",
  model_protocol_denied: "modelProtocolDenied",
  generation_mode_denied: "generationModeDenied",
  client_suspended: "trafficPaused", tenant_suspended: "trafficTenantPaused",
  client_model_suspended: "trafficClientModelPaused",
  tenant_model_suspended: "trafficTenantModelPaused",
  model_suspended: "trafficGlobalModelPaused",
  upstream_policy_denied: "upstreamPolicyDenied",
  model_rate_limited: "modelRateLimited",
  model_concurrency_limited: "modelConcurrencyLimited",
  tenant_rate_limited: "tenantRateLimited",
  tenant_concurrency_limited: "tenantConcurrencyLimited",
  tenant_model_rate_limited: "tenantModelRateLimited",
  tenant_model_concurrency_limited: "tenantModelConcurrencyLimited",
  global_model_rate_limited: "globalModelRateLimited",
  global_model_concurrency_limited: "globalModelConcurrencyLimited",
  traffic_state_unavailable: "trafficStateUnavailable",
  token_count_unavailable: "tokenCountUnavailable",
};
const outcomeName = (name) => Object.hasOwn(outcomes, name) ? t(outcomes[name]) : name;
const skipReasons = {
  cache_warmup_unsupported: "cacheWarmupUnsupported",
  paused: "trafficPaused",
  circuit_unavailable: "upstreamCircuitUnavailable",
  concurrency: "upstreamConcurrencyReached",
  rate: "upstreamRequestRateReached",
  model_concurrency: "providerModelConcurrencyReached",
  model_rate: "providerModelRateReached",
  retry_after: "upstreamRetryAfterActive",
  traffic_state_unavailable: "trafficStateUnavailable",
};
const limitOutcomes = ["client_suspended", "tenant_suspended", "client_model_suspended", "tenant_model_suspended", "model_suspended", "client_credential_expired", "stream_duration_exceeded", "stream_first_output_timeout", "request_body_limit_exceeded", "output_token_limit_required", "invalid_output_token_limit",
  "json_duration_exceeded", "json_response_limit_exceeded", "stream_output_idle_timeout", "stream_response_limit_exceeded", "request_upload_timeout", "client_source_denied", "tenant_source_denied", "configuration_stale", "configuration_unavailable",
  "output_token_limit_exceeded", "rate_limited", "concurrency_limited", "quota_limited", "model_protocol_denied", "generation_mode_denied",
  "model_rate_limited", "model_concurrency_limited", "tenant_rate_limited", "tenant_concurrency_limited", "upstreams_busy", "upstreams_paused",
  "tenant_model_rate_limited", "tenant_model_concurrency_limited", "global_model_rate_limited", "global_model_concurrency_limited",
  "traffic_state_unavailable", "token_count_unavailable", "upstream_policy_denied", "upstream_rate_limited", "upstreams_rate_limited"];
const attemptOutcomes = ["success", "upstream_4xx", "upstream_5xx", "upstream_rate_limited", "upstream_connect_error",
  "upstream_timeout", "upstream_transport_error", "upstream_invalid_response", "upstream_stream_error",
  "stream_truncated", "stream_timeout", "stream_duration_exceeded", "stream_first_output_timeout", "stream_output_idle_timeout",
  "stream_response_limit_exceeded", "upstream_incomplete", "json_duration_exceeded", "json_response_limit_exceeded",
  "client_cancelled", "traffic_state_unavailable"];
const total = (usage) => usage?.input == null || usage.output == null ? null : BigInt(usage.input) + BigInt(usage.output);
const archiveState = (state) => Object.hasOwn(states, state) ? t(states[state]) : state || "—";
const requestPath = (id) => "/logs/" + encodeURIComponent(id);
const credentialSlot = (record) => record.client_credential_slot === "primary" ? t("primaryCredential")
  : record.client_credential_slot === "rotation" ? t("rotationCredential") : null;
const emptyRequestFilters = () => ({
  client: "", credential_ref: "", tenant: "", model: "", outcome: "",
  node_id: "", config_revision: "", attempted_upstream: "", attempt_status: "", attempt_outcome: "",
  skipped_upstream: "", endpoint: "", from: "", to: "",
});
const endpoints = ["chat_completions", "responses", "messages", "responses_input_tokens", "messages_count_tokens", "models"];
const endpointLabel = (endpoint) => endpoint === "models" ? t("modelListEndpoint") : protocolName(endpoint);

function queryString(values) {
  return "?" + new URLSearchParams(Object.entries(values).filter(([, value]) => value != null && value !== ""));
}

function link(text, hash) {
  const node = el("a", text);
  node.href = "#" + hash;
  return node;
}

function filterForm(fields, onSubmit) {
  const form = el("form", null, "filters");
  form.append(...fields, button(t("query"), null, "primary", "submit"));
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    onSubmit(read(form));
  });
  return form;
}

function tokenDistribution(usage) {
  const {input, input_cache_hit: cached, input_cache_write: written, output} = usage || {};
  const chart = el("canvas");
  chart.width = 900;
  chart.height = 14;
  const uncached = input == null || cached == null ? null : BigInt(input) - BigInt(cached) - BigInt(written ?? 0);
  const parts = [["uncachedInput", uncached != null && uncached >= 0n ? uncached : null, 0], ["cachedInput", cached, 1],
    ...(written == null ? [] : [["inputCacheWrite", written, 3]]), ["output", output, 2]];
  const colors = ["#0958d9", "#91caff", "#546981", "#2f7c72"];
  const count = total(usage);
  const legend = box("token-legend", ...parts.map(([label, value, color]) =>
    box("legend-item", el("span", "", "legend-dot token-" + color), el("span", t(label)), el("strong", num(value)))));
  if (count == null || parts.some(([, value]) => value == null)) {
    return card(t("tokenDistribution"), legend, el("p", t("missingTokenBreakdown"), "muted"));
  }
  if (count === 0n) return card(t("tokenDistribution"), legend);
  let start = 0;
  const context = chart.getContext("2d");
  for (const [, value, color] of parts) {
    const width = Number(value) / Number(count) * chart.width;
    context.fillStyle = colors[color];
    context.fillRect(start, 0, width, chart.height);
    start += width;
  }
  chart.setAttribute("aria-hidden", "true");
  return card(t("tokenDistribution"), chart, legend);
}

function summaryRows(rows, showRouting) {
  return rows.map((record) => [
    time(record.started_unix_ms), link(record.request_id, "requests/" + record.request_id), record.model,
    box("stack", el("span", record.client), credentialSlot(record) ? el("small", credentialSlot(record)) : null), record.tenant,
    ...(showRouting ? [box("stack", el("span", endpointLabel(record.endpoint)),
      el("small", [record.node_id, record.config_revision == null ? null : `r${record.config_revision}`, record.upstream]
        .filter(Boolean).join(" · ") || "—"))] : []),
    tag(record.status ?? outcomeName(record.outcome), record.outcome === "success" ? "ok" : "bad"),
    num(total(record.usage)), duration(record.sse_first_event_seconds), duration(record.duration_seconds),
  ]);
}

function requestGrid(rows, showRouting = false) {
  return grid([t("time"), t("requestId"), t("model"), t("client"), t("tenant"), ...(showRouting ? [t("requestRouting")] : []),
    t("status"), t("totalTokens"), t("sseFirstEvent"), t("duration")], summaryRows(rows, showRouting));
}

function dailyUsageTrend(days, costs) {
  if (!days.length) return card(t("dailyUsageTrend"), el("p", t("empty"), "muted"));
  const tokens = (day) => BigInt(day.input_tokens) + BigInt(day.output_tokens);
  const measures = new Map([
    ["requests", {label: t("requests"), value: (day) => day.requests, format: num}],
    ["tokens", {label: t("totalTokens"), value: tokens, format: num}],
  ]);
  for (const {currency} of costs) {
    measures.set("cost:" + currency, {
      label: `${t("cost")} (${currency})`,
      value: (day) => day.cost_by_currency.find((row) => row.currency === currency)?.cost_micros ?? 0,
      format: (value) => `${amount(value)} ${currency}`,
    });
  }
  const measure = field("daily_measure", t("dailyUsageMeasure"), {
    value: "requests", choices: [...measures].map(([key, {label}]) => [key, label]),
  });
  const select = measure.querySelector("select");
  const plot = box("usage-trend");
  plot.setAttribute("aria-hidden", "true");
  const peak = el("p", null, "muted");
  const draw = () => {
    const {value, format} = measures.get(select.value);
    const values = days.map(value);
    const top = values.reduce((best, count, index) => count > values[best] ? index : best, 0);
    const max = Number(values[top]);
    plot.replaceChildren(...values.map((count, index) => {
      const bar = el("span", null, "usage-trend-bar");
      bar.style.height = `${max ? Number(count) / max * 100 : 0}%`;
      const column = box("usage-trend-column", bar);
      column.title = `${days[index].date} · ${format(count)}`;
      return column;
    }));
    peak.textContent = t("dailyUsagePeak", {date: days[top].date, value: format(values[top])});
    peak.hidden = max === 0;
  };
  select.addEventListener("change", draw);
  draw();

  const dates = box("usage-trend-dates muted", el("span", days[0].date),
    days.length > 1 ? el("span", days.at(-1).date) : null);
  const details = el("details");
  details.append(el("summary", t("dailyUsageDetails")),
    grid([t("referenceDateUtc"), t("requests"), t("totalTokens"), t("input"), t("cacheHitInput"), t("inputCacheWrite"), t("output"), t("cost")],
      days.map((day) => [
        day.date, num(day.requests), num(tokens(day)), num(day.input_tokens), num(day.input_cache_hit_tokens),
        num(day.input_cache_write_tokens), num(day.output_tokens),
        day.cost_by_currency.length ? box("stack", ...day.cost_by_currency.map(({currency, cost_micros}) =>
          el("span", `${amount(cost_micros)} ${currency}`))) : null,
      ])));
  return card(t("dailyUsageTrend"), box("usage-trend-toolbar", measure, peak), plot, dates, details);
}

export function operationPages(ctx) {
  let requestFilters = emptyRequestFilters();
  let reportWindow;
  let usageFilters = {period: "day", group_by: "tenant"};
  const refresh = () => button(t("refresh"), () => ctx.navigate());

  async function overview(view) {
    view.heading(t("overview"), refresh());
    const [summary, nodes] = await Promise.all([ctx.api("/overview"), ctx.refreshNodes()]);
    const bounds = {from_ms: summary.from_ms ?? Date.now() - 86400000, to_ms: summary.to_ms};
    const recent = await ctx.api("/logs" + queryString({limit: 8, outcome: "failed", ...bounds}));
    if (!view.current()) return;
    view.main.append(metrics([
      [t("requests24Hours"), num(summary.requests)],
      [t("success24Hours"), summary.requests ? num(Number(summary.success) / Number(summary.requests), {style: "percent", minimumFractionDigits: 1, maximumFractionDigits: 1}) : "—"],
      [t("sseFirstEventP95"), duration(summary.first_event_p95)],
      [t("sseFirstOutputP95"), duration(summary.first_output_p95)],
      [t("onlineNodes"), nodes.nodes.filter((item) => item.online).length],
    ]),
    summary.failures_by_outcome ? card(t("failuresByOutcome"), grid([t("outcome"), t("requestCount")],
      summary.failures_by_outcome.map(({outcome, requests}) => [
        link(outcomeName(outcome), "requests" + queryString({outcome, ...bounds})), num(requests),
      ]), t("noFailuresInWindow"))) : null,
    card(null, cardHead(t("recentFailures"), link(t("viewAllRequests"), "requests")), requestGrid(recent.logs)),
    card(null, cardHead(t("nodesAndConfiguration"), link(t("viewSystem"), "system")), nodeRollout(nodes)));
  }

  async function requests(view) {
    const [, id] = view.route.split("/");
    if (id) return requestDetail(view, id);
    const linkedOutcome = view.query.get("outcome");
    if (view.query.has("credential_ref")) {
      requestFilters = {...emptyRequestFilters(), client: view.query.get("client") || "", credential_ref: view.query.get("credential_ref")};
      reportWindow = null;
    } else if (linkedOutcome) {
      const from = Number(view.query.get("from_ms"));
      const to = Number(view.query.get("to_ms"));
      reportWindow = view.query.has("from_ms") && Number.isSafeInteger(from) && Number.isSafeInteger(to) &&
        from >= 0 && from < to && to <= 253402300799999 ? {from_ms: from, to_ms: to} : null;
      requestFilters = {...emptyRequestFilters(), outcome: linkedOutcome};
    }
    const applyFilters = (values) => {
      if (values.from || values.to) reportWindow = null;
      requestFilters = values;
      if (view.query.has("credential_ref") || linkedOutcome) history.replaceState(history.state, "", "#requests");
      ctx.navigate();
    };
    view.heading(t("requestsAndArchives"), refresh());
    const failedOutcomes = [...new Set([...limitOutcomes, ...Object.keys(outcomes), requestFilters.outcome])]
      .filter((outcome) => outcome && outcome !== "success" && outcome !== "failed");
    const filters = [
      ...[["client", t("client")], ["tenant", t("tenant")], ["model", t("model")]].map(([name, label]) => field(name, label, {value: requestFilters[name]})),
      field("credential_ref", t("credentialReference"), {value: requestFilters.credential_ref, placeholder: "env:ORBIGATE_CLIENT_KEY"}),
      field("node_id", t("node"), {value: requestFilters.node_id}),
      field("config_revision", t("requestConfigRevision"), {value: requestFilters.config_revision, pattern: "[1-9][0-9]*"}),
      field("endpoint", t("endpoint"), {value: requestFilters.endpoint, choices: [
        ["", t("all")], ...endpoints.map((endpoint) => [endpoint, endpointLabel(endpoint)]),
      ]}),
      field("attempted_upstream", t("attemptedUpstream"), {value: requestFilters.attempted_upstream}),
      field("attempt_status", t("upstreamAttemptStatus"), {value: requestFilters.attempt_status, pattern: "[1-9][0-9]{2}", placeholder: "503"}),
      field("attempt_outcome", t("upstreamAttemptOutcome"), {value: requestFilters.attempt_outcome, choices: [
        ["", t("all")], ...attemptOutcomes.map((outcome) => [outcome, outcomeName(outcome)]),
      ]}),
      field("skipped_upstream", t("skippedUpstream"), {value: requestFilters.skipped_upstream}),
      field("outcome", t("outcome"), {value: requestFilters.outcome, choices: [
        ["", t("all")], ["success", t("success")], ["failed", t("failedRequests")],
        ...failedOutcomes.map((outcome) => [outcome, outcomeName(outcome)]),
      ]}),
      field("from", t("startTime"), {type: "datetime-local", value: requestFilters.from}),
      field("to", t("endTime"), {type: "datetime-local", value: requestFilters.to}),
    ];
    const requestTable = box("stack");
    const status = el("p", "", "muted");
    const search = filterForm(filters, (data) => {
      applyFilters(Object.fromEntries(Object.keys(requestFilters).map((key) => [key, data.get(key).trim()])));
    });
    const requestId = filterForm([field("requestId", t("requestId"), {
      placeholder: t("pasteRequestId"), required: true,
      pattern: "[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}",
    })], (data) => { location.hash = "requests/" + data.get("requestId"); });
    requestId.querySelector("button").textContent = t("openDetails");
    requestId.querySelector("button").classList.remove("primary");
    search.append(button(t("clear"), () => { reportWindow = null; applyFilters(emptyRequestFilters()); }));
    const range = reportWindow ? el("p", t("reportWindow", {start: time(reportWindow.from_ms), end: time(reportWindow.to_ms)}), "muted") : null;
    view.main.append(card(t("searchRequests"), box("stack", range, search, requestId, status)), card(t("requestList"), requestTable));
    const {from, to, ...selected} = requestFilters;
    const bounds = reportWindow ?? {from_ms: from ? new Date(from).getTime() : null, to_ms: to ? new Date(to).getTime() : null};
    if (bounds.from_ms != null && bounds.to_ms != null && bounds.from_ms >= bounds.to_ms) {
      status.textContent = t("invalidTimeRange");
      return;
    }
    let records = [];
    async function load(cursor) {
      status.textContent = t("searching");
      try {
        const result = await ctx.api("/logs" + queryString({...selected, ...bounds, cursor, limit: 25}));
        if (!view.current()) return;
        records = records.concat(result.logs);
        requestTable.replaceChildren(requestGrid(records, true));
        if (result.next_cursor) {
          const next = button(t("loadMore"), async () => {
            next.disabled = true;
            try { await load(result.next_cursor); }
            finally { next.disabled = false; }
          });
          requestTable.append(box("actions", next));
        }
        status.textContent = "";
      } catch (error) {
        if (view.current()) status.textContent = error.message;
      }
    }
    await load();
  }

  async function requestDetail(view, id) {
    view.heading(t("requestDetails"), link(t("backToRequests"), "requests"), refresh());
    const path = requestPath(id);
    const [record, manifest] = await Promise.all([
      ctx.api(path),
      ctx.can("archive") ? ctx.api(path + "/exchange").catch((error) => {
        if (error.status === 404) return null;
        throw error;
      }) : null,
    ]);
    if (!view.current()) return;
    const usage = record.usage || {};
    const billing = record.billing;
    const countOnly = isTokenCountEndpoint(record.endpoint);
    view.main.append(card(null, box("actions request-id", tag(outcomeName(record.outcome), record.outcome === "success" ? "ok" : "bad"),
      el("code", record.request_id, "mono"), tag(record.stream ? "SSE" : "JSON")),
    metrics([[t("model"), record.model], [t("client"), record.client], [t("tenant"), record.tenant], [t("endpoint"), endpointLabel(record.endpoint)],
      [t("node"), record.node_id], [t("requestConfigRevision"), record.config_revision == null ? null : `r${record.config_revision}`],
      ...(record.session_affinity ? [[t("sessionAffinity"), t("enabled")]] : []),
      [t("clientCredential"), [credentialSlot(record), record.client_credential_ref].filter(Boolean).join(" · ") || "—"],
      [t("requestTime"), time(record.started_unix_ms)], [t("httpStatus"), record.status], [t("totalDuration"), duration(record.duration_seconds)],
      [t("sseFirstEvent"), duration(record.sse_first_event_seconds)],
      [t("sseFirstOutput"), duration(record.sse_first_output_seconds)]], "facts")),
    record.quota_denial ? quotaDenial(record.quota_denial) : null,
    record.traffic_denial ? trafficDenial(record.traffic_denial) : null,
    record.request_limit ? requestLimit(record.request_limit) : null,
    billing ? card(t("requestBilling"), metrics([
      [t("cost"), billing.status === "priced" ? `${billing.currency} ${billing.cost}` : t("settlementUnpriced")],
      [t("settlementDay"), billing.day],
    ])) : null,
    countOnly ? card(t("inputTokenCounting"), metrics([[t("countedInputTokens"), num(record.counted_input_tokens)]])) :
    card(t("tokenUsage"), metrics([[t("total"), num(total(usage))], [t("input"), num(usage.input)],
      [t("inputCacheHit"), num(usage.input_cache_hit)],
      ...(record.endpoint === "messages" ? [[t("inputCacheWrite"), num(usage.input_cache_write)]] : []),
      ...(usage.input_cache_write_1h == null ? [] : [[t("inputCacheWrite1h"), num(usage.input_cache_write_1h)]]),
      [t("output"), num(usage.output)]]),
    el("p", (record.usage_final ? t("finalUsage") : t("missingFinalUsage")) +
      (record.usage_event_limit ? " " + t("usageEventLimit") : ""), "muted")),
    countOnly ? null : tokenDistribution(usage), card(t("upstreamAttempts"), grid([t("attempt"), t("instance"), t("providerModelId"), t("upstreamRequestId"), t("httpStatus"), t("upstreamHeaderTime"), t("outcome")],
      (record.upstream_attempts || []).map((item, index) =>
        [index + 1, item.upstream, item.upstream_model, item.upstream_request_id, item.status, duration(item.header_seconds), outcomeName(item.outcome)]))),
    record.upstream_skips?.length ? card(t("skippedUpstreams"), grid([t("instance"), t("reason"), t("quotaRetryAfterSeconds")],
      record.upstream_skips.map(({upstream, reason, retry_after_seconds}) => [
        upstream, Object.hasOwn(skipReasons, reason) ? t(skipReasons[reason]) : reason, num(retry_after_seconds),
      ]))) : null);
    if (!manifest) {
      view.main.append(card(t("httpArchive"), el("p", t("archiveStatus", {state: archiveState(record.archive_state)}), "muted")));
      return;
    }
    const stages = manifest.stages || {};
    const attempts = manifest.upstream_attempts || record.upstream_attempts || [];
    const retries = Object.keys(stages).filter((leg) => !baseLegs.includes(leg)).sort((a, b) =>
      a.split("_").at(-1) - b.split("_").at(-1) || a.localeCompare(b));
    const rows = [...baseLegs.slice(0, -1), ...retries, "client_response"].map((leg) => {
      const stage = stages[leg];
      const head = stage?.http;
      const index = baseLegs.indexOf(leg);
      const title = index >= 0 ? t(legNames[index]) : t("archiveAttempt", {
        leg: t(legNames[leg.startsWith("upstream_request") ? 1 : 2]), number: leg.split("_").at(-1),
      });
      const hasBody = stage?.body_file && !manifest.bodies_expired_at;
      const upstreamLeg = /^upstream_(?:request|response)(?:_(\d+))?$/.exec(leg);
      const instance = upstreamLeg ? attempts[Number(upstreamLeg[1] || 1) - 1]?.upstream : null;
      return [title, instance, archiveState(stage?.state), head?.method_or_status, num(head?.bytes),
        head ? button(t("view"), () => inspectArchive(path, leg, title, head, hasBody), "text-button") : "—"];
    });
    view.main.append(card(t("httpArchive"),
      manifest.bodies_expired_at ? el("p", t("bodyRetentionExpired"), "muted") : null,
      grid([t("stage"), t("instance"), t("status"), t("methodOrStatus"), t("bytes"), t("actions")], rows)));
  }

  function trafficDenial({scope, counter_scope, metric, used, limit, retry_after_seconds}) {
    const scopes = {client: "client", client_model: "clientModelScope", tenant: "tenant",
      tenant_model: "tenantModelScope", global_model: "globalModelScope"};
    return card(t("trafficDenialDetails"), metrics([
      [t("scope"), t(scopes[scope])],
      [t("trafficLimitScope"), t(counter_scope === "cluster" ? "trafficScopeCluster" : "trafficScopeNode")],
      [t(metric === "rate" ? "tenantWindowRequests" : "tenantActiveRequests"), `${num(used)} / ${num(limit)}`],
      ...(retry_after_seconds == null ? [] : [[t("quotaRetryAfterSeconds"), num(retry_after_seconds)]]),
    ]));
  }

  function requestLimit({metric, limit, observed}) {
    const policies = {
      body_bytes: "requestBodyBytesLimit",
      output_tokens: "requestOutputTokenLimit",
      upstream_attempts: "upstreamAttemptLimit",
      json_duration_ms: "jsonDurationExceeded",
      json_response_bytes: "jsonResponseBytesLimit",
      request_upload_ms: "requestUploadTimeout",
      stream_duration_ms: "streamDurationExceeded",
      stream_first_output_ms: "streamFirstOutputTimeout",
      stream_output_idle_ms: "streamOutputIdleTimeout",
      stream_response_bytes: "streamResponseBytesLimit",
    };
    const display = (value) => metric.endsWith("_ms") ? duration(Number(value) / 1000)
      : num(typeof value === "string" ? BigInt(value) : value);
    const rows = [[t("requestLimitPolicy"), t(policies[metric] ?? metric)], [t("limit"), display(limit)]];
    if (observed != null) rows.push([t("observedLimitValue"), display(observed)]);
    return card(t("requestLimitDetails"), metrics(rows));
  }

  function quotaDenial({retry_after_seconds, rules}) {
    const formatInteger = (value) => num(BigInt(value));
    const blockingReasons = {
      request_budget_exceeds_limit: "quotaRequestBudgetExceedsLimit",
      settled_usage: "quotaBlockedBySettledUsage",
      pending_reservations: "quotaBlockedByReservations",
    };
    const rows = rules.map((rule) => {
      const number = t("numberedRule", {number: rule.rule + 1});
      const dimensions = [
        ["requests", t("requests"), rule.requests, num, formatInteger],
        ["tokens", tokenCategoryName(rule.token_category), rule.tokens, num, formatInteger],
        ["cost", `${t("cost")} ${rule.currency}`, rule.cost_micros, amount, String],
      ];
      return [
        rule.name ? `${rule.name} · ${number}` : number,
        box("stack", el("span", t(rule.period)), rule.balance ?
          el("small", `${rule.balance.window_start} → ${rule.balance.window_end}`) : null),
        t(rule.mode === "reserve" ? "quotaReserve" : rule.mode),
        box("stack", ...dimensions.filter(([, , limit]) => limit != null).map(([key, dimension, limit, formatLimit, formatBalance]) => {
          const balance = rule.balance?.[key];
          const formattedLimit = formatLimit(limit);
          if (!balance) return el("span", `${dimension} · ${formattedLimit}`);
          const snapshot = t("quotaBalance", {dimension, limit: formattedLimit,
            used: formatBalance(balance.used), reserved: formatBalance(balance.reserved)});
          const values = el("span", balance.requested == null ? snapshot : `${snapshot} · ${t("quotaRequested", {value: formatBalance(balance.requested)})}`);
          const reason = rule.balance.blocking_dimensions?.[key];
          return Object.hasOwn(blockingReasons, reason) ? box("stack", values, el("small", t(blockingReasons[reason]), "muted")) : values;
        })),
        num(rule.retry_after_seconds),
      ];
    });
    return card(t("quotaBlockingRules"), metrics([[t("quotaRetryAfterSeconds"), num(retry_after_seconds)]]),
      rows.length ? grid([t("rule"), t("periodUtc"), t("handling"), t("quotaDenialBalance"), t("quotaRetryAfterSeconds")], rows) : null);
  }

  function inspectArchive(path, leg, title, head, hasBody) {
    const route = path + "/bodies/" + leg;
    const headers = (list) => grid([t("name"), t("value")], (list || []).map(({name, value}) =>
      [name, typeof value === "string" ? value : JSON.stringify(value)]));
    const preview = el("pre", "", "code");
    preview.hidden = true;
    const actions = hasBody ? [
      [t("previewBody"), async () => {
        const response = await ctx.request(route);
        const reader = response.body.getReader();
        let remaining = 65536;
        const decoder = new TextDecoder();
        let output = "";
        try {
          while (remaining > 0) {
            const {done, value} = await reader.read();
            if (done) break;
            output += decoder.decode(value.subarray(0, remaining), {stream: true});
            remaining -= value.length;
          }
          output += decoder.decode();
        } finally { await reader.cancel(); }
        preview.textContent = output + (remaining <= 0 ? "\n\n" + t("previewLimit") : "");
        preview.hidden = false;
      }],
      [t("downloadBody"), async () => {
        const filename = path.split("/").at(-1) + "_" + leg + ".body";
        if (typeof window.showSaveFilePicker === "function") {
          const handle = await window.showSaveFilePicker({suggestedName: filename});
          const response = await ctx.request(route);
          await response.body.pipeTo(await handle.createWritable());
        } else {
          const response = await ctx.request(route);
          downloadBlob(await response.blob(), filename);
        }
      }, "primary"],
    ] : [];
    ctx.drawer(title, [metrics([[t("methodOrStatus"), head.method_or_status], [t("target"), head.target], [t("bytes"), num(head.bytes)]], "facts"),
      card(t("httpHeaders"), headers(head.headers)), head.trailers?.length ? card(t("httpTrailers"), headers(head.trailers)) : null, preview],
    null, {secondary: actions});
  }

  async function usage(view) {
    view.heading(t("usageAndCost"), refresh());
    const config = ctx.active.config;
    const tenants = Object.keys(config.access?.tenants || {}).sort();
    const clients = config.access?.clients || [];
    const tenant = usageFilters.tenant;
    const clientOptions = (scope) => clients.filter((item) => !scope || item.tenant === scope).map((item) => item.name);
    const filters = filterForm([
      field("tenant", t("tenant"), {value: tenant, placeholder: t("allTenants"), suggestions: tenants}),
      field("client", t("client"), {value: usageFilters.client, placeholder: t("allClients"),
        suggestions: clientOptions(tenant)}),
      field("model", t("model"), {value: usageFilters.model, placeholder: t("allModels")}),
      field("period", t("periodUtc"), {value: usageFilters.period, choices: calendarPeriods.map((period) => [period, t(period)])}),
      field("at", t("referenceDateUtc"), {value: usageFilters.at, type: "date"}),
      field("group_by", t("groupUsageBy"), {value: usageFilters.group_by,
        choices: [["tenant", t("tenant")], ["model", t("model")], ["client", t("client")], ["client_model", t("clientModelScope")]]}),
      field("sort_by", t("sortUsageBy"), {value: usageFilters.sort_by ?? "name",
        choices: [["name", t("name")], ["requests", t("sortUsageRequests")], ["tokens", t("sortUsageTokens")],
          ["cost", t("sortUsageCost")]]}),
    ], (data) => {
      usageFilters = Object.fromEntries(
        ["tenant", "client", "model", "period", "at", "group_by", "sort_by"].map((name) => [name, data.get(name).trim()]),
      );
      ctx.navigate();
    });
    filters.elements.namedItem("tenant").addEventListener("change", (event) => {
      const client = filters.elements.namedItem("client");
      client.value = "";
      client.list.replaceChildren(...clientOptions(event.target.value).map((name) => new Option(name, name)));
    });
    view.main.append(card(t("reportScope"), filters));
    const {at, ...selected} = usageFilters;
    const atMs = at ? Date.parse(at) : null;
    const daily = selected.period !== "day";
    const {usage: rows, cost_by_currency: costs, daily_usage: days, window_start: start, window_end: end} = await ctx.api("/usage" +
      queryString({...selected, tenant, at_ms: atMs, daily: daily ? true : null}));
    if (!view.current()) return;
    const group = selected.group_by;
    const byTenant = group === "tenant";
    const byClient = group === "client" || group === "client_model";
    const byModel = group === "model" || group === "client_model";
    const sum = (key) => rows.reduce((value, row) => value + BigInt(row[key] || 0), 0n);
    const cacheWritesReported = sum("cache_write_eligible_requests") - sum("missing_cache_write_requests");
    view.main.append(card(t("periodUsage"), el("p", t("usageDateRange", {start, end}), "muted"),
      metrics([[t("requestCount"), num(sum("requests"))], [t("totalTokens"), num(sum("input_tokens") + sum("output_tokens"))],
        [t("input"), num(sum("input_tokens"))], [t("cacheHitInput"), num(sum("input_cache_hit_tokens"))],
        [t("inputCacheWrite"), num(cacheWritesReported > 0n ? sum("input_cache_write_tokens") : null)],
        [t("output"), num(sum("output_tokens"))]])));
    if (costs?.length) {
      view.main.append(card(t("costByCurrency"), metrics(costs.map((row) => [row.currency, amount(row.cost_micros)]))));
    }
    if (days) view.main.append(dailyUsageTrend(days, costs ?? []));
    const download = button(t("downloadUsageCsv"), async () => {
      download.disabled = true;
      try {
        const response = await ctx.request("/usage.csv" + queryString({...selected, tenant, at_ms: atMs ?? Date.parse(start)}));
        const csv = new Blob(["\ufeff", await response.blob()], {type: "text/csv;charset=utf-8"});
        downloadBlob(csv, `orbigate-usage-${start}.csv`);
      } catch (error) {
        ctx.notify(error.message, true);
      } finally {
        download.disabled = false;
      }
    });
    view.main.append(card(null, cardHead(t("usageBreakdown"), download), grid([
      ...(byTenant ? [t("tenant")] : []), ...(byClient ? [t("client")] : []), ...(byModel ? [t("model")] : []),
      t("requests"), t("totalTokens"), t("input"), t("cacheHitInput"), t("inputCacheWrite"), t("output"), t("currency"), t("cost"),
      t("billedUnbilled"), t("missingUsageCategories"), t("interruptedSse"),
    ], rows.map((row) => [
      ...(byTenant ? [row.tenant ?? t("unassignedClients")] : []), ...(byClient ? [row.client] : []), ...(byModel ? [row.model] : []),
      num(row.requests), num(BigInt(row.input_tokens) + BigInt(row.output_tokens)),
      num(row.input_tokens), num(row.input_cache_hit_tokens),
      box("stack", el("span", num(row.input_cache_write_tokens)), row.cache_write_eligible_requests > 0 ?
        el("small", t("cacheWriteCoverage", {reported: num(BigInt(row.cache_write_eligible_requests) - BigInt(row.missing_cache_write_requests)),
          eligible: num(row.cache_write_eligible_requests)})) : null),
      num(row.output_tokens), row.currency,
      row.priced_requests > 0 ? amount(row.cost_micros) : "—",
      `${num(row.priced_requests)} / ${num(row.unpriced_requests)}`,
      [row.missing_input_requests, row.missing_cache_hit_requests, row.missing_output_requests].map(num).join(" / "),
      num(row.interrupted_stream_requests),
    ]))));
  }

  const settingsLabels = {
    listen: "inferenceListen", admin_listen: "adminListen", metrics_listen: "metricsListen", log_level: "logLevel",
    shutdown_timeout_secs: "shutdownTimeout", archive_dir: "archiveDirectory", archive_retention_days: "localArchiveRetention",
    archive_max_bytes: "localArchiveLimit", log_retention_days: "databaseLogRetention",
    body_retention_days: "databaseBodyRetention", config_sync_interval_secs: "configSyncInterval",
    require_current_revision: "requireCurrentRevision",
    trusted_proxy_cidrs: "trustedProxyCidrs",
  };

  function settingsEditor(settings) {
    const optional = ["metrics_listen", "archive_dir", "log_retention_days", "body_retention_days"];
    const inputs = Object.entries(settingsLabels).map(([name, label]) => name === "require_current_revision" ? field(name, t(label), {
      value: settings[name] ? "on" : "off", choices: [["off", t("disabled")], ["on", t("enabled")]],
      help: t("requireCurrentRevisionHelp"),
    }) : name === "trusted_proxy_cidrs" ? field(name, t(label), {
      value: (settings[name] || []).join(", "), help: t("trustedProxyCidrsHelp"),
    }) : field(name, t(label), {
      value: settings[name], required: !optional.includes(name),
      pattern: /_(secs|days|bytes)$/.test(name) ? "[0-9]+" : undefined,
    }));
    ctx.drawer(t("editCurrentNodeSettings"), [...inputs, el("p", t("nodeRestartInstructions"), "muted")],
      async (form) => {
        const data = read(form);
        const settings = Object.fromEntries(Object.keys(settingsLabels).map((key) => {
          const value = data.get(key).trim();
          if (key === "require_current_revision") return [key, value === "on"];
          if (key === "trusted_proxy_cidrs") return [key, value.split(/[,，]/).map((cidr) => cidr.trim()).filter(Boolean)];
          if (/_secs$|_days$|_bytes$/.test(key)) return [key, value ? BigInt(value) : null];
          return [key, value || null];
        }));
        await ctx.request("/system", {method: "PUT", data: settings});
        ctx.closeDrawer();
        await ctx.navigate();
        ctx.notify(t("nodeSettingsSaved"));
      }, {label: t("saveNodeSettings")});
  }

  async function system(view) {
    view.heading(t("systemAndNodes"), refresh());
    const owner = ctx.can("owner");
    const [nodes, settings, operators, audit] = await Promise.all([
      ctx.refreshNodes(), ctx.api("/system"), owner ? ctx.api("/operators") : null, owner ? ctx.api("/audit") : null,
    ]);
    if (!view.current()) return;
    const edit = button(t("editNodeSettings"), () => settingsEditor(settings.pending || settings.active), "primary");
    edit.disabled = !settings.editable;
    const discard = settings.pending ? button(t("discardPendingSettings"), () => ctx.drawer(t("discardPendingSettings"),
      [el("p", t("discardPendingSettingsHelp"))], async () => {
        await ctx.request("/system/pending", {method: "DELETE"});
        ctx.closeDrawer();
        await ctx.navigate();
      }, {label: t("confirmDiscard")})) : null;
    const settingValue = (snapshot, key) => {
      if (!snapshot) return null;
      if (key === "require_current_revision") return t(snapshot[key] ? "enabled" : "disabled");
      if (key === "trusted_proxy_cidrs") return snapshot[key]?.join(", ") || t("disabled");
      return snapshot[key];
    };
    view.main.append(card(t("clusterNodes"), nodeRollout(nodes)), card(null, cardHead(t("currentNodeSettings"), owner ? edit : null, owner ? discard : null),
      settings.failure ? el("p", t("nodeSettingsStartFailed"), "notice error") : null,
      settings.pending ? el("p", t("settingsAwaitRestart"), "notice") : null,
      settings.editable ? null : el("p", t("settingsStorageRequired"), "muted"),
      grid([t("setting"), t("activeValue"), t("pendingRestart")], Object.entries(settingsLabels).map(([key, label]) =>
        [t(label), settingValue(settings.active, key), settingValue(settings.pending, key)]))));
    if (owner) {
      view.main.append(card(null, cardHead(t("operatorAccounts"), button(t("addOperator"), addOperator, "primary")),
        grid([t("name"), t("operatorRole"), t("status"), t("actions")], operators.operators.map((operator) => [
          operator.name, t(roles.find(([role]) => role === operator.role)[1]),
          tag(operator.disabled ? t("retired") : t("available"), operator.disabled ? "" : "ok"),
          operator.disabled ? null : button(t("revokeOperator"), () => ctx.drawer(t("revokeOperator"),
            [el("p", t("revokeOperatorHelp", {name: operator.name}))], async () => {
              await ctx.request("/operators/" + encodeURIComponent(operator.id), {method: "DELETE"});
              ctx.closeDrawer();
              await ctx.navigate();
            }, {label: t("revokeOperator")}), "text-button danger"),
        ]))),
        card(t("adminAudit"), grid([t("time"), t("operator"), t("actions"), t("auditSubject"), t("httpStatus")],
          audit.events.map((event) => [
            time(Date.parse(event.occurred_at)), event.actor,
            Object.hasOwn(auditActions, event.action) ? t(auditActions[event.action]) : event.action,
            event.action === "quota.reservation.release" && event.details
              ? box("stack", el("code", event.subject, "mono"), el("small", event.details.reason)) : event.subject,
            event.status ?? t("auditPending"),
          ]))));
    }
  }

  function addOperator() {
    ctx.drawer(t("addOperator"), [
      field("name", t("name"), {required: true}),
      field("role", t("operatorRole"), {choices: roles.map(([role, label]) => [role, t(label)]), required: true}),
      el("p", t("operatorRolesHelp"), "muted"),
    ], async (form, feedback, body) => {
      const input = read(form);
      const {key} = await ctx.api("/operators", {method: "POST", data: {name: input.get("name"), role: input.get("role")}});
      form.querySelector('button[type="submit"]').remove();
      body.replaceChildren(feedback, el("p", t("operatorKeyHelp")), el("pre", key, "code"),
        button(t("copyKey"), async () => {
          try { await navigator.clipboard.writeText(key); ctx.notify(t("keyCopied"), false, feedback); }
          catch { ctx.notify(t("copyFailed"), true, feedback); }
        }),
        button(t("done"), () => { ctx.closeDrawer(); ctx.navigate(); }, "primary"));
    }, {label: t("addOperator")});
  }

  return {overview, requests, usage, system};
}

export function nodeRollout({current, nodes, published_revision, sampled_at_ms}) {
  const states = {
    applied: ["configurationApplied", "ok"],
    pending: ["configurationPending", "warn"],
    blocked: ["configurationError", "bad"],
    offline: ["offline", "bad"],
  };
  return box("stack",
    box("actions",
      published_revision == null ? null : tag(t("latestPublishedRevision", {revision: published_revision}), "info"),
      el("span", t("tenantTrafficSampledAt", {time: time(sampled_at_ms)}), "muted")),
    grid([t("node"), t("status"), t("activeRevision"), t("blockedRevision"), t("lastHeartbeat")], nodes.map((node) => {
      const [label, tone] = states[node.config_status];
      return [
        node.id === current ? t("currentNode", {node: node.id}) : node.id,
        tag(t(label), tone), "r" + node.revision,
        node.blocked_revision ? "r" + node.blocked_revision : "—", time(node.last_seen_ms),
      ];
    })));
}
