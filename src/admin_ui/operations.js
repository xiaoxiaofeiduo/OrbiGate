import {el, box, button, tag, card, cardHead, grid, field, read, metrics, amount, time, duration} from "/admin/components.js";

import {t, calendarPeriods, endpointName as protocolName, isTokenCountEndpoint, formatNumber as num} from "/admin/i18n.js";
const states = {complete: "complete", partial: "partial", not_attempted: "notAttempted", not_observed: "notObserved",
  not_received: "notReceived", disabled: "disabled", expired: "expired", unavailable: "unavailable",
  queued: "archiveQueued", metadata_only: "metadataOnly", failed: "archiveFailed"};
const baseLegs = ["client_request", "upstream_request", "upstream_response", "client_response"];
const legNames = ["clientRequest", "upstreamRequest", "upstreamResponse", "clientResponse"];
const roles = [["viewer", "roleViewer"], ["editor", "roleEditor"], ["archive", "roleArchive"], ["credentials", "roleCredentials"]];
const auditActions = {
  "operator.create": "addOperator", "operator.revoke": "revokeOperator", "config.publish": "publishNewRevision",
  "credential.create": "addCredential", "credential.revoke": "retireCredential", "archive.manifest": "readArchiveManifest",
  "archive.body": "readArchiveBody", "node.stage": "saveNodeSettings", "node.discard": "discardPendingSettings",
  "upstream.probe": "upstreamProbe",
};
const outcomes = {
  success: "success", upstream_timeout: "upstreamTimeout",
  client_cancelled: "clientCancelled", stream_truncated: "incompleteStream",
  unauthenticated: "unauthenticated", forbidden: "forbidden", upstream_4xx: "upstream4xx",
  client_credential_expired: "clientCredentialExpired",
  upstream_5xx: "upstream5xx", client_error: "clientError", gateway_error: "gatewayError",
  stream_timeout: "streamTimeout", upstream_stream_error: "upstreamStreamError",
  stream_duration_exceeded: "streamDurationExceeded",
  stream_first_output_timeout: "streamFirstOutputTimeout",
  upstream_incomplete: "upstreamIncomplete", quota_limited: "quotaLimited", rate_limited: "rateLimited",
  concurrency_limited: "concurrencyLimited", upstreams_unavailable: "serviceUnavailableOutcome",
  upstreams_busy: "upstreamCapacityReached",
  upstreams_paused: "upstreamsPaused",
  upstream_rate_limited: "upstreamRateLimit",
  upstreams_rate_limited: "upstreamsRateLimited",
  quota_unavailable: "quotaUnavailable", upstream_invalid_response: "invalidUpstreamResponse",
  upstream_connect_error: "upstreamConnectError", upstream_transport_error: "upstreamTransportError",
  request_body_limit_exceeded: "requestBodyLimitExceeded",
  output_token_limit_required: "outputTokenLimitRequired",
  invalid_output_token_limit: "invalidOutputTokenLimit",
  output_token_limit_exceeded: "outputTokenLimitExceeded",
  model_protocol_denied: "modelProtocolDenied",
  client_suspended: "trafficPaused", tenant_suspended: "trafficTenantPaused",
  upstream_policy_denied: "upstreamPolicyDenied",
  model_rate_limited: "modelRateLimited",
  model_concurrency_limited: "modelConcurrencyLimited",
  tenant_rate_limited: "tenantRateLimited",
  tenant_concurrency_limited: "tenantConcurrencyLimited",
  tenant_model_rate_limited: "tenantModelRateLimited",
  tenant_model_concurrency_limited: "tenantModelConcurrencyLimited",
  traffic_state_unavailable: "trafficStateUnavailable",
  token_count_unavailable: "tokenCountUnavailable",
};
const outcomeName = (name) => Object.hasOwn(outcomes, name) ? t(outcomes[name]) : name;
const limitOutcomes = ["client_suspended", "tenant_suspended", "client_credential_expired", "stream_duration_exceeded", "stream_first_output_timeout", "request_body_limit_exceeded", "output_token_limit_required", "invalid_output_token_limit",
  "output_token_limit_exceeded", "rate_limited", "concurrency_limited", "quota_limited", "model_protocol_denied",
  "model_rate_limited", "model_concurrency_limited", "tenant_rate_limited", "tenant_concurrency_limited", "upstreams_busy", "upstreams_paused",
  "tenant_model_rate_limited", "tenant_model_concurrency_limited",
  "traffic_state_unavailable", "token_count_unavailable", "upstream_policy_denied", "upstream_rate_limited", "upstreams_rate_limited"];
const total = (usage) => usage?.input == null || usage.output == null ? null : BigInt(usage.input) + BigInt(usage.output);
const archiveState = (state) => Object.hasOwn(states, state) ? t(states[state]) : state || "—";
const requestPath = (id) => "/logs/" + encodeURIComponent(id);
const credentialSlot = (record) => record.client_credential_slot === "primary" ? t("primaryCredential")
  : record.client_credential_slot === "rotation" ? t("rotationCredential") : null;
const emptyRequestFilters = () => ({
  client: "", credential_ref: "", tenant: "", model: "", outcome: "",
  node_id: "", config_revision: "", attempted_upstream: "", endpoint: "", from: "", to: "",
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
  const {input, input_cache_hit: cached, output} = usage || {};
  const chart = el("canvas");
  chart.width = 900;
  chart.height = 14;
  const values = [input == null || cached == null || cached > input ? null : BigInt(input) - BigInt(cached), cached, output];
  const labels = [t("uncachedInput"), t("cachedInput"), t("output")];
  const colors = ["#0958d9", "#91caff", "#546981"];
  const count = total(usage);
  const legend = box("token-legend", ...labels.map((label, index) =>
    box("legend-item", el("span", "", "legend-dot token-" + index), el("span", label), el("strong", num(values[index])))));
  if (count == null || values.some((value) => value == null)) {
    return card(t("tokenDistribution"), legend, el("p", t("missingTokenBreakdown"), "muted"));
  }
  if (count === 0n) return card(t("tokenDistribution"), legend);
  let start = 0;
  const context = chart.getContext("2d");
  for (let i = 0; i < values.length; i++) {
    const width = Number(values[i]) / Number(count) * chart.width;
    context.fillStyle = colors[i];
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

export function operationPages(ctx) {
  let requestFilters = emptyRequestFilters();
  let usageFilters = {period: "day"};
  const refresh = () => button(t("refresh"), () => ctx.navigate());

  async function overview(view) {
    view.heading(t("overview"), refresh());
    const [summary, recent, nodes] = await Promise.all([
      ctx.api("/overview"), ctx.api("/logs" + queryString({limit: 8, outcome: "failed", from_ms: Date.now() - 86400000})),
      ctx.refreshNodes(),
    ]);
    if (!view.current()) return;
    view.main.append(metrics([
      [t("requests24Hours"), num(summary.requests)],
      [t("success24Hours"), summary.requests ? num(Number(summary.success) / Number(summary.requests), {style: "percent", minimumFractionDigits: 1, maximumFractionDigits: 1}) : "—"],
      [t("sseFirstEventP95"), duration(summary.first_event_p95)],
      [t("onlineNodes"), nodes.nodes.filter((item) => item.online).length],
    ]), card(null, cardHead(t("recentFailures"), link(t("viewAllRequests"), "requests")), requestGrid(recent.logs)),
    card(null, cardHead(t("nodesAndConfiguration"), link(t("viewSystem"), "system")), nodeGrid(nodes)));
  }

  async function requests(view) {
    const [, id] = view.route.split("/");
    if (id) return requestDetail(view, id);
    if (view.query.has("credential_ref")) {
      requestFilters = {...emptyRequestFilters(), client: view.query.get("client") || "", credential_ref: view.query.get("credential_ref")};
    }
    const applyFilters = (values) => {
      requestFilters = values;
      if (view.query.has("credential_ref")) history.replaceState(history.state, "", "#requests");
      ctx.navigate();
    };
    view.heading(t("requestsAndArchives"), refresh());
    const filters = [
      ...[["client", t("client")], ["tenant", t("tenant")], ["model", t("model")]].map(([name, label]) => field(name, label, {value: requestFilters[name]})),
      field("credential_ref", t("credentialReference"), {value: requestFilters.credential_ref, placeholder: "env:ORBIGATE_CLIENT_KEY"}),
      field("node_id", t("node"), {value: requestFilters.node_id}),
      field("config_revision", t("requestConfigRevision"), {value: requestFilters.config_revision, pattern: "[1-9][0-9]*"}),
      field("endpoint", t("endpoint"), {value: requestFilters.endpoint, choices: [
        ["", t("all")], ...endpoints.map((endpoint) => [endpoint, endpointLabel(endpoint)]),
      ]}),
      field("attempted_upstream", t("attemptedUpstream"), {value: requestFilters.attempted_upstream}),
      field("outcome", t("outcome"), {value: requestFilters.outcome, choices: [
        ["", t("all")], ["success", t("success")], ["failed", t("failedRequests")],
        ...limitOutcomes.map((outcome) => [outcome, outcomeName(outcome)]),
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
    search.append(button(t("clear"), () => applyFilters(emptyRequestFilters())));
    view.main.append(card(t("searchRequests"), box("stack", search, requestId, status)), card(t("requestList"), requestTable));
    const {from, to, ...selected} = requestFilters;
    const bounds = {from_ms: from ? new Date(from).getTime() : null, to_ms: to ? new Date(to).getTime() : null};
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
    const countOnly = isTokenCountEndpoint(record.endpoint);
    view.main.append(card(null, box("actions request-id", tag(outcomeName(record.outcome), record.outcome === "success" ? "ok" : "bad"),
      el("code", record.request_id, "mono"), tag(record.stream ? "SSE" : "JSON")),
    metrics([[t("model"), record.model], [t("client"), record.client], [t("tenant"), record.tenant], [t("endpoint"), endpointLabel(record.endpoint)],
      [t("node"), record.node_id], [t("requestConfigRevision"), record.config_revision == null ? null : `r${record.config_revision}`],
      [t("clientCredential"), [credentialSlot(record), record.client_credential_ref].filter(Boolean).join(" · ") || "—"],
      [t("requestTime"), time(record.started_unix_ms)], [t("httpStatus"), record.status], [t("totalDuration"), duration(record.duration_seconds)],
      [t("sseFirstEvent"), duration(record.sse_first_event_seconds)]], "facts")),
    countOnly ? card(t("inputTokenCounting"), metrics([[t("countedInputTokens"), num(record.counted_input_tokens)]])) :
    card(t("tokenUsage"), metrics([[t("total"), num(total(usage))], [t("input"), num(usage.input)],
      [t("inputCacheHit"), num(usage.input_cache_hit)], [t("output"), num(usage.output)]]),
    el("p", (record.usage_final ? t("finalUsage") : t("missingFinalUsage")) +
      (record.usage_event_limit ? " " + t("usageEventLimit") : ""), "muted")),
    countOnly ? null : tokenDistribution(usage), card(t("upstreamAttempts"), grid([t("attempt"), t("instance"), t("providerModelId"), t("upstreamRequestId"), t("httpStatus"), t("upstreamHeaderTime"), t("outcome")],
      (record.upstream_attempts || []).map((item, index) =>
        [index + 1, item.upstream, item.upstream_model, item.upstream_request_id, item.status, duration(item.header_seconds), outcomeName(item.outcome)]))));
    if (!manifest) {
      view.main.append(card(t("httpArchive"), el("p", t("archiveStatus", {state: archiveState(record.archive_state)}), "muted")));
      return;
    }
    const stages = manifest.stages || {};
    const retries = Object.keys(stages).filter((leg) => !baseLegs.includes(leg)).sort((a, b) =>
      a.split("_").at(-1) - b.split("_").at(-1) || a.localeCompare(b));
    const rows = [...baseLegs, ...retries].map((leg) => {
      const stage = stages[leg];
      const head = stage?.http;
      const index = baseLegs.indexOf(leg);
      const title = index >= 0 ? t(legNames[index]) : t("archiveAttempt", {
        leg: t(legNames[leg.startsWith("upstream_request") ? 1 : 2]), number: leg.split("_").at(-1),
      });
      const hasBody = stage?.body_file && !manifest.bodies_expired_at;
      return [title, archiveState(stage?.state), head?.method_or_status, num(head?.bytes),
        head ? button(t("view"), () => inspectArchive(path, leg, title, head, hasBody), "text-button") : "—"];
    });
    view.main.append(card(t("httpArchive"),
      manifest.bodies_expired_at ? el("p", t("bodyRetentionExpired"), "muted") : null,
      grid([t("stage"), t("status"), t("methodOrStatus"), t("bytes"), t("actions")], rows)));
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
          const url = URL.createObjectURL(await response.blob());
          const download = el("a");
          Object.assign(download, {href: url, download: filename});
          download.click();
          setTimeout(() => URL.revokeObjectURL(url), 1000);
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
    const tenant = usageFilters.tenant || tenants[0];
    const filters = filterForm([
      field("tenant", t("tenant"), {value: tenant, suggestions: tenants, required: true}),
      field("client", t("client"), {value: usageFilters.client, placeholder: t("allClients"),
        suggestions: clients.filter((item) => item.tenant === tenant).map((item) => item.name)}),
      field("model", t("model"), {value: usageFilters.model, placeholder: t("allModels")}),
      field("period", t("periodUtc"), {value: usageFilters.period, choices: calendarPeriods.map((period) => [period, t(period)])}),
      field("at", t("referenceDateUtc"), {value: usageFilters.at, type: "date"}),
    ], (data) => {
      usageFilters = Object.fromEntries(["tenant", "client", "model", "period", "at"].map((name) => [name, data.get(name).trim()]));
      ctx.navigate();
    });
    filters.elements.namedItem("tenant").addEventListener("change", (event) => {
      const client = filters.elements.namedItem("client");
      client.value = "";
      client.list.replaceChildren(...clients.filter((item) => item.tenant === event.target.value)
        .map((item) => new Option(item.name, item.name)));
    });
    view.main.append(card(t("reportScope"), filters));
    if (!tenant) {
      view.main.append(card(null, el("p", t("publishTenantFirst"), "muted")));
      return;
    }
    const {at, ...selected} = usageFilters;
    const {usage: rows, window_start: start, window_end: end} = await ctx.api("/usage" +
      queryString({...selected, tenant, at_ms: at ? Date.parse(at) : null}));
    if (!view.current()) return;
    const sum = (key) => rows.reduce((value, row) => value + BigInt(row[key] || 0), 0n);
    view.main.append(card(t("periodUsage"), el("p", t("usageDateRange", {start, end}), "muted"),
      metrics([[t("requestCount"), num(sum("requests"))], [t("totalTokens"), num(sum("input_tokens") + sum("output_tokens"))],
        [t("input"), num(sum("input_tokens"))], [t("cacheHitInput"), num(sum("input_cache_hit_tokens"))], [t("output"), num(sum("output_tokens"))]])),
    card(t("modelAndCurrency"), grid([t("model"), t("requests"), t("input"), t("cacheHitInput"), t("output"), t("cost"), t("billedUnbilled"),
      t("missingUsageCategories"), t("interruptedSse")], rows.map((row) => [
      row.model, num(row.requests), num(row.input_tokens), num(row.input_cache_hit_tokens), num(row.output_tokens),
      row.currency && row.priced_requests > 0 ? `${amount(row.cost_micros)} ${row.currency}` : "—",
      `${num(row.priced_requests)} / ${num(row.unpriced_requests)}`,
      [row.missing_input_requests, row.missing_cache_hit_requests, row.missing_output_requests].map(num).join(" / "),
      num(row.interrupted_stream_requests),
    ]))));
  }

  function nodeGrid(result) {
    return grid([t("node"), t("status"), t("activeRevision"), t("blockedRevision"), t("lastHeartbeat")], result.nodes.map((node) => [
      node.id === result.current ? t("currentNode", {node: node.id}) : node.id,
      tag(node.online ? node.blocked_revision ? t("configurationError") : t("online") : t("offline"),
        node.online && !node.blocked_revision ? "ok" : "bad"), "r" + node.revision,
      node.blocked_revision ? "r" + node.blocked_revision : "—", time(node.last_seen_ms),
    ]));
  }

  const settingsLabels = {
    listen: "inferenceListen", admin_listen: "adminListen", metrics_listen: "metricsListen", log_level: "logLevel",
    shutdown_timeout_secs: "shutdownTimeout", archive_dir: "archiveDirectory", archive_retention_days: "localArchiveRetention",
    archive_max_bytes: "localArchiveLimit", log_retention_days: "databaseLogRetention",
    body_retention_days: "databaseBodyRetention", config_sync_interval_secs: "configSyncInterval",
  };

  function settingsEditor(settings) {
    const optional = ["metrics_listen", "archive_dir", "log_retention_days", "body_retention_days"];
    const inputs = Object.entries(settingsLabels).map(([name, label]) => field(name, t(label), {
      value: settings[name], required: !optional.includes(name),
      pattern: /_(secs|days|bytes)$/.test(name) ? "[0-9]+" : undefined,
    }));
    ctx.drawer(t("editCurrentNodeSettings"), [...inputs, el("p", t("nodeRestartInstructions"), "muted")],
      async (form) => {
        const data = read(form);
        const settings = Object.fromEntries(Object.keys(settingsLabels).map((key) => {
          const value = data.get(key).trim();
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
    view.main.append(card(t("clusterNodes"), nodeGrid(nodes)), card(null, cardHead(t("currentNodeSettings"), owner ? edit : null, owner ? discard : null),
      settings.failure ? el("p", t("nodeSettingsStartFailed"), "notice error") : null,
      settings.pending ? el("p", t("settingsAwaitRestart"), "notice") : null,
      settings.editable ? null : el("p", t("settingsStorageRequired"), "muted"),
      grid([t("setting"), t("activeValue"), t("pendingRestart")], Object.entries(settingsLabels).map(([key, label]) =>
        [t(label), settings.active[key], settings.pending?.[key]]))));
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
            event.subject, event.status ?? t("auditPending"),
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
