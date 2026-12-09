import {
  el, box, button, tag, card, cardHead, grid, field, choices, read, integer, micros, amount, duration, metrics, time, utcDateTime,
} from "/admin/components.js";

import {t, calendarPeriods, endpointName, formatNumber, formatList, tokenCategories, tokenCategoryName, translatedOptions} from "/admin/i18n.js";

const protocols = [["chat_completions", "Chat Completions"], ["responses", "Responses"], ["messages", "Messages"]];
const periods = calendarPeriods.map((period) => [period, period]);
const defaults = {max_attempts: 1, consecutive_failures: null, cooldown_secs: 30};
const quotaModes = [["observe", "observe"], ["enforce", "enforce"], ["reserve", "quotaReserve"]];
const aggregations = [["total", "combined"], ["per_client", "quotaPerClient"], ["per_model", "quotaPerModel"],
  ["per_client_model", "quotaPerClientModel"], ["each", "each"]];
const circuitStates = {
  disabled: ["healthEjectionDisabled", ""], available: ["available", "ok"], cooldown: ["healthEjected", "bad"],
  awaiting_probe: ["healthAwaitingProbe", "warn"], awaiting_request: ["healthAwaitingRequest", "warn"],
  probing: ["healthProbing", "info"],
};
const words = (items, value) => t(items.find(([id]) => id === value)?.[1] ?? value);
const sources = (config) => config.upstream ? [config.upstream] : config.upstreams || [];
const sourceName = (source) => source.name || t("defaultInstance");
const sourceModels = (source) => source.model ? [source.model] : source.models || [];
const providerModel = (source, model) => Object.hasOwn(source.model_aliases || {}, model) ? source.model_aliases[model] : model;
const modelPriority = (source, model) => Object.hasOwn(source.model_priorities || {}, model) ? source.model_priorities[model] : source.priority ?? 0;
const modelWeight = (source, model) => Object.hasOwn(source.model_weights || {}, model) ? source.model_weights[model] : source.weight ?? 1;
const modelNames = (value) => value.split(/[,，\n]/).map((name) => name.trim()).filter(Boolean);
const models = (config) => [...new Set(sources(config).flatMap(sourceModels))].sort();
const upstreamChoices = (config, model, current = []) => {
  const names = sources(config).filter((source) => sourceModels(source).includes(model)).map((source) => source.name || "default");
  return [...new Set([...names, ...current])].map((name) => [name, name === "default" ? t("defaultInstance") : name]);
};
const list = (items) => items?.length ? formatList(items) : t("all");
const tenantPaused = (config, name) => {
  const tenants = config.access?.tenants || {};
  return name != null && Object.hasOwn(tenants, name) && tenants[name].suspended === true;
};
const clientTrafficStatus = (config, client) => !client ? "trafficUnpublished"
  : tenantPaused(config, client.tenant) ? "trafficTenantPaused"
  : client.suspended ? "trafficPaused" : "trafficEnabled";
const digits = (name, label, value, required = false, help) =>
  field(name, label, {value, pattern: "[0-9]+", required, help});
const modelRequestFields = [
  ["max_output_tokens", "requestOutputTokenLimit"],
  ["max_stream_duration_secs", "streamDurationLimit"],
  ["max_stream_first_output_secs", "streamFirstOutputLimit"],
];
const tenantRequestFields = [["max_request_body_bytes", "requestBodyBytesLimit"], ...modelRequestFields];

function problem(message, field) {
  const error = new Error(message);
  error.field = field;
  throw error;
}

function validName(value, label) {
  const text = value.trim();
  if (!text) problem(t("nameRequired", {label}), "name");
  return text;
}

function listFilter(title, columns, rows, actions = []) {
  const matches = field("search", t("filter"), {placeholder: t("resourceFilterPlaceholder")});
  const input = matches.querySelector("input");
  input.setAttribute("aria-label", t("resourceFilterLabel", {title}));
  const result = box("table-wrap");
  const fill = () => {
    const query = input.value.trim().toLowerCase();
    result.replaceChildren(grid(columns, rows.filter((entry) =>
      entry.some((value) => (value instanceof Node ? value.textContent : String(value ?? "")).toLowerCase().includes(query)))));
  };
  input.addEventListener("input", fill);
  fill();
  return card(null, cardHead(title, ...actions), box("filters", matches), result);
}

export function resourcePages(ctx) {
  const clone = () => structuredClone(ctx.draft);
  const access = (config) => (config.access ??= {clients: []});
  const credentials = () => ctx.api("/credentials");
  const tenantNames = () => Object.keys(ctx.draft.access?.tenants || {}).sort();
  const priceAt = (prices, model) => Object.hasOwn(prices || {}, model) ? prices[model] : undefined;
  let selectedTenant = "";
  let selectedUpstreamTab = "instances";

  function remove(title, description, apply) {
    ctx.drawer(title, [el("p", description)], async () => {
      const next = clone();
      apply(next);
      await ctx.commitDraft(next);
    }, {label: t("removeFromDraft")});
  }

  function trafficStatus(published, draft) {
    return box("stack", tag(t(published), published === "trafficEnabled" ? "ok" : "warn"),
      published === draft ? null : el("small", t("trafficDraftStatus", {status: t(draft)})));
  }

  function toggleTraffic(paused, settings) {
    return button(t(paused ? "resumeTraffic" : "pauseTraffic"), async () => {
      try {
        const next = clone();
        const target = settings(next);
        if (paused) delete target.suspended;
        else target.suspended = true;
        await ctx.commitDraft(next);
      } catch (error) { ctx.notify(error.message, true); }
    }, "text-button");
  }

  function credentialOptions(inventory, kind, allowNone = false) {
    return [
      ["", allowNone ? t("noCredential") : t("chooseCredential")],
      ...(inventory.environment?.[kind] || []).filter((item) => item.configured)
        .map((item) => [`env:${item.name}`, t("environmentVariable", {name: item.name})]),
      ...(inventory.credentials || []).filter((item) => item.kind === kind && !item.disabled)
        .map((item) => [`stored:${item.id}`, item.name]),
    ];
  }

  const ref = (value) => value.credential_id ? "stored:" + value.credential_id : value.api_key_env ? "env:" + value.api_key_env : "";
  const reference = (value) => ({
    api_key_env: value.startsWith("env:") ? value.slice(4) : null,
    credential_id: value.startsWith("stored:") ? value.slice(7) : undefined,
  });
  const rotationRef = (value) => ref({credential_id: value.rotation_credential_id, api_key_env: value.rotation_api_key_env});

  function preserveChoice(options, selected) {
    if (selected && !options.some(([id]) => id === selected)) options.push([selected, t("existingCredential")]);
    return options;
  }

  function writeSources(config, values, inventory) {
    if (config.upstream && values.length <= 1) {
      config.upstream = values[0] || null;
      config.upstreams = [];
      return;
    }
    const legacy = config.upstream;
    config.upstream = null;
    config.upstreams = values.map((value, position) => (
      {...value, name: value.name || "default",
        api_key_env: legacy && position === 0 && !value.api_key_env && !value.credential_id && !value.without_credential &&
          inventory.environment?.upstream?.some((e) => e.name === "ORBIGATE_UPSTREAM_API_KEY" && e.configured)
          ? "ORBIGATE_UPSTREAM_API_KEY" : value.api_key_env}
    ));
  }

  async function upstreamEditor(item, position) {
    const inventory = await credentials();
    const implicit = position === 0 && ctx.draft.upstream && !ref(item) && !item.without_credential &&
      inventory.environment?.upstream?.some((x) => x.name === "ORBIGATE_UPSTREAM_API_KEY" && x.configured)
      ? "env:ORBIGATE_UPSTREAM_API_KEY" : "";
    const options = preserveChoice(credentialOptions(inventory, "upstream", true), ref(item) || implicit);
    const protocolChoices = choices("protocol", t("multiProtocol"), protocols, item.protocols ?? protocols.map(([key]) => key));
    const countChoices = choices("token_count_protocol", t("inputTokenCounting"),
      protocols.filter(([key]) => key !== "chat_completions"), item.token_count_protocols || []);
    countChoices.append(el("small", t("inputTokenCountingHelp")));
    const chatUsage = choices("chat_stream_usage", t("streamUsage"), [["enabled", t("requestChatStreamUsage")]],
      item.request_chat_stream_usage ? ["enabled"] : []);
    chatUsage.append(el("small", t("requestChatStreamUsageHelp")));
    const msgs = field("anthropic", t("messagesUrl"), {
      value: item.anthropic_base_url, type: "url", placeholder: t("defaultMessagesUrlHelp"), pattern: "https?://.+",
    });
    const result = el("p", "", "muted");
    result.setAttribute("role", "status");
    const modelField = field("models", t("publicModelIds"), {value: sourceModels(item).join(", "), required: true,
      placeholder: "deepseek-flash", help: t("publicModelIdsHelp")});
    const mappings = box("stack");
    const valuesByField = {
      provider_model: new Map(Object.entries(item.model_aliases || {})),
      model_priority: new Map(Object.entries(item.model_priorities || {})),
      model_weight: new Map(Object.entries(item.model_weights || {})),
    };
    const syncMappings = () => {
      for (const control of mappings.querySelectorAll("input")) {
        valuesByField[control.name].set(control.dataset.model, control.value);
      }
      const names = new Set(modelNames(modelField.querySelector("input").value));
      mappings.replaceChildren(...Array.from(names, (model) => {
        const mapping = field("provider_model", t("providerModelFor", {model}), {
          value: valuesByField.provider_model.get(model), placeholder: model,
        });
        const priority = digits("model_priority", t("modelPriorityFor", {model}), valuesByField.model_priority.get(model), false, t("inheritUpstreamPriority"));
        const weight = digits("model_weight", t("modelWeightFor", {model}), valuesByField.model_weight.get(model), false, t("inheritUpstreamWeight"));
        mapping.querySelector("input").dataset.model = model;
        priority.querySelector("input").dataset.model = model;
        weight.querySelector("input").dataset.model = model;
        return box("stack", mapping, box("field-row", priority, weight));
      }));
    };
    function collect(form) {
      const input = read(form);
      const list = modelNames(input.get("models"));
      if (!list.length) problem(t("modelRequired"), "models");
      if (new Set(list).size !== list.length) problem(t("duplicateModel"), "models");
      const recoveryModel = input.get("recovery_probe_model").trim();
      if (recoveryModel && !list.includes(recoveryModel)) problem(t("recoveryProbeModelNotServed"), "recovery_probe_model");
      const supported = input.all("protocol");
      if (!supported.length) problem(t("protocolRequired"));
      const countProtocols = input.all("token_count_protocol");
      const credential = input.get("credential");
      const name = validName(input.get("name"), t("instanceName"));
      const priority = integer(input.get("priority"));
      if (priority !== null && priority > 65535) problem(t("priorityOutOfRange"), "priority");
      const weight = integer(input.get("weight"));
      if (weight === 0 || weight > 65535) problem(t("weightOutOfRange"), "weight");
      const concurrency = integer(input.get("upstream_concurrency"));
      if (concurrency === 0) problem(t("positiveConcurrency"), "upstream_concurrency");
      const rate = integer(input.get("upstream_request_rate"));
      if (rate === 0) problem(t("positiveRequestRate"), "upstream_request_rate");
      if (rate > 4294967295) problem(t("numberOutOfRange"), "upstream_request_rate");
      const retryAfter = integer(input.get("retry_after_max_secs"));
      if (retryAfter === 0) problem(t("positiveValueOrBlank"), "retry_after_max_secs");
      if (retryAfter > 4294967295) problem(t("numberOutOfRange"), "retry_after_max_secs");
      const legacy = position === 0 && ctx.draft.upstream;
      const singleModel = item.model === list[0] && list.length === 1;
      const targets = input.all("provider_model").map((value) => value.trim());
      const aliases = Object.fromEntries(list.map((model, index) => [model, targets[index]])
        .filter(([model, target]) => target && target !== model));
      const priorityOverrides = input.all("model_priority").map(integer);
      if (priorityOverrides.some((value) => value > 65535)) problem(t("priorityOutOfRange"), "model_priority");
      const priorities = Object.fromEntries(list.map((model, index) => [model, priorityOverrides[index]])
        .filter(([, value]) => value != null));
      const overrides = input.all("model_weight").map(integer);
      if (overrides.some((value) => value === 0 || value > 65535)) problem(t("weightOutOfRange"), "model_weight");
      const weights = Object.fromEntries(list.map((model, index) => [model, overrides[index]])
        .filter(([, value]) => value != null));
      return {
        name: legacy && item.name == null && name === "default" ? null : name,
        base_url: input.get("base_url").trim(),
        anthropic_base_url: input.get("anthropic").trim() || null,
        model: singleModel ? list[0] : null, models: singleModel ? [] : list,
        model_aliases: Object.keys(aliases).length ? aliases : undefined,
        priority: priority ?? undefined,
        model_priorities: Object.keys(priorities).length ? priorities : undefined,
        max_concurrent_requests: concurrency ?? undefined,
        requests_per_second: rate ?? undefined,
        traffic_scope: input.get("upstream_traffic_scope") === "cluster" ? "cluster" : undefined,
        suspended: item.suspended || undefined,
        weight: weight ?? undefined,
        model_weights: Object.keys(weights).length ? weights : undefined,
        protocols: item.protocols == null && supported.length === protocols.length ? null : supported,
        token_count_protocols: countProtocols.length ? countProtocols : undefined,
        request_chat_stream_usage: input.get("chat_stream_usage") === "enabled" ? true : undefined,
        recovery_probe_model: recoveryModel || undefined,
        isolate_model_failures: input.get("model_failure_isolation") === "enabled" || undefined,
        fallback_on_rate_limit: input.get("rate_limit_fallback") === "enabled" || undefined,
        retry_after_max_secs: retryAfter ?? undefined,
        forward_rate_limit_headers: input.get("rate_limit_headers") === "enabled" || undefined,
        timeout_secs: integer(input.get("timeout")),
        ...reference(credential),
        without_credential: !credential && (implicit || item.without_credential) ? true : undefined,
      };
    }
    ctx.drawer(position == null ? t("addUpstream") : t("editUpstream"), [
      field("name", t("instanceName"), {value: item.name || (position == null ? "" : "default"), required: true}),
      field("base_url", t("baseUrl"), {type: "url", value: item.base_url, required: true, pattern: "https?://.+"}),
      protocolChoices, msgs, countChoices, chatUsage,
      field("credential", t("credential"), {value: ref(item) || implicit, choices: options, help: t("credentialManagementHelp")}),
      digits("timeout", t("requestTimeoutSeconds"), item.timeout_secs || 30, true),
      box("field-row", digits("upstream_request_rate", t("requestsPerSecond"), item.requests_per_second, false, t("blankUnlimited")),
        digits("upstream_concurrency", t("upstreamConcurrencyLimit"), item.max_concurrent_requests, false, t("upstreamConcurrencyHelp"))),
      field("upstream_traffic_scope", t("trafficLimitScope"), {
        choices: translatedOptions([["node", "trafficScopeNode"], ["cluster", "trafficScopeCluster"]]),
        value: item.traffic_scope ?? "node", help: t("upstreamTrafficScopeHelp"),
      }),
      box("field-row", digits("priority", t("upstreamPriority"), item.priority, false, t("upstreamPriorityHelp")),
        digits("weight", t("upstreamWeight"), item.weight, false, t("upstreamWeightHelp"))),
      modelField, mappings,
      choices("model_failure_isolation", t("failureIsolation"), [["enabled", t("isolateModelFailures")]],
        item.isolate_model_failures ? ["enabled"] : []),
      choices("rate_limit_fallback", t("upstreamRateLimit"), [["enabled", t("fallbackOnRateLimit")]],
        item.fallback_on_rate_limit ? ["enabled"] : []),
      el("small", t("fallbackOnRateLimitHelp")),
      digits("retry_after_max_secs", t("retryAfterLimit"), item.retry_after_max_secs, false, t("retryAfterLimitHelp")),
      choices("rate_limit_headers", t("upstreamResponseHeaders"), [["enabled", t("forwardRateLimitHeaders")]],
        item.forward_rate_limit_headers ? ["enabled"] : []),
      el("small", t("forwardRateLimitHeadersHelp")),
      field("recovery_probe_model", t("recoveryProbeModel"), {
        value: item.recovery_probe_model, help: t("recoveryProbeModelHelp"),
      }),
      result,
    ], async (form) => {
      const value = collect(form);
      if (value.timeout_secs === 0) problem(t("positiveRequestTimeout"), "timeout");
      const next = clone();
      const items = sources(next).slice();
      if (items.some((other, index) => index !== position && (other.name || "default") === value.name)) {
        problem(t("instanceExists"), "name");
      }
      if (position == null) items.push(value);
      else items[position] = value;
      writeSources(next, items, inventory);
      await ctx.commitDraft(next);
    }, {
      secondary: [[t("testConnection"), async (form) => {
        if (!form.reportValidity()) return;
        const upstream = collect(form);
        result.textContent = t("testingProtocols");
        let output;
        try {
          output = await ctx.api("/upstreams/probe", {method: "POST", data: {upstream}});
        } catch (error) {
          result.textContent = t("connectionTestFailed");
          throw error;
        }
        result.replaceChildren(...output.results.map((row) => el("span",
          `${words(protocols, row.protocol)}${row.operation === "count_tokens" ? " · " + t("inputTokenCounting") : ""} · ${row.status ? "HTTP " + row.status : ({timeout: t("timeout"), connection_failed: t("connectionFailed"), invalid_upstream_response: t("invalidResponse")}[row.message] || t("failed"))} · ${row.elapsed_ms} ms`,
          "tag " + (row.ok ? "ok" : "bad"))));
        result.className = "actions";
      }]],
      onRender(form) {
        const sync = () => {
          const enabled = read(form).all("protocol");
          msgs.hidden = !enabled.includes("messages");
          for (const option of countChoices.querySelectorAll("input")) option.disabled = !enabled.includes(option.value);
          countChoices.hidden = !enabled.some((protocol) => protocol !== "chat_completions");
          chatUsage.hidden = chatUsage.querySelector("input").disabled = !enabled.includes("chat_completions");
        };
        protocolChoices.addEventListener("change", sync);
        modelField.addEventListener("input", syncMappings);
        form.addEventListener("input", () => result.replaceChildren());
        sync();
        syncMappings();
      },
    });
  }

  function resilienceEditor() {
    const value = ctx.draft.resilience ?? defaults;
    ctx.drawer(t("editRoutingPolicy"), [
      digits("max", t("maximumAttempts"), value.max_attempts, true, t("maximumAttemptsHelp")),
      digits("failure", t("consecutiveFailures"), value.consecutive_failures, false, t("automaticEjectionHelp")),
      digits("cooldown", t("cooldownSeconds"), value.cooldown_secs, true),
    ], async (form) => {
      const input = read(form);
      const next = clone();
      next.resilience = {max_attempts: integer(input.get("max")), consecutive_failures: integer(input.get("failure")),
        cooldown_secs: integer(input.get("cooldown"))};
      for (const [control, value] of [["max", next.resilience.max_attempts], ["failure", next.resilience.consecutive_failures], ["cooldown", next.resilience.cooldown_secs]]) {
        if (value === 0) problem(t("positiveValueOrBlank"), control);
      }
      await ctx.commitDraft(next);
    });
  }

  async function upstreamHealth(view) {
    const {node_id, revision, blocked_revision, health, shared_active_requests, shared_requests_in_window,
      shared_retry_after_seconds} = await ctx.api("/upstreams/health");
    if (!view.current()) return;
    view.main.append(box("actions",
      tag(t("currentNode", {node: node_id})),
      tag(t("activeRevisionNumber", {revision})),
      button(t("refresh"), () => ctx.navigate()),
      blocked_revision == null ? null : tag(t("healthBlockedRevision", {revision: blocked_revision}), "bad")));
    if (health?.instances?.length) {
      view.main.append(card(t("upstreamCapacity"),
        grid([t("instance"), t("trafficAccess"), t("trafficLimitScope"), t("upstreamConcurrencyStatus"), t("upstreamRateStatus")], health.instances.map((instance) => {
          const cap = instance.max_concurrent_requests;
          const rate = instance.requests_per_second;
          const scope = instance.shared_concurrency ? "trafficScopeCluster" : "trafficScopeNode";
          let active = instance.active_requests;
          let admitted = instance.requests_in_window;
          const sharedWait = instance.shared_retry_after && shared_retry_after_seconds != null &&
            Object.hasOwn(shared_retry_after_seconds, instance.instance) ? shared_retry_after_seconds[instance.instance] : 0;
          const retryAfter = Math.max(instance.rate_limit_remaining_secs ?? 0, sharedWait);
          if (instance.shared_concurrency) {
            active = shared_active_requests == null ? null :
              Object.hasOwn(shared_active_requests, instance.instance) ? shared_active_requests[instance.instance] : 0;
            admitted = shared_requests_in_window == null ? null :
              Object.hasOwn(shared_requests_in_window, instance.instance) ? shared_requests_in_window[instance.instance] : 0;
          }
          let status = "trafficEnabled";
          if (instance.suspended) {
            if (active > 0 || instance.active_requests > 0) status = "upstreamDraining";
            else status = active == null ? "trafficPaused" : "upstreamDrained";
          }
          return [instance.instance === "default" ? t("defaultInstance") : instance.instance,
            box("stack", tag(t(status), status === "upstreamDraining" ? "warn" : "ok"),
              retryAfter > 0 ? tag(t("upstreamRetryAfterRemaining", {seconds: formatNumber(retryAfter)}), "warn") : null),
            t(scope),
            active == null ? t("trafficStateUnavailable") :
              tag(`${formatNumber(active)} / ${cap == null ? t("unlimited") : formatNumber(cap)}`,
                cap != null && active >= cap ? "warn" : ""),
            rate == null ? t("unlimited") : admitted == null ? t("trafficStateUnavailable") :
              tag(`${formatNumber(admitted)} / ${formatNumber(rate)}`, admitted >= rate ? "warn" : "")];
        }))));
    }
    const rows = health?.endpoints.map((endpoint) => {
      const [label, tone] = Object.hasOwn(circuitStates, endpoint.state) ? circuitStates[endpoint.state] : [endpoint.state];
      const remaining = endpoint.cooldown_remaining_secs;
      return [
        endpoint.instance === "default" ? t("defaultInstance") : endpoint.instance,
        endpoint.model || t("allModels"),
        endpointName(endpoint.endpoint),
        box("stack", tag(t(label), tone),
          remaining == null ? null : el("small", t("healthCooldownRemaining", {seconds: formatNumber(remaining)}))),
        health.failure_threshold == null ? "—" : `${formatNumber(endpoint.consecutive_failures)} / ${formatNumber(health.failure_threshold)}`,
        health.failure_threshold == null ? "—" : endpoint.recovery_probe_model || t("healthClientRequest"),
      ];
    }) ?? [];
    view.main.append(listFilter(t("upstreamHealth"),
      [t("instance"), t("model"), t("endpoint"), t("status"), t("healthFailureCount"), t("healthRecovery")],
      rows));
  }

  async function upstreams(view) {
    view.heading(t("modelsAndUpstreams"), ctx.can("editor") ? button(t("routingPolicy"), resilienceEditor) : null);
    const tabs = box("tabs");
    for (const [name, value] of [[t("upstreamInstances"), "instances"], [t("modelRouting"), "routes"], [t("upstreamHealth"), "health"]]) {
      const tab = button(name, () => { selectedUpstreamTab = value; ctx.navigate(); });
      tab.setAttribute("aria-selected", value === selectedUpstreamTab);
      tabs.append(tab);
    }
    view.main.append(tabs);
    if (selectedUpstreamTab === "health") return upstreamHealth(view);
    const add = ctx.can("owner") ? button(t("addUpstream"), () => upstreamEditor({}).catch((error) => ctx.notify(error.message, true)), "primary") : null;
    const items = sources(ctx.draft);
    if (selectedUpstreamTab === "routes") {
      view.main.append(listFilter(t("modelRouting"), [t("model"), ...protocols.map(([, title]) => title)],
        models(ctx.draft).map((model) => [model, ...protocols.map(([protocol]) => formatList(items.filter((item) =>
          sourceModels(item).includes(model) && (!item.protocols || item.protocols.includes(protocol)))
          .sort((a, b) => modelPriority(a, model) - modelPriority(b, model)).map((item) => {
            const provider = providerModel(item, model);
            const alias = provider === model ? "" : ` · ${provider}`;
            const priority = t("upstreamPriorityValue", {priority: formatNumber(modelPriority(item, model))});
            const weight = t("upstreamWeightValue", {weight: formatNumber(modelWeight(item, model))});
            return `${sourceName(item)}${alias} · ${priority} · ${weight}`;
          })) || "—")]), [add]));
      return;
    }
    const published = new Map(sources(ctx.active.config).map((item) => [item.name || "default", item]));
    const upstreamStatus = (item) => item == null ? "trafficUnpublished" : item.suspended ? "trafficPaused" : "trafficEnabled";
    view.main.append(listFilter(t("upstreamInstances"), [t("instance"), t("baseUrl"), t("boundModels"), t("protocol"), t("upstreamPriority"), t("upstreamWeight"), t("requestsPerSecond"), t("upstreamConcurrencyLimit"), t("trafficLimitScope"), t("trafficAccess"), t("actions")], items.map((item, index) => [
      sourceName(item), item.base_url, list(sourceModels(item)), box("stack",
        el("span", list((item.protocols || protocols.map(([key]) => key)).map((key) => words(protocols, key)))),
        item.token_count_protocols?.length ? el("small", t("tokenCountingProtocols", {protocols: list(item.token_count_protocols.map((key) => words(protocols, key)))})) : null),
      item.priority ?? 0,
      item.weight ?? 1,
      item.requests_per_second ?? t("unlimited"),
      item.max_concurrent_requests ?? t("unlimited"),
      t(item.traffic_scope === "cluster" ? "trafficScopeCluster" : "trafficScopeNode"),
      trafficStatus(upstreamStatus(published.get(item.name || "default")), upstreamStatus(item)),
      ctx.can("owner") ? box("actions", button(t("edit"), () => upstreamEditor(item, index).catch((error) => ctx.notify(error.message, true)), "text-button"),
        toggleTraffic(item.suspended, (next) => sources(next)[index]),
        button(t("remove"), async () => {
          try {
            const inventory = await credentials();
            remove(t("removeUpstream"), t("removeUpstreamHelp", {name: sourceName(item)}), (next) =>
              writeSources(next, sources(next).filter((_, i) => i !== index), inventory));
          } catch (error) { ctx.notify(error.message, true); }
        }, "text-button")) : null,
    ]), [add]));
  }

  async function clientEditor(item, position) {
    const inventory = await credentials();
    const expiryField = (name, label, expiry) => field(name, t(label), {
      type: "datetime-local", step: 1, min: "1970-01-01T00:00:01", max: "9999-12-31T23:59:59",
      value: expiry == null ? "" : utcDateTime(expiry), help: t("credentialExpiryHelp"),
    });
    const primaryExpiry = expiryField("primary_key_expires_at", "primaryKeyExpiresAt", item.primary_key_expires_at);
    const rotationExpiry = expiryField("rotation_key_expires_at", "rotationKeyExpiresAt", item.rotation_key_expires_at);
    const knownModels = [...new Set([...models(ctx.draft), ...(item.models || [])])];
    const modelChoices = choices("model", t("availableModels"), knownModels, item.models || []);
    const modelFields = knownModels.map((model, index) => {
      const suffix = "_" + index;
      const output = "model_output" + suffix;
      const streamDuration = "model_stream_duration" + suffix;
      const firstOutput = "model_first_output" + suffix;
      const rate = "model_rate" + suffix;
      const concurrent = "model_concurrent" + suffix;
      const grant = "model_protocol" + suffix;
      const upstream = "model_upstream" + suffix;
      const policy = Object.hasOwn(item.model_traffic || {}, model) ? item.model_traffic[model] : {};
      const panel = el("details");
      const selectedUpstreams = Object.hasOwn(item.model_upstreams || {}, model) ? item.model_upstreams[model] : [];
      const routes = choices(upstream, t("allowedUpstreams"), upstreamChoices(ctx.draft, model, selectedUpstreams), selectedUpstreams);
      routes.append(el("small", t("clientUpstreamPolicyHelp")));
      const tenantProtocols = el("small", "", "muted");
      panel.append(el("summary", t("modelTrafficFor", {model})), box("stack",
        choices(grant, t("allowedModelProtocols"), protocols, policy.protocols ?? protocols.map(([key]) => key)),
        tenantProtocols,
        routes,
        box("field-row", digits(rate, t("requestsPerSecond"), policy.requests_per_second, false, t("modelTrafficInherited")),
          digits(concurrent, t("concurrencyLimit"), policy.max_concurrent_requests, false, t("modelTrafficInherited"))),
        box("field-row", digits(output, t("modelOutputLimitFor", {model}),
          Object.hasOwn(item.model_output_limits || {}, model) ? item.model_output_limits[model] : null),
        digits(streamDuration, t("modelStreamDurationFor", {model}),
          Object.hasOwn(item.model_stream_duration_limits || {}, model) ? item.model_stream_duration_limits[model] : null,
          false, t("modelTrafficInherited"))),
        digits(firstOutput, t("modelStreamFirstOutputFor", {model}),
          Object.hasOwn(item.model_stream_first_output_limits || {}, model) ? item.model_stream_first_output_limits[model] : null,
          false, t("modelTrafficInherited"))));
      panel.addEventListener("invalid", () => { panel.open = true; }, true);
      return {model, panel, output, streamDuration, firstOutput, rate, concurrent, grant, upstream, tenantProtocols};
    });
    ctx.drawer(position == null ? t("addClient") : t("editClient"), [
      field("name", t("clientName"), {value: item.name, required: true}),
      field("credential", t("clientCredential"), {choices: preserveChoice(credentialOptions(inventory, "client"), ref(item)), value: ref(item), required: true}),
      primaryExpiry,
      field("rotation_credential", t("rotationCredential"), {
        choices: preserveChoice(credentialOptions(inventory, "client", true), rotationRef(item)),
        value: rotationRef(item), help: t("rotationCredentialHelp"),
      }),
      rotationExpiry,
      field("tenant", t("assignedTenant"), {choices: [["", t("noTenant")], ...tenantNames()], value: item.tenant || ""}),
      modelChoices,
      field("traffic_scope", t("trafficLimitScope"), {
        choices: translatedOptions([["node", "trafficScopeNode"], ["cluster", "trafficScopeCluster"]]),
        value: item.traffic_scope ?? "node", help: t("trafficScopeHelp"),
      }),
      box("field-row", digits("rate", t("requestsPerSecond"), item.requests_per_second, false, t("blankUnlimited")),
        digits("concurrency", t("concurrencyLimit"), item.max_concurrent_requests, false, t("blankUnlimited"))),
      box("field-row", digits("body_size", t("requestBodyBytesLimit"), item.max_request_body_bytes, false, t("requestBodyLimitHelp")),
        digits("output_limit", t("requestOutputTokenLimit"), item.max_output_tokens, false, t("requestOutputTokenLimitHelp"))),
      digits("stream_duration", t("streamDurationLimit"), item.max_stream_duration_secs, false, t("streamDurationLimitHelp")),
      digits("stream_first_output", t("streamFirstOutputLimit"), item.max_stream_first_output_secs, false, t("streamFirstOutputHelp")),
      box("stack", ...modelFields.map(({panel}) => panel)),
    ], async (form) => {
      const input = read(form);
      const rotation = input.get("rotation_credential");
      if (rotation && rotation === input.get("credential")) problem(t("rotationCredentialMustDiffer"), "rotation_credential");
      const rotationReference = reference(rotation);
      const timestamp = (name) => {
        const entered = input.get(name);
        if (!entered) return undefined;
        const seconds = Date.parse(entered + "Z") / 1000;
        if (!Number.isInteger(seconds) || seconds < 1 || seconds > 253402300799) problem(t("invalidCredentialExpiry"), name);
        return seconds;
      };
      const next = clone();
      const clients = access(next).clients ??= [];
      const value = {name: validName(input.get("name"), t("clientName")), ...reference(input.get("credential")),
        rotation_api_key_env: rotationReference.api_key_env || undefined,
        rotation_credential_id: rotationReference.credential_id,
        primary_key_expires_at: timestamp("primary_key_expires_at"),
        rotation_key_expires_at: rotation ? timestamp("rotation_key_expires_at") : undefined,
        tenant: input.get("tenant") || undefined, models: input.all("model"),
        suspended: item.suspended || undefined,
        requests_per_second: integer(input.get("rate")), max_concurrent_requests: integer(input.get("concurrency")),
        traffic_scope: input.get("traffic_scope") === "cluster" ? "cluster" : undefined,
        max_request_body_bytes: integer(input.get("body_size")) ?? undefined,
        max_output_tokens: integer(input.get("output_limit")) ?? undefined,
        max_stream_duration_secs: integer(input.get("stream_duration")) ?? undefined,
        max_stream_first_output_secs: integer(input.get("stream_first_output")) ?? undefined};
      const outputLimits = [];
      const streamDurationLimits = [];
      const streamFirstOutputLimits = [];
      const modelTraffic = [];
      const upstreamPolicies = [];
      const tenant = ctx.draft.access?.tenants?.[value.tenant];
      const tenantRoutes = tenant?.model_upstreams || {};
      const tenantProtocols = tenant?.model_protocols || {};
      for (const {model, panel, output, streamDuration, firstOutput, rate, concurrent, grant, upstream} of modelFields) {
        if (panel.hidden) continue;
        const allowed = input.all(grant);
        const selectedUpstreams = input.all(upstream);
        const outputLimit = integer(input.get(output));
        const durationLimit = integer(input.get(streamDuration));
        const firstOutputLimit = integer(input.get(firstOutput));
        const rateLimit = integer(input.get(rate));
        const concurrencyLimit = integer(input.get(concurrent));
        if (!allowed.length) {
          panel.open = true;
          problem(t("modelProtocolRequired", {model}));
        }
        if (Object.hasOwn(tenantProtocols, model) && !allowed.some((protocol) => tenantProtocols[model].includes(protocol))) {
          panel.open = true;
          problem(t("clientProtocolsOutsideTenant", {model}));
        }
        if (Object.hasOwn(tenantRoutes, model) && selectedUpstreams.some((name) => !tenantRoutes[model].includes(name))) {
          panel.open = true;
          problem(t("clientUpstreamOutsideTenant", {model}));
        }
        for (const [name, limit] of [[output, outputLimit], [streamDuration, durationLimit], [firstOutput, firstOutputLimit], [rate, rateLimit], [concurrent, concurrencyLimit]]) {
          if (limit === 0) {
            panel.open = true;
            problem(t("positiveValueOrBlank"), name);
          }
        }
        if (outputLimit != null) outputLimits.push([model, outputLimit]);
        if (durationLimit != null) streamDurationLimits.push([model, durationLimit]);
        if (firstOutputLimit != null) streamFirstOutputLimits.push([model, firstOutputLimit]);
        if (selectedUpstreams.length) upstreamPolicies.push([model, selectedUpstreams]);
        if (allowed.length < protocols.length || rateLimit != null || concurrencyLimit != null) {
          modelTraffic.push([model, {
            protocols: allowed.length < protocols.length ? allowed : undefined,
            requests_per_second: rateLimit ?? undefined,
            max_concurrent_requests: concurrencyLimit ?? undefined,
          }]);
        }
      }
      if (outputLimits.length) value.model_output_limits = Object.fromEntries(outputLimits);
      if (streamDurationLimits.length) value.model_stream_duration_limits = Object.fromEntries(streamDurationLimits);
      if (streamFirstOutputLimits.length) value.model_stream_first_output_limits = Object.fromEntries(streamFirstOutputLimits);
      if (modelTraffic.length) value.model_traffic = Object.fromEntries(modelTraffic);
      if (upstreamPolicies.length) value.model_upstreams = Object.fromEntries(upstreamPolicies);
      if (clients.some((c, index) => index !== position && c.name === value.name)) problem(t("clientExists"), "name");
      if (value.requests_per_second === 0) problem(t("positiveRequestRate"), "rate");
      if (value.max_concurrent_requests === 0) problem(t("positiveConcurrency"), "concurrency");
      if (value.max_request_body_bytes === 0 || value.max_request_body_bytes > 2097152) {
        problem(t("requestBodyLimitOutOfRange"), "body_size");
      }
      if (value.max_output_tokens === 0) problem(t("positiveValueOrBlank"), "output_limit");
      if (value.max_stream_duration_secs === 0) problem(t("positiveValueOrBlank"), "stream_duration");
      if (value.max_stream_first_output_secs === 0) problem(t("positiveValueOrBlank"), "stream_first_output");
      if (position == null) clients.push(value);
      else clients[position] = value;
      await ctx.commitDraft(next);
    }, {onRender(form) {
      const bindExpiry = (name, wrapper, original) => {
        const credential = form.elements.namedItem(name);
        const expiry = wrapper.querySelector("input");
        const initial = expiry.value;
        const sync = () => { wrapper.hidden = expiry.disabled = !credential.value; };
        credential.addEventListener("change", () => {
          expiry.value = credential.value === original ? initial : "";
          sync();
        });
        sync();
      };
      bindExpiry("credential", primaryExpiry, ref(item));
      bindExpiry("rotation_credential", rotationExpiry, rotationRef(item));
      const sync = () => {
        const values = read(form);
        const selected = new Set(values.all("model"));
        const ceiling = ctx.draft.access?.tenants?.[values.get("tenant")]?.model_protocols || {};
        for (const {model, panel, tenantProtocols} of modelFields) {
          panel.hidden = !selected.has(model);
          for (const input of panel.querySelectorAll("input")) input.disabled = panel.hidden;
          tenantProtocols.hidden = !Object.hasOwn(ceiling, model);
          if (!tenantProtocols.hidden) tenantProtocols.textContent = t("clientTenantProtocols", {
            protocols: formatList(ceiling[model].map((protocol) => words(protocols, protocol))),
          });
        }
      };
      modelChoices.addEventListener("change", sync);
      form.elements.namedItem("tenant").addEventListener("change", sync);
      sync();
    }});
  }

  function createCredential(kind = "client") {
    const mode = kind === "client" ? [["", t("generateAutomatically")], ["manual", t("enterExistingCredential")]] : [["manual", t("enterUpstreamKey")]];
    const secret = field("secret", kind === "client" ? t("clientKey") : t("upstreamKey"), {type: "password"});
    ctx.drawer(t("addCredential"), [
      field("name", t("credentialName"), {required: true}), field("mode", t("entryMethod"), {choices: mode, value: mode[0][0]}), secret,
    ], async (form, status, body) => {
      const input = read(form);
      const value = input.get("mode") ? input.get("secret").trim() : null;
      if (input.get("mode") && !value) problem(t("keyRequired"), "secret");
      const result = await ctx.api("/credentials", {method: "POST", data: {name: validName(input.get("name"), t("credentialName")), kind, secret: value}});
      form.elements.namedItem("secret").value = "";
      if (result.secret) {
        // The generated plaintext is displayed only once and removed on drawer close.
        body.replaceChildren(el("p", t("saveGeneratedKey")),
          box("card mono", el("code", result.secret)),
          button(t("copyKey"), async () => {
            try {
              await navigator.clipboard.writeText(result.secret);
              ctx.notify(t("keyCopied"));
            } catch {
              ctx.notify(t("copyFailed"), true);
            }
          }),
          button(t("done"), () => { ctx.closeDrawer(); ctx.navigate(); }, "primary"));
        form.querySelector(".form-footer").replaceChildren();
      } else {
        ctx.closeDrawer();
        await ctx.navigate();
        ctx.notify(t("credentialSaved"));
      }
    }, {label: t("createCredential"), onRender(form) {
      const toggle = () => { secret.hidden = read(form).get("mode") !== "manual"; };
      form.elements.namedItem("mode").addEventListener("change", toggle);
      toggle();
    }});
  }

  async function clients(view) {
    const inventory = await credentials();
    if (!view.current()) return;
    const names = new Map((inventory.credentials || []).map((value) => [value.id, value.name]));
    const published = new Map((ctx.active.config.access?.clients || []).map((value) => [value.name, value]));
    const expirySummary = (expiresAt) => expiresAt == null ? null :
      el("small", t("credentialExpirySummary", {time: utcDateTime(expiresAt).replace("T", " ") + " UTC"}), "muted");
    const credentialActivity = (client, id, env, rotating = false) => {
      const name = id ? names.get(id) || t("retiredCredential") : env;
      const keyRef = ref({credential_id: id, api_key_env: env});
      const text = rotating ? t("rotationCredentialLabel", {name}) : name;
      const active = published.get(client);
      if (!keyRef || !active || ![ref(active), rotationRef(active)].includes(keyRef)) return el("span", text);
      const link = el("a", text);
      link.href = "#requests?" + new URLSearchParams({client, credential_ref: keyRef});
      link.setAttribute("aria-label", t("requestsForCredential", {name}));
      return link;
    };
    view.heading(t("client"), ctx.can("editor") ? button(t("addClient"), () => clientEditor({}).catch((error) => ctx.notify(error.message, true)), "primary") : null);
    const rows = (ctx.draft.access?.clients || []).map((value, index) => [
      value.name, value.tenant, trafficStatus(clientTrafficStatus(ctx.active.config, published.get(value.name)), clientTrafficStatus(ctx.draft, value)),
      value.models?.length ? formatList(value.models) : t("none"),
      box("stack",
        credentialActivity(value.name, value.credential_id, value.api_key_env),
        expirySummary(value.primary_key_expires_at),
        rotationRef(value) ? credentialActivity(
          value.name, value.rotation_credential_id, value.rotation_api_key_env, true) : null,
        expirySummary(value.rotation_key_expires_at)),
      t(value.traffic_scope === "cluster" ? "trafficScopeCluster" : "trafficScopeNode"),
      value.requests_per_second, value.max_concurrent_requests,
      value.max_request_body_bytes || value.max_output_tokens || value.model_output_limits || value.max_stream_duration_secs ||
        value.model_stream_duration_limits || value.model_traffic || value.model_upstreams ? box("stack",
        value.max_request_body_bytes ? el("span", t("clientBodyLimitSummary", {count: formatNumber(value.max_request_body_bytes)})) : null,
        value.max_output_tokens ? el("span", t("clientOutputLimitSummary", {count: formatNumber(value.max_output_tokens)})) : null,
        ...Object.entries(value.model_output_limits || {}).map(([model, count]) => el("span",
          t("clientModelOutputLimitSummary", {model, count: formatNumber(count)}))),
        value.max_stream_duration_secs ? el("span", t("streamDurationSummary", {seconds: formatNumber(value.max_stream_duration_secs)})) : null,
        ...Object.entries(value.model_stream_duration_limits || {}).map(([model, seconds]) => el("span",
          t("modelStreamDurationSummary", {model, seconds: formatNumber(seconds)}))),
        value.model_traffic ? el("span", t("clientModelTrafficCount", {count: formatNumber(Object.keys(value.model_traffic).length)})) : null,
        value.model_upstreams ? el("span", t("clientUpstreamPolicyCount", {count: formatNumber(Object.keys(value.model_upstreams).length)})) : null) : null,
      ctx.can("editor") ? box("actions", button(t("edit"), () => clientEditor(value, index).catch((error) => ctx.notify(error.message, true)), "text-button"),
        toggleTraffic(value.suspended, (next) => access(next).clients[index]),
        rotationRef(value) && published.has(value.name) && rotationRef(published.get(value.name)) === rotationRef(value)
          ? button(t("promoteRotationKey"), () => ctx.drawer(t("promoteRotationKey"), [el("p", t("promoteRotationKeyHelp", {name: value.name}))],
            async () => {
              const next = clone();
              const target = access(next).clients[index];
              Object.assign(target, reference(rotationRef(target)));
              delete target.primary_key_expires_at;
              if (target.rotation_key_expires_at != null) target.primary_key_expires_at = target.rotation_key_expires_at;
              delete target.rotation_api_key_env;
              delete target.rotation_credential_id;
              delete target.rotation_key_expires_at;
              await ctx.commitDraft(next);
            }), "text-button") : null,
        button(t("remove"), () => remove(t("removeClient"), t("removeClientHelp", {name: value.name}),
          (next) => access(next).clients.splice(index, 1)), "text-button")) : null,
    ]);
    view.main.append(listFilter(t("clientAccess"), [t("client"), t("tenant"), t("trafficAccess"), t("model"), t("credential"), t("trafficLimitScope"), t("requestRateShort"),
      t("concurrency"), t("perRequestLimits"), t("actions")], rows));
    const addKey = button(t("addClientCredential"), () => createCredential("client"));
    const addUpstream = button(t("addUpstreamCredential"), () => createCredential("upstream"));
    addKey.disabled = addUpstream.disabled = !inventory.enabled;
    view.main.append(card(null, cardHead(t("credential"), ...(ctx.can("credentials") ? [addKey, addUpstream] : [])),
      inventory.enabled ? null : el("p", t("credentialEncryptionRequired"), "muted"),
      grid([t("name"), t("purpose"), t("status"), t("actions")], (inventory.credentials || []).map((value) => [
        value.name, value.kind === "client" ? t("client") : t("upstream"), tag(value.disabled ? t("retired") : t("available"), value.disabled ? "" : "ok"),
        value.disabled || !ctx.can("credentials") ? "—" : button(t("retire"), () => ctx.drawer(t("retireCredential"), [
          el("p", t("retireCredentialHelp", {name: value.name})),
        ], async () => {
          await ctx.request("/credentials/" + encodeURIComponent(value.id), {method: "DELETE"});
          ctx.closeDrawer();
          await ctx.navigate();
        }, {label: t("confirmRetirement")}), "text-button danger"),
      ]))));
  }

  function quotaEditor(tenant, rule, position) {
    const enabled = [];
    if (rule.cost_micros != null) enabled.push("cost");
    if (rule.requests != null) enabled.push("requests");
    if (rule.tokens != null || !enabled.length) enabled.push("tokens");
    const limits = choices("limits", t("limitTypes"), [["cost", t("cost")], ["tokens", "Token"], ["requests", t("requests")]], enabled);
    const fee = box("field-row",
      field("cost", t("costLimit"), {value: amount(rule.cost_micros), pattern: "[0-9]+(\\.[0-9]{1,6})?"}),
      field("currency", t("currency"), {value: rule.currency || "CNY", pattern: "[A-Z]{3}"}));
    const token = box("field-row", digits("tokens", t("tokenLimit"), rule.tokens),
      field("token_category", t("quotaTokenCategory"), {value: rule.token_category || "total", choices: translatedOptions(tokenCategories)}));
    const requests = digits("requests", t("requestQuotaLimit"), rule.requests);
    const reserveInput = digits("reserve_input_tokens", t("quotaReserveInput"), rule.reserve_input_tokens, false, t("quotaReserveInputHelp"));
    const summary = el("p", "", "notice");
    const needsInput = (values, types) => values.get("mode") === "reserve"
      && (types.includes("cost") || (types.includes("tokens") && values.get("token_category") !== "output"));
    const boundClients = (ctx.draft.access?.clients || []).filter((client) => client.tenant === tenant).map((client) => client.name);
    ctx.drawer(position == null ? t("addQuota") : t("editQuota"), [
      field("name", t("quotaName"), {value: rule.name, placeholder: t("quotaExample")}),
      limits, fee, token, requests,
      choices("period", t("quotaPeriod"), translatedOptions(periods), [rule.period || "day"], "radio"),
      choices("clients", t("clientScope"), boundClients, rule.clients || []),
      choices("models", t("modelScope"), models(ctx.draft), rule.models || []),
      choices("aggregation", t("aggregation"), translatedOptions(aggregations.filter(([mode]) => mode !== "each" ||
        rule.aggregation === "each")), [rule.aggregation || "total"], "radio"),
      el("small", t("quotaAggregationHelp"), "muted"),
      choices("mode", t("onLimitExceeded"), translatedOptions(quotaModes), [rule.mode || "observe"], "radio"), reserveInput, summary,
    ], async (form) => {
      const input = read(form);
      const types = input.all("limits");
      if (!types.length) problem(t("limitTypeRequired"));
      const count = types.includes("tokens") ? integer(input.get("tokens")) : null;
      const cost = types.includes("cost") ? micros(input.get("cost")) : null;
      const requestCount = types.includes("requests") ? integer(input.get("requests")) : null;
      const mode = input.get("mode");
      const needsTokenBudget = needsInput(input, types);
      const reserve = needsTokenBudget ? integer(input.get("reserve_input_tokens")) : null;
      if (types.includes("tokens") && (count == null || count === 0)) problem(t("positiveTokenLimit"), "tokens");
      if (types.includes("cost") && (cost == null || cost === 0)) problem(t("positiveCostLimit"), "cost");
      if (types.includes("requests") && (requestCount == null || requestCount === 0)) problem(t("positiveRequestQuota"), "requests");
      if (needsTokenBudget && !reserve) problem(t("positiveTokenLimit"), "reserve_input_tokens");
      const value = {name: input.get("name").trim() || undefined, period: input.get("period"), mode,
        aggregation: input.get("aggregation"), clients: input.all("clients"), models: input.all("models"),
        tokens: count, token_category: count != null && input.get("token_category") !== "total" ? input.get("token_category") : undefined,
        cost_micros: cost, currency: cost == null ? null : input.get("currency"),
        requests: requestCount ?? undefined, reserve_input_tokens: reserve ?? undefined};
      if (cost !== null && !/^[A-Z]{3}$/.test(value.currency)) problem(t("invalidCurrency"), "currency");
      if (value.aggregation === "each" && !value.clients.length && !value.models.length) {
        problem(t("scopeRequired"));
      }
      const next = clone();
      const rules = access(next).tenants[tenant].quotas;
      if (position == null) rules.push(value);
      else rules[position] = value;
      await ctx.commitDraft(next);
    }, {onRender(form) {
      const sync = () => {
        const input = read(form);
        const types = input.all("limits");
        for (const [section, visible] of [
          [fee, types.includes("cost")], [token, types.includes("tokens")], [requests, types.includes("requests")],
          [reserveInput, needsInput(input, types)],
        ]) {
          section.hidden = !visible;
          for (const field of section.querySelectorAll("input, select")) {
            field.disabled = !visible;
            field.required = visible;
          }
        }
        const clients = input.all("clients"), scope = input.all("models");
        summary.textContent = t("quotaSummary", {
          clients: clients.length ? list(clients) : t("allClients"),
          models: scope.length ? list(scope) : t("allModels"),
          period: words(periods, input.get("period")),
          aggregation: words(aggregations, input.get("aggregation")),
          mode: t({observe: "observeOverQuota", enforce: "enforceOverQuota", reserve: "quotaReserve"}[input.get("mode")]),
        });
      };
      form.addEventListener("change", sync);
      sync();
    }});
  }

  function tenantRoutingEditor(tenant) {
    const current = ctx.draft.access.tenants[tenant];
    const upstreams = current.model_upstreams || {};
    const allowed = current.model_protocols || {};
    const priorities = current.model_upstream_priorities || {};
    const names = [...new Set([...models(ctx.draft), ...Object.keys(upstreams), ...Object.keys(allowed), ...Object.keys(priorities)])];
    const groups = names.map((model, index) => {
      const selected = Object.hasOwn(upstreams, model) ? upstreams[model] : [];
      const enabled = Object.hasOwn(allowed, model) ? allowed[model] : protocols.map(([key]) => key);
      const overrides = Object.hasOwn(priorities, model) ? priorities[model] : {};
      const options = upstreamChoices(ctx.draft, model, [...selected, ...Object.keys(overrides)]);
      const upstreamChoice = `tenant_upstream_${index}`;
      const overridesFields = options.map(([name, label], upstreamIndex) => {
        const id = `tenant_priority_${index}_${upstreamIndex}`;
        const source = sources(ctx.draft).find((source) => (source.name || "default") === name);
        const wrapper = field(id, label, {pattern: "[0-9]+", placeholder: source ? String(modelPriority(source, model)) : undefined,
          value: Object.hasOwn(overrides, name) ? overrides[name] : undefined});
        return {name, id, wrapper};
      });
      const grants = choices(upstreamChoice, t("allowedUpstreams"), options, selected);
      const panel = box("stack", el("h3", model),
        choices(`tenant_protocol_${index}`, t("allowedModelProtocols"), protocols, enabled),
        grants, options.length ? el("strong", t("tenantUpstreamPriorities")) : null,
        options.length ? el("small", t("tenantUpstreamPriorityHelp"), "muted") : null,
        options.length ? box("field-row", ...overridesFields.map(({wrapper}) => wrapper)) : null);
      return {model, upstreamChoice, grants, panel, overridesFields};
    });
    ctx.drawer(t("editTenantRouting"), [el("p", t("tenantRoutingHelp"), "muted"), ...groups.map(({panel}) => panel)], async (form) => {
      const input = read(form);
      const next = clone();
      const settings = next.access.tenants[tenant];
      const scoped = groups.map(({model, upstreamChoice}) => [model, input.all(upstreamChoice)])
        .filter(([, names]) => names.length);
      const enabled = names.map((model, index) => {
        const selected = input.all(`tenant_protocol_${index}`);
        if (!selected.length) problem(t("modelProtocolRequired", {model}));
        return [model, selected];
      }).filter(([, selected]) => selected.length < protocols.length);
      const preferred = groups.flatMap(({model, overridesFields}) => {
        const configured = overridesFields.flatMap(({name, id}) => {
          const priority = integer(input.get(id));
          if (priority == null) return [];
          if (priority > 65535) problem(t("priorityOutOfRange"), id);
          return [[name, priority]];
        });
        return configured.length ? [[model, Object.fromEntries(configured)]] : [];
      });
      if (scoped.length) settings.model_upstreams = Object.fromEntries(scoped);
      else delete settings.model_upstreams;
      if (enabled.length) settings.model_protocols = Object.fromEntries(enabled);
      else delete settings.model_protocols;
      if (preferred.length) settings.model_upstream_priorities = Object.fromEntries(preferred);
      else delete settings.model_upstream_priorities;
      await ctx.commitDraft(next);
    }, {onRender(form) {
      for (const {upstreamChoice, grants, overridesFields} of groups) {
        const sync = () => {
          const selected = read(form).all(upstreamChoice);
          for (const {name, wrapper} of overridesFields) {
            const hidden = selected.length > 0 && !selected.includes(name);
            wrapper.hidden = hidden;
            wrapper.querySelector("input").disabled = hidden;
          }
        };
        grants.addEventListener("change", sync);
        sync();
      }
    }});
  }

  function tenantTrafficEditor(tenant) {
    const current = ctx.draft.access.tenants[tenant];
    const limits = current.traffic_limits || {};
    const perModel = current.model_traffic_limits || {};
    const names = [...new Set([...models(ctx.draft), ...Object.keys(perModel)])];
    const members = (ctx.draft.access.clients || []).filter((client) => client.tenant === tenant && client.traffic_scope !== "cluster");
    ctx.drawer(t("editTenantTrafficLimits"), [
      digits("rate", t("requestsPerSecond"), limits.requests_per_second, false, t("blankUnlimited")),
      digits("concurrency", t("concurrencyLimit"), limits.max_concurrent_requests, false, t("blankUnlimited")),
      names.length ? el("h3", t("tenantModelTrafficLimits")) : null,
      ...names.map((model, index) => {
        const settings = Object.hasOwn(perModel, model) ? perModel[model] : {};
        return box("stack", el("strong", model), box("field-row",
          digits(`rate_${index}`, t("requestsPerSecond"), settings.requests_per_second, false, t("blankUnlimited")),
          digits(`concurrency_${index}`, t("concurrencyLimit"), settings.max_concurrent_requests, false, t("blankUnlimited"))));
      }),
      members.length ? choices("move_members", t("trafficLimitScope"), [
        ["cluster", t("moveTenantMembersToCluster", {count: formatNumber(members.length)})],
      ], []) : null,
    ], async (form) => {
      const input = read(form);
      const limitsFor = (rateField, concurrencyField) => {
        const rate = integer(input.get(rateField));
        const concurrency = integer(input.get(concurrencyField));
        if (rate === 0) problem(t("positiveRequestRate"), rateField);
        if (concurrency === 0) problem(t("positiveConcurrency"), concurrencyField);
        if (rate == null && concurrency == null) return null;
        return {requests_per_second: rate ?? undefined, max_concurrent_requests: concurrency ?? undefined};
      };
      const total = limitsFor("rate", "concurrency");
      const modelLimits = names.map((model, index) => [model, limitsFor(`rate_${index}`, `concurrency_${index}`)])
        .filter(([, limits]) => limits);
      const next = clone();
      const settings = next.access.tenants[tenant];
      if (total || modelLimits.length) {
        if (members.length && input.get("move_members") !== "cluster") problem(t("tenantMembersRequireCluster"), "move_members");
        for (const client of next.access.clients || []) {
          if (client.tenant === tenant) client.traffic_scope = "cluster";
        }
      }
      if (total) settings.traffic_limits = total;
      else delete settings.traffic_limits;
      if (modelLimits.length) settings.model_traffic_limits = Object.fromEntries(modelLimits);
      else delete settings.model_traffic_limits;
      await ctx.commitDraft(next);
    });
  }

  function tenantRequestEditor(tenant) {
    const current = ctx.draft.access.tenants[tenant].request_limits || {};
    const byModel = current.models || {};
    const names = [...new Set([...models(ctx.draft), ...Object.keys(byModel)])];
    const inputs = (limits, fields, suffix = "") => fields.map(([key, label]) =>
      digits(key + suffix, t(label), limits[key], false,
        !suffix && key === "max_output_tokens" ? t("requestOutputTokenLimitHelp") : undefined));
    const panels = names.map((model, index) => {
      const panel = el("details");
      const limits = Object.hasOwn(byModel, model) ? byModel[model] : {};
      panel.append(el("summary", t("tenantModelRequestLimitsFor", {model})),
        box("stack", ...inputs(limits, modelRequestFields, "_" + index)));
      panel.addEventListener("invalid", () => { panel.open = true; }, true);
      return panel;
    });
    ctx.drawer(t("editTenantRequestLimits"), [
      el("p", t("tenantRequestLimitsHelp"), "muted"),
      box("field-row", ...inputs(current, tenantRequestFields)),
      ...panels,
    ], async (form) => {
      const values = read(form);
      const collect = (fields, suffix = "", panel) => Object.fromEntries(fields.flatMap(([key]) => {
        const name = key + suffix;
        const value = integer(values.get(name));
        if (key === "max_request_body_bytes" && (value === 0 || value > 2097152)) {
          problem(t("requestBodyLimitOutOfRange"), name);
        }
        if (value === 0 || (key.endsWith("_secs") && value > 4294967295)) {
          if (panel) panel.open = true;
          problem(t(value === 0 ? "positiveValueOrBlank" : "tenantRequestSecondsOutOfRange"), name);
        }
        return value == null ? [] : [[key, value]];
      }));
      const limits = collect(tenantRequestFields);
      const modelLimits = names.map((model, index) => [model, collect(modelRequestFields, "_" + index, panels[index])])
        .filter(([, settings]) => Object.keys(settings).length);
      if (modelLimits.length) limits.models = Object.fromEntries(modelLimits);
      const next = clone();
      if (Object.keys(limits).length) next.access.tenants[tenant].request_limits = limits;
      else delete next.access.tenants[tenant].request_limits;
      await ctx.commitDraft(next);
    });
  }

  function tenants(view) {
    const names = tenantNames();
    if (!names.includes(selectedTenant)) selectedTenant = names[0] || "";
    const add = button(t("addTenant"), () => ctx.drawer(t("addTenant"), [field("name", t("tenantName"), {required: true})], async (form) => {
      const name = validName(read(form).get("name"), t("tenantName"));
      if (names.includes(name)) problem(t("tenantExists"), "name");
      const next = clone();
      next.access ??= {clients: []};
      next.access.tenants = {...next.access.tenants, [name]: {quotas: []}};
      selectedTenant = name;
      await ctx.commitDraft(next);
    }), "primary");
    const edit = ctx.can("editor");
    view.heading(t("tenantsAndQuotas"), edit ? add : null);
    if (!selectedTenant) {
      view.main.append(card(t("tenant"), el("p", t("noTenants"), "muted")));
      return;
    }
    const select = field("tenant", t("chooseTenant"), {choices: names, value: selectedTenant});
    select.addEventListener("change", (event) => { selectedTenant = event.target.value; ctx.navigate(); });
    const tenant = selectedTenant;
    const pricing = el("a", t("tenantPricingLink"), "text-button");
    pricing.href = "#prices?" + new URLSearchParams({tenant});
    const settings = ctx.draft.access.tenants[tenant];
    const rules = settings.quotas;
    const members = (ctx.draft.access.clients || []).filter((client) => client.tenant === tenant);
    const published = Object.hasOwn(ctx.active.config.access?.tenants || {}, tenant)
      ? tenantPaused(ctx.active.config, tenant) ? "trafficPaused" : "trafficEnabled"
      : "trafficUnpublished";
    view.main.append(card(null, box("toolbar", select, pricing, tag(t("tenantClientCount", {count: formatNumber(members.length)})),
      trafficStatus(published, settings.suspended ? "trafficPaused" : "trafficEnabled"),
      edit ? toggleTraffic(settings.suspended, (next) => next.access.tenants[tenant]) : null,
      edit ? button(t("removeTenant"), () => remove(t("removeTenant"), t("removeTenantHelp", {name: tenant}), (next) => {
        if (members.length) problem(t("tenantHasClients"));
        delete next.access.tenants[tenant];
      }), "danger") : null)));
    const traffic = settings.traffic_limits || {};
    const perModel = Object.entries(settings.model_traffic_limits || {});
    const liveTraffic = button(t("viewTenantTraffic"), () => tenantTrafficStatus(tenant));
    liveTraffic.disabled = published === "trafficUnpublished";
    view.main.append(card(null, cardHead(t("tenantTrafficLimits"),
      liveTraffic,
      edit ? button(t("editTenantTrafficLimits"), () => tenantTrafficEditor(tenant)) : null),
      grid([t("trafficLimitScope"), t("requestsPerSecond"), t("concurrencyLimit")], [
        [t("trafficScopeCluster"), traffic.requests_per_second ?? t("unlimited"), traffic.max_concurrent_requests ?? t("unlimited")],
      ]),
      perModel.length ? cardHead(t("tenantModelTrafficLimits")) : null,
      perModel.length ? grid([t("model"), t("requestsPerSecond"), t("concurrencyLimit")], perModel.map(([model, limits]) =>
        [model, limits.requests_per_second ?? t("unlimited"), limits.max_concurrent_requests ?? t("unlimited")])) : null));
    const requestLimits = settings.request_limits || {};
    const requestRows = [[t("allModels"), requestLimits], ...Object.entries(requestLimits.models || {})];
    view.main.append(card(null, cardHead(t("tenantRequestLimits"),
      edit ? button(t("editTenantRequestLimits"), () => tenantRequestEditor(tenant)) : null),
      grid([t("scope"), ...tenantRequestFields.map(([, label]) => t(label))],
        requestRows.map(([scope, limits]) => [scope, ...tenantRequestFields.map(([key]) =>
          limits[key] == null ? t("notSet") : formatNumber(limits[key]))]))));
    const checkStatus = button(t("viewActiveQuotas"), () => quotaStatus(tenant));
    checkStatus.disabled = !Object.hasOwn(ctx.active.config.access?.tenants || {}, tenant);
    const overview = button(t("quotaOverview"), () => tenantQuotaOverview(tenant));
    overview.disabled = checkStatus.disabled;
    const upstreams = settings.model_upstreams || {};
    const allowed = settings.model_protocols || {};
    const priorities = settings.model_upstream_priorities || {};
    const restrictedModels = [...new Set([...Object.keys(upstreams), ...Object.keys(allowed), ...Object.keys(priorities)])].sort();
    const routes = restrictedModels.map((model) => [
      model,
      Object.hasOwn(allowed, model) ? list(allowed[model].map((protocol) => words(protocols, protocol))) : t("all"),
      Object.hasOwn(upstreams, model) ? list(upstreams[model]) : t("all"),
      Object.hasOwn(priorities, model) ? box("stack", ...Object.entries(priorities[model]).sort(([, a], [, b]) => a - b)
        .map(([name, priority]) => el("div", `${name === "default" ? t("defaultInstance") : name} · ${t("upstreamPriorityValue", {priority: formatNumber(priority)})}`)))
        : t("notSet"),
    ]);
    view.main.append(card(null, cardHead(t("tenantRouting"),
      edit ? button(t("editTenantRouting"), () => tenantRoutingEditor(tenant)) : null),
      grid([t("model"), t("allowedModelProtocols"), t("allowedUpstreams"), t("tenantUpstreamPriorities")], routes, t("tenantRoutingUnrestricted"))));
    view.main.append(card(null, cardHead(t("quotaRules"), overview, checkStatus, edit ? button(t("addQuota"), () => quotaEditor(tenant, {}, undefined), "primary") : null),
      grid([t("rule"), t("limit"), t("period"), t("scope"), t("handling"), t("actions")], rules.map((rule, index) => [
        rule.name || t("numberedRule", {number: index + 1}),
        box("stack", rule.cost_micros == null ? null : el("div", `${rule.currency} ${amount(rule.cost_micros)}`),
          rule.tokens == null ? null : el("div", `${tokenCategoryName(rule.token_category)} · ${formatNumber(rule.tokens)}`),
          rule.requests == null ? null : el("div", t("quotaRequestCount", {count: formatNumber(rule.requests)}))),
        words(periods, rule.period), box("", el("div", t("scopedClients", {names: list(rule.clients)})),
          el("div", `${t("scopedModels", {names: list(rule.models)})} · ${words(aggregations, rule.aggregation)}`, "muted")),
        box("stack", tag(words(quotaModes, rule.mode), rule.mode === "observe" ? "info" : "warn"),
          rule.reserve_input_tokens ? el("span", t("quotaReserveInputAmount", {count: formatNumber(rule.reserve_input_tokens)})) : null),
        edit ? box("actions", button(t("edit"), () => quotaEditor(tenant, rule, index), "text-button"),
          button(t("remove"), () => remove(t("removeQuota"), t("removeQuotaHelp"), (next) =>
            next.access.tenants[tenant].quotas.splice(index, 1)), "text-button")) : null,
      ]))));
  }

  function tenantTrafficStatus(tenant) {
    const result = box("stack");
    const query = new URLSearchParams({tenant});
    const value = (used, limit) => `${formatNumber(used)} / ${limit == null ? t("unlimited") : formatNumber(limit)}`;
    async function refresh(form) {
      const snapshot = await ctx.api("/tenant-traffic?" + query);
      if (!form.isConnected) return;
      result.replaceChildren(
        box("actions", tag(t("activeRevisionNumber", {revision: snapshot.revision})),
          snapshot.suspended ? tag(t("trafficPaused"), "warn") : null,
          el("span", t("tenantTrafficSampledAt", {time: time(snapshot.sampled_at_ms)}), "muted")),
        metrics([
          [t("tenantWindowRequests"), value(snapshot.requests_in_window, snapshot.limits.requests_per_second)],
          [t("tenantActiveRequests"), value(snapshot.active_requests, snapshot.limits.max_concurrent_requests)],
        ], "facts"),
        snapshot.model_traffic?.length ? cardHead(t("tenantModelTrafficLimits")) : null,
        snapshot.model_traffic?.length ? grid([t("model"), t("tenantWindowRequests"), t("tenantActiveRequests")],
          snapshot.model_traffic.map((row) => [row.model,
            value(row.requests_in_window, row.limits.requests_per_second),
            value(row.active_requests, row.limits.max_concurrent_requests)])) : null,
        grid([t("client"), t("model"), t("tenantActiveRequests")],
          snapshot.active_by_client_model.map((row) => [row.client, row.model, formatNumber(row.active_requests)]),
          t("tenantTrafficNoActive")),
      );
    }
    ctx.drawer(t("tenantTrafficFor", {tenant}), [el("p", t("tenantTrafficSharedScope"), "muted"), result], refresh, {
      label: t("refresh"),
      onRender(form) { form.requestSubmit(); },
    });
  }

  function quotaStatus(tenant) {
    const clients = (ctx.active.config.access?.clients || []).filter((item) => item.tenant === tenant);
    const client = field("client", t("client"), {choices: clients.map((item) => item.name), required: true});
    const model = field("model", t("model"), {choices: [], required: true});
    const result = box("stack");
    function sync() {
      const selected = clients.find((item) => item.name === client.querySelector("select").value);
      model.querySelector("select").replaceChildren(...(selected?.models || []).map((name) => new Option(name, name)));
      result.replaceChildren();
    }
    client.addEventListener("change", sync);
    model.addEventListener("change", () => result.replaceChildren());
    sync();
    ctx.drawer(t("queryActiveQuotas"), [client, model, result], async (form) => {
      const data = read(form);
      const query = new URLSearchParams({tenant, client: data.get("client"), model: data.get("model")});
      const response = await ctx.api("/quotas?" + query);
      if (query.get("client") !== read(form).get("client") || query.get("model") !== read(form).get("model")) return;
      const showRequests = response.rules.some((rule) => rule.requests != null);
      const columns = [t("rule"), t("periodUtc"),
        ...(showRequests ? [t("quotaRequestsUsed"), t("quotaRequestsReserved")] : []),
        t("tokensUsed"), t("tokensReserved"), t("costUsed"), t("costReserved"), t("status")];
      result.replaceChildren(grid(columns, response.status.map((status) => {
        const rule = response.rules[status.rule];
        const name = rule.name || t("numberedRule", {number: status.rule + 1});
        return [box("stack", el("span", name), rule.tokens == null ? null : el("small", tokenCategoryName(rule.token_category))),
          `${status.window_start} → ${status.window_end}`,
          ...(showRequests ? [rule.requests == null ? "—" : formatNumber(status.requests_used),
            rule.requests == null ? "—" : formatNumber(status.requests_reserved)] : []),
          formatNumber(status.tokens_used), formatNumber(status.tokens_reserved),
          status.cost_micros_used == null ? "—" : `${rule.currency} ${amount(status.cost_micros_used)}`,
          status.cost_micros_reserved == null ? "—" : `${rule.currency} ${amount(status.cost_micros_reserved)}`,
          tag(status.exceeded ? t("quotaExceeded") : t("withinQuota"), status.exceeded ? "warn" : "ok")];
      }), t("noMatchingQuotas")));
    }, {label: t("queryUsage")});
  }

  function quotaOverviewRows(buckets) {
    return buckets.map(({name, mode, aggregation, clients, models: scopedModels, limits, status}) => {
      const dimensions = [
        [t("requests"), limits.requests, status.requests_used, status.requests_reserved, formatNumber],
        [tokenCategoryName(limits.token_category), limits.tokens, status.tokens_used, status.tokens_reserved, formatNumber],
        [`${t("cost")} ${limits.currency ?? ""}`.trim(), limits.cost_micros, status.cost_micros_used, status.cost_micros_reserved, amount],
      ].filter(([, limit]) => limit != null);
      const near = dimensions.some(([, limit, used, reserved]) => Number(used) + Number(reserved) >= Number(limit) * 0.8);
      const label = status.exceeded ? "quotaExceeded" : near ? "quotaNearLimit" : "withinQuota";
      return [
        box("stack", el("strong", name || t("numberedRule", {number: status.rule + 1})),
          el("small", list([words(aggregations, aggregation), words(quotaModes, mode)]))),
        box("stack", el("span", t("scopedClients", {names: list([...new Set(clients)])})),
          el("span", t("scopedModels", {names: list([...new Set(scopedModels)])}))),
        box("stack", ...dimensions.map(([dimension, limit, used, reserved, format]) => el("span",
          t("quotaBalance", {dimension, used: format(used), reserved: format(reserved), limit: format(limit)})))),
        box("stack", tag(t(label), status.exceeded ? "bad" : near ? "warn" : "ok"),
          el("small", `${status.window_start} → ${status.window_end}`)),
      ];
    });
  }

  function tenantQuotaOverview(tenant) {
    const result = box("stack");
    let revision;
    let nextOffset;
    let buckets = [];
    let loading = false;
    async function load(form, feedback, more) {
      if (loading) return;
      loading = true;
      try {
        const query = new URLSearchParams({tenant});
        if (more) {
          query.set("revision", revision);
          query.set("offset", nextOffset);
        }
        const page = await ctx.api("/quotas/overview?" + query);
        if (!form.isConnected) return;
        revision = page.revision;
        nextOffset = page.next_offset;
        buckets = more ? buckets.concat(page.buckets) : page.buckets;
        result.replaceChildren(box("actions", tag(t("activeRevisionNumber", {revision}))),
          grid([t("rule"), t("scope"), t("limit"), t("status")], quotaOverviewRows(buckets), t("noMatchingQuotas")));
        if (nextOffset != null) {
          result.append(box("actions", button(t("loadMore"), async (event) => {
            const control = event.currentTarget;
            control.disabled = true;
            try { await load(form, feedback, true); }
            catch (error) { if (form.isConnected) ctx.notify(error.message, true, feedback); }
            finally { control.disabled = false; }
          })));
        }
      } finally {
        loading = false;
      }
    }
    ctx.drawer(t("quotaOverviewFor", {tenant}), [result],
      (form, feedback) => load(form, feedback, false),
      {label: t("refresh"), onRender(form) { form.requestSubmit(); }});
  }

  function priceEditor(model, tenant, value) {
    ctx.drawer(tenant ? t("editTenantModelPrice", {model, tenant}) : t("editModelPrice", {model}), [
      el("p", t("priceUnitHelp"), "muted"),
      field("currency", t("currency"), {value: value.currency || "CNY", required: true, pattern: "[A-Z]{3}"}),
      field("input", t("inputPrice"), {value: amount(value.input_micros_per_million), required: true}),
      field("cached", t("cachedInputPrice"), {value: amount(value.cached_input_micros_per_million), help: t("cachedInputPriceHelp")}),
      field("output", t("outputPrice"), {value: amount(value.output_micros_per_million), required: true}),
    ], async (form) => {
      const input = read(form);
      const next = clone();
      const settings = tenant ? access(next).tenants[tenant] : access(next);
      const prices = settings.model_prices ??= {};
      if (!/^\d+(\.\d{1,6})?$/.test(input.get("input"))) problem(t("invalidInputPrice"), "input");
      if (!/^\d+(\.\d{1,6})?$/.test(input.get("output"))) problem(t("invalidOutputPrice"), "output");
      Object.defineProperty(prices, model, {enumerable: true, configurable: true, writable: true, value: {
        currency: input.get("currency"), input_micros_per_million: micros(input.get("input")),
        cached_input_micros_per_million: micros(input.get("cached")), output_micros_per_million: micros(input.get("output")),
      }});
      await ctx.commitDraft(next);
    });
  }

  function prices(view) {
    view.heading(t("modelPricing"));
    const names = tenantNames();
    const selected = view.query.get("tenant");
    const tenant = names.includes(selected) ? selected : "";
    const scope = field("pricing_scope", t("pricingScope"), {value: tenant, choices: [["", t("defaultPricing")], ...names]});
    scope.addEventListener("change", (event) => {
      location.hash = "prices" + (event.target.value ? "?" + new URLSearchParams({tenant: event.target.value}) : "");
    });
    view.main.append(box("toolbar", scope));
    const defaults = ctx.draft.access?.model_prices || {};
    const scoped = tenant ? ctx.draft.access.tenants[tenant].model_prices || {} : defaults;
    view.main.append(listFilter(t("pricesPerMillion"), [t("model"), t("currency"), t("input"), t("cacheHitInput"), t("output"), t("pricingSource"), t("actions")],
      [...new Set([...models(ctx.draft), ...Object.keys(defaults), ...Object.keys(scoped)])].sort().map((model) => {
        const own = priceAt(scoped, model);
        const price = own || priceAt(defaults, model);
        return [model, price?.currency, price ? amount(price.input_micros_per_million) : null,
          price ? price.cached_input_micros_per_million == null ? t("sameAsInput") : amount(price.cached_input_micros_per_million) : null,
          price ? amount(price.output_micros_per_million) : null,
          price ? t(tenant && own ? "tenantPricingOverride" : "defaultPricing") : null,
          ctx.can("editor") ? box("actions",
            button(t(own ? "editPrice" : tenant ? "setTenantPrice" : "setPrice"), () => priceEditor(model, tenant, price || {}), "text-button"),
            own ? button(t("remove"), () => remove(t("removeModelPrice"),
              t(tenant ? "removeTenantPriceHelp" : "removePriceHelp"), (next) => {
                const settings = tenant ? next.access.tenants[tenant] : next.access;
                delete settings.model_prices[model];
              }), "text-button") : null) : null];
      })));
  }
  return {upstreams, clients, tenants, prices};
}
