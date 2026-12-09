import {
  el, box, button, tag, card, cardHead, grid, field, choices, read, integer, micros, amount, duration,
} from "/admin/components.js";

import {t, calendarPeriods, formatNumber, formatList, translatedOptions} from "/admin/i18n.js";

const protocols = [["chat_completions", "Chat Completions"], ["responses", "Responses"], ["messages", "Messages"]];
const periods = calendarPeriods.map((period) => [period, period]);
const defaults = {max_attempts: 1, consecutive_failures: null, cooldown_secs: 30};
const quotaModes = [["observe", "observe"], ["enforce", "enforce"], ["reserve", "quotaReserve"]];
const aggregations = [["total", "combined"], ["each", "each"]];
const words = (items, value) => t(items.find(([id]) => id === value)?.[1] ?? value);
const sources = (config) => config.upstream ? [config.upstream] : config.upstreams || [];
const sourceName = (source) => source.name || t("defaultInstance");
const sourceModels = (source) => source.model ? [source.model] : source.models || [];
const providerModel = (source, model) => Object.hasOwn(source.model_aliases || {}, model) ? source.model_aliases[model] : model;
const modelWeight = (source, model) => Object.hasOwn(source.model_weights || {}, model) ? source.model_weights[model] : source.weight ?? 1;
const modelNames = (value) => value.split(/[,，\n]/).map((name) => name.trim()).filter(Boolean);
const models = (config) => [...new Set(sources(config).flatMap(sourceModels))].sort();
const upstreamChoices = (config, model, current = []) => {
  const names = sources(config).filter((source) => sourceModels(source).includes(model)).map((source) => source.name || "default");
  return [...new Set([...names, ...current])].map((name) => [name, name === "default" ? t("defaultInstance") : name]);
};
const list = (items) => items?.length ? formatList(items) : t("all");
const digits = (name, label, value, required = false, help) =>
  field(name, label, {value, pattern: "[0-9]+", required, help});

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
  const priceRows = (model) => {
    const prices = ctx.draft.access?.model_prices;
    return prices && Object.hasOwn(prices, model) ? prices[model] : undefined;
  };
  let selectedTenant = "";
  let selectedUpstreamTab = "instances";

  function remove(title, description, apply) {
    ctx.drawer(title, [el("p", description)], async () => {
      const next = clone();
      apply(next);
      await ctx.commitDraft(next);
    }, {label: t("removeFromDraft")});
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
    const modelValues = new Map(Object.entries(item.model_aliases || {}));
    const modelWeights = new Map(Object.entries(item.model_weights || {}));
    const syncMappings = () => {
      for (const control of mappings.querySelectorAll("input")) {
        const values = control.name === "provider_model" ? modelValues : modelWeights;
        values.set(control.dataset.model, control.value);
      }
      const names = new Set(modelNames(modelField.querySelector("input").value));
      mappings.replaceChildren(...Array.from(names, (model) => {
        const mapping = field("provider_model", t("providerModelFor", {model}), {
          value: modelValues.get(model), placeholder: model,
        });
        mapping.querySelector("input").dataset.model = model;
        const weight = digits("model_weight", t("modelWeightFor", {model}), modelWeights.get(model), false, t("inheritUpstreamWeight"));
        weight.querySelector("input").dataset.model = model;
        return box("field-row", mapping, weight);
      }));
    };
    function collect(form) {
      const input = read(form);
      const list = modelNames(input.get("models"));
      if (!list.length) problem(t("modelRequired"), "models");
      if (new Set(list).size !== list.length) problem(t("duplicateModel"), "models");
      const supported = input.all("protocol");
      if (!supported.length) problem(t("protocolRequired"));
      const countProtocols = input.all("token_count_protocol");
      const credential = input.get("credential");
      const name = validName(input.get("name"), t("instanceName"));
      const priority = integer(input.get("priority"));
      if (priority !== null && priority > 65535) problem(t("priorityOutOfRange"), "priority");
      const weight = integer(input.get("weight"));
      if (weight === 0 || weight > 65535) problem(t("weightOutOfRange"), "weight");
      const legacy = position === 0 && ctx.draft.upstream;
      const singleModel = item.model === list[0] && list.length === 1;
      const targets = input.all("provider_model").map((value) => value.trim());
      const aliases = Object.fromEntries(list.map((model, index) => [model, targets[index]])
        .filter(([model, target]) => target && target !== model));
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
        weight: weight ?? undefined,
        model_weights: Object.keys(weights).length ? weights : undefined,
        protocols: item.protocols == null && supported.length === protocols.length ? null : supported,
        token_count_protocols: countProtocols.length ? countProtocols : undefined,
        request_chat_stream_usage: input.get("chat_stream_usage") === "enabled" ? true : undefined,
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
      box("field-row", digits("priority", t("upstreamPriority"), item.priority, false, t("upstreamPriorityHelp")),
        digits("weight", t("upstreamWeight"), item.weight, false, t("upstreamWeightHelp"))),
      modelField, mappings,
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

  async function upstreams(view) {
    view.heading(t("modelsAndUpstreams"), ctx.can("editor") ? button(t("routingPolicy"), resilienceEditor) : null);
    const tabs = box("tabs");
    for (const [name, value] of [[t("upstreamInstances"), "instances"], [t("modelRouting"), "routes"]]) {
      const tab = button(name, () => { selectedUpstreamTab = value; ctx.navigate(); });
      tab.setAttribute("aria-selected", value === selectedUpstreamTab);
      tabs.append(tab);
    }
    view.main.append(tabs);
    const add = ctx.can("owner") ? button(t("addUpstream"), () => upstreamEditor({}).catch((error) => ctx.notify(error.message, true)), "primary") : null;
    const items = sources(ctx.draft);
    if (selectedUpstreamTab === "routes") {
      view.main.append(listFilter(t("modelRouting"), [t("model"), ...protocols.map(([, title]) => title)],
        models(ctx.draft).map((model) => [model, ...protocols.map(([protocol]) => formatList(items.filter((item) =>
          sourceModels(item).includes(model) && (!item.protocols || item.protocols.includes(protocol)))
          .sort((a, b) => (a.priority ?? 0) - (b.priority ?? 0)).map((item) => {
            const provider = providerModel(item, model);
            const alias = provider === model ? "" : ` · ${provider}`;
            return `${sourceName(item)}${alias} · ${t("upstreamWeightValue", {weight: formatNumber(modelWeight(item, model))})}`;
          })) || "—")]), [add]));
      return;
    }
    view.main.append(listFilter(t("upstreamInstances"), [t("instance"), t("baseUrl"), t("boundModels"), t("protocol"), t("upstreamPriority"), t("upstreamWeight"), t("actions")], items.map((item, index) => [
      sourceName(item), item.base_url, list(sourceModels(item)), box("stack",
        el("span", list((item.protocols || protocols.map(([key]) => key)).map((key) => words(protocols, key)))),
        item.token_count_protocols?.length ? el("small", t("tokenCountingProtocols", {protocols: list(item.token_count_protocols.map((key) => words(protocols, key)))})) : null),
      item.priority ?? 0,
      item.weight ?? 1,
      ctx.can("owner") ? box("actions", button(t("edit"), () => upstreamEditor(item, index).catch((error) => ctx.notify(error.message, true)), "text-button"),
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
    const knownModels = [...new Set([...models(ctx.draft), ...(item.models || [])])];
    const modelChoices = choices("model", t("availableModels"), knownModels, item.models || []);
    const modelFields = knownModels.map((model, index) => {
      const suffix = "_" + index;
      const output = "model_output" + suffix;
      const rate = "model_rate" + suffix;
      const concurrent = "model_concurrent" + suffix;
      const grant = "model_protocol" + suffix;
      const upstream = "model_upstream" + suffix;
      const policy = Object.hasOwn(item.model_traffic || {}, model) ? item.model_traffic[model] : {};
      const panel = el("details");
      const selectedUpstreams = Object.hasOwn(item.model_upstreams || {}, model) ? item.model_upstreams[model] : [];
      const routes = choices(upstream, t("allowedUpstreams"), upstreamChoices(ctx.draft, model, selectedUpstreams), selectedUpstreams);
      routes.append(el("small", t("clientUpstreamPolicyHelp")));
      panel.append(el("summary", t("modelTrafficFor", {model})), box("stack",
        choices(grant, t("allowedModelProtocols"), protocols, policy.protocols ?? protocols.map(([key]) => key)),
        routes,
        box("field-row", digits(rate, t("requestsPerSecond"), policy.requests_per_second, false, t("modelTrafficInherited")),
          digits(concurrent, t("concurrencyLimit"), policy.max_concurrent_requests, false, t("modelTrafficInherited"))),
        digits(output, t("modelOutputLimitFor", {model}),
          Object.hasOwn(item.model_output_limits || {}, model) ? item.model_output_limits[model] : null)));
      panel.addEventListener("invalid", () => { panel.open = true; }, true);
      return {model, panel, output, rate, concurrent, grant, upstream};
    });
    ctx.drawer(position == null ? t("addClient") : t("editClient"), [
      field("name", t("clientName"), {value: item.name, required: true}),
      field("credential", t("clientCredential"), {choices: preserveChoice(credentialOptions(inventory, "client"), ref(item)), value: ref(item), required: true}),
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
      box("stack", ...modelFields.map(({panel}) => panel)),
    ], async (form) => {
      const input = read(form);
      const next = clone();
      const clients = access(next).clients ??= [];
      const value = {name: validName(input.get("name"), t("clientName")), ...reference(input.get("credential")),
        tenant: input.get("tenant") || undefined, models: input.all("model"),
        requests_per_second: integer(input.get("rate")), max_concurrent_requests: integer(input.get("concurrency")),
        traffic_scope: input.get("traffic_scope") === "cluster" ? "cluster" : undefined,
        max_request_body_bytes: integer(input.get("body_size")) ?? undefined,
        max_output_tokens: integer(input.get("output_limit")) ?? undefined};
      const outputLimits = [];
      const modelTraffic = [];
      const upstreamPolicies = [];
      const tenantRoutes = ctx.draft.access?.tenants?.[value.tenant]?.model_upstreams || {};
      for (const {model, panel, output, rate, concurrent, grant, upstream} of modelFields) {
        if (panel.hidden) continue;
        const allowed = input.all(grant);
        const selectedUpstreams = input.all(upstream);
        const outputLimit = integer(input.get(output));
        const rateLimit = integer(input.get(rate));
        const concurrencyLimit = integer(input.get(concurrent));
        if (!allowed.length) {
          panel.open = true;
          problem(t("modelProtocolRequired", {model}));
        }
        if (Object.hasOwn(tenantRoutes, model) && selectedUpstreams.some((name) => !tenantRoutes[model].includes(name))) {
          panel.open = true;
          problem(t("clientUpstreamOutsideTenant", {model}));
        }
        for (const [name, limit] of [[output, outputLimit], [rate, rateLimit], [concurrent, concurrencyLimit]]) {
          if (limit === 0) {
            panel.open = true;
            problem(t("positiveValueOrBlank"), name);
          }
        }
        if (outputLimit != null) outputLimits.push([model, outputLimit]);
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
      if (modelTraffic.length) value.model_traffic = Object.fromEntries(modelTraffic);
      if (upstreamPolicies.length) value.model_upstreams = Object.fromEntries(upstreamPolicies);
      if (clients.some((c, index) => index !== position && c.name === value.name)) problem(t("clientExists"), "name");
      if (value.requests_per_second === 0) problem(t("positiveRequestRate"), "rate");
      if (value.max_concurrent_requests === 0) problem(t("positiveConcurrency"), "concurrency");
      if (value.max_request_body_bytes === 0 || value.max_request_body_bytes > 2097152) {
        problem(t("requestBodyLimitOutOfRange"), "body_size");
      }
      if (value.max_output_tokens === 0) problem(t("positiveValueOrBlank"), "output_limit");
      if (position == null) clients.push(value);
      else clients[position] = value;
      await ctx.commitDraft(next);
    }, {onRender(form) {
      const sync = () => {
        const selected = new Set(read(form).all("model"));
        for (const {model, panel} of modelFields) {
          panel.hidden = !selected.has(model);
          for (const input of panel.querySelectorAll("input")) input.disabled = panel.hidden;
        }
      };
      modelChoices.addEventListener("change", sync);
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
    view.heading(t("client"), ctx.can("editor") ? button(t("addClient"), () => clientEditor({}).catch((error) => ctx.notify(error.message, true)), "primary") : null);
    const rows = (ctx.draft.access?.clients || []).map((value, index) => [
      value.name, value.tenant, value.models?.length ? formatList(value.models) : t("none"), value.credential_id ? names.get(value.credential_id) || t("retiredCredential") : value.api_key_env,
      t(value.traffic_scope === "cluster" ? "trafficScopeCluster" : "trafficScopeNode"),
      value.requests_per_second, value.max_concurrent_requests,
      value.max_request_body_bytes || value.max_output_tokens || value.model_output_limits || value.model_traffic || value.model_upstreams ? box("stack",
        value.max_request_body_bytes ? el("span", t("clientBodyLimitSummary", {count: formatNumber(value.max_request_body_bytes)})) : null,
        value.max_output_tokens ? el("span", t("clientOutputLimitSummary", {count: formatNumber(value.max_output_tokens)})) : null,
        ...Object.entries(value.model_output_limits || {}).map(([model, count]) => el("span",
          t("clientModelOutputLimitSummary", {model, count: formatNumber(count)}))),
        value.model_traffic ? el("span", t("clientModelTrafficCount", {count: formatNumber(Object.keys(value.model_traffic).length)})) : null,
        value.model_upstreams ? el("span", t("clientUpstreamPolicyCount", {count: formatNumber(Object.keys(value.model_upstreams).length)})) : null) : null,
      ctx.can("editor") ? box("actions", button(t("edit"), () => clientEditor(value, index).catch((error) => ctx.notify(error.message, true)), "text-button"),
        button(t("remove"), () => remove(t("removeClient"), t("removeClientHelp", {name: value.name}),
          (next) => access(next).clients.splice(index, 1)), "text-button")) : null,
    ]);
    view.main.append(listFilter(t("clientAccess"), [t("client"), t("tenant"), t("model"), t("credential"), t("trafficLimitScope"), t("requestRateShort"),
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
    if (rule.tokens != null || !enabled.length) enabled.push("tokens");
    const limits = choices("limits", t("limitTypes"), [["cost", t("cost")], ["tokens", "Token"]], enabled);
    const fee = box("field-row",
      field("cost", t("costLimit"), {value: amount(rule.cost_micros), pattern: "[0-9]+(\\.[0-9]{1,6})?"}),
      field("currency", t("currency"), {value: rule.currency || "CNY", pattern: "[A-Z]{3}"}));
    const token = digits("tokens", t("tokenLimit"), rule.tokens);
    const reserveInput = digits("reserve_input_tokens", t("quotaReserveInput"), rule.reserve_input_tokens, false, t("quotaReserveInputHelp"));
    const summary = el("p", "", "notice");
    const boundClients = (ctx.draft.access?.clients || []).filter((client) => client.tenant === tenant).map((client) => client.name);
    ctx.drawer(position == null ? t("addQuota") : t("editQuota"), [
      field("name", t("quotaName"), {value: rule.name, placeholder: t("quotaExample")}),
      limits, fee, token,
      choices("period", t("quotaPeriod"), translatedOptions(periods), [rule.period || "day"], "radio"),
      choices("clients", t("clientScope"), boundClients, rule.clients || []),
      choices("models", t("modelScope"), models(ctx.draft), rule.models || []),
      choices("aggregation", t("aggregation"), translatedOptions(aggregations), [rule.aggregation || "total"], "radio"),
      choices("mode", t("onLimitExceeded"), translatedOptions(quotaModes), [rule.mode || "observe"], "radio"), reserveInput, summary,
    ], async (form) => {
      const input = read(form);
      const types = input.all("limits");
      if (!types.length) problem(t("limitTypeRequired"));
      const count = types.includes("tokens") ? integer(input.get("tokens")) : null;
      const cost = types.includes("cost") ? micros(input.get("cost")) : null;
      const mode = input.get("mode");
      const reserve = mode === "reserve" ? integer(input.get("reserve_input_tokens")) : null;
      if (types.includes("tokens") && (count == null || count === 0)) problem(t("positiveTokenLimit"), "tokens");
      if (types.includes("cost") && (cost == null || cost === 0)) problem(t("positiveCostLimit"), "cost");
      if (mode === "reserve" && !reserve) problem(t("positiveTokenLimit"), "reserve_input_tokens");
      const value = {name: input.get("name").trim() || undefined, period: input.get("period"), mode,
        aggregation: input.get("aggregation"), clients: input.all("clients"), models: input.all("models"),
        tokens: count, cost_micros: cost, currency: cost == null ? null : input.get("currency"), reserve_input_tokens: reserve ?? undefined};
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
        fee.hidden = !input.all("limits").includes("cost");
        token.hidden = !input.all("limits").includes("tokens");
        for (const field of fee.querySelectorAll("input")) {
          field.disabled = fee.hidden;
          field.required = !fee.hidden;
        }
        token.querySelector("input").disabled = token.hidden;
        token.querySelector("input").required = !token.hidden;
        reserveInput.hidden = input.get("mode") !== "reserve";
        reserveInput.querySelector("input").disabled = reserveInput.hidden;
        reserveInput.querySelector("input").required = !reserveInput.hidden;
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

  function tenantUpstreamEditor(tenant) {
    const current = ctx.draft.access.tenants[tenant].model_upstreams || {};
    const names = [...new Set([...models(ctx.draft), ...Object.keys(current)])];
    const fields = names.map((model, index) => {
      const selected = Object.hasOwn(current, model) ? current[model] : [];
      return choices(`tenant_upstream_${index}`, model, upstreamChoices(ctx.draft, model, selected), selected);
    });
    ctx.drawer(t("editTenantUpstreams"), [el("p", t("tenantUpstreamPolicyHelp"), "muted"), ...fields], async (form) => {
      const input = read(form);
      const next = clone();
      const scoped = Object.fromEntries(names.map((model, index) => [model, input.all(`tenant_upstream_${index}`)])
        .filter(([, names]) => names.length));
      const settings = next.access.tenants[tenant];
      if (Object.keys(scoped).length) settings.model_upstreams = scoped;
      else delete settings.model_upstreams;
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
    const rules = ctx.draft.access.tenants[tenant].quotas;
    const members = (ctx.draft.access.clients || []).filter((client) => client.tenant === tenant);
    view.main.append(card(null, box("toolbar", select, tag(t("tenantClientCount", {count: formatNumber(members.length)})),
      edit ? button(t("removeTenant"), () => remove(t("removeTenant"), t("removeTenantHelp", {name: tenant}), (next) => {
        if (members.length) problem(t("tenantHasClients"));
        delete next.access.tenants[tenant];
      }), "danger") : null)));
    const checkStatus = button(t("viewActiveQuotas"), () => quotaStatus(tenant));
    checkStatus.disabled = !Object.hasOwn(ctx.active.config.access?.tenants || {}, tenant);
    const upstreamRows = Object.entries(ctx.draft.access.tenants[tenant].model_upstreams || {});
    view.main.append(card(null, cardHead(t("tenantUpstreamPolicy"),
      edit ? button(t("editTenantUpstreams"), () => tenantUpstreamEditor(tenant)) : null),
      grid([t("model"), t("allowedUpstreams")], upstreamRows.map(([model, names]) => [model, list(names)]), t("tenantUpstreamsUnrestricted"))));
    view.main.append(card(null, cardHead(t("quotaRules"), checkStatus, edit ? button(t("addQuota"), () => quotaEditor(tenant, {}, undefined), "primary") : null),
      grid([t("rule"), t("limit"), t("period"), t("scope"), t("handling"), t("actions")], rules.map((rule, index) => [
        rule.name || t("numberedRule", {number: index + 1}),
        box("stack", rule.cost_micros == null ? null : el("div", `${rule.currency} ${amount(rule.cost_micros)}`),
          rule.tokens == null ? null : el("div", t("tokenCount", {count: formatNumber(rule.tokens)}))),
        words(periods, rule.period), box("", el("div", t("scopedClients", {names: list(rule.clients)})),
          el("div", `${t("scopedModels", {names: list(rule.models)})} · ${words(aggregations, rule.aggregation)}`, "muted")),
        box("stack", tag(words(quotaModes, rule.mode), rule.mode === "observe" ? "info" : "warn"),
          rule.reserve_input_tokens ? el("span", t("quotaReserveInputAmount", {count: formatNumber(rule.reserve_input_tokens)})) : null),
        edit ? box("actions", button(t("edit"), () => quotaEditor(tenant, rule, index), "text-button"),
          button(t("remove"), () => remove(t("removeQuota"), t("removeQuotaHelp"), (next) =>
            next.access.tenants[tenant].quotas.splice(index, 1)), "text-button")) : null,
      ]))));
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
      result.replaceChildren(grid([t("rule"), t("periodUtc"), t("tokensUsed"), t("tokensReserved"), t("costUsed"), t("costReserved"), t("status")], response.status.map((status) => {
        const rule = response.rules[status.rule];
        return [rule.name || t("numberedRule", {number: status.rule + 1}), `${status.window_start} → ${status.window_end}`,
          formatNumber(status.tokens_used), formatNumber(status.tokens_reserved),
          status.cost_micros_used == null ? "—" : `${rule.currency} ${amount(status.cost_micros_used)}`,
          status.cost_micros_reserved == null ? "—" : `${rule.currency} ${amount(status.cost_micros_reserved)}`,
          tag(status.exceeded ? t("quotaExceeded") : t("withinQuota"), status.exceeded ? "warn" : "ok")];
      }), t("noMatchingQuotas")));
    }, {label: t("queryUsage")});
  }

  function priceEditor(model) {
    const value = priceRows(model) || {};
    ctx.drawer(t("editModelPrice", {model}), [
      el("p", t("priceUnitHelp"), "muted"),
      field("currency", t("currency"), {value: value.currency || "CNY", required: true, pattern: "[A-Z]{3}"}),
      field("input", t("inputPrice"), {value: amount(value.input_micros_per_million), required: true}),
      field("cached", t("cachedInputPrice"), {value: amount(value.cached_input_micros_per_million), help: t("cachedInputPriceHelp")}),
      field("output", t("outputPrice"), {value: amount(value.output_micros_per_million), required: true}),
    ], async (form) => {
      const input = read(form);
      const next = clone();
      const prices = access(next).model_prices ??= {};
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
    view.main.append(listFilter(t("pricesPerMillion"), [t("model"), t("currency"), t("input"), t("cacheHitInput"), t("output"), t("actions")],
      [...new Set([...models(ctx.draft), ...Object.keys(ctx.draft.access?.model_prices || {})])].sort().map((model) => {
        const price = priceRows(model);
        return [model, price?.currency, price ? amount(price.input_micros_per_million) : null,
          price ? price.cached_input_micros_per_million == null ? t("sameAsInput") : amount(price.cached_input_micros_per_million) : null,
          price ? amount(price.output_micros_per_million) : null, ctx.can("editor") ? box("actions",
            button(price ? t("editPrice") : t("setPrice"), () => priceEditor(model), "text-button"),
            price ? button(t("remove"), () => remove(t("removeModelPrice"), t("removePriceHelp"), (next) =>
              delete next.access.model_prices[model]), "text-button") : null) : null];
      })));
  }
  return {upstreams, clients, tenants, prices};
}
