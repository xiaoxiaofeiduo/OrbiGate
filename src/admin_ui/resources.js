import {
  el, box, button, tag, card, cardHead, grid, field, choices, read, integer, micros, amount, duration,
} from "/admin/components.js";

const protocols = [["chat_completions", "Chat Completions"], ["responses", "Responses"], ["messages", "Messages"]];
const periods = [["day", "日"], ["week", "周"], ["month", "月"], ["quarter", "季度"]];
const defaults = {max_attempts: 1, consecutive_failures: null, cooldown_secs: 30};
const quotaModes = [["observe", "观测"], ["enforce", "拦截"]];
const aggregations = [["total", "合计计算"], ["each", "分别计算"]];
const words = (items, value) => items.find(([id]) => id === value)?.[1] || value;
const sources = (config) => config.upstream ? [config.upstream] : config.upstreams || [];
const sourceName = (source) => source.name || "默认实例";
const sourceModels = (source) => source.model ? [source.model] : source.models || [];
const models = (config) => [...new Set(sources(config).flatMap(sourceModels))].sort();
const list = (items) => items?.length ? items.join("、") : "全部";
const digits = (name, label, value, required = false, help) =>
  field(name, label, {value, pattern: "[0-9]+", required, help});

function problem(message, field) {
  const error = new Error(message);
  error.field = field;
  throw error;
}

function validName(value, label) {
  const text = value.trim();
  if (!text) problem(`${label}不能为空。`, "name");
  return text;
}

function listFilter(title, columns, rows, actions = []) {
  const matches = field("search", "筛选", {placeholder: "按名称、模型或状态筛选"});
  const input = matches.querySelector("input");
  input.setAttribute("aria-label", title + "筛选");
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
    }, {label: "从草稿移除"});
  }

  function credentialOptions(inventory, kind, allowNone = false) {
    return [
      ["", allowNone ? "无凭据" : "请选择凭据"],
      ...(inventory.environment?.[kind] || []).filter((item) => item.configured)
        .map((item) => [`env:${item.name}`, `环境变量 ${item.name}`]),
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
    if (selected && !options.some(([id]) => id === selected)) options.push([selected, "现有凭据"]);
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
    const protocolChoices = choices("protocol", "协议（可多选）", protocols, item.protocols ?? protocols.map(([key]) => key));
    const msgs = field("anthropic", "Messages 接口地址", {
      value: item.anthropic_base_url, type: "url", placeholder: "可留空，使用通用接口地址", pattern: "https?://.+",
    });
    const result = el("p", "", "muted");
    result.setAttribute("role", "status");
    function collect(form) {
      const input = read(form);
      const list = input.get("models").split(/[,，\n]/).map((v) => v.trim()).filter(Boolean);
      if (!list.length) problem("至少绑定一个模型。", "models");
      if (new Set(list).size !== list.length) problem("绑定模型不能重复。", "models");
      const supported = input.all("protocol");
      if (!supported.length) problem("至少勾选一种协议。");
      const credential = input.get("credential");
      const name = validName(input.get("name"), "实例名称");
      const legacy = position === 0 && ctx.draft.upstream;
      const singleModel = item.model === list[0] && list.length === 1;
      return {
        name: legacy && item.name == null && name === "default" ? null : name,
        base_url: input.get("base_url").trim(),
        anthropic_base_url: input.get("anthropic").trim() || null,
        model: singleModel ? list[0] : null, models: singleModel ? [] : list,
        protocols: item.protocols == null && supported.length === protocols.length ? null : supported,
        timeout_secs: integer(input.get("timeout")),
        ...reference(credential),
        without_credential: !credential && (implicit || item.without_credential) ? true : undefined,
      };
    }
    ctx.drawer(position == null ? "新增上游" : "编辑上游", [
      field("name", "实例名称", {value: item.name || (position == null ? "" : "default"), required: true}),
      field("base_url", "接口地址", {type: "url", value: item.base_url, required: true, pattern: "https?://.+"}),
      protocolChoices, msgs,
      field("credential", "凭据", {value: ref(item) || implicit, choices: options, help: "可在「客户端 → 凭据」创建或轮换。"}),
      digits("timeout", "请求超时（秒）", item.timeout_secs || 30, true),
      field("models", "绑定模型", {value: sourceModels(item).join(", "), required: true,
        placeholder: "deepseek-flash", help: "多个模型用逗号分隔。测试连接会用首个模型向所选协议各发送一次请求。"}),
      result,
    ], async (form) => {
      const value = collect(form);
      if (value.timeout_secs === 0) problem("请求超时必须大于 0。", "timeout");
      const next = clone();
      const items = sources(next).slice();
      if (items.some((other, index) => index !== position && (other.name || "default") === value.name)) {
        problem("实例名称已存在。", "name");
      }
      if (position == null) items.push(value);
      else items[position] = value;
      writeSources(next, items, inventory);
      await ctx.commitDraft(next);
    }, {
      secondary: [["测试连接", async (form) => {
        if (!form.reportValidity()) return;
        const upstream = collect(form);
        result.textContent = "正在逐项测试所选协议…";
        let output;
        try {
          output = await ctx.api("/upstreams/probe", {method: "POST", data: {upstream}});
        } catch (error) {
          result.textContent = "连接测试失败。";
          throw error;
        }
        result.replaceChildren(...output.results.map((row) => el("span",
          `${words(protocols, row.protocol)} · ${row.status ? "HTTP " + row.status : ({timeout: "超时", connection_failed: "连接失败", invalid_upstream_response: "响应无效"}[row.message] || "失败")} · ${row.elapsed_ms} ms`,
          "tag " + (row.ok ? "ok" : "bad"))));
        result.className = "actions";
      }]],
      onRender(form) {
        const sync = () => { msgs.hidden = !read(form).all("protocol").includes("messages"); };
        protocolChoices.addEventListener("change", sync);
        form.addEventListener("input", () => result.replaceChildren());
        sync();
      },
    });
  }

  function resilienceEditor() {
    const value = ctx.draft.resilience ?? defaults;
    ctx.drawer("编辑路由策略", [
      digits("max", "最多尝试次数", value.max_attempts, true, "包含第一次上游尝试。"),
      digits("failure", "连续失败摘除阈值", value.consecutive_failures, false, "留空时关闭自动摘除。"),
      digits("cooldown", "摘除冷却时间（秒）", value.cooldown_secs, true),
    ], async (form) => {
      const input = read(form);
      const next = clone();
      next.resilience = {max_attempts: integer(input.get("max")), consecutive_failures: integer(input.get("failure")),
        cooldown_secs: integer(input.get("cooldown"))};
      for (const [control, value] of [["max", next.resilience.max_attempts], ["failure", next.resilience.consecutive_failures], ["cooldown", next.resilience.cooldown_secs]]) {
        if (value === 0) problem("请输入大于 0 的值，或按说明留空。", control);
      }
      await ctx.commitDraft(next);
    });
  }

  async function upstreams(view) {
    view.heading("模型与上游", button("路由策略", resilienceEditor));
    const tabs = box("tabs");
    for (const [name, value] of [["上游实例", "instances"], ["模型路由", "routes"]]) {
      const tab = button(name, () => { selectedUpstreamTab = value; ctx.navigate(); });
      tab.setAttribute("aria-selected", value === selectedUpstreamTab);
      tabs.append(tab);
    }
    view.main.append(tabs);
    const add = button("新增上游", () => upstreamEditor({}).catch((error) => ctx.notify(error.message, true)), "primary");
    const items = sources(ctx.draft);
    if (selectedUpstreamTab === "routes") {
      view.main.append(listFilter("模型路由", ["模型", ...protocols.map(([, title]) => title)],
        models(ctx.draft).map((model) => [model, ...protocols.map(([protocol]) => items.filter((item) =>
          sourceModels(item).includes(model) && (!item.protocols || item.protocols.includes(protocol)))
          .map(sourceName).join("、") || "—")]), [add]));
      return;
    }
    view.main.append(listFilter("上游实例", ["实例", "接口地址", "绑定模型", "协议", "操作"], items.map((item, index) => [
      sourceName(item), item.base_url, list(sourceModels(item)), list((item.protocols || protocols.map(([key]) => key)).map((key) => words(protocols, key))),
      box("actions", button("编辑", () => upstreamEditor(item, index).catch((error) => ctx.notify(error.message, true)), "text-button"),
        button("移除", async () => {
          try {
            const inventory = await credentials();
            remove("移除上游", `从草稿移除 ${sourceName(item)}。`, (next) =>
              writeSources(next, sources(next).filter((_, i) => i !== index), inventory));
          } catch (error) { ctx.notify(error.message, true); }
        }, "text-button")),
    ]), [add]));
  }

  async function clientEditor(item, position) {
    const inventory = await credentials();
    const knownModels = [...new Set([...models(ctx.draft), ...(item.models || [])])];
    ctx.drawer(position == null ? "新增客户端" : "编辑客户端", [
      field("name", "客户端名称", {value: item.name, required: true}),
      field("credential", "客户端凭据", {choices: preserveChoice(credentialOptions(inventory, "client"), ref(item)), value: ref(item), required: true}),
      field("tenant", "所属租户", {choices: [["", "不关联租户"], ...tenantNames()], value: item.tenant || ""}),
      choices("model", "可用模型", knownModels, item.models || []),
      box("field-row", digits("rate", "每秒请求数", item.requests_per_second, false, "留空表示不设上限。"),
        digits("concurrency", "并发上限", item.max_concurrent_requests, false, "留空表示不设上限。")),
    ], async (form) => {
      const input = read(form);
      const next = clone();
      const clients = access(next).clients ??= [];
      const value = {name: validName(input.get("name"), "客户端名称"), ...reference(input.get("credential")),
        tenant: input.get("tenant") || undefined, models: input.all("model"),
        requests_per_second: integer(input.get("rate")), max_concurrent_requests: integer(input.get("concurrency"))};
      if (clients.some((c, index) => index !== position && c.name === value.name)) problem("客户端名称已存在。", "name");
      if (value.requests_per_second === 0) problem("请求速率应大于 0，或留空。", "rate");
      if (value.max_concurrent_requests === 0) problem("并发上限应大于 0，或留空。", "concurrency");
      if (position == null) clients.push(value);
      else clients[position] = value;
      await ctx.commitDraft(next);
    });
  }

  function createCredential(kind = "client") {
    const mode = kind === "client" ? [["", "自动生成"], ["manual", "输入现有值"]] : [["manual", "输入上游密钥"]];
    const secret = field("secret", kind === "client" ? "客户端密钥" : "上游密钥", {type: "password"});
    ctx.drawer("新增凭据", [
      field("name", "凭据名称", {required: true}), field("mode", "录入方式", {choices: mode, value: mode[0][0]}), secret,
    ], async (form, status, body) => {
      const input = read(form);
      const value = input.get("mode") ? input.get("secret").trim() : null;
      if (input.get("mode") && !value) problem("请输入密钥。", "secret");
      const result = await ctx.api("/credentials", {method: "POST", data: {name: validName(input.get("name"), "凭据名称"), kind, secret: value}});
      form.elements.namedItem("secret").value = "";
      if (result.secret) {
        // The generated plaintext is displayed only once and removed on drawer close.
        body.replaceChildren(el("p", "请复制并妥善保存本次生成的客户端密钥。"),
          box("card mono", el("code", result.secret)),
          button("复制密钥", async () => {
            try {
              await navigator.clipboard.writeText(result.secret);
              ctx.notify("已复制密钥。");
            } catch {
              ctx.notify("无法自动复制，请手动选中并复制密钥。", true);
            }
          }),
          button("完成", () => { ctx.closeDrawer(); ctx.navigate(); }, "primary"));
        form.querySelector(".form-footer").replaceChildren();
      } else {
        ctx.closeDrawer();
        await ctx.navigate();
        ctx.notify("凭据已保存，可在配置表单中选择。");
      }
    }, {label: "创建凭据", onRender(form) {
      const toggle = () => { secret.hidden = read(form).get("mode") !== "manual"; };
      form.elements.namedItem("mode").addEventListener("change", toggle);
      toggle();
    }});
  }

  async function clients(view) {
    const inventory = await credentials();
    if (!view.current()) return;
    const names = new Map((inventory.credentials || []).map((value) => [value.id, value.name]));
    view.heading("客户端", button("新增客户端", () => clientEditor({}).catch((error) => ctx.notify(error.message, true)), "primary"));
    const rows = (ctx.draft.access?.clients || []).map((value, index) => [
      value.name, value.tenant, value.models?.join("、") || "无", value.credential_id ? names.get(value.credential_id) || "凭据已停用" : value.api_key_env,
      value.requests_per_second, value.max_concurrent_requests,
      box("actions", button("编辑", () => clientEditor(value, index).catch((error) => ctx.notify(error.message, true)), "text-button"),
        button("移除", () => remove("移除客户端", `发布后 ${value.name} 将失去网关访问权限。`,
          (next) => access(next).clients.splice(index, 1)), "text-button")),
    ]);
    view.main.append(listFilter("客户端访问", ["客户端", "租户", "模型", "凭据", "请求/秒", "并发", "操作"], rows));
    const addKey = button("新增客户端凭据", () => createCredential("client"));
    const addUpstream = button("新增上游凭据", () => createCredential("upstream"));
    addKey.disabled = addUpstream.disabled = !inventory.enabled;
    view.main.append(card(null, cardHead("凭据", addKey, addUpstream),
      inventory.enabled ? null : el("p", "部署时配置凭据加密主密钥后，可从此处创建和轮换凭据。", "muted"),
      grid(["名称", "用途", "状态", "操作"], (inventory.credentials || []).map((value) => [
        value.name, value.kind === "client" ? "客户端" : "上游", tag(value.disabled ? "已停用" : "可用", value.disabled ? "" : "ok"),
        value.disabled ? "—" : button("停用", () => ctx.drawer("停用凭据", [
          el("p", `请先发布移除「${value.name}」引用的配置。停用后旧版本恢复需换用有效凭据。`),
        ], async () => {
          await ctx.request("/credentials/" + encodeURIComponent(value.id), {method: "DELETE"});
          ctx.closeDrawer();
          await ctx.navigate();
        }, {label: "确认停用"}), "text-button danger"),
      ]))));
  }

  function quotaEditor(tenant, rule, position) {
    const enabled = [];
    if (rule.cost_micros != null) enabled.push("cost");
    if (rule.tokens != null || !enabled.length) enabled.push("tokens");
    const limits = choices("limits", "限制类型", [["cost", "费用"], ["tokens", "Token"]], enabled);
    const fee = box("field-row",
      field("cost", "费用上限", {value: amount(rule.cost_micros), pattern: "[0-9]+(\\.[0-9]{1,6})?"}),
      field("currency", "币种", {value: rule.currency || "CNY", pattern: "[A-Z]{3}"}));
    const token = digits("tokens", "Token 上限", rule.tokens);
    const summary = el("p", "", "notice");
    const boundClients = (ctx.draft.access?.clients || []).filter((client) => client.tenant === tenant).map((client) => client.name);
    ctx.drawer(position == null ? "新增配额" : "编辑配额", [
      field("name", "规则名称", {value: rule.name, placeholder: "例如月度预算"}),
      limits, fee, token,
      choices("period", "统计周期", periods, [rule.period || "day"], "radio"),
      choices("clients", "客户端范围 · 不选表示全部", boundClients, rule.clients || []),
      choices("models", "模型范围 · 不选表示全部", models(ctx.draft), rule.models || []),
      choices("aggregation", "计算方式", aggregations, [rule.aggregation || "total"], "radio"),
      choices("mode", "超额处理", quotaModes, [rule.mode || "observe"], "radio"), summary,
    ], async (form) => {
      const input = read(form);
      const types = input.all("limits");
      if (!types.length) problem("至少选择一种限制类型。");
      const count = types.includes("tokens") ? integer(input.get("tokens")) : null;
      const cost = types.includes("cost") ? micros(input.get("cost")) : null;
      if (types.includes("tokens") && (count == null || count === 0)) problem("Token 上限应大于 0。", "tokens");
      if (types.includes("cost") && (cost == null || cost === 0)) problem("费用上限应大于 0。", "cost");
      const value = {name: input.get("name").trim() || undefined, period: input.get("period"), mode: input.get("mode"),
        aggregation: input.get("aggregation"), clients: input.all("clients"), models: input.all("models"),
        tokens: count, cost_micros: cost, currency: cost == null ? null : input.get("currency")};
      if (cost !== null && !/^[A-Z]{3}$/.test(value.currency)) problem("请输入三位大写币种代码。", "currency");
      if (value.aggregation === "each" && !value.clients.length && !value.models.length) {
        problem("分别计算需要至少选一个客户端或模型。");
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
        const clients = input.all("clients"), scope = input.all("models");
        summary.textContent = `${clients.length ? clients.join("、") : "全部客户端"} · ${scope.length ? scope.join("、") : "全部模型"} · 按 UTC 自然${words(periods, input.get("period"))}${words(aggregations, input.get("aggregation"))} · ${input.get("mode") === "observe" ? "超额只记录" : "超额拦截"}`;
      };
      form.addEventListener("change", sync);
      sync();
    }});
  }

  function tenants(view) {
    const names = tenantNames();
    if (!names.includes(selectedTenant)) selectedTenant = names[0] || "";
    const add = button("新增租户", () => ctx.drawer("新增租户", [field("name", "租户名称", {required: true})], async (form) => {
      const name = validName(read(form).get("name"), "租户名称");
      if (names.includes(name)) problem("租户已存在。", "name");
      const next = clone();
      next.access ??= {clients: []};
      next.access.tenants = {...next.access.tenants, [name]: {quotas: []}};
      selectedTenant = name;
      await ctx.commitDraft(next);
    }), "primary");
    view.heading("租户与配额", add);
    if (!selectedTenant) {
      view.main.append(card("租户", el("p", "暂无租户。新建租户后可设置配额并关联客户端。", "muted")));
      return;
    }
    const select = field("tenant", "选择租户", {choices: names, value: selectedTenant});
    select.addEventListener("change", (event) => { selectedTenant = event.target.value; ctx.navigate(); });
    const tenant = selectedTenant;
    const rules = ctx.draft.access.tenants[tenant].quotas;
    const members = (ctx.draft.access.clients || []).filter((client) => client.tenant === tenant);
    view.main.append(card(null, box("toolbar", select, tag(`${members.length} 个客户端`),
      button("移除租户", () => remove("移除租户", `从草稿移除 ${tenant} 和它的配额规则。`, (next) => {
        if (members.length) problem("还有客户端属于此租户，请先编辑相关客户端。");
        delete next.access.tenants[tenant];
      }), "danger"))));
    const checkStatus = button("查看生效配额", () => quotaStatus(tenant));
    checkStatus.disabled = !Object.hasOwn(ctx.active.config.access?.tenants || {}, tenant);
    view.main.append(card(null, cardHead("配额规则", checkStatus, button("新增配额", () => quotaEditor(tenant, {}, undefined), "primary")),
      grid(["规则", "上限", "周期", "生效范围", "处理", "操作"], rules.map((rule, index) => [
        rule.name || `规则 ${index + 1}`,
        box("stack", rule.cost_micros == null ? null : el("div", `${rule.currency} ${amount(rule.cost_micros)}`),
          rule.tokens == null ? null : el("div", `${rule.tokens.toLocaleString()} Token`)),
        words(periods, rule.period), box("", el("div", `客户端：${list(rule.clients)}`),
          el("div", `模型：${list(rule.models)} · ${words(aggregations, rule.aggregation)}`, "muted")),
        tag(words(quotaModes, rule.mode), rule.mode === "enforce" ? "warn" : "info"),
        box("actions", button("编辑", () => quotaEditor(tenant, rule, index), "text-button"),
          button("移除", () => remove("移除配额", "发布后该规则将停止生效。", (next) =>
            next.access.tenants[tenant].quotas.splice(index, 1)), "text-button")),
      ]))));
  }

  function quotaStatus(tenant) {
    const clients = (ctx.active.config.access?.clients || []).filter((item) => item.tenant === tenant);
    const client = field("client", "客户端", {choices: clients.map((item) => item.name), required: true});
    const model = field("model", "模型", {choices: [], required: true});
    const result = box("stack");
    function sync() {
      const selected = clients.find((item) => item.name === client.querySelector("select").value);
      model.querySelector("select").replaceChildren(...(selected?.models || []).map((name) => new Option(name, name)));
      result.replaceChildren();
    }
    client.addEventListener("change", sync);
    model.addEventListener("change", () => result.replaceChildren());
    sync();
    ctx.drawer("查询生效配额", [client, model, result], async (form) => {
      const data = read(form);
      const query = new URLSearchParams({tenant, client: data.get("client"), model: data.get("model")});
      const response = await ctx.api("/quotas?" + query);
      if (query.get("client") !== read(form).get("client") || query.get("model") !== read(form).get("model")) return;
      result.replaceChildren(grid(["规则", "UTC 周期", "Token 已用", "费用已用", "状态"], response.status.map((status) => {
        const rule = response.rules[status.rule];
        return [rule.name || `规则 ${status.rule + 1}`, `${status.window_start} → ${status.window_end}`,
          status.tokens_used?.toLocaleString(), status.cost_micros_used == null ? "—" : `${rule.currency} ${amount(status.cost_micros_used)}`,
          tag(status.exceeded ? "超额" : "未超额", status.exceeded ? "warn" : "ok")];
      }), "当前选择没有匹配的生效配额。"));
    }, {label: "查询用量"});
  }

  function priceEditor(model) {
    const value = priceRows(model) || {};
    ctx.drawer(`编辑 ${model} 的单价`, [
      el("p", "金额按每百万 Token 计价。", "muted"),
      field("currency", "币种", {value: value.currency || "CNY", required: true, pattern: "[A-Z]{3}"}),
      field("input", "输入单价", {value: amount(value.input_micros_per_million), required: true}),
      field("cached", "缓存命中输入单价", {value: amount(value.cached_input_micros_per_million), help: "留空时按普通输入单价计费。"}),
      field("output", "输出单价", {value: amount(value.output_micros_per_million), required: true}),
    ], async (form) => {
      const input = read(form);
      const next = clone();
      const prices = access(next).model_prices ??= {};
      if (!/^\d+(\.\d{1,6})?$/.test(input.get("input"))) problem("输入单价应为非负金额，最多六位小数。", "input");
      if (!/^\d+(\.\d{1,6})?$/.test(input.get("output"))) problem("输出单价应为非负金额，最多六位小数。", "output");
      Object.defineProperty(prices, model, {enumerable: true, configurable: true, writable: true, value: {
        currency: input.get("currency"), input_micros_per_million: micros(input.get("input")),
        cached_input_micros_per_million: micros(input.get("cached")), output_micros_per_million: micros(input.get("output")),
      }});
      await ctx.commitDraft(next);
    });
  }

  function prices(view) {
    view.heading("模型定价");
    view.main.append(listFilter("模型单价 · 每百万 Token", ["模型", "币种", "输入", "缓存命中输入", "输出", "操作"],
      [...new Set([...models(ctx.draft), ...Object.keys(ctx.draft.access?.model_prices || {})])].sort().map((model) => {
        const price = priceRows(model);
        return [model, price?.currency, price ? amount(price.input_micros_per_million) : null,
          price ? price.cached_input_micros_per_million == null ? "同输入" : amount(price.cached_input_micros_per_million) : null,
          price ? amount(price.output_micros_per_million) : null, box("actions",
            button(price ? "编辑单价" : "设置单价", () => priceEditor(model), "text-button"),
            price ? button("移除", () => remove("移除模型单价", "发布后，新请求的费用会标记为未定价。", (next) =>
              delete next.access.model_prices[model]), "text-button") : null)];
      })));
  }
  return {upstreams, clients, tenants, prices};
}
