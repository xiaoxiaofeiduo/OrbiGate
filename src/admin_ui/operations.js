import {el, box, button, tag, card, cardHead, grid, field, read, metrics, amount, time, duration} from "/admin/components.js";

const periods = [["day", "日"], ["week", "周"], ["month", "月"], ["quarter", "季度"]];
const states = {complete: "完整", partial: "部分", not_attempted: "未转发", not_observed: "未记录",
  not_received: "未收到响应", disabled: "未启用", expired: "已过期", unavailable: "不可用",
  queued: "等待归档入库", metadata_only: "仅记录元数据", failed: "归档失败"};
const baseLegs = ["client_request", "upstream_request", "upstream_response", "client_response"];
const legNames = ["客户端 → 网关 · 请求", "网关 → 上游 · 请求", "上游 → 网关 · 响应", "网关 → 客户端 · 响应"];
const num = (value) => value == null ? "—" : value.toLocaleString();
const protocolName = (name) => ({chat_completions: "Chat Completions", responses: "Responses", messages: "Messages"}[name] || name);
const outcomeName = (name) => ({success: "成功", upstream_error: "上游错误", upstream_timeout: "上游超时",
  client_cancelled: "客户端取消", incomplete: "流式响应中断"}[name] || name);
const total = (usage) => usage?.input == null || usage.output == null ? null : BigInt(usage.input) + BigInt(usage.output);
const archiveState = (state) => states[state] || state || "—";
const requestPath = (id) => "/logs/" + encodeURIComponent(id);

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
  form.append(...fields, button("查询", null, "primary", "submit"));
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
  const labels = ["未命中缓存的输入", "缓存命中的输入", "输出"];
  const colors = ["#0958d9", "#91caff", "#546981"];
  const count = total(usage);
  const legend = box("token-legend", ...labels.map((label, index) =>
    box("legend-item", el("span", "", "legend-dot token-" + index), el("span", label), el("strong", num(values[index])))));
  if (count == null || values.some((value) => value == null)) {
    return card("Token 分布", legend, el("p", "上游尚未提供绘制完整分布所需的分类数据。", "muted"));
  }
  if (count === 0n) return card("Token 分布", legend);
  let start = 0;
  const context = chart.getContext("2d");
  for (let i = 0; i < values.length; i++) {
    const width = Number(values[i]) / Number(count) * chart.width;
    context.fillStyle = colors[i];
    context.fillRect(start, 0, width, chart.height);
    start += width;
  }
  chart.setAttribute("aria-hidden", "true");
  return card("Token 分布", chart, legend);
}

function summaryRows(rows) {
  return rows.map((record) => [
    time(record.started_unix_ms), link(record.request_id, "requests/" + record.request_id), record.model, record.client, record.tenant,
    tag(record.status ?? record.outcome, record.outcome === "success" ? "ok" : "bad"),
    num(total(record.usage)), duration(record.sse_first_event_seconds), duration(record.duration_seconds),
  ]);
}

function requestGrid(rows) {
  return grid(["时间", "请求 ID", "模型", "客户端", "租户", "状态", "Token 总量", "SSE 首帧", "耗时"], summaryRows(rows));
}

export function operationPages(ctx) {
  let requestFilters = {client: "", tenant: "", model: "", outcome: "", from: "", to: ""};
  let usageFilters = {period: "day"};
  const refresh = () => button("刷新", () => ctx.navigate());

  async function overview(view) {
    view.heading("运行总览", refresh());
    const [summary, recent, nodes] = await Promise.all([
      ctx.api("/overview"), ctx.api("/logs" + queryString({limit: 8, outcome: "failed", from_ms: Date.now() - 86400000})),
      ctx.refreshNodes(),
    ]);
    if (!view.current()) return;
    view.main.append(metrics([
      ["请求数 · 近 24 小时", num(summary.requests)],
      ["成功率 · 近 24 小时", summary.requests ? (100 * Number(summary.success) / Number(summary.requests)).toFixed(1) + "%" : "—"],
      ["SSE 首帧 P95", duration(summary.first_event_p95)],
      ["在线节点", nodes.nodes.filter((item) => item.online).length],
    ]), card(null, cardHead("近期异常请求", link("查看全部请求", "requests")), requestGrid(recent.logs)),
    card(null, cardHead("节点与配置", link("查看系统与节点", "system")), nodeGrid(nodes)));
  }

  async function requests(view) {
    const [, id] = view.route.split("/");
    if (id) return requestDetail(view, id);
    view.heading("请求与归档", refresh());
    const filters = [
      ...[["client", "客户端"], ["tenant", "租户"], ["model", "模型"]].map(([name, label]) => field(name, label, {value: requestFilters[name]})),
      field("outcome", "结果", {value: requestFilters.outcome, choices: [["", "全部"], ["success", "成功"], ["failed", "异常"]]}),
      field("from", "开始时间", {type: "datetime-local", value: requestFilters.from}),
      field("to", "结束时间", {type: "datetime-local", value: requestFilters.to}),
    ];
    const requestTable = box("stack");
    const status = el("p", "", "muted");
    const search = filterForm(filters, (data) => {
      requestFilters = Object.fromEntries(Object.keys(requestFilters).map((key) => [key, data.get(key).trim()]));
      ctx.navigate();
    });
    const requestId = filterForm([field("requestId", "请求 ID", {
      placeholder: "粘贴 x-request-id", required: true,
      pattern: "[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}",
    })], (data) => { location.hash = "requests/" + data.get("requestId"); });
    requestId.querySelector("button").textContent = "打开详情";
    requestId.querySelector("button").classList.remove("primary");
    search.append(button("清空", () => {
      requestFilters = {client: "", tenant: "", model: "", outcome: "", from: "", to: ""};
      ctx.navigate();
    }));
    view.main.append(card("查询请求", box("stack", search, requestId, status)), card("请求列表", requestTable));
    const {from, to, ...selected} = requestFilters;
    const bounds = {from_ms: from ? new Date(from).getTime() : null, to_ms: to ? new Date(to).getTime() : null};
    if (bounds.from_ms != null && bounds.to_ms != null && bounds.from_ms >= bounds.to_ms) {
      status.textContent = "结束时间应晚于开始时间。";
      return;
    }
    let records = [];
    async function load(cursor) {
      status.textContent = "正在查询…";
      try {
        const result = await ctx.api("/logs" + queryString({...selected, ...bounds, cursor, limit: 25}));
        if (!view.current()) return;
        records = records.concat(result.logs);
        requestTable.replaceChildren(requestGrid(records));
        if (result.next_cursor) {
          const next = button("加载更多", async () => {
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
    view.heading("请求详情", link("返回请求列表", "requests"), refresh());
    const path = requestPath(id);
    const [record, manifest] = await Promise.all([
      ctx.api(path),
      ctx.api(path + "/exchange").catch((error) => {
        if (error.status === 404) return null;
        throw error;
      }),
    ]);
    if (!view.current()) return;
    const usage = record.usage || {};
    view.main.append(card(null, box("actions request-id", tag(outcomeName(record.outcome), record.outcome === "success" ? "ok" : "bad"),
      el("code", record.request_id, "mono"), tag(record.stream ? "SSE" : "JSON")),
    metrics([["模型", record.model], ["客户端", record.client], ["租户", record.tenant], ["接口", protocolName(record.endpoint)],
      ["请求时间", time(record.started_unix_ms)], ["HTTP 状态", record.status], ["总耗时", duration(record.duration_seconds)],
      ["SSE 首帧", duration(record.sse_first_event_seconds)]], "facts")),
    card("Token 用量", metrics([["总量", num(total(usage))], ["输入", num(usage.input)],
      ["输入缓存命中", num(usage.input_cache_hit)], ["输出", num(usage.output)]]),
    el("p", (record.usage_final ? "已收到最终用量。" : "尚无最终用量，已报告的值可能不完整。") +
      (record.usage_event_limit ? " 已达到流式用量采集上限。" : ""), "muted")),
    tokenDistribution(usage), card("上游尝试", grid(["尝试", "实例", "HTTP 状态", "上游响应头耗时", "结果"],
      (record.upstream_attempts || []).map((item, index) =>
        [index + 1, item.upstream, item.status, duration(item.header_seconds), outcomeName(item.outcome)]))));
    if (!manifest) {
      view.main.append(card("请求与响应归档", el("p", "归档状态 · " + archiveState(record.archive_state), "muted")));
      return;
    }
    const stages = manifest.stages || {};
    const retries = Object.keys(stages).filter((leg) => !baseLegs.includes(leg)).sort((a, b) =>
      a.split("_").at(-1) - b.split("_").at(-1) || a.localeCompare(b));
    const rows = [...baseLegs, ...retries].map((leg) => {
      const stage = stages[leg];
      const head = stage?.http;
      const index = baseLegs.indexOf(leg);
      const title = legNames[index] || legNames[leg.startsWith("upstream_request") ? 1 : 2] + " · 第 " + leg.split("_").at(-1) + " 次";
      const hasBody = stage?.body_file && !manifest.bodies_expired_at;
      return [title, archiveState(stage?.state), head?.method_or_status, num(head?.bytes),
        head ? button("查看", () => inspectArchive(path, leg, title, head, hasBody), "text-button") : "—"];
    });
    view.main.append(card("请求与响应归档",
      manifest.bodies_expired_at ? el("p", "正文已过保留期，仍可查看元数据。", "muted") : null,
      grid(["阶段", "状态", "方法 / 状态码", "字节", "操作"], rows)));
  }

  function inspectArchive(path, leg, title, head, hasBody) {
    const route = path + "/bodies/" + leg;
    const headers = (list) => grid(["名称", "值"], (list || []).map(({name, value}) =>
      [name, typeof value === "string" ? value : JSON.stringify(value)]));
    const preview = el("pre", "", "code");
    preview.hidden = true;
    const actions = hasBody ? [
      ["预览正文", async () => {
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
        preview.textContent = output + (remaining <= 0 ? "\n\n[预览上限 64 KiB]" : "");
        preview.hidden = false;
      }],
      ["下载正文", async () => {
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
    ctx.drawer(title, [metrics([["方法 / 状态码", head.method_or_status], ["目标", head.target], ["字节", num(head.bytes)]], "facts"),
      card("HTTP 头", headers(head.headers)), head.trailers?.length ? card("HTTP 尾部字段", headers(head.trailers)) : null, preview],
    null, {secondary: actions});
  }

  async function usage(view) {
    view.heading("用量与费用", refresh());
    const config = ctx.active.config;
    const tenants = Object.keys(config.access?.tenants || {}).sort();
    const clients = config.access?.clients || [];
    const tenant = usageFilters.tenant || tenants[0];
    const filters = filterForm([
      field("tenant", "租户", {value: tenant, suggestions: tenants, required: true}),
      field("client", "客户端", {value: usageFilters.client, placeholder: "全部客户端",
        suggestions: clients.filter((item) => item.tenant === tenant).map((item) => item.name)}),
      field("model", "模型", {value: usageFilters.model, placeholder: "全部模型"}),
      field("period", "周期 · UTC", {value: usageFilters.period, choices: periods}),
      field("at", "所属日期 · UTC", {value: usageFilters.at, type: "date"}),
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
    view.main.append(card("统计范围", filters));
    if (!tenant) {
      view.main.append(card(null, el("p", "先在「租户与配额」建立并发布租户。", "muted")));
      return;
    }
    const {at, ...selected} = usageFilters;
    const {usage: rows, window_start: start, window_end: end} = await ctx.api("/usage" +
      queryString({...selected, tenant, at_ms: at ? Date.parse(at) : null}));
    if (!view.current()) return;
    const sum = (key) => rows.reduce((value, row) => value + BigInt(row[key] || 0), 0n);
    view.main.append(card("周期用量", el("p", `${start} 至 ${end}（结束日期不含）`, "muted"),
      metrics([["请求数", num(sum("requests"))], ["Token 总量", num(sum("input_tokens") + sum("output_tokens"))],
        ["输入", num(sum("input_tokens"))], ["缓存命中输入", num(sum("input_cache_hit_tokens"))], ["输出", num(sum("output_tokens"))]])),
    card("按模型和币种", grid(["模型", "请求", "输入", "缓存命中输入", "输出", "费用", "已计费 / 未计费",
      "缺少输入 / 缓存 / 输出", "中断 SSE"], rows.map((row) => [
      row.model, num(row.requests), num(row.input_tokens), num(row.input_cache_hit_tokens), num(row.output_tokens),
      row.currency && row.priced_requests > 0 ? `${amount(row.cost_micros)} ${row.currency}` : "—",
      `${num(row.priced_requests)} / ${num(row.unpriced_requests)}`,
      [row.missing_input_requests, row.missing_cache_hit_requests, row.missing_output_requests].map(num).join(" / "),
      num(row.interrupted_stream_requests),
    ]))));
  }

  function nodeGrid(result) {
    return grid(["节点", "状态", "生效版本", "待应用版本", "最近心跳"], result.nodes.map((node) => [
      node.id + (node.id === result.current ? "（当前）" : ""),
      tag(node.online ? node.blocked_revision ? "配置异常" : "在线" : "离线",
        node.online && !node.blocked_revision ? "ok" : "bad"), "r" + node.revision,
      node.blocked_revision ? "r" + node.blocked_revision : "—", time(node.last_seen_ms),
    ]));
  }

  const settingsLabels = {
    listen: "推理监听地址", admin_listen: "管理监听地址", metrics_listen: "指标监听地址", log_level: "日志级别",
    shutdown_timeout_secs: "优雅停机超时（秒）", archive_dir: "报文归档目录", archive_retention_days: "本地归档保留（天）",
    archive_max_bytes: "本地归档上限（字节）", log_retention_days: "数据库日志保留（天）",
    body_retention_days: "数据库正文保留（天）", config_sync_interval_secs: "配置同步间隔（秒）",
  };

  function settingsEditor(settings) {
    const optional = ["metrics_listen", "archive_dir", "log_retention_days", "body_retention_days"];
    const inputs = Object.entries(settingsLabels).map(([name, label]) => field(name, label, {
      value: settings[name], required: !optional.includes(name),
      pattern: /_(secs|days|bytes)$/.test(name) ? "[0-9]+" : undefined,
    }));
    ctx.drawer("编辑当前节点设置", [...inputs, el("p", "保存后等待下次受控重启。双节点应逐台排空、重启并验证。", "muted")],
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
        ctx.notify("已保存待重启设置。");
      }, {label: "保存待重启设置"});
  }

  async function system(view) {
    view.heading("系统与节点", refresh());
    const [nodes, settings] = await Promise.all([ctx.refreshNodes(), ctx.api("/system")]);
    if (!view.current()) return;
    const edit = button("编辑节点设置", () => settingsEditor(settings.pending || settings.active), "primary");
    edit.disabled = !settings.editable;
    const discard = settings.pending ? button("撤销待重启设置", () => ctx.drawer("撤销待重启设置",
      [el("p", "撤销后下次启动继续使用当前已生效设置。")], async () => {
        await ctx.request("/system/pending", {method: "DELETE"});
        ctx.closeDrawer();
        await ctx.navigate();
      }, {label: "确认撤销"})) : null;
    view.main.append(card("集群节点", nodeGrid(nodes)), card(null, cardHead("当前节点设置", edit, discard),
      settings.failure ? el("p", settings.failure, "notice error") : null,
      settings.pending ? el("p", "节点设置已保存，等待受控重启生效。", "notice") : null,
      settings.editable ? null : el("p", "为网关配置可写的 ORBIGATE_NODE_STATE_DIR 后，可保存待重启设置。", "muted"),
      grid(["设置", "当前生效", "待重启"], Object.entries(settingsLabels).map(([key, label]) =>
        [label, settings.active[key], settings.pending?.[key]]))));
  }

  return {overview, requests, usage, system};
}
