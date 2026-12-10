import assert from "node:assert/strict";
import {access, readFile} from "node:fs/promises";
import {join} from "node:path";
import {setTimeout as delay} from "node:timers/promises";
import {chromium} from "playwright";

const [origin, requestId, model, inference, archiveDirectory] = process.argv.slice(2);
const adminKey = process.env.ORBIGATE_CONSOLE_TEST_ADMIN;
const clientKey = process.env.ORBIGATE_CONSOLE_TEST_CLIENT;
const providerModel = "fixture-provider-model";
const browser = await chromium.launch();

try {
  const page = await browser.newPage({viewport: {width: 1280, height: 900}});
  page.setDefaultTimeout(7000);
  const heading = (name) => page.getByRole("heading", {name, exact: true}).waitFor();
  const button = (name) => page.getByRole("button", {name, exact: true});
  const link = (name) => page.getByRole("link", {name, exact: true});
  const cell = (name) => page.getByRole("cell", {name, exact: true});
  const openFixtureRequest = async (id = requestId) => {
    await link("Requests and archives").click();
    await page.getByRole("textbox", {name: "Request ID", exact: true}).fill(id);
    await button("Open details").click();
  };
  const login = async (keyField, connectButton, key = adminKey) => {
    await page.getByRole("textbox", {name: keyField, exact: true}).fill(key);
    await button(connectButton).click();
  };
  const language = async (action, code) => {
    await page.getByLabel(action, {exact: true}).click();
    await page.locator(`#language-options button[lang="${code}"]`).click();
    assert.equal(await page.locator("html").getAttribute("lang"), code);
  };
  const waitForLogId = async (id, suffix = "") => {
    for (let retry = 0; retry < 30; retry++) {
      const stored = await page.request.get(origin + "/v1/admin/logs/" + id + suffix, {
        headers: {Authorization: "Bearer " + adminKey},
      });
      if (stored.ok()) return stored.json();
      assert.equal(stored.status(), 404);
      await delay(100);
    }
    assert.fail("request did not reach the request log");
  };
  const waitForLog = (response, suffix) => waitForLogId(response.headers()["x-request-id"], suffix);

  await page.goto(origin + "/admin/");
  await heading("连接管理台");
  await language("切换语言", "en");
  await heading("Connect to the admin console");
  await login("Admin key", "Connect");
  await heading("Overview");
  await page.getByText("No failed requests in this window.", {exact: true}).waitFor();

  await link("Requests and archives").click();
  await page.getByRole("textbox", {name: "Node", exact: true}).fill("console-test-node");
  await page.getByRole("textbox", {name: "Configuration revision", exact: true}).fill("1");
  await page.getByRole("combobox", {name: "Endpoint", exact: true}).selectOption("chat_completions");
  await page.getByRole("textbox", {name: "Attempted upstream", exact: true}).fill("default");
  const scopedLogs = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return url.pathname === "/v1/admin/logs" && url.searchParams.get("node_id") === "console-test-node"
      && url.searchParams.get("attempted_upstream") === "default";
  });
  await button("Search").click();
  const scoped = await scopedLogs;
  assert.equal(scoped.status(), 200);
  assert.deepEqual((await scoped.json()).logs.map((entry) => entry.request_id), [requestId]);
  const fixtureRow = page.getByRole("row").filter({has: link(requestId)});
  await fixtureRow.getByText("console-test-node · r1 · default", {exact: true}).waitFor();
  await link(requestId).click();
  await heading("Token breakdown");
  await page.getByText("console-test-node", {exact: true}).waitFor();
  const manifest = await page.request.get(origin + "/v1/admin/logs/" + requestId + "/exchange", {
    headers: {Authorization: "Bearer " + adminKey},
  });
  assert.equal(manifest.status(), 200);
  const fixtureArchive = await manifest.json();
  assert.equal(fixtureArchive.node_id, "console-test-node");
  assert.equal(fixtureArchive.config_revision, 1);
  const bootstrapRecord = await (await page.request.get(origin + `/v1/admin/logs/${requestId}`, {
    headers: {Authorization: "Bearer " + adminKey},
  })).json();
  assert.equal(bootstrapRecord.tenant, null);
  assert.equal(bootstrapRecord.billing.status, "priced");
  assert.equal(bootstrapRecord.billing.currency, "CNY");
  assert.equal(fixtureArchive.billing.cost, bootstrapRecord.billing.cost);
  await link("Back to requests").click();
  await button("Clear").click();

  await link("Models and upstreams").click();
  const healthPath = "/v1/admin/upstreams/health";
  const refreshHealth = () => button("Refresh").click();
  await button("Upstream health").click();
  await page.locator("#page").getByText("Active revision r1", {exact: true}).waitFor();
  const healthRow = (label) => page.getByRole("row").filter({has: cell(label)});
  await healthRow("Chat Completions").getByText("Ejection disabled", {exact: true}).waitFor();
  await language("Change language", "zh-CN");
  await healthRow("Chat Completions").getByText("未启用摘除", {exact: true}).waitFor();
  await language("切换语言", "en");
  await button("Upstream instances").click();
  await button("Routing policy").click();
  await page.locator('input[name="max"]').fill("4");
  await page.locator('input[name="failure"]').fill("1");
  await page.locator('input[name="cooldown"]').fill("3");
  await button("Save draft").click();
  await button("Edit").click();
  await heading("Edit upstream");
  await page.locator('input[name="priority"]').fill("10");
  await page.getByRole("dialog").locator('input[name="upstream_concurrency"]').fill("4");
  await page.getByRole("dialog").locator('input[name="upstream_request_rate"]').fill("300");
  await page.getByRole("dialog").locator('select[name="upstream_traffic_scope"]').selectOption("cluster");
  await page.locator('input[name="weight"]').fill("5");
  await page.getByRole("textbox", {name: `Upstream model ID for ${model}`, exact: true}).fill(providerModel);
  await page.getByRole("textbox", {name: new RegExp(`^Priority for ${model} `)}).fill("0");
  await page.getByRole("textbox", {name: new RegExp(`^Weight for ${model} `)}).fill("7");
  await page.locator('input[name="token_count_protocol"][value="responses"]').check();
  await page.locator('input[name="token_count_protocol"][value="messages"]').check();
  await page.getByRole("checkbox", {name: "Request final Chat Completions usage", exact: true}).check();
  await page.getByRole("checkbox", {name: "Enable zero-output cache warmup", exact: true}).check();
  await page.getByRole("checkbox", {name: "Isolate failures by model", exact: true}).check();
  await page.getByRole("checkbox", {name: "Try another upstream on 429", exact: true}).check();
  await page.getByRole("checkbox", {name: "Forward upstream rate-limit headers", exact: true}).check();
  await page.locator('input[name="retry_after_max_secs"]').fill("3");
  await page.getByRole("textbox", {name: /^Recovery probe model/}).fill(model);
  await button("Test connection").click();
  await page.getByText(/^Responses · Input token counting · HTTP 200/).waitFor();
  await page.getByText(/^Messages · Input token counting · HTTP 200/).waitFor();
  await button("Save draft").click();
  await cell("10").waitFor();
  await cell("5").waitFor();
  await button("Model routing").click();
  await page.getByRole("row").filter({has: cell(model)}).getByText(providerModel, {exact: false}).first().waitFor();
  await page.getByRole("row").filter({has: cell(model)}).getByText("weight 7", {exact: false}).first().waitFor();
  await page.getByRole("row").filter({has: cell(model)}).getByText("priority 0", {exact: false}).first().waitFor();

  await link("Tenants and quotas").click();
  await button("Add tenant").click();
  await page.getByRole("textbox", {name: "Tenant name", exact: true}).fill("verification");
  await button("Save draft").click();
  await button("Edit tenant routing").click();
  await page.getByRole("dialog").getByRole("checkbox", {name: "Default instance", exact: true}).check();
  await page.getByRole("dialog").getByRole("checkbox", {name: "Messages", exact: true}).uncheck();
  await page.getByRole("dialog").getByRole("combobox", {name: "Generation mode", exact: true}).selectOption("json");
  const tenantPriority = page.getByRole("dialog").getByRole("textbox", {name: "Default instance", exact: true});
  assert.equal(await tenantPriority.getAttribute("placeholder"), "0");
  await tenantPriority.fill("7");
  await button("Save draft").click();
  await page.getByText("Default instance · priority 7", {exact: true}).waitFor();
  await cell("Non-streaming JSON only").waitFor();
  await button("Add quota").click();
  await page.getByRole("textbox", {name: "Token limit", exact: true}).fill("2000");
  await page.getByRole("radio", {name: "Per client", exact: true}).check();
  await page.getByRole("radio", {name: "Reserve before forwarding", exact: true}).check();
  const tokenCategory = page.getByRole("combobox", {name: "Token category", exact: true});
  await tokenCategory.selectOption("output");
  assert.equal(await page.locator('input[name="reserve_input_tokens"]').isVisible(), false);
  await tokenCategory.selectOption("input");
  await page.getByRole("textbox", {name: /^Input Token budget per request/}).fill("64");
  await button("Save draft").click();
  await page.getByText("Input budget of 64 Tokens per request", {exact: true}).waitFor();
  await button("Add quota").click();
  const quotaDrawer = page.getByRole("dialog");
  await quotaDrawer.getByRole("checkbox", {name: "Token", exact: true}).uncheck();
  await quotaDrawer.getByRole("checkbox", {name: "Requests", exact: true}).check();
  await quotaDrawer.getByRole("textbox", {name: "Request limit per period", exact: true}).fill("100");
  await quotaDrawer.getByRole("radio", {name: "Per model", exact: true}).check();
  await quotaDrawer.getByRole("radio", {name: "Reserve before forwarding", exact: true}).check();
  assert.equal(await quotaDrawer.locator('input[name="reserve_input_tokens"]').isVisible(), false);
  await quotaDrawer.getByRole("button", {name: "Save draft", exact: true}).click();
  await page.getByText("100 requests", {exact: true}).waitFor();

  await link("Clients").click();
  const clientRow = page.getByRole("row").filter({has: cell("console-test")});
  await clientRow.getByRole("button", {name: "Edit", exact: true}).click();
  await heading("Edit client");
  await page.locator('input[name="allowed_source_cidrs"]').fill("127.0.0.1/32, 2001:db8::/32");
  await page.locator('select[name="tenant"]').selectOption("verification");
  await page.getByRole("textbox", {name: /^Request body limit/}).fill("512");
  await page.getByRole("textbox", {name: /^Output tokens per request When set/}).fill("128");
  await page.locator('input[name="json_duration"]').fill("4");
  await page.locator('input[name="max_request_upload_secs"]').fill("7");
  await page.locator('input[name="max_upstream_attempts"]').fill("4");
  await page.getByRole("textbox", {name: /^Maximum stream duration \(seconds\)/}).fill("6");
  await page.getByRole("textbox", {name: /^First output timeout \(seconds\)/}).fill("5");
  await page.locator('input[name="stream_output_idle"]').fill("9");
  await page.locator('input[name="max_stream_response_bytes"]').fill("9000");
  const summary = page.getByText(`Traffic policy for ${model}`, {exact: true});
  const policy = page.locator("details").filter({has: summary});
  await summary.click();
  const clientMode = policy.getByRole("combobox", {name: "Generation mode", exact: true});
  assert.equal(await clientMode.locator("option").first().textContent(), "Tenant policy (Non-streaming JSON only)");
  await clientMode.selectOption("json");
  await policy.getByRole("textbox", {name: `Request body limit for ${model} (bytes)`, exact: true}).fill("320");
  await policy.getByRole("textbox", {name: `Output tokens per request for ${model}`, exact: true}).fill("64");
  await policy.locator('input[name="model_json_duration_0"]').fill("3");
  await policy.locator('input[name="model_attempts_0"]').fill("3");
  await policy.getByRole("textbox", {name: `Maximum stream duration for ${model} (seconds)`, exact: false}).fill("2");
  await policy.getByRole("textbox", {name: `First output timeout for ${model} (seconds)`, exact: false}).fill("1");
  await policy.locator('input[name="model_output_idle_0"]').fill("6");
  await policy.locator('input[name="model_stream_response_bytes_0"]').fill("7000");
  await policy.getByRole("textbox", {name: /^Requests per second/}).fill("200");
  await policy.getByRole("textbox", {name: /^Concurrency limit/}).fill("3");
  await policy.getByText("Tenant allows Chat Completions, Responses.", {exact: true}).waitFor();
  assert(await policy.getByRole("checkbox", {name: "Messages", exact: true}).isChecked());
  await policy.getByRole("group", {name: "Allowed upstreams", exact: true})
    .getByRole("checkbox", {name: "Default instance", exact: true}).check();
  await policy.getByText("Upstream priority overrides", {exact: true}).click();
  const clientPriority = policy.getByRole("textbox", {name: "Default instance", exact: true});
  assert.equal(await clientPriority.getAttribute("placeholder"), "7");
  await clientPriority.fill("4");
  await button("Save draft").click();
  await page.getByText(`${model} body ≤ 320 bytes`, {exact: true}).waitFor();
  await page.getByText(`${model} ≤ 64 tokens`, {exact: true}).waitFor();
  await page.getByText(`${model} stream ≤ 2 s`, {exact: true}).waitFor();

  await link("Tenants and quotas").click();
  await button("Edit tenant per-request limits").click();
  const tenantRequestDrawer = page.getByRole("dialog");
  await tenantRequestDrawer.locator('input[name="max_request_body_bytes"]').fill("400");
  await tenantRequestDrawer.locator('input[name="max_output_tokens"]').fill("80");
  await tenantRequestDrawer.locator('input[name="max_json_duration_secs"]').fill("2");
  await tenantRequestDrawer.locator('input[name="max_request_upload_secs"]').fill("4");
  await tenantRequestDrawer.locator('input[name="max_upstream_attempts"]').fill("3");
  await tenantRequestDrawer.locator('input[name="max_stream_duration_secs"]').fill("4");
  await tenantRequestDrawer.locator('input[name="max_stream_first_output_secs"]').fill("3");
  await tenantRequestDrawer.locator('input[name="max_stream_output_idle_secs"]').fill("5");
  await tenantRequestDrawer.locator('input[name="max_stream_response_bytes"]').fill("8000");
  await tenantRequestDrawer.getByText(`Per-request limits for ${model}`, {exact: true}).click();
  await tenantRequestDrawer.locator('input[name="max_request_body_bytes_0"]').fill("256");
  await tenantRequestDrawer.locator('input[name="max_output_tokens_0"]').fill("48");
  await tenantRequestDrawer.locator('input[name="max_json_duration_secs_0"]').fill("1");
  await tenantRequestDrawer.locator('input[name="max_upstream_attempts_0"]').fill("2");
  await tenantRequestDrawer.locator('input[name="max_stream_duration_secs_0"]').fill("1");
  await tenantRequestDrawer.locator('input[name="max_stream_first_output_secs_0"]').fill("2");
  await tenantRequestDrawer.locator('input[name="max_stream_output_idle_secs_0"]').fill("2");
  await tenantRequestDrawer.locator('input[name="max_stream_response_bytes_0"]').fill("6000");
  await button("Save draft").click();
  await heading("Tenant per-request limits");
  await cell("48").waitFor();
  await button("Edit tenant traffic limits").click();
  await page.getByRole("dialog").locator('input[name="rate"]').fill("300");
  await page.getByRole("dialog").locator('input[name="concurrency"]').fill("8");
  await page.getByRole("dialog").locator('input[name="rate_0"]').fill("200");
  await page.getByRole("dialog").locator('input[name="concurrency_0"]').fill("5");
  await page.getByRole("checkbox", {name: "Switch tenant clients to shared limits across nodes (1)", exact: true}).check();
  await button("Save draft").click();
  await heading("Tenant traffic limits");
  await cell("300").waitFor();
  await cell("Shared across nodes").waitFor();

  await link("Model pricing").click();
  await heading("Model pricing");
  await page.getByRole("row").filter({has: cell(model)}).getByRole("button", {name: "Edit price", exact: true}).click();
  await heading(`Edit prices for ${model}`);
  await page.locator('input[name="cache_write"]').fill("1.25");
  await page.locator('input[name="cache_write_1h"]').fill("2");
  await page.getByRole("textbox", {name: "Output price", exact: true}).fill("2.5");
  await button("Save draft").click();
  await cell("2.5").waitFor();
  await page.getByRole("combobox", {name: "Pricing scope", exact: true}).selectOption("verification");
  await cell("Default price").waitFor();
  await button("Set tenant price").click();
  await heading(`Edit prices for ${model} in verification`);
  assert.equal(await page.getByRole("textbox", {name: "Output price", exact: true}).inputValue(), "2.5");
  assert.equal(await page.locator('input[name="cache_write"]').inputValue(), "1.25");
  await page.locator('input[name="cache_write_1h"]').fill("3");
  await page.getByRole("textbox", {name: "Currency", exact: true}).fill("USD");
  await page.getByRole("textbox", {name: "Output price", exact: true}).fill("4.5");
  await button("Save draft").click();
  await cell("Tenant price override").waitFor();
  await cell("4.5").waitFor();
  await language("Change language", "zh-CN");
  await heading("模型定价");
  await cell("4.5").waitFor();

  await link("发布与历史").click();
  await cell("模型优先级").waitFor();
  await cell("租户模型协议").waitFor();
  await cell("模型生成响应模式").first().waitFor();
  await cell("恢复探测模型").waitFor();
  await cell("按模型隔离故障").waitFor();
  await cell("上游返回 429 时尝试其他实例").waitFor();
  await cell("模型级流式时长限制").waitFor();
  await cell("模型级 JSON 转发时限").waitFor();
  await cell("模型级首输出时限").waitFor();
  await cell("租户流量上限").waitFor();
  await cell("租户模型流量上限").waitFor();
  await cell("租户单价覆盖").waitFor();
  await button("校验草稿").click();
  await page.getByText("基于 r1 的草稿校验通过。", {exact: true}).waitFor();
  await language("切换语言", "en");
  await heading("Publishing and history");
  assert(await button("Publish new revision").isEnabled(), "language switching cleared draft validation");
  const nodesEndpoint = "**/v1/admin/nodes";
  let peerApplied = false;
  await page.route(nodesEndpoint, async (route) => {
    const response = await route.fetch();
    const snapshot = await response.json();
    if (snapshot.published_revision === 2) {
      const now = snapshot.sampled_at_ms;
      snapshot.nodes.push(
        {id: "peer", revision: peerApplied ? 2 : 1, config_status: peerApplied ? "applied" : "pending", last_seen_ms: now},
        {id: "failed-peer", revision: 1, config_status: "blocked", blocked_revision: 2, last_seen_ms: now},
        {id: "offline-peer", revision: 1, config_status: "offline", last_seen_ms: now - 21000},
      );
    }
    await route.fulfill({response, json: snapshot});
  });
  await button("Publish new revision").click();
  await page.getByText("Published r2.", {exact: true}).waitFor();
  const rollout = page.locator(".card").filter({has: page.getByRole("heading", {name: "Configuration rollout", exact: true})});
  await rollout.getByText("Latest published revision r2", {exact: true}).waitFor();
  const peerRow = (name) => rollout.getByRole("row").filter({has: cell(name)});
  await peerRow("peer").getByText("Waiting for sync", {exact: true}).waitFor();
  await peerRow("failed-peer").getByText("Configuration error", {exact: true}).waitFor();
  await peerRow("offline-peer").getByText("Offline", {exact: true}).waitFor();
  peerApplied = true;
  await peerRow("peer").getByText("Applied", {exact: true}).waitFor();
  await page.unroute(nodesEndpoint);
  await button("Refresh rollout").click();
  await peerRow("peer").waitFor({state: "hidden"});
  const settings = await page.request.get(origin + "/v1/admin/config", {headers: {Authorization: "Bearer " + adminKey}});
  const {config} = await settings.json();
  assert.equal(config.upstream.model_aliases[model], providerModel);
  assert.equal(config.upstream.priority, 10);
  assert.equal(config.upstream.model_priorities[model], 0);
  assert.equal(config.upstream.max_concurrent_requests, 4);
  assert.equal(config.upstream.requests_per_second, 300);
  assert.equal(config.upstream.weight, 5);
  assert.equal(config.upstream.model_weights[model], 7);
  assert.deepEqual(config.upstream.token_count_protocols, ["responses", "messages"]);
  assert.equal(config.upstream.request_chat_stream_usage, true);
  assert.equal(config.upstream.messages_cache_warmup, true);
  assert.equal(config.upstream.recovery_probe_model, model);
  assert.equal(config.upstream.isolate_model_failures, true);
  assert.equal(config.upstream.fallback_on_rate_limit, true);
  assert.equal(config.upstream.forward_rate_limit_headers, true);
  assert.equal(config.upstream.retry_after_max_secs, 3);
  assert.equal(config.upstream.traffic_scope, "cluster");
  assert.equal(config.resilience.consecutive_failures, 1);
  const readHealth = async () => {
    const response = await page.request.get(origin + healthPath, {headers: {Authorization: "Bearer " + adminKey}});
    assert.equal(response.status(), 200);
    return response.json();
  };
  const healthy = await readHealth();
  assert.deepEqual(healthy.shared_active_requests, {});
  assert.equal(healthy.revision, 2);
  assert.equal(healthy.health.failure_threshold, 1);
  assert.deepEqual(healthy.health.endpoints.map(({endpoint}) => endpoint), [
    "chat_completions", "responses", "messages", "responses_input_tokens", "messages_count_tokens",
  ]);
  assert(healthy.health.endpoints.every(({state}) => state === "available"));
  assert(healthy.health.endpoints.every((endpoint) => endpoint.model === model));
  assert.deepEqual(healthy.health.instances, [{instance: "default", active_requests: 0, max_concurrent_requests: 4,
    requests_per_second: 300, suspended: false, shared_concurrency: true, shared_retry_after: true}]);
  assert.deepEqual(healthy.shared_requests_in_window, {});
  assert.deepEqual(healthy.shared_retry_after_seconds, {});
  const client = config.access.clients[0];
  assert.equal(client.tenant, "verification");
  assert.equal(client.max_request_upload_secs, 7);
  assert.equal(client.max_stream_output_idle_secs, 9);
  assert.deepEqual(client.model_stream_output_idle_limits, {[model]: 6});
  assert.equal(client.max_stream_response_bytes, 9000);
  assert.deepEqual(client.model_stream_response_limits, {[model]: 7000});
  assert.equal(client.max_upstream_attempts, 4);
  assert.deepEqual(client.model_upstream_attempt_limits, {[model]: 3});
  const [quota, requestQuota] = config.access.tenants.verification.quotas;
  assert.equal(config.access.model_prices[model].output_micros_per_million, 2500000);
  assert.equal(config.access.model_prices[model].cache_write_input_micros_per_million, 1250000);
  assert.equal(config.access.model_prices[model].cache_write_1h_input_micros_per_million, 2000000);
  assert.equal(config.access.tenants.verification.model_prices[model].cache_write_1h_input_micros_per_million, 3000000);
  assert.equal(config.access.tenants.verification.model_prices[model].currency, "USD");
  assert.equal(config.access.tenants.verification.model_prices[model].output_micros_per_million, 4500000);
  assert.deepEqual(config.access.tenants.verification.model_protocols[model], ["chat_completions", "responses"]);
  assert.deepEqual(config.access.tenants.verification.model_generation_modes, {[model]: "json"});
  assert.deepEqual(config.access.tenants.verification.model_upstreams[model], ["default"]);
  assert.deepEqual(config.access.tenants.verification.model_upstream_priorities[model], {default: 7});
  assert.deepEqual(config.access.tenants.verification.traffic_limits, {requests_per_second: 300, max_concurrent_requests: 8});
  assert.deepEqual(config.access.tenants.verification.model_traffic_limits[model], {requests_per_second: 200, max_concurrent_requests: 5});
  assert.deepEqual(config.access.tenants.verification.request_limits, {
    max_request_body_bytes: 400, max_request_upload_secs: 4, max_output_tokens: 80, max_upstream_attempts: 3, max_json_duration_secs: 2, max_stream_duration_secs: 4, max_stream_first_output_secs: 3,
    max_stream_output_idle_secs: 5, max_stream_response_bytes: 8000,
    models: {[model]: {max_request_body_bytes: 256, max_output_tokens: 48, max_upstream_attempts: 2, max_json_duration_secs: 1, max_stream_duration_secs: 1, max_stream_first_output_secs: 2, max_stream_output_idle_secs: 2, max_stream_response_bytes: 6000}},
  });
  for (const [limits, reason] of [
    [{max_request_body_bytes: 2097153}, /max_request_body_bytes/],
    [{models: {[model]: {max_request_body_bytes: 2097153}}}, /max_request_body_bytes/],
    [{models: {"unknown-model": {max_output_tokens: 48}}}, /unknown model/],
    [{models: {[model]: {}}}, /requires at least one limit/],
  ]) {
    const invalidPolicy = structuredClone(config);
    invalidPolicy.access.tenants.verification.request_limits = limits;
    const invalid = await page.request.post(origin + "/v1/admin/config/validate", {
      headers: {Authorization: "Bearer " + adminKey}, data: {expected_revision: 2, config: invalidPolicy},
    });
    assert.equal(invalid.status(), 400);
    assert.match((await invalid.json()).error.message, reason);
  }
  const localMember = structuredClone(config);
  delete localMember.access.clients[0].traffic_scope;
  const localValidation = await page.request.post(origin + "/v1/admin/config/validate", {
    headers: {Authorization: "Bearer " + adminKey}, data: {expected_revision: 2, config: localMember},
  });
  assert.equal(localValidation.status(), 400);
  assert.match((await localValidation.json()).error.message, /cluster traffic scope/);
  const incompatibleClient = structuredClone(config);
  incompatibleClient.access.clients[0].model_traffic[model].protocols = ["messages"];
  const incompatibleValidation = await page.request.post(origin + "/v1/admin/config/validate", {
    headers: {Authorization: "Bearer " + adminKey}, data: {expected_revision: 2, config: incompatibleClient},
  });
  assert.equal(incompatibleValidation.status(), 400);
  assert.match((await incompatibleValidation.json()).error.message, /conflicts with the client's allowed protocols/);
  const conflictingMode = structuredClone(config);
  conflictingMode.access.clients[0].model_generation_modes[model] = "streaming";
  const conflictingModeValidation = await page.request.post(origin + "/v1/admin/config/validate", {
    headers: {Authorization: "Bearer " + adminKey}, data: {expected_revision: 2, config: conflictingMode},
  });
  assert.equal(conflictingModeValidation.status(), 400);
  assert.match((await conflictingModeValidation.json()).error.message, /conflicts with the client's generation mode/);
  assert.equal(quota.mode, "reserve");
  assert.equal(quota.aggregation, "per_client");
  assert.deepEqual(quota.clients, []);
  assert.equal(quota.token_category, "input");
  assert.equal(quota.reserve_input_tokens, 64);
  assert.equal(requestQuota.requests, 100);
  assert.equal(requestQuota.mode, "reserve");
  assert.equal(requestQuota.aggregation, "per_model");
  assert.deepEqual(requestQuota.models, []);
  assert.equal(requestQuota.reserve_input_tokens, undefined);
  assert.equal(client.traffic_scope, "cluster");
  assert.equal(client.max_request_body_bytes, 512);
  assert.deepEqual(client.model_request_body_limits, {[model]: 320});
  assert.equal(client.max_output_tokens, 128);
  assert.equal(client.max_json_duration_secs, 4);
  assert.deepEqual(client.model_json_duration_limits, {[model]: 3});
  assert.equal(client.max_stream_duration_secs, 6);
  assert.deepEqual(client.model_stream_duration_limits, {[model]: 2});
  assert.equal(client.max_stream_first_output_secs, 5);
  assert.deepEqual(client.model_stream_first_output_limits, {[model]: 1});
  assert.equal(client.model_output_limits[model], 64);
  assert.deepEqual(client.model_upstreams[model], ["default"]);
  assert.deepEqual(client.model_upstream_priorities[model], {default: 4});
  assert.deepEqual(client.model_generation_modes, {[model]: "json"});
  assert.deepEqual(client.model_traffic[model], {
    requests_per_second: 200, max_concurrent_requests: 3,
  });
  const policyUrl = origin + "/v1/admin/clients/effective-policy?" + new URLSearchParams({client: "console-test", model});
  const loadPolicy = async (key = adminKey) => {
    const response = await page.request.get(policyUrl, {headers: {Authorization: "Bearer " + key}});
    assert.equal(response.status(), 200);
    return response.json();
  };
  const previewPolicy = (candidate, revision, clientName = "console-test", key = adminKey) =>
    page.request.post(origin + "/v1/admin/config/policy-preview", {
      headers: {Authorization: "Bearer " + key},
      data: {expected_revision: revision, config: candidate, client: clientName, model},
    });
  assert.equal((await page.request.get(policyUrl)).status(), 401);
  const effective = await loadPolicy();
  assert.equal(effective.revision, 2);
  assert.equal(effective.node_id, "console-test-node");
  assert.equal(effective.blocked_revision, null);
  assert.equal(effective.policy.tenant, "verification");
  assert.deepEqual(effective.policy.allowed_source_cidrs, ["127.0.0.1/32", "2001:db8::/32"]);
  assert.equal(effective.policy.generation_mode, "json");
  assert.equal(effective.policy.max_attempts, 1);
  assert.deepEqual(effective.policy.request_limits, {
    max_request_body_bytes: 256, max_request_upload_secs: 4, max_output_tokens: 48, max_json_duration_secs: 1, max_json_response_bytes: null,
    max_stream_duration_secs: 1, max_stream_first_output_secs: 1, max_stream_output_idle_secs: 2,
    max_stream_response_bytes: 6000,
  });
  assert.deepEqual(effective.policy.traffic_limits, {
    scope: "cluster", client: {}, client_model: {requests_per_second: 200, max_concurrent_requests: 3},
    tenant: {requests_per_second: 300, max_concurrent_requests: 8},
  });
  assert.deepEqual(effective.tenant_model_limits, {requests_per_second: 200, max_concurrent_requests: 5});
  assert.equal(effective.policy.price.currency, "USD");
  assert.equal(effective.policy.price.output_micros_per_million, 4500000);
  assert.deepEqual(effective.policy.endpoints, ["chat_completions", "responses", "responses_input_tokens"].map((endpoint) => ({
    endpoint, upstreams: [{instance: "default", provider_model: providerModel, priority: 4, weight: 7, suspended: false}],
  })));
  assert.deepEqual(effective.policy.quota_rules.map(({index}) => index), [0, 1]);
  const withoutTokenReservation = structuredClone(config);
  withoutTokenReservation.access.tenants.verification.quotas = [requestQuota];
  const capPreview = await previewPolicy(withoutTokenReservation, 2);
  assert.equal(capPreview.status(), 200);
  assert.equal((await capPreview.json()).draft.policy.max_attempts, 2);
  const changedModel = structuredClone(config);
  changedModel.access.tenants.verification.request_limits.models[model].max_request_body_bytes = 128;
  changedModel.access.tenants.verification.model_upstream_priorities[model].default = 2;
  delete changedModel.access.clients[0].model_upstream_priorities;
  const previewResponse = await previewPolicy(changedModel, 2);
  assert.equal(previewResponse.status(), 200);
  const comparison = await previewResponse.json();
  assert.equal(comparison.revision, 2);
  assert.deepEqual(comparison.active.policy, effective.policy);
  assert.equal(comparison.draft.policy.request_limits.max_request_body_bytes, 128);
  assert.equal(comparison.draft.policy.endpoints[0].upstreams[0].priority, 2);
  assert.equal((await loadPolicy()).policy.request_limits.max_request_body_bytes, 256);
  const invalidModel = structuredClone(changedModel);
  invalidModel.access.tenants.verification.request_limits.models[model].max_request_body_bytes = 2097153;
  assert.equal((await previewPolicy(invalidModel, 2)).status(), 400);
  const invalidAttemptLimit = structuredClone(config);
  invalidAttemptLimit.access.clients[0].max_upstream_attempts = 0;
  const rejectedAttempts = await previewPolicy(invalidAttemptLimit, 2);
  assert.equal(rejectedAttempts.status(), 422);
  assert.match(await rejectedAttempts.text(), /max_upstream_attempts/);
  const ungrantedAttemptLimit = structuredClone(config);
  ungrantedAttemptLimit.access.clients[0].model_upstream_attempt_limits["ungranted-model"] = 1;
  const rejectedAttemptScope = await previewPolicy(ungrantedAttemptLimit, 2);
  assert.equal(rejectedAttemptScope.status(), 400);
  assert.match((await rejectedAttemptScope.json()).error.message, /outside the client's model access/);
  const invalidSourceCidr = structuredClone(config);
  invalidSourceCidr.access.clients[0].allowed_source_cidrs = ["127.0.0.9/24"];
  const rejectedCidr = await previewPolicy(invalidSourceCidr, 2);
  assert.equal(rejectedCidr.status(), 400);
  assert.match((await rejectedCidr.json()).error.message, /must be written as 127\.0\.0\.0\/24/);
  const renamedClient = structuredClone(config);
  renamedClient.access.clients[0].name = "preview-client";
  const removedPreview = await previewPolicy(renamedClient, 2);
  assert.equal(removedPreview.status(), 200);
  assert.equal((await removedPreview.json()).draft, null);
  const addedPreview = await previewPolicy(renamedClient, 2, "preview-client");
  assert.equal(addedPreview.status(), 200);
  const addedPolicy = await addedPreview.json();
  assert.equal(addedPolicy.active, null);
  assert.equal(addedPolicy.draft.policy.client, "preview-client");
  assert.equal((await previewPolicy(renamedClient, 2, "unknown-client")).status(), 404);
  assert.equal(await (await page.request.get(policyUrl.replace(encodeURIComponent(model), "unknown-model"), {
    headers: {Authorization: "Bearer " + adminKey},
  })).status(), 404);
  await link("Clients").click();
  await clientRow.getByRole("button", {name: "Edit", exact: true}).click();
  const sourceField = page.locator('input[name="allowed_source_cidrs"]');
  assert.equal(await sourceField.inputValue(), "127.0.0.1/32, 2001:db8::/32");
  await page.keyboard.press("Escape");
  await button("View active policy").click();
  const policyDrawer = page.getByRole("dialog");
  await policyDrawer.getByRole("heading", {name: "Active model policy", exact: true}).waitFor();
  await policyDrawer.getByText("r2", {exact: true}).waitFor();
  await policyDrawer.getByRole("row").filter({has: cell("Request body limit (bytes)")})
    .getByRole("cell", {name: "256", exact: true}).waitFor();
  await policyDrawer.getByRole("row").filter({has: cell("Responses")})
    .getByRole("cell", {name: providerModel, exact: true}).waitFor();
  const clientTrafficUrl = policyUrl.replace("/clients/effective-policy?", "/clients/traffic?");
  assert.equal((await page.request.get(clientTrafficUrl)).status(), 401);
  assert.equal((await page.request.get(clientTrafficUrl.replace(encodeURIComponent(model), "unknown-model"), {
    headers: {Authorization: "Bearer " + adminKey},
  })).status(), 404);
  await policyDrawer.getByRole("button", {name: "Sample live traffic", exact: true}).click();
  await policyDrawer.getByText("Live traffic counters", {exact: true}).waitFor();
  await policyDrawer.getByRole("row").filter({has: cell("Client and model")})
    .getByRole("cell", {name: "0 / 3", exact: true}).waitFor();
  await policyDrawer.getByRole("row").filter({has: cell("Tenant and model")})
    .getByRole("cell", {name: "0 / 5", exact: true}).waitFor();
  await page.keyboard.press("Escape");
  await link("Tenants and quotas").click();
  await button("View live traffic").click();
  const trafficDrawer = page.getByRole("dialog");
  await trafficDrawer.getByRole("heading", {name: "Live traffic for verification", exact: true}).waitFor();
  await trafficDrawer.getByText("Active revision r2", {exact: true}).waitFor();
  await trafficDrawer.getByText("0 / 300", {exact: true}).waitFor();
  await trafficDrawer.getByText("0 / 8", {exact: true}).waitFor();
  await trafficDrawer.getByText("0 / 200", {exact: true}).waitFor();
  await trafficDrawer.getByText("0 / 5", {exact: true}).waitFor();
  await trafficDrawer.getByRole("button", {name: "Refresh", exact: true}).click();
  await trafficDrawer.getByText("No active requests in the shared pool.", {exact: true}).waitFor();
  await page.keyboard.press("Escape");
  await button("Quota overview").click();
  const overviewDrawer = page.getByRole("dialog");
  await overviewDrawer.getByRole("heading", {name: "Quota overview for verification", exact: true}).waitFor();
  await overviewDrawer.getByText("Input tokens · Used 0 · Reserved 0 · Limit 2,000", {exact: true}).waitFor();
  await overviewDrawer.getByText("Requests · Used 0 · Reserved 0 · Limit 100", {exact: true}).waitFor();
  await overviewDrawer.getByRole("row").filter({hasText: "Input tokens · Used 0"})
    .getByText("Clients: console-test", {exact: true}).waitFor();
  await overviewDrawer.getByRole("row").filter({hasText: "Requests · Used 0"})
    .getByText(`Models: ${model}`, {exact: true}).waitFor();
  await overviewDrawer.getByRole("button", {name: "Refresh", exact: true}).click();
  await overviewDrawer.getByText("Active revision r2", {exact: true}).waitFor();
  await page.keyboard.press("Escape");
  await button("View active quotas").click();
  await button("Check usage").click();
  await page.getByRole("columnheader", {name: "Requests reserved", exact: true}).waitFor();
  await page.getByRole("columnheader", {name: "Reserved Tokens", exact: true}).waitFor();
  await page.getByRole("columnheader", {name: "Reserved cost", exact: true}).waitFor();
  await page.keyboard.press("Escape");
  const complete = (options, key = clientKey) => page.request.post(inference + "/v1/chat/completions", {
    headers: {Authorization: "Bearer " + key},
    data: {model, messages: [{role: "user", content: "verify alias"}], stream: false, ...options},
  });
  const rejectedStream = await complete({max_tokens: 48, stream: true});
  assert.equal(rejectedStream.status(), 403);
  assert.equal((await rejectedStream.json()).error.code, "generation_mode_denied");
  const rejectedStreamLog = await waitForLog(rejectedStream);
  assert.equal(rejectedStreamLog.model, model);
  assert.equal(rejectedStreamLog.outcome, "generation_mode_denied");
  assert.equal(rejectedStreamLog.quota_reservation, false);
  assert.deepEqual(rejectedStreamLog.upstream_attempts, []);
  const deniedModelAccess = await complete({model: "ungranted-model"});
  assert.equal(deniedModelAccess.status(), 403);
  assert.equal((await deniedModelAccess.json()).error.code, "model_access_denied");
  const deniedModelAccessLog = await waitForLog(deniedModelAccess);
  assert.equal(deniedModelAccessLog.outcome, "model_access_denied");
  assert.deepEqual(deniedModelAccessLog.upstream_attempts, []);
  const deniedModelAccessArchive = await waitForLog(deniedModelAccess, "/exchange");
  assert.equal(deniedModelAccessArchive.outcome, "model_access_denied");
  const overBudget = await complete({max_tokens: 49});
  assert.equal(overBudget.status(), 400);
  assert.equal((await overBudget.json()).error.code, "output_token_limit_exceeded");
  const denied = await waitForLog(overBudget);
  assert.equal(denied.model, model);
  assert.equal(denied.outcome, "output_token_limit_exceeded");
  assert.deepEqual(denied.upstream_attempts, []);
  assert.deepEqual(denied.request_limit, {metric: "output_tokens", limit: 48, observed: 49});
  assert.deepEqual((await waitForLog(overBudget, "/exchange")).request_limit, denied.request_limit);
  const overSize = await complete({max_tokens: 48, messages: [{role: "user", content: "x".repeat(400)}]});
  assert.equal(overSize.status(), 413);
  assert.equal((await overSize.json()).error.code, "request_body_limit_exceeded");
  assert.deepEqual((await waitForLog(overSize)).request_limit, {metric: "body_bytes", limit: 400, observed: null});
  const oversizedModelRequest = await complete({max_tokens: 48, messages: [{role: "user", content: "x".repeat(220)}]});
  assert.equal(oversizedModelRequest.status(), 413);
  assert.equal((await oversizedModelRequest.json()).error.code, "request_body_limit_exceeded");
  const oversizedModelLog = await waitForLog(oversizedModelRequest);
  assert.equal(oversizedModelLog.model, model);
  assert.equal(oversizedModelLog.outcome, "request_body_limit_exceeded");
  assert.equal(oversizedModelLog.quota_reservation, false);
  assert.deepEqual(oversizedModelLog.upstream_attempts, []);
  assert.equal(oversizedModelLog.request_limit.metric, "body_bytes");
  assert.equal(oversizedModelLog.request_limit.limit, 256);
  assert(oversizedModelLog.request_limit.observed > 256 && oversizedModelLog.request_limit.observed <= 400);
  assert.deepEqual((await waitForLog(oversizedModelRequest, "/exchange")).request_limit, oversizedModelLog.request_limit);
  const deniedProtocol = await page.request.post(inference + "/v1/messages", {
    headers: {"x-api-key": clientKey},
    data: {model, messages: [{role: "user", content: "verify restricted protocol"}], max_tokens: 32},
  });
  assert.equal(deniedProtocol.status(), 403);
  assert.equal(deniedProtocol.headers()["request-id"], deniedProtocol.headers()["x-request-id"]);
  const protocolLog = await waitForLog(deniedProtocol);
  assert.equal(protocolLog.outcome, "model_protocol_denied");
  assert.deepEqual(protocolLog.upstream_attempts, []);
  const deniedCount = await page.request.post(inference + "/v1/messages/count_tokens", {
    headers: {"x-api-key": clientKey},
    data: {model, messages: [{role: "user", content: "verify tenant restriction on counting"}]},
  });
  assert.equal(deniedCount.status(), 403);
  const countDeniedLog = await waitForLog(deniedCount);
  assert.equal(countDeniedLog.outcome, "model_protocol_denied");
  assert.deepEqual(countDeniedLog.upstream_attempts, []);
  assert.equal(countDeniedLog.quota_reservation, false);
  const sendCount = (input) => page.request.post(inference + "/v1/responses/input_tokens", {
    headers: {Authorization: "Bearer " + clientKey}, data: {model, input},
  });
  const rateLimited = await sendCount("exercise upstream rate limit");
  assert.equal(rateLimited.status(), 429);
  assert.equal(rateLimited.headers()["retry-after"], "7");
  const cooldown = await sendCount("request while upstream is cooling");
  assert.equal(cooldown.status(), 429);
  assert.equal((await cooldown.json()).error.code, "upstreams_rate_limited");
  assert(Number(cooldown.headers()["retry-after"]) >= 1 && Number(cooldown.headers()["retry-after"]) <= 3);
  const cooldownHealth = await readHealth();
  const wait = cooldownHealth.shared_retry_after_seconds.default;
  assert(wait >= 1 && wait <= 3);
  assert.equal(cooldownHealth.health.instances[0].rate_limit_remaining_secs, undefined);
  const cooldownLog = await waitForLog(cooldown);
  assert.deepEqual(cooldownLog.upstream_attempts, []);
  assert.deepEqual(cooldownLog.upstream_skips, [{upstream: "default", reason: "retry_after",
    retry_after_seconds: Number(cooldown.headers()["retry-after"])}]);
  assert.deepEqual((await waitForLog(cooldown, "/exchange")).upstream_skips, cooldownLog.upstream_skips);
  const limitedLog = await waitForLog(rateLimited);
  assert.equal(limitedLog.outcome, "upstream_rate_limited");
  assert.equal(limitedLog.upstream_attempts.length, 1);
  await link("Models and upstreams").click();
  await button("Upstream health").click();
  const countHealth = healthRow("Responses · Input token counting");
  assert.equal(await countHealth.getByRole("cell").nth(1).textContent(), model);
  await cell("0 / 4").waitFor();
  await page.getByText(/^Rate limited for another [123] s$/).waitFor();
  await countHealth.getByText("Available", {exact: true}).waitFor();
  for (let retry = 0; retry < 40; retry++) {
    if ((await readHealth()).shared_retry_after_seconds.default == null) break;
    await delay(150);
  }
  const countFailure = await sendCount("exercise active recovery");
  assert.equal(countFailure.status(), 503);
  const countEjected = await sendCount("count this");
  assert.equal(countEjected.status(), 503);
  assert.equal((await countEjected.json()).error.code, "upstreams_unavailable");
  await refreshHealth();
  await countHealth.getByText("Ejected", {exact: true}).waitFor();
  await countHealth.getByText("1 / 1", {exact: true}).waitFor();
  await healthRow("Responses").getByText("Available", {exact: true}).waitFor();
  let countState;
  for (let retry = 0; retry < 40; retry++) {
    const snapshot = await readHealth();
    countState = snapshot.health.endpoints.find(({endpoint}) => endpoint === "responses_input_tokens").state;
    if (countState === "available") break;
    await delay(150);
  }
  assert.equal(countState, "available");
  const count = await sendCount("count this");
  assert.equal(count.status(), 200);
  assert.equal(count.headers()["x-upstream-request-id"], "req-console-count");
  assert.equal(count.headers()["x-ratelimit-remaining-requests"], "17");
  await refreshHealth();
  await countHealth.getByText("Available", {exact: true}).waitFor();
  await countHealth.getByText("0 / 1", {exact: true}).waitFor();
  assert.deepEqual(await count.json(), {object: "response.input_tokens", input_tokens: 19});
  const counted = await waitForLog(count);
  assert.equal(counted.endpoint, "responses_input_tokens");
  assert.equal(counted.counted_input_tokens, 19);
  assert.equal(counted.upstream_attempts[0].upstream_model, providerModel);
  assert.equal(counted.upstream_attempts[0].upstream_request_id, "req-console-count");
  assert.equal(counted.quota_reservation, false);
  const countedArchive = await waitForLog(count, "/exchange");
  assert.equal(countedArchive.counted_input_tokens, 19);
  assert.equal(countedArchive.archive_state, "complete");
  const slowCount = await sendCount("exercise JSON forwarding deadline");
  assert.equal(slowCount.status(), 504);
  assert.equal((await slowCount.json()).error.code, "json_duration_exceeded");
  const expiredCount = await waitForLog(slowCount);
  assert.equal(expiredCount.outcome, "json_duration_exceeded");
  assert.equal(expiredCount.upstream_attempts[0].status, 200);
  assert.equal(expiredCount.upstream_attempts[0].outcome, "json_duration_exceeded");
  assert.equal(expiredCount.quota_reservation, false);
  assert.equal(expiredCount.request_limit.metric, "json_duration_ms");
  assert.equal(expiredCount.request_limit.limit, 1000);
  assert(expiredCount.request_limit.observed >= 1000);
  assert.deepEqual((await waitForLog(slowCount, "/exchange")).request_limit, expiredCount.request_limit);
  assert.equal((await sendCount("count after deadline")).status(), 200);
  const usage = await page.request.get(origin + "/v1/admin/usage?tenant=verification", {
    headers: {Authorization: "Bearer " + adminKey},
  });
  assert.deepEqual((await usage.json()).usage, []);
  await link("Requests and archives").click();
  await link(counted.request_id).click();
  await page.getByText("Counted input Tokens", {exact: true}).waitFor();
  await page.getByText("req-console-count", {exact: true}).first().waitFor();
  const mapped = await complete({max_tokens: 48});
  assert.equal(mapped.status(), 200);
  const mappedId = mapped.headers()["x-request-id"];
  const priced = await waitForLog(mapped);
  assert.deepEqual(priced.price, {
    currency: "USD", input_micros_per_million: 1000000,
    cached_input_micros_per_million: null, output_micros_per_million: 4500000,
  });
  await link("Usage and cost").click();
  await heading("Usage breakdown");
  const usageBreakdown = page.locator(".card").filter({has: page.getByRole("heading", {name: "Usage breakdown", exact: true})});
  await usageBreakdown.getByRole("row").filter({has: cell("Unassigned clients")}).filter({has: cell("CNY")}).waitFor();
  await usageBreakdown.getByRole("row").filter({has: cell("verification")}).filter({has: cell("USD")}).waitFor();
  const globalUsage = await (await page.request.get(origin + "/v1/admin/usage?group_by=tenant&daily=true", {
    headers: {Authorization: "Bearer " + adminKey},
  })).json();
  assert.equal(globalUsage.tenant, null);
  assert.deepEqual(globalUsage.cost_by_currency.map(({currency}) => currency), ["CNY", "USD"]);
  assert(globalUsage.usage.some(({tenant, requests}) => tenant === null && requests > 0));
  assert(globalUsage.usage.some(({tenant, requests}) => tenant === "verification" && requests > 0));
  assert.equal(globalUsage.daily_usage[0].requests, globalUsage.usage.reduce((total, row) => total + row.requests, 0));
  await page.locator('input[name="tenant"]').fill("verification");
  await page.getByRole("combobox", {name: "Group by", exact: true}).selectOption("client_model");
  await page.getByRole("combobox", {name: "Sort by", exact: true}).selectOption("cost");
  await button("Search").click();
  const pricedUsageRow = usageBreakdown.getByRole("row").filter({has: cell("console-test")}).filter({has: cell("USD")});
  await pricedUsageRow.getByRole("cell", {name: model, exact: true}).waitFor();
  await usageBreakdown.getByRole("columnheader", {name: "Total tokens", exact: true}).waitFor();
  const currencyCosts = page.locator(".card").filter({has: page.getByRole("heading", {name: "Cost by currency", exact: true})});
  await currencyCosts.getByText("USD", {exact: true}).waitFor();
  const csvPath = "/v1/admin/usage.csv?tenant=verification";
  assert.equal((await page.request.get(origin + csvPath)).status(), 401);
  const [download, csvResponse] = await Promise.all([
    page.waitForEvent("download"),
    page.waitForResponse((response) => response.url().includes("/v1/admin/usage.csv?")),
    button("Download usage CSV").click(),
  ]);
  assert.equal(csvResponse.status(), 200);
  assert.equal(csvResponse.headers()["content-type"], "text/csv; charset=utf-8");
  assert.equal(csvResponse.headers()["cache-control"], "no-store");
  assert.equal(csvResponse.headers()["content-disposition"], "attachment; filename=usage.csv");
  const csvQuery = new URL(csvResponse.url()).searchParams;
  assert.equal(csvQuery.get("tenant"), "verification");
  assert.equal(csvQuery.get("group_by"), "client_model");
  assert.equal(csvQuery.get("sort_by"), "cost");
  assert.match(download.suggestedFilename(), /^orbigate-usage-\d{4}-\d{2}-\d{2}\.csv$/);
  const csv = await readFile(await download.path(), "utf-8");
  assert(csv.startsWith('\ufeff"tenant","window_start_utc","window_end_exclusive_utc"'));
  assert(csv.includes(`"console-test","${model}","USD"`));
  await page.getByRole("combobox", {name: "Group by", exact: true}).selectOption("client");
  await button("Search").click();
  await pricedUsageRow.waitFor();
  assert.equal(await usageBreakdown.getByRole("columnheader", {name: "Model", exact: true}).count(), 0);
  await page.getByRole("combobox", {name: "Period · UTC", exact: true}).selectOption("month");
  await button("Search").click();
  await heading("Daily trend · UTC");
  const dailyTrend = page.locator(".card").filter({has: page.getByRole("heading", {name: "Daily trend · UTC", exact: true})});
  await dailyTrend.getByRole("combobox", {name: "Measure", exact: true}).selectOption("cost:USD");
  await dailyTrend.getByText(/^Peak on \d{4}-\d{2}-\d{2} · .* USD$/).waitFor();
  const bars = await dailyTrend.locator(".usage-trend-bar").evaluateAll((nodes) => nodes.map((bar) => bar.getBoundingClientRect().height));
  assert(bars.some((height) => height > 0), "expected a visible daily cost bar");
  await dailyTrend.getByText("View daily values", {exact: true}).click();
  await dailyTrend.getByRole("columnheader", {name: "Cached input", exact: true}).waitFor();
  await dailyTrend.getByRole("cell", {name: / USD$/}).first().waitFor();
  await link("Requests and archives").click();
  await link(mappedId).click();
  await cell(providerModel).waitFor();
  const modelList = (key = clientKey) => page.request.get(inference + "/v1/models", {headers: {Authorization: "Bearer " + key}});
  const publishDraft = async (revision) => {
    await link("Publishing and history").click();
    await button("Validate draft").click();
    await page.getByText(`Draft validated against r${revision - 1}.`, {exact: true}).waitFor();
    await button("Publish new revision").click();
    await page.getByText(`Published r${revision}.`, {exact: true}).waitFor();
  };
  const verifyPaused = async (response, reason) => {
    assert.equal(response.status(), 403);
    assert.equal((await response.json()).error.code, reason);
    const logged = await waitForLog(response);
    assert.equal(logged.outcome, reason);
    assert.equal(logged.client, "console-test");
    assert.equal(logged.tenant, "verification");
    assert.deepEqual(logged.upstream_attempts, []);
    assert.equal(logged.quota_reservation, false);
  };
  await link("Clients").click();
  await clientRow.getByRole("button", {name: "Pause traffic", exact: true}).click();
  await clientRow.getByText("Draft: Traffic paused", {exact: true}).waitFor();
  await link("Publishing and history").click();
  await button("Preview draft policy").click();
  const previewDrawer = page.getByRole("dialog");
  await previewDrawer.getByRole("heading", {name: "Model policy preview", exact: true}).waitFor();
  const accessChange = previewDrawer.getByRole("row").filter({has: cell("Request access")});
  await accessChange.getByRole("cell", {name: "Accepting requests", exact: true}).waitFor();
  await accessChange.getByRole("cell", {name: "Traffic paused", exact: true}).waitFor();
  await previewDrawer.getByText("Proposed policy", {exact: true}).click();
  await previewDrawer.getByRole("heading", {name: "Configured routes", exact: true}).waitFor();
  await page.keyboard.press("Escape");
  assert.equal(await button("Publish new revision").isEnabled(), false);
  assert.equal((await loadPolicy()).policy.suspension, null);
  assert.equal((await modelList()).status(), 200);
  await publishDraft(3);
  assert.equal((await loadPolicy()).policy.suspension, "client");
  assert.equal((await previewPolicy(changedModel, 2)).status(), 409);
  await verifyPaused(await complete({max_tokens: 48}), "client_suspended");

  await link("Tenants and quotas").click();
  await button("Pause traffic").click();
  await publishDraft(4);
  await verifyPaused(await sendCount("count while paused"), "tenant_suspended");
  await link("Tenants and quotas").click();
  await page.getByRole("row").filter({has: cell(model)}).filter({has: button("Pause model traffic")})
    .getByText("Tenant traffic paused", {exact: true}).waitFor();
  await link("Clients").click();
  await clientRow.getByText("Tenant traffic paused", {exact: true}).waitFor();
  await clientRow.getByRole("button", {name: "Resume traffic", exact: true}).click();
  await publishDraft(5);
  const stillPaused = await modelList();
  assert.equal(stillPaused.status(), 403);
  assert.equal((await stillPaused.json()).error.code, "tenant_suspended");

  await link("Tenants and quotas").click();
  await button("Resume traffic").click();
  await publishDraft(6);
  const resumed = await page.request.get(origin + "/v1/admin/config", {headers: {Authorization: "Bearer " + adminKey}});
  assert.deepEqual((await resumed.json()).config, config);
  assert.equal((await modelList()).status(), 200);
  assert.equal((await complete({max_tokens: 48})).status(), 200);
  await link("Clients").click();
  await button("Add client credential").click();
  await page.getByRole("textbox", {name: "Credential name", exact: true}).fill("Rotation verification");
  await page.getByRole("dialog").getByRole("button", {name: "Create credential", exact: true}).click();
  const rotation = await page.getByRole("dialog").locator("code").textContent();
  assert(rotation.length > 20, "The rotation credential should be shown after generation");
  await button("Done").click();
  await clientRow.getByRole("button", {name: "Edit", exact: true}).click();
  const primaryExpiry = page.locator('input[name="primary_key_expires_at"]');
  const rotationExpiry = page.locator('input[name="rotation_key_expires_at"]');
  assert.equal(await rotationExpiry.isVisible(), false);
  await primaryExpiry.fill("2041-01-01T00:00:15");
  await page.locator('select[name="rotation_credential"]').selectOption({label: "Rotation verification"});
  await rotationExpiry.fill("2042-02-02T12:05:17");
  await button("Save draft").click();
  await clientRow.getByText("Rotation: Rotation verification", {exact: true}).waitFor();
  assert.equal(await clientRow.getByRole("button", {name: "Promote rotation key", exact: true}).count(), 0);
  assert.equal((await modelList(rotation)).status(), 401);
  await publishDraft(7);
  const oldCall = await modelList();
  const rotationCall = await complete({max_tokens: 48}, rotation);
  assert.equal(oldCall.status(), 200);
  assert.equal(rotationCall.status(), 200);
  const rotatedConfig = await page.request.get(origin + "/v1/admin/config", {headers: {Authorization: "Bearer " + adminKey}});
  const rotated = (await rotatedConfig.json()).config.access.clients[0];
  const rotationId = rotated.rotation_credential_id;
  assert.equal(rotated.primary_key_expires_at, Date.parse("2041-01-01T00:00:15Z") / 1000);
  assert.equal(rotated.rotation_key_expires_at, Date.parse("2042-02-02T12:05:17Z") / 1000);
  const oldRecord = await waitForLog(oldCall);
  const rotationRecord = await waitForLog(rotationCall);
  assert.equal(oldRecord.client_credential_ref, "env:ORBIGATE_CONSOLE_TEST_CLIENT");
  assert.equal(oldRecord.client_credential_slot, "primary");
  assert.equal(rotationRecord.client_credential_ref, "stored:" + rotationId);
  assert.equal(rotationRecord.client_credential_slot, "rotation");
  const rotationArchive = await waitForLog(rotationCall, "/exchange");
  assert.equal(rotationArchive.client_credential_ref, rotationRecord.client_credential_ref);
  assert.equal(rotationArchive.client_credential_slot, "rotation");
  assert(!JSON.stringify(rotationRecord).includes(rotation), "Request log contains the credential");
  assert(!JSON.stringify(rotationArchive).includes(rotation), "Archive manifest contains the credential");
  await link("Clients").click();
  await clientRow.getByRole("link", {name: "Requests using ORBIGATE_CONSOLE_TEST_CLIENT", exact: true}).click();
  await link(oldRecord.request_id).waitFor();
  assert.equal(await link(rotationRecord.request_id).count(), 0);
  await link("Clients").click();
  await clientRow.getByRole("link", {name: "Requests using Rotation verification", exact: true}).click();
  await link(rotationRecord.request_id).waitFor();
  assert.equal(await link(oldRecord.request_id).count(), 0);
  await language("Change language", "zh-CN");
  await page.getByText("轮换密钥", {exact: true}).waitFor();
  await language("切换语言", "en");
  await link(rotationRecord.request_id).click();
  await page.getByText("Rotation key · stored:" + rotationId, {exact: true}).waitFor();
  await link("Back to requests").click();
  await button("Clear").click();
  const retire = () => page.request.delete(origin + "/v1/admin/credentials/" + rotationId,
    {headers: {Authorization: "Bearer " + adminKey}});
  assert.equal((await retire()).status(), 400);
  await link("Clients").click();
  await clientRow.getByRole("button", {name: "Edit", exact: true}).click();
  assert.equal(await rotationExpiry.inputValue(), "2042-02-02T12:05:17");
  await primaryExpiry.fill("2000-01-01T00:00");
  await button("Save draft").click();
  assert.equal((await modelList()).status(), 200);
  await publishDraft(8);
  const expired = await complete({max_tokens: 48});
  assert.equal(expired.status(), 401);
  assert.equal((await expired.json()).error.code, "invalid_api_key");
  const expiredRecord = await waitForLog(expired);
  assert.equal(expiredRecord.outcome, "client_credential_expired");
  assert.equal(expiredRecord.client_credential_ref, oldRecord.client_credential_ref);
  assert.equal(expiredRecord.client_credential_slot, "primary");
  assert.equal(expiredRecord.archive_state, "metadata_only");
  assert.equal(expiredRecord.quota_reservation, false);
  assert.deepEqual(expiredRecord.upstream_attempts, []);
  assert.equal((await modelList(rotation)).status(), 200);
  await link("Clients").click();
  await clientRow.getByRole("button", {name: "Promote rotation key", exact: true}).click();
  await page.getByRole("dialog").getByRole("button", {name: "Save draft", exact: true}).click();
  assert.equal((await modelList(rotation)).status(), 200);
  await publishDraft(9);
  const retiredCall = await modelList();
  assert.equal(retiredCall.status(), 401);
  assert.equal((await waitForLog(retiredCall)).client_credential_ref, null);
  const promotedCall = await modelList(rotation);
  assert.equal(promotedCall.status(), 200);
  const promotedRecord = await waitForLog(promotedCall);
  assert.equal(promotedRecord.client_credential_ref, rotationRecord.client_credential_ref);
  assert.equal(promotedRecord.client_credential_slot, "primary");
  const promotedResponse = await page.request.get(origin + "/v1/admin/config", {headers: {Authorization: "Bearer " + adminKey}});
  const promoted = (await promotedResponse.json()).config.access.clients[0];
  assert.equal(promoted.primary_key_expires_at, rotated.rotation_key_expires_at);
  assert.equal(promoted.rotation_key_expires_at, undefined);
  assert.equal((await retire()).status(), 400);
  await link("Publishing and history").click();

  const original = page.getByRole("row").filter({has: cell("r1")});
  await original.getByRole("button", {name: "Restore to draft", exact: true}).click();
  await heading("Restore r1");
  await button("Load draft").click();
  await button("Validate draft").click();
  await page.getByText("Draft validated against r9.", {exact: true}).waitFor();
  await button("Publish new revision").click();
  await page.getByText("Published r10.", {exact: true}).waitFor();
  assert.equal((await modelList(rotation)).status(), 401);
  assert.equal((await retire()).status(), 204);
  const restored = await page.request.get(origin + "/v1/admin/config", {headers: {Authorization: "Bearer " + adminKey}});
  const {config: restoredConfig} = await restored.json();
  assert.equal(restoredConfig.upstream.model_aliases, undefined);
  assert.equal(restoredConfig.upstream.priority, undefined);
  assert.equal(restoredConfig.upstream.model_priorities, undefined);
  assert.equal(restoredConfig.upstream.max_concurrent_requests, undefined);
  assert.equal(restoredConfig.upstream.requests_per_second, undefined);
  assert.equal(restoredConfig.upstream.weight, undefined);
  assert.equal(restoredConfig.upstream.model_weights, undefined);
  assert.equal(restoredConfig.upstream.token_count_protocols, undefined);
  assert.equal(restoredConfig.upstream.request_chat_stream_usage, undefined);
  assert.equal(restoredConfig.upstream.messages_cache_warmup, undefined);
  assert.equal(restoredConfig.upstream.recovery_probe_model, undefined);
  assert.equal(restoredConfig.upstream.isolate_model_failures, undefined);
  assert.equal(restoredConfig.upstream.fallback_on_rate_limit, undefined);
  assert.equal(restoredConfig.upstream.forward_rate_limit_headers, undefined);
  assert.equal(restoredConfig.upstream.retry_after_max_secs, undefined);
  assert.equal(restoredConfig.upstream.traffic_scope, undefined);
  assert.equal(restoredConfig.access.clients[0].max_request_body_bytes, undefined);
  assert.equal(restoredConfig.access.clients[0].max_request_upload_secs, undefined);
  assert.equal(restoredConfig.access.clients[0].max_stream_output_idle_secs, undefined);
  assert.equal(restoredConfig.access.clients[0].model_stream_output_idle_limits, undefined);
  assert.equal(restoredConfig.access.clients[0].max_stream_response_bytes, undefined);
  assert.equal(restoredConfig.access.clients[0].model_stream_response_limits, undefined);
  assert.equal(restoredConfig.access.clients[0].allowed_source_cidrs, undefined);
  assert.equal(restoredConfig.access.clients[0].model_request_body_limits, undefined);
  assert.equal(restoredConfig.access.clients[0].max_output_tokens, undefined);
  assert.equal(restoredConfig.access.clients[0].max_json_duration_secs, undefined);
  assert.equal(restoredConfig.access.clients[0].model_json_duration_limits, undefined);
  assert.equal(restoredConfig.access.clients[0].max_stream_duration_secs, undefined);
  assert.equal(restoredConfig.access.clients[0].model_stream_duration_limits, undefined);
  assert.equal(restoredConfig.access.clients[0].max_stream_first_output_secs, undefined);
  assert.equal(restoredConfig.access.clients[0].model_stream_first_output_limits, undefined);
  assert.equal(restoredConfig.access.clients[0].model_output_limits, undefined);
  assert.equal(restoredConfig.access.clients[0].model_traffic, undefined);
  assert.equal(restoredConfig.access.clients[0].model_generation_modes, undefined);
  assert.equal(restoredConfig.access.clients[0].model_upstreams, undefined);
  assert.equal(restoredConfig.access.clients[0].model_upstream_priorities, undefined);
  assert.equal(restoredConfig.access.clients[0].primary_key_expires_at, undefined);
  assert.equal(restoredConfig.access.clients[0].rotation_key_expires_at, undefined);
  assert.equal(restoredConfig.access.tenants?.verification, undefined);
  assert.equal(restoredConfig.access.clients[0].traffic_scope, undefined);
  assert.equal((await complete({})).status(), 200);
  await link("Model pricing").click();
  const prices = page.getByRole("row").filter({has: cell(model)});
  assert.equal(await prices.getByRole("cell").nth(4).textContent(), "2");

  await openFixtureRequest();
  await heading("Token breakdown");
  await heading("Request and response archive");
  for (const name of [
    "Client → Gateway · Request", "Gateway → Upstream · Request",
    "Upstream → Gateway · Response", "Gateway → Client · Response",
  ]) {
    await page.getByRole("row").filter({has: cell(name)}).getByRole("cell", {name: "Complete", exact: true}).waitFor();
  }
  await page.getByRole("row").filter({has: cell("Client → Gateway · Request")}).getByRole("button", {name: "View", exact: true}).click();
  await button("Preview body").click();
  await page.locator("dialog pre").filter({hasText: model}).waitFor();
  await button("Close").click();

  await link("Models and upstreams").click();
  await button("Upstream instances").click();
  await button("Pause traffic").click();
  await page.getByText("Draft: Traffic paused", {exact: true}).waitFor();
  assert.equal((await complete({})).status(), 200);
  await publishDraft(11);
  const pausedUpstream = await complete({});
  assert.equal(pausedUpstream.status(), 503);
  assert.equal((await pausedUpstream.json()).error.code, "upstreams_paused");
  const pausedUpstreamLog = await waitForLog(pausedUpstream);
  assert.equal(pausedUpstreamLog.outcome, "upstreams_paused");
  assert.deepEqual(pausedUpstreamLog.upstream_skips, [{upstream: "default", reason: "paused"}]);
  await link("Requests and archives").click();
  await button("Clear").click();
  await page.getByRole("textbox", {name: "Skipped upstream", exact: true}).fill("default");
  await button("Search").click();
  await link(pausedUpstreamLog.request_id).click();
  const skipped = page.locator(".card").filter({has: page.getByRole("heading", {name: "Skipped upstreams", exact: true})});
  await skipped.getByRole("row").filter({has: cell("default")}).getByRole("cell", {name: "Traffic paused", exact: true}).waitFor();
  await link("Back to requests").click();
  await button("Clear").click();
  await link("Models and upstreams").click();
  await button("Upstream health").click();
  await page.getByText("Drained", {exact: true}).waitFor();
  await button("Upstream instances").click();
  await button("Resume traffic").click();
  await publishDraft(12);
  assert.equal((await complete({})).status(), 200);

  const quotaHeaders = {Authorization: "Bearer " + adminKey};
  const activeForQuota = await (await page.request.get(origin + "/v1/admin/config", {headers: quotaHeaders})).json();
  const tenantConfig = activeForQuota.config.access;
  tenantConfig.clients[0].tenant = "quota-diagnostics";
  tenantConfig.tenants = {"quota-diagnostics": {quotas: [
    {name: "Monitor output", period: "day", mode: "observe", tokens: 2, token_category: "output"},
    {name: "Daily output allowance", period: "day", mode: "reserve", tokens: 8, token_category: "output"},
    {name: "Weekly output allowance", period: "week", mode: "reserve", tokens: 10, token_category: "output"},
  ]}};
  const publishQuotaConfig = (revision) => page.request.put(origin + "/v1/admin/config", {
    headers: quotaHeaders, data: {expected_revision: revision, config: activeForQuota.config},
  });
  assert.equal((await publishQuotaConfig(activeForQuota.revision)).status(), 200);
  const overQuota = await complete({max_tokens: 11});
  assert.equal(overQuota.status(), 429);
  const overQuotaBody = await overQuota.json();
  assert.equal(overQuotaBody.error.code, "quota_exceeded");
  assert(!JSON.stringify(overQuotaBody).includes("allowance"));
  const quotaLog = await waitForLog(overQuota);
  assert.equal(quotaLog.config_revision, activeForQuota.revision + 1);
  assert.deepEqual(quotaLog.upstream_attempts, []);
  assert.deepEqual(quotaLog.quota_denial.rules.map(({rule, name, tokens}) => [rule, name, tokens]),
    [[1, "Daily output allowance", 8], [2, "Weekly output allowance", 10]]);
  for (const {balance} of quotaLog.quota_denial.rules) {
    assert.deepEqual(balance.tokens, {used: "0", reserved: "0", requested: "11"});
    assert.deepEqual(balance.blocking_dimensions, {tokens: "request_budget_exceeds_limit"});
    assert.match(balance.window_start, /^\d{4}-\d{2}-\d{2}$/);
    assert(balance.window_end > balance.window_start);
  }
  assert.equal(String(quotaLog.quota_denial.retry_after_seconds), overQuota.headers()["retry-after"]);
  assert.deepEqual((await waitForLog(overQuota, "/exchange")).quota_denial, quotaLog.quota_denial);
  tenantConfig.tenants["quota-diagnostics"].quotas[1].name = "Renamed daily rule";
  assert.equal((await publishQuotaConfig(quotaLog.config_revision)).status(), 200);

  const beforeModelPause = quotaLog.config_revision + 1;
  for (const models of [[model, model], ["unknown-model"]]) {
    const invalid = structuredClone(activeForQuota.config);
    invalid.access.tenants["quota-diagnostics"].suspended_models = models;
    const checked = await page.request.post(origin + "/v1/admin/config/validate", {
      headers: quotaHeaders, data: {expected_revision: beforeModelPause, config: invalid},
    });
    assert.equal(checked.status(), 400);
    assert.match((await checked.json()).error.message, /suspended_models/);
  }
  await link("Publishing and history").click();
  await button("Refresh active revision").click();
  await page.getByText(`Active revision r${beforeModelPause}`, {exact: true}).waitFor();
  await link("Tenants and quotas").click();
  const modelAccessRow = page.getByRole("row").filter({has: cell(model)}).filter({has: button("Pause model traffic")});
  await modelAccessRow.getByRole("button", {name: "Pause model traffic", exact: true}).click();
  await page.getByText("Draft: Traffic paused", {exact: true}).waitFor();
  assert.equal((await loadPolicy()).policy.suspension, null);
  await publishDraft(beforeModelPause + 1);
  const pausePolicy = await loadPolicy();
  assert.equal(pausePolicy.policy.suspension, "tenant_model");
  assert.equal(pausePolicy.policy.quota_rules.length, 3);
  const pausedModels = await modelList();
  assert.equal(pausedModels.status(), 200);
  assert.deepEqual((await pausedModels.json()).data, []);
  const modelDetail = () => page.request.get(inference + "/v1/models/" + encodeURIComponent(model), {
    headers: {Authorization: "Bearer " + clientKey},
  });
  assert.equal((await modelDetail()).status(), 404);
  const pausedModelRequest = await complete({max_tokens: 4});
  assert.equal(pausedModelRequest.status(), 403);
  assert.equal((await pausedModelRequest.json()).error.code, "tenant_model_suspended");
  const pausedModelLog = await waitForLog(pausedModelRequest);
  assert.equal(pausedModelLog.model, model);
  assert.equal(pausedModelLog.outcome, "tenant_model_suspended");
  assert.equal(pausedModelLog.quota_reservation, false);
  assert.deepEqual(pausedModelLog.upstream_attempts, []);
  await link("Tenants and quotas").click();
  await button("Resume model traffic").click();
  await publishDraft(beforeModelPause + 2);
  const resumedModelPolicy = await loadPolicy();
  assert.equal(resumedModelPolicy.policy.suspension, null);
  assert.deepEqual(resumedModelPolicy.policy.quota_rules, pausePolicy.policy.quota_rules);
  assert.equal((await modelDetail()).status(), 200);
  assert.equal((await complete({max_tokens: 4})).status(), 200);

  const beforeRateLimit = await (await page.request.get(origin + "/v1/admin/config", {headers: quotaHeaders})).json();
  const limitedConfig = structuredClone(beforeRateLimit.config);
  limitedConfig.access.clients[0].requests_per_second = 1;
  const applyTrafficConfig = (revision, config) => page.request.put(origin + "/v1/admin/config", {
    headers: quotaHeaders, data: {expected_revision: revision, config},
  });
  assert.equal((await applyTrafficConfig(beforeRateLimit.revision, limitedConfig)).status(), 200);
  const limitedCalls = await Promise.all(Array.from({length: 4}, () => complete({max_tokens: 4})));
  let rateRejection;
  for (const response of limitedCalls) {
    if (response.status() === 429 && (await response.json()).error.code === "rate_limit_exceeded") {
      rateRejection = response;
      break;
    }
  }
  assert(rateRejection, "expected a client rate rejection");
  const historicTraffic = await waitForLog(rateRejection);
  const {used: rejectedCount, ...trafficDetails} = historicTraffic.traffic_denial;
  assert(Number.isInteger(rejectedCount) && rejectedCount >= 1);
  assert.deepEqual(trafficDetails, {
    scope: "client", counter_scope: "node", metric: "rate", limit: 1, retry_after_seconds: 1,
  });
  assert.equal(rateRejection.headers()["retry-after"], "1");
  assert.deepEqual((await waitForLog(rateRejection, "/exchange")).traffic_denial, historicTraffic.traffic_denial);
  const restoredTraffic = await applyTrafficConfig(historicTraffic.config_revision, beforeRateLimit.config);
  assert.equal(restoredTraffic.status(), 200);
  const beforeClientPause = (await restoredTraffic.json()).revision;

  for (const pausedModels of [[model, model], ["unknown-model"]]) {
    const invalid = structuredClone(beforeRateLimit.config);
    invalid.access.clients[0].suspended_models = pausedModels;
    const checked = await page.request.post(origin + "/v1/admin/config/validate", {
      headers: quotaHeaders, data: {expected_revision: beforeClientPause, config: invalid},
    });
    assert.equal(checked.status(), 400);
    assert.match((await checked.json()).error.message, /suspended_models/);
  }
  await link("Publishing and history").click();
  await button("Refresh active revision").click();
  await page.getByText(`Active revision r${beforeClientPause}`, {exact: true}).waitFor();
  const openClientModelAccess = async () => {
    await link("Clients").click();
    await clientRow.getByRole("button", {name: "Model traffic", exact: true}).click();
    await heading("Model traffic for console-test");
  };
  const clientModelSetting = page.getByRole("combobox", {name: `Model traffic for ${model}`, exact: true});
  await openClientModelAccess();
  await clientModelSetting.selectOption("paused");
  await button("Save draft").click();
  assert.equal((await loadPolicy()).policy.suspension, null);
  await clientRow.getByRole("button", {name: "Edit", exact: true}).click();
  await button("Save draft").click();
  await openClientModelAccess();
  assert.equal(await clientModelSetting.inputValue(), "paused");
  await page.keyboard.press("Escape");
  await publishDraft(beforeClientPause + 1);
  const clientPausedPolicy = await loadPolicy();
  assert.equal(clientPausedPolicy.policy.suspension, "client_model");
  assert.deepEqual((await (await modelList()).json()).data, []);
  assert.equal((await modelDetail()).status(), 404);
  const deniedClientModel = await complete({max_tokens: 4});
  assert.equal(deniedClientModel.status(), 403);
  assert.equal((await deniedClientModel.json()).error.code, "client_model_suspended");
  const deniedClientModelLog = await waitForLog(deniedClientModel);
  assert.equal(deniedClientModelLog.outcome, "client_model_suspended");
  assert.equal(deniedClientModelLog.quota_reservation, false);
  assert.deepEqual(deniedClientModelLog.upstream_attempts, []);
  await openClientModelAccess();
  await page.getByRole("dialog").getByText("Client model traffic paused", {exact: true}).waitFor();
  await clientModelSetting.selectOption("enabled");
  await button("Save draft").click();
  await publishDraft(beforeClientPause + 2);
  const clientResumedPolicy = await loadPolicy();
  assert.equal(clientResumedPolicy.policy.suspension, null);
  assert.deepEqual(clientResumedPolicy.policy.quota_rules, clientPausedPolicy.policy.quota_rules);
  assert.equal((await modelDetail()).status(), 200);

  const beforeGlobalPause = beforeClientPause + 2;
  for (const pausedModels of [[model, model], ["unknown-model"]]) {
    const invalid = structuredClone(beforeRateLimit.config);
    invalid.suspended_models = pausedModels;
    const checked = await page.request.post(origin + "/v1/admin/config/validate", {
      headers: quotaHeaders, data: {expected_revision: beforeGlobalPause, config: invalid},
    });
    assert.equal(checked.status(), 400);
    assert.match((await checked.json()).error.message, /suspended_models/);
  }
  const openModelRouting = async () => {
    await link("Models and upstreams").click();
    await button("Model routing").click();
    await heading("Model routing");
  };
  await openModelRouting();
  const globalModelRow = page.getByRole("row").filter({has: cell(model)});
  await globalModelRow.getByRole("button", {name: "Pause model traffic", exact: true}).click();
  await globalModelRow.getByText("Draft: Model paused across gateway", {exact: true}).waitFor();
  assert.equal((await loadPolicy()).policy.suspension, null);
  await publishDraft(beforeGlobalPause + 1);
  const globallyPausedPolicy = await loadPolicy();
  assert.equal(globallyPausedPolicy.policy.suspension, "global_model");
  assert.deepEqual(globallyPausedPolicy.policy.endpoints, clientResumedPolicy.policy.endpoints);
  assert.deepEqual((await (await modelList()).json()).data, []);
  assert.equal((await modelDetail()).status(), 404);
  const globalRequest = await complete({max_tokens: 4});
  assert.equal(globalRequest.status(), 403);
  assert.equal((await globalRequest.json()).error.code, "model_suspended");
  const globalLog = await waitForLog(globalRequest);
  assert.equal(globalLog.outcome, "model_suspended");
  assert.equal(globalLog.quota_reservation, false);
  assert.deepEqual(globalLog.upstream_attempts, []);
  const pausedCount = await sendCount("model paused before Token counting");
  assert.equal(pausedCount.status(), 403);
  assert.equal((await pausedCount.json()).error.code, "model_suspended");
  await openModelRouting();
  await globalModelRow.getByRole("button", {name: "Resume model traffic", exact: true}).click();
  await publishDraft(beforeGlobalPause + 2);
  assert.equal((await loadPolicy()).policy.suspension, null);
  assert.equal((await modelDetail()).status(), 200);

  const beforeModelLimit = beforeGlobalPause + 2;
  const wrongScope = structuredClone(beforeRateLimit.config);
  wrongScope.access.clients[0].traffic_scope = "node";
  wrongScope.model_traffic_limits = {[model]: {max_concurrent_requests: 2}};
  const rejectedScope = await page.request.post(origin + "/v1/admin/config/validate", {
    headers: quotaHeaders, data: {expected_revision: beforeModelLimit, config: wrongScope},
  });
  assert.equal(rejectedScope.status(), 400);
  assert.match((await rejectedScope.json()).error.message, /cluster traffic scope/);
  const modelTrafficUrl = origin + "/v1/admin/model-traffic?" + new URLSearchParams({model});
  await openModelRouting();
  await globalModelRow.getByRole("button", {name: "Shared model limits", exact: true}).click();
  await heading(`Shared limits for ${model}`);
  const modelLimitsDrawer = page.getByRole("dialog");
  await modelLimitsDrawer.getByRole("textbox", {name: "Requests per second", exact: false}).fill("300");
  await modelLimitsDrawer.getByRole("textbox", {name: "Concurrency limit", exact: false}).fill("2");
  await modelLimitsDrawer.getByRole("checkbox", {name: "Switch console-test to shared counters for all their models"}).check();
  await button("Save draft").click();
  await publishDraft(beforeModelLimit + 1);
  const sharedModelPolicy = await loadPolicy();
  assert.deepEqual(sharedModelPolicy.global_model_limits, {requests_per_second: 300, max_concurrent_requests: 2});
  assert.equal(sharedModelPolicy.policy.traffic_limits.scope, "cluster");
  await openModelRouting();
  await globalModelRow.getByRole("button", {name: "View model traffic", exact: true}).click();
  await heading(`Shared traffic for ${model}`);
  await modelLimitsDrawer.getByText("0 / 2", {exact: true}).waitFor();
  await page.keyboard.press("Escape");
  await globalModelRow.getByRole("button", {name: "Shared model limits", exact: true}).click();
  await modelLimitsDrawer.getByRole("textbox", {name: "Requests per second", exact: false}).fill("");
  await modelLimitsDrawer.getByRole("textbox", {name: "Concurrency limit", exact: false}).fill("");
  await button("Save draft").click();
  await publishDraft(beforeModelLimit + 2);
  assert.equal((await loadPolicy()).global_model_limits, null);
  assert.equal((await page.request.get(modelTrafficUrl, {headers: quotaHeaders})).status(), 404);

  await link("Clients").click();
  await clientRow.getByRole("button", {name: "Edit", exact: true}).click();
  await sourceField.fill("192.0.2.0/24");
  await button("Save draft").click();
  await publishDraft(beforeModelLimit + 3);
  const deniedSource = await page.request.get(inference + "/v1/models", {
    headers: {Authorization: "Bearer " + clientKey, "X-Forwarded-For": "192.0.2.2"},
  });
  assert.equal(deniedSource.status(), 403);
  assert.equal((await deniedSource.json()).error.code, "client_source_denied");
  const deniedGeneration = await complete({max_tokens: 4});
  assert.equal(deniedGeneration.status(), 403);
  const sourceLog = await waitForLog(deniedGeneration);
  assert.equal(sourceLog.client, "console-test");
  assert.equal(sourceLog.outcome, "client_source_denied");
  assert.equal(sourceLog.quota_reservation, false);
  assert.deepEqual(sourceLog.upstream_attempts, []);
  await link("Clients").click();
  await clientRow.getByRole("button", {name: "Edit", exact: true}).click();
  await sourceField.fill("");
  await button("Save draft").click();
  await publishDraft(beforeModelLimit + 4);
  assert.equal((await modelList()).status(), 200);

  await link("System and nodes").click();
  await heading("Operator accounts");
  const versionSetting = page.getByRole("row").filter({has: cell("Require the published revision")});
  await versionSetting.getByRole("cell", {name: "Disabled", exact: true}).waitFor();
  await button("Edit node settings").click();
  await page.locator('select[name="require_current_revision"]').selectOption("on");
  await page.locator('input[name="trusted_proxy_cidrs"]').fill("127.0.0.1/32");
  await button("Save for restart").click();
  await versionSetting.getByRole("cell", {name: "Enabled", exact: true}).waitFor();
  await versionSetting.getByRole("cell", {name: "Disabled", exact: true}).waitFor();
  await page.getByRole("row").filter({has: cell("Trusted proxy networks")})
    .getByRole("cell", {name: "127.0.0.1/32", exact: true}).waitFor();
  await page.getByRole("heading", {name: "Recent administrative activity"}).waitFor();
  await page.getByRole("cell", {name: "Read archive body", exact: true}).waitFor();
  await button("Create operator").click();
  await page.getByRole("textbox", {name: "Name", exact: true}).fill("Browser reviewer");
  await page.getByRole("combobox", {name: "Role", exact: true}).selectOption("viewer");
  await page.getByRole("dialog").getByRole("button", {name: "Create operator", exact: true}).click();
  const operatorKey = await page.getByRole("dialog").locator("pre").textContent();
  assert.match(operatorKey, /^operator-og-[0-9a-f]{64}$/);
  await button("Done").click();
  await cell("Browser reviewer").waitFor();
  await button("Sign out").click();
  await login("Admin key", "Connect", operatorKey);
  await heading("System and nodes");
  await heading("Cluster nodes");
  assert.equal(await button("Edit node settings").count(), 0);
  assert.equal(await button("Create operator").count(), 0);
  await link("Clients").click();
  await button("View active policy").click();
  await policyDrawer.getByText("quota-diagnostics", {exact: true}).waitFor();
  await page.keyboard.press("Escape");
  assert.equal((await loadPolicy(operatorKey)).policy.tenant, "quota-diagnostics");
  const operatorTraffic = await page.request.get(clientTrafficUrl, {headers: {Authorization: "Bearer " + operatorKey}});
  assert.equal(operatorTraffic.status(), 200);
  assert.equal((await operatorTraffic.json()).tenant, "quota-diagnostics");
  assert.equal((await previewPolicy(config, 2, "console-test", operatorKey)).status(), 403);
  await openClientModelAccess();
  assert.equal(await clientModelSetting.count(), 0);
  await page.keyboard.press("Escape");
  await openModelRouting();
  assert.equal(await button("Pause model traffic").count(), 0);
  await openFixtureRequest(quotaLog.request_id);
  await heading("Blocking quota rules");
  await cell("Daily output allowance · Rule 2").waitFor();
  await cell("Weekly output allowance · Rule 3").waitFor();
  await page.getByText("Output tokens · Used 0 · Reserved 0 · Limit 8 · Requested 11", {exact: true}).waitFor();
  assert.equal(await page.getByText("Request budget exceeds limit", {exact: true}).count(), 2);
  assert.equal(await cell("Renamed daily rule · Rule 2").count(), 0);
  await openFixtureRequest(historicTraffic.request_id);
  await heading("Traffic limit at rejection");
  await page.getByText(`${rejectedCount} / 1`, {exact: true}).waitFor();
  await openFixtureRequest(deniedClientModelLog.request_id);
  await page.getByText("Client model traffic paused", {exact: true}).waitFor();
  await openFixtureRequest(globalLog.request_id);
  await page.getByText("Model paused across gateway", {exact: true}).waitFor();
  await openFixtureRequest(denied.request_id);
  await heading("Request limit at decision");
  const decision = page.locator(".card").filter({has: page.getByRole("heading", {name: "Request limit at decision", exact: true})});
  await decision.getByText("Output tokens per request", {exact: true}).waitFor();
  await decision.getByText("48", {exact: true}).waitFor();
  await decision.getByText("49", {exact: true}).waitFor();
  await openFixtureRequest();
  await heading("Token breakdown");
  assert.equal(await button("View").count(), 0);
  const reservationConfig = await (await page.request.get(origin + "/v1/admin/config", {headers: quotaHeaders})).json();
  reservationConfig.config.access.clients[0].tenant = "reservation-diagnostics";
  reservationConfig.config.access.tenants["reservation-diagnostics"] = {quotas: [
    {name: "Reservation fixture", period: "day", mode: "reserve", tokens: 8, token_category: "output"},
  ]};
  const configuredReservation = await page.request.put(origin + "/v1/admin/config", {
    headers: quotaHeaders, data: {expected_revision: reservationConfig.revision, config: reservationConfig.config},
  });
  assert.equal(configuredReservation.status(), 200);
  const heldUsage = await complete({max_tokens: 4, messages: [{role: "user", content: "leave reservation unverified"}]});
  assert.equal(heldUsage.status(), 200);
  const heldRecord = await waitForLog(heldUsage);
  await button("Sign out").click();
  await login("Admin key", "Connect", operatorKey);
  const openHeldReservation = async () => {
    await link("Tenants and quotas").click();
    await page.getByRole("combobox", {name: "Select a tenant", exact: true}).selectOption("reservation-diagnostics");
    await button("Quota overview").click();
    await page.getByText("Output tokens · Used 0 · Reserved 4 · Limit 8", {exact: true}).waitFor();
    await button("View reservations").click();
    await heading("Reservations for Reservation fixture");
  };
  await openHeldReservation();
  await cell("Usage unverified").waitFor();
  await cell("4").waitFor();
  assert.equal(await button("Release unverified budget").count(), 0);
  const releasePath = `/v1/admin/quotas/reservations/${heldRecord.request_id}/release`;
  const releaseReason = "Verified against the test upstream report";
  const releaseData = {tenant: "reservation-diagnostics", reason: releaseReason};
  assert.equal((await page.request.post(origin + releasePath, {
    headers: {Authorization: "Bearer " + operatorKey}, data: releaseData,
  })).status(), 403);
  await link(heldRecord.request_id).click();
  await heading("Request details");
  await page.locator("#page code").filter({hasText: heldRecord.request_id}).waitFor();
  const blockedByHold = await complete({max_tokens: 5});
  assert.equal(blockedByHold.status(), 429);
  assert.deepEqual((await waitForLog(blockedByHold)).quota_denial.rules[0].balance.blocking_dimensions, {tokens: "pending_reservations"});
  await button("Sign out").click();
  await login("Admin key", "Connect");
  await openHeldReservation();
  assert.equal((await page.request.post(origin + releasePath, {headers: quotaHeaders, data: {...releaseData, reason: " "}})).status(), 400);
  await button("Release unverified budget").click();
  await heading("Release unverified budget");
  await page.getByRole("textbox", {name: "Reason for release", exact: true}).fill(releaseReason);
  const releasing = page.waitForResponse((response) => new URL(response.url()).pathname === releasePath);
  await button("Confirm budget release").click();
  const released = await releasing;
  assert.equal(released.status(), 200);
  await page.getByText("No requests are holding this quota.", {exact: true}).waitFor();
  const retriedRelease = await page.request.post(origin + releasePath, {
    headers: quotaHeaders, data: {...releaseData, reason: "Retried after confirmation"},
  });
  assert.equal(retriedRelease.status(), 200);
  const originalRelease = await retriedRelease.json();
  assert.equal(originalRelease.tokens, "4");
  assert.equal(originalRelease.reason, releaseReason);
  await page.keyboard.press("Escape");
  await link("System and nodes").click();
  const auditRelease = page.getByRole("row").filter({has: cell("Release unverified budget")});
  await auditRelease.getByText(heldRecord.request_id, {exact: true}).waitFor();
  await auditRelease.getByText(releaseReason, {exact: true}).waitFor();
  const fitsAfterRelease = await complete({max_tokens: 5});
  assert.equal(fitsAfterRelease.status(), 200);
  await waitForLog(fitsAfterRelease);
  await button("Sign out").click();
  await login("Admin key", "Connect", operatorKey);
  const stream = await complete({max_tokens: 4, stream: true});
  assert.equal(stream.status(), 200);
  const streamedRecord = await waitForLog(stream);
  assert(Number.isFinite(streamedRecord.sse_first_output_seconds));
  assert(streamedRecord.sse_first_output_seconds >= streamedRecord.sse_first_event_seconds);
  await openFixtureRequest(streamedRecord.request_id);
  await page.getByText("SSE first model output", {exact: true}).waitFor();
  const cappedConfig = await (await page.request.get(origin + "/v1/admin/config", {headers: quotaHeaders})).json();
  cappedConfig.config.access.clients[0].tenant = "stream-size-diagnostics";
  cappedConfig.config.access.tenants["stream-size-diagnostics"] = {
    request_limits: {max_stream_response_bytes: 56},
    model_prices: {[model]: {currency: "CNY", input_micros_per_million: 1000000,
      cached_input_micros_per_million: 500000, cache_write_input_micros_per_million: 1250000,
      cache_write_1h_input_micros_per_million: 2000000, output_micros_per_million: 2000000}},
  };
  const configuredCap = await page.request.put(origin + "/v1/admin/config", {
    headers: quotaHeaders, data: {expected_revision: cappedConfig.revision, config: cappedConfig.config},
  });
  assert.equal(configuredCap.status(), 200);
  const capped = await fetch(inference + "/v1/chat/completions", {
    method: "POST",
    headers: {Authorization: "Bearer " + clientKey, "Content-Type": "application/json"},
    body: JSON.stringify({model, messages: [{role: "user", content: "verify stream cap"}], max_tokens: 4, stream: true}),
  });
  assert.equal(capped.status, 200);
  await assert.rejects(capped.arrayBuffer());
  const cappedLog = await waitForLogId(capped.headers.get("x-request-id"));
  assert.equal(cappedLog.outcome, "stream_response_limit_exceeded");
  assert.equal(cappedLog.request_limit.limit, 56);
  assert.equal(cappedLog.billing.status, "unpriced");
  assert.equal(cappedLog.billing.cost, null);
  const cappedExchange = await waitForLogId(cappedLog.request_id, "/exchange");
  assert.deepEqual(cappedExchange.request_limit, cappedLog.request_limit);
  await openFixtureRequest(cappedLog.request_id);
  await page.getByText("Maximum SSE response size (bytes)", {exact: true}).waitFor();
  const billing = page.locator(".card").filter({has: page.getByRole("heading", {name: "Request cost", exact: true})});
  await billing.getByText("Unpriced", {exact: true}).waitFor();
  const cacheWrite = await page.request.post(inference + "/v1/messages", {
    headers: {"x-api-key": clientKey},
    data: {model, messages: [{role: "user", content: "exercise cache write usage"}], max_tokens: 4, stream: false},
  });
  assert.equal(cacheWrite.status(), 200);
  const cacheWriteLog = await waitForLog(cacheWrite);
  assert.deepEqual(cacheWriteLog.usage, {input: 11, input_cache_hit: 2, input_cache_write: 3, input_cache_write_1h: 1, output: 3});
  const cacheWriteExchange = await waitForLog(cacheWrite, "/exchange");
  assert.deepEqual(cacheWriteExchange.usage, cacheWriteLog.usage);
  assert.deepEqual(cacheWriteExchange.billing, cacheWriteLog.billing);
  assert.equal(cacheWriteLog.billing.cost, "0.0000175");
  assert.equal(cacheWriteLog.billing.currency, "CNY");
  assert.match(cacheWriteLog.billing.day, /^\d{4}-\d{2}-\d{2}$/);
  await openFixtureRequest(cacheWriteLog.request_id);
  const breakdown = page.locator(".card").filter({has: page.getByRole("heading", {name: "Token breakdown", exact: true})});
  await breakdown.locator(".legend-item").filter({hasText: "Cache write input"}).getByText("3", {exact: true}).waitFor();
  await page.getByText("1-hour cache write input", {exact: true}).waitFor();
  await billing.getByText("CNY 0.0000175", {exact: true}).waitFor();
  await link("Usage and cost").click();
  await page.locator('input[name="tenant"]').fill("stream-size-diagnostics");
  await button("Search").click();
  await usageBreakdown.getByText("Reported 1/1", {exact: true}).waitFor();
  await usageBreakdown.getByRole("cell", {name: "0.0000175", exact: true}).waitFor();
  const warmConfig = await (await page.request.get(origin + "/v1/admin/config", {headers: quotaHeaders})).json();
  warmConfig.config.access.clients[0].tenant = "cache-warmup";
  warmConfig.config.access.tenants["cache-warmup"] = {
    request_limits: {max_output_tokens: 4},
    model_prices: warmConfig.config.access.tenants["stream-size-diagnostics"].model_prices,
    quotas: [{period: "day", mode: "reserve", requests: 1, tokens: 2, token_category: "output",
      currency: "CNY", cost_micros: 40, reserve_input_tokens: 12}],
  };
  const publishWarmConfig = (revision) => page.request.put(origin + "/v1/admin/config", {
    headers: quotaHeaders, data: {expected_revision: revision, config: warmConfig.config},
  });
  assert.equal((await publishWarmConfig(warmConfig.revision)).status(), 200);
  const warmCache = (stream = false) => page.request.post(inference + "/v1/messages", {
    headers: {"x-api-key": clientKey},
    data: {model, messages: [{role: "user", content: "exercise cache write usage"}], max_tokens: 0, stream},
  });
  const unavailableWarmup = await warmCache();
  assert.equal(unavailableWarmup.status(), 400);
  const unavailableWarmupLog = await waitForLog(unavailableWarmup);
  assert.equal(unavailableWarmupLog.outcome, "cache_warmup_unavailable");
  assert.equal(unavailableWarmupLog.quota_reservation, false);
  warmConfig.config.upstream.messages_cache_warmup = true;
  assert.equal((await publishWarmConfig(warmConfig.revision + 1)).status(), 200);
  const streamingWarmup = await warmCache(true);
  assert.equal(streamingWarmup.status(), 400);
  assert.equal((await waitForLog(streamingWarmup)).outcome, "invalid_output_token_limit");
  const warmed = await warmCache();
  assert.equal(warmed.status(), 200);
  assert.deepEqual((await warmed.json()).content, []);
  const warmedLog = await waitForLog(warmed);
  assert.equal(warmedLog.quota_reservation, true);
  assert.equal(warmedLog.usage.input_cache_write, 3);
  assert.equal(warmedLog.usage.output, 0);
  assert.equal(warmedLog.billing.cost, "0.0000115");
  const nextWarmup = await warmCache();
  assert.equal(nextWarmup.status(), 429);
  const rejectedWarmup = await waitForLog(nextWarmup);
  assert.deepEqual(rejectedWarmup.upstream_attempts, []);
  const warmBalance = rejectedWarmup.quota_denial.rules[0].balance;
  assert.deepEqual(warmBalance.requests, {used: "1", reserved: "0", requested: "1"});
  assert.deepEqual(warmBalance.tokens, {used: "0", reserved: "0", requested: "0"});
  assert.deepEqual(warmBalance.cost, {used: "0.0000115", reserved: "0", requested: "0.000024"});
  assert.deepEqual(warmBalance.blocking_dimensions, {requests: "settled_usage"});
  const loadedOverview = page.waitForResponse((response) => new URL(response.url()).pathname === "/v1/admin/overview");
  await link("Overview").click();
  const overviewReport = await (await loadedOverview).json();
  assert(Number.isFinite(overviewReport.first_output_p95));
  await page.getByText("SSE first model output P95", {exact: true}).waitFor();
  const failures = page.locator(".card").filter({has: page.getByRole("heading", {name: "Failure causes · Last 24 hours", exact: true})});
  const quotaFailures = overviewReport.failures_by_outcome.find(({outcome}) => outcome === "quota_limited");
  await failures.getByRole("row").filter({has: link("Quota exceeded")})
    .getByRole("cell", {name: String(quotaFailures.requests), exact: true}).waitFor();
  const scopedFailures = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return url.pathname === "/v1/admin/logs" && url.searchParams.get("outcome") === "quota_limited";
  });
  await failures.getByRole("link", {name: "Quota exceeded", exact: true}).click();
  const failureResponse = await scopedFailures;
  const failureParams = new URL(failureResponse.url()).searchParams;
  assert.equal(failureParams.get("from_ms"), String(overviewReport.from_ms));
  assert.equal(failureParams.get("to_ms"), String(overviewReport.to_ms));
  assert.equal((await failureResponse.json()).logs.length, quotaFailures.requests);
  await page.getByText(/^Report window · /).waitFor();
  assert.equal(await page.getByRole("combobox", {name: "Outcome", exact: true}).inputValue(), "quota_limited");
  await link(quotaLog.request_id).click();
  await heading("Blocking quota rules");
  await link("Overview").click();
  await failures.getByRole("link", {name: "Client lacks model access", exact: true}).click();
  await link(deniedModelAccessLog.request_id).click();
  await heading("Request details");
  await page.locator("#page").getByText("Client lacks model access", {exact: true}).waitFor();

  await button("Sign out").click();
  await login("Admin key", "Connect");
  const archiveRevision = (await loadPolicy()).revision;
  const archiveMode = () => page.getByRole("dialog").locator('select[name="archive_metadata_only"]');
  const editArchiveClient = async () => {
    await link("Clients").click();
    await clientRow.getByRole("button", {name: "Edit", exact: true}).click();
  };
  const verifyMetadataOnly = async () => {
    const response = await page.request.post(inference + "/v1/messages", {
      headers: {"x-api-key": clientKey},
      data: {model, messages: [{role: "user", content: "exercise cache write usage"}], max_tokens: 4, stream: false},
    });
    assert.equal(response.status(), 200);
    const record = await waitForLog(response);
    assert.equal(record.archive_state, "metadata_only_policy");
    assert.equal(record.tenant, "stream-size-diagnostics");
    assert.deepEqual(record.usage, cacheWriteLog.usage);
    assert.equal(record.billing.cost, cacheWriteLog.billing.cost);
    assert.equal(record.upstream_attempts.length, 1);
    const exchange = await page.request.get(origin + `/v1/admin/logs/${record.request_id}/exchange`, {headers: quotaHeaders});
    assert.equal(exchange.status(), 404);
    await assert.rejects(access(join(archiveDirectory, record.request_id)), {code: "ENOENT"});
    return record;
  };
  await editArchiveClient();
  const editClient = page.getByRole("dialog");
  await editClient.locator('select[name="tenant"]').selectOption("stream-size-diagnostics");
  await archiveMode().selectOption("enabled");
  await button("Save draft").click();
  await publishDraft(archiveRevision + 1);
  assert.equal((await loadPolicy()).policy.archive_metadata_only, true);
  await verifyMetadataOnly();

  await link("Tenants and quotas").click();
  await page.getByRole("combobox", {name: "Select a tenant", exact: true}).selectOption("stream-size-diagnostics");
  await button("Edit HTTP archive mode").click();
  await archiveMode().selectOption("enabled");
  await button("Save draft").click();
  await editArchiveClient();
  await archiveMode().selectOption("inherit");
  await button("Save draft").click();
  await publishDraft(archiveRevision + 2);
  assert.equal((await loadPolicy()).policy.archive_metadata_only, true);
  const protectedLog = await verifyMetadataOnly();
  await openFixtureRequest(protectedLog.request_id);
  await page.getByText("Archive status · Metadata only (policy)", {exact: true}).waitFor();
  await language("Change language", "zh-CN");
  await page.getByText("归档状态 · 仅记录元数据（策略）", {exact: true}).waitFor();
  await language("切换语言", "en");
  assert.equal((await waitForLogId(cacheWriteLog.request_id, "/exchange")).archive_state, "complete");

  await link("Tenants and quotas").click();
  await button("Edit HTTP archive mode").click();
  await archiveMode().selectOption("inherit");
  await button("Save draft").click();
  await openModelRouting();
  await globalModelRow.getByRole("button", {name: "Edit session affinity", exact: true}).click();
  await page.getByRole("dialog").locator('select[name="session_affinity"]').selectOption("on");
  await button("Save draft").click();
  await globalModelRow.getByText("Draft: Enabled", {exact: true}).waitFor();
  assert.equal((await loadPolicy()).policy.session_affinity, false);
  await publishDraft(archiveRevision + 3);
  assert.equal((await loadPolicy()).policy.session_affinity, true);
  const sessionId = "browser-session-fixture";
  const affinityCall = await page.request.post(inference + "/v1/messages", {
    headers: {"x-api-key": clientKey, "X-OrbiGate-Session-Id": sessionId},
    data: {model, messages: [{role: "user", content: "verify session affinity"}], max_tokens: 4, stream: false},
  });
  assert.equal(affinityCall.status(), 200);
  const affinityLog = await waitForLog(affinityCall);
  assert.equal(affinityLog.session_affinity, true);
  const affinityArchive = await waitForLog(affinityCall, "/exchange");
  assert.equal(affinityArchive.session_affinity, true);
  assert(!JSON.stringify(affinityArchive).includes(sessionId));
  await openFixtureRequest(affinityLog.request_id);
  await page.getByText("Session affinity", {exact: true}).waitFor();

  await openModelRouting();
  await globalModelRow.getByRole("button", {name: "Model request limits", exact: true}).click();
  const publicLimits = page.getByRole("dialog");
  await publicLimits.locator('input[name="max_request_body_bytes"]').fill("220");
  await publicLimits.locator('input[name="max_output_tokens"]').fill("4");
  await publicLimits.locator('input[name="max_upstream_attempts"]').fill("1");
  await publicLimits.locator('input[name="max_stream_response_bytes"]').fill("48");
  await button("Save draft").click();
  assert.equal((await loadPolicy()).policy.request_limits.max_stream_response_bytes, 56);
  await publishDraft(archiveRevision + 4);
  const publicPolicy = (await loadPolicy()).policy;
  assert.equal(publicPolicy.request_limits.max_request_body_bytes, 220);
  assert.equal(publicPolicy.request_limits.max_output_tokens, 4);
  assert.equal(publicPolicy.request_limits.max_stream_response_bytes, 48);
  assert.equal(publicPolicy.max_attempts, 1);

  const cappedOutput = await page.request.post(inference + "/v1/messages", {
    headers: {"x-api-key": clientKey},
    data: {model, messages: [{role: "user", content: "verify public limits"}], max_tokens: 5, stream: false},
  });
  assert.equal(cappedOutput.status(), 400);
  const exceededOutput = await waitForLog(cappedOutput);
  assert.equal(exceededOutput.request_limit.limit, 4);
  assert.equal(exceededOutput.request_limit.observed, 5);
  assert.deepEqual(exceededOutput.upstream_attempts, []);
  const cappedBody = await page.request.post(inference + "/v1/messages", {
    headers: {"x-api-key": clientKey, "Content-Type": "application/json"},
    data: JSON.stringify({model, messages: [{role: "user", content: "hi"}], max_tokens: 4, stream: false}) + " ".repeat(220),
  });
  assert.equal(cappedBody.status(), 413);
  const exceededBody = await waitForLog(cappedBody);
  assert.equal(exceededBody.request_limit.limit, 220);
  assert.deepEqual(exceededBody.upstream_attempts, []);
  await assert.rejects(async () => {
    const streamed = await fetch(inference + "/v1/chat/completions", {
      method: "POST", headers: {Authorization: "Bearer " + clientKey, "Content-Type": "application/json"},
      body: JSON.stringify({model, messages: [{role: "user", content: "verify public cap"}], max_tokens: 4, stream: true}),
    });
    assert.equal(streamed.status, 200);
    await streamed.arrayBuffer();
  }, TypeError);
  const capQuery = new URLSearchParams({config_revision: String(archiveRevision + 4), outcome: "stream_response_limit_exceeded"});
  let exceededStream;
  for (let retry = 0; retry < 30 && !exceededStream; retry++) {
    const cappedLogs = await page.request.get(origin + "/v1/admin/logs?" + capQuery, {headers: quotaHeaders});
    assert.equal(cappedLogs.status(), 200);
    [exceededStream] = (await cappedLogs.json()).logs;
    if (!exceededStream) await delay(100);
  }
  assert(exceededStream, "SSE response cap did not reach the request log");
  assert.equal(exceededStream.outcome, "stream_response_limit_exceeded");
  assert.equal(exceededStream.request_limit.limit, 48);
  assert.equal(exceededStream.upstream_attempts.length, 1);

  const currentSources = await (await page.request.get(origin + "/v1/admin/config", {headers: quotaHeaders})).json();
  const invalidSources = structuredClone(currentSources.config);
  invalidSources.access.tenants["unassigned-source-guard"] = {allowed_source_cidrs: ["192.0.2.1/24"]};
  const invalidNetwork = await page.request.post(origin + "/v1/admin/config/validate", {
    headers: quotaHeaders, data: {expected_revision: currentSources.revision, config: invalidSources},
  });
  assert.equal(invalidNetwork.status(), 400);
  assert.match((await invalidNetwork.json()).error.message, /unassigned-source-guard.*192\.0\.2\.0\/24/);

  const editTenantNetworks = async (cidrs) => {
    await link("Tenants and quotas").click();
    await page.getByRole("combobox", {name: "Select a tenant", exact: true}).selectOption("stream-size-diagnostics");
    await button("Edit tenant source networks").click();
    await page.getByRole("dialog").locator('input[name="allowed_source_cidrs"]').fill(cidrs);
    await button("Save draft").click();
  };
  await editTenantNetworks("192.0.2.0/24");
  assert.equal((await modelList()).status(), 200);
  await publishDraft(currentSources.revision + 1);
  const networkPolicy = (await loadPolicy()).policy;
  assert.deepEqual(networkPolicy.tenant_allowed_source_cidrs, ["192.0.2.0/24"]);
  assert.deepEqual(networkPolicy.allowed_source_cidrs, []);
  const blockedNetwork = await complete({max_tokens: 4});
  assert.equal(blockedNetwork.status(), 403);
  assert.equal((await blockedNetwork.json()).error.code, "tenant_source_denied");
  const blockedNetworkLog = await waitForLog(blockedNetwork);
  assert.equal(blockedNetworkLog.tenant, "stream-size-diagnostics");
  assert.equal(blockedNetworkLog.outcome, "tenant_source_denied");
  assert.equal(blockedNetworkLog.quota_reservation, false);
  assert.deepEqual(blockedNetworkLog.upstream_attempts, []);
  await openFixtureRequest(blockedNetworkLog.request_id);
  await page.getByText("Tenant network denied", {exact: true}).waitFor();
  assert.equal((await modelList()).status(), 403);
  await editTenantNetworks("");
  await publishDraft(currentSources.revision + 2);
  assert.equal((await modelList()).status(), 200);

  await editArchiveClient();
  const jsonClient = page.getByRole("dialog");
  await jsonClient.locator('input[name="max_json_response_bytes"]').fill("4096");
  await summary.click();
  await jsonClient.locator('input[name="model_json_response_bytes_0"]').fill("1024");
  await button("Save draft").click();
  await link("Tenants and quotas").click();
  await button("Edit tenant per-request limits").click();
  await page.getByRole("dialog").locator('input[name="max_json_response_bytes"]').fill("512");
  await button("Save draft").click();
  const editModelJsonCap = async (bytes) => {
    await openModelRouting();
    await globalModelRow.getByRole("button", {name: "Model request limits", exact: true}).click();
    await page.getByRole("dialog").locator('input[name="max_json_response_bytes"]').fill(bytes);
    await button("Save draft").click();
  };
  await editModelJsonCap("128");
  await publishDraft(currentSources.revision + 3);
  assert.equal((await loadPolicy()).policy.request_limits.max_json_response_bytes, 128);

  const tooMuchJson = await complete({max_tokens: 4});
  assert.equal(tooMuchJson.status(), 502);
  assert.equal((await tooMuchJson.json()).error.code, "json_response_limit_exceeded");
  const tooMuchJsonLog = await waitForLog(tooMuchJson);
  assert.equal(tooMuchJsonLog.outcome, "json_response_limit_exceeded");
  assert.equal(tooMuchJsonLog.upstream_status, 200);
  assert.equal(tooMuchJsonLog.upstream_attempts.length, 1);
  assert.equal(tooMuchJsonLog.request_limit.limit, 128);
  assert(tooMuchJsonLog.request_limit.observed > 128);
  const partialJson = await waitForLog(tooMuchJson, "/exchange");
  assert.equal(partialJson.stages.upstream_response.state, "partial");
  const prefix = await readFile(join(archiveDirectory, tooMuchJsonLog.request_id, "upstream_response.body"));
  assert.equal(prefix.length, 128);
  await openFixtureRequest(tooMuchJsonLog.request_id);
  await page.getByText("Maximum JSON response size (bytes)", {exact: true}).waitFor();
  await editModelJsonCap("");
  await publishDraft(currentSources.revision + 4);
  assert.equal((await loadPolicy()).policy.request_limits.max_json_response_bytes, 512);
  assert.equal((await complete({max_tokens: 4})).status(), 200);

  await link("Models and upstreams").click();
  await button("Upstream instances").click();
  await page.getByRole("row").filter({has: cell("Default instance")}).getByRole("button", {name: "Edit", exact: true}).click();
  const scopedCooldownEditor = page.getByRole("dialog");
  await scopedCooldownEditor.locator('input[name="retry_after_max_secs"]').fill("7");
  await scopedCooldownEditor.locator('select[name="retry_after_scope"]').selectOption("model");
  await scopedCooldownEditor.locator('select[name="upstream_traffic_scope"]').selectOption("cluster");
  await scopedCooldownEditor.getByRole("textbox", {name: `Upstream model ID for ${model}`, exact: true}).fill(providerModel);
  await scopedCooldownEditor.getByText("Provider model traffic limits", {exact: true}).click();
  await scopedCooldownEditor.locator('input[name="provider_rate_0"]').fill("20");
  await scopedCooldownEditor.locator('input[name="provider_cap_0"]').fill("1");
  await scopedCooldownEditor.locator('input[name="token_count_protocol"][value="responses"]').check();
  await button("Save draft").click();
  await publishDraft(currentSources.revision + 5);
  const providerHeld = sendCount("exercise JSON forwarding deadline");
  let heldProviderUsage;
  for (let retry = 0; retry < 20 && !heldProviderUsage; retry++) {
    const health = await readHealth();
    const modelUsage = health.shared_provider_model_traffic?.default?.[providerModel];
    if (modelUsage?.active_requests === 1) heldProviderUsage = modelUsage;
    else await delay(25);
  }
  assert(heldProviderUsage, "The shared provider model should have an active lease");
  const blockedByProviderModel = await sendCount("count while the provider model is occupied");
  assert.equal(blockedByProviderModel.status(), 503);
  const providerLimitLog = await waitForLog(blockedByProviderModel);
  assert.deepEqual(providerLimitLog.upstream_attempts, []);
  assert.equal(providerLimitLog.upstream_skips[0].reason, "model_concurrency");
  assert.equal((await providerHeld).status(), 200);
  for (let retry = 0; retry < 20; retry++) {
    const health = await readHealth();
    if (!health.shared_provider_model_traffic?.default?.[providerModel]?.active_requests) break;
    await delay(25);
  }
  assert.equal((await sendCount("exercise upstream rate limit")).status(), 429);
  const scopedCooldown = await sendCount("request while the provider model is cooling");
  assert.equal(scopedCooldown.status(), 429);
  assert.equal((await scopedCooldown.json()).error.code, "upstreams_rate_limited");
  const modelCooldown = await readHealth();
  assert.equal(modelCooldown.health.instances[0].retry_after_by_model, true);
  assert.deepEqual(modelCooldown.health.instances[0].provider_model_traffic[providerModel], {
    max_concurrent_requests: 1, requests_per_second: 20,
  });
  assert.deepEqual(modelCooldown.shared_retry_after_seconds, {});
  assert(modelCooldown.shared_model_retry_after_seconds.default[providerModel] > 0);
  await link("Models and upstreams").click();
  await button("Upstream health").click();
  await page.getByText(/^fixture-provider-model rate limited for another /).waitFor();
  await heading("Provider model traffic limits");

  const fallbackRevision = await (await page.request.get(origin + "/v1/admin/config", {headers: quotaHeaders})).json();
  const fallbackConfig = fallbackRevision.config;
  const primary = {...fallbackConfig.upstream, name: "default", priority: 0};
  delete primary.retry_after_by_model;
  delete primary.retry_after_max_secs;
  delete primary.recovery_probe_model;
  delete primary.model_priorities;
  fallbackConfig.upstreams = [primary, {
    name: "archive-backup", base_url: primary.base_url, model, timeout_secs: 5, priority: 10,
    model_aliases: {[model]: "fixture-backup-model"}, token_count_protocols: ["responses"],
  }];
  delete fallbackConfig.upstream;
  fallbackConfig.resilience.max_attempts = 2;
  fallbackConfig.model_request_limits[model].max_upstream_attempts = 2;
  const fallbackPublish = await page.request.put(origin + "/v1/admin/config", {
    headers: quotaHeaders, data: {expected_revision: fallbackRevision.revision, config: fallbackConfig},
  });
  assert.equal(fallbackPublish.status(), 200, await fallbackPublish.text());
  const fallback = await sendCount("exercise archived fallback");
  assert.equal(fallback.status(), 200, await fallback.text());
  const fallbackLog = await waitForLog(fallback);
  assert.equal(fallbackLog.outcome, "success");
  assert.deepEqual(fallbackLog.upstream_attempts.map(({upstream, status, outcome}) => [upstream, status, outcome]), [
    ["default", 503, "upstream_5xx"], ["archive-backup", 200, "success"],
  ]);
  const fallbackArchive = await waitForLog(fallback, "/exchange");
  assert.equal(fallbackArchive.archive_state, "complete");
  const fetchArchived = async (leg) => {
    const response = await page.request.get(`${origin}/v1/admin/logs/${fallbackLog.request_id}/bodies/${leg}`, {headers: quotaHeaders});
    assert.equal(response.status(), 200);
    return response.json();
  };
  assert.equal((await fetchArchived("client_request")).model, model);
  assert.equal((await fetchArchived("upstream_request")).model, providerModel);
  assert.equal((await fetchArchived("upstream_request_2")).model, "fixture-backup-model");
  assert.equal((await fetchArchived("upstream_response")).error.message, "fixture primary unavailable");
  assert.deepEqual(await fetchArchived("upstream_response_2"), await fetchArchived("client_response"));

  await link("Requests and archives").click();
  await button("Clear").click();
  const attemptStatus = page.getByRole("textbox", {name: "Upstream HTTP status", exact: true});
  await attemptStatus.fill("503");
  await page.getByRole("textbox", {name: "Attempted upstream", exact: true}).fill("default");
  await page.getByRole("combobox", {name: "Upstream attempt outcome", exact: true}).selectOption("upstream_5xx");
  await page.getByRole("combobox", {name: "Outcome", exact: true}).selectOption("success");
  const fallbackSearch = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return url.pathname === "/v1/admin/logs" && url.searchParams.get("attempt_status") === "503"
      && url.searchParams.get("attempt_outcome") === "upstream_5xx" && url.searchParams.get("outcome") === "success";
  });
  await button("Search").click();
  const fallbackSearchResult = await fallbackSearch;
  assert.equal(fallbackSearchResult.status(), 200);
  assert((await fallbackSearchResult.json()).logs.some(({request_id}) => request_id === fallbackLog.request_id));
  await link(fallbackLog.request_id).click();
  await heading("Request and response archive");
  const firstArchive = page.getByRole("row").filter({has: cell("Upstream → Gateway · Response")});
  await firstArchive.getByRole("cell", {name: "default", exact: true}).waitFor();
  await firstArchive.getByRole("button", {name: "View", exact: true}).click();
  await button("Preview body").click();
  await page.getByText(/fixture primary unavailable/).waitFor();
  await button("Close").click();
  const backupArchive = page.getByRole("row").filter({has: cell("Upstream → Gateway · Response · Attempt 2")});
  await backupArchive.getByRole("cell", {name: "archive-backup", exact: true}).waitFor();

  const invalidAttemptStatus = await page.request.get(origin + "/v1/admin/logs?attempt_status=99", {headers: quotaHeaders});
  assert.equal(invalidAttemptStatus.status(), 400);

  await page.reload();
  await heading("Connect to the admin console");
  assert.equal(await page.locator("html").getAttribute("lang"), "en");
  console.log("Console verified: upstream health, provider model limits and cooldowns, tenant routing, traffic controls, key rotation, quota release, publishing, restore, fallback search and archives, session affinity, and model request limits.");
} finally {
  await browser.close();
}
