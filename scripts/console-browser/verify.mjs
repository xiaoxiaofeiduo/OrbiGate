import assert from "node:assert/strict";
import {setTimeout as delay} from "node:timers/promises";
import {chromium} from "playwright";

const [origin, requestId, model, inference] = process.argv.slice(2);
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
  const login = async (keyField, connectButton, key = adminKey) => {
    await page.getByRole("textbox", {name: keyField, exact: true}).fill(key);
    await button(connectButton).click();
  };
  const language = async (action, code) => {
    await page.getByLabel(action, {exact: true}).click();
    await page.locator(`#language-options button[lang="${code}"]`).click();
    assert.equal(await page.locator("html").getAttribute("lang"), code);
  };
  const waitForLog = async (response, suffix = "") => {
    const id = response.headers()["x-request-id"];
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

  await page.goto(origin + "/admin/");
  await heading("连接管理台");
  await language("切换语言", "en");
  await heading("Connect to the admin console");
  await login("Admin key", "Connect");
  await heading("Overview");

  await link("Models and upstreams").click();
  await button("Edit").click();
  await heading("Edit upstream");
  await page.getByRole("textbox", {name: /^Priority\b/}).fill("10");
  await page.locator('input[name="weight"]').fill("5");
  await page.getByRole("textbox", {name: `Upstream model ID for ${model}`, exact: true}).fill(providerModel);
  await page.getByRole("textbox", {name: new RegExp(`^Weight for ${model} `)}).fill("7");
  await page.locator('input[name="token_count_protocol"][value="responses"]').check();
  await page.locator('input[name="token_count_protocol"][value="messages"]').check();
  await page.getByRole("checkbox", {name: "Request final Chat Completions usage", exact: true}).check();
  await button("Test connection").click();
  await page.getByText(/^Responses · Input token counting · HTTP 200/).waitFor();
  await page.getByText(/^Messages · Input token counting · HTTP 200/).waitFor();
  await button("Save draft").click();
  await cell("10").waitFor();
  await cell("5").waitFor();
  await button("Model routing").click();
  await page.getByRole("row").filter({has: cell(model)}).getByText(providerModel, {exact: false}).first().waitFor();
  await page.getByRole("row").filter({has: cell(model)}).getByText("weight 7", {exact: false}).first().waitFor();

  await link("Tenants and quotas").click();
  await button("Add tenant").click();
  await page.getByRole("textbox", {name: "Tenant name", exact: true}).fill("verification");
  await button("Save draft").click();
  await button("Edit tenant upstreams").click();
  await page.getByRole("dialog").getByRole("checkbox", {name: "Default instance", exact: true}).check();
  await button("Save draft").click();
  await button("Add quota").click();
  await page.getByRole("textbox", {name: "Token limit", exact: true}).fill("2000");
  await page.getByRole("radio", {name: "Reserve before forwarding", exact: true}).check();
  await page.getByRole("textbox", {name: /^Input Token budget per request/}).fill("64");
  await button("Save draft").click();
  await page.getByText("Input budget of 64 Tokens per request", {exact: true}).waitFor();

  await link("Clients").click();
  await button("Edit").click();
  await heading("Edit client");
  await page.locator('select[name="tenant"]').selectOption("verification");
  await page.locator('select[name="traffic_scope"]').selectOption("cluster");
  await page.getByRole("textbox", {name: /^Request body limit/}).fill("512");
  await page.getByRole("textbox", {name: /^Output tokens per request When set/}).fill("128");
  const summary = page.getByText(`Traffic policy for ${model}`, {exact: true});
  const policy = page.locator("details").filter({has: summary});
  await summary.click();
  await policy.getByRole("textbox", {name: `Output tokens per request for ${model}`, exact: true}).fill("64");
  await policy.getByRole("textbox", {name: /^Requests per second/}).fill("200");
  await policy.getByRole("textbox", {name: /^Concurrency limit/}).fill("3");
  await policy.getByRole("checkbox", {name: "Messages", exact: true}).uncheck();
  await policy.getByRole("group", {name: "Allowed upstreams", exact: true})
    .getByRole("checkbox", {name: "Default instance", exact: true}).check();
  await button("Save draft").click();
  await page.getByText(`${model} ≤ 64 tokens`, {exact: true}).waitFor();
  await cell("Shared across nodes").waitFor();

  await link("Model pricing").click();
  await heading("Model pricing");
  await page.getByRole("row").filter({has: cell(model)}).getByRole("button", {name: "Edit price", exact: true}).click();
  await heading(`Edit prices for ${model}`);
  await page.getByRole("textbox", {name: "Output price", exact: true}).fill("2.5");
  await button("Save draft").click();
  await cell("2.5").waitFor();
  await language("Change language", "zh-CN");
  await heading("模型定价");
  await cell("2.5").waitFor();

  await link("发布与历史").click();
  await button("校验草稿").click();
  await page.getByText("基于 r1 的草稿校验通过。", {exact: true}).waitFor();
  await language("切换语言", "en");
  await heading("Publishing and history");
  assert(await button("Publish new revision").isEnabled(), "language switching cleared draft validation");
  await button("Publish new revision").click();
  await page.getByText("Published r2.", {exact: true}).waitFor();
  const settings = await page.request.get(origin + "/v1/admin/config", {headers: {Authorization: "Bearer " + adminKey}});
  const {config} = await settings.json();
  assert.equal(config.upstream.model_aliases[model], providerModel);
  assert.equal(config.upstream.priority, 10);
  assert.equal(config.upstream.weight, 5);
  assert.equal(config.upstream.model_weights[model], 7);
  assert.deepEqual(config.upstream.token_count_protocols, ["responses", "messages"]);
  assert.equal(config.upstream.request_chat_stream_usage, true);
  const client = config.access.clients[0];
  assert.equal(client.tenant, "verification");
  const [quota] = config.access.tenants.verification.quotas;
  assert.deepEqual(config.access.tenants.verification.model_upstreams[model], ["default"]);
  assert.equal(quota.mode, "reserve");
  assert.equal(quota.reserve_input_tokens, 64);
  assert.equal(client.traffic_scope, "cluster");
  assert.equal(client.max_request_body_bytes, 512);
  assert.equal(client.max_output_tokens, 128);
  assert.equal(client.model_output_limits[model], 64);
  assert.deepEqual(client.model_upstreams[model], ["default"]);
  assert.deepEqual(client.model_traffic[model], {
    protocols: ["chat_completions", "responses"], requests_per_second: 200, max_concurrent_requests: 3,
  });
  await link("Tenants and quotas").click();
  await button("View active quotas").click();
  await button("Check usage").click();
  await page.getByRole("columnheader", {name: "Reserved Tokens", exact: true}).waitFor();
  await page.getByRole("columnheader", {name: "Reserved cost", exact: true}).waitFor();
  await page.keyboard.press("Escape");
  const complete = (options) => page.request.post(inference + "/v1/chat/completions", {
    headers: {Authorization: "Bearer " + clientKey},
    data: {model, messages: [{role: "user", content: "verify alias"}], stream: false, ...options},
  });
  const overBudget = await complete({max_tokens: 65});
  assert.equal(overBudget.status(), 400);
  assert.equal((await overBudget.json()).error.code, "output_token_limit_exceeded");
  const denied = await waitForLog(overBudget);
  assert.equal(denied.model, model);
  assert.equal(denied.outcome, "output_token_limit_exceeded");
  assert.deepEqual(denied.upstream_attempts, []);
  const overSize = await complete({max_tokens: 64, messages: [{role: "user", content: "x".repeat(512)}]});
  assert.equal(overSize.status(), 413);
  assert.equal((await overSize.json()).error.code, "request_body_limit_exceeded");
  const deniedProtocol = await page.request.post(inference + "/v1/messages", {
    headers: {"x-api-key": clientKey},
    data: {model, messages: [{role: "user", content: "verify restricted protocol"}], max_tokens: 32},
  });
  assert.equal(deniedProtocol.status(), 403);
  const protocolLog = await waitForLog(deniedProtocol);
  assert.equal(protocolLog.outcome, "model_protocol_denied");
  assert.deepEqual(protocolLog.upstream_attempts, []);
  const count = await page.request.post(inference + "/v1/responses/input_tokens", {
    headers: {Authorization: "Bearer " + clientKey}, data: {model, input: "count this"},
  });
  assert.equal(count.status(), 200);
  assert.deepEqual(await count.json(), {object: "response.input_tokens", input_tokens: 19});
  const counted = await waitForLog(count);
  assert.equal(counted.endpoint, "responses_input_tokens");
  assert.equal(counted.counted_input_tokens, 19);
  assert.equal(counted.upstream_attempts[0].upstream_model, providerModel);
  assert.equal(counted.quota_reservation, false);
  const countedArchive = await waitForLog(count, "/exchange");
  assert.equal(countedArchive.counted_input_tokens, 19);
  assert.equal(countedArchive.archive_state, "complete");
  const usage = await page.request.get(origin + "/v1/admin/usage?tenant=verification", {
    headers: {Authorization: "Bearer " + adminKey},
  });
  assert.deepEqual((await usage.json()).usage, []);
  await link("Requests and archives").click();
  await link(counted.request_id).click();
  await page.getByText("Counted input Tokens", {exact: true}).waitFor();
  const mapped = await complete({max_tokens: 64});
  assert.equal(mapped.status(), 200);
  const mappedId = mapped.headers()["x-request-id"];
  await waitForLog(mapped);
  await link("Requests and archives").click();
  await link(mappedId).click();
  await cell(providerModel).waitFor();
  await link("Publishing and history").click();

  const original = page.getByRole("row").filter({has: cell("r1")});
  await original.getByRole("button", {name: "Restore to draft", exact: true}).click();
  await heading("Restore r1");
  await button("Load draft").click();
  await button("Validate draft").click();
  await page.getByText("Draft validated against r2.", {exact: true}).waitFor();
  await button("Publish new revision").click();
  await page.getByText("Published r3.", {exact: true}).waitFor();
  const restored = await page.request.get(origin + "/v1/admin/config", {headers: {Authorization: "Bearer " + adminKey}});
  const {config: restoredConfig} = await restored.json();
  assert.equal(restoredConfig.upstream.model_aliases, undefined);
  assert.equal(restoredConfig.upstream.priority, undefined);
  assert.equal(restoredConfig.upstream.weight, undefined);
  assert.equal(restoredConfig.upstream.model_weights, undefined);
  assert.equal(restoredConfig.upstream.token_count_protocols, undefined);
  assert.equal(restoredConfig.upstream.request_chat_stream_usage, undefined);
  assert.equal(restoredConfig.access.clients[0].max_request_body_bytes, undefined);
  assert.equal(restoredConfig.access.clients[0].max_output_tokens, undefined);
  assert.equal(restoredConfig.access.clients[0].model_output_limits, undefined);
  assert.equal(restoredConfig.access.clients[0].model_traffic, undefined);
  assert.equal(restoredConfig.access.clients[0].model_upstreams, undefined);
  assert.equal(restoredConfig.access.tenants?.verification, undefined);
  assert.equal(restoredConfig.access.clients[0].traffic_scope, undefined);
  assert.equal((await complete({})).status(), 200);
  await link("Model pricing").click();
  const prices = page.getByRole("row").filter({has: cell(model)});
  assert.equal(await prices.getByRole("cell").nth(4).textContent(), "2");

  await link("Requests and archives").click();
  await link(requestId).click();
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
  await link("System and nodes").click();
  await heading("Operator accounts");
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
  await link("Requests and archives").click();
  await link(requestId).click();
  await heading("Token breakdown");
  assert.equal(await button("View").count(), 0);
  await page.reload();
  await heading("Connect to the admin console");
  assert.equal(await page.locator("html").getAttribute("lang"), "en");
  console.log("Console verified: tenant and client upstream policies, upstream weights, token counting, quotas, publishing, restore, and request archives.");
} finally {
  await browser.close();
}
