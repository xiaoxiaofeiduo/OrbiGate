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
  await page.locator('input[name="failure"]').fill("1");
  await page.locator('input[name="cooldown"]').fill("3");
  await button("Save draft").click();
  await button("Edit").click();
  await heading("Edit upstream");
  await page.getByRole("textbox", {name: /^Priority\b/}).fill("10");
  await page.getByRole("textbox", {name: /^Concurrency limit per node/}).fill("4");
  await page.locator('input[name="weight"]').fill("5");
  await page.getByRole("textbox", {name: `Upstream model ID for ${model}`, exact: true}).fill(providerModel);
  await page.getByRole("textbox", {name: new RegExp(`^Weight for ${model} `)}).fill("7");
  await page.locator('input[name="token_count_protocol"][value="responses"]').check();
  await page.locator('input[name="token_count_protocol"][value="messages"]').check();
  await page.getByRole("checkbox", {name: "Request final Chat Completions usage", exact: true}).check();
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
  await button("Add quota").click();
  const quotaDrawer = page.getByRole("dialog");
  await quotaDrawer.getByRole("checkbox", {name: "Token", exact: true}).uncheck();
  await quotaDrawer.getByRole("checkbox", {name: "Requests", exact: true}).check();
  await quotaDrawer.getByRole("textbox", {name: "Request limit per period", exact: true}).fill("100");
  await quotaDrawer.getByRole("radio", {name: "Reserve before forwarding", exact: true}).check();
  assert.equal(await quotaDrawer.locator('input[name="reserve_input_tokens"]').isVisible(), false);
  await quotaDrawer.getByRole("button", {name: "Save draft", exact: true}).click();
  await page.getByText("100 requests", {exact: true}).waitFor();

  await link("Clients").click();
  const clientRow = page.getByRole("row").filter({has: cell("console-test")});
  await clientRow.getByRole("button", {name: "Edit", exact: true}).click();
  await heading("Edit client");
  await page.locator('select[name="tenant"]').selectOption("verification");
  await page.getByRole("textbox", {name: /^Request body limit/}).fill("512");
  await page.getByRole("textbox", {name: /^Output tokens per request When set/}).fill("128");
  await page.getByRole("textbox", {name: /^Maximum stream duration \(seconds\)/}).fill("6");
  const summary = page.getByText(`Traffic policy for ${model}`, {exact: true});
  const policy = page.locator("details").filter({has: summary});
  await summary.click();
  await policy.getByRole("textbox", {name: `Output tokens per request for ${model}`, exact: true}).fill("64");
  await policy.getByRole("textbox", {name: `Maximum stream duration for ${model} (seconds)`, exact: false}).fill("2");
  await policy.getByRole("textbox", {name: /^Requests per second/}).fill("200");
  await policy.getByRole("textbox", {name: /^Concurrency limit/}).fill("3");
  await policy.getByRole("checkbox", {name: "Messages", exact: true}).uncheck();
  await policy.getByRole("group", {name: "Allowed upstreams", exact: true})
    .getByRole("checkbox", {name: "Default instance", exact: true}).check();
  await button("Save draft").click();
  await page.getByText(`${model} ≤ 64 tokens`, {exact: true}).waitFor();
  await page.getByText(`${model} stream ≤ 2 s`, {exact: true}).waitFor();

  await link("Tenants and quotas").click();
  await button("Edit tenant traffic limits").click();
  await page.getByRole("dialog").locator('input[name="rate"]').fill("300");
  await page.getByRole("dialog").locator('input[name="concurrency"]').fill("8");
  await page.getByRole("checkbox", {name: "Switch tenant clients to shared limits across nodes (1)", exact: true}).check();
  await button("Save draft").click();
  await heading("Tenant traffic limits");
  await cell("300").waitFor();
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
  await cell("恢复探测模型").waitFor();
  await cell("模型级流式时长限制").waitFor();
  await cell("租户流量上限").waitFor();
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
  assert.equal(config.upstream.max_concurrent_requests, 4);
  assert.equal(config.upstream.weight, 5);
  assert.equal(config.upstream.model_weights[model], 7);
  assert.deepEqual(config.upstream.token_count_protocols, ["responses", "messages"]);
  assert.equal(config.upstream.request_chat_stream_usage, true);
  assert.equal(config.upstream.recovery_probe_model, model);
  assert.equal(config.resilience.consecutive_failures, 1);
  const readHealth = async () => {
    const response = await page.request.get(origin + healthPath, {headers: {Authorization: "Bearer " + adminKey}});
    assert.equal(response.status(), 200);
    return response.json();
  };
  const healthy = await readHealth();
  assert.equal(healthy.revision, 2);
  assert.equal(healthy.health.failure_threshold, 1);
  assert.deepEqual(healthy.health.endpoints.map(({endpoint}) => endpoint), [
    "chat_completions", "responses", "messages", "responses_input_tokens", "messages_count_tokens",
  ]);
  assert(healthy.health.endpoints.every(({state}) => state === "available"));
  assert.deepEqual(healthy.health.instances, [{instance: "default", active_requests: 0, max_concurrent_requests: 4}]);
  const client = config.access.clients[0];
  assert.equal(client.tenant, "verification");
  const [quota, requestQuota] = config.access.tenants.verification.quotas;
  assert.deepEqual(config.access.tenants.verification.model_upstreams[model], ["default"]);
  assert.deepEqual(config.access.tenants.verification.traffic_limits, {requests_per_second: 300, max_concurrent_requests: 8});
  const localMember = structuredClone(config);
  delete localMember.access.clients[0].traffic_scope;
  const localValidation = await page.request.post(origin + "/v1/admin/config/validate", {
    headers: {Authorization: "Bearer " + adminKey}, data: {expected_revision: 2, config: localMember},
  });
  assert.equal(localValidation.status(), 400);
  assert.match((await localValidation.json()).error.message, /cluster traffic scope/);
  assert.equal(quota.mode, "reserve");
  assert.equal(quota.reserve_input_tokens, 64);
  assert.equal(requestQuota.requests, 100);
  assert.equal(requestQuota.mode, "reserve");
  assert.equal(requestQuota.reserve_input_tokens, undefined);
  assert.equal(client.traffic_scope, "cluster");
  assert.equal(client.max_request_body_bytes, 512);
  assert.equal(client.max_output_tokens, 128);
  assert.equal(client.max_stream_duration_secs, 6);
  assert.deepEqual(client.model_stream_duration_limits, {[model]: 2});
  assert.equal(client.model_output_limits[model], 64);
  assert.deepEqual(client.model_upstreams[model], ["default"]);
  assert.deepEqual(client.model_traffic[model], {
    protocols: ["chat_completions", "responses"], requests_per_second: 200, max_concurrent_requests: 3,
  });
  await link("Tenants and quotas").click();
  await button("View live traffic").click();
  const trafficDrawer = page.getByRole("dialog");
  await trafficDrawer.getByRole("heading", {name: "Live traffic for verification", exact: true}).waitFor();
  await trafficDrawer.getByText("Active revision r2", {exact: true}).waitFor();
  await trafficDrawer.getByText("0 / 300", {exact: true}).waitFor();
  await trafficDrawer.getByText("0 / 8", {exact: true}).waitFor();
  await trafficDrawer.getByRole("button", {name: "Refresh", exact: true}).click();
  await trafficDrawer.getByText("No active requests in the shared pool.", {exact: true}).waitFor();
  await page.keyboard.press("Escape");
  await button("Quota overview").click();
  const overviewDrawer = page.getByRole("dialog");
  await overviewDrawer.getByRole("heading", {name: "Quota overview for verification", exact: true}).waitFor();
  await overviewDrawer.getByText("Requests · Used 0 · Reserved 0 · Limit 100", {exact: true}).waitFor();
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
  const sendCount = (input) => page.request.post(inference + "/v1/responses/input_tokens", {
    headers: {Authorization: "Bearer " + clientKey}, data: {model, input},
  });
  await link("Models and upstreams").click();
  await button("Upstream health").click();
  const countHealth = healthRow("Responses · Input token counting");
  await cell("0 / 4").waitFor();
  await countHealth.getByText("Available", {exact: true}).waitFor();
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
  await refreshHealth();
  await countHealth.getByText("Available", {exact: true}).waitFor();
  await countHealth.getByText("0 / 1", {exact: true}).waitFor();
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
  assert.equal((await modelList()).status(), 200);
  await publishDraft(3);
  await verifyPaused(await complete({max_tokens: 64}), "client_suspended");

  await link("Tenants and quotas").click();
  await button("Pause traffic").click();
  await publishDraft(4);
  await verifyPaused(await sendCount("count while paused"), "tenant_suspended");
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
  assert.equal((await complete({max_tokens: 64})).status(), 200);
  await link("Clients").click();
  await button("Add client credential").click();
  await page.getByRole("textbox", {name: "Credential name", exact: true}).fill("Rotation verification");
  await page.getByRole("dialog").getByRole("button", {name: "Create credential", exact: true}).click();
  const rotation = await page.getByRole("dialog").locator("code").textContent();
  assert(rotation.length > 20, "The rotation credential should be shown after generation");
  await button("Done").click();
  await clientRow.getByRole("button", {name: "Edit", exact: true}).click();
  await page.locator('select[name="rotation_credential"]').selectOption({label: "Rotation verification"});
  await button("Save draft").click();
  await clientRow.getByText("Rotation: Rotation verification", {exact: true}).waitFor();
  assert.equal(await clientRow.getByRole("button", {name: "Promote rotation key", exact: true}).count(), 0);
  assert.equal((await modelList(rotation)).status(), 401);
  await publishDraft(7);
  const oldCall = await modelList();
  const rotationCall = await complete({max_tokens: 64}, rotation);
  assert.equal(oldCall.status(), 200);
  assert.equal(rotationCall.status(), 200);
  const rotatedConfig = await page.request.get(origin + "/v1/admin/config", {headers: {Authorization: "Bearer " + adminKey}});
  const rotationId = (await rotatedConfig.json()).config.access.clients[0].rotation_credential_id;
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
  await clientRow.getByRole("button", {name: "Promote rotation key", exact: true}).click();
  await page.getByRole("dialog").getByRole("button", {name: "Save draft", exact: true}).click();
  assert.equal((await modelList()).status(), 200);
  await publishDraft(8);
  const retiredCall = await modelList();
  assert.equal(retiredCall.status(), 401);
  assert.equal((await waitForLog(retiredCall)).client_credential_ref, null);
  const promotedCall = await modelList(rotation);
  assert.equal(promotedCall.status(), 200);
  const promotedRecord = await waitForLog(promotedCall);
  assert.equal(promotedRecord.client_credential_ref, rotationRecord.client_credential_ref);
  assert.equal(promotedRecord.client_credential_slot, "primary");
  assert.equal((await retire()).status(), 400);
  await link("Publishing and history").click();

  const original = page.getByRole("row").filter({has: cell("r1")});
  await original.getByRole("button", {name: "Restore to draft", exact: true}).click();
  await heading("Restore r1");
  await button("Load draft").click();
  await button("Validate draft").click();
  await page.getByText("Draft validated against r8.", {exact: true}).waitFor();
  await button("Publish new revision").click();
  await page.getByText("Published r9.", {exact: true}).waitFor();
  assert.equal((await modelList(rotation)).status(), 401);
  assert.equal((await retire()).status(), 204);
  const restored = await page.request.get(origin + "/v1/admin/config", {headers: {Authorization: "Bearer " + adminKey}});
  const {config: restoredConfig} = await restored.json();
  assert.equal(restoredConfig.upstream.model_aliases, undefined);
  assert.equal(restoredConfig.upstream.priority, undefined);
  assert.equal(restoredConfig.upstream.max_concurrent_requests, undefined);
  assert.equal(restoredConfig.upstream.weight, undefined);
  assert.equal(restoredConfig.upstream.model_weights, undefined);
  assert.equal(restoredConfig.upstream.token_count_protocols, undefined);
  assert.equal(restoredConfig.upstream.request_chat_stream_usage, undefined);
  assert.equal(restoredConfig.upstream.recovery_probe_model, undefined);
  assert.equal(restoredConfig.access.clients[0].max_request_body_bytes, undefined);
  assert.equal(restoredConfig.access.clients[0].max_output_tokens, undefined);
  assert.equal(restoredConfig.access.clients[0].max_stream_duration_secs, undefined);
  assert.equal(restoredConfig.access.clients[0].model_stream_duration_limits, undefined);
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
  console.log("Console verified: upstream health, traffic controls, key rotation and attribution, quotas, publishing, restore, and request archives.");
} finally {
  await browser.close();
}
