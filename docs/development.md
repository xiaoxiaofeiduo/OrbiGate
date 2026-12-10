# Development

## Requirements

- The Rust toolchain pinned in `rust-toolchain.toml`
- Cargo

## Run locally

```bash
cargo run
```

The service listens on `127.0.0.1:8080` by default. Override it with:

```bash
ORBIGATE_LISTEN=0.0.0.0:8080 cargo run
```

### Startup configuration

Set `ORBIGATE_CONFIG` to load a TOML file. Use the defaults for a health-check-only server, or start with the example:

```bash
ORBIGATE_CONFIG=config/example.toml cargo run
```

`ORBIGATE_LISTEN` overrides `server.listen`. A valid `RUST_LOG` overrides `logging.level`.
The optional `upstream` section takes an HTTP(S) `base_url`, a `model`, and a positive `timeout_secs`. Use `base_url` for Chat Completions and Responses. Set `anthropic_base_url` when Messages uses a different prefix. Otherwise, Messages uses the same `base_url`. The example config targets DeepSeek and selects `deepseek-flash`.

Set `ORBIGATE_UPSTREAM_API_KEY` in the environment if the upstream requires authentication. OrbiGate sends a Bearer token for Chat Completions and Responses, and `x-api-key` for Messages. For Messages it forwards `anthropic-version` and `anthropic-beta` when supplied, and defaults the version to `2023-06-01`.

### Configure multiple upstream instances

Replace the single `[upstream]` section with one `[[upstreams]]` entry per instance. Give each instance a unique `name` and declare the model IDs it serves with `models`. For a single model, `model` is also accepted. List the supported `protocols` if an instance exposes only some of the three APIs. Omitting `protocols` enables all three. If authentication is required, set the named `api_key_env` for that instance.

```toml
[[upstreams]]
name = "inference-a"
base_url = "http://127.0.0.1:8001/v1"
models = ["shared-model", "model-a"]
protocols = ["chat_completions"]
timeout_secs = 30
api_key_env = "ORBIGATE_UPSTREAM_A_KEY"

[[upstreams]]
name = "inference-b"
base_url = "http://127.0.0.1:8002/v1"
models = ["shared-model"]
protocols = ["chat_completions", "responses"]
timeout_secs = 30
api_key_env = "ORBIGATE_UPSTREAM_B_KEY"

[[access.clients]]
name = "local-client"
api_key_env = "ORBIGATE_GATEWAY_API_KEY"
models = ["shared-model", "model-a"]
```

Chat Completions requests for `shared-model` alternate between the two instances in configuration order. Responses requests for the same model go to `inference-b`. A model with no instance for the requested protocol returns `404`. By default, a failed attempt is returned to the caller.

### Configure model aliases, priorities, and weights

In the console, open **Models and upstreams → Upstream instances** to edit an instance. Enter the client model IDs and optionally set the upstream model ID and priority for each. Review the resulting order and weight for each model and protocol under **Model routing** before publishing. In TOML, the following fields belong to an existing `[upstream]` or `[[upstreams]]` entry.

```toml
models = ["shared-model"]
model_aliases = { "shared-model" = "provider-model-v2" }
priority = 10
model_priorities = { "shared-model" = 0 }
weight = 4
model_weights = { "shared-model" = 2 }
```

Clients use `shared-model` for model discovery, access grants, pricing and quotas. The gateway forwards `provider-model-v2` in the request and records the actual upstream model in each attempt. Native JSON responses and SSE events keep the model IDs returned by the provider.

Lower priority values receive traffic first. Set a higher value, such as `10`, on a backup. Priorities range from 0 to 65,535, and the instance default is `0` when omitted. A model override applies to every enabled endpoint for that public model on the instance. The example gives `shared-model` priority `0` and uses `10` for any other models added to the instance. Among eligible instances at the same priority, each gateway distributes initial requests for the same public model and endpoint in proportion to their weights. With weights `3` and `1`, the first instance receives three of every four initial requests while both are healthy. A model weight overrides the instance default for that model. Weights range from 1 to 65,535 and default to `1`.

When a circuit opens, the remaining instances at that priority share traffic using their configured weights. Eligible lower-priority instances serve requests when the preferred group has no available instance or a retry reaches the backup. Set `resilience.max_attempts` to allow fallback when a primary fails before streaming starts. Priority and weight changes apply to new requests after the node loads the revision. Upgrade all nodes before publishing these fields.

Set **Concurrency limit** on an upstream instance in the console, or set `max_concurrent_requests` on its TOML entry. The limit applies across that instance's models and protocols. It defaults to **Per node**. Routing skips saturated instances before dispatch, so this does not consume an attempt or trip the circuit. If every otherwise eligible instance is busy, the gateway returns `503` with `upstreams_busy` and `Retry-After: 1`. An in-flight SSE holds its slot until it ends or disconnects. Configuration publication preserves active counts by instance name.

For a single limit shared by all gateway nodes, select **Shared across nodes** or set `traffic_scope = "cluster"` on the upstream entry. This requires PostgreSQL management and migration `0012`. Upgrade all nodes, pause the instance, and wait for existing requests to drain on all nodes before switching scope. Shared leases renew every 10 seconds and expire after 30 seconds without a renewal. A stale router or unavailable PostgreSQL skips a shared upstream before dispatch, and if no alternative is usable the gateway returns `503` with `traffic_state_unavailable`. A stream that loses its lease closes and logs that outcome. Background recovery probes use the same slots.

The **Upstream health** tab shows occupancy and the limit for the selected scope. For shared upstreams it shows the total from PostgreSQL. The health API preserves the per-node `active_requests` and reports shared counts separately in `shared_active_requests`.

Set **Requests per second** on an upstream instance, or add `requests_per_second` to its TOML entry. The same **Traffic limit scope** applies to both rate and concurrency. All models, protocols, and automated recovery probes share the instance's one-second rate window. Shared windows use the PostgreSQL clock and require migration `0013`. Rejection by the upstream rate or concurrency check consumes neither an upstream rate slot nor a fallback attempt. If rate limits prevent dispatch and no backup is available, the gateway returns `429` with `Retry-After: 1`. The health page reports the current window count and limit, and the health API exposes cluster-wide window counts in `shared_requests_in_window`. Within the same scope, an updated limit applies to the admissions already counted in the current window.

To take an instance out of service for maintenance, select **Pause traffic** under **Upstream instances**, validate the draft, and publish it. Upgrade all nodes before publishing this setting. Check **Upstream health** on each node and wait until the pause revision is active everywhere and the instance shows **Drained** on every node. New requests and automatic recovery probes stop dispatching to it as each node applies the revision. In-flight requests, including SSE, keep their slots until they finish or disconnect. New requests may use another instance if the model's routing and the client's permissions allow it. If every eligible instance is paused, the gateway returns HTTP `503` and records `upstreams_paused`. Once maintenance is complete, select **Resume traffic** and publish the draft. The corresponding TOML setting is `suspended = true` on the upstream entry.

In the upstream editor, open **Provider model traffic limits** to cap the request rate or concurrency of an upstream model. Set `provider_model_traffic_limits = { "provider-model" = { requests_per_second = 10, max_concurrent_requests = 2 } }` on the upstream's TOML entry. Public aliases of that upstream model ID share these limits across generation, native Token counting, and recovery probes. Both the instance and model limits apply. A rejected admission consumes no capacity or fallback attempt, and an eligible backup can serve the request. Logs identify the skips as `model_rate` or `model_concurrency`. **Upstream health** shows occupancy for the instance's configured scope. Before publishing cluster-wide model limits, apply migration `0024`, upgrade all serving nodes, and drain requests admitted by versions that did not track provider-model leases.

### Configure gateway clients

With an upstream configured, define at least one `[[access.clients]]` entry with a unique `name`, an `api_key_env` environment variable, and a `models` list. The sample entry reads `ORBIGATE_GATEWAY_API_KEY`. Set a separate key for each client and a separate credential for the upstream. Use `models = []` for a client with no model access.

Send the gateway client key as `Authorization: Bearer <key>`. Messages also accepts `x-api-key` when no Authorization header is present. Invalid or missing keys get `401`. Requests for a model outside the client's list get `403`, and `GET /v1/models` shows only models the client can access. `GET /healthz` stays public.

In **Clients → Edit client → Allowed source networks**, enter comma-separated IPv4 or IPv6 CIDRs to restrict where that client's keys work. The TOML equivalent is `allowed_source_cidrs = ["192.0.2.0/24", "2001:db8::/32"]` in the client entry. Use `/32` for a single IPv4 address or `/128` for a single IPv6 address. Leave the list empty to use any tenant restriction. The list applies to both keys during rotation, model discovery, generation, and native Token counting. A valid key from a denied network receives `403` before traffic or quota admission. Find denials under `client_source_denied` in the request log.

In **Tenants and quotas → Edit tenant source networks**, set one shared allowlist for every client in a tenant. In TOML, set `allowed_source_cidrs` under `[access.tenants.<name>]`. The same source must match both configured lists when a client also has its own allowlist. An empty tenant list leaves each client's policy in effect. Use **View active policy** to inspect the two lists for a client and **Requests and archives** to filter denials by `tenant_source_denied`. Upgrade all serving nodes before publishing this field and verify that they have applied the revision before relying on it.

The policy uses the TCP peer by default. Behind a reverse proxy, set **System and nodes → Edit node settings → Trusted proxy networks** and restart that node. The TOML equivalent is `trusted_proxy_cidrs = ["10.20.0.10/32", "10.20.0.11/32"]` under `[server]`. Include only addresses of proxies you control. Configure each to append the observed peer address to `X-Forwarded-For`, or configure the edge proxy to replace the header with its observed peer address. When the TCP peer belongs to a trusted proxy network, OrbiGate reads the header from right to left and uses the first address outside those networks. Restricted clients receive `403` if the source cannot be determined. Requests from other peers use their TCP address. Apply the setting to each inference node behind a proxy. [X-Forwarded-For trust rules](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/X-Forwarded-For#trusted_proxy_list)

Applications embedding the router can supply the TCP peer via Axum's `into_make_service_with_connect_info::<SocketAddr>()` and optionally configure the `TrustedProxies` extension on their inference listener.

`GET /v1/models/{model}` returns the same model object as the list. Use the public model ID, for example `GET /v1/models/team%2Fpro` for `team/pro`. An unknown or inaccessible model returns `404`. Both discovery endpoints use the gateway's routing and access configuration. They consume no inference quota and make no upstream request. [OpenAI model retrieval](https://developers.openai.com/api/reference/resources/models/methods/retrieve)

### Traffic limits and upstream resilience

Set optional `requests_per_second` and `max_concurrent_requests` on each `[[access.clients]]` entry. Limits apply to authorized generation requests. Rate admission uses a one-second window. An excess request receives `429`, with `Retry-After: 1` for rate limiting. A generation request holds its concurrency slot until the response ends or the client disconnects, including for SSE.

In **Clients**, edit a client to set per-request limits. In TOML, add the following fields to that client's existing `[[access.clients]]` entry.

```toml
max_request_body_bytes = 524288
model_request_body_limits = { "shared-model" = 262144 }
max_output_tokens = 2048
model_output_limits = { "shared-model" = 512 }
```

The body limit accepts 1 through 2,097,152 bytes, with a 2 MiB default. For a specific model, expand the model's traffic policy in the client editor. The lowest applicable limit caps actual body bytes, including whitespace and chunked uploads, on generation and token-counting routes. A larger body receives `413` before quota reservation or forwarding. Model-specific limits use the public model ID granted to that client. Upgrade all nodes before publishing the model-specific body limits.

Set **Request upload timeout** in the client editor or the tenant's per-request limits editor to cap how long an authenticated client has to send the request body. The equivalent field is `max_request_upload_secs` on the client or in the tenant's `request_limits`. The lowest configured limit applies to generation and native Token counting, including chunked uploads. It starts when body extraction begins, before the gateway knows the model or reserves quota. An incomplete upload returns `408` and records `request_upload_timeout` and the elapsed time. Leave both fields blank for the existing behavior. Upgrade all nodes before publishing the setting.

When an output limit applies, the caller must supply the upstream-compatible token field. For Chat Completions, accept one of `max_tokens` or `max_completion_tokens` and account for all `n` requested choices. Responses uses `max_output_tokens`, and Messages uses `max_tokens`. Missing, malformed, or excessive requests receive `400` before forwarding. This is an admission check on the declared request budget. The upstream generates the response and reports actual usage for accounting. Upgrade all nodes before publishing the new fields.

For an upstream that honors zero-output Messages requests, enable **Messages cache warmup** in its editor or set `messages_cache_warmup = true` in its TOML entry. The upstream must serve Messages. With the flag enabled, `max_tokens: 0` requests use enabled instances within the client's allowed routes and retain their existing rate, concurrency, and quota checks. The request must use JSON mode. If an output limit or output reservation applies, a request without a capable route receives `400`. Routes with the flag omitted and no output budget keep their previous forwarding behavior. Warmup consumes request quota and applicable input and cost budgets. Its reserved output is zero, and settlement uses the upstream's actual usage. Upgrade all nodes before publishing the flag. [Claude cache pre-warming](https://platform.claude.com/docs/en/build-with-claude/prompt-caching#pre-warming-the-cache)

In **Tenants and quotas → Edit tenant per-request limits**, apply request body, output Token, total SSE duration, and first output limits to the tenant or individual public models. OrbiGate uses the lowest applicable tenant, model, and client limits. The SSE limits start before waiting for the upstream response, and heartbeats do not satisfy the first output limit. These limits apply on every node independently of the client's rate and concurrency scope. Upgrade all nodes before publishing tenant per-request limits.

```toml
[access.tenants.analytics.request_limits]
max_request_body_bytes = 524288
max_output_tokens = 2048
max_stream_duration_secs = 120
max_stream_first_output_secs = 15

[access.tenants.analytics.request_limits.models."shared-model"]
max_request_body_bytes = 262144
max_output_tokens = 512
max_stream_first_output_secs = 8
```

Under an allowed model in **Clients**, expand its traffic policy to restrict protocols and set a model-specific request rate or concurrency. The equivalent TOML inside a client's `[[access.clients]]` entry is:

```toml
model_traffic = { "shared-model" = { protocols = ["chat_completions", "responses"], requests_per_second = 2, max_concurrent_requests = 1 } }
```

A client without a model policy retains its existing access and limits. Set at least one unique protocol when restricting a model. A disallowed protocol returns `403`. Requests for the same model share its rate and concurrency limits across protocols. A rate or concurrency rejection consumes no rate allowance. SSE releases both concurrency slots on completion or disconnect. Upgrade all nodes before publishing a revision that uses `model_traffic`.

### Apply per-request limits to a public model

In **Models and upstreams → Model routing → Model request limits**, set the caps for a public model and publish the draft. These caps apply to every client authorized for that model, including clients without a tenant. The gateway uses the smallest applicable cap across public model, tenant, and client settings. Use **Clients → View active policy** to see the combined values for a particular client.

```toml
[model_request_limits."shared-model"]
max_request_body_bytes = 262144
max_output_tokens = 512
max_upstream_attempts = 2
max_json_duration_secs = 30
max_json_response_bytes = 1048576
max_stream_duration_secs = 120
max_stream_first_output_secs = 10
max_stream_output_idle_secs = 15
max_stream_response_bytes = 1048576
```

The body limit counts actual bytes, including whitespace, on generation and native Token counting requests. The gateway checks it before rate and quota admission. Upload timeouts remain client- and tenant-level because the public model is known after the request body is read. Leave fields blank to use the remaining applicable caps. Upgrade all serving nodes before publishing the setting.

### Restrict protocols, generation modes, and upstreams

In **Tenants and quotas → Edit tenant routing**, choose the protocols and upstream instances for each public model. Clients still need an explicit grant to the model. In **Clients**, expand a model's traffic policy to narrow the tenant's limits. The effective protocols are those both policies allow. A client without a protocol policy inherits the tenant's list. A client without an upstream list also inherits its tenant's list. When neither upstream list is set, all instances that serve the model are eligible.

In `[access.tenants.analytics]`, set `model_protocols = { "shared-model" = ["chat_completions", "responses"] }` to restrict the tenant without rewriting client protocol grants. Each entry must name a configured model and contain at least one unique protocol. Validation rejects a tenant change if any member's allowed protocols and upstream instances would leave a restricted model without a generation route. A blocked protocol returns `403` before rate or quota admission. It applies to generation and the corresponding native Token counting endpoint.

Set **Generation mode** in the tenant routing editor or the client's model traffic policy to allow only non-streaming JSON or only streaming SSE. Use `model_generation_modes = { "shared-model" = "json" }` or the value `"streaming"` in the tenant or client TOML entry. Omitted modes inherit the tenant policy where applicable and otherwise allow both. Validation rejects conflicting tenant and client modes. A denied generation request returns `403` and records `generation_mode_denied` before traffic admission and quota reservation. Model discovery and Token counting keep their existing permissions. In-flight requests keep the revision that admitted them. Upgrade all nodes before publishing this field.

The equivalent TOML fields are `model_upstreams = { "shared-model" = ["internal-a", "internal-b"] }` in `[access.tenants.analytics]`, and `model_upstreams = { "shared-model" = ["internal-a"] }` in the corresponding `[[access.clients]]` entry. Each named instance must serve the model, and the list must leave at least one generation protocol available to the client. Validation rejects a client list outside the tenant's list.

Generation and token-count requests use the restricted set for every attempt. If the model endpoint exists elsewhere in the gateway but the set excludes all its instances, the request receives `403`. In-flight SSE keeps the route selected at startup. Upgrade every node before publishing these fields and wait for the revision to be active on all nodes before sending traffic that requires the new restriction.

Under **Edit tenant routing → Upstream priority overrides**, set a lower number on the preferred upstream for each public model. References must serve that model and belong to the tenant's allowlist when one is configured. Blank entries inherit the upstream's global model priority. Client-specific allowlists still determine which instances can receive requests. Equal priorities retain their weighted scheduling, and fallback uses the existing attempt limits and circuit state. For example, in `[access.tenants.analytics]`, set `model_upstream_priorities = { "shared-model" = { "internal-a" = 0, "internal-b" = 10 } }`. Upgrade every node before publishing priority overrides.

In **Clients → Edit → Traffic policy for the model → Upstream priority overrides**, set a priority for an individual client's eligible upstreams. Each blank field shows the inherited tenant priority or the global model priority. Use this to change the preferred instance for selected clients while keeping other clients on their current routes. The equivalent field in `[[access.clients]]` is `model_upstream_priorities = { "shared-model" = { "internal-b" = 0, "internal-a" = 10 } }`. Client and tenant upstream grants cap which instances can be used for primary or fallback attempts. Check the resulting order in **Preview draft policy**. Upgrade all serving nodes before publishing this field.

In **Clients → Traffic limit scope**, choose **Per node** (the default) or **Shared across nodes**. Per-node counters reset with the gateway process. Shared counters require PostgreSQL management and use the database clock for fixed one-second windows. Shared mode applies to both the client total and its per-model rates and concurrency. Set `traffic_scope = "cluster"` on the existing client entry for a TOML bootstrap. Upgrade every node and drain the client's active requests before switching scopes. Resume traffic once all nodes have applied the new revision.

Under **Models and upstreams → Model routing → Shared model limits**, owners can cap a public model's total request rate or concurrency across clients, tenants, protocols, upstreams, and nodes. The top-level configuration uses `model_traffic_limits = { "shared-model" = { requests_per_second = 100, max_concurrent_requests = 8 } }`. Every client granted that model must use shared counters. If a client uses per-node counters, drain its in-flight requests before switching it. The shared limit applies together with client and tenant limits, including on native Token counting routes. A rejection returns `429`, adds the deciding occupancy to request logs, and consumes no admission count. **View model traffic** reads `GET /v1/admin/model-traffic?model=shared-model` for the current PostgreSQL window and live leases. Upgrade all nodes to migration `0018` before publishing model limits.

In **Tenants and quotas → Tenant traffic limits**, configure a tenant's combined request rate or concurrency across all its clients, models, and gateway nodes. The equivalent settings go under `[access.tenants.<name>.traffic_limits]` as `requests_per_second` and `max_concurrent_requests`. Set member clients to **Shared across nodes**. The tenant editor can switch existing members as part of the draft. Plan to drain streams opened before the upgrade or under a per-node policy before applying the tenant cap so all remaining requests are represented in the shared counters.

In **Clients → View active policy**, select a client and public model to inspect the connected node's applied revision. The view shows effective request limits, independent rate and concurrency scopes, generation mode, configured routes and upstream aliases, applicable quota rules, and pricing. Use **Upstream health** for live availability and **Quota overview** for remaining balances. Viewers can use the read-only endpoint `GET /v1/admin/clients/effective-policy?client=analytics&model=shared-model` without making an inference request.

In that panel, select **Sample live traffic** to compare the current one-second admission count and active requests against each limit. Per-node mode shows the selected client's counts on the connected node. Shared mode also shows tenant and tenant-model totals across participating clients. Samples include the node, revision, and time. The authenticated endpoint is `GET /v1/admin/clients/traffic?client=analytics&model=shared-model`. It returns `409` for shared counters if the node has yet to apply the database's current revision.

With unpublished changes, open **Preview draft policy** from **Clients** or **Publishing and history**. Select one client and public model to compare their active and proposed settings. The preview shows additions or removals of model access and identifies changes to limits, routes, quotas, and prices. Editors and owners can call `POST /v1/admin/config/policy-preview` with `expected_revision`, `config`, `client`, and `model`. The gateway validates the draft using the publishing permissions. A stale revision returns `409`. Previewing leaves the active revision and saved configuration intact. Run **Validate draft** before publishing.

Under **Tenant limits by model**, set independent request rates and concurrency limits for public model IDs. Each limit is shared by all clients and nodes within that tenant, across generation and native Token counting. For example, set `model_traffic_limits = { "shared-model" = { requests_per_second = 30, max_concurrent_requests = 4 } }` in `[access.tenants.analytics]`. The model cap and the tenant total both apply.

Admission checks all applicable scopes together. A rejection returns `429` without charging any traffic counter. Rate rejections include `Retry-After: 1`. Tenant model limits record `tenant_model_rate_limited` or `tenant_model_concurrency_limited` in request logs. SSE holds its shared concurrency slot until it ends or disconnects. An in-flight request counts toward the tenant and model it belonged to at admission, including when a later revision moves its client.

In **Requests and archives**, open a limit rejection to see the scope, observed count, and limit at the time of the decision. New records and their exchange manifests include a `traffic_denial` object for client, client-model, tenant, and tenant-model rate or concurrency rejections. Historical readings survive later configuration changes. Shared decisions require migration `0017`, which retains the earlier admission function for rolling upgrades.

Select **View live traffic** in the tenant limits panel to see the current database-clock second, usage against tenant and tenant-model limits, and active leases by client and model. Refresh the view to take another sample. The authenticated `GET /v1/admin/tenant-traffic?tenant=<name>` endpoint returns the same cluster snapshot. These counts cover shared traffic only and include in-flight requests attributed to that tenant when admitted.

Within the same scope, counters for a client and public model carry over across configuration revisions. A lower concurrency limit rejects new requests until the active count falls below it, including requests admitted while concurrency was unlimited. In shared mode, PostgreSQL atomically checks both limits. Each request has a 30-second lease renewed every 10 seconds during normal operation. Node failure leaves the slot reserved until its last lease expires. A stale configuration or unavailable database returns `503` for new requests in shared mode. A stream that loses its lease closes and records `traffic_state_unavailable`.

Use `[resilience]` to control attempts and instance ejection.

```toml
[resilience]
max_attempts = 2
consecutive_failures = 3
cooldown_secs = 30
```

- `max_attempts` counts the initial upstream attempt. The default is one. With additional attempts enabled, a connection failure or upstream `502`, `503`, or `504` before streaming can select another eligible instance for the same model and protocol. The request uses each instance at most once. Validation errors, other upstream `4xx`, ambiguous transport errors, and gateway timeouts return to the caller. Once SSE forwarding begins, any failure is reported on that stream.
- Set **Maximum upstream attempts** in the client editor or the tenant's per-request limits editor, for all models or for an individual public model. OrbiGate uses the lowest applicable cap and counts the initial attempt. Set `1` for workloads that require a single upstream attempt. In TOML, use `max_upstream_attempts` and `model_upstream_attempt_limits = { "shared-model" = 1 }` on a client. For a tenant, set `max_upstream_attempts` in `request_limits` or `request_limits.models."shared-model"`. These caps apply to generation and native Token counting. Token and cost reservations cap generation at one attempt. **View active policy** shows the effective generation cap. When a fallback-eligible error reaches the cap, the gateway returns the last attempt's error and the request detail shows the attempt limit and count. Upgrade every node before publishing these fields.
- For an upstream that rejects requests with `429`, enable **Try another upstream on 429** or set `fallback_on_rate_limit = true` on that instance. The gateway can try the next eligible instance immediately before forwarding an SSE response. It keeps the existing attempt budget, including the single-attempt limit for Token and cost reservations. Without a successful switch, a returned upstream `429` preserves that response's `Retry-After` when supplied. The gateway records `upstream_rate_limited` on each such attempt. Upgrade all nodes before publishing the field. [HTTP 429](https://www.rfc-editor.org/rfc/rfc6585.html#section-4) · [Retry-After](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.2.3)
- Set `consecutive_failures` to enable ejection per upstream instance and endpoint. Transport failures, timeouts, upstream `5xx`, invalid responses, and incomplete SSE count as failures. A valid response or completed SSE stream resets the failure count. Client cancellation releases the attempt. By default, one client request tests recovery after `cooldown_secs`. If every eligible instance is ejected, the gateway returns `503`.
- To pause new traffic after a `429`, set **Maximum Retry-After wait (seconds)** on the upstream instance, or set `retry_after_max_secs` in TOML. The gateway prefers a positive integer `retry-after-ms`, then uses a positive `Retry-After` delay or future HTTP date. This pauses all endpoints and models on the instance up to the configured maximum. The wait follows the instance's traffic scope and survives configuration refreshes. Shared mode uses PostgreSQL migration `0014` and checks the wait before consuming concurrency or request-rate capacity. If recording the shared wait fails, the receiving node pauses locally for the remaining duration. Other eligible instances can still serve new requests, and in-flight requests keep running. When upstream cooldown prevents dispatch, the gateway returns `429` with the shortest remaining cooldown among eligible instances. The upstream health page shows the wait. Upgrade all nodes before relying on shared cooldowns. [OpenAI SDK retry handling](https://github.com/openai/openai-python/blob/main/src/openai/_base_client.py)
- Select **Retry-After scope → Provider model ID** or set `retry_after_by_model = true` to apply new waits to the provider model that returned the `429`. The maximum wait is still required. Public aliases of the same provider model share a wait across endpoints on that instance. Other models use the same instance-wide rate and concurrency counters. Active instance-wide waits still apply when switching to model scope. **Upstream health** shows the remaining time by provider model. Apply migration `0023` and upgrade all serving nodes before publishing the new scope in a cluster.

OrbiGate returns its own `x-request-id` and adds `x-upstream-request-id` when the forwarded response has an upstream ID. Each attempt records its upstream ID in the request log. Messages also returns `request-id`, using the upstream ID when present. Forwarded `429` and `503` responses carry upstream retry hints when present. [OpenAI request IDs](https://developers.openai.com/api/reference/overview) · [Claude request IDs](https://platform.claude.com/docs/en/api/errors#request-id)

**Forward upstream rate-limit headers** is available in the upstream instance editor and defaults to off. Enable it for callers allowed to see the upstream quota and remaining capacity. It forwards selected OpenAI or Anthropic limit, remaining, and reset headers for the response protocol. The equivalent TOML field is `forward_rate_limit_headers = true`. Upgrade all nodes before publishing it. [OpenAI rate limits](https://developers.openai.com/api/docs/guides/rate-limits) · [Claude rate limits](https://platform.claude.com/docs/en/api/rate-limits#response-headers)
- For an upstream serving multiple models, select **Isolate failures by model** in the upstream editor or set `isolate_model_failures = true`. Each public model keeps a separate circuit for each enabled endpoint on that instance. Ejecting one model's route preserves the other models' routes. Client and tenant upstream grants use the same circuits. Upgrade all nodes before publishing this field.
- To recover without waiting for client traffic, open **Models and upstreams → Upstream instances → Edit → Recovery probe model**, or set `recovery_probe_model` on the upstream in TOML. Choose a public model ID served by that instance. Each node probes only its ejected endpoints after cooldown. A successful native request restores routing for the endpoint. A failed probe restarts the cooldown, and traffic continues to use eligible instances. Generation probes use a short non-streaming request with an output limit of 16 tokens. Providers may bill them. Probes do not use client quotas or appear in client request logs. Upgrade all nodes before publishing the setting.
- When model isolation is active, background recovery applies only to the configured probe model. Other models recover through a client request after cooldown.
- Open **Models and upstreams → Upstream health** to inspect the connected node's active revision, model and endpoint state, consecutive failures and remaining cooldown. Use **Refresh** to read the current state or connect to a different node's management listener to inspect it. **Available** means the circuit allows traffic. The console and the authenticated `GET /v1/admin/upstreams/health` API read the same live circuits used by routing.

### Keep generation requests on the same upstream

In **Models and upstreams → Model routing**, edit **Session affinity** for a public model and publish the draft. In TOML, set `session_affinity_models = ["shared-model"]` at the top level. Clients opt in per request with a single `X-OrbiGate-Session-Id` header. Use a stable ID for each conversation with 1–128 letters, digits, periods, hyphens, or underscores. Missing, repeated, or invalid IDs use the normal weighted round-robin route. Native Token counting keeps its own routing.

Generation requests with the same client, public model, and session ID have a stable instance order within each priority group. The order accounts for configured weights. Eligibility, health, capacity, and attempt limits still govern forwarding. An unavailable preferred instance falls through the same checks as other candidates. Nodes with the same configuration use the same ranking without shared session storage. Publishing a topology or weight change can change the preferred instance. Upgrade all nodes before publishing this setting. [Weighted rendezvous hashing](https://www.ietf.org/archive/id/draft-ietf-bess-weighted-hrw-01.html)

The header is gateway-local. Requests routed with session affinity record `session_affinity: true` in request details and the HTTP archive manifest. The archived header value is redacted.

### Test the gateway routes

Start OrbiGate with the example configuration and both keys in the environment. Query the configured model, then use one of the three non-streaming routes.

```bash
curl http://127.0.0.1:8080/v1/models \
  -H "Authorization: Bearer ${ORBIGATE_GATEWAY_API_KEY}"
curl http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer ${ORBIGATE_GATEWAY_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-flash","messages":[{"role":"user","content":"Hello"}]}'
curl http://127.0.0.1:8080/v1/responses \
  -H "Authorization: Bearer ${ORBIGATE_GATEWAY_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-flash","input":"Hello"}'
curl http://127.0.0.1:8080/v1/messages \
  -H "x-api-key: ${ORBIGATE_GATEWAY_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-flash","max_tokens":32,"messages":[{"role":"user","content":"Hello"}]}'
```

Use the configured model ID on each route. Each route forwards its native request fields and passes through upstream JSON responses and their status codes. Redirects, invalid JSON, and JSON response bodies above 16 MiB return `502`.

### Count input tokens

OrbiGate supports `POST /v1/responses/input_tokens` for the OpenAI-compatible Responses API and `POST /v1/messages/count_tokens` for the Anthropic-compatible Messages API. In **Models and upstreams**, enable the corresponding **Input token counting** options on instances that implement those endpoints. **Test connection** checks each enabled counting endpoint. The equivalent TOML upstream setting is `token_count_protocols = ["responses", "messages"]`. [Responses input token reference](https://developers.openai.com/api/reference/resources/responses/subresources/input_tokens/methods/count) · [Messages count tokens reference](https://platform.claude.com/docs/en/api/messages/count_tokens)

Send the public `model` ID and the protocol's count request body. The gateway uses the configured provider model alias and upstream credential. Counting requests use the same client authentication, model grants, body limits, request rate, and concurrency limits as generation requests. Each counting endpoint has its own upstream routing and circuit state. A model with no eligible counting endpoint returns `404`.

Request details and HTTP archives show the provider's `input_tokens` count separately from generation usage. The gateway's generation ledger and period quotas exclude counts. Vendor-specific limits and the accuracy of the count still apply. [Claude token counting behavior](https://platform.claude.com/docs/en/build-with-claude/token-counting)

### Stream responses

Set `stream: true` on any of the three generation routes. With `curl`, use `-N` to see SSE events as they arrive.

```bash
curl -N http://127.0.0.1:8080/v1/responses \
  -H "Authorization: Bearer ${ORBIGATE_GATEWAY_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-flash","input":"Hello","stream":true}'
```

`timeout_secs` caps each upstream attempt for JSON responses. For SSE, it caps the wait for response headers and each upstream read. A timeout before streaming starts returns `504`. If the stream stalls or ends before its protocol's terminal event, the response body fails. Disconnecting the client releases the upstream response.

Set **JSON forwarding deadline** in the client editor, its model traffic policy, or the tenant's per-request limits. The equivalent client fields are `max_json_duration_secs` and `model_json_duration_limits`, keyed by public model ID. Tenant entries use `max_json_duration_secs` at the tenant or model level. The shortest applicable limit starts after initial traffic and quota admission, when upstream selection begins. It covers all fallback attempts and reads of the complete JSON body, including on native Token counting routes. Expiry returns `504` with `json_duration_exceeded`. The gateway releases the request's concurrency slots without marking the upstream unhealthy. Usage and reservations follow the existing settlement rules when an upstream reports no final usage. Upgrade all nodes before publishing the fields.

Set **Maximum JSON response size** in the client editor, its model traffic policy, the tenant's per-request limits, or **Model routing → Model request limits**. Use `max_json_response_bytes` for the client, tenant, or public model. Use `model_json_response_limits` for client overrides by public model. Values range from 1 to 16,777,216 bytes. The smallest applicable value caps reads of a successful JSON response, including native Token counting. Exceeding it returns `502` with `json_response_limit_exceeded` and records the cap and bytes read at the decision. The gateway releases concurrency without retrying generation or affecting circuit health. An enabled archive retains the upstream response prefix through the byte limit and marks that leg partial. SSE and upstream error responses follow their own existing handling. Upgrade all nodes before publishing the fields.

The gateway ends the client response at the complete protocol terminal event and releases its concurrency slots. This also applies when the upstream keeps its HTTP response open. The upstream archive retains all bytes already read, including any bytes after the terminal event in the same read. The client archive contains the bytes forwarded through that event. [SSE event framing](https://html.spec.whatwg.org/multipage/server-sent-events.html#parsing-an-event-stream)

For a total streaming limit, set **Maximum stream duration** in the client editor or a tighter limit in the model's traffic policy. The corresponding configuration fields are `max_stream_duration_secs` and `model_stream_duration_limits` (a map from public model IDs to seconds). OrbiGate uses the shorter configured limit, measured from the first upstream attempt. Heartbeats and regular events do not extend it. An expired stream returns `504` before response headers or ends with a body error after streaming starts. The resulting `stream_duration_exceeded` is a gateway policy outcome, separate from upstream health failures. Requests admitted under an earlier revision retain their original time limit. Upgrade all nodes before publishing these fields.

Set **First output timeout** in the same editor to bound the wait for the first model output. The corresponding client fields are `max_stream_first_output_secs` and `model_stream_first_output_limits`. The shorter configured limit applies from the first upstream attempt until the first text, reasoning, refusal, or tool output, or until a terminal event ends the stream. Heartbeats and stream initialization do not satisfy the limit. It returns `504` before response headers or ends the body after headers, with outcome `stream_first_output_timeout`. The total duration and upstream read timeouts still apply. Upgrade all nodes before publishing these fields. [Chat Completions streaming](https://api-docs.deepseek.com/api/create-chat-completion/) · [Responses events](https://developers.openai.com/api/reference/resources/responses/streaming-events) · [Messages streaming](https://platform.claude.com/docs/en/build-with-claude/streaming).

Set **Maximum gap between SSE outputs** in the client editor, its model traffic policy, or the tenant's per-request limits. The client fields are `max_stream_output_idle_secs` and `model_stream_output_idle_limits`. Tenant entries use `max_stream_output_idle_secs` at the tenant or model level. The shortest applicable limit starts with the first complete model output event and resets with new text, reasoning, refusal, or tool output. Heartbeats and metadata leave the timer running. Expiry ends the response body, releases the concurrency slots, and records `stream_output_idle_timeout` with the elapsed gap. The policy cutoff leaves upstream circuit health intact. The first-output, total-duration, and upstream read timeouts still apply. Upgrade all nodes before publishing these fields.

On a compatible Chat Completions upstream, enable **Request final Chat Completions usage** to send `stream_options.include_usage = true` when a streaming caller leaves it unspecified. The equivalent TOML upstream setting is `request_chat_stream_usage = true`. Explicit caller values are preserved. Upstream usage chunks are forwarded to the caller. Upgrade all nodes before publishing these upstream settings. [OpenAI Chat Completions options](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create) · [DeepSeek Chat Completions options](https://api-docs.deepseek.com/api/create-chat-completion/)

Set **Maximum SSE response size** in the client editor, its model traffic policy, or the tenant's per-request limits. The client fields are `max_stream_response_bytes` and `model_stream_response_limits` (a map from public model IDs to byte limits). Tenant `request_limits` and its `models` entries use `max_stream_response_bytes`. The lowest applicable limit applies to the SSE body, including framing and heartbeat bytes. Leave the fields blank to inherit the applicable limits.

A terminal event within the limit ends the response normally. If the upstream sends more bytes than allowed before the terminal event, the gateway caps the forwarded body and closes the stream as interrupted. The request details and exchange log record `stream_response_limit_exceeded`, the limit, and the observed byte count. This cutoff does not trip the upstream circuit breaker. JSON responses keep their existing handling. Upgrade all nodes before publishing the new fields.

## Observability

Model API responses include an `X-Request-ID`, including authentication and authorization errors. Search for that ID in the request completion log. The log records the authenticated client name, configured model, status, outcome, latency, and known token usage. It excludes credentials and message bodies.

Metrics and full message archiving are independently enabled under `[observability]`.

```toml
[observability]
metrics_listen = "127.0.0.1:9090"
archive_dir = "/var/lib/orbigate/observability"
archive_retention_days = 7
archive_max_bytes = 1073741824
```

Scrape `http://127.0.0.1:9090/metrics`. The listener is separate from the gateway listener. Configure it on an address reachable only by your monitoring system. Leaving `metrics_listen` unset disables the scrape listener.

The metrics include request outcomes and duration, active requests, upstream header latency, and time to the first complete SSE data event. SSE heartbeat frames are excluded. `orbigate_upstream_tokens_total` counts final reported input, cached input, and output. Cached input is part of input. Calculate cache hit rate from the `input_cache_hit` and `input` categories of `orbigate_cache_comparable_tokens_total`, which tracks requests reporting both values. For each category, calculate coverage as the `reported` share of `orbigate_usage_records_total`. Partial and missing records are counted separately.

The separate `orbigate_sse_first_output_seconds` histogram measures from gateway request entry to the first complete SSE event carrying model output, using the same event recognition as the stream limits. Text, reasoning, refusal, and tool output qualify. Heartbeats, initialization, and tool placeholders containing only an index leave this metric unset. The request log and exchange manifest record `sse_first_output_seconds`. The console shows the individual measurement in request details and the last 24 hours' P95 in **Overview**. The P95 uses recorded samples, including streams that delivered output and later failed. [DeepSeek Responses streaming](https://api-docs.deepseek.com/api/create-response/) · [OpenAI Responses streaming events](https://developers.openai.com/api/reference/resources/responses/streaming-events) · [Claude Messages streaming](https://platform.claude.com/docs/en/build-with-claude/streaming)

`orbigate_upstream_attempts_total` counts dispatches by endpoint, model, and configured upstream name. The completion log and exchange manifest include the selected upstream name.

### Full HTTP exchange archive

Set `archive_dir` to enable full capture for authenticated model API calls. For each call, look in `<archive_dir>/orbigate-http/<request-id>/` for `exchange.json` and up to four `.body` files covering the client request, upstream request, upstream response, and client response. The manifest includes HTTP metadata, byte counts, usage, and completeness for each leg. The body files preserve the bytes observed by the HTTP application, including SSE delimiters. Authentication headers, cookies, and recognized credential query parameters are redacted. Unauthenticated requests appear in the request completion log.

Choose **Metadata only** under **Clients → Edit client → HTTP archive mode** or **Tenants and quotas → HTTP archive mode**, then publish the draft. In TOML, set `archive_metadata_only = true` in the relevant `[[access.clients]]` or `[access.tenants.<name>]` entry. The mode applies if either entry selects it. The gateway decides at authentication and skips capture of all four HTTP legs. Request metadata, usage, and billing remain available, and the request log reports `archive_state: metadata_only_policy`. In-flight exchanges use the policy they started with. Existing archives follow their configured retention. In a cluster, upgrade all serving nodes before publishing this setting and check that they have applied the revision before sending traffic that requires it.

When fallback makes another attempt, the manifest adds `upstream_attempts` in dispatch order, and the additional body files are numbered, such as `upstream_request_2.body` and `upstream_response_2.body`. The client response has one body file. The completion log includes the attempt count, and metrics count each dispatch by upstream instance.

In **Requests and archives**, the HTTP archive lists the client request, each upstream request and response in attempt order, and the client response. The upstream rows identify the instance used for each attempt. Open a row to inspect the captured headers and preview or download its body.

Use a private archive directory per gateway process. Completed and abandoned archives age out based on their directory modification time. Cleanup runs at startup and periodically. The default retention is seven days and the default archive byte limit is 1 GiB. When the write queue or disk budget is exhausted, requests continue and archive failures are reported in logs and `orbigate_archive_exchanges_total`. A manifest is published after the write queue processes its body data. An incomplete exchange is marked partial or failed if the manifest can be written.

## PostgreSQL and the management API

Set `ORBIGATE_DATABASE_URL` to the PostgreSQL connection URL and `ORBIGATE_ADMIN_API_KEY` to a separate management key. Enable the management listener in the startup file. The PostgreSQL role needs permission to apply migrations and read and insert records. Enabling retention also requires permission to update exchange manifests and delete expired records. Use certificate verification for remote connections, such as `sslmode=verify-full` in the connection URL.

```toml
[management]
listen = "127.0.0.1:9091"
database_url_env = "ORBIGATE_DATABASE_URL"
api_key_env = "ORBIGATE_ADMIN_API_KEY"
# require_current_revision = true
# log_retention_days = 30
# body_retention_days = 7
```

On first startup, OrbiGate saves the routing, client access, traffic limits, and resilience configuration as revision 1. Later startups load the latest PostgreSQL revision. Listener addresses, logging, observability settings, and credentials stay in the startup environment or TOML. Omitting `[management]` keeps TOML-backed configuration.

Enable **System and nodes → Edit node settings → Require the published revision**, then restart the node. The equivalent startup flag is `management.require_current_revision`. The default is disabled. When enabled, each authenticated request checks the published revision in PostgreSQL before admission. A mismatch returns `503` with `configuration_stale` on OpenAI-compatible routes. A failed check returns `503` with `configuration_unavailable` within a two-second check deadline. Both reasons appear in request logs. This applies to model discovery, generation, and native Token counting. `/readyz` uses the same check. Enable the setting on each serving node for cluster-wide enforcement. Requests that passed the check keep their admitted revision for the remainder of the exchange.

Authenticate management requests with `Authorization: Bearer <management-key>` on the management listener.

| Method | Path | Result |
|---|---|---|
| GET | `/v1/admin/config` | Active revision and configuration |
| POST | `/v1/admin/config/validate` | Validate the proposed configuration and expected revision without applying it |
| PUT | `/v1/admin/config` | Validate and apply a complete configuration using `expected_revision` and `config` fields |
| GET | `/v1/admin/config/revisions` | Latest 50 revisions with timestamps and source |
| GET | `/v1/admin/config/revisions/{revision}` | Historical configuration |
| GET | `/v1/admin/logs` | Request logs and reported token usage, newest first with cursor pagination |
| GET | `/v1/admin/logs/{request_id}` | One request log by request ID |
| GET | `/v1/admin/logs/{request_id}/exchange` | Archived exchange manifest when capture was enabled |
| GET | `/v1/admin/logs/{request_id}/bodies/{leg}` | Raw bytes for a leg named in the manifest, with the `.body` suffix removed |

To update settings, retrieve the active revision, edit its `config` object, and send it back as a PUT with that revision as `expected_revision`. A stale update receives `409`. A successful update applies to new requests on the publishing node immediately. Other nodes using the same database poll for newer revisions and install them after local validation. In-flight requests keep their prior routing snapshot. Each node retains its live traffic counters and rebuilds its upstream health counters. See the [two-node deployment guide](high-availability.md) for readiness and upgrade procedures.

### Operations console

Open `http://127.0.0.1:9091/admin/` on the default management listener and enter the management key. The page keeps the key in memory for the current session. The API and report bodies require the key.

Use the language menu in the upper-right corner to switch between Simplified Chinese and English before or after signing in. The browser remembers your choice. Switching keeps the current page and draft. To add a language, add a catalog under `src/admin_ui/locales/`, register it in `src/admin_ui/i18n.js`, and expose its static asset in `src/admin_ui.rs`. Reuse message keys and keep named placeholders consistent across catalogs. Run `node --test tests/admin_ui_i18n.mjs` with Node.js 22.12 or later to check the catalogs and localized lists.

- **Configuration and revisions** — Edit upstreams, routing, client access, tenant quotas, and per-model prices through forms. Test an upstream before publishing. Review the draft diff, validate, and publish it. To restore a revision, load it into the draft, validate, and publish it as a new revision.
- **Overview** — Review the last 24 hours of recorded failures by outcome, including quota rejections, rate limits, and upstream failures. Select an outcome to open the same time window in **Requests and archives**. The authenticated `GET /v1/admin/overview` endpoint returns `failures_by_outcome`, `from_ms`, and `to_ms`. Counts use the PostgreSQL log record time and cover all nodes writing to that database.
- **Request investigation** — Filter the request list or enter an `x-request-id`. Review classified Token usage, upstream attempts, and each archived HTTP leg. Preview the first 64 KiB or download the original archived bytes.
- **Usage and cost** — Query Token categories, pricing coverage, costs by currency, and interrupted streams by tenant, client, model, and UTC calendar period.
- **System and nodes** — Review node heartbeats and revisions. Stage listener, logging, shutdown, synchronization, and retention settings for the current node, then restart it using the deployment procedure.

The startup TOML's credential references define which environment variables the management API may use. Additional pre-provisioned references can be listed in `management.client_key_envs` and `management.upstream_key_envs`. To create, generate, and rotate credentials in the console, provision a shared `ORBIGATE_CREDENTIAL_KEY` (generate with `openssl rand -hex 32`). PostgreSQL stores encrypted credentials and the revisions reference them by ID. Use the same encryption key on every node and keep it with your deployment secrets. A generated client key is shown only at creation. Publish the replacement reference before retiring the old credential. Historical revisions that reference a retired credential need a replacement before they can be published.

### Rotate a client key without interrupting callers

1. Create the replacement under **Clients → Credentials**, or pre-provision an environment key on all nodes.
2. Edit the client, select the replacement as its **Rotation key**, then validate and publish. Check that all nodes have applied the revision before switching callers. During this overlap both keys use the same client identity, permissions, traffic counters, and quota.
3. Click the old key's name under **Clients** to view its completed requests before switching. After callers switch, choose **Promote rotation key** and publish again. Each node rejects the old key as it applies the revision. In-flight requests continue. Retire the old managed credential or remove its environment value after all nodes have applied the new revision.

The optional rotation key may use `rotation_credential_id` or `rotation_api_key_env`. An environment reference must be in the bootstrap configuration or in `management.client_key_envs`. Both keys must be unique across all clients. Upgrade all nodes before publishing these fields.

In **Clients**, set an optional UTC expiry separately for the primary and rotation keys. In TOML or the management API, use `primary_key_expires_at` and `rotation_key_expires_at` as Unix timestamps in seconds. Publish the schedule to all nodes before the deadline and keep their clocks synchronized. At or after the deadline, requests using that key receive the normal authentication error (`401`). The gateway logs `client_credential_expired` with the client and credential reference. Already-admitted requests, including SSE, can finish.

Promoting a rotation key carries its own expiry into the primary slot. Expiry applies to the configuration revision and leaves the credential reference intact. Review expiry settings when restoring a revision, which can re-enable a previously expired key. To permanently retire a managed key, remove its reference and publish before retiring it from the credential inventory.

### Pause and resume traffic

Use **Pause traffic** under **Clients** or **Tenants and quotas**. The console shows the published state and any pending change. Validate and publish the draft to apply it. Upgrade all nodes before publishing this setting and confirm that each node has applied the revision.

A paused client or a member of a paused tenant receives HTTP `403` on model listing, generation, and input Token counting. The gateway records the client and the reason in request logs and rejects the request before upstream dispatch or quota reservation. A tenant pause takes precedence over client settings. **Resume traffic** restores the published permissions and limits once the new revision is active. Credentials, quotas, and recorded usage stay attached to the same client and tenant. In-flight requests, including SSE, continue on the revision that admitted them.

For configuration files or the management API, set `suspended = true` on an `[[access.clients]]` entry or an `[access.tenants.<name>]` table. Omit it or set it to false to enable traffic at that scope.

In **Tenants and quotas → Model traffic access**, pause or resume an individual public model for the selected tenant, then validate and publish the draft. The equivalent tenant field is `suspended_models = ["shared-model"]`, with unique configured model IDs. A paused model disappears from that tenant's model discovery. Generation and native Token counting return `403` with the request log outcome `tenant_model_suspended` before rate admission, quota reservation, or forwarding. Existing streams finish under their original revision. Access grants, usage, and quota balances also apply when traffic resumes. Upgrade all nodes before publishing this field and wait for the revision to be active everywhere before relying on the pause.

In **Clients**, open **Model traffic** on a client to configure pauses for its granted models. Save the draft, validate it, and publish it. The equivalent field is `suspended_models = ["shared-model"]` on the client's `[[access.clients]]` entry. Each entry must be unique and already granted to that client. The model is hidden from that client's discovery. Generation and native Token counting return `403` and log `client_model_suspended`. Other clients keep their access. A tenant pause continues to apply after clearing a client-level pause. Existing streams and historical usage are preserved. Upgrade all nodes before publishing this field.

Owners can pause a public model for every client under **Models and upstreams → Model routing**. Validate and publish the draft, then verify that the revision is applied on every node. The top-level `suspended_models` list accepts unique public model IDs configured on an upstream. New generation and native Token counting calls receive `403` and log `model_suspended`. Model discovery hides the model. When it is the configured recovery probe model, the affected circuit uses an eligible client request for recovery after cooldown. Requests already in flight continue under their original revision. Resuming restores the configured routes and leaves narrower client and tenant pauses in effect. Upgrade every gateway node before publishing this field.

### Filter and page request logs

Use `GET /v1/admin/logs?client=local-client&from_ms=1796774400000&to_ms=1796860800000&limit=25`. All parameters are optional. The time bounds are Unix milliseconds applied to PostgreSQL's record time. The lower bound is inclusive and the upper bound is exclusive. The `client`, `tenant`, and `model` filters match names exactly. Use `outcome=success` for successful requests or `outcome=failed` for all recorded failures. `limit` defaults to 50 and accepts 1 through 200.

In **Requests and archives**, filter by **Node**, **Configuration revision**, **Endpoint**, or **Attempted upstream**. The corresponding API parameters are `node_id`, `config_revision`, `endpoint` (for example `responses_input_tokens`), and `attempted_upstream`. The upstream filter matches any recorded attempt, including a failed primary when a backup ultimately served the request. Managed requests capture the handling node and its active revision at entry. Logs and archive manifests retain those values when a configuration changes during SSE. Earlier records without those fields remain accessible in searches that omit the corresponding filters.

Use **Upstream HTTP status** (`attempt_status`) and **Upstream attempt outcome** (`attempt_outcome`) to find individual attempts. For example, `attempted_upstream=primary&attempt_status=503&outcome=success` finds successful client requests that encountered a `503` on the primary. All upstream attempt filters must match the same attempt. The **Outcome** filter still applies to the overall client request. Attempts that never received HTTP headers can be found by an outcome such as `upstream_connect_error`.

Under **Outcome**, filter gateway rejections such as `model_access_denied`, `model_protocol_unavailable`, `invalid_json`, or `invalid_messages`. The overview links each reason to requests in the same reporting window. Logs and exchange manifests record the public model ID when the model is configured, including when a client lacks its grant. Existing records keep the outcome saved when they were written.

Open a request that reached a per-request limit to see the policy and its effective value at the decision. Logs and exchange manifests include `request_limit` for body size, upload time, configured output Token limits, JSON forwarding deadlines, SSE duration, and SSE first-output deadlines. `observed` records the complete body size, declared output Tokens across all choices, or elapsed time in milliseconds, when known. Early body size rejection and missing or invalid Token declarations record the limit with a null observation. A value above the range of a 64-bit unsigned integer is stored as a decimal string.

When routing skips a candidate before dispatch, the request log and exchange manifest record the instance and reason in `upstream_skips`. Reasons include pause, circuit unavailability, concurrency or request-rate saturation, an active upstream `Retry-After`, and unavailable shared admission state. A rate or cooldown skip includes the retry delay at the time of admission. The detail view shows these candidates alongside any upstream attempts, including when a backup serves the request successfully. Use **Skipped upstream** or `skipped_upstream` to match any skipped candidate by instance name.

The gateway builds the node and upstream search indexes in the background after startup while PostgreSQL continues to accept log writes. One node builds the indexes for each shared log table. Filters remain available during the build. If a build is interrupted, the next attempt removes the invalid index and rebuilds it.

Click a configured key under **Clients** or use the **Credential reference** filter in **Requests and archives**. The API accepts an exact `credential_ref` such as `env:ORBIGATE_GATEWAY_API_KEY` or `stored:<credential-id>`. Authenticated requests capture the non-secret reference and its role at admission in `client_credential_ref` and `client_credential_slot`. The reference stays the same if a rotation key becomes primary. Long-running requests appear when they finish. Older records and unsuccessful authentication have no credential attribution.

When the response includes `next_cursor`, pass it as the URL-encoded `cursor` parameter and keep the same filters and limit. The cursor uses the record timestamp and request ID, so newer arrivals do not shift the next page. Use the per-ID routes to read the log, exchange manifest, and individual bodies.

### Retention and persistence health

Request completion logs, including gateway rejections and classified usage, are written asynchronously to PostgreSQL. With `archive_dir` enabled, completed local archives are also uploaded, with bodies stored in chunks and each exchange committed as a single transaction.

Set positive `management.log_retention_days` and `management.body_retention_days` independently. Omit either setting to keep that data indefinitely. Retention runs at startup and removes expired data in batches. Expired bodies return `404` for new downloads and the manifest reports `bodies_expired_at`. When the log retention window also expires, the manifest can be removed. The existing `observability.archive_retention_days` setting controls the local files separately.

- `orbigate_persistence_queue_depth` counts records waiting for the database writer, labeled by queue (`log` or `exchange`).
- `orbigate_persistence_records_total{queue, outcome}` counts successful writes (`written`), write failures (`write_failed`), and records rejected when the queue is full (`queue_full`) or closed (`queue_closed`).

Forwarding continues during a database outage. Gateway warnings include the affected request ID. Once PostgreSQL is available, new writes resume. Failed writes require separate recovery, with exchange files available locally for the duration of the filesystem retention window.

## Tenant usage and quotas

Enable PostgreSQL management and assign one or more gateway clients to the same tenant. Clients keep their own keys, model permissions, and traffic limits. Unassigned clients continue to use their existing configuration.

All authenticated generation requests that reach an upstream attempt contribute to the usage ledger, including clients without a tenant. Unassigned clients use the global model price when configured. They appear as **Unassigned clients** when grouping the report by tenant. This accounting starts with requests handled by upgraded nodes. Earlier unassigned requests remain available in retained request logs.

```toml
[[access.clients]]
name = "service-a"
api_key_env = "ORBIGATE_GATEWAY_API_KEY"
models = ["deepseek-flash"]
tenant = "analytics"

[access.model_prices."deepseek-flash"]
currency = "CNY"
input_micros_per_million = 1000000
cached_input_micros_per_million = 500000
output_micros_per_million = 2000000

[[access.tenants.analytics.quotas]]
period = "day"
mode = "observe"
aggregation = "each"
models = ["deepseek-flash"]
tokens = 100000

[[access.tenants.analytics.quotas]]
period = "quarter"
mode = "observe"
aggregation = "total"
cost_micros = 50000000
currency = "CNY"
```

The prices above are illustrative. One currency unit equals one million micros. Prices are expressed in micros of the named currency per million tokens. Omitting the cached input price uses the regular input price. Prices apply to new requests under the active configuration revision. Cost rules sum the named currency, and enforced cost rules require compatible model pricing across their scope.

Open **Model pricing** and choose a tenant under **Pricing scope** to override the default price for a model. The override supplies the currency and rates for that tenant's requests. Removing it restores the default price if configured. In TOML, set `[access.tenants.analytics.model_prices."deepseek-flash"]` with the same fields as the default price. A required cost quota must match the effective currency before a revision can be published.

The quota reservation and completed request use the same effective price captured at admission. Publishing a new price applies it to subsequent requests. In-flight SSE settles at its original price, and historical usage remains recorded in the original currency. Upgrade all nodes before publishing tenant prices.

- **Period** — `day`, `week`, `month`, or `quarter`. All are UTC calendar windows. Weeks start on Monday.
- **Scope** — `clients` and `models` filter the tenant's traffic. Omit a list to include the full dimension.
- **Aggregation** — In the quota editor, choose one shared limit (`total`), separate limits per client (`per_client`), per model (`per_model`), or per client/model pair (`per_client_model`). Both scope filters still apply. For example, `aggregation = "per_client"` with `models = ["model-a", "model-b"]` gives each tenant client one budget shared by those two models. Existing `each` rules continue to split the dimensions with explicit lists. Upgrade all nodes before publishing the new aggregation modes.
- **Mode** — `observe` reports threshold hits while accepting traffic. `enforce` blocks when settled or reserved usage reaches a threshold. `reserve` also checks whether the new request's full budget fits before forwarding. Requests subject to enforcement receive `503` while PostgreSQL is unavailable.
- **Token category** — Choose total (`total`, the default), input (`input`), cached input (`cached_input`), or output (`output`) for each Token limit. The category applies to that rule's Token balance. Input includes cached input, and total adds input and output once. Use separate rules to set separate limits.

A threshold or reservation check returns `503` if PostgreSQL cannot complete the check within two seconds or the node's quota revision is stale. Once the node applies the published revision, it evaluates requests against that revision's quotas. For managed clients using per-node traffic limits, a generation request without local enforcement checks for a newer matching quota before dispatch. It receives `503` while the node is catching up to a published rule, including when the same publication assigns the client to a tenant. This lookup waits up to 100 ms. If it cannot read PostgreSQL, the request follows the already loaded policy. Known enforcement still requires PostgreSQL. Clients using shared traffic limits already check the revision during admission.

Use `GET /v1/admin/usage?tenant=analytics&period=month` to read totals by model and currency. Omit `tenant` for a gateway-wide report. You can add `client`, `model`, or `at_ms` to narrow the query or select a historical window. Use `GET /v1/admin/quotas?tenant=analytics&client=service-a&model=deepseek-flash` to view matching rules with settled and reserved requests, Tokens, and cost.

In **Usage and cost**, a blank tenant field shows all recorded usage, grouped by tenant by default. You can also group by model, client, or client and model. For example, add `group_by=client_model&sort_by=tokens` to the usage request. Supported grouping values are `tenant`, `model`, `client`, and `client_model`. The `tenant` grouping returns `tenant: null` for the unassigned row. Sorting accepts `name`, `requests`, `tokens`, and `cost`. Cost ranking compares rows within each recorded currency. The `cost_by_currency` summary uses the same filters and period as the breakdown. Historical rows use the tenant, client, model, and currency recorded in the ledger, including tenants removed from the active configuration.

Weekly, monthly, and quarterly reports include a UTC daily trend. Choose requests, reported Tokens, or the cost in one currency, and open **View daily values** for the dated breakdown. Add `daily=true` to the usage API request to include `daily_usage` with the same filters. Days with no recorded usage are zero-filled through the current UTC day. Today's figures include records settled so far.

Select **Download usage CSV** in **Usage breakdown** to export the displayed period and the applied filters, grouping, and sort order. The authenticated `GET /v1/admin/usage.csv` endpoint takes the same report parameters and exports the breakdown. Each row includes the UTC window with an exclusive end date, Token categories, usage coverage, and priced and unpriced request counts. The `cost` column holds the exact decimal amount in the row's currency and is empty when the row has no priced requests. Tenant, client, or model columns use the selected filter where that dimension is omitted from the grouping. In the tenant grouping, a blank tenant cell identifies unassigned usage.

Open **Quota overview** from the tenant's quota rules to see current balances. A shared rule appears once. Independent rows follow the tenant's current model grants and the rule's client and model filters. Paused clients keep their rows while their grants remain. Each row counts usage against the rule's original filters. The console shows a near-limit status when settled plus reserved usage reaches 80% in any dimension. The authenticated `GET /v1/admin/quotas/overview?tenant=analytics` endpoint reads the latest published rules and balances. It defaults to 25 rows per page and supports `limit` up to 100. Pass the returned `next_offset` as `offset` and the returned `revision` on subsequent pages. A publication between pages returns `409`. Refresh from the first page to see the new rules.

Select **View reservations** for a quota row to see which requests are using its budget. The detail shows the UTC admission day, state, and amounts reserved for requests, the selected Token category, or cost. A request can await dispatch, await settlement, or retain unverified usage after completion. Open the request ID when a log is available. The authenticated `GET /v1/admin/quotas/reservations` endpoint takes the same `tenant`, displayed `revision`, the zero-based quota row `bucket`, and `window_start`. For the next page pass `next_after` as `after`. Amounts in `cost_reserved` are exact decimal strings in the listed currency. A changed revision or UTC window returns `409`. Refresh the overview to get the current scope. The list reads live reservations, so entries may disappear as requests settle.

After reviewing the upstream's usage, the initial administrator can select **Release unverified budget** for a completed request and enter a reason. The release frees all remaining Token and cost reservations for that request across matching rules. The settled request count, confirmed usage, recorded cost, and coverage status remain in the ledger. The same transaction stores the reason and released amounts in the administrative audit log. The owner-only `POST /v1/admin/quotas/reservations/{request_id}/release` accepts `tenant` and `reason`. A repeat for the same request and tenant returns the original release record. A request awaiting dispatch or settlement is ineligible and returns `409`. Migration `0022` adds audit details for the release.

The gateway totals final provider-reported input and output tokens. Cached input is already part of input tokens. It reports missing categories, unpriced requests, and interrupted streams separately. Fee calculation uses configured prices and preserves fractional micros in PostgreSQL. Reserved requests settle on their UTC admission day. Other requests use their start day, or their database record date if no start time is available. Aggregate rows survive request log expiration and restarts.

In **Requests and archives**, open **Request cost** to see the amount the gateway booked for a tenant generation request. The log API returns `billing.day` (UTC), `billing.currency`, `billing.status`, and `billing.cost` as an exact decimal string in that currency. Unpriced requests carry a null amount. The HTTP exchange API includes the same settlement while the request log is retained. Older requests without a stored settlement and requests outside the tenant ledger have no `billing` field.

An interrupted stream can still settle usage after the gateway receives a final usage report. This includes a Chat Completions usage-only frame, a single-choice final frame with totals, and a Messages `message_delta` that reports output usage and a stop reason. Stream completion still requires the protocol's terminal event. Earlier provisional counts remain provisional if the stream fails without confirming them. [OpenAI Chat Completions](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create) · [DeepSeek Chat Completions](https://api-docs.deepseek.com/api/create-chat-completion/) · [Claude stop reasons](https://platform.claude.com/docs/en/build-with-claude/handling-stop-reasons)

For Messages responses, OrbiGate adds the reported cache-read and cache-creation counts to `input_tokens`. When an upstream omits either cache count, OrbiGate still records the reported input. An omitted cache-read count remains missing in coverage. If the price gives cache reads a different rate and the final usage omits the cache-read count, the request is recorded as unpriced. [Claude prompt caching](https://platform.claude.com/docs/en/build-with-claude/prompt-caching)

Messages cache writes appear separately as `usage.input_cache_write` in request logs and the exchange manifest, and as `input_cache_write_tokens` in tenant usage and CSV exports. Cache writes are part of total input. The report counts only confirmed usage and preserves the difference between a reported zero and an absent value. Migration `0020` adds the ledger columns. Coverage uses Messages generation requests recorded by gateway versions that collect cache writes. Request details may also show provisional cache writes on interrupted streams. Prometheus uses `category="input_cache_write"`. [Claude prompt caching](https://platform.claude.com/docs/en/build-with-claude/prompt-caching) · [DeepSeek Messages usage](https://api-docs.deepseek.com/guides/anthropic_api/#streaming-and-token-usage)

In **Model pricing**, optional `cache_write_input_micros_per_million` and `cache_write_1h_input_micros_per_million` set Messages write prices in the selected default or tenant scope. The general write price inherits the regular input price, and the 1-hour price inherits the general write price. The gateway uses the aggregate write count and the reported 1-hour portion to bill each tier. It records a request as unpriced if usage lacks the counts necessary to apply different rates. An explicit zero write count requires no duration breakdown. Upgrade all nodes before publishing these fields. [Claude prompt caching prices](https://platform.claude.com/docs/en/about-claude/pricing#prompt-caching)

### Reserve a quota budget before forwarding

In **Tenants and quotas**, choose **Requests** to set a count per UTC period, either alone or alongside Token and cost limits. The equivalent rule field is `requests`, for example `requests = 10000`. A generation request counts once if it reaches an upstream attempt, including a failed or interrupted generation. Model listing and dedicated Token counting are outside the quota. In **Reserve before forwarding** mode, PostgreSQL also holds one request slot while the call is in flight. The slot settles once the call is recorded and is released if the gateway never attempted forwarding. A rule that only limits request count needs no input or output Token budget.

Input, cached input, total Token, and cost reservations require an input Token budget, for example `reserve_input_tokens = 8192`. Use the largest billable input the upstream can accept for one request in the rule's scope. OrbiGate uses the highest applicable input budget and assumes all of it could be cached when reserving cached input. Output, total Token, and cost reservations also require the caller's protocol-specific output limit. An output-only rule needs only that limit. Chat Completions counts all requested choices. Where supported, request streamed usage so SSE can settle from the provider's final usage report.

PostgreSQL atomically checks and reserves the budget across nodes. Fee reservations use the highest input price applicable to the protocol, including cache read and Messages cache write prices, plus the output budget at the configured output price. Final usage settles each reported category independently. If delivery was possible and final usage is missing or incomplete for pricing, the corresponding budget remains reserved until the applicable period resets or an administrator releases it after review. If final input is known, any remaining cached input reservation is capped at that amount. Older reservations without a category breakdown count conservatively against each category while outstanding. A Token or cost reservation covers one upstream attempt. A request-only reservation covers the whole client request, including fallback. Requests that cannot fit receive `429`. `Retry-After` is one second when pending reservations account for the shortfall, or the rule's reset when settled capacity cannot fit the request.

When every recorded attempt failed to establish the upstream connection and the gateway observed no response headers, settling the request log releases its Token and cost reservation. The failed request still counts toward the request quota. A timeout, transport error after connecting, or upstream HTTP error with unknown usage keeps the unverified budget reserved. Existing records already settled by an earlier version keep their original accounting.

For a quota `429`, open the request details and look under **Blocking quota rules**. The log and exchange manifest record the rule positions, names, periods, limits, and retry intervals from the configuration revision that rejected the request. Rule numbers are one-based in the console and zero-based in the API. The client receives the highest applicable `Retry-After` value.

Migration `0019` adds the UTC window and the settled, reserved, and requested balances for each configured dimension at rejection. The database captures them from the same read that decides admission. The log and exchange manifest store the amounts as decimal strings in `quota_denial.rules[].balance`. `cost` uses the rule currency. A requested Token or cost budget is present when the rule checks a reservation. Older requests show the rule details saved at the time.

Migration `0021` records the rejecting dimensions in `balance.blocking_dimensions`. An entry identifies request count, Tokens, or cost and gives the specific cause. `settled_usage` means the settled balance alone leaves insufficient capacity for the request. `pending_reservations` means the request would fit without outstanding reservations. `request_budget_exceeds_limit` means the request asks for more than the dimension allows even in an unused window. The console shows the cause next to that dimension's balance and keeps the rule's existing retry interval.

Migration `0015` gives new reservations 30 seconds to confirm dispatch in PostgreSQL. If a node exits before confirmation, the reservation stops counting against all balances when the deadline passes. The gateway returns `503` if it cannot confirm before sending. Once confirmed, the reservation follows the normal settlement rules, including retention of unverified usage after a crash. Existing reservations and those made by older nodes keep their original retention behavior during a rolling upgrade.

The limit depends on the configured input bound and on upstream compliance with the declared output limit. If reported usage exceeds the reserved budget, the ledger records the full amount. Apply database migration `0011` and upgrade all nodes before publishing category-specific rules. Drain affected traffic before enabling reservation mode for a shared tenant. Concurrent requests under the existing `enforce` mode can exceed a threshold before their usage is recorded.

## Verify

```bash
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo test --locked --all-targets
```

With `ORBIGATE_TEST_DATABASE_URL` set to a PostgreSQL test database, run `cargo test --locked --bin orbigate postgres_ -- --ignored`. Each test creates and removes its own schema. GitHub Actions runs these tests against PostgreSQL 16.

To reproduce the browser checks, point `ORBIGATE_TEST_DATABASE_URL` at a fresh disposable PostgreSQL database and run:

```bash
npm ci --prefix scripts/console-browser
(cd scripts/console-browser && npx playwright install chromium)
cargo build --locked --bin orbigate
python3 -B scripts/verify_console.py
```

The browser checks language choice after reload, configuration draft editing, publication and historical restore, archive lookup, and creating and signing in with a read-only operator key through the deployed console assets.

## Health check

```bash
curl http://127.0.0.1:8080/healthz
```

Expected response:

```json
{"status":"ok","service":"orbigate"}
```

## Contribution guidelines

- Keep pull requests focused and reasonably small.
- Add or update tests for behavior changes.
- Avoid unrelated refactoring.
- Do not add dependencies without a clear need.
- Run formatting, compilation checks, and tests before opening a pull request.
