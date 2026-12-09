# Development

## Requirements

- A current stable Rust toolchain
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

Chat Completions requests for `shared-model` alternate between the two instances in configuration order. Responses requests for the same model go to `inference-b`. Each model and protocol has its own round-robin counter. Requests use the selected model ID as supplied. A model with no instance for the requested protocol returns `404`. A failed attempt is returned to the caller, and a subsequent request advances the counter normally.

### Configure gateway clients

With an upstream configured, define at least one `[[access.clients]]` entry with a unique `name`, an `api_key_env` environment variable, and a `models` list. The sample entry reads `ORBIGATE_GATEWAY_API_KEY`. Set a separate key for each client and a separate credential for the upstream. Use `models = []` for a client with no model access.

Send the gateway client key as `Authorization: Bearer <key>`. Messages also accepts `x-api-key` when no Authorization header is present. Invalid or missing keys get `401`. Requests for a model outside the client's list get `403`, and `GET /v1/models` shows only models the client can access. `GET /healthz` stays public.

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

### Stream responses

Set `stream: true` on any of the three generation routes. With `curl`, use `-N` to see SSE events as they arrive.

```bash
curl -N http://127.0.0.1:8080/v1/responses \
  -H "Authorization: Bearer ${ORBIGATE_GATEWAY_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-flash","input":"Hello","stream":true}'
```

`timeout_secs` caps the full upstream request for JSON responses. For SSE, it caps the wait for response headers and each upstream read. A timeout before streaming starts returns `504`. If the stream stalls or ends before its protocol's terminal event, the response body fails. Disconnecting the client releases the upstream response.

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

`orbigate_upstream_attempts_total` counts dispatches by endpoint, model, and configured upstream name. The completion log and exchange manifest include the selected upstream name.

### Full HTTP exchange archive

Set `archive_dir` to enable full capture for authenticated model API calls. For each call, look in `<archive_dir>/orbigate-http/<request-id>/` for `exchange.json` and up to four `.body` files covering the client request, upstream request, upstream response, and client response. The manifest includes HTTP metadata, byte counts, usage, and completeness for each leg. The body files preserve the bytes observed by the HTTP application, including SSE delimiters. Authentication headers, cookies, and recognized credential query parameters are redacted. Unauthenticated requests appear in the request completion log.

Use a private archive directory per gateway process. Completed and abandoned archives age out based on their directory modification time. Cleanup runs at startup and periodically. The default retention is seven days and the default archive byte limit is 1 GiB. When the write queue or disk budget is exhausted, requests continue and archive failures are reported in logs and `orbigate_archive_exchanges_total`. A manifest is published after the write queue processes its body data. An incomplete exchange is marked partial or failed if the manifest can be written.

## Verify

```bash
cargo fmt --all -- --check
cargo check --all-targets
cargo test --all-targets
```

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
