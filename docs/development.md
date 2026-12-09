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

Chat Completions requests for `shared-model` alternate between the two instances in configuration order. Responses requests for the same model go to `inference-b`. Each model and protocol has its own round-robin counter. Requests use the selected model ID as supplied. A model with no instance for the requested protocol returns `404`. By default, a failed attempt is returned to the caller and the next request advances the counter normally.

### Configure gateway clients

With an upstream configured, define at least one `[[access.clients]]` entry with a unique `name`, an `api_key_env` environment variable, and a `models` list. The sample entry reads `ORBIGATE_GATEWAY_API_KEY`. Set a separate key for each client and a separate credential for the upstream. Use `models = []` for a client with no model access.

Send the gateway client key as `Authorization: Bearer <key>`. Messages also accepts `x-api-key` when no Authorization header is present. Invalid or missing keys get `401`. Requests for a model outside the client's list get `403`, and `GET /v1/models` shows only models the client can access. `GET /healthz` stays public.

### Traffic limits and upstream resilience

Set optional `requests_per_second` and `max_concurrent_requests` on each `[[access.clients]]` entry. Limits apply to authorized generation requests and reset with the gateway process. Rate admission uses a one-second window. An excess request receives `429`, with `Retry-After: 1` for rate limiting. A generation request holds its concurrency slot until the response ends or the client disconnects, including for SSE.

```toml
[resilience]
max_attempts = 2
consecutive_failures = 3
cooldown_secs = 30
```

- `max_attempts` counts the initial upstream attempt. The default is one. With additional attempts enabled, a connection failure or upstream `502`, `503`, or `504` before streaming can select another eligible instance for the same model and protocol. The request uses each instance at most once. Validation errors, upstream `4xx`, ambiguous transport errors, and gateway timeouts return to the caller. Once SSE forwarding begins, any failure is reported on that stream.
- Set `consecutive_failures` to enable passive ejection per upstream instance and protocol. Transport failures, timeouts, upstream `5xx`, invalid responses, and incomplete SSE count as failures. A valid response or completed SSE stream resets the failure count. Client cancellation releases the attempt. After `cooldown_secs`, one request can probe the instance. A successful probe restores it. If no eligible instance remains before the first attempt, the gateway returns `503`.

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

When fallback makes another attempt, the manifest adds `upstream_attempts` in dispatch order, and the additional body files are numbered, such as `upstream_request_2.body` and `upstream_response_2.body`. The client response has one body file. The completion log includes the attempt count, and metrics count each dispatch by upstream instance.

Use a private archive directory per gateway process. Completed and abandoned archives age out based on their directory modification time. Cleanup runs at startup and periodically. The default retention is seven days and the default archive byte limit is 1 GiB. When the write queue or disk budget is exhausted, requests continue and archive failures are reported in logs and `orbigate_archive_exchanges_total`. A manifest is published after the write queue processes its body data. An incomplete exchange is marked partial or failed if the manifest can be written.

## PostgreSQL and the management API

Set `ORBIGATE_DATABASE_URL` to the PostgreSQL connection URL and `ORBIGATE_ADMIN_API_KEY` to a separate management key. Enable the management listener in the startup file. The PostgreSQL role needs permission to create the initial tables and to read and insert records. Use certificate verification for remote connections, such as `sslmode=verify-full` in the connection URL.

```toml
[management]
listen = "127.0.0.1:9091"
database_url_env = "ORBIGATE_DATABASE_URL"
api_key_env = "ORBIGATE_ADMIN_API_KEY"
```

On first startup, OrbiGate saves the routing, client access, traffic limits, and resilience configuration as revision 1. Later startups load the latest PostgreSQL revision. Listener addresses, logging, observability settings, and credentials stay in the startup environment or TOML. Omitting `[management]` keeps TOML-backed configuration.

Authenticate management requests with `Authorization: Bearer <management-key>` on the management listener.

| Method | Path | Result |
|---|---|---|
| GET | `/v1/admin/config` | Active revision and configuration |
| PUT | `/v1/admin/config` | Validate and apply a complete configuration using `expected_revision` and `config` fields |
| GET | `/v1/admin/config/revisions` | Latest 50 revisions with timestamps and source |
| GET | `/v1/admin/config/revisions/{revision}` | Historical configuration |
| GET | `/v1/admin/logs` | Latest 50 request logs and reported token usage |
| GET | `/v1/admin/logs/{request_id}` | One request log by request ID |
| GET | `/v1/admin/logs/{request_id}/exchange` | Archived exchange manifest when capture was enabled |
| GET | `/v1/admin/logs/{request_id}/bodies/{leg}` | Raw bytes for a leg named in the manifest, with the `.body` suffix removed |

To update settings, retrieve the active revision, edit its `config` object, and send it back as a PUT with that revision as `expected_revision`. A stale update receives `409`. A successful update applies to new requests immediately. In-flight requests keep their prior routing snapshot. The update rebuilds per-client limits and upstream health counters. Run one management-enabled gateway per configuration database.

The startup TOML's client and upstream credential references define which environment variables the management API may use. Add pre-provisioned references via `management.client_key_envs` and `management.upstream_key_envs` if they are needed after startup. PostgreSQL stores the references and configuration revisions. The gateway resolves their values from the environment when it validates a revision.

Request completion logs, including gateway rejections and classified usage, are written asynchronously to PostgreSQL. With `archive_dir` enabled, completed local archives are also uploaded, with bodies stored in chunks and each exchange committed as a single transaction. Database queue or write failures are logged while request forwarding continues. The local archive retention settings apply to the filesystem. Manage PostgreSQL retention separately.

## Verify

```bash
cargo fmt --all -- --check
cargo check --locked --all-targets
cargo test --locked --all-targets
```

With `ORBIGATE_TEST_DATABASE_URL` set to a PostgreSQL test database, run `cargo test --locked --bin orbigate postgres_ -- --ignored`. Each test creates and removes its own schema. GitHub Actions runs these tests against PostgreSQL 16.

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
