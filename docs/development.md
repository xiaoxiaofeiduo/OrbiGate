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
