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
