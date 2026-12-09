# Repository Guidelines

## Project Structure

OrbiGate is a Rust 2021 AI gateway with an Axum HTTP server. `src/main.rs` starts the server and configures tracing. `src/lib.rs` exposes the application router. Add HTTP routes and handlers under `src/api/`. Gateway integration tests live in `tests/`.

`assets/` contains the project logo. `docs/` contains the development and architecture guides. Load `config/example.toml` with `ORBIGATE_CONFIG` and override its listen address with `ORBIGATE_LISTEN`.

## Build, Test, and Development

Use the stable Rust toolchain and `rustfmt` specified in `rust-toolchain.toml`.

- `cargo build` compiles the debug binary.
- `cargo run` starts the server on `127.0.0.1:8080` by default. Run `curl http://127.0.0.1:8080/healthz` to check it.
- `cargo fmt --all -- --check` verifies formatting. Run `cargo fmt --all` to apply it.
- `cargo check --all-targets` checks compilation, including test targets.
- `cargo test --all-targets` runs the test suite.

GitHub Actions runs the formatting, compilation, and test checks on pushes and pull requests.

## Coding Style

Use four-space indentation and let `rustfmt` handle layout. Use `snake_case` for modules and functions and `UpperCamelCase` for types. Keep changes focused, reuse existing code, and add dependencies only when the change requires them. Validate external input at the boundary and report errors callers need to act on.

## Testing

Keep tests near the code they cover in `#[cfg(test)]` modules. For HTTP behavior, follow `health_endpoint_returns_ok` in `src/lib.rs`. It uses `#[tokio::test]` and Tower’s `oneshot` to exercise the Axum router in process. Name tests after the behavior and expected outcome. Add or update tests for behavior changes and cover the failing case when fixing a bug. There is no numeric coverage requirement in CI.

## Commits and Pull Requests

Use the short `type: description` style found in Git history, such as `feat: add initial health endpoint` or `docs: update OrbiGate project logo`. Keep pull requests small. Summarize the change, report which checks passed, and link the relevant issue when one exists.
