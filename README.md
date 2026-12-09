# OrbiGate

<div align="center">
  <img src="assets/orbigate-logo.png" alt="OrbiGate logo" width="180" />
  <h1>OrbiGate</h1>
  <p><strong>One Gateway. Many Models. Unified Control.</strong></p>
  <p>一个网关，连接多种模型，统一管理 AI 服务。</p>
</div>

[English](#english) | [简体中文](#简体中文)

---

## English

OrbiGate is an open-source, Rust-based AI Gateway and management platform. It aims to provide a unified entry point for model providers and self-hosted inference services, with routing, access control, traffic governance, and observability.

> OrbiGate is in early development. A single-node gateway and management API are available for evaluation.

### Goals

- Provide a consistent API for AI applications.
- Route requests across model providers and inference instances.
- Support API-key authentication and tenant-aware access control.
- Add resilience controls such as timeouts, retries, fallbacks, and circuit breaking.
- Expose operational metrics and structured traces.
- Keep the core small, modular, and maintainable.

### Capabilities

| Area | Capabilities | Status |
|---|---|---|
| Gateway API | Models, Chat Completions, Responses, Anthropic Messages, and SSE | Available |
| Providers | Configurable hosted and self-hosted endpoints that support the gateway protocols | Available |
| Routing | Model and protocol routing, round-robin instance selection | Available |
| Resilience | Timeouts, bounded fallback, passive upstream ejection | Available |
| Access | Client API keys, model permissions, and per-client rate and concurrency limits | Available |
| Tenant governance | Tenant usage, model pricing, and scoped token and cost quotas | Available with PostgreSQL |
| Observability | Request logs, Prometheus metrics, token usage, optional exchange archive | Available |
| Management | Versioned gateway configuration and request log API backed by PostgreSQL | Available |

### Initial technology direction

- Rust (stable toolchain)
- Tokio
- Axum / Hyper
- Serde
- PostgreSQL for persistent configuration, request logs, and usage data
- Prometheus and `tracing` for observability

Dependencies will be introduced when the corresponding feature is implemented. Avoid adding infrastructure before it is needed.

### Quick start

Use the Rust version pinned in `rust-toolchain.toml`.

```bash
cargo run
```

The service exposes:

- `GET /healthz` — process health check
- With an upstream configured, `GET /v1/models` lists the model. `POST /v1/chat/completions`, `POST /v1/responses`, and `POST /v1/messages` forward native JSON or SSE responses.

The default listen address is `127.0.0.1:8080`. Set `ORBIGATE_LISTEN` to override it, for example:

```bash
ORBIGATE_LISTEN=0.0.0.0:8080 cargo run
```

Set `ORBIGATE_CONFIG=config/example.toml` to load the sample startup configuration. To enable the model routes, set the gateway client key in `ORBIGATE_GATEWAY_API_KEY` and the DeepSeek key in `ORBIGATE_UPSTREAM_API_KEY`.

See the [single-node deployment guide](docs/deployment.md) for Docker Compose, PostgreSQL backup and restore, and the performance baseline.

See the [two-node deployment guide](docs/high-availability.md) for shared configuration, rolling updates, and SSE failover.

### Development

```bash
cargo fmt --check
cargo check
cargo test
```

See [Development](docs/development.md) and [Architecture](docs/architecture.md).

### Roadmap

1. Establish the HTTP server, health endpoint, and configuration loading.
2. Implement an OpenAI-compatible API and streaming response path.
3. Add provider adapters and model-instance routing.
4. Add authentication, tenant isolation, and traffic controls.
5. Add persistence, metrics, tracing, and management APIs.
6. Evaluate advanced routing, including consistent hashing for prefix-cache affinity.

### Contributing

Issues and pull requests are welcome. Please keep changes focused, include tests for behavior changes, and run formatting, checks, and tests before opening a pull request.

### License

OrbiGate is licensed under the [Apache License, Version 2.0](LICENSE). You may use, modify, and distribute this project in accordance with its terms.

---

## 简体中文

OrbiGate（环枢）是一个基于 Rust 构建的开源 AI 网关与管理平台，目标是为托管模型供应商和自部署推理服务提供统一接入入口，并逐步提供模型路由、访问控制、流量治理和可观测能力。

> OrbiGate 处于早期开发阶段，单节点网关和管理 API 已可试用。

### 项目目标

- 为 AI 应用提供统一的模型访问 API。
- 在不同模型供应商和推理实例之间进行请求路由。
- 支持 API Key 认证及租户级访问控制。
- 提供超时、重试、故障转移和熔断等可靠性能力。
- 暴露运行指标和结构化追踪信息。
- 保持核心实现简洁、模块化、易维护。

### 功能与进度

| 领域 | 能力 | 状态 |
|---|---|---|
| 网关 API | 模型列表、Chat Completions、Responses、Anthropic Messages 和 SSE 流式响应 | 已支持 |
| Provider | 可配置支持对应协议的云端与自部署推理服务 | 已支持 |
| 路由 | 按模型和协议选择实例、轮询负载均衡 | 已支持 |
| 可靠性 | 超时、受控回退、上游故障摘除 | 已支持 |
| 访问控制 | 客户端 API Key、模型权限、按客户端限流和并发限制 | 已支持 |
| 租户治理 | 租户用量、模型定价和分范围的 token 与费用配额 | PostgreSQL 模式已支持 |
| 可观测性 | 请求日志、Prometheus 指标、分类 token 用量、可选报文归档 | 已支持 |
| 管理能力 | PostgreSQL 配置版本管理和请求日志查询 | 已支持 |

### 初始技术方向

- Rust Stable
- Tokio
- Axum / Hyper
- Serde
- PostgreSQL 持久化配置、请求日志和用量数据
- Prometheus 与 `tracing` 提供可观测性

按功能实际需要逐步引入依赖，避免提前增加不必要的基础设施。

### 快速开始

使用 `rust-toolchain.toml` 锁定的 Rust 版本。

```bash
cargo run
```

服务提供以下接口：

- `GET /healthz`：进程健康检查
- 配置上游后，`GET /v1/models` 查询模型，`POST /v1/chat/completions`、`POST /v1/responses` 和 `POST /v1/messages` 按各自协议转发 JSON 或 SSE 响应。

默认监听地址为 `127.0.0.1:8080`，可通过 `ORBIGATE_LISTEN` 环境变量覆盖。
设置 `ORBIGATE_CONFIG=config/example.toml` 可加载启动配置示例。启用模型接口时，分别通过 `ORBIGATE_GATEWAY_API_KEY` 和 `ORBIGATE_UPSTREAM_API_KEY` 提供客户端密钥和 DeepSeek 密钥。

[单节点部署指南](docs/deployment.md)涵盖 Docker Compose、PostgreSQL 备份恢复和性能基线。

[双节点运维指南](docs/high-availability.md)涵盖配置同步、滚动升级和 SSE 故障切换。

### 开发检查

```bash
cargo fmt --check
cargo check
cargo test
```

详见 [开发指南](docs/development.md) 和 [架构说明](docs/architecture.md)。

### 开发路线

1. 建立 HTTP 服务、健康检查和配置加载。
2. 实现 OpenAI 兼容 API 及流式响应。
3. 增加 Provider 适配与模型实例路由。
4. 增加认证、租户隔离和流量治理。
5. 增加持久化、指标、Tracing 和管理 API。
6. 评估一致性哈希等高级路由能力，用于 Prefix Cache 亲和性。

### 贡献

欢迎提交 Issue 和 Pull Request。请保持改动聚焦，为行为变更补充测试，并在提交 PR 前运行格式检查、编译检查和测试。

### 许可证

OrbiGate 采用 [Apache License 2.0](LICENSE) 开源许可证。你可以按照许可证条款使用、修改和分发本项目。
