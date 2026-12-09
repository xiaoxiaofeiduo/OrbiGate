# Architecture

## Current scaffold

The executable is a single Rust application. The Axum server exposes `GET /healthz`. With an upstream configured, it also lists the configured model and forwards native Chat Completions, Responses, and Anthropic Messages requests through a shared HTTP client. Streaming responses are read as clients consume them, and dropping the downstream response cancels the upstream body.

The server authenticates model routes using named clients and checks each client's model grants before publishing the model list or forwarding a request. The HTTP client uses the separately configured upstream credential.

The routing table groups configured instances by model and protocol. Each group selects an instance in round-robin order. The selected instance owns its connection settings, timeout, and upstream credential.

Optional traffic limits apply per client. Passive health is shared by routes that use the same upstream instance and protocol. A bounded fallback can select another instance from the same route before SSE forwarding, and each attempt remains visible in the exchange archive.

Model routes share a request ID across logs, metrics collection, and the optional HTTP exchange archive. The SSE relay observes terminal events and provider usage while forwarding the original bytes. Prometheus scraping and archive storage are independently configured.

The optional management listener stores append-only configuration revisions in PostgreSQL and swaps the active router after a successful commit. Database log and exchange writers consume separate queues. Exchange bodies are stored separately from request metadata and can be read by request ID and capture leg.

## Intended logical boundaries

- **API:** HTTP routes, request/response types, and streaming protocol boundaries.
- **Domain:** Provider, model, instance, route, tenant, and usage concepts.
- **Provider adapters:** Translate the gateway's internal request model to upstream provider protocols.
- **Routing:** Select a provider/model instance based on policy and health.
- **Authentication:** Validate API keys and establish tenant context.
- **Traffic controls:** Rate limits, quotas, timeouts, retries, and fallback.
- **Storage:** Persist configuration and usage data.
- **Observability:** Metrics, tracing, and structured operational events.

## Deployment shape

Start with a modular monolith: Data Plane and Control Plane are logical boundaries, not separate deployable services in the first release. Split them only when independent scaling, security boundaries, or operational requirements justify the added complexity.

## Request flow (target)

```text
Client
  -> HTTP API
  -> Authentication / tenant context
  -> Request validation and traffic controls
  -> Model and route resolution
  -> Provider adapter
  -> Upstream model service
  -> Response / SSE stream
  -> Usage record and telemetry
```

## Design constraints

- Keep provider-specific protocol code out of routing policy.
- Keep request-path work bounded and avoid unnecessary allocations.
- Preserve streaming semantics and cancellation.
- Do not introduce Redis, a message broker, or microservices until a concrete requirement needs them.
- Treat all listed future capabilities as unimplemented until covered by code and tests.
