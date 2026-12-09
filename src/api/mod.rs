use std::{sync::Arc, time::Duration};

use axum::{
    extract::{rejection::JsonRejection, DefaultBodyLimit, Request, State},
    http::{
        header::{AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER, WWW_AUTHENTICATE},
        HeaderMap, StatusCode,
    },
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Extension, Json, Router,
};
use serde_json::{json, Value};

use crate::{
    observe::{self, Observation},
    sse,
    traffic::{self, Permits, TrafficDenied, UpstreamAdmission, TRAFFIC_STATE_UNAVAILABLE},
    upstream::{service_unavailable, Endpoint, Protocol, UpstreamError, UpstreamResponse},
    AccessControl, ClientAccess, ClientSuspension, QuotaReservation, UpstreamPool,
};

const QUOTA_TIMEOUT: Duration = Duration::from_secs(2);

pub fn router() -> Router {
    Router::new().route("/healthz", get(health))
}

pub(crate) fn upstream_routes(pool: UpstreamPool) -> Router {
    Router::new()
        .route("/v1/models", get(models))
        .route(Endpoint::ChatCompletions.route(), post(chat_completions))
        .route(Endpoint::Responses.route(), post(responses))
        .route(Endpoint::Messages.route(), post(messages))
        .route(
            Endpoint::ResponsesInputTokens.route(),
            post(responses_input_tokens),
        )
        .route(
            Endpoint::MessagesCountTokens.route(),
            post(messages_count_tokens),
        )
        .with_state(pool)
}

pub(crate) fn protected_upstream_routes(pool: UpstreamPool, access: AccessControl) -> Router {
    let access = access.with_upstream_routes(&pool);
    upstream_routes(pool).route_layer(middleware::from_fn_with_state(
        Arc::new(access),
        authenticate,
    ))
}

async fn authenticate(
    State(access): State<Arc<AccessControl>>,
    mut request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    let protocol =
        if path == Endpoint::Messages.route() || path == Endpoint::MessagesCountTokens.route() {
            Protocol::Messages
        } else {
            Protocol::ChatCompletions
        };
    let key = match request.headers().get(AUTHORIZATION) {
        Some(header) => header
            .to_str()
            .ok()
            .and_then(|value| value.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, key)| key.as_bytes()),
        None if protocol == Protocol::Messages => {
            request.headers().get("x-api-key").map(|key| key.as_bytes())
        }
        None => None,
    };

    let Some((client, slot)) = key.and_then(|key| access.match_credential(key)) else {
        return invalid_gateway_key(protocol);
    };
    let observation = request.extensions().get::<Observation>().cloned();
    if client.credential_expired(slot) {
        if let Some(observation) = observation.as_ref() {
            observe::expired_credential(observation, &client, slot);
        }
        return invalid_gateway_key(protocol);
    }
    tracing::debug!(client = %client.name(), "Gateway client authenticated");
    if let Some(observation) = observation.as_ref() {
        request = observe::authenticated(observation, request, &client, slot);
    }
    if let Some(suspension) = client.suspension() {
        let (code, message) = match suspension {
            ClientSuspension::Client => (
                "client_suspended",
                "This gateway client's traffic is paused",
            ),
            ClientSuspension::Tenant => (
                "tenant_suspended",
                "This tenant's gateway traffic is paused",
            ),
        };
        if let Some(observation) = observation {
            observation.outcome(code);
        }
        return api_error(protocol, StatusCode::FORBIDDEN, code, message);
    }
    if let Some(limit) = client.max_request_body_bytes {
        DefaultBodyLimit::max(limit.get()).apply(&mut request);
    }
    request.extensions_mut().insert(client);
    next.run(request).await
}

fn invalid_gateway_key(protocol: Protocol) -> Response {
    let response = api_error(
        protocol,
        StatusCode::UNAUTHORIZED,
        "invalid_api_key",
        "A valid gateway API key is required",
    );
    ([(WWW_AUTHENTICATE, "Bearer")], response).into_response()
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "orbigate" }))
}

async fn models(
    State(pool): State<UpstreamPool>,
    client: Option<Extension<Arc<ClientAccess>>>,
) -> Json<Value> {
    let data: Vec<_> = pool
        .models()
        .filter(|model| {
            client.as_ref().is_none_or(|Extension(client)| {
                client.allows(model)
                    && client
                        .restricted_routes(model)
                        .or_else(|| pool.routes_for(model))
                        .is_some_and(|routes| {
                            Protocol::ALL.iter().any(|protocol| {
                                !routes[Endpoint::generation(*protocol) as usize].is_empty()
                                    && client.allows_protocol(model, *protocol)
                            })
                        })
            })
        })
        .map(|model| {
            json!({
                "id": model,
                "object": "model",
                "created": 0,
                "owned_by": "orbigate"
            })
        })
        .collect();
    Json(json!({"object": "list", "data": data}))
}

async fn chat_completions(
    State(pool): State<UpstreamPool>,
    client: Option<Extension<Arc<ClientAccess>>>,
    observation: Option<Extension<Observation>>,
    request: Result<Json<Value>, JsonRejection>,
) -> Response {
    forward(
        pool,
        Endpoint::ChatCompletions,
        None,
        client,
        observation,
        request,
    )
    .await
}

async fn responses(
    State(pool): State<UpstreamPool>,
    client: Option<Extension<Arc<ClientAccess>>>,
    observation: Option<Extension<Observation>>,
    request: Result<Json<Value>, JsonRejection>,
) -> Response {
    forward(
        pool,
        Endpoint::Responses,
        None,
        client,
        observation,
        request,
    )
    .await
}

async fn messages(
    State(pool): State<UpstreamPool>,
    client: Option<Extension<Arc<ClientAccess>>>,
    observation: Option<Extension<Observation>>,
    headers: HeaderMap,
    request: Result<Json<Value>, JsonRejection>,
) -> Response {
    forward(
        pool,
        Endpoint::Messages,
        Some(&headers),
        client,
        observation,
        request,
    )
    .await
}

async fn responses_input_tokens(
    State(pool): State<UpstreamPool>,
    client: Option<Extension<Arc<ClientAccess>>>,
    observation: Option<Extension<Observation>>,
    request: Result<Json<Value>, JsonRejection>,
) -> Response {
    forward(
        pool,
        Endpoint::ResponsesInputTokens,
        None,
        client,
        observation,
        request,
    )
    .await
}

async fn messages_count_tokens(
    State(pool): State<UpstreamPool>,
    client: Option<Extension<Arc<ClientAccess>>>,
    observation: Option<Extension<Observation>>,
    headers: HeaderMap,
    request: Result<Json<Value>, JsonRejection>,
) -> Response {
    forward(
        pool,
        Endpoint::MessagesCountTokens,
        Some(&headers),
        client,
        observation,
        request,
    )
    .await
}

async fn forward(
    pool: UpstreamPool,
    endpoint: Endpoint,
    headers: Option<&HeaderMap>,
    client: Option<Extension<Arc<ClientAccess>>>,
    observation: Option<Extension<Observation>>,
    request: Result<Json<Value>, JsonRejection>,
) -> Response {
    let protocol = endpoint.protocol();
    let counts_tokens = endpoint.counts_tokens();
    let observation = observation.map(|Extension(observation)| observation);
    let Json(request) = match request {
        Ok(payload) => payload,
        Err(error)
            if error.status() == StatusCode::PAYLOAD_TOO_LARGE
                && client
                    .as_ref()
                    .is_some_and(|Extension(client)| client.max_request_body_bytes.is_some()) =>
        {
            if let Some(observation) = &observation {
                observation.outcome("request_body_limit_exceeded");
            }
            return api_error(
                protocol,
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_body_limit_exceeded",
                "The request body exceeds this gateway client's size limit",
            );
        }
        Err(error) => {
            return api_error(protocol, error.status(), "invalid_json", &error.body_text())
        }
    };

    let Some(model) = request
        .get("model")
        .and_then(Value::as_str)
        .filter(|model| !model.trim().is_empty())
    else {
        return api_error(
            protocol,
            StatusCode::BAD_REQUEST,
            "invalid_model",
            "model must be a nonempty string",
        );
    };
    if !counts_tokens {
        if let (Some(observation), Some(stream)) =
            (&observation, request.get("stream").and_then(Value::as_bool))
        {
            observation.stream_requested(stream);
        }
    }
    if client
        .as_ref()
        .is_some_and(|Extension(client)| !client.allows(model))
    {
        return api_error(
            protocol,
            StatusCode::FORBIDDEN,
            "model_access_denied",
            "This gateway API key cannot access the requested model",
        );
    }
    let Some(routes) = pool.routes_for(model) else {
        return api_error(
            protocol,
            StatusCode::NOT_FOUND,
            "model_not_found",
            "The requested model is unavailable",
        );
    };
    if let Some(observation) = &observation {
        observation.requested_model(model);
    }
    if client
        .as_ref()
        .is_some_and(|Extension(client)| !client.allows_protocol(model, protocol))
    {
        if let Some(observation) = &observation {
            observation.outcome("model_protocol_denied");
        }
        return api_error(
            protocol,
            StatusCode::FORBIDDEN,
            "model_protocol_denied",
            "This gateway API key cannot use the requested protocol for this model",
        );
    }
    if protocol != Protocol::Responses
        && !request
            .get("messages")
            .and_then(Value::as_array)
            .is_some_and(|messages| !messages.is_empty())
    {
        return api_error(
            protocol,
            StatusCode::BAD_REQUEST,
            "invalid_messages",
            "messages must be a nonempty array",
        );
    }
    let stream = match request.get("stream").filter(|_| !counts_tokens) {
        None | Some(Value::Null) => false,
        Some(Value::Bool(stream)) => *stream,
        _ => {
            return api_error(
                protocol,
                StatusCode::BAD_REQUEST,
                "invalid_stream",
                "stream must be a boolean",
            )
        }
    };

    let global = &routes[endpoint as usize];
    let route = client
        .as_ref()
        .and_then(|Extension(client)| client.restricted_routes(model))
        .map_or(global, |routes| &routes[endpoint as usize]);
    if route.is_empty() {
        if !global.is_empty() {
            if let Some(observation) = &observation {
                observation.outcome("upstream_policy_denied");
            }
            return api_error(
                protocol,
                StatusCode::FORBIDDEN,
                "upstream_policy_denied",
                "This gateway client's upstream policy does not allow the requested model endpoint",
            );
        }
        if counts_tokens {
            if let Some(observation) = &observation {
                observation.outcome("token_count_unavailable");
            }
            return api_error(
                protocol,
                StatusCode::NOT_FOUND,
                "token_count_unavailable",
                "No upstream for this model has this token counting endpoint enabled",
            );
        }
        return api_error(
            protocol,
            StatusCode::NOT_FOUND,
            "model_protocol_unavailable",
            "No upstream for this model supports the requested protocol",
        );
    }
    if let Some(observation) = &observation {
        observation.stream_requested(stream);
    }
    let access = client.as_ref().map(|Extension(client)| client);
    let tenant = access
        .filter(|_| !counts_tokens)
        .and_then(|access| access.tenant().map(|tenant| (access, tenant)));
    let quota_enforced =
        tenant.is_some_and(|(access, tenant)| tenant.enforces(access.name(), model));
    let reserve_input =
        tenant.and_then(|(access, tenant)| tenant.reservation_input(access.name(), model));
    let reserve_output =
        tenant.is_some_and(|(access, tenant)| tenant.reserves_output(access.name(), model));
    let reserve_tokens = reserve_input.is_some() || reserve_output;
    let reserve = reserve_tokens
        || tenant.is_some_and(|(access, tenant)| tenant.reserves_requests(access.name(), model));
    let output_limit = access
        .filter(|_| !counts_tokens)
        .and_then(|access| access.output_limit(model));
    let output = if output_limit.is_some() || reserve_output {
        match declared_output_tokens(protocol, &request) {
            Ok(tokens) if output_limit.is_none_or(|limit| tokens <= u128::from(limit.get())) => {
                Some(tokens)
            }
            result => {
                let (code, message) = result.err().unwrap_or((
                    "output_token_limit_exceeded",
                    "The requested output token limit exceeds this gateway client's allowance",
                ));
                if let Some(observation) = &observation {
                    observation.outcome(code);
                }
                return api_error(protocol, StatusCode::BAD_REQUEST, code, message);
            }
        }
    } else {
        None
    };
    if let Some(access) = access.filter(|_| !counts_tokens && !quota_enforced) {
        if access.quota_needs_newer_policy(model).await {
            return quota_unavailable(protocol, observation.as_ref());
        }
    }
    let admission = match &client {
        Some(Extension(client)) => client.admit(model).await.map(Some),
        None => Ok(None),
    };
    let mut permit = match admission {
        Ok(permit) => permit,
        Err(denied) => {
            let (outcome, code, message) = match denied {
                TrafficDenied::Rate => (
                    "rate_limited",
                    "rate_limit_exceeded",
                    "This gateway client has reached its request rate limit",
                ),
                TrafficDenied::Concurrency => (
                    "concurrency_limited",
                    "concurrency_limit_exceeded",
                    "This gateway client has reached its concurrent request limit",
                ),
                TrafficDenied::ModelRate => (
                    "model_rate_limited",
                    "model_rate_limit_exceeded",
                    "This gateway client has reached its request rate limit for this model",
                ),
                TrafficDenied::ModelConcurrency => (
                    "model_concurrency_limited",
                    "model_concurrency_limit_exceeded",
                    "This gateway client has reached its concurrent request limit for this model",
                ),
                TrafficDenied::TenantRate => (
                    "tenant_rate_limited",
                    "tenant_rate_limit_exceeded",
                    "This tenant has reached its shared request rate limit",
                ),
                TrafficDenied::TenantConcurrency => (
                    "tenant_concurrency_limited",
                    "tenant_concurrency_limit_exceeded",
                    "This tenant has reached its shared concurrent request limit",
                ),
                TrafficDenied::TenantModelRate => (
                    "tenant_model_rate_limited",
                    "tenant_model_rate_limit_exceeded",
                    "This tenant has reached its shared request rate limit for this model",
                ),
                TrafficDenied::TenantModelConcurrency => (
                    "tenant_model_concurrency_limited",
                    "tenant_model_concurrency_limit_exceeded",
                    "This tenant has reached its shared concurrent request limit for this model",
                ),
                TrafficDenied::Unavailable | TrafficDenied::UpstreamCooldown(_) => {
                    return traffic_unavailable(protocol, observation.as_ref());
                }
            };
            if let Some(observation) = &observation {
                observation.outcome(outcome);
            }
            let response = api_error(protocol, StatusCode::TOO_MANY_REQUESTS, code, message);
            return if matches!(
                denied,
                TrafficDenied::Rate
                    | TrafficDenied::ModelRate
                    | TrafficDenied::TenantRate
                    | TrafficDenied::TenantModelRate
            ) {
                ([(RETRY_AFTER, "1")], response).into_response()
            } else {
                response
            };
        }
    };
    let mut pending_dispatch = None;
    let price = tenant.and_then(|(_, tenant)| tenant.prices.get(model));
    if let Some(observation) = &observation {
        observation.model_price(price);
    }
    if let Some((client, tenant)) = tenant.filter(|_| quota_enforced) {
        let quota = tokio::time::timeout(QUOTA_TIMEOUT, async {
            if reserve {
                let observation = observation.as_ref().ok_or(())?;
                let id = observation.attempting_quota_reservation();
                pending_dispatch = Some((id, tenant));
                let reservation = QuotaReservation {
                    id,
                    revision: client.revision(),
                    tenant: &tenant.name,
                    client: client.name(),
                    model,
                    rules: &tenant.rules,
                    input: reserve_input,
                    output: if reserve_output {
                        output.unwrap_or(0)
                    } else {
                        0
                    },
                    price,
                };
                tenant.usage.reserve(reservation).await
            } else {
                tenant
                    .retry_after(client.name(), model, client.revision())
                    .await
            }
        })
        .await
        .unwrap_or(Err(()));
        match quota {
            Ok(Some(seconds)) => {
                if let Some(observation) = &observation {
                    observation.outcome("quota_limited");
                }
                return (
                    [(RETRY_AFTER, seconds.to_string())],
                    api_error(
                        protocol,
                        StatusCode::TOO_MANY_REQUESTS,
                        "quota_exceeded",
                        "The tenant has reached an applicable usage quota",
                    ),
                )
                    .into_response();
            }
            Err(()) => {
                return quota_unavailable(protocol, observation.as_ref());
            }
            Ok(None) => {}
        }
    }

    let mut last_response = None;
    let mut saturated = false;
    let mut all_suspended = true;
    let mut shared_unavailable = false;
    let mut rate_limit_wait: Option<u64> = None;
    let deadlines =
        access
            .filter(|_| stream)
            .map_or_else(sse::StreamDeadlines::default, |access| {
                let started = tokio::time::Instant::now();
                sse::StreamDeadlines {
                    duration: access
                        .stream_duration_limit(model)
                        .map(|limit| started + limit),
                    first_output: access
                        .stream_first_output_limit(model)
                        .map(|limit| started + limit),
                }
            });
    // A Token or cost reservation covers one generation attempt.
    let max_attempts = if reserve_tokens {
        1
    } else {
        pool.policy.max_attempts.get()
    };
    let mut attempts = 0;
    for target in route.candidates(&pool) {
        let instance = target.instance.as_ref();
        let Some(attempt) = target.admit(pool.policy) else {
            all_suspended &= pool.upstream_suspended(instance);
            continue;
        };
        let admission = tokio::select! {
            biased;
            _ = Permits::expired(&mut permit) => return traffic_unavailable(protocol, observation.as_ref()),
            limit = deadlines.wait(true) => return stream_limit_response(protocol, limit, observation.as_ref()),
            result = pool.upstream_permit(instance) => result,
        };
        let mut upstream_permit = match admission {
            Ok(permit) => Some(permit),
            Err(UpstreamAdmission::Suspended) => continue,
            Err(UpstreamAdmission::Busy) => {
                all_suspended = false;
                saturated = true;
                continue;
            }
            Err(UpstreamAdmission::RateLimited(seconds)) => {
                all_suspended = false;
                rate_limit_wait = Some(rate_limit_wait.map_or(seconds, |wait| wait.min(seconds)));
                continue;
            }
            Err(UpstreamAdmission::Unavailable) => {
                all_suspended = false;
                shared_unavailable = true;
                continue;
            }
        };
        if let Some((id, tenant)) = pending_dispatch.take() {
            let confirmation = tokio::select! {
                biased;
                _ = Permits::expired(&mut permit) => return traffic_unavailable(protocol, observation.as_ref()),
                _ = Permits::expired(&mut upstream_permit) => return traffic_unavailable(protocol, observation.as_ref()),
                limit = deadlines.wait(true) => return stream_limit_response(protocol, limit, observation.as_ref()),
                result = tokio::time::timeout(QUOTA_TIMEOUT, tenant.usage.confirm_dispatch(id, &tenant.name)) => result,
            };
            if !matches!(confirmation, Ok(Ok(()))) {
                return quota_unavailable(protocol, observation.as_ref());
            }
        }
        all_suspended = false;
        attempts += 1;
        if let Some(observation) = &observation {
            observation.select_upstream(&instance.config.name);
        }
        let forward = instance.config.upstream.forward(
            endpoint,
            &request,
            headers,
            stream,
            observation.as_deref(),
            pool.retry_after_recorder(instance),
        );
        let result = tokio::select! {
            biased;
            _ = Permits::expired(&mut permit) => {
                return traffic_unavailable(protocol, observation.as_ref());
            }
            _ = Permits::expired(&mut upstream_permit) => return traffic_unavailable(protocol, observation.as_ref()),
            limit = deadlines.wait(true) => return stream_limit_response(protocol, limit, observation.as_ref()),
            result = forward => result,
        };
        let (response, outcome, healthy, fallback) = match result {
            Ok(UpstreamResponse::Events {
                response,
                headers,
                content_type,
                read_timeout,
            }) => {
                let response = (
                    response.status(),
                    headers,
                    [(CONTENT_TYPE, content_type)],
                    sse::body(
                        response,
                        protocol,
                        read_timeout,
                        deadlines,
                        observation.clone(),
                        attempt,
                        request
                            .get("n")
                            .is_none_or(|value| value.is_null() || value.as_u64() == Some(1)),
                    ),
                )
                    .into_response();
                let response = traffic::hold(response, upstream_permit, observation.clone());
                return traffic::hold(response, permit, observation);
            }
            Ok(UpstreamResponse::Json {
                status,
                body,
                headers,
            }) => {
                let outcome = match status.as_u16() {
                    400..=499 => "upstream_4xx",
                    500..=599 => "upstream_5xx",
                    _ => "success",
                };
                (
                    (status, headers, [(CONTENT_TYPE, "application/json")], body).into_response(),
                    outcome,
                    !status.is_server_error(),
                    service_unavailable(status),
                )
            }
            Ok(UpstreamResponse::RateLimited { body, headers }) => {
                let status = StatusCode::TOO_MANY_REQUESTS;
                let mut response = match body {
                    Some(body) => {
                        (status, [(CONTENT_TYPE, "application/json")], body).into_response()
                    }
                    None => api_error(
                        protocol,
                        status,
                        "upstream_rate_limited",
                        "The upstream rate limit was reached",
                    ),
                };
                response.headers_mut().extend(headers);
                (
                    response,
                    "upstream_rate_limited",
                    true,
                    instance.config.upstream.fallback_on_rate_limit,
                )
            }
            Err(error) => {
                let (outcome, fallback) = match error {
                    UpstreamError::Timeout => ("upstream_timeout", false),
                    UpstreamError::Connect => ("upstream_connect_error", true),
                    UpstreamError::Transport => ("upstream_transport_error", false),
                    UpstreamError::BadGateway => ("upstream_invalid_response", false),
                    UpstreamError::Unavailable => ("upstream_5xx", true),
                };
                let response = if matches!(error, UpstreamError::Timeout) {
                    api_error(
                        protocol,
                        StatusCode::GATEWAY_TIMEOUT,
                        "upstream_timeout",
                        "The upstream request timed out",
                    )
                } else {
                    api_error(
                        protocol,
                        StatusCode::BAD_GATEWAY,
                        "upstream_error",
                        "The upstream did not return a usable response",
                    )
                };
                (response, outcome, false, fallback)
            }
        };
        attempt.finish(healthy);
        if let Some(observation) = &observation {
            observation.outcome(outcome);
        }
        if !fallback {
            return traffic::hold(response, permit, observation);
        }
        last_response = Some(response);
        if attempts == max_attempts {
            break;
        }
    }
    let response = last_response.unwrap_or_else(|| {
        if all_suspended {
            if let Some(observation) = &observation {
                observation.outcome("upstreams_paused");
            }
            return api_error(
                protocol,
                StatusCode::SERVICE_UNAVAILABLE,
                "upstreams_paused",
                "All eligible upstreams for this model and protocol are paused",
            );
        }
        if saturated {
            if let Some(observation) = &observation {
                observation.outcome("upstreams_busy");
            }
            return (
                [(RETRY_AFTER, "1")],
                api_error(
                    protocol,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "upstreams_busy",
                    "All eligible upstreams for this model and protocol are busy",
                ),
            )
                .into_response();
        }
        if shared_unavailable {
            return traffic_unavailable(protocol, observation.as_ref());
        }
        if let Some(seconds) = rate_limit_wait {
            if let Some(observation) = &observation {
                observation.outcome("upstreams_rate_limited");
            }
            return (
                [(RETRY_AFTER, seconds.to_string())],
                api_error(
                    protocol,
                    StatusCode::TOO_MANY_REQUESTS,
                    "upstreams_rate_limited",
                    "The upstream rate limit has not reset",
                ),
            )
                .into_response();
        }
        if let Some(observation) = &observation {
            observation.outcome("upstreams_unavailable");
        }
        api_error(
            protocol,
            StatusCode::SERVICE_UNAVAILABLE,
            "upstreams_unavailable",
            "All upstreams for this model and protocol are temporarily unavailable",
        )
    });
    traffic::hold(response, permit, observation)
}

fn stream_limit_response(
    protocol: Protocol,
    limit: sse::StreamLimit,
    observation: Option<&Observation>,
) -> Response {
    if let Some(observation) = observation {
        observation.outcome(limit.code());
    }
    api_error(
        protocol,
        StatusCode::GATEWAY_TIMEOUT,
        limit.code(),
        limit.message(),
    )
}

fn traffic_unavailable(protocol: Protocol, observation: Option<&Observation>) -> Response {
    if let Some(observation) = observation {
        observation.outcome(TRAFFIC_STATE_UNAVAILABLE);
    }
    api_error(
        protocol,
        StatusCode::SERVICE_UNAVAILABLE,
        TRAFFIC_STATE_UNAVAILABLE,
        "The gateway cannot verify this client's shared traffic limit",
    )
}

fn quota_unavailable(protocol: Protocol, observation: Option<&Observation>) -> Response {
    if let Some(observation) = observation {
        observation.outcome("quota_unavailable");
    }
    api_error(
        protocol,
        StatusCode::SERVICE_UNAVAILABLE,
        "quota_unavailable",
        "The tenant usage quota is temporarily unavailable",
    )
}

fn declared_output_tokens(
    protocol: Protocol,
    request: &Value,
) -> Result<u128, (&'static str, &'static str)> {
    let (field, missing) = match protocol {
        Protocol::ChatCompletions => (
            "max_tokens",
            "Supply max_tokens or max_completion_tokens for this gateway client",
        ),
        Protocol::Responses => (
            "max_output_tokens",
            "Supply max_output_tokens for this gateway client",
        ),
        Protocol::Messages => ("max_tokens", "Supply max_tokens for this gateway client"),
    };
    let token_value = request.get(field).filter(|value| !value.is_null());
    let (token_value, choices) = if protocol == Protocol::ChatCompletions {
        let completion = request
            .get("max_completion_tokens")
            .filter(|value| !value.is_null());
        if completion.is_some() && token_value.is_some() {
            return Err((
                "invalid_output_token_limit",
                "Supply only one of max_tokens and max_completion_tokens",
            ));
        }
        let choices = match request.get("n").filter(|value| !value.is_null()) {
            Some(value) => value
                .as_u64()
                .filter(|count| *count > 0)
                .ok_or(("invalid_output_token_limit", "n must be a positive integer"))?,
            None => 1,
        };
        (completion.or(token_value), choices)
    } else {
        (token_value, 1)
    };
    let tokens = token_value
        .ok_or(("output_token_limit_required", missing))?
        .as_u64()
        .filter(|tokens| *tokens > 0)
        .ok_or((
            "invalid_output_token_limit",
            "The output token limit must be a positive integer",
        ))?;
    Ok(u128::from(tokens) * u128::from(choices))
}

fn api_error(protocol: Protocol, status: StatusCode, code: &str, message: &str) -> Response {
    let body = if protocol == Protocol::Messages {
        let kind = match status {
            StatusCode::UNAUTHORIZED => "authentication_error",
            StatusCode::FORBIDDEN => "permission_error",
            StatusCode::NOT_FOUND => "not_found_error",
            StatusCode::PAYLOAD_TOO_LARGE => "request_too_large",
            StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
            status if status.is_server_error() => "api_error",
            _ => "invalid_request_error",
        };
        json!({"type": "error", "error": {"type": kind, "message": message}})
    } else {
        let kind = if status == StatusCode::TOO_MANY_REQUESTS {
            "rate_limit_error"
        } else if status.is_server_error() {
            "server_error"
        } else {
            "invalid_request_error"
        };
        json!({"error": {"message": message, "type": kind, "param": null, "code": code}})
    };
    (status, Json(body)).into_response()
}
