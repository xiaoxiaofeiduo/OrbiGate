use std::sync::Arc;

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
    traffic::{self, Permits, TrafficDenied, TRAFFIC_STATE_UNAVAILABLE},
    upstream::{service_unavailable, Endpoint, Protocol, UpstreamError, UpstreamResponse},
    AccessControl, ClientAccess, ClientSuspension, QuotaReservation, UpstreamPool,
};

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

    let Some((client, slot)) = key.and_then(|key| access.authenticate(key)) else {
        let response = api_error(
            protocol,
            StatusCode::UNAUTHORIZED,
            "invalid_api_key",
            "A valid gateway API key is required",
        );
        return ([(WWW_AUTHENTICATE, "Bearer")], response).into_response();
    };
    tracing::debug!(client = %client.name(), "Gateway client authenticated");
    let observation = request.extensions().get::<Observation>().cloned();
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
    let reserve_input =
        tenant.and_then(|(access, tenant)| tenant.reservation_input(access.name(), model));
    let reserve = reserve_input.is_some()
        || tenant.is_some_and(|(access, tenant)| tenant.reserves_requests(access.name(), model));
    let output_limit = access
        .filter(|_| !counts_tokens)
        .and_then(|access| access.output_limit(model));
    let output = if output_limit.is_some() || reserve_input.is_some() {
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
                TrafficDenied::Unavailable => {
                    return traffic_unavailable(protocol, observation.as_ref());
                }
            };
            if let Some(observation) = &observation {
                observation.outcome(outcome);
            }
            let response = api_error(protocol, StatusCode::TOO_MANY_REQUESTS, code, message);
            return if matches!(
                denied,
                TrafficDenied::Rate | TrafficDenied::ModelRate | TrafficDenied::TenantRate
            ) {
                ([(RETRY_AFTER, "1")], response).into_response()
            } else {
                response
            };
        }
    };
    if let Some((client, tenant)) = tenant {
        let price = tenant.prices.get(model);
        if let Some(observation) = &observation {
            observation.model_price(price);
        }
        let quota = if reserve {
            if let Some(observation) = &observation {
                let reservation = QuotaReservation {
                    id: observation.attempting_quota_reservation(),
                    revision: client.revision(),
                    tenant: &tenant.name,
                    client: client.name(),
                    model,
                    rules: &tenant.rules,
                    input: reserve_input,
                    output: reserve_input.and(output).unwrap_or(0),
                    price,
                };
                tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    tenant.usage.reserve(reservation),
                )
                .await
                .unwrap_or(Err(()))
            } else {
                Err(())
            }
        } else {
            tenant.retry_after(client.name(), model).await
        };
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
                if let Some(observation) = &observation {
                    observation.outcome("quota_unavailable");
                }
                return api_error(
                    protocol,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "quota_unavailable",
                    "The tenant usage quota is temporarily unavailable",
                );
            }
            Ok(None) => {}
        }
    }

    let mut last_response = None;
    let mut saturated = false;
    let stream_deadline = access
        .filter(|_| stream)
        .and_then(|access| access.stream_duration_limit(model))
        .map(|duration| tokio::time::Instant::now() + duration);
    for (instance, attempt, upstream_permit) in route
        .candidates(endpoint, &pool)
        .filter_map(|instance| {
            let attempt = instance.admit(endpoint, pool.policy)?;
            let Some(upstream_permit) = pool.upstream_permit(instance) else {
                saturated = true;
                return None;
            };
            Some((instance, attempt, upstream_permit))
        })
        // A Token or cost reservation covers one generation attempt. A request-only reservation counts the entire gateway request.
        .take(if reserve_input.is_some() {
            1
        } else {
            pool.policy.max_attempts.get()
        })
    {
        if let Some(observation) = &observation {
            observation.select_upstream(&instance.config.name);
        }
        let forward = instance.config.upstream.forward(
            endpoint,
            &request,
            headers,
            stream,
            observation.as_deref(),
        );
        let result = tokio::select! {
            biased;
            _ = Permits::expired(&mut permit) => {
                return traffic_unavailable(protocol, observation.as_ref());
            }
            _ = sse::wait_for_deadline(stream_deadline) => {
                if let Some(observation) = &observation {
                    observation.outcome(sse::STREAM_DURATION_EXCEEDED);
                }
                return api_error(
                    protocol,
                    StatusCode::GATEWAY_TIMEOUT,
                    sse::STREAM_DURATION_EXCEEDED,
                    sse::STREAM_DURATION_MESSAGE,
                );
            }
            result = forward => result,
        };
        let (response, outcome, healthy, fallback) = match result {
            Ok(UpstreamResponse::Events {
                response,
                content_type,
                read_timeout,
            }) => {
                let response = (
                    response.status(),
                    [(CONTENT_TYPE, content_type)],
                    sse::body(
                        response,
                        protocol,
                        read_timeout,
                        stream_deadline,
                        observation.clone(),
                        attempt,
                    ),
                )
                    .into_response();
                let response = traffic::hold(response, Some(upstream_permit), None);
                return traffic::hold(response, permit, observation);
            }
            Ok(UpstreamResponse::Json(status, body)) => {
                let outcome = match status.as_u16() {
                    400..=499 => "upstream_4xx",
                    500..=599 => "upstream_5xx",
                    _ => "success",
                };
                (
                    (status, [(CONTENT_TYPE, "application/json")], body).into_response(),
                    outcome,
                    !status.is_server_error(),
                    service_unavailable(status),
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
    }
    let response = last_response.unwrap_or_else(|| {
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
