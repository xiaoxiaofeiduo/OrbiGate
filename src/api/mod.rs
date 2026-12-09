use std::sync::Arc;

use axum::{
    extract::{rejection::JsonRejection, Request, State},
    http::{
        header::{AUTHORIZATION, CONTENT_TYPE, WWW_AUTHENTICATE},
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
    upstream::{Protocol, UpstreamError, UpstreamResponse},
    AccessControl, ClientAccess, UpstreamPool,
};

pub fn router() -> Router {
    Router::new().route("/healthz", get(health))
}

pub(crate) fn upstream_routes(pool: UpstreamPool) -> Router {
    Router::new()
        .route("/v1/models", get(models))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/responses", post(responses))
        .route("/v1/messages", post(messages))
        .with_state(pool)
}

pub(crate) fn protected_upstream_routes(pool: UpstreamPool, access: AccessControl) -> Router {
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
    let protocol = if request.uri().path() == "/v1/messages" {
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

    let Some(client) = key.and_then(|key| access.authenticate(key)) else {
        let response = api_error(
            protocol,
            StatusCode::UNAUTHORIZED,
            "invalid_api_key",
            "A valid gateway API key is required",
        );
        return ([(WWW_AUTHENTICATE, "Bearer")], response).into_response();
    };
    tracing::debug!(client = %client.name(), "Gateway client authenticated");
    if let Some(observation) = request.extensions().get::<Observation>().cloned() {
        request = observe::authenticated(&observation, request, client.name());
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
            client
                .as_ref()
                .is_none_or(|Extension(client)| client.allows(model))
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
        Protocol::ChatCompletions,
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
        Protocol::Responses,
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
        Protocol::Messages,
        Some(&headers),
        client,
        observation,
        request,
    )
    .await
}

async fn forward(
    pool: UpstreamPool,
    protocol: Protocol,
    headers: Option<&HeaderMap>,
    client: Option<Extension<Arc<ClientAccess>>>,
    observation: Option<Extension<Observation>>,
    request: Result<Json<Value>, JsonRejection>,
) -> Response {
    let observation = observation.map(|Extension(observation)| observation);
    let Json(request) = match request {
        Ok(payload) => payload,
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
    if let (Some(observation), Some(stream)) =
        (&observation, request.get("stream").and_then(Value::as_bool))
    {
        observation.stream_requested(stream);
    }
    if client.is_some_and(|Extension(client)| !client.allows(model)) {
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
    let stream = match request.get("stream") {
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

    let Some(instance) = routes[protocol as usize].select() else {
        return api_error(
            protocol,
            StatusCode::NOT_FOUND,
            "model_protocol_unavailable",
            "No upstream for this model supports the requested protocol",
        );
    };
    if let Some(observation) = &observation {
        observation.configure(model, &instance.name, stream);
    }
    let response = instance
        .upstream
        .forward(protocol, &request, headers, stream, observation.as_deref())
        .await;
    if let (Some(observation), Err(error)) = (&observation, &response) {
        observation.outcome(match error {
            UpstreamError::Timeout => "upstream_timeout",
            UpstreamError::Transport => "upstream_transport_error",
            UpstreamError::BadGateway => "upstream_invalid_response",
        });
    }
    match response {
        Ok(UpstreamResponse::Json(status, body)) => {
            (status, [(CONTENT_TYPE, "application/json")], body).into_response()
        }
        Ok(UpstreamResponse::Events {
            response,
            content_type,
            read_timeout,
        }) => (
            response.status(),
            [(CONTENT_TYPE, content_type)],
            sse::body(response, protocol, read_timeout, observation),
        )
            .into_response(),
        Err(UpstreamError::Timeout) => api_error(
            protocol,
            StatusCode::GATEWAY_TIMEOUT,
            "upstream_timeout",
            "The upstream request timed out",
        ),
        Err(UpstreamError::BadGateway | UpstreamError::Transport) => api_error(
            protocol,
            StatusCode::BAD_GATEWAY,
            "upstream_error",
            "The upstream did not return a usable response",
        ),
    }
}

fn api_error(protocol: Protocol, status: StatusCode, code: &str, message: &str) -> Response {
    let body = if protocol == Protocol::Messages {
        let kind = match status {
            StatusCode::UNAUTHORIZED => "authentication_error",
            StatusCode::FORBIDDEN => "permission_error",
            StatusCode::NOT_FOUND => "not_found_error",
            StatusCode::PAYLOAD_TOO_LARGE => "request_too_large",
            status if status.is_server_error() => "api_error",
            _ => "invalid_request_error",
        };
        json!({"type": "error", "error": {"type": kind, "message": message}})
    } else {
        let kind = if status.is_server_error() {
            "server_error"
        } else {
            "invalid_request_error"
        };
        json!({"error": {"message": message, "type": kind, "param": null, "code": code}})
    };
    (status, Json(body)).into_response()
}
