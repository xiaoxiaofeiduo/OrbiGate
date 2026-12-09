use axum::{
    extract::{rejection::JsonRejection, State},
    http::{header::CONTENT_TYPE, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};

use crate::{
    sse,
    upstream::{Protocol, UpstreamError, UpstreamResponse},
    Upstream,
};

pub fn router() -> Router {
    Router::new().route("/healthz", get(health))
}

pub(crate) fn upstream_routes(upstream: Upstream) -> Router {
    Router::new()
        .route("/v1/models", get(models))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/responses", post(responses))
        .route("/v1/messages", post(messages))
        .with_state(upstream)
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "orbigate" }))
}

async fn models(State(upstream): State<Upstream>) -> Json<Value> {
    Json(json!({
        "object": "list",
        "data": [{
            "id": upstream.model(),
            "object": "model",
            "created": 0,
            "owned_by": "orbigate"
        }]
    }))
}

async fn chat_completions(
    State(upstream): State<Upstream>,
    request: Result<Json<Value>, JsonRejection>,
) -> Response {
    forward(upstream, Protocol::ChatCompletions, None, request).await
}

async fn responses(
    State(upstream): State<Upstream>,
    request: Result<Json<Value>, JsonRejection>,
) -> Response {
    forward(upstream, Protocol::Responses, None, request).await
}

async fn messages(
    State(upstream): State<Upstream>,
    headers: HeaderMap,
    request: Result<Json<Value>, JsonRejection>,
) -> Response {
    forward(upstream, Protocol::Messages, Some(&headers), request).await
}

async fn forward(
    upstream: Upstream,
    protocol: Protocol,
    headers: Option<&HeaderMap>,
    request: Result<Json<Value>, JsonRejection>,
) -> Response {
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
    if model != upstream.model() {
        return api_error(
            protocol,
            StatusCode::NOT_FOUND,
            "model_not_found",
            "The requested model is unavailable",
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

    match upstream.forward(protocol, &request, headers, stream).await {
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
            sse::body(response, protocol, read_timeout),
        )
            .into_response(),
        Err(UpstreamError::Timeout) => api_error(
            protocol,
            StatusCode::GATEWAY_TIMEOUT,
            "upstream_timeout",
            "The upstream request timed out",
        ),
        Err(UpstreamError::BadGateway) => api_error(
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
