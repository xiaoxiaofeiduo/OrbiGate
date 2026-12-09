use std::{future::pending, time::Duration};

use axum::{
    body::{to_bytes, Body},
    http::{header, HeaderMap, Request, StatusCode},
    response::{Redirect, Response},
    routing::post,
    Json, Router,
};
use orbigate::{app_with_upstream, Upstream};
use serde_json::{json, Value};
use tower::ServiceExt;

const CHAT: &str = "/v1/chat/completions";
const RESPONSES: &str = "/v1/responses";
const MESSAGES: &str = "/v1/messages";
const MODEL: &str = "test-model";

async fn gateway(mock: Router, timeout: Duration, api_key: Option<&str>) -> Router {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    app_with_upstream(
        Upstream::new(
            format!("http://{address}/v1/").parse().unwrap(),
            Some(format!("http://{address}/anthropic/v1").parse().unwrap()),
            MODEL.into(),
            timeout,
            api_key,
        )
        .unwrap(),
    )
}

fn chat_request(body: impl Into<Body>) -> Request<Body> {
    generation_request(CHAT).body(body.into()).unwrap()
}

fn generation_request(path: &str) -> axum::http::request::Builder {
    Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, "Bearer caller-key")
}

fn payload() -> Value {
    json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Hello" }],
        "temperature": 0.3
    })
}

async fn response_json(response: Response) -> Value {
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn lists_configured_model_and_forwards_non_streaming_chat() {
    let mock = Router::new().route(CHAT, post(|headers: HeaderMap, Json(request): Json<Value>| async move {
        assert_eq!(headers[header::AUTHORIZATION], "Bearer upstream-key");
        assert_eq!(request, payload());
        Json(json!({
            "id": "chatcmpl-123",
            "object": "chat.completion",
            "created": 0,
            "model": MODEL,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "Hello back"}, "finish_reason": "stop"}]
        }))
    }));
    let gateway = gateway(mock, Duration::from_secs(2), Some("upstream-key")).await;

    let response = gateway
        .clone()
        .oneshot(Request::get("/v1/models").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let models = response_json(response).await;
    assert_eq!(models["object"], "list");
    assert_eq!(models["data"].as_array().unwrap().len(), 1);
    assert_eq!(models["data"][0]["id"], MODEL);

    let response = gateway
        .oneshot(chat_request(payload().to_string()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response_json(response).await["choices"][0]["message"]["content"],
        "Hello back"
    );
}

#[tokio::test]
async fn preserves_upstream_json_error_status_and_body() {
    let mock = Router::new().route(
        CHAT,
        post(|headers: HeaderMap| async move {
            assert!(!headers.contains_key(header::AUTHORIZATION));
            (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({"error": {"code": "rate_limit_exceeded"}})),
            )
        }),
    );
    let response = gateway(mock, Duration::from_secs(2), None)
        .await
        .oneshot(chat_request(payload().to_string()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        response_json(response).await,
        json!({"error": {"code": "rate_limit_exceeded"}})
    );
}

#[tokio::test]
async fn maps_upstream_timeout_to_gateway_timeout() {
    let mock = Router::new().route(CHAT, post(pending::<Json<Value>>));
    let response = gateway(mock, Duration::from_millis(100), None)
        .await
        .oneshot(chat_request(payload().to_string()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        response_json(response).await["error"]["code"],
        "upstream_timeout"
    );
}

#[tokio::test]
async fn rejects_invalid_requests_before_forwarding() {
    let gateway = gateway(Router::new(), Duration::from_secs(2), None).await;

    let mut unknown_model = payload();
    unknown_model["model"] = json!("other-model");
    let mut streaming = payload();
    streaming["stream"] = json!(true);
    let mut empty_messages = payload();
    empty_messages["messages"] = json!([]);

    for (input, status, code) in [
        (
            unknown_model.to_string(),
            StatusCode::NOT_FOUND,
            "model_not_found",
        ),
        (
            streaming.to_string(),
            StatusCode::BAD_REQUEST,
            "streaming_not_supported",
        ),
        (
            empty_messages.to_string(),
            StatusCode::BAD_REQUEST,
            "invalid_messages",
        ),
        ("{".into(), StatusCode::BAD_REQUEST, "invalid_json"),
    ] {
        let response = gateway.clone().oneshot(chat_request(input)).await.unwrap();
        assert_eq!(response.status(), status);
        assert_eq!(response_json(response).await["error"]["code"], code);
    }
}

#[tokio::test]
async fn maps_non_json_upstream_response_to_bad_gateway() {
    let mock = Router::new().route(
        CHAT,
        post(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "provider error") }),
    );
    let response = gateway(mock, Duration::from_secs(2), None)
        .await
        .oneshot(chat_request(payload().to_string()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        response_json(response).await["error"]["code"],
        "upstream_error"
    );
}

#[tokio::test]
async fn does_not_follow_upstream_redirects() {
    let mock = Router::new()
        .route(CHAT, post(|| async { Redirect::temporary("/redirected") }))
        .route(
            "/redirected",
            post(|| async { Json(json!({"redirected": true})) }),
        );
    let response = gateway(mock, Duration::from_secs(2), None)
        .await
        .oneshot(chat_request(payload().to_string()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert!(!response.headers().contains_key(header::LOCATION));
}

#[tokio::test]
async fn forwards_responses_with_bearer_auth_and_native_payload() {
    let mock = Router::new().route(
        RESPONSES,
        post(
            |headers: HeaderMap, Json(request): Json<Value>| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer upstream-key");
                assert!(!headers.contains_key("anthropic-version"));
                assert_eq!(
                    request,
                    json!({"model": MODEL, "input": "Hello", "reasoning": {"effort": "none"}})
                );
                Json(json!({"object": "response", "status": "completed"}))
            },
        ),
    );
    let response = gateway(mock, Duration::from_secs(2), Some("upstream-key"))
        .await
        .oneshot(
            generation_request(RESPONSES)
                .body(Body::from(
                    json!({"model": MODEL, "input": "Hello", "reasoning": {"effort": "none"}})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response_json(response).await["object"], "response");
}

#[tokio::test]
async fn forwards_messages_with_api_key_and_anthropic_headers() {
    let mock = Router::new().route(
        "/anthropic/v1/messages",
        post(
            |headers: HeaderMap, Json(request): Json<Value>| async move {
                assert!(!headers.contains_key(header::AUTHORIZATION));
                assert_eq!(headers["x-api-key"], "upstream-key");
                assert_eq!(headers["anthropic-version"], "2023-06-01");
                assert_eq!(headers["anthropic-beta"], "test-beta");
                assert_eq!(request["max_tokens"], 32);
                assert_eq!(request["messages"], payload()["messages"]);
                Json(
                    json!({"type": "message", "content": [{"type": "text", "text": "Hello back"}]}),
                )
            },
        ),
    );
    let mut input = payload();
    input["max_tokens"] = json!(32);
    let response = gateway(mock, Duration::from_secs(2), Some("upstream-key"))
        .await
        .oneshot(
            generation_request(MESSAGES)
                .header("x-api-key", "caller-key")
                .header("anthropic-beta", "test-beta")
                .body(Body::from(input.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response_json(response).await["type"], "message");
}

#[tokio::test]
async fn returns_anthropic_error_for_invalid_messages_request() {
    let gateway = gateway(Router::new(), Duration::from_secs(2), None).await;
    let response = gateway
        .oneshot(generation_request(MESSAGES).body(Body::from("{}")).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = response_json(response).await;
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "invalid_request_error");
}
