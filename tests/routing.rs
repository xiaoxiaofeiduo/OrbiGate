use std::{collections::HashMap, time::Duration};

use axum::{
    body::{to_bytes, Body},
    http::{header, HeaderMap, Request, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use orbigate::{
    routed_app, AccessControl, ClientAccess, Observer, Protocol, Upstream, UpstreamInstance,
    UpstreamPool,
};
use serde_json::{json, Value};
use tower::ServiceExt;

const CHAT: &str = "/v1/chat/completions";
const RESPONSES: &str = "/v1/responses";
const MESSAGES: &str = "/v1/messages";

async fn backend(
    name: &'static str,
    models: &[&str],
    protocols: &[Protocol],
    status: StatusCode,
) -> UpstreamInstance {
    let handler = move |headers: HeaderMap, Json(body): Json<Value>| async move {
        assert_eq!(
            headers[header::AUTHORIZATION],
            format!("Bearer {name}-provider-key")
        );
        let model = body["model"].as_str().unwrap();
        if body["stream"] == true {
            let event = format!("event: response.completed\ndata: {{\"instance\":\"{name}\",\"model\":\"{model}\"}}\n\n");
            return ([(header::CONTENT_TYPE, "text/event-stream")], event).into_response();
        }
        (status, Json(json!({"instance": name, "model": model}))).into_response()
    };
    let mock = Router::new()
        .route(CHAT, post(handler))
        .route(RESPONSES, post(handler));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    UpstreamInstance {
        name: name.into(),
        upstream: Upstream::with_models(
            format!("http://{address}/v1").parse().unwrap(),
            None,
            models.iter().map(|model| (*model).into()).collect(),
            Duration::from_secs(2),
            Some(&format!("{name}-provider-key")),
        )
        .unwrap(),
        protocols: protocols.to_vec(),
    }
}

fn gateway(instances: Vec<UpstreamInstance>, grants: &[&str], observer: Observer) -> Router {
    let access = AccessControl::new(vec![ClientAccess::new(
        "test-client".into(),
        "gateway-key",
        grants.iter().map(|model| (*model).into()).collect(),
    )
    .unwrap()])
    .unwrap();
    routed_app(UpstreamPool::new(instances).unwrap(), access, observer)
}

async fn send(gateway: &Router, path: &str, model: &str, streaming: bool) -> Response {
    let body = json!({
        "model": model, "messages": [{"role": "user", "content": "hi"}],
        "input": "hi", "stream": streaming,
    });
    gateway
        .clone()
        .oneshot(
            Request::post(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer gateway-key")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn json_body(response: Response) -> Value {
    serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap()
}

#[tokio::test]
async fn routes_by_model_and_protocol_and_lists_granted_models_once() {
    let first = backend(
        "first",
        &["shared", "first-only", "hidden"],
        &[Protocol::ChatCompletions],
        StatusCode::OK,
    )
    .await;
    let second = backend(
        "second",
        &["shared", "second-only"],
        &[Protocol::ChatCompletions, Protocol::Responses],
        StatusCode::OK,
    )
    .await;
    let observer = Observer::new(None).unwrap();
    let gateway = gateway(
        vec![first, second],
        &["shared", "first-only", "second-only", "missing"],
        observer.clone(),
    );

    let response = gateway
        .clone()
        .oneshot(
            Request::get("/v1/models")
                .header(header::AUTHORIZATION, "Bearer gateway-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = json_body(response).await;
    let ids: Vec<_> = body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|model| model["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["first-only", "second-only", "shared"]);

    let first = send(&gateway, CHAT, "shared", false).await;
    assert_eq!(json_body(first).await["instance"], "first");

    let sse = send(&gateway, RESPONSES, "shared", true).await;
    assert_eq!(sse.headers()[header::CONTENT_TYPE], "text/event-stream");
    let bytes = to_bytes(sse.into_body(), 4096).await.unwrap();
    assert_eq!(
        bytes,
        "event: response.completed\ndata: {\"instance\":\"second\",\"model\":\"shared\"}\n\n"
    );

    for expected in ["second", "first", "second"] {
        assert_eq!(
            json_body(send(&gateway, CHAT, "shared", false).await).await["instance"],
            expected
        );
    }
    for (model, instance) in [("first-only", "first"), ("second-only", "second")] {
        let body = json_body(send(&gateway, CHAT, model, false).await).await;
        assert_eq!(body["instance"], instance);
        assert_eq!(body["model"], model);
    }

    let hidden = send(&gateway, CHAT, "hidden", false).await;
    assert_eq!(hidden.status(), StatusCode::FORBIDDEN);
    let missing = send(&gateway, CHAT, "missing", false).await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(json_body(missing).await["error"]["code"], "model_not_found");
    let unsupported = send(&gateway, MESSAGES, "shared", false).await;
    assert_eq!(unsupported.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        json_body(unsupported).await["error"]["type"],
        "not_found_error"
    );

    let response = observer
        .metrics_router()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let metrics = String::from_utf8(
        to_bytes(response.into_body(), 100_000)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    for name in ["first", "second"] {
        assert!(
            metrics
                .lines()
                .any(|line| line.starts_with("orbigate_upstream_attempts_total{")
                    && line.contains("endpoint=\"chat_completions\"")
                    && line.contains("model=\"shared\"")
                    && line.contains(&format!("upstream=\"{name}\""))
                    && line.ends_with(" 2")),
            "{metrics}"
        );
    }
}

#[tokio::test]
async fn balances_concurrent_requests_across_independent_instances() {
    let a = backend(
        "a",
        &["shared"],
        &[Protocol::ChatCompletions],
        StatusCode::OK,
    )
    .await;
    let b = backend(
        "b",
        &["shared"],
        &[Protocol::ChatCompletions],
        StatusCode::OK,
    )
    .await;
    let gateway = gateway(vec![a, b], &["shared"], Observer::new(None).unwrap());
    let mut requests = tokio::task::JoinSet::new();
    for _ in 0..20 {
        let gateway = gateway.clone();
        requests.spawn(async move { json_body(send(&gateway, CHAT, "shared", false).await).await });
    }
    let mut counts = HashMap::new();
    while let Some(result) = requests.join_next().await {
        let instance = result.unwrap()["instance"].as_str().unwrap().to_owned();
        *counts.entry(instance).or_insert(0) += 1;
    }
    assert_eq!(counts, HashMap::from([("a".into(), 10), ("b".into(), 10)]));
}

#[tokio::test]
async fn returns_selected_instance_error_without_replaying_the_request() {
    let a = backend(
        "failure",
        &["shared"],
        &[Protocol::ChatCompletions],
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    let b = backend(
        "healthy",
        &["shared"],
        &[Protocol::ChatCompletions],
        StatusCode::OK,
    )
    .await;
    let gateway = gateway(vec![a, b], &["shared"], Observer::new(None).unwrap());
    let response = send(&gateway, CHAT, "shared", false).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json_body(response).await["instance"], "failure");
    let response = send(&gateway, CHAT, "shared", false).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["instance"], "healthy");
}
