use std::{
    convert::Infallible,
    future::pending,
    net::SocketAddr,
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{
    body::{to_bytes, Body, Bytes},
    extract::ConnectInfo,
    http::{header, HeaderMap, Request, StatusCode},
    response::{Redirect, Response},
    routing::post,
    Json, Router,
};
use futures_util::{stream, StreamExt};
use orbigate::{
    app_with_access, app_with_upstream, observed_app, routed_app, AccessControl, ClientAccess,
    ClientLimits, ClientSuspension, GenerationMode, ModelTrafficPolicy, Observer, PersistenceSinks,
    Protocol, ResiliencePolicy, TenantRequestLimits, TrustedProxies, Upstream, UpstreamInstance,
    UpstreamPool,
};
use serde_json::{json, Value};
use tokio::{sync::mpsc, time::timeout};
use tower::ServiceExt;

const CHAT: &str = "/v1/chat/completions";
const RESPONSES: &str = "/v1/responses";
const MESSAGES: &str = "/v1/messages";
const MODEL: &str = "test-model";
const FIRST_CHAT_EVENT: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"Hi\"}}]}\n\n";

async fn serve(router: Router) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    address
}

async fn upstream(mock: Router, timeout: Duration, api_key: Option<&str>) -> Upstream {
    let address = serve(mock).await;
    Upstream::new(
        format!("http://{address}/v1/").parse().unwrap(),
        Some(format!("http://{address}/anthropic/v1").parse().unwrap()),
        MODEL.into(),
        timeout,
        api_key,
    )
    .unwrap()
}

async fn gateway(mock: Router, timeout: Duration, api_key: Option<&str>) -> Router {
    app_with_upstream(upstream(mock, timeout, api_key).await)
}

async fn protected_gateway(mock: Router) -> Router {
    let access = AccessControl::new(vec![
        ClientAccess::new("allowed".into(), "caller-key", vec![MODEL.into()]).unwrap(),
        ClientAccess::new(
            "restricted".into(),
            "restricted-key",
            vec!["other-model".into()],
        )
        .unwrap(),
    ])
    .unwrap();
    app_with_access(
        upstream(mock, Duration::from_secs(2), Some("upstream-key")).await,
        access,
    )
}

#[tokio::test]
async fn source_network_restrictions_apply_before_forwarding_to_both_client_keys() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Router::new().route(
        CHAT,
        post({
            let calls = calls.clone();
            move || async move {
                calls.fetch_add(1, Ordering::Relaxed);
                Json(json!({"ok": true}))
            }
        }),
    );
    let client = ClientAccess::new("client".into(), "caller-key", vec![MODEL.into()])
        .unwrap()
        .with_rotation_key("rotation-key")
        .unwrap()
        .with_allowed_source_cidrs(&["192.0.2.0/24".into()])
        .unwrap();
    let gateway = app_with_access(
        upstream(mock, Duration::from_secs(2), None).await,
        AccessControl::new(vec![client]).unwrap(),
    );

    for (method, path, name, key) in [
        ("GET", "/v1/models", "authorization", "Bearer caller-key"),
        ("POST", CHAT, "authorization", "Bearer rotation-key"),
        ("POST", RESPONSES, "authorization", "Bearer caller-key"),
        ("POST", MESSAGES, "x-api-key", "rotation-key"),
        (
            "POST",
            "/v1/responses/input_tokens",
            "authorization",
            "Bearer rotation-key",
        ),
        (
            "POST",
            "/v1/messages/count_tokens",
            "x-api-key",
            "caller-key",
        ),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header(name, key)
            .header("x-forwarded-for", "192.0.2.7")
            .header("forwarded", "for=192.0.2.7")
            .extension(ConnectInfo(
                "198.51.100.1:5000".parse::<SocketAddr>().unwrap(),
            ))
            .body(Body::empty())
            .unwrap();
        let response = gateway.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 2048).await.unwrap()).unwrap();
        if path.starts_with(MESSAGES) {
            assert_eq!(body["error"]["type"], "permission_error");
        } else {
            assert_eq!(body["error"]["code"], "client_source_denied");
        }
    }
    let mut request = chat_request(payload().to_string());
    assert_eq!(
        gateway
            .clone()
            .oneshot(chat_request(payload().to_string()))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    request.extensions_mut().insert(ConnectInfo(
        "[::ffff:192.0.2.7]:5000".parse::<SocketAddr>().unwrap(),
    ));
    assert_eq!(
        gateway.oneshot(request).await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn source_restrictions_use_the_first_untrusted_hop_behind_configured_proxies() {
    assert!(TrustedProxies::new(&["0.0.0.0/0".into()]).is_err());
    assert!(TrustedProxies::new(&["2001:db8::8/64".into()]).is_err());
    let proxies = TrustedProxies::new(&["10.0.0.0/24".into(), "fd00::/64".into()]).unwrap();
    let client = ClientAccess::new("client".into(), "caller-key", vec![MODEL.into()])
        .unwrap()
        .with_allowed_source_cidrs(&["192.0.2.0/24".into(), "2001:db8::/64".into()])
        .unwrap();
    let gateway = app_with_access(
        upstream(Router::new(), Duration::from_secs(2), None).await,
        AccessControl::new(vec![client]).unwrap(),
    )
    .layer(axum::Extension(proxies));

    for (peer, fields, expected) in [
        ("192.0.2.8:5000", &["198.51.100.7"][..], StatusCode::OK),
        ("198.51.100.8:5000", &["192.0.2.7"], StatusCode::FORBIDDEN),
        (
            "10.0.0.8:5000",
            &["unknown, 192.0.2.7", "fd00::2"],
            StatusCode::OK,
        ),
        (
            "[fd00::3]:5000",
            &["2001:db8::7, ::ffff:10.0.0.2"],
            StatusCode::OK,
        ),
        (
            "10.0.0.8:5000",
            &["192.0.2.7", "198.51.100.9, fd00::2"],
            StatusCode::FORBIDDEN,
        ),
        (
            "10.0.0.8:5000",
            &["192.0.2.7, invalid"],
            StatusCode::FORBIDDEN,
        ),
        ("10.0.0.8:5000", &["fd00::2"], StatusCode::FORBIDDEN),
        ("10.0.0.8:5000", &[], StatusCode::FORBIDDEN),
    ] {
        let mut request = Request::get("/v1/models")
            .header(header::AUTHORIZATION, "Bearer caller-key")
            .extension(ConnectInfo(peer.parse::<SocketAddr>().unwrap()));
        for field in fields {
            request = request.header("x-forwarded-for", *field);
        }
        let response = gateway
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            expected,
            "peer {peer}, fields {fields:?}"
        );
    }
}

#[tokio::test]
async fn paused_clients_are_rejected_on_all_model_routes_before_forwarding() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Router::new().route(
        CHAT,
        post({
            let calls = calls.clone();
            move || async move {
                calls.fetch_add(1, Ordering::Relaxed);
                Json(json!({"ok": true}))
            }
        }),
    );
    let access = AccessControl::new(vec![
        ClientAccess::new("active".into(), "caller-key", vec![MODEL.into()]).unwrap(),
        ClientAccess::new("paused-client".into(), "paused-key", vec![MODEL.into()])
            .unwrap()
            .with_suspension(Some(ClientSuspension::Client)),
        ClientAccess::new(
            "paused-tenant-client".into(),
            "tenant-key",
            vec![MODEL.into()],
        )
        .unwrap()
        .with_suspension(Some(ClientSuspension::Tenant)),
    ])
    .unwrap();
    let gateway = app_with_access(upstream(mock, Duration::from_secs(2), None).await, access);

    for (method, path) in [
        ("GET", "/v1/models"),
        ("POST", CHAT),
        ("POST", RESPONSES),
        ("POST", MESSAGES),
        ("POST", "/v1/responses/input_tokens"),
        ("POST", "/v1/messages/count_tokens"),
    ] {
        for (key, reason) in [
            ("paused-key", "client_suspended"),
            ("tenant-key", "tenant_suspended"),
        ] {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header(header::AUTHORIZATION, format!("Bearer {key}"))
                .body(Body::empty())
                .unwrap();
            let response = gateway.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
            let body: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 2048).await.unwrap())
                    .unwrap();
            if path.starts_with(MESSAGES) {
                assert_eq!(body["error"]["type"], "permission_error");
            } else {
                assert_eq!(body["error"]["code"], reason);
            }
        }
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let valid = gateway
        .oneshot(chat_request(payload().to_string()))
        .await
        .unwrap();
    assert_eq!(valid.status(), StatusCode::OK);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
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

fn streaming_payload(path: &str) -> Value {
    if path == RESPONSES {
        json!({"model": MODEL, "input": "Hello", "stream": true})
    } else {
        json!({"model": MODEL, "messages": [{"role": "user", "content": "Hello"}], "max_tokens": 32, "stream": true})
    }
}

fn streaming_request(path: &str) -> Request<Body> {
    generation_request(path)
        .body(Body::from(streaming_payload(path).to_string()))
        .unwrap()
}

fn event_stream(body: impl Into<Body>) -> Response {
    use axum::response::IntoResponse;
    (
        [(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")],
        body.into(),
    )
        .into_response()
}

async fn response_json(response: Response) -> Value {
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn routes_native_token_counting_with_provider_aliases_and_client_permissions() {
    let primary = upstream(
        Router::new().route(
            RESPONSES,
            post(|Json(body): Json<Value>| async move {
                let status = if body["test_failover"] == true {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::OK
                };
                (status, Json(json!({"source":"primary"})))
            }),
        ),
        Duration::from_secs(2),
        None,
    )
    .await;
    let native = Router::new()
        .route(
            RESPONSES,
            post(|| async { Json(json!({"source":"backup"})) }),
        )
        .route(
            "/v1/responses/input_tokens",
            post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer upstream-key");
                assert_eq!(body["model"], "provider-model");
                assert_eq!(body["input"], "Hello");
                assert!(body.get("max_output_tokens").is_none());
                Json(if body["test_invalid"] == true {
                    json!({"input_tokens":"invalid"})
                } else {
                    json!({"object":"response.input_tokens", "input_tokens":21})
                })
            }),
        )
        .route(
            "/anthropic/v1/messages/count_tokens",
            post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers["x-api-key"], "upstream-key");
                assert_eq!(headers["anthropic-version"], "2023-06-01");
                assert_eq!(headers["anthropic-beta"], "fixture-feature");
                assert!(!headers.contains_key(header::AUTHORIZATION));
                assert_eq!(body["model"], "provider-model");
                assert!(body.get("max_tokens").is_none());
                Json(json!({"input_tokens":34}))
            }),
        );
    let counting = upstream(native, Duration::from_secs(2), Some("upstream-key"))
        .await
        .with_model_aliases([(MODEL.into(), "provider-model".into())].into())
        .unwrap()
        .with_token_counting(&[Protocol::Responses, Protocol::Messages])
        .unwrap()
        .with_priority(10);
    let paused = UpstreamPool::new_with_suspended_models(
        vec![UpstreamInstance {
            name: "counting".into(),
            upstream: counting.clone(),
            protocols: Protocol::ALL.to_vec(),
        }],
        vec![MODEL.into()],
    )
    .unwrap();
    let pool = UpstreamPool::new(vec![
        UpstreamInstance {
            name: "primary".into(),
            upstream: primary,
            protocols: Protocol::ALL.to_vec(),
        },
        UpstreamInstance {
            name: "counting".into(),
            upstream: counting,
            protocols: Protocol::ALL.to_vec(),
        },
    ])
    .unwrap()
    .with_resilience(ResiliencePolicy {
        max_attempts: NonZeroUsize::new(2).unwrap(),
        consecutive_failures: NonZeroU32::new(1),
        ..Default::default()
    });
    let access = AccessControl::new(vec![
        ClientAccess::new("test".into(), "caller-key", vec![MODEL.into()])
            .unwrap()
            .with_request_limits(
                NonZeroUsize::new(256),
                NonZeroU64::new(32),
                Default::default(),
            )
            .unwrap(),
        ClientAccess::new("rate".into(), "rate-key", vec![MODEL.into()])
            .unwrap()
            .with_limits(ClientLimits {
                requests_per_second: NonZeroU32::new(1),
                ..Default::default()
            })
            .unwrap(),
        ClientAccess::new("streaming-only".into(), "streaming-key", vec![MODEL.into()])
            .unwrap()
            .with_model_generation_modes(&[(MODEL.into(), GenerationMode::Streaming)].into())
            .unwrap(),
        ClientAccess::new(
            "paused-model".into(),
            "paused-model-key",
            vec![MODEL.into()],
        )
        .unwrap()
        .with_tenant_suspended_models(&[MODEL.into()]),
        ClientAccess::new(
            "client-paused-model".into(),
            "client-paused-model-key",
            vec![MODEL.into()],
        )
        .unwrap()
        .with_client_suspended_models(&[MODEL.into()])
        .unwrap(),
        ClientAccess::new("restricted".into(), "restricted-key", vec![MODEL.into()])
            .unwrap()
            .with_model_traffic(
                [(
                    MODEL.into(),
                    ModelTrafficPolicy {
                        protocols: Some(vec![Protocol::Responses]),
                        ..Default::default()
                    },
                )]
                .into(),
            )
            .unwrap(),
    ])
    .unwrap();
    let gateway = routed_app(pool, access, Observer::new(None).unwrap());
    let responses_count = "/v1/responses/input_tokens";
    let messages_count = "/v1/messages/count_tokens";
    let send = |request| gateway.clone().oneshot(request);
    let body = json!({"model":MODEL,"input":"Hello"});
    let count = send(
        generation_request(responses_count)
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(count.status(), 200);
    assert_eq!(response_json(count).await["input_tokens"], 21);
    let rate_limited_client = |path| {
        Request::post(path)
            .header(header::AUTHORIZATION, "Bearer rate-key")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    };
    assert_eq!(
        send(rate_limited_client(responses_count))
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        send(rate_limited_client(RESPONSES)).await.unwrap().status(),
        429
    );
    let malformed = json!({"model":MODEL,"input":"Hello","test_invalid":true});
    let count = send(
        generation_request(responses_count)
            .body(Body::from(malformed.to_string()))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(count.status(), 502);
    let unavailable = send(
        generation_request(responses_count)
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(unavailable.status(), 503);
    let generation = json!({"model":MODEL,"input":"Hello","max_output_tokens":32});
    let result = send(
        generation_request(RESPONSES)
            .body(Body::from(generation.to_string()))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(response_json(result).await["source"], "primary");
    let mut failover = generation;
    failover["test_failover"] = json!(true);
    let result = send(
        generation_request(RESPONSES)
            .body(Body::from(failover.to_string()))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(response_json(result).await["source"], "backup");

    let messages = |key: &str| {
        Request::post(messages_count)
            .header("x-api-key", key)
            .header("anthropic-beta", "fixture-feature")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(payload().to_string()))
            .unwrap()
    };
    let counted = send(messages("caller-key")).await.unwrap();
    assert_eq!(response_json(counted).await["input_tokens"], 34);
    let streaming_only_count = send(messages("streaming-key")).await.unwrap();
    assert_eq!(
        response_json(streaming_only_count).await["input_tokens"],
        34
    );
    for (key, reason) in [
        ("paused-model-key", "tenant_model_suspended"),
        ("client-paused-model-key", "client_model_suspended"),
    ] {
        assert_eq!(
            send(messages(key)).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
        let paused_response_count = send(
            Request::post(responses_count)
                .header(header::AUTHORIZATION, format!("Bearer {key}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(paused_response_count.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            response_json(paused_response_count).await["error"]["code"],
            reason
        );
    }
    assert_eq!(
        send(messages("restricted-key")).await.unwrap().status(),
        403
    );
    let unauthorized = send(messages("invalid-key")).await.unwrap();
    assert_eq!(unauthorized.status(), 401);
    assert_eq!(
        response_json(unauthorized).await["error"]["type"],
        "authentication_error"
    );

    let default = protected_gateway(Router::new()).await;
    let disabled = default.oneshot(messages("caller-key")).await.unwrap();
    assert_eq!(disabled.status(), 404);

    let paused = routed_app(
        paused,
        AccessControl::new(vec![ClientAccess::new(
            "test".into(),
            "caller-key",
            vec![MODEL.into()],
        )
        .unwrap()])
        .unwrap(),
        Observer::new(None).unwrap(),
    );
    let denied_count = paused
        .clone()
        .oneshot(messages("caller-key"))
        .await
        .unwrap();
    assert_eq!(denied_count.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response_json(denied_count).await["error"]["type"],
        "permission_error"
    );
    let denied_count = paused
        .oneshot(
            Request::post(responses_count)
                .header(header::AUTHORIZATION, "Bearer caller-key")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied_count.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response_json(denied_count).await["error"]["code"],
        "model_suspended"
    );
}

#[tokio::test]
async fn requests_chat_stream_usage_only_when_enabled_and_unspecified() {
    let mock = Router::new()
        .route(
            CHAT,
            post(|Json(body): Json<Value>| async move {
                use axum::response::IntoResponse;
                if body["stream"] == true {
                    event_stream(format!(
                        "data: {}\n\ndata: [DONE]\n\n",
                        body["stream_options"]
                    ))
                } else {
                    Json(body).into_response()
                }
            }),
        )
        .route(
            RESPONSES,
            post(|Json(body): Json<Value>| async move {
                assert!(body.get("stream_options").is_none());
                event_stream("event: response.completed\ndata: {}\n\n")
            }),
        );
    let upstream = upstream(mock, Duration::from_secs(2), None).await;
    for enabled in [true, false] {
        let gateway = app_with_upstream(upstream.clone().with_chat_stream_usage(enabled));
        for (options, expected) in [
            (
                None,
                if enabled {
                    json!({"include_usage":true})
                } else {
                    Value::Null
                },
            ),
            (
                Some(json!({"include_usage":false})),
                json!({"include_usage":false}),
            ),
            (
                Some(json!({"include_obfuscation":false})),
                if enabled {
                    json!({"include_obfuscation":false,"include_usage":true})
                } else {
                    json!({"include_obfuscation":false})
                },
            ),
        ] {
            let mut request = streaming_payload(CHAT);
            if let Some(options) = options {
                request["stream_options"] = options;
            }
            let response = gateway
                .clone()
                .oneshot(chat_request(request.to_string()))
                .await
                .unwrap();
            let body = to_bytes(response.into_body(), 4096).await.unwrap();
            assert_eq!(body, format!("data: {expected}\n\ndata: [DONE]\n\n"));
        }
        let json = gateway
            .clone()
            .oneshot(chat_request(payload().to_string()))
            .await
            .unwrap();
        assert!(response_json(json).await.get("stream_options").is_none());
        let response = gateway.oneshot(streaming_request(RESPONSES)).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            to_bytes(response.into_body(), 4096).await.unwrap(),
            "event: response.completed\ndata: {}\n\n"
        );
    }
}

#[tokio::test]
async fn slow_upload_uses_the_stricter_upload_limit_before_forwarding() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Router::new().route(
        CHAT,
        post({
            let calls = calls.clone();
            move || async move {
                calls.fetch_add(1, Ordering::Relaxed);
                Json(json!({"ok": true}))
            }
        }),
    );
    let tenant_limits = serde_json::from_value(json!({"max_request_upload_secs": 1})).unwrap();
    let client = ClientAccess::new("allowed".into(), "caller-key", vec![MODEL.into()])
        .unwrap()
        .with_request_upload_limit(NonZeroU32::new(5))
        .with_tenant_request_limits(&tenant_limits);
    let (logs, mut recorded) = mpsc::channel(8);
    let (exchanges, _archives) = mpsc::channel(1);
    let gateway = observed_app(
        upstream(mock, Duration::from_secs(2), None).await,
        AccessControl::new(vec![client]).unwrap(),
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap(),
    );
    let address = serve(gateway.clone()).await;
    let paths = [
        CHAT,
        RESPONSES,
        MESSAGES,
        "/v1/responses/input_tokens",
        "/v1/messages/count_tokens",
    ];
    futures_util::future::join_all(paths.map(|path| async move {
        let mut socket = TcpStream::connect(address).await.unwrap();
        let request = format!("POST {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer caller-key\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n1\r\n{{\r\n");
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        timeout(Duration::from_secs(3), socket.read_to_end(&mut raw)).await.unwrap().unwrap();
        let response = String::from_utf8(raw).unwrap();
        assert!(response.starts_with("HTTP/1.1 408 "), "{path}: {response}");
        let error = if path.starts_with(MESSAGES) {
            r#""type":"invalid_request_error""#
        } else {
            r#""code":"request_upload_timeout""#
        };
        assert!(response.contains(error), "{path}: {response}");
    })).await;
    for _ in paths {
        let rejected = timeout(Duration::from_secs(2), recorded.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rejected["outcome"], "request_upload_timeout");
        assert_eq!(rejected["request_limit"]["metric"], "request_upload_ms");
        assert_eq!(rejected["request_limit"]["limit"], 1000);
        assert!(rejected["request_limit"]["observed"].as_u64().unwrap() >= 1000);
        assert_eq!(rejected["quota_reservation"], false);
        assert_eq!(rejected["upstream_attempts"], json!([]));
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let response = gateway
        .oneshot(chat_request(payload().to_string()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn client_body_limit_applies_to_chunked_requests_and_preserves_authentication() {
    let body = payload().to_string();
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Router::new().route(
        CHAT,
        post({
            let calls = calls.clone();
            move || {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Json(json!({"accepted": true}))
                }
            }
        }),
    );
    let access = AccessControl::new(vec![
        ClientAccess::new("limited".into(), "caller-key", vec![MODEL.into()])
            .unwrap()
            .with_request_limits(NonZeroUsize::new(body.len()), None, Default::default())
            .unwrap(),
        ClientAccess::new("general".into(), "general-key", vec![MODEL.into()]).unwrap(),
    ])
    .unwrap();
    let (logs, mut records) = mpsc::channel(8);
    let (exchanges, _archives) = mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = observed_app(
        upstream(mock, Duration::from_secs(2), None).await,
        access,
        observer,
    );

    let chunked = Body::from_stream(stream::iter([
        Ok::<_, Infallible>(Bytes::from(body.clone())),
        Ok(Bytes::from_static(b" ")),
    ]));
    let response = gateway
        .clone()
        .oneshot(chat_request(chunked))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        response_json(response).await["error"]["code"],
        "request_body_limit_exceeded"
    );
    assert_eq!(
        records.try_recv().unwrap()["request_limit"],
        json!({
            "metric": "body_bytes", "limit": body.len(), "observed": null,
        })
    );

    let default_excess = Request::post(CHAT)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, "Bearer general-key")
        .body(Body::from(" ".repeat(2 * 1024 * 1024 + 1)))
        .unwrap();
    let response = gateway.clone().oneshot(default_excess).await.unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        response_json(response).await["error"]["code"],
        "invalid_json"
    );
    assert_eq!(
        records.try_recv().unwrap()["request_limit"],
        json!({
            "metric": "body_bytes", "limit": 2 * 1024 * 1024, "observed": null,
        })
    );

    let unauthorized = Request::post(CHAT)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.clone() + " "))
        .unwrap();
    assert_eq!(
        gateway
            .clone()
            .oneshot(unauthorized)
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    assert_eq!(
        gateway
            .clone()
            .oneshot(chat_request(body.clone()))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let general = Request::post(CHAT)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, "Bearer general-key")
        .body(Body::from(body + " "))
        .unwrap();
    assert_eq!(
        gateway.oneshot(general).await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn model_body_limits_count_raw_bytes_before_forwarding_generation_and_counting_requests() {
    const OTHER: &str = "wide-model";
    let body =
        json!({"model": MODEL, "input": "你好", "messages": [{"role": "user", "content": "你好"}]})
            .to_string();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut mock = Router::new();
    let routes = [
        (CHAT, CHAT),
        (RESPONSES, RESPONSES),
        (MESSAGES, "/anthropic/v1/messages"),
        ("/v1/responses/input_tokens", "/v1/responses/input_tokens"),
        (
            "/v1/messages/count_tokens",
            "/anthropic/v1/messages/count_tokens",
        ),
    ];
    for (_, upstream_path) in routes {
        let calls = calls.clone();
        mock = mock.route(
            upstream_path,
            post(move || async move {
                calls.fetch_add(1, Ordering::Relaxed);
                Json(json!({"input_tokens": 12}))
            }),
        );
    }
    let address = serve(mock).await;
    let upstream = Upstream::with_models(
        format!("http://{address}/v1").parse().unwrap(),
        Some(format!("http://{address}/anthropic/v1").parse().unwrap()),
        vec![MODEL.into(), OTHER.into()],
        Duration::from_secs(2),
        None,
    )
    .unwrap()
    .with_token_counting(&[Protocol::Responses, Protocol::Messages])
    .unwrap();
    let tenant: TenantRequestLimits = serde_json::from_value(json!({
        "max_request_body_bytes": body.len() + 16,
        "models": {(MODEL): {"max_request_body_bytes": body.len()}}
    }))
    .unwrap();
    let client = ClientAccess::new(
        "client".into(),
        "caller-key",
        vec![MODEL.into(), OTHER.into()],
    )
    .unwrap()
    .with_model_request_body_limits(
        [(MODEL.into(), NonZeroUsize::new(body.len() + 8).unwrap())].into(),
    )
    .unwrap()
    .with_tenant_request_limits(&tenant);
    let (logs, mut records) = mpsc::channel(16);
    let (exchanges, _archives) = mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = observed_app(
        upstream,
        AccessControl::new(vec![client]).unwrap(),
        observer,
    );
    let send = |path, body: Body| {
        gateway.clone().oneshot(
            Request::post(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer caller-key")
                .body(body)
                .unwrap(),
        )
    };
    for (path, _) in routes {
        let chunked = Body::from_stream(stream::iter([
            Ok::<_, Infallible>(Bytes::from(body.clone())),
            Ok(Bytes::from_static(b" ")),
        ]));
        let denied = send(path, chunked).await.unwrap();
        assert_eq!(denied.status(), StatusCode::PAYLOAD_TOO_LARGE, "{path}");
        response_json(denied).await;
        assert_eq!(
            records.try_recv().unwrap()["request_limit"],
            json!({
                "metric": "body_bytes", "limit": body.len(), "observed": body.len() + 1,
            })
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    for (path, _) in routes {
        assert_eq!(
            send(path, Body::from(body.clone())).await.unwrap().status(),
            StatusCode::OK,
            "{path}"
        );
    }
    let larger_other_model = body.replace(MODEL, OTHER) + " ";
    assert_eq!(
        send(CHAT, Body::from(larger_other_model))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::Relaxed), routes.len() + 1);
}

#[tokio::test]
async fn client_output_limit_checks_all_protocols_before_contacting_upstream() {
    let echo = |Json(request): Json<Value>| async move { Json(request) };
    let mock = Router::new()
        .route(CHAT, post(echo))
        .route(RESPONSES, post(echo))
        .route("/anthropic/v1/messages", post(echo));
    let access = AccessControl::new(vec![ClientAccess::new(
        "limited".into(),
        "caller-key",
        vec![MODEL.into()],
    )
    .unwrap()
    .with_request_limits(
        None,
        NonZeroU64::new(128),
        [(MODEL.into(), NonZeroU64::new(64).unwrap())].into(),
    )
    .unwrap()])
    .unwrap();
    let (logs, mut records) = mpsc::channel(24);
    let (exchanges, _archives) = mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = observed_app(
        upstream(mock, Duration::from_secs(2), None).await,
        access,
        observer,
    );
    let send = |path, options: Value| {
        let mut body = if path == RESPONSES {
            json!({"model": MODEL, "input": "hi"})
        } else {
            payload()
        };
        body.as_object_mut()
            .unwrap()
            .extend(options.as_object().unwrap().clone());
        gateway.clone().oneshot(
            generation_request(path)
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
    };

    for (path, field) in [
        (CHAT, "max_tokens"),
        (CHAT, "max_completion_tokens"),
        (RESPONSES, "max_output_tokens"),
        (MESSAGES, "max_tokens"),
    ] {
        let allowed = send(path, json!({(field): 64})).await.unwrap();
        assert_eq!(allowed.status(), StatusCode::OK);
        assert_eq!(response_json(allowed).await[field], 64);
        let denied = send(path, json!({(field): 65, "stream": true}))
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::BAD_REQUEST);
        let error = response_json(denied).await;
        assert_eq!(
            error["error"][if path == MESSAGES { "type" } else { "code" }],
            if path == MESSAGES {
                "invalid_request_error"
            } else {
                "output_token_limit_exceeded"
            }
        );
    }

    for (input, code) in [
        (json!({}), "output_token_limit_required"),
        (json!({"max_tokens": null}), "output_token_limit_required"),
        (json!({"max_tokens": "64"}), "invalid_output_token_limit"),
        (json!({"max_tokens": 0}), "invalid_output_token_limit"),
        (
            json!({"max_tokens": 32, "max_completion_tokens": 32}),
            "invalid_output_token_limit",
        ),
        (
            json!({"max_tokens": 32, "n": 0}),
            "invalid_output_token_limit",
        ),
        (
            json!({"max_tokens": 33, "n": 2}),
            "output_token_limit_exceeded",
        ),
        (
            json!({"max_tokens": u64::MAX, "n": u64::MAX}),
            "output_token_limit_exceeded",
        ),
    ] {
        let response = send(CHAT, input).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response_json(response).await["error"]["code"], code);
    }
    assert_eq!(
        send(CHAT, json!({"max_tokens": 32, "n": 2}))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let observations: Vec<_> = std::iter::from_fn(|| records.try_recv().ok())
        .map(|record| record["request_limit"].clone())
        .filter(|details| !details.is_null())
        .collect();
    let largest = u128::from(u64::MAX) * u128::from(u64::MAX);
    let detail =
        |observed: Value| json!({"metric": "output_tokens", "limit": 64, "observed": observed});
    assert_eq!(
        observations,
        [
            detail(json!(65)),
            detail(json!(65)),
            detail(json!(65)),
            detail(json!(65)),
            detail(Value::Null),
            detail(Value::Null),
            detail(Value::Null),
            detail(Value::Null),
            detail(Value::Null),
            detail(Value::Null),
            detail(json!(66)),
            detail(json!(largest.to_string())),
        ]
    );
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
    let gateway = gateway(mock, Duration::from_millis(100), None).await;
    for request in [chat_request(payload().to_string()), streaming_request(CHAT)] {
        let response = gateway.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(
            response_json(response).await["error"]["code"],
            "upstream_timeout"
        );
    }
}

#[tokio::test]
async fn rejects_invalid_requests_before_forwarding() {
    let gateway = gateway(Router::new(), Duration::from_secs(2), None).await;

    let mut unknown_model = payload();
    unknown_model["model"] = json!("other-model");
    let mut invalid_stream = payload();
    invalid_stream["stream"] = json!("true");
    let mut empty_messages = payload();
    empty_messages["messages"] = json!([]);

    for (input, status, code) in [
        (
            unknown_model.to_string(),
            StatusCode::NOT_FOUND,
            "model_not_found",
        ),
        (
            invalid_stream.to_string(),
            StatusCode::BAD_REQUEST,
            "invalid_stream",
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

#[tokio::test]
async fn forwards_native_sse_through_the_terminal_event_for_all_routes() {
    for (route, upstream_route, wire) in [
        (CHAT, CHAT, "data: {\"chunk\":1}\n\ndata: [DONE]\n\n"),
        (
            RESPONSES,
            RESPONSES,
            "event: response.created\ndata: {}\n\nevent: response.completed\ndata: {}\n\n",
        ),
        (
            MESSAGES,
            "/anthropic/v1/messages",
            "event: message_start\r\ndata: {}\r\n\r\nevent: message_stop\r\ndata: {}\r\n\r\n",
        ),
    ] {
        let mock = Router::new().route(
            upstream_route,
            post(
                move |headers: HeaderMap, Json(request): Json<Value>| async move {
                    assert_eq!(
                        headers[header::ACCEPT],
                        "text/event-stream, application/json"
                    );
                    assert_eq!(request, streaming_payload(route));
                    let chunks = stream::iter([Ok::<_, Infallible>(Bytes::from(format!(
                        "{wire}: trailing heartbeat\n\n"
                    )))])
                    .chain(stream::pending());
                    event_stream(Body::from_stream(chunks))
                },
            ),
        );
        let response = gateway(mock, Duration::from_secs(10), None)
            .await
            .oneshot(streaming_request(route))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/event-stream; charset=utf-8"
        );
        assert_eq!(
            timeout(Duration::from_secs(1), to_bytes(response.into_body(), 4096))
                .await
                .unwrap()
                .unwrap(),
            wire
        );
    }
}

#[tokio::test]
async fn sends_first_event_while_upstream_is_open_and_cancels_on_client_disconnect() {
    struct OnDrop(mpsc::UnboundedSender<()>);

    impl Drop for OnDrop {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }

    let (dropped, mut disconnect) = mpsc::unbounded_channel();
    let mock = Router::new().route(
        CHAT,
        post(move || async move {
            let guard = OnDrop(dropped);
            let tail = async move {
                let _guard = guard;
                pending::<Result<Bytes, Infallible>>().await
            };
            let chunks = stream::iter([Ok::<_, Infallible>(Bytes::from_static(
                FIRST_CHAT_EVENT.as_bytes(),
            ))])
            .chain(stream::once(tail));
            event_stream(Body::from_stream(chunks))
        }),
    );
    let gateway = gateway(mock, Duration::from_secs(10), None).await;
    let address = serve(gateway).await;
    let client = reqwest::Client::new();
    let mut response = client
        .post(format!("http://{address}{CHAT}"))
        .json(&streaming_payload(CHAT))
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.chunk().await.unwrap().unwrap(), FIRST_CHAT_EVENT);
    drop(response);
    assert_eq!(
        timeout(Duration::from_secs(2), disconnect.recv())
            .await
            .unwrap(),
        Some(())
    );
}

#[tokio::test]
async fn reports_early_upstream_eof_after_forwarding_available_events() {
    let mock = Router::new().route(CHAT, post(|| async { event_stream(FIRST_CHAT_EVENT) }));
    let response = gateway(mock, Duration::from_secs(2), None)
        .await
        .oneshot(streaming_request(CHAT))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    assert_eq!(body.next().await.unwrap().unwrap(), FIRST_CHAT_EVENT);
    assert!(body
        .next()
        .await
        .unwrap()
        .unwrap_err()
        .to_string()
        .contains("before a terminal event"));
}

#[tokio::test]
async fn times_out_an_idle_sse_body() {
    let mock = Router::new().route(
        CHAT,
        post(|| async {
            let chunks = stream::iter([Ok::<_, Infallible>(Bytes::from_static(
                FIRST_CHAT_EVENT.as_bytes(),
            ))])
            .chain(stream::pending());
            event_stream(Body::from_stream(chunks))
        }),
    );
    let response = gateway(mock, Duration::from_millis(250), None)
        .await
        .oneshot(streaming_request(CHAT))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    assert_eq!(body.next().await.unwrap().unwrap(), FIRST_CHAT_EVENT);
    let failure = timeout(Duration::from_secs(2), body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(failure.to_string().contains("SSE read timed out"));
}

#[tokio::test]
async fn active_sse_can_outlast_the_configured_read_timeout() {
    const EVENTS: [&str; 3] = [FIRST_CHAT_EVENT, ": heartbeat\n\n", "data: [DONE]\n\n"];
    let mock = Router::new().route(
        CHAT,
        post(|| async {
            let chunks =
                stream::iter(EVENTS.into_iter().enumerate()).then(|(index, event)| async move {
                    if index > 0 {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                    }
                    Ok::<_, Infallible>(Bytes::from_static(event.as_bytes()))
                });
            event_stream(Body::from_stream(chunks))
        }),
    );
    let response = gateway(mock, Duration::from_millis(500), None)
        .await
        .oneshot(streaming_request(CHAT))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(response.into_body(), 4096).await.unwrap(),
        EVENTS.concat()
    );
}

#[tokio::test]
async fn preserves_json_errors_before_an_sse_response_starts() {
    let mock = Router::new().route(
        CHAT,
        post(|| async {
            (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({"error": {"code": "rate_limit_exceeded"}})),
            )
        }),
    );
    let response = gateway(mock, Duration::from_secs(2), None)
        .await
        .oneshot(streaming_request(CHAT))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        response_json(response).await["error"]["code"],
        "rate_limit_exceeded"
    );
}

#[tokio::test]
async fn rejects_missing_or_invalid_gateway_keys_without_contacting_upstream() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Router::new().fallback({
        let calls = Arc::clone(&calls);
        move || async move {
            calls.fetch_add(1, Ordering::Relaxed);
            Json(json!({"unexpected": true}))
        }
    });
    let gateway = protected_gateway(mock).await;

    let health = gateway
        .clone()
        .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);

    for (method, route) in [
        ("GET", "/v1/models"),
        ("POST", CHAT),
        ("POST", RESPONSES),
        ("POST", MESSAGES),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(route)
            .body(Body::empty())
            .unwrap();
        let response = gateway.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{route}");
        assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Bearer");
        let body = response_json(response).await;
        if route == MESSAGES {
            assert_eq!(body["error"]["type"], "authentication_error");
        } else {
            assert_eq!(body["error"]["code"], "invalid_api_key");
        }
    }
    let request = Request::post(CHAT)
        .header(header::AUTHORIZATION, "Bearer upstream-key")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload().to_string()))
        .unwrap();
    assert_eq!(
        gateway.oneshot(request).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn filters_model_listing_and_blocks_unauthorized_generation() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Router::new().fallback({
        let calls = Arc::clone(&calls);
        move || async move {
            calls.fetch_add(1, Ordering::Relaxed);
            Json(json!({"unexpected": true}))
        }
    });
    let gateway = protected_gateway(mock).await;

    for (key, expected) in [("caller-key", 1), ("restricted-key", 0)] {
        let request = Request::get("/v1/models")
            .header(header::AUTHORIZATION, format!("bEaReR {key}"))
            .body(Body::empty())
            .unwrap();
        let response = gateway.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response_json(response).await["data"]
                .as_array()
                .unwrap()
                .len(),
            expected
        );
    }

    for route in [CHAT, RESPONSES, MESSAGES] {
        let request = Request::post(route)
            .header(header::AUTHORIZATION, "Bearer restricted-key")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(streaming_payload(route).to_string()))
            .unwrap();
        let response = gateway.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{route}");
        let body = response_json(response).await;
        if route == MESSAGES {
            assert_eq!(body["error"]["type"], "permission_error");
        } else {
            assert_eq!(body["error"]["code"], "model_access_denied");
        }
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn accepts_native_client_credentials_and_sends_only_upstream_credentials() {
    let mock = Router::new()
        .route(
            CHAT,
            post(|headers: HeaderMap| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer upstream-key");
                Json(json!({"object": "chat.completion"}))
            }),
        )
        .route(
            RESPONSES,
            post(|headers: HeaderMap| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer upstream-key");
                event_stream("event: response.completed\ndata: {}\n\n")
            }),
        )
        .route(
            "/anthropic/v1/messages",
            post(|headers: HeaderMap| async move {
                assert_eq!(headers["x-api-key"], "upstream-key");
                assert!(!headers.contains_key(header::AUTHORIZATION));
                Json(json!({"type": "message"}))
            }),
        );
    let gateway = protected_gateway(mock).await;

    let chat = gateway
        .clone()
        .oneshot(chat_request(payload().to_string()))
        .await
        .unwrap();
    assert_eq!(chat.status(), StatusCode::OK);
    let responses = gateway
        .clone()
        .oneshot(streaming_request(RESPONSES))
        .await
        .unwrap();
    assert_eq!(responses.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(responses.into_body(), 4096).await.unwrap(),
        "event: response.completed\ndata: {}\n\n"
    );
    let request = Request::post(MESSAGES)
        .header("x-api-key", "caller-key")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload().to_string()))
        .unwrap();
    let messages = gateway.oneshot(request).await.unwrap();
    assert_eq!(messages.status(), StatusCode::OK);
    assert_eq!(response_json(messages).await["type"], "message");
}
