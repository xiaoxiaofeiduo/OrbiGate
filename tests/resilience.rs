use std::{
    fs,
    num::{NonZeroU32, NonZeroUsize},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{
    body::{to_bytes, Body, Bytes},
    http::{header, Request, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use futures_util::{stream, StreamExt};
use orbigate::{
    routed_app, AccessControl, ArchiveConfig, ClientAccess, ClientLimits, Observer,
    PersistenceSinks, Protocol, ResiliencePolicy, TenantRequestLimits, TrafficRegistry, Upstream,
    UpstreamInstance, UpstreamPool,
};
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

const CHAT: &str = "/v1/chat/completions";
const FIRST_EVENT: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n";

async fn instance(name: &str, router: Router) -> UpstreamInstance {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    UpstreamInstance {
        name: name.into(),
        upstream: Upstream::new(
            format!("http://{address}/v1").parse().unwrap(),
            None,
            "example".into(),
            Duration::from_secs(3),
            None,
        )
        .unwrap(),
        protocols: vec![Protocol::ChatCompletions],
    }
}

fn gateway(
    upstreams: Vec<UpstreamInstance>,
    limits: ClientLimits,
    policy: ResiliencePolicy,
    observer: Observer,
) -> Router {
    let pool = UpstreamPool::new(upstreams)
        .unwrap()
        .with_resilience(policy);
    let clients = vec![
        ClientAccess::new("limited".into(), "limited-key", vec!["example".into()])
            .unwrap()
            .with_limits(limits)
            .unwrap(),
        ClientAccess::new("other".into(), "other-key", vec!["example".into()]).unwrap(),
    ];
    routed_app(pool, AccessControl::new(clients).unwrap(), observer)
}

async fn send(gateway: &Router, client: &str, streaming: bool) -> Response {
    let request = Request::post(CHAT)
        .header(header::AUTHORIZATION, format!("Bearer {client}-key"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"model":"example","messages":[{}],"stream":streaming}).to_string(),
        ))
        .unwrap();
    gateway.clone().oneshot(request).await.unwrap()
}

async fn json_body(response: Response) -> Value {
    serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap()
}

#[tokio::test]
async fn rate_limits_one_client_and_recovers_in_the_next_window() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Router::new().route(
        CHAT,
        post({
            let calls = calls.clone();
            move || async move {
                calls.fetch_add(1, Ordering::Relaxed);
                Json(json!({"ok":true}))
            }
        }),
    );
    let upstream = instance("backend", mock).await;
    let gateway = gateway(
        vec![upstream],
        ClientLimits {
            requests_per_second: NonZeroU32::new(1),
            ..Default::default()
        },
        ResiliencePolicy::default(),
        Observer::new(None).unwrap(),
    );
    assert_eq!(
        send(&gateway, "limited", false).await.status(),
        StatusCode::OK
    );
    let blocked = send(&gateway, "limited", false).await;
    assert_eq!(blocked.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(blocked.headers()[header::RETRY_AFTER], "1");
    assert_eq!(
        json_body(blocked).await["error"]["code"],
        "rate_limit_exceeded"
    );
    assert_eq!(
        send(&gateway, "other", false).await.status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    tokio::time::sleep(Duration::from_millis(1050)).await;
    assert_eq!(
        send(&gateway, "limited", false).await.status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn streaming_holds_concurrency_until_client_disconnect() {
    let mock = Router::new().route(
        CHAT,
        post(|| async {
            let chunks = stream::iter([Ok::<_, std::convert::Infallible>(Bytes::from_static(
                FIRST_EVENT.as_bytes(),
            ))])
            .chain(stream::pending());
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(chunks),
            )
        }),
    );
    let upstream = instance("backend", mock).await;
    let gateway = gateway(
        vec![upstream],
        ClientLimits {
            max_concurrent_requests: NonZeroUsize::new(1),
            ..Default::default()
        },
        ResiliencePolicy::default(),
        Observer::new(None).unwrap(),
    );
    let response = send(&gateway, "limited", true).await;
    let mut body = response.into_body().into_data_stream();
    assert_eq!(body.next().await.unwrap().unwrap(), FIRST_EVENT);
    let blocked = send(&gateway, "limited", true).await;
    assert_eq!(blocked.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        json_body(blocked).await["error"]["code"],
        "concurrency_limit_exceeded"
    );
    drop(body);
    assert_eq!(
        send(&gateway, "limited", true).await.status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn upstream_capacity_shares_protocol_slots_and_skips_busy_instances_before_attempts() {
    let mut primary = instance(
        "primary",
        Router::new()
            .route(
                CHAT,
                post(|Json(body): Json<Value>| async move {
                    if body["stream"] != true {
                        return Json(json!({"backend":"primary"})).into_response();
                    }
                    let chunks = stream::iter([Ok::<_, std::convert::Infallible>(
                        Bytes::from_static(FIRST_EVENT.as_bytes()),
                    )])
                    .chain(stream::pending());
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(chunks),
                    )
                        .into_response()
                }),
            )
            .route(
                "/v1/responses",
                post(|| async { Json(json!({"backend":"primary"})) }),
            ),
    )
    .await;
    primary.protocols.push(Protocol::Responses);
    primary.upstream = primary
        .upstream
        .with_max_concurrent_requests(NonZeroUsize::MIN);
    let mut backup = instance(
        "backup",
        Router::new().route(CHAT, post(|| async { Json(json!({"backend":"backup"})) })),
    )
    .await;
    backup.upstream = backup.upstream.with_priority(10);
    let pool = UpstreamPool::new(vec![primary, backup]).unwrap();
    let limited = ClientAccess::new("limited".into(), "limited-key", vec!["example".into()])
        .unwrap()
        .with_model_upstreams([("example".into(), vec!["primary".into()])].into())
        .unwrap();
    let other = ClientAccess::new("other".into(), "other-key", vec!["example".into()]).unwrap();
    let (logs, mut records) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let gateway = routed_app(
        pool,
        AccessControl::new(vec![limited, other]).unwrap(),
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap(),
    );
    let response = send(&gateway, "limited", true).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut held = response.into_body().into_data_stream();
    assert_eq!(held.next().await.unwrap().unwrap(), FIRST_EVENT);

    let other_protocol = Request::post("/v1/responses")
        .header(header::AUTHORIZATION, "Bearer limited-key")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"model":"example","input":"verify capacity"}).to_string(),
        ))
        .unwrap();
    let blocked = gateway.clone().oneshot(other_protocol).await.unwrap();
    assert_eq!(blocked.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(blocked.headers()[header::RETRY_AFTER], "1");
    assert_eq!(json_body(blocked).await["error"]["code"], "upstreams_busy");
    let blocked = records.try_recv().unwrap();
    let skip = json!([{"upstream":"primary", "reason":"concurrency"}]);
    assert_eq!(blocked["upstream_skips"], skip);
    assert_eq!(blocked["upstream_attempts"], json!([]));
    assert_eq!(
        json_body(send(&gateway, "other", false).await).await["backend"],
        "backup"
    );
    let served = records.try_recv().unwrap();
    assert_eq!(served["upstream_skips"], skip);
    assert_eq!(served["upstream_attempts"][0]["upstream"], "backup");
    assert_eq!(served["outcome"], "success");
    drop(held);
    assert_eq!(
        json_body(send(&gateway, "limited", false).await).await["backend"],
        "primary"
    );
}

#[tokio::test]
async fn pausing_an_upstream_blocks_old_routers_and_preserves_live_streams() {
    let backend = instance(
        "backend",
        Router::new().route(
            CHAT,
            post(|Json(body): Json<Value>| async move {
                if body["stream"] != true {
                    return Json(json!({"backend":"backend"})).into_response();
                }
                let chunks = stream::iter([Ok::<_, std::convert::Infallible>(Bytes::from_static(
                    FIRST_EVENT.as_bytes(),
                ))])
                .chain(stream::pending());
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from_stream(chunks),
                )
                    .into_response()
            }),
        ),
    )
    .await;
    let make_pool = |paused, registry: &mut TrafficRegistry| {
        UpstreamPool::new(vec![UpstreamInstance {
            name: backend.name.clone(),
            upstream: backend.upstream.clone().with_suspension(paused),
            protocols: backend.protocols.clone(),
        }])
        .unwrap()
        .with_traffic_registry(registry)
    };
    let router = |pool| {
        let client =
            ClientAccess::new("limited".into(), "limited-key", vec!["example".into()]).unwrap();
        routed_app(
            pool,
            AccessControl::new(vec![client]).unwrap(),
            Observer::new(None).unwrap(),
        )
    };
    let mut registry = TrafficRegistry::default();
    let old_router = router(make_pool(false, &mut registry));
    let response = send(&old_router, "limited", true).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    assert_eq!(body.next().await.unwrap().unwrap(), FIRST_EVENT);

    let paused = make_pool(true, &mut registry);
    let paused_router = router(paused.clone());
    for gateway in [&old_router, &paused_router] {
        let blocked = send(gateway, "limited", false).await;
        assert_eq!(blocked.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(!blocked.headers().contains_key(header::RETRY_AFTER));
        assert_eq!(
            json_body(blocked).await["error"]["code"],
            "upstreams_paused"
        );
    }
    let live = serde_json::to_value(paused.health_snapshot()).unwrap();
    assert_eq!(live["instances"][0]["suspended"], true);
    assert_eq!(live["instances"][0]["active_requests"], 1);
    drop(body);
    let live = serde_json::to_value(paused.health_snapshot()).unwrap();
    assert_eq!(live["instances"][0]["active_requests"], 0);

    let resumed = router(make_pool(false, &mut registry));
    assert_eq!(
        json_body(send(&resumed, "limited", false).await).await["backend"],
        "backend"
    );
}

#[tokio::test]
async fn stream_first_output_limit_expires_on_heartbeats_and_releases_admission() {
    let mock = Router::new().route(CHAT, post(|Json(body): Json<Value>| async move {
        if body["stream"] != true {
            return Json(json!({"ok":true})).into_response();
        }
        let chunks = match body["messages"][0]["content"].as_str() {
            Some("headers") => {
                tokio::time::sleep(Duration::from_secs(2)).await;
                stream::once(async { Ok::<_, std::convert::Infallible>(Bytes::from_static(FIRST_EVENT.as_bytes())) }).boxed()
            }
            Some("tool") => stream::iter([Ok(Bytes::from_static(
                b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call-1\"}]}}]}\n\n",
            ))]).chain(stream::once(async {
                tokio::time::sleep(Duration::from_millis(1200)).await;
                Ok(Bytes::from_static(b"data: [DONE]\n\n"))
            })).boxed(),
            _ => stream::iter([Ok(Bytes::from_static(
                b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n",
            ))]).chain(stream::unfold((), |()| async {
                tokio::time::sleep(Duration::from_millis(60)).await;
                Some((Ok(Bytes::from_static(b": still waiting\n\n")), ()))
            })).boxed(),
        };
        ([(header::CONTENT_TYPE, "text/event-stream")], Body::from_stream(chunks)).into_response()
    }));
    let pool = UpstreamPool::new(vec![instance("backend", mock).await])
        .unwrap()
        .with_resilience(ResiliencePolicy {
            consecutive_failures: NonZeroU32::new(1),
            ..Default::default()
        });
    let client = ClientAccess::new("limited".into(), "limited-key", vec!["example".into()])
        .unwrap()
        .with_limits(ClientLimits {
            max_concurrent_requests: NonZeroUsize::new(1),
            ..Default::default()
        })
        .unwrap()
        .with_stream_first_output_limits(NonZeroU32::new(3), Default::default())
        .unwrap()
        .with_tenant_request_limits(
            &serde_json::from_value(json!({
                "models": {"example": {"max_stream_first_output_secs": 1}},
            }))
            .unwrap(),
        );
    let (logs, mut records) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = routed_app(pool, AccessControl::new(vec![client]).unwrap(), observer);
    let streamed = |prompt: &str| {
        gateway.clone().oneshot(
            Request::post(CHAT).header(header::AUTHORIZATION, "Bearer limited-key")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({"model":"example","messages":[{"role":"user","content":prompt}],"stream":true}).to_string()))
                .unwrap(),
        )
    };
    let pre_headers = streamed("headers").await.unwrap();
    assert_eq!(pre_headers.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        json_body(pre_headers).await["error"]["code"],
        "stream_first_output_timeout"
    );

    let response = streamed("heartbeat").await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    assert!(stream.next().await.unwrap().is_ok());
    assert_eq!(
        send(&gateway, "limited", false).await.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    let error = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Err(error) = stream
                .next()
                .await
                .expect("first output timeout must end the body")
            {
                break error;
            }
        }
    })
    .await
    .unwrap();
    assert!(error
        .to_string()
        .contains("configured first output timeout"));
    drop(stream);
    assert_eq!(
        send(&gateway, "limited", false).await.status(),
        StatusCode::OK
    );

    let tool_output = streamed("tool").await.unwrap();
    let body = to_bytes(tool_output.into_body(), 4096).await.unwrap();
    assert!(body.ends_with(b"data: [DONE]\n\n"));
    let logged = std::iter::from_fn(|| records.try_recv().ok())
        .filter(|record| record["outcome"] == "stream_first_output_timeout")
        .inspect(|record| {
            assert_eq!(record["request_limit"]["metric"], "stream_first_output_ms");
            assert_eq!(record["request_limit"]["limit"], 1000);
            assert!(record["request_limit"]["observed"].as_u64().unwrap() >= 1000);
        })
        .count();
    assert_eq!(logged, 2);
}

#[tokio::test]
async fn stream_response_byte_limit_counts_heartbeats_and_preserves_terminal_events() {
    const DONE: &str = "data: [DONE]\n\n";
    let cap = (FIRST_EVENT.len() + DONE.len()) as u32;
    let mock = Router::new().route(
        CHAT,
        post(|Json(body): Json<Value>| async move {
            if body["stream"] != true {
                return Json(json!({"ok":true})).into_response();
            }
            let ending = if body["messages"][0]["content"] == "oversize" {
                ": heartbeat beyond the byte limit\n\ndata: [DONE]\n\n"
            } else {
                "data: [DONE]\n\n: bytes after the terminal event\n\n"
            };
            let chunks = stream::iter([FIRST_EVENT, ending]).map(|event| {
                Ok::<_, std::convert::Infallible>(Bytes::from_static(event.as_bytes()))
            });
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(chunks),
            )
                .into_response()
        }),
    );
    let pool = UpstreamPool::new(vec![instance("backend", mock).await])
        .unwrap()
        .with_resilience(ResiliencePolicy {
            consecutive_failures: NonZeroU32::new(1),
            ..Default::default()
        });
    let tenant: TenantRequestLimits = serde_json::from_value(json!({
        "max_stream_response_bytes": cap + 20,
        "models": {"example": {"max_stream_response_bytes": cap}},
    }))
    .unwrap();
    let client = ClientAccess::new("limited".into(), "limited-key", vec!["example".into()])
        .unwrap()
        .with_limits(ClientLimits {
            max_concurrent_requests: NonZeroUsize::new(1),
            ..Default::default()
        })
        .unwrap()
        .with_stream_response_limits(
            NonZeroU32::new(cap + 40),
            [("example".into(), NonZeroU32::new(cap + 10).unwrap())].into(),
        )
        .unwrap()
        .with_tenant_request_limits(&tenant);
    let (logs, mut records) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = routed_app(pool, AccessControl::new(vec![client]).unwrap(), observer);

    let request = Request::post(CHAT)
        .header(header::AUTHORIZATION, "Bearer limited-key")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"model":"example","messages":[{"role":"user","content":"oversize"}],"stream":true}"#))
        .unwrap();
    let response = gateway.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut chunks = response.into_body().into_data_stream();
    let mut received = Vec::new();
    let error = loop {
        match chunks
            .next()
            .await
            .expect("SSE byte limit must fail the body")
        {
            Ok(bytes) => received.extend_from_slice(&bytes),
            Err(error) => break error,
        }
    };
    assert!(error.to_string().contains("configured byte limit"));
    assert_eq!(received.len(), cap as usize);
    assert!(received.starts_with(FIRST_EVENT.as_bytes()));
    drop(chunks);

    let log = records.try_recv().unwrap();
    assert_eq!(log["outcome"], "stream_response_limit_exceeded");
    assert_eq!(log["request_limit"]["metric"], "stream_response_bytes");
    assert_eq!(log["request_limit"]["limit"], cap);
    assert!(log["request_limit"]["observed"].as_u64().unwrap() > u64::from(cap));
    assert_eq!(log["usage_final"], false);

    let normal = send(&gateway, "limited", true).await;
    let body = to_bytes(normal.into_body(), 4096).await.unwrap();
    assert_eq!(body, format!("{FIRST_EVENT}{DONE}"));
    let json = send(&gateway, "limited", false).await;
    assert_eq!(json_body(json).await, json!({"ok":true}));
}

#[tokio::test]
async fn stream_output_idle_limit_ignores_heartbeats_and_restarts_on_new_output() {
    let mock = Router::new().route(
        CHAT,
        post(|Json(body): Json<Value>| async move {
            if body["stream"] != true {
                return Json(json!({"ok":true})).into_response();
            }
            let chunks = if body["messages"][0]["content"] == "progress" {
                stream::iter([Ok::<_, std::convert::Infallible>(Bytes::from_static(
                    b": start\n\n",
                ))])
                .chain(
                    stream::iter([
                        (1150, FIRST_EVENT),
                        (600, FIRST_EVENT),
                        (600, "data: [DONE]\n\n"),
                    ])
                    .then(|(wait, event)| async move {
                        tokio::time::sleep(Duration::from_millis(wait)).await;
                        Ok(Bytes::from_static(event.as_bytes()))
                    }),
                )
                .boxed()
            } else {
                stream::iter([Ok(Bytes::from_static(FIRST_EVENT.as_bytes()))])
                    .chain(stream::unfold((), |()| async {
                        tokio::time::sleep(Duration::from_millis(70)).await;
                        Some((Ok(Bytes::from_static(b": heartbeat\n\n")), ()))
                    }))
                    .boxed()
            };
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(chunks),
            )
                .into_response()
        }),
    );
    let pool = UpstreamPool::new(vec![instance("backend", mock).await])
        .unwrap()
        .with_resilience(ResiliencePolicy {
            consecutive_failures: NonZeroU32::new(1),
            ..Default::default()
        });
    let limits =
        serde_json::from_value(json!({"models":{"example":{"max_stream_output_idle_secs":1}}}))
            .unwrap();
    let client = ClientAccess::new("limited".into(), "limited-key", vec!["example".into()])
        .unwrap()
        .with_limits(ClientLimits {
            max_concurrent_requests: NonZeroUsize::new(1),
            ..Default::default()
        })
        .unwrap()
        .with_stream_output_idle_limits(NonZeroU32::new(3), Default::default())
        .unwrap()
        .with_tenant_request_limits(&limits);
    let (logs, mut records) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = routed_app(pool, AccessControl::new(vec![client]).unwrap(), observer);

    let response = send(&gateway, "limited", true).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut chunks = response.into_body().into_data_stream();
    assert_eq!(chunks.next().await.unwrap().unwrap(), FIRST_EVENT);
    assert_eq!(
        send(&gateway, "limited", false).await.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    let error = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Err(error) = chunks
                .next()
                .await
                .expect("output idle timeout must end the body")
            {
                break error;
            }
        }
    })
    .await
    .unwrap();
    assert!(error.to_string().contains("configured output idle timeout"));
    drop(chunks);
    assert_eq!(
        send(&gateway, "limited", false).await.status(),
        StatusCode::OK
    );
    let log = std::iter::from_fn(|| records.try_recv().ok())
        .find(|log| log["outcome"] == "stream_output_idle_timeout")
        .unwrap();
    assert_eq!(log["request_limit"]["metric"], "stream_output_idle_ms");
    assert_eq!(log["request_limit"]["limit"], 1000);
    assert!(log["request_limit"]["observed"].as_u64().unwrap() >= 1000);

    let request = Request::post(CHAT).header(header::AUTHORIZATION, "Bearer limited-key")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"model":"example","messages":[{"role":"user","content":"progress"}],"stream":true}"#)).unwrap();
    let progressed = gateway.oneshot(request).await.unwrap();
    let body = to_bytes(progressed.into_body(), 4096).await.unwrap();
    assert!(body.ends_with(b"data: [DONE]\n\n"));
}

#[tokio::test]
async fn stream_duration_limits_bound_active_streams_without_ejecting_the_upstream() {
    let mock = Router::new().route(
        CHAT,
        post(|Json(request): Json<Value>| async move {
            if request["stream"] != true {
                return Json(json!({"ok": true})).into_response();
            }
            if request["messages"][0]["content"] == "slow headers" {
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            let chunks = stream::unfold((), |()| async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Some((
                    Ok::<_, std::convert::Infallible>(Bytes::from_static(FIRST_EVENT.as_bytes())),
                    (),
                ))
            });
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(chunks),
            )
                .into_response()
        }),
    );
    let pool = UpstreamPool::new(vec![instance("backend", mock).await])
        .unwrap()
        .with_resilience(ResiliencePolicy {
            consecutive_failures: NonZeroU32::new(1),
            ..Default::default()
        });
    let limited = ClientAccess::new("limited".into(), "limited-key", vec!["example".into()])
        .unwrap()
        .with_limits(ClientLimits {
            max_concurrent_requests: NonZeroUsize::new(1),
            ..Default::default()
        })
        .unwrap()
        .with_stream_duration_limits(NonZeroU32::new(3), Default::default())
        .unwrap()
        .with_tenant_request_limits(
            &serde_json::from_value(json!({
                "models": {"example": {"max_stream_duration_secs": 1}},
            }))
            .unwrap(),
        );
    let (logs, mut records) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = routed_app(pool, AccessControl::new(vec![limited]).unwrap(), observer);

    let response = send(&gateway, "limited", true).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    assert_eq!(body.next().await.unwrap().unwrap(), FIRST_EVENT);
    assert_eq!(
        send(&gateway, "limited", false).await.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match body.next().await {
                Some(Ok(_)) => {}
                Some(Err(error)) => {
                    assert!(error.to_string().contains("configured duration limit"));
                    break;
                }
                None => panic!("missing duration limit error"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        send(&gateway, "limited", false).await.status(),
        StatusCode::OK
    );
    drop(body);

    let slow = Request::post(CHAT)
        .header(header::AUTHORIZATION, "Bearer limited-key")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({
            "model": "example", "stream": true, "messages": [{"role": "user", "content": "slow headers"}]
        }).to_string()))
        .unwrap();
    let response = gateway.clone().oneshot(slow).await.unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        json_body(response).await["error"]["code"],
        "stream_duration_exceeded"
    );
    assert_eq!(
        send(&gateway, "limited", false).await.status(),
        StatusCode::OK
    );
    let expired: Vec<_> = std::iter::from_fn(|| records.try_recv().ok())
        .filter(|record| record["outcome"] == "stream_duration_exceeded")
        .collect();
    assert_eq!(expired.len(), 2);
    for record in &expired {
        assert_eq!(record["request_limit"]["metric"], "stream_duration_ms");
        assert_eq!(record["request_limit"]["limit"], 1000);
        assert!(record["request_limit"]["observed"].as_u64().unwrap() >= 1000);
    }
    assert_eq!(expired[0]["status"], 200);
    assert_eq!(expired[0]["usage_final"], false);
    assert_eq!(expired[1]["status"], 504);
}

#[tokio::test]
async fn json_response_cap_stops_reads_without_ejecting_or_retaining_concurrency() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Router::new().route(
        CHAT,
        post({
            let calls = calls.clone();
            move || async move {
                let call = calls.fetch_add(1, Ordering::Relaxed);
                if call >= 2 {
                    return (
                        StatusCode::TOO_MANY_REQUESTS,
                        [(header::RETRY_AFTER, "7")],
                        Json(json!({"error": "upstream limit"})),
                    )
                        .into_response();
                }
                let tail = if call == 0 {
                    b":123}".as_slice()
                } else {
                    b":1}".as_slice()
                };
                let body = Body::from_stream(stream::iter(
                    [Bytes::from_static(br#"{"ok""#), Bytes::from_static(tail)]
                        .map(Ok::<_, std::convert::Infallible>),
                ));
                ([(header::CONTENT_TYPE, "application/json")], body).into_response()
            }
        }),
    );
    let mut target = instance("backend", mock).await;
    target.upstream = target
        .upstream
        .with_max_concurrent_requests(NonZeroUsize::MIN);
    let pool = UpstreamPool::new(vec![target])
        .unwrap()
        .with_resilience(ResiliencePolicy {
            consecutive_failures: Some(NonZeroU32::MIN),
            ..Default::default()
        });
    let client = ClientAccess::new("limited".into(), "limited-key", vec!["example".into()])
        .unwrap()
        .with_limits(ClientLimits {
            max_concurrent_requests: Some(NonZeroUsize::MIN),
            ..Default::default()
        })
        .unwrap()
        .with_json_response_limits(NonZeroU32::new(8), Default::default())
        .unwrap();
    let gateway = routed_app(
        pool,
        AccessControl::new(vec![client]).unwrap(),
        Observer::new(None).unwrap(),
    );

    let rejected = send(&gateway, "limited", false).await;
    assert_eq!(rejected.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        json_body(rejected).await["error"]["code"],
        "json_response_limit_exceeded"
    );

    let accepted = send(&gateway, "limited", false).await;
    assert_eq!(accepted.status(), StatusCode::OK);
    assert_eq!(json_body(accepted).await, json!({"ok": 1}));

    let limited = send(&gateway, "limited", false).await;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.headers()[header::RETRY_AFTER], "7");
    assert_eq!(json_body(limited).await, json!({"error": "upstream limit"}));
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn json_duration_counts_fallback_and_response_reads_without_ejecting_the_backup() {
    let primary = Router::new().route(
        CHAT,
        post(|| async {
            tokio::time::sleep(Duration::from_millis(600)).await;
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"retry": true})),
            )
        }),
    );
    let backup = Router::new().route(
        CHAT,
        post(|Json(request): Json<Value>| async move {
            let slow = request["messages"][0]["content"] == "slow body";
            let chunks = stream::iter([Ok::<_, std::convert::Infallible>(Bytes::from_static(
                b"{",
            ))])
            .chain(stream::once(async move {
                if slow {
                    tokio::time::sleep(Duration::from_millis(750)).await;
                }
                Ok(Bytes::from_static(br#""backup":true}"#))
            }));
            (
                [(header::CONTENT_TYPE, "application/json")],
                Body::from_stream(chunks),
            )
        }),
    );
    let primary = instance("primary", primary).await;
    let mut backup = instance("backup", backup).await;
    backup.upstream = backup
        .upstream
        .with_priority(10)
        .with_max_concurrent_requests(NonZeroUsize::MIN);
    let pool = UpstreamPool::new(vec![primary, backup])
        .unwrap()
        .with_resilience(ResiliencePolicy {
            max_attempts: NonZeroUsize::new(2).unwrap(),
            consecutive_failures: NonZeroU32::new(1),
            ..Default::default()
        });
    let client = ClientAccess::new("limited".into(), "limited-key", vec!["example".into()])
        .unwrap()
        .with_limits(ClientLimits {
            max_concurrent_requests: Some(NonZeroUsize::MIN),
            ..Default::default()
        })
        .unwrap()
        .with_json_duration_limits(NonZeroU32::new(2), Default::default())
        .unwrap()
        .with_tenant_request_limits(
            &serde_json::from_value(json!({
                "models": {"example": {"max_json_duration_secs": 1}}
            }))
            .unwrap(),
        );
    let (logs, mut records) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = routed_app(pool, AccessControl::new(vec![client]).unwrap(), observer);
    let request = Request::post(CHAT)
        .header(header::AUTHORIZATION, "Bearer limited-key")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "model": "example", "messages": [{"role": "user", "content": "slow body"}]
            })
            .to_string(),
        ))
        .unwrap();
    let response = gateway.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        json_body(response).await["error"]["code"],
        "json_duration_exceeded"
    );
    let log = records.try_recv().unwrap();
    assert_eq!(log["outcome"], "json_duration_exceeded");
    assert_eq!(log["request_limit"]["metric"], "json_duration_ms");
    assert_eq!(log["request_limit"]["limit"], 1000);
    assert!(log["request_limit"]["observed"].as_u64().unwrap() >= 1000);
    assert_eq!(log["upstream_attempts"][0]["outcome"], "upstream_5xx");
    assert_eq!(log["upstream_attempts"][1]["status"], 200);
    assert_eq!(
        log["upstream_attempts"][1]["outcome"],
        "json_duration_exceeded"
    );
    assert_eq!(
        json_body(send(&gateway, "limited", false).await).await,
        json!({"backup": true})
    );
}

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("orbigate-resilience-{}", Uuid::new_v4())))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn falls_back_on_service_unavailability_and_archives_both_attempts() {
    let failed = instance(
        "failed",
        Router::new().route(
            CHAT,
            post(|| async {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({"backend":"failed"})),
                )
            }),
        ),
    )
    .await;
    let healthy = instance(
        "healthy",
        Router::new().route(CHAT, post(|| async { Json(json!({"backend":"healthy"})) })),
    )
    .await;
    let directory = Directory::new();
    let observer = Observer::new(Some(ArchiveConfig {
        directory: directory.0.clone(),
        retention: Duration::from_secs(60),
        max_bytes: 1024 * 1024,
    }))
    .unwrap();
    let gateway = gateway(
        vec![failed, healthy],
        ClientLimits::default(),
        ResiliencePolicy {
            max_attempts: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        },
        observer.clone(),
    );
    let response = send(&gateway, "limited", false).await;
    assert_eq!(response.status(), StatusCode::OK);
    let id = response.headers()["x-request-id"]
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(json_body(response).await["backend"], "healthy");

    let path = directory.0.join("orbigate-http").join(id);
    let manifest = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(manifest) = fs::read(path.join("exchange.json")) {
                break manifest;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let manifest: Value = serde_json::from_slice(&manifest).unwrap();
    assert_eq!(manifest["archive_state"], "complete");
    assert_eq!(manifest["upstream"], "healthy");
    for (index, backend, status, leg_suffix) in [(0, "failed", 503, ""), (1, "healthy", 200, "_2")]
    {
        assert_eq!(manifest["upstream_attempts"][index]["upstream"], backend);
        assert_eq!(manifest["upstream_attempts"][index]["status"], status);
        assert!(path
            .join(format!("upstream_request{leg_suffix}.body"))
            .is_file());
        let response: Value = serde_json::from_slice(
            &fs::read(path.join(format!("upstream_response{leg_suffix}.body"))).unwrap(),
        )
        .unwrap();
        assert_eq!(response["backend"], backend);
    }
    let scrape = observer
        .metrics_router()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let metrics =
        String::from_utf8(to_bytes(scrape.into_body(), 65536).await.unwrap().to_vec()).unwrap();
    for instance in ["failed", "healthy"] {
        assert!(metrics.contains(&format!("orbigate_upstream_attempts_total{{endpoint=\"chat_completions\",model=\"example\",upstream=\"{instance}\"}} 1")));
    }
}

#[tokio::test]
async fn scoped_attempt_limits_stop_fallback_without_changing_the_upstream_error() {
    let mut upstreams = Vec::new();
    for (priority, name, status) in [
        (0, "primary", StatusCode::BAD_GATEWAY),
        (1, "secondary", StatusCode::SERVICE_UNAVAILABLE),
        (2, "healthy", StatusCode::OK),
    ] {
        let mut upstream = instance(
            name,
            Router::new().route(
                CHAT,
                post(move || async move { (status, Json(json!({"backend":name}))) }),
            ),
        )
        .await;
        upstream.upstream = upstream.upstream.with_priority(priority);
        upstreams.push(upstream);
    }
    let pool = UpstreamPool::new(upstreams)
        .unwrap()
        .with_resilience(ResiliencePolicy {
            max_attempts: NonZeroUsize::new(3).unwrap(),
            ..Default::default()
        });
    let tenant_limits: TenantRequestLimits = serde_json::from_value(json!({
        "max_upstream_attempts": 4, "models": {"example": {"max_upstream_attempts": 2}}
    }))
    .unwrap();
    tenant_limits.validate(&pool).unwrap();
    let client = |name: &str| {
        ClientAccess::new(name.into(), &format!("{name}-key"), vec!["example".into()]).unwrap()
    };
    let members = vec![
        client("member").with_tenant_request_limits(&tenant_limits),
        client("single")
            .with_upstream_attempt_limits(
                NonZeroUsize::new(3),
                &[("example".into(), NonZeroUsize::MIN)].into(),
            )
            .unwrap()
            .with_tenant_request_limits(&tenant_limits),
        client("other"),
    ];
    let (logs, mut records) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = routed_app(pool, AccessControl::new(members).unwrap(), observer);
    for (name, attempts, status, backend) in [
        ("single", 1, StatusCode::BAD_GATEWAY, "primary"),
        ("member", 2, StatusCode::SERVICE_UNAVAILABLE, "secondary"),
        ("other", 3, StatusCode::OK, "healthy"),
    ] {
        let response = send(&gateway, name, false).await;
        assert_eq!(response.status(), status);
        assert_eq!(json_body(response).await["backend"], backend);
        let log = records.try_recv().unwrap();
        assert_eq!(log["upstream_attempts"].as_array().unwrap().len(), attempts);
        if status != StatusCode::OK {
            assert_eq!(
                log["request_limit"],
                json!({"metric":"upstream_attempts", "limit":attempts, "observed":attempts})
            );
        }
    }
}

#[tokio::test]
async fn ejects_backend_and_resumes_traffic_after_a_successful_probe() {
    let needs_recovery = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Router::new().route(
        CHAT,
        post({
            let needs_recovery = needs_recovery.clone();
            let calls = calls.clone();
            move || async move {
                calls.fetch_add(1, Ordering::Relaxed);
                if needs_recovery.load(Ordering::Relaxed) {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(json!({"backend":"failing"})),
                    )
                } else {
                    (StatusCode::OK, Json(json!({"backend":"recovered"})))
                }
            }
        }),
    );
    let upstream = instance("backend", mock).await;
    let (logs, mut records) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let gateway = gateway(
        vec![upstream],
        ClientLimits::default(),
        ResiliencePolicy {
            consecutive_failures: NonZeroU32::new(1),
            cooldown: Duration::from_millis(300),
            ..Default::default()
        },
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap(),
    );
    let original = send(&gateway, "limited", false).await;
    assert_eq!(original.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json_body(original).await["backend"], "failing");
    let _ = records.try_recv().unwrap();
    let ejected = send(&gateway, "limited", false).await;
    assert_eq!(
        json_body(ejected).await["error"]["code"],
        "upstreams_unavailable"
    );
    let ejected = records.try_recv().unwrap();
    assert_eq!(ejected["upstream_attempts"], json!([]));
    assert_eq!(
        ejected["upstream_skips"],
        json!([{"upstream":"backend", "reason":"circuit_unavailable"}])
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    needs_recovery.store(false, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(350)).await;
    for _ in 0..2 {
        assert_eq!(
            send(&gateway, "limited", false).await.status(),
            StatusCode::OK
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn active_probe_restores_an_ejected_endpoint_without_client_traffic() {
    const COOL_DOWN: Duration = Duration::from_millis(100);
    let recovered = Arc::new(AtomicBool::new(false));
    let business_calls = Arc::new(AtomicUsize::new(0));
    let (probes, mut observed) = tokio::sync::mpsc::unbounded_channel();
    let mock = Router::new().route(
        CHAT,
        post({
            let recovered = recovered.clone();
            let business_calls = business_calls.clone();
            move |Json(body): Json<Value>| async move {
                assert_eq!(body["model"], "provider-example");
                let healthy = recovered.load(Ordering::Relaxed);
                if body["messages"][0]["content"] == "Reply with OK." {
                    assert_eq!(body["max_tokens"], 16);
                    assert_eq!(body["stream"], false);
                    probes.send(healthy).unwrap();
                } else {
                    business_calls.fetch_add(1, Ordering::Relaxed);
                }
                let status = if healthy {
                    StatusCode::OK
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                };
                (status, Json(json!({"backend": "example"})))
            }
        }),
    );
    let mut upstream = instance("backend", mock).await;
    upstream.upstream = upstream
        .upstream
        .with_model_aliases([("example".into(), "provider-example".into())].into())
        .unwrap()
        .with_recovery_probe_model("example".into())
        .unwrap();
    let pool = UpstreamPool::new(vec![upstream])
        .unwrap()
        .with_resilience(ResiliencePolicy {
            consecutive_failures: NonZeroU32::new(1),
            cooldown: COOL_DOWN,
            ..Default::default()
        });
    let worker = tokio::spawn({
        let pool = pool.clone();
        async move { pool.run_recovery().await }
    });
    let access =
        ClientAccess::new("limited".into(), "limited-key", vec!["example".into()]).unwrap();
    let gateway = routed_app(
        pool,
        AccessControl::new(vec![access]).unwrap(),
        Observer::new(None).unwrap(),
    );

    assert_eq!(
        send(&gateway, "limited", false).await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), observed.recv())
            .await
            .unwrap(),
        Some(false)
    );
    let ejected = send(&gateway, "limited", false).await;
    assert_eq!(
        json_body(ejected).await["error"]["code"],
        "upstreams_unavailable"
    );
    assert_eq!(business_calls.load(Ordering::Relaxed), 1);
    recovered.store(true, Ordering::Relaxed);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), observed.recv())
            .await
            .unwrap(),
        Some(true)
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if send(&gateway, "limited", false).await.status() == StatusCode::OK {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(business_calls.load(Ordering::Relaxed), 2);
    assert!(
        tokio::time::timeout(Duration::from_millis(1100), observed.recv())
            .await
            .is_err()
    );
    worker.abort();
}

#[tokio::test]
async fn started_sse_is_never_replayed_and_a_truncated_backend_is_ejected() {
    let bad_calls = Arc::new(AtomicUsize::new(0));
    let good_calls = Arc::new(AtomicUsize::new(0));
    let truncated = instance(
        "truncated",
        Router::new().route(
            CHAT,
            post({
                let calls = bad_calls.clone();
                move || async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    ([(header::CONTENT_TYPE, "text/event-stream")], FIRST_EVENT)
                }
            }),
        ),
    )
    .await;
    let complete = instance(
        "complete",
        Router::new().route(
            CHAT,
            post({
                let calls = good_calls.clone();
                move || async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        "data: [DONE]\n\n",
                    )
                }
            }),
        ),
    )
    .await;
    let gateway = gateway(
        vec![truncated, complete],
        ClientLimits::default(),
        ResiliencePolicy {
            max_attempts: NonZeroUsize::new(2).unwrap(),
            consecutive_failures: NonZeroU32::new(1),
            ..Default::default()
        },
        Observer::new(None).unwrap(),
    );
    let first = send(&gateway, "limited", true).await;
    assert_eq!(first.status(), StatusCode::OK);
    let mut body = first.into_body().into_data_stream();
    assert_eq!(body.next().await.unwrap().unwrap(), FIRST_EVENT);
    assert!(body.next().await.unwrap().is_err());
    assert_eq!(good_calls.load(Ordering::Relaxed), 0);
    for _ in 0..2 {
        let response = send(&gateway, "limited", true).await;
        assert_eq!(
            to_bytes(response.into_body(), 4096).await.unwrap(),
            "data: [DONE]\n\n"
        );
    }
    assert_eq!(bad_calls.load(Ordering::Relaxed), 1);
    assert_eq!(good_calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn connection_refusal_falls_back_but_upstream_rate_limit_does_not() {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let refused = UpstreamInstance {
        name: "refused".into(),
        upstream: Upstream::new(
            format!("http://{address}/v1").parse().unwrap(),
            None,
            "example".into(),
            Duration::from_secs(2),
            None,
        )
        .unwrap(),
        protocols: vec![Protocol::ChatCompletions],
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let rate_limited = instance(
        "rate-limited",
        Router::new().route(
            CHAT,
            post({
                let calls = calls.clone();
                move || async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        Json(json!({"backend":"rate-limited"})),
                    )
                }
            }),
        ),
    )
    .await;
    let standby = instance(
        "standby",
        Router::new().route(CHAT, post(|| async { Json(json!({"backend":"standby"})) })),
    )
    .await;
    let gateway = gateway(
        vec![refused, rate_limited, standby],
        ClientLimits::default(),
        ResiliencePolicy {
            max_attempts: NonZeroUsize::new(3).unwrap(),
            ..Default::default()
        },
        Observer::new(None).unwrap(),
    );
    drop(socket);
    let response = send(&gateway, "limited", false).await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(json_body(response).await["backend"], "rate-limited");
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}
