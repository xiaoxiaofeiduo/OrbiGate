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
    PersistenceSinks, Protocol, ResiliencePolicy, Upstream, UpstreamInstance, UpstreamPool,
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
    let gateway = routed_app(
        pool,
        AccessControl::new(vec![limited, other]).unwrap(),
        Observer::new(None).unwrap(),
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
    assert_eq!(
        json_body(send(&gateway, "other", false).await).await["backend"],
        "backup"
    );
    drop(held);
    assert_eq!(
        json_body(send(&gateway, "limited", false).await).await["backend"],
        "primary"
    );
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
        .with_stream_duration_limits(
            NonZeroU32::new(3),
            [("example".into(), NonZeroU32::MIN)].into(),
        )
        .unwrap();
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
    assert_eq!(expired[0]["status"], 200);
    assert_eq!(expired[0]["usage_final"], false);
    assert_eq!(expired[1]["status"], 504);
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
    let gateway = gateway(
        vec![upstream],
        ClientLimits::default(),
        ResiliencePolicy {
            consecutive_failures: NonZeroU32::new(1),
            cooldown: Duration::from_millis(300),
            ..Default::default()
        },
        Observer::new(None).unwrap(),
    );
    let original = send(&gateway, "limited", false).await;
    assert_eq!(original.status(), StatusCode::SERVICE_UNAVAILABLE);
    let ejected = send(&gateway, "limited", false).await;
    assert_eq!(
        json_body(ejected).await["error"]["code"],
        "upstreams_unavailable"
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
