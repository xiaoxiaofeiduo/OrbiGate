use std::{
    collections::HashMap,
    num::{NonZeroU16, NonZeroU32, NonZeroU64, NonZeroUsize},
    sync::atomic::{AtomicUsize, Ordering},
    sync::Arc,
    time::Duration,
};

use axum::{
    body::{to_bytes, Body},
    http::{header, HeaderMap, Request, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use orbigate::{
    routed_app, routed_app_with_access, AccessControl, ClientAccess, ClientLimits, GenerationMode,
    ModelTrafficPolicy, Observer, PersistenceSinks, Protocol, ResiliencePolicy, TrafficRegistry,
    Upstream, UpstreamInstance, UpstreamPool,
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
    let handler = move |uri: axum::http::Uri, headers: HeaderMap, Json(body): Json<Value>| async move {
        assert!(!headers.contains_key("x-orbigate-session-id"));
        if uri.path() == MESSAGES {
            assert_eq!(headers["x-api-key"], format!("{name}-provider-key"));
        } else {
            assert_eq!(
                headers[header::AUTHORIZATION],
                format!("Bearer {name}-provider-key")
            );
        }
        let model = body["model"].as_str().unwrap();
        if status.is_success() && body["stream"] == true {
            let data = json!({"instance": name, "model": model});
            let event = match uri.path() {
                CHAT => format!("data: {data}\n\ndata: [DONE]\n\n"),
                MESSAGES => format!("event: message_stop\ndata: {data}\n\n"),
                _ => format!("event: response.completed\ndata: {data}\n\n"),
            };
            return ([(header::CONTENT_TYPE, "text/event-stream")], event).into_response();
        }
        (status, Json(json!({"instance": name, "model": model}))).into_response()
    };
    let mock = Router::new()
        .route(CHAT, post(handler))
        .route(RESPONSES, post(handler))
        .route(MESSAGES, post(handler));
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
    gateway_with_pool(UpstreamPool::new(instances).unwrap(), grants, observer)
}

fn gateway_with_pool(pool: UpstreamPool, grants: &[&str], observer: Observer) -> Router {
    let access = AccessControl::new(vec![ClientAccess::new(
        "test-client".into(),
        "gateway-key",
        grants.iter().map(|model| (*model).into()).collect(),
    )
    .unwrap()])
    .unwrap();
    routed_app(pool, access, observer)
}

async fn send(gateway: &Router, path: &str, model: &str, streaming: bool) -> Response {
    send_as(gateway, path, model, streaming, "gateway-key").await
}

async fn send_as(
    gateway: &Router,
    path: &str,
    model: &str,
    streaming: bool,
    key: &str,
) -> Response {
    let body = json!({
        "model": model, "messages": [{"role": "user", "content": "hi"}],
        "input": "hi", "max_tokens": 32, "stream": streaming,
    });
    gateway
        .clone()
        .oneshot(
            Request::post(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {key}"))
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
async fn session_affinity_respects_weights_and_survives_reordering_with_bounded_fallback() {
    let build = async |reverse: bool, failed: Option<&str>| {
        let mut instances = Vec::new();
        for (name, weight, priority) in [("a", 1, 0), ("b", 3, 0), ("spare", 10, 1)] {
            let status = if failed == Some(name) {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::OK
            };
            let mut instance = backend(
                name,
                &["shared", "default-model"],
                &[Protocol::ChatCompletions, Protocol::Messages],
                status,
            )
            .await;
            instance.upstream = instance
                .upstream
                .with_weights(NonZeroU16::new(weight).unwrap(), Default::default())
                .unwrap()
                .with_priority(priority);
            instances.push(instance);
        }
        if reverse {
            instances.reverse();
        }
        let pool = UpstreamPool::new(instances)
            .unwrap()
            .with_session_affinity_models(vec!["shared".into()])
            .unwrap()
            .with_resilience(ResiliencePolicy {
                max_attempts: NonZeroUsize::new(2).unwrap(),
                ..ResiliencePolicy::default()
            });
        gateway_with_pool(
            pool,
            &["shared", "default-model"],
            Observer::new(None).unwrap(),
        )
    };
    let request = async |router: &Router, path: &str, model: &str, ids: &[&str], stream: bool| {
        let mut request = Request::post(path)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::AUTHORIZATION, "Bearer gateway-key");
        for id in ids {
            request = request.header("x-orbigate-session-id", *id);
        }
        router
            .clone()
            .oneshot(
                request
                    .body(Body::from(
                        json!({
                            "model": model, "messages": [{"role": "user", "content": "hi"}],
                            "max_tokens": 32, "stream": stream,
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap()
    };
    let baseline = build(false, None).await;
    let reordered = build(true, None).await;
    let mut counts = HashMap::new();
    for index in 0..96 {
        let id = format!("session-{index}");
        let ids = &[id.as_str()];
        let result = json_body(request(&baseline, CHAT, "shared", ids, false).await).await;
        let instance = result["instance"].as_str().unwrap();
        assert!(matches!(instance, "a" | "b"));
        assert_eq!(
            json_body(request(&reordered, CHAT, "shared", ids, false).await).await["instance"],
            instance
        );
        *counts.entry(instance.to_owned()).or_insert(0) += 1;
    }
    assert!((60..=84).contains(&counts["b"]), "{counts:?}");

    let ids = &["conversation"];
    let chosen = json_body(request(&baseline, CHAT, "shared", ids, false).await).await;
    let instance = chosen["instance"].as_str().unwrap();
    let stream = request(&baseline, MESSAGES, "shared", ids, true).await;
    let bytes = to_bytes(stream.into_body(), 4096).await.unwrap();
    assert!(std::str::from_utf8(&bytes)
        .unwrap()
        .contains(&format!("\"instance\":\"{instance}\"")));
    let degraded = build(true, Some(instance)).await;
    let fallback = request(&degraded, CHAT, "shared", ids, false).await;
    assert_eq!(fallback.status(), StatusCode::OK);
    assert_eq!(
        json_body(fallback).await["instance"],
        if instance == "a" { "b" } else { "a" }
    );

    for (model, ids) in [
        ("default-model", &ids[..]),
        ("shared", &[][..]),
        ("shared", &["conversation", "duplicate"][..]),
        ("shared", &["invalid value"][..]),
    ] {
        let mut seen = std::collections::HashSet::new();
        for _ in 0..4 {
            let result = json_body(request(&baseline, CHAT, model, ids, false).await).await;
            seen.insert(result["instance"].as_str().unwrap().to_owned());
        }
        assert_eq!(seen.len(), 2, "{model} {ids:?}");
    }
}

#[tokio::test]
async fn messages_cache_warmup_only_attempts_enabled_routes() {
    let legacy = backend(
        "legacy",
        &["shared", "legacy-only"],
        &[Protocol::Messages],
        StatusCode::OK,
    )
    .await;
    let mut primary = backend(
        "warmup-primary",
        &["shared"],
        &[Protocol::Messages],
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    primary.upstream = primary
        .upstream
        .with_priority(10)
        .with_messages_cache_warmup(true);
    let mut spare = backend(
        "warmup-spare",
        &["shared"],
        &[Protocol::Messages],
        StatusCode::OK,
    )
    .await;
    spare.upstream = spare
        .upstream
        .with_priority(20)
        .with_messages_cache_warmup(true);
    let pool = UpstreamPool::new(vec![legacy, primary, spare])
        .unwrap()
        .with_resilience(ResiliencePolicy {
            max_attempts: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        });
    let client = ClientAccess::new(
        "test-client".into(),
        "gateway-key",
        vec!["shared".into(), "legacy-only".into()],
    )
    .unwrap()
    .with_request_limits(None, NonZeroU64::new(64), Default::default())
    .unwrap();
    let (logs, mut records) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archive) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = routed_app(pool, AccessControl::new(vec![client]).unwrap(), observer);
    let warmup = |model, stream| {
        gateway.clone().oneshot(Request::post(MESSAGES)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, "Bearer gateway-key")
        .body(Body::from(json!({"model": model, "messages": [{"role":"user","content":"warm cache"}], "stream": stream, "max_tokens": 0}).to_string()))
        .unwrap())
    };

    let allowed = warmup("shared", false).await.unwrap();
    assert_eq!(allowed.status(), StatusCode::OK);
    assert_eq!(json_body(allowed).await["instance"], "warmup-spare");
    let record = records.try_recv().unwrap();
    assert_eq!(
        record["upstream_skips"],
        json!([{"upstream":"legacy", "reason":"cache_warmup_unsupported"}])
    );
    let attempts = record["upstream_attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["upstream"], "warmup-primary");
    assert_eq!(attempts[1]["upstream"], "warmup-spare");

    for (model, streaming, outcome) in [
        ("legacy-only", false, "cache_warmup_unavailable"),
        ("shared", true, "invalid_output_token_limit"),
    ] {
        let denied = warmup(model, streaming).await.unwrap();
        assert_eq!(denied.status(), StatusCode::BAD_REQUEST);
        let record = records.try_recv().unwrap();
        assert_eq!(record["outcome"], outcome);
        assert_eq!(record["upstream_attempts"], json!([]));
        assert_eq!(record["quota_reservation"], false);
    }
    let regular = send(&gateway, MESSAGES, "shared", false).await;
    assert_eq!(json_body(regular).await["instance"], "legacy");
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
async fn aliases_are_applied_to_json_and_sse_for_every_protocol() {
    let mut first = backend("first", &["public"], &Protocol::ALL, StatusCode::OK).await;
    first.upstream = first
        .upstream
        .with_model_aliases([("public".into(), "provider/private".into())].into())
        .unwrap();
    let gateway = gateway(vec![first], &["public"], Observer::new(None).unwrap());

    let list = gateway
        .clone()
        .oneshot(
            Request::get("/v1/models")
                .header(header::AUTHORIZATION, "Bearer gateway-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(json_body(list).await["data"][0]["id"], "public");
    assert_eq!(
        send(&gateway, CHAT, "provider/private", false)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    for (path, end) in [
        (CHAT, "data: [DONE]\n\n"),
        (RESPONSES, "event: response.completed"),
        (MESSAGES, "event: message_stop"),
    ] {
        let json = json_body(send(&gateway, path, "public", false).await).await;
        assert_eq!(json["model"], "provider/private");
        let response = send(&gateway, path, "public", true).await;
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let events = std::str::from_utf8(&body).unwrap();
        assert!(
            events.contains(end) && events.contains("provider/private"),
            "{events}"
        );
    }
}

#[tokio::test]
async fn priority_prefers_healthy_primaries_then_falls_back_with_the_backup_model_mapping() {
    let mut failed = backend(
        "failed-primary",
        &["public"],
        &Protocol::ALL,
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    failed.upstream = failed
        .upstream
        .with_model_aliases([("public".into(), "primary-model".into())].into())
        .unwrap();
    let mut primary = backend(
        "primary",
        &["public"],
        &[Protocol::ChatCompletions],
        StatusCode::OK,
    )
    .await;
    primary.upstream = primary
        .upstream
        .with_model_aliases([("public".into(), "primary-healthy".into())].into())
        .unwrap();
    let mut backup = backend("backup", &["public"], &Protocol::ALL, StatusCode::OK).await;
    backup.upstream = backup
        .upstream
        .with_model_aliases([("public".into(), "backup-model".into())].into())
        .unwrap()
        .with_priority(10);
    let (logs, mut recorded) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = gateway_with_pool(
        UpstreamPool::new(vec![backup, failed, primary])
            .unwrap()
            .with_resilience(ResiliencePolicy {
                max_attempts: NonZeroUsize::new(2).unwrap(),
                ..Default::default()
            }),
        &["public"],
        observer,
    );

    // The first primary fails, so try the other primary before the backup listed first in config.
    assert_eq!(
        json_body(send(&gateway, CHAT, "public", false).await).await["instance"],
        "primary"
    );
    let chat = recorded.try_recv().unwrap();
    assert_eq!(chat["upstream_attempts"][0]["upstream"], "failed-primary");
    assert_eq!(chat["upstream_attempts"][1]["upstream"], "primary");

    // Responses has only one primary. The backup receives its own provider model.
    let response = json_body(send(&gateway, RESPONSES, "public", false).await).await;
    assert_eq!(
        response,
        json!({"instance": "backup", "model": "backup-model"})
    );
    let record = recorded.try_recv().unwrap();
    assert_eq!(record["model"], "public");
    assert_eq!(
        record["upstream_attempts"][0]["upstream_model"],
        "primary-model"
    );
    assert_eq!(
        record["upstream_attempts"][1]["upstream_model"],
        "backup-model"
    );
}

#[tokio::test]
async fn preserves_rate_limit_hints_and_only_falls_back_when_enabled_and_allowed() {
    let limited = |uri: axum::http::Uri| async move {
        let status = StatusCode::TOO_MANY_REQUESTS;
        match uri.path() {
            CHAT => (
                status,
                [(header::RETRY_AFTER, "17")],
                Json(json!({"provider":"limited"})),
            )
                .into_response(),
            RESPONSES => (
                status,
                [(header::RETRY_AFTER, "Fri, 31 Dec 1999 23:59:59 GMT")],
                Json(json!({"provider":"limited"})),
            )
                .into_response(),
            _ => (status, [(header::RETRY_AFTER, "9")], "plain provider limit").into_response(),
        }
    };
    let provider = Router::new()
        .route(CHAT, post(limited))
        .route(RESPONSES, post(limited))
        .route(MESSAGES, post(limited));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });

    for enabled in [false, true] {
        let primary = UpstreamInstance {
            name: "primary".into(),
            upstream: Upstream::new(
                format!("http://{address}/v1").parse().unwrap(),
                None,
                "shared".into(),
                Duration::from_secs(2),
                None,
            )
            .unwrap()
            .with_rate_limit_fallback(enabled),
            protocols: Protocol::ALL.to_vec(),
        };
        let mut backup = backend("backup", &["shared"], &Protocol::ALL, StatusCode::OK).await;
        backup.upstream = backup.upstream.with_priority(10);
        let pool = UpstreamPool::new(vec![primary, backup])
            .unwrap()
            .with_resilience(ResiliencePolicy {
                max_attempts: NonZeroUsize::new(2).unwrap(),
                consecutive_failures: NonZeroU32::new(1),
                ..Default::default()
            });
        let gateway = gateway_with_pool(pool.clone(), &["shared"], Observer::new(None).unwrap());
        for (path, retry_after) in [
            (CHAT, "17"),
            (RESPONSES, "Fri, 31 Dec 1999 23:59:59 GMT"),
            (MESSAGES, "9"),
        ] {
            let response = send(&gateway, path, "shared", false).await;
            if enabled {
                assert_eq!(response.status(), StatusCode::OK);
                assert!(!response.headers().contains_key(header::RETRY_AFTER));
                assert_eq!(json_body(response).await["instance"], "backup");
                let response = send(&gateway, path, "shared", true).await;
                assert_eq!(response.status(), StatusCode::OK);
                let events = to_bytes(response.into_body(), 4096).await.unwrap();
                assert!(std::str::from_utf8(&events)
                    .unwrap()
                    .contains("\"instance\":\"backup\""));
            } else {
                assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
                assert_eq!(response.headers()[header::RETRY_AFTER], retry_after);
                let body = json_body(response).await;
                if path == MESSAGES {
                    assert_eq!(body["error"]["type"], "rate_limit_error");
                } else {
                    assert_eq!(body["provider"], "limited");
                }
            }
        }
        let client = ClientAccess::new("restricted".into(), "gateway-key", vec!["shared".into()])
            .unwrap()
            .with_model_upstreams([("shared".into(), vec!["primary".into()])].into())
            .unwrap();
        let restricted = routed_app(
            pool,
            AccessControl::new(vec![client]).unwrap(),
            Observer::new(None).unwrap(),
        );
        let limited = send(&restricted, CHAT, "shared", false).await;
        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(limited.headers()[header::RETRY_AFTER], "17");
    }
}

#[tokio::test]
async fn upstream_local_rate_counts_requests_across_models_and_protocols() {
    let models = ["shared", "other"];
    let mut primary = backend("primary", &models, &Protocol::ALL, StatusCode::OK).await;
    primary.upstream = primary
        .upstream
        .with_requests_per_second(NonZeroU32::new(1));
    let mut backup = backend("backup", &models, &Protocol::ALL, StatusCode::OK).await;
    backup.upstream = backup.upstream.with_priority(10);
    let normal = ClientAccess::new(
        "normal".into(),
        "gateway-key",
        models.map(String::from).into(),
    )
    .unwrap();
    let restricted = ClientAccess::new("restricted".into(), "restricted-key", vec!["other".into()])
        .unwrap()
        .with_model_upstreams([("other".into(), vec!["primary".into()])].into())
        .unwrap();
    let pool = UpstreamPool::new(vec![primary, backup]).unwrap();
    let (logs, mut recorded) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let gateway = routed_app(
        pool.clone(),
        AccessControl::new(vec![normal, restricted]).unwrap(),
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap(),
    );

    let admitted = send(&gateway, CHAT, "shared", false).await;
    assert_eq!(json_body(admitted).await["instance"], "primary");
    let _ = recorded.try_recv().unwrap();
    let blocked = send_as(&gateway, RESPONSES, "other", false, "restricted-key").await;
    assert_eq!(blocked.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(blocked.headers()[header::RETRY_AFTER], "1");
    assert_eq!(
        json_body(blocked).await["error"]["code"],
        "upstreams_rate_limited"
    );
    let denied = recorded.try_recv().unwrap();
    assert_eq!(
        denied["upstream_skips"],
        json!([{"upstream":"primary", "reason":"rate", "retry_after_seconds":1}])
    );
    let routed = send(&gateway, RESPONSES, "other", false).await;
    assert_eq!(json_body(routed).await["instance"], "backup");
    let snapshot = serde_json::to_value(pool.health_snapshot()).unwrap();
    let primary_capacity = snapshot["instances"]
        .as_array()
        .unwrap()
        .iter()
        .find(|instance| instance["instance"] == "primary")
        .unwrap();
    assert_eq!(primary_capacity["requests_in_window"], 1);
    assert_eq!(primary_capacity["active_requests"], 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let resumed = send_as(&gateway, RESPONSES, "other", false, "restricted-key").await;
    assert_eq!(json_body(resumed).await["instance"], "primary");
}

#[tokio::test]
async fn upstream_provider_model_limits_share_aliases_and_live_streams_across_revisions() {
    let models = ["main", "alias", "other"];
    let primary = backend("primary", &models, &Protocol::ALL, StatusCode::OK).await;
    let backup = backend("backup", &models, &Protocol::ALL, StatusCode::OK).await;
    let base = primary
        .upstream
        .with_model_aliases(
            [
                ("main".into(), "provider-shared".into()),
                ("alias".into(), "provider-shared".into()),
            ]
            .into(),
        )
        .unwrap();
    let build = |upstream| {
        UpstreamPool::new(vec![
            UpstreamInstance {
                name: "primary".into(),
                upstream,
                protocols: Protocol::ALL.to_vec(),
            },
            UpstreamInstance {
                name: "backup".into(),
                upstream: backup.upstream.clone().with_priority(10),
                protocols: Protocol::ALL.to_vec(),
            },
        ])
        .unwrap()
    };
    let mut registry = TrafficRegistry::default();
    let old = gateway_with_pool(
        build(base.clone()).with_traffic_registry(&mut registry),
        &models,
        Observer::new(None).unwrap(),
    );
    let stream = send(&old, CHAT, "main", true).await;
    assert_eq!(stream.status(), StatusCode::OK);
    let limits = ClientLimits {
        requests_per_second: NonZeroU32::new(1),
        max_concurrent_requests: NonZeroUsize::new(1),
    };
    let primary = base
        .with_max_concurrent_requests(NonZeroUsize::new(2).unwrap())
        .with_provider_model_traffic_limits([("provider-shared".into(), limits)].into())
        .unwrap();
    let pool = build(primary).with_traffic_registry(&mut registry);
    let (logs, mut recorded) = tokio::sync::mpsc::channel(16);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = gateway_with_pool(pool.clone(), &models, observer);

    let fallback = send(&gateway, RESPONSES, "alias", false).await;
    assert_eq!(json_body(fallback).await["instance"], "backup");
    assert_eq!(
        recorded.try_recv().unwrap()["upstream_skips"][0]["reason"],
        "model_concurrency"
    );
    let snapshot = serde_json::to_value(pool.health_snapshot()).unwrap();
    let provider = &snapshot["instances"][1]["provider_model_traffic"]["provider-shared"];
    assert_eq!(provider["usage"]["active_requests"], 1);

    let other = send(&gateway, MESSAGES, "other", true).await;
    assert_eq!(other.status(), StatusCode::OK);
    let full = send(&gateway, CHAT, "other", false).await;
    assert_eq!(json_body(full).await["instance"], "backup");
    assert_eq!(
        recorded.try_recv().unwrap()["upstream_skips"][0]["reason"],
        "concurrency"
    );
    let old_body = to_bytes(stream.into_body(), 4096).await.unwrap();
    assert!(old_body.ends_with(b"data: [DONE]\n\n"));
    let rate_limited = send(&gateway, MESSAGES, "alias", false).await;
    assert_eq!(json_body(rate_limited).await["instance"], "backup");
    assert_eq!(
        recorded.try_recv().unwrap()["upstream_skips"][0]["reason"],
        "model_rate"
    );
    drop(other);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let resumed = send(&gateway, RESPONSES, "alias", false).await;
    let resumed = json_body(resumed).await;
    assert_eq!(resumed["instance"], "primary");
    assert_eq!(resumed["model"], "provider-shared");
}

#[tokio::test]
async fn model_retry_after_preserves_other_models_and_fallback_across_publication() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let responder = {
        let attempts = attempts.clone();
        move |Json(body): Json<Value>| {
            let call = attempts.fetch_add(1, Ordering::Relaxed);
            async move {
                if call == 0 {
                    assert_eq!(body["model"], "provider-limited");
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [(header::RETRY_AFTER, "60")],
                        Json(json!({"error":"limited"})),
                    )
                        .into_response()
                } else {
                    assert_eq!(body["model"], "other");
                    Json(json!({"instance":"primary"})).into_response()
                }
            }
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = Router::new()
        .route(CHAT, post(responder.clone()))
        .route(RESPONSES, post(responder));
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let primary = Upstream::with_models(
        format!("http://{address}/v1").parse().unwrap(),
        None,
        vec!["main".into(), "alias".into(), "other".into()],
        Duration::from_secs(2),
        None,
    )
    .unwrap()
    .with_model_aliases(
        [
            ("main".into(), "provider-limited".into()),
            ("alias".into(), "provider-limited".into()),
        ]
        .into(),
    )
    .unwrap()
    .with_retry_after_limit(NonZeroU32::new(30))
    .with_model_retry_after(true);
    let backup = backend("backup", &["main"], &Protocol::ALL, StatusCode::OK).await;
    let build = || {
        UpstreamPool::new(vec![
            UpstreamInstance {
                name: "primary".into(),
                upstream: primary.clone(),
                protocols: Protocol::ALL.to_vec(),
            },
            UpstreamInstance {
                name: "backup".into(),
                upstream: backup.upstream.clone().with_priority(10),
                protocols: Protocol::ALL.to_vec(),
            },
        ])
        .unwrap()
    };
    let mut registry = TrafficRegistry::default();
    let original = gateway_with_pool(
        build().with_traffic_registry(&mut registry),
        &["main", "alias", "other"],
        Observer::new(None).unwrap(),
    );
    assert_eq!(
        send(&original, CHAT, "main", false).await.status(),
        StatusCode::TOO_MANY_REQUESTS
    );

    let revised = build().with_traffic_registry(&mut registry);
    let health = serde_json::to_value(revised.health_snapshot()).unwrap();
    let capacity = &health["instances"][1];
    assert_eq!(capacity["instance"], "primary");
    assert!(capacity.get("rate_limit_remaining_secs").is_none());
    assert!(capacity["model_retry_after_seconds"]["provider-limited"]
        .as_u64()
        .is_some_and(|seconds| (1..=30).contains(&seconds)));
    let gateway = gateway_with_pool(
        revised,
        &["main", "alias", "other"],
        Observer::new(None).unwrap(),
    );
    let alias = send(&gateway, RESPONSES, "alias", false).await;
    assert_eq!(alias.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        json_body(alias).await["error"]["code"],
        "upstreams_rate_limited"
    );
    assert_eq!(
        json_body(send(&gateway, RESPONSES, "main", false).await).await["instance"],
        "backup"
    );
    assert_eq!(
        json_body(send(&gateway, CHAT, "other", false).await).await["instance"],
        "primary"
    );
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn upstream_retry_after_cools_all_endpoints_and_survives_routing_publication() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let mock = {
        let attempts = attempts.clone();
        let respond = move || {
            let attempts = attempts.clone();
            async move {
                if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [(header::RETRY_AFTER, "60")],
                        Json(json!({"error": "limited"})),
                    )
                        .into_response()
                } else {
                    Json(json!({"instance": "primary"})).into_response()
                }
            }
        };
        Router::new()
            .route(CHAT, post(respond.clone()))
            .route(RESPONSES, post(respond))
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    let primary = Upstream::new(
        format!("http://{address}/v1").parse().unwrap(),
        None,
        "shared".into(),
        Duration::from_secs(2),
        None,
    )
    .unwrap()
    .with_retry_after_limit(NonZeroU32::new(2));
    let backup = backend("backup", &["shared"], &Protocol::ALL, StatusCode::OK).await;
    let pool = || {
        UpstreamPool::new(vec![
            UpstreamInstance {
                name: "primary".into(),
                upstream: primary.clone(),
                protocols: Protocol::ALL.to_vec(),
            },
            UpstreamInstance {
                name: "backup".into(),
                upstream: backup.upstream.clone().with_priority(10),
                protocols: Protocol::ALL.to_vec(),
            },
        ])
        .unwrap()
    };
    let app_for_pool = |pool| {
        let unrestricted =
            ClientAccess::new("general".into(), "gateway-key", vec!["shared".into()]).unwrap();
        let restricted =
            ClientAccess::new("restricted".into(), "restricted-key", vec!["shared".into()])
                .unwrap()
                .with_model_upstreams([("shared".into(), vec!["primary".into()])].into())
                .unwrap();
        routed_app(
            pool,
            AccessControl::new(vec![unrestricted, restricted]).unwrap(),
            Observer::new(None).unwrap(),
        )
    };
    let mut registry = TrafficRegistry::default();
    let original = app_for_pool(pool().with_traffic_registry(&mut registry));
    let response = send(&original, CHAT, "shared", false).await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()[header::RETRY_AFTER], "60");
    let revised = pool().with_traffic_registry(&mut registry);
    let snapshot = serde_json::to_value(revised.health_snapshot()).unwrap();
    let primary_capacity = snapshot["instances"]
        .as_array()
        .unwrap()
        .iter()
        .find(|instance| instance["instance"] == "primary")
        .unwrap();
    assert!(primary_capacity["rate_limit_remaining_secs"]
        .as_u64()
        .is_some_and(|seconds| (1..=2).contains(&seconds)));
    let gateway = app_for_pool(revised);

    let blocked = send_as(&gateway, RESPONSES, "shared", false, "restricted-key").await;
    assert_eq!(blocked.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!((1..=2).contains(
        &blocked.headers()[header::RETRY_AFTER]
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
    ));
    assert_eq!(
        json_body(blocked).await["error"]["code"],
        "upstreams_rate_limited"
    );
    let response = send(&gateway, RESPONSES, "shared", false).await;
    assert_eq!(json_body(response).await["instance"], "backup");
    assert_eq!(attempts.load(Ordering::Relaxed), 1);

    tokio::time::sleep(Duration::from_secs(2)).await;
    let response = send(&gateway, CHAT, "shared", false).await;
    assert_eq!(json_body(response).await["instance"], "primary");
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn model_priorities_choose_different_primaries_and_order_fallbacks() {
    let models = ["interactive", "batch"];
    let (mut a, mut b, mut failed) = tokio::join!(
        backend("a", &models, &Protocol::ALL, StatusCode::OK),
        backend("b", &models, &Protocol::ALL, StatusCode::OK),
        backend(
            "failed",
            &models,
            &Protocol::ALL,
            StatusCode::SERVICE_UNAVAILABLE
        ),
    );
    a.upstream = a.upstream.with_priority(5);
    b.upstream = b
        .upstream
        .with_priority(10)
        .with_model_priorities([("batch".into(), 1)].into())
        .unwrap();
    failed.upstream = failed
        .upstream
        .with_priority(20)
        .with_model_priorities([("batch".into(), 0)].into())
        .unwrap();
    let pool = UpstreamPool::new(vec![a, b, failed])
        .unwrap()
        .with_resilience(ResiliencePolicy {
            max_attempts: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        });
    let (logs, mut recorded) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = gateway_with_pool(pool, &models, observer);

    for path in [CHAT, RESPONSES, MESSAGES] {
        for (model, expected) in [("interactive", &["a"][..]), ("batch", &["failed", "b"][..])] {
            let response = send(&gateway, path, model, false).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                json_body(response).await["instance"].as_str(),
                expected.last().copied()
            );
            let record = recorded.try_recv().unwrap();
            let attempts: Vec<_> = record["upstream_attempts"]
                .as_array()
                .unwrap()
                .iter()
                .map(|attempt| attempt["upstream"].as_str().unwrap())
                .collect();
            assert_eq!(attempts, expected);
        }
    }
}

#[tokio::test]
async fn tenant_and_client_priorities_select_distinct_primaries_within_route_grants() {
    let models = ["shared"];
    let (mut a, mut b, mut failed) = tokio::join!(
        backend("a", &models, &Protocol::ALL, StatusCode::OK),
        backend("b", &models, &Protocol::ALL, StatusCode::OK),
        backend(
            "failed",
            &models,
            &Protocol::ALL,
            StatusCode::SERVICE_UNAVAILABLE
        ),
    );
    a.upstream = a.upstream.with_priority(5);
    b.upstream = b.upstream.with_priority(10);
    failed.upstream = failed.upstream.with_priority(20);
    let pool = UpstreamPool::new(vec![a, b, failed])
        .unwrap()
        .with_resilience(ResiliencePolicy {
            max_attempts: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        });
    let create =
        |name: &str, key: &str| ClientAccess::new(name.into(), key, vec!["shared".into()]).unwrap();
    let preferred = [("shared".into(), [("b".into(), 1)].into())].into();
    let fallback = [(
        "shared".into(),
        [("a".into(), 10), ("b".into(), 1), ("failed".into(), 0)].into(),
    )]
    .into();
    let canary = [("shared".into(), [("failed".into(), 0)].into())].into();
    let access = AccessControl::new(vec![
        create("global", "global-key"),
        create("preferred", "preferred-key").with_tenant_upstream_priorities(&preferred),
        create("canary", "canary-key")
            .with_tenant_upstream_priorities(&preferred)
            .with_model_upstreams([("shared".into(), vec!["b".into(), "failed".into()])].into())
            .unwrap()
            .with_client_upstream_priorities(&canary, &pool)
            .unwrap(),
        create("fallback", "fallback-key").with_tenant_upstream_priorities(&fallback),
        create("restricted", "restricted-key")
            .with_tenant_upstream_priorities(&fallback)
            .with_model_upstreams([("shared".into(), vec!["a".into()])].into())
            .unwrap(),
    ])
    .unwrap();
    access.validate_upstream_policies(&pool).unwrap();
    let (logs, mut recorded) = tokio::sync::mpsc::channel(8);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let (gateway, access) = routed_app_with_access(pool.clone(), access, observer);
    let names = |client| {
        let policy = access.model_policy(&pool, client, "shared").unwrap();
        policy["endpoints"][0]["upstreams"]
            .as_array()
            .unwrap()
            .iter()
            .map(|instance| instance["instance"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(names("global"), ["a", "b", "failed"]);
    assert_eq!(names("preferred"), ["b", "a", "failed"]);
    assert_eq!(names("canary"), ["failed", "b"]);
    assert_eq!(names("fallback"), ["failed", "b", "a"]);
    assert_eq!(names("restricted"), ["a"]);
    for path in [CHAT, RESPONSES, MESSAGES] {
        for (key, expected) in [
            ("global-key", &["a"][..]),
            ("preferred-key", &["b"][..]),
            ("canary-key", &["failed", "b"][..]),
            ("fallback-key", &["failed", "b"][..]),
            ("restricted-key", &["a"][..]),
        ] {
            let response = send_as(&gateway, path, "shared", false, key).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                json_body(response).await["instance"].as_str(),
                expected.last().copied()
            );
            let record = recorded.try_recv().unwrap();
            let attempts: Vec<_> = record["upstream_attempts"]
                .as_array()
                .unwrap()
                .iter()
                .map(|attempt| attempt["upstream"].as_str().unwrap())
                .collect();
            assert_eq!(attempts, expected);
        }
    }
}

#[tokio::test]
async fn model_traffic_policy_rejects_disallowed_protocols_and_keeps_rate_scopes_independent() {
    let upstream = backend(
        "provider",
        &["flash", "pro"],
        &Protocol::ALL,
        StatusCode::OK,
    )
    .await;
    let client = ClientAccess::new(
        "client".into(),
        "gateway-key",
        vec!["flash".into(), "pro".into()],
    )
    .unwrap()
    .with_limits(ClientLimits {
        requests_per_second: NonZeroU32::new(2),
        ..Default::default()
    })
    .unwrap()
    .with_model_traffic(
        [(
            "flash".into(),
            ModelTrafficPolicy {
                protocols: Some(vec![Protocol::ChatCompletions, Protocol::Responses]),
                requests_per_second: NonZeroU32::new(1),
                ..Default::default()
            },
        )]
        .into(),
    )
    .unwrap();
    let gateway = routed_app(
        UpstreamPool::new(vec![upstream]).unwrap(),
        AccessControl::new(vec![client]).unwrap(),
        Observer::new(None).unwrap(),
    );

    assert_eq!(
        send(&gateway, MESSAGES, "flash", false).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send(&gateway, CHAT, "flash", false).await.status(),
        StatusCode::OK
    );
    let denied = send(&gateway, RESPONSES, "flash", false).await;
    assert_eq!(denied.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(denied.headers()[header::RETRY_AFTER], "1");
    assert_eq!(
        json_body(denied).await["error"]["code"],
        "model_rate_limit_exceeded"
    );

    assert_eq!(
        send(&gateway, MESSAGES, "pro", false).await.status(),
        StatusCode::OK
    );
    let denied = send(&gateway, CHAT, "pro", false).await;
    assert_eq!(denied.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        json_body(denied).await["error"]["code"],
        "rate_limit_exceeded"
    );
}

#[tokio::test]
async fn model_discovery_applies_grants_protocols_and_upstream_policy() {
    let upstream = backend(
        "provider",
        &["flash", "pro", "team/pro", "ungranted", "restricted"],
        &[Protocol::ChatCompletions],
        StatusCode::OK,
    )
    .await;
    let messages = backend(
        "messages-provider",
        &["restricted"],
        &[Protocol::Messages],
        StatusCode::OK,
    )
    .await;
    let client = ClientAccess::new(
        "client".into(),
        "gateway-key",
        ["flash", "pro", "team/pro", "restricted", "unconfigured"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
    )
    .unwrap()
    .with_model_traffic(
        ["flash", "restricted"]
            .into_iter()
            .map(|model| {
                (
                    model.into(),
                    ModelTrafficPolicy {
                        protocols: Some(vec![Protocol::Messages]),
                        ..Default::default()
                    },
                )
            })
            .collect(),
    )
    .unwrap()
    .with_model_upstreams([("restricted".into(), vec!["provider".into()])].into())
    .unwrap();
    let gateway = routed_app(
        UpstreamPool::new(vec![upstream, messages]).unwrap(),
        AccessControl::new(vec![client]).unwrap(),
        Observer::new(None).unwrap(),
    );
    let get = |path| {
        gateway.clone().oneshot(
            Request::get(path)
                .header(header::AUTHORIZATION, "Bearer gateway-key")
                .body(Body::empty())
                .unwrap(),
        )
    };
    let list = json_body(get("/v1/models").await.unwrap()).await;
    assert_eq!(list["data"].as_array().unwrap().len(), 2);
    for (path, index, model) in [
        ("/v1/models/pro", 0, "pro"),
        ("/v1/models/team%2Fpro", 1, "team/pro"),
        ("/v1/models/team/pro", 1, "team/pro"),
    ] {
        let response = get(path).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(list["data"][index]["id"], model);
        assert_eq!(json_body(response).await, list["data"][index]);
    }
    let unknown = get("/v1/models/unconfigured").await.unwrap();
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    let unknown = json_body(unknown).await;
    assert_eq!(unknown["error"]["code"], "model_not_found");
    for path in [
        "/v1/models/ungranted",
        "/v1/models/flash",
        "/v1/models/restricted",
    ] {
        let response = get(path).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(json_body(response).await, unknown);
    }
    let unauthenticated = gateway
        .clone()
        .oneshot(Request::get("/v1/models/pro").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        send(&gateway, CHAT, "flash", false).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send(&gateway, MESSAGES, "flash", false).await.status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn model_pauses_exclude_only_the_paused_grant() {
    let upstream = backend(
        "provider",
        &["flash", "pro"],
        &Protocol::ALL,
        StatusCode::OK,
    )
    .await;
    let access = AccessControl::new(vec![
        ClientAccess::new(
            "paused-tenant".into(),
            "paused-key",
            vec!["flash".into(), "pro".into()],
        )
        .unwrap()
        .with_tenant_suspended_models(&["flash".into()]),
        ClientAccess::new(
            "paused-client".into(),
            "paused-client-key",
            vec!["flash".into(), "pro".into()],
        )
        .unwrap()
        .with_client_suspended_models(&["flash".into()])
        .unwrap(),
        ClientAccess::new("other-tenant".into(), "other-key", vec!["flash".into()]).unwrap(),
    ])
    .unwrap();
    let gateway = routed_app(
        UpstreamPool::new(vec![upstream]).unwrap(),
        access,
        Observer::new(None).unwrap(),
    );
    let discover = |path, key| {
        gateway.clone().oneshot(
            Request::get(path)
                .header(header::AUTHORIZATION, format!("Bearer {key}"))
                .body(Body::empty())
                .unwrap(),
        )
    };
    assert_eq!(
        discover("/v1/models/flash", "other-key")
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    for (key, reason) in [
        ("paused-key", "tenant_model_suspended"),
        ("paused-client-key", "client_model_suspended"),
    ] {
        let models = json_body(discover("/v1/models", key).await.unwrap()).await;
        assert_eq!(models["data"].as_array().unwrap().len(), 1);
        assert_eq!(models["data"][0]["id"], "pro");
        assert_eq!(
            discover("/v1/models/flash", key).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        for path in [CHAT, RESPONSES, MESSAGES] {
            let paused = send_as(&gateway, path, "flash", false, key).await;
            assert_eq!(paused.status(), StatusCode::FORBIDDEN);
            let error = json_body(paused).await;
            if path == MESSAGES {
                assert_eq!(error["error"]["type"], "permission_error");
            } else {
                assert_eq!(error["error"]["code"], reason);
            }
            assert_eq!(
                send_as(&gateway, path, "pro", false, key).await.status(),
                StatusCode::OK
            );
        }
    }
    for path in [CHAT, RESPONSES, MESSAGES] {
        assert_eq!(
            send_as(&gateway, path, "flash", false, "other-key")
                .await
                .status(),
            StatusCode::OK
        );
    }
}

#[tokio::test]
async fn model_generation_modes_apply_to_every_protocol() {
    let upstream = backend(
        "provider",
        &["flash", "pro"],
        &Protocol::ALL,
        StatusCode::OK,
    )
    .await;
    let client = ClientAccess::new(
        "client".into(),
        "gateway-key",
        vec!["flash".into(), "pro".into()],
    )
    .unwrap()
    .with_model_generation_modes(&[("pro".into(), GenerationMode::Streaming)].into())
    .unwrap()
    .with_tenant_generation_modes(&[("flash".into(), GenerationMode::Json)].into())
    .unwrap();
    let gateway = routed_app(
        UpstreamPool::new(vec![upstream]).unwrap(),
        AccessControl::new(vec![client]).unwrap(),
        Observer::new(None).unwrap(),
    );
    for path in [CHAT, RESPONSES, MESSAGES] {
        for (model, requested_stream, allowed) in [
            ("flash", true, false),
            ("pro", false, false),
            ("flash", false, true),
            ("pro", true, true),
        ] {
            let response = send(&gateway, path, model, requested_stream).await;
            if allowed {
                assert_eq!(response.status(), StatusCode::OK, "{path} {model}");
                let content_type = if requested_stream {
                    "text/event-stream"
                } else {
                    "application/json"
                };
                assert_eq!(response.headers()[header::CONTENT_TYPE], content_type);
                assert!(!to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap()
                    .is_empty());
            } else {
                assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path} {model}");
                let error = json_body(response).await;
                if path == MESSAGES {
                    assert_eq!(error["error"]["type"], "permission_error");
                } else {
                    assert_eq!(error["error"]["code"], "generation_mode_denied");
                }
            }
        }
    }
}

#[tokio::test]
async fn sse_holds_both_concurrency_slots_and_releases_them_on_disconnect() {
    let upstream = backend(
        "provider",
        &["flash", "pro"],
        &Protocol::ALL,
        StatusCode::OK,
    )
    .await;
    let client = ClientAccess::new(
        "client".into(),
        "gateway-key",
        vec!["flash".into(), "pro".into()],
    )
    .unwrap()
    .with_limits(ClientLimits {
        max_concurrent_requests: NonZeroUsize::new(2),
        ..Default::default()
    })
    .unwrap()
    .with_model_traffic(
        [(
            "flash".into(),
            ModelTrafficPolicy {
                max_concurrent_requests: NonZeroUsize::new(1),
                ..Default::default()
            },
        )]
        .into(),
    )
    .unwrap();
    let gateway = routed_app(
        UpstreamPool::new(vec![upstream]).unwrap(),
        AccessControl::new(vec![client]).unwrap(),
        Observer::new(None).unwrap(),
    );

    let flash = send(&gateway, CHAT, "flash", true).await;
    assert_eq!(flash.status(), StatusCode::OK);
    let blocked_model = send(&gateway, RESPONSES, "flash", true).await;
    assert_eq!(blocked_model.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        json_body(blocked_model).await["error"]["code"],
        "model_concurrency_limit_exceeded"
    );

    let pro = send(&gateway, CHAT, "pro", true).await;
    assert_eq!(pro.status(), StatusCode::OK);
    let blocked_client = send(&gateway, CHAT, "pro", true).await;
    assert_eq!(blocked_client.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        json_body(blocked_client).await["error"]["code"],
        "concurrency_limit_exceeded"
    );

    drop(flash);
    let resumed = send(&gateway, RESPONSES, "flash", true).await;
    assert_eq!(resumed.status(), StatusCode::OK);
    let bytes = to_bytes(resumed.into_body(), 4096).await.unwrap();
    assert!(std::str::from_utf8(&bytes)
        .unwrap()
        .contains("response.completed"));
    assert_eq!(
        send(&gateway, CHAT, "flash", false).await.status(),
        StatusCode::OK
    );
    drop(pro);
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
async fn scopes_weighted_routes_and_failover_to_the_clients_allowed_upstreams() {
    let models = ["shared"];
    let chat_only = [Protocol::ChatCompletions];
    let (mut primary, mut a, b, mut failure) = tokio::join!(
        backend("outside", &models, &Protocol::ALL, StatusCode::OK),
        backend("a", &models, &chat_only, StatusCode::OK),
        backend("b", &models, &chat_only, StatusCode::OK),
        backend(
            "failure",
            &models,
            &chat_only,
            StatusCode::SERVICE_UNAVAILABLE
        ),
    );
    primary.upstream = primary
        .upstream
        .with_token_counting(&[Protocol::Responses])
        .unwrap();
    a.upstream = a
        .upstream
        .with_weights(NonZeroU16::new(3).unwrap(), Default::default())
        .unwrap()
        .with_priority(10);
    let mut b = b;
    b.upstream = b.upstream.with_priority(10);
    failure.upstream = failure.upstream.with_priority(20);
    let pool = UpstreamPool::new(vec![primary, a, b, failure])
        .unwrap()
        .with_resilience(ResiliencePolicy {
            max_attempts: NonZeroUsize::new(3).unwrap(),
            ..Default::default()
        });
    let limited = |name: &str, key: &str, upstreams: &[&str]| {
        ClientAccess::new(name.into(), key, vec!["shared".into()])
            .unwrap()
            .with_model_upstreams(
                [(
                    "shared".into(),
                    upstreams.iter().map(|name| (*name).into()).collect(),
                )]
                .into(),
            )
            .unwrap()
    };
    let access = AccessControl::new(vec![
        ClientAccess::new("unrestricted".into(), "gateway-key", vec!["shared".into()]).unwrap(),
        limited("restricted", "restricted-key", &["b", "a"]),
        limited("same-scope", "same-scope-key", &["a", "b"]),
        limited("failed-only", "failed-key", &["failure"]),
    ])
    .unwrap();
    access.validate_upstream_policies(&pool).unwrap();
    let (logs, mut observed) = tokio::sync::mpsc::channel(40);
    let (exchanges, _archive) = tokio::sync::mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let gateway = routed_app(pool, access, observer);
    assert_eq!(
        json_body(send(&gateway, CHAT, "shared", false).await).await["instance"],
        "outside"
    );
    observed.try_recv().unwrap();

    let mut counts = HashMap::new();
    // Two callers with equivalent policies share one schedule. Two fresh schedules
    // would both choose `a` for their first two requests.
    for _ in 0..2 {
        for key in ["restricted-key", "same-scope-key"] {
            let body = json_body(send_as(&gateway, CHAT, "shared", false, key).await).await;
            *counts
                .entry(body["instance"].as_str().unwrap().to_owned())
                .or_insert(0) += 1;
            assert_eq!(
                observed.try_recv().unwrap()["upstream_attempts"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
        }
    }
    assert_eq!(counts, HashMap::from([("a".into(), 3), ("b".into(), 1)]));
    for endpoint in [RESPONSES, "/v1/responses/input_tokens"] {
        let denied = send_as(&gateway, endpoint, "shared", false, "restricted-key").await;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            json_body(denied).await["error"]["code"],
            "upstream_policy_denied"
        );
        assert_eq!(observed.try_recv().unwrap()["upstream_attempts"], json!([]));
    }
    let failed = send_as(&gateway, CHAT, "shared", false, "failed-key").await;
    assert_eq!(failed.status(), StatusCode::SERVICE_UNAVAILABLE);
    let record = observed.try_recv().unwrap();
    assert_eq!(record["upstream_attempts"].as_array().unwrap().len(), 1);
    assert_eq!(record["upstream_attempts"][0]["upstream"], "failure");
}

#[tokio::test]
async fn balances_upstreams_by_default_and_model_weights_for_each_protocol() {
    let models = ["shared", "batch"];
    let (mut a, mut b) = tokio::join!(
        backend("a", &models, &Protocol::ALL, StatusCode::OK),
        backend("b", &models, &Protocol::ALL, StatusCode::OK),
    );
    let high = NonZeroU16::new(3).unwrap();
    let low = NonZeroU16::MIN;
    a.upstream = a
        .upstream
        .with_weights(high, [("batch".into(), low)].into())
        .unwrap();
    b.upstream = b
        .upstream
        .with_weights(low, [("batch".into(), high)].into())
        .unwrap();
    let gateway = gateway(vec![a, b], &models, Observer::new(None).unwrap());

    for path in [CHAT, RESPONSES, MESSAGES] {
        for (model, majority, minority) in [("shared", "a", "b"), ("batch", "b", "a")] {
            let mut selected = Vec::new();
            for _ in 0..8 {
                let response = json_body(send(&gateway, path, model, false).await).await;
                selected.push(response["instance"].as_str().unwrap().to_owned());
            }
            assert_eq!(
                selected
                    .iter()
                    .filter(|instance| *instance == majority)
                    .count(),
                6
            );
            assert_eq!(
                selected
                    .iter()
                    .filter(|instance| *instance == minority)
                    .count(),
                2
            );
            assert!(selected[..3].iter().any(|instance| instance == minority));
        }
    }
}

#[tokio::test]
async fn isolates_ejected_routes_by_public_model_and_endpoint_when_enabled() {
    let models = ["unhealthy", "healthy"];
    let protocols = [Protocol::ChatCompletions, Protocol::Responses];
    let router = Router::new()
        .route(
            CHAT,
            post(|Json(request): Json<Value>| async move {
                let status = if request["model"] == "unhealthy" {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::OK
                };
                (status, Json(json!({"instance":"primary"})))
            }),
        )
        .route(
            RESPONSES,
            post(|| async { Json(json!({"instance":"primary"})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    for isolate in [false, true] {
        let primary = UpstreamInstance {
            name: "primary".into(),
            upstream: Upstream::with_models(
                format!("http://{address}/v1").parse().unwrap(),
                None,
                models.iter().map(|model| (*model).into()).collect(),
                Duration::from_secs(2),
                None,
            )
            .unwrap()
            .with_model_failure_isolation(isolate)
            .with_recovery_probe_model("unhealthy".into())
            .unwrap(),
            protocols: protocols.to_vec(),
        };
        let mut backup = backend("backup", &models, &protocols, StatusCode::OK).await;
        backup.upstream = backup.upstream.with_priority(10);
        let pool = UpstreamPool::new(vec![primary, backup])
            .unwrap()
            .with_resilience(ResiliencePolicy {
                consecutive_failures: NonZeroU32::new(1),
                cooldown: Duration::from_secs(60),
                ..Default::default()
            });
        let gateway = gateway_with_pool(pool.clone(), &models, Observer::new(None).unwrap());
        assert_eq!(
            send(&gateway, CHAT, "unhealthy", false).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            json_body(send(&gateway, CHAT, "unhealthy", false).await).await["instance"],
            "backup"
        );
        assert_eq!(
            json_body(send(&gateway, CHAT, "healthy", false).await).await["instance"],
            if isolate { "primary" } else { "backup" }
        );
        assert_eq!(
            json_body(send(&gateway, RESPONSES, "unhealthy", false).await).await["instance"],
            "primary"
        );

        let restricted =
            ClientAccess::new("direct".into(), "gateway-key", vec!["unhealthy".into()])
                .unwrap()
                .with_model_upstreams([("unhealthy".into(), vec!["primary".into()])].into())
                .unwrap();
        let restricted = routed_app(
            pool.clone(),
            AccessControl::new(vec![restricted]).unwrap(),
            Observer::new(None).unwrap(),
        );
        assert_eq!(
            json_body(send(&restricted, CHAT, "unhealthy", false).await).await["error"]["code"],
            "upstreams_unavailable"
        );

        let snapshot = serde_json::to_value(pool.health_snapshot()).unwrap();
        let primary_chat: Vec<_> = snapshot["endpoints"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["instance"] == "primary" && item["endpoint"] == "chat_completions")
            .collect();
        if isolate {
            assert_eq!(primary_chat.len(), 2);
            assert_eq!(primary_chat[0]["model"], "healthy");
            assert_eq!(primary_chat[0]["state"], "available");
            assert!(primary_chat[0]["recovery_probe_model"].is_null());
            assert_eq!(primary_chat[1]["model"], "unhealthy");
            assert_eq!(primary_chat[1]["state"], "cooldown");
            assert_eq!(primary_chat[1]["recovery_probe_model"], "unhealthy");
        } else {
            assert_eq!(primary_chat.len(), 1);
            assert!(primary_chat[0].get("model").is_none());
            assert_eq!(primary_chat[0]["state"], "cooldown");
        }
    }
}

#[tokio::test]
async fn pausing_the_probe_model_allows_other_models_to_recover_a_shared_circuit() {
    let calls = Arc::new(AtomicUsize::new(0));
    let router = Router::new().route(
        CHAT,
        post({
            let calls = calls.clone();
            move |Json(request): Json<Value>| {
                let call = calls.fetch_add(1, Ordering::Relaxed);
                async move {
                    assert_eq!(request["model"], "live");
                    let status = if call == 0 {
                        StatusCode::SERVICE_UNAVAILABLE
                    } else {
                        StatusCode::OK
                    };
                    (status, Json(json!({"ok": call != 0})))
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let models = ["probe", "live"];
    let upstream = Upstream::with_models(
        format!("http://{address}/v1").parse().unwrap(),
        None,
        models.iter().map(|model| (*model).into()).collect(),
        Duration::from_secs(2),
        None,
    )
    .unwrap()
    .with_recovery_probe_model("probe".into())
    .unwrap();
    let pool = UpstreamPool::new_with_suspended_models(
        vec![UpstreamInstance {
            name: "primary".into(),
            upstream,
            protocols: vec![Protocol::ChatCompletions],
        }],
        vec!["probe".into()],
    )
    .unwrap()
    .with_resilience(ResiliencePolicy {
        consecutive_failures: NonZeroU32::new(1),
        cooldown: Duration::from_millis(10),
        ..Default::default()
    });
    let gateway = gateway_with_pool(pool.clone(), &models, Observer::new(None).unwrap());
    assert_eq!(
        send(&gateway, CHAT, "live", false).await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    tokio::time::timeout(Duration::from_secs(1), pool.run_recovery())
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let denied = send(&gateway, CHAT, "probe", false).await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    assert_eq!(json_body(denied).await["error"]["code"], "model_suspended");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        send(&gateway, CHAT, "live", false).await.status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn redistributes_ejected_upstream_weight_within_the_active_priority() {
    let models = ["shared"];
    let protocols = [Protocol::ChatCompletions];
    let (mut failed, light, mut heavy, mut backup) = tokio::join!(
        backend(
            "failed",
            &models,
            &protocols,
            StatusCode::SERVICE_UNAVAILABLE
        ),
        backend("light", &models, &protocols, StatusCode::OK),
        backend("heavy", &models, &protocols, StatusCode::OK),
        backend("backup", &models, &protocols, StatusCode::OK),
    );
    failed.upstream = failed
        .upstream
        .with_weights(NonZeroU16::new(6).unwrap(), Default::default())
        .unwrap();
    heavy.upstream = heavy
        .upstream
        .with_weights(NonZeroU16::new(2).unwrap(), Default::default())
        .unwrap();
    backup.upstream = backup
        .upstream
        .with_weights(NonZeroU16::MAX, Default::default())
        .unwrap()
        .with_priority(10);
    let (logs, mut observed) = tokio::sync::mpsc::channel(16);
    let (exchanges, _archives) = tokio::sync::mpsc::channel(1);
    let gateway = gateway_with_pool(
        UpstreamPool::new(vec![failed, light, heavy, backup])
            .unwrap()
            .with_resilience(ResiliencePolicy {
                max_attempts: NonZeroUsize::new(2).unwrap(),
                consecutive_failures: NonZeroU32::new(1),
                cooldown: Duration::from_secs(60),
            }),
        &models,
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap(),
    );

    let first = send(&gateway, CHAT, "shared", false).await;
    assert_eq!(first.status(), StatusCode::OK);
    let record = observed.try_recv().unwrap();
    assert_eq!(record["upstream_attempts"][0]["upstream"], "failed");
    assert_eq!(record["upstream_attempts"][1]["upstream"], "light");
    let mut counts = HashMap::new();
    for _ in 0..12 {
        let response = json_body(send(&gateway, CHAT, "shared", false).await).await;
        *counts
            .entry(response["instance"].as_str().unwrap().to_owned())
            .or_insert(0) += 1;
        assert_eq!(
            observed.try_recv().unwrap()["upstream_attempts"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }
    assert_eq!(
        counts,
        HashMap::from([("light".into(), 4), ("heavy".into(), 8)])
    );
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
