use std::{fs, path::PathBuf, time::Duration};

use axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    response::Response,
    routing::post,
    Router,
};
use orbigate::{
    observed_app, AccessControl, ArchiveConfig, ClientAccess, Observer, PersistenceSinks, Upstream,
};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tower::ServiceExt;
use uuid::Uuid;

const AUTH: &str = "Bearer gateway-test-key";

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("orbigate-observe-{}", Uuid::new_v4())))
    }

    async fn manifest(&self, id: &str) -> (PathBuf, Value) {
        let path = self.0.join("orbigate-http").join(id);
        let manifest = path.join("exchange.json");
        let data = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(data) = fs::read(&manifest) {
                    break data;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("archive manifest");
        (path, serde_json::from_slice(&data).unwrap())
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn gateway(mock: Router, observer: Observer) -> Router {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    let upstream = Upstream::with_models(
        format!("http://{address}/v1").parse().unwrap(),
        None,
        vec!["test-model".into(), "restricted-model".into()],
        Duration::from_secs(2),
        Some("provider-test-key"),
    )
    .unwrap();
    let client = ClientAccess::new(
        "local".into(),
        "gateway-test-key",
        vec!["test-model".into()],
    )
    .unwrap();
    observed_app(
        upstream,
        AccessControl::new(vec![client]).unwrap(),
        observer,
    )
}

fn request(path: &str, input: &str) -> Request<Body> {
    Request::post(path)
        .header(header::AUTHORIZATION, AUTH)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(input.to_owned()))
        .unwrap()
}

fn request_id(response: &Response) -> String {
    let id = response.headers()["x-request-id"].to_str().unwrap();
    Uuid::parse_str(id).unwrap().to_string()
}

async fn metrics(observer: &Observer) -> String {
    let response = observer
        .metrics_router()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    String::from_utf8(
        to_bytes(response.into_body(), 256 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
}

fn sample(exposition: &str, name: &str, expected_labels: &[&str]) -> u64 {
    let line = exposition
        .lines()
        .find(|line| {
            line.strip_prefix(name)
                .is_some_and(|rest| rest.starts_with('{') || rest.starts_with(' '))
                && expected_labels.iter().all(|label| line.contains(label))
        })
        .unwrap_or_else(|| panic!("metric {name} {expected_labels:?} missing in {exposition}"));
    line.split_whitespace().last().unwrap().parse().unwrap()
}

#[tokio::test]
async fn reports_persistence_backlog_and_rejected_records_without_blocking_requests() {
    let (logs, log_rx) = mpsc::channel(1);
    let (exchanges, _exchange_rx) = mpsc::channel(1);
    let observer =
        Observer::with_persistence(None, Some(PersistenceSinks { logs, exchanges })).unwrap();
    let app = gateway(
        Router::new().route(
            "/v1/chat/completions",
            post(|| async { axum::Json(json!({"choices": []})) }),
        ),
        observer.clone(),
    )
    .await;
    let send = || async {
        let response = app
            .clone()
            .oneshot(request(
                "/v1/chat/completions",
                r#"{"model":"test-model","messages":[{"role":"user","content":"hi"}]}"#,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        to_bytes(response.into_body(), 1024).await.unwrap();
    };
    send().await;
    send().await;
    let exposition = metrics(&observer).await;
    assert_eq!(
        sample(
            &exposition,
            "orbigate_persistence_queue_depth",
            &["queue=\"log\""]
        ),
        1
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_persistence_records_total",
            &["queue=\"log\"", "outcome=\"queue_full\""]
        ),
        1
    );
    drop(log_rx);
    send().await;
    assert_eq!(
        sample(
            &metrics(&observer).await,
            "orbigate_persistence_records_total",
            &["queue=\"log\"", "outcome=\"queue_closed\""]
        ),
        1
    );
}

#[tokio::test]
async fn archives_four_http_legs_and_correlates_usage_and_auth_failures() {
    const INPUT: &str =
        r#" { "model": "test-model", "messages":[{"role":"user","content":"hi"}] } "#;
    const OUTPUT: &str = r#" {"usage":{"prompt_tokens":12,"prompt_cache_hit_tokens":7,"completion_tokens":4},"choices":[]} "#;
    let directory = Directory::new();
    let observer = Observer::new(Some(ArchiveConfig {
        directory: directory.0.clone(),
        retention: Duration::from_secs(3600),
        max_bytes: 1024 * 1024,
    }))
    .unwrap();
    let mock = Router::new().route(
        "/v1/chat/completions",
        post(
            |headers: axum::http::HeaderMap, body: axum::body::Bytes| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer provider-test-key");
                let input: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(input["model"], "test-model");
                (
                    [
                        ("content-type", "application/json"),
                        ("x-request-id", "req-fixture-json"),
                    ],
                    OUTPUT,
                )
            },
        ),
    );
    let gateway = gateway(mock, observer.clone()).await;

    let denied = gateway
        .clone()
        .oneshot(Request::get("/v1/models").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    let denied_id = request_id(&denied);

    let response = gateway
        .oneshot(request(
            "/v1/chat/completions?api_key=do-not-save&keep=yes",
            INPUT,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let id = request_id(&response);
    assert_eq!(
        response.headers()["x-upstream-request-id"],
        "req-fixture-json"
    );
    assert_ne!(id, "req-fixture-json");
    assert_eq!(to_bytes(response.into_body(), 4096).await.unwrap(), OUTPUT);
    let (dir, manifest) = directory.manifest(&id).await;
    assert_eq!(manifest["archive_state"], "complete");
    assert_eq!(manifest["request_id"], id);
    assert_eq!(
        manifest["upstream_attempts"][0]["upstream_request_id"],
        "req-fixture-json"
    );
    assert_eq!(
        manifest["usage"],
        json!({"input":12,"input_cache_hit":7,"output":4})
    );
    for leg in [
        "client_request",
        "upstream_request",
        "upstream_response",
        "client_response",
    ] {
        assert_eq!(manifest["stages"][leg]["state"], "complete");
        assert!(dir.join(format!("{leg}.body")).is_file());
    }
    assert_eq!(
        fs::read(dir.join("client_request.body")).unwrap(),
        INPUT.as_bytes()
    );
    assert_eq!(
        fs::read(dir.join("upstream_response.body")).unwrap(),
        OUTPUT.as_bytes()
    );
    assert_eq!(
        fs::read(dir.join("client_response.body")).unwrap(),
        OUTPUT.as_bytes()
    );
    let forwarded = fs::read(dir.join("upstream_request.body")).unwrap();
    assert_ne!(forwarded, INPUT.as_bytes());
    assert_eq!(
        serde_json::from_slice::<Value>(&forwarded).unwrap(),
        serde_json::from_str::<Value>(INPUT).unwrap()
    );
    let metadata = manifest.to_string();
    assert!(!metadata.contains("gateway-test-key"));
    assert!(!metadata.contains("provider-test-key"));
    assert!(!metadata.contains("do-not-save"));
    assert!(metadata.contains("keep=yes"));
    assert!(!dir.parent().unwrap().join(denied_id).exists());

    let exposition = metrics(&observer).await;
    assert_eq!(
        sample(
            &exposition,
            "orbigate_requests_total",
            &["outcome=\"unauthenticated\""]
        ),
        1
    );
    assert_eq!(sample(&exposition, "orbigate_requests_in_flight", &[]), 0);
    assert_eq!(
        sample(
            &exposition,
            "orbigate_upstream_tokens_total",
            &["category=\"input\""]
        ),
        12
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_upstream_tokens_total",
            &["category=\"input_cache_hit\""]
        ),
        7
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_upstream_tokens_total",
            &["category=\"output\""]
        ),
        4
    );
    assert!(!exposition.contains(&id));
}

#[tokio::test]
async fn measures_first_model_output_separately_in_logs_archives_and_metrics() {
    use axum::{body::Bytes, Json};
    use futures_util::{stream, StreamExt};
    use std::{convert::Infallible, sync::Arc};
    use tokio::sync::Notify;

    let directory = Directory::new();
    let (logs, mut recorded) = mpsc::channel(8);
    let (exchanges, _archived) = mpsc::channel(8);
    let observer = Observer::with_persistence(
        Some(ArchiveConfig {
            directory: directory.0.clone(),
            retention: Duration::from_secs(60),
            max_bytes: 1024 * 1024,
        }),
        Some(PersistenceSinks { logs, exchanges }),
    )
    .unwrap();
    let release = Arc::new(Notify::new());
    let mut upstream = Router::new();
    for (route, metadata, output, terminal) in [
        (
            "/v1/chat/completions",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"idea\"}}]}\n\n",
            "data: [DONE]\n\n",
        ),
        (
            "/v1/responses",
            "event: response.created\ndata: {}\n\n",
            "event: response.function_call_arguments.delta\ndata: {\"delta\":\"{\"}\n\n",
            "event: response.completed\ndata: {}\n\n",
        ),
        (
            "/v1/messages",
            "event: message_start\ndata: {}\n\n",
            "event: content_block_delta\ndata: {\"delta\":{\"text\":\"hello\"}}\n\n",
            "event: message_stop\ndata: {}\n\n",
        ),
    ] {
        let release = release.clone();
        upstream = upstream.route(
            route,
            post(move |Json(body): Json<Value>| async move {
                let fragments =
                    stream::iter([Ok::<_, Infallible>(Bytes::from_static(metadata.as_bytes()))])
                        .chain(stream::once(async move {
                            release.notified().await;
                            let next = if body["max_tokens"] == 8 { "" } else { output };
                            Ok(Bytes::from_static(next.as_bytes()))
                        }))
                        .chain(stream::iter([Ok(Bytes::from_static(terminal.as_bytes()))]));
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from_stream(fragments),
                )
            }),
        );
    }
    let gateway = gateway(upstream, observer.clone()).await;
    for (route, has_output) in [
        ("/v1/chat/completions", true),
        ("/v1/responses", true),
        ("/v1/messages", true),
        ("/v1/chat/completions", false),
    ] {
        let input = json!({"model":"test-model", "stream":true, "messages":[{}], "input":"test",
            "max_tokens":if has_output {16} else {8}});
        let response = gateway
            .clone()
            .oneshot(request(route, &input.to_string()))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let id = request_id(&response);
        let mut body = response.into_body().into_data_stream();
        assert!(body.next().await.unwrap().is_ok());
        release.notify_one();
        while let Some(chunk) = body.next().await {
            chunk.unwrap();
        }
        let record = recorded.try_recv().unwrap();
        assert_eq!(record["request_id"], id);
        let first_event = record["sse_first_event_seconds"].as_f64().unwrap();
        if has_output {
            assert!(record["sse_first_output_seconds"].as_f64().unwrap() > first_event);
        } else {
            assert!(record["sse_first_output_seconds"].is_null());
        }
        let (_, archive) = directory.manifest(&id).await;
        assert_eq!(
            archive["sse_first_output_seconds"],
            record["sse_first_output_seconds"]
        );
    }
    let exposition = metrics(&observer).await;
    for endpoint in ["chat_completions", "responses", "messages"] {
        assert_eq!(
            sample(
                &exposition,
                "orbigate_sse_first_output_seconds_count",
                &[&format!("endpoint=\"{endpoint}\"")]
            ),
            1
        );
    }
}

#[tokio::test]
async fn attributes_sse_usage_per_category_once_and_counts_truncation() {
    let observer = Observer::new(None).unwrap();
    let mock = Router::new()
        .route("/v1/chat/completions", post(|| async {
            ([(header::CONTENT_TYPE, "text/event-stream")], "data: {\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":5}}\n\ndata: [DONE]\n\n")
        }))
        .route("/v1/responses", post(|| async {
            ([(header::CONTENT_TYPE, "text/event-stream")], "event: response.completed\ndata: {\"response\":{\"usage\":{\"input_tokens\":8,\"input_tokens_details\":{\"cached_tokens\":0},\"output_tokens\":2}}}\n\n")
        }))
        .route("/v1/messages", post(|axum::Json(input): axum::Json<Value>| async move {
            let start = "event: message_start\ndata: {\"message\":{\"usage\":{\"input_tokens\":5,\"cache_read_input_tokens\":3,\"cache_creation_input_tokens\":2,\"output_tokens\":1}}}\n\n";
            let update = "event: message_delta\ndata: {\"usage\":{\"output_tokens\":4}}\n\n";
            let body = if input["max_tokens"] == 8 {
                let stopped = "event: message_delta\ndata: {\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":3}}\n\n";
                format!("{start}{stopped}{update}event: message_stop\ndata: {{}}\n\n")
            } else {
                format!("{start}{update}")
            };
            ([(header::CONTENT_TYPE, "text/event-stream")], body)
        }));
    let gateway = gateway(mock, observer.clone()).await;
    for (route, body, complete) in [
        (
            "/v1/chat/completions",
            r#"{"model":"test-model","stream":true,"messages":[{}]}"#,
            true,
        ),
        (
            "/v1/responses",
            r#"{"model":"test-model","stream":true,"input":"test"}"#,
            true,
        ),
        (
            "/v1/messages",
            r#"{"model":"test-model","stream":true,"messages":[{}],"max_tokens":8}"#,
            true,
        ),
        (
            "/v1/messages",
            r#"{"model":"test-model","stream":true,"messages":[{}],"max_tokens":9}"#,
            false,
        ),
    ] {
        let response = gateway.clone().oneshot(request(route, body)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(to_bytes(response.into_body(), 4096).await.is_ok(), complete);
    }
    let exposition = metrics(&observer).await;
    assert_eq!(
        sample(
            &exposition,
            "orbigate_usage_records_total",
            &[
                "category=\"input_cache_hit\"",
                "endpoint=\"chat_completions\"",
                "state=\"missing\""
            ]
        ),
        1
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_usage_records_total",
            &[
                "category=\"input_cache_hit\"",
                "endpoint=\"responses\"",
                "state=\"reported\""
            ]
        ),
        1
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_usage_records_total",
            &[
                "category=\"output\"",
                "endpoint=\"messages\"",
                "state=\"partial\""
            ]
        ),
        1
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_upstream_tokens_total",
            &["category=\"input\"", "endpoint=\"messages\""]
        ),
        10
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_upstream_tokens_total",
            &["category=\"input_cache_write\"", "endpoint=\"messages\""]
        ),
        2
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_usage_records_total",
            &["category=\"input_cache_write\"", "state=\"partial\""]
        ),
        1
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_upstream_tokens_total",
            &["category=\"output\"", "endpoint=\"messages\""]
        ),
        4
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_requests_total",
            &["outcome=\"stream_truncated\""]
        ),
        1
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_sse_first_event_seconds_count",
            &["endpoint=\"messages\""]
        ),
        2
    );
    assert_eq!(sample(&exposition, "orbigate_requests_in_flight", &[]), 0);
}

#[tokio::test]
async fn archive_budget_failure_leaves_the_gateway_response_usable() {
    let directory = Directory::new();
    let observer = Observer::new(Some(ArchiveConfig {
        directory: directory.0.clone(),
        retention: Duration::from_secs(3600),
        max_bytes: 1,
    }))
    .unwrap();
    let mock = Router::new().route(
        "/v1/responses",
        post(|| async {
            (
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"object":"response"}"#,
            )
        }),
    );
    let response = gateway(mock, observer.clone())
        .await
        .oneshot(request(
            "/v1/responses",
            r#"{"model":"test-model","input":"test"}"#,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(response.into_body(), 4096).await.unwrap(),
        r#"{"object":"response"}"#
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if metrics(&observer)
                .await
                .contains("orbigate_archive_exchanges_total{state=\"failed\"} 1")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn client_disconnect_keeps_confirmed_usage_and_partial_archive() {
    use axum::body::Bytes;
    use futures_util::{stream, StreamExt};
    use std::{convert::Infallible, future::pending};
    use tokio::sync::mpsc;

    struct SignalOnDrop(mpsc::UnboundedSender<()>);
    impl Drop for SignalOnDrop {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }

    const FIRST: &str = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":3}}\n\n"
    );
    let (closed, mut disconnected) = mpsc::unbounded_channel();
    let mock = Router::new().route(
        "/v1/chat/completions",
        post(move || async move {
            let signal = SignalOnDrop(closed);
            let wait = async move {
                let _signal = signal;
                pending::<Result<Bytes, Infallible>>().await
            };
            let chunks = stream::iter([Ok::<_, Infallible>(Bytes::from_static(FIRST.as_bytes()))])
                .chain(stream::once(wait));
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(chunks),
            )
        }),
    );
    let directory = Directory::new();
    let observer = Observer::new(Some(ArchiveConfig {
        directory: directory.0.clone(),
        retention: Duration::from_secs(3600),
        max_bytes: 1024 * 1024,
    }))
    .unwrap();
    let response = gateway(mock, observer.clone())
        .await
        .oneshot(request(
            "/v1/chat/completions",
            r#"{"model":"test-model","messages":[{}],"stream":true}"#,
        ))
        .await
        .unwrap();
    let id = request_id(&response);
    let mut body = response.into_body().into_data_stream();
    assert_eq!(body.next().await.unwrap().unwrap(), FIRST);
    drop(body);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), disconnected.recv())
            .await
            .unwrap(),
        Some(())
    );

    let (path, manifest) = directory.manifest(&id).await;
    assert_eq!(manifest["archive_state"], "partial");
    assert_eq!(manifest["outcome"], "client_cancelled");
    assert_eq!(manifest["usage_final"], true);
    assert_eq!(
        manifest["usage"],
        json!({"input":8,"input_cache_hit":null,"output":3})
    );
    for leg in ["upstream_response", "client_response"] {
        assert_eq!(manifest["stages"][leg]["state"], "partial");
        assert_eq!(
            fs::read(path.join(format!("{leg}.body"))).unwrap(),
            FIRST.as_bytes()
        );
    }
    let exposition = metrics(&observer).await;
    assert_eq!(
        sample(
            &exposition,
            "orbigate_requests_total",
            &["outcome=\"client_cancelled\""]
        ),
        1
    );
    assert_eq!(sample(&exposition, "orbigate_requests_in_flight", &[]), 0);
}

#[tokio::test]
async fn preserves_observed_upstream_bytes_beyond_the_client_terminal_event() {
    const TERMINAL: &str = "data: [DONE]\n\n";
    const UPSTREAM_BODY: &str = "data: [DONE]\n\n: trailing heartbeat\n\n";
    let directory = Directory::new();
    let observer = Observer::new(Some(ArchiveConfig {
        directory: directory.0.clone(),
        retention: Duration::from_secs(3600),
        max_bytes: 1024 * 1024,
    }))
    .unwrap();
    let mock = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            (
                [
                    ("content-type", "text/event-stream"),
                    ("x-request-id", "req-fixture-sse"),
                ],
                UPSTREAM_BODY,
            )
        }),
    );
    let response = gateway(mock, observer)
        .await
        .oneshot(request(
            "/v1/chat/completions",
            r#"{"model":"test-model","messages":[{}],"stream":true}"#,
        ))
        .await
        .unwrap();
    let id = request_id(&response);
    assert_eq!(
        response.headers()["x-upstream-request-id"],
        "req-fixture-sse"
    );
    assert_eq!(
        to_bytes(response.into_body(), 4096).await.unwrap(),
        TERMINAL
    );
    let (path, manifest) = directory.manifest(&id).await;
    assert_eq!(manifest["archive_state"], "complete");
    assert_eq!(
        manifest["upstream_attempts"][0]["upstream_request_id"],
        "req-fixture-sse"
    );
    assert_eq!(
        fs::read(path.join("upstream_response.body")).unwrap(),
        UPSTREAM_BODY.as_bytes()
    );
    assert_eq!(
        fs::read(path.join("client_response.body")).unwrap(),
        TERMINAL.as_bytes()
    );
}

#[tokio::test]
async fn failed_response_without_final_usage_preserves_provisional_counts() {
    let directory = Directory::new();
    let observer = Observer::new(Some(ArchiveConfig {
        directory: directory.0.clone(),
        retention: Duration::from_secs(3600),
        max_bytes: 1024 * 1024,
    }))
    .unwrap();
    let mock = Router::new().route(
        "/v1/responses",
        post(|| async {
            ([(header::CONTENT_TYPE, "text/event-stream")], concat!(
                "event: response.in_progress\ndata: {\"response\":{\"usage\":{\"input_tokens\":8,\"output_tokens\":2}}}\n\n",
                "event: response.failed\ndata: {\"response\":{\"status\":\"failed\"}}\n\n"
            ))
        }),
    );
    let response = gateway(mock, observer)
        .await
        .oneshot(request(
            "/v1/responses",
            r#"{"model":"test-model","input":"test","stream":true}"#,
        ))
        .await
        .unwrap();
    let id = request_id(&response);
    to_bytes(response.into_body(), 4096).await.unwrap();
    let (_, manifest) = directory.manifest(&id).await;
    assert_eq!(manifest["outcome"], "upstream_stream_error");
    assert_eq!(manifest["usage_final"], false);
    assert_eq!(manifest["usage"]["input"], 8);
}

#[tokio::test]
async fn records_local_rejection_and_upstream_timeout_distinctly() {
    let directory = Directory::new();
    let (logs, mut records) = mpsc::channel(8);
    let (exchanges, _exchange_rx) = mpsc::channel(8);
    let observer = Observer::with_persistence(
        Some(ArchiveConfig {
            directory: directory.0.clone(),
            retention: Duration::from_secs(3600),
            max_bytes: 1024 * 1024,
        }),
        Some(PersistenceSinks { logs, exchanges }),
    )
    .unwrap();
    let mock = Router::new().route(
        "/v1/chat/completions",
        post(|| async { std::future::pending::<axum::Json<Value>>().await }),
    );
    let gateway = gateway(mock, observer.clone()).await;
    for (path, input, status, outcome, model) in [
        (
            "/v1/messages",
            r#"{"model":"restricted-model","messages":[{}]}"#,
            StatusCode::FORBIDDEN,
            "model_access_denied",
            Some("restricted-model"),
        ),
        (
            "/v1/chat/completions",
            r#"{"model":"unknown-model","messages":[{}]}"#,
            StatusCode::FORBIDDEN,
            "model_access_denied",
            None,
        ),
        (
            "/v1/chat/completions",
            "{",
            StatusCode::BAD_REQUEST,
            "invalid_json",
            None,
        ),
        (
            "/v1/responses",
            r#"{"input":"test"}"#,
            StatusCode::BAD_REQUEST,
            "invalid_model",
            None,
        ),
        (
            "/v1/messages",
            r#"{"model":"test-model","messages":[]}"#,
            StatusCode::BAD_REQUEST,
            "invalid_messages",
            Some("test-model"),
        ),
        (
            "/v1/chat/completions",
            r#"{"model":"test-model","messages":[{}],"stream":1}"#,
            StatusCode::BAD_REQUEST,
            "invalid_stream",
            Some("test-model"),
        ),
    ] {
        let response = gateway.clone().oneshot(request(path, input)).await.unwrap();
        assert_eq!(response.status(), status);
        let id = request_id(&response);
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        if path == "/v1/messages" {
            let kind = if status == StatusCode::FORBIDDEN {
                "permission_error"
            } else {
                "invalid_request_error"
            };
            assert_eq!(body["error"]["type"], kind);
            assert!(body["error"].get("code").is_none());
        } else {
            assert_eq!(body["error"]["code"], outcome);
        }
        let record = records.try_recv().unwrap();
        assert_eq!(record["request_id"], id);
        assert_eq!(record["outcome"], outcome);
        assert_eq!(record["model"].as_str(), model);
        assert_eq!(record["upstream_attempts"], json!([]));
        let (_, manifest) = directory.manifest(&id).await;
        assert_eq!(manifest["outcome"], outcome);
        assert_eq!(manifest["model"].as_str(), model);
        assert_eq!(
            manifest["stages"]["upstream_request"]["state"],
            "not_attempted"
        );
    }
    let timed_out = gateway
        .oneshot(request(
            "/v1/chat/completions",
            r#"{"model":"test-model","messages":[{}]}"#,
        ))
        .await
        .unwrap();
    assert_eq!(timed_out.status(), StatusCode::GATEWAY_TIMEOUT);
    to_bytes(timed_out.into_body(), 4096).await.unwrap();
    let exposition = metrics(&observer).await;
    assert_eq!(
        sample(
            &exposition,
            "orbigate_requests_total",
            &["outcome=\"model_access_denied\"", "endpoint=\"messages\""]
        ),
        1
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_requests_total",
            &["outcome=\"upstream_timeout\""]
        ),
        1
    );
    assert_eq!(
        sample(
            &exposition,
            "orbigate_usage_records_total",
            &["category=\"input\"", "state=\"missing\""]
        ),
        1
    );
}
