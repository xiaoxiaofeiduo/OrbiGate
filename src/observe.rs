use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::{Body, Bytes},
    extract::{Request, State},
    http::{header::CONTENT_TYPE, HeaderMap, HeaderValue, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use futures_util::stream;
use http_body::Body as _;
use http_body_util::{BodyExt, StreamBody};
use prometheus::{
    core::Collector, Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec,
    Opts, Registry, TextEncoder,
};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::mpsc::{error::TrySendError, Sender};
use uuid::Uuid;

pub use crate::archive::{ArchiveConfig, ArchivedExchange};
use crate::{
    access::CredentialSlot,
    archive::{Archive, Capture, Leg},
    usage::Usage,
    ClientAccess, ModelPrice, PendingWrite, Protocol, QuotaDenial, QuotaRule, RecoverySpool,
};

#[derive(Clone)]
pub struct Observer(Arc<Metrics>, Option<Arc<RequestOrigin>>);

struct RequestOrigin {
    node_id: String,
    config_revision: i64,
}

pub struct PersistenceSinks {
    pub logs: Sender<Value>,
    pub exchanges: Sender<ArchivedExchange>,
}

#[derive(Clone)]
pub struct PersistenceMetrics(IntCounterVec);

impl PersistenceMetrics {
    pub fn record(&self, queue: &'static str, outcome: &'static str) {
        self.0.with_label_values(&[queue, outcome]).inc();
    }

    pub(crate) fn dropped<T>(&self, queue: &'static str, error: TrySendError<T>) {
        self.record(
            queue,
            match error {
                TrySendError::Full(_) => "queue_full",
                TrySendError::Closed(_) => "queue_closed",
            },
        );
    }
}

struct Metrics {
    registry: Registry,
    requests: IntCounterVec,
    upstream_attempts: IntCounterVec,
    duration: HistogramVec,
    headers: HistogramVec,
    first_event: HistogramVec,
    first_output: HistogramVec,
    in_flight: IntGauge,
    tokens: IntCounterVec,
    cache_comparable: IntCounterVec,
    usage: IntCounterVec,
    archive_outcomes: IntCounterVec,
    archive: Option<Archive>,
    archive_enabled: bool,
    persistence: Option<PersistenceSinks>,
    recovery: Option<Arc<RecoverySpool>>,
    persistence_outcomes: PersistenceMetrics,
    persistence_queue_depth: IntGaugeVec,
    recovery_bytes: Option<IntGauge>,
}

impl Observer {
    pub fn new(archive: Option<ArchiveConfig>) -> Result<Self, prometheus::Error> {
        Self::with_persistence(archive, None)
    }

    pub fn with_persistence(
        archive: Option<ArchiveConfig>,
        persistence: Option<PersistenceSinks>,
    ) -> Result<Self, prometheus::Error> {
        Self::with_recovery(archive, persistence, None)
    }

    pub fn with_recovery(
        archive: Option<ArchiveConfig>,
        persistence: Option<PersistenceSinks>,
        recovery: Option<Arc<RecoverySpool>>,
    ) -> Result<Self, prometheus::Error> {
        let registry = Registry::new();
        let requests = registered(
            &registry,
            IntCounterVec::new(
                Opts::new(
                    "orbigate_requests_total",
                    "Completed or cancelled model API requests",
                ),
                &["endpoint", "stream", "outcome"],
            )?,
        )?;
        let upstream_attempts = registered(
            &registry,
            IntCounterVec::new(
                Opts::new(
                    "orbigate_upstream_attempts_total",
                    "Attempts sent to a configured upstream instance",
                ),
                &["endpoint", "model", "upstream"],
            )?,
        )?;
        let duration = histogram(
            &registry,
            "orbigate_request_duration_seconds",
            "Elapsed time at the gateway",
            &["endpoint", "stream"],
        )?;
        let headers = histogram(
            &registry,
            "orbigate_upstream_response_headers_seconds",
            "Time to upstream response headers",
            &["endpoint", "stream"],
        )?;
        let first_event = histogram(
            &registry,
            "orbigate_sse_first_event_seconds",
            "Time to first complete SSE data event",
            &["endpoint"],
        )?;
        let first_output = histogram(
            &registry,
            "orbigate_sse_first_output_seconds",
            "Time to first complete SSE event carrying model output",
            &["endpoint"],
        )?;
        let in_flight = registered(
            &registry,
            IntGauge::new("orbigate_requests_in_flight", "Active model API requests")?,
        )?;
        let tokens = registered(
            &registry,
            IntCounterVec::new(
                Opts::new(
                    "orbigate_upstream_tokens_total",
                    "Final provider-reported token usage",
                ),
                &["endpoint", "model", "category"],
            )?,
        )?;
        let cache_comparable = registered(
            &registry,
            IntCounterVec::new(
                Opts::new(
                    "orbigate_cache_comparable_tokens_total",
                    "Tokens from requests reporting both input and cached input",
                ),
                &["endpoint", "model", "category"],
            )?,
        )?;
        let usage = registered(
            &registry,
            IntCounterVec::new(
                Opts::new(
                    "orbigate_usage_records_total",
                    "Token reporting coverage for upstream attempts",
                ),
                &["endpoint", "stream", "category", "state"],
            )?,
        )?;
        let archive_outcomes = registered(
            &registry,
            IntCounterVec::new(
                Opts::new(
                    "orbigate_archive_exchanges_total",
                    "HTTP exchange archive outcomes",
                ),
                &["state"],
            )?,
        )?;
        let persistence_outcomes = PersistenceMetrics(registered(
            &registry,
            IntCounterVec::new(
                Opts::new(
                    "orbigate_persistence_records_total",
                    "PostgreSQL persistence outcomes by queue",
                ),
                &["queue", "outcome"],
            )?,
        )?);
        let persistence_queue_depth = registered(
            &registry,
            IntGaugeVec::new(
                Opts::new(
                    "orbigate_persistence_queue_depth",
                    "Records waiting for a PostgreSQL writer",
                ),
                &["queue"],
            )?,
        )?;
        let recovery_bytes = recovery
            .as_ref()
            .map(|_| {
                registered(
                    &registry,
                    IntGauge::new(
                        "orbigate_persistence_recovery_bytes",
                        "Disk bytes used by pending and quarantined persistence records",
                    )?,
                )
            })
            .transpose()?;
        if persistence.is_some() {
            for queue in ["log", "exchange"] {
                for outcome in [
                    "written",
                    "write_failed",
                    "queue_full",
                    "queue_closed",
                    "deferred",
                    "replayed",
                    "recovery_failed",
                ] {
                    persistence_outcomes.0.with_label_values(&[queue, outcome]);
                }
            }
        }
        let archive_enabled = archive.is_some();
        let exchange_sink = persistence
            .as_ref()
            .map(|sinks| (sinks.exchanges.clone(), persistence_outcomes.clone()));
        let archive = archive.and_then(|config| {
            match Archive::open(
                config,
                archive_outcomes.clone(),
                exchange_sink,
                recovery.clone(),
            ) {
                Ok(archive) => Some(archive),
                Err(error) => {
                    tracing::warn!(%error, "HTTP archive unavailable");
                    None
                }
            }
        });
        Ok(Self(
            Arc::new(Metrics {
                registry,
                requests,
                upstream_attempts,
                duration,
                headers,
                first_event,
                first_output,
                in_flight,
                tokens,
                cache_comparable,
                usage,
                archive_outcomes,
                archive,
                archive_enabled,
                persistence,
                recovery,
                persistence_outcomes,
                persistence_queue_depth,
                recovery_bytes,
            }),
            None,
        ))
    }

    /// Labels requests observed by a managed router without changing its shared metrics.
    pub fn with_request_origin(mut self, node_id: &str, config_revision: i64) -> Self {
        self.1 = Some(Arc::new(RequestOrigin {
            node_id: node_id.to_owned(),
            config_revision,
        }));
        self
    }

    pub fn persistence_metrics(&self) -> PersistenceMetrics {
        self.0.persistence_outcomes.clone()
    }

    pub fn metrics_router(&self) -> Router {
        Router::new()
            .route("/metrics", get(metrics))
            .with_state(self.clone())
    }
}

fn registered<T: Collector + Clone + 'static>(
    registry: &Registry,
    metric: T,
) -> Result<T, prometheus::Error> {
    registry.register(Box::new(metric.clone()))?;
    Ok(metric)
}

fn histogram(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<HistogramVec, prometheus::Error> {
    registered(
        registry,
        HistogramVec::new(
            HistogramOpts::new(name, help).buckets(vec![
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5., 10., 30., 60., 120.,
            ]),
            labels,
        )?,
    )
}

async fn metrics(State(observer): State<Observer>) -> Response {
    if let Some(sinks) = &observer.0.persistence {
        let depth = &observer.0.persistence_queue_depth;
        depth
            .with_label_values(&["log"])
            .set((sinks.logs.max_capacity() - sinks.logs.capacity()) as i64);
        depth
            .with_label_values(&["exchange"])
            .set((sinks.exchanges.max_capacity() - sinks.exchanges.capacity()) as i64);
    }
    if let (Some(spool), Some(bytes)) = (&observer.0.recovery, &observer.0.recovery_bytes) {
        bytes.set(spool.bytes_used() as i64);
    }
    let encoder = TextEncoder::new();
    match encoder.encode_to_string(&observer.0.registry.gather()) {
        Ok(body) => ([(CONTENT_TYPE, encoder.format_type())], body).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

pub(crate) type Observation = Arc<Exchange>;

pub(crate) struct Exchange {
    id: Uuid,
    started: Instant,
    started_unix_ms: u64,
    endpoint: &'static str,
    token_count: bool,
    method: String,
    observer: Observer,
    data: Mutex<Record>,
}

#[derive(Default)]
struct Record {
    client: Option<String>,
    client_credential_slot: Option<&'static str>,
    client_credential_ref: Option<String>,
    tenant: Option<String>,
    quota_reservation: bool,
    quota_denial: Option<Value>,
    traffic_denial: Option<Value>,
    request_limit: Option<Value>,
    price: Option<ModelPrice>,
    model: Option<String>,
    upstream: Option<String>,
    session_affinity: bool,
    stream: Option<bool>,
    status: Option<u16>,
    upstream_status: Option<u16>,
    upstream_started: Option<Instant>,
    header_seconds: Option<f64>,
    first_event_seconds: Option<f64>,
    first_output_seconds: Option<f64>,
    outcome: Option<&'static str>,
    usage: Usage,
    counted_input_tokens: Option<u64>,
    final_usage: bool,
    usage_limit: bool,
    archive_requested: bool,
    archive_metadata_only: bool,
    capture: Option<Arc<Capture>>,
    legs: HashMap<Leg, Stage>,
    attempts: Vec<Attempt>,
    upstream_skips: Vec<UpstreamSkip>,
}

#[derive(Serialize)]
struct UpstreamSkip {
    upstream: String,
    reason: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_after_seconds: Option<u64>,
}

#[derive(Serialize)]
struct Attempt {
    upstream: Option<String>,
    upstream_model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    upstream_request_id: Option<String>,
    status: Option<u16>,
    header_seconds: Option<f64>,
    outcome: Option<&'static str>,
}

#[derive(Serialize)]
struct Stage {
    method_or_status: String,
    target: Option<String>,
    headers: Vec<Header>,
    trailers: Vec<Header>,
    bytes: u64,
    complete: bool,
    observed_at_seconds: f64,
}

#[derive(Serialize)]
struct Header {
    name: String,
    value: Value,
}

pub(crate) async fn request(
    State(observer): State<Observer>,
    mut request: Request,
    next: Next,
) -> Response {
    use crate::upstream::Endpoint;

    let endpoint = Endpoint::ALL
        .into_iter()
        .find(|endpoint| endpoint.route() == request.uri().path());
    observer.0.in_flight.inc();
    let context = Arc::new(Exchange {
        id: Uuid::new_v4(),
        started: Instant::now(),
        started_unix_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
        endpoint: endpoint.map_or("models", Endpoint::name),
        token_count: endpoint.is_some_and(Endpoint::counts_tokens),
        method: request.method().to_string(),
        observer,
        data: Mutex::new(Record::default()),
    });
    let mut guard = Finish {
        context: context.clone(),
        complete: false,
    };
    request.extensions_mut().insert(context.clone());
    let mut response = next.run(request).await;
    let request_id =
        HeaderValue::from_str(&context.id.to_string()).expect("request UUID is a header value");
    if endpoint.is_some_and(|endpoint| endpoint.protocol() == Protocol::Messages) {
        response
            .headers_mut()
            .entry("request-id")
            .or_insert_with(|| request_id.clone());
    }
    response.headers_mut().insert("x-request-id", request_id);
    let status = response.status();
    let stream = {
        let mut data = context.data.lock().unwrap();
        data.status = Some(status.as_u16());
        if status != StatusCode::UNAUTHORIZED {
            if let Some(crate::api::GatewayErrorCode(code)) = response.extensions().get().copied() {
                // Keep policy-specific and upstream outcomes recorded by the forwarding path.
                data.outcome.get_or_insert(code);
            }
        }
        data.stream == Some(true) && status.is_success()
    };
    context.head(
        Leg::ClientResponse,
        status.as_u16().to_string(),
        None,
        response.headers(),
    );
    if stream || context.capturing() {
        let (parts, body) = response.into_parts();
        return Response::from_parts(parts, tap(body, context, Leg::ClientResponse, Some(guard)));
    }

    guard.complete = true;
    response
}

struct Finish {
    context: Observation,
    complete: bool,
}

impl Drop for Finish {
    fn drop(&mut self) {
        self.context.finish(self.complete);
    }
}

pub(crate) fn authenticated(
    context: &Observation,
    mut request: Request,
    client: &ClientAccess,
    slot: CredentialSlot,
) -> Request {
    {
        let mut data = context.data.lock().unwrap();
        identify_client(&mut data, client, slot);
        data.archive_metadata_only = client.archive_metadata_only();
        if !data.archive_metadata_only {
            data.archive_requested = context.observer.0.archive_enabled;
            data.capture = context
                .observer
                .0
                .archive
                .as_ref()
                .and_then(|archive| archive.begin(context.id));
        }
    }
    if context.capturing() {
        context.head(
            Leg::ClientRequest,
            request.method().to_string(),
            Some(redact_target(&request.uri().to_string())),
            request.headers(),
        );
        let (parts, body) = request.into_parts();
        request = Request::from_parts(parts, tap(body, context.clone(), Leg::ClientRequest, None));
    }
    request
}

fn identify_client(data: &mut Record, client: &ClientAccess, slot: CredentialSlot) {
    data.client = Some(client.name().to_owned());
    data.client_credential_slot = Some(slot.as_str());
    data.client_credential_ref = client.credential_ref(slot).map(str::to_owned);
    data.tenant = client.tenant().map(|tenant| tenant.name.clone());
}

pub(crate) fn rejected_client(
    context: &Observation,
    client: &ClientAccess,
    slot: CredentialSlot,
    outcome: &'static str,
) {
    let mut data = context.data.lock().unwrap();
    identify_client(&mut data, client, slot);
    data.outcome = Some(outcome);
}

fn tap(body: Body, context: Observation, leg: Leg, mut guard: Option<Finish>) -> Body {
    if body.is_end_stream() {
        context.end_leg(leg);
        if let Some(guard) = guard.as_mut() {
            guard.complete = true;
        }
        return body;
    }
    Body::new(StreamBody::new(stream::try_unfold(
        (body, context, guard),
        move |(mut body, context, mut guard)| async move {
            let Some(frame) = body.frame().await.transpose()? else {
                context.end_leg(leg);
                if let Some(guard) = guard.as_mut() {
                    guard.complete = true;
                }
                return Ok::<_, axum::Error>(None);
            };
            if let Some(bytes) = frame.data_ref() {
                context.body(leg, bytes.clone());
            }
            if let Some(trailers) = frame.trailers_ref() {
                context.trailers(leg, trailers);
            }
            if body.is_end_stream() {
                context.end_leg(leg);
                if let Some(guard) = guard.as_mut() {
                    guard.complete = true;
                }
            }
            Ok(Some((frame, (body, context, guard))))
        },
    )))
}

impl Exchange {
    pub(crate) fn attempting_quota_reservation(&self) -> Uuid {
        self.data.lock().unwrap().quota_reservation = true;
        self.id
    }
    pub(crate) fn requested_model(&self, model: &str) {
        self.data.lock().unwrap().model = Some(model.to_owned());
    }

    pub(crate) fn quota_denied(&self, denial: &QuotaDenial, rules: &[QuotaRule]) {
        let mut data = self.data.lock().unwrap();
        data.outcome = Some("quota_limited");
        let rules: Vec<_> = denial.rules.iter().filter_map(|blocked| {
            let rule = rules.get(blocked.rule)?;
            let mut details = json!({
                "rule": blocked.rule, "name": rule.name, "period": rule.period, "mode": rule.mode,
                "aggregation": rule.aggregation, "retry_after_seconds": blocked.retry_after_seconds,
                "requests": rule.requests, "tokens": rule.tokens, "token_category": rule.token_category,
                "cost_micros": rule.cost_micros, "currency": rule.currency,
            });
            if let Some(balance) = &blocked.balance {
                details["balance"] = balance.clone();
            }
            Some(details)
        }).collect();
        data.quota_denial =
            Some(json!({"retry_after_seconds": denial.retry_after_seconds, "rules": rules}));
    }

    pub(crate) fn traffic_denied(&self, outcome: &'static str, details: Option<Value>) {
        let mut data = self.data.lock().unwrap();
        data.outcome = Some(outcome);
        data.traffic_denial = details;
    }

    pub(crate) fn request_limit(&self, metric: &'static str, limit: u64, observed: Option<u128>) {
        let observed = observed.map(|value| {
            u64::try_from(value).map_or_else(|_| Value::String(value.to_string()), Value::from)
        });
        self.data.lock().unwrap().request_limit = Some(json!({
            "metric": metric, "limit": limit, "observed": observed,
        }));
    }

    pub(crate) fn model_price(&self, price: Option<&ModelPrice>) {
        self.data.lock().unwrap().price = price.cloned();
    }

    pub(crate) fn select_upstream(&self, upstream: &str) {
        let mut data = self.data.lock().unwrap();
        data.upstream = Some(upstream.to_owned());
        data.outcome = None;
    }

    pub(crate) fn session_affinity(&self) {
        self.data.lock().unwrap().session_affinity = true;
    }

    pub(crate) fn skip_upstream(
        &self,
        upstream: &str,
        reason: &'static str,
        retry_after_seconds: Option<u64>,
    ) {
        self.data.lock().unwrap().upstream_skips.push(UpstreamSkip {
            upstream: upstream.to_owned(),
            reason,
            retry_after_seconds,
        });
    }

    pub(crate) fn stream_requested(&self, stream: bool) {
        self.data.lock().unwrap().stream = Some(stream);
    }

    pub(crate) fn begin_upstream(&self, upstream_model: &str) -> usize {
        let mut data = self.data.lock().unwrap();
        data.upstream_started = Some(Instant::now());
        data.upstream_status = None;
        data.header_seconds = None;
        let upstream = data.upstream.clone();
        data.attempts.push(Attempt {
            upstream,
            upstream_model: upstream_model.to_owned(),
            upstream_request_id: None,
            status: None,
            header_seconds: None,
            outcome: None,
        });
        if let (Some(model), Some(upstream)) = (data.model.as_deref(), data.upstream.as_deref()) {
            self.observer
                .0
                .upstream_attempts
                .with_label_values(&[self.endpoint, model, upstream])
                .inc();
        }
        data.attempts.len()
    }

    pub(crate) fn upstream_headers(
        &self,
        status: StatusCode,
        headers: &HeaderMap,
        request_id: Option<&HeaderValue>,
    ) {
        let mut data = self.data.lock().unwrap();
        data.upstream_status = Some(status.as_u16());
        data.header_seconds = data
            .upstream_started
            .map(|start| start.elapsed().as_secs_f64());
        let attempt = data.attempts.len();
        let header_seconds = data.header_seconds;
        if let Some(summary) = data.attempts.last_mut() {
            summary.status = Some(status.as_u16());
            summary.header_seconds = header_seconds;
            summary.upstream_request_id = request_id
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
        }
        drop(data);
        self.head(
            Leg::UpstreamResponse(attempt),
            status.as_u16().to_string(),
            None,
            headers,
        );
    }

    pub(crate) fn upstream_response_leg(&self) -> Leg {
        Leg::UpstreamResponse(self.data.lock().unwrap().attempts.len())
    }

    pub(crate) fn first_event(&self) {
        self.data
            .lock()
            .unwrap()
            .first_event_seconds
            .get_or_insert_with(|| self.started.elapsed().as_secs_f64());
    }

    pub(crate) fn first_output(&self) {
        self.data
            .lock()
            .unwrap()
            .first_output_seconds
            .get_or_insert_with(|| self.started.elapsed().as_secs_f64());
    }

    pub(crate) fn outcome(&self, outcome: &'static str) {
        let mut data = self.data.lock().unwrap();
        data.outcome = Some(outcome);
        if let Some(attempt) = data.attempts.last_mut() {
            attempt.outcome = Some(outcome);
        }
    }

    pub(crate) fn forwarding_deadline(&self, outcome: &'static str) {
        let mut data = self.data.lock().unwrap();
        data.outcome = Some(outcome);
        // The deadline can expire after a completed attempt and before another starts.
        if let Some(attempt) = data.attempts.last_mut() {
            attempt.outcome.get_or_insert(outcome);
        }
    }

    pub(crate) fn usage(&self, usage: Usage, final_usage: bool) {
        let mut data = self.data.lock().unwrap();
        data.usage = usage;
        data.final_usage = final_usage;
    }

    pub(crate) fn counted_input_tokens(&self, tokens: u64) {
        self.data.lock().unwrap().counted_input_tokens = Some(tokens);
    }

    pub(crate) fn usage_limit(&self) {
        self.data.lock().unwrap().usage_limit = true;
    }

    pub(crate) fn capturing(&self) -> bool {
        self.data.lock().unwrap().capture.is_some()
    }

    pub(crate) fn head(
        &self,
        leg: Leg,
        method_or_status: String,
        target: Option<String>,
        headers: &HeaderMap,
    ) {
        let mut data = self.data.lock().unwrap();
        if data.capture.is_some() {
            data.legs.insert(
                leg,
                Stage {
                    method_or_status,
                    target,
                    headers: safe_headers(headers),
                    trailers: Vec::new(),
                    bytes: 0,
                    complete: false,
                    observed_at_seconds: self.started.elapsed().as_secs_f64(),
                },
            );
        }
    }

    pub(crate) fn body(&self, leg: Leg, bytes: Bytes) {
        let mut data = self.data.lock().unwrap();
        if let Some(stage) = data.legs.get_mut(&leg) {
            stage.bytes += bytes.len() as u64;
        }
        if let (Some(archive), Some(capture)) = (&self.observer.0.archive, &data.capture) {
            archive.body(capture, leg, bytes);
        }
    }

    fn trailers(&self, leg: Leg, trailers: &HeaderMap) {
        if let Some(stage) = self.data.lock().unwrap().legs.get_mut(&leg) {
            stage.trailers = safe_headers(trailers);
        }
    }

    pub(crate) fn end_leg(&self, leg: Leg) {
        let mut data = self.data.lock().unwrap();
        if let Some(stage) = data.legs.get_mut(&leg).filter(|stage| !stage.complete) {
            stage.complete = true;
            if let (Some(archive), Some(capture)) = (&self.observer.0.archive, &data.capture) {
                archive.end_leg(capture, leg);
            }
        }
    }

    fn finish(&self, complete: bool) {
        let mut data = self.data.lock().unwrap();
        let metrics = &self.observer.0;
        let duration = self.started.elapsed().as_secs_f64();
        let mode = match data.stream {
            Some(true) => "true",
            Some(false) => "false",
            None => "unknown",
        };
        let outcome =
            data.outcome
                .unwrap_or_else(|| match (complete, data.status, data.upstream_status) {
                    (false, _, _) => "client_cancelled",
                    (_, Some(401), _) => "unauthenticated",
                    (_, Some(403), _) => "forbidden",
                    (_, _, Some(400..=499)) => "upstream_4xx",
                    (_, _, Some(500..=599)) => "upstream_5xx",
                    (_, Some(400..=499), _) => "client_error",
                    (_, Some(500..=599), _) => "gateway_error",
                    _ => "success",
                });
        metrics.in_flight.dec();
        metrics
            .requests
            .with_label_values(&[self.endpoint, mode, outcome])
            .inc();
        metrics
            .duration
            .with_label_values(&[self.endpoint, mode])
            .observe(duration);
        if let Some(seconds) = data.header_seconds {
            metrics
                .headers
                .with_label_values(&[self.endpoint, mode])
                .observe(seconds);
        }
        if let Some(seconds) = data.first_event_seconds {
            metrics
                .first_event
                .with_label_values(&[self.endpoint])
                .observe(seconds);
        }
        if let Some(seconds) = data.first_output_seconds {
            metrics
                .first_output
                .with_label_values(&[self.endpoint])
                .observe(seconds);
        }
        if let Some(model) = data
            .model
            .as_deref()
            .filter(|_| !self.token_count && data.upstream_started.is_some())
        {
            let cache_writes = (self.endpoint == crate::upstream::Endpoint::Messages.name())
                .then_some(("input_cache_write", data.usage.input_cache_write));
            for (category, value) in data.usage.fields().into_iter().chain(cache_writes) {
                let state = match (data.final_usage, value) {
                    (true, Some(value)) => {
                        metrics
                            .tokens
                            .with_label_values(&[self.endpoint, model, category])
                            .inc_by(value);
                        "reported"
                    }
                    (false, Some(_)) => "partial",
                    (_, None) => "missing",
                };
                metrics
                    .usage
                    .with_label_values(&[self.endpoint, mode, category, state])
                    .inc();
            }
            if let (true, Some(input), Some(hit)) = (
                data.final_usage,
                data.usage.input,
                data.usage.input_cache_hit,
            ) {
                for (category, tokens) in [("input", input), ("input_cache_hit", hit)] {
                    metrics
                        .cache_comparable
                        .with_label_values(&[self.endpoint, model, category])
                        .inc_by(tokens);
                }
            }
        }

        let archive_state = if data.capture.is_some() {
            "queued"
        } else if data.archive_requested {
            metrics
                .archive_outcomes
                .with_label_values(&["failed"])
                .inc();
            tracing::warn!(request_id = %self.id, "HTTP exchange could not enter archive queue");
            "failed"
        } else if data.archive_metadata_only {
            "metadata_only_policy"
        } else {
            "metadata_only"
        };
        let node_id = self
            .observer
            .1
            .as_ref()
            .map(|origin| origin.node_id.as_str());
        let config_revision = self
            .observer
            .1
            .as_ref()
            .map(|origin| origin.config_revision);
        tracing::info!(
            request_id = %self.id, endpoint = self.endpoint, method = %self.method, stream = mode,
            node_id, config_revision,
            client = data.client.as_deref(), tenant = data.tenant.as_deref(), model = data.model.as_deref(), upstream = data.upstream.as_deref(),
            client_credential_slot = data.client_credential_slot,
            status = data.status, upstream_status = data.upstream_status, outcome, duration,
            upstream_header_seconds = data.header_seconds, sse_first_event_seconds = data.first_event_seconds,
            sse_first_output_seconds = data.first_output_seconds,
            input_tokens = data.usage.input, cached_input_tokens = data.usage.input_cache_hit,
            cache_write_input_tokens = data.usage.input_cache_write,
            output_tokens = data.usage.output, counted_input_tokens = data.counted_input_tokens,
            usage_final = data.final_usage, usage_event_limit = data.usage_limit,
            attempts = data.attempts.len(), archive_state, "Gateway request finished"
        );

        if let Some(attempt) = data.attempts.last_mut() {
            attempt.outcome.get_or_insert(outcome);
        }
        if let Some(sinks) = &metrics.persistence {
            let mut record = json!({
                "request_id": self.id.to_string(), "started_unix_ms": self.started_unix_ms,
                "node_id": node_id, "config_revision": config_revision,
                "quota_reservation": data.quota_reservation,
                "client": data.client, "tenant": data.tenant, "price": data.price, "endpoint": self.endpoint, "method": self.method, "model": data.model,
                "client_credential_slot": data.client_credential_slot, "client_credential_ref": data.client_credential_ref,
                "upstream": data.upstream, "upstream_attempts": data.attempts, "stream": data.stream,
                "status": data.status, "upstream_status": data.upstream_status, "outcome": outcome,
                "duration_seconds": duration, "upstream_header_seconds": data.header_seconds,
                "sse_first_event_seconds": data.first_event_seconds, "sse_first_output_seconds": data.first_output_seconds,
                "usage": data.usage,
                "counted_input_tokens": data.counted_input_tokens,
                "usage_final": data.final_usage, "usage_event_limit": data.usage_limit,
                "archive_state": archive_state,
            });
            if let Some(denial) = &data.quota_denial {
                record["quota_denial"] = denial.clone();
            }
            if let Some(denial) = &data.traffic_denial {
                record["traffic_denial"] = denial.clone();
            }
            if let Some(limit) = &data.request_limit {
                record["request_limit"] = limit.clone();
            }
            if !data.upstream_skips.is_empty() {
                record["upstream_skips"] = json!(data.upstream_skips);
            }
            if data.session_affinity {
                record["session_affinity"] = json!(true);
            }
            if let Err(error) = sinks.logs.try_send(record) {
                if let Some(spool) = &metrics.recovery {
                    match spool.enqueue(&PendingWrite::Log(error.into_inner())) {
                        Ok(()) => metrics.persistence_outcomes.record("log", "deferred"),
                        Err(error) => {
                            metrics
                                .persistence_outcomes
                                .record("log", "recovery_failed");
                            tracing::error!(request_id = %self.id, %error, "Could not stage request log for recovery");
                        }
                    }
                } else {
                    metrics.persistence_outcomes.dropped("log", error);
                    tracing::warn!(request_id = %self.id, "Database request log queue unavailable");
                }
            }
        }

        if let (Some(archive), Some(capture)) = (&metrics.archive, data.capture.take()) {
            let mut legs = serde_json::Map::new();
            let mut all_complete = complete;
            let retry_legs = (2..=data.attempts.len())
                .flat_map(|number| [Leg::UpstreamRequest(number), Leg::UpstreamResponse(number)]);
            for leg in Leg::ALL.into_iter().chain(retry_legs) {
                let stage = data.legs.get(&leg);
                all_complete &= stage.as_ref().is_none_or(|stage| stage.complete);
                let value = stage.as_ref().map_or_else(
                    || json!({"state": match leg {
                        Leg::UpstreamRequest(_) | Leg::UpstreamResponse(_) if data.upstream_started.is_none() => "not_attempted",
                        Leg::UpstreamResponse(_) => "not_received",
                        _ => "not_observed",
                    }}),
                    |stage| {
                        json!({
                            "state": if stage.complete { "complete" } else { "partial" },
                            "body_file": (stage.bytes > 0).then(|| format!("{}.body", leg.name())),
                            "http": stage,
                        })
                    },
                );
                legs.insert(leg.name().into_owned(), value);
            }
            let mut manifest = json!({
                "request_id": self.id.to_string(), "started_unix_ms": self.started_unix_ms, "client": data.client, "tenant": data.tenant, "endpoint": self.endpoint,
                "node_id": node_id, "config_revision": config_revision,
                "client_credential_slot": data.client_credential_slot, "client_credential_ref": data.client_credential_ref,
                "model": data.model, "upstream": data.upstream, "stream": data.stream, "status": data.status, "upstream_status": data.upstream_status,
                "outcome": outcome, "duration_seconds": duration, "upstream_header_seconds": data.header_seconds,
                "sse_first_event_seconds": data.first_event_seconds, "sse_first_output_seconds": data.first_output_seconds,
                "usage": data.usage, "usage_final": data.final_usage,
                "counted_input_tokens": data.counted_input_tokens,
                "usage_event_limit": data.usage_limit, "stages": legs, "upstream_attempts": data.attempts,
            });
            if let Some(denial) = &data.quota_denial {
                manifest["quota_denial"] = denial.clone();
            }
            if let Some(denial) = &data.traffic_denial {
                manifest["traffic_denial"] = denial.clone();
            }
            if let Some(limit) = &data.request_limit {
                manifest["request_limit"] = limit.clone();
            }
            if !data.upstream_skips.is_empty() {
                manifest["upstream_skips"] = json!(data.upstream_skips);
            }
            if data.session_affinity {
                manifest["session_affinity"] = json!(true);
            }
            let queued = archive.finish(capture, manifest, all_complete);
            if !queued {
                metrics
                    .archive_outcomes
                    .with_label_values(&["failed"])
                    .inc();
            }
        }
    }
}

fn safe_headers(headers: &HeaderMap) -> Vec<Header> {
    headers
        .iter()
        .map(|(name, value)| Header {
            name: name.to_string(),
            value: if value.is_sensitive()
                || name.as_str().ends_with("-api-key")
                || name.as_str().ends_with("-auth-token")
                || name.as_str() == crate::routing::SESSION_ID_HEADER
                || matches!(
                    name.as_str(),
                    "authorization"
                        | "proxy-authorization"
                        | "x-api-key"
                        | "api-key"
                        | "cookie"
                        | "set-cookie"
                ) {
                json!("[redacted]")
            } else {
                value
                    .to_str()
                    .map_or_else(|_| json!(value.as_bytes()), |text| json!(text))
            },
        })
        .collect()
}

fn redact_target(target: &str) -> String {
    let Some((path, query)) = target.split_once('?') else {
        return target.to_owned();
    };
    let values = query
        .split('&')
        .map(|part| {
            let key = url::form_urlencoded::parse(part.as_bytes())
                .next()
                .map(|(key, _)| key.to_ascii_lowercase());
            if matches!(
                key.as_deref(),
                Some("key" | "api_key" | "api-key" | "token" | "access_token")
            ) {
                format!("{}=[redacted]", part.split('=').next().unwrap_or_default())
            } else {
                part.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join("&");
    format!("{path}?{values}")
}
