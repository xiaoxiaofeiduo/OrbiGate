use std::{
    borrow::Cow,
    collections::{BTreeMap, HashSet},
    error::Error,
    num::{NonZeroU16, NonZeroU32, NonZeroUsize},
    time::{Duration, Instant, SystemTime},
};

use axum::body::Bytes;
use reqwest::{
    header::{
        HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, CONNECTION, CONTENT_TYPE, RETRY_AFTER,
    },
    redirect::Policy,
    Client, Response, StatusCode,
};
use serde::{de::IgnoredAny, Deserialize, Serialize};
use serde_json::Value;
use tokio::time::timeout;
use url::Url;

use crate::{
    archive::Leg, observe::Exchange, traffic::Traffic, usage::UsageAccumulator, ClusterTrafficStore,
};

pub(crate) const MAX_JSON_RESPONSE_BYTES: u32 = 16 * 1024 * 1024;
const SHARED_RETRY_AFTER_TIMEOUT: Duration = Duration::from_millis(250);
pub(crate) const UPSTREAM_REQUEST_ID: &str = "x-upstream-request-id";
const RETRY_AFTER_MS: &str = "retry-after-ms";

const OPENAI_RATE_HEADERS: &[&str] = &[
    "x-ratelimit-limit-requests",
    "x-ratelimit-remaining-requests",
    "x-ratelimit-reset-requests",
    "x-ratelimit-limit-tokens",
    "x-ratelimit-remaining-tokens",
    "x-ratelimit-reset-tokens",
    "x-ratelimit-limit-project-tokens",
    "x-ratelimit-remaining-project-tokens",
    "x-ratelimit-reset-project-tokens",
];

const ANTHROPIC_RATE_HEADERS: &[&str] = &[
    "anthropic-ratelimit-requests-limit",
    "anthropic-ratelimit-requests-remaining",
    "anthropic-ratelimit-requests-reset",
    "anthropic-ratelimit-tokens-limit",
    "anthropic-ratelimit-tokens-remaining",
    "anthropic-ratelimit-tokens-reset",
    "anthropic-ratelimit-input-tokens-limit",
    "anthropic-ratelimit-input-tokens-remaining",
    "anthropic-ratelimit-input-tokens-reset",
    "anthropic-ratelimit-output-tokens-limit",
    "anthropic-ratelimit-output-tokens-remaining",
    "anthropic-ratelimit-output-tokens-reset",
    "anthropic-priority-input-tokens-limit",
    "anthropic-priority-input-tokens-remaining",
    "anthropic-priority-input-tokens-reset",
    "anthropic-priority-output-tokens-limit",
    "anthropic-priority-output-tokens-remaining",
    "anthropic-priority-output-tokens-reset",
];

pub(crate) struct RetryAfterRecorder<'a> {
    pub(crate) upstream: &'a str,
    pub(crate) provider_model: Option<&'a str>,
    pub(crate) local: &'a Traffic,
    pub(crate) shared: Option<&'a dyn ClusterTrafficStore>,
}

impl RetryAfterRecorder<'_> {
    async fn record(&self, delay: Duration) {
        if delay.is_zero() {
            return;
        }
        let started = Instant::now();
        if let Some(store) = self.shared {
            let result = match self.provider_model {
                Some(model) => store.defer_upstream_model(self.upstream, model, delay),
                None => store.defer_upstream(self.upstream, delay),
            };
            match timeout(SHARED_RETRY_AFTER_TIMEOUT, result).await {
                Ok(Ok(())) => return,
                Ok(Err(_)) => {}
                Err(_) => tracing::warn!(
                    upstream = self.upstream,
                    "Timed out recording the shared upstream cooldown"
                ),
            }
        }
        self.local
            .extend_upstream_cooldown(self.provider_model, delay.saturating_sub(started.elapsed()));
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    ChatCompletions,
    Responses,
    Messages,
}

impl Protocol {
    pub const ALL: [Self; 3] = [Self::ChatCompletions, Self::Responses, Self::Messages];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Endpoint {
    ChatCompletions,
    Responses,
    Messages,
    ResponsesInputTokens,
    MessagesCountTokens,
}

impl Endpoint {
    pub(crate) const ALL: [Self; 5] = [
        Self::ChatCompletions,
        Self::Responses,
        Self::Messages,
        Self::ResponsesInputTokens,
        Self::MessagesCountTokens,
    ];

    pub(crate) fn generation(protocol: Protocol) -> Self {
        match protocol {
            Protocol::ChatCompletions => Self::ChatCompletions,
            Protocol::Responses => Self::Responses,
            Protocol::Messages => Self::Messages,
        }
    }

    pub(crate) fn protocol(self) -> Protocol {
        match self {
            Self::ChatCompletions => Protocol::ChatCompletions,
            Self::Responses | Self::ResponsesInputTokens => Protocol::Responses,
            Self::Messages | Self::MessagesCountTokens => Protocol::Messages,
        }
    }

    pub(crate) fn counts_tokens(self) -> bool {
        matches!(self, Self::ResponsesInputTokens | Self::MessagesCountTokens)
    }

    pub(crate) fn route(self) -> &'static str {
        match self {
            Self::ChatCompletions => "/v1/chat/completions",
            Self::Responses => "/v1/responses",
            Self::Messages => "/v1/messages",
            Self::ResponsesInputTokens => "/v1/responses/input_tokens",
            Self::MessagesCountTokens => "/v1/messages/count_tokens",
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::ChatCompletions => "chat_completions",
            Self::Responses => "responses",
            Self::Messages => "messages",
            Self::ResponsesInputTokens => "responses_input_tokens",
            Self::MessagesCountTokens => "messages_count_tokens",
        }
    }
}

#[derive(Clone)]
pub struct Upstream {
    client: Client,
    chat_url: Url,
    responses_url: Url,
    messages_url: Url,
    responses_token_count_url: Option<Url>,
    messages_token_count_url: Option<Url>,
    request_chat_stream_usage: bool,
    pub(crate) messages_cache_warmup: bool,
    pub(crate) recovery_probe_model: Option<String>,
    pub(crate) isolate_model_failures: bool,
    pub(crate) fallback_on_rate_limit: bool,
    pub(crate) retry_after_max_secs: Option<NonZeroU32>,
    pub(crate) retry_after_by_model: bool,
    forward_rate_limit_headers: bool,
    api_key: Option<HeaderValue>,
    bearer: Option<HeaderValue>,
    models: Vec<String>,
    model_aliases: BTreeMap<String, String>,
    weight: NonZeroU16,
    model_weights: BTreeMap<String, NonZeroU16>,
    priority: u16,
    model_priorities: BTreeMap<String, u16>,
    pub(crate) max_concurrent_requests: Option<NonZeroUsize>,
    pub(crate) requests_per_second: Option<NonZeroU32>,
    pub(crate) provider_model_traffic_limits: BTreeMap<String, crate::ClientLimits>,
    pub(crate) shared_concurrency: bool,
    pub(crate) suspended: bool,
    timeout: Duration,
}

impl Upstream {
    pub fn new(
        base_url: Url,
        anthropic_base_url: Option<Url>,
        model: String,
        timeout: Duration,
        api_key: Option<&str>,
    ) -> Result<Self, Box<dyn Error>> {
        Self::with_models(base_url, anthropic_base_url, vec![model], timeout, api_key)
    }

    pub fn with_models(
        base_url: Url,
        anthropic_base_url: Option<Url>,
        models: Vec<String>,
        timeout: Duration,
        api_key: Option<&str>,
    ) -> Result<Self, Box<dyn Error>> {
        let mut names = HashSet::new();
        if models.is_empty()
            || models
                .iter()
                .any(|model| model.trim().is_empty() || !names.insert(model))
        {
            return Err("upstream models must be nonempty and unique".into());
        }
        let chat_url = endpoint(base_url.clone(), &["chat", "completions"])?;
        let responses_url = endpoint(base_url.clone(), &["responses"])?;
        let messages_url = endpoint(anthropic_base_url.unwrap_or(base_url), &["messages"])?;
        let bearer = api_key
            .map(|key| sensitive_header(&format!("Bearer {key}")))
            .transpose()?;
        let api_key = api_key.map(sensitive_header).transpose()?;
        let client = Client::builder().redirect(Policy::none()).build()?;

        Ok(Self {
            client,
            chat_url,
            responses_url,
            messages_url,
            responses_token_count_url: None,
            messages_token_count_url: None,
            request_chat_stream_usage: false,
            messages_cache_warmup: false,
            recovery_probe_model: None,
            isolate_model_failures: false,
            fallback_on_rate_limit: false,
            retry_after_max_secs: None,
            retry_after_by_model: false,
            forward_rate_limit_headers: false,
            api_key,
            bearer,
            models,
            model_aliases: BTreeMap::new(),
            weight: NonZeroU16::MIN,
            model_weights: BTreeMap::new(),
            priority: 0,
            model_priorities: BTreeMap::new(),
            max_concurrent_requests: None,
            requests_per_second: None,
            provider_model_traffic_limits: BTreeMap::new(),
            shared_concurrency: false,
            suspended: false,
            timeout,
        })
    }

    pub fn model(&self) -> &str {
        &self.models[0]
    }

    pub fn models(&self) -> &[String] {
        &self.models
    }

    /// Sets the node-local concurrency ceiling across this instance's models and protocols.
    pub fn with_max_concurrent_requests(mut self, limit: NonZeroUsize) -> Self {
        self.max_concurrent_requests = Some(limit);
        self
    }

    /// Pauses new dispatches while preserving the instance's routes.
    pub fn with_suspension(mut self, suspended: bool) -> Self {
        self.suspended = suspended;
        self
    }

    /// Tracks consecutive failures and ejection separately for each public model.
    pub fn with_model_failure_isolation(mut self, enabled: bool) -> Self {
        self.isolate_model_failures = enabled;
        self
    }

    /// Counts this instance's concurrency across gateway nodes.
    pub fn with_shared_concurrency(mut self, enabled: bool) -> Self {
        self.shared_concurrency = enabled;
        self
    }

    /// Limits new attempts across the instance's models and endpoints.
    pub fn with_requests_per_second(mut self, limit: Option<NonZeroU32>) -> Self {
        self.requests_per_second = limit;
        self
    }

    /// Limits an upstream model across all public aliases and protocols on this instance.
    pub fn with_provider_model_traffic_limits(
        mut self,
        limits: BTreeMap<String, crate::ClientLimits>,
    ) -> Result<Self, String> {
        for (model, limit) in &limits {
            if !self
                .models
                .iter()
                .any(|public| self.provider_model(public) == model)
            {
                return Err(format!("provider_model_traffic_limits references an upstream model {model:?} not served by this instance"));
            }
            if limit.is_empty() {
                return Err(format!(
                    "provider model {model:?} requires at least one traffic limit"
                ));
            }
            limit.validate()?;
        }
        self.provider_model_traffic_limits = limits;
        Ok(self)
    }

    /// Allows a different eligible instance to handle a request rejected with HTTP 429.
    pub fn with_rate_limit_fallback(mut self, enabled: bool) -> Self {
        self.fallback_on_rate_limit = enabled;
        self
    }

    /// Caps the wait recorded from an upstream Retry-After hint.
    pub fn with_retry_after_limit(mut self, limit: Option<NonZeroU32>) -> Self {
        self.retry_after_max_secs = limit;
        self
    }

    /// Applies new Retry-After waits only to the provider model that returned them.
    pub fn with_model_retry_after(mut self, enabled: bool) -> Self {
        self.retry_after_by_model = enabled;
        self
    }

    pub(crate) fn retry_after_model<'a>(&'a self, model: &'a str) -> Option<&'a str> {
        self.retry_after_by_model
            .then(|| self.provider_model(model))
    }

    pub fn with_rate_limit_headers(mut self, forward: bool) -> Self {
        self.forward_rate_limit_headers = forward;
        self
    }

    /// Selects a public model for circuit recovery when the pool's recovery worker is running.
    pub fn with_recovery_probe_model(mut self, model: String) -> Result<Self, String> {
        if !self.models.contains(&model) {
            return Err(
                "recovery_probe_model must be a public model served by this upstream".into(),
            );
        }
        self.recovery_probe_model = Some(model);
        Ok(self)
    }

    /// Maps the public model IDs in this instance to provider model IDs.
    pub fn with_model_aliases(
        mut self,
        aliases: BTreeMap<String, String>,
    ) -> Result<Self, Box<dyn Error>> {
        for (public, provider) in &aliases {
            if !self.models.contains(public) || provider.trim().is_empty() {
                return Err(format!("model alias {public:?} must refer to an advertised model and a nonempty upstream model ID").into());
            }
        }
        self.model_aliases = aliases;
        let limits = std::mem::take(&mut self.provider_model_traffic_limits);
        Ok(self.with_provider_model_traffic_limits(limits)?)
    }

    /// Lower values are preferred. Instances with the same priority share traffic.
    pub fn with_priority(mut self, priority: u16) -> Self {
        self.priority = priority;
        self
    }

    /// Overrides this instance's priority for the specified public models.
    pub fn with_model_priorities(
        mut self,
        model_priorities: BTreeMap<String, u16>,
    ) -> Result<Self, Box<dyn Error>> {
        if let Some(model) = model_priorities
            .keys()
            .find(|model| !self.models.contains(model))
        {
            return Err(format!(
                "model_priorities references {model:?}, which this upstream does not advertise"
            )
            .into());
        }
        self.model_priorities = model_priorities;
        Ok(self)
    }

    pub(crate) fn priority_for(&self, model: &str) -> u16 {
        self.model_priorities
            .get(model)
            .copied()
            .unwrap_or(self.priority)
    }

    /// Sets this instance's relative share within a priority and optional public model overrides.
    pub fn with_weights(
        mut self,
        weight: NonZeroU16,
        model_weights: BTreeMap<String, NonZeroU16>,
    ) -> Result<Self, Box<dyn Error>> {
        if let Some(model) = model_weights
            .keys()
            .find(|model| !self.models.contains(model))
        {
            return Err(format!(
                "model_weights references {model:?}, which this upstream does not advertise"
            )
            .into());
        }
        self.weight = weight;
        self.model_weights = model_weights;
        Ok(self)
    }

    pub(crate) fn weight_for(&self, model: &str) -> u16 {
        self.model_weights
            .get(model)
            .copied()
            .unwrap_or(self.weight)
            .get()
    }

    /// Enables the provider's native count endpoint for the selected protocol.
    pub fn with_token_counting(mut self, protocols: &[Protocol]) -> Result<Self, Box<dyn Error>> {
        for protocol in protocols {
            match protocol {
                Protocol::Responses if self.responses_token_count_url.is_none() => {
                    self.responses_token_count_url =
                        Some(endpoint(self.responses_url.clone(), &["input_tokens"])?);
                }
                Protocol::Messages if self.messages_token_count_url.is_none() => {
                    self.messages_token_count_url =
                        Some(endpoint(self.messages_url.clone(), &["count_tokens"])?);
                }
                _ => {
                    return Err(
                        "token_count_protocols accepts unique responses and messages entries"
                            .into(),
                    )
                }
            }
        }
        Ok(self)
    }

    pub fn with_chat_stream_usage(mut self, request_usage: bool) -> Self {
        self.request_chat_stream_usage = request_usage;
        self
    }

    pub fn with_messages_cache_warmup(mut self, enabled: bool) -> Self {
        self.messages_cache_warmup = enabled;
        self
    }

    pub(crate) fn url(&self, endpoint: Endpoint) -> Option<&Url> {
        match endpoint {
            Endpoint::ChatCompletions => Some(&self.chat_url),
            Endpoint::Responses => Some(&self.responses_url),
            Endpoint::Messages => Some(&self.messages_url),
            Endpoint::ResponsesInputTokens => self.responses_token_count_url.as_ref(),
            Endpoint::MessagesCountTokens => self.messages_token_count_url.as_ref(),
        }
    }

    pub(crate) fn provider_model<'a>(&'a self, public: &'a str) -> &'a str {
        self.model_aliases
            .get(public)
            .map_or(public, String::as_str)
    }

    pub async fn probe(&self, protocol: Protocol) -> (Option<u16>, Option<&'static str>) {
        self.probe_endpoint(Endpoint::generation(protocol), self.model(), None)
            .await
    }

    pub async fn probe_token_count(
        &self,
        protocol: Protocol,
    ) -> (Option<u16>, Option<&'static str>) {
        let endpoint = match protocol {
            Protocol::ChatCompletions => return (None, Some("token_count_unavailable")),
            Protocol::Responses => Endpoint::ResponsesInputTokens,
            Protocol::Messages => Endpoint::MessagesCountTokens,
        };
        if self.url(endpoint).is_none() {
            return (None, Some("token_count_unavailable"));
        }
        self.probe_endpoint(endpoint, self.model(), None).await
    }

    pub(crate) async fn probe_endpoint(
        &self,
        endpoint: Endpoint,
        model: &str,
        retry_after: Option<RetryAfterRecorder<'_>>,
    ) -> (Option<u16>, Option<&'static str>) {
        use serde_json::json;
        let messages = json!([{"role": "user", "content": "Reply with OK."}]);
        let body = match endpoint {
            Endpoint::ChatCompletions | Endpoint::Messages => json!({
                "model": model, "messages": messages, "max_tokens": 16, "stream": false,
            }),
            Endpoint::Responses => json!({
                "model": model, "input": "Reply with OK.", "max_output_tokens": 16, "stream": false,
            }),
            Endpoint::ResponsesInputTokens => json!({"model": model, "input": "Reply with OK."}),
            Endpoint::MessagesCountTokens => json!({"model": model, "messages": messages}),
        };
        match timeout(
            Duration::from_secs(8),
            self.forward(endpoint, &body, None, false, None, None, retry_after),
        )
        .await
        {
            Ok(Ok(UpstreamResponse::Json { status, .. })) => (Some(status.as_u16()), None),
            Ok(Ok(UpstreamResponse::RateLimited { .. })) => (Some(429), None),
            Err(_) | Ok(Err(UpstreamError::Timeout)) => (None, Some("timeout")),
            Ok(Err(UpstreamError::Connect)) => (None, Some("connection_failed")),
            _ => (None, Some("invalid_upstream_response")),
        }
    }

    pub(crate) async fn forward(
        &self,
        endpoint: Endpoint,
        request: &Value,
        incoming_headers: Option<&HeaderMap>,
        stream: bool,
        json_response_limit: Option<NonZeroU32>,
        observation: Option<&Exchange>,
        retry_after: Option<RetryAfterRecorder<'_>>,
    ) -> Result<UpstreamResponse, UpstreamError> {
        let url = self
            .url(endpoint)
            .expect("routed endpoint has an upstream URL");
        let protocol = endpoint.protocol();
        let accept = if stream {
            "text/event-stream, application/json"
        } else {
            "application/json"
        };
        let public_model = request["model"]
            .as_str()
            .expect("forward requires a validated model");
        let provider_model = self.provider_model(public_model);
        let mut body = if provider_model == public_model {
            Cow::Borrowed(request)
        } else {
            let mut mapped = request.clone();
            mapped["model"] = Value::from(provider_model);
            Cow::Owned(mapped)
        };
        if self.request_chat_stream_usage && endpoint == Endpoint::ChatCompletions && stream {
            match request.get("stream_options") {
                None | Some(Value::Null) => {
                    body.to_mut()["stream_options"] = serde_json::json!({"include_usage": true});
                }
                Some(Value::Object(options))
                    if options.get("include_usage").is_none_or(Value::is_null) =>
                {
                    body.to_mut()["stream_options"]["include_usage"] = Value::Bool(true);
                }
                _ => {}
            }
        }
        let mut outgoing = self
            .client
            .post(url.clone())
            .header(ACCEPT, accept)
            .json(body.as_ref());
        if protocol == Protocol::Messages {
            if let Some(key) = &self.api_key {
                outgoing = outgoing.header("x-api-key", key.clone());
            }
            let version = incoming_headers
                .and_then(|headers| headers.get("anthropic-version"))
                .cloned()
                .unwrap_or_else(|| HeaderValue::from_static("2023-06-01"));
            outgoing = outgoing.header("anthropic-version", version);
            if let Some(headers) = incoming_headers {
                for value in headers.get_all("anthropic-beta") {
                    outgoing = outgoing.header("anthropic-beta", value.clone());
                }
            }
        } else if let Some(bearer) = &self.bearer {
            outgoing = outgoing.header(AUTHORIZATION, bearer.clone());
        }
        if !stream {
            outgoing = outgoing.timeout(self.timeout);
        }
        let outgoing = outgoing.build()?;
        if let Some(observation) = observation {
            let leg = Leg::UpstreamRequest(observation.begin_upstream(provider_model));
            if observation.capturing() {
                observation.head(
                    leg,
                    outgoing.method().to_string(),
                    Some(outgoing.url().to_string()),
                    outgoing.headers(),
                );
                if let Some(bytes) = outgoing.body().and_then(reqwest::Body::as_bytes) {
                    observation.body(leg, Bytes::copy_from_slice(bytes));
                    observation.end_leg(leg);
                }
            }
        }
        let send = self.client.execute(outgoing);
        let response = if stream {
            timeout(self.timeout, send)
                .await
                .map_err(|_| UpstreamError::Timeout)??
        } else {
            send.await?
        };
        let status = response.status();
        let headers = response_metadata(
            protocol,
            status,
            response.headers(),
            self.forward_rate_limit_headers,
        );
        if let Some(observation) = observation {
            observation.upstream_headers(
                status,
                response.headers(),
                headers.get(UPSTREAM_REQUEST_ID),
            );
        }
        if status == StatusCode::TOO_MANY_REQUESTS {
            if let Some((recorder, cap)) = retry_after.zip(self.retry_after_max_secs) {
                if let Some(delay) = retry_after_hint(&headers, SystemTime::now()) {
                    recorder
                        .record(delay.min(Duration::from_secs(cap.get().into())))
                        .await;
                }
            }
        }
        if !(status.is_success() || status.is_client_error() || status.is_server_error()) {
            self.capture_rejected(response, observation).await;
            return Err(UpstreamError::BadGateway);
        }
        if stream && status.is_success() {
            let Some(content_type) = response
                .headers()
                .get(CONTENT_TYPE)
                .filter(|value| {
                    value
                        .to_str()
                        .ok()
                        .and_then(|value| value.split(';').next())
                        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"))
                })
                .cloned()
            else {
                self.capture_rejected(response, observation).await;
                return Err(UpstreamError::BadGateway);
            };
            return Ok(UpstreamResponse::Events {
                response,
                headers,
                content_type,
                read_timeout: self.timeout,
            });
        }

        let is_rate_limited = status == StatusCode::TOO_MANY_REQUESTS;
        let body = if stream {
            timeout(self.timeout, read_json(response, observation, None))
                .await
                .map_err(|_| UpstreamError::Timeout)?
        } else {
            let limit = json_response_limit.filter(|_| status.is_success());
            read_json(response, observation, limit).await
        };
        if is_rate_limited {
            return match body {
                Ok(body) => Ok(UpstreamResponse::RateLimited {
                    body: Some(body),
                    headers,
                }),
                Err(UpstreamError::BadGateway) => Ok(UpstreamResponse::RateLimited {
                    body: None,
                    headers,
                }),
                Err(error) => Err(error),
            };
        }
        let body = match body {
            Err(UpstreamError::BadGateway) if service_unavailable(status) => {
                return Err(UpstreamError::Unavailable)
            }
            body => body?,
        };
        if endpoint.counts_tokens() && status.is_success() {
            #[derive(Deserialize)]
            struct TokenCount {
                input_tokens: u64,
            }
            let counted: TokenCount =
                serde_json::from_slice(&body).map_err(|_| UpstreamError::BadGateway)?;
            if let Some(observation) = observation {
                observation.counted_input_tokens(counted.input_tokens);
            }
        } else if let Some(observation) = observation.filter(|_| status.is_success()) {
            let mut usage = UsageAccumulator::default();
            usage.observe(protocol, &body);
            observation.usage(usage.usage(protocol), true);
        }
        Ok(UpstreamResponse::Json {
            status,
            body,
            headers,
        })
    }

    async fn capture_rejected(&self, response: Response, observation: Option<&Exchange>) {
        if let Some(observation) = observation.filter(|observation| observation.capturing()) {
            let _ = timeout(self.timeout, read_json(response, Some(observation), None)).await;
        }
    }
}

async fn read_json(
    mut response: Response,
    observation: Option<&Exchange>,
    configured_limit: Option<NonZeroU32>,
) -> Result<Vec<u8>, UpstreamError> {
    let leg = observation.map_or(Leg::UpstreamResponse(1), Exchange::upstream_response_leg);
    let limit = configured_limit.map_or(MAX_JSON_RESPONSE_BYTES, NonZeroU32::get) as usize;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        let remaining = limit - body.len();
        let capped = chunk.len() > remaining;
        if let Some(observation) = observation.filter(|observation| observation.capturing()) {
            let archive_len = if configured_limit.is_some() {
                chunk.len().min(remaining)
            } else {
                chunk.len()
            };
            if archive_len > 0 {
                observation.body(leg, chunk.slice(..archive_len));
            }
        }
        if capped {
            return Err(match configured_limit {
                Some(limit) => UpstreamError::JsonResponseLimit {
                    limit,
                    observed: body.len() + chunk.len(),
                },
                None => UpstreamError::BadGateway,
            });
        }
        body.extend_from_slice(&chunk);
    }
    if let Some(observation) = observation {
        observation.end_leg(leg);
    }
    serde_json::from_slice::<IgnoredAny>(&body).map_err(|_| UpstreamError::BadGateway)?;
    Ok(body)
}

fn endpoint(mut base: Url, segments: &[&str]) -> Result<Url, Box<dyn Error>> {
    base.path_segments_mut()
        .map_err(|_| "upstream URL must support path segments")?
        .pop_if_empty()
        .extend(segments.iter().copied());
    Ok(base)
}

fn sensitive_header(value: &str) -> Result<HeaderValue, reqwest::header::InvalidHeaderValue> {
    let mut header = HeaderValue::from_str(value)?;
    header.set_sensitive(true);
    Ok(header)
}

fn response_metadata(
    protocol: Protocol,
    status: StatusCode,
    incoming: &HeaderMap,
    forward_limits: bool,
) -> HeaderMap {
    let get = |name: &str| {
        incoming.get(name).filter(|value| {
            !value.is_sensitive()
                && value.to_str().is_ok()
                && !incoming
                    .get_all(CONNECTION)
                    .iter()
                    .filter_map(|value| value.to_str().ok())
                    .flat_map(|value| value.split(','))
                    .any(|token| token.trim().eq_ignore_ascii_case(name))
        })
    };
    let mut headers = HeaderMap::new();
    let messages = protocol == Protocol::Messages;
    let id_names = if messages {
        ["request-id", "x-request-id"]
    } else {
        ["x-request-id", "request-id"]
    };
    if let Some(id) = id_names.into_iter().filter_map(get).find(|value| {
        let bytes = value.as_bytes();
        !bytes.is_empty() && bytes.len() <= 256 && bytes.iter().all(u8::is_ascii_graphic)
    }) {
        headers.insert(UPSTREAM_REQUEST_ID, id.clone());
        if messages {
            headers.insert("request-id", id.clone());
        }
    }
    if matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
    ) {
        for name in [RETRY_AFTER.as_str(), RETRY_AFTER_MS] {
            if let Some(value) = get(name) {
                headers.insert(name, value.clone());
            }
        }
    }
    if forward_limits {
        let names = if messages {
            ANTHROPIC_RATE_HEADERS
        } else {
            OPENAI_RATE_HEADERS
        };
        for &name in names {
            if let Some(value) = get(name) {
                headers.insert(name, value.clone());
            }
        }
    }
    headers
}

pub(crate) enum UpstreamResponse {
    Json {
        status: StatusCode,
        body: Vec<u8>,
        headers: HeaderMap,
    },
    RateLimited {
        body: Option<Vec<u8>>,
        headers: HeaderMap,
    },
    Events {
        response: Response,
        headers: HeaderMap,
        content_type: HeaderValue,
        read_timeout: Duration,
    },
}

pub(crate) enum UpstreamError {
    Timeout,
    Connect,
    Transport,
    BadGateway,
    JsonResponseLimit { limit: NonZeroU32, observed: usize },
    Unavailable,
}

fn retry_after_hint(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    headers
        .get(RETRY_AFTER_MS)
        .and_then(|value| value.to_str().ok()?.trim().parse::<u64>().ok())
        .filter(|&millis| millis > 0)
        .map(Duration::from_millis)
        .or_else(|| retry_after_delay(headers.get(RETRY_AFTER)?, now))
}

fn retry_after_delay(value: &HeaderValue, now: SystemTime) -> Option<Duration> {
    let value = value.to_str().ok()?.trim();
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Some(Duration::from_secs(value.parse().unwrap_or(u64::MAX)));
    }
    httpdate::parse_http_date(value)
        .ok()?
        .duration_since(now)
        .ok()
}

pub(crate) fn service_unavailable(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT
    )
}

impl From<reqwest::Error> for UpstreamError {
    fn from(error: reqwest::Error) -> Self {
        if error.is_timeout() {
            Self::Timeout
        } else if error.is_connect() {
            Self::Connect
        } else {
            Self::Transport
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_metadata_preserves_protocol_ids_and_filters_headers() {
        let mut incoming = HeaderMap::new();
        for (name, value) in [
            ("x-request-id", "req-openai"),
            ("request-id", "req-anthropic"),
            (UPSTREAM_REQUEST_ID, "ignored"),
            ("set-cookie", "session=private"),
            ("anthropic-workspace-id", "workspace"),
            ("x-ratelimit-limit-requests", "500"),
            ("x-ratelimit-remaining-requests", "41"),
            ("anthropic-ratelimit-requests-remaining", "23"),
            ("retry-after", "7"),
            (RETRY_AFTER_MS, "1200"),
        ] {
            incoming.insert(name, HeaderValue::from_static(value));
        }
        let chat = response_metadata(
            Protocol::ChatCompletions,
            StatusCode::TOO_MANY_REQUESTS,
            &incoming,
            false,
        );
        assert_eq!(chat[UPSTREAM_REQUEST_ID], "req-openai");
        assert_eq!(chat[RETRY_AFTER], "7");
        assert_eq!(chat[RETRY_AFTER_MS], "1200");
        assert_eq!(chat.len(), 3);

        incoming.append(
            CONNECTION,
            HeaderValue::from_static("Retry-After, X-RateLimit-Limit-Requests"),
        );
        let responses = response_metadata(
            Protocol::Responses,
            StatusCode::SERVICE_UNAVAILABLE,
            &incoming,
            true,
        );
        assert_eq!(responses[UPSTREAM_REQUEST_ID], "req-openai");
        assert_eq!(responses[RETRY_AFTER_MS], "1200");
        assert_eq!(responses["x-ratelimit-remaining-requests"], "41");
        assert_eq!(responses.len(), 3);

        let messages = response_metadata(Protocol::Messages, StatusCode::OK, &incoming, true);
        assert_eq!(messages["request-id"], "req-anthropic");
        assert_eq!(messages[UPSTREAM_REQUEST_ID], "req-anthropic");
        assert_eq!(messages["anthropic-ratelimit-requests-remaining"], "23");
        assert_eq!(messages.len(), 3);
    }

    #[test]
    fn retry_after_prefers_positive_milliseconds_then_falls_back() {
        let mut headers = HeaderMap::new();
        headers.insert(RETRY_AFTER, HeaderValue::from_static("7"));
        let now = SystemTime::UNIX_EPOCH;
        for (value, expected) in [("1200", 1200), ("-1", 7000), ("0", 7000), ("invalid", 7000)] {
            headers.insert(RETRY_AFTER_MS, HeaderValue::from_static(value));
            assert_eq!(
                retry_after_hint(&headers, now),
                Some(Duration::from_millis(expected))
            );
        }
    }

    #[test]
    fn retry_after_accepts_delay_seconds_or_a_future_http_date() {
        let now = httpdate::parse_http_date("Fri, 31 Dec 1999 23:59:45 GMT").unwrap();
        for (value, expected) in [
            ("15", Some(15)),
            ("0", Some(0)),
            ("Fri, 31 Dec 1999 23:59:59 GMT", Some(14)),
            ("Fri, 31 Dec 1999 23:59:44 GMT", None),
            ("+15", None),
            ("15.5", None),
            ("18446744073709551616", Some(u64::MAX)),
        ] {
            assert_eq!(
                retry_after_delay(&HeaderValue::from_static(value), now)
                    .map(|delay| delay.as_secs()),
                expected,
            );
        }
    }
}
