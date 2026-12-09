use std::{
    borrow::Cow,
    collections::{BTreeMap, HashSet},
    error::Error,
    num::{NonZeroU16, NonZeroUsize},
    time::Duration,
};

use axum::body::Bytes;
use reqwest::{
    header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE},
    redirect::Policy,
    Client, Response, StatusCode,
};
use serde::{de::IgnoredAny, Deserialize, Serialize};
use serde_json::Value;
use tokio::time::timeout;
use url::Url;

use crate::{archive::Leg, observe::Exchange, usage::UsageAccumulator};

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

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
    pub(crate) recovery_probe_model: Option<String>,
    api_key: Option<HeaderValue>,
    bearer: Option<HeaderValue>,
    models: Vec<String>,
    model_aliases: BTreeMap<String, String>,
    weight: NonZeroU16,
    model_weights: BTreeMap<String, NonZeroU16>,
    pub(crate) priority: u16,
    pub(crate) max_concurrent_requests: Option<NonZeroUsize>,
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
            recovery_probe_model: None,
            api_key,
            bearer,
            models,
            model_aliases: BTreeMap::new(),
            weight: NonZeroU16::MIN,
            model_weights: BTreeMap::new(),
            priority: 0,
            max_concurrent_requests: None,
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
        Ok(self)
    }

    /// Lower values are preferred. Instances with the same priority share traffic.
    pub fn with_priority(mut self, priority: u16) -> Self {
        self.priority = priority;
        self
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

    pub(crate) fn url(&self, endpoint: Endpoint) -> Option<&Url> {
        match endpoint {
            Endpoint::ChatCompletions => Some(&self.chat_url),
            Endpoint::Responses => Some(&self.responses_url),
            Endpoint::Messages => Some(&self.messages_url),
            Endpoint::ResponsesInputTokens => self.responses_token_count_url.as_ref(),
            Endpoint::MessagesCountTokens => self.messages_token_count_url.as_ref(),
        }
    }

    fn provider_model<'a>(&'a self, public: &'a str) -> &'a str {
        self.model_aliases
            .get(public)
            .map_or(public, String::as_str)
    }

    pub async fn probe(&self, protocol: Protocol) -> (Option<u16>, Option<&'static str>) {
        self.probe_endpoint(Endpoint::generation(protocol), self.model())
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
        self.probe_endpoint(endpoint, self.model()).await
    }

    pub(crate) async fn probe_endpoint(
        &self,
        endpoint: Endpoint,
        model: &str,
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
            self.forward(endpoint, &body, None, false, None),
        )
        .await
        {
            Ok(Ok(UpstreamResponse::Json(status, _))) => (Some(status.as_u16()), None),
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
        observation: Option<&Exchange>,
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
        if let Some(observation) = observation {
            observation.upstream_headers(status, response.headers());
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
                content_type,
                read_timeout: self.timeout,
            });
        }

        let body = if stream {
            timeout(self.timeout, read_json(response, observation))
                .await
                .map_err(|_| UpstreamError::Timeout)?
        } else {
            read_json(response, observation).await
        };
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
        Ok(UpstreamResponse::Json(status, body))
    }

    async fn capture_rejected(&self, response: Response, observation: Option<&Exchange>) {
        if let Some(observation) = observation.filter(|observation| observation.capturing()) {
            let _ = timeout(self.timeout, read_json(response, Some(observation))).await;
        }
    }
}

async fn read_json(
    mut response: Response,
    observation: Option<&Exchange>,
) -> Result<Vec<u8>, UpstreamError> {
    let leg = observation.map_or(Leg::UpstreamResponse(1), Exchange::upstream_response_leg);
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if let Some(observation) = observation.filter(|observation| observation.capturing()) {
            observation.body(leg, chunk.clone());
        }
        if chunk.len() > MAX_RESPONSE_BYTES - body.len() {
            return Err(UpstreamError::BadGateway);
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

pub(crate) enum UpstreamResponse {
    Json(StatusCode, Vec<u8>),
    Events {
        response: Response,
        content_type: HeaderValue,
        read_timeout: Duration,
    },
}

pub(crate) enum UpstreamError {
    Timeout,
    Connect,
    Transport,
    BadGateway,
    Unavailable,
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
