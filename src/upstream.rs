use std::{
    borrow::Cow,
    collections::{BTreeMap, HashSet},
    error::Error,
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

#[derive(Clone)]
pub struct Upstream {
    client: Client,
    chat_url: Url,
    responses_url: Url,
    messages_url: Url,
    api_key: Option<HeaderValue>,
    bearer: Option<HeaderValue>,
    models: Vec<String>,
    model_aliases: BTreeMap<String, String>,
    pub(crate) priority: u16,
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
            api_key,
            bearer,
            models,
            model_aliases: BTreeMap::new(),
            priority: 0,
            timeout,
        })
    }

    pub fn model(&self) -> &str {
        &self.models[0]
    }

    pub fn models(&self) -> &[String] {
        &self.models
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

    fn provider_model<'a>(&'a self, public: &'a str) -> &'a str {
        self.model_aliases
            .get(public)
            .map_or(public, String::as_str)
    }

    pub async fn probe(&self, protocol: Protocol) -> (Option<u16>, Option<&'static str>) {
        use serde_json::json;
        let model = self.model();
        let messages = json!([{"role": "user", "content": "Reply with OK."}]);
        let body = match protocol {
            Protocol::ChatCompletions | Protocol::Messages => json!({
                "model": model, "messages": messages, "max_tokens": 16, "stream": false,
            }),
            Protocol::Responses => json!({
                "model": model, "input": "Reply with OK.", "max_output_tokens": 16, "stream": false,
            }),
        };
        match timeout(
            Duration::from_secs(8),
            self.forward(protocol, &body, None, false, None),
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
        protocol: Protocol,
        request: &Value,
        incoming_headers: Option<&HeaderMap>,
        stream: bool,
        observation: Option<&Exchange>,
    ) -> Result<UpstreamResponse, UpstreamError> {
        let url = match protocol {
            Protocol::ChatCompletions => &self.chat_url,
            Protocol::Responses => &self.responses_url,
            Protocol::Messages => &self.messages_url,
        };
        let accept = if stream {
            "text/event-stream, application/json"
        } else {
            "application/json"
        };
        let public_model = request["model"]
            .as_str()
            .expect("forward requires a validated model");
        let provider_model = self.provider_model(public_model);
        let body = if provider_model == public_model {
            Cow::Borrowed(request)
        } else {
            let mut mapped = request.clone();
            mapped["model"] = Value::from(provider_model);
            Cow::Owned(mapped)
        };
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
        if let Some(observation) = observation.filter(|_| status.is_success()) {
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
