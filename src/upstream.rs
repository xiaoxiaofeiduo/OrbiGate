use std::{error::Error, time::Duration};

use reqwest::{
    header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE},
    redirect::Policy,
    Client, Response, StatusCode,
};
use serde::de::IgnoredAny;
use serde_json::Value;
use tokio::time::timeout;
use url::Url;

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Protocol {
    ChatCompletions,
    Responses,
    Messages,
}

#[derive(Clone)]
pub struct Upstream {
    client: Client,
    chat_url: Url,
    responses_url: Url,
    messages_url: Url,
    api_key: Option<HeaderValue>,
    bearer: Option<HeaderValue>,
    model: String,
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
            model,
            timeout,
        })
    }

    pub fn model(&self) -> &str {
        &self.model
    }

    pub(crate) async fn forward(
        &self,
        protocol: Protocol,
        request: &Value,
        incoming_headers: Option<&HeaderMap>,
        stream: bool,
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
        let mut outgoing = self
            .client
            .post(url.clone())
            .header(ACCEPT, accept)
            .json(request);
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
        let response = if stream {
            timeout(self.timeout, outgoing.send())
                .await
                .map_err(|_| UpstreamError::Timeout)??
        } else {
            outgoing.timeout(self.timeout).send().await?
        };
        let status = response.status();
        if !(status.is_success() || status.is_client_error() || status.is_server_error()) {
            return Err(UpstreamError::BadGateway);
        }
        if stream && status.is_success() {
            let content_type = response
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
                .ok_or(UpstreamError::BadGateway)?;
            return Ok(UpstreamResponse::Events {
                response,
                content_type,
                read_timeout: self.timeout,
            });
        }

        let body = if stream {
            timeout(self.timeout, read_json(response))
                .await
                .map_err(|_| UpstreamError::Timeout)??
        } else {
            read_json(response).await?
        };
        Ok(UpstreamResponse::Json(status, body))
    }
}

async fn read_json(mut response: Response) -> Result<Vec<u8>, UpstreamError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > MAX_RESPONSE_BYTES - body.len() {
            return Err(UpstreamError::BadGateway);
        }
        body.extend_from_slice(&chunk);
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
    BadGateway,
}

impl From<reqwest::Error> for UpstreamError {
    fn from(error: reqwest::Error) -> Self {
        if error.is_timeout() {
            Self::Timeout
        } else {
            Self::BadGateway
        }
    }
}
