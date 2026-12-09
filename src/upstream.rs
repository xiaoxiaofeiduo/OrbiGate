use std::{error::Error, time::Duration};

use reqwest::{
    header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION},
    redirect::Policy,
    Client, StatusCode,
};
use serde::de::IgnoredAny;
use serde_json::Value;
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
        let client = Client::builder()
            .timeout(timeout)
            .redirect(Policy::none())
            .build()?;

        Ok(Self {
            client,
            chat_url,
            responses_url,
            messages_url,
            api_key,
            bearer,
            model,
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
    ) -> Result<(StatusCode, Vec<u8>), UpstreamError> {
        let url = match protocol {
            Protocol::ChatCompletions => &self.chat_url,
            Protocol::Responses => &self.responses_url,
            Protocol::Messages => &self.messages_url,
        };
        let mut outgoing = self
            .client
            .post(url.clone())
            .header(ACCEPT, "application/json")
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
        let mut response = outgoing.send().await?;
        let status = response.status();
        if !(status.is_success() || status.is_client_error() || status.is_server_error()) {
            return Err(UpstreamError::BadGateway);
        }

        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if chunk.len() > MAX_RESPONSE_BYTES - body.len() {
                return Err(UpstreamError::BadGateway);
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice::<IgnoredAny>(&body).map_err(|_| UpstreamError::BadGateway)?;
        Ok((status, body))
    }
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
