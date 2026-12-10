use std::{future::pending, io, num::NonZeroU32, time::Duration};

use axum::body::Body;
use futures_util::stream;
use reqwest::Response;
use serde_json::Value;
use tokio::time::{sleep_until, timeout, Instant};

use crate::{
    archive::Leg,
    observe::{Exchange, Observation},
    resilience::HealthAttempt,
    upstream::Protocol,
    usage::UsageAccumulator,
};

const MAX_EVENT_BYTES: usize = 1024 * 1024;
#[derive(Clone, Copy)]
pub(crate) enum StreamLimit {
    Duration,
    FirstOutput,
    OutputIdle,
}

impl StreamLimit {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Duration => "stream_duration_exceeded",
            Self::FirstOutput => "stream_first_output_timeout",
            Self::OutputIdle => "stream_output_idle_timeout",
        }
    }

    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Duration => "The stream reached its configured duration limit",
            Self::FirstOutput => "The stream reached its configured first output timeout",
            Self::OutputIdle => "The stream reached its configured output idle timeout",
        }
    }

    pub(crate) fn metric(self) -> &'static str {
        match self {
            Self::Duration => "stream_duration_ms",
            Self::FirstOutput => "stream_first_output_ms",
            Self::OutputIdle => "stream_output_idle_ms",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct StreamLimits {
    pub(crate) started: Instant,
    pub(crate) duration: Option<Duration>,
    pub(crate) first_output: Option<Duration>,
    pub(crate) output_idle: Option<Duration>,
    pub(crate) response_bytes: Option<NonZeroU32>,
}

impl StreamLimits {
    pub(crate) async fn wait(
        self,
        waiting_for_output: bool,
        last_output: Option<Instant>,
    ) -> (StreamLimit, Duration, Instant) {
        let first_output = self.first_output.filter(|_| waiting_for_output);
        let next = self
            .duration
            .map(|duration| (StreamLimit::Duration, duration, self.started))
            .into_iter()
            .chain(first_output.map(|duration| (StreamLimit::FirstOutput, duration, self.started)))
            .chain(
                self.output_idle
                    .zip(last_output)
                    .map(|(duration, last)| (StreamLimit::OutputIdle, duration, last)),
            )
            .min_by_key(|(_, duration, origin)| *origin + *duration);
        match next {
            Some((limit, duration, origin)) => {
                sleep_until(origin + duration).await;
                (limit, duration, origin)
            }
            None => pending().await,
        }
    }
}

pub(crate) fn body(
    response: Response,
    protocol: Protocol,
    read_timeout: Duration,
    limits: StreamLimits,
    observation: Option<Observation>,
    attempt: HealthAttempt,
    single_chat_choice: bool,
) -> Body {
    let leg = observation
        .as_deref()
        .map_or(Leg::UpstreamResponse(1), Exchange::upstream_response_leg);
    let end = EndEvent {
        waiting_for_output: limits.first_output.is_some() || observation.is_some(),
        track_output_idle: limits.output_idle.is_some(),
        single_chat_choice,
        ..Default::default()
    };
    let remaining = limits.response_bytes.map(|bytes| bytes.get() as usize);
    Body::from_stream(stream::try_unfold(
        Some(Ok((response, end, observation, Some(attempt), remaining))),
        move |state| async move {
            let Some(state) = state else {
                return Ok(None);
            };
            let (mut response, mut end, observation, mut attempt, remaining) = state?;
            let context = observation.as_deref();
            let result = tokio::select! {
                biased;
                (limit, duration, origin) = limits.wait(end.waiting_for_output, end.last_output) => {
                    if let Some(context) = context {
                        context.request_limit(limit.metric(), duration.as_millis() as u64, Some(origin.elapsed().as_millis()));
                        context.outcome(limit.code());
                    }
                    // Dropping the attempt releases the health lease without treating a policy cutoff as an upstream failure.
                    return Err(io::Error::new(io::ErrorKind::TimedOut, limit.message()));
                }
                result = timeout(read_timeout, response.chunk()) => result,
            };
            if !matches!(&result, Ok(Ok(Some(_)))) {
                if let Some(attempt) = attempt.take() {
                    attempt.finish(false);
                }
            }
            let chunk = match result {
                Ok(Ok(Some(chunk))) => chunk,
                Ok(Ok(None)) => {
                    if let Some(context) = context {
                        context.outcome("stream_truncated");
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "upstream SSE ended before a terminal event",
                    ));
                }
                Ok(Err(error)) => {
                    if let Some(context) = context {
                        context.outcome("upstream_stream_error");
                    }
                    return Err(io::Error::other(error));
                }
                Err(_) => {
                    if let Some(context) = context {
                        context.outcome("stream_timeout");
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "upstream SSE read timed out",
                    ));
                }
            };
            if let Some(context) = context.filter(|context| context.capturing()) {
                context.body(leg, chunk.clone());
            }
            let allowed = remaining.map_or(chunk.len(), |bytes| bytes.min(chunk.len()));
            let length = end.observe(protocol, &chunk[..allowed], context);
            if end.finished {
                if let Some(attempt) = attempt.take() {
                    attempt.finish(!end.failed);
                }
                if let Some(context) = context {
                    context.end_leg(leg);
                }
                return Ok(Some((chunk.slice(..length), None)));
            }
            if allowed < chunk.len() {
                if let (Some(context), Some(limit)) = (context, limits.response_bytes) {
                    let limit = u64::from(limit.get());
                    let observed = u128::from(limit) + (chunk.len() - allowed) as u128;
                    context.request_limit("stream_response_bytes", limit, Some(observed));
                    context.outcome("stream_response_limit_exceeded");
                }
                let error = io::Error::other("The SSE response reached its configured byte limit");
                if allowed == 0 {
                    return Err(error);
                }
                return Ok(Some((chunk.slice(..allowed), Some(Err(error)))));
            }
            let remaining = remaining.map(|bytes| bytes - allowed);
            Ok(Some((
                chunk,
                Some(Ok((response, end, observation, attempt, remaining))),
            )))
        },
    ))
}

#[derive(Default)]
struct EndEvent {
    line: Vec<u8>,
    line_overflow: bool,
    saw_line: bool,
    after_cr: bool,
    has_data: bool,
    done_data: bool,
    event: Vec<u8>,
    data: Vec<u8>,
    event_limit: bool,
    waiting_for_output: bool,
    track_output_idle: bool,
    last_output: Option<Instant>,
    usage: UsageAccumulator,
    usage_confirmed: bool,
    single_chat_choice: bool,
    finished: bool,
    failed: bool,
}

impl EndEvent {
    fn observe(&mut self, protocol: Protocol, chunk: &[u8], context: Option<&Exchange>) -> usize {
        let limit = if context.is_some() || self.waiting_for_output || self.track_output_idle {
            MAX_EVENT_BYTES + 6
        } else {
            64
        };
        for (index, &byte) in chunk.iter().enumerate() {
            match byte {
                b'\r' => {
                    self.finish_line(protocol, context);
                    self.after_cr = true;
                }
                b'\n' if self.after_cr => self.after_cr = false,
                b'\n' => self.finish_line(protocol, context),
                _ => {
                    self.after_cr = false;
                    if self.line.len() < limit {
                        self.line.push(byte);
                    } else {
                        self.line_overflow = true;
                    }
                }
            }
            if self.finished {
                let end = index + 1;
                // Keep both bytes of CRLF when the LF is already available.
                return end + usize::from(byte == b'\r' && chunk.get(end) == Some(&b'\n'));
            }
        }
        chunk.len()
    }

    fn finish_line(&mut self, protocol: Protocol, context: Option<&Exchange>) {
        let mut line = self.line.as_slice();
        if !self.saw_line {
            line = line.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(line);
            self.saw_line = true;
        }
        if line.is_empty() {
            let mut terminal = match self.event.as_slice() {
                b"error" => Some("upstream_stream_error"),
                b"response.incomplete" if protocol == Protocol::Responses => {
                    Some("upstream_incomplete")
                }
                b"response.failed" if protocol == Protocol::Responses => {
                    Some("upstream_stream_error")
                }
                b"response.completed" if protocol == Protocol::Responses => Some("success"),
                b"message_stop" if protocol == Protocol::Messages => Some("success"),
                _ if self.done_data => Some("success"),
                _ => None,
            };
            if let Some(context) = context.filter(|_| self.has_data) {
                let event = if self.event_limit {
                    context.usage_limit();
                    Default::default()
                } else {
                    self.usage.observe(protocol, &self.data)
                };
                if event.error {
                    terminal = Some("upstream_stream_error");
                }
                if !self.done_data
                    && !event.ping
                    && !event.error
                    && self.event != b"ping"
                    && self.event != b"error"
                    && (!self.data.is_empty() || self.event_limit)
                {
                    context.first_event();
                }
                if let Some(outcome) = terminal.filter(|outcome| *outcome != "success") {
                    context.outcome(outcome);
                }
                let final_usage = !self.event_limit
                    && match terminal {
                        Some("success") => true,
                        Some(_) => event.has_usage,
                        None => {
                            event.has_usage
                                && confirms_usage(
                                    protocol,
                                    &self.event,
                                    &self.data,
                                    self.single_chat_choice,
                                )
                        }
                    };
                if (final_usage && (event.has_usage || terminal == Some("success")))
                    || (!self.usage_confirmed && (event.has_usage || terminal.is_some()))
                {
                    context.usage(self.usage.usage(protocol), final_usage);
                    self.usage_confirmed = final_usage;
                }
            }
            if (self.waiting_for_output || self.track_output_idle)
                && self.has_data
                && !self.event_limit
                && terminal.is_none()
                && has_model_output(protocol, &self.event, &self.data)
            {
                if self.waiting_for_output {
                    if let Some(context) = context {
                        context.first_output();
                    }
                    self.waiting_for_output = false;
                }
                if self.track_output_idle {
                    self.last_output = Some(Instant::now());
                }
            }
            self.finished = self.has_data && terminal.is_some();
            self.waiting_for_output &= !self.finished;
            self.failed = terminal == Some("upstream_stream_error");
            self.has_data = false;
            self.done_data = false;
            self.event.clear();
            self.data.clear();
            self.event_limit = false;
        } else {
            let mut parts = line.splitn(2, |&byte| byte == b':');
            let field = parts.next().unwrap_or_default();
            let value = parts.next().unwrap_or_default();
            let value = value.strip_prefix(b" ").unwrap_or(value);
            match field {
                b"event" => {
                    self.event.clear();
                    if value.len() <= 64 {
                        self.event.extend_from_slice(value);
                    }
                }
                b"data" => {
                    self.done_data = protocol == Protocol::ChatCompletions
                        && !self.has_data
                        && value == b"[DONE]";
                    if (context.is_some() || self.waiting_for_output || self.track_output_idle)
                        && !self.event_limit
                    {
                        let combined = self.data.len() + value.len() + usize::from(self.has_data);
                        if combined > MAX_EVENT_BYTES || self.line_overflow {
                            self.event_limit = true;
                        } else {
                            if self.has_data {
                                self.data.push(b'\n');
                            }
                            self.data.extend_from_slice(value);
                        }
                    }
                    self.has_data = true;
                }
                _ => {}
            }
        }
        self.line.clear();
        self.line_overflow = false;
    }
}

fn confirms_usage(protocol: Protocol, event: &[u8], data: &[u8], single_chat_choice: bool) -> bool {
    let Ok(value) = serde_json::from_slice::<Value>(data) else {
        return false;
    };
    let nonempty = |value: &Value| value.as_str().is_some_and(|text| !text.is_empty());
    let usage = &value["usage"];
    match protocol {
        Protocol::ChatCompletions => value["choices"].as_array().is_some_and(|choices| {
            usage["prompt_tokens"].is_u64()
                && usage["completion_tokens"].is_u64()
                && (choices.is_empty()
                    || (single_chat_choice
                        && choices.len() == 1
                        && nonempty(&choices[0]["finish_reason"])))
        }),
        Protocol::Messages => {
            let kind = value["type"].as_str().map(str::as_bytes).unwrap_or(event);
            kind == b"message_delta"
                && nonempty(&value["delta"]["stop_reason"])
                && usage["output_tokens"].is_u64()
        }
        Protocol::Responses => false,
    }
}

fn has_model_output(protocol: Protocol, event: &[u8], data: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<Value>(data) else {
        return false;
    };
    if !value["error"].is_null() {
        return false;
    }
    let kind = value["type"]
        .as_str()
        .or_else(|| std::str::from_utf8(event).ok());
    let text = |value: &Value| value.as_str().is_some_and(|text| !text.is_empty());
    match protocol {
        Protocol::ChatCompletions => value["choices"].as_array().is_some_and(|choices| {
            choices.iter().any(|choice| {
                let delta = &choice["delta"];
                text(&delta["content"])
                    || text(&delta["reasoning_content"])
                    || text(&delta["refusal"])
                    || delta["tool_calls"].as_array().is_some_and(|tools| {
                        tools.iter().any(|tool| {
                            text(&tool["id"])
                                || text(&tool["function"]["name"])
                                || text(&tool["function"]["arguments"])
                                || text(&tool["custom"]["name"])
                                || text(&tool["custom"]["input"])
                        })
                    })
                    || text(&delta["function_call"]["name"])
                    || text(&delta["function_call"]["arguments"])
                    || text(&delta["audio"]["data"])
                    || text(&delta["audio"]["transcript"])
                    || choice["server_tool_event"]["type"] == "call_started"
            })
        }),
        Protocol::Responses => kind.is_some_and(|kind| {
            (kind.starts_with("response.") && kind.ends_with(".delta") && text(&value["delta"]))
                || (kind == "response.output_item.added"
                    && value["item"]["type"]
                        .as_str()
                        .is_some_and(|item| item.ends_with("_call")))
        }),
        Protocol::Messages => match kind {
            Some("content_block_delta") => {
                let delta = &value["delta"];
                text(&delta["text"]) || text(&delta["thinking"]) || text(&delta["partial_json"])
            }
            Some("content_block_start") => {
                let block = &value["content_block"];
                text(&block["text"])
                    || text(&block["thinking"])
                    || matches!(
                        block["type"].as_str(),
                        Some("tool_use" | "server_tool_use" | "mcp_tool_use")
                    )
                    || (block["type"] == "redacted_thinking" && text(&block["data"]))
            }
            _ => false,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{confirms_usage, EndEvent, Protocol};

    #[test]
    fn early_final_usage_requires_protocol_specific_evidence() {
        let empty_choices = br#"{"choices":[],"usage":{"prompt_tokens":8,"completion_tokens":3}}"#;
        let finished_choice = br#"{"choices":[{"finish_reason":"stop"}],"usage":{"prompt_tokens":8,"completion_tokens":3}}"#;
        assert!(confirms_usage(
            Protocol::ChatCompletions,
            b"",
            empty_choices,
            false
        ));
        assert!(confirms_usage(
            Protocol::ChatCompletions,
            b"",
            finished_choice,
            true
        ));
        assert!(!confirms_usage(
            Protocol::ChatCompletions,
            b"",
            finished_choice,
            false
        ));
        assert!(!confirms_usage(
            Protocol::ChatCompletions,
            b"",
            br#"{"choices":[],"usage":{}}"#,
            true
        ));

        let stopped = br#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}"#;
        let ongoing =
            br#"{"type":"message_delta","delta":{"stop_reason":null},"usage":{"output_tokens":3}}"#;
        assert!(confirms_usage(
            Protocol::Messages,
            b"message_delta",
            stopped,
            false
        ));
        assert!(!confirms_usage(
            Protocol::Messages,
            b"message_delta",
            ongoing,
            false
        ));
    }

    #[test]
    fn first_output_ignores_metadata_and_recognizes_fragmented_model_events() {
        for (protocol, metadata, output) in [
            (Protocol::ChatCompletions,
             b": heartbeat\n\ndata: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\"}}]}}]}\n\n".as_slice(),
             b"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\n".as_slice()),
            (Protocol::Responses,
             b"event: response.created\ndata: {\"type\":\"response.created\"}\n\n",
             b"event: response.output_item.added\ndata: {\"item\":{\"type\":\"function_call\"}}\n\n"),
            (Protocol::Messages,
             b"event: ping\ndata: {\"type\":\"ping\"}\n\nevent: content_block_start\ndata: {\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
             b"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\"}}\n\n"),
        ] {
            let mut end = EndEvent { waiting_for_output: true, ..Default::default() };
            end.observe(protocol, metadata, None);
            assert!(end.waiting_for_output, "{protocol:?}");
            for part in output.chunks(3) {
                end.observe(protocol, part, None);
            }
            assert!(!end.waiting_for_output, "{protocol:?}");
            assert!(!end.finished, "{protocol:?}");
        }
    }

    #[test]
    fn recognizes_terminal_events_across_byte_and_line_boundaries() {
        for (protocol, event) in [
            (
                Protocol::ChatCompletions,
                b"\xEF\xBB\xBFdata: [DONE]\r\n\r\n".as_slice(),
            ),
            (
                Protocol::Responses,
                b"event: response.incomplete\ndata: {}\n\n",
            ),
            (Protocol::Responses, b"event: response.failed\ndata: {}\n\n"),
            (Protocol::Messages, b"event: message_stop\rdata: {}\r\r"),
        ] {
            let mut end = EndEvent::default();
            for byte in event.chunks(1) {
                end.observe(protocol, byte, None);
            }
            assert!(end.finished);
        }
    }

    #[test]
    fn reports_the_terminal_prefix_with_and_without_a_buffered_lf() {
        let before_blank = b"data: [DONE]\r\n";
        for (bytes, expected) in [
            (b"\r\n: keepalive\n\n".as_slice(), 2),
            (b"\r".as_slice(), 1),
        ] {
            let mut end = EndEvent::default();
            assert_eq!(
                end.observe(Protocol::ChatCompletions, before_blank, None),
                before_blank.len()
            );
            assert!(!end.finished);
            assert_eq!(
                end.observe(Protocol::ChatCompletions, bytes, None),
                expected
            );
            assert!(end.finished);
        }
    }

    #[test]
    fn ignores_comments_and_markers_in_nonterminal_data() {
        let mut end = EndEvent::default();
        end.observe(
            Protocol::ChatCompletions,
            b": data: [DONE]\n\ndata: [DONE]\ndata: second line\n\n",
            None,
        );
        assert!(!end.finished);

        let mut end = EndEvent::default();
        end.observe(
            Protocol::Messages,
            b"event: message_stop\n\nevent: message_delta\ndata: {\"text\":\"message_stop\"}\n\n",
            None,
        );
        assert!(!end.finished);
    }
}
