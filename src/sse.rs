use std::{io, time::Duration};

use axum::body::Body;
use futures_util::stream;
use reqwest::Response;
use tokio::time::timeout;

use crate::{
    archive::Leg,
    observe::{Exchange, Observation},
    resilience::HealthAttempt,
    upstream::Protocol,
    usage::UsageAccumulator,
};

const MAX_EVENT_BYTES: usize = 1024 * 1024;

pub(crate) fn body(
    response: Response,
    protocol: Protocol,
    read_timeout: Duration,
    observation: Option<Observation>,
    attempt: HealthAttempt,
) -> Body {
    let leg = observation
        .as_deref()
        .map_or(Leg::UpstreamResponse(1), Exchange::upstream_response_leg);
    Body::from_stream(stream::try_unfold(
        (response, EndEvent::default(), observation, Some(attempt)),
        move |(mut response, mut end, observation, mut attempt)| async move {
            let context = observation.as_deref();
            let result = timeout(read_timeout, response.chunk()).await;
            if !end.finished && !matches!(&result, Ok(Ok(Some(_)))) {
                if let Some(attempt) = attempt.take() {
                    attempt.finish(false);
                }
            }
            let chunk = match result {
                Ok(Ok(Some(chunk))) => chunk,
                Ok(Ok(None)) if end.finished => {
                    if let Some(context) = context {
                        context.end_leg(leg);
                    }
                    return Ok(None);
                }
                _ if end.finished => return Ok(None),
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
            if !end.finished {
                end.observe(protocol, &chunk, context);
            }
            if end.finished {
                if let Some(attempt) = attempt.take() {
                    attempt.finish(!end.failed);
                }
            }
            Ok(Some((chunk, (response, end, observation, attempt))))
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
    usage: UsageAccumulator,
    finished: bool,
    failed: bool,
}

impl EndEvent {
    fn observe(&mut self, protocol: Protocol, chunk: &[u8], context: Option<&Exchange>) {
        let limit = if context.is_some() {
            MAX_EVENT_BYTES + 6
        } else {
            64
        };
        for &byte in chunk {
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
                break;
            }
        }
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
                if event.has_usage || terminal.is_some() {
                    context.usage(
                        self.usage.usage(protocol),
                        terminal.is_some()
                            && !self.event_limit
                            && ((!event.error && self.event != b"error") || event.has_usage),
                    );
                }
            }
            self.finished = self.has_data && terminal.is_some();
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
                    if context.is_some() && !self.event_limit {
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

#[cfg(test)]
mod tests {
    use super::{EndEvent, Protocol};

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
