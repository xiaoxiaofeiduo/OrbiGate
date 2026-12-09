use std::{io, time::Duration};

use axum::body::Body;
use futures_util::stream;
use reqwest::Response;
use tokio::time::timeout;

use crate::upstream::Protocol;

pub(crate) fn body(response: Response, protocol: Protocol, read_timeout: Duration) -> Body {
    Body::from_stream(stream::try_unfold(
        (response, EndEvent::default()),
        move |(mut response, mut end)| async move {
            let chunk = match timeout(read_timeout, response.chunk()).await {
                Ok(Ok(Some(chunk))) => chunk,
                _ if end.finished => return Ok(None),
                Ok(Ok(None)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "upstream SSE ended before a terminal event",
                    ))
                }
                Ok(Err(error)) => return Err(io::Error::other(error)),
                Err(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "upstream SSE read timed out",
                    ))
                }
            };
            if !end.finished {
                end.observe(protocol, &chunk);
            }
            Ok(Some((chunk, (response, end))))
        },
    ))
}

#[derive(Default)]
struct EndEvent {
    line: Vec<u8>,
    saw_line: bool,
    after_cr: bool,
    has_data: bool,
    done_data: bool,
    terminal_name: bool,
    finished: bool,
}

impl EndEvent {
    fn observe(&mut self, protocol: Protocol, chunk: &[u8]) {
        for &byte in chunk {
            match byte {
                b'\r' => {
                    self.finish_line(protocol);
                    self.after_cr = true;
                }
                b'\n' if self.after_cr => self.after_cr = false,
                b'\n' => self.finish_line(protocol),
                _ => {
                    self.after_cr = false;
                    // Terminal fields are short. Long data lines still pass through unchanged.
                    if self.line.len() < 64 {
                        self.line.push(byte);
                    }
                }
            }
            if self.finished {
                break;
            }
        }
    }

    fn finish_line(&mut self, protocol: Protocol) {
        let mut line = self.line.as_slice();
        if !self.saw_line {
            line = line.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(line);
            self.saw_line = true;
        }
        if line.is_empty() {
            self.finished = self.has_data && (self.terminal_name || self.done_data);
            self.has_data = false;
            self.done_data = false;
            self.terminal_name = false;
        } else {
            let mut parts = line.splitn(2, |&byte| byte == b':');
            let field = parts.next().unwrap_or_default();
            let value = parts.next().unwrap_or_default();
            let value = value.strip_prefix(b" ").unwrap_or(value);
            match field {
                b"event" => {
                    self.terminal_name = value == b"error"
                        || match protocol {
                            Protocol::ChatCompletions => false,
                            Protocol::Responses => matches!(
                                value,
                                b"response.completed" | b"response.incomplete" | b"response.failed"
                            ),
                            Protocol::Messages => value == b"message_stop",
                        };
                }
                b"data" => {
                    self.done_data = protocol == Protocol::ChatCompletions
                        && !self.has_data
                        && value == b"[DONE]";
                    self.has_data = true;
                }
                _ => {}
            }
        }
        self.line.clear();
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
                end.observe(protocol, byte);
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
        );
        assert!(!end.finished);

        let mut end = EndEvent::default();
        end.observe(
            Protocol::Messages,
            b"event: message_stop\n\nevent: message_delta\ndata: {\"text\":\"message_stop\"}\n\n",
        );
        assert!(!end.finished);
    }
}
