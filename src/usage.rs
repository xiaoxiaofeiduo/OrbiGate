use serde::{Deserialize, Serialize};

use crate::upstream::Protocol;

#[derive(Clone, Copy, Default, Serialize)]
pub(crate) struct Usage {
    pub(crate) input: Option<u64>,
    pub(crate) input_cache_hit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) input_cache_write: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) input_cache_write_1h: Option<u64>,
    pub(crate) output: Option<u64>,
}

impl Usage {
    pub(crate) fn fields(self) -> [(&'static str, Option<u64>); 3] {
        [
            ("input", self.input),
            ("input_cache_hit", self.input_cache_hit),
            ("output", self.output),
        ]
    }
}

#[derive(Default)]
pub(crate) struct UsageAccumulator(Reported);

#[derive(Default)]
pub(crate) struct UsageEvent {
    pub(crate) has_usage: bool,
    pub(crate) error: bool,
    pub(crate) ping: bool,
}

impl UsageAccumulator {
    pub(crate) fn observe(&mut self, protocol: Protocol, data: &[u8]) -> UsageEvent {
        let Ok(envelope) = serde_json::from_slice::<Envelope>(data) else {
            return UsageEvent::default();
        };
        let reported = match protocol {
            Protocol::ChatCompletions => envelope.usage,
            Protocol::Responses => envelope
                .response
                .and_then(|response| response.usage)
                .or(envelope.usage),
            Protocol::Messages => envelope
                .message
                .and_then(|message| message.usage)
                .or(envelope.usage),
        };
        let event = UsageEvent {
            has_usage: reported.is_some(),
            error: envelope.error.is_some() || envelope.kind.as_deref() == Some("error"),
            ping: envelope.kind.as_deref() == Some("ping"),
        };
        if let Some(reported) = reported {
            self.0.merge(reported);
        }
        event
    }

    pub(crate) fn usage(&self, protocol: Protocol) -> Usage {
        let reported = &self.0;
        match protocol {
            Protocol::ChatCompletions => Usage {
                input: reported.prompt_tokens,
                input_cache_hit: reported
                    .prompt_cache_hit_tokens
                    .or(reported.prompt_tokens_details.cached_tokens),
                input_cache_write: None,
                input_cache_write_1h: None,
                output: reported.completion_tokens,
            },
            Protocol::Responses => Usage {
                input: reported.input_tokens,
                input_cache_hit: reported.input_tokens_details.cached_tokens,
                input_cache_write: None,
                input_cache_write_1h: None,
                output: reported.output_tokens,
            },
            Protocol::Messages => Usage {
                input: reported.input_tokens.and_then(|input| {
                    input
                        .checked_add(reported.cache_read_input_tokens.unwrap_or(0))?
                        .checked_add(reported.cache_creation_input_tokens.unwrap_or(0))
                }),
                input_cache_hit: reported.cache_read_input_tokens,
                input_cache_write: reported.cache_creation_input_tokens,
                input_cache_write_1h: reported
                    .cache_creation
                    .as_ref()
                    .and_then(|details| details.ephemeral_1h_input_tokens),
                output: reported.output_tokens,
            },
        }
    }
}

#[derive(Deserialize)]
struct Envelope {
    usage: Option<Reported>,
    response: Option<Report>,
    message: Option<Report>,
    #[serde(rename = "type")]
    kind: Option<String>,
    error: Option<serde::de::IgnoredAny>,
}

#[derive(Deserialize)]
struct Report {
    usage: Option<Reported>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Reported {
    prompt_tokens: Option<u64>,
    prompt_cache_hit_tokens: Option<u64>,
    #[serde(deserialize_with = "nullable_details")]
    prompt_tokens_details: InputDetails,
    completion_tokens: Option<u64>,
    input_tokens: Option<u64>,
    #[serde(deserialize_with = "nullable_details")]
    input_tokens_details: InputDetails,
    cache_read_input_tokens: Option<u64>,
    cache_creation_input_tokens: Option<u64>,
    cache_creation: Option<CacheCreation>,
    output_tokens: Option<u64>,
}

impl Reported {
    fn merge(&mut self, newer: Self) {
        self.prompt_tokens = newer.prompt_tokens.or(self.prompt_tokens);
        self.prompt_cache_hit_tokens = newer
            .prompt_cache_hit_tokens
            .or(self.prompt_cache_hit_tokens);
        self.prompt_tokens_details.cached_tokens = newer
            .prompt_tokens_details
            .cached_tokens
            .or(self.prompt_tokens_details.cached_tokens);
        self.completion_tokens = newer.completion_tokens.or(self.completion_tokens);
        self.input_tokens = newer.input_tokens.or(self.input_tokens);
        self.input_tokens_details.cached_tokens = newer
            .input_tokens_details
            .cached_tokens
            .or(self.input_tokens_details.cached_tokens);
        self.cache_read_input_tokens = newer
            .cache_read_input_tokens
            .or(self.cache_read_input_tokens);
        if newer.cache_creation.is_some()
            || newer
                .cache_creation_input_tokens
                .is_some_and(|total| Some(total) != self.cache_creation_input_tokens)
        {
            self.cache_creation = newer.cache_creation;
        }
        self.cache_creation_input_tokens = newer
            .cache_creation_input_tokens
            .or(self.cache_creation_input_tokens);
        self.output_tokens = newer.output_tokens.or(self.output_tokens);
    }
}

#[derive(Deserialize)]
struct CacheCreation {
    ephemeral_1h_input_tokens: Option<u64>,
}

#[derive(Default, Deserialize)]
struct InputDetails {
    cached_tokens: Option<u64>,
}

fn nullable_details<'de, D: serde::Deserializer<'de>>(input: D) -> Result<InputDetails, D::Error> {
    Option::<InputDetails>::deserialize(input).map(Option::unwrap_or_default)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_combines_input_and_uses_last_cumulative_output() {
        let mut usage = UsageAccumulator::default();
        usage.observe(Protocol::Messages, br#"{"message":{"usage":{"input_tokens":10,"cache_read_input_tokens":8,"cache_creation_input_tokens":2,"output_tokens":1}}}"#);
        for event in [
            br#"{"usage":{"output_tokens":3}}"#,
            br#"{"usage":{"output_tokens":5}}"#,
        ] {
            usage.observe(Protocol::Messages, event);
        }
        assert_eq!(
            usage.usage(Protocol::Messages).fields(),
            [
                ("input", Some(20)),
                ("input_cache_hit", Some(8)),
                ("output", Some(5))
            ]
        );
        assert_eq!(usage.usage(Protocol::Messages).input_cache_write, Some(2));
    }

    #[test]
    fn missing_cache_is_distinct_from_zero() {
        let mut usage = UsageAccumulator::default();
        usage.observe(
            Protocol::Responses,
            br#"{"response":{"usage":{"input_tokens":12,"input_tokens_details":null,"output_tokens":3}}}"#,
        );
        assert_eq!(usage.usage(Protocol::Responses).input_cache_hit, None);
        assert_eq!(usage.usage(Protocol::Responses).input, Some(12));
        usage.observe(
            Protocol::Responses,
            br#"{"response":{"usage":{"input_tokens_details":{"cached_tokens":0}}}}"#,
        );
        assert_eq!(usage.usage(Protocol::Responses).input_cache_hit, Some(0));
    }

    #[test]
    fn messages_keeps_the_hourly_breakdown_until_the_write_count_changes() {
        let mut usage = UsageAccumulator::default();
        usage.observe(Protocol::Messages, br#"{"message":{"usage":{"input_tokens":5,"cache_creation_input_tokens":3,"cache_creation":{"ephemeral_5m_input_tokens":2,"ephemeral_1h_input_tokens":1}}}}"#);
        usage.observe(Protocol::Messages, br#"{"usage":{"output_tokens":4}}"#);
        assert_eq!(
            usage.usage(Protocol::Messages).input_cache_write_1h,
            Some(1)
        );
        usage.observe(
            Protocol::Messages,
            br#"{"usage":{"cache_creation_input_tokens":3}}"#,
        );
        assert_eq!(
            usage.usage(Protocol::Messages).input_cache_write_1h,
            Some(1)
        );
        usage.observe(
            Protocol::Messages,
            br#"{"usage":{"cache_creation_input_tokens":4}}"#,
        );
        let usage = usage.usage(Protocol::Messages);
        assert_eq!(usage.input, Some(9));
        assert_eq!(usage.input_cache_write, Some(4));
        assert_eq!(usage.input_cache_write_1h, None);
    }

    #[test]
    fn messages_counts_input_with_optional_cache_components() {
        for (body, expected) in [
            (
                br#"{"usage":{"input_tokens":8,"output_tokens":3}}"#.as_slice(),
                (Some(8), None),
            ),
            (
                br#"{"usage":{"input_tokens":8,"cache_read_input_tokens":3,"cache_creation_input_tokens":null,"output_tokens":3}}"#,
                (Some(11), Some(3)),
            ),
            (
                br#"{"usage":{"input_tokens":8,"cache_creation_input_tokens":2,"output_tokens":3}}"#,
                (Some(10), None),
            ),
            (
                br#"{"usage":{"cache_read_input_tokens":3,"output_tokens":3}}"#,
                (None, Some(3)),
            ),
        ] {
            let mut usage = UsageAccumulator::default();
            usage.observe(Protocol::Messages, body);
            let usage = usage.usage(Protocol::Messages);
            assert_eq!((usage.input, usage.input_cache_hit), expected);
            assert_eq!(usage.output, Some(3));
        }
    }
}
