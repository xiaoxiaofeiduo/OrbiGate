use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc};

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaPeriod {
    #[default]
    Day,
    Week,
    Month,
    Quarter,
}

impl QuotaPeriod {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Day => "day",
            Self::Week => "week",
            Self::Month => "month",
            Self::Quarter => "quarter",
        }
    }
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaMode {
    #[default]
    Observe,
    Enforce,
    Reserve,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaAggregation {
    #[default]
    Total,
    Each,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct QuotaRule {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub period: QuotaPeriod,
    #[serde(default)]
    pub mode: QuotaMode,
    #[serde(default)]
    pub aggregation: QuotaAggregation,
    #[serde(default)]
    pub clients: Vec<String>,
    #[serde(default)]
    pub models: Vec<String>,
    pub tokens: Option<NonZeroU64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests: Option<NonZeroU64>,
    pub cost_micros: Option<NonZeroU64>,
    pub currency: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserve_input_tokens: Option<NonZeroU64>,
}

impl QuotaRule {
    pub fn applies(&self, client: &str, model: &str) -> bool {
        (self.clients.is_empty() || self.clients.iter().any(|name| name == client))
            && (self.models.is_empty() || self.models.iter().any(|name| name == model))
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ModelPrice {
    pub currency: String,
    pub input_micros_per_million: u64,
    pub output_micros_per_million: u64,
    pub cached_input_micros_per_million: Option<u64>,
}

pub trait QuotaUsage: Send + Sync {
    fn retry_after<'a>(
        &'a self,
        tenant: &'a str,
        client: &'a str,
        model: &'a str,
        rules: &'a [QuotaRule],
    ) -> BoxFuture<'a, Result<Option<u64>, ()>>;

    fn reserve<'a>(
        &'a self,
        _request: QuotaReservation<'a>,
    ) -> BoxFuture<'a, Result<Option<u64>, ()>> {
        Box::pin(async { Err(()) })
    }
}

pub struct QuotaReservation<'a> {
    pub id: Uuid,
    pub revision: i64,
    pub tenant: &'a str,
    pub client: &'a str,
    pub model: &'a str,
    pub rules: &'a [QuotaRule],
    pub input: Option<NonZeroU64>,
    pub output: u128,
    pub price: Option<&'a ModelPrice>,
}

pub struct TenantAccess {
    pub name: String,
    pub rules: Vec<QuotaRule>,
    pub prices: Arc<BTreeMap<String, ModelPrice>>,
    pub usage: Arc<dyn QuotaUsage>,
}

impl TenantAccess {
    pub(crate) fn reservation_input(&self, client: &str, model: &str) -> Option<NonZeroU64> {
        self.rules
            .iter()
            .filter(|rule| matches!(rule.mode, QuotaMode::Reserve) && rule.applies(client, model))
            .filter_map(|rule| rule.reserve_input_tokens)
            .max()
    }

    pub(crate) fn reserves_requests(&self, client: &str, model: &str) -> bool {
        self.rules.iter().any(|rule| {
            matches!(rule.mode, QuotaMode::Reserve)
                && rule.requests.is_some()
                && rule.applies(client, model)
        })
    }

    pub(crate) async fn retry_after(&self, client: &str, model: &str) -> Result<Option<u64>, ()> {
        if self
            .rules
            .iter()
            .any(|rule| !matches!(rule.mode, QuotaMode::Observe) && rule.applies(client, model))
        {
            self.usage
                .retry_after(&self.name, client, model, &self.rules)
                .await
        } else {
            Ok(None)
        }
    }
}
