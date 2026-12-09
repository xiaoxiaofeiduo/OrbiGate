use futures_util::future::BoxFuture;
use orbigate::{QuotaAggregation, QuotaMode, QuotaPeriod, QuotaRule, QuotaUsage};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::store::Store;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UsageQuery {
    pub(crate) tenant: String,
    pub(crate) client: Option<String>,
    pub(crate) model: Option<String>,
    #[serde(default)]
    pub(crate) period: QuotaPeriod,
    pub(crate) at_ms: Option<i64>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct QuotaStatus {
    pub(crate) rule: usize,
    pub(crate) window_start: String,
    pub(crate) window_end: String,
    pub(crate) tokens_used: Value,
    pub(crate) cost_micros_used: Value,
    pub(crate) exceeded: bool,
    pub(crate) retry_after_seconds: u64,
}

impl Store {
    pub(crate) async fn persist_log(&self, id: &str, record: &Value) -> Result<(), sqlx::Error> {
        sqlx::query(
            "WITH logged AS (
                INSERT INTO orbigate_request_logs (request_id, record) VALUES ($1, $2)
                ON CONFLICT (request_id) DO NOTHING RETURNING request_id, recorded_at, record
             ), chargeable AS (
                SELECT * FROM logged
                WHERE record->>'tenant' IS NOT NULL AND record->>'client' IS NOT NULL AND record->>'model' IS NOT NULL
                    AND CASE WHEN jsonb_typeof(record->'upstream_attempts') = 'array'
                        THEN jsonb_array_length(record->'upstream_attempts') ELSE 0 END > 0
             ), receipts AS (
                INSERT INTO orbigate_usage_receipts (request_id)
                SELECT request_id FROM chargeable ON CONFLICT DO NOTHING RETURNING request_id
             ), usage AS (
                SELECT (COALESCE(to_timestamp((record->>'started_unix_ms')::double precision / 1000),
                                 recorded_at) AT TIME ZONE 'UTC')::date AS day, record,
                    CASE WHEN (record->>'usage_final')::boolean THEN (record->'usage'->>'input')::numeric END AS input,
                    CASE WHEN (record->>'usage_final')::boolean THEN (record->'usage'->>'input_cache_hit')::numeric END AS cached,
                    CASE WHEN (record->>'usage_final')::boolean THEN (record->'usage'->>'output')::numeric END AS output,
                    (record->'price'->>'input_micros_per_million')::numeric AS input_rate,
                    (record->'price'->>'cached_input_micros_per_million')::numeric AS cache_rate,
                    (record->'price'->>'output_micros_per_million')::numeric AS output_rate
                FROM chargeable JOIN receipts USING (request_id)
             ), billed AS (
                SELECT *, input * input_rate + output * output_rate -
                    CASE
                        WHEN cache_rate IS NULL OR cache_rate = input_rate THEN 0
                        WHEN cached <= input THEN cached * (input_rate - cache_rate)
                    END AS cost_picos
                FROM usage
             )
             INSERT INTO orbigate_tenant_usage AS ledger (
                day, tenant, client, model, currency, requests, input_reported, cache_hit_reported,
                output_reported, interrupted, priced, input_tokens, cache_hit_tokens, output_tokens, cost_picos
             )
             SELECT day, record->>'tenant', record->>'client', record->>'model', COALESCE(record->'price'->>'currency', ''),
                1, (input IS NOT NULL)::int, (cached IS NOT NULL)::int, (output IS NOT NULL)::int,
                COALESCE((record->>'stream')::boolean AND record->>'outcome' IN
                    ('client_cancelled', 'stream_truncated', 'stream_timeout', 'upstream_stream_error', 'upstream_incomplete', 'traffic_state_unavailable'), false)::int,
                (cost_picos IS NOT NULL)::int, COALESCE(input, 0), COALESCE(cached, 0), COALESCE(output, 0), COALESCE(cost_picos, 0)
             FROM billed
             ON CONFLICT (tenant, day, client, model, currency) DO UPDATE SET
                requests = ledger.requests + excluded.requests,
                input_reported = ledger.input_reported + excluded.input_reported,
                cache_hit_reported = ledger.cache_hit_reported + excluded.cache_hit_reported,
                output_reported = ledger.output_reported + excluded.output_reported,
                interrupted = ledger.interrupted + excluded.interrupted,
                priced = ledger.priced + excluded.priced,
                input_tokens = ledger.input_tokens + excluded.input_tokens,
                cache_hit_tokens = ledger.cache_hit_tokens + excluded.cache_hit_tokens,
                output_tokens = ledger.output_tokens + excluded.output_tokens,
                cost_picos = ledger.cost_picos + excluded.cost_picos",
        )
        .bind(id)
        .bind(record)
        .execute(&self.0)
        .await?;
        Ok(())
    }

    pub(crate) async fn tenant_usage(&self, query: UsageQuery) -> Result<Value, sqlx::Error> {
        sqlx::query_scalar(
            "WITH anchor AS (
                SELECT date_trunc($2, COALESCE(to_timestamp($3::float8 / 1000), now()) AT TIME ZONE 'UTC') AS start
             ), bounds AS (
                SELECT start::date AS first_day, (start + CASE $2 WHEN 'day' THEN interval '1 day'
                    WHEN 'week' THEN interval '1 week' WHEN 'month' THEN interval '1 month'
                    ELSE interval '3 months' END)::date AS finish
                FROM anchor
             ), totals AS (
                SELECT model, NULLIF(currency, '') AS currency, sum(requests) AS requests,
                    sum(input_tokens) AS input_tokens, sum(cache_hit_tokens) AS input_cache_hit_tokens,
                    sum(output_tokens) AS output_tokens, sum(cost_picos) / 1000000 AS cost_micros,
                    sum(priced) AS priced_requests, sum(requests - priced) AS unpriced_requests,
                    sum(requests - input_reported) AS missing_input_requests,
                    sum(requests - cache_hit_reported) AS missing_cache_hit_requests,
                    sum(requests - output_reported) AS missing_output_requests,
                    sum(interrupted) AS interrupted_stream_requests
                FROM orbigate_tenant_usage, bounds
                WHERE tenant = $1 AND day >= first_day AND day < finish
                    AND ($4::text IS NULL OR client = $4) AND ($5::text IS NULL OR model = $5)
                GROUP BY model, currency
             )
             SELECT jsonb_build_object('tenant', $1::text, 'period', $2::text,
                'window_start', first_day, 'window_end', finish,
                'usage', COALESCE((SELECT jsonb_agg(totals ORDER BY model, currency) FROM totals), '[]'::jsonb))
             FROM bounds",
        )
        .bind(query.tenant)
        .bind(query.period.as_str())
        .bind(query.at_ms)
        .bind(query.client)
        .bind(query.model)
        .fetch_one(&self.0)
        .await
    }

    pub(crate) async fn quota_status(
        &self,
        tenant: &str,
        client: &str,
        model: &str,
        rules: &[QuotaRule],
        enforced_only: bool,
    ) -> Result<Vec<QuotaStatus>, sqlx::Error> {
        let rules = rules.iter().enumerate()
            .filter(|(_, rule)| rule.applies(client, model)
                && (!enforced_only || matches!(rule.mode, QuotaMode::Enforce)))
            .map(|(index, rule)| {
                let each = matches!(rule.aggregation, QuotaAggregation::Each);
                let clients = if each && !rule.clients.is_empty() { json!([client]) } else { json!(rule.clients) };
                let models = if each && !rule.models.is_empty() { json!([model]) } else { json!(rule.models) };
                json!({
                    "rule": index, "period": rule.period.as_str(), "clients": clients, "models": models,
                    "tokens": rule.tokens, "cost_micros": rule.cost_micros, "currency": rule.currency,
                })
            })
            .collect::<Vec<_>>();
        if rules.is_empty() {
            return Ok(Vec::new());
        }
        let rows: Vec<sqlx::types::Json<QuotaStatus>> = sqlx::query_scalar(
            "WITH anchors AS (
                SELECT rules.*, date_trunc(period, now() AT TIME ZONE 'UTC') AS start
                FROM jsonb_to_recordset($2::jsonb) AS rules(
                    rule int, period text, clients text[], models text[], tokens numeric, cost_micros numeric, currency text
                )
             ), windows AS (
                SELECT *, start + CASE period WHEN 'day' THEN interval '1 day'
                    WHEN 'week' THEN interval '1 week' WHEN 'month' THEN interval '1 month'
                    ELSE interval '3 months' END AS finish
                FROM anchors
             )
             SELECT jsonb_build_object('rule', windows.rule, 'window_start', start::date, 'window_end', finish::date,
                'tokens_used', used.tokens, 'cost_micros_used', CASE WHEN windows.currency IS NOT NULL THEN used.cost_picos / 1000000 END,
                'exceeded', COALESCE(used.tokens >= windows.tokens, false) OR COALESCE(used.cost_picos >= windows.cost_micros * 1000000, false),
                'retry_after_seconds', greatest(1, ceil(extract(epoch FROM finish - (now() AT TIME ZONE 'UTC')))))
             FROM windows CROSS JOIN LATERAL (
                SELECT COALESCE(sum(input_tokens + output_tokens), 0) AS tokens,
                    COALESCE(sum(cost_picos) FILTER (WHERE currency = windows.currency), 0) AS cost_picos
                FROM orbigate_tenant_usage
                WHERE tenant = $1 AND day >= start::date AND day < finish::date
                    AND (cardinality(windows.clients) = 0 OR client = ANY(windows.clients))
                    AND (cardinality(windows.models) = 0 OR model = ANY(windows.models))
             ) AS used ORDER BY windows.rule",
        )
        .bind(tenant)
        .bind(json!(rules))
        .fetch_all(&self.0)
        .await?;
        Ok(rows.into_iter().map(|row| row.0).collect())
    }
}

impl QuotaUsage for Store {
    fn retry_after<'a>(
        &'a self,
        tenant: &'a str,
        client: &'a str,
        model: &'a str,
        rules: &'a [QuotaRule],
    ) -> BoxFuture<'a, Result<Option<u64>, ()>> {
        Box::pin(async move {
            let statuses = self
                .quota_status(tenant, client, model, rules, true)
                .await
                .map_err(|error| {
                    tracing::warn!(%error, tenant, client, model, "Unable to check tenant quota");
                })?;
            Ok(statuses
                .iter()
                .filter(|status| status.exceeded)
                .map(|status| status.retry_after_seconds)
                .max())
        })
    }
}
