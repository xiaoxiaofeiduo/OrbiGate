use std::collections::HashSet;

use futures_util::future::BoxFuture;
use orbigate::{QuotaAggregation, QuotaMode, QuotaPeriod, QuotaReservation, QuotaRule, QuotaUsage};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::store::Store;

// Refresh the snapshot after acquiring the quota lock, regardless of the database default.
const QUOTA_TRANSACTION: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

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
    pub(crate) tokens_reserved: Value,
    pub(crate) requests_used: Value,
    pub(crate) requests_reserved: Value,
    pub(crate) cost_micros_used: Value,
    pub(crate) cost_micros_reserved: Value,
    pub(crate) exceeded: bool,
    pub(crate) retry_after_seconds: u64,
}

pub(crate) enum QuotaOverview {
    Page(Value),
    RevisionChanged(i64),
    UnknownTenant,
}

struct QuotaScope<'a> {
    index: usize,
    rule: &'a QuotaRule,
    clients: &'a [String],
    models: &'a [String],
}

impl Store {
    pub(crate) async fn persist_log(&self, id: &str, record: &Value) -> Result<(), sqlx::Error> {
        if let Some(tenant) = record
            .get("tenant")
            .and_then(Value::as_str)
            .filter(|_| record.get("quota_reservation").and_then(Value::as_bool) == Some(true))
        {
            let mut transaction = self.0.begin_with(QUOTA_TRANSACTION).await?;
            sqlx::query("SELECT orbigate_lock_quota($1)")
                .bind(tenant)
                .execute(&mut *transaction)
                .await?;
            Self::persist_request(id, record, &mut *transaction).await?;
            transaction.commit().await
        } else {
            Self::persist_request(id, record, &self.0).await
        }
    }

    async fn persist_request<'a>(
        id: &str,
        record: &Value,
        executor: impl sqlx::PgExecutor<'a>,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "WITH logged AS (
                INSERT INTO orbigate_request_logs (request_id, record) VALUES ($1, $2)
                ON CONFLICT (request_id) DO NOTHING RETURNING request_id, recorded_at, record
             ), chargeable AS (
                SELECT * FROM logged
                WHERE record->>'tenant' IS NOT NULL AND record->>'client' IS NOT NULL AND record->>'model' IS NOT NULL
                    AND COALESCE(record->>'endpoint', '') NOT IN ('responses_input_tokens', 'messages_count_tokens')
                    AND CASE WHEN jsonb_typeof(record->'upstream_attempts') = 'array'
                        THEN jsonb_array_length(record->'upstream_attempts') ELSE 0 END > 0
             ), receipts AS (
                INSERT INTO orbigate_usage_receipts (request_id)
                SELECT request_id FROM chargeable ON CONFLICT DO NOTHING RETURNING request_id
             ), usage AS (
                SELECT chargeable.request_id, COALESCE(reservation.day,
                    (COALESCE(to_timestamp((record->>'started_unix_ms')::double precision / 1000),
                              recorded_at) AT TIME ZONE 'UTC')::date) AS day, record,
                    CASE WHEN (record->>'usage_final')::boolean THEN (record->'usage'->>'input')::numeric END AS input,
                    CASE WHEN (record->>'usage_final')::boolean THEN (record->'usage'->>'input_cache_hit')::numeric END AS cached,
                    CASE WHEN (record->>'usage_final')::boolean THEN (record->'usage'->>'output')::numeric END AS output,
                    (record->'price'->>'input_micros_per_million')::numeric AS input_rate,
                    (record->'price'->>'cached_input_micros_per_million')::numeric AS cache_rate,
                    (record->'price'->>'output_micros_per_million')::numeric AS output_rate
                FROM chargeable JOIN receipts USING (request_id)
                LEFT JOIN orbigate_quota_reservations AS reservation ON reservation.request_id = chargeable.request_id
             ), billed AS (
                SELECT *, input * input_rate + output * output_rate -
                    CASE
                        WHEN cache_rate IS NULL OR cache_rate = input_rate THEN 0
                        WHEN cached <= input THEN cached * (input_rate - cache_rate)
                    END AS cost_picos
                FROM usage
             ), settlement AS (
                SELECT reservation.request_id,
                    CASE WHEN chargeable.request_id IS NULL OR (billed.input IS NOT NULL AND billed.output IS NOT NULL)
                         THEN 0 ELSE greatest(0, reservation.tokens - COALESCE(billed.input, 0) - COALESCE(billed.output, 0)) END AS tokens,
                    CASE WHEN chargeable.request_id IS NULL OR billed.cost_picos IS NOT NULL
                         THEN 0 ELSE reservation.cost_picos END AS cost_picos
                FROM orbigate_quota_reservations AS reservation JOIN logged USING (request_id)
                LEFT JOIN chargeable USING (request_id) LEFT JOIN billed USING (request_id)
                WHERE chargeable.request_id IS NULL OR billed.request_id IS NOT NULL
             ), released AS (
                DELETE FROM orbigate_quota_reservations AS reservation USING settlement
                WHERE reservation.request_id = settlement.request_id AND settlement.tokens = 0 AND settlement.cost_picos = 0
             ), retained AS (
                UPDATE orbigate_quota_reservations AS reservation SET tokens = settlement.tokens, cost_picos = settlement.cost_picos
                FROM settlement WHERE reservation.request_id = settlement.request_id AND (settlement.tokens > 0 OR settlement.cost_picos > 0)
             )
             INSERT INTO orbigate_tenant_usage AS ledger (
                day, tenant, client, model, currency, requests, input_reported, cache_hit_reported,
                output_reported, interrupted, priced, input_tokens, cache_hit_tokens, output_tokens, cost_picos
             )
             SELECT day, record->>'tenant', record->>'client', record->>'model', COALESCE(record->'price'->>'currency', ''),
                1, (input IS NOT NULL)::int, (cached IS NOT NULL)::int, (output IS NOT NULL)::int,
                COALESCE((record->>'stream')::boolean AND record->>'outcome' IN
                    ('client_cancelled', 'stream_truncated', 'stream_timeout', 'stream_duration_exceeded',
                     'upstream_stream_error', 'upstream_incomplete', 'traffic_state_unavailable'), false)::int,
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
        .execute(executor)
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
        let rules = scoped_rules(rules, client, model, enforced_only);
        Self::read_quota_status(tenant, &rules, &self.0).await
    }

    async fn read_quota_status<'a>(
        tenant: &str,
        rules: &[Value],
        executor: impl sqlx::PgExecutor<'a>,
    ) -> Result<Vec<QuotaStatus>, sqlx::Error> {
        let rows: Vec<sqlx::types::Json<QuotaStatus>> = sqlx::query_scalar(
            "SELECT status FROM orbigate_quota_status($1, $2, statement_timestamp() AT TIME ZONE 'UTC')
             ORDER BY (status->>'rule')::int",
        )
        .bind(tenant)
        .bind(json!(rules))
        .fetch_all(executor)
        .await?;
        Ok(rows.into_iter().map(|row| row.0).collect())
    }

    pub(crate) async fn quota_overview(
        &self,
        tenant: &str,
        expected_revision: Option<i64>,
        offset: usize,
        limit: usize,
    ) -> Result<QuotaOverview, sqlx::Error> {
        let mut transaction = self
            .0
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await?;
        let Some(revision) = Self::read_latest_after(0, &mut *transaction).await? else {
            return Ok(QuotaOverview::UnknownTenant);
        };
        let version = revision.metadata.revision;
        if expected_revision.is_some_and(|expected| expected != version) {
            return Ok(QuotaOverview::RevisionChanged(version));
        }
        let Some(rules) = revision.config.quotas_for_tenant(tenant) else {
            return Ok(QuotaOverview::UnknownTenant);
        };
        let mut scopes = quota_scope_page(rules, offset, limit + 1);
        let next_offset = (scopes.len() > limit).then(|| offset + limit);
        scopes.truncate(limit);
        let scoped_rules: Vec<_> = scopes
            .iter()
            .enumerate()
            .map(|(position, scope)| {
                quota_rule_json(position, scope.rule, scope.clients, scope.models)
            })
            .collect();
        let statuses = Self::read_quota_status(tenant, &scoped_rules, &mut *transaction).await?;
        transaction.commit().await?;
        let buckets: Vec<_> = statuses.into_iter().zip(scopes).map(|(mut status, scope)| {
            status.rule = scope.index;
            json!({
                "name": scope.rule.name, "mode": scope.rule.mode, "aggregation": scope.rule.aggregation,
                "clients": scope.clients, "models": scope.models,
                "limits": {"requests": scope.rule.requests, "tokens": scope.rule.tokens,
                    "cost_micros": scope.rule.cost_micros, "currency": scope.rule.currency},
                "status": status,
            })
        }).collect();
        Ok(QuotaOverview::Page(json!({
            "tenant": tenant, "revision": version, "buckets": buckets, "next_offset": next_offset,
        })))
    }
}

fn quota_scope_page(rules: &[QuotaRule], mut offset: usize, limit: usize) -> Vec<QuotaScope<'_>> {
    let mut scopes = Vec::with_capacity(limit);
    for (index, rule) in rules.iter().enumerate() {
        let each = matches!(rule.aggregation, QuotaAggregation::Each);
        let clients = quota_dimension(&rule.clients, each);
        let models = quota_dimension(&rule.models, each);
        let size = clients.len().saturating_mul(models.len());
        if offset >= size {
            offset -= size;
            continue;
        }
        let take = (limit - scopes.len()).min(size - offset);
        for position in offset..offset + take {
            scopes.push(QuotaScope {
                index,
                rule,
                clients: clients[position / models.len()],
                models: models[position % models.len()],
            });
        }
        if scopes.len() == limit {
            break;
        }
        offset = 0;
    }
    scopes
}

fn quota_dimension(values: &[String], each: bool) -> Vec<&[String]> {
    if !each || values.is_empty() {
        return vec![values];
    }
    let mut seen = HashSet::new();
    values
        .iter()
        .filter(|value| seen.insert(*value))
        .map(std::slice::from_ref)
        .collect()
}

fn quota_rule_json(
    index: usize,
    rule: &QuotaRule,
    clients: impl Serialize,
    models: impl Serialize,
) -> Value {
    json!({
        "rule": index, "period": rule.period.as_str(), "clients": clients, "models": models,
        "requests": rule.requests, "tokens": rule.tokens, "cost_micros": rule.cost_micros, "currency": rule.currency,
        "reserve": matches!(rule.mode, QuotaMode::Reserve),
    })
}

fn scoped_rules(rules: &[QuotaRule], client: &str, model: &str, enforced_only: bool) -> Vec<Value> {
    rules
        .iter()
        .enumerate()
        .filter(|(_, rule)| {
            rule.applies(client, model)
                && (!enforced_only || !matches!(rule.mode, QuotaMode::Observe))
        })
        .map(|(index, rule)| {
            let each = matches!(rule.aggregation, QuotaAggregation::Each);
            let clients = if each && !rule.clients.is_empty() {
                json!([client])
            } else {
                json!(rule.clients)
            };
            let models = if each && !rule.models.is_empty() {
                json!([model])
            } else {
                json!(rule.models)
            };
            quota_rule_json(index, rule, clients, models)
        })
        .collect()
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
            sqlx::query_scalar::<_, Option<i64>>(
                "SELECT max(retry_after) FROM orbigate_quota_status($1, $2, statement_timestamp() AT TIME ZONE 'UTC')",
            )
            .bind(tenant)
            .bind(json!(scoped_rules(rules, client, model, true)))
            .fetch_one(&self.0)
            .await
            .map(|seconds| seconds.map(|value| value as u64))
            .map_err(|error| tracing::warn!(%error, tenant, client, model, "Unable to check tenant quota"))
        })
    }

    fn reserve<'a>(
        &'a self,
        request: QuotaReservation<'a>,
    ) -> BoxFuture<'a, Result<Option<u64>, ()>> {
        Box::pin(async move {
            let (currency, input_rate, output_rate) = request.price.map_or(("", 0, 0), |price| {
                let worst_input = price
                    .input_micros_per_million
                    .max(price.cached_input_micros_per_million.unwrap_or(0));
                (
                    price.currency.as_str(),
                    worst_input,
                    price.output_micros_per_million,
                )
            });
            let warn = |error| tracing::warn!(%error, tenant = request.tenant, "Unable to reserve tenant quota");
            let mut transaction = self.0.begin_with(QUOTA_TRANSACTION).await.map_err(warn)?;
            let denied = sqlx::query_scalar::<_, Option<i64>>(
                "SELECT orbigate_reserve_quota($1, $2, $3, $4, $5, $6, $7,
                   $8::text::numeric, $9::text::numeric, $10::text::numeric, $11::text::numeric)",
            )
            .bind(request.id.to_string())
            .bind(request.revision)
            .bind(request.tenant)
            .bind(request.client)
            .bind(request.model)
            .bind(json!(scoped_rules(
                request.rules,
                request.client,
                request.model,
                true
            )))
            .bind(currency)
            .bind(request.input.map_or(0, |value| value.get()).to_string())
            .bind(request.output.to_string())
            .bind(input_rate.to_string())
            .bind(output_rate.to_string())
            .fetch_one(&mut *transaction)
            .await
            .map_err(warn)?;
            transaction.commit().await.map_err(warn)?;
            denied
                .map(|seconds| u64::try_from(seconds).map_err(|_| ()))
                .transpose()
        })
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use orbigate::ModelPrice;
    use uuid::Uuid;

    use super::*;
    use crate::{config::RoutingConfig, store::tests::with_test_schema};

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_quota_overview_pages_distinct_scopes_and_tracks_published_revision() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let config: RoutingConfig = serde_json::from_value(json!({
                "access": {"tenants": {"team": {"quotas": [
                    {"name":"Shared", "period":"month", "requests":10},
                    {"name":"Pair", "period":"week", "mode":"reserve", "requests":1, "aggregation":"each",
                        "clients":["alpha","beta","alpha"], "models":["one","two"]},
                    {"name":"Model", "period":"quarter", "requests":5, "aggregation":"each", "models":["one"]},
                    {"name":"Client", "period":"day", "requests":5, "aggregation":"each", "clients":["alpha"]}
                ]}}}
            })).unwrap();
            store.replace(0, "test", &config).await.unwrap().unwrap();
            for (id, tenant, client, model) in [
                ("completed-a1", "team", "alpha", "one"),
                ("completed-a2", "team", "alpha", "two"),
                ("external", "other", "beta", "one"),
            ] {
                store.persist_log(id, &json!({
                    "request_id":id, "tenant":tenant, "client":client, "model":model,
                    "upstream_attempts":[{}],
                })).await.unwrap();
            }
            assert_eq!(store.reserve(QuotaReservation {
                id: Uuid::new_v4(), revision: 1, tenant: "team", client: "beta", model: "one",
                rules: config.quotas_for_tenant("team").unwrap(), input: None, output: 0, price: None,
            }).await, Ok(None));

            let QuotaOverview::Page(first) = store.quota_overview("team", None, 0, 2).await.unwrap() else {
                panic!("tenant quota overview missing");
            };
            assert_eq!(first["next_offset"], 2);
            assert_eq!(first["buckets"][0]["name"], "Shared");
            assert_eq!(first["buckets"][0]["status"]["requests_used"], 2);
            assert_eq!(first["buckets"][0]["status"]["requests_reserved"], 1);
            assert_eq!(first["buckets"][1]["clients"], json!(["alpha"]));
            assert_eq!(first["buckets"][1]["models"], json!(["one"]));
            assert_eq!(first["buckets"][1]["status"]["requests_used"], 1);
            assert_eq!(first["buckets"][1]["status"]["requests_reserved"], 0);
            assert_eq!(first["buckets"][1]["status"]["exceeded"], true);

            let QuotaOverview::Page(rest) = store.quota_overview("team", Some(1), 2, 10).await.unwrap() else {
                panic!("second page missing");
            };
            assert!(rest["next_offset"].is_null());
            let rows = rest["buckets"].as_array().unwrap();
            assert_eq!(rows.len(), 5);
            assert_eq!(rows[0]["clients"], json!(["alpha"]));
            assert_eq!(rows[0]["models"], json!(["two"]));
            assert_eq!(rows[1]["clients"], json!(["beta"]));
            assert_eq!(rows[1]["models"], json!(["one"]));
            assert_eq!(rows[1]["status"]["requests_reserved"], 1);
            assert_eq!(rows[2]["status"]["requests_reserved"], 0);
            assert_eq!(rows[3]["clients"], json!([]));
            assert_eq!(rows[3]["models"], json!(["one"]));
            assert_eq!(rows[4]["clients"], json!(["alpha"]));
            assert_eq!(rows[4]["models"], json!([]));
            assert_eq!(rows[4]["status"]["requests_used"], 2);

            store.replace(1, "test", &config).await.unwrap().unwrap();
            assert!(matches!(store.quota_overview("team", Some(1), 2, 10).await.unwrap(), QuotaOverview::RevisionChanged(2)));
            assert!(matches!(store.quota_overview("unknown", None, 0, 2).await.unwrap(), QuotaOverview::UnknownTenant));
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_logs_count_requests_without_creating_usage_receipts() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            for endpoint in ["responses_input_tokens", "messages_count_tokens"] {
                let record = json!({"request_id":endpoint, "tenant":"team", "client":"one", "model":"model",
                    "endpoint":endpoint, "upstream_attempts":[{}], "counted_input_tokens":17});
                store.persist_log(endpoint, &record).await.unwrap();
                assert_eq!(store.log(endpoint).await.unwrap(), Some(record));
            }
            let receipts: i64 = sqlx::query_scalar("SELECT count(*) FROM orbigate_usage_receipts")
                .fetch_one(&store.0).await.unwrap();
            let entries: i64 = sqlx::query_scalar("SELECT count(*) FROM orbigate_tenant_usage")
                .fetch_one(&store.0).await.unwrap();
            assert_eq!((receipts, entries), (0, 0));
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_quota_reservations_follow_all_utc_windows_and_each_scope() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            sqlx::query(
                "INSERT INTO orbigate_quota_reservations VALUES
                ('a', 'team', 'client', 'one', '', '2026-04-30', 1, 0),
                ('b', 'team', 'client', 'one', '', '2026-05-02', 2, 0),
                ('c', 'team', 'client', 'one', '', '2026-05-04', 3, 0),
                ('d', 'team', 'client', 'one', '', '2026-05-06', 5, 0),
                ('e', 'team', 'client', 'two', '', '2026-05-06', 100, 0)",
            )
            .execute(&store.0)
            .await
            .unwrap();
            let rules: Vec<QuotaRule> = ["day", "week", "month", "quarter"]
                .into_iter()
                .map(|period| {
                    serde_json::from_value(json!({"period":period, "mode":"reserve", "tokens":20,
                    "reserve_input_tokens":8, "aggregation":"each", "models":["one","two"]}))
                    .unwrap()
                })
                .collect();
            let counts: Vec<i64> = sqlx::query_scalar(
                "SELECT (status->>'tokens_reserved')::bigint
                 FROM orbigate_quota_status('team', $1, timestamp '2026-05-06 12:00:00')
                 ORDER BY (status->>'rule')::int",
            )
            .bind(json!(scoped_rules(&rules, "client", "one", true)))
            .fetch_all(&store.0)
            .await
            .unwrap();
            assert_eq!(counts, [5, 8, 10, 11]);
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_quota_reservations_are_shared_and_reconciled_once() {
        with_test_schema(|url| async move {
            let a = Store::connect(url.as_str()).await.unwrap();
            let b = Store::connect(url.as_str()).await.unwrap();
            let config = RoutingConfig::default();
            a.replace(0, "test", &config).await.unwrap().unwrap();
            let rules: Vec<QuotaRule> = serde_json::from_value(json!([
                {"period":"month", "mode":"reserve", "tokens":24, "reserve_input_tokens":8},
                {"period":"quarter", "mode":"reserve", "cost_micros":30, "currency":"CNY", "reserve_input_tokens":8},
            ])).unwrap();
            let price: ModelPrice = serde_json::from_value(json!({
                "currency":"CNY", "input_micros_per_million":1_000_000, "cached_input_micros_per_million":500_000,
                "output_micros_per_million":2_000_000,
            })).unwrap();
            let request = |id, client, model, output, revision| QuotaReservation {
                id, revision, client, model, output, tenant:"team", rules:&rules, price:Some(&price),
                input:NonZeroU64::new(8),
            };
            let left = Uuid::new_v4();
            let right = Uuid::new_v4();
            let (x,y) = tokio::join!(a.reserve(request(left,"alpha","m1",8,1)), b.reserve(request(right,"beta","m2",8,1)));
            let (id, client, model) = if x == Ok(None) {
                assert_eq!(y, Ok(Some(1)));
                (left, "alpha", "m1")
            } else {
                assert_eq!(x, Ok(Some(1)));
                assert_eq!(y, Ok(None));
                (right, "beta", "m2")
            };
            let status = b.quota_status("team", "alpha", "m1", &rules, false).await.unwrap();
            assert_eq!(status[0].tokens_reserved, 16);
            assert_eq!(status[1].cost_micros_reserved.as_f64(), Some(24.0));
            let mut record = json!({
                "request_id": id.to_string(), "tenant":"team", "client":client, "model":model,
                "quota_reservation":true, "upstream_attempts":[{}], "started_unix_ms":1,
                "usage_final":true, "usage":{"input":8,"input_cache_hit":2,"output":3}, "price":price,
            });
            a.persist_log(&id.to_string(), &record).await.unwrap();
            b.persist_log(&id.to_string(), &record).await.unwrap();
            let status = b.quota_status("team", "beta", "m2", &rules, false).await.unwrap();
            assert_eq!(status[0].tokens_used, 11);
            assert_eq!(status[0].tokens_reserved, 0);
            assert_eq!(status[1].cost_micros_used.as_f64(), Some(13.0));

            let partial = Uuid::new_v4();
            assert_eq!(b.reserve(request(partial,client,model,2,1)).await, Ok(None));
            record["request_id"] = json!(partial.to_string());
            record["usage"]=json!({"input":6,"output":2});
            b.persist_log(&partial.to_string(), &record).await.unwrap();
            let status = a.quota_status("team", "beta", "m2", &rules, false).await.unwrap();
            assert_eq!(status[0].tokens_used, 19);
            assert_eq!(status[0].tokens_reserved, 0);
            assert_eq!(status[1].cost_micros_used.as_f64(), Some(13.0));
            assert_eq!(status[1].cost_micros_reserved.as_f64(), Some(12.0));
            let count_rules: Vec<QuotaRule> = serde_json::from_value(json!([
                {"period":"quarter", "mode":"reserve", "requests":2},
            ])).unwrap();
            let counts = b.quota_status("team", "beta", "m2", &count_rules, false).await.unwrap();
            assert_eq!(counts[0].requests_used, 2);
            assert_eq!(counts[0].requests_reserved, 0);
            assert!(counts[0].exceeded);

            a.replace(1, "test", &config).await.unwrap().unwrap();
            assert_eq!(b.reserve(request(Uuid::new_v4(),client,model,2,1)).await, Err(()));
            let relaxed: Vec<QuotaRule> = serde_json::from_value(json!([
                {"period":"day", "mode":"reserve", "tokens":100, "reserve_input_tokens":8},
            ])).unwrap();
            let abandoned = Uuid::new_v4();
            let reservation = QuotaReservation {rules: &relaxed, ..request(abandoned,client,model,2,2)};
            assert_eq!(a.reserve(reservation).await, Ok(None));
            record["request_id"] = json!(abandoned.to_string());
            record["upstream_attempts"] = json!([]);
            b.persist_log(&abandoned.to_string(), &record).await.unwrap();
            let retained: Vec<String> = sqlx::query_scalar("SELECT request_id FROM orbigate_quota_reservations")
                .fetch_all(&a.0).await.unwrap();
            assert_eq!(retained, [partial.to_string()]);
            let finished = QuotaReservation {rules: &relaxed, ..request(abandoned,client,model,2,2)};
            assert_eq!(a.reserve(finished).await, Err(()));
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_request_quotas_reserve_admission_and_settle_once_without_token_usage() {
        with_test_schema(|url| async move {
            let a = Store::connect(url.as_str()).await.unwrap();
            let b = Store::connect(url.as_str()).await.unwrap();
            a.replace(0, "test", &RoutingConfig::default()).await.unwrap().unwrap();
            let rules: Vec<QuotaRule> = serde_json::from_value(json!([
                {"period":"day", "mode":"reserve", "requests":1},
                {"period":"week", "mode":"reserve", "aggregation":"each", "clients":["alpha","beta"], "requests":2},
            ])).unwrap();
            let request = |id, client| QuotaReservation {
                id, client, revision: 1, model: "model", tenant: "team", rules: &rules,
                input: None, output: 0, price: None,
            };
            let a_id = Uuid::new_v4();
            let b_id = Uuid::new_v4();
            let (left, right) = tokio::join!(a.reserve(request(a_id, "alpha")), b.reserve(request(b_id, "beta")));
            let (reserved_id, reserved_client) = if left == Ok(None) {
                assert_eq!(right, Ok(Some(1)));
                (a_id, "alpha")
            } else {
                assert_eq!(left, Ok(Some(1)));
                assert_eq!(right, Ok(None));
                (b_id, "beta")
            };
            let status = a.quota_status("team", reserved_client, "model", &rules, false).await.unwrap();
            assert_eq!(status[0].requests_reserved, 1);
            assert_eq!(status[0].requests_used, 0);
            assert!(status[0].exceeded);
            assert_eq!(status[0].tokens_reserved, 0);
            let reserved_id = reserved_id.to_string();
            a.persist_log(&reserved_id, &json!({
                "request_id":reserved_id, "tenant":"team", "client":reserved_client, "model":"model",
                "quota_reservation":true, "upstream_attempts":[],
            })).await.unwrap();

            let dispatched = Uuid::new_v4();
            assert_eq!(b.reserve(request(dispatched, "beta")).await, Ok(None));
            let dispatched = dispatched.to_string();
            let log = json!({
                "request_id":dispatched, "tenant":"team", "client":"beta", "model":"model",
                "quota_reservation":true, "upstream_attempts":[{}, {}], "usage_final":false,
            });
            b.persist_log(&dispatched, &log).await.unwrap();
            a.persist_log(&dispatched, &log).await.unwrap();
            let status = a.quota_status("team", "alpha", "model", &rules, false).await.unwrap();
            assert_eq!(status[0].requests_used, 1);
            assert_eq!(status[0].requests_reserved, 0);
            assert_eq!(status[1].requests_used, 0);
            assert!(status[0].exceeded);
            assert!(matches!(a.reserve(request(Uuid::new_v4(), "alpha")).await, Ok(Some(_))));
        }).await;
    }
}
