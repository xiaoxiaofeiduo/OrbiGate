use std::collections::{BTreeMap, BTreeSet, HashSet};

use futures_util::future::BoxFuture;
use orbigate::{QuotaMode, QuotaPeriod, QuotaReservation, QuotaRule, QuotaUsage};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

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
             ), remaining AS (
                SELECT reservation.request_id,
                    CASE WHEN chargeable.request_id IS NULL OR (billed.input IS NOT NULL AND billed.output IS NOT NULL)
                         THEN 0 ELSE greatest(0, reservation.tokens - COALESCE(billed.input, 0) - COALESCE(billed.output, 0)) END AS legacy_tokens,
                    CASE WHEN reservation.input_tokens IS NULL THEN NULL
                         WHEN chargeable.request_id IS NULL OR billed.input IS NOT NULL THEN 0
                         ELSE reservation.input_tokens END AS input_tokens,
                    CASE WHEN reservation.output_tokens IS NULL THEN NULL
                         WHEN chargeable.request_id IS NULL OR billed.output IS NOT NULL THEN 0
                         ELSE reservation.output_tokens END AS output_tokens,
                    CASE WHEN reservation.cache_hit_tokens IS NULL THEN NULL
                         WHEN chargeable.request_id IS NULL OR billed.cached IS NOT NULL THEN 0
                         ELSE least(reservation.cache_hit_tokens, COALESCE(billed.input, reservation.cache_hit_tokens)) END AS cache_hit_tokens,
                    CASE WHEN chargeable.request_id IS NULL OR billed.cost_picos IS NOT NULL
                         THEN 0 ELSE reservation.cost_picos END AS cost_picos
                FROM orbigate_quota_reservations AS reservation JOIN logged USING (request_id)
                LEFT JOIN chargeable USING (request_id) LEFT JOIN billed USING (request_id)
                WHERE chargeable.request_id IS NULL OR billed.request_id IS NOT NULL
             ), settlement AS (
                SELECT *, COALESCE(input_tokens + output_tokens, legacy_tokens) AS tokens
                FROM remaining
             ), released AS (
                DELETE FROM orbigate_quota_reservations AS reservation USING settlement
                WHERE reservation.request_id = settlement.request_id AND settlement.tokens = 0
                    AND COALESCE(settlement.cache_hit_tokens, 0) = 0 AND settlement.cost_picos = 0
             ), retained AS (
                UPDATE orbigate_quota_reservations AS reservation SET tokens = settlement.tokens, cost_picos = settlement.cost_picos,
                    input_tokens = settlement.input_tokens, cache_hit_tokens = settlement.cache_hit_tokens, output_tokens = settlement.output_tokens
                FROM settlement WHERE reservation.request_id = settlement.request_id
                    AND (settlement.tokens > 0 OR settlement.cache_hit_tokens > 0 OR settlement.cost_picos > 0)
             )
             INSERT INTO orbigate_tenant_usage AS ledger (
                day, tenant, client, model, currency, requests, input_reported, cache_hit_reported,
                output_reported, interrupted, priced, input_tokens, cache_hit_tokens, output_tokens, cost_picos
             )
             SELECT day, record->>'tenant', record->>'client', record->>'model', COALESCE(record->'price'->>'currency', ''),
                1, (input IS NOT NULL)::int, (cached IS NOT NULL)::int, (output IS NOT NULL)::int,
                COALESCE((record->>'stream')::boolean AND record->>'outcome' IN
                    ('client_cancelled', 'stream_truncated', 'stream_timeout', 'stream_duration_exceeded', 'stream_first_output_timeout',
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

    async fn check_quota(
        &self,
        tenant: &str,
        client: &str,
        model: &str,
        rules: &[QuotaRule],
        revision: Option<i64>,
    ) -> Result<Option<u64>, ()> {
        let retry = sqlx::query_scalar::<_, Option<i64>>(
            "SELECT CASE WHEN $3::bigint IS NOT NULL AND $3 IS DISTINCT FROM
                (SELECT max(revision) FROM orbigate_config_revisions) THEN -1
             ELSE (SELECT max(retry_after) FROM orbigate_quota_status($1, $2, statement_timestamp() AT TIME ZONE 'UTC')) END",
        )
        .bind(tenant)
        .bind(json!(scoped_rules(rules, client, model, true)))
        .bind(revision)
        .fetch_one(&self.0)
        .await
        .map_err(|error| tracing::warn!(%error, tenant, client, model, "Unable to check tenant quota"))?;
        retry
            .map(|seconds| u64::try_from(seconds).map_err(|_| ()))
            .transpose()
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
        let grants = revision.config.tenant_quota_grants(tenant);
        let mut scopes = quota_scope_page(rules, &grants, offset, limit + 1);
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
                "limits": {"requests": scope.rule.requests, "tokens": scope.rule.tokens, "token_category": scope.rule.token_category,
                    "cost_micros": scope.rule.cost_micros, "currency": scope.rule.currency},
                "status": status,
            })
        }).collect();
        Ok(QuotaOverview::Page(json!({
            "tenant": tenant, "revision": version, "buckets": buckets, "next_offset": next_offset,
        })))
    }
}

fn quota_scope_page<'a>(
    rules: &'a [QuotaRule],
    grants: &BTreeMap<&'a String, BTreeSet<&'a String>>,
    mut offset: usize,
    limit: usize,
) -> Vec<QuotaScope<'a>> {
    let mut scopes = Vec::with_capacity(limit);
    for (index, rule) in rules.iter().enumerate() {
        let (split_clients, split_models) = rule.split_dimensions();
        let mut combined = BTreeSet::new();
        let groups = if split_clients {
            quota_members(&rule.clients, grants)
                .map(|(client, models)| (std::slice::from_ref(client), models))
                .collect::<Vec<_>>()
        } else {
            if split_models {
                combined
                    .extend(quota_members(&rule.clients, grants).flat_map(|(_, models)| models));
            }
            vec![(rule.clients.as_slice(), &combined)]
        };
        for (clients, granted) in groups {
            let models = if split_models {
                quota_model_scopes(&rule.models, granted)
            } else if !split_clients
                || granted
                    .iter()
                    .any(|model| rule.models.is_empty() || rule.models.contains(model))
            {
                vec![rule.models.as_slice()]
            } else {
                continue;
            };
            if offset >= models.len() {
                offset -= models.len();
                continue;
            }
            scopes.extend(
                models
                    .into_iter()
                    .skip(offset)
                    .take(limit - scopes.len())
                    .map(|models| QuotaScope {
                        index,
                        rule,
                        clients,
                        models,
                    }),
            );
            if scopes.len() == limit {
                return scopes;
            }
            offset = 0;
        }
    }
    scopes
}

fn quota_members<'a, 'grants>(
    clients: &'grants [String],
    grants: &'grants BTreeMap<&'a String, BTreeSet<&'a String>>,
) -> impl Iterator<Item = (&'a String, &'grants BTreeSet<&'a String>)> {
    let mut seen = HashSet::new();
    clients
        .is_empty()
        .then(|| grants.iter())
        .into_iter()
        .flatten()
        .map(|(&client, models)| (client, models))
        .chain(
            clients
                .iter()
                .filter(move |client| seen.insert(*client))
                .filter_map(|client| {
                    grants
                        .get_key_value(client)
                        .map(|(&client, models)| (client, models))
                }),
        )
}

fn quota_model_scopes<'a>(
    models: &'a [String],
    granted: &BTreeSet<&'a String>,
) -> Vec<&'a [String]> {
    if models.is_empty() {
        return granted
            .iter()
            .map(|&model| std::slice::from_ref(model))
            .collect();
    }
    let mut seen = HashSet::new();
    models
        .iter()
        .filter(|model| granted.contains(*model) && seen.insert(*model))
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
        "requests": rule.requests, "tokens": rule.tokens, "token_category": rule.token_category,
        "cost_micros": rule.cost_micros, "currency": rule.currency,
        "reserve": matches!(rule.mode, QuotaMode::Reserve),
    })
}

fn scoped_rules(rules: &[QuotaRule], client: &str, model: &str, enforced_only: bool) -> Vec<Value> {
    rules
        .iter()
        .enumerate()
        .filter(|(_, rule)| {
            if enforced_only {
                rule.enforces(client, model)
            } else {
                rule.applies(client, model)
            }
        })
        .map(|(index, rule)| {
            let (split_clients, split_models) = rule.split_dimensions();
            let clients = if split_clients {
                json!([client])
            } else {
                json!(rule.clients)
            };
            let models = if split_models {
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
        Box::pin(self.check_quota(tenant, client, model, rules, None))
    }

    fn retry_after_at_revision<'a>(
        &'a self,
        tenant: &'a str,
        client: &'a str,
        model: &'a str,
        rules: &'a [QuotaRule],
        revision: i64,
    ) -> BoxFuture<'a, Result<Option<u64>, ()>> {
        Box::pin(self.check_quota(tenant, client, model, rules, Some(revision)))
    }

    fn needs_newer_policy<'a>(
        &'a self,
        client: &'a str,
        model: &'a str,
        revision: i64,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let rules = sqlx::query_scalar::<_, Option<Value>>(
                "SELECT latest.config->'access'->'tenants'->(member.record->>'tenant')->'quotas'
                 FROM (SELECT revision, config FROM orbigate_config_revisions ORDER BY revision DESC LIMIT 1) AS latest
                 CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN latest.revision > $1
                     THEN latest.config->'access'->'clients' END) AS member(record)
                 WHERE member.record->>'name' = $2",
            )
            .bind(revision)
            .bind(client)
            .fetch_optional(&self.0)
            .await;
            match rules {
                Ok(Some(Some(rules))) => serde_json::from_value::<Vec<QuotaRule>>(rules)
                    .map_or(true, |rules| {
                        rules.iter().any(|rule| rule.enforces(client, model))
                    }),
                Ok(_) => false,
                Err(error) => {
                    tracing::debug!(%error, "Could not check newly published quota policy");
                    false
                }
            }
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
                "SELECT orbigate_reserve_quota_before_dispatch($1, $2, $3, $4, $5, $6, $7,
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

    fn confirm_dispatch<'a>(&'a self, id: Uuid, tenant: &'a str) -> BoxFuture<'a, Result<(), ()>> {
        Box::pin(async move {
            let warn = |error| tracing::warn!(%error, tenant, "Unable to confirm quota dispatch");
            let mut transaction = self.0.begin_with(QUOTA_TRANSACTION).await.map_err(warn)?;
            let confirmed: bool =
                sqlx::query_scalar("SELECT orbigate_confirm_quota_dispatch($1, $2)")
                    .bind(id.to_string())
                    .bind(tenant)
                    .fetch_one(&mut *transaction)
                    .await
                    .map_err(warn)?;
            transaction.commit().await.map_err(warn)?;
            confirmed.then_some(()).ok_or(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use orbigate::ModelPrice;

    use super::*;
    use crate::{config::RoutingConfig, store::tests::with_test_schema};

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_quota_overview_pages_distinct_scopes_and_tracks_published_revision() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let config: RoutingConfig = serde_json::from_value(json!({
                "upstream":{"base_url":"http://127.0.0.1:9000", "models":["one","two"], "timeout_secs":10},
                "access": {"clients":[
                    {"name":"alpha", "tenant":"team", "models":["one","two"]},
                    {"name":"beta", "tenant":"team", "models":["one","two"]}
                ], "tenants": {"team": {"quotas": [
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
    async fn postgres_quota_axes_split_independently_of_filters() {
        with_test_schema(|url| async move {
            let a = Store::connect(url.as_str()).await.unwrap();
            let b = Store::connect(url.as_str()).await.unwrap();
            let config: RoutingConfig = serde_json::from_value(json!({
                "upstream":{"base_url":"http://127.0.0.1:9000", "models":["one","two","three"], "timeout_secs":10},
                "access": {
                    "clients": [
                        {"name":"beta", "tenant":"team", "models":["one","two"]},
                        {"name":"alpha", "tenant":"team", "models":["one","two","unadvertised"]},
                        {"name":"gamma", "tenant":"team", "models":["one","three"], "suspended":true},
                        {"name":"outsider", "tenant":"other", "models":["one"]}
                    ],
                    "tenants":{"team":{"quotas":[
                        {"name":"Per client", "period":"day", "mode":"reserve", "requests":1, "aggregation":"per_client",
                         "clients":["alpha","beta"], "models":["one","two"], "tokens":8,
                         "token_category":"input", "reserve_input_tokens":4},
                        {"name":"Per model", "period":"week", "mode":"reserve", "requests":1, "aggregation":"per_model",
                         "clients":["alpha","beta"], "cost_micros":8, "currency":"CNY", "reserve_input_tokens":4},
                        {"name":"Per pair", "period":"quarter", "requests":5, "aggregation":"per_client_model"},
                        {"name":"Model three clients", "period":"month", "requests":5, "aggregation":"per_client",
                         "models":["three"]}
                    ]}}
                }
            })).unwrap();
            a.replace(0, "test", &config).await.unwrap().unwrap();
            let rules = config.quotas_for_tenant("team").unwrap();
            let price = ModelPrice {
                currency: "CNY".into(), input_micros_per_million: 1_000_000,
                output_micros_per_million: 0, cached_input_micros_per_million: None,
            };
            let reserve = |client, model| QuotaReservation {
                id: Uuid::new_v4(), revision: 1, tenant: "team", client, model, rules,
                input: NonZeroU64::new(4), output: 0, price: Some(&price),
            };
            let first = reserve("alpha", "one");
            let first_id = first.id;
            assert_eq!(a.reserve(first).await, Ok(None));
            assert_eq!(b.reserve(reserve("alpha", "two")).await, Ok(Some(1)));
            assert_eq!(b.reserve(reserve("beta", "one")).await, Ok(Some(1)));
            assert_eq!(b.reserve(reserve("beta", "two")).await, Ok(None));

            let status = b.quota_status("team", "alpha", "two", rules, false).await.unwrap();
            assert_eq!(status[0].requests_reserved, 1);
            assert_eq!(status[0].tokens_reserved, 4);
            assert_eq!(status[1].requests_reserved, 1);
            assert_eq!(status[1].cost_micros_reserved.as_f64(), Some(4.0));
            assert_eq!(status[2].requests_reserved, 0);
            let other_client = b.quota_status("team", "gamma", "one", rules, false).await.unwrap();
            assert_eq!(other_client.len(), 1);
            assert_eq!(other_client[0].requests_reserved, 0);

            let QuotaOverview::Page(first) = a.quota_overview("team", Some(1), 0, 3).await.unwrap() else {
                panic!("quota overview first page missing");
            };
            assert_eq!(first["next_offset"], 3);
            assert_eq!(first["buckets"][0]["clients"], json!(["alpha"]));
            assert_eq!(first["buckets"][0]["models"], json!(["one", "two"]));
            assert_eq!(first["buckets"][2]["clients"], json!(["alpha", "beta"]));
            assert_eq!(first["buckets"][2]["models"], json!(["one"]));
            let QuotaOverview::Page(rest) = b.quota_overview("team", Some(1), 3, 20).await.unwrap() else {
                panic!("quota overview second page missing");
            };
            let rows = rest["buckets"].as_array().unwrap();
            assert_eq!(rows.len(), 8);
            assert_eq!(rows[0]["name"], "Per model");
            assert_eq!(rows[0]["models"], json!(["two"]));
            assert_eq!(rows[1]["name"], "Per pair");
            assert_eq!(rows[1]["clients"], json!(["alpha"]));
            assert_eq!(rows[1]["models"], json!(["one"]));
            assert_eq!(rows[1]["status"]["requests_reserved"], 1);
            assert_eq!(rows[6]["clients"], json!(["gamma"]));
            assert_eq!(rows[6]["models"], json!(["three"]));
            assert_eq!(rows[7]["name"], "Model three clients");
            assert_eq!(rows[7]["clients"], json!(["gamma"]));
            assert!(rest["next_offset"].is_null());

            a.confirm_dispatch(first_id, "team").await.unwrap();
            a.persist_log(&first_id.to_string(), &json!({
                "tenant":"team", "client":"alpha", "model":"one", "quota_reservation":true,
                "upstream_attempts":[{}], "usage_final":true, "usage":{"input":4,"output":0}, "price":price,
            })).await.unwrap();
            let mut updated = serde_json::to_value(&config).unwrap();
            updated["access"]["clients"][1]["models"] = json!(["two"]);
            a.replace(1, "test", &serde_json::from_value(updated).unwrap()).await.unwrap().unwrap();
            assert!(matches!(b.quota_overview("team", Some(1), 3, 20).await.unwrap(), QuotaOverview::RevisionChanged(2)));
            let QuotaOverview::Page(current) = b.quota_overview("team", Some(2), 0, 20).await.unwrap() else {
                panic!("quota overview missing after removing a grant");
            };
            let buckets = current["buckets"].as_array().unwrap();
            assert_eq!(buckets[2]["name"], "Per model");
            assert_eq!(buckets[2]["models"], json!(["one"]));
            assert_eq!(buckets[2]["status"]["requests_used"], 1);
            assert_eq!(buckets[2]["status"]["cost_micros_used"].as_f64(), Some(4.0));
            assert!(!buckets.iter().any(|bucket| bucket["name"] == "Per pair"
                && bucket["clients"] == json!(["alpha"]) && bucket["models"] == json!(["one"])));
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
                "INSERT INTO orbigate_quota_reservations
                    (request_id, tenant, client, model, currency, day, tokens, cost_picos) VALUES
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
    async fn postgres_new_quota_applies_to_current_membership_and_scope() {
        with_test_schema(|url| async move {
            let a = Store::connect(url.as_str()).await.unwrap();
            let b = Store::connect(url.as_str()).await.unwrap();
            let mut draft = json!({"access": {
                "clients":[
                    {"name":"alpha", "models":["one","two","three"]},
                    {"name":"beta", "tenant":"team", "models":["one","two","three"]},
                ],
                "tenants":{"team":{"quotas":[
                    {"period":"day", "mode":"observe", "requests":1}
                ]}}
            }});
            a.replace(0, "test", &serde_json::from_value(draft.clone()).unwrap()).await.unwrap().unwrap();
            assert!(!b.needs_newer_policy("alpha", "one", 1).await);
            draft["access"]["clients"][0]["tenant"] = json!("team");
            draft["access"]["tenants"]["team"]["quotas"] = json!([
                {"period":"day", "mode":"enforce", "requests":1, "clients":["alpha"], "models":["one"]},
                {"period":"day", "mode":"observe", "requests":1, "models":["two"]},
                {"period":"day", "mode":"reserve", "requests":1, "models":["three"]}
            ]);
            a.replace(1, "test", &serde_json::from_value(draft).unwrap()).await.unwrap().unwrap();
            assert!(b.needs_newer_policy("alpha", "one", 1).await);
            assert!(b.needs_newer_policy("beta", "three", 1).await);
            assert!(!b.needs_newer_policy("beta", "one", 1).await);
            assert!(!b.needs_newer_policy("alpha", "two", 1).await);
            assert!(!b.needs_newer_policy("alpha", "one", 2).await);
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_enforced_quota_requires_the_published_revision() {
        with_test_schema(|url| async move {
            let a = Store::connect(url.as_str()).await.unwrap();
            let b = Store::connect(url.as_str()).await.unwrap();
            let config = RoutingConfig::default();
            let rule = |requests| {
                serde_json::from_value(json!({
                    "period":"day", "mode":"enforce", "requests":requests,
                }))
                .unwrap()
            };
            let relaxed = [rule(2)];
            let tight = [rule(1)];
            a.replace(0, "test", &config).await.unwrap().unwrap();
            a.persist_log(
                "quota-revision-seed",
                &json!({
                    "tenant":"team", "client":"client", "model":"model", "upstream_attempts":[{}],
                }),
            )
            .await
            .unwrap();

            assert_eq!(
                b.retry_after_at_revision("team", "client", "model", &relaxed, 1)
                    .await,
                Ok(None)
            );
            a.replace(1, "test", &config).await.unwrap().unwrap();
            assert_eq!(
                b.retry_after_at_revision("team", "client", "model", &relaxed, 1)
                    .await,
                Err(())
            );
            let retry = b
                .retry_after_at_revision("team", "client", "model", &tight, 2)
                .await
                .unwrap();
            assert!(matches!(retry, Some(1..=86400)), "{retry:?}");
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_quota_expires_only_before_dispatch() {
        with_test_schema(|url| async move {
            let a = Store::connect(url.as_str()).await.unwrap();
            let b = Store::connect(url.as_str()).await.unwrap();
            a.replace(0, "test", &RoutingConfig::default()).await.unwrap().unwrap();
            let rules: Vec<QuotaRule> = serde_json::from_value(json!([
                {"period":"quarter", "mode":"reserve", "requests":2, "tokens":16,
                 "token_category":"input", "cost_micros":16, "currency":"CNY", "reserve_input_tokens":8},
            ])).unwrap();
            let price = ModelPrice {
                currency: "CNY".into(), input_micros_per_million: 1_000_000,
                output_micros_per_million: 0, cached_input_micros_per_million: None,
            };
            let request = |id| QuotaReservation {
                id, revision: 1, tenant: "team", client: "client", model: "model", rules: &rules,
                input: NonZeroU64::new(8), output: 0, price: Some(&price),
            };
            let waiting = Uuid::new_v4();
            let sent = Uuid::new_v4();
            let next = Uuid::new_v4();
            assert_eq!(a.reserve(request(waiting)).await, Ok(None));
            assert_eq!(a.reserve(request(sent)).await, Ok(None));
            assert_eq!(a.confirm_dispatch(sent, "different").await, Err(()));
            assert_eq!(a.confirm_dispatch(sent, "team").await, Ok(()));
            assert_eq!(b.reserve(request(next)).await, Ok(Some(1)));

            let expired = sqlx::query("UPDATE orbigate_quota_reservations SET dispatch_by = now() - interval '1 second' WHERE dispatch_by IS NOT NULL")
                .execute(&a.0).await.unwrap();
            assert_eq!(expired.rows_affected(), 1);
            assert_eq!(a.confirm_dispatch(waiting, "team").await, Err(()));
            let status = b.quota_status("team", "client", "model", &rules, false).await.unwrap();
            assert_eq!(status[0].requests_reserved, 1);
            assert_eq!(status[0].tokens_reserved, 8);
            assert_eq!(status[0].cost_micros_reserved.as_f64(), Some(8.0));
            assert_eq!(b.reserve(request(next)).await, Ok(None));
            assert_eq!(b.confirm_dispatch(next, "team").await, Ok(()));

            let mark: Option<String> = sqlx::query_scalar("SELECT dispatch_by::text FROM orbigate_quota_reservations WHERE request_id = $1")
                .bind(sent.to_string()).fetch_one(&b.0).await.unwrap();
            assert_eq!(mark, None);
        }).await;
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
            assert_eq!(a.confirm_dispatch(id, "team").await, Ok(()));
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
            assert_eq!(b.confirm_dispatch(partial, "team").await, Ok(()));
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
    async fn postgres_token_categories_reserve_and_settle_independently() {
        with_test_schema(|url| async move {
            let a = Store::connect(url.as_str()).await.unwrap();
            let b = Store::connect(url.as_str()).await.unwrap();
            a.replace(0, "test", &RoutingConfig::default()).await.unwrap().unwrap();
            let rules: Vec<QuotaRule> = serde_json::from_value(json!([
                {"period":"day", "mode":"reserve", "tokens":16, "token_category":"input", "reserve_input_tokens":8},
                {"period":"day", "mode":"reserve", "tokens":8, "token_category":"cached_input", "reserve_input_tokens":8},
                {"period":"day", "mode":"reserve", "tokens":10, "token_category":"output"},
                {"period":"day", "mode":"observe", "tokens":100},
            ])).unwrap();
            let request = |id, input, output| QuotaReservation {
                id, input: NonZeroU64::new(input), output, revision: 1, model: "model",
                tenant: "team", client: "client", rules: &rules, price: None,
            };
            let balances = || async {
                b.quota_status("team", "client", "model", &rules, false).await.unwrap()
                    .into_iter().map(|status| (
                        status.tokens_used.as_u64().unwrap(),
                        status.tokens_reserved.as_u64().unwrap(),
                    )).collect::<Vec<_>>()
            };
            let id = Uuid::new_v4();
            assert_eq!(a.reserve(request(id, 8, 5)).await, Ok(None));
            assert_eq!(balances().await, [(0, 8), (0, 8), (0, 5), (0, 13)]);
            assert_eq!(b.reserve(request(Uuid::new_v4(), 1, 1)).await, Ok(Some(1)));
            let mut record = json!({
                "request_id": id.to_string(), "tenant": "team", "client": "client", "model": "model",
                "quota_reservation": true, "usage_final": true, "upstream_attempts": [{}],
                "usage": {"input": 6, "output": 3},
            });
            b.persist_log(&id.to_string(), &record).await.unwrap();
            assert_eq!(balances().await, [(6, 0), (0, 6), (3, 0), (9, 0)]);

            let id = Uuid::new_v4();
            assert_eq!(b.reserve(request(id, 2, 1)).await, Ok(None));
            record["request_id"] = json!(id.to_string());
            record["usage"] = json!({"input": 2, "input_cache_hit": 1, "output": 1});
            a.persist_log(&id.to_string(), &record).await.unwrap();
            b.persist_log(&id.to_string(), &record).await.unwrap();
            assert_eq!(balances().await, [(8, 0), (1, 6), (4, 0), (12, 0)]);

            sqlx::query(
                "INSERT INTO orbigate_quota_reservations
                    (request_id, tenant, client, model, currency, day, tokens, cost_picos)
                 VALUES ($1, 'team', 'client', 'model', '', (now() AT TIME ZONE 'UTC')::date, 2, 0)"
            ).bind(Uuid::new_v4().to_string()).execute(&a.0).await.unwrap();
            assert_eq!(balances().await, [(8, 2), (1, 8), (4, 2), (12, 2)]);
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
