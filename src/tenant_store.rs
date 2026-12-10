use std::collections::{BTreeMap, BTreeSet, HashSet};

use futures_util::future::BoxFuture;
use orbigate::{QuotaDenial, QuotaMode, QuotaPeriod, QuotaReservation, QuotaRule, QuotaUsage};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::store::Store;

// Refresh the snapshot after acquiring the quota lock, regardless of the database default.
const QUOTA_TRANSACTION: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

fn write_csv_row<'a>(output: &mut String, cells: impl IntoIterator<Item = &'a str>) {
    for (index, cell) in cells.into_iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        output.push('"');
        // Prevent spreadsheet formula interpretation of exported names.
        let visible = cell.trim_start_matches(|ch: char| {
            ch.is_whitespace() || ch.is_control() || ch == '\u{feff}'
        });
        if cell.starts_with(['\t', '\r', '\n'])
            || visible.starts_with(['=', '+', '-', '@', '＝', '＋', '－', '＠'])
        {
            output.push('\'');
        }
        for ch in cell.chars() {
            if ch == '"' {
                output.push('"');
            }
            output.push(ch);
        }
        output.push('"');
    }
    output.push_str("\r\n");
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UsageQuery {
    pub(crate) tenant: Option<String>,
    pub(crate) client: Option<String>,
    pub(crate) model: Option<String>,
    #[serde(default)]
    pub(crate) period: QuotaPeriod,
    pub(crate) at_ms: Option<i64>,
    #[serde(default)]
    pub(crate) group_by: UsageGroup,
    #[serde(default)]
    pub(crate) sort_by: UsageSort,
    #[serde(default)]
    pub(crate) daily: bool,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum UsageGroup {
    #[default]
    Model,
    Client,
    ClientModel,
    Tenant,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum UsageSort {
    #[default]
    Name,
    Requests,
    Tokens,
    Cost,
}

impl UsageSort {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Name => "name",
            Self::Requests => "requests",
            Self::Tokens => "tokens",
            Self::Cost => "cost",
        }
    }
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
    WindowChanged,
    NotFound,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct QuotaReservationsQuery {
    pub(crate) tenant: String,
    pub(crate) revision: i64,
    pub(crate) bucket: usize,
    pub(crate) window_start: String,
    pub(crate) after: Option<String>,
    pub(crate) limit: Option<usize>,
}

struct QuotaScope<'a> {
    index: usize,
    rule: &'a QuotaRule,
    clients: &'a [String],
    models: &'a [String],
}

fn quota_denial(result: Option<Value>) -> Result<Option<QuotaDenial>, ()> {
    result
        .map(|value| {
            if value == Value::Bool(false) {
                return Err(());
            }
            serde_json::from_value(value)
                .map_err(|error| tracing::warn!(%error, "Invalid quota decision from PostgreSQL"))
        })
        .transpose()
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
        // A recorded attempt can fail before connecting. Keep its request count, but
        // release the unspent budget only when every attempt is known to have failed there.
        let failed_before_delivery = record["quota_reservation"] == true
            && record["usage_final"] != true
            && record["upstream_attempts"]
                .as_array()
                .is_some_and(|attempts| {
                    !attempts.is_empty()
                        && attempts.iter().all(|attempt| {
                            attempt["outcome"] == "upstream_connect_error"
                                && attempt.get("status").is_some_and(Value::is_null)
                        })
                });
        sqlx::query(
            "WITH incoming AS (
                SELECT $1::text AS request_id, clock_timestamp() AS recorded_at, $2::jsonb AS record
             ), chargeable AS (
                SELECT * FROM incoming
                WHERE record->>'client' IS NOT NULL AND record->>'model' IS NOT NULL
                    AND COALESCE(record->>'endpoint', '') NOT IN ('responses_input_tokens', 'messages_count_tokens')
                    AND CASE WHEN jsonb_typeof(record->'upstream_attempts') = 'array'
                        THEN jsonb_array_length(record->'upstream_attempts') ELSE 0 END > 0
             ), usage AS (
                SELECT chargeable.request_id, COALESCE(reservation.day,
                    (COALESCE(to_timestamp((record->>'started_unix_ms')::double precision / 1000),
                              recorded_at) AT TIME ZONE 'UTC')::date) AS day, record,
                    CASE WHEN (record->>'usage_final')::boolean THEN (record->'usage'->>'input')::numeric END AS input,
                    CASE WHEN (record->>'usage_final')::boolean THEN (record->'usage'->>'input_cache_hit')::numeric END AS cached,
                    CASE WHEN (record->>'usage_final')::boolean AND record->>'endpoint' = 'messages'
                        THEN (record->'usage'->>'input_cache_write')::numeric END AS cache_write,
                    CASE WHEN (record->>'usage_final')::boolean AND record->>'endpoint' = 'messages'
                        THEN (record->'usage'->>'input_cache_write_1h')::numeric END AS cache_write_1h,
                    CASE WHEN (record->>'usage_final')::boolean THEN (record->'usage'->>'output')::numeric END AS output,
                    (record->'price'->>'input_micros_per_million')::numeric AS input_rate,
                    (record->'price'->>'cached_input_micros_per_million')::numeric AS cache_rate,
                    CASE WHEN record->>'endpoint' = 'messages'
                        THEN (record->'price'->>'cache_write_input_micros_per_million')::numeric END AS write_rate,
                    CASE WHEN record->>'endpoint' = 'messages'
                        THEN (record->'price'->>'cache_write_1h_input_micros_per_million')::numeric END AS write_1h_rate,
                    (record->'price'->>'output_micros_per_million')::numeric AS output_rate
                FROM chargeable
                LEFT JOIN orbigate_quota_reservations AS reservation ON reservation.request_id = chargeable.request_id
                WHERE NOT EXISTS (SELECT 1 FROM orbigate_usage_receipts AS receipt WHERE receipt.request_id = chargeable.request_id)
             ), rated AS (
                SELECT *, input * input_rate + output * output_rate +
                    CASE
                        WHEN cache_rate IS NULL OR cache_rate = input_rate THEN 0
                        WHEN cached <= input THEN cached * (cache_rate - input_rate)
                    END + CASE
                        WHEN write_rate IS NULL OR write_rate = input_rate THEN 0
                        WHEN cache_write <= input - COALESCE(cached, 0) THEN cache_write * (write_rate - input_rate)
                    END + CASE
                        WHEN write_1h_rate IS NULL OR write_1h_rate = COALESCE(write_rate, input_rate) THEN 0
                        WHEN cache_write = 0 AND COALESCE(cache_write_1h, 0) = 0 THEN 0
                        WHEN cache_write_1h <= cache_write AND cache_write <= input - COALESCE(cached, 0)
                            THEN cache_write_1h * (write_1h_rate - COALESCE(write_rate, input_rate))
                    END AS cost_picos
                FROM usage
             ), logged AS (
                INSERT INTO orbigate_request_logs (request_id, recorded_at, record)
                SELECT incoming.request_id, incoming.recorded_at, incoming.record || CASE
                    WHEN rated.request_id IS NULL THEN '{}'::jsonb
                    ELSE jsonb_build_object('billing', jsonb_build_object(
                        'day', rated.day, 'currency', incoming.record->'price'->>'currency',
                        'status', CASE WHEN rated.cost_picos IS NOT NULL THEN 'priced' ELSE 'unpriced' END,
                        'cost', trim_scale(rated.cost_picos * 0.000000000001::numeric)::text
                    )) END
                FROM incoming LEFT JOIN rated USING (request_id)
                ON CONFLICT (request_id) DO NOTHING RETURNING request_id
             ), receipts AS (
                INSERT INTO orbigate_usage_receipts (request_id)
                SELECT rated.request_id FROM rated JOIN logged USING (request_id)
                ON CONFLICT DO NOTHING RETURNING request_id
             ), billed AS (
                SELECT rated.* FROM rated JOIN receipts USING (request_id)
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
                WHERE reservation.request_id = settlement.request_id
                    AND ($3::boolean OR (settlement.tokens = 0
                        AND COALESCE(settlement.cache_hit_tokens, 0) = 0 AND settlement.cost_picos = 0))
             ), retained AS (
                UPDATE orbigate_quota_reservations AS reservation SET tokens = settlement.tokens, cost_picos = settlement.cost_picos,
                    input_tokens = settlement.input_tokens, cache_hit_tokens = settlement.cache_hit_tokens, output_tokens = settlement.output_tokens
                FROM settlement WHERE reservation.request_id = settlement.request_id AND NOT $3::boolean
                    AND (settlement.tokens > 0 OR settlement.cache_hit_tokens > 0 OR settlement.cost_picos > 0)
             )
             INSERT INTO orbigate_tenant_usage AS ledger (
                day, tenant, client, model, currency, requests, input_reported, cache_hit_reported,
                output_reported, interrupted, priced, input_tokens, cache_hit_tokens, output_tokens, cost_picos,
                cache_write_tokens, cache_write_eligible, cache_write_reported
             )
             SELECT day, COALESCE(record->>'tenant', ''), record->>'client', record->>'model', COALESCE(record->'price'->>'currency', ''),
                1, (input IS NOT NULL)::int, (cached IS NOT NULL)::int, (output IS NOT NULL)::int,
                COALESCE((record->>'stream')::boolean AND record->>'outcome' IN
                    ('client_cancelled', 'stream_truncated', 'stream_timeout', 'stream_duration_exceeded', 'stream_first_output_timeout',
                     'stream_output_idle_timeout', 'stream_response_limit_exceeded', 'upstream_stream_error', 'upstream_incomplete', 'traffic_state_unavailable'), false)::int,
                (cost_picos IS NOT NULL)::int, COALESCE(input, 0), COALESCE(cached, 0), COALESCE(output, 0), COALESCE(cost_picos, 0),
                COALESCE(cache_write, 0), COALESCE(record->>'endpoint' = 'messages', false)::int, (cache_write IS NOT NULL)::int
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
                cache_write_tokens = ledger.cache_write_tokens + excluded.cache_write_tokens,
                cache_write_eligible = ledger.cache_write_eligible + excluded.cache_write_eligible,
                cache_write_reported = ledger.cache_write_reported + excluded.cache_write_reported,
                output_tokens = ledger.output_tokens + excluded.output_tokens,
                cost_picos = ledger.cost_picos + excluded.cost_picos",
        )
        .bind(id)
        .bind(record)
        .bind(failed_before_delivery)
        .execute(executor)
        .await?;
        Ok(())
    }

    pub(crate) async fn tenant_usage(&self, query: UsageQuery) -> Result<Value, sqlx::Error> {
        self.usage_report(&query, false).await
    }

    pub(crate) async fn tenant_usage_csv(
        &self,
        mut query: UsageQuery,
    ) -> Result<String, sqlx::Error> {
        query.daily = false;
        let report = self.usage_report(&query, true).await?;
        let start = report["window_start"].as_str().expect("usage window start");
        let end = report["window_end"].as_str().expect("usage window end");
        const FIELDS: [&str; 15] = [
            "currency",
            "requests",
            "input_tokens",
            "input_cache_hit_tokens",
            "output_tokens",
            "priced_requests",
            "unpriced_requests",
            "cost",
            "missing_input_requests",
            "missing_cache_hit_requests",
            "missing_output_requests",
            "interrupted_stream_requests",
            "input_cache_write_tokens",
            "cache_write_eligible_requests",
            "missing_cache_write_requests",
        ];
        let mut csv = String::new();
        write_csv_row(
            &mut csv,
            [
                "tenant",
                "window_start_utc",
                "window_end_exclusive_utc",
                "client",
                "model",
            ]
            .into_iter()
            .chain(FIELDS),
        );
        for row in report["usage"]
            .as_array()
            .expect("usage report returns rows")
        {
            write_csv_row(
                &mut csv,
                [
                    row["tenant"]
                        .as_str()
                        .or(query.tenant.as_deref())
                        .unwrap_or_default(),
                    start,
                    end,
                    row["client"]
                        .as_str()
                        .or(query.client.as_deref())
                        .unwrap_or_default(),
                    row["model"]
                        .as_str()
                        .or(query.model.as_deref())
                        .unwrap_or_default(),
                ]
                .into_iter()
                .chain(FIELDS.map(|key| row[key].as_str().unwrap_or_default())),
            );
        }
        Ok(csv)
    }

    async fn usage_report(&self, query: &UsageQuery, export: bool) -> Result<Value, sqlx::Error> {
        sqlx::query_scalar(
            "WITH anchor AS (
                SELECT date_trunc($2, COALESCE(to_timestamp($3::float8 / 1000), now()) AT TIME ZONE 'UTC') AS start
             ), bounds AS (
                SELECT start::date AS first_day, (start + CASE $2 WHEN 'day' THEN interval '1 day'
                    WHEN 'week' THEN interval '1 week' WHEN 'month' THEN interval '1 month'
                    ELSE interval '3 months' END)::date AS finish
                FROM anchor
             ), scoped AS NOT MATERIALIZED (
                SELECT ledger.* FROM orbigate_tenant_usage AS ledger, bounds
                WHERE ($1::text IS NULL OR tenant = $1) AND day >= first_day AND day < finish
                    AND ($4::text IS NULL OR client = $4) AND ($5::text IS NULL OR model = $5)
             ), totals AS (
                SELECT CASE WHEN $11::boolean THEN NULLIF(tenant, '') END AS tenant,
                    CASE WHEN $6::boolean THEN client END AS client,
                    CASE WHEN $7::boolean THEN model END AS model,
                    NULLIF(currency, '') AS currency, sum(requests) AS requests,
                    sum(input_tokens) AS input_tokens, sum(cache_hit_tokens) AS input_cache_hit_tokens,
                    sum(output_tokens) AS output_tokens, sum(cost_picos) * 0.000001::numeric AS cost_micros,
                    sum(priced) AS priced_requests, sum(requests - priced) AS unpriced_requests,
                    sum(requests - input_reported) AS missing_input_requests,
                    sum(requests - cache_hit_reported) AS missing_cache_hit_requests,
                    CASE WHEN sum(cache_write_reported) > 0 THEN sum(cache_write_tokens) END AS input_cache_write_tokens,
                    sum(cache_write_eligible) AS cache_write_eligible_requests,
                    sum(cache_write_eligible - cache_write_reported) AS missing_cache_write_requests,
                    sum(requests - output_reported) AS missing_output_requests,
                    sum(interrupted) AS interrupted_stream_requests
                FROM scoped
                GROUP BY 1, 2, 3, 4
             ), costs AS (
                SELECT currency, sum(cost_micros) AS cost_micros FROM totals
                WHERE priced_requests > 0 GROUP BY currency
             ), daily_by_currency AS (
                SELECT day, currency, sum(requests) AS requests, sum(priced) AS priced,
                    sum(input_tokens) AS input_tokens, sum(cache_hit_tokens) AS input_cache_hit_tokens,
                    sum(output_tokens) AS output_tokens, sum(cost_picos) / 1000000 AS cost_micros,
                    sum(cache_write_tokens) AS cache_write_tokens, sum(cache_write_reported) AS cache_write_reported
                FROM scoped WHERE $9::boolean GROUP BY day, currency
             ), by_day AS (
                SELECT day, sum(requests) AS requests, sum(input_tokens) AS input_tokens,
                    sum(input_cache_hit_tokens) AS input_cache_hit_tokens, sum(output_tokens) AS output_tokens,
                    CASE WHEN sum(cache_write_reported) > 0 THEN sum(cache_write_tokens) END AS input_cache_write_tokens,
                    COALESCE(jsonb_agg(jsonb_build_object('currency', currency, 'cost_micros', cost_micros)
                        ORDER BY currency) FILTER (WHERE priced > 0), '[]'::jsonb) AS cost_by_currency
                FROM daily_by_currency GROUP BY day
             ), days AS (
                SELECT first_day + n AS day FROM bounds,
                    generate_series(0, LEAST(finish - 1, (now() AT TIME ZONE 'UTC')::date) - first_day) AS days(n)
                WHERE $9
             )
             SELECT jsonb_build_object('tenant', $1::text, 'period', $2::text,
                'window_start', first_day, 'window_end', finish,
                'cost_by_currency', COALESCE((SELECT jsonb_agg(costs ORDER BY currency) FROM costs), '[]'::jsonb),
                'usage', COALESCE((SELECT jsonb_agg(
                    CASE WHEN $10::boolean THEN (SELECT jsonb_object_agg(key, value)
                        FROM jsonb_each_text((to_jsonb(totals) - 'cost_micros') || jsonb_build_object(
                            'cost', CASE WHEN priced_requests > 0 THEN cost_micros * 0.000001::numeric END)))
                         ELSE to_jsonb(totals) - array_remove(ARRAY[
                            CASE WHEN NOT $11 THEN 'tenant' END,
                            CASE WHEN NOT $6 THEN 'client' END,
                            CASE WHEN NOT $7 THEN 'model' END
                         ], NULL) END
                    ORDER BY CASE WHEN $8::text = 'cost' THEN currency END,
                        CASE $8 WHEN 'requests' THEN requests
                            WHEN 'tokens' THEN input_tokens + output_tokens
                            WHEN 'cost' THEN CASE WHEN priced_requests > 0 THEN cost_micros END
                        END DESC NULLS LAST, tenant, client, model, currency
                ) FROM totals), '[]'::jsonb))
                || CASE WHEN $9 THEN jsonb_build_object('daily_usage', COALESCE((
                    SELECT jsonb_agg(jsonb_build_object(
                        'date', days.day, 'requests', COALESCE(by_day.requests, 0),
                        'input_tokens', COALESCE(by_day.input_tokens, 0),
                        'input_cache_hit_tokens', COALESCE(by_day.input_cache_hit_tokens, 0),
                        'input_cache_write_tokens', by_day.input_cache_write_tokens,
                        'output_tokens', COALESCE(by_day.output_tokens, 0),
                        'cost_by_currency', COALESCE(by_day.cost_by_currency, '[]'::jsonb)
                    ) ORDER BY days.day)
                    FROM days LEFT JOIN by_day USING (day)
                ), '[]'::jsonb)) ELSE '{}'::jsonb END
             FROM bounds",
        )
        .bind(query.tenant.as_deref())
        .bind(query.period.as_str())
        .bind(query.at_ms)
        .bind(query.client.as_deref())
        .bind(query.model.as_deref())
        .bind(matches!(query.group_by, UsageGroup::Client | UsageGroup::ClientModel))
        .bind(matches!(query.group_by, UsageGroup::Model | UsageGroup::ClientModel))
        .bind(query.sort_by.as_str())
        .bind(query.daily)
        .bind(export)
        .bind(matches!(query.group_by, UsageGroup::Tenant))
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
    ) -> Result<Option<QuotaDenial>, ()> {
        let denial = sqlx::query_scalar::<_, Option<Value>>(
            "SELECT CASE WHEN $3::bigint IS NOT NULL AND $3 IS DISTINCT FROM
                (SELECT max(revision) FROM orbigate_config_revisions) THEN 'false'::jsonb
             ELSE orbigate_quota_denial($1, $2, statement_timestamp() AT TIME ZONE 'UTC') END",
        )
        .bind(tenant)
        .bind(json!(scoped_rules(rules, client, model, true)))
        .bind(revision)
        .fetch_one(&self.0)
        .await
        .map_err(
            |error| tracing::warn!(%error, tenant, client, model, "Unable to check tenant quota"),
        )?;
        quota_denial(denial)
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
            return Ok(QuotaOverview::NotFound);
        };
        let version = revision.metadata.revision;
        if expected_revision.is_some_and(|expected| expected != version) {
            return Ok(QuotaOverview::RevisionChanged(version));
        }
        let Some(rules) = revision.config.quotas_for_tenant(tenant) else {
            return Ok(QuotaOverview::NotFound);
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

    pub(crate) async fn quota_reservations(
        &self,
        query: QuotaReservationsQuery,
        limit: usize,
    ) -> Result<QuotaOverview, sqlx::Error> {
        let mut transaction = self
            .0
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await?;
        let Some(revision) = Self::read_latest_after(0, &mut *transaction).await? else {
            return Ok(QuotaOverview::NotFound);
        };
        let version = revision.metadata.revision;
        if query.revision != version {
            return Ok(QuotaOverview::RevisionChanged(version));
        }
        let Some(rules) = revision.config.quotas_for_tenant(&query.tenant) else {
            return Ok(QuotaOverview::NotFound);
        };
        let grants = revision.config.tenant_quota_grants(&query.tenant);
        let Some(scope) = quota_scope_page(rules, &grants, query.bucket, 1).pop() else {
            return Ok(QuotaOverview::NotFound);
        };
        let mut result: Value = sqlx::query_scalar(
            "WITH anchor AS (
                SELECT rule.*, date_trunc(period, statement_timestamp() AT TIME ZONE 'UTC')::date AS first_day
                FROM jsonb_to_record($2) AS rule(period text, clients text[], models text[], requests numeric,
                    tokens numeric, token_category text, cost_micros numeric, currency text)
             ), bounds AS (
                SELECT *, (first_day + CASE period WHEN 'day' THEN interval '1 day'
                    WHEN 'week' THEN interval '1 week' WHEN 'month' THEN interval '1 month'
                    ELSE interval '3 months' END)::date AS finish FROM anchor
             ), matching AS (
                SELECT reservation.request_id, reservation.client, reservation.model, reservation.day,
                    CASE WHEN bounds.requests IS NOT NULL AND receipt.request_id IS NULL THEN 1 ELSE 0 END AS requests_reserved,
                    CASE WHEN bounds.tokens IS NULL THEN 0 ELSE CASE bounds.token_category
                        WHEN 'input' THEN COALESCE(reservation.input_tokens, reservation.tokens)
                        WHEN 'cached_input' THEN COALESCE(reservation.cache_hit_tokens, reservation.tokens)
                        WHEN 'output' THEN COALESCE(reservation.output_tokens, reservation.tokens)
                        ELSE reservation.tokens END END AS tokens_reserved,
                    CASE WHEN bounds.cost_micros IS NOT NULL AND bounds.currency = reservation.currency
                        AND reservation.cost_picos > 0 THEN trim_scale(reservation.cost_picos * 0.000000000001::numeric)::text END AS cost_reserved,
                    NULLIF(reservation.currency, '') AS currency,
                    CASE WHEN receipt.request_id IS NOT NULL THEN 'usage_unverified'
                         WHEN reservation.dispatch_by IS NOT NULL THEN 'awaiting_dispatch'
                         ELSE 'awaiting_settlement' END AS state,
                    log.request_id IS NOT NULL AS log_available
                FROM orbigate_quota_reservations AS reservation CROSS JOIN bounds
                LEFT JOIN orbigate_usage_receipts AS receipt ON receipt.request_id = reservation.request_id
                LEFT JOIN orbigate_request_logs AS log ON log.request_id = reservation.request_id
                WHERE reservation.tenant = $1 AND reservation.day >= first_day AND reservation.day < finish
                    AND to_char(first_day, 'YYYY-MM-DD') = $3
                    AND (reservation.dispatch_by IS NULL OR reservation.dispatch_by > statement_timestamp())
                    AND (cardinality(bounds.clients) = 0 OR reservation.client = ANY(bounds.clients))
                    AND (cardinality(bounds.models) = 0 OR reservation.model = ANY(bounds.models))
                    AND ($4::text IS NULL OR reservation.request_id > $4)
             ), page AS (
                SELECT * FROM matching WHERE requests_reserved > 0 OR tokens_reserved > 0 OR cost_reserved IS NOT NULL
                ORDER BY request_id LIMIT $5
             )
             SELECT jsonb_build_object('window_start', first_day, 'window_end', finish,
                'reservations', COALESCE((SELECT jsonb_agg(page ORDER BY request_id) FROM page), '[]'::jsonb))
             FROM bounds",
        )
        .bind(&query.tenant)
        .bind(quota_rule_json(scope.index, scope.rule, scope.clients, scope.models))
        .bind(&query.window_start)
        .bind(query.after)
        .bind(limit as i64 + 1)
        .fetch_one(&mut *transaction)
        .await?;
        transaction.commit().await?;
        if result["window_start"] != query.window_start {
            return Ok(QuotaOverview::WindowChanged);
        }
        let rows = result["reservations"]
            .as_array_mut()
            .expect("quota reservation rows");
        if rows.len() > limit {
            rows.pop();
            result["next_after"] = rows[limit - 1]["request_id"].clone();
        }
        result["revision"] = json!(version);
        Ok(QuotaOverview::Page(result))
    }

    pub(crate) async fn release_quota_reservation(
        &self,
        tenant: &str,
        request_id: &str,
        actor: &str,
        reason: &str,
    ) -> Result<Option<Value>, sqlx::Error> {
        let mut transaction = self.0.begin_with(QUOTA_TRANSACTION).await?;
        sqlx::query("SELECT orbigate_lock_quota($1)")
            .bind(tenant)
            .execute(&mut *transaction)
            .await?;
        let result = sqlx::query_scalar(
            "WITH previous AS (
                SELECT details FROM orbigate_admin_audit
                WHERE action = 'quota.reservation.release' AND subject = $2 AND details->>'tenant' = $1
             ), released AS (
                DELETE FROM orbigate_quota_reservations AS reservation
                WHERE reservation.tenant = $1 AND reservation.request_id = $2 AND reservation.dispatch_by IS NULL
                    AND (reservation.tokens > 0 OR COALESCE(reservation.cache_hit_tokens, 0) > 0 OR reservation.cost_picos > 0)
                    AND EXISTS (SELECT 1 FROM orbigate_usage_receipts AS receipt WHERE receipt.request_id = $2)
                    AND NOT EXISTS (SELECT 1 FROM previous)
                RETURNING reservation.*
             ), audited AS (
                INSERT INTO orbigate_admin_audit (id, actor, action, subject, status, details)
                SELECT $3, $4, 'quota.reservation.release', request_id, 200, jsonb_build_object(
                    'request_id', request_id, 'tenant', tenant, 'client', client, 'model', model, 'day', day,
                    'reason', $5::text, 'tokens', tokens::text, 'input_tokens', input_tokens::text,
                    'cache_hit_tokens', cache_hit_tokens::text, 'output_tokens', output_tokens::text,
                    'currency', NULLIF(currency, ''), 'cost', trim_scale(cost_picos * 0.000000000001::numeric)::text)
                FROM released RETURNING details
             )
             SELECT details FROM audited UNION ALL SELECT details FROM previous",
        )
        .bind(tenant)
        .bind(request_id)
        .bind(Uuid::new_v4().to_string())
        .bind(actor)
        .bind(reason)
        .fetch_optional(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(result)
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
        Box::pin(async move {
            Ok(self
                .check_quota(tenant, client, model, rules, None)
                .await?
                .map(|denial| denial.retry_after_seconds))
        })
    }

    fn retry_after_at_revision<'a>(
        &'a self,
        tenant: &'a str,
        client: &'a str,
        model: &'a str,
        rules: &'a [QuotaRule],
        revision: i64,
    ) -> BoxFuture<'a, Result<Option<u64>, ()>> {
        Box::pin(async move {
            Ok(self
                .denial_at_revision(tenant, client, model, rules, revision)
                .await?
                .map(|denial| denial.retry_after_seconds))
        })
    }

    fn denial_at_revision<'a>(
        &'a self,
        tenant: &'a str,
        client: &'a str,
        model: &'a str,
        rules: &'a [QuotaRule],
        revision: i64,
    ) -> BoxFuture<'a, Result<Option<QuotaDenial>, ()>> {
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
            Ok(self
                .reserve_with_denial(request)
                .await?
                .map(|denial| denial.retry_after_seconds))
        })
    }

    fn reserve_with_denial<'a>(
        &'a self,
        request: QuotaReservation<'a>,
    ) -> BoxFuture<'a, Result<Option<QuotaDenial>, ()>> {
        Box::pin(async move {
            let (currency, input_rate, output_rate) = request.price.map_or(("", 0, 0), |price| {
                let worst_input = price
                    .input_micros_per_million
                    .max(price.cached_input_micros_per_million.unwrap_or(0))
                    .max(price.cache_write_input_micros_per_million.unwrap_or(0))
                    .max(price.cache_write_1h_input_micros_per_million.unwrap_or(0));
                (
                    price.currency.as_str(),
                    worst_input,
                    price.output_micros_per_million,
                )
            });
            let warn = |error| tracing::warn!(%error, tenant = request.tenant, "Unable to reserve tenant quota");
            let mut transaction = self.0.begin_with(QUOTA_TRANSACTION).await.map_err(warn)?;
            let denied = sqlx::query_scalar::<_, Option<Value>>(
                "SELECT orbigate_reserve_quota_decision($1, $2, $3, $4, $5, $6, $7,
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
            quota_denial(denied)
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

    #[test]
    fn csv_quotes_labels_and_escapes_spreadsheet_formulas() {
        let mut csv = String::new();
        write_csv_row(
            &mut csv,
            ["团队", "a,\"b\"\r\nc", "  =1+1", "\tvalue", "＠name", ""],
        );
        assert_eq!(
            csv,
            "\"团队\",\"a,\"\"b\"\"\r\nc\",\"'  =1+1\",\"'\tvalue\",\"'＠name\",\"\"\r\n"
        );
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_releases_only_settled_reservations_makes_retries_safe_and_keeps_usage() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let pending = Uuid::new_v4().to_string();
            let dispatched = Uuid::new_v4().to_string();
            let settled = Uuid::new_v4().to_string();
            for (id, dispatch_pending) in [(&pending, true), (&dispatched, false), (&settled, false)] {
                sqlx::query("INSERT INTO orbigate_quota_reservations
                       (request_id, tenant, client, model, currency, day, tokens, cost_picos, dispatch_by)
                    VALUES ($1, 'team', 'client', 'model', 'CNY', (now() AT TIME ZONE 'UTC')::date,
                        12, 20000, CASE WHEN $2 THEN statement_timestamp() + INTERVAL '30 seconds' END)")
                    .bind(id).bind(dispatch_pending).execute(&store.0).await.unwrap();
            }
            let record = json!({"request_id": settled, "tenant": "team", "client": "client", "model": "model",
                "quota_reservation": true, "usage_final": false, "usage": {}, "stream": true,
                "outcome": "stream_truncated", "upstream_attempts": [{"status": 200, "outcome":"stream_truncated"}]});
            store.persist_log(&settled, &record).await.unwrap();
            for (tenant, id) in [("team", &pending), ("team", &dispatched), ("another-team", &settled)] {
                assert!(store.release_quota_reservation(tenant, id, "owner", "Reviewed").await.unwrap().is_none());
            }
            assert!(store.audit().await.unwrap().is_empty());

            sqlx::query("CREATE FUNCTION reject_release_audit() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'test audit failure'; END; $$").execute(&store.0).await.unwrap();
            sqlx::query("CREATE TRIGGER reject_audit BEFORE INSERT ON orbigate_admin_audit
                FOR EACH ROW EXECUTE FUNCTION reject_release_audit()").execute(&store.0).await.unwrap();
            assert!(store.release_quota_reservation("team", &settled, "owner", "Reviewed").await.is_err());
            let retained: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM orbigate_quota_reservations WHERE request_id=$1)")
                .bind(&settled).fetch_one(&store.0).await.unwrap();
            assert!(retained);
            sqlx::query("DROP TRIGGER reject_audit ON orbigate_admin_audit").execute(&store.0).await.unwrap();

            let (released, retry) = tokio::join!(
                store.release_quota_reservation("team", &settled, "owner", "Reviewed upstream report"),
                store.release_quota_reservation("team", &settled, "owner", "Concurrent retry"),
            );
            let released = released.unwrap().unwrap();
            assert_eq!(retry.unwrap().unwrap(), released);
            assert_eq!(released["tokens"], "12");
            assert_eq!(released["cost"], "0.00000002");
            let audit = store.audit().await.unwrap();
            assert_eq!(audit.len(), 1);
            assert_eq!(audit[0]["action"], "quota.reservation.release");
            assert_eq!(audit[0]["subject"], settled);
            assert_eq!(audit[0]["details"], released);

            store.persist_log(&settled, &record).await.unwrap();
            let retained: i64 = sqlx::query_scalar("SELECT count(*) FROM orbigate_quota_reservations")
                .fetch_one(&store.0).await.unwrap();
            let requests: i64 = sqlx::query_scalar("SELECT sum(requests)::bigint FROM orbigate_tenant_usage WHERE tenant='team'")
                .fetch_one(&store.0).await.unwrap();
            assert_eq!(retained, 2);
            assert_eq!(requests, 1);
            assert_eq!(store.log(&settled).await.unwrap().unwrap()["outcome"], "stream_truncated");
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_reservations_match_the_selected_quota_bucket_and_page() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let config: RoutingConfig = serde_json::from_value(json!({
                "upstream":{"base_url":"http://127.0.0.1:9000", "models":["one","two"], "timeout_secs":10},
                "access": {
                "clients":[{"name":"alpha", "tenant":"team", "models":["one","two"]}],
                "tenants":{"team":{"quotas":[
                    {"period":"day", "aggregation":"per_model", "clients":["alpha"], "requests":10,
                     "tokens":30,"token_category":"cached_input","cost_micros":20,"currency":"CNY"},
                    {"period":"day","requests":10}
                ]}}
            }})).unwrap();
            store.replace(0, "test", &config).await.unwrap().unwrap();
            for (number, client, model, currency, cached, dispatch, day_offset) in [
                (1, "alpha", "one", "CNY", Some(4), Some(60), 0),
                (2, "alpha", "one", "CNY", Some(2), None, 0),
                (3, "alpha", "one", "USD", None, None, 0),
                (4, "alpha", "one", "CNY", Some(7), Some(-60), 0),
                (5, "alpha", "one", "CNY", Some(7), None, -1),
                (6, "beta", "one", "CNY", Some(7), None, 0),
                (7, "alpha", "two", "CNY", Some(7), None, 0),
            ] {
                sqlx::query("INSERT INTO orbigate_quota_reservations
                    (request_id, tenant, client, model, currency, day, tokens, cost_picos, cache_hit_tokens, dispatch_by)
                    VALUES ($1, 'team', $2, $3, $4, (now() AT TIME ZONE 'UTC')::date + $7::int, 11, 1234,
                        $5::int, now() + make_interval(secs => $6::int))")
                    .bind(Uuid::from_u128(number).to_string()).bind(client).bind(model).bind(currency)
                    .bind(cached).bind(dispatch).bind(day_offset).execute(&store.0).await.unwrap();
            }
            let settled = Uuid::from_u128(2).to_string();
            sqlx::query("INSERT INTO orbigate_usage_receipts (request_id) VALUES ($1)")
                .bind(&settled).execute(&store.0).await.unwrap();
            sqlx::query("INSERT INTO orbigate_request_logs (request_id, record) VALUES ($1, '{}')")
                .bind(&settled).execute(&store.0).await.unwrap();
            let QuotaOverview::Page(overview) = store.quota_overview("team", None, 0, 25).await.unwrap() else {
                panic!("quota overview must provide the active window");
            };
            let status = &overview["buckets"][0]["status"];
            assert_eq!(status["tokens_reserved"], 17);
            assert_eq!(status["requests_reserved"], 2);
            let query = |bucket, after| QuotaReservationsQuery {
                tenant:"team".into(), revision:1, bucket, window_start:status["window_start"].as_str().unwrap().into(), after, limit:None,
            };
            let QuotaOverview::Page(first) = store.quota_reservations(query(0, None), 2).await.unwrap() else {
                panic!("reservation page expected");
            };
            assert_eq!(first["next_after"], settled);
            assert_eq!(first["reservations"][0]["state"], "awaiting_dispatch");
            assert_eq!(first["reservations"][0]["tokens_reserved"], 4);
            assert_eq!(first["reservations"][0]["requests_reserved"], 1);
            assert_eq!(first["reservations"][0]["cost_reserved"], "0.000000001234");
            assert_eq!(first["reservations"][0]["log_available"], false);
            assert_eq!(first["reservations"][1]["state"], "usage_unverified");
            assert_eq!(first["reservations"][1]["requests_reserved"], 0);
            assert_eq!(first["reservations"][1]["log_available"], true);
            let QuotaOverview::Page(next) = store.quota_reservations(query(0, Some(settled.clone())), 2).await.unwrap() else {
                panic!("second reservation page expected");
            };
            assert_eq!(next["reservations"].as_array().unwrap().len(), 1);
            assert!(next.get("next_after").is_none());
            assert_eq!(next["reservations"][0]["state"], "awaiting_settlement");
            assert_eq!(next["reservations"][0]["tokens_reserved"], 11);
            assert!(next["reservations"][0]["cost_reserved"].is_null());
            let QuotaOverview::Page(request_only) = store.quota_reservations(query(2, None), 25).await.unwrap() else {
                panic!("request-only reservation page expected");
            };
            assert_eq!(request_only["reservations"].as_array().unwrap().len(), 4);
            assert!(request_only["reservations"].as_array().unwrap().iter().all(|row| row["requests_reserved"] == 1 && row["tokens_reserved"] == 0));
            let mut closed = query(0, None);
            closed.window_start = "1970-01-01".into();
            assert!(matches!(store.quota_reservations(closed, 2).await.unwrap(), QuotaOverview::WindowChanged));
            store.replace(1, "test", &config).await.unwrap().unwrap();
            assert!(matches!(store.quota_reservations(query(0, None), 2).await.unwrap(), QuotaOverview::RevisionChanged(2)));
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_connection_failure_releases_tokens_and_cost_but_keeps_request_count() {
        use axum::{
            body::{to_bytes, Body},
            http::{Request, StatusCode},
            routing::post,
            Json, Router,
        };
        use orbigate::{observed_app, AccessControl, ClientAccess, TenantAccess, Upstream};
        use std::{sync::Arc, time::Duration};
        use tokio::net::TcpListener;
        use tower::ServiceExt;

        with_test_schema(|url| async move {
            let a = Store::connect(url.as_str()).await.unwrap();
            let b = Store::connect(url.as_str()).await.unwrap();
            a.replace(0, "test", &RoutingConfig::default()).await.unwrap().unwrap();
            let rules: Vec<QuotaRule> = serde_json::from_value(json!([
                {"period":"day", "mode":"reserve", "requests":5, "tokens":12, "reserve_input_tokens":8},
                {"period":"day", "mode":"reserve", "cost_micros":17, "currency":"CNY", "reserve_input_tokens":8},
            ])).unwrap();
            let price: ModelPrice = serde_json::from_value(json!({
                "currency":"CNY", "input_micros_per_million":1_000_000,
                "cached_input_micros_per_million":500_000, "output_micros_per_million":2_000_001,
            })).unwrap();
            let node = |store: &Store, address| {
                let client = ClientAccess::new("client".into(), "client-key", vec!["model".into()]).unwrap()
                    .with_tenant(Arc::new(TenantAccess {
                        name:"team".into(), rules: rules.clone(),
                        prices: Arc::new([("model".into(), price.clone())].into()),
                        usage: Arc::new(store.clone()),
                    }));
                let upstream = Upstream::new(format!("http://{address}/v1").parse().unwrap(), None,
                    "model".into(), Duration::from_secs(2), None).unwrap();
                let access = AccessControl::new(vec![client]).unwrap().with_revision(1);
                observed_app(upstream, access, store.observer(None, None).unwrap())
            };
            let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let refused = node(&a, socket.local_addr().unwrap());
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer = node(&b, listener.local_addr().unwrap());
            tokio::spawn(async move {
                let upstream = Router::new().route("/v1/chat/completions", post(|| async {
                    (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error":"upstream failure"})))
                }));
                axum::serve(listener, upstream).await.unwrap();
            });
            drop(socket);
            let request = || Request::post("/v1/chat/completions")
                .header("authorization", "Bearer client-key").header("content-type", "application/json")
                .body(Body::from(r#"{"model":"model","messages":[{}],"max_tokens":4}"#)).unwrap();
            let persisted = |response: axum::response::Response| {
                let store = b.clone();
                async move {
                    let id = response.headers()["x-request-id"].to_str().unwrap().to_owned();
                    to_bytes(response.into_body(), 4096).await.unwrap();
                    tokio::time::timeout(Duration::from_secs(3), async {
                        loop {
                            if let Some(log) = store.log(&id).await.unwrap() { return log; }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }).await.unwrap()
                }
            };
            let failed = refused.oneshot(request()).await.unwrap();
            assert_eq!(failed.status(), StatusCode::BAD_GATEWAY);
            let log = persisted(failed).await;
            assert_eq!(log["outcome"], "upstream_connect_error");
            assert_eq!(log["upstream_attempts"][0]["outcome"], "upstream_connect_error");
            assert!(log["upstream_attempts"][0]["status"].is_null());
            a.persist_log(log["request_id"].as_str().unwrap(), &log).await.unwrap();
            let status = b.quota_status("team", "client", "model", &rules, false).await.unwrap();
            assert_eq!(status[0].requests_used, 1);
            assert_eq!(status[0].requests_reserved, 0);
            assert_eq!(status[0].tokens_used, 0);
            assert_eq!(status[0].tokens_reserved, 0);
            assert_eq!(status[1].cost_micros_used.as_f64(), Some(0.0));
            assert_eq!(status[1].cost_micros_reserved.as_f64(), Some(0.0));

            let ambiguous = peer.clone().oneshot(request()).await.unwrap();
            assert_eq!(ambiguous.status(), StatusCode::SERVICE_UNAVAILABLE);
            let uncertain = persisted(ambiguous).await;
            assert_eq!(uncertain["upstream_attempts"][0]["status"], 503);
            let status = a.quota_status("team", "client", "model", &rules, false).await.unwrap();
            assert_eq!(status[0].requests_used, 2);
            assert_eq!(status[0].tokens_reserved, 12);
            assert_eq!(status[1].cost_micros_reserved.as_f64(), Some(16.000004));
            let denied = peer.oneshot(request()).await.unwrap();
            assert_eq!(denied.status(), StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(denied.headers()["retry-after"], "1");
            let log = persisted(denied).await;
            assert_eq!(log["upstream_attempts"], json!([]));
            let rules = log["quota_denial"]["rules"].as_array().unwrap();
            assert_eq!(rules.len(), 2);
            assert_eq!(rules[0]["balance"]["requests"], json!({"used":"2", "reserved":"0", "requested":"1"}));
            assert_eq!(rules[0]["balance"]["tokens"], json!({"used":"0", "reserved":"12", "requested":"12"}));
            assert_eq!(rules[1]["balance"]["cost"], json!({"used":"0", "reserved":"0.000016000004", "requested":"0.000016000004"}));
            assert!(rules[0]["balance"]["window_start"].is_string());
            assert!(rules[0]["balance"]["window_end"].is_string());
        }).await;
    }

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
            assert!(matches!(store.quota_overview("unknown", None, 0, 2).await.unwrap(), QuotaOverview::NotFound));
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
                cache_write_input_micros_per_million: None, cache_write_1h_input_micros_per_million: None,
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
            let mixed: Vec<QuotaRule> = serde_json::from_value(json!([
                {"period": "day", "mode": "observe", "requests": 1},
                {"period": "day", "mode": "enforce", "requests": 1},
                {"period": "day", "mode": "enforce", "requests": 1, "models": ["other"]},
                {"period": "week", "mode": "enforce", "requests": 1},
            ]))
            .unwrap();
            let denial = b
                .denial_at_revision("team", "client", "model", &mixed, 2)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                denial
                    .rules
                    .iter()
                    .map(|entry| entry.rule)
                    .collect::<Vec<_>>(),
                [1, 3]
            );
            assert_eq!(
                denial.retry_after_seconds,
                denial.rules[1].retry_after_seconds
            );
            assert!(denial.retry_after_seconds >= denial.rules[0].retry_after_seconds);
            for rule in denial.rules {
                let balance = rule.balance.unwrap();
                assert_eq!(
                    balance["requests"],
                    json!({"used":"1", "reserved":"0", "requested":"1"})
                );
                assert_eq!(
                    balance["blocking_dimensions"],
                    json!({"requests":"settled_usage"})
                );
                assert!(balance.get("tokens").is_none());
                assert!(balance.get("cost").is_none());
            }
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
                cache_write_input_micros_per_million: None, cache_write_1h_input_micros_per_million: None,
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
            let denial = b.reserve_with_denial(request(next)).await.unwrap().unwrap();
            assert_eq!(denial.retry_after_seconds, 1);
            assert_eq!(denial.rules.len(), 1);
            assert_eq!(denial.rules[0].rule, 0);
            assert_eq!(denial.rules[0].retry_after_seconds, 1);
            let legacy_retry: i64 = sqlx::query_scalar(
                "SELECT orbigate_reserve_quota_before_dispatch($1, 1, 'team', 'client', 'model',
                    $2, 'CNY', 8, 0, 1000000, 0)",
            )
            .bind(next.to_string())
            .bind(json!(scoped_rules(&rules, "client", "model", true)))
            .fetch_one(&b.0).await.unwrap();
            assert_eq!(legacy_retry, 1);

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
    async fn postgres_reports_all_tenants_and_unassigned_usage_by_currency() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            for (id, tenant, currency) in [
                ("without-tenant", None, "CNY"),
                ("tenant-in-cny", Some("analytics"), "CNY"),
                ("tenant-in-usd", Some("former-tenant"), "USD"),
            ] {
                let record = json!({
                    "tenant": tenant, "client": "service", "model": "model", "started_unix_ms": 86400000,
                    "endpoint": "chat_completions", "upstream_attempts": [{}], "usage_final": true,
                    "usage": {"input": 5, "input_cache_hit": 3, "output": 1},
                    "price": {"currency": currency, "input_micros_per_million": 1000000,
                        "cached_input_micros_per_million": 500000, "output_micros_per_million": 2000000},
                });
                store.persist_log(id, &record).await.unwrap();
                store.persist_log(id, &record).await.unwrap();
                assert_eq!(store.log(id).await.unwrap().unwrap()["billing"]["currency"], currency);
            }
            let query = |tenant, group_by| UsageQuery {
                tenant, client: None, model: None, period: QuotaPeriod::Day, at_ms: Some(86400000),
                group_by, sort_by: UsageSort::Name, daily: true,
            };
            let report = store.tenant_usage(query(None, UsageGroup::Tenant)).await.unwrap();
            let rows = report["usage"].as_array().unwrap();
            assert_eq!(rows.iter().map(|row| row["tenant"].as_str()).collect::<Vec<_>>(),
                [Some("analytics"), Some("former-tenant"), None]);
            assert!(rows.iter().all(|row| row["requests"] == 1 && row["input_cache_hit_tokens"] == 3));
            assert_eq!(report["daily_usage"][0]["requests"], 3);
            assert_eq!(report["daily_usage"][0]["input_tokens"], 15);
            assert_eq!(report["cost_by_currency"][0]["cost_micros"].as_f64(), Some(11.0));
            assert_eq!(report["cost_by_currency"][0]["currency"], "CNY");
            assert_eq!(report["cost_by_currency"][1]["cost_micros"].as_f64(), Some(5.5));
            assert_eq!(report["cost_by_currency"][1]["currency"], "USD");

            let csv = store.tenant_usage_csv(query(None, UsageGroup::Tenant)).await.unwrap();
            assert!(csv.contains("\"former-tenant\",\"1970-01-02\",\"1970-01-03\",\"\",\"\",\"USD\",\"1\""));
            assert!(csv.contains("\r\n\"\",\"1970-01-02\",\"1970-01-03\",\"\",\"\",\"CNY\",\"1\""));
            let scoped = store.tenant_usage(query(Some("analytics".into()), UsageGroup::Model)).await.unwrap();
            assert_eq!(scoped["usage"].as_array().unwrap().len(), 1);
            assert_eq!(scoped["usage"][0]["model"], "model");
            assert!(scoped["usage"][0].get("tenant").is_none());
            assert_eq!(scoped["daily_usage"][0]["requests"], 1);
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_reserves_and_settles_messages_cache_write_prices() {
        with_test_schema(|url| async move {
            let a = Store::connect(url.as_str()).await.unwrap();
            let b = Store::connect(url.as_str()).await.unwrap();
            a.replace(0, "test", &RoutingConfig::default()).await.unwrap().unwrap();
            let rules: Vec<QuotaRule> = serde_json::from_value(json!([
                {"period":"day", "mode":"reserve", "cost_micros":60, "currency":"CNY", "reserve_input_tokens":12},
            ])).unwrap();
            let price: ModelPrice = serde_json::from_value(json!({
                "currency":"CNY", "input_micros_per_million":1_000_000, "cached_input_micros_per_million":500_000,
                "cache_write_input_micros_per_million":1_250_000, "cache_write_1h_input_micros_per_million":2_000_000,
                "output_micros_per_million":2_000_000,
            })).unwrap();
            let reservation = |id| QuotaReservation {
                id, revision: 1, tenant: "team", client: "client", model: "model", rules: &rules,
                input: NonZeroU64::new(12), output: 4, price: Some(&price),
            };
            let first = Uuid::new_v4();
            let second = Uuid::new_v4();
            assert_eq!(a.reserve(reservation(first)).await, Ok(None));
            let denied = b.reserve_with_denial(reservation(second)).await.unwrap().unwrap();
            assert_eq!(denied.retry_after_seconds, 1);
            assert_eq!(denied.rules[0].balance.as_ref().unwrap()["cost"],
                json!({"used":"0", "reserved":"0.000032", "requested":"0.000032"}));
            assert_eq!(denied.rules[0].balance.as_ref().unwrap()["blocking_dimensions"],
                json!({"cost":"pending_reservations"}));

            let record = |id: Uuid, usage| json!({
                "request_id":id.to_string(), "endpoint":"messages", "tenant":"team", "client":"client", "model":"model",
                "upstream_attempts":[{}], "usage_final":true, "quota_reservation":true, "usage":usage, "price":price,
            });
            a.confirm_dispatch(first, "team").await.unwrap();
            a.persist_log(&first.to_string(), &record(first,
                json!({"input":11, "input_cache_hit":2, "input_cache_write":3, "input_cache_write_1h":1, "output":3})))
                .await.unwrap();
            let status = b.quota_status("team", "client", "model", &rules, false).await.unwrap();
            assert_eq!(status[0].cost_micros_used.as_f64(), Some(17.5));
            assert_eq!(status[0].cost_micros_reserved.as_f64(), Some(0.0));
            let first_log = b.log(&first.to_string()).await.unwrap().unwrap();
            assert_eq!(first_log["billing"]["cost"], "0.0000175");
            assert_eq!(first_log["billing"]["status"], "priced");

            assert_eq!(b.reserve(reservation(second)).await, Ok(None));
            b.confirm_dispatch(second, "team").await.unwrap();
            b.persist_log(&second.to_string(), &record(second,
                json!({"input":11, "input_cache_hit":2, "input_cache_write":3, "output":3})))
                .await.unwrap();
            let status = a.quota_status("team", "client", "model", &rules, false).await.unwrap();
            assert_eq!(status[0].cost_micros_used.as_f64(), Some(17.5));
            assert_eq!(status[0].cost_micros_reserved.as_f64(), Some(32.0));
            let second_log = a.log(&second.to_string()).await.unwrap().unwrap();
            assert_eq!(second_log["billing"]["status"], "unpriced");
            assert_eq!(second_log["billing"]["currency"], "CNY");
            assert!(second_log["billing"]["cost"].is_null());

            let zero = Uuid::new_v4();
            let mut zero_write = record(zero, json!({"input":8, "input_cache_hit":2, "input_cache_write":0, "output":3}));
            zero_write["quota_reservation"] = json!(false);
            a.persist_log(&zero.to_string(), &zero_write).await.unwrap();
            let usage = b.tenant_usage(UsageQuery {
                tenant: Some("team".into()), client: None, model: None, period: QuotaPeriod::Day, at_ms: None,
                group_by: Default::default(), sort_by: Default::default(), daily: false,
            }).await.unwrap();
            assert_eq!(usage["usage"][0]["priced_requests"], 2);
            assert_eq!(usage["usage"][0]["unpriced_requests"], 1);
            assert_eq!(usage["usage"][0]["cost_micros"].as_f64(), Some(30.5));

            let free = Uuid::new_v4();
            let mut free_request = record(free, json!({"input":0, "input_cache_hit":0, "input_cache_write":0, "output":0}));
            free_request["quota_reservation"] = json!(false);
            a.persist_log(&free.to_string(), &free_request).await.unwrap();
            let free_log = b.log(&free.to_string()).await.unwrap().unwrap();
            assert_eq!(free_log["billing"]["status"], "priced");
            assert_eq!(free_log["billing"]["cost"], "0");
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
