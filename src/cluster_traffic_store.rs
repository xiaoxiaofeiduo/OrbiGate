use std::{
    num::{NonZeroU32, NonZeroUsize},
    time::Duration,
};

use futures_util::future::BoxFuture;
use orbigate::{
    ClusterAdmission, ClusterTrafficStore, TrafficDenied, TrafficRejection,
    UpstreamClusterAdmission, CLUSTER_LEASE_SECONDS,
};
use serde_json::Value;
use sqlx::{postgres::PgArguments, query::QueryAs, Postgres};
use uuid::Uuid;

use crate::store::Store;

impl ClusterTrafficStore for Store {
    fn published_config_revision(&self) -> BoxFuture<'_, Result<i64, TrafficDenied>> {
        Box::pin(async move {
            tokio::time::timeout(
                Duration::from_secs(2),
                sqlx::query_scalar(
                    "SELECT revision FROM orbigate_config_revisions ORDER BY revision DESC LIMIT 1",
                )
                .fetch_one(&self.0),
            )
            .await
            .map_err(|_| TrafficDenied::Unavailable)?
            .map_err(|error| {
                tracing::debug!(%error, "Could not read the published routing revision");
                TrafficDenied::Unavailable
            })
        })
    }

    fn admit<'a>(
        &'a self,
        request: ClusterAdmission<'a>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(async move {
            self.admit_with_details(request)
                .await
                .map_err(|denial| denial.reason)
        })
    }

    fn admit_with_details<'a>(
        &'a self,
        request: ClusterAdmission<'a>,
    ) -> BoxFuture<'a, Result<(), TrafficRejection>> {
        Box::pin(async move {
            let model_limits = request.model_limits;
            let (tenant, tenant_limits) = request.tenant.unzip();
            let warn = |error| {
                tracing::warn!(%error, "Could not check shared traffic limits");
                TrafficDenied::Unavailable
            };
            // The model decision must see leases and rate charges committed while waiting for its lock.
            let mut transaction = self
                .0
                .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
                .await
                .map_err(warn)?;
            let denied = sqlx::query_as::<_, (String, Option<i64>, Option<i64>)>(
                "SELECT reason, counter_value, counter_limit FROM orbigate_admit_traffic_decision(
                    $1::text::uuid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            )
            .bind(request.id.to_string())
            .bind(request.client)
            .bind(request.model)
            .bind(request.revision)
            .bind(
                request
                    .client_limits
                    .requests_per_second
                    .map(|limit| i64::from(limit.get())),
            )
            .bind(
                request
                    .client_limits
                    .max_concurrent_requests
                    .map(|limit| limit.get() as i64),
            )
            .bind(
                model_limits
                    .and_then(|limits| limits.requests_per_second)
                    .map(|limit| i64::from(limit.get())),
            )
            .bind(
                model_limits
                    .and_then(|limits| limits.max_concurrent_requests)
                    .map(|limit| limit.get() as i64),
            )
            .bind(CLUSTER_LEASE_SECONDS)
            .bind(tenant)
            .bind(
                tenant_limits
                    .and_then(|limits| limits.requests_per_second)
                    .map(|limit| i64::from(limit.get())),
            )
            .bind(
                tenant_limits
                    .and_then(|limits| limits.max_concurrent_requests)
                    .map(|limit| limit.get() as i64),
            )
            .fetch_optional(&mut *transaction)
            .await
            .map_err(warn)?;
            transaction.commit().await.map_err(warn)?;
            let Some((reason, used, limit)) = denied else {
                return Ok(());
            };
            let reason = match reason.as_str() {
                "rate" => TrafficDenied::Rate,
                "concurrency" => TrafficDenied::Concurrency,
                "model_rate" => TrafficDenied::ModelRate,
                "model_concurrency" => TrafficDenied::ModelConcurrency,
                "tenant_rate" => TrafficDenied::TenantRate,
                "tenant_concurrency" => TrafficDenied::TenantConcurrency,
                "tenant_model_rate" => TrafficDenied::TenantModelRate,
                "tenant_model_concurrency" => TrafficDenied::TenantModelConcurrency,
                "global_model_rate" => TrafficDenied::GlobalModelRate,
                "global_model_concurrency" => TrafficDenied::GlobalModelConcurrency,
                _ => TrafficDenied::Unavailable,
            };
            Err(TrafficRejection {
                reason,
                occupancy: used
                    .zip(limit)
                    .map(|(used, limit)| (used as u64, limit as u64)),
            })
        })
    }

    fn renew<'a>(
        &'a self,
        id: Uuid,
        client: &'a str,
    ) -> BoxFuture<'a, Result<bool, TrafficDenied>> {
        Box::pin(async move {
            sqlx::query_scalar("SELECT orbigate_renew_traffic($1::text::uuid, $2, $3)")
                .bind(id.to_string())
                .bind(client)
                .bind(CLUSTER_LEASE_SECONDS)
                .fetch_one(&self.0)
                .await
                .map_err(|_| TrafficDenied::Unavailable)
        })
    }

    fn release(&self, id: Uuid) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Err(error) =
                sqlx::query("DELETE FROM orbigate_traffic_leases WHERE id = $1::text::uuid")
                    .bind(id.to_string())
                    .execute(&self.0)
                    .await
            {
                tracing::warn!(%error, "Could not release shared traffic lease; it will expire");
            }
        })
    }

    fn admit_upstream<'a>(
        &'a self,
        id: Uuid,
        upstream: &'a str,
        revision: i64,
        max_concurrent: Option<NonZeroUsize>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        self.admit_upstream_with_rate(id, upstream, revision, max_concurrent, None)
    }

    fn admit_upstream_with_rate<'a>(
        &'a self,
        id: Uuid,
        upstream: &'a str,
        revision: i64,
        max_concurrent: Option<NonZeroUsize>,
        requests_per_second: Option<NonZeroU32>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(self.admit_upstream_checked(
            id,
            upstream,
            revision,
            max_concurrent,
            requests_per_second,
            false,
            None,
        ))
    }

    fn admit_upstream_with_cooldown<'a>(
        &'a self,
        id: Uuid,
        upstream: &'a str,
        revision: i64,
        max_concurrent: Option<NonZeroUsize>,
        requests_per_second: Option<NonZeroU32>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(self.admit_upstream_checked(
            id,
            upstream,
            revision,
            max_concurrent,
            requests_per_second,
            true,
            None,
        ))
    }

    fn admit_upstream_with_model_cooldown<'a>(
        &'a self,
        id: Uuid,
        upstream: &'a str,
        provider_model: &'a str,
        revision: i64,
        max_concurrent: Option<NonZeroUsize>,
        requests_per_second: Option<NonZeroU32>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(self.admit_upstream_checked(
            id,
            upstream,
            revision,
            max_concurrent,
            requests_per_second,
            true,
            Some(provider_model),
        ))
    }

    fn admit_upstream_scoped<'a>(
        &'a self,
        request: UpstreamClusterAdmission<'a>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        let query = sqlx::query_as(
            "SELECT denied, remaining_seconds FROM orbigate_admit_upstream_scoped(
                $1::text::uuid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(request.id.to_string())
        .bind(request.upstream)
        .bind(request.revision)
        .bind(
            request
                .instance_limits
                .max_concurrent_requests
                .map(|limit| limit.get() as i64),
        )
        .bind(
            request
                .instance_limits
                .requests_per_second
                .map(|limit| i64::from(limit.get())),
        )
        .bind(CLUSTER_LEASE_SECONDS)
        .bind(request.provider_model)
        .bind(
            request
                .model_limits
                .max_concurrent_requests
                .map(|limit| limit.get() as i64),
        )
        .bind(
            request
                .model_limits
                .requests_per_second
                .map(|limit| i64::from(limit.get())),
        )
        .bind(request.retry_after)
        .bind(request.retry_after_by_model);
        Box::pin(self.apply_upstream_admission(request.upstream, query))
    }

    fn defer_upstream<'a>(
        &'a self,
        upstream: &'a str,
        delay: Duration,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(self.defer_upstream_scoped(upstream, None, delay))
    }

    fn defer_upstream_model<'a>(
        &'a self,
        upstream: &'a str,
        provider_model: &'a str,
        delay: Duration,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(self.defer_upstream_scoped(upstream, Some(provider_model), delay))
    }

    fn renew_upstream<'a>(
        &'a self,
        id: Uuid,
        upstream: &'a str,
    ) -> BoxFuture<'a, Result<bool, TrafficDenied>> {
        Box::pin(async move {
            sqlx::query_scalar("SELECT orbigate_renew_upstream($1::text::uuid, $2, $3)")
                .bind(id.to_string())
                .bind(upstream)
                .bind(CLUSTER_LEASE_SECONDS)
                .fetch_one(&self.0)
                .await
                .map_err(|_| TrafficDenied::Unavailable)
        })
    }

    fn release_upstream(&self, id: Uuid) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Err(error) =
                sqlx::query("DELETE FROM orbigate_upstream_leases WHERE id = $1::text::uuid")
                    .bind(id.to_string())
                    .execute(&self.0)
                    .await
            {
                tracing::warn!(%error, "Could not release shared upstream lease; it will expire");
            }
        })
    }
}

impl Store {
    async fn defer_upstream_scoped(
        &self,
        upstream: &str,
        provider_model: Option<&str>,
        delay: Duration,
    ) -> Result<(), TrafficDenied> {
        let delay_ms = i64::try_from(delay.as_millis()).map_err(|_| TrafficDenied::Unavailable)?;
        let warn = |error| {
            tracing::warn!(%error, upstream, provider_model, "Could not record the shared upstream cooldown");
            TrafficDenied::Unavailable
        };
        let mut transaction = self
            .0
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await
            .map_err(warn)?;
        let query = match provider_model {
            Some(model) => sqlx::query("SELECT orbigate_defer_upstream_model($1, $2, $3)")
                .bind(upstream)
                .bind(model)
                .bind(delay_ms),
            None => sqlx::query("SELECT orbigate_defer_upstream($1, $2)")
                .bind(upstream)
                .bind(delay_ms),
        };
        query.execute(&mut *transaction).await.map_err(warn)?;
        transaction.commit().await.map_err(warn)
    }

    async fn admit_upstream_checked(
        &self,
        id: Uuid,
        upstream: &str,
        revision: i64,
        max_concurrent: Option<NonZeroUsize>,
        requests_per_second: Option<NonZeroU32>,
        respect_retry_after: bool,
        provider_model: Option<&str>,
    ) -> Result<(), TrafficDenied> {
        let statement = if provider_model.is_some() {
            "SELECT denied, remaining_seconds FROM orbigate_admit_upstream_after_model_cooldown($1::text::uuid, $2, $3, $4, $5, $6, $7)"
        } else if respect_retry_after {
            "SELECT denied, remaining_seconds FROM orbigate_admit_upstream_after_cooldown($1::text::uuid, $2, $3, $4, $5, $6)"
        } else {
            "SELECT orbigate_admit_upstream($1::text::uuid, $2, $3, $4, $5, $6), NULL::bigint"
        };
        let query = sqlx::query_as::<_, (Option<String>, Option<i64>)>(statement)
            .bind(id.to_string())
            .bind(upstream)
            .bind(revision)
            .bind(max_concurrent.map(|limit| limit.get() as i64))
            .bind(requests_per_second.map(|limit| i64::from(limit.get())))
            .bind(CLUSTER_LEASE_SECONDS);
        let query = match provider_model {
            Some(model) => query.bind(model),
            None => query,
        };
        self.apply_upstream_admission(upstream, query).await
    }

    async fn apply_upstream_admission(
        &self,
        upstream: &str,
        query: QueryAs<'_, Postgres, (Option<String>, Option<i64>), PgArguments>,
    ) -> Result<(), TrafficDenied> {
        let warn = |error| {
            tracing::warn!(%error, upstream, "Could not acquire shared upstream capacity");
            TrafficDenied::Unavailable
        };
        // Take a fresh snapshot after the per-upstream lock even when the database
        // default uses repeatable read.
        let mut transaction = self
            .0
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await
            .map_err(warn)?;
        let (denied, remaining) = query.fetch_one(&mut *transaction).await.map_err(warn)?;
        transaction.commit().await.map_err(warn)?;
        match (denied.as_deref(), remaining) {
            (None, _) => Ok(()),
            (Some("concurrency"), _) => Err(TrafficDenied::Concurrency),
            (Some("rate"), _) => Err(TrafficDenied::Rate),
            (Some("model_concurrency"), _) => Err(TrafficDenied::ModelConcurrency),
            (Some("model_rate"), _) => Err(TrafficDenied::ModelRate),
            (Some("cooldown"), Some(seconds)) if seconds > 0 => {
                Err(TrafficDenied::UpstreamCooldown(seconds as u64))
            }
            _ => Err(TrafficDenied::Unavailable),
        }
    }

    pub(crate) async fn shared_upstream_counts(
        &self,
    ) -> Result<(Value, Value, Value, Value, Value), sqlx::Error> {
        sqlx::query_as(
            "SELECT COALESCE((
                SELECT jsonb_object_agg(upstream, active) FROM (
                    SELECT upstream, count(*) AS active FROM orbigate_upstream_leases
                    WHERE expires_at > statement_timestamp() GROUP BY upstream
                ) AS counts
            ), '{}'::jsonb), COALESCE((
                SELECT jsonb_object_agg(upstream, requests) FROM orbigate_upstream_rates
                WHERE window_second = floor(extract(epoch FROM statement_timestamp()))::bigint
            ), '{}'::jsonb), COALESCE((
                SELECT jsonb_object_agg(upstream, ceil(extract(epoch FROM retry_at - statement_timestamp()))::bigint)
                FROM orbigate_upstream_rates WHERE retry_at > statement_timestamp()
            ), '{}'::jsonb), COALESCE((
                SELECT jsonb_object_agg(upstream, models) FROM (
                    SELECT upstream, jsonb_object_agg(provider_model,
                        ceil(extract(epoch FROM retry_at - statement_timestamp()))::bigint) AS models
                    FROM orbigate_upstream_model_cooldowns WHERE retry_at > statement_timestamp()
                    GROUP BY upstream
                ) AS per_model
            ), '{}'::jsonb), COALESCE((
                SELECT jsonb_object_agg(upstream, models) FROM (
                    SELECT upstream, jsonb_object_agg(provider_model, jsonb_build_object(
                        'active_requests', COALESCE(active, 0), 'requests_in_window', COALESCE(requests, 0))) AS models
                    FROM (
                        SELECT upstream, provider_model, count(*) AS active FROM orbigate_upstream_leases
                        WHERE provider_model IS NOT NULL AND expires_at > statement_timestamp()
                        GROUP BY upstream, provider_model
                    ) AS leases FULL JOIN (
                        SELECT upstream, provider_model, requests FROM orbigate_upstream_model_rates
                        WHERE window_second = floor(extract(epoch FROM statement_timestamp()))::bigint
                    ) AS rates USING (upstream, provider_model)
                    GROUP BY upstream
                ) AS per_model
            ), '{}'::jsonb)",
        )
        .fetch_one(&self.0)
        .await
    }

    pub(crate) async fn client_traffic(
        &self,
        client: &str,
        model: &str,
        tenant: Option<&str>,
    ) -> Result<(i64, i64, Value), sqlx::Error> {
        sqlx::query_as(
            "WITH sampled AS (
                SELECT floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint AS at_ms
             )
             SELECT (SELECT max(revision) FROM orbigate_config_revisions), at_ms,
                jsonb_build_object(
                    'client', jsonb_build_object(
                        'active_requests', client_leases.total,
                        'requests_in_window', COALESCE(client_rate.requests, 0)),
                    'client_model', jsonb_build_object(
                        'active_requests', client_leases.same_model,
                        'requests_in_window', COALESCE(client_model_rate.requests, 0)),
                    'tenant', CASE WHEN $3::text IS NOT NULL THEN jsonb_build_object(
                        'active_requests', tenant_leases.total,
                        'requests_in_window', COALESCE(tenant_rate.requests, 0)) END,
                    'tenant_model', CASE WHEN $3::text IS NOT NULL THEN jsonb_build_object(
                        'active_requests', tenant_leases.same_model,
                        'requests_in_window', COALESCE(tenant_model_rate.requests, 0)) END
                )
             FROM sampled
             CROSS JOIN (
                SELECT count(*) AS total, count(*) FILTER (WHERE model = $2) AS same_model
                FROM orbigate_traffic_leases WHERE client = $1 AND expires_at > statement_timestamp()
             ) AS client_leases
             CROSS JOIN (
                SELECT count(*) AS total, count(*) FILTER (WHERE model = $2) AS same_model
                FROM orbigate_traffic_leases WHERE tenant = $3 AND expires_at > statement_timestamp()
             ) AS tenant_leases
             LEFT JOIN orbigate_traffic_rates AS client_rate
                ON client_rate.client = $1 AND client_rate.model = '' AND client_rate.window_second = at_ms / 1000
             LEFT JOIN orbigate_traffic_rates AS client_model_rate
                ON client_model_rate.client = $1 AND client_model_rate.model = $2 AND client_model_rate.window_second = at_ms / 1000
             LEFT JOIN orbigate_tenant_traffic_rates AS tenant_rate
                ON tenant_rate.tenant = $3 AND tenant_rate.window_second = at_ms / 1000
             LEFT JOIN orbigate_tenant_model_traffic_rates AS tenant_model_rate
                ON tenant_model_rate.tenant = $3 AND tenant_model_rate.model = $2 AND tenant_model_rate.window_second = at_ms / 1000",
        )
        .bind(client)
        .bind(model)
        .bind(tenant)
        .fetch_one(&self.0)
        .await
    }

    pub(crate) async fn model_traffic(&self, model: &str) -> Result<Option<Value>, sqlx::Error> {
        sqlx::query_scalar(
            "WITH selected AS (
                SELECT revision, config->'model_traffic_limits'->($1::text) AS limits
                FROM orbigate_config_revisions ORDER BY revision DESC LIMIT 1
             )
             SELECT jsonb_build_object(
                'model', $1::text, 'revision', revision, 'limits', limits,
                'sampled_at_ms', floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint,
                'active_requests', (SELECT count(*) FROM orbigate_traffic_leases
                    WHERE model = $1 AND expires_at > statement_timestamp()),
                'requests_in_window', COALESCE((SELECT sum(requests) FROM orbigate_traffic_rates
                    WHERE model = $1 AND window_second = floor(extract(epoch FROM statement_timestamp()))::bigint), 0)
             ) FROM selected WHERE limits IS NOT NULL",
        )
        .bind(model)
        .fetch_optional(&self.0)
        .await
    }

    pub(crate) async fn tenant_traffic(&self, tenant: &str) -> Result<Option<Value>, sqlx::Error> {
        sqlx::query_scalar(
            "WITH selected AS (
                SELECT revision, config->'access'->'tenants'->($1::text) AS settings
                FROM orbigate_config_revisions ORDER BY revision DESC LIMIT 1
             ), sampled AS (
                SELECT floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint AS at_ms
             ), active AS (
                SELECT client, model, count(*) AS active_requests
                FROM orbigate_traffic_leases
                WHERE tenant = $1 AND expires_at > statement_timestamp()
                GROUP BY client, model
             )
             SELECT jsonb_build_object(
                'tenant', $1::text, 'revision', selected.revision, 'sampled_at_ms', sampled.at_ms,
                'limits', COALESCE(settings->'traffic_limits', '{}'::jsonb),
                'suspended', COALESCE(settings->'suspended', 'false'::jsonb),
                'requests_in_window', COALESCE(rate.requests, 0),
                'active_requests', COALESCE(activity.total, 0),
                'active_by_client_model', COALESCE(activity.groups, '[]'::jsonb),
                'model_traffic', COALESCE(model_activity.groups, '[]'::jsonb)
             )
             FROM selected CROSS JOIN sampled
             LEFT JOIN orbigate_tenant_traffic_rates AS rate
                ON rate.tenant = $1 AND rate.window_second = sampled.at_ms / 1000
             CROSS JOIN (
                SELECT sum(active_requests)::bigint AS total,
                    jsonb_agg(active ORDER BY active_requests DESC, client, model) AS groups
                FROM active
             ) AS activity
             CROSS JOIN LATERAL (
                SELECT jsonb_agg(jsonb_build_object(
                    'model', policy.model, 'limits', policy.limits,
                    'requests_in_window', COALESCE(model_rate.requests, 0),
                    'active_requests', COALESCE(model_counts.total, 0)
                ) ORDER BY policy.model) AS groups
                FROM jsonb_each(COALESCE(settings->'model_traffic_limits', '{}'::jsonb)) AS policy(model, limits)
                LEFT JOIN orbigate_tenant_model_traffic_rates AS model_rate ON model_rate.tenant = $1
                    AND model_rate.model = policy.model AND model_rate.window_second = sampled.at_ms / 1000
                LEFT JOIN (SELECT model, sum(active_requests)::bigint AS total FROM active GROUP BY model) AS model_counts
                    ON model_counts.model = policy.model
             ) AS model_activity
             WHERE settings IS NOT NULL",
        )
        .bind(tenant)
        .fetch_optional(&self.0)
        .await
    }

    pub(crate) fn start_traffic_cleanup(&self) {
        let store = self.clone();
        tokio::spawn(async move {
            loop {
                let delay = match store.purge_traffic().await {
                    Ok(500..) => Duration::from_millis(100),
                    Ok(_) => Duration::from_secs(60),
                    Err(error) => {
                        tracing::warn!(%error, "Could not clean up shared traffic and quota state");
                        Duration::from_secs(60)
                    }
                };
                tokio::time::sleep(delay).await;
            }
        });
    }

    async fn purge_traffic(&self) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar(
            "WITH expired AS (
                SELECT id FROM orbigate_traffic_leases WHERE expires_at <= now()
                ORDER BY expires_at LIMIT 500 FOR UPDATE SKIP LOCKED
             ), removed_leases AS (
                DELETE FROM orbigate_traffic_leases AS lease USING expired WHERE lease.id = expired.id
                RETURNING lease.id
             ), expired_upstreams AS (
                SELECT id FROM orbigate_upstream_leases WHERE expires_at <= now()
                ORDER BY expires_at LIMIT 500 FOR UPDATE SKIP LOCKED
             ), removed_upstream_leases AS (
                DELETE FROM orbigate_upstream_leases AS lease USING expired_upstreams WHERE lease.id = expired_upstreams.id
                RETURNING lease.id
             ), stale_upstream_rates AS (
                SELECT upstream FROM orbigate_upstream_rates
                WHERE window_second < extract(epoch FROM now()) - 3600
                    AND (retry_at IS NULL OR retry_at <= now())
                LIMIT 500 FOR UPDATE SKIP LOCKED
             ), removed_upstream_rates AS (
                DELETE FROM orbigate_upstream_rates AS rate USING stale_upstream_rates AS stale
                WHERE rate.upstream = stale.upstream RETURNING rate.upstream
             ), expired_model_cooldowns AS (
                SELECT upstream, provider_model FROM orbigate_upstream_model_cooldowns
                WHERE retry_at <= now() ORDER BY retry_at LIMIT 500 FOR UPDATE SKIP LOCKED
             ), removed_model_cooldowns AS (
                DELETE FROM orbigate_upstream_model_cooldowns AS cooldown USING expired_model_cooldowns AS expired
                WHERE cooldown.upstream = expired.upstream AND cooldown.provider_model = expired.provider_model
                RETURNING cooldown.upstream
             ), stale_upstream_model_rates AS (
                SELECT upstream, provider_model FROM orbigate_upstream_model_rates
                WHERE window_second < extract(epoch FROM now()) - 3600
                LIMIT 500 FOR UPDATE SKIP LOCKED
             ), removed_upstream_model_rates AS (
                DELETE FROM orbigate_upstream_model_rates AS rate USING stale_upstream_model_rates AS stale
                WHERE rate.upstream = stale.upstream AND rate.provider_model = stale.provider_model RETURNING rate.upstream
             ), stale AS (
                SELECT client, model FROM orbigate_traffic_rates
                WHERE window_second < extract(epoch FROM now()) - 3600 LIMIT 500 FOR UPDATE SKIP LOCKED
             ), removed_rates AS (
                DELETE FROM orbigate_traffic_rates AS rate USING stale
                WHERE rate.client = stale.client AND rate.model = stale.model RETURNING rate.client
             ), stale_tenants AS (
                SELECT tenant FROM orbigate_tenant_traffic_rates
                WHERE window_second < extract(epoch FROM now()) - 3600 LIMIT 500 FOR UPDATE SKIP LOCKED
             ), removed_tenant_rates AS (
                DELETE FROM orbigate_tenant_traffic_rates AS rate USING stale_tenants
                WHERE rate.tenant = stale_tenants.tenant RETURNING rate.tenant
             ), stale_tenant_models AS (
                SELECT tenant, model FROM orbigate_tenant_model_traffic_rates
                WHERE window_second < extract(epoch FROM now()) - 3600 LIMIT 500 FOR UPDATE SKIP LOCKED
             ), removed_tenant_model_rates AS (
                DELETE FROM orbigate_tenant_model_traffic_rates AS rate USING stale_tenant_models
                WHERE rate.tenant = stale_tenant_models.tenant AND rate.model = stale_tenant_models.model RETURNING rate.tenant
             ), ended AS (
                SELECT request_id FROM orbigate_quota_reservations
                WHERE day < (now() AT TIME ZONE 'UTC')::date - 100 OR dispatch_by <= now()
                LIMIT 500 FOR UPDATE SKIP LOCKED
             ), removed_reservations AS (
                DELETE FROM orbigate_quota_reservations AS reservation USING ended
                WHERE reservation.request_id = ended.request_id RETURNING reservation.request_id
             )
             SELECT (SELECT count(*) FROM removed_leases) + (SELECT count(*) FROM removed_rates)
                + (SELECT count(*) FROM removed_tenant_rates) + (SELECT count(*) FROM removed_tenant_model_rates)
                + (SELECT count(*) FROM removed_reservations) + (SELECT count(*) FROM removed_upstream_leases)
                + (SELECT count(*) FROM removed_upstream_rates) + (SELECT count(*) FROM removed_model_cooldowns)
                + (SELECT count(*) FROM removed_upstream_model_rates)",
        )
        .fetch_one(&self.0)
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU32, NonZeroUsize};

    use orbigate::ClientLimits;

    use super::*;
    use crate::{config::RoutingConfig, store::tests::with_test_schema};

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_upstream_rate_limits_share_one_window_and_charge_only_admissions() {
        with_test_schema(|url| async move {
            let first = Store::connect(url.as_str()).await.unwrap();
            let second = Store::connect(url.as_str()).await.unwrap();
            first.replace(0, "test", &RoutingConfig::default()).await.unwrap().unwrap();
            let rate = NonZeroU32::new(2);
            let cap = NonZeroUsize::new(1);
            let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
            sqlx::query("SELECT pg_sleep(1.05 - mod(extract(epoch FROM clock_timestamp()), 1)::double precision)")
                .execute(&first.0).await.unwrap();

            assert_eq!(first.admit_upstream_with_rate(a, "primary", 1, cap, rate).await, Ok(()));
            assert_eq!(second.admit_upstream_with_rate(b, "primary", 1, cap, rate).await, Err(TrafficDenied::Concurrency));
            assert_eq!(second.shared_upstream_counts().await.unwrap().1, serde_json::json!({"primary": 1}));
            first.release_upstream(a).await;
            assert_eq!(second.admit_upstream_with_rate(b, "primary", 1, cap, rate).await, Ok(()));
            second.release_upstream(b).await;
            assert_eq!(first.admit_upstream_with_rate(a, "primary", 1, cap, rate).await, Err(TrafficDenied::Rate));
            assert_eq!(first.shared_upstream_counts().await.unwrap(), (serde_json::json!({}), serde_json::json!({"primary": 2}), serde_json::json!({}), serde_json::json!({}), serde_json::json!({})));

            let rate = NonZeroU32::new(1);
            let (left, right) = tokio::join!(
                first.admit_upstream_with_rate(a, "backup", 1, None, rate),
                second.admit_upstream_with_rate(b, "backup", 1, None, rate),
            );
            let (admitted, denied) = if left.is_ok() { (left, right) } else { (right, left) };
            assert_eq!(admitted, Ok(()));
            assert_eq!(denied, Err(TrafficDenied::Rate));
            assert_eq!(second.shared_upstream_counts().await.unwrap().1, serde_json::json!({"primary": 2, "backup": 1}));

            let legacy: Option<String> = sqlx::query_scalar(
                "SELECT orbigate_admit_upstream($1::text::uuid, 'legacy', 1, NULL::bigint, $2)",
            ).bind(Uuid::new_v4().to_string()).bind(CLUSTER_LEASE_SECONDS)
                .fetch_one(&first.0).await.unwrap();
            assert_eq!(legacy, None);
            assert_eq!(second.admit_upstream_with_rate(Uuid::new_v4(), "legacy", 1, None, rate).await, Err(TrafficDenied::Rate));

            sqlx::query("UPDATE orbigate_upstream_rates SET window_second = window_second - 3601 WHERE upstream = 'primary'")
                .execute(&first.0).await.unwrap();
            assert_eq!(first.purge_traffic().await.unwrap(), 1);
            assert_eq!(second.admit_upstream_with_rate(Uuid::new_v4(), "primary", 1, cap, rate).await, Ok(()));
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_traffic_cleanup_removes_expired_undispatched_quotas() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            sqlx::query(
                "INSERT INTO orbigate_quota_reservations
                    (request_id, tenant, client, model, currency, day, tokens, cost_picos, dispatch_by)
                 VALUES ('expired', 'team', 'client', 'model', '', current_date, 8, 0, now() - interval '1 second'),
                        ('waiting', 'team', 'client', 'model', '', current_date, 8, 0, now() + interval '5 minutes'),
                        ('sent', 'team', 'client', 'model', '', current_date, 8, 0, NULL)",
            )
            .execute(&store.0)
            .await
            .unwrap();
            assert_eq!(store.purge_traffic().await.unwrap(), 1);
            let remaining: Vec<String> = sqlx::query_scalar(
                "SELECT request_id FROM orbigate_quota_reservations ORDER BY request_id",
            )
            .fetch_all(&store.0)
            .await
            .unwrap();
            assert_eq!(remaining, ["sent", "waiting"]);
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_model_cooldown_is_shared_without_replacing_instance_capacity() {
        with_test_schema(|url| async move {
            let first = Store::connect(url.as_str()).await.unwrap();
            let second = Store::connect(url.as_str()).await.unwrap();
            first.replace(0, "test", &RoutingConfig::default()).await.unwrap().unwrap();
            let cap = Some(NonZeroUsize::MIN);
            let rate = NonZeroU32::new(10);
            first.defer_upstream_model("primary", "limited", Duration::from_secs(120)).await.unwrap();
            second.defer_upstream_model("primary", "limited", Duration::from_secs(2)).await.unwrap();
            let peer = second.admit_upstream_with_model_cooldown(Uuid::new_v4(), "primary", "limited", 1, cap, rate).await;
            assert!(matches!(peer, Err(TrafficDenied::UpstreamCooldown(90..=120))), "{peer:?}");
            let (active, requests, global, model, _) = second.shared_upstream_counts().await.unwrap();
            assert_eq!(active, serde_json::json!({}));
            assert_eq!(requests, serde_json::json!({}));
            assert_eq!(global, serde_json::json!({}));
            assert!(model["primary"]["limited"].as_u64().is_some_and(|seconds| (90..=120).contains(&seconds)));

            let lease = Uuid::new_v4();
            assert_eq!(second.admit_upstream_with_model_cooldown(lease, "primary", "other", 1, cap, rate).await, Ok(()));
            assert_eq!(first.admit_upstream_with_model_cooldown(Uuid::new_v4(), "primary", "another", 1, cap, rate).await,
                Err(TrafficDenied::Concurrency));
            second.release_upstream(lease).await;
            assert_eq!(second.admit_upstream_with_model_cooldown(Uuid::new_v4(), "primary", "limited", 0, cap, rate).await,
                Err(TrafficDenied::Unavailable));

            first.defer_upstream("primary", Duration::from_secs(30)).await.unwrap();
            assert!(matches!(second.admit_upstream_with_model_cooldown(Uuid::new_v4(), "primary", "other", 1, cap, rate).await,
                Err(TrafficDenied::UpstreamCooldown(1..=30))));
            sqlx::query("UPDATE orbigate_upstream_model_cooldowns SET retry_at = now() - interval '1 second'")
                .execute(&first.0).await.unwrap();
            assert_eq!(first.purge_traffic().await.unwrap(), 1);
            assert_eq!(second.shared_upstream_counts().await.unwrap().3, serde_json::json!({}));
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_upstream_cooldown_blocks_peers_without_consuming_capacity() {
        with_test_schema(|url| async move {
            let first = Store::connect(url.as_str()).await.unwrap();
            let second = Store::connect(url.as_str()).await.unwrap();
            first.replace(0, "test", &RoutingConfig::default()).await.unwrap().unwrap();
            let id = Uuid::new_v4();
            let cap = NonZeroUsize::new(1);
            let rate = NonZeroU32::new(1);

            first.defer_upstream("primary", Duration::from_secs(120)).await.unwrap();
            second.defer_upstream("primary", Duration::from_secs(2)).await.unwrap();
            let peer = second.admit_upstream_with_cooldown(id, "primary", 1, cap, rate).await;
            assert!(matches!(peer, Err(TrafficDenied::UpstreamCooldown(90..=120))), "{peer:?}");
            let (active, _, cooldowns, _, _) = second.shared_upstream_counts().await.unwrap();
            assert_eq!(active, serde_json::json!({}));
            assert!((90..=120).contains(&cooldowns["primary"].as_u64().unwrap()));
            let requests: i64 = sqlx::query_scalar("SELECT requests FROM orbigate_upstream_rates WHERE upstream = 'primary'")
                .fetch_one(&first.0).await.unwrap();
            assert_eq!(requests, 0);

            assert_eq!(second.admit_upstream_with_cooldown(id, "primary", 0, cap, rate).await, Err(TrafficDenied::Unavailable));
            assert_eq!(second.admit_upstream_with_cooldown(id, "backup", 1, cap, rate).await, Ok(()));
            second.release_upstream(id).await;
            assert_eq!(second.admit_upstream_with_rate(id, "primary", 1, cap, rate).await, Ok(()));
            second.release_upstream(id).await;

            sqlx::query("UPDATE orbigate_upstream_rates SET window_second = window_second - 3601 WHERE upstream = 'primary'")
                .execute(&first.0).await.unwrap();
            assert_eq!(first.purge_traffic().await.unwrap(), 0);
            sqlx::query("UPDATE orbigate_upstream_rates SET retry_at = now() - interval '1 second' WHERE upstream = 'primary'")
                .execute(&first.0).await.unwrap();
            assert_eq!(first.purge_traffic().await.unwrap(), 1);
            assert_eq!(second.shared_upstream_counts().await.unwrap().2, serde_json::json!({}));
            assert_eq!(second.admit_upstream_with_cooldown(id, "primary", 1, cap, rate).await, Ok(()));
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_provider_model_admission_preserves_instance_caps() {
        with_test_schema(|url| async move {
            let first = Store::connect(url.as_str()).await.unwrap();
            let second = Store::connect(url.as_str()).await.unwrap();
            first.replace(0, "test", &RoutingConfig::default()).await.unwrap().unwrap();
            let limited = ClientLimits { max_concurrent_requests: NonZeroUsize::new(1), requests_per_second: NonZeroU32::new(1) };
            let unrestricted = ClientLimits::default();
            let request = |id, provider_model, model_limits, revision| UpstreamClusterAdmission {
                id, upstream: "primary", provider_model, revision, model_limits,
                retry_after: true, retry_after_by_model: true,
                instance_limits: ClientLimits { max_concurrent_requests: NonZeroUsize::new(2), requests_per_second: NonZeroU32::new(3) },
            };
            first.defer_upstream_model("primary", "deferred", Duration::from_secs(30)).await.unwrap();
            assert!(matches!(second.admit_upstream_scoped(request(Uuid::new_v4(), "deferred", &limited, 1)).await,
                Err(TrafficDenied::UpstreamCooldown(1..=30))));
            assert_eq!(second.admit_upstream_scoped(request(Uuid::new_v4(), "limited", &limited, 0)).await,
                Err(TrafficDenied::Unavailable));
            // Run the rate assertions wholly inside a fresh database-clock second.
            sqlx::query("SELECT pg_sleep(1.05 - mod(extract(epoch FROM clock_timestamp()), 1)::double precision)")
                .execute(&first.0).await.unwrap();
            let (a, b, other) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
            let (left, right) = tokio::join!(
                first.admit_upstream_scoped(request(a, "limited", &limited, 1)),
                second.admit_upstream_scoped(request(b, "limited", &limited, 1)),
            );
            let held = if left.is_ok() {
                assert_eq!(right, Err(TrafficDenied::ModelConcurrency));
                a
            } else {
                assert_eq!(right, Ok(()));
                assert_eq!(left, Err(TrafficDenied::ModelConcurrency));
                b
            };
            assert_eq!(second.admit_upstream_scoped(request(other, "other", &unrestricted, 1)).await, Ok(()));
            assert_eq!(first.admit_upstream_scoped(request(Uuid::new_v4(), "third", &unrestricted, 1)).await,
                Err(TrafficDenied::Concurrency));
            let (active, rates, _, _, models) = second.shared_upstream_counts().await.unwrap();
            assert_eq!(active["primary"], 2);
            assert_eq!(rates["primary"], 2);
            assert_eq!(models["primary"]["limited"], serde_json::json!({"active_requests":1,"requests_in_window":1}));
            second.release_upstream(held).await;
            assert_eq!(first.admit_upstream_scoped(request(held, "limited", &limited, 1)).await, Err(TrafficDenied::ModelRate));
            assert_eq!(second.admit_upstream_scoped(request(held, "third", &unrestricted, 1)).await, Ok(()));
            second.release_upstream(other).await;
            assert_eq!(first.admit_upstream_scoped(request(other, "other", &unrestricted, 1)).await, Err(TrafficDenied::Rate));
            sqlx::query("UPDATE orbigate_upstream_model_rates SET window_second = window_second - 3601 WHERE provider_model = 'limited'")
                .execute(&first.0).await.unwrap();
            assert_eq!(first.purge_traffic().await.unwrap(), 1);
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_upstream_leases_share_capacity_reject_stale_admission_and_expire() {
        with_test_schema(|url| async move {
            let first = Store::connect(url.as_str()).await.unwrap();
            let second = Store::connect(url.as_str()).await.unwrap();
            let config = RoutingConfig::default();
            first.replace(0, "test", &config).await.unwrap().unwrap();
            let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
            let cap = NonZeroUsize::new(1);
            let (left, right) = tokio::join!(
                first.admit_upstream(a, "primary", 1, cap),
                second.admit_upstream(b, "primary", 1, cap),
            );
            let held = if left == Ok(()) {
                assert_eq!(right, Err(TrafficDenied::Concurrency));
                a
            } else {
                assert_eq!(left, Err(TrafficDenied::Concurrency));
                assert_eq!(right, Ok(()));
                b
            };
            assert_eq!(
                second.shared_upstream_counts().await.unwrap().0,
                serde_json::json!({"primary": 1})
            );
            let spare = Uuid::new_v4();
            assert_eq!(second.admit_upstream(spare, "backup", 1, cap).await, Ok(()));
            second.release_upstream(spare).await;
            first.replace(1, "test", &config).await.unwrap().unwrap();
            assert_eq!(
                second.admit_upstream(spare, "backup", 1, cap).await,
                Err(TrafficDenied::Unavailable)
            );
            assert_eq!(
                second.admit_upstream(spare, "primary", 2, cap).await,
                Err(TrafficDenied::Concurrency)
            );
            assert_eq!(second.renew_upstream(held, "primary").await, Ok(true));
            sqlx::query(
                "UPDATE orbigate_upstream_leases SET expires_at = now() - interval '1 second'",
            )
            .execute(&first.0)
            .await
            .unwrap();
            assert_eq!(second.renew_upstream(held, "primary").await, Ok(false));
            assert_eq!(
                second.admit_upstream(spare, "primary", 2, cap).await,
                Ok(())
            );
            assert_eq!(first.purge_traffic().await.unwrap(), 1);
            second.release_upstream(spare).await;
            assert_eq!(
                first.shared_upstream_counts().await.unwrap().0,
                serde_json::json!({})
            );
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_traffic_admission_shares_leases_and_rejects_stale_revisions() {
        with_test_schema(|url| async move {
            let first = Store::connect(url.as_str()).await.unwrap();
            let second = Store::connect(url.as_str()).await.unwrap();
            let config = RoutingConfig::default();
            first.replace(0, "test", &config).await.unwrap().unwrap();
            let client = ClientLimits {
                max_concurrent_requests: NonZeroUsize::new(2),
                ..Default::default()
            };
            let model = ClientLimits {
                max_concurrent_requests: NonZeroUsize::new(1),
                ..Default::default()
            };
            let admit = |id, model_id, revision| ClusterAdmission {
                id,
                client: "app",
                model: model_id,
                revision,
                client_limits: &client,
                model_limits: Some(&model),
                tenant: None,
            };
            let a = Uuid::new_v4();
            let b = Uuid::new_v4();
            let (left, right) = tokio::join!(
                first.admit(admit(a, "one", 1)),
                second.admit(admit(b, "one", 1)),
            );
            let (winner, rejected) = if left.is_ok() { (a, right) } else { (b, left) };
            assert_eq!(rejected, Err(TrafficDenied::ModelConcurrency));
            assert!(second.renew(winner, "app").await.unwrap());
            let other = Uuid::new_v4();
            assert_eq!(second.admit(admit(other, "two", 1)).await, Ok(()));
            assert_eq!(
                first.admit(admit(Uuid::new_v4(), "three", 1)).await,
                Err(TrafficDenied::Concurrency),
            );

            first.replace(1, "test", &config).await.unwrap().unwrap();
            second.release(other).await;
            assert_eq!(
                second.admit(admit(other, "two", 1)).await,
                Err(TrafficDenied::Unavailable),
            );
            assert_eq!(
                second.admit(admit(other, "one", 2)).await,
                Err(TrafficDenied::ModelConcurrency),
            );
            assert_eq!(second.admit(admit(other, "two", 2)).await, Ok(()));

            sqlx::query("UPDATE orbigate_traffic_leases SET expires_at = now() - interval '1 second' WHERE id = $1::text::uuid")
                .bind(winner.to_string()).execute(&first.0).await.unwrap();
            assert!(!second.renew(winner, "app").await.unwrap());
            assert_eq!(first.admit(admit(Uuid::new_v4(), "one", 2)).await, Ok(()));
            assert_eq!(second.purge_traffic().await.unwrap(), 1);
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_traffic_admission_enforces_both_fixed_window_rates() {
        with_test_schema(|url| async move {
            let first = Store::connect(url.as_str()).await.unwrap();
            let second = Store::connect(url.as_str()).await.unwrap();
            first.replace(0, "test", &RoutingConfig::default()).await.unwrap().unwrap();
            let client = ClientLimits { requests_per_second: NonZeroU32::new(2), ..Default::default() };
            let model = ClientLimits { requests_per_second: NonZeroU32::new(1), ..Default::default() };
            let admit = |name| ClusterAdmission {
                id: Uuid::new_v4(), client: "app", model: name, revision: 1,
                client_limits: &client, model_limits: Some(&model),
                tenant: None,
            };

            // Pin the test to the early part of a PostgreSQL rate window.
            sqlx::query("SELECT pg_sleep(1.05 - mod(extract(epoch FROM clock_timestamp()), 1)::double precision)")
                .execute(&first.0).await.unwrap();
            assert_eq!(first.admit(admit("one")).await, Ok(()));
            assert_eq!(second.admit_with_details(admit("one")).await,
                Err(TrafficRejection::at_limit(TrafficDenied::ModelRate, 1, 1)));
            assert_eq!(second.admit(admit("two")).await, Ok(()));
            assert_eq!(first.admit_with_details(admit("three")).await,
                Err(TrafficRejection::at_limit(TrafficDenied::Rate, 2, 2)));
            let requests: Vec<i64> = sqlx::query_scalar("SELECT requests FROM orbigate_traffic_rates ORDER BY model")
                .fetch_all(&first.0).await.unwrap();
            assert_eq!(requests, [2, 1, 1]);
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_global_model_limits_share_capacity_across_tenants() {
        with_test_schema(|url| async move {
            let first = Store::connect(url.as_str()).await.unwrap();
            let second = Store::connect(url.as_str()).await.unwrap();
            let config = serde_json::from_value(serde_json::json!({
                "model_traffic_limits": {"shared": {"requests_per_second": 2, "max_concurrent_requests": 1}},
            })).unwrap();
            first.replace(0, "test", &config).await.unwrap().unwrap();
            let limits = ClientLimits::default();
            let admit = |id, client, tenant, model| ClusterAdmission {
                id, client, model, revision: 1, client_limits: &limits,
                model_limits: None, tenant: Some((tenant, &limits)),
            };
            let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
            let (left, right) = tokio::join!(
                first.admit_with_details(admit(a, "a", "one", "shared")),
                second.admit_with_details(admit(b, "b", "two", "shared")),
            );
            let (winner, rejected) = if left.is_ok() { (a, right) } else { (b, left) };
            assert_eq!(rejected, Err(TrafficRejection::at_limit(TrafficDenied::GlobalModelConcurrency, 1, 1)));
            let reading = second.model_traffic("shared").await.unwrap().unwrap();
            assert_eq!(reading["active_requests"], 1);
            assert_eq!(reading["limits"]["max_concurrent_requests"], 1);
            assert!(second.model_traffic("other").await.unwrap().is_none());
            let other = Uuid::new_v4();
            assert_eq!(first.admit(admit(other, "c", "one", "other")).await, Ok(()));
            first.release(other).await;
            second.release(winner).await;

            sqlx::query("SELECT pg_sleep(1.05 - mod(extract(epoch FROM clock_timestamp()), 1)::double precision)")
                .execute(&first.0).await.unwrap();
            assert_eq!(first.admit(admit(a, "a", "one", "shared")).await, Ok(()));
            first.release(a).await;
            assert_eq!(second.admit(admit(b, "b", "two", "shared")).await, Ok(()));
            second.release(b).await;
            assert_eq!(first.admit_with_details(admit(Uuid::new_v4(), "rejected", "two", "shared")).await,
                Err(TrafficRejection::at_limit(TrafficDenied::GlobalModelRate, 2, 2)));
            let reading = first.model_traffic("shared").await.unwrap().unwrap();
            assert_eq!(reading["requests_in_window"], 2);
            assert_eq!(reading["active_requests"], 0);
            let rejected: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM orbigate_traffic_rates WHERE client = 'rejected')")
                .fetch_one(&second.0).await.unwrap();
            assert!(!rejected);
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_tenant_traffic_shares_caps_across_clients_without_charging_rejections() {
        with_test_schema(|url| async move {
            let first = Store::connect(url.as_str()).await.unwrap();
            let second = Store::connect(url.as_str()).await.unwrap();
            let config = RoutingConfig::default();
            first.replace(0, "test", &config).await.unwrap().unwrap();
            let unlimited = ClientLimits::default();
            let concurrency = ClientLimits {
                max_concurrent_requests: NonZeroUsize::new(1),
                ..Default::default()
            };
            let rate = ClientLimits {
                requests_per_second: NonZeroU32::new(2),
                ..Default::default()
            };
            let admit = |id, client, tenant, model, tenant_limits, revision| ClusterAdmission {
                id, client, model, revision,
                client_limits: &unlimited, model_limits: None,
                tenant: Some((tenant, tenant_limits)),
            };
            let old = Uuid::new_v4();
            assert_eq!(first.admit(admit(old, "app1", "team", "one", &unlimited, 1)).await, Ok(()));
            first.replace(1, "test", &config).await.unwrap().unwrap();
            assert!(second.renew(old, "app1").await.unwrap());
            assert_eq!(
                second.admit(admit(Uuid::new_v4(), "app2", "team", "two", &concurrency, 2)).await,
                Err(TrafficDenied::TenantConcurrency)
            );
            assert_eq!(
                second.admit(admit(Uuid::new_v4(), "external", "other", "one", &concurrency, 2)).await,
                Ok(())
            );
            first.release(old).await;
            let a = Uuid::new_v4();
            let b = Uuid::new_v4();
            let (left, right) = tokio::join!(
                first.admit(admit(a, "app1", "team", "one", &concurrency, 2)),
                second.admit(admit(b, "app2", "team", "two", &concurrency, 2))
            );
            let (winner, rejected) = if left.is_ok() { (a, right) } else { (b, left) };
            assert_eq!(rejected, Err(TrafficDenied::TenantConcurrency));
            first.release(winner).await;

            sqlx::query("SELECT pg_sleep(1.05 - mod(extract(epoch FROM clock_timestamp()), 1)::double precision)")
                .execute(&first.0).await.unwrap();
            assert_eq!(first.admit(admit(Uuid::new_v4(), "app1", "team", "one", &rate, 2)).await, Ok(()));
            assert_eq!(second.admit(admit(Uuid::new_v4(), "app2", "team", "two", &rate, 2)).await, Ok(()));
            assert_eq!(
                second.admit(admit(Uuid::new_v4(), "app3", "team", "one", &rate, 2)).await,
                Err(TrafficDenied::TenantRate)
            );
            let used: i64 = sqlx::query_scalar("SELECT requests FROM orbigate_tenant_traffic_rates WHERE tenant = 'team'")
                .fetch_one(&first.0).await.unwrap();
            assert_eq!(used, 2);
            let rejected_count: i64 = sqlx::query_scalar("SELECT count(*) FROM orbigate_traffic_rates WHERE client = 'app3'")
                .fetch_one(&first.0).await.unwrap();
            assert_eq!(rejected_count, 0);
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_tenant_model_limits_share_rate_and_leases_without_charging_rejections() {
        with_test_schema(|url| async move {
            let first = Store::connect(url.as_str()).await.unwrap();
            let second = Store::connect(url.as_str()).await.unwrap();
            first.replace(0, "test", &RoutingConfig::default()).await.unwrap().unwrap();
            let unlimited = ClientLimits::default();
            let admit = |id, client, tenant, model, revision| ClusterAdmission {
                id, client, model, revision, client_limits: &unlimited,
                model_limits: None, tenant: Some((tenant, &unlimited)),
            };
            let old = Uuid::new_v4();
            assert_eq!(first.admit(admit(old, "a", "team", "one", 1)).await, Ok(()));
            let config = serde_json::from_value(serde_json::json!({"access": {"tenants": {
                "team": {"model_traffic_limits": {
                    "one": {"requests_per_second": 2, "max_concurrent_requests": 1},
                    "idle": {"max_concurrent_requests": 1}
                }}
            }}})).unwrap();
            first.replace(1, "test", &config).await.unwrap().unwrap();
            assert_eq!(second.admit(admit(Uuid::new_v4(), "b", "team", "one", 1)).await,
                Err(TrafficDenied::Unavailable));
            assert_eq!(second.admit_with_details(admit(Uuid::new_v4(), "b", "team", "one", 2)).await,
                Err(TrafficRejection::at_limit(TrafficDenied::TenantModelConcurrency, 1, 1)));
            assert_eq!(second.admit(admit(Uuid::new_v4(), "b", "team", "two", 2)).await, Ok(()));
            assert_eq!(second.admit(admit(Uuid::new_v4(), "external", "other", "one", 2)).await, Ok(()));
            first.release(old).await;

            sqlx::query("SELECT pg_sleep(1.05 - mod(extract(epoch FROM clock_timestamp()), 1)::double precision)")
                .execute(&first.0).await.unwrap();
            let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
            let (left, right) = tokio::join!(
                first.admit(admit(a, "a", "team", "one", 2)),
                second.admit(admit(b, "b", "team", "one", 2)),
            );
            let (winner, rejected) = if left.is_ok() { (a, right) } else { (b, left) };
            assert_eq!(rejected, Err(TrafficDenied::TenantModelConcurrency));
            first.release(winner).await;
            let newest = Uuid::new_v4();
            assert_eq!(second.admit(admit(newest, "b", "team", "one", 2)).await, Ok(()));
            second.release(newest).await;
            assert_eq!(first.admit_with_details(admit(Uuid::new_v4(), "rejected", "team", "one", 2)).await,
                Err(TrafficRejection::at_limit(TrafficDenied::TenantModelRate, 2, 2)));
            let sample = second.tenant_traffic("team").await.unwrap().unwrap();
            assert_eq!(sample["requests_in_window"], 2);
            assert_eq!(sample["model_traffic"], serde_json::json!([
                {"model":"idle","limits":{"max_concurrent_requests":1},"requests_in_window":0,"active_requests":0},
                {"model":"one","limits":{"requests_per_second":2,"max_concurrent_requests":1},"requests_in_window":2,"active_requests":0}
            ]));
            let rejected: i64 = sqlx::query_scalar("SELECT count(*) FROM orbigate_traffic_rates WHERE client = 'rejected'")
                .fetch_one(&first.0).await.unwrap();
            assert_eq!(rejected, 0);
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_tenant_traffic_snapshot_uses_live_leases_and_latest_policy() {
        with_test_schema(|url| async move {
            let first = Store::connect(url.as_str()).await.unwrap();
            let second = Store::connect(url.as_str()).await.unwrap();
            let config = |concurrency| serde_json::from_value(serde_json::json!({
                "access": {"tenants": {
                    "team": {"traffic_limits": {"requests_per_second": 60, "max_concurrent_requests": concurrency}},
                    "other": {}
                }}
            })).unwrap();
            first.replace(0, "test", &config(4)).await.unwrap().unwrap();
            let unlimited = ClientLimits::default();
            let admit = |id, client, model, tenant| ClusterAdmission {
                id, client, model, revision: 1, client_limits: &unlimited,
                model_limits: None, tenant: Some((tenant, &unlimited)),
            };
            let expiring = Uuid::new_v4();
            assert_eq!(first.admit(admit(expiring, "app1", "one", "team")).await, Ok(()));
            assert_eq!(first.admit(admit(Uuid::new_v4(), "app1", "two", "team")).await, Ok(()));
            assert_eq!(second.admit(admit(Uuid::new_v4(), "app2", "two", "team")).await, Ok(()));
            assert_eq!(second.admit(admit(Uuid::new_v4(), "external", "two", "other")).await, Ok(()));
            sqlx::query("UPDATE orbigate_traffic_leases SET expires_at = now() - interval '1 second' WHERE id = $1::text::uuid")
                .bind(expiring.to_string()).execute(&first.0).await.unwrap();
            first.replace(1, "test", &config(1)).await.unwrap().unwrap();

            sqlx::query("SELECT pg_sleep(1.05 - mod(extract(epoch FROM clock_timestamp()), 1)::double precision)")
                .execute(&first.0).await.unwrap();
            sqlx::query("UPDATE orbigate_tenant_traffic_rates SET window_second = floor(extract(epoch FROM clock_timestamp())), requests = 7 WHERE tenant = 'team'")
                .execute(&first.0).await.unwrap();
            let sample = second.tenant_traffic("team").await.unwrap().unwrap();
            assert_eq!(sample["revision"], 2);
            assert_eq!(sample["limits"]["max_concurrent_requests"], 1);
            assert_eq!(sample["requests_in_window"], 7);
            assert_eq!(sample["active_requests"], 2);
            assert_eq!(sample["active_by_client_model"], serde_json::json!([
                {"client":"app1","model":"two","active_requests":1},
                {"client":"app2","model":"two","active_requests":1},
            ]));
            let (revision, _, usage) = second.client_traffic("app1", "two", Some("team")).await.unwrap();
            assert_eq!(revision, 2);
            assert_eq!(usage["client"]["active_requests"], 1);
            assert_eq!(usage["client_model"]["active_requests"], 1);
            assert_eq!(usage["tenant"]["active_requests"], 2);
            assert_eq!(usage["tenant"]["requests_in_window"], 7);
            assert_eq!(usage["tenant_model"]["active_requests"], 2);
            let (_, _, usage) = second.client_traffic("app1", "one", None).await.unwrap();
            assert_eq!(usage["client"]["active_requests"], 1);
            assert_eq!(usage["client_model"]["active_requests"], 0);
            assert!(usage["tenant"].is_null() && usage["tenant_model"].is_null());
            sqlx::query("UPDATE orbigate_tenant_traffic_rates SET window_second = window_second - 2 WHERE tenant = 'team'")
                .execute(&first.0).await.unwrap();
            assert_eq!(second.tenant_traffic("team").await.unwrap().unwrap()["requests_in_window"], 0);
            let (_, _, usage) = second.client_traffic("app1", "two", Some("team")).await.unwrap();
            assert_eq!(usage["tenant"]["requests_in_window"], 0);
            assert!(second.tenant_traffic("unknown").await.unwrap().is_none());
        }).await;
    }
}
