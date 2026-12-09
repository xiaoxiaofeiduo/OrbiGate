use std::time::Duration;

use futures_util::future::BoxFuture;
use orbigate::{ClusterAdmission, ClusterTrafficStore, TrafficDenied, CLUSTER_LEASE_SECONDS};
use uuid::Uuid;

use crate::store::Store;

impl ClusterTrafficStore for Store {
    fn admit<'a>(
        &'a self,
        request: ClusterAdmission<'a>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(async move {
            let model_limits = request.model_limits;
            let denied = sqlx::query_scalar::<_, Option<String>>(
                "SELECT orbigate_admit_traffic($1::text::uuid, $2, $3, $4, $5, $6, $7, $8, $9)",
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
            .fetch_one(&self.0)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "Could not check shared traffic limits");
                TrafficDenied::Unavailable
            })?;
            match denied.as_deref() {
                None => Ok(()),
                Some("rate") => Err(TrafficDenied::Rate),
                Some("concurrency") => Err(TrafficDenied::Concurrency),
                Some("model_rate") => Err(TrafficDenied::ModelRate),
                Some("model_concurrency") => Err(TrafficDenied::ModelConcurrency),
                Some(_) => Err(TrafficDenied::Unavailable),
            }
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
}

impl Store {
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
             ), stale AS (
                SELECT client, model FROM orbigate_traffic_rates
                WHERE window_second < extract(epoch FROM now()) - 3600 LIMIT 500 FOR UPDATE SKIP LOCKED
             ), removed_rates AS (
                DELETE FROM orbigate_traffic_rates AS rate USING stale
                WHERE rate.client = stale.client AND rate.model = stale.model RETURNING rate.client
             ), ended AS (
                SELECT request_id FROM orbigate_quota_reservations
                WHERE day < (now() AT TIME ZONE 'UTC')::date - 100 LIMIT 500 FOR UPDATE SKIP LOCKED
             ), removed_reservations AS (
                DELETE FROM orbigate_quota_reservations AS reservation USING ended
                WHERE reservation.request_id = ended.request_id RETURNING reservation.request_id
             )
             SELECT (SELECT count(*) FROM removed_leases) + (SELECT count(*) FROM removed_rates)
                + (SELECT count(*) FROM removed_reservations)",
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
            };

            // Pin the test to the early part of a PostgreSQL rate window.
            sqlx::query("SELECT pg_sleep(1.05 - mod(extract(epoch FROM clock_timestamp()), 1)::double precision)")
                .execute(&first.0).await.unwrap();
            assert_eq!(first.admit(admit("one")).await, Ok(()));
            assert_eq!(second.admit(admit("one")).await, Err(TrafficDenied::ModelRate));
            assert_eq!(second.admit(admit("two")).await, Ok(()));
            assert_eq!(first.admit(admit("three")).await, Err(TrafficDenied::Rate));
            let requests: Vec<i64> = sqlx::query_scalar("SELECT requests FROM orbigate_traffic_rates ORDER BY model")
                .fetch_all(&first.0).await.unwrap();
            assert_eq!(requests, [2, 1, 1]);
        }).await;
    }
}
