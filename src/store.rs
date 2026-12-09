use std::{io, num::NonZeroU16, sync::Arc, time::Duration};

use orbigate::{
    ArchiveConfig, ArchivedExchange, Observer, PendingWrite, PersistenceMetrics, PersistenceSinks,
    RecoverySpool,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{
    postgres::{types::PgInterval, PgPoolOptions},
    types::Json,
    PgPool, Postgres, Transaction,
};
use tokio::{fs, io::AsyncReadExt, sync::mpsc};

use crate::config::RoutingConfig;

static MIGRATIONS: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");
const RETENTION_BATCH: i64 = 500;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LogQuery {
    pub(crate) client: Option<String>,
    pub(crate) credential_ref: Option<String>,
    pub(crate) tenant: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) outcome: Option<String>,
    pub(crate) node_id: Option<String>,
    pub(crate) endpoint: Option<String>,
    pub(crate) attempted_upstream: Option<String>,
    pub(crate) config_revision: Option<i64>,
    pub(crate) from_ms: Option<i64>,
    pub(crate) to_ms: Option<i64>,
    pub(crate) limit: Option<u16>,
    pub(crate) cursor: Option<String>,
}

#[derive(Serialize)]
pub(crate) struct LogPage {
    logs: Vec<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_cursor: Option<String>,
}

fn epoch_interval(microseconds: i64) -> PgInterval {
    PgInterval {
        months: 0,
        days: 0,
        microseconds,
    }
}

#[derive(Clone)]
pub(crate) struct Store(pub(crate) PgPool);

#[derive(Clone, Serialize)]
pub(crate) struct Revision {
    #[serde(flatten)]
    pub(crate) metadata: RevisionMetadata,
    pub(crate) config: RoutingConfig,
}

#[derive(Clone, Serialize)]
pub(crate) struct RevisionMetadata {
    pub(crate) revision: i64,
    activated_at: String,
    activated_by: String,
}

impl From<(i64, String, String, Json<RoutingConfig>)> for Revision {
    fn from(
        (revision, activated_at, activated_by, Json(config)): (
            i64,
            String,
            String,
            Json<RoutingConfig>,
        ),
    ) -> Self {
        Self {
            metadata: RevisionMetadata {
                revision,
                activated_at,
                activated_by,
            },
            config,
        }
    }
}

impl Store {
    pub(crate) async fn connect(url: &str) -> Result<Self, sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(5))
            .connect(url)
            .await?;
        MIGRATIONS.run(&pool).await?;
        Ok(Self(pool))
    }

    pub(crate) async fn latest(&self) -> Result<Option<Revision>, sqlx::Error> {
        self.latest_after(0).await
    }

    pub(crate) async fn latest_after(&self, active: i64) -> Result<Option<Revision>, sqlx::Error> {
        Self::read_latest_after(active, &self.0).await
    }

    pub(crate) async fn read_latest_after<'a>(
        active: i64,
        executor: impl sqlx::PgExecutor<'a>,
    ) -> Result<Option<Revision>, sqlx::Error> {
        let row = sqlx::query_as::<_, (i64, String, String, Json<RoutingConfig>)>(
            "SELECT revision, activated_at::text, activated_by, config FROM orbigate_config_revisions
             WHERE revision > $1 ORDER BY revision DESC LIMIT 1",
        ).bind(active).fetch_optional(executor).await?;
        Ok(row.map(Revision::from))
    }

    pub(crate) async fn revision(&self, revision: i64) -> Result<Option<Revision>, sqlx::Error> {
        let row = sqlx::query_as::<_, (i64, String, String, Json<RoutingConfig>)>(
            "SELECT revision, activated_at::text, activated_by, config FROM orbigate_config_revisions WHERE revision = $1",
        ).bind(revision).fetch_optional(&self.0).await?;
        Ok(row.map(Revision::from))
    }

    pub(crate) async fn history(&self) -> Result<Vec<RevisionMetadata>, sqlx::Error> {
        let rows = sqlx::query_as::<_, (i64, String, String)>(
            "SELECT revision, activated_at::text, activated_by FROM orbigate_config_revisions ORDER BY revision DESC LIMIT 50",
        ).fetch_all(&self.0).await?;
        Ok(rows
            .into_iter()
            .map(|(revision, activated_at, activated_by)| RevisionMetadata {
                revision,
                activated_at,
                activated_by,
            })
            .collect())
    }

    pub(crate) async fn replace(
        &self,
        expected: i64,
        actor: &str,
        config: &RoutingConfig,
    ) -> Result<Option<Revision>, sqlx::Error> {
        let mut tx = self.configuration_change().await?;
        let ids = config.credential_ids();
        if !ids.is_empty() {
            let missing: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM unnest($1::text[]) AS refs(id)
                    WHERE NOT EXISTS (SELECT 1 FROM orbigate_credentials c WHERE c.id = refs.id AND NOT c.disabled))",
            ).bind(&ids).fetch_one(&mut *tx).await?;
            if missing {
                return Ok(None);
            }
        }
        let row = sqlx::query_as::<_, (i64, String, String, Json<RoutingConfig>)>(
            "INSERT INTO orbigate_config_revisions (revision, activated_by, config)
             SELECT $1::bigint + 1, $2, $3
             WHERE (SELECT COALESCE(MAX(revision), 0) FROM orbigate_config_revisions) = $1::bigint
             ON CONFLICT (revision) DO NOTHING
             RETURNING revision, activated_at::text, activated_by, config",
        )
        .bind(expected)
        .bind(actor)
        .bind(Json(config))
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(row.map(Revision::from))
    }

    async fn configuration_change(&self) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
        let mut tx = self.0.begin().await?;
        // Keep credential retirement and configuration publication atomic across nodes.
        sqlx::query("SELECT pg_advisory_xact_lock(687931218361549601)")
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }

    pub(crate) async fn credential_list(&self) -> Result<Vec<Value>, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT jsonb_build_object('id', id, 'name', name, 'kind', kind, 'disabled', disabled)
             FROM orbigate_credentials ORDER BY name, id",
        )
        .fetch_all(&self.0)
        .await
    }

    pub(crate) async fn credential_values(
        &self,
        ids: &[String],
    ) -> Result<Vec<(String, String, Vec<u8>)>, sqlx::Error> {
        sqlx::query_as("SELECT id, kind, ciphertext FROM orbigate_credentials WHERE id = ANY($1) AND NOT disabled")
            .bind(ids).fetch_all(&self.0).await
    }

    pub(crate) async fn add_credential(
        &self,
        id: &str,
        name: &str,
        kind: &str,
        ciphertext: Vec<u8>,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO orbigate_credentials (id, name, kind, ciphertext) VALUES ($1, $2, $3, $4)",
        )
        .bind(id)
        .bind(name)
        .bind(kind)
        .bind(ciphertext)
        .execute(&self.0)
        .await?;
        Ok(())
    }

    pub(crate) async fn retire_credential(&self, id: &str) -> Result<Option<bool>, sqlx::Error> {
        let mut tx = self.configuration_change().await?;
        let config: Option<Json<RoutingConfig>> = sqlx::query_scalar(
            "SELECT config FROM orbigate_config_revisions ORDER BY revision DESC LIMIT 1",
        )
        .fetch_optional(&mut *tx)
        .await?;
        if config
            .is_some_and(|Json(config)| config.credential_ids().iter().any(|value| value == id))
        {
            return Ok(Some(false));
        }
        let changes = sqlx::query("UPDATE orbigate_credentials SET disabled = true WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok((changes.rows_affected() > 0).then_some(true))
    }

    pub(crate) async fn heartbeat(
        &self,
        id: &str,
        revision: i64,
        blocked: Option<i64>,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO orbigate_nodes (id, revision, blocked_revision) VALUES ($1, $2, $3)
             ON CONFLICT (id) DO UPDATE SET revision = EXCLUDED.revision,
               blocked_revision = EXCLUDED.blocked_revision, last_seen = now()",
        )
        .bind(id)
        .bind(revision)
        .bind(blocked)
        .execute(&self.0)
        .await?;
        Ok(())
    }

    pub(crate) async fn nodes(&self) -> Result<Vec<Value>, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT jsonb_build_object('id', id, 'revision', revision, 'blocked_revision', blocked_revision,
                'online', last_seen > now() - interval '20 seconds',
                'last_seen_ms', (extract(epoch FROM last_seen) * 1000)::bigint)
             FROM orbigate_nodes WHERE last_seen > now() - interval '7 days' ORDER BY id",
        ).fetch_all(&self.0).await
    }

    pub(crate) async fn logs(
        &self,
        query: LogQuery,
        limit: u16,
        cursor: Option<(i64, String)>,
    ) -> Result<LogPage, sqlx::Error> {
        let (before_time, before_id) = cursor.unzip();
        let mut rows: Vec<(Value, i64, String)> = sqlx::query_as(
            "SELECT record, (extract(epoch FROM recorded_at) * 1000000)::bigint, request_id
             FROM orbigate_request_logs
             WHERE ($1::text IS NULL OR record->>'client' = $1)
               AND ($2::interval IS NULL OR recorded_at >= TIMESTAMPTZ 'epoch' + $2)
               AND ($3::interval IS NULL OR recorded_at < TIMESTAMPTZ 'epoch' + $3)
               AND ($4::interval IS NULL OR (recorded_at, request_id) < (TIMESTAMPTZ 'epoch' + $4, $5::text))
               AND ($7::text IS NULL OR record->>'tenant' = $7)
               AND ($8::text IS NULL OR record->>'model' = $8)
               AND ($9::text IS NULL OR CASE WHEN $9 = 'failed'
                    THEN record->>'outcome' <> 'success' ELSE record->>'outcome' = $9 END)
               AND ($10::text IS NULL OR record->>'client_credential_ref' = $10)
               AND ($11::text IS NULL OR record->>'node_id' = $11)
               AND ($12::text IS NULL OR record->>'endpoint' = $12)
               AND ($13::text IS NULL OR record->'upstream_attempts'
                    @> jsonb_build_array(jsonb_build_object('upstream', $13)))
               AND ($14::bigint IS NULL OR record->'config_revision' = to_jsonb($14))
             ORDER BY recorded_at DESC, request_id DESC LIMIT $6",
        )
        .bind(query.client)
        .bind(query.from_ms.map(|ms| epoch_interval(ms * 1000)))
        .bind(query.to_ms.map(|ms| epoch_interval(ms * 1000)))
        .bind(before_time.map(epoch_interval))
        .bind(before_id)
        .bind(i64::from(limit) + 1)
        .bind(query.tenant)
        .bind(query.model)
        .bind(query.outcome)
        .bind(query.credential_ref)
        .bind(query.node_id)
        .bind(query.endpoint)
        .bind(query.attempted_upstream)
        .bind(query.config_revision)
        .fetch_all(&self.0)
        .await?;
        let next_cursor = if rows.len() > usize::from(limit) {
            rows.pop();
            rows.last().map(|(_, time, id)| format!("{time}:{id}"))
        } else {
            None
        };
        Ok(LogPage {
            logs: rows.into_iter().map(|(record, _, _)| record).collect(),
            next_cursor,
        })
    }

    pub(crate) async fn overview(&self) -> Result<Value, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT jsonb_build_object('requests', count(*),
                'success', count(*) FILTER (WHERE record->>'outcome' = 'success'),
                'first_event_p95', percentile_cont(0.95) WITHIN GROUP
                    (ORDER BY (record->>'sse_first_event_seconds')::double precision))
             FROM orbigate_request_logs WHERE recorded_at >= now() - interval '24 hours'",
        )
        .fetch_one(&self.0)
        .await
    }

    pub(crate) async fn log(&self, id: &str) -> Result<Option<Value>, sqlx::Error> {
        sqlx::query_scalar("SELECT record FROM orbigate_request_logs WHERE request_id = $1")
            .bind(id)
            .fetch_optional(&self.0)
            .await
    }

    pub(crate) async fn exchange(&self, id: &str) -> Result<Option<Value>, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT CASE WHEN bodies_expired_at IS NULL THEN manifest
                         ELSE manifest || jsonb_build_object('bodies_expired_at', bodies_expired_at) END
             FROM orbigate_http_exchanges WHERE request_id = $1",
        )
            .bind(id)
            .fetch_optional(&self.0)
            .await
    }

    pub(crate) async fn body_read(&self) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
        let mut tx = self.0.begin().await?;
        // Keep all chunks of a download visible if retention runs during the response.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }

    pub(crate) async fn body_chunk(
        tx: &mut Transaction<'_, Postgres>,
        id: &str,
        leg: &str,
        number: i64,
    ) -> Result<Option<Vec<u8>>, sqlx::Error> {
        sqlx::query_scalar("SELECT bytes FROM orbigate_http_bodies WHERE request_id = $1 AND leg = $2 AND chunk_number = $3")
            .bind(id).bind(leg).bind(number).fetch_optional(&mut **tx).await
    }

    pub(crate) fn observer(
        &self,
        archive: Option<ArchiveConfig>,
        recovery: Option<Arc<RecoverySpool>>,
    ) -> Result<Observer, prometheus::Error> {
        let (logs, log_queue) = mpsc::channel::<Value>(1024);
        let (exchanges, archive_queue) = mpsc::channel::<ArchivedExchange>(64);
        let observer = Observer::with_recovery(
            archive,
            Some(PersistenceSinks { logs, exchanges }),
            recovery.clone(),
        )?;
        self.start_writers(
            log_queue,
            archive_queue,
            observer.persistence_metrics(),
            recovery,
        );
        Ok(observer)
    }

    fn start_writers(
        &self,
        mut log_queue: mpsc::Receiver<Value>,
        mut archive_queue: mpsc::Receiver<ArchivedExchange>,
        metrics: PersistenceMetrics,
        recovery: Option<Arc<RecoverySpool>>,
    ) {
        if let Some(spool) = &recovery {
            self.start_replay(spool, metrics.clone());
        }
        let store = self.clone();
        let log_metrics = metrics.clone();
        let log_recovery = recovery.clone();
        tokio::spawn(async move {
            let mut retry_at = tokio::time::Instant::now();
            while let Some(record) = log_queue.recv().await {
                let Some(id) = record["request_id"].as_str() else {
                    log_metrics.record("log", "write_failed");
                    continue;
                };
                if tokio::time::Instant::now() >= retry_at {
                    match store.persist_log(id, &record).await {
                        Ok(()) => {
                            log_metrics.record("log", "written");
                            continue;
                        }
                        Err(error) => {
                            log_metrics.record("log", "write_failed");
                            tracing::warn!(request_id = id, %error, "Failed to persist request log");
                            if log_recovery.is_some() {
                                retry_at = tokio::time::Instant::now() + Duration::from_secs(1);
                            }
                        }
                    }
                }
                if let Some(spool) = log_recovery.clone() {
                    let result = tokio::task::spawn_blocking(move || {
                        spool.enqueue(&PendingWrite::Log(record))
                    })
                    .await;
                    match result {
                        Ok(Ok(())) => log_metrics.record("log", "deferred"),
                        error => {
                            log_metrics.record("log", "recovery_failed");
                            tracing::error!(?error, "Could not stage request log for recovery");
                        }
                    }
                }
            }
        });

        let store = self.clone();
        tokio::spawn(async move {
            while let Some(exchange) = archive_queue.recv().await {
                if let Err(error) = store.save_exchange(&exchange).await {
                    metrics.record("exchange", "write_failed");
                    tracing::warn!(request_id = %exchange.request_id, %error, "Failed to persist HTTP exchange; the local archive was retained");
                } else {
                    if let Some(spool) = &recovery {
                        acknowledge(spool, &metrics, "exchange", &exchange.request_id);
                    }
                    metrics.record("exchange", "written");
                }
            }
        });
    }

    fn start_replay(&self, spool: &Arc<RecoverySpool>, metrics: PersistenceMetrics) {
        let recovery = Arc::downgrade(spool);
        let store = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let Some(spool) = recovery.upgrade() else {
                    break;
                };
                let read = spool.clone();
                let records = match tokio::task::spawn_blocking(move || read.records(64))
                    .await
                    .map_err(io::Error::other)
                    .and_then(|records| records)
                {
                    Ok(records) => records,
                    Err(error) => {
                        tracing::error!(%error, "Could not read recovery records");
                        continue;
                    }
                };
                for entry in records {
                    let (queue, id) = entry.identity();
                    let id = id.expect("recovery records are validated when read");
                    let result = match &entry {
                        PendingWrite::Log(record) => {
                            store.persist_log(id, record).await.map_err(Into::into)
                        }
                        PendingWrite::Exchange(exchange) => store.save_exchange(exchange).await,
                    };
                    if let Err(error) = result {
                        if error.is::<sqlx::Error>() {
                            tracing::warn!(%error, "Deferred persistence is waiting for PostgreSQL");
                            break;
                        }
                        metrics.record(queue, "recovery_failed");
                        tracing::error!(request_id = id, %error, "Invalid deferred archive retained for inspection");
                        if let Err(error) = spool.quarantine(queue, id) {
                            tracing::error!(request_id = id, %error, "Could not quarantine recovery record");
                        }
                        continue;
                    }
                    acknowledge(&spool, &metrics, queue, id);
                    metrics.record(queue, "replayed");
                }
            }
        });
    }

    pub(crate) fn start_retention(
        &self,
        log_days: Option<NonZeroU16>,
        body_days: Option<NonZeroU16>,
    ) {
        if log_days.is_none() && body_days.is_none() {
            return;
        }
        let store = self.clone();
        let log_days = log_days.map(|days| i32::from(days.get()));
        let body_days = body_days.map(|days| i32::from(days.get()));
        tokio::spawn(async move {
            loop {
                let more = match store.purge_expired(log_days, body_days).await {
                    Ok(more) => more,
                    Err(error) => {
                        tracing::warn!(%error, "PostgreSQL log retention failed");
                        false
                    }
                };
                tokio::time::sleep(if more {
                    Duration::from_millis(100)
                } else {
                    Duration::from_secs(60)
                })
                .await;
            }
        });
    }

    async fn purge_expired(
        &self,
        log_days: Option<i32>,
        body_days: Option<i32>,
    ) -> Result<bool, sqlx::Error> {
        let mut more = false;
        if let Some(days) = body_days {
            let expired: i64 = sqlx::query_scalar(
                "WITH expired AS (
                    UPDATE orbigate_http_exchanges SET bodies_expired_at = now()
                    WHERE bodies_expired_at IS NULL AND request_id IN (
                        SELECT request_id FROM orbigate_http_exchanges
                        WHERE bodies_expired_at IS NULL AND recorded_at < now() - make_interval(days => $1)
                        ORDER BY recorded_at, request_id LIMIT $2
                    ) RETURNING request_id
                 ), deleted AS (
                    DELETE FROM orbigate_http_bodies USING expired
                    WHERE orbigate_http_bodies.request_id = expired.request_id
                 )
                 SELECT count(*) FROM expired",
            )
            .bind(days)
            .bind(RETENTION_BATCH)
            .fetch_one(&self.0)
            .await?;
            more |= expired == RETENTION_BATCH;
        }
        if let Some(days) = log_days {
            let logs = sqlx::query(
                "DELETE FROM orbigate_request_logs WHERE request_id IN (
                    SELECT request_id FROM orbigate_request_logs
                    WHERE recorded_at < now() - make_interval(days => $1)
                    ORDER BY recorded_at, request_id LIMIT $2
                 )",
            )
            .bind(days)
            .bind(RETENTION_BATCH)
            .execute(&self.0)
            .await?;
            more |= logs.rows_affected() == RETENTION_BATCH as u64;

            let manifests = sqlx::query(
                "DELETE FROM orbigate_http_exchanges WHERE request_id IN (
                    SELECT request_id FROM orbigate_http_exchanges
                    WHERE bodies_expired_at IS NOT NULL AND recorded_at < now() - make_interval(days => $1)
                    ORDER BY recorded_at, request_id LIMIT $2
                 )",
            )
            .bind(days)
            .bind(RETENTION_BATCH)
            .execute(&self.0)
            .await?;
            more |= manifests.rows_affected() == RETENTION_BATCH as u64;
        }
        Ok(more)
    }

    async fn save_exchange(
        &self,
        exchange: &ArchivedExchange,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut tx = self.0.begin().await?;
        let existing: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM orbigate_http_exchanges WHERE request_id = $1)",
        )
        .bind(&exchange.request_id)
        .fetch_one(&mut *tx)
        .await?;
        if existing {
            return Ok(());
        }
        let manifest: Value =
            serde_json::from_slice(&fs::read(exchange.directory.join("exchange.json")).await?)?;
        if manifest["request_id"].as_str() != Some(&exchange.request_id) {
            return Err(io::Error::other("archive manifest request ID mismatch").into());
        }
        let inserted = sqlx::query("INSERT INTO orbigate_http_exchanges (request_id, manifest) VALUES ($1, $2) ON CONFLICT DO NOTHING")
            .bind(&exchange.request_id)
            .bind(&manifest)
            .execute(&mut *tx)
            .await?;
        if inserted.rows_affected() == 0 {
            return Ok(());
        }
        let mut entries = fs::read_dir(&exchange.directory).await?;
        let mut buffer = vec![0u8; 64 * 1024];
        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name();
            let Some(leg) = name.to_str().and_then(|name| name.strip_suffix(".body")) else {
                continue;
            };
            if !entry.file_type().await?.is_file() {
                continue;
            }
            let mut input = fs::File::open(entry.path()).await?;
            let mut chunk_number = 0_i64;
            loop {
                let count = input.read(&mut buffer).await?;
                if count == 0 {
                    break;
                }
                sqlx::query("INSERT INTO orbigate_http_bodies (request_id, leg, chunk_number, bytes) VALUES ($1, $2, $3, $4)")
                    .bind(&exchange.request_id).bind(leg).bind(chunk_number).bind(&buffer[..count])
                    .execute(&mut *tx).await?;
                chunk_number += 1;
            }
        }
        tx.commit().await?;
        Ok(())
    }
}

fn acknowledge(spool: &RecoverySpool, metrics: &PersistenceMetrics, queue: &'static str, id: &str) {
    if let Err(error) = spool.acknowledge(queue, id) {
        metrics.record(queue, "recovery_failed");
        tracing::error!(request_id = id, %error, "Could not remove a committed recovery record");
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::future::Future;

    use super::*;
    use orbigate::{QuotaPeriod, QuotaRule, QuotaUsage};
    use serde_json::json;

    use crate::tenant_store::UsageQuery;

    pub(crate) async fn with_test_schema<F>(test: impl FnOnce(url::Url) -> F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let database = std::env::var("ORBIGATE_TEST_DATABASE_URL").unwrap();
        let root = PgPoolOptions::new().connect(&database).await.unwrap();
        // The identifier consists of a fixed prefix and generated hexadecimal digits.
        let schema = format!("orbigate_test_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&root)
            .await
            .unwrap();
        let mut url = url::Url::parse(&database).unwrap();
        url.query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        let result = tokio::spawn(test(url)).await;

        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&root)
            .await
            .unwrap();
        result.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_credentials_cannot_be_retired_while_referenced_or_published_after_retirement()
    {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let id = "test-credential";
            let rotation_id = "test-rotation-credential";
            let ciphertext = vec![1, 2, 3];
            store
                .add_credential(id, "test key", "upstream", ciphertext.clone())
                .await
                .unwrap();
            store
                .add_credential(rotation_id, "test rotation key", "client", ciphertext.clone())
                .await
                .unwrap();
            let config = serde_json::from_value(json!({
                "upstream": {
                    "base_url": "https://example.org", "model": "test", "timeout_secs": 1,
                    "credential_id": id,
                },
                "access": {"clients": [{
                    "name": "rotating", "api_key_env": "PRIMARY_KEY", "models": ["test"],
                    "rotation_credential_id": rotation_id
                }]}
            }))
            .unwrap();
            assert!(store
                .replace(0, "management", &config)
                .await
                .unwrap()
                .is_some());
            assert_eq!(store.retire_credential(id).await.unwrap(), Some(false));
            assert_eq!(store.retire_credential(rotation_id).await.unwrap(), Some(false));
            let keys = store.credential_values(&[id.into()]).await.unwrap();
            assert_eq!(keys, [(id.into(), "upstream".into(), ciphertext)]);
            assert_eq!(
                store.credential_list().await.unwrap(),
                [
                    json!({"id": id, "name": "test key", "kind": "upstream", "disabled": false}),
                    json!({"id": rotation_id, "name": "test rotation key", "kind": "client", "disabled": false}),
                ]
            );
            store
                .replace(1, "management", &RoutingConfig::default())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(store.retire_credential(id).await.unwrap(), Some(true));
            assert_eq!(store.retire_credential(rotation_id).await.unwrap(), Some(true));
            assert!(store
                .credential_values(&[id.into()])
                .await
                .unwrap()
                .is_empty());
            assert!(store
                .replace(2, "management", &config)
                .await
                .unwrap()
                .is_none());
            assert_eq!(store.latest().await.unwrap().unwrap().metadata.revision, 2);
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_preserves_revisions_request_logs_and_archive_chunks() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let config = RoutingConfig::default();
            assert_eq!(
                store
                    .replace(0, "bootstrap", &config)
                    .await
                    .unwrap()
                    .unwrap()
                    .metadata
                    .revision,
                1
            );
            let (left, right) = tokio::join!(
                store.replace(1, "management", &config),
                store.replace(1, "management", &config)
            );
            assert_ne!(left.unwrap().is_some(), right.unwrap().is_some());
            assert_eq!(store.latest().await.unwrap().unwrap().metadata.revision, 2);

            let id = uuid::Uuid::new_v4().to_string();
            let dir = std::env::temp_dir().join(format!("orbigate-store-{id}"));
            fs::create_dir(&dir).await.unwrap();
            let body = vec![b'a'; 70_000];
            let manifest = json!({"request_id":id,"archive_state":"complete"});
            fs::write(dir.join("exchange.json"), manifest.to_string())
                .await
                .unwrap();
            fs::write(dir.join("client_response.body"), &body)
                .await
                .unwrap();
            let (logs, log_queue) = mpsc::channel(1);
            let (exchanges, exchange_queue) = mpsc::channel(1);
            let observer = Observer::new(None).unwrap();
            store.start_writers(
                log_queue,
                exchange_queue,
                observer.persistence_metrics(),
                None,
            );
            let sinks = PersistenceSinks { logs, exchanges };
            sinks
                .logs
                .send(json!({"request_id":id, "status":200, "usage":{"output":3}}))
                .await
                .unwrap();
            sinks
                .exchanges
                .send(ArchivedExchange {
                    request_id: id.clone(),
                    directory: dir.clone(),
                })
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    if store.log(&id).await.unwrap().is_some()
                        && store.exchange(&id).await.unwrap().is_some()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            drop(sinks);
            fs::remove_dir_all(dir).await.unwrap();

            let restarted = Store::connect(url.as_str()).await.unwrap();
            assert_eq!(
                restarted
                    .history()
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|row| row.revision)
                    .collect::<Vec<_>>(),
                [2, 1]
            );
            assert_eq!(
                restarted.log(&id).await.unwrap().unwrap()["usage"]["output"],
                3
            );
            assert_eq!(restarted.exchange(&id).await.unwrap(), Some(manifest));
            let mut restored = Vec::new();
            let mut chunk_number = 0;
            let mut tx = restarted.body_read().await.unwrap();
            while let Some(chunk) = Store::body_chunk(&mut tx, &id, "client_response", chunk_number)
                .await
                .unwrap()
            {
                restored.extend(chunk);
                chunk_number += 1;
            }
            assert!(chunk_number >= 2);
            assert_eq!(restored, body);
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_adopts_existing_unversioned_schema() {
        with_test_schema(|url| async move {
            let pool = PgPoolOptions::new().connect(url.as_str()).await.unwrap();
            sqlx::raw_sql(include_str!("../migrations/0001_management.sql"))
                .execute(&pool)
                .await
                .unwrap();
            let legacy = Store(pool);
            legacy
                .replace(0, "legacy", &RoutingConfig::default())
                .await
                .unwrap()
                .unwrap();
            let record = json!({"request_id":"legacy-id", "status":200});
            sqlx::query("INSERT INTO orbigate_request_logs (request_id, record) VALUES ($1, $2)")
                .bind("legacy-id")
                .bind(&record)
                .execute(&legacy.0)
                .await
                .unwrap();
            let manifest = json!({"request_id":"legacy-id", "archive_state":"complete"});
            sqlx::query(
                "INSERT INTO orbigate_http_exchanges (request_id, manifest) VALUES ($1, $2)",
            )
            .bind("legacy-id")
            .bind(&manifest)
            .execute(&legacy.0)
            .await
            .unwrap();

            let store = Store::connect(url.as_str()).await.unwrap();
            let revision = store.latest().await.unwrap().unwrap();
            assert_eq!(revision.metadata.revision, 1);
            assert_eq!(revision.metadata.activated_by, "legacy");
            assert_eq!(store.log("legacy-id").await.unwrap(), Some(record));
            assert_eq!(store.exchange("legacy-id").await.unwrap(), Some(manifest));
            let versions: Vec<i64> = sqlx::query_scalar(
                "SELECT version FROM _sqlx_migrations WHERE success ORDER BY version",
            )
            .fetch_all(&store.0)
            .await
            .unwrap();
            assert_eq!(
                versions,
                [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]
            );
            let legacy_admission: Option<String> = sqlx::query_scalar(
                "SELECT orbigate_admit_traffic(
                    '00000000-0000-0000-0000-000000000001'::uuid,
                    'legacy-client', 'model', 1, NULL, NULL, NULL, NULL, 30
                )",
            )
            .fetch_one(&store.0)
            .await
            .unwrap();
            assert_eq!(legacy_admission, None);
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_filters_and_pages_logs_and_expires_bodies_independently() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let timestamp: i64 = sqlx::query_scalar(
                "SELECT (extract(epoch FROM date_trunc('second', now() - interval '3 days')) * 1000)::bigint",
            )
            .fetch_one(&store.0)
            .await
            .unwrap();
            for (id, client, time) in [
                ("a", "team", timestamp),
                ("b", "team", timestamp),
                ("c", "other", timestamp),
                ("d", "team", timestamp - 1),
                ("e", "team", timestamp + 2),
            ] {
                sqlx::query(
                    "INSERT INTO orbigate_request_logs (request_id, recorded_at, record)
                     VALUES ($1, TIMESTAMPTZ 'epoch' + $2, $3)",
                )
                .bind(id)
                .bind(epoch_interval(time * 1000))
                .bind(json!({"request_id":id, "client":client}))
                .execute(&store.0)
                .await
                .unwrap();
            }
            let filter = || LogQuery {
                client: Some("team".into()),
                from_ms: Some(timestamp),
                to_ms: Some(timestamp + 2),
                ..Default::default()
            };
            let page = store.logs(filter(), 1, None).await.unwrap();
            assert_eq!(page.logs, [json!({"request_id":"b", "client":"team"})]);
            assert_eq!(page.next_cursor, Some(format!("{}:b", timestamp * 1000)));
            let page = store.logs(filter(), 1, Some((timestamp * 1000, "b".into()))).await.unwrap();
            assert_eq!(page.logs, [json!({"request_id":"a", "client":"team"})]);
            assert!(page.next_cursor.is_none());

            sqlx::query(
                "UPDATE orbigate_request_logs
                 SET record = record || jsonb_build_object('client_credential_ref', $1::text)
                 WHERE request_id IN ('b', 'c', 'd')",
            )
            .bind("env:CLIENT_KEY")
            .execute(&store.0)
            .await
            .unwrap();
            let page = store.logs(LogQuery {
                credential_ref: Some("env:CLIENT_KEY".into()),
                ..filter()
            }, 1, None).await.unwrap();
            assert_eq!(page.logs, [json!({
                "request_id":"b", "client":"team", "client_credential_ref":"env:CLIENT_KEY"
            })]);
            assert!(page.next_cursor.is_none());

            for (id, age) in [("a", 3), ("b", 0), ("c", 3)] {
                sqlx::query(
                    "INSERT INTO orbigate_http_exchanges (request_id, recorded_at, manifest)
                     VALUES ($1, now() - make_interval(days => $2), $3)",
                )
                .bind(id)
                .bind(age)
                .bind(json!({"request_id":id}))
                .execute(&store.0)
                .await
                .unwrap();
            }
            sqlx::query(
                "INSERT INTO orbigate_http_bodies (request_id, leg, chunk_number, bytes)
                 VALUES ('a', 'client_response', 0, '\\x01'),
                        ('a', 'client_response', 1, '\\x02'),
                        ('b', 'client_response', 0, '\\x03')",
            )
            .execute(&store.0)
            .await
            .unwrap();

            let mut active_download = store.body_read().await.unwrap();
            assert_eq!(Store::body_chunk(&mut active_download, "a", "client_response", 0)
                .await.unwrap(), Some(vec![1]));
            assert!(!store.purge_expired(Some(7), Some(1)).await.unwrap());
            assert_eq!(Store::body_chunk(&mut active_download, "a", "client_response", 1)
                .await.unwrap(), Some(vec![2]));
            active_download.rollback().await.unwrap();

            let mut new_download = store.body_read().await.unwrap();
            assert!(Store::body_chunk(&mut new_download, "a", "client_response", 0)
                .await.unwrap().is_none());
            assert_eq!(Store::body_chunk(&mut new_download, "b", "client_response", 0)
                .await.unwrap(), Some(vec![3]));
            new_download.rollback().await.unwrap();
            assert!(store.log("a").await.unwrap().is_some());
            for id in ["a", "c"] {
                assert!(store.exchange(id).await.unwrap().unwrap()["bodies_expired_at"].is_string());
            }
            assert!(!store.purge_expired(Some(2), Some(1)).await.unwrap());
            assert!(store.log("a").await.unwrap().is_none());
            assert!(store.exchange("a").await.unwrap().is_none());
            assert!(store.log("b").await.unwrap().is_none());
            assert!(store.exchange("b").await.unwrap().is_some());
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_filters_request_routing_by_any_attempt_and_preserves_pagination() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let timestamp: i64 = sqlx::query_scalar("SELECT (extract(epoch FROM date_trunc('second', now())) * 1000000)::bigint")
                .fetch_one(&store.0).await.unwrap();
            for (id, node, revision, endpoint, primary) in [
                ("a", "edge-a", 1, "responses", "primary"),
                ("b", "edge-a", 1, "responses", "primary"),
                ("c", "edge-b", 1, "responses", "primary"),
                ("d", "edge-a", 2, "responses", "primary"),
                ("e", "edge-a", 1, "chat_completions", "primary"),
                ("f", "edge-a", 1, "responses", "different"),
            ] {
                sqlx::query("INSERT INTO orbigate_request_logs (request_id, recorded_at, record)
                             VALUES ($1, TIMESTAMPTZ 'epoch' + $2, $3)")
                    .bind(id).bind(epoch_interval(timestamp))
                    .bind(json!({"request_id":id, "node_id":node, "config_revision":revision,
                        "endpoint":endpoint, "outcome":"success", "upstream":"backup",
                        "upstream_attempts":[{"upstream":primary, "status":503}, {"upstream":"backup", "status":200}]}))
                    .execute(&store.0).await.unwrap();
            }
            store.persist_log("legacy", &json!({"request_id":"legacy","upstream":"primary"})).await.unwrap();
            let query = || LogQuery {
                node_id: Some("edge-a".into()), config_revision: Some(1), endpoint: Some("responses".into()),
                attempted_upstream: Some("primary".into()), outcome: Some("success".into()),
                ..Default::default()
            };
            let first = store.logs(query(), 1, None).await.unwrap();
            assert_eq!(first.logs[0]["request_id"], "b");
            assert_eq!(first.next_cursor, Some(format!("{timestamp}:b")));
            let second = store.logs(query(), 1, Some((timestamp, "b".into()))).await.unwrap();
            assert_eq!(second.logs[0]["request_id"], "a");
            assert!(second.next_cursor.is_none());

            let attempted = store.logs(LogQuery { attempted_upstream: Some("primary".into()), ..Default::default() }, 20, None)
                .await.unwrap();
            assert_eq!(attempted.logs.len(), 5);
            assert!(store.log("legacy").await.unwrap().is_some());
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_accounts_tenant_cost_and_evaluates_scoped_quotas() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            for (id, tenant, client, model, currency, complete) in [
                ("r1", "team", "a", "m1", "CNY", true),
                ("r2", "team", "b", "m1", "CNY", true),
                ("r3", "team", "a", "m2", "USD", true),
                ("r4", "team", "a", "m1", "CNY", false),
                ("r5", "other", "c", "m1", "CNY", true),
            ] {
                let record = json!({
                    "request_id": id, "tenant": tenant, "client": client, "model": model,
                    "upstream_attempts": [{}], "stream": !complete, "usage_final": complete,
                    "outcome": if complete { "success" } else { "stream_duration_exceeded" },
                    "usage": {"input":8, "input_cache_hit":2, "output":3},
                    "price": {"currency":currency, "input_micros_per_million":1_000_000,
                        "cached_input_micros_per_million":500_000, "output_micros_per_million":2_000_000},
                });
                store.persist_log(id, &record).await.unwrap();
                store.persist_log(id, &record).await.unwrap();
            }
            let usage = store.tenant_usage(UsageQuery {
                tenant: "team".into(), client: None, model: Some("m1".into()),
                period: QuotaPeriod::Day, at_ms: None,
            }).await.unwrap();
            let row = &usage["usage"][0];
            assert_eq!(row["requests"], 3);
            assert_eq!(row["input_tokens"], 16);
            assert_eq!(row["input_cache_hit_tokens"], 4);
            assert_eq!(row["output_tokens"], 6);
            assert_eq!(row["cost_micros"].as_f64(), Some(26.0));
            assert_eq!(row["interrupted_stream_requests"], 1);
            assert_eq!(row["missing_input_requests"], 1);
            assert_eq!(row["unpriced_requests"], 1);

            let quotas: Vec<QuotaRule> = serde_json::from_value(json!([
                {"period":"day", "tokens":22, "models":["m1","m2"], "aggregation":"each", "mode":"enforce"},
                {"period":"week", "tokens":33, "mode":"enforce"},
                {"period":"month", "cost_micros":26, "currency":"CNY", "clients":["a","b"]},
                {"period":"quarter", "tokens":12, "clients":["a","b"], "models":["m1","m2"], "aggregation":"each", "mode":"enforce"},
                {"period":"day", "tokens":1, "clients":["b"], "mode":"enforce"},
            ])).unwrap();
            let statuses = store.quota_status("team", "a", "m1", &quotas, false).await.unwrap();
            assert_eq!(statuses.len(), 4);
            assert_eq!(statuses[0].tokens_used, 22);
            assert_eq!(statuses[1].tokens_used, 33);
            assert_eq!(statuses[2].cost_micros_used.as_f64(), Some(26.0));
            assert_eq!(statuses[3].tokens_used, 11);
            assert_eq!(statuses.iter().map(|s| s.exceeded).collect::<Vec<_>>(), [true,true,true,false]);
            let observed_only = &quotas[2..3];
            assert_eq!(store.retry_after("team", "a", "m1", observed_only).await.unwrap(), None);
            assert!(store.retry_after("team", "a", "m1", &quotas).await.unwrap().is_some());
            let reopened = Store::connect(url.as_str()).await.unwrap();
            assert!(reopened.retry_after("team", "a", "m1", &quotas).await.unwrap().is_some());
            assert!(!store.quota_status("team", "a", "m2", &quotas[..1], false).await.unwrap()[0].exceeded);
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_replayed_usage_counts_once_in_the_original_request_day() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let id = "delayed-usage";
            let record = json!({
                "request_id": id, "started_unix_ms": 86_399_999_u64,
                "tenant": "team", "client": "app", "model": "test", "upstream_attempts": [{}],
                "stream": false, "usage_final": true, "outcome": "success",
                "usage": {"input":8, "input_cache_hit":2, "output":3},
                "price": {"currency":"CNY", "input_micros_per_million":1_000_000,
                    "cached_input_micros_per_million":500_000, "output_micros_per_million":2_000_000},
            });
            store.persist_log(id, &record).await.unwrap();
            let reopened = Store::connect(url.as_str()).await.unwrap();
            sqlx::query("DELETE FROM orbigate_request_logs WHERE request_id = $1")
                .bind(id).execute(&reopened.0).await.unwrap();
            reopened.persist_log(id, &record).await.unwrap();

            let query = |at_ms| UsageQuery {
                tenant: "team".into(), client: None, model: None,
                period: QuotaPeriod::Day, at_ms,
            };
            let original = reopened.tenant_usage(query(Some(0))).await.unwrap();
            assert_eq!(original["window_start"], "1970-01-01");
            let rows = original["usage"].as_array().unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["requests"], 1);
            assert_eq!(rows[0]["input_tokens"], 8);
            assert_eq!(rows[0]["input_cache_hit_tokens"], 2);
            assert_eq!(rows[0]["output_tokens"], 3);
            assert_eq!(rows[0]["cost_micros"].as_f64(), Some(13.0));
            let later = reopened.tenant_usage(query(Some(86_400_000))).await.unwrap();
            let insertion_day = reopened.tenant_usage(query(None)).await.unwrap();
            assert_eq!(later["usage"], json!([]));
            assert_eq!(insertion_day["usage"], json!([]));
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_usage_windows_follow_utc_calendar_boundaries() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            sqlx::query(
                "INSERT INTO orbigate_tenant_usage
                 SELECT day::date, 'team', 'client', 'model', 'CNY', 1, 1, 0, 1, 0, 1, 1, 0, 1, 0
                 FROM unnest(ARRAY['2025-03-31','2025-04-01','2025-05-01','2025-05-11',
                                   '2025-05-12','2025-05-14','2025-05-15','2025-05-19','2025-06-01','2025-07-01']) AS day",
            ).execute(&store.0).await.unwrap();
            for (period, start, end, count) in [
                (QuotaPeriod::Day, "2025-05-14", "2025-05-15", 1),
                (QuotaPeriod::Week, "2025-05-12", "2025-05-19", 3),
                (QuotaPeriod::Month, "2025-05-01", "2025-06-01", 6),
                (QuotaPeriod::Quarter, "2025-04-01", "2025-07-01", 8),
            ] {
                let usage = store.tenant_usage(UsageQuery {
                    tenant: "team".into(), client: None, model: None, period,
                    at_ms: Some(1_747_224_000_000),
                }).await.unwrap();
                assert_eq!(usage["window_start"], start);
                assert_eq!(usage["window_end"], end);
                assert_eq!(usage["usage"][0]["requests"], count);
            }
        }).await;
    }
}
