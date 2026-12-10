use std::time::Duration;

use sqlx::{Connection, PgConnection};
use tokio::sync::watch;

use crate::store::Store;

const INDEXES: [(&str, &str, &str); 3] = [
    (
        "orbigate_request_logs_node_time_idx",
        "CREATE INDEX CONCURRENTLY orbigate_request_logs_node_time_idx
         ON orbigate_request_logs ((record->>'node_id'), recorded_at DESC, request_id DESC)
         WHERE record->>'node_id' IS NOT NULL",
        "DROP INDEX CONCURRENTLY orbigate_request_logs_node_time_idx",
    ),
    (
        "orbigate_request_logs_upstream_attempts_idx",
        "CREATE INDEX CONCURRENTLY orbigate_request_logs_upstream_attempts_idx
         ON orbigate_request_logs USING GIN ((record->'upstream_attempts') jsonb_path_ops)",
        "DROP INDEX CONCURRENTLY orbigate_request_logs_upstream_attempts_idx",
    ),
    (
        "orbigate_request_logs_upstream_skips_idx",
        "CREATE INDEX CONCURRENTLY orbigate_request_logs_upstream_skips_idx
         ON orbigate_request_logs USING GIN ((record->'upstream_skips') jsonb_path_ops)
         WHERE record->'upstream_skips' IS NOT NULL",
        "DROP INDEX CONCURRENTLY orbigate_request_logs_upstream_skips_idx",
    ),
];

impl Store {
    pub(crate) fn start_request_log_indexes(&self, shutdown: watch::Receiver<bool>) {
        let store = self.clone();
        tokio::spawn(async move {
            let install = async {
                loop {
                    match store.ensure_request_log_indexes().await {
                        Ok(true) => break,
                        Ok(false) => {}
                        Err(error) => tracing::warn!(%error, "Could not build request log indexes"),
                    }
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
            };
            tokio::select! {
                _ = install => {}
                _ = crate::shutdown_requested(shutdown) => {}
            }
        });
    }

    async fn ensure_request_log_indexes(&self) -> Result<bool, sqlx::Error> {
        // This connection owns the session lock and is never returned to the request pool.
        let mut connection = PgConnection::connect_with(&self.0.connect_options()).await?;
        let owns_build: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_lock(-6142914480708343142::bigint
                + 'orbigate_request_logs'::regclass::oid::bigint)",
        )
        .fetch_one(&mut connection)
        .await?;
        if !owns_build {
            return Ok(false);
        }

        for (name, create, drop) in INDEXES {
            let valid: Option<bool> = sqlx::query_scalar(
                "SELECT index.indisvalid
                 FROM pg_index AS index JOIN pg_class AS relation ON relation.oid = index.indexrelid
                 WHERE index.indrelid = 'orbigate_request_logs'::regclass AND relation.relname = $1",
            )
            .bind(name)
            .fetch_optional(&mut connection)
            .await?;
            match valid {
                Some(true) => continue,
                Some(false) => {
                    // An interrupted concurrent build can leave an invalid catalog entry.
                    sqlx::raw_sql(drop).execute(&mut connection).await?;
                }
                None => {}
            }
            sqlx::raw_sql(create).execute(&mut connection).await?;
            tracing::info!(index = name, "Request log index is ready");
        }
        connection.close().await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::time::{sleep, timeout};

    use crate::store::tests::with_test_schema;

    use super::*;

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_builds_log_indexes_without_stalling_writes_and_retries_interruption() {
        with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let peer = Store::connect(url.as_str()).await.unwrap();
            let mut writer = store.0.begin().await.unwrap();
            sqlx::query("INSERT INTO orbigate_request_logs (request_id, record) VALUES ('before-build', '{}')")
                .execute(&mut *writer)
                .await
                .unwrap();
            let builder = tokio::spawn({
                let store = store.clone();
                async move { store.ensure_request_log_indexes().await }
            });
            let pid = timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(pid) = sqlx::query_scalar::<_, i32>(
                        "SELECT pid FROM pg_stat_progress_create_index
                         WHERE relid = 'orbigate_request_logs'::regclass AND phase = 'waiting for writers before build'",
                    )
                    .fetch_optional(&peer.0)
                    .await
                    .unwrap()
                    {
                        break pid;
                    }
                    sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("builder must reach its wait for the existing writer");
            assert!(!timeout(Duration::from_secs(2), peer.ensure_request_log_indexes()).await.unwrap().unwrap());
            timeout(Duration::from_secs(2), peer.persist_log("during-build", &json!({"request_id":"during-build"})))
                .await.unwrap().unwrap();
            assert!(sqlx::query_scalar::<_, bool>("SELECT pg_cancel_backend($1)")
                .bind(pid).fetch_one(&peer.0).await.unwrap());
            let interrupted = builder.await.unwrap().unwrap_err();
            assert_eq!(interrupted.as_database_error().unwrap().code().as_deref(), Some("57014"));
            writer.commit().await.unwrap();

            let is_valid = |name: &'static str| {
                sqlx::query_scalar::<_, bool>(
                    "SELECT indisvalid FROM pg_index WHERE indexrelid = $1::regclass",
                )
                .bind(name)
                .fetch_one(&peer.0)
            };
            assert!(!is_valid(INDEXES[0].0).await.unwrap());
            assert!(timeout(Duration::from_secs(5), peer.ensure_request_log_indexes()).await.unwrap().unwrap());
            for (name, _, _) in INDEXES {
                assert!(is_valid(name).await.unwrap());
            }
            assert!(peer.log("before-build").await.unwrap().is_some());
            assert!(peer.log("during-build").await.unwrap().is_some());
        }).await;
    }
}
