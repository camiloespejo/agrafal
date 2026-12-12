use crate::error::StoreError;
use crate::models::{QueuedJob, RunFilter, RunRecord, Watermark, now_epoch_ms};
use crate::traits::{StateStore, StoreFuture};
use agrafal_engine::{ExecutionReport, NodeId, NodeStatus, RunId, RunStatus};
use sqlx::postgres::PgPoolOptions;
use sqlx::types::Json;
use sqlx::{PgPool, QueryBuilder, Row};
use std::collections::HashMap;

/// PostgreSQL-backed [`StateStore`] powered by `sqlx` with `JSONB` context storage,
/// transactional checkpoints, and `FOR UPDATE SKIP LOCKED` durable job leasing.
#[derive(Clone, Debug)]
pub struct PostgresStateStore {
    pool: PgPool,
}

impl PostgresStateStore {
    /// Connects to PostgreSQL and optionally runs embedded schema migrations.
    pub async fn connect(database_url: &str, max_connections: u32) -> Result<Self, StoreError> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections.max(1))
            .connect(database_url)
            .await
            .map_err(map_sqlx_err)?;
        Ok(Self { pool })
    }

    /// Wraps an existing `sqlx::PgPool`.
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Returns a reference to the underlying `PgPool`.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Runs the embedded SQL migrations in `store/migrations/`.
    pub async fn migrate(&self) -> Result<(), StoreError> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .map_err(|err| StoreError::Backend {
                message: format!("Migration failed: {err}"),
            })
    }

    async fn load_node_results(
        &self,
        run_id: &RunId,
    ) -> Result<HashMap<NodeId, NodeStatus>, StoreError> {
        let rows = sqlx::query(
            r#"
            SELECT node_id, status, attempts, duration_ms, error, skip_reason
            FROM run_node_states
            WHERE run_id = $1
            "#,
        )
        .bind(run_id.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err)?;

        let mut results = HashMap::with_capacity(rows.len());
        for row in rows {
            let node_id: String = row.try_get("node_id").map_err(map_sqlx_err)?;
            let status_str: String = row.try_get("status").map_err(map_sqlx_err)?;
            let attempts: i32 = row.try_get("attempts").map_err(map_sqlx_err)?;
            let duration_ms: i64 = row.try_get("duration_ms").map_err(map_sqlx_err)?;
            let error: Option<String> = row.try_get("error").map_err(map_sqlx_err)?;
            let skip_reason: Option<String> = row.try_get("skip_reason").map_err(map_sqlx_err)?;

            let status = decode_node_status(
                &status_str,
                u32::try_from(attempts).unwrap_or(0),
                u64::try_from(duration_ms).unwrap_or(0),
                error,
                skip_reason,
            )?;
            results.insert(NodeId::new(node_id), status);
        }
        Ok(results)
    }

    async fn hydrate_run(&self, row: sqlx::postgres::PgRow) -> Result<RunRecord, StoreError> {
        let run_id_str: String = row.try_get("run_id").map_err(map_sqlx_err)?;
        let run_id = RunId::new(run_id_str);
        let workflow_name: String = row.try_get("workflow_name").map_err(map_sqlx_err)?;
        let workflow_id: String = row.try_get("workflow_id").map_err(map_sqlx_err)?;
        let status_str: String = row.try_get("status").map_err(map_sqlx_err)?;
        let idempotency_key: Option<String> =
            row.try_get("idempotency_key").map_err(map_sqlx_err)?;
        let input_context: Json<HashMap<String, serde_json::Value>> =
            row.try_get("input_context").map_err(map_sqlx_err)?;
        let context_snapshot: Json<HashMap<String, serde_json::Value>> =
            row.try_get("context_snapshot").map_err(map_sqlx_err)?;
        let total_duration_ms: i64 = row.try_get("total_duration_ms").map_err(map_sqlx_err)?;
        let error_message: Option<String> = row.try_get("error_message").map_err(map_sqlx_err)?;
        let created_at_ms: i64 = row.try_get("created_at_ms").map_err(map_sqlx_err)?;
        let updated_at_ms: i64 = row.try_get("updated_at_ms").map_err(map_sqlx_err)?;
        let finished_at_ms: Option<i64> = row.try_get("finished_at_ms").map_err(map_sqlx_err)?;

        let node_results = self.load_node_results(&run_id).await?;

        Ok(RunRecord {
            run_id,
            workflow_name,
            workflow_id,
            status: decode_run_status(&status_str)?,
            idempotency_key,
            input_context: input_context.0,
            context_snapshot: context_snapshot.0,
            node_results,
            total_duration_ms: u64::try_from(total_duration_ms).unwrap_or(0),
            error_message,
            created_at_ms: u64::try_from(created_at_ms).unwrap_or(0),
            updated_at_ms: u64::try_from(updated_at_ms).unwrap_or(0),
            finished_at_ms: finished_at_ms.and_then(|v| u64::try_from(v).ok()),
        })
    }
}

impl StateStore for PostgresStateStore {
    fn create_run<'a>(&'a self, record: &'a RunRecord) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            sqlx::query(
                r#"
                INSERT INTO workflow_runs (
                    run_id, workflow_name, workflow_id, status, idempotency_key,
                    input_context, context_snapshot, total_duration_ms, error_message,
                    created_at_ms, updated_at_ms, finished_at_ms
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                "#,
            )
            .bind(record.run_id.as_str())
            .bind(&record.workflow_name)
            .bind(&record.workflow_id)
            .bind(record.status.as_str())
            .bind(&record.idempotency_key)
            .bind(Json(&record.input_context))
            .bind(Json(&record.context_snapshot))
            .bind(i64::try_from(record.total_duration_ms).unwrap_or(i64::MAX))
            .bind(&record.error_message)
            .bind(i64::try_from(record.created_at_ms).unwrap_or(i64::MAX))
            .bind(i64::try_from(record.updated_at_ms).unwrap_or(i64::MAX))
            .bind(
                record
                    .finished_at_ms
                    .map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
            )
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err)?;

            Ok(())
        })
    }

    fn get_run<'a>(&'a self, run_id: &'a RunId) -> StoreFuture<'a, Option<RunRecord>> {
        Box::pin(async move {
            let row = sqlx::query(
                r#"
                SELECT run_id, workflow_name, workflow_id, status, idempotency_key,
                       input_context, context_snapshot, total_duration_ms, error_message,
                       created_at_ms, updated_at_ms, finished_at_ms
                FROM workflow_runs
                WHERE run_id = $1
                "#,
            )
            .bind(run_id.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(map_sqlx_err)?;

            match row {
                Some(r) => Ok(Some(self.hydrate_run(r).await?)),
                None => Ok(None),
            }
        })
    }

    fn find_by_idempotency_key<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<RunRecord>> {
        Box::pin(async move {
            let row = sqlx::query(
                r#"
                SELECT run_id, workflow_name, workflow_id, status, idempotency_key,
                       input_context, context_snapshot, total_duration_ms, error_message,
                       created_at_ms, updated_at_ms, finished_at_ms
                FROM workflow_runs
                WHERE idempotency_key = $1
                "#,
            )
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(map_sqlx_err)?;

            match row {
                Some(r) => Ok(Some(self.hydrate_run(r).await?)),
                None => Ok(None),
            }
        })
    }

    fn list_runs<'a>(&'a self, filter: RunFilter) -> StoreFuture<'a, Vec<RunRecord>> {
        Box::pin(async move {
            let mut qb: QueryBuilder<'_, sqlx::Postgres> = QueryBuilder::new(
                "SELECT run_id, workflow_name, workflow_id, status, idempotency_key, \
                        input_context, context_snapshot, total_duration_ms, error_message, \
                        created_at_ms, updated_at_ms, finished_at_ms \
                 FROM workflow_runs WHERE 1=1",
            );

            if let Some(ref wf) = filter.workflow_name {
                qb.push(" AND workflow_name = ").push_bind(wf);
            }
            if let Some(st) = filter.status {
                qb.push(" AND status = ").push_bind(st.as_str());
            }
            qb.push(" ORDER BY created_at_ms DESC, run_id DESC");
            if let Some(limit) = filter.limit {
                qb.push(" LIMIT ")
                    .push_bind(i64::try_from(limit).unwrap_or(i64::MAX));
            }
            if let Some(offset) = filter.offset {
                qb.push(" OFFSET ")
                    .push_bind(i64::try_from(offset).unwrap_or(i64::MAX));
            }

            let rows = qb
                .build()
                .fetch_all(&self.pool)
                .await
                .map_err(map_sqlx_err)?;

            let mut records = Vec::with_capacity(rows.len());
            for row in rows {
                records.push(self.hydrate_run(row).await?);
            }
            Ok(records)
        })
    }

    fn update_run_status<'a>(
        &'a self,
        run_id: &'a RunId,
        status: RunStatus,
        error_message: Option<&'a str>,
    ) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let now = i64::try_from(now_epoch_ms()).unwrap_or(i64::MAX);
            let finished = if status.is_terminal() {
                Some(now)
            } else {
                None
            };

            let res = sqlx::query(
                r#"
                UPDATE workflow_runs
                SET status = $2,
                    error_message = CASE WHEN $3::text IS NOT NULL THEN $3 ELSE error_message END,
                    updated_at_ms = $4,
                    finished_at_ms = $5
                WHERE run_id = $1
                "#,
            )
            .bind(run_id.as_str())
            .bind(status.as_str())
            .bind(error_message)
            .bind(now)
            .bind(finished)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err)?;

            if res.rows_affected() == 0 {
                return Err(StoreError::NotFound {
                    run_id: run_id.clone(),
                });
            }
            Ok(())
        })
    }

    fn save_node_status<'a>(
        &'a self,
        run_id: &'a RunId,
        node_id: &'a NodeId,
        status: &'a NodeStatus,
        context_delta: Option<&'a HashMap<String, serde_json::Value>>,
    ) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let now = i64::try_from(now_epoch_ms()).unwrap_or(i64::MAX);
            let (st_name, attempts, duration_ms, error, skip_reason) = encode_node_status(status);

            let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;

            sqlx::query(
                r#"
                INSERT INTO run_node_states (
                    run_id, node_id, status, attempts, duration_ms, error, skip_reason, updated_at_ms
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (run_id, node_id) DO UPDATE SET
                    status = EXCLUDED.status,
                    attempts = EXCLUDED.attempts,
                    duration_ms = EXCLUDED.duration_ms,
                    error = EXCLUDED.error,
                    skip_reason = EXCLUDED.skip_reason,
                    updated_at_ms = EXCLUDED.updated_at_ms
                "#,
            )
            .bind(run_id.as_str())
            .bind(node_id.as_str())
            .bind(st_name)
            .bind(attempts)
            .bind(duration_ms)
            .bind(error)
            .bind(skip_reason)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;

            let updated = if let Some(delta) = context_delta.filter(|d| !d.is_empty()) {
                sqlx::query(
                    "UPDATE workflow_runs \
                     SET context_snapshot = context_snapshot || $2::jsonb, \
                         updated_at_ms = $3 \
                     WHERE run_id = $1",
                )
                .bind(run_id.as_str())
                .bind(Json(delta))
                .bind(now)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?
            } else {
                sqlx::query("UPDATE workflow_runs SET updated_at_ms = $2 WHERE run_id = $1")
                    .bind(run_id.as_str())
                    .bind(now)
                    .execute(&mut *tx)
                    .await
                    .map_err(map_sqlx_err)?
            };

            if updated.rows_affected() == 0 {
                return Err(StoreError::NotFound {
                    run_id: run_id.clone(),
                });
            }

            tx.commit().await.map_err(map_sqlx_err)?;
            Ok(())
        })
    }

    fn finish_run<'a>(
        &'a self,
        run_id: &'a RunId,
        status: RunStatus,
        report: &'a ExecutionReport,
        context_snapshot: &'a HashMap<String, serde_json::Value>,
        error_message: Option<&'a str>,
    ) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let now = i64::try_from(now_epoch_ms()).unwrap_or(i64::MAX);
            let mut tx = self.pool.begin().await.map_err(map_sqlx_err)?;

            let res = sqlx::query(
                r#"
                UPDATE workflow_runs
                SET status = $2,
                    total_duration_ms = $3,
                    context_snapshot = $4,
                    error_message = $5,
                    updated_at_ms = $6,
                    finished_at_ms = $6
                WHERE run_id = $1
                "#,
            )
            .bind(run_id.as_str())
            .bind(status.as_str())
            .bind(i64::try_from(report.total_duration_ms).unwrap_or(i64::MAX))
            .bind(Json(context_snapshot))
            .bind(error_message)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;

            if res.rows_affected() == 0 {
                return Err(StoreError::NotFound {
                    run_id: run_id.clone(),
                });
            }

            for (node_id, node_status) in &report.node_results {
                let (st_name, attempts, duration_ms, error, skip_reason) =
                    encode_node_status(node_status);
                sqlx::query(
                    r#"
                    INSERT INTO run_node_states (
                        run_id, node_id, status, attempts, duration_ms, error, skip_reason, updated_at_ms
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                    ON CONFLICT (run_id, node_id) DO UPDATE SET
                        status = EXCLUDED.status,
                        attempts = EXCLUDED.attempts,
                        duration_ms = EXCLUDED.duration_ms,
                        error = EXCLUDED.error,
                        skip_reason = EXCLUDED.skip_reason,
                        updated_at_ms = EXCLUDED.updated_at_ms
                    "#,
                )
                .bind(run_id.as_str())
                .bind(node_id.as_str())
                .bind(st_name)
                .bind(attempts)
                .bind(duration_ms)
                .bind(error)
                .bind(skip_reason)
                .bind(now)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
            }

            tx.commit().await.map_err(map_sqlx_err)?;
            Ok(())
        })
    }

    fn enqueue_job<'a>(&'a self, run_id: &'a RunId, workflow_name: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let now = i64::try_from(now_epoch_ms()).unwrap_or(i64::MAX);
            sqlx::query(
                r#"
                INSERT INTO job_queue (run_id, workflow_name, available_at, locked_by, locked_at, attempts)
                VALUES ($1, $2, $3, NULL, NULL, 0)
                ON CONFLICT (run_id) DO UPDATE SET
                    available_at = EXCLUDED.available_at,
                    locked_by = NULL,
                    locked_at = NULL
                "#,
            )
            .bind(run_id.as_str())
            .bind(workflow_name)
            .bind(now)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err)?;
            Ok(())
        })
    }

    fn claim_next_job<'a>(&'a self, worker_id: &'a str) -> StoreFuture<'a, Option<QueuedJob>> {
        Box::pin(async move {
            let now = i64::try_from(now_epoch_ms()).unwrap_or(i64::MAX);
            let row = sqlx::query(
                r#"
                WITH next_job AS (
                    SELECT run_id
                    FROM job_queue
                    WHERE locked_by IS NULL AND available_at <= $2
                    ORDER BY available_at ASC, run_id ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE job_queue q
                SET locked_by = $1,
                    locked_at = $2,
                    attempts = q.attempts + 1
                FROM next_job
                WHERE q.run_id = next_job.run_id
                RETURNING q.run_id, q.workflow_name, q.available_at, q.locked_by, q.locked_at, q.attempts
                "#,
            )
            .bind(worker_id)
            .bind(now)
            .fetch_optional(&self.pool)
            .await
            .map_err(map_sqlx_err)?;

            match row {
                Some(r) => {
                    let run_id: String = r.try_get("run_id").map_err(map_sqlx_err)?;
                    let workflow_name: String = r.try_get("workflow_name").map_err(map_sqlx_err)?;
                    let available_at: i64 = r.try_get("available_at").map_err(map_sqlx_err)?;
                    let locked_by: Option<String> = r.try_get("locked_by").map_err(map_sqlx_err)?;
                    let locked_at: Option<i64> = r.try_get("locked_at").map_err(map_sqlx_err)?;
                    let attempts: i32 = r.try_get("attempts").map_err(map_sqlx_err)?;
                    Ok(Some(QueuedJob {
                        run_id: RunId::new(run_id),
                        workflow_name,
                        available_at_ms: u64::try_from(available_at).unwrap_or(0),
                        locked_by,
                        locked_at_ms: locked_at.and_then(|v| u64::try_from(v).ok()),
                        attempts: u32::try_from(attempts).unwrap_or(0),
                    }))
                }
                None => Ok(None),
            }
        })
    }

    fn complete_job<'a>(&'a self, run_id: &'a RunId) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            sqlx::query("DELETE FROM job_queue WHERE run_id = $1")
                .bind(run_id.as_str())
                .execute(&self.pool)
                .await
                .map_err(map_sqlx_err)?;
            Ok(())
        })
    }

    fn requeue_stale_jobs<'a>(&'a self, stale_before_ms: u64) -> StoreFuture<'a, u64> {
        Box::pin(async move {
            let cutoff = i64::try_from(stale_before_ms).unwrap_or(i64::MAX);
            let res = sqlx::query(
                r#"
                UPDATE job_queue
                SET locked_by = NULL, locked_at = NULL
                WHERE locked_by IS NOT NULL AND locked_at < $1
                "#,
            )
            .bind(cutoff)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err)?;
            Ok(res.rows_affected())
        })
    }

    fn get_watermark<'a>(
        &'a self,
        workflow_name: &'a str,
        cursor_key: &'a str,
    ) -> StoreFuture<'a, Option<Watermark>> {
        Box::pin(async move {
            let row = sqlx::query(
                r#"
                SELECT workflow_name, cursor_key, cursor_value, updated_at_ms
                FROM workflow_watermarks
                WHERE workflow_name = $1 AND cursor_key = $2
                "#,
            )
            .bind(workflow_name)
            .bind(cursor_key)
            .fetch_optional(&self.pool)
            .await
            .map_err(map_sqlx_err)?;

            match row {
                Some(r) => Ok(Some(Watermark {
                    workflow_name: r.try_get("workflow_name").map_err(map_sqlx_err)?,
                    cursor_key: r.try_get("cursor_key").map_err(map_sqlx_err)?,
                    cursor_value: r.try_get("cursor_value").map_err(map_sqlx_err)?,
                    updated_at_ms: u64::try_from(
                        r.try_get::<i64, _>("updated_at_ms").map_err(map_sqlx_err)?,
                    )
                    .unwrap_or(0),
                })),
                None => Ok(None),
            }
        })
    }

    fn set_watermark<'a>(
        &'a self,
        workflow_name: &'a str,
        cursor_key: &'a str,
        cursor_value: &'a str,
    ) -> StoreFuture<'a, Watermark> {
        Box::pin(async move {
            let now = now_epoch_ms();
            let now_i64 = i64::try_from(now).unwrap_or(i64::MAX);
            sqlx::query(
                r#"
                INSERT INTO workflow_watermarks (workflow_name, cursor_key, cursor_value, updated_at_ms)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (workflow_name, cursor_key) DO UPDATE SET
                    cursor_value = EXCLUDED.cursor_value,
                    updated_at_ms = EXCLUDED.updated_at_ms
                "#,
            )
            .bind(workflow_name)
            .bind(cursor_key)
            .bind(cursor_value)
            .bind(now_i64)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err)?;

            Ok(Watermark {
                workflow_name: workflow_name.to_string(),
                cursor_key: cursor_key.to_string(),
                cursor_value: cursor_value.to_string(),
                updated_at_ms: now,
            })
        })
    }

    fn list_watermarks<'a>(&'a self, workflow_name: &'a str) -> StoreFuture<'a, Vec<Watermark>> {
        Box::pin(async move {
            let rows = sqlx::query(
                r#"
                SELECT workflow_name, cursor_key, cursor_value, updated_at_ms
                FROM workflow_watermarks
                WHERE workflow_name = $1
                ORDER BY cursor_key ASC
                "#,
            )
            .bind(workflow_name)
            .fetch_all(&self.pool)
            .await
            .map_err(map_sqlx_err)?;

            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push(Watermark {
                    workflow_name: r.try_get("workflow_name").map_err(map_sqlx_err)?,
                    cursor_key: r.try_get("cursor_key").map_err(map_sqlx_err)?,
                    cursor_value: r.try_get("cursor_value").map_err(map_sqlx_err)?,
                    updated_at_ms: u64::try_from(
                        r.try_get::<i64, _>("updated_at_ms").map_err(map_sqlx_err)?,
                    )
                    .unwrap_or(0),
                });
            }
            Ok(out)
        })
    }
}

fn encode_node_status(status: &NodeStatus) -> (&'static str, i32, i64, Option<&str>, Option<&str>) {
    match status {
        NodeStatus::Succeeded {
            attempts,
            duration_ms,
        } => (
            "succeeded",
            i32::try_from(*attempts).unwrap_or(i32::MAX),
            i64::try_from(*duration_ms).unwrap_or(i64::MAX),
            None,
            None,
        ),
        NodeStatus::Failed {
            error,
            attempts,
            duration_ms,
        } => (
            "failed",
            i32::try_from(*attempts).unwrap_or(i32::MAX),
            i64::try_from(*duration_ms).unwrap_or(i64::MAX),
            Some(error.as_str()),
            None,
        ),
        NodeStatus::Skipped { reason } => ("skipped", 0, 0, None, Some(reason.as_str())),
        NodeStatus::Cancelled {
            attempts,
            duration_ms,
        } => (
            "cancelled",
            i32::try_from(*attempts).unwrap_or(i32::MAX),
            i64::try_from(*duration_ms).unwrap_or(i64::MAX),
            None,
            None,
        ),
    }
}

fn decode_node_status(
    status: &str,
    attempts: u32,
    duration_ms: u64,
    error: Option<String>,
    skip_reason: Option<String>,
) -> Result<NodeStatus, StoreError> {
    match status {
        "succeeded" => Ok(NodeStatus::Succeeded {
            attempts,
            duration_ms,
        }),
        "failed" => Ok(NodeStatus::Failed {
            error: error.unwrap_or_default(),
            attempts,
            duration_ms,
        }),
        "skipped" => Ok(NodeStatus::Skipped {
            reason: skip_reason.unwrap_or_default(),
        }),
        "cancelled" => Ok(NodeStatus::Cancelled {
            attempts,
            duration_ms,
        }),
        other => Err(StoreError::Serialization {
            message: format!("Unknown node status '{other}'"),
        }),
    }
}

fn decode_run_status(status: &str) -> Result<RunStatus, StoreError> {
    match status {
        "pending" => Ok(RunStatus::Pending),
        "running" => Ok(RunStatus::Running),
        "succeeded" => Ok(RunStatus::Succeeded),
        "failed" => Ok(RunStatus::Failed),
        "cancelled" => Ok(RunStatus::Cancelled),
        "timed_out" => Ok(RunStatus::TimedOut),
        other => Err(StoreError::Serialization {
            message: format!("Unknown run status '{other}'"),
        }),
    }
}

fn map_sqlx_err(err: sqlx::Error) -> StoreError {
    if let sqlx::Error::Database(ref db_err) = err {
        if db_err.code().as_deref() == Some("23505") {
            return StoreError::Conflict {
                message: db_err.message().to_string(),
            };
        }
        if db_err.code().as_deref() == Some("23503") {
            return StoreError::Backend {
                message: format!("Foreign key violation: {}", db_err.message()),
            };
        }
    }
    StoreError::Backend {
        message: err.to_string(),
    }
}
