use crate::error::StoreError;
use crate::models::{QueuedJob, RunFilter, RunRecord, Watermark};
use agrafal_engine::{Checkpoint, ExecutionReport, NodeId, NodeStatus, RunId, RunStatus};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;

/// Object-safe boxed future returned by [`StateStore`] methods.
pub type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, StoreError>> + Send + 'a>>;

/// Persistent backend abstraction for storing workflow runs, per-node checkpoints,
/// and durable job queue entries.
pub trait StateStore: Send + Sync + 'static {
    /// Persists a newly created run record. Fails with [`StoreError::Conflict`] if
    /// `run_id` or `idempotency_key` already exists.
    fn create_run<'a>(&'a self, record: &'a RunRecord) -> StoreFuture<'a, ()>;

    /// Loads a run record (including all node states) by its [`RunId`].
    fn get_run<'a>(&'a self, run_id: &'a RunId) -> StoreFuture<'a, Option<RunRecord>>;

    /// Looks up a previously created run by its idempotency key.
    fn find_by_idempotency_key<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<RunRecord>>;

    /// Lists workflow runs matching `filter`, ordered newest-first (`created_at_ms DESC`).
    fn list_runs<'a>(&'a self, filter: RunFilter) -> StoreFuture<'a, Vec<RunRecord>>;

    /// Updates a run's lifecycle status and optional error message.
    fn update_run_status<'a>(
        &'a self,
        run_id: &'a RunId,
        status: RunStatus,
        error_message: Option<&'a str>,
    ) -> StoreFuture<'a, ()>;

    /// Upserts a single node's execution status and merges `context_delta` (only changed keys)
    /// into the run's persisted context snapshot.
    fn save_node_status<'a>(
        &'a self,
        run_id: &'a RunId,
        node_id: &'a NodeId,
        status: &'a NodeStatus,
        context_delta: Option<&'a HashMap<String, serde_json::Value>>,
    ) -> StoreFuture<'a, ()>;

    /// Atomically persists a run's terminal status, final report, and context snapshot.
    fn finish_run<'a>(
        &'a self,
        run_id: &'a RunId,
        status: RunStatus,
        report: &'a ExecutionReport,
        context_snapshot: &'a HashMap<String, serde_json::Value>,
        error_message: Option<&'a str>,
    ) -> StoreFuture<'a, ()>;

    /// Loads a resumable [`Checkpoint`] for `run_id`, if the run exists.
    fn load_checkpoint<'a>(&'a self, run_id: &'a RunId) -> StoreFuture<'a, Option<Checkpoint>> {
        Box::pin(async move {
            let record = self.get_run(run_id).await?;
            Ok(record.map(|r| r.to_checkpoint()))
        })
    }

    /// Enqueues a run into the durable job queue for worker execution.
    fn enqueue_job<'a>(&'a self, run_id: &'a RunId, workflow_name: &'a str) -> StoreFuture<'a, ()>;

    /// Claims the next available queued job for `worker_id` (using `FOR UPDATE SKIP LOCKED` on Postgres).
    fn claim_next_job<'a>(&'a self, worker_id: &'a str) -> StoreFuture<'a, Option<QueuedJob>>;

    /// Removes a completed or cancelled job from the queue.
    fn complete_job<'a>(&'a self, run_id: &'a RunId) -> StoreFuture<'a, ()>;

    /// Releases locks on jobs whose `locked_at` timestamp is older than `stale_before_ms`
    /// so another worker can recover them. Returns the number of requeued jobs.
    fn requeue_stale_jobs<'a>(&'a self, stale_before_ms: u64) -> StoreFuture<'a, u64>;

    /// Reads an incremental ingestion watermark cursor for `(workflow_name, cursor_key)`.
    fn get_watermark<'a>(
        &'a self,
        workflow_name: &'a str,
        cursor_key: &'a str,
    ) -> StoreFuture<'a, Option<Watermark>>;

    /// Upserts an incremental ingestion watermark cursor for `(workflow_name, cursor_key)`.
    fn set_watermark<'a>(
        &'a self,
        workflow_name: &'a str,
        cursor_key: &'a str,
        cursor_value: &'a str,
    ) -> StoreFuture<'a, Watermark>;

    /// Lists all persisted watermark cursors for `workflow_name`.
    fn list_watermarks<'a>(&'a self, workflow_name: &'a str) -> StoreFuture<'a, Vec<Watermark>>;
}
