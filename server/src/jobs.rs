use crate::config::ServerConfig;
use agrafal_engine::{
    Checkpoint, Context, ExecutionError, ExecutionEvent, ExecutionObserver, ExecutionOptions,
    ExecutionReport, NodeStatus, RunId, RunStatus, WorkflowOutcome,
};
use agrafal_store::{
    CheckpointingObserver, RunFilter, RunRecord, StateStore, StoreError, Watermark,
};
use agrafal_workflows::WorkflowRegistry;
use dashmap::DashMap;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, broadcast};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

const BROADCAST_CAPACITY: usize = 128;
const CHECKPOINT_QUEUE_CAPACITY: usize = 256;

/// Errors returned by [`JobManager`] operations.
#[derive(Debug)]
pub enum JobError {
    WorkflowNotFound(String),
    RunNotFound(RunId),
    Conflict(String),
    ShuttingDown,
    Store(StoreError),
}

impl From<StoreError> for JobError {
    fn from(err: StoreError) -> Self {
        match err {
            StoreError::NotFound { run_id } => JobError::RunNotFound(run_id),
            StoreError::Conflict { message } => JobError::Conflict(message),
            other => JobError::Store(other),
        }
    }
}

/// Outcome of submitting a workflow run.
pub struct SubmitOutcome {
    pub record: RunRecord,
    pub idempotent_replay: bool,
}

/// Subscription source for SSE event streaming.
pub enum EventSubscription {
    Live {
        rx: broadcast::Receiver<ExecutionEvent>,
    },
    AlreadyFinished {
        terminal_event: ExecutionEvent,
    },
}

struct ActiveRunHandle {
    cancel_token: CancellationToken,
    events_tx: broadcast::Sender<ExecutionEvent>,
}

#[derive(Clone)]
struct BroadcastObserver {
    tx: broadcast::Sender<ExecutionEvent>,
}

impl ExecutionObserver for BroadcastObserver {
    fn on_event(&self, event: &ExecutionEvent) {
        let _ = self.tx.send(event.clone());
    }
}

/// Bounded asynchronous workflow runner managing background DAG execution,
/// persistence checkpointing, live SSE event broadcasting, cancellation, and resumption.
#[derive(Clone)]
pub struct JobManager {
    registry: Arc<WorkflowRegistry>,
    store: Arc<dyn StateStore>,
    config: ServerConfig,
    worker_pool: Arc<Semaphore>,
    active_runs: Arc<DashMap<RunId, ActiveRunHandle>>,
    shutdown_token: CancellationToken,
}

impl JobManager {
    pub fn new(
        registry: Arc<WorkflowRegistry>,
        store: Arc<dyn StateStore>,
        config: ServerConfig,
    ) -> Self {
        let pool_size = config.max_concurrent_runs.get();
        Self {
            registry,
            store,
            config,
            worker_pool: Arc::new(Semaphore::new(pool_size)),
            active_runs: Arc::new(DashMap::new()),
            shutdown_token: CancellationToken::new(),
        }
    }

    pub fn registry(&self) -> &WorkflowRegistry {
        &self.registry
    }

    pub fn active_run_count(&self) -> usize {
        self.active_runs.len()
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown_token.clone()
    }

    /// Startup crash recovery: releases any stale job leases and resumes or restarts
    /// orphaned `Running` / `Pending` runs persisted prior to an unexpected restart.
    pub async fn recover_incomplete_runs(&self) -> Result<usize, JobError> {
        let requeued = self.store.requeue_stale_jobs(u64::MAX).await?;
        if requeued > 0 {
            info!(requeued, "Released stale job_queue leases on startup");
        }

        let mut recovered = 0usize;
        for status in [RunStatus::Running, RunStatus::Pending] {
            let orphaned = self
                .store
                .list_runs(RunFilter {
                    workflow_name: None,
                    status: Some(status),
                    limit: Some(500),
                    offset: None,
                })
                .await?;

            for record in orphaned {
                if self.active_runs.contains_key(&record.run_id) {
                    continue;
                }
                if self.registry.get_workflow(&record.workflow_name).is_none() {
                    warn!(
                        run_id = %record.run_id,
                        workflow = %record.workflow_name,
                        "Orphaned run references unknown workflow; marking Failed"
                    );
                    let _ = self
                        .store
                        .update_run_status(
                            &record.run_id,
                            RunStatus::Failed,
                            Some("Workflow no longer registered during startup recovery"),
                        )
                        .await;
                    let _ = self.store.complete_job(&record.run_id).await;
                    continue;
                }

                let checkpoint = if record.node_results.is_empty() {
                    None
                } else {
                    Some(record.to_checkpoint())
                };
                let initial_input = if checkpoint.is_some() {
                    HashMap::new()
                } else {
                    record.input_context.clone()
                };

                self.store
                    .update_run_status(&record.run_id, RunStatus::Pending, None)
                    .await?;
                self.store
                    .enqueue_job(&record.run_id, &record.workflow_name)
                    .await?;

                info!(
                    run_id = %record.run_id,
                    workflow = %record.workflow_name,
                    has_checkpoint = checkpoint.is_some(),
                    "Recovering orphaned workflow run"
                );
                self.spawn_run_task(
                    record.run_id,
                    record.workflow_name,
                    initial_input,
                    checkpoint,
                );
                recovered += 1;
            }
        }

        Ok(recovered)
    }

    /// Submits a new asynchronous workflow run, honoring optional `idempotency_key`.
    pub async fn submit_run(
        &self,
        workflow_name: &str,
        input: HashMap<String, serde_json::Value>,
        idempotency_key: Option<String>,
    ) -> Result<SubmitOutcome, JobError> {
        if self.shutdown_token.is_cancelled() {
            return Err(JobError::ShuttingDown);
        }

        let Some(graph) = self.registry.get_workflow(workflow_name) else {
            return Err(JobError::WorkflowNotFound(workflow_name.to_string()));
        };

        if let Some(ref key) = idempotency_key
            && let Some(existing) = self.store.find_by_idempotency_key(key).await?
        {
            return Ok(SubmitOutcome {
                record: existing,
                idempotent_replay: true,
            });
        }

        let run_id = RunId::generate();
        let record = RunRecord::new(
            run_id.clone(),
            workflow_name,
            graph.id(),
            input.clone(),
            idempotency_key,
        );
        self.store.create_run(&record).await?;
        self.store.enqueue_job(&run_id, workflow_name).await?;

        self.spawn_run_task(run_id, workflow_name.to_string(), input, None);

        Ok(SubmitOutcome {
            record,
            idempotent_replay: false,
        })
    }

    /// Loads a persisted run record by its [`RunId`].
    pub async fn get_run(&self, run_id: &RunId) -> Result<Option<RunRecord>, JobError> {
        Ok(self.store.get_run(run_id).await?)
    }

    /// Lists persisted workflow runs matching `filter`.
    pub async fn list_runs(&self, filter: RunFilter) -> Result<Vec<RunRecord>, JobError> {
        Ok(self.store.list_runs(filter).await?)
    }

    /// Lists incremental ingestion watermarks for `workflow_name`.
    pub async fn list_watermarks(&self, workflow_name: &str) -> Result<Vec<Watermark>, JobError> {
        if self.registry.get_workflow(workflow_name).is_none() {
            return Err(JobError::WorkflowNotFound(workflow_name.to_string()));
        }
        Ok(self.store.list_watermarks(workflow_name).await?)
    }

    /// Sets or updates an incremental ingestion watermark cursor.
    pub async fn set_watermark(
        &self,
        workflow_name: &str,
        cursor_key: &str,
        cursor_value: &str,
    ) -> Result<Watermark, JobError> {
        if self.registry.get_workflow(workflow_name).is_none() {
            return Err(JobError::WorkflowNotFound(workflow_name.to_string()));
        }
        Ok(self
            .store
            .set_watermark(workflow_name, cursor_key, cursor_value)
            .await?)
    }

    /// Requests cancellation of an active or queued workflow run.
    pub async fn cancel_run(&self, run_id: &RunId) -> Result<RunRecord, JobError> {
        if let Some(handle) = self.active_runs.get(run_id) {
            handle.cancel_token.cancel();
            drop(handle);

            let record = self
                .store
                .get_run(run_id)
                .await?
                .ok_or_else(|| JobError::RunNotFound(run_id.clone()))?;
            return Ok(record);
        }

        let record = self
            .store
            .get_run(run_id)
            .await?
            .ok_or_else(|| JobError::RunNotFound(run_id.clone()))?;

        if record.status.is_terminal() {
            return Err(JobError::Conflict(format!(
                "Run '{}' is already in terminal state '{}'",
                run_id, record.status
            )));
        }

        self.store
            .update_run_status(run_id, RunStatus::Cancelled, Some("Cancelled by request"))
            .await?;
        self.store.complete_job(run_id).await?;

        let updated = self
            .store
            .get_run(run_id)
            .await?
            .ok_or_else(|| JobError::RunNotFound(run_id.clone()))?;
        Ok(updated)
    }

    /// Resumes a previously failed, cancelled, or timed-out run from its persisted checkpoint,
    /// optionally applying `context_overrides`.
    pub async fn resume_run(
        &self,
        run_id: &RunId,
        context_overrides: HashMap<String, serde_json::Value>,
    ) -> Result<RunRecord, JobError> {
        if self.shutdown_token.is_cancelled() {
            return Err(JobError::ShuttingDown);
        }

        if self.active_runs.contains_key(run_id) {
            return Err(JobError::Conflict(format!(
                "Run '{run_id}' is currently executing"
            )));
        }

        let record = self
            .store
            .get_run(run_id)
            .await?
            .ok_or_else(|| JobError::RunNotFound(run_id.clone()))?;

        let checkpoint = record.to_checkpoint();
        if !checkpoint.is_resumable() {
            return Err(JobError::Conflict(format!(
                "Run '{run_id}' already succeeded and cannot be resumed"
            )));
        }

        if self.registry.get_workflow(&record.workflow_name).is_none() {
            return Err(JobError::WorkflowNotFound(record.workflow_name.clone()));
        }

        self.store
            .update_run_status(run_id, RunStatus::Pending, None)
            .await?;
        self.store
            .enqueue_job(run_id, &record.workflow_name)
            .await?;

        self.spawn_run_task(
            run_id.clone(),
            record.workflow_name.clone(),
            context_overrides,
            Some(checkpoint),
        );

        let updated = self
            .store
            .get_run(run_id)
            .await?
            .unwrap_or(record);
        Ok(updated)
    }

    /// Subscribes to live [`ExecutionEvent`]s for a run, or returns its terminal summary event
    /// if the run already completed.
    pub async fn subscribe(&self, run_id: &RunId) -> Result<EventSubscription, JobError> {
        if let Some(handle) = self.active_runs.get(run_id) {
            return Ok(EventSubscription::Live {
                rx: handle.events_tx.subscribe(),
            });
        }

        let record = self
            .store
            .get_run(run_id)
            .await?
            .ok_or_else(|| JobError::RunNotFound(run_id.clone()))?;

        let outcome = match record.status {
            RunStatus::Succeeded => WorkflowOutcome::Succeeded,
            RunStatus::Cancelled => WorkflowOutcome::Cancelled,
            RunStatus::TimedOut => WorkflowOutcome::TimedOut,
            _ => WorkflowOutcome::Failed,
        };

        let succeeded_nodes = record
            .node_results
            .values()
            .filter(|s| matches!(s, NodeStatus::Succeeded { .. }))
            .count();
        let failed_nodes = record
            .node_results
            .values()
            .filter(|s| matches!(s, NodeStatus::Failed { .. }))
            .count();
        let skipped_nodes = record
            .node_results
            .values()
            .filter(|s| matches!(s, NodeStatus::Skipped { .. }))
            .count();
        let cancelled_nodes = record
            .node_results
            .values()
            .filter(|s| matches!(s, NodeStatus::Cancelled { .. }))
            .count();

        Ok(EventSubscription::AlreadyFinished {
            terminal_event: ExecutionEvent::WorkflowCompleted {
                workflow_id: record.workflow_id,
                outcome,
                total_nodes: record.node_results.len(),
                duration_ms: record.total_duration_ms,
                succeeded_nodes,
                failed_nodes,
                skipped_nodes,
                cancelled_nodes,
            },
        })
    }

    /// Signals graceful shutdown, cancelling active runs and waiting up to the configured grace
    /// period for background tasks to flush their checkpoints and exit.
    pub async fn shutdown(&self) {
        self.shutdown_token.cancel();
        let deadline = tokio::time::Instant::now() + self.config.shutdown_grace_period;
        while !self.active_runs.is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        if !self.active_runs.is_empty() {
            warn!(
                remaining = self.active_runs.len(),
                "Graceful shutdown deadline reached with active runs remaining"
            );
        } else {
            info!("All background workflow runs drained cleanly");
        }
    }

    fn spawn_run_task(
        &self,
        run_id: RunId,
        workflow_name: String,
        input_or_overrides: HashMap<String, serde_json::Value>,
        checkpoint: Option<Checkpoint>,
    ) {
        let cancel_token = self.shutdown_token.child_token();
        let (events_tx, _) = broadcast::channel(BROADCAST_CAPACITY);

        self.active_runs.insert(
            run_id.clone(),
            ActiveRunHandle {
                cancel_token: cancel_token.clone(),
                events_tx: events_tx.clone(),
            },
        );

        let registry = Arc::clone(&self.registry);
        let store = Arc::clone(&self.store);
        let worker_pool = Arc::clone(&self.worker_pool);
        let active_runs = Arc::clone(&self.active_runs);
        let config = self.config.clone();

        tokio::spawn(async move {
            // 1. Acquire a slot in the bounded workflow worker pool while respecting cancellation
            let permit = tokio::select! {
                biased;
                _ = cancel_token.cancelled() => {
                    let empty_report = ExecutionReport::default();
                    let _ = store.finish_run(
                        &run_id,
                        RunStatus::Cancelled,
                        &empty_report,
                        &input_or_overrides,
                        Some("Cancelled before starting execution"),
                    ).await;
                    let _ = store.complete_job(&run_id).await;
                    let _ = events_tx.send(ExecutionEvent::WorkflowCompleted {
                        workflow_id: workflow_name.clone(),
                        outcome: WorkflowOutcome::Cancelled,
                        total_nodes: 0,
                        duration_ms: 0,
                        succeeded_nodes: 0,
                        failed_nodes: 0,
                        skipped_nodes: 0,
                        cancelled_nodes: 0,
                    });
                    active_runs.remove(&run_id);
                    return;
                }
                acq = worker_pool.acquire_owned() => match acq {
                    Ok(p) => p,
                    Err(_) => {
                        active_runs.remove(&run_id);
                        return;
                    }
                }
            };

            let Some(graph) = registry.get_workflow(&workflow_name) else {
                let _ = store
                    .update_run_status(
                        &run_id,
                        RunStatus::Failed,
                        Some("Workflow no longer registered"),
                    )
                    .await;
                let _ = store.complete_job(&run_id).await;
                drop(permit);
                active_runs.remove(&run_id);
                return;
            };

            let ctx = Context::from_map_with_token(input_or_overrides, cancel_token.clone());
            let checkpointer = CheckpointingObserver::new(
                run_id.clone(),
                ctx.clone(),
                Arc::clone(&store),
                CHECKPOINT_QUEUE_CAPACITY,
            );
            let broadcaster = BroadcastObserver {
                tx: events_tx.clone(),
            };

            let mut options = ExecutionOptions::new()
                .with_timeout(config.default_timeout)
                .with_observer(checkpointer.clone())
                .with_observer(broadcaster);
            if let Some(conc) = config.max_concurrency {
                options = options.with_max_concurrency(conc);
            }

            let exec_result = match checkpoint {
                Some(cp) => graph.resume_with_context(cp, ctx.clone(), options).await,
                None => graph.execute(ctx.clone(), options).await,
            };

            // Flush all per-node checkpoint writes before committing terminal run state
            let _ = checkpointer.shutdown().await;

            let final_snapshot = ctx.snapshot();
            match exec_result {
                Ok(report) => {
                    let (status, err_msg) = if report.is_success() {
                        (RunStatus::Succeeded, None)
                    } else {
                        let first_err = report
                            .failed_nodes()
                            .into_iter()
                            .next()
                            .map(|(id, e)| format!("Node '{id}' failed: {e}"));
                        (RunStatus::Failed, first_err)
                    };
                    let _ = store
                        .finish_run(
                            &run_id,
                            status,
                            &report,
                            &final_snapshot,
                            err_msg.as_deref(),
                        )
                        .await;
                }
                Err(err) => {
                    let status = match err {
                        ExecutionError::Cancelled { .. } => RunStatus::Cancelled,
                        ExecutionError::TimedOut { .. } => RunStatus::TimedOut,
                        _ => RunStatus::Failed,
                    };
                    let err_text = err.to_string();
                    let report = err.report().cloned().unwrap_or_default();
                    let _ = store
                        .finish_run(&run_id, status, &report, &final_snapshot, Some(&err_text))
                        .await;
                }
            }

            let _ = store.complete_job(&run_id).await;
            drop(permit);
            active_runs.remove(&run_id);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agrafal_engine::Graph;
    use agrafal_store::InMemoryStateStore;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[tokio::test]
    async fn test_startup_crash_recovery_resumes_orphaned_running_run() {
        let step1_runs = Arc::new(AtomicU32::new(0));
        let step1_clone = Arc::clone(&step1_runs);

        let mut graph = Graph::new("RECOVER-WF");
        graph
            .node("step1")
            .run_sync(move |ctx| {
                step1_clone.fetch_add(1, Ordering::SeqCst);
                ctx.set("v", 10u32);
                Ok(())
            })
            .unwrap();
        graph
            .node("step2")
            .after("step1")
            .run_sync(|ctx| {
                let v: u32 = ctx.get("v").unwrap_or(0);
                ctx.set("out", v + 5);
                Ok(())
            })
            .unwrap();

        let mut registry = WorkflowRegistry::default();
        registry.register("recover_wf", graph).unwrap();

        // Simulate a crashed process that left a Running run with step1 already checkpointed
        let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
        let run_id = RunId::generate();
        let mut record = RunRecord::new(run_id.clone(), "recover_wf", "RECOVER-WF", HashMap::new(), None);
        record.status = RunStatus::Running;
        record.context_snapshot.insert("v".to_string(), serde_json::json!(10));
        record.node_results.insert(
            "step1".into(),
            NodeStatus::Succeeded {
                attempts: 1,
                duration_ms: 2,
            },
        );
        store.create_run(&record).await.unwrap();
        store.enqueue_job(&run_id, "recover_wf").await.unwrap();
        let _ = store.claim_next_job("dead-worker-1").await.unwrap();

        let manager = JobManager::new(Arc::new(registry), Arc::clone(&store), ServerConfig::default());
        let recovered = manager.recover_incomplete_runs().await.unwrap();
        assert_eq!(recovered, 1);

        // Wait for recovered run to finish
        for _ in 0..100 {
            let current = store.get_run(&run_id).await.unwrap().unwrap();
            if current.status == RunStatus::Succeeded {
                assert_eq!(current.context_snapshot.get("out"), Some(&serde_json::json!(15)));
                assert_eq!(step1_runs.load(Ordering::SeqCst), 0, "step1 must not re-run");
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("Recovered run did not reach Succeeded in time");
    }
}
