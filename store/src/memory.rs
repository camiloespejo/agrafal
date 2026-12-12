use crate::error::StoreError;
use crate::models::{QueuedJob, RunFilter, RunRecord, Watermark, now_epoch_ms};
use crate::traits::{StateStore, StoreFuture};
use agrafal_engine::{ExecutionReport, NodeId, NodeStatus, RunId, RunStatus};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

#[derive(Default)]
struct MemoryInner {
    runs: HashMap<RunId, RunRecord>,
    idempotency: HashMap<String, RunId>,
    queue: HashMap<RunId, QueuedJob>,
    watermarks: HashMap<(String, String), Watermark>,
}

/// Thread-safe in-memory [`StateStore`] for unit tests, local development, and ephemeral runs.
#[derive(Clone, Default)]
pub struct InMemoryStateStore {
    inner: Arc<RwLock<MemoryInner>>,
}

impl std::fmt::Debug for InMemoryStateStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("InMemoryStateStore")
            .field("runs_count", &guard.runs.len())
            .field("queued_jobs_count", &guard.queue.len())
            .finish()
    }
}

impl InMemoryStateStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl StateStore for InMemoryStateStore {
    fn create_run<'a>(&'a self, record: &'a RunRecord) -> StoreFuture<'a, ()> {
        let record = record.clone();
        Box::pin(async move {
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            if guard.runs.contains_key(&record.run_id) {
                return Err(StoreError::Conflict {
                    message: format!("Run '{}' already exists", record.run_id),
                });
            }
            if let Some(ref key) = record.idempotency_key {
                if guard.idempotency.contains_key(key) {
                    return Err(StoreError::Conflict {
                        message: format!("Idempotency key '{key}' already exists"),
                    });
                }
                guard
                    .idempotency
                    .insert(key.clone(), record.run_id.clone());
            }
            guard.runs.insert(record.run_id.clone(), record);
            Ok(())
        })
    }

    fn get_run<'a>(&'a self, run_id: &'a RunId) -> StoreFuture<'a, Option<RunRecord>> {
        Box::pin(async move {
            let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
            Ok(guard.runs.get(run_id).cloned())
        })
    }

    fn find_by_idempotency_key<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<RunRecord>> {
        Box::pin(async move {
            let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
            let run = guard
                .idempotency
                .get(key)
                .and_then(|run_id| guard.runs.get(run_id))
                .cloned();
            Ok(run)
        })
    }

    fn list_runs<'a>(&'a self, filter: RunFilter) -> StoreFuture<'a, Vec<RunRecord>> {
        Box::pin(async move {
            let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
            let mut results: Vec<RunRecord> = guard
                .runs
                .values()
                .filter(|r| {
                    filter
                        .workflow_name
                        .as_ref()
                        .is_none_or(|wf| &r.workflow_name == wf)
                })
                .filter(|r| filter.status.is_none_or(|st| r.status == st))
                .cloned()
                .collect();

            results.sort_by(|a, b| {
                b.created_at_ms
                    .cmp(&a.created_at_ms)
                    .then_with(|| b.run_id.cmp(&a.run_id))
            });

            let offset = filter.offset.unwrap_or(0);
            let iter = results.into_iter().skip(offset);
            let paged = match filter.limit {
                Some(limit) => iter.take(limit).collect(),
                None => iter.collect(),
            };
            Ok(paged)
        })
    }

    fn update_run_status<'a>(
        &'a self,
        run_id: &'a RunId,
        status: RunStatus,
        error_message: Option<&'a str>,
    ) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            let record = guard.runs.get_mut(run_id).ok_or_else(|| StoreError::NotFound {
                run_id: run_id.clone(),
            })?;
            let now = now_epoch_ms();
            record.status = status;
            if let Some(msg) = error_message {
                record.error_message = Some(msg.to_string());
            } else if !status.is_terminal() {
                record.error_message = None;
            }
            record.updated_at_ms = now;
            if status.is_terminal() {
                record.finished_at_ms = Some(now);
            } else {
                record.finished_at_ms = None;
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
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            let record = guard.runs.get_mut(run_id).ok_or_else(|| StoreError::NotFound {
                run_id: run_id.clone(),
            })?;
            record.node_results.insert(node_id.clone(), status.clone());
            if let Some(delta) = context_delta {
                for (k, v) in delta {
                    record.context_snapshot.insert(k.clone(), v.clone());
                }
            }
            record.updated_at_ms = now_epoch_ms();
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
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            let record = guard.runs.get_mut(run_id).ok_or_else(|| StoreError::NotFound {
                run_id: run_id.clone(),
            })?;
            let now = now_epoch_ms();
            record.status = status;
            record.total_duration_ms = report.total_duration_ms;
            for (nid, st) in &report.node_results {
                record.node_results.insert(nid.clone(), st.clone());
            }
            record.context_snapshot = context_snapshot.clone();
            record.error_message = error_message.map(ToOwned::to_owned);
            record.updated_at_ms = now;
            record.finished_at_ms = Some(now);
            Ok(())
        })
    }

    fn enqueue_job<'a>(&'a self, run_id: &'a RunId, workflow_name: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            if !guard.runs.contains_key(run_id) {
                return Err(StoreError::NotFound {
                    run_id: run_id.clone(),
                });
            }
            let now = now_epoch_ms();
            guard.queue.insert(
                run_id.clone(),
                QueuedJob {
                    run_id: run_id.clone(),
                    workflow_name: workflow_name.to_string(),
                    available_at_ms: now,
                    locked_by: None,
                    locked_at_ms: None,
                    attempts: 0,
                },
            );
            Ok(())
        })
    }

    fn claim_next_job<'a>(&'a self, worker_id: &'a str) -> StoreFuture<'a, Option<QueuedJob>> {
        Box::pin(async move {
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            let now = now_epoch_ms();

            let next_id = guard
                .queue
                .values()
                .filter(|job| job.locked_by.is_none() && job.available_at_ms <= now)
                .min_by_key(|job| (job.available_at_ms, job.run_id.clone()))
                .map(|job| job.run_id.clone());

            if let Some(run_id) = next_id
                && let Some(job) = guard.queue.get_mut(&run_id)
            {
                job.locked_by = Some(worker_id.to_string());
                job.locked_at_ms = Some(now);
                job.attempts += 1;
                return Ok(Some(job.clone()));
            }
            Ok(None)
        })
    }

    fn complete_job<'a>(&'a self, run_id: &'a RunId) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            guard.queue.remove(run_id);
            Ok(())
        })
    }

    fn requeue_stale_jobs<'a>(&'a self, stale_before_ms: u64) -> StoreFuture<'a, u64> {
        Box::pin(async move {
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            let mut count = 0u64;
            for job in guard.queue.values_mut() {
                if job.locked_by.is_some()
                    && job.locked_at_ms.is_some_and(|ts| ts < stale_before_ms)
                {
                    job.locked_by = None;
                    job.locked_at_ms = None;
                    count += 1;
                }
            }
            Ok(count)
        })
    }

    fn get_watermark<'a>(
        &'a self,
        workflow_name: &'a str,
        cursor_key: &'a str,
    ) -> StoreFuture<'a, Option<Watermark>> {
        Box::pin(async move {
            let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
            Ok(guard
                .watermarks
                .get(&(workflow_name.to_string(), cursor_key.to_string()))
                .cloned())
        })
    }

    fn set_watermark<'a>(
        &'a self,
        workflow_name: &'a str,
        cursor_key: &'a str,
        cursor_value: &'a str,
    ) -> StoreFuture<'a, Watermark> {
        Box::pin(async move {
            let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
            let wm = Watermark {
                workflow_name: workflow_name.to_string(),
                cursor_key: cursor_key.to_string(),
                cursor_value: cursor_value.to_string(),
                updated_at_ms: now_epoch_ms(),
            };
            guard
                .watermarks
                .insert((wm.workflow_name.clone(), wm.cursor_key.clone()), wm.clone());
            Ok(wm)
        })
    }

    fn list_watermarks<'a>(&'a self, workflow_name: &'a str) -> StoreFuture<'a, Vec<Watermark>> {
        Box::pin(async move {
            let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
            let mut list: Vec<Watermark> = guard
                .watermarks
                .values()
                .filter(|w| w.workflow_name == workflow_name)
                .cloned()
                .collect();
            list.sort_by(|a, b| a.cursor_key.cmp(&b.cursor_key));
            Ok(list)
        })
    }
}
