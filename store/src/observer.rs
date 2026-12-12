use crate::error::StoreError;
use crate::traits::StateStore;
use agrafal_engine::{
    Context, ExecutionEvent, ExecutionObserver, NodeId, NodeStatus, RunId, RunStatus,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{mpsc, oneshot};
use tracing::warn;

enum CheckpointCmd {
    MarkRunning,
    SaveNode {
        node_id: NodeId,
        status: NodeStatus,
        delta: HashMap<String, serde_json::Value>,
    },
    Flush(oneshot::Sender<Result<(), StoreError>>),
    Shutdown(oneshot::Sender<Result<(), StoreError>>),
}

/// Non-blocking [`ExecutionObserver`] that persists live per-node checkpoints and context
/// snapshots to any [`StateStore`] on an ordered background task.
#[derive(Clone)]
pub struct CheckpointingObserver {
    run_id: RunId,
    ctx: Context,
    store: Arc<dyn StateStore>,
    sender: mpsc::Sender<CheckpointCmd>,
    pending_rx: Arc<std::sync::Mutex<Option<mpsc::Receiver<CheckpointCmd>>>>,
    dropped_events: Arc<AtomicU64>,
}

impl std::fmt::Debug for CheckpointingObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointingObserver")
            .field("run_id", &self.run_id)
            .field("dropped_events", &self.dropped_events())
            .finish()
    }
}

impl CheckpointingObserver {
    /// Creates a new `CheckpointingObserver` with a bounded background queue (`queue_capacity`).
    pub fn new(
        run_id: RunId,
        ctx: Context,
        store: Arc<dyn StateStore>,
        queue_capacity: usize,
    ) -> Self {
        let (sender, rx) = mpsc::channel(queue_capacity.max(1));
        Self {
            run_id,
            ctx,
            store,
            sender,
            pending_rx: Arc::new(std::sync::Mutex::new(Some(rx))),
            dropped_events: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn dropped_events(&self) -> u64 {
        self.dropped_events.load(Ordering::Relaxed)
    }

    fn ensure_worker_started(&self) {
        let mut guard = self.pending_rx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(rx) = guard.take() else {
            return;
        };

        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                let run_id = self.run_id.clone();
                let store = Arc::clone(&self.store);
                handle.spawn(run_checkpoint_worker(run_id, store, rx));
            }
            Err(_) => {
                *guard = Some(rx);
                warn!("CheckpointingObserver worker deferred: no active Tokio runtime");
            }
        }
    }

    fn enqueue(&self, cmd: CheckpointCmd) {
        self.ensure_worker_started();
        if self.sender.try_send(cmd).is_err() {
            let dropped = self.dropped_events.fetch_add(1, Ordering::Relaxed) + 1;
            warn!(
                run_id = %self.run_id,
                dropped_events = dropped,
                "Checkpoint observer queue full or closed; dropping event"
            );
        }
    }

    /// Waits until all queued checkpoint writes have been committed to the store.
    pub async fn flush(&self) -> Result<(), StoreError> {
        self.ensure_worker_started();
        let (tx, rx) = oneshot::channel();
        self.sender
            .send(CheckpointCmd::Flush(tx))
            .await
            .map_err(|_| StoreError::Backend {
                message: "Checkpoint worker closed".to_string(),
            })?;
        rx.await.map_err(|_| StoreError::Backend {
            message: "Checkpoint worker terminated before flush completed".to_string(),
        })?
    }

    /// Flushes all pending checkpoint writes and cleanly terminates the worker task.
    pub async fn shutdown(&self) -> Result<(), StoreError> {
        self.ensure_worker_started();
        let (tx, rx) = oneshot::channel();
        self.sender
            .send(CheckpointCmd::Shutdown(tx))
            .await
            .map_err(|_| StoreError::Backend {
                message: "Checkpoint worker already closed".to_string(),
            })?;
        rx.await.map_err(|_| StoreError::Backend {
            message: "Checkpoint worker terminated before shutdown completed".to_string(),
        })?
    }
}

impl ExecutionObserver for CheckpointingObserver {
    fn on_event(&self, event: &ExecutionEvent) {
        match event {
            ExecutionEvent::WorkflowStarted { .. } => {
                self.enqueue(CheckpointCmd::MarkRunning);
            }
            ExecutionEvent::NodeCompleted {
                node_id, status, ..
            } => {
                // Drain only dirty keys modified since the last checkpoint (O(delta) instead of O(full context))
                let delta = self.ctx.take_dirty_delta();
                self.enqueue(CheckpointCmd::SaveNode {
                    node_id: node_id.clone(),
                    status: status.clone(),
                    delta,
                });
            }
            ExecutionEvent::NodeStarted { .. }
            | ExecutionEvent::NodeLog { .. }
            | ExecutionEvent::NodeRetryScheduled { .. }
            | ExecutionEvent::WorkflowCompleted { .. } => {}
        }
    }
}

async fn run_checkpoint_worker(
    run_id: RunId,
    store: Arc<dyn StateStore>,
    mut rx: mpsc::Receiver<CheckpointCmd>,
) {
    let mut last_err: Option<StoreError> = None;

    while let Some(cmd) = rx.recv().await {
        match cmd {
            CheckpointCmd::MarkRunning => {
                if let Err(err) = store
                    .update_run_status(&run_id, RunStatus::Running, None)
                    .await
                {
                    warn!(run_id = %run_id, error = %err, "Failed to mark run Running");
                    last_err = Some(err);
                }
            }
            CheckpointCmd::SaveNode {
                node_id,
                status,
                delta,
            } => {
                let delta_ref = (!delta.is_empty()).then_some(&delta);
                if let Err(err) = store
                    .save_node_status(&run_id, &node_id, &status, delta_ref)
                    .await
                {
                    warn!(
                        run_id = %run_id,
                        node_id = %node_id,
                        error = %err,
                        "Failed to persist node checkpoint"
                    );
                    last_err = Some(err);
                }
            }
            CheckpointCmd::Flush(ack) => {
                let res = match last_err.take() {
                    Some(err) => Err(err),
                    None => Ok(()),
                };
                let _ = ack.send(res);
            }
            CheckpointCmd::Shutdown(ack) => {
                while let Ok(extra) = rx.try_recv() {
                    match extra {
                        CheckpointCmd::MarkRunning => {
                            if let Err(err) = store
                                .update_run_status(&run_id, RunStatus::Running, None)
                                .await
                            {
                                last_err = Some(err);
                            }
                        }
                        CheckpointCmd::SaveNode {
                            node_id,
                            status,
                            delta,
                        } => {
                            let delta_ref = (!delta.is_empty()).then_some(&delta);
                            if let Err(err) = store
                                .save_node_status(&run_id, &node_id, &status, delta_ref)
                                .await
                            {
                                last_err = Some(err);
                            }
                        }
                        CheckpointCmd::Flush(inner) | CheckpointCmd::Shutdown(inner) => {
                            let _ = inner.send(Ok(()));
                        }
                    }
                }
                let res = match last_err.take() {
                    Some(err) => Err(err),
                    None => Ok(()),
                };
                let _ = ack.send(res);
                break;
            }
        }
    }
}
