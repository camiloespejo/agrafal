use crate::node::{NodeId, NodeStatus};
use std::fmt;
use std::sync::{Arc, Mutex};

/// Terminal outcome of a workflow execution run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WorkflowOutcome {
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
}

impl WorkflowOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            WorkflowOutcome::Succeeded => "succeeded",
            WorkflowOutcome::Failed => "failed",
            WorkflowOutcome::Cancelled => "cancelled",
            WorkflowOutcome::TimedOut => "timed_out",
        }
    }
}

impl fmt::Display for WorkflowOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Severity level for user task log lines emitted via [`crate::Context::log`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogLevel {
    Info,
    Warn,
    Error,
}

/// Structured lifecycle events emitted during DAG execution.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ExecutionEvent {
    WorkflowStarted {
        workflow_id: String,
        total_nodes: usize,
    },
    NodeStarted {
        workflow_id: String,
        node_id: NodeId,
        attempt: u32,
    },
    NodeLog {
        workflow_id: String,
        node_id: NodeId,
        level: LogLevel,
        message: String,
    },
    NodeRetryScheduled {
        workflow_id: String,
        node_id: NodeId,
        attempt: u32,
        backoff_ms: u64,
        error: String,
    },
    NodeCompleted {
        workflow_id: String,
        node_id: NodeId,
        status: NodeStatus,
    },
    WorkflowCompleted {
        workflow_id: String,
        outcome: WorkflowOutcome,
        total_nodes: usize,
        duration_ms: u64,
        succeeded_nodes: usize,
        failed_nodes: usize,
        skipped_nodes: usize,
        cancelled_nodes: usize,
    },
}

/// Non-blocking hook for observing DAG execution lifecycle events.
///
/// Implementations should avoid blocking inside [`on_event`](Self::on_event);
/// I/O-bound sinks (databases, metrics backends, SSE streams) should forward
/// events onto a bounded channel consumed by a background worker.
pub trait ExecutionObserver: Send + Sync + 'static {
    fn on_event(&self, event: &ExecutionEvent);
}

/// Thread-safe in-memory [`ExecutionObserver`] for testing and local inspection.
#[derive(Clone, Default, Debug)]
pub struct InMemoryObserver {
    events: Arc<Mutex<Vec<ExecutionEvent>>>,
}

impl InMemoryObserver {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn events(&self) -> Vec<ExecutionEvent> {
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn len(&self) -> usize {
        self.events.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear(&self) {
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }
}

impl ExecutionObserver for InMemoryObserver {
    fn on_event(&self, event: &ExecutionEvent) {
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(event.clone());
    }
}
