use agrafal_engine::{Checkpoint, ExecutionReport, NodeId, NodeStatus, RunId, RunStatus};
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Persisted metadata, state, and latest checkpoint of a workflow execution run.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunRecord {
    pub run_id: RunId,
    pub workflow_name: String,
    pub workflow_id: String,
    pub status: RunStatus,
    pub idempotency_key: Option<String>,
    pub input_context: HashMap<String, serde_json::Value>,
    pub context_snapshot: HashMap<String, serde_json::Value>,
    pub node_results: HashMap<NodeId, NodeStatus>,
    pub total_duration_ms: u64,
    pub error_message: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub finished_at_ms: Option<u64>,
}

impl RunRecord {
    /// Creates a new `Pending` run record initialized with the supplied input context.
    pub fn new(
        run_id: impl Into<RunId>,
        workflow_name: impl Into<String>,
        workflow_id: impl Into<String>,
        input_context: HashMap<String, serde_json::Value>,
        idempotency_key: Option<String>,
    ) -> Self {
        let now = now_epoch_ms();
        Self {
            run_id: run_id.into(),
            workflow_name: workflow_name.into(),
            workflow_id: workflow_id.into(),
            status: RunStatus::Pending,
            idempotency_key,
            context_snapshot: input_context.clone(),
            input_context,
            node_results: HashMap::new(),
            total_duration_ms: 0,
            error_message: None,
            created_at_ms: now,
            updated_at_ms: now,
            finished_at_ms: None,
        }
    }

    /// Converts this record into a resumable [`Checkpoint`].
    pub fn to_checkpoint(&self) -> Checkpoint {
        Checkpoint {
            run_id: self.run_id.clone(),
            workflow_id: self.workflow_id.clone(),
            status: self.status,
            context_snapshot: self.context_snapshot.clone(),
            node_results: self.node_results.clone(),
            total_duration_ms: self.total_duration_ms,
            created_at_ms: self.created_at_ms,
            updated_at_ms: self.updated_at_ms,
        }
    }

    /// Reconstructs an [`ExecutionReport`] from this record's persisted node statuses.
    pub fn to_report(&self) -> ExecutionReport {
        ExecutionReport {
            total_duration_ms: self.total_duration_ms,
            node_results: self.node_results.clone(),
        }
    }
}

/// Query filter for listing workflow runs.
#[derive(Debug, Clone, Default)]
pub struct RunFilter {
    pub workflow_name: Option<String>,
    pub status: Option<RunStatus>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

/// Durable job queue entry representing a pending or leased workflow execution.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct QueuedJob {
    pub run_id: RunId,
    pub workflow_name: String,
    pub available_at_ms: u64,
    pub locked_by: Option<String>,
    pub locked_at_ms: Option<u64>,
    pub attempts: u32,
}

/// Incremental ingestion watermark cursor persisted per `(workflow_name, cursor_key)`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Watermark {
    pub workflow_name: String,
    pub cursor_key: String,
    pub cursor_value: String,
    pub updated_at_ms: u64,
}

pub(crate) fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
