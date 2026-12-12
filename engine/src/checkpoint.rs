use crate::context::Context;
use crate::error::ExecutionError;
use crate::node::{ExecutionReport, NodeId, NodeStatus};
use crate::observer::WorkflowOutcome;
use std::borrow::Borrow;
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Strongly-typed unique identifier for an individual workflow execution run.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct RunId(String);

impl RunId {
    /// Creates a `RunId` from an explicit identifier string.
    pub fn new(id: impl Into<String>) -> Self {
        RunId(id.into())
    }

    /// Generates a unique, sortable-by-time run identifier (`run-<ms_hex>-<seq_hex>`).
    pub fn generate() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let ts_ms = now_epoch_ms();
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let entropy = ts_ms
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .wrapping_add(seq.wrapping_mul(0xBF58_476D_1CE4_E5B9));
        let tag = (entropy ^ (entropy >> 30)) & 0xFFFF;
        RunId(format!("run-{ts_ms:012x}-{seq:04x}-{tag:04x}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_inner(self) -> String {
        self.0
    }
}

impl<T: Into<String>> From<T> for RunId {
    fn from(value: T) -> Self {
        RunId(value.into())
    }
}

impl fmt::Display for RunId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for RunId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for RunId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl PartialEq<str> for RunId {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for RunId {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

impl PartialEq<String> for RunId {
    fn eq(&self, other: &String) -> bool {
        self.0 == *other
    }
}

/// Persistent lifecycle state of a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RunStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
}

impl RunStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            RunStatus::Pending => "pending",
            RunStatus::Running => "running",
            RunStatus::Succeeded => "succeeded",
            RunStatus::Failed => "failed",
            RunStatus::Cancelled => "cancelled",
            RunStatus::TimedOut => "timed_out",
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            RunStatus::Succeeded | RunStatus::Failed | RunStatus::Cancelled | RunStatus::TimedOut
        )
    }
}

impl fmt::Display for RunStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<WorkflowOutcome> for RunStatus {
    fn from(outcome: WorkflowOutcome) -> Self {
        match outcome {
            WorkflowOutcome::Succeeded => RunStatus::Succeeded,
            WorkflowOutcome::Failed => RunStatus::Failed,
            WorkflowOutcome::Cancelled => RunStatus::Cancelled,
            WorkflowOutcome::TimedOut => RunStatus::TimedOut,
        }
    }
}

/// Serializable snapshot of a workflow run used for persistence and partial replay / resume.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Checkpoint {
    pub run_id: RunId,
    pub workflow_id: String,
    pub status: RunStatus,
    pub context_snapshot: HashMap<String, serde_json::Value>,
    pub node_results: HashMap<NodeId, NodeStatus>,
    pub total_duration_ms: u64,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

impl Checkpoint {
    /// Captures a checkpoint from a completed or partial [`ExecutionReport`] and [`Context`].
    pub fn from_report(
        run_id: impl Into<RunId>,
        workflow_id: impl Into<String>,
        status: RunStatus,
        ctx: &Context,
        report: &ExecutionReport,
    ) -> Self {
        let now = now_epoch_ms();
        Self {
            run_id: run_id.into(),
            workflow_id: workflow_id.into(),
            status,
            context_snapshot: ctx.snapshot(),
            node_results: report.node_results.clone(),
            total_duration_ms: report.total_duration_ms,
            created_at_ms: now,
            updated_at_ms: now,
        }
    }

    /// Captures a resumable checkpoint from an [`ExecutionError`] that carries a partial report.
    ///
    /// Returns `None` for pre-flight [`ExecutionError::Validation`] errors that produced no run state.
    pub fn from_error(
        run_id: impl Into<RunId>,
        workflow_id: impl Into<String>,
        ctx: &Context,
        err: &ExecutionError,
    ) -> Option<Self> {
        let report = err.report()?;
        let status = match err {
            ExecutionError::Cancelled { .. } => RunStatus::Cancelled,
            ExecutionError::TimedOut { .. } => RunStatus::TimedOut,
            ExecutionError::TaskFailed { .. }
            | ExecutionError::TaskPanicked { .. }
            | ExecutionError::PredicatePanicked { .. }
            | ExecutionError::Aborted { .. } => RunStatus::Failed,
            ExecutionError::Validation(_) => return None,
        };
        Some(Self::from_report(run_id, workflow_id, status, ctx, report))
    }

    /// Reconstructs a fresh [`Context`] seeded with this checkpoint's saved key-value state.
    pub fn to_context(&self) -> Context {
        Context::from_map(self.context_snapshot.clone())
    }

    /// Returns `true` if this checkpoint represents a non-succeeded run eligible for resume.
    pub fn is_resumable(&self) -> bool {
        self.status != RunStatus::Succeeded
    }
}

pub(crate) fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
