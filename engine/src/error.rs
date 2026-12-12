use crate::node::{ExecutionReport, NodeId};
use std::error::Error;
use std::fmt;
use std::time::Duration;

/// Boxed error returned by user-supplied node task closures.
pub type TaskError = Box<dyn Error + Send + Sync>;

/// Validation errors indicating structural or configuration violations in the DAG.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValidationError {
    IndexOutOfBounds { index: usize, total_nodes: usize },
    NodeNotFound { id: String },
    DuplicateNodeId { id: String },
    SelfLoop { node: usize },
    DuplicateEdge { from: usize, to: usize },
    CycleDetected { cyclic_nodes: Vec<usize> },
    InvalidConfiguration { message: String },
}

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ValidationError::IndexOutOfBounds { index, total_nodes } => {
                write!(
                    f,
                    "Node index {index} is out of bounds (total nodes: {total_nodes})"
                )
            }
            ValidationError::NodeNotFound { id } => {
                write!(f, "Node with id '{id}' was not found in the graph")
            }
            ValidationError::DuplicateNodeId { id } => {
                write!(f, "Duplicate node id '{id}' already exists in the graph")
            }
            ValidationError::SelfLoop { node } => {
                write!(f, "Self-loop detected on node index {node}")
            }
            ValidationError::DuplicateEdge { from, to } => {
                write!(f, "Duplicate edge detected from node {from} to node {to}")
            }
            ValidationError::CycleDetected { cyclic_nodes } => {
                write!(
                    f,
                    "Cycle detected in directed graph among nodes: {cyclic_nodes:?}"
                )
            }
            ValidationError::InvalidConfiguration { message } => {
                write!(f, "Invalid execution configuration: {message}")
            }
        }
    }
}

impl Error for ValidationError {}

/// Errors produced when reading or writing typed values in [`crate::Context`].
#[derive(Debug)]
pub enum ContextError {
    NotFound {
        key: String,
    },
    Serialization {
        key: String,
        source: serde_json::Error,
    },
    Deserialization {
        key: String,
        source: serde_json::Error,
    },
}

impl fmt::Display for ContextError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ContextError::NotFound { key } => write!(f, "Context key '{key}' was not found"),
            ContextError::Serialization { key, source } => {
                write!(f, "Failed to serialize context key '{key}': {source}")
            }
            ContextError::Deserialization { key, source } => {
                write!(f, "Failed to deserialize context key '{key}': {source}")
            }
        }
    }
}

impl Error for ContextError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            ContextError::NotFound { .. } => None,
            ContextError::Serialization { source, .. }
            | ContextError::Deserialization { source, .. } => Some(source),
        }
    }
}

/// Structured error returned when DAG execution does not complete cleanly.
#[derive(Debug)]
pub enum ExecutionError {
    /// The graph or execution options failed pre-flight validation.
    Validation(ValidationError),
    /// A node failed permanently (under `FailFast`, or when checked by `execute_all`).
    TaskFailed {
        node_id: NodeId,
        error: String,
        source: Option<TaskError>,
        report: Box<ExecutionReport>,
    },
    /// A spawned node panicked during execution.
    TaskPanicked {
        node_id: Option<NodeId>,
        message: String,
        report: Box<ExecutionReport>,
    },
    /// A conditional edge predicate panicked during evaluation.
    PredicatePanicked {
        from: NodeId,
        to: NodeId,
        message: String,
        report: Box<ExecutionReport>,
    },
    /// Execution was cancelled via the [`crate::Context`]'s cancellation token.
    Cancelled { report: Box<ExecutionReport> },
    /// Execution exceeded the configured workflow timeout deadline.
    TimedOut {
        duration: Duration,
        report: Box<ExecutionReport>,
    },
    /// Execution aborted unexpectedly before all scheduled nodes completed.
    Aborted {
        message: String,
        report: Box<ExecutionReport>,
    },
}

impl ExecutionError {
    /// Returns the partial or final [`ExecutionReport`] captured when this error occurred, if any.
    pub fn report(&self) -> Option<&ExecutionReport> {
        match self {
            ExecutionError::Validation(_) => None,
            ExecutionError::TaskFailed { report, .. }
            | ExecutionError::TaskPanicked { report, .. }
            | ExecutionError::PredicatePanicked { report, .. }
            | ExecutionError::Cancelled { report }
            | ExecutionError::TimedOut { report, .. }
            | ExecutionError::Aborted { report, .. } => Some(report),
        }
    }
}

impl From<ValidationError> for ExecutionError {
    fn from(err: ValidationError) -> Self {
        ExecutionError::Validation(err)
    }
}

impl fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExecutionError::Validation(err) => write!(f, "{err}"),
            ExecutionError::TaskFailed { node_id, error, .. } => {
                write!(f, "Node '{node_id}' failed: {error}")
            }
            ExecutionError::TaskPanicked {
                node_id: Some(id),
                message,
                ..
            } => write!(f, "Node '{id}' panicked: {message}"),
            ExecutionError::TaskPanicked {
                node_id: None,
                message,
                ..
            } => write!(f, "Task panicked: {message}"),
            ExecutionError::PredicatePanicked {
                from, to, message, ..
            } => write!(
                f,
                "Edge predicate from '{from}' to '{to}' panicked: {message}"
            ),
            ExecutionError::Cancelled { .. } => write!(f, "Graph execution was cancelled"),
            ExecutionError::TimedOut { duration, .. } => {
                write!(f, "Graph execution timed out after {duration:?}")
            }
            ExecutionError::Aborted { message, .. } => {
                write!(f, "Graph execution aborted: {message}")
            }
        }
    }
}

impl Error for ExecutionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            ExecutionError::Validation(err) => Some(err),
            ExecutionError::TaskFailed {
                source: Some(src), ..
            } => Some(src.as_ref()),
            _ => None,
        }
    }
}
