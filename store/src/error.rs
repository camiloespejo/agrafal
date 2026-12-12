use agrafal_engine::RunId;
use std::error::Error;
use std::fmt;

/// Errors returned by [`crate::StateStore`] implementations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    NotFound { run_id: RunId },
    Conflict { message: String },
    Serialization { message: String },
    Backend { message: String },
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::NotFound { run_id } => write!(f, "Workflow run '{run_id}' was not found"),
            StoreError::Conflict { message } => write!(f, "Store conflict: {message}"),
            StoreError::Serialization { message } => {
                write!(f, "Store serialization error: {message}")
            }
            StoreError::Backend { message } => write!(f, "Store backend error: {message}"),
        }
    }
}

impl Error for StoreError {}
