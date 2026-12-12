use crate::error::ContextError;
use crate::observer::LogLevel;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

type LogSink = Arc<dyn Fn(LogLevel, String) + Send + Sync>;

/// Shared runtime context passed to tasks during DAG execution.
///
/// Contains an encapsulated concurrent key-value store for inter-task
/// communication and a [`CancellationToken`] for cooperative cancellation.
#[derive(Clone)]
pub struct Context {
    state: Arc<dashmap::DashMap<String, serde_json::Value>>,
    dirty_keys: Arc<dashmap::DashSet<String>>,
    cancellation_token: CancellationToken,
    log_sink: Option<LogSink>,
}

impl Default for Context {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("keys_count", &self.state.len())
            .field("is_cancelled", &self.cancellation_token.is_cancelled())
            .finish()
    }
}

impl Context {
    /// Creates an empty runtime context with a fresh cancellation token.
    pub fn new() -> Self {
        Self {
            state: Arc::new(dashmap::DashMap::new()),
            dirty_keys: Arc::new(dashmap::DashSet::new()),
            cancellation_token: CancellationToken::new(),
            log_sink: None,
        }
    }

    /// Creates an empty runtime context backed by the provided cancellation token.
    pub fn with_cancellation_token(token: CancellationToken) -> Self {
        Self {
            state: Arc::new(dashmap::DashMap::new()),
            dirty_keys: Arc::new(dashmap::DashSet::new()),
            cancellation_token: token,
            log_sink: None,
        }
    }

    /// Creates a runtime context pre-populated with JSON key-value pairs.
    pub fn from_map(map: HashMap<String, serde_json::Value>) -> Self {
        Self::from_map_with_token(map, CancellationToken::new())
    }

    /// Creates a runtime context pre-populated with JSON key-value pairs and a shared cancellation token.
    pub fn from_map_with_token(
        map: HashMap<String, serde_json::Value>,
        token: CancellationToken,
    ) -> Self {
        let state = dashmap::DashMap::with_capacity(map.len());
        for (k, v) in map {
            state.insert(k, v);
        }
        Self {
            state: Arc::new(state),
            dirty_keys: Arc::new(dashmap::DashSet::new()),
            cancellation_token: token,
            log_sink: None,
        }
    }

    pub(crate) fn with_log_sink(&self, sink: LogSink) -> Self {
        Self {
            state: Arc::clone(&self.state),
            dirty_keys: Arc::clone(&self.dirty_keys),
            cancellation_token: self.cancellation_token.clone(),
            log_sink: Some(sink),
        }
    }

    /// Emits an informational task log line to both `tracing` and attached [`crate::ExecutionObserver`]s.
    pub fn log(&self, message: impl Into<String>) {
        let msg = message.into();
        info!(task_log = %msg, "Task log");
        if let Some(ref sink) = self.log_sink {
            sink(LogLevel::Info, msg);
        }
    }

    /// Emits a warning task log line to both `tracing` and attached [`crate::ExecutionObserver`]s.
    pub fn log_warn(&self, message: impl Into<String>) {
        let msg = message.into();
        warn!(task_log = %msg, "Task log");
        if let Some(ref sink) = self.log_sink {
            sink(LogLevel::Warn, msg);
        }
    }

    /// Emits an error task log line to both `tracing` and attached [`crate::ExecutionObserver`]s.
    pub fn log_error(&self, message: impl Into<String>) {
        let msg = message.into();
        error!(task_log = %msg, "Task log");
        if let Some(ref sink) = self.log_sink {
            sink(LogLevel::Error, msg);
        }
    }

    /// Serializes and stores a value in the context, returning an error if serialization fails.
    pub fn try_set<T: serde::Serialize>(
        &self,
        key: impl Into<String>,
        value: T,
    ) -> Result<(), ContextError> {
        let key = key.into();
        let val = serde_json::to_value(value).map_err(|source| ContextError::Serialization {
            key: key.clone(),
            source,
        })?;
        self.state.insert(key.clone(), val);
        self.dirty_keys.insert(key);
        Ok(())
    }

    /// Serializes and stores a value in the context, logging a warning if serialization fails.
    pub fn set<T: serde::Serialize>(&self, key: impl Into<String>, value: T) {
        if let Err(err) = self.try_set(key, value) {
            warn!(error = %err, "Failed to store value in Context");
        }
    }

    /// Retrieves and deserializes a value, distinguishing missing keys from type mismatches.
    pub fn try_get<T: serde::de::DeserializeOwned>(&self, key: &str) -> Result<T, ContextError> {
        let raw = self
            .state
            .get(key)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| ContextError::NotFound {
                key: key.to_string(),
            })?;
        serde_json::from_value(raw).map_err(|source| ContextError::Deserialization {
            key: key.to_string(),
            source,
        })
    }

    /// Retrieves and deserializes a value, returning `None` if absent or incompatible.
    pub fn get<T: serde::de::DeserializeOwned>(&self, key: &str) -> Option<T> {
        self.try_get(key).ok()
    }

    /// Removes a key from the context, returning its raw JSON value if present.
    pub fn remove(&self, key: &str) -> Option<serde_json::Value> {
        self.dirty_keys.remove(key);
        self.state.remove(key).map(|(_, v)| v)
    }

    /// Returns `true` if the context contains a value for `key`.
    pub fn contains_key(&self, key: &str) -> bool {
        self.state.contains_key(key)
    }

    /// Returns the number of entries currently stored in the context.
    pub fn len(&self) -> usize {
        self.state.len()
    }

    /// Returns `true` if the context contains no entries.
    pub fn is_empty(&self) -> bool {
        self.state.is_empty()
    }

    /// Returns a snapshot of all keys currently stored in the context.
    pub fn keys(&self) -> Vec<String> {
        self.state
            .iter()
            .map(|entry| entry.key().clone())
            .collect()
    }

    /// Clones the entire key-value state into a plain [`HashMap`] without holding any internal locks.
    pub fn snapshot(&self) -> HashMap<String, serde_json::Value> {
        self.state
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect()
    }

    /// Drains and returns only the key-value entries modified via `set` / `try_set`
    /// since the previous drain, enabling delta checkpointing without full-map clones.
    pub fn take_dirty_delta(&self) -> HashMap<String, serde_json::Value> {
        let keys: Vec<String> = self
            .dirty_keys
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        let mut delta = HashMap::with_capacity(keys.len());
        for key in keys {
            if self.dirty_keys.remove(&key).is_some()
                && let Some(val) = self.state.get(&key)
            {
                delta.insert(key, val.value().clone());
            }
        }
        delta
    }

    /// Inserts entries from `map` only for keys not already present in this context.
    ///
    /// Useful when resuming from a checkpoint while preserving explicit caller overrides.
    pub fn seed_missing(&self, map: &HashMap<String, serde_json::Value>) {
        for (k, v) in map {
            self.state.entry(k.clone()).or_insert_with(|| v.clone());
        }
    }

    /// Triggers cancellation across all tasks sharing this context.
    pub fn cancel(&self) {
        self.cancellation_token.cancel();
    }

    /// Checks if cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.cancellation_token.is_cancelled()
    }

    /// Returns a clone of the cancellation token for explicit awaiting.
    pub fn token(&self) -> CancellationToken {
        self.cancellation_token.clone()
    }
}
