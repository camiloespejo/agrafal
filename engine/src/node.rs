use crate::context::Context;
use crate::error::TaskError;
use std::borrow::Borrow;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub type TaskFuture = Pin<Box<dyn Future<Output = Result<(), TaskError>> + Send>>;
pub type TaskFn = Arc<dyn Fn(Context) -> TaskFuture + Send + Sync + 'static>;
pub type EdgePredicate = Arc<dyn Fn(&Context) -> bool + Send + Sync + 'static>;
pub type RetryPredicate = Arc<dyn Fn(&TaskError) -> bool + Send + Sync + 'static>;

/// Strongly-typed identifier for a node in a graph.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct NodeId(String);

impl NodeId {
    pub fn new(id: impl Into<String>) -> Self {
        NodeId(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_inner(self) -> String {
        self.0
    }
}

impl<T: Into<String>> From<T> for NodeId {
    fn from(value: T) -> Self {
        NodeId(value.into())
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for NodeId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for NodeId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl PartialEq<str> for NodeId {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for NodeId {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

impl PartialEq<String> for NodeId {
    fn eq(&self, other: &String) -> bool {
        self.0 == *other
    }
}

/// Strategy for handling task failure within the DAG.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum FailureStrategy {
    #[default]
    FailFast,
    ContinueOnError,
}

/// Convergence policy controlling when a node with multiple incoming edges is eligible to run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum JoinPolicy {
    /// Runs when at least one incoming parent activated its edge AND no incoming branch failed.
    ///
    /// This safely skips convergence nodes when a `ContinueOnError` parent fails, while allowing
    /// mutually exclusive conditional branches to converge cleanly when untaken branches are skipped.
    #[default]
    NoneFailed,
    /// Strict AND-join: runs only when every incoming parent succeeded and satisfied its edge condition.
    AllParents,
    /// Permissive OR-join: runs when at least one incoming parent succeeded and satisfied its edge
    /// condition, even if another incoming parent failed under `ContinueOnError` or was skipped.
    AnyParent,
}

/// Jitter strategy applied to exponential retry backoffs to avoid thundering herds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum JitterStrategy {
    /// Deterministic exponential backoff with no randomization.
    #[default]
    None,
    /// Full jitter: uniformly selects a delay in `[0, backoff]`.
    Full,
    /// Equal jitter: uniformly selects a delay in `[backoff / 2, backoff]`.
    Equal,
}

/// Configuration policy for retrying failed tasks.
#[derive(Clone)]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub backoff_multiplier: f64,
    pub jitter: JitterStrategy,
    pub retry_if: Option<RetryPredicate>,
}

impl fmt::Debug for RetryPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetryPolicy")
            .field("max_retries", &self.max_retries)
            .field("initial_backoff", &self.initial_backoff)
            .field("max_backoff", &self.max_backoff)
            .field("backoff_multiplier", &self.backoff_multiplier)
            .field("jitter", &self.jitter)
            .field("has_retry_if", &self.retry_if.is_some())
            .finish()
    }
}

impl PartialEq for RetryPolicy {
    fn eq(&self, other: &Self) -> bool {
        self.max_retries == other.max_retries
            && self.initial_backoff == other.initial_backoff
            && self.max_backoff == other.max_backoff
            && self.backoff_multiplier == other.backoff_multiplier
            && self.jitter == other.jitter
            && self.retry_if.is_some() == other.retry_if.is_some()
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(30),
            backoff_multiplier: 2.0,
            jitter: JitterStrategy::None,
            retry_if: None,
        }
    }
}

impl RetryPolicy {
    pub fn new(max_retries: u32, initial_backoff: Duration) -> Self {
        Self {
            max_retries,
            initial_backoff,
            max_backoff: Duration::from_secs(30),
            backoff_multiplier: 2.0,
            jitter: JitterStrategy::None,
            retry_if: None,
        }
    }

    pub fn with_max_backoff(mut self, max_backoff: Duration) -> Self {
        self.max_backoff = max_backoff;
        self
    }

    pub fn with_backoff_multiplier(mut self, multiplier: f64) -> Self {
        self.backoff_multiplier = multiplier;
        self
    }

    pub fn with_jitter(mut self, jitter: JitterStrategy) -> Self {
        self.jitter = jitter;
        self
    }

    /// Configures a predicate determining whether a given error is transient and should be retried.
    pub fn with_retry_if<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&TaskError) -> bool + Send + Sync + 'static,
    {
        self.retry_if = Some(Arc::new(predicate));
        self
    }

    /// Returns `true` if `err` is eligible for retry under this policy.
    pub fn should_retry(&self, err: &TaskError) -> bool {
        match &self.retry_if {
            Some(pred) => pred(err),
            None => true,
        }
    }

    /// Computes the deterministic exponential backoff duration for a given 1-indexed failed attempt.
    pub fn backoff_duration(&self, attempt: u32) -> Duration {
        if attempt == 0 || self.initial_backoff.is_zero() || self.max_backoff.is_zero() {
            return Duration::ZERO;
        }

        let multiplier = if self.backoff_multiplier.is_finite() && self.backoff_multiplier >= 0.0 {
            self.backoff_multiplier
        } else {
            1.0
        };

        let exp = i32::try_from(attempt - 1).unwrap_or(i32::MAX);
        let factor = multiplier.powi(exp);
        if !factor.is_finite() {
            return self.max_backoff;
        }

        let secs = self.initial_backoff.as_secs_f64() * factor;
        if !secs.is_finite() || secs >= self.max_backoff.as_secs_f64() {
            return self.max_backoff;
        }
        if secs <= 0.0 {
            return Duration::ZERO;
        }

        Duration::try_from_secs_f64(secs)
            .unwrap_or(self.max_backoff)
            .min(self.max_backoff)
    }

    /// Computes the backoff duration with the configured [`JitterStrategy`] applied.
    pub fn next_backoff(&self, attempt: u32) -> Duration {
        let base = self.backoff_duration(attempt);
        if base.is_zero() {
            return Duration::ZERO;
        }

        match self.jitter {
            JitterStrategy::None => base,
            JitterStrategy::Full => {
                let ratio = pseudo_random_unit();
                Duration::try_from_secs_f64(base.as_secs_f64() * ratio)
                    .unwrap_or(base)
                    .min(base)
            }
            JitterStrategy::Equal => {
                let ratio = 0.5 + 0.5 * pseudo_random_unit();
                Duration::try_from_secs_f64(base.as_secs_f64() * ratio)
                    .unwrap_or(base)
                    .min(base)
            }
        }
    }
}

/// Fast lock-free xorshift64* PRNG producing a uniform float in `[0.0, 1.0)` for retry jitter.
fn pseudo_random_unit() -> f64 {
    static STATE: AtomicU64 = AtomicU64::new(0);

    let mut current = STATE.load(Ordering::Relaxed);
    if current == 0 {
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9E37_79B9_7F4A_7C15)
            | 1;
        let _ = STATE.compare_exchange(0, seed, Ordering::Relaxed, Ordering::Relaxed);
        current = STATE.load(Ordering::Relaxed);
    }

    let mut x = current;
    loop {
        let mut next = x;
        next ^= next >> 12;
        next ^= next << 25;
        next ^= next >> 27;
        match STATE.compare_exchange_weak(x, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => {
                let mixed = next.wrapping_mul(0x2545_F491_4F6C_DD1D);
                return ((mixed >> 11) as f64) * (1.0 / ((1u64 << 53) as f64));
            }
            Err(actual) => x = actual,
        }
    }
}

/// Directed edge representing a dependency with an optional transition condition.
#[derive(Clone)]
pub struct Edge {
    pub(crate) target: usize,
    pub(crate) condition: Option<EdgePredicate>,
}

impl fmt::Debug for Edge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Edge")
            .field("target", &self.target)
            .field("is_conditional", &self.condition.is_some())
            .finish()
    }
}

impl Edge {
    pub fn new(target: usize) -> Self {
        Self {
            target,
            condition: None,
        }
    }

    pub fn conditional(target: usize, condition: EdgePredicate) -> Self {
        Self {
            target,
            condition: Some(condition),
        }
    }

    pub fn target(&self) -> usize {
        self.target
    }

    pub fn is_conditional(&self) -> bool {
        self.condition.is_some()
    }

    pub fn is_condition_met(&self, ctx: &Context) -> bool {
        match &self.condition {
            Some(pred) => pred(ctx),
            None => true,
        }
    }
}

/// Execution status of an individual node in the DAG.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub enum NodeStatus {
    Succeeded {
        attempts: u32,
        duration_ms: u64,
    },
    Failed {
        error: String,
        attempts: u32,
        duration_ms: u64,
    },
    Skipped {
        reason: String,
    },
    Cancelled {
        attempts: u32,
        duration_ms: u64,
    },
}

/// Comprehensive summary of a workflow execution run.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
pub struct ExecutionReport {
    pub total_duration_ms: u64,
    pub node_results: HashMap<NodeId, NodeStatus>,
}

impl ExecutionReport {
    pub fn is_success(&self) -> bool {
        self.node_results.values().all(|status| {
            matches!(
                status,
                NodeStatus::Succeeded { .. } | NodeStatus::Skipped { .. }
            )
        })
    }

    pub fn get_status(&self, id: &str) -> Option<&NodeStatus> {
        self.node_results.get(id)
    }

    pub fn succeeded_nodes(&self) -> Vec<&NodeId> {
        let mut nodes: Vec<&NodeId> = self
            .node_results
            .iter()
            .filter_map(|(id, status)| match status {
                NodeStatus::Succeeded { .. } => Some(id),
                _ => None,
            })
            .collect();
        nodes.sort();
        nodes
    }

    pub fn failed_nodes(&self) -> Vec<(&NodeId, &str)> {
        let mut nodes: Vec<(&NodeId, &str)> = self
            .node_results
            .iter()
            .filter_map(|(id, status)| match status {
                NodeStatus::Failed { error, .. } => Some((id, error.as_str())),
                _ => None,
            })
            .collect();
        nodes.sort_by_key(|(id, _)| *id);
        nodes
    }

    pub fn skipped_nodes(&self) -> Vec<(&NodeId, &str)> {
        let mut nodes: Vec<(&NodeId, &str)> = self
            .node_results
            .iter()
            .filter_map(|(id, status)| match status {
                NodeStatus::Skipped { reason } => Some((id, reason.as_str())),
                _ => None,
            })
            .collect();
        nodes.sort_by_key(|(id, _)| *id);
        nodes
    }

    pub fn cancelled_nodes(&self) -> Vec<&NodeId> {
        let mut nodes: Vec<&NodeId> = self
            .node_results
            .iter()
            .filter_map(|(id, status)| match status {
                NodeStatus::Cancelled { .. } => Some(id),
                _ => None,
            })
            .collect();
        nodes.sort();
        nodes
    }
}

/// Encapsulated node struct representing a single executable step in a graph.
#[derive(Clone)]
pub struct Node {
    pub(crate) id: NodeId,
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) func: TaskFn,
    pub(crate) adjacent: Vec<Edge>,
    pub(crate) in_degree: usize,
    pub(crate) retry_policy: Option<RetryPolicy>,
    pub(crate) failure_strategy: FailureStrategy,
    pub(crate) join_policy: JoinPolicy,
    pub(crate) timeout: Option<Duration>,
}

impl fmt::Debug for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Node")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("description", &self.description)
            .field("adjacent", &self.adjacent)
            .field("in_degree", &self.in_degree)
            .field("retry_policy", &self.retry_policy)
            .field("failure_strategy", &self.failure_strategy)
            .field("join_policy", &self.join_policy)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl Node {
    pub fn id(&self) -> &NodeId {
        &self.id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn description(&self) -> &str {
        &self.description
    }

    pub fn adjacent(&self) -> &[Edge] {
        &self.adjacent
    }

    pub fn in_degree(&self) -> usize {
        self.in_degree
    }

    pub fn retry_policy(&self) -> Option<&RetryPolicy> {
        self.retry_policy.as_ref()
    }

    pub fn failure_strategy(&self) -> FailureStrategy {
        self.failure_strategy
    }

    pub fn join_policy(&self) -> JoinPolicy {
        self.join_policy
    }

    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }
}
