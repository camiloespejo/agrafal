use crate::context::Context;
use crate::error::{TaskError, ValidationError};
use crate::graph::Graph;
use crate::node::{EdgePredicate, FailureStrategy, JoinPolicy, NodeId, RetryPolicy};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

/// Fluent builder for constructing and attaching a node (and optional incoming edges) to a [`Graph`].
pub struct NodeBuilder<'a> {
    graph: &'a mut Graph,
    id: NodeId,
    name: Option<String>,
    description: Option<String>,
    retry_policy: Option<RetryPolicy>,
    failure_strategy: FailureStrategy,
    join_policy: JoinPolicy,
    timeout: Option<Duration>,
    incoming: Vec<(NodeId, Option<EdgePredicate>)>,
}

impl<'a> NodeBuilder<'a> {
    /// Creates a new `NodeBuilder` attached to a `Graph` with the given `NodeId`.
    pub fn new(graph: &'a mut Graph, id: impl Into<NodeId>) -> Self {
        Self {
            graph,
            id: id.into(),
            name: None,
            description: None,
            retry_policy: None,
            failure_strategy: FailureStrategy::default(),
            join_policy: JoinPolicy::default(),
            timeout: None,
            incoming: Vec::new(),
        }
    }

    /// Sets the human-readable display name of the node.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Sets the description of what the node does.
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Configures a [`RetryPolicy`] for automatic exponential backoff retries.
    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = Some(policy);
        self
    }

    /// Configures the [`FailureStrategy`] (`FailFast` or `ContinueOnError`).
    pub fn failure_strategy(mut self, strategy: FailureStrategy) -> Self {
        self.failure_strategy = strategy;
        self
    }

    /// Configures the [`JoinPolicy`] controlling multi-parent convergence behavior.
    pub fn join_policy(mut self, policy: JoinPolicy) -> Self {
        self.join_policy = policy;
        self
    }

    /// Configures a per-attempt execution timeout for this node.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Declares an unconditional dependency on an already-registered parent node (`parent -> self`).
    pub fn after(mut self, parent: impl Into<NodeId>) -> Self {
        self.incoming.push((parent.into(), None));
        self
    }

    /// Declares unconditional dependencies on multiple already-registered parent nodes.
    pub fn after_all<I, S>(mut self, parents: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<NodeId>,
    {
        for parent in parents {
            self.incoming.push((parent.into(), None));
        }
        self
    }

    /// Declares a conditional dependency on an already-registered parent node (`parent --[cond]--> self`).
    pub fn after_if<F>(mut self, parent: impl Into<NodeId>, condition: F) -> Self
    where
        F: Fn(&Context) -> bool + Send + Sync + 'static,
    {
        self.incoming.push((parent.into(), Some(Arc::new(condition))));
        self
    }

    /// Finishes building the node with an async closure and atomically registers the node
    /// along with any `.after(...)` / `.after_if(...)` incoming edges.
    pub fn run<F, Fut>(self, func: F) -> Result<usize, ValidationError>
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        // Pre-validate everything before mutating the graph so failures leave no partial state
        if self.graph.node_indices.contains_key(&self.id) {
            return Err(ValidationError::DuplicateNodeId {
                id: self.id.into_inner(),
            });
        }

        let target_idx = self.graph.nodes.len();
        let mut resolved_parents: Vec<(usize, Option<EdgePredicate>)> =
            Vec::with_capacity(self.incoming.len());
        let mut seen_parents = HashSet::with_capacity(self.incoming.len());

        for (parent_id, condition) in self.incoming {
            if parent_id == self.id {
                return Err(ValidationError::SelfLoop { node: target_idx });
            }
            let parent_idx = self.graph.resolve_node_index(parent_id.as_str())?;
            if !seen_parents.insert(parent_idx) {
                return Err(ValidationError::DuplicateEdge {
                    from: parent_idx,
                    to: target_idx,
                });
            }
            resolved_parents.push((parent_idx, condition));
        }

        let name = self.name.unwrap_or_else(|| self.id.as_str().to_string());
        let description = self.description.unwrap_or_default();

        let node_idx = self.graph.add_node_internal(
            self.id,
            name,
            description,
            func,
            self.retry_policy,
            self.failure_strategy,
            self.join_policy,
            self.timeout,
        )?;

        for (parent_idx, condition) in resolved_parents {
            self.graph
                .try_add_edge_boxed(parent_idx, node_idx, condition)?;
        }

        Ok(node_idx)
    }

    /// Shorthand for registering a lightweight synchronous task closure without `async move`.
    pub fn run_sync<F>(self, func: F) -> Result<usize, ValidationError>
    where
        F: Fn(Context) -> Result<(), TaskError> + Send + Sync + 'static,
    {
        let func = Arc::new(func);
        self.run(move |ctx| {
            let func = Arc::clone(&func);
            async move { func(ctx) }
        })
    }

    /// Shorthand for registering a CPU-intensive or blocking file-I/O task that executes on
    /// Tokio's blocking thread pool (`tokio::task::spawn_blocking`).
    pub fn run_blocking<F>(self, func: F) -> Result<usize, ValidationError>
    where
        F: Fn(Context) -> Result<(), TaskError> + Send + Sync + 'static,
    {
        let func = Arc::new(func);
        self.run(move |ctx| {
            let func = Arc::clone(&func);
            async move {
                tokio::task::spawn_blocking(move || func(ctx))
                    .await
                    .map_err(|err| -> TaskError {
                        format!("Blocking task join error: {err}").into()
                    })?
            }
        })
    }
}
