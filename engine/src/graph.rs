use crate::builder::NodeBuilder;
use crate::context::Context;
use crate::error::{TaskError, ValidationError};
use crate::node::{
    Edge, EdgePredicate, FailureStrategy, JoinPolicy, Node, NodeId, RetryPolicy, TaskFn,
};
use crate::observer::ExecutionObserver;
#[cfg(feature = "influxdb")]
use crate::telemetry::InfluxClient;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// Directed acyclic collection of executable asynchronous tasks.
#[derive(Default, Clone)]
pub struct Graph {
    pub(crate) id: String,
    pub(crate) nodes: Vec<Node>,
    pub(crate) node_indices: HashMap<NodeId, usize>,
    pub(crate) observers: Vec<Arc<dyn ExecutionObserver>>,
}

impl fmt::Debug for Graph {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Graph")
            .field("id", &self.id)
            .field("node_count", &self.nodes.len())
            .field("nodes", &self.nodes)
            .field("observer_count", &self.observers.len())
            .finish()
    }
}

impl Graph {
    /// Creates a new empty graph.
    pub fn new(id: impl Into<String>) -> Self {
        Graph {
            id: id.into(),
            nodes: Vec::new(),
            node_indices: HashMap::new(),
            observers: Vec::new(),
        }
    }

    /// Returns the graph's workflow identifier.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Returns a read-only slice of all registered nodes.
    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }

    /// Returns the total number of registered nodes.
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Returns `true` if the graph contains no nodes.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Looks up a node by its internal index.
    pub fn get_node_by_index(&self, index: usize) -> Option<&Node> {
        self.nodes.get(index)
    }

    /// Looks up a node by its string identifier.
    pub fn get_node(&self, id: &str) -> Option<&Node> {
        self.node_indices.get(id).and_then(|&idx| self.nodes.get(idx))
    }

    /// Looks up the internal index of a node by its identifier.
    pub fn get_node_index(&self, id: impl AsRef<str>) -> Option<usize> {
        self.node_indices.get(id.as_ref()).copied()
    }

    /// Attaches an [`ExecutionObserver`] to receive lifecycle events for all runs of this graph.
    pub fn with_observer(mut self, observer: impl ExecutionObserver) -> Self {
        self.observers.push(Arc::new(observer));
        self
    }

    /// Registers a shared [`ExecutionObserver`] on this graph.
    pub fn add_observer(&mut self, observer: Arc<dyn ExecutionObserver>) {
        self.observers.push(observer);
    }

    /// Returns all observers attached to this graph.
    pub fn observers(&self) -> &[Arc<dyn ExecutionObserver>] {
        &self.observers
    }

    /// Attaches an InfluxDB client to this graph for automated telemetry and metrics emission.
    #[cfg(feature = "influxdb")]
    pub fn with_influx(mut self, client: InfluxClient) -> Self {
        self.observers.push(Arc::new(client));
        self
    }

    /// Registers an InfluxDB client observer on this graph.
    #[cfg(feature = "influxdb")]
    pub fn set_influx(&mut self, client: InfluxClient) {
        self.observers.push(Arc::new(client));
    }

    /// Starts building a node using the fluent builder pattern.
    ///
    /// # Example
    /// ```rust
    /// use agrafal_engine::{Graph, RetryPolicy, FailureStrategy};
    /// let mut graph = Graph::new("demo");
    /// graph.build_node("charge_card")
    ///     .name("Stripe Charge")
    ///     .description("Charges the user credit card")
    ///     .retry_policy(RetryPolicy::default())
    ///     .failure_strategy(FailureStrategy::ContinueOnError)
    ///     .run(|_ctx| async move { Ok(()) })
    ///     .unwrap();
    /// ```
    pub fn build_node(&mut self, id: impl Into<NodeId>) -> NodeBuilder<'_> {
        NodeBuilder::new(self, id)
    }

    /// Alias for [`build_node`](Self::build_node).
    pub fn node(&mut self, id: impl Into<NodeId>) -> NodeBuilder<'_> {
        self.build_node(id)
    }

    /// Adds an async node to the graph using its name as the unique `NodeId`.
    pub fn add_node<F, Fut>(
        &mut self,
        name: String,
        description: String,
        func: F,
    ) -> Result<usize, ValidationError>
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        let id = NodeId::new(&name);
        self.add_node_internal(
            id,
            name,
            description,
            func,
            None,
            FailureStrategy::default(),
            JoinPolicy::default(),
            None,
        )
    }

    /// Adds an async node with an explicit unique `NodeId`.
    pub fn add_node_with_id<F, Fut>(
        &mut self,
        id: impl Into<NodeId>,
        name: String,
        description: String,
        func: F,
    ) -> Result<usize, ValidationError>
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        self.add_node_internal(
            id.into(),
            name,
            description,
            func,
            None,
            FailureStrategy::default(),
            JoinPolicy::default(),
            None,
        )
    }

    /// Adds a node with a configured [`RetryPolicy`], using its name as the unique `NodeId`.
    pub fn add_node_with_retry<F, Fut>(
        &mut self,
        name: String,
        description: String,
        retry_policy: RetryPolicy,
        func: F,
    ) -> Result<usize, ValidationError>
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        let id = NodeId::new(&name);
        self.add_node_internal(
            id,
            name,
            description,
            func,
            Some(retry_policy),
            FailureStrategy::default(),
            JoinPolicy::default(),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn add_node_internal<F, Fut>(
        &mut self,
        id: NodeId,
        name: String,
        description: String,
        func: F,
        retry_policy: Option<RetryPolicy>,
        failure_strategy: FailureStrategy,
        join_policy: JoinPolicy,
        timeout: Option<Duration>,
    ) -> Result<usize, ValidationError>
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        if self.node_indices.contains_key(&id) {
            return Err(ValidationError::DuplicateNodeId {
                id: id.into_inner(),
            });
        }

        let index = self.nodes.len();
        let wrapped_func: TaskFn = Arc::new(move |ctx| Box::pin(func(ctx)));

        self.node_indices.insert(id.clone(), index);
        self.nodes.push(Node {
            id,
            name,
            description,
            func: wrapped_func,
            adjacent: Vec::new(),
            in_degree: 0,
            retry_policy,
            failure_strategy,
            join_policy,
            timeout,
        });
        Ok(index)
    }

    pub(crate) fn resolve_node_index(&self, id: &str) -> Result<usize, ValidationError> {
        self.node_indices
            .get(id)
            .copied()
            .ok_or_else(|| ValidationError::NodeNotFound { id: id.to_string() })
    }

    /// Sets or updates the retry policy for a node by its internal index.
    pub fn set_retry_policy(
        &mut self,
        index: usize,
        policy: RetryPolicy,
    ) -> Result<(), ValidationError> {
        let total_nodes = self.nodes.len();
        let node = self
            .nodes
            .get_mut(index)
            .ok_or(ValidationError::IndexOutOfBounds { index, total_nodes })?;
        node.retry_policy = Some(policy);
        Ok(())
    }

    /// Sets or updates the retry policy for a node by its identifier.
    pub fn set_retry_policy_by_id(
        &mut self,
        id: impl AsRef<str>,
        policy: RetryPolicy,
    ) -> Result<(), ValidationError> {
        let index = self.resolve_node_index(id.as_ref())?;
        self.set_retry_policy(index, policy)
    }

    /// Sets the failure strategy for a node by its internal index.
    pub fn set_failure_strategy(
        &mut self,
        index: usize,
        strategy: FailureStrategy,
    ) -> Result<(), ValidationError> {
        let total_nodes = self.nodes.len();
        let node = self
            .nodes
            .get_mut(index)
            .ok_or(ValidationError::IndexOutOfBounds { index, total_nodes })?;
        node.failure_strategy = strategy;
        Ok(())
    }

    /// Sets the failure strategy for a node by its identifier.
    pub fn set_failure_strategy_by_id(
        &mut self,
        id: impl AsRef<str>,
        strategy: FailureStrategy,
    ) -> Result<(), ValidationError> {
        let index = self.resolve_node_index(id.as_ref())?;
        self.set_failure_strategy(index, strategy)
    }

    /// Sets the convergence join policy for a node by its internal index.
    pub fn set_join_policy(
        &mut self,
        index: usize,
        policy: JoinPolicy,
    ) -> Result<(), ValidationError> {
        let total_nodes = self.nodes.len();
        let node = self
            .nodes
            .get_mut(index)
            .ok_or(ValidationError::IndexOutOfBounds { index, total_nodes })?;
        node.join_policy = policy;
        Ok(())
    }

    /// Sets the convergence join policy for a node by its identifier.
    pub fn set_join_policy_by_id(
        &mut self,
        id: impl AsRef<str>,
        policy: JoinPolicy,
    ) -> Result<(), ValidationError> {
        let index = self.resolve_node_index(id.as_ref())?;
        self.set_join_policy(index, policy)
    }

    /// Sets a per-attempt timeout for a node by its internal index.
    pub fn set_node_timeout(
        &mut self,
        index: usize,
        timeout: Option<Duration>,
    ) -> Result<(), ValidationError> {
        let total_nodes = self.nodes.len();
        let node = self
            .nodes
            .get_mut(index)
            .ok_or(ValidationError::IndexOutOfBounds { index, total_nodes })?;
        node.timeout = timeout;
        Ok(())
    }

    /// Sets a per-attempt timeout for a node by its identifier.
    pub fn set_node_timeout_by_id(
        &mut self,
        id: impl AsRef<str>,
        timeout: Option<Duration>,
    ) -> Result<(), ValidationError> {
        let index = self.resolve_node_index(id.as_ref())?;
        self.set_node_timeout(index, timeout)
    }

    /// Connects a sequence of nodes into a linear chain (`ids[0] -> ids[1] -> ...`).
    pub fn chain<I, S>(&mut self, ids: I) -> Result<(), ValidationError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let resolved: Vec<usize> = ids
            .into_iter()
            .map(|id| self.resolve_node_index(id.as_ref()))
            .collect::<Result<_, _>>()?;
        for pair in resolved.windows(2) {
            self.try_add_edge(pair[0], pair[1])?;
        }
        Ok(())
    }

    /// Connects a single source node to multiple target nodes (`from -> target` for each target).
    pub fn fan_out<I, S>(&mut self, from: impl AsRef<str>, targets: I) -> Result<(), ValidationError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let from_idx = self.resolve_node_index(from.as_ref())?;
        let target_indices: Vec<usize> = targets
            .into_iter()
            .map(|id| self.resolve_node_index(id.as_ref()))
            .collect::<Result<_, _>>()?;
        for to_idx in target_indices {
            self.try_add_edge(from_idx, to_idx)?;
        }
        Ok(())
    }

    /// Connects multiple source nodes into a single convergence node (`source -> to` for each source).
    pub fn fan_in<I, S>(&mut self, sources: I, to: impl AsRef<str>) -> Result<(), ValidationError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let to_idx = self.resolve_node_index(to.as_ref())?;
        let source_indices: Vec<usize> = sources
            .into_iter()
            .map(|id| self.resolve_node_index(id.as_ref()))
            .collect::<Result<_, _>>()?;
        for from_idx in source_indices {
            self.try_add_edge(from_idx, to_idx)?;
        }
        Ok(())
    }

    /// Attempts to add an unconditional directed edge using semantic node identifiers.
    pub fn try_add_edge_by_id(
        &mut self,
        from_id: impl AsRef<str>,
        to_id: impl AsRef<str>,
    ) -> Result<(), ValidationError> {
        let from_idx = self.resolve_node_index(from_id.as_ref())?;
        let to_idx = self.resolve_node_index(to_id.as_ref())?;
        self.try_add_edge(from_idx, to_idx)
    }

    /// Attempts to add an unconditional directed edge from one node to another with strict validation.
    pub fn try_add_edge(&mut self, from: usize, to: usize) -> Result<(), ValidationError> {
        self.try_add_edge_internal(from, to, None)
    }

    /// Attempts to add a conditional directed edge from one node to another.
    /// The transition to `to` only activates if `condition(&Context)` evaluates to `true`.
    pub fn try_add_conditional_edge<F>(
        &mut self,
        from: usize,
        to: usize,
        condition: F,
    ) -> Result<(), ValidationError>
    where
        F: Fn(&Context) -> bool + Send + Sync + 'static,
    {
        self.try_add_edge_internal(from, to, Some(Arc::new(condition)))
    }

    /// Attempts to add a conditional directed edge using semantic node identifiers.
    pub fn try_add_conditional_edge_by_id<F>(
        &mut self,
        from_id: impl AsRef<str>,
        to_id: impl AsRef<str>,
        condition: F,
    ) -> Result<(), ValidationError>
    where
        F: Fn(&Context) -> bool + Send + Sync + 'static,
    {
        let from_idx = self.resolve_node_index(from_id.as_ref())?;
        let to_idx = self.resolve_node_index(to_id.as_ref())?;
        self.try_add_conditional_edge(from_idx, to_idx, condition)
    }

    pub(crate) fn try_add_edge_boxed(
        &mut self,
        from: usize,
        to: usize,
        condition: Option<EdgePredicate>,
    ) -> Result<(), ValidationError> {
        self.try_add_edge_internal(from, to, condition)
    }

    fn try_add_edge_internal(
        &mut self,
        from: usize,
        to: usize,
        condition: Option<EdgePredicate>,
    ) -> Result<(), ValidationError> {
        let total = self.nodes.len();
        if from >= total {
            return Err(ValidationError::IndexOutOfBounds {
                index: from,
                total_nodes: total,
            });
        }
        if to >= total {
            return Err(ValidationError::IndexOutOfBounds {
                index: to,
                total_nodes: total,
            });
        }
        if from == to {
            return Err(ValidationError::SelfLoop { node: from });
        }
        if self.nodes[from].adjacent.iter().any(|e| e.target == to) {
            return Err(ValidationError::DuplicateEdge { from, to });
        }

        let edge = match condition {
            Some(cond) => Edge::conditional(to, cond),
            None => Edge::new(to),
        };

        self.nodes[from].adjacent.push(edge);
        self.nodes[to].in_degree += 1;
        Ok(())
    }

    /// Validates the graph structure and returns a topological ordering of node indices.
    pub fn topological_order(&self) -> Result<Vec<usize>, ValidationError> {
        let total = self.nodes.len();
        if total == 0 {
            return Ok(Vec::new());
        }

        // Verify unique node IDs, bounds, self-loops, and duplicate edges
        let mut seen_ids = HashSet::with_capacity(total);
        for (from, node) in self.nodes.iter().enumerate() {
            if !seen_ids.insert(&node.id) {
                return Err(ValidationError::DuplicateNodeId {
                    id: node.id.as_str().to_string(),
                });
            }

            let mut seen_targets = HashSet::new();
            for edge in &node.adjacent {
                let to = edge.target;
                if to >= total {
                    return Err(ValidationError::IndexOutOfBounds {
                        index: to,
                        total_nodes: total,
                    });
                }
                if to == from {
                    return Err(ValidationError::SelfLoop { node: from });
                }
                if !seen_targets.insert(to) {
                    return Err(ValidationError::DuplicateEdge { from, to });
                }
            }
        }

        // Recompute in-degrees to verify acyclicity via Kahn's algorithm
        let mut in_degrees = vec![0; total];
        for node in &self.nodes {
            for edge in &node.adjacent {
                in_degrees[edge.target] += 1;
            }
        }

        let mut queue = VecDeque::new();
        for (idx, &deg) in in_degrees.iter().enumerate() {
            if deg == 0 {
                queue.push_back(idx);
            }
        }

        let mut order = Vec::with_capacity(total);
        while let Some(curr) = queue.pop_front() {
            order.push(curr);
            for edge in &self.nodes[curr].adjacent {
                let child = edge.target;
                in_degrees[child] -= 1;
                if in_degrees[child] == 0 {
                    queue.push_back(child);
                }
            }
        }

        if order.len() != total {
            let cyclic_nodes = in_degrees
                .iter()
                .enumerate()
                .filter_map(|(idx, &deg)| if deg > 0 { Some(idx) } else { None })
                .collect();
            return Err(ValidationError::CycleDetected { cyclic_nodes });
        }

        Ok(order)
    }

    /// Validates the graph structure to guarantee directed acyclic graph (DAG) invariants.
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.topological_order().map(|_| ())
    }

    /// Generates a Mermaid.js diagram string of the DAG with escaped node labels.
    pub fn to_mermaid(&self) -> String {
        let mut mermaid = String::from("graph TD\n");

        for (i, node) in self.nodes.iter().enumerate() {
            let retry_badge = if let Some(ref p) = node.retry_policy {
                format!("<br/>[retries: {}]", p.max_retries)
            } else {
                String::new()
            };
            let strat_badge = if node.failure_strategy == FailureStrategy::ContinueOnError {
                "<br/>[continue_on_error]"
            } else {
                ""
            };
            mermaid.push_str(&format!(
                "    {}[\"{}: {}<br/><i>{}</i>{}{}\"]\n",
                i,
                escape_mermaid(node.id.as_str()),
                escape_mermaid(&node.name),
                escape_mermaid(&node.description),
                retry_badge,
                strat_badge
            ));
        }

        for (i, node) in self.nodes.iter().enumerate() {
            for edge in &node.adjacent {
                let label = if edge.condition.is_some() {
                    " -- \"[condition]\" --> "
                } else {
                    " --> "
                };
                mermaid.push_str(&format!("    {}{}{}\n", i, label, edge.target));
            }
        }

        mermaid
    }

    /// Formats a text-based topological execution plan.
    pub fn format_plan(&self) -> Result<String, ValidationError> {
        let order = self.topological_order()?;
        let mut out = String::from("Execution Plan:\n");
        for idx in order {
            let node = &self.nodes[idx];
            let retry_str = node
                .retry_policy
                .as_ref()
                .map(|p| format!(" (max retries: {})", p.max_retries))
                .unwrap_or_default();
            let strat_str = if node.failure_strategy == FailureStrategy::ContinueOnError {
                " [ContinueOnError]"
            } else {
                ""
            };
            out.push_str(&format!(
                "- Task: [{}] {} | Dependencies: {}{}{}\n  Description: {}\n",
                node.id, node.name, node.in_degree, retry_str, strat_str, node.description
            ));
        }
        Ok(out)
    }

    /// Prints a text-based topological execution plan to stdout.
    pub fn print_plan(&self) {
        match self.format_plan() {
            Ok(plan) => print!("{plan}"),
            Err(err) => println!("Invalid execution plan: {err}"),
        }
    }

    pub fn get_nodes_names_and_descriptions(&self) -> Vec<(String, String)> {
        self.nodes
            .iter()
            .map(|node| (node.name.clone(), node.description.clone()))
            .collect()
    }

    /// Returns all node indices reachable from `start_index` in BFS order.
    pub fn reachable_from(&self, start_index: usize) -> Vec<usize> {
        if start_index >= self.nodes.len() {
            return Vec::new();
        }

        let mut reachable = vec![false; self.nodes.len()];
        let mut queue = VecDeque::new();
        let mut order = Vec::new();

        reachable[start_index] = true;
        queue.push_back(start_index);

        while let Some(index) = queue.pop_front() {
            order.push(index);
            if let Some(node) = self.nodes.get(index) {
                for edge in &node.adjacent {
                    let child = edge.target;
                    if child < reachable.len() && !reachable[child] {
                        reachable[child] = true;
                        queue.push_back(child);
                    }
                }
            }
        }

        order
    }
}

fn escape_mermaid(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}
