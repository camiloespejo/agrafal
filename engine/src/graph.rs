use std::collections::{HashSet, VecDeque};
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

pub type TaskError = Box<dyn Error + Send + Sync>;
pub type TaskFuture = Pin<Box<dyn Future<Output = Result<(), TaskError>> + Send>>;
pub type TaskFn = Arc<dyn Fn(Context) -> TaskFuture + Send + Sync + 'static>;

/// Validation errors indicating structural violations in the DAG.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValidationError {
    IndexOutOfBounds { index: usize, total_nodes: usize },
    SelfLoop { node: usize },
    DuplicateEdge { from: usize, to: usize },
    CycleDetected { cyclic_nodes: Vec<usize> },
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
        }
    }
}

impl Error for ValidationError {}

/// Node struct representing a single node in a graph.
/// Each node contains a function to execute, its adjacency list, and in-degree count.
pub struct Node {
    pub name: String,
    pub description: String,
    pub func: TaskFn,
    pub adjacent: Vec<usize>,
    pub in_degree: usize,
}

#[derive(Clone)]
pub struct Context {
    pub state: Arc<dashmap::DashMap<String, serde_json::Value>>,
    pub cancellation_token: CancellationToken,
}

impl Default for Context {
    fn default() -> Self {
        Self::new()
    }
}

impl Context {
    pub fn new() -> Self {
        Self {
            state: Arc::new(dashmap::DashMap::new()),
            cancellation_token: CancellationToken::new(),
        }
    }

    pub fn with_cancellation_token(token: CancellationToken) -> Self {
        Self {
            state: Arc::new(dashmap::DashMap::new()),
            cancellation_token: token,
        }
    }

    pub fn set<T: serde::Serialize>(&self, key: impl Into<String>, value: T) {
        if let Ok(val) = serde_json::to_value(value) {
            self.state.insert(key.into(), val);
        }
    }

    pub fn get<T: serde::de::DeserializeOwned>(&self, key: &str) -> Option<T> {
        self.state
            .get(key)
            .and_then(|val| serde_json::from_value(val.clone()).ok())
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.state.contains_key(key)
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

/// Graph struct representing a directed acyclic collection of executable tasks.
#[derive(Default)]
pub struct Graph {
    pub id: String,
    pub nodes: Vec<Node>,
}

impl Graph {
    /// Creates a new empty graph.
    pub fn new(id: String) -> Self {
        Graph {
            id,
            nodes: Vec::new(),
        }
    }

    /// Adds an async node to the graph.
    pub fn add_node<F, Fut>(&mut self, name: String, description: String, func: F) -> usize
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        let index = self.nodes.len();
        let wrapped_func: TaskFn = Arc::new(move |ctx| Box::pin(func(ctx)));

        self.nodes.push(Node {
            name,
            description,
            func: wrapped_func,
            adjacent: Vec::new(),
            in_degree: 0,
        });
        index
    }

    /// Attempts to add a directed edge from one node to another with strict validation.
    /// Returns an error if the edge has out-of-bounds endpoints, is a self-loop, or is a duplicate.
    pub fn try_add_edge(&mut self, from: usize, to: usize) -> Result<(), ValidationError> {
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
        if self.nodes[from].adjacent.contains(&to) {
            return Err(ValidationError::DuplicateEdge { from, to });
        }

        self.nodes[from].adjacent.push(to);
        self.nodes[to].in_degree += 1;
        Ok(())
    }

    /// Validates the graph structure to guarantee directed acyclic graph (DAG) invariants.
    ///
    /// Verifies that:
    /// 1. Node indices in adjacency lists are within bounds.
    /// 2. There are no self-loops.
    /// 3. There are no duplicate edges.
    /// 4. The graph contains no cycles (using Kahn's algorithm for topological sorting).
    pub fn validate(&self) -> Result<(), ValidationError> {
        let total = self.nodes.len();
        if total == 0 {
            return Ok(());
        }

        // Verify bounds, self-loops, and duplicate edges
        for (from, node) in self.nodes.iter().enumerate() {
            let mut seen = HashSet::new();
            for &to in &node.adjacent {
                if to >= total {
                    return Err(ValidationError::IndexOutOfBounds {
                        index: to,
                        total_nodes: total,
                    });
                }
                if to == from {
                    return Err(ValidationError::SelfLoop { node: from });
                }
                if !seen.insert(to) {
                    return Err(ValidationError::DuplicateEdge { from, to });
                }
            }
        }

        // Recompute in-degrees to verify acyclicity via Kahn's algorithm
        let mut in_degrees = vec![0; total];
        for node in &self.nodes {
            for &to in &node.adjacent {
                in_degrees[to] += 1;
            }
        }

        let mut queue = VecDeque::new();
        for (idx, &deg) in in_degrees.iter().enumerate() {
            if deg == 0 {
                queue.push_back(idx);
            }
        }

        let mut visited_count = 0;
        while let Some(curr) = queue.pop_front() {
            visited_count += 1;
            for &child in &self.nodes[curr].adjacent {
                in_degrees[child] -= 1;
                if in_degrees[child] == 0 {
                    queue.push_back(child);
                }
            }
        }

        if visited_count != total {
            let cyclic_nodes = in_degrees
                .iter()
                .enumerate()
                .filter_map(|(idx, &deg)| if deg > 0 { Some(idx) } else { None })
                .collect();
            return Err(ValidationError::CycleDetected { cyclic_nodes });
        }

        Ok(())
    }

    /// Executes the entire DAG concurrently with unbounded concurrency.
    ///
    /// Aborts execution immediately upon any task error or panic, cooperatively
    /// notifying and cancelling all in-flight sibling tasks.
    pub async fn execute_all(&self, ctx: Context) -> Result<(), TaskError> {
        self.execute_all_bounded(ctx, None).await
    }

    /// Executes the entire DAG concurrently with an optional limit on concurrent running tasks.
    pub async fn execute_all_bounded(
        &self,
        ctx: Context,
        max_concurrency: Option<usize>,
    ) -> Result<(), TaskError> {
        self.validate()?;

        let total_nodes = self.nodes.len();
        if total_nodes == 0 {
            return Ok(());
        }

        let semaphore = max_concurrency.map(|n| Arc::new(Semaphore::new(n)));
        let mut live_in_degrees: Vec<usize> = self.nodes.iter().map(|n| n.in_degree).collect();
        let mut join_set = JoinSet::new();
        let mut completed_nodes = 0;

        // Spark root nodes (in_degree == 0)
        for (i, &degree) in live_in_degrees.iter().enumerate() {
            if degree == 0 {
                self.spawn_into_set(&mut join_set, i, ctx.clone(), semaphore.clone());
            }
        }

        // Orchestrator Loop
        while let Some(join_result) = join_set.join_next().await {
            let (finished_idx, task_result) = match join_result {
                Ok(res) => res,
                Err(join_err) => {
                    ctx.cancel();
                    join_set.abort_all();
                    if join_err.is_panic() {
                        return Err(format!("Task panicked: {join_err}").into());
                    }
                    return Err(format!("Task aborted: {join_err}").into());
                }
            };

            // HALT EXECUTION: If any node fails, cancel the token and abort all running tasks
            if let Err(err) = task_result {
                ctx.cancel();
                join_set.abort_all();
                return Err(err);
            }

            completed_nodes += 1;
            if completed_nodes == total_nodes {
                break;
            }

            if let Some(node) = self.nodes.get(finished_idx) {
                for &child_idx in &node.adjacent {
                    live_in_degrees[child_idx] -= 1;
                    if live_in_degrees[child_idx] == 0 {
                        self.spawn_into_set(
                            &mut join_set,
                            child_idx,
                            ctx.clone(),
                            semaphore.clone(),
                        );
                    }
                }
            }
        }

        if completed_nodes != total_nodes {
            ctx.cancel();
            join_set.abort_all();
            return Err("Execution terminated before all nodes completed".into());
        }

        Ok(())
    }

    /// Executes the entire DAG with a timeout deadline.
    pub async fn execute_all_with_timeout(
        &self,
        ctx: Context,
        timeout_duration: Duration,
    ) -> Result<(), TaskError> {
        match tokio::time::timeout(timeout_duration, self.execute_all(ctx.clone())).await {
            Ok(result) => result,
            Err(_) => {
                ctx.cancel();
                Err(format!("Graph execution timed out after {timeout_duration:?}").into())
            }
        }
    }

    /// Executes reachable nodes starting from a specific node index.
    pub async fn execute_from(&self, start_index: usize, ctx: Context) -> Result<(), TaskError> {
        self.execute_from_bounded(start_index, ctx, None).await
    }

    /// Executes reachable nodes starting from a specific node with an optional concurrency bound.
    pub async fn execute_from_bounded(
        &self,
        start_index: usize,
        ctx: Context,
        max_concurrency: Option<usize>,
    ) -> Result<(), TaskError> {
        self.validate()?;

        if start_index >= self.nodes.len() {
            return Err(ValidationError::IndexOutOfBounds {
                index: start_index,
                total_nodes: self.nodes.len(),
            }
            .into());
        }

        // 1. Discover reachable subgraph and calculate relative in-degrees
        let mut relative_in_degrees = vec![0; self.nodes.len()];
        let mut reachable = vec![false; self.nodes.len()];

        let mut queue = vec![start_index];
        reachable[start_index] = true;

        let mut head = 0;
        while head < queue.len() {
            let curr = queue[head];
            head += 1;

            if let Some(node) = self.nodes.get(curr) {
                for &child in &node.adjacent {
                    relative_in_degrees[child] += 1;
                    if !reachable[child] {
                        reachable[child] = true;
                        queue.push(child);
                    }
                }
            }
        }

        let total_reachable = queue.len();
        let semaphore = max_concurrency.map(|n| Arc::new(Semaphore::new(n)));
        let mut join_set = JoinSet::new();
        let mut completed_nodes = 0;

        // Start node has relative in-degree 0 for this subgraph run
        self.spawn_into_set(&mut join_set, start_index, ctx.clone(), semaphore.clone());

        // Orchestrator Loop
        while let Some(join_result) = join_set.join_next().await {
            let (finished_idx, task_result) = match join_result {
                Ok(res) => res,
                Err(join_err) => {
                    ctx.cancel();
                    join_set.abort_all();
                    if join_err.is_panic() {
                        return Err(format!("Task panicked: {join_err}").into());
                    }
                    return Err(format!("Task aborted: {join_err}").into());
                }
            };

            if let Err(err) = task_result {
                ctx.cancel();
                join_set.abort_all();
                return Err(err);
            }

            completed_nodes += 1;
            if completed_nodes == total_reachable {
                break;
            }

            if let Some(node) = self.nodes.get(finished_idx) {
                for &child_idx in &node.adjacent {
                    if reachable[child_idx] {
                        relative_in_degrees[child_idx] -= 1;
                        if relative_in_degrees[child_idx] == 0 {
                            self.spawn_into_set(
                                &mut join_set,
                                child_idx,
                                ctx.clone(),
                                semaphore.clone(),
                            );
                        }
                    }
                }
            }
        }

        if completed_nodes != total_reachable {
            ctx.cancel();
            join_set.abort_all();
            return Err(
                "Subgraph execution terminated before all reachable nodes completed".into(),
            );
        }

        Ok(())
    }

    /// Helper to spawn a task into a JoinSet with backpressure and cancellation support.
    fn spawn_into_set(
        &self,
        join_set: &mut JoinSet<(usize, Result<(), TaskError>)>,
        index: usize,
        ctx: Context,
        semaphore: Option<Arc<Semaphore>>,
    ) {
        if let Some(node) = self.nodes.get(index) {
            let func = Arc::clone(&node.func);

            join_set.spawn(async move {
                let _permit = match semaphore {
                    Some(ref sem) => match sem.acquire().await {
                        Ok(p) => Some(p),
                        Err(_) => return (index, Err("Concurrency semaphore closed".into())),
                    },
                    None => None,
                };

                if ctx.is_cancelled() {
                    return (index, Err("Task cancelled".into()));
                }

                let result = func(ctx).await;
                (index, result)
            });
        }
    }

    /// Generates a Mermaid.js diagram string of the DAG.
    pub fn to_mermaid(&self) -> String {
        let mut mermaid = String::from("graph TD\n");

        for (i, node) in self.nodes.iter().enumerate() {
            mermaid.push_str(&format!(
                "    {}[\"{}<br/><i>{}</i>\"]\n",
                i, node.name, node.description
            ));
        }

        for (i, node) in self.nodes.iter().enumerate() {
            for &child_idx in &node.adjacent {
                mermaid.push_str(&format!("    {} --> {}\n", i, child_idx));
            }
        }

        mermaid
    }

    /// Prints a text-based topological execution plan to the console
    pub fn print_plan(&self) {
        println!("Execution Plan:");
        for node in &self.nodes {
            println!("- Task: {} | Dependencies: {}", node.name, node.in_degree);
            println!("  Description: {}", node.description);
        }
    }

    pub fn get_nodes_names_and_descriptions(&self) -> Vec<(String, String)> {
        self.nodes
            .iter()
            .map(|node| (node.name.clone(), node.description.clone()))
            .collect()
    }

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
                for &child in &node.adjacent {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::time::{Duration, sleep};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_async_success_execution() {
        let mut graph = Graph::new("any".into());

        let node_a = graph.add_node(
            "Save Payload".into(),
            "Saves the payload".into(),
            |ctx| async move {
                sleep(Duration::from_millis(5)).await;
                ctx.set("step1", "Saved");
                Ok(())
            },
        );

        let node_b = graph.add_node(
            "Process Data".into(),
            "Processes the data".into(),
            |ctx| async move {
                ctx.set("step2", "Processed");
                Ok(())
            },
        );

        graph.try_add_edge(node_a, node_b).expect("valid edge");

        let ctx = Context::default();
        let result = graph.execute_all(ctx.clone()).await;

        assert!(result.is_ok());
        assert_eq!(ctx.get::<String>("step1").as_deref(), Some("Saved"));
        assert_eq!(ctx.get::<String>("step2").as_deref(), Some("Processed"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_halt_on_error_and_cancel_siblings() {
        let mut graph = Graph::new("test-halt".into());

        // Step 1: Fast failing node
        graph.add_node(
            "Failing Node".into(),
            "Fails quickly".into(),
            |_ctx| async move {
                sleep(Duration::from_millis(5)).await;
                Err("Primary payment failed".into())
            },
        );

        // Step 2: Sibling node running concurrently that takes longer
        graph.add_node(
            "Slow Sibling".into(),
            "Should be cancelled when sibling fails".into(),
            |ctx| async move {
                let token = ctx.cancellation_token.clone();
                // Cooperative check or long wait
                tokio::select! {
                    _ = token.cancelled() => {
                        // Cleanly cancelled
                        Ok(())
                    }
                    _ = sleep(Duration::from_millis(50)) => {
                        // Should NEVER reach here because it should be aborted
                        ctx.set("sibling_completed", true);
                        Ok(())
                    }
                }
            },
        );

        let ctx = Context::default();
        let result = graph.execute_all(ctx.clone()).await;

        assert!(result.is_err());
        assert_eq!(result.unwrap_err().to_string(), "Primary payment failed");
        // Ensure the slow sibling was cancelled and never wrote its completion flag
        assert!(!ctx.contains_key("sibling_completed"));
    }

    #[tokio::test]
    async fn test_cycle_detection_via_validate() {
        let mut graph = Graph::new("cycle".into());

        let a = graph.add_node("A".into(), "".into(), |_| async { Ok(()) });
        let b = graph.add_node("B".into(), "".into(), |_| async { Ok(()) });
        let c = graph.add_node("C".into(), "".into(), |_| async { Ok(()) });

        // A -> B -> C -> A
        graph.try_add_edge(a, b).expect("valid edge");
        graph.try_add_edge(b, c).expect("valid edge");
        graph.try_add_edge(c, a).expect("valid edge");

        let validation = graph.validate();
        assert!(validation.is_err());
        match validation.unwrap_err() {
            ValidationError::CycleDetected { cyclic_nodes } => {
                assert_eq!(cyclic_nodes.len(), 3);
            }
            other => panic!("Expected CycleDetected, got: {other:?}"),
        }

        // Executing a cyclic graph should fail before running any task
        let ctx = Context::default();
        let res = graph.execute_all(ctx).await;
        assert!(res.is_err());
    }

    #[tokio::test]
    async fn test_duplicate_edge_and_self_loop_prevention() {
        let mut graph = Graph::new("edges".into());

        let a = graph.add_node("A".into(), "".into(), |_| async { Ok(()) });
        let b = graph.add_node("B".into(), "".into(), |_| async { Ok(()) });

        assert_eq!(
            graph.try_add_edge(a, a),
            Err(ValidationError::SelfLoop { node: a })
        );

        assert!(graph.try_add_edge(a, b).is_ok());
        assert_eq!(
            graph.try_add_edge(a, b),
            Err(ValidationError::DuplicateEdge { from: a, to: b })
        );
        // in_degree should be exactly 1, not 2
        assert_eq!(graph.nodes[b].in_degree, 1);
    }

    #[tokio::test]
    async fn test_graph_timeout() {
        let mut graph = Graph::new("timeout".into());

        graph.add_node(
            "Hanging Task".into(),
            "Sleeps indefinitely".into(),
            |_| async move {
                sleep(Duration::from_secs(10)).await;
                Ok(())
            },
        );

        let ctx = Context::default();
        let result = graph
            .execute_all_with_timeout(ctx.clone(), Duration::from_millis(20))
            .await;

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("timed out"));
        assert!(ctx.is_cancelled());
    }

    #[tokio::test]
    async fn test_concurrency_bounding() {
        let mut graph = Graph::new("concurrency".into());
        let running_count = Arc::new(AtomicUsize::new(0));
        let max_observed = Arc::new(AtomicUsize::new(0));

        for i in 0..10 {
            let running = running_count.clone();
            let max_obs = max_observed.clone();
            graph.add_node(format!("Task {i}"), "".into(), move |_| {
                let running = running.clone();
                let max_obs = max_obs.clone();
                async move {
                    let current = running.fetch_add(1, Ordering::SeqCst) + 1;
                    max_obs.fetch_max(current, Ordering::SeqCst);
                    sleep(Duration::from_millis(15)).await;
                    running.fetch_sub(1, Ordering::SeqCst);
                    Ok(())
                }
            });
        }

        let ctx = Context::default();
        // Limit concurrency to at most 2 simultaneous tasks
        let res = graph.execute_all_bounded(ctx, Some(2)).await;

        assert!(res.is_ok());
        assert!(
            max_observed.load(Ordering::SeqCst) <= 2,
            "Max observed concurrency should never exceed 2"
        );
    }
}
