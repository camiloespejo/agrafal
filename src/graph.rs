use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::mpsc;

/// Node struct representing a single node in a graph.
/// Each node contains a function to execute and a list of adjacent nodes.
pub type TaskError = Box<dyn std::error::Error + Send + Sync>;
pub type TaskFuture = Pin<Box<dyn Future<Output = Result<(), TaskError>> + Send>>;
pub type TaskFn = Arc<dyn Fn() -> TaskFuture + Send + Sync + 'static>;
pub struct Node {
    pub name: String,
    pub description: String,
    pub func: TaskFn,
    pub adjacent: Vec<usize>,
    pub in_degree: usize,
}

/// Graph struct representing a collection of nodes.
/// The graph can be only directed.
#[derive(Default)]
pub struct Graph {
    pub nodes: Vec<Node>,
}

impl Graph {
    /// Creates a new empty graph.
    pub fn new() -> Self {
        Graph { nodes: Vec::new() }
    }

    /// Adds an async node to the graph.
    pub fn add_node<F, Fut>(&mut self, name: String, description: String, func: F) -> usize
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        let index = self.nodes.len();

        // Wrap the user's closure so it automatically boxes and pins the Future
        let wrapped_func: TaskFn = Arc::new(move || Box::pin(func()));

        self.nodes.push(Node {
            name,
            description,
            func: wrapped_func,
            adjacent: Vec::new(),
            in_degree: 0,
        });
        index
    }

    /// Adds a directed edge from one node to another using their indices.
    pub fn add_edge(&mut self, from: usize, to: usize) {
        if from < self.nodes.len() && to < self.nodes.len() {
            self.nodes[from].adjacent.push(to);
            self.nodes[to].in_degree += 1;
        }
    }

    /// Executes the entire DAG concurrently.
    /// Returns early with an Err if any node fails, halting the rest of the graph.
    pub async fn execute_all(&self) -> Result<(), TaskError> {
        let total_nodes = self.nodes.len();
        if total_nodes == 0 {
            return Ok(());
        }

        let mut live_in_degrees: Vec<usize> = self.nodes.iter().map(|n| n.in_degree).collect();

        // The channel now sends back a tuple: (Node Index, The Result of its execution)
        let (tx, mut rx) = mpsc::channel::<(usize, Result<(), TaskError>)>(total_nodes);
        let mut completed_nodes = 0;

        // The Initial Spark
        for (i, &degree) in live_in_degrees.iter().enumerate() {
            if degree == 0 {
                self.spawn_node(i, tx.clone());
            }
        }

        // The Orchestrator Loop
        while let Some((finished_idx, result)) = rx.recv().await {
            // HALT EXECUTION: If any node throws an error, bubble it up immediately.
            // This drops the receiver (`rx`). Any currently running tasks will safely
            // fail to send their completion messages and gracefully die in the background.
            result?;

            completed_nodes += 1;
            if completed_nodes == total_nodes {
                break;
            }

            if let Some(node) = self.nodes.get(finished_idx) {
                for &child_idx in &node.adjacent {
                    live_in_degrees[child_idx] -= 1;
                    if live_in_degrees[child_idx] == 0 {
                        self.spawn_node(child_idx, tx.clone());
                    }
                }
            }
        }

        Ok(())
    }

    /// Executes the graph.
    /// Note: This executes a specific node and its immediate children.
    pub async fn execute_from(&self, start_index: usize) -> Result<(), TaskError> {
        if self.nodes.get(start_index).is_none() {
            // If the start node doesn't exist, we just return Ok.
            // You could also return a specific TaskError here if you prefer strict validation.
            return Ok(());
        }

        // 1. Discover the reachable subgraph and calculate relative in-degrees
        let mut relative_in_degrees = vec![0; self.nodes.len()];
        let mut reachable = vec![false; self.nodes.len()];

        let mut queue = vec![start_index];
        reachable[start_index] = true;

        let mut head = 0;
        // Standard Breadth-First Search (BFS) to find all downstream nodes
        while head < queue.len() {
            let curr = queue[head];
            head += 1;

            if let Some(node) = self.nodes.get(curr) {
                for &child in &node.adjacent {
                    // Only count incoming edges that originate within our subgraph
                    relative_in_degrees[child] += 1;
                    if !reachable[child] {
                        reachable[child] = true;
                        queue.push(child);
                    }
                }
            }
        }

        let total_reachable = queue.len();

        // UPDATED: The channel now expects the Result payload from the async tasks
        let (tx, mut rx) = mpsc::channel::<(usize, Result<(), TaskError>)>(total_reachable);
        let mut completed_nodes = 0;

        // 2. The Initial Spark
        // We artificially treat the start_index as having 0 dependencies for this run
        self.spawn_node(start_index, tx.clone());

        // 3. The Orchestrator Loop
        // UPDATED: We destructure the tuple to check the result of the finished node
        while let Some((finished_idx, result)) = rx.recv().await {
            // HALT EXECUTION: If a node in the subgraph fails, abort immediately
            result?;

            completed_nodes += 1;

            if completed_nodes == total_reachable {
                break;
            }

            if let Some(node) = self.nodes.get(finished_idx) {
                for &child_idx in &node.adjacent {
                    // We only process children that are part of this specific run
                    if reachable[child_idx] {
                        relative_in_degrees[child_idx] -= 1;

                        // Spawn when relative dependencies are completely met
                        if relative_in_degrees[child_idx] == 0 {
                            self.spawn_node(child_idx, tx.clone());
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Helper to spawn a Tokio task and send a completion message back to the orchestrator
    fn spawn_node(&self, index: usize, tx: mpsc::Sender<(usize, Result<(), TaskError>)>) {
        if let Some(node) = self.nodes.get(index) {
            let func = Arc::clone(&node.func);

            tokio::spawn(async move {
                // Call the closure to get the future, then await it
                let result = func().await;

                // Send the result back to the orchestrator
                let _ = tx.send((index, result)).await;
            });
        }
    }

    /// Generates a Mermaid.js diagram string of the DAG.
    /// You can paste this string into the Mermaid Live Editor to visualize your graph.
    pub fn to_mermaid(&self) -> String {
        let mut mermaid = String::from("graph TD\n");

        // Define all nodes with their descriptions
        for (i, node) in self.nodes.iter().enumerate() {
            mermaid.push_str(&format!(
                "    {}[\"{}<br/><i>{}</i>\"]\n",
                i, node.name, node.description
            ));
        }

        // Define all directed edges
        for (i, node) in self.nodes.iter().enumerate() {
            for &child_idx in &node.adjacent {
                // e.g., 0 --> 1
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
    use std::sync::{Arc, Mutex};
    use tokio::time::{Duration, sleep};

    #[cfg(feature = "backend")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_async_success_execution() {
        let mut graph = Graph::new();
        let log = Arc::new(Mutex::new(Vec::new()));

        let l_a = Arc::clone(&log);
        let node_a = graph.add_node(
            "Save Payload".into(),
            "Saves the payload".into(),
            move || {
                let l_a = Arc::clone(&l_a);
                async move {
                    sleep(Duration::from_millis(5)).await;
                    l_a.lock().unwrap().push("Saved");
                    Ok(())
                }
            },
        );

        let l_b = Arc::clone(&log);
        let node_b = graph.add_node(
            "Process Data".into(),
            "Processes the data".into(),
            move || {
                let l_b = Arc::clone(&l_b);
                async move {
                    l_b.lock().unwrap().push("Processed");
                    Ok(())
                }
            },
        );

        graph.add_edge(node_a, node_b);

        let result = graph.execute_all().await;

        assert!(result.is_ok());
        assert_eq!(log.lock().unwrap().clone(), vec!["Saved", "Processed"]);
    }

    #[cfg(feature = "backend")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_halt_on_error() {
        let mut graph = Graph::new();
        let log = Arc::new(Mutex::new(Vec::new()));

        // 1. Create Appointment Record (Succeeds)
        let l_a = Arc::clone(&log);
        let step_create = graph.add_node(
            "Create Record".into(),
            "Creates a record".into(),
            move || {
                let l_a = Arc::clone(&l_a);
                async move {
                    l_a.lock().unwrap().push("Record Created");
                    Ok(())
                }
            },
        );

        // 2. Process Stripe Payment (Fails)
        let l_b = Arc::clone(&log);
        let step_payment = graph.add_node(
            "Stripe Charge".into(),
            "Charges into Stripe".into(),
            move || {
                let l_b = Arc::clone(&l_b);
                async move {
                    l_b.lock().unwrap().push("Payment Attempted");
                    // Simulate a network failure or declined card
                    Err("Card declined".into())
                }
            },
        );

        // 3. Send Confirmation Email (Should NEVER run)
        let l_c = Arc::clone(&log);
        let step_email = graph.add_node(
            "Email Client".into(),
            "Emails the client".into(),
            move || {
                let l_c = Arc::clone(&l_c);
                async move {
                    l_c.lock().unwrap().push("Email Sent");
                    Ok(())
                }
            },
        );

        // Wire it up: Create -> Payment -> Email
        graph.add_edge(step_create, step_payment);
        graph.add_edge(step_payment, step_email);

        // Execute the graph
        let result = graph.execute_all().await;

        // Verify the orchestrator caught the error
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().to_string(), "Card declined");

        // Verify the Email node was completely skipped
        let final_log = log.lock().unwrap().clone();
        assert_eq!(final_log, vec!["Record Created", "Payment Attempted"]);
        assert!(!final_log.contains(&String::from("Email Sent").as_str()));
    }
}
