use crate::checkpoint::{Checkpoint, RunId, RunStatus};
use crate::context::Context;
use crate::error::{ExecutionError, TaskError, ValidationError};
use crate::graph::Graph;
use crate::node::{ExecutionReport, FailureStrategy, JoinPolicy, NodeId, NodeStatus};
use crate::observer::{ExecutionEvent, ExecutionObserver, WorkflowOutcome};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio::task::{Id as TaskId, JoinSet};
use tracing::{Instrument, Span, debug, error, info, info_span, warn};

/// Configuration options controlling a single DAG execution run.
#[derive(Clone, Default)]
pub struct ExecutionOptions {
    pub max_concurrency: Option<NonZeroUsize>,
    pub timeout: Option<Duration>,
    pub start_node: Option<NodeId>,
    pub observers: Vec<Arc<dyn ExecutionObserver>>,
    pub checkpoint: Option<Checkpoint>,
}

impl fmt::Debug for ExecutionOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExecutionOptions")
            .field("max_concurrency", &self.max_concurrency)
            .field("timeout", &self.timeout)
            .field("start_node", &self.start_node)
            .field("observer_count", &self.observers.len())
            .field("has_checkpoint", &self.checkpoint.is_some())
            .finish()
    }
}

impl ExecutionOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the maximum number of concurrently executing nodes.
    pub fn with_max_concurrency(mut self, max_concurrency: NonZeroUsize) -> Self {
        self.max_concurrency = Some(max_concurrency);
        self
    }

    /// Sets the maximum number of concurrently executing nodes, rejecting `0`.
    pub fn try_with_max_concurrency(
        mut self,
        max_concurrency: usize,
    ) -> Result<Self, ValidationError> {
        let non_zero = NonZeroUsize::new(max_concurrency).ok_or_else(|| {
            ValidationError::InvalidConfiguration {
                message: "max_concurrency must be greater than 0".to_string(),
            }
        })?;
        self.max_concurrency = Some(non_zero);
        Ok(self)
    }

    /// Sets an overall deadline for the workflow execution.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Restricts execution to the subgraph reachable from the given [`NodeId`].
    pub fn with_start_node(mut self, id: impl Into<NodeId>) -> Self {
        self.start_node = Some(id.into());
        self
    }

    /// Attaches a per-run [`ExecutionObserver`] (e.g., checkpointer or SSE streamer).
    pub fn with_observer(mut self, observer: impl ExecutionObserver) -> Self {
        self.observers.push(Arc::new(observer));
        self
    }

    /// Attaches a shared per-run [`ExecutionObserver`].
    pub fn with_shared_observer(mut self, observer: Arc<dyn ExecutionObserver>) -> Self {
        self.observers.push(observer);
        self
    }

    /// Resumes execution from a saved [`Checkpoint`], skipping already-succeeded nodes.
    pub fn with_checkpoint(mut self, checkpoint: Checkpoint) -> Self {
        self.checkpoint = Some(checkpoint);
        self
    }
}

enum TaskOutcome {
    Succeeded,
    Failed(TaskError),
    Cancelled,
}

struct TaskResult {
    index: usize,
    outcome: TaskOutcome,
    attempts: u32,
    duration: Duration,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SkipCause {
    ConditionOrSkip,
    UpstreamFailure,
}

struct ExecutionRunner<'a> {
    graph: &'a Graph,
    ctx: Context,
    semaphore: Option<Arc<Semaphore>>,
    observers: Arc<[Arc<dyn ExecutionObserver>]>,
    reachable: Vec<bool>,
    total_target_nodes: usize,
    live_in_degrees: Vec<usize>,
    expected_in_degrees: Vec<usize>,
    active_parent_signals: Vec<usize>,
    failed_parent_signals: Vec<bool>,
    failed_parent_names: Vec<Option<NodeId>>,
    node_completed: Vec<bool>,
    node_results: HashMap<NodeId, NodeStatus>,
    join_set: JoinSet<TaskResult>,
    active_tasks: HashMap<TaskId, usize>,
    completed_nodes: usize,
    start_time: Instant,
    workflow_span: Span,
}

impl<'a> ExecutionRunner<'a> {
    fn new(
        graph: &'a Graph,
        ctx: Context,
        start_index: Option<usize>,
        max_concurrency: Option<NonZeroUsize>,
        extra_observers: Vec<Arc<dyn ExecutionObserver>>,
    ) -> Result<(Self, Vec<usize>), ExecutionError> {
        let total_nodes = graph.nodes.len();
        let (reachable, expected_in_degrees, roots, total_target_nodes) = match start_index {
            None => {
                let mut in_degrees = vec![0usize; total_nodes];
                for node in &graph.nodes {
                    for edge in &node.adjacent {
                        in_degrees[edge.target] += 1;
                    }
                }
                let roots: Vec<usize> = in_degrees
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &deg)| if deg == 0 { Some(i) } else { None })
                    .collect();
                (vec![true; total_nodes], in_degrees, roots, total_nodes)
            }
            Some(start_idx) => {
                if start_idx >= total_nodes {
                    return Err(ValidationError::IndexOutOfBounds {
                        index: start_idx,
                        total_nodes,
                    }
                    .into());
                }

                let mut reachable = vec![false; total_nodes];
                let mut relative_in_degrees = vec![0usize; total_nodes];
                let mut queue = VecDeque::new();
                reachable[start_idx] = true;
                queue.push_back(start_idx);
                let mut count = 0usize;

                while let Some(curr) = queue.pop_front() {
                    count += 1;
                    for edge in &graph.nodes[curr].adjacent {
                        let child = edge.target;
                        relative_in_degrees[child] += 1;
                        if !reachable[child] {
                            reachable[child] = true;
                            queue.push_back(child);
                        }
                    }
                }

                (reachable, relative_in_degrees, vec![start_idx], count)
            }
        };

        let mut combined_observers =
            Vec::with_capacity(graph.observers.len() + extra_observers.len());
        combined_observers.extend(graph.observers.iter().cloned());
        combined_observers.extend(extra_observers);

        let workflow_span = info_span!(
            "workflow_execution",
            workflow_id = %graph.id,
            total_nodes = total_target_nodes,
        );

        let runner = Self {
            graph,
            ctx,
            semaphore: max_concurrency.map(|n| Arc::new(Semaphore::new(n.get()))),
            observers: combined_observers.into(),
            reachable,
            total_target_nodes,
            live_in_degrees: expected_in_degrees.clone(),
            expected_in_degrees,
            active_parent_signals: vec![0; total_nodes],
            failed_parent_signals: vec![false; total_nodes],
            failed_parent_names: vec![None; total_nodes],
            node_completed: vec![false; total_nodes],
            node_results: HashMap::with_capacity(total_target_nodes),
            join_set: JoinSet::new(),
            active_tasks: HashMap::new(),
            completed_nodes: 0,
            start_time: Instant::now(),
            workflow_span,
        };

        Ok((runner, roots))
    }

    async fn run(
        self,
        roots: Vec<usize>,
        topo_order: Vec<usize>,
        checkpoint: Option<Checkpoint>,
        timeout: Option<Duration>,
    ) -> Result<ExecutionReport, ExecutionError> {
        let span = self.workflow_span.clone();
        self.run_inner(roots, topo_order, checkpoint, timeout)
            .instrument(span)
            .await
    }

    async fn run_inner(
        mut self,
        roots: Vec<usize>,
        topo_order: Vec<usize>,
        checkpoint: Option<Checkpoint>,
        timeout: Option<Duration>,
    ) -> Result<ExecutionReport, ExecutionError> {
        info!("Starting workflow execution");
        self.notify_observers(&ExecutionEvent::WorkflowStarted {
            workflow_id: self.graph.id.clone(),
            total_nodes: self.total_target_nodes,
        });

        if self.total_target_nodes == 0 {
            let report = self.build_report();
            self.emit_workflow_summary(&report, WorkflowOutcome::Succeeded);
            return Ok(report);
        }

        if self.ctx.is_cancelled() {
            let report = self.build_report();
            self.emit_workflow_summary(&report, WorkflowOutcome::Cancelled);
            return Err(ExecutionError::Cancelled {
                report: Box::new(report),
            });
        }

        if let Some(cp) = checkpoint {
            self.ctx.seed_missing(&cp.context_snapshot);

            let mut pre_succeeded = vec![false; self.graph.nodes.len()];
            for (idx, node) in self.graph.nodes.iter().enumerate() {
                if self.reachable[idx]
                    && matches!(
                        cp.node_results.get(&node.id),
                        Some(NodeStatus::Succeeded { .. })
                    )
                {
                    pre_succeeded[idx] = true;
                }
            }

            for idx in topo_order {
                if !self.reachable[idx] || self.node_completed[idx] {
                    continue;
                }

                if pre_succeeded[idx] {
                    let node = &self.graph.nodes[idx];
                    self.node_completed[idx] = true;
                    self.completed_nodes += 1;

                    if let Some(prev_status) = cp.node_results.get(&node.id) {
                        self.node_results
                            .insert(node.id.clone(), prev_status.clone());
                    }

                    for edge in &node.adjacent {
                        let child_idx = edge.target;
                        if !self.reachable[child_idx] || pre_succeeded[child_idx] {
                            continue;
                        }

                        let cond_met = match catch_unwind(AssertUnwindSafe(|| {
                            edge.is_condition_met(&self.ctx)
                        })) {
                            Ok(val) => val,
                            Err(payload) => {
                                let message = panic_payload_to_string(payload);
                                let to_id = self.graph.nodes[child_idx].id.clone();
                                error!(
                                    from = %node.id,
                                    to = %to_id,
                                    panic = %message,
                                    "Edge predicate panicked during checkpoint resume"
                                );
                                self.ctx.cancel();
                                self.abort_and_drain().await;
                                let report = self.build_report();
                                self.emit_workflow_summary(&report, WorkflowOutcome::Failed);
                                return Err(ExecutionError::PredicatePanicked {
                                    from: node.id.clone(),
                                    to: to_id,
                                    message,
                                    report: Box::new(report),
                                });
                            }
                        };

                        self.live_in_degrees[child_idx] -= 1;
                        if cond_met {
                            self.active_parent_signals[child_idx] += 1;
                        }
                    }
                } else if self.live_in_degrees[idx] == 0 {
                    if self.expected_in_degrees[idx] == 0 {
                        self.spawn_node(idx);
                    } else {
                        self.resolve_ready_child(idx, "Edge condition evaluated to false");
                    }
                }
            }
        } else {
            for root in roots {
                self.spawn_node(root);
            }
        }

        let cancel_token = self.ctx.token();
        let deadline = timeout.map(|d| tokio::time::Instant::now() + d);

        while self.completed_nodes < self.total_target_nodes {
            let next_join = match (deadline, timeout) {
                (Some(dl), Some(timeout_dur)) => {
                    tokio::select! {
                        biased;
                        _ = tokio::time::sleep_until(dl) => {
                            self.ctx.cancel();
                            self.abort_and_drain().await;
                            warn!(
                                workflow_id = %self.graph.id,
                                timeout = ?timeout_dur,
                                "Workflow timed out"
                            );
                            let report = self.build_report();
                            self.emit_workflow_summary(&report, WorkflowOutcome::TimedOut);
                            return Err(ExecutionError::TimedOut {
                                duration: timeout_dur,
                                report: Box::new(report),
                            });
                        }
                        _ = cancel_token.cancelled() => {
                            self.abort_and_drain().await;
                            warn!(workflow_id = %self.graph.id, "Workflow cancelled");
                            let report = self.build_report();
                            self.emit_workflow_summary(&report, WorkflowOutcome::Cancelled);
                            return Err(ExecutionError::Cancelled {
                                report: Box::new(report),
                            });
                        }
                        res = self.join_set.join_next() => res,
                    }
                }
                _ => {
                    tokio::select! {
                        biased;
                        _ = cancel_token.cancelled() => {
                            self.abort_and_drain().await;
                            warn!(workflow_id = %self.graph.id, "Workflow cancelled");
                            let report = self.build_report();
                            self.emit_workflow_summary(&report, WorkflowOutcome::Cancelled);
                            return Err(ExecutionError::Cancelled {
                                report: Box::new(report),
                            });
                        }
                        res = self.join_set.join_next() => res,
                    }
                }
            };

            let Some(join_result) = next_join else {
                break;
            };

            let task_res = match join_result {
                Ok(res) => res,
                Err(join_err) => {
                    let panicked_node = self
                        .active_tasks
                        .remove(&join_err.id())
                        .and_then(|idx| self.graph.nodes.get(idx));

                    self.ctx.cancel();
                    self.abort_and_drain().await;

                    let message = join_err.to_string();
                    error!(error = %message, "Task runner aborted");

                    if let Some(node) = panicked_node {
                        let status = NodeStatus::Failed {
                            error: format!("Task panicked: {message}"),
                            attempts: 1,
                            duration_ms: 0,
                        };
                        self.node_results.insert(node.id.clone(), status.clone());
                        self.notify_observers(&ExecutionEvent::NodeCompleted {
                            workflow_id: self.graph.id.clone(),
                            node_id: node.id.clone(),
                            status,
                        });
                    }

                    let report = self.build_report();
                    self.emit_workflow_summary(&report, WorkflowOutcome::Failed);

                    if join_err.is_panic() {
                        return Err(ExecutionError::TaskPanicked {
                            node_id: panicked_node.map(|n| n.id.clone()),
                            message,
                            report: Box::new(report),
                        });
                    }
                    return Err(ExecutionError::Aborted {
                        message,
                        report: Box::new(report),
                    });
                }
            };

            let finished_idx = task_res.index;
            let node = &self.graph.nodes[finished_idx];
            self.node_completed[finished_idx] = true;
            self.completed_nodes += 1;

            let dur_ms = duration_to_ms(task_res.duration);

            match task_res.outcome {
                TaskOutcome::Cancelled => {
                    warn!(
                        node_id = %node.id,
                        attempts = task_res.attempts,
                        duration_ms = dur_ms,
                        "Node cancelled"
                    );
                    let status = NodeStatus::Cancelled {
                        attempts: task_res.attempts,
                        duration_ms: dur_ms,
                    };
                    self.node_results.insert(node.id.clone(), status.clone());
                    self.notify_observers(&ExecutionEvent::NodeCompleted {
                        workflow_id: self.graph.id.clone(),
                        node_id: node.id.clone(),
                        status,
                    });
                    self.abort_and_drain().await;
                    let report = self.build_report();
                    self.emit_workflow_summary(&report, WorkflowOutcome::Cancelled);
                    return Err(ExecutionError::Cancelled {
                        report: Box::new(report),
                    });
                }
                TaskOutcome::Succeeded => {
                    info!(
                        node_id = %node.id,
                        duration_ms = dur_ms,
                        attempts = task_res.attempts,
                        "Node succeeded"
                    );

                    let status = NodeStatus::Succeeded {
                        attempts: task_res.attempts,
                        duration_ms: dur_ms,
                    };
                    self.node_results.insert(node.id.clone(), status.clone());
                    self.notify_observers(&ExecutionEvent::NodeCompleted {
                        workflow_id: self.graph.id.clone(),
                        node_id: node.id.clone(),
                        status,
                    });

                    for edge in &node.adjacent {
                        let child_idx = edge.target;
                        if !self.reachable[child_idx] || self.node_completed[child_idx] {
                            continue;
                        }

                        let cond_met = match catch_unwind(AssertUnwindSafe(|| {
                            edge.is_condition_met(&self.ctx)
                        })) {
                            Ok(val) => val,
                            Err(payload) => {
                                let message = panic_payload_to_string(payload);
                                let to_id = self.graph.nodes[child_idx].id.clone();
                                error!(
                                    from = %node.id,
                                    to = %to_id,
                                    panic = %message,
                                    "Edge predicate panicked"
                                );
                                self.ctx.cancel();
                                self.abort_and_drain().await;
                                let report = self.build_report();
                                self.emit_workflow_summary(&report, WorkflowOutcome::Failed);
                                return Err(ExecutionError::PredicatePanicked {
                                    from: node.id.clone(),
                                    to: to_id,
                                    message,
                                    report: Box::new(report),
                                });
                            }
                        };

                        self.live_in_degrees[child_idx] -= 1;
                        if cond_met {
                            self.active_parent_signals[child_idx] += 1;
                        }

                        if self.live_in_degrees[child_idx] == 0 {
                            self.resolve_ready_child(
                                child_idx,
                                "Edge condition evaluated to false",
                            );
                        }
                    }
                }
                TaskOutcome::Failed(err) => {
                    let err_msg = err.to_string();
                    warn!(
                        node_id = %node.id,
                        error = %err_msg,
                        attempts = task_res.attempts,
                        duration_ms = dur_ms,
                        "Node failed"
                    );

                    let status = NodeStatus::Failed {
                        error: err_msg.clone(),
                        attempts: task_res.attempts,
                        duration_ms: dur_ms,
                    };
                    self.node_results.insert(node.id.clone(), status.clone());
                    self.notify_observers(&ExecutionEvent::NodeCompleted {
                        workflow_id: self.graph.id.clone(),
                        node_id: node.id.clone(),
                        status,
                    });

                    match node.failure_strategy {
                        FailureStrategy::FailFast => {
                            self.ctx.cancel();
                            self.abort_and_drain().await;
                            let report = self.build_report();
                            self.emit_workflow_summary(&report, WorkflowOutcome::Failed);
                            return Err(ExecutionError::TaskFailed {
                                node_id: node.id.clone(),
                                error: err_msg,
                                source: Some(err),
                                report: Box::new(report),
                            });
                        }
                        FailureStrategy::ContinueOnError => {
                            for edge in &node.adjacent {
                                let child_idx = edge.target;
                                if !self.reachable[child_idx] || self.node_completed[child_idx] {
                                    continue;
                                }

                                self.live_in_degrees[child_idx] -= 1;
                                self.failed_parent_signals[child_idx] = true;
                                if self.failed_parent_names[child_idx].is_none() {
                                    self.failed_parent_names[child_idx] = Some(node.id.clone());
                                }

                                if self.live_in_degrees[child_idx] == 0 {
                                    let fallback_reason =
                                        format!("Upstream parent '{}' failed", node.id);
                                    self.resolve_ready_child(child_idx, &fallback_reason);
                                }
                            }
                        }
                    }
                }
            }
        }

        if self.completed_nodes != self.total_target_nodes {
            self.ctx.cancel();
            self.abort_and_drain().await;
            let report = self.build_report();
            self.emit_workflow_summary(&report, WorkflowOutcome::Failed);
            return Err(ExecutionError::Aborted {
                message: "Execution terminated before all scheduled nodes completed".to_string(),
                report: Box::new(report),
            });
        }

        let report = self.build_report();
        let outcome = if report.is_success() {
            WorkflowOutcome::Succeeded
        } else {
            WorkflowOutcome::Failed
        };
        self.emit_workflow_summary(&report, outcome);

        Ok(report)
    }

    fn resolve_ready_child(&mut self, child_idx: usize, default_skip_reason: &str) {
        let child_node = &self.graph.nodes[child_idx];
        let active = self.active_parent_signals[child_idx];
        let expected = self.expected_in_degrees[child_idx];
        let has_failed_parent = self.failed_parent_signals[child_idx];

        let should_run = match child_node.join_policy {
            JoinPolicy::NoneFailed => !has_failed_parent && active > 0,
            JoinPolicy::AllParents => !has_failed_parent && active == expected,
            JoinPolicy::AnyParent => active > 0,
        };

        if should_run {
            self.spawn_node(child_idx);
        } else if has_failed_parent {
            let reason = match &self.failed_parent_names[child_idx] {
                Some(parent_id) => format!("Upstream parent '{parent_id}' failed"),
                None => default_skip_reason.to_string(),
            };
            self.cascade_skip(child_idx, reason, SkipCause::UpstreamFailure);
        } else {
            let reason = if child_node.join_policy == JoinPolicy::AllParents && active > 0 {
                "Not all incoming parent dependencies were satisfied".to_string()
            } else {
                default_skip_reason.to_string()
            };
            self.cascade_skip(child_idx, reason, SkipCause::ConditionOrSkip);
        }
    }

    fn cascade_skip(&mut self, start_idx: usize, reason: String, initial_cause: SkipCause) {
        let mut queue = VecDeque::new();
        queue.push_back((start_idx, reason, initial_cause));

        while let Some((curr_idx, curr_reason, curr_cause)) = queue.pop_front() {
            if self.node_completed[curr_idx] {
                continue;
            }

            let curr_node = &self.graph.nodes[curr_idx];
            self.node_completed[curr_idx] = true;
            self.completed_nodes += 1;

            info!(
                node_id = %curr_node.id,
                reason = %curr_reason,
                "Node skipped"
            );

            let status = NodeStatus::Skipped {
                reason: curr_reason,
            };
            self.node_results
                .insert(curr_node.id.clone(), status.clone());
            self.notify_observers(&ExecutionEvent::NodeCompleted {
                workflow_id: self.graph.id.clone(),
                node_id: curr_node.id.clone(),
                status,
            });

            let failed_origin = self.failed_parent_names[curr_idx].clone();

            for edge in &curr_node.adjacent {
                let child_idx = edge.target;
                if !self.reachable[child_idx] || self.node_completed[child_idx] {
                    continue;
                }

                self.live_in_degrees[child_idx] -= 1;

                if curr_cause == SkipCause::UpstreamFailure {
                    self.failed_parent_signals[child_idx] = true;
                    if self.failed_parent_names[child_idx].is_none() {
                        self.failed_parent_names[child_idx] = failed_origin.clone();
                    }
                }

                if self.live_in_degrees[child_idx] == 0 {
                    let child_node = &self.graph.nodes[child_idx];
                    let active = self.active_parent_signals[child_idx];
                    let expected = self.expected_in_degrees[child_idx];
                    let has_failed_parent = self.failed_parent_signals[child_idx];

                    let should_run = match child_node.join_policy {
                        JoinPolicy::NoneFailed => !has_failed_parent && active > 0,
                        JoinPolicy::AllParents => !has_failed_parent && active == expected,
                        JoinPolicy::AnyParent => active > 0,
                    };

                    if should_run {
                        self.spawn_node(child_idx);
                    } else if has_failed_parent {
                        let next_reason = match &self.failed_parent_names[child_idx] {
                            Some(parent_id) => format!("Upstream parent '{parent_id}' failed"),
                            None => format!("Upstream parent '{}' was skipped", curr_node.id),
                        };
                        queue.push_back((child_idx, next_reason, SkipCause::UpstreamFailure));
                    } else {
                        let next_reason = format!("Upstream parent '{}' was skipped", curr_node.id);
                        queue.push_back((child_idx, next_reason, SkipCause::ConditionOrSkip));
                    }
                }
            }
        }
    }

    fn spawn_node(&mut self, index: usize) {
        let Some(node) = self.graph.nodes.get(index) else {
            return;
        };

        let func = Arc::clone(&node.func);
        let retry_policy = node.retry_policy.clone();
        let node_timeout = node.timeout;
        let node_id = node.id.clone();
        let workflow_id = self.graph.id.clone();
        let ctx = if self.observers.is_empty() {
            self.ctx.clone()
        } else {
            let obs = Arc::clone(&self.observers);
            let wf_id = workflow_id.clone();
            let n_id = node_id.clone();
            self.ctx.with_log_sink(Arc::new(move |level, message| {
                emit_to_observers(
                    &obs,
                    &ExecutionEvent::NodeLog {
                        workflow_id: wf_id.clone(),
                        node_id: n_id.clone(),
                        level,
                        message,
                    },
                );
            }))
        };
        let semaphore = self.semaphore.clone();
        let observers = Arc::clone(&self.observers);

        let node_span = info_span!(
            parent: &self.workflow_span,
            "node_execution",
            workflow_id = %workflow_id,
            node_id = %node_id,
        );

        let handle = self.join_set.spawn(
            async move {
                let mut attempts: u32 = 0;
                let mut exec_elapsed = Duration::ZERO;
                let cancel_token = ctx.token();

                loop {
                    if ctx.is_cancelled() {
                        return TaskResult {
                            index,
                            outcome: TaskOutcome::Cancelled,
                            attempts,
                            duration: exec_elapsed,
                        };
                    }

                    let permit = match semaphore {
                        Some(ref sem) => {
                            tokio::select! {
                                biased;
                                _ = cancel_token.cancelled() => {
                                    return TaskResult {
                                        index,
                                        outcome: TaskOutcome::Cancelled,
                                        attempts,
                                        duration: exec_elapsed,
                                    };
                                }
                                acq = sem.acquire() => match acq {
                                    Ok(p) => Some(p),
                                    Err(_) => {
                                        return TaskResult {
                                            index,
                                            outcome: TaskOutcome::Failed(
                                                "Concurrency semaphore closed".into(),
                                            ),
                                            attempts,
                                            duration: exec_elapsed,
                                        };
                                    }
                                }
                            }
                        }
                        None => None,
                    };

                    if ctx.is_cancelled() {
                        drop(permit);
                        return TaskResult {
                            index,
                            outcome: TaskOutcome::Cancelled,
                            attempts,
                            duration: exec_elapsed,
                        };
                    }

                    attempts += 1;
                    debug!(attempt = attempts, "Starting task attempt");
                    if !observers.is_empty() {
                        emit_to_observers(
                            &observers,
                            &ExecutionEvent::NodeStarted {
                                workflow_id: workflow_id.clone(),
                                node_id: node_id.clone(),
                                attempt: attempts,
                            },
                        );
                    }

                    let attempt_start = Instant::now();
                    let result = match node_timeout {
                        Some(dur) => match tokio::time::timeout(dur, func(ctx.clone())).await {
                            Ok(res) => res,
                            Err(_) => {
                                Err(format!("Node '{node_id}' timed out after {dur:?}").into())
                            }
                        },
                        None => func(ctx.clone()).await,
                    };
                    exec_elapsed += attempt_start.elapsed();

                    // Release concurrency permit before retry backoff sleep
                    drop(permit);

                    match result {
                        Ok(()) => {
                            debug!(
                                attempts = attempts,
                                duration_ms = duration_to_ms(exec_elapsed),
                                "Task attempt succeeded"
                            );
                            return TaskResult {
                                index,
                                outcome: TaskOutcome::Succeeded,
                                attempts,
                                duration: exec_elapsed,
                            };
                        }
                        Err(err) => {
                            if ctx.is_cancelled() {
                                return TaskResult {
                                    index,
                                    outcome: TaskOutcome::Cancelled,
                                    attempts,
                                    duration: exec_elapsed,
                                };
                            }

                            if let Some(ref policy) = retry_policy
                                && attempts <= policy.max_retries
                                && policy.should_retry(&err)
                            {
                                let backoff = policy.next_backoff(attempts);
                                let backoff_ms = duration_to_ms(backoff);
                                warn!(
                                    attempt = attempts,
                                    backoff_ms = backoff_ms,
                                    error = %err,
                                    "Task attempt failed; retrying with backoff"
                                );
                                if !observers.is_empty() {
                                    emit_to_observers(
                                        &observers,
                                        &ExecutionEvent::NodeRetryScheduled {
                                            workflow_id: workflow_id.clone(),
                                            node_id: node_id.clone(),
                                            attempt: attempts,
                                            backoff_ms,
                                            error: err.to_string(),
                                        },
                                    );
                                }

                                tokio::select! {
                                    biased;
                                    _ = cancel_token.cancelled() => {
                                        return TaskResult {
                                            index,
                                            outcome: TaskOutcome::Cancelled,
                                            attempts,
                                            duration: exec_elapsed,
                                        };
                                    }
                                    _ = tokio::time::sleep(backoff) => {
                                        continue;
                                    }
                                }
                            }

                            warn!(
                                attempts = attempts,
                                error = %err,
                                "Task attempt failed permanently"
                            );
                            return TaskResult {
                                index,
                                outcome: TaskOutcome::Failed(err),
                                attempts,
                                duration: exec_elapsed,
                            };
                        }
                    }
                }
            }
            .instrument(node_span),
        );

        self.active_tasks.insert(handle.id(), index);
    }

    async fn abort_and_drain(&mut self) {
        self.join_set.abort_all();
        while self.join_set.join_next().await.is_some() {}
        self.active_tasks.clear();
    }

    fn build_report(&self) -> ExecutionReport {
        ExecutionReport {
            total_duration_ms: duration_to_ms(self.start_time.elapsed()),
            node_results: self.node_results.clone(),
        }
    }

    fn notify_observers(&self, event: &ExecutionEvent) {
        if !self.observers.is_empty() {
            emit_to_observers(&self.observers, event);
        }
    }

    fn emit_workflow_summary(&self, report: &ExecutionReport, outcome: WorkflowOutcome) {
        let succeeded_nodes = report
            .node_results
            .values()
            .filter(|s| matches!(s, NodeStatus::Succeeded { .. }))
            .count();
        let failed_nodes = report
            .node_results
            .values()
            .filter(|s| matches!(s, NodeStatus::Failed { .. }))
            .count();
        let skipped_nodes = report
            .node_results
            .values()
            .filter(|s| matches!(s, NodeStatus::Skipped { .. }))
            .count();
        let cancelled_nodes = report
            .node_results
            .values()
            .filter(|s| matches!(s, NodeStatus::Cancelled { .. }))
            .count();

        info!(
            workflow_id = %self.graph.id,
            status = outcome.as_str(),
            duration_ms = report.total_duration_ms,
            succeeded = succeeded_nodes,
            failed = failed_nodes,
            skipped = skipped_nodes,
            cancelled = cancelled_nodes,
            "Workflow execution completed"
        );

        self.notify_observers(&ExecutionEvent::WorkflowCompleted {
            workflow_id: self.graph.id.clone(),
            outcome,
            total_nodes: self.total_target_nodes,
            duration_ms: report.total_duration_ms,
            succeeded_nodes,
            failed_nodes,
            skipped_nodes,
            cancelled_nodes,
        });
    }
}

fn emit_to_observers(observers: &[Arc<dyn ExecutionObserver>], event: &ExecutionEvent) {
    for observer in observers {
        observer.on_event(event);
    }
}

fn duration_to_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn panic_payload_to_string(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

fn parse_optional_concurrency(
    max_concurrency: Option<usize>,
) -> Result<Option<NonZeroUsize>, ValidationError> {
    match max_concurrency {
        None => Ok(None),
        Some(n) => NonZeroUsize::new(n)
            .map(Some)
            .ok_or_else(|| ValidationError::InvalidConfiguration {
                message: "max_concurrency must be greater than 0".to_string(),
            }),
    }
}

fn report_to_unit_result(report: ExecutionReport) -> Result<(), ExecutionError> {
    if let Some((failed_id, err)) = report.failed_nodes().into_iter().next() {
        return Err(ExecutionError::TaskFailed {
            node_id: failed_id.clone(),
            error: err.to_string(),
            source: None,
            report: Box::new(report),
        });
    }
    if !report.cancelled_nodes().is_empty() {
        return Err(ExecutionError::Cancelled {
            report: Box::new(report),
        });
    }
    Ok(())
}

impl Graph {
    /// Captures a serializable [`Checkpoint`] snapshot for this graph.
    pub fn snapshot_checkpoint(
        &self,
        run_id: impl Into<RunId>,
        status: RunStatus,
        ctx: &Context,
        report: &ExecutionReport,
    ) -> Checkpoint {
        Checkpoint::from_report(run_id, self.id.clone(), status, ctx, report)
    }

    /// Resumes execution from a saved [`Checkpoint`], skipping already-succeeded nodes
    /// and restoring the saved context state.
    pub async fn resume(
        &self,
        checkpoint: Checkpoint,
        options: ExecutionOptions,
    ) -> Result<ExecutionReport, ExecutionError> {
        let ctx = checkpoint.to_context();
        self.execute(ctx, options.with_checkpoint(checkpoint)).await
    }

    /// Resumes execution from a saved [`Checkpoint`] while preserving any key overrides
    /// pre-populated in `ctx`.
    pub async fn resume_with_context(
        &self,
        checkpoint: Checkpoint,
        ctx: Context,
        options: ExecutionOptions,
    ) -> Result<ExecutionReport, ExecutionError> {
        self.execute(ctx, options.with_checkpoint(checkpoint)).await
    }

    /// Executes the DAG according to the provided [`ExecutionOptions`].
    pub async fn execute(
        &self,
        ctx: Context,
        options: ExecutionOptions,
    ) -> Result<ExecutionReport, ExecutionError> {
        let start_index = match options.start_node {
            Some(ref id) => Some(self.resolve_node_index(id.as_str())?),
            None => None,
        };
        self.execute_internal(
            ctx,
            start_index,
            options.max_concurrency,
            options.timeout,
            options.observers,
            options.checkpoint,
        )
        .await
    }

    async fn execute_internal(
        &self,
        ctx: Context,
        start_index: Option<usize>,
        max_concurrency: Option<NonZeroUsize>,
        timeout: Option<Duration>,
        extra_observers: Vec<Arc<dyn ExecutionObserver>>,
        checkpoint: Option<Checkpoint>,
    ) -> Result<ExecutionReport, ExecutionError> {
        let topo_order = self.topological_order()?;

        if let Some(ref cp) = checkpoint {
            if cp.workflow_id != self.id {
                return Err(ValidationError::InvalidConfiguration {
                    message: format!(
                        "Checkpoint workflow_id '{}' does not match graph id '{}'",
                        cp.workflow_id, self.id
                    ),
                }
                .into());
            }
            for node_id in cp.node_results.keys() {
                self.resolve_node_index(node_id.as_str())?;
            }
        }

        let (runner, roots) =
            ExecutionRunner::new(self, ctx, start_index, max_concurrency, extra_observers)?;
        runner.run(roots, topo_order, checkpoint, timeout).await
    }

    /// Executes the entire DAG concurrently and returns an [`ExecutionReport`].
    pub async fn execute_all_with_report(
        &self,
        ctx: Context,
    ) -> Result<ExecutionReport, ExecutionError> {
        self.execute(ctx, ExecutionOptions::new()).await
    }

    /// Executes the entire DAG concurrently and returns `Ok(())` if all executed nodes succeeded.
    pub async fn execute_all(&self, ctx: Context) -> Result<(), ExecutionError> {
        self.execute_all_bounded(ctx, None).await
    }

    /// Executes the entire DAG concurrently with an optional concurrency bound.
    pub async fn execute_all_bounded(
        &self,
        ctx: Context,
        max_concurrency: Option<usize>,
    ) -> Result<(), ExecutionError> {
        let report = self
            .execute_all_with_report_bounded(ctx, max_concurrency)
            .await?;
        report_to_unit_result(report)
    }

    /// Executes the entire DAG with an optional concurrency bound, returning a full [`ExecutionReport`].
    pub async fn execute_all_with_report_bounded(
        &self,
        ctx: Context,
        max_concurrency: Option<usize>,
    ) -> Result<ExecutionReport, ExecutionError> {
        let concurrency = parse_optional_concurrency(max_concurrency)?;
        self.execute_internal(ctx, None, concurrency, None, Vec::new(), None)
            .await
    }

    /// Executes the entire DAG with a timeout deadline.
    pub async fn execute_all_with_timeout(
        &self,
        ctx: Context,
        timeout_duration: Duration,
    ) -> Result<ExecutionReport, ExecutionError> {
        self.execute(ctx, ExecutionOptions::new().with_timeout(timeout_duration))
            .await
    }

    /// Executes reachable nodes starting from a specific node index.
    pub async fn execute_from(
        &self,
        start_index: usize,
        ctx: Context,
    ) -> Result<(), ExecutionError> {
        self.execute_from_bounded(start_index, ctx, None).await
    }

    /// Executes reachable nodes starting from a specific node identifier.
    pub async fn execute_from_by_id(
        &self,
        start_id: impl AsRef<str>,
        ctx: Context,
    ) -> Result<(), ExecutionError> {
        let report = self
            .execute(
                ctx,
                ExecutionOptions::new().with_start_node(start_id.as_ref()),
            )
            .await?;
        report_to_unit_result(report)
    }

    /// Executes reachable nodes starting from a specific node index with an optional concurrency bound.
    pub async fn execute_from_bounded(
        &self,
        start_index: usize,
        ctx: Context,
        max_concurrency: Option<usize>,
    ) -> Result<(), ExecutionError> {
        let report = self
            .execute_from_with_report_bounded(start_index, ctx, max_concurrency)
            .await?;
        report_to_unit_result(report)
    }

    /// Executes reachable nodes starting from a specific node index and returns an [`ExecutionReport`].
    pub async fn execute_from_with_report(
        &self,
        start_index: usize,
        ctx: Context,
    ) -> Result<ExecutionReport, ExecutionError> {
        self.execute_from_with_report_bounded(start_index, ctx, None)
            .await
    }

    /// Executes reachable nodes starting from a specific node index with an optional concurrency bound.
    pub async fn execute_from_with_report_bounded(
        &self,
        start_index: usize,
        ctx: Context,
        max_concurrency: Option<usize>,
    ) -> Result<ExecutionReport, ExecutionError> {
        let concurrency = parse_optional_concurrency(max_concurrency)?;
        self.execute_internal(ctx, Some(start_index), concurrency, None, Vec::new(), None)
            .await
    }
}
