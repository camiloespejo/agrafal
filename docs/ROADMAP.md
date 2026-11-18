# Production-Readiness Roadmap: Agrafal DAG Engine

This document provides a comprehensive technical roadmap to evolve the **Agrafal DAG Engine** (`agrafal-engine`, `agrafal-workflows`, and `agrafal-server`) from an in-memory prototype into an enterprise-grade, fault-tolerant workflow orchestration system.

---

## 1. Current State & Gap Analysis

### Current Strengths
- **Clean Concurrency Model**: Uses Tokio's multi-producer single-consumer (`mpsc`) channel and in-degree tracking for reactive topological node execution.
- **Subgraph Reachability**: BFS-based reachable traversal (`execute_from` and `reachable_from`).
- **Visualization**: Built-in Mermaid diagram export (`to_mermaid`).
- **Modular Monorepo**: Cargo workspace structured cleanly into `engine`, `workflows`, and `server`.

### Production Vulnerabilities & Gaps

| Area | Current Implementation | Vulnerability / Production Limitation |
| :--- | :--- | :--- |
| **Graph Integrity** | `add_edge(from, to)` increments in-degrees without checks | **No cycle detection**. Cycles cause deadlocks. Duplicate edges corrupt degree counts and permanently block execution. |
| **Task Cancellation** | Detached `tokio::spawn`; channel dropped on early exit | **Zombie tasks**: If node $A$ fails, `execute_all` exits immediately, but running sibling tasks keep running in the background and mutating state. |
| **Channel Lifecycle** | Sender `tx` kept in local scope during orchestration loop | **Deadlock risk**: If a cycle or unroutable node exists, `rx.recv()` waits forever because `tx` in the orchestrator is never dropped. |
| **Resource Control** | Immediate task spawning for all ready nodes | **Unbounded concurrency**: A fan-out of 10,000 tasks can trigger thread starvation, socket exhaustion, or downstream API rate limits. |
| **Timeouts** | No timeout bounds | A hung async task blocks dependent nodes or the entire graph indefinitely. |
| **State Management** | Shared `DashMap<String, serde_json::Value>` | Untyped state, race conditions between concurrent sibling nodes, and high clone/serialization overhead. |
| **HTTP API Architecture** | Synchronous execution inside Actix request handlers | Request timeouts on long pipelines; no run IDs, background job tracking, idempotency, or cancellation endpoints. |
| **Durability** | Purely in-memory ephemeral state | Crash or server restart obliterates all in-flight pipeline state with zero recovery capability. |

---

## 2. Phased Production Roadmap

```mermaid
flowchart TD
    P1["Phase 1: Engine Core & Safety (Foundations)"] --> P2["Phase 2: Execution Policies & State Model"]
    P2 --> P3["Phase 3: Observability & Diagnostics"]
    P3 --> P4["Phase 4: Persistence, Checkpointing & Resumability"]
    P4 --> P5["Phase 5: Distributed API & Production Operations"]
```

---

### Phase 1: Core Engine Correctness & Concurrency Safety
*Priority: P0 (Immediate)*

The immediate priority is to ensure the DAG engine cannot deadlock, leak unmanaged background tasks, or run corrupted graph topologies.

1. **Cycle Detection & Static Validation**:
   - Implement Kahn’s algorithm or Tarjan’s SCC algorithm to detect cycles at graph creation or pre-run validation.
   - Introduce `graph.validate() -> Result<(), ValidationError>`:
     - Check for cycles.
     - Reject duplicate edges (`add_edge(u, v)` called twice).
     - Reject self-loops (`u == v`).
     - Reject dangling or out-of-bounds node indices.
2. **Cooperative Cancellation (`tokio_util::sync::CancellationToken`)**:
   - Provide a `CancellationToken` for the entire graph run and pass child tokens into each `TaskFn`.
   - On error or external abort, trigger the cancellation token so in-flight tasks can cleanly terminate without performing orphaned mutations.
3. **Supervised Task Management (`tokio::task::JoinSet`)**:
   - Replace unmonitored `tokio::spawn` with `tokio::task::JoinSet`.
   - Intercept task panics (`JoinError::Panic`) to prevent silent panics from masquerading as dropped tasks.
4. **Channel Deadlock Prevention**:
   - Ensure the orchestrator's sender `tx` is dropped before listening on `rx.recv().await`, or explicitly verify that all scheduled tasks have completed.
5. **Concurrency Throttling & Backpressure**:
   - Add a configurable `tokio::sync::Semaphore` (e.g. `max_concurrency: usize`) to bound maximum simultaneous running nodes.
6. **Timeouts**:
   - Add graph-level timeout (`execute_all_with_timeout`).
   - Add per-node timeout configuration (`node.timeout: Option<Duration>`).

---

### Phase 2: Execution Policies, Typing & Routing
*Priority: P1 (High)*

1. **Strongly-Typed Node Identifiers**:
   - Replace raw `usize` indexing with a newtype `NodeId(String)` or `NodeKey` with stable references.
2. **Configurable Retry Policies**:
   - Support retry policies per node:
     ```rust
     pub struct RetryPolicy {
         pub max_retries: u32,
         pub initial_backoff: Duration,
         pub backoff_multiplier: f64,
         pub retryable: fn(&TaskError) -> bool,
     }
     ```
3. **Execution Failure Strategies**:
   - `FailFast` (current default: cancel everything on first error).
   - `ContinueOnError`: Mark failed node as `Failed`, skip direct downstream dependents, but continue running independent graph branches.
   - `FallbackNode`: Route to a designated recovery node if the primary task fails.
4. **Conditional Branching & Dynamic Skipping**:
   - Allow conditional edge transitions: `add_conditional_edge(from, to, predicate)`.
   - Propagate a `Skipped` status to child nodes when the branch condition is false.
5. **Structured Context & Data Contracts**:
   - Enable declared input and output dependencies for nodes to detect missing required context keys at validation time.
   - Provide zero-copy in-memory typing (`Any + Send + Sync`) alongside JSON serialization for inter-node communication.

---

### Phase 3: Observability, Metrics & Diagnostics
*Priority: P1 (High)*

1. **Structured Tracing with OpenTelemetry / `tracing`**:
   - Instrument `Graph::execute_all` and `Graph::execute_from` with top-level tracing spans.
   - Create child spans for each node execution containing metadata: `node.name`, `node.id`, `attempt`, `status`.
2. **Standardized Metrics (Prometheus / OTel)**:
   - `dag_workflow_execution_duration_seconds` (histogram)
   - `dag_node_execution_duration_seconds` (histogram partitioned by node name)
   - `dag_active_runs` (gauge)
   - `dag_node_retries_total` (counter)
   - `dag_node_failures_total` (counter)
3. **Lifecycle Hooks & Event Listeners**:
   - Define a listener trait (`WorkflowEventListener`) to trigger external notifications or audit logging on:
     - `on_node_started(run_id, node_id)`
     - `on_node_completed(run_id, node_id, duration)`
     - `on_node_failed(run_id, node_id, error)`
     - `on_node_skipped(run_id, node_id)`
     - `on_graph_completed(run_id, status)`

---

### Phase 4: Durability, Checkpointing & Resumability
*Priority: P1 / P2*

1. **Run State Machine**:
   - Explicit node states: `Pending`, `Running`, `Succeeded`, `Failed`, `Skipped`, `Cancelled`.
   - Explicit workflow run states: `Queued`, `Running`, `Succeeded`, `Failed`, `Cancelled`, `TimedOut`.
2. **State Persistence Backend**:
   - Abstract persistence through a trait `StateStore` (implementations: `InMemoryStore`, `SqliteStore`, `PostgresStore`).
   - Persist run state, node outputs, and execution timelines after each completed node.
3. **Resume & Idempotent Replay**:
   - Allow restarting failed workflows from the point of failure (`engine.resume_run(run_id)`).
   - Skip previously succeeded nodes and hydrate context from stored outputs.

---

### Phase 5: Server Architecture & Production Operations
*Priority: P1 / P2*

1. **Asynchronous Run API (Job Queue Pattern)**:
   - Move away from synchronous HTTP requests for workflow execution:
     - `POST /api/workflows/{workflow}/runs` $\to$ Returns `202 Accepted` with a unique `run_id`.
     - `GET /api/runs/{run_id}` $\to$ Polls execution progress and node states.
     - `GET /api/runs/{run_id}/stream` $\to$ Server-Sent Events (SSE) or WebSocket streaming live node status.
     - `POST /api/runs/{run_id}/cancel` $\to$ Cancels an in-flight run.
2. **Operational Hardening**:
   - **Graceful Shutdown**: Intercept `SIGTERM` / `SIGINT` to allow active workflows a configurable grace period before cancelling.
   - **Health Checks**: Add `/healthz` (liveness) and `/readyz` (readiness) endpoints.
   - **Declarative Workflows**: Support defining workflows in YAML or JSON specs for non-compiled pipeline definitions.
   - **Authentication & Rate Limiting**: Secure API endpoints with bearer tokens or API keys and per-tenant rate limits.

---

## 3. Prioritized Implementation Matrix

| Phase | Milestone / Feature | Complexity | Production Impact | Recommended Order |
| :--- | :--- | :---: | :---: | :---: |
| **Phase 1** | Cycle detection & edge validation | Low | Critical | **1** |
| **Phase 1** | Task cancellation (`CancellationToken`) & cleanup | Medium | Critical | **2** |
| **Phase 1** | Task supervision with `JoinSet` (panic handling) | Medium | High | **3** |
| **Phase 1** | Concurrency bounding (`Semaphore`) & timeouts | Low | High | **4** |
| **Phase 2** | Retries & failure policies (`ContinueOnError`, `Fallback`) | Medium | High | **5** |
| **Phase 3** | Tracing spans (`tracing`) & Prometheus metrics | Medium | High | **6** |
| **Phase 5** | Async Server API (`202 Accepted` + status polling) | Medium | High | **7** |
| **Phase 4** | Run state machine & database persistence (SQLite/Postgres) | High | Critical | **8** |
| **Phase 4** | Partial resume/replay of failed runs | High | High | **9** |
| **Phase 5** | Declarative DAG loader (YAML/JSON schemas) | Medium | Medium | **10** |
