# Agrafal Architecture

Agrafal separates **pure DAG orchestration** (`agrafal-engine`), **state & artifact persistence** (`agrafal-store`), **domain workflows** (`agrafal-workflows`), **HTTP/SSE control plane** (`agrafal-server`), and the **web dashboard** (`web/`) into strict workspace boundaries.

---

## 1. System & Crate Architecture

`agrafal-engine` has **zero** database or HTTP dependencies by default. All side effects—PostgreSQL checkpointing, SSE live streaming, and optional InfluxDB metrics—plug in through the non-blocking `ExecutionObserver` trait.

```mermaid
flowchart LR
    subgraph UI["web/ (Svelte 5)"]
        Canvas["DAG Canvas & Inspector"]
    end

    subgraph Server["agrafal-server (Actix-web)"]
        Auth["Optional API Key Auth"]
        Routes["REST + SSE Routes"]
        Jobs["JobManager (Bounded Pool)"]
        Cron["ScheduleManager (UTC Cron)"]
        Auth --> Routes
        Routes --> Jobs
        Cron --> Jobs
    end

    subgraph Core["agrafal-engine (Pure Core)"]
        Graph["Graph & NodeBuilder"]
        Runner["ExecutionRunner (Tokio JoinSet)"]
        Obs["ExecutionObserver Hook"]
        Influx["InfluxClient (optional feature)"]
        Graph --> Runner
        Runner --> Obs
        Obs -.-> Influx
    end

    subgraph Workflows["agrafal-workflows"]
        Reg["WorkflowRegistry + Default Inputs/Schedules"]
    end

    subgraph Store["agrafal-store"]
        Trait["StateStore & ArtifactStore Traits"]
        Mem["InMemoryStateStore"]
        PG["PostgresStateStore (sqlx JSONB + SKIP LOCKED)"]
        CP["CheckpointingObserver"]
        Trait --> Mem
        Trait --> PG
        CP --> Trait
    end

    Canvas <-->|"HTTP / EventSource SSE"| Auth
    Jobs --> Reg
    Jobs --> Runner
    Jobs --> Trait
    Obs --> CP
    Obs -->|"BroadcastObserver"| Routes
```

---

## 2. Async Run, Delta Checkpointing & Live SSE Lifecycle

When a client submits a run via `POST /api/workflows/{workflow}/runs`, the HTTP handler persists a `Pending` record, enqueues the job, and returns **`202 Accepted`** immediately. Two observers attach per run:

- **`CheckpointingObserver`** drains only dirty keys modified by each node (`Context::take_dirty_delta()`) and merges them into PostgreSQL via `context_snapshot || $delta::jsonb`.
- **`BroadcastObserver`** fans `ExecutionEvent`s (including `ctx.log(...)` lines) out to connected `GET /api/runs/{run_id}/stream` SSE clients.

```mermaid
sequenceDiagram
    autonumber
    actor Client as Client / Svelte UI
    participant API as agrafal-server
    participant JM as JobManager
    participant Store as StateStore (Memory / Postgres)
    participant Eng as ExecutionRunner (agrafal-engine)

    Client->>API: POST /api/workflows/{wf}/runs (optional Idempotency-Key)
    API->>JM: submit_run(wf, input, key)
    JM->>Store: create_run(Pending) + enqueue_job
    JM-->>Client: 202 Accepted { run_id, poll_url, stream_url }

    Client->>API: GET /api/runs/{run_id}/stream (SSE)
    API->>JM: subscribe(run_id)

    JM->>Eng: graph.execute(ctx, options + observers)
    Eng-->>JM: WorkflowStarted
    JM-->>Client: SSE event: workflow_started
    JM->>Store: update_run_status(Running)

    loop For each ready DAG layer (in parallel)
        Eng-->>JM: NodeStarted / NodeLog
        JM-->>Client: SSE event: node_started / node_log
        Eng-->>JM: NodeCompleted(Succeeded | Failed | Skipped)
        JM-->>Client: SSE event: node_completed
        JM->>Store: save_node_status(node_id, status, dirty_delta)
    end

    Eng-->>JM: WorkflowCompleted(outcome)
    JM->>Store: finish_run(status, report, final_snapshot) + complete_job
    JM-->>Client: SSE event: workflow_completed (stream closes)
```

---

## 3. Failure, Crash Recovery & Partial Checkpoint Resume

Checkpoints store the run's `context_snapshot` and per-node `NodeStatus` map. On manual `POST /api/runs/{id}/resume` (with optional context overrides) **or** automatic startup recovery (`JobManager::recover_incomplete_runs()`), `ExecutionRunner` replays previously `Succeeded` nodes in topological order without re-executing them—re-running only failed, cancelled, or downstream nodes.

```mermaid
sequenceDiagram
    autonumber
    actor Caller as Operator / Startup Recovery
    participant JM as JobManager
    participant Store as StateStore (Postgres)
    participant Eng as ExecutionRunner

    Note over Eng,Store: Run 1: Node A succeeds (checkpointed), Node B fails or process crashes
    Caller->>JM: resume_run(run_id, context_overrides)
    JM->>Store: get_run(run_id) -> Checkpoint
    JM->>Store: update_run_status(Pending) + enqueue_job
    JM->>Eng: graph.resume_with_context(checkpoint, overrides)

    Eng->>Eng: Validate workflow_id & NodeIds against Graph
    Eng->>Eng: Seed Context with checkpoint (preserving caller overrides)
    Eng->>Eng: Topological replay: mark Node A completed (do NOT re-run)
    Eng->>Eng: Spawn Node B -> succeeds -> spawn Node C -> succeeds

    Eng-->>JM: ExecutionReport (A reused, B & C newly succeeded)
    JM->>Store: finish_run(Succeeded) + complete_job
```

---

## 4. Node State Machine & Convergence Policies

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Running: Dependencies satisfied & permit acquired
    Pending --> Skipped: Edge condition false or upstream failed/skipped
    Running --> Retrying: Transient error & retry_if == true
    Retrying --> Running: Backoff (+ jitter) elapsed & permit re-acquired
    Retrying --> Cancelled: CancellationToken triggered
    Running --> Succeeded: Closure returns Ok(())
    Running --> Failed: Permanent error, retries exhausted, timeout, or panic
    Running --> Cancelled: CancellationToken triggered
    Succeeded --> [*]
    Failed --> [*]
    Skipped --> [*]
    Cancelled --> [*]
```

> **Permit Fairness:** When a node enters `Retrying`, its concurrency `Semaphore` permit is **released** before sleeping so retrying nodes never starve healthy siblings.

### Multi-Parent `JoinPolicy` Semantics

| Policy | Runs when… | Best for |
| :--- | :--- | :--- |
| **`NoneFailed`** *(default)* | At least one parent activated its edge **and** no incoming branch failed | Standard diamonds (safe under `ContinueOnError`) and mutually exclusive conditional branches |
| **`AllParents`** | **Every** incoming parent succeeded and activated its edge | Strict AND-barriers where skipped branches must also skip the join node |
| **`AnyParent`** | At least one incoming parent succeeded and activated its edge (even if another failed) | Fallback, alerting, or audit-log nodes that should run regardless of optional failures |

---

## 5. Data Plane Pattern (Control Plane vs. Bulk Data)

`Context` is optimized for **control-plane metadata** (flags, IDs, counts, small structs, URIs)—not multi-megabyte raw tables:

- **Claim-Check Pattern:** Heavy nodes stream bulk files via `run_blocking` / `ArtifactStore` (`LocalArtifactStore`, swappable to S3/MinIO) and store only compact `ArtifactRef` pointers in `Context` (keeping checkpoints in the low-KB range).
- **Delta Checkpointing:** `Context::take_dirty_delta()` ensures each completed node writes only the keys it modified rather than rewriting the full JSONB document.
- **Watermarks & Quarantine DLQ:** `workflow_watermarks` tracks incremental cursors (`(workflow_name, cursor_key) -> cursor_value`), while malformed ingestion rows are routed to structured quarantine NDJSON artifacts with a configurable circuit breaker (`max_malformed_rate_pct`).
