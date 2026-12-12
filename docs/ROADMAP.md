# Production-Readiness Roadmap: Agrafal DAG Engine

This document tracks the evolution of **Agrafal** (`agrafal-engine`, `agrafal-store`, `agrafal-workflows`, `agrafal-server`, and `web/`) and distinguishes completed production capabilities from features intentionally deferred until workload scale requires them.

---

## 1. Completed Milestones

```mermaid
flowchart LR
    P1["Phase 1: Engine Core & Safety"] --> P2["Phase 2: Policies & Routing"]
    P2 --> P3["Phase 3: Observability"]
    P3 --> P4["Phase 4: Persistence & Resume"]
    P4 --> P5["Phase 5: Async API, Cron & UI"]
```

| Phase | Milestone / Capability | Status |
| :--- | :--- | :---: |
| **Phase 1** | Cycle detection (Kahn's), edge & duplicate `NodeId` validation, encapsulated invariants | **Completed** |
| **Phase 1** | `Send`-safe Tokio `JoinSet` supervision, task & predicate panic catching, cooperative cancellation | **Completed** |
| **Phase 1** | Bounded concurrency (`NonZeroUsize` semaphore releasing permits during backoff) & per-node/graph timeouts | **Completed** |
| **Phase 2** | Strongly-typed `NodeId` (`Borrow<str>`), fluent `NodeBuilder` (`.after`, `.after_all`, `.after_if`, `.run_sync`, `.run_blocking`) | **Completed** |
| **Phase 2** | `RetryPolicy` (exponential backoff, `Full`/`Equal` jitter, `retry_if`), `FailureStrategy`, `JoinPolicy` (`NoneFailed`/`AllParents`/`AnyParent`) | **Completed** |
| **Phase 2** | Conditional branching with cascading skips, structured `ExecutionError` & `ExecutionReport` | **Completed** |
| **Phase 3** | Structured `tracing` spans, `ctx.log(...)` → `ExecutionEvent::NodeLog`, pluggable `ExecutionObserver` | **Completed** |
| **Phase 3** | Optional `--features influxdb` bounded-batching client with `flush()`/`shutdown()` & safe Line Protocol escaping | **Completed** |
| **Phase 4** | `RunId`, `RunStatus`, `Checkpoint`, topological partial resume (`Graph::resume` / `resume_with_context`) | **Completed** |
| **Phase 4** | Dedicated `agrafal-store` crate: `InMemoryStateStore` & `PostgresStateStore` (`sqlx`, `JSONB` delta merge, migrations, `FOR UPDATE SKIP LOCKED`) | **Completed** |
| **Phase 4** | Thin `ArtifactStore` (local FS with atomic writes + path-traversal guard), `workflow_watermarks`, and quarantine DLQ pattern | **Completed** |
| **Phase 5** | Async `202 Accepted` API (`Idempotency-Key`), polling, live SSE streaming, cancel, checkpoint resume, graceful shutdown | **Completed** |
| **Phase 5** | Startup crash recovery (`recover_incomplete_runs`), UTC cron scheduler (`/api/schedules` + default workflow schedules), optional `AGRAFAL_API_KEY` auth | **Completed** |
| **UI** | Minimalist monochromatic Svelte 5 + TypeScript DAG dashboard (`web/`) with Light/Dark forest-sage theme | **Completed** |

---

## 2. Intentionally Deferred (Build Only When Needed)

These capabilities are deliberately left out for now to keep the codebase lean and avoid premature complexity:

| Capability | Trigger to Build It |
| :--- | :--- |
| **S3 / MinIO `ArtifactStore` adapter** (`object_store`) | When deploying to multi-pod containers where local disk is ephemeral |
| **Standalone `agrafal-worker` binary** | When a single `agrafal-server` node saturates CPU/I/O and needs horizontal worker scaling over the existing Postgres `job_queue` |
| **Embedded static UI serving** | When deploying as a single self-contained binary without a separate frontend host |
| **GitHub Actions CI workflow** | When opening the repo to team collaboration / automated PR checks |
| **Declarative YAML/JSON DAG loader** | Only if non-Rust users need to author workflows from a fixed task-plugin catalog without recompiling |
| **Columnar compute (`polars` / `datafusion`)** | Only when datasets reach multi-GB joins/aggregations that outgrow streaming Rust or Postgres SQL |
