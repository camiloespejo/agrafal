# Agrafal

A lightweight, high-throughput asynchronous **DAG workflow engine** written in Rust, paired with a PostgreSQL-ready persistence layer and a minimalist monochromatic Svelte 5 control plane.

---

## Project Structure

```text
agrafal/
├── engine/              # Core async DAG engine (validation, retries, timeouts, resume, observers)
├── store/               # State persistence (InMemory & PostgreSQL), ArtifactStore, watermarks
├── workflows/           # Your DAG definitions registered in WorkflowRegistry
├── server/              # Actix-web REST + SSE API and bounded async JobManager
├── web/                 # Minimalist Svelte 5 + TypeScript web dashboard
├── docs/                # Architecture diagrams & roadmap
├── .env.example         # Documented environment variables (copy to .env if needed)
├── docker-compose.yml   # Local PostgreSQL 16 service (optional)
└── dev.sh               # One-command launcher for backend + web UI
```

| Crate / Folder | Responsibility |
| :--- | :--- |
| **`engine/`** | Pure DAG core: cycle/edge validation, concurrent Tokio `JoinSet` execution, `RetryPolicy` with jitter, `FailureStrategy`, `JoinPolicy`, conditional edges, checkpoint/resume, and `ExecutionObserver` (optional `--features influxdb`). |
| **`store/`** | Object-safe `StateStore` (`InMemoryStateStore` by default; `PostgresStateStore` via `--features postgres`), delta JSONB checkpointing, `ArtifactStore` (`InMemory`, `Local`, and `S3ArtifactStore` via `--features s3`), `workflow_watermarks`, and SQL migrations. |
| **`workflows/`** | Example DAGs (`ci_release_pipeline`, `customer_onboarding`, `feature_showcase`, `fraud_screening`, `report_generation`, `webhook_fanout`) and `WorkflowRegistry`. |
| **`server/`** | HTTP control plane (`127.0.0.1:8081`), async `202 Accepted` run queue, live SSE streaming, cancel/resume endpoints, and graceful shutdown. |
| **`web/`** | Svelte 5 dashboard (`http://localhost:5173`) showing live DAG graphs, node statuses, context snapshots, SSE events, and server health. |

---

## Quick Start

### Option A — One Command (`./dev.sh`)

```bash
# In-memory mode (no Docker required)
./dev.sh

# With PostgreSQL persistence (starts Docker Compose automatically)
./dev.sh --postgres
```

### Option B — Manual (Two Terminals)

```bash
# Terminal 1 — Rust API server (http://127.0.0.1:8081)
cargo run -p agrafal-server

# Terminal 2 — Svelte 5 UI (http://localhost:5173)
npm --prefix web install   # first time only
npm --prefix web run dev
```

Open **`http://localhost:5173`** in your browser. Vite automatically proxies `/api` and `/healthz` to `http://127.0.0.1:8081`.

---

## Creating a New Workflow

All workflows live in `workflows/src/` and are plain Rust functions returning an `agrafal_engine::Graph`.

### 1. Create `workflows/src/my_workflow.rs`

Use `.after(...)`, `.after_all(...)`, `.after_if(...)`, `.run_sync(...)`, `.run_blocking(...)`, or `.run(...)` to declare nodes and edges inline:

```rust
use agrafal_engine::{FailureStrategy, Graph, RetryPolicy};
use std::time::Duration;

pub fn build_my_workflow() -> Graph {
    let mut graph = Graph::new("MY-WORKFLOW-01");

    graph
        .node("fetch_data")
        .name("Fetch Data")
        .description("Loads input and validates fields")
        .retry_policy(RetryPolicy::new(2, Duration::from_millis(50)))
        .run_sync(|ctx| {
            let user: String = ctx.get("user").unwrap_or_else(|| "guest".into());
            ctx.set("normalized_user", user.to_uppercase());
            ctx.set("notify", true);
            Ok(())
        })
        .expect("unique node id");

    graph
        .node("send_welcome")
        .name("Send Welcome")
        .description("Sends confirmation message when notify is true")
        .after_if("fetch_data", |ctx| ctx.get::<bool>("notify").unwrap_or(false))
        .failure_strategy(FailureStrategy::ContinueOnError)
        .run(|ctx| async move {
            let user: String = ctx.get("normalized_user").unwrap_or_default();
            ctx.set("greeting", format!("Welcome, {user}!"));
            Ok(())
        })
        .expect("valid node and parent");

    graph
}
```

> **Shorthands available on `Graph` / `NodeBuilder`:**
> - `.after("parent")`, `.after_all(["a", "b"])`, `.after_if("parent", |ctx| ...)`
> - `graph.chain(["a", "b", "c"])?`, `graph.fan_out("root", ["x", "y"])?`, `graph.fan_in(["x", "y"], "join")?`
> - See [`workflows/src/feature_showcase.rs`](workflows/src/feature_showcase.rs) for a complete template using retries, jitter, timeouts, `ContinueOnError`, conditional branches, and `JoinPolicy`.

#### Choosing `run` vs `run_sync` vs `run_blocking`

| Method | When to use | Why |
| :--- | :--- | :--- |
| `.run(\|ctx\| async move { ... })` | **Async I/O** (`reqwest`, `sqlx`, `tokio::time`, async S3) | Yields cooperatively at `.await` on Tokio's async workers |
| `.run_sync(\|ctx\| { ... })` | **Fast in-memory logic** (< ~1 ms: validation, math, setting `Context` keys) | Avoids `async move` boilerplate with zero thread-pool hop |
| `.run_blocking(\|ctx\| { ... })` | **Heavy CPU or blocking I/O** (ML scoring, `std::fs` file parsing, compression, sync SDKs) | Runs on Tokio's blocking pool so async workers, timers, and SSE streams never stall |

### 2. Register it in `workflows/src/lib.rs`

Export the module and register it (with an optional `default_input` JSON preset that automatically pre-fills the Svelte UI's **Trigger Run** modal—no frontend edits needed):

```rust
pub mod my_workflow;
```

```rust
registry
    .register_with_default_input(
        "my_workflow",
        my_workflow::build_my_workflow(),
        json!({ "user": "alice" }),
    )
    .expect("valid DAG");

// Optional: attach a recurring UTC cron schedule (auto-loaded on server startup)
registry
    .set_default_schedule("my_workflow", "@daily")
    .expect("workflow registered");
```

`WorkflowRegistry::register` automatically validates the graph (rejecting cycles, self-loops, or duplicate edges) on startup.

### 3. Test & Run

```bash
cargo test --workspace
./dev.sh
```

Your new workflow immediately appears in the sidebar at `http://localhost:5173` (with your default JSON preset ready to trigger) and under `GET /api/workflows`.

### Reading & Writing S3 Data (`--features s3`)

`agrafal-store` includes an optional `S3ArtifactStore` (powered by Apache's `object_store` crate) that works with **AWS S3, MinIO, Cloudflare R2, and DigitalOcean Spaces** using standard AWS credentials or IAM roles. Enable `agrafal-store = { workspace = true, features = ["s3"] }` and keep bulk payloads in S3 while storing only lightweight `ArtifactRef` (`s3://bucket/key`) pointers in `Context`:

```rust
use agrafal_store::{ArtifactStore, S3ArtifactStore};

// Reads AGRAFAL_S3_BUCKET, AWS_REGION, AWS_ACCESS_KEY_ID / IAM role, optional AWS_ENDPOINT_URL
let s3 = S3ArtifactStore::from_env()?;

// List objects under a prefix, read one, and write processed output back
let files = s3.list("incoming/2026/").await?;
if let Some(first) = files.first() {
    let raw_bytes = s3.get(&first.key).await?.unwrap_or_default();
    let out_ref = s3.put("processed/latest.json", "application/json", raw_bytes).await?;
    ctx.set("output_artifact", &out_ref); // stores compact s3://... pointer in Context
}
```

---

## Available API Endpoints

Default server address: `http://127.0.0.1:8081`

### Health & Workflow Inspection

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/healthz` | Server health, loaded workflow count, and active run count |
| `GET` | `/api/workflows` | Sorted list of registered workflow names (`GET /api/get_workflows` kept as legacy alias) |
| `GET` | `/api/workflows/{workflow}/nodes` | Node metadata (`id`, `name`, `description`, `in_degree`, retry/failure/join policies) |
| `GET` | `/api/workflows/{workflow}/graph` | Full DAG topology (`nodes` + `edges` with `conditional` flags) |
| `GET` | `/api/workflows/{workflow}/mermaid` | Mermaid.js `graph TD` diagram text |
| `GET` | `/api/workflows/{workflow}/watermarks` | List incremental ingestion watermark cursors |
| `PUT` | `/api/workflows/{workflow}/watermarks/{cursor_key}` | Upsert a watermark cursor (`{ "cursor_value": "..." }`) |

### Async Runs, Streaming, Cancel & Resume (Recommended)

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/workflows/{workflow}/runs` | Submit an async run (`202 Accepted` + `run_id`). Accepts JSON object body and optional `Idempotency-Key` header |
| `GET` | `/api/runs` | List runs (supports `?workflow=...&status=...&limit=...&offset=...`) |
| `GET` | `/api/runs/{run_id}` | Poll run status, per-node `ExecutionReport`, and latest `context_snapshot` |
| `GET` | `/api/runs/{run_id}/stream` | Live Server-Sent Events (`text/event-stream`) of `ExecutionEvent` transitions |
| `POST` | `/api/runs/{run_id}/cancel` | Cooperatively and preemptively cancel an active or pending run |
| `POST` | `/api/runs/{run_id}/resume` | Resume a failed/cancelled/timed-out run from its saved checkpoint (accepts optional JSON context overrides) |

### Recurring Cron Schedules

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/api/schedules` | List active and paused recurring cron schedules |
| `POST` | `/api/schedules` | Create a UTC cron schedule (`{ "workflow_name": "...", "cron": "*/15 * * * *", "input": {}, "paused": false }`, supports `@every_minute`, `@hourly`, `@daily`) |
| `POST` | `/api/schedules/{id}/pause` | Pause a schedule |
| `POST` | `/api/schedules/{id}/resume` | Resume a paused schedule |
| `DELETE` | `/api/schedules/{id}` | Delete a schedule |

### Synchronous Execution (Direct Request/Response)

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/workflows/{workflow}/run` | Execute full workflow inline and return `ExecutionReport` + output |
| `POST` | `/api/workflows/{workflow}/nodes/{node_ref}/run` | Execute reachable subgraph starting from a semantic `NodeId` or numeric index |

---

## When Is `docker compose up -d` Required?

### You do **NOT** need Docker Compose when:
- Developing workflows locally or exploring the web UI (`./dev.sh` or `cargo run -p agrafal-server`).
- Running the standard test suite (`cargo test --workspace`).

Without `DATABASE_URL`, `agrafal-server` automatically uses `InMemoryStateStore`. Every feature (DAG execution, SSE live updates, cancel, checkpoint resume, run history, watermarks) works out of the box—state simply clears when the server restarts.

### You **DO** need `docker compose up -d` when:
- You want runs, checkpoints, job queue state, and watermarks **persisted in PostgreSQL across restarts**:
  ```bash
  docker compose up -d
  DATABASE_URL=postgres://agrafal:agrafal_dev_password@localhost:5432/agrafal \
    cargo run -p agrafal-server --features postgres
  ```
  (Or simply run `./dev.sh --postgres`.)
- You want to run the live PostgreSQL `StateStore` integration tests:
  ```bash
  docker compose up -d
  DATABASE_URL=postgres://agrafal:agrafal_dev_password@localhost:5432/agrafal \
    cargo test -p agrafal-store --features postgres
  ```

---

## Environment Variables (`agrafal-server`)

Copy [`.env.example`](.env.example) to `.env` if you want to customize settings locally (`agrafal-server` and `./dev.sh` auto-load `.env` when present):

```bash
cp .env.example .env
```

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `AGRAFAL_HOST` | `127.0.0.1` | Bind host |
| `AGRAFAL_PORT` | `8081` | Bind port |
| `AGRAFAL_CORS_ORIGINS` | `localhost:3000,5173` | Comma-separated allowed CORS origins (or `*`) |
| `AGRAFAL_DEFAULT_TIMEOUT_SECS` | `30` | Default per-run execution timeout |
| `AGRAFAL_MAX_CONCURRENCY` | `16` | Max concurrent nodes per run |
| `AGRAFAL_MAX_CONCURRENT_RUNS` | `8` | Global concurrent async run pool size |
| `AGRAFAL_MAX_PAYLOAD_BYTES` | `1048576` | Max JSON request body size (1 MiB) |
| `AGRAFAL_API_KEY` | *(unset)* | Optional Bearer / `X-API-Key` / `?api_key=` auth (leaves `/healthz` public) |
| `DATABASE_URL` | *(unset)* | PostgreSQL connection string (requires `--features postgres`) |
| `RUST_LOG` | `info` | Log verbosity (`error`, `warn`, `info`, `debug`, `trace`) |

---

## Further Documentation

- **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** — System architecture, async SSE & checkpoint-resume sequence diagrams, node state machine, and Claim-Check data pattern.
- **[docs/ROADMAP.md](docs/ROADMAP.md)** — Completed milestones and intentionally deferred capabilities.
