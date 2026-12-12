use crate::config::ServerConfig;
use crate::jobs::{EventSubscription, JobError, JobManager};
use crate::scheduler::ScheduleManager;
use actix_web::{HttpRequest, HttpResponse, Responder, delete, get, post, put, web};
use agrafal_engine::{
    Context, ExecutionError, ExecutionEvent, ExecutionOptions, ExecutionReport, FailureStrategy,
    Graph, JoinPolicy, NodeStatus, RunId, RunStatus,
};
use agrafal_store::RunFilter;
use agrafal_workflows::WorkflowRegistry;
use bytes::Bytes;
use futures_util::stream;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::broadcast::error::RecvError;

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    workflows_loaded: usize,
    active_runs: usize,
}

#[derive(Serialize)]
struct NodeInfo {
    index: usize,
    id: String,
    name: String,
    description: String,
    in_degree: usize,
    failure_strategy: FailureStrategy,
    join_policy: JoinPolicy,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_retries: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timeout_ms: Option<u64>,
}

#[derive(Serialize)]
struct EdgeInfo {
    from: String,
    to: String,
    conditional: bool,
}

#[derive(Serialize)]
struct WorkflowGraphInfo {
    name: String,
    workflow_id: String,
    default_input: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    default_schedule: Option<String>,
    nodes: Vec<NodeInfo>,
    edges: Vec<EdgeInfo>,
}

#[derive(Serialize)]
struct RunResult {
    workflow_id: String,
    success: bool,
    total_duration_ms: u64,
    executed: Vec<usize>,
    report: ExecutionReport,
    output: HashMap<String, serde_json::Value>,
}

#[derive(Serialize)]
struct AsyncRunAccepted {
    run_id: RunId,
    workflow_name: String,
    workflow_id: String,
    status: RunStatus,
    idempotent_replay: bool,
    poll_url: String,
    stream_url: String,
    cancel_url: String,
    resume_url: String,
}

#[derive(Deserialize)]
struct SetWatermarkBody {
    cursor_value: String,
}

#[derive(Deserialize)]
struct CreateScheduleBody {
    workflow_name: String,
    cron: String,
    #[serde(default)]
    input: HashMap<String, serde_json::Value>,
    #[serde(default)]
    paused: bool,
}

#[derive(Deserialize)]
struct ListRunsQuery {
    workflow: Option<String>,
    status: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

#[derive(Serialize)]
pub struct ApiError {
    pub code: &'static str,
    pub error: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub report: Option<ExecutionReport>,
}

impl ApiError {
    pub fn bad_request(message: impl Into<String>) -> HttpResponse {
        HttpResponse::BadRequest().json(Self {
            code: "BAD_REQUEST",
            error: message.into(),
            report: None,
        })
    }

    pub fn not_found(message: impl Into<String>) -> HttpResponse {
        HttpResponse::NotFound().json(Self {
            code: "NOT_FOUND",
            error: message.into(),
            report: None,
        })
    }

    fn from_job_error(err: JobError) -> HttpResponse {
        match err {
            JobError::WorkflowNotFound(name) => {
                Self::not_found(format!("Workflow '{name}' was not found"))
            }
            JobError::RunNotFound(id) => Self::not_found(format!("Run '{id}' was not found")),
            JobError::Conflict(msg) => HttpResponse::Conflict().json(Self {
                code: "CONFLICT",
                error: msg,
                report: None,
            }),
            JobError::ShuttingDown => HttpResponse::ServiceUnavailable().json(Self {
                code: "SHUTTING_DOWN",
                error: "Server is shutting down and not accepting new runs".to_string(),
                report: None,
            }),
            JobError::Store(err) => HttpResponse::InternalServerError().json(Self {
                code: "STORE_ERROR",
                error: err.to_string(),
                report: None,
            }),
        }
    }

    fn from_execution_error(err: ExecutionError) -> HttpResponse {
        let message = err.to_string();
        let report = err.report().cloned();

        match err {
            ExecutionError::Validation(_) => HttpResponse::BadRequest().json(Self {
                code: "VALIDATION_ERROR",
                error: message,
                report,
            }),
            ExecutionError::TimedOut { .. } => HttpResponse::GatewayTimeout().json(Self {
                code: "EXECUTION_TIMEOUT",
                error: message,
                report,
            }),
            ExecutionError::Cancelled { .. } => HttpResponse::RequestTimeout().json(Self {
                code: "EXECUTION_CANCELLED",
                error: message,
                report,
            }),
            ExecutionError::TaskFailed { .. } => HttpResponse::InternalServerError().json(Self {
                code: "TASK_FAILED",
                error: message,
                report,
            }),
            ExecutionError::TaskPanicked { .. } | ExecutionError::PredicatePanicked { .. } => {
                HttpResponse::InternalServerError().json(Self {
                    code: "TASK_PANICKED",
                    error: message,
                    report,
                })
            }
            ExecutionError::Aborted { .. } => HttpResponse::InternalServerError().json(Self {
                code: "EXECUTION_ABORTED",
                error: message,
                report,
            }),
        }
    }
}

fn parse_input_map(
    body: Option<web::Json<serde_json::Value>>,
) -> Result<HashMap<String, serde_json::Value>, HttpResponse> {
    match body {
        None | Some(web::Json(serde_json::Value::Null)) => Ok(HashMap::new()),
        Some(web::Json(serde_json::Value::Object(map))) => {
            let mut entries = HashMap::with_capacity(map.len());
            for (k, v) in map {
                entries.insert(k, v);
            }
            Ok(entries)
        }
        Some(_) => Err(ApiError::bad_request(
            "Request body must be a JSON object mapping context keys to values",
        )),
    }
}

fn parse_run_status_filter(raw: &str) -> Result<RunStatus, HttpResponse> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "pending" => Ok(RunStatus::Pending),
        "running" => Ok(RunStatus::Running),
        "succeeded" => Ok(RunStatus::Succeeded),
        "failed" => Ok(RunStatus::Failed),
        "cancelled" => Ok(RunStatus::Cancelled),
        "timed_out" => Ok(RunStatus::TimedOut),
        other => Err(ApiError::bad_request(format!(
            "Unknown run status filter '{other}'"
        ))),
    }
}

fn executed_indices_from_report(graph: &Graph, report: &ExecutionReport) -> Vec<usize> {
    graph
        .nodes()
        .iter()
        .enumerate()
        .filter_map(|(idx, node)| match report.get_status(node.id().as_str()) {
            Some(NodeStatus::Succeeded { .. } | NodeStatus::Failed { .. }) => Some(idx),
            _ => None,
        })
        .collect()
}

fn build_execution_options(config: &ServerConfig) -> ExecutionOptions {
    let mut opts = ExecutionOptions::new().with_timeout(config.default_timeout);
    if let Some(conc) = config.max_concurrency {
        opts = opts.with_max_concurrency(conc);
    }
    opts
}

fn format_sse_frame(run_id: &RunId, event: &ExecutionEvent) -> Bytes {
    let payload = serde_json::json!({
        "run_id": run_id,
        "event": event,
    });
    Bytes::from(format!("event: execution\ndata: {payload}\n\n"))
}

fn build_accepted_payload(
    record: &agrafal_store::RunRecord,
    idempotent_replay: bool,
) -> AsyncRunAccepted {
    let id = record.run_id.as_str();
    AsyncRunAccepted {
        run_id: record.run_id.clone(),
        workflow_name: record.workflow_name.clone(),
        workflow_id: record.workflow_id.clone(),
        status: record.status,
        idempotent_replay,
        poll_url: format!("/api/runs/{id}"),
        stream_url: format!("/api/runs/{id}/stream"),
        cancel_url: format!("/api/runs/{id}/cancel"),
        resume_url: format!("/api/runs/{id}/resume"),
    }
}

#[get("/healthz")]
async fn healthz(jobs: web::Data<JobManager>) -> impl Responder {
    HttpResponse::Ok().json(HealthResponse {
        status: "ok",
        workflows_loaded: jobs.registry().len(),
        active_runs: jobs.active_run_count(),
    })
}

#[get("/api/workflows")]
async fn list_workflows(registry: web::Data<WorkflowRegistry>) -> impl Responder {
    HttpResponse::Ok().json(registry.list_workflows())
}

/// Legacy alias kept for backwards compatibility with existing clients.
#[get("/api/get_workflows")]
async fn get_workflows_legacy(registry: web::Data<WorkflowRegistry>) -> impl Responder {
    HttpResponse::Ok().json(registry.list_workflows())
}

fn build_node_infos(graph: &Graph) -> Vec<NodeInfo> {
    graph
        .nodes()
        .iter()
        .enumerate()
        .map(|(index, node)| NodeInfo {
            index,
            id: node.id().as_str().to_string(),
            name: node.name().to_string(),
            description: node.description().to_string(),
            in_degree: node.in_degree(),
            failure_strategy: node.failure_strategy(),
            join_policy: node.join_policy(),
            max_retries: node.retry_policy().map(|p| p.max_retries),
            timeout_ms: node
                .timeout()
                .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
        })
        .collect()
}

#[get("/api/workflows/{workflow}/nodes")]
async fn get_nodes(
    path: web::Path<String>,
    registry: web::Data<WorkflowRegistry>,
) -> impl Responder {
    let workflow = path.into_inner();
    let Some(graph) = registry.get_workflow(&workflow) else {
        return ApiError::not_found(format!("Workflow '{workflow}' was not found"));
    };

    HttpResponse::Ok().json(build_node_infos(graph))
}

#[get("/api/workflows/{workflow}/graph")]
async fn get_workflow_graph(
    path: web::Path<String>,
    registry: web::Data<WorkflowRegistry>,
) -> impl Responder {
    let workflow = path.into_inner();
    let Some(graph) = registry.get_workflow(&workflow) else {
        return ApiError::not_found(format!("Workflow '{workflow}' was not found"));
    };

    let nodes = build_node_infos(graph);
    let mut edges = Vec::new();
    for node in graph.nodes() {
        for edge in node.adjacent() {
            if let Some(target) = graph.get_node_by_index(edge.target()) {
                edges.push(EdgeInfo {
                    from: node.id().as_str().to_string(),
                    to: target.id().as_str().to_string(),
                    conditional: edge.is_conditional(),
                });
            }
        }
    }

    let default_input = registry
        .get_default_input(&workflow)
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let default_schedule = registry.get_default_schedule(&workflow).map(ToOwned::to_owned);

    HttpResponse::Ok().json(WorkflowGraphInfo {
        name: workflow,
        workflow_id: graph.id().to_string(),
        default_input,
        default_schedule,
        nodes,
        edges,
    })
}

#[get("/api/workflows/{workflow}/mermaid")]
async fn get_mermaid(
    path: web::Path<String>,
    registry: web::Data<WorkflowRegistry>,
) -> impl Responder {
    let workflow = path.into_inner();
    let Some(graph) = registry.get_workflow(&workflow) else {
        return ApiError::not_found(format!("Workflow '{workflow}' was not found"));
    };

    HttpResponse::Ok()
        .content_type("text/plain; charset=utf-8")
        .body(graph.to_mermaid())
}

#[get("/api/workflows/{workflow}/watermarks")]
async fn list_watermarks(
    path: web::Path<String>,
    jobs: web::Data<JobManager>,
) -> impl Responder {
    let workflow = path.into_inner();
    match jobs.list_watermarks(&workflow).await {
        Ok(wms) => HttpResponse::Ok().json(wms),
        Err(err) => ApiError::from_job_error(err),
    }
}

#[put("/api/workflows/{workflow}/watermarks/{cursor_key}")]
async fn set_watermark(
    path: web::Path<(String, String)>,
    body: web::Json<SetWatermarkBody>,
    jobs: web::Data<JobManager>,
) -> impl Responder {
    let (workflow, cursor_key) = path.into_inner();
    match jobs
        .set_watermark(&workflow, &cursor_key, &body.cursor_value)
        .await
    {
        Ok(wm) => HttpResponse::Ok().json(wm),
        Err(err) => ApiError::from_job_error(err),
    }
}

#[get("/api/schedules")]
async fn list_schedules(scheduler: web::Data<ScheduleManager>) -> impl Responder {
    HttpResponse::Ok().json(scheduler.list_schedules())
}

#[post("/api/schedules")]
async fn create_schedule(
    body: web::Json<CreateScheduleBody>,
    scheduler: web::Data<ScheduleManager>,
) -> impl Responder {
    let payload = body.into_inner();
    match scheduler.create_schedule(
        payload.workflow_name,
        &payload.cron,
        payload.input,
        payload.paused,
    ) {
        Ok(record) => HttpResponse::Created().json(record),
        Err(msg) if msg.contains("was not found") => ApiError::not_found(msg),
        Err(msg) => ApiError::bad_request(msg),
    }
}

#[post("/api/schedules/{id}/pause")]
async fn pause_schedule(
    path: web::Path<String>,
    scheduler: web::Data<ScheduleManager>,
) -> impl Responder {
    let id = path.into_inner();
    match scheduler.set_paused(&id, true) {
        Some(record) => HttpResponse::Ok().json(record),
        None => ApiError::not_found(format!("Schedule '{id}' was not found")),
    }
}

#[post("/api/schedules/{id}/resume")]
async fn resume_schedule(
    path: web::Path<String>,
    scheduler: web::Data<ScheduleManager>,
) -> impl Responder {
    let id = path.into_inner();
    match scheduler.set_paused(&id, false) {
        Some(record) => HttpResponse::Ok().json(record),
        None => ApiError::not_found(format!("Schedule '{id}' was not found")),
    }
}

#[delete("/api/schedules/{id}")]
async fn delete_schedule(
    path: web::Path<String>,
    scheduler: web::Data<ScheduleManager>,
) -> impl Responder {
    let id = path.into_inner();
    if scheduler.delete_schedule(&id) {
        HttpResponse::NoContent().finish()
    } else {
        ApiError::not_found(format!("Schedule '{id}' was not found"))
    }
}

/// Phase 5: Submits an asynchronous workflow run (`202 Accepted` + `run_id`).
/// Supports optional `Idempotency-Key` request header.
#[post("/api/workflows/{workflow}/runs")]
async fn submit_async_run(
    req: HttpRequest,
    path: web::Path<String>,
    body: Option<web::Json<serde_json::Value>>,
    jobs: web::Data<JobManager>,
) -> impl Responder {
    let workflow = path.into_inner();
    let input = match parse_input_map(body) {
        Ok(map) => map,
        Err(resp) => return resp,
    };

    let idempotency_key = req
        .headers()
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    match jobs.submit_run(&workflow, input, idempotency_key).await {
        Ok(outcome) => {
            let payload = build_accepted_payload(&outcome.record, outcome.idempotent_replay);
            HttpResponse::Accepted().json(payload)
        }
        Err(err) => ApiError::from_job_error(err),
    }
}

/// Phase 5: Lists persisted workflow runs with optional `workflow`, `status`, `limit`, `offset`.
#[get("/api/runs")]
async fn list_runs(
    query: web::Query<ListRunsQuery>,
    jobs: web::Data<JobManager>,
) -> impl Responder {
    let status = match query.status.as_deref() {
        Some(raw) => match parse_run_status_filter(raw) {
            Ok(st) => Some(st),
            Err(resp) => return resp,
        },
        None => None,
    };

    let filter = RunFilter {
        workflow_name: query.workflow.clone(),
        status,
        limit: query.limit.or(Some(50)),
        offset: query.offset,
    };

    match jobs.list_runs(filter).await {
        Ok(runs) => HttpResponse::Ok().json(runs),
        Err(err) => ApiError::from_job_error(err),
    }
}

/// Phase 5: Polls a single run's live or persisted state, node statuses, and context snapshot.
#[get("/api/runs/{run_id}")]
async fn get_run(path: web::Path<String>, jobs: web::Data<JobManager>) -> impl Responder {
    let run_id = RunId::new(path.into_inner());
    match jobs.get_run(&run_id).await {
        Ok(Some(record)) => HttpResponse::Ok().json(record),
        Ok(None) => ApiError::not_found(format!("Run '{run_id}' was not found")),
        Err(err) => ApiError::from_job_error(err),
    }
}

/// Phase 5: Streams live [`ExecutionEvent`]s over Server-Sent Events (`text/event-stream`).
#[get("/api/runs/{run_id}/stream")]
async fn stream_run(path: web::Path<String>, jobs: web::Data<JobManager>) -> impl Responder {
    let run_id = RunId::new(path.into_inner());
    match jobs.subscribe(&run_id).await {
        Ok(EventSubscription::AlreadyFinished { terminal_event }) => {
            let frame = format_sse_frame(&run_id, &terminal_event);
            let body_stream = stream::once(async move { Ok::<Bytes, actix_web::Error>(frame) });
            HttpResponse::Ok()
                .insert_header(("Content-Type", "text/event-stream"))
                .insert_header(("Cache-Control", "no-cache"))
                .insert_header(("X-Accel-Buffering", "no"))
                .streaming(body_stream)
        }
        Ok(EventSubscription::Live { rx }) => {
            let body_stream =
                stream::unfold((rx, run_id, false), |(mut rx, run_id, done)| async move {
                    if done {
                        return None;
                    }
                    match rx.recv().await {
                        Ok(event) => {
                            let is_terminal =
                                matches!(event, ExecutionEvent::WorkflowCompleted { .. });
                            let frame = format_sse_frame(&run_id, &event);
                            Some((
                                Ok::<Bytes, actix_web::Error>(frame),
                                (rx, run_id, is_terminal),
                            ))
                        }
                        Err(RecvError::Lagged(skipped)) => {
                            let comment = Bytes::from(format!(": lagged {skipped} events\n\n"));
                            Some((
                                Ok::<Bytes, actix_web::Error>(comment),
                                (rx, run_id, false),
                            ))
                        }
                        Err(RecvError::Closed) => None,
                    }
                });
            HttpResponse::Ok()
                .insert_header(("Content-Type", "text/event-stream"))
                .insert_header(("Cache-Control", "no-cache"))
                .insert_header(("X-Accel-Buffering", "no"))
                .streaming(body_stream)
        }
        Err(err) => ApiError::from_job_error(err),
    }
}

/// Phase 5: Triggers cancellation of an active or pending workflow run.
#[post("/api/runs/{run_id}/cancel")]
async fn cancel_run(path: web::Path<String>, jobs: web::Data<JobManager>) -> impl Responder {
    let run_id = RunId::new(path.into_inner());
    match jobs.cancel_run(&run_id).await {
        Ok(record) => HttpResponse::Accepted().json(record),
        Err(err) => ApiError::from_job_error(err),
    }
}

/// Phase 4 & 5: Resumes a failed, cancelled, or timed-out run from its saved checkpoint,
/// accepting optional JSON context overrides in the request body.
#[post("/api/runs/{run_id}/resume")]
async fn resume_run(
    path: web::Path<String>,
    body: Option<web::Json<serde_json::Value>>,
    jobs: web::Data<JobManager>,
) -> impl Responder {
    let run_id = RunId::new(path.into_inner());
    let overrides = match parse_input_map(body) {
        Ok(map) => map,
        Err(resp) => return resp,
    };

    match jobs.resume_run(&run_id, overrides).await {
        Ok(record) => {
            let payload = build_accepted_payload(&record, false);
            HttpResponse::Accepted().json(payload)
        }
        Err(err) => ApiError::from_job_error(err),
    }
}

/// Synchronous workflow execution endpoint (kept for direct request/response calls).
#[post("/api/workflows/{workflow}/run")]
async fn run_workflow(
    path: web::Path<String>,
    body: Option<web::Json<serde_json::Value>>,
    registry: web::Data<WorkflowRegistry>,
    config: web::Data<ServerConfig>,
) -> impl Responder {
    let workflow = path.into_inner();
    let Some(graph) = registry.get_workflow(&workflow) else {
        return ApiError::not_found(format!("Workflow '{workflow}' was not found"));
    };

    let input = match parse_input_map(body) {
        Ok(map) => map,
        Err(resp) => return resp,
    };
    let ctx = Context::from_map(input);

    let options = build_execution_options(&config);
    match graph.execute(ctx.clone(), options).await {
        Ok(report) => {
            let executed = executed_indices_from_report(graph, &report);
            let output = ctx.snapshot();
            HttpResponse::Ok().json(RunResult {
                workflow_id: graph.id().to_string(),
                success: report.is_success(),
                total_duration_ms: report.total_duration_ms,
                executed,
                report,
                output,
            })
        }
        Err(err) => ApiError::from_execution_error(err),
    }
}

/// Synchronous partial subgraph execution endpoint (accepts semantic NodeId or numeric index).
#[post("/api/workflows/{workflow}/nodes/{node_ref}/run")]
async fn run_node(
    path: web::Path<(String, String)>,
    body: Option<web::Json<serde_json::Value>>,
    registry: web::Data<WorkflowRegistry>,
    config: web::Data<ServerConfig>,
) -> impl Responder {
    let (workflow, node_ref) = path.into_inner();
    let Some(graph) = registry.get_workflow(&workflow) else {
        return ApiError::not_found(format!("Workflow '{workflow}' was not found"));
    };

    let start_node_id = if let Some(node) = graph.get_node(&node_ref) {
        node.id().clone()
    } else if let Ok(index) = node_ref.parse::<usize>()
        && let Some(node) = graph.get_node_by_index(index)
    {
        node.id().clone()
    } else {
        return ApiError::not_found(format!(
            "Node '{node_ref}' was not found in workflow '{workflow}'"
        ));
    };

    let input = match parse_input_map(body) {
        Ok(map) => map,
        Err(resp) => return resp,
    };
    let ctx = Context::from_map(input);

    let options = build_execution_options(&config).with_start_node(start_node_id);
    match graph.execute(ctx.clone(), options).await {
        Ok(report) => {
            let executed = executed_indices_from_report(graph, &report);
            let output = ctx.snapshot();
            HttpResponse::Ok().json(RunResult {
                workflow_id: graph.id().to_string(),
                success: report.is_success(),
                total_duration_ms: report.total_duration_ms,
                executed,
                report,
                output,
            })
        }
        Err(err) => ApiError::from_execution_error(err),
    }
}

pub fn configure(cfg: &mut web::ServiceConfig) {
    cfg.service(healthz)
        .service(list_workflows)
        .service(get_workflows_legacy)
        .service(get_nodes)
        .service(get_workflow_graph)
        .service(get_mermaid)
        .service(list_watermarks)
        .service(set_watermark)
        .service(list_schedules)
        .service(create_schedule)
        .service(pause_schedule)
        .service(resume_schedule)
        .service(delete_schedule)
        .service(submit_async_run)
        .service(list_runs)
        .service(get_run)
        .service(stream_run)
        .service(cancel_run)
        .service(resume_run)
        .service(run_workflow)
        .service(run_node);
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{App, http::StatusCode, test};
    use agrafal_store::InMemoryStateStore;
    use serde_json::json;
    use std::sync::Arc;
    use std::time::Duration;

    fn test_app_data() -> (
        web::Data<WorkflowRegistry>,
        web::Data<ServerConfig>,
        web::Data<JobManager>,
    ) {
        let registry = WorkflowRegistry::new();
        let config = ServerConfig::default();
        let store = Arc::new(InMemoryStateStore::new());
        let jobs = JobManager::new(Arc::new(WorkflowRegistry::new()), store, config.clone());
        (
            web::Data::new(registry),
            web::Data::new(config),
            web::Data::new(jobs),
        )
    }

    macro_rules! poll_until_terminal {
        ($app:expr, $run_id:expr) => {{
            let mut result = None;
            for _ in 0..100 {
                let req = test::TestRequest::get()
                    .uri(&format!("/api/runs/{}", $run_id))
                    .to_request();
                let resp = test::call_service($app, req).await;
                assert_eq!(resp.status(), StatusCode::OK);
                let body: serde_json::Value = test::read_body_json(resp).await;
                let status = body["status"].as_str().unwrap_or("");
                if matches!(status, "Succeeded" | "Failed" | "Cancelled" | "TimedOut") {
                    result = Some(body);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            result.unwrap_or_else(|| {
                panic!("Run '{}' did not reach a terminal state in time", $run_id)
            })
        }};
    }

    #[actix_web::test]
    async fn test_healthz_and_list_workflows() {
        let (registry, config, jobs) = test_app_data();
        let app = test::init_service(
            App::new()
                .app_data(registry)
                .app_data(config)
                .app_data(jobs)
                .configure(configure),
        )
        .await;

        let req = test::TestRequest::get().uri("/healthz").to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["status"], "ok");
        let loaded = body["workflows_loaded"].as_u64().unwrap() as usize;
        assert!(loaded >= 2);
        assert_eq!(body["active_runs"], 0);

        for uri in ["/api/workflows", "/api/get_workflows"] {
            let req = test::TestRequest::get().uri(uri).to_request();
            let resp = test::call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let list: Vec<String> = test::read_body_json(resp).await;
            let mut sorted = list.clone();
            sorted.sort();
            assert_eq!(list, sorted);
            assert_eq!(list.len(), loaded);
            assert!(list.iter().any(|w| w == "customer_onboarding"));
            assert!(list.iter().any(|w| w == "feature_showcase"));
        }
    }

    #[actix_web::test]
    async fn test_get_nodes_mermaid_and_404_json_error() {
        let (registry, config, jobs) = test_app_data();
        let app = test::init_service(
            App::new()
                .app_data(registry)
                .app_data(config)
                .app_data(jobs)
                .configure(configure),
        )
        .await;

        let req = test::TestRequest::get()
            .uri("/api/workflows/customer_onboarding/nodes")
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let nodes: Vec<serde_json::Value> = test::read_body_json(resp).await;
        assert_eq!(nodes.len(), 4);
        assert_eq!(nodes[0]["id"], "validate_signup");

        let req = test::TestRequest::get()
            .uri("/api/workflows/customer_onboarding/graph")
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let graph_body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(graph_body["workflow_id"], "ONBOARD-01");
        assert_eq!(graph_body["nodes"].as_array().unwrap().len(), 4);
        assert_eq!(graph_body["edges"].as_array().unwrap().len(), 4);

        let req = test::TestRequest::get()
            .uri("/api/workflows/customer_onboarding/mermaid")
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let mermaid = String::from_utf8(test::read_body(resp).await.to_vec()).unwrap();
        assert!(mermaid.starts_with("graph TD\n"));

        let req = test::TestRequest::get()
            .uri("/api/workflows/does_not_exist/nodes")
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let err: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(err["code"], "NOT_FOUND");
    }

    #[actix_web::test]
    async fn test_run_customer_onboarding_returns_report_and_rejects_bad_payload() {
        let (registry, config, jobs) = test_app_data();
        let app = test::init_service(
            App::new()
                .app_data(registry)
                .app_data(config)
                .app_data(jobs)
                .configure(configure),
        )
        .await;

        let bad_req = test::TestRequest::post()
            .uri("/api/workflows/customer_onboarding/run")
            .set_json(json!([1, 2, 3]))
            .to_request();
        let bad_resp = test::call_service(&app, bad_req).await;
        assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
        let bad_body: serde_json::Value = test::read_body_json(bad_resp).await;
        assert_eq!(bad_body["code"], "BAD_REQUEST");

        let req = test::TestRequest::post()
            .uri("/api/workflows/customer_onboarding/run")
            .set_json(json!({
                "email": "alice@acme.io",
                "company": "Acme Labs",
                "plan": "pro"
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["success"], true);
        assert_eq!(body["workflow_id"], "ONBOARD-01");
        assert_eq!(body["executed"], json!([0, 1, 2, 3]));
        assert_eq!(body["output"]["workspace_url"], "https://acme-labs.agrafal.app");
        assert!(body["report"]["node_results"]["send_welcome_email"].is_object());
    }

    #[actix_web::test]
    async fn test_run_node_supports_semantic_id_and_numeric_index() {
        let (registry, config, jobs) = test_app_data();
        let app = test::init_service(
            App::new()
                .app_data(registry)
                .app_data(config)
                .app_data(jobs)
                .configure(configure),
        )
        .await;

        let req = test::TestRequest::post()
            .uri("/api/workflows/customer_onboarding/nodes/provision_workspace/run")
            .set_json(json!({
                "workspace_slug": "beta-co",
                "normalized_email": "ops@beta.co"
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["executed"], json!([1, 3]));
        assert_eq!(body["output"]["workspace_url"], "https://beta-co.agrafal.app");
        assert_eq!(body["output"]["onboarding_complete"], true);

        let req = test::TestRequest::post()
            .uri("/api/workflows/customer_onboarding/nodes/3/run")
            .set_json(json!({
                "normalized_email": "ops@beta.co",
                "workspace_url": "https://beta-co.agrafal.app"
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["executed"], json!([3]));
        assert_eq!(body["output"]["onboarding_complete"], true);
    }

    #[actix_web::test]
    async fn test_fraud_failure_returns_structured_error_with_partial_report() {
        let (registry, config, jobs) = test_app_data();
        let app = test::init_service(
            App::new()
                .app_data(registry)
                .app_data(config)
                .app_data(jobs)
                .configure(configure),
        )
        .await;

        let req = test::TestRequest::post()
            .uri("/api/workflows/fraud_screening/run")
            .set_json(json!({ "amount": 50.0, "simulate_gateway_error": true }))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "TASK_FAILED");
        assert!(body["report"]["node_results"]["approve_payment"].is_object());
    }

    #[actix_web::test]
    async fn test_async_submit_poll_idempotency_list_and_sse_stream() {
        let (registry, config, jobs) = test_app_data();
        let app = test::init_service(
            App::new()
                .app_data(registry)
                .app_data(config)
                .app_data(jobs)
                .configure(configure),
        )
        .await;

        let payload = json!({
            "email": "bob@acme.io",
            "company": "Bob Studio",
            "plan": "enterprise"
        });

        // 1. Submit async run -> 202 Accepted
        let req = test::TestRequest::post()
            .uri("/api/workflows/customer_onboarding/runs")
            .insert_header(("Idempotency-Key", "onboard-key-001"))
            .set_json(&payload)
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let accepted: serde_json::Value = test::read_body_json(resp).await;
        let run_id = accepted["run_id"].as_str().unwrap().to_string();
        assert_eq!(accepted["idempotent_replay"], false);

        // 2. Duplicate submit with same Idempotency-Key returns same run_id
        let dup_req = test::TestRequest::post()
            .uri("/api/workflows/customer_onboarding/runs")
            .insert_header(("Idempotency-Key", "onboard-key-001"))
            .set_json(&payload)
            .to_request();
        let dup_resp = test::call_service(&app, dup_req).await;
        assert_eq!(dup_resp.status(), StatusCode::ACCEPTED);
        let dup_body: serde_json::Value = test::read_body_json(dup_resp).await;
        assert_eq!(dup_body["run_id"], run_id);
        assert_eq!(dup_body["idempotent_replay"], true);

        // 3. Poll until terminal Succeeded
        let final_run = poll_until_terminal!(&app, &run_id);
        assert_eq!(final_run["status"], "Succeeded");
        assert_eq!(final_run["context_snapshot"]["workspace_slug"], "bob-studio");
        assert_eq!(final_run["context_snapshot"]["onboarding_complete"], true);

        // 4. Filter via GET /api/runs
        let list_req = test::TestRequest::get()
            .uri("/api/runs?workflow=customer_onboarding&status=succeeded")
            .to_request();
        let list_resp = test::call_service(&app, list_req).await;
        assert_eq!(list_resp.status(), StatusCode::OK);
        let runs: Vec<serde_json::Value> = test::read_body_json(list_resp).await;
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0]["run_id"], run_id);

        // 5. SSE stream emits valid event frame
        let sse_req = test::TestRequest::get()
            .uri(&format!("/api/runs/{run_id}/stream"))
            .to_request();
        let sse_resp = test::call_service(&app, sse_req).await;
        assert_eq!(sse_resp.status(), StatusCode::OK);
        let sse_text = String::from_utf8(test::read_body(sse_resp).await.to_vec()).unwrap();
        assert!(sse_text.contains("event: execution\n"));
        assert!(sse_text.contains("workflow_completed"));
    }

    #[actix_web::test]
    async fn test_async_failed_run_resumes_from_checkpoint_with_overrides() {
        let (registry, config, jobs) = test_app_data();
        let app = test::init_service(
            App::new()
                .app_data(registry)
                .app_data(config)
                .app_data(jobs)
                .configure(configure),
        )
        .await;

        // 1. Submit fraud_screening run that fails at approve_payment
        let req = test::TestRequest::post()
            .uri("/api/workflows/fraud_screening/runs")
            .set_json(json!({ "amount": 50.0, "simulate_gateway_error": true }))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let accepted: serde_json::Value = test::read_body_json(resp).await;
        let run_id = accepted["run_id"].as_str().unwrap().to_string();

        let failed_run = poll_until_terminal!(&app, &run_id);
        assert_eq!(failed_run["status"], "Failed");
        assert_eq!(failed_run["context_snapshot"]["risk_score"], 22);

        // 2. Resume with override fixing the gateway error
        let resume_req = test::TestRequest::post()
            .uri(&format!("/api/runs/{run_id}/resume"))
            .set_json(json!({ "simulate_gateway_error": false }))
            .to_request();
        let resume_resp = test::call_service(&app, resume_req).await;
        assert_eq!(resume_resp.status(), StatusCode::ACCEPTED);

        let mut resumed_run = serde_json::Value::Null;
        for _ in 0..100 {
            let poll = test::TestRequest::get()
                .uri(&format!("/api/runs/{run_id}"))
                .to_request();
            let p_resp = test::call_service(&app, poll).await;
            let body: serde_json::Value = test::read_body_json(p_resp).await;
            if body["status"] == "Succeeded" {
                resumed_run = body;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(resumed_run["status"], "Succeeded");
        assert_eq!(resumed_run["context_snapshot"]["decision"], "APPROVED");
        assert_eq!(resumed_run["context_snapshot"]["customer_notified"], true);
    }

    #[actix_web::test]
    async fn test_async_cancel_aborts_running_workflow() {
        let mut registry = WorkflowRegistry::new();
        let mut slow = Graph::new("SLOW-WF");
        slow.node("sleep_step")
            .run(|ctx| async move {
                let token = ctx.token();
                tokio::select! {
                    _ = token.cancelled() => Ok(()),
                    _ = tokio::time::sleep(Duration::from_secs(10)) => Ok(()),
                }
            })
            .unwrap();
        registry.register("slow_workflow", slow).unwrap();

        let registry_arc = Arc::new(registry);
        let config = ServerConfig::default();
        let store = Arc::new(InMemoryStateStore::new());
        let jobs = JobManager::new(Arc::clone(&registry_arc), store, config.clone());

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(WorkflowRegistry::new()))
                .app_data(web::Data::new(config))
                .app_data(web::Data::new(jobs))
                .configure(configure),
        )
        .await;

        let req = test::TestRequest::post()
            .uri("/api/workflows/slow_workflow/runs")
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let accepted: serde_json::Value = test::read_body_json(resp).await;
        let run_id = accepted["run_id"].as_str().unwrap().to_string();

        let cancel_req = test::TestRequest::post()
            .uri(&format!("/api/runs/{run_id}/cancel"))
            .to_request();
        let cancel_resp = test::call_service(&app, cancel_req).await;
        assert_eq!(cancel_resp.status(), StatusCode::ACCEPTED);

        let final_run = poll_until_terminal!(&app, &run_id);
        assert_eq!(final_run["status"], "Cancelled");
    }

    #[actix_web::test]
    async fn test_workflow_watermarks_endpoints() {
        let (registry, config, jobs) = test_app_data();
        let app = test::init_service(
            App::new()
                .app_data(registry)
                .app_data(config)
                .app_data(jobs)
                .configure(configure),
        )
        .await;

        let put_req = test::TestRequest::put()
            .uri("/api/workflows/report_generation/watermarks/period_cursor")
            .set_json(json!({ "cursor_value": "2026-Q4" }))
            .to_request();
        let put_resp = test::call_service(&app, put_req).await;
        assert_eq!(put_resp.status(), StatusCode::OK);
        let saved: serde_json::Value = test::read_body_json(put_resp).await;
        assert_eq!(saved["cursor_value"], "2026-Q4");

        let get_req = test::TestRequest::get()
            .uri("/api/workflows/report_generation/watermarks")
            .to_request();
        let get_resp = test::call_service(&app, get_req).await;
        assert_eq!(get_resp.status(), StatusCode::OK);
        let list: Vec<serde_json::Value> = test::read_body_json(get_resp).await;
        assert_eq!(list.len(), 1);
        assert_eq!(list[0]["cursor_key"], "period_cursor");
    }

    #[actix_web::test]
    async fn test_schedules_crud_and_api_key_auth_middleware() {
        let registry = web::Data::new(WorkflowRegistry::new());
        let config = ServerConfig {
            api_key: Some("secret-key-123".to_string()),
            ..ServerConfig::default()
        };
        let store = Arc::new(InMemoryStateStore::new());
        let jobs = JobManager::new(Arc::new(WorkflowRegistry::new()), store, config.clone());
        let scheduler = ScheduleManager::new(jobs.clone());

        let app = test::init_service(
            App::new()
                .app_data(registry)
                .app_data(web::Data::new(config))
                .app_data(web::Data::new(jobs))
                .app_data(web::Data::new(scheduler))
                .wrap(actix_web::middleware::from_fn(crate::auth::api_key_middleware))
                .configure(configure),
        )
        .await;

        // /healthz stays unauthenticated
        let health_req = test::TestRequest::get().uri("/healthz").to_request();
        assert_eq!(test::call_service(&app, health_req).await.status(), StatusCode::OK);

        // Unauthenticated /api/schedules -> 401
        let unauth_req = test::TestRequest::get().uri("/api/schedules").to_request();
        assert_eq!(
            test::call_service(&app, unauth_req).await.status(),
            StatusCode::UNAUTHORIZED
        );

        // Authenticated create -> 201 Created
        let create_req = test::TestRequest::post()
            .uri("/api/schedules")
            .insert_header(("Authorization", "Bearer secret-key-123"))
            .set_json(json!({
                "workflow_name": "customer_onboarding",
                "cron": "*/15 * * * *",
                "input": { "company": "Scheduled Inc" }
            }))
            .to_request();
        let create_resp = test::call_service(&app, create_req).await;
        assert_eq!(create_resp.status(), StatusCode::CREATED);
        let created: serde_json::Value = test::read_body_json(create_resp).await;
        let sched_id = created["id"].as_str().unwrap().to_string();
        assert_eq!(created["paused"], false);

        // Pause via X-API-Key header
        let pause_req = test::TestRequest::post()
            .uri(&format!("/api/schedules/{sched_id}/pause"))
            .insert_header(("X-API-Key", "secret-key-123"))
            .to_request();
        let pause_resp = test::call_service(&app, pause_req).await;
        assert_eq!(pause_resp.status(), StatusCode::OK);
        let paused: serde_json::Value = test::read_body_json(pause_resp).await;
        assert_eq!(paused["paused"], true);

        // Delete
        let del_req = test::TestRequest::delete()
            .uri(&format!("/api/schedules/{sched_id}"))
            .insert_header(("Authorization", "Bearer secret-key-123"))
            .to_request();
        assert_eq!(
            test::call_service(&app, del_req).await.status(),
            StatusCode::NO_CONTENT
        );
    }
}
