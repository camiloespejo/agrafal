use actix_web::{HttpResponse, Responder, get, post, web};
use agrafal_engine::Context;
use agrafal_workflows::WorkflowRegistry;
use serde::Serialize;
use std::{collections::HashMap, sync::Arc};

#[derive(Serialize)]
struct NodeInfo {
    id: usize,
    name: String,
    description: String,
}

#[derive(Serialize)]
struct RunResult {
    executed: Vec<usize>,
    output: HashMap<String, serde_json::Value>,
}

#[get("/api/get_workflows")]
async fn get_workflows(registry: web::Data<Arc<WorkflowRegistry>>) -> impl Responder {
    HttpResponse::Ok().json(registry.list_workflows())
}

#[get("/api/workflows/{workflow}/nodes")]
async fn get_nodes(
    path: web::Path<String>,
    registry: web::Data<Arc<WorkflowRegistry>>,
) -> impl Responder {
    let workflow = path.into_inner();
    let Some(graph) = registry.get_workflow(&workflow) else {
        return HttpResponse::NotFound().finish();
    };

    let nodes = graph.get_nodes_names_and_descriptions();
    let payload: Vec<NodeInfo> = nodes
        .into_iter()
        .enumerate()
        .map(|(id, (name, description))| NodeInfo {
            id,
            name,
            description,
        })
        .collect();

    HttpResponse::Ok().json(payload)
}

#[post("/api/workflows/{workflow}/run")]
async fn run_workflow(
    path: web::Path<String>,
    body: Option<web::Json<serde_json::Value>>,
    registry: web::Data<Arc<WorkflowRegistry>>,
) -> impl Responder {
    let workflow = path.into_inner();
    let Some(graph) = registry.get_workflow(&workflow) else {
        return HttpResponse::NotFound().finish();
    };

    let ctx = Context::default();
    if let Some(web::Json(serde_json::Value::Object(map))) = body {
        for (k, v) in map {
            ctx.set(k, v);
        }
    }

    let executed: Vec<usize> = (0..graph.nodes.len()).collect();
    match graph.execute_all(ctx.clone()).await {
        Ok(_) => {
            let output: HashMap<String, serde_json::Value> = ctx
                .state
                .iter()
                .map(|entry| (entry.key().clone(), entry.value().clone()))
                .collect();

            HttpResponse::Ok().json(RunResult { executed, output })
        }
        Err(err) => HttpResponse::InternalServerError().body(err.to_string()),
    }
}

#[post("/api/workflows/{workflow}/nodes/{node_id}/run")]
async fn run_node(
    path: web::Path<(String, usize)>,
    body: Option<web::Json<serde_json::Value>>,
    registry: web::Data<Arc<WorkflowRegistry>>,
) -> impl Responder {
    let (workflow, node_id) = path.into_inner();
    let Some(graph) = registry.get_workflow(&workflow) else {
        return HttpResponse::NotFound().finish();
    };

    if node_id >= graph.nodes.len() {
        return HttpResponse::NotFound().finish();
    }

    let ctx = Context::default();

    // 1. Load any incoming JSON payload into context
    if let Some(web::Json(serde_json::Value::Object(map))) = body {
        for (k, v) in map {
            ctx.set(k, v);
        }
    }

    let executed = graph.reachable_from(node_id);

    // 2. Execute starting from node_id
    match graph.execute_from(node_id, ctx.clone()).await {
        Ok(_) => {
            let output: HashMap<String, serde_json::Value> = ctx
                .state
                .iter()
                .map(|entry| (entry.key().clone(), entry.value().clone()))
                .collect();

            HttpResponse::Ok().json(RunResult { executed, output })
        }
        Err(err) => HttpResponse::InternalServerError().body(err.to_string()),
    }
}

pub fn configure(cfg: &mut web::ServiceConfig) {
    cfg.service(get_workflows)
        .service(get_nodes)
        .service(run_workflow)
        .service(run_node);
}
