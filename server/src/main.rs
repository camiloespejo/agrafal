mod auth;
mod config;
mod jobs;
mod logging;
mod routes;
mod scheduler;

use actix_cors::Cors;
use actix_web::{App, HttpServer, http::header, middleware, web};
use agrafal_store::{InMemoryStateStore, StateStore};
use agrafal_workflows::WorkflowRegistry;
use config::ServerConfig;
use jobs::JobManager;
use routes::ApiError;
use scheduler::ScheduleManager;
use std::sync::Arc;
use tracing::info;

fn build_cors(origins: &[String]) -> Cors {
    if origins.iter().any(|o| o == "*") {
        return Cors::permissive();
    }

    let mut cors = Cors::default()
        .allowed_methods(vec!["GET", "POST", "PUT", "DELETE", "OPTIONS"])
        .allowed_headers(vec![
            header::AUTHORIZATION,
            header::ACCEPT,
            header::CONTENT_TYPE,
            header::HeaderName::from_static("idempotency-key"),
            header::HeaderName::from_static("x-api-key"),
        ])
        .max_age(3600);

    for origin in origins {
        cors = cors.allowed_origin(origin);
    }
    cors
}

async fn init_state_store(config: &ServerConfig) -> std::io::Result<Arc<dyn StateStore>> {
    if let Some(ref db_url) = config.database_url {
        #[cfg(feature = "postgres")]
        {
            info!("Connecting to PostgreSQL state store");
            let pg = agrafal_store::PostgresStateStore::connect(db_url, config.db_max_connections)
                .await
                .map_err(|err| std::io::Error::other(format!("Postgres connect failed: {err}")))?;
            pg.migrate()
                .await
                .map_err(|err| std::io::Error::other(format!("Postgres migration failed: {err}")))?;
            info!("PostgreSQL migrations applied successfully");
            return Ok(Arc::new(pg));
        }
        #[cfg(not(feature = "postgres"))]
        {
            let _ = db_url;
            tracing::warn!(
                "DATABASE_URL is set, but agrafal-server was built without `--features postgres`; \
                 falling back to InMemoryStateStore"
            );
        }
    } else {
        info!("DATABASE_URL not set; using InMemoryStateStore");
    }

    Ok(Arc::new(InMemoryStateStore::new()))
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // Load local .env if present (never overrides already-exported env vars)
    let _ = dotenvy::dotenv();

    let config = ServerConfig::from_env();
    logging::init_tracing(&config.log_level);

    let store = init_state_store(&config).await?;
    let registry = WorkflowRegistry::new();
    let available = registry.list_workflows();
    info!(
        host = %config.host,
        port = config.port,
        workflows = ?available,
        auth_enabled = config.api_key.is_some(),
        timeout_secs = config.default_timeout.as_secs(),
        max_concurrent_runs = config.max_concurrent_runs.get(),
        max_payload_bytes = config.max_payload_bytes,
        "Starting agrafal-server"
    );

    let job_manager = JobManager::new(
        Arc::new(WorkflowRegistry::new()),
        store,
        config.clone(),
    );

    // Recover any orphaned Running/Pending runs left behind by an earlier crash
    match job_manager.recover_incomplete_runs().await {
        Ok(0) => {}
        Ok(n) => info!(recovered_runs = n, "Recovered incomplete runs on startup"),
        Err(err) => tracing::warn!(error = ?err, "Startup crash recovery encountered an error"),
    }

    let schedule_manager = ScheduleManager::new(job_manager.clone());
    for (wf_name, cron_expr, default_input) in registry.default_schedules() {
        let input_map = default_input
            .as_object()
            .map(|obj| obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();
        match schedule_manager.create_schedule(wf_name.clone(), &cron_expr, input_map, false) {
            Ok(rec) => info!(
                schedule_id = %rec.id,
                workflow = %rec.workflow_name,
                cron = %rec.cron,
                "Registered default workflow cron schedule"
            ),
            Err(err) => tracing::warn!(
                workflow = %wf_name,
                cron = %cron_expr,
                error = %err,
                "Failed to register default workflow schedule"
            ),
        }
    }
    schedule_manager.spawn_background();

    let registry_data = web::Data::new(registry);
    let config_data = web::Data::new(config.clone());
    let jobs_data = web::Data::new(job_manager.clone());
    let scheduler_data = web::Data::new(schedule_manager);
    let bind_addr = (config.host.clone(), config.port);
    let cors_origins = config.cors_origins.clone();
    let max_payload_bytes = config.max_payload_bytes;

    let server_result = HttpServer::new(move || {
        let json_cfg = web::JsonConfig::default()
            .limit(max_payload_bytes)
            .error_handler(|err, _req| {
                let response = ApiError::bad_request(format!("Invalid JSON payload: {err}"));
                actix_web::error::InternalError::from_response(err, response).into()
            });

        App::new()
            .app_data(registry_data.clone())
            .app_data(config_data.clone())
            .app_data(jobs_data.clone())
            .app_data(scheduler_data.clone())
            .app_data(json_cfg)
            .wrap(middleware::from_fn(auth::api_key_middleware))
            .wrap(build_cors(&cors_origins))
            .configure(routes::configure)
    })
    .bind(bind_addr)?
    .run()
    .await;

    info!("HTTP server stopped; draining active background workflow runs");
    job_manager.shutdown().await;

    server_result
}
