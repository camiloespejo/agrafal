#[cfg(feature = "backend")]
mod routes;

#[cfg(feature = "backend")]
use std::sync::Arc;

#[cfg(feature = "backend")]
use actix_cors::Cors;
#[cfg(feature = "backend")]
use actix_web::{App, HttpServer, web};
#[cfg(feature = "backend")]
use agrafal::workflows::WorkflowRegistry;

#[cfg(feature = "backend")]
#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let registry = Arc::new(WorkflowRegistry::new());

    println!("Available workflows:");
    registry
        .list_workflows()
        .iter()
        .for_each(|name| println!("- {}", name));
    println!();
    let registry_data = web::Data::new(registry.clone());

    HttpServer::new(move || {
        App::new()
            .app_data(registry_data.clone())
            .wrap(Cors::permissive())
            .configure(routes::configure)
    })
    .bind(("127.0.0.1", 8081))?
    .run()
    .await
}

#[cfg(not(feature = "backend"))]
#[allow(dead_code)]
fn main() {}
