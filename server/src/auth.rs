use crate::config::ServerConfig;
use crate::routes::ApiError;
use actix_web::{
    Error, HttpResponse,
    body::EitherBody,
    dev::{ServiceRequest, ServiceResponse},
    http::{Method, header},
    middleware::Next,
    web,
};

/// Optional API-key authentication middleware.
///
/// - When `AGRAFAL_API_KEY` is unset, all requests pass through (zero friction for local dev).
/// - When `AGRAFAL_API_KEY` is set, protects all endpoints except `GET /healthz` and CORS `OPTIONS`.
/// - Accepts `Authorization: Bearer <key>`, `X-API-Key: <key>`, or `?api_key=<key>` (for SSE `EventSource`).
pub async fn api_key_middleware<B: 'static>(
    req: ServiceRequest,
    next: Next<B>,
) -> Result<ServiceResponse<EitherBody<B>>, Error> {
    let expected = req
        .app_data::<web::Data<ServerConfig>>()
        .and_then(|cfg| cfg.api_key.as_deref());

    let Some(expected_key) = expected else {
        return Ok(next.call(req).await?.map_into_left_body());
    };

    if req.method() == Method::OPTIONS || (req.method() == Method::GET && req.path() == "/healthz")
    {
        return Ok(next.call(req).await?.map_into_left_body());
    }

    let provided = extract_api_key(&req);
    if provided
        .as_deref()
        .is_some_and(|candidate| constant_time_eq(candidate.as_bytes(), expected_key.as_bytes()))
    {
        return Ok(next.call(req).await?.map_into_left_body());
    }

    let resp = HttpResponse::Unauthorized().json(ApiError {
        code: "UNAUTHORIZED",
        error: "Missing or invalid API key".to_string(),
        report: None,
    });
    Ok(req.into_response(resp).map_into_right_body())
}

fn extract_api_key(req: &ServiceRequest) -> Option<String> {
    if let Some(auth) = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        && let Some(token) = auth.strip_prefix("Bearer ").or_else(|| auth.strip_prefix("bearer "))
    {
        return Some(token.trim().to_string());
    }

    if let Some(key) = req
        .headers()
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
    {
        return Some(key.trim().to_string());
    }

    // Query parameter fallback for browser EventSource SSE connections
    for pair in req.query_string().split('&') {
        if let Some(val) = pair.strip_prefix("api_key=") {
            return Some(val.to_string());
        }
    }

    None
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}
