use crate::metrics;
use axum::response::{IntoResponse, Response};
use axum::http::{header, StatusCode};

/// GET /metrics — Prometheus text format
pub async fn metrics_handler() -> Response {
    let body = metrics::render();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        body,
    )
        .into_response()
}
