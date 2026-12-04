//! HTTP surfaces. Each listener has its own router.

use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};

pub fn control_router() -> Router {
    Router::new().route("/health", get(health))
}

pub fn rest_router() -> Router {
    Router::new().route("/health", get(health))
}

pub fn ws_router() -> Router {
    Router::new().route("/health", get(health))
}

async fn health() -> Json<Value> {
    Json(json!({"status": "healthy"}))
}
