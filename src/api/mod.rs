//! HTTP surfaces. Each listener has its own router.

mod control;
mod rest;
mod ws;

use std::sync::Arc;

use axum::Json;
use serde_json::{json, Value};

use crate::config::Config;
use crate::ephemeral::telemetry::Telemetry;
use crate::id::{Ulid, UlidGenerator};
use crate::raft::meta_sm::MetaStore;

#[derive(Clone)]
pub struct AppState {
    pub cfg: Config,
    pub meta: MetaStore,
    pub telemetry: Arc<Telemetry>,
    pub instance_id: Ulid,
}

impl AppState {
    pub fn new(cfg: Config) -> Self {
        let meta = MetaStore::new(cfg.hash_length);
        let instance_id = UlidGenerator::new().generate();
        Self {
            cfg,
            meta,
            telemetry: Arc::new(Telemetry::new()),
            instance_id,
        }
    }
}

pub fn control_router(state: AppState) -> axum::Router {
    control::router(state)
}

pub fn rest_router() -> axum::Router {
    rest::router()
}

pub fn ws_router() -> axum::Router {
    ws::router()
}

pub async fn health() -> Json<Value> {
    Json(json!({"status": "healthy"}))
}
