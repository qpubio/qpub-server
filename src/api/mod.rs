//! HTTP surfaces. Each listener has its own router.

mod control;
pub mod protocol;
mod rest;
mod ws;

use std::sync::Arc;

use axum::Json;
use serde_json::{json, Value};

use crate::config::Config;
use crate::ephemeral::telemetry::Telemetry;
use crate::id::{Ulid, UlidGenerator};
use crate::pubsub::Hub;
use crate::queue::service::QueueService;
use crate::raft::meta_sm::MetaStore;

#[derive(Clone)]
pub struct AppState {
    pub cfg: Config,
    pub meta: MetaStore,
    pub queues: Arc<QueueService>,
    pub telemetry: Arc<Telemetry>,
    pub hub: Arc<Hub>,
    pub instance_id: Ulid,
}

impl AppState {
    pub fn new(cfg: Config, meta: MetaStore, queues: Arc<QueueService>) -> Self {
        let instance_id = UlidGenerator::new().generate();
        let telemetry = Arc::new(Telemetry::new());
        Self {
            cfg,
            meta,
            queues,
            hub: Arc::new(Hub::new(Arc::clone(&telemetry))),
            telemetry,
            instance_id,
        }
    }
}

pub fn control_router(state: AppState) -> axum::Router {
    control::router(state)
}

pub fn rest_router(state: AppState) -> axum::Router {
    rest::router(state)
}

pub fn ws_router(state: AppState) -> axum::Router {
    ws::router(state)
}

pub async fn health() -> Json<Value> {
    Json(json!({"status": "healthy"}))
}
