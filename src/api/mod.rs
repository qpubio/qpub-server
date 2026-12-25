mod control;
pub mod protocol;
mod rest;
mod ws;

use std::sync::Arc;

use axum::Json;
use serde_json::{json, Value};

use crate::config::Config;
use crate::ephemeral::ratelimit::RateLimiter;
use crate::ephemeral::telemetry::Telemetry;
use crate::id::{Ulid, UlidGenerator};
use crate::mesh::MeshHandle;
use crate::pubsub::Hub;
use crate::queue::service::QueueService;
use crate::raft::meta_sm::MetaStore;

#[derive(Clone)]
pub struct AppState {
    pub cfg: Config,
    pub meta: MetaStore,
    pub queues: Arc<QueueService>,
    pub telemetry: Arc<Telemetry>,
    pub limiter: Arc<RateLimiter>,
    pub hub: Arc<Hub>,
    pub instance_id: Ulid,
    pub started_at: String,
    pub started: std::time::Instant,
    pub mesh: Option<MeshHandle>,
}

impl AppState {
    pub fn new(
        cfg: Config,
        meta: MetaStore,
        queues: Arc<QueueService>,
        mesh: Option<MeshHandle>,
    ) -> Self {
        let instance_id = UlidGenerator::new().generate();
        let telemetry = Arc::new(Telemetry::new());
        let limiter = Arc::new(RateLimiter::new());
        let mesh_cluster = mesh.as_ref().and_then(|m| m.cluster().cloned());
        Self {
            cfg,
            hub: Arc::new(Hub::new(
                Arc::clone(&telemetry),
                Arc::clone(&limiter),
                meta.clone(),
                mesh_cluster,
            )),
            meta,
            queues,
            telemetry,
            limiter,
            instance_id,
            started_at: crate::raft::meta_sm::now_rfc3339(),
            started: std::time::Instant::now(),
            mesh,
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
