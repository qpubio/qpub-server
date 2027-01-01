use std::sync::Arc;

use super::service::QueueService;

pub async fn run_maintenance_tick(queues: &Arc<QueueService>) {
    queues.maintenance_tick().await;
}
