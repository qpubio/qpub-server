//! Periodic queue cleanup (deleting queues and terminal job purge).

use std::sync::Arc;

use crate::raft::queue_sm::{ApplyOutcome, QueueCommand};

use super::service::{now_ms, QueueService};

const BATCH: usize = 200;

pub async fn run_maintenance_tick(queues: &Arc<QueueService>) {
    let Ok((outcome, _)) = queues.store().apply(QueueCommand::ListDeletingQueues).await else {
        return;
    };
    let ApplyOutcome::DeletingQueues(targets) = outcome else {
        return;
    };
    let now = now_ms();
    for (project, name) in targets {
        let _ = queues
            .store()
            .apply(QueueCommand::PurgeTerminalBatch {
                project,
                queue: name,
                limit: BATCH,
                now_ms: now,
            })
            .await;
    }
}
