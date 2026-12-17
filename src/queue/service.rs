//! Queue REST orchestration over Raft Group 1.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::Mutex;

use crate::id::{ProjectId, Ulid, UlidGenerator};
use crate::mesh::wheel::{TimingWheel, WheelTimer};
use crate::raft::queue_sm::{
    self, ApplyError, ApplyOutcome, Job, JobCounts, QueueCommand, QueueConfig, QueueStore,
};

use super::waiter::{WaitKey, WaiterRegistry};
use super::webhook;

#[derive(Clone, Eq, Hash, PartialEq)]
struct LeaseKey {
    job: Ulid,
    worker: String,
}

#[derive(Clone)]
enum TimerKind {
    Lease { job: Ulid, token: u64 },
    Promote { job: Ulid },
}

pub struct QueueService {
    store: QueueStore,
    ulid: Mutex<UlidGenerator>,
    waiters: Arc<Mutex<WaiterRegistry>>,
    leases: Arc<Mutex<HashMap<LeaseKey, u64>>>,
    wheel: Arc<Mutex<TimingWheel>>,
    timers: Arc<Mutex<HashMap<u64, TimerKind>>>,
    next_timer_id: Arc<AtomicU64>,
    webhook_notify: Arc<tokio::sync::Notify>,
}

impl QueueService {
    pub fn new(store: QueueStore) -> Arc<Self> {
        let now = now_ms();
        let webhook_notify = Arc::new(tokio::sync::Notify::new());
        webhook::WebhookDispatcher::spawn(store.clone(), Arc::clone(&webhook_notify));
        webhook::WebhookDispatcher::poke(&webhook_notify);
        Arc::new(Self {
            store,
            ulid: Mutex::new(UlidGenerator::new()),
            waiters: Arc::new(Mutex::new(WaiterRegistry::new())),
            leases: Arc::new(Mutex::new(HashMap::new())),
            wheel: Arc::new(Mutex::new(TimingWheel::new(now))),
            timers: Arc::new(Mutex::new(HashMap::new())),
            next_timer_id: Arc::new(AtomicU64::new(1)),
            webhook_notify,
        })
    }

    /// Runs on its own thread so 10ms ticks do not share the WebSocket
    /// `current_thread` runtime (see P3 `raft-g0` / contract TestSlowConsumer).
    pub fn spawn_wheel(self: &Arc<Self>) {
        let svc = Arc::clone(self);
        std::thread::Builder::new()
            .name("queue-wheel".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("queue-wheel runtime");
                rt.block_on(async move {
                    let mut interval = tokio::time::interval(Duration::from_millis(10));
                    loop {
                        interval.tick().await;
                        if let Err(err) = svc.tick_wheel().await {
                            eprintln!("queue wheel tick: {err:?}");
                        }
                        super::maintenance::run_maintenance_tick(&svc).await;
                    }
                });
            })
            .expect("spawn queue-wheel thread");
    }

    async fn tick_wheel(&self) -> Result<(), ApplyError> {
        let now = now_ms();
        let fired = {
            let mut wheel = self.wheel.lock().await;
            wheel.advance(now)
        };
        for timer in fired {
            let kind = {
                let mut map = self.timers.lock().await;
                map.remove(&timer.id)
            };
            let Some(kind) = kind else { continue };
            match kind {
                TimerKind::Lease { job, token } => {
                    if let Ok((_, fx)) = self
                        .store
                        .apply(QueueCommand::LeaseExpired {
                            job_id: job,
                            lease_token: token,
                            now_ms: now,
                        })
                        .await
                    {
                        self.after_apply(&fx).await;
                    }
                }
                TimerKind::Promote { job } => {
                    if let Ok((_, fx)) = self
                        .store
                        .apply(QueueCommand::PromoteScheduled {
                            job_id: job,
                            now_ms: now,
                        })
                        .await
                    {
                        self.after_apply(&fx).await;
                    }
                }
            }
        }
        Ok(())
    }

    async fn after_apply(&self, fx: &queue_sm::ApplySideEffect) {
        for key in &fx.wake {
            self.waiters.lock().await.wake(&WaitKey {
                project: key.project,
                queue: key.name.clone(),
            });
        }
        for (job, at) in &fx.promote_at {
            self.register_timer(*at, TimerKind::Promote { job: job.clone() })
                .await;
        }
        if !fx.webhook_wake.is_empty() {
            webhook::WebhookDispatcher::poke(&self.webhook_notify);
        }
    }

    async fn register_timer(&self, deadline_ms: u64, kind: TimerKind) {
        let id = self.next_timer_id.fetch_add(1, Ordering::Relaxed);
        self.timers.lock().await.insert(id, kind);
        self.wheel
            .lock()
            .await
            .insert(WheelTimer::new(deadline_ms, id));
    }

    pub async fn ensure_queue(
        &self,
        project: ProjectId,
        name: &str,
    ) -> Result<QueueConfig, ApplyError> {
        let (outcome, fx) = self
            .store
            .apply(QueueCommand::EnsureQueue {
                project,
                name: name.to_string(),
            })
            .await?;
        self.after_apply(&fx).await;
        match outcome {
            ApplyOutcome::Queue(cfg) => Ok(cfg),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn enqueue(
        &self,
        project: ProjectId,
        queue: &str,
        payload: serde_json::Value,
    ) -> Result<Job, ApplyError> {
        let job_id = self.ulid.lock().await.generate();
        let (outcome, fx) = self
            .store
            .apply(QueueCommand::Enqueue {
                project,
                queue: queue.to_string(),
                job_id,
                payload,
                schedule_at_ms: None,
                now_ms: now_ms(),
            })
            .await?;
        self.after_apply(&fx).await;
        match outcome {
            ApplyOutcome::Enqueued(job) => Ok(job),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn pull(
        &self,
        project: ProjectId,
        queue: &str,
        worker_id: &str,
        batch: usize,
        wait: Duration,
    ) -> Result<Vec<Job>, ApplyError> {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let (outcome, fx) = self
                .store
                .apply(QueueCommand::Claim {
                    project,
                    queue: queue.to_string(),
                    worker_id: worker_id.to_string(),
                    batch,
                    now_ms: now_ms(),
                })
                .await?;
            self.after_apply(&fx).await;
            if let ApplyOutcome::Claimed(claimed) = outcome {
                if !claimed.is_empty() {
                    let mut jobs = Vec::new();
                    let mut lease_map = self.leases.lock().await;
                    for c in claimed {
                        lease_map.insert(
                            LeaseKey {
                                job: c.job.id.clone(),
                                worker: worker_id.to_string(),
                            },
                            c.lease_token,
                        );
                        for (job_id, deadline_ms) in &fx.lease_deadlines {
                            if *job_id == c.job.id {
                                self.register_timer(
                                    *deadline_ms,
                                    TimerKind::Lease {
                                        job: job_id.clone(),
                                        token: c.lease_token,
                                    },
                                )
                                .await;
                            }
                        }
                        jobs.push(c.job);
                    }
                    return Ok(jobs);
                }
            }
            if wait.is_zero() || tokio::time::Instant::now() >= deadline {
                return Ok(Vec::new());
            }
            let key = WaitKey {
                project,
                queue: queue.to_string(),
            };
            {
                let mut waiters = self.waiters.lock().await;
                if waiters.consume_pending(&key) {
                    continue;
                }
            }
            let notify = {
                let mut waiters = self.waiters.lock().await;
                waiters.notify_for(&key)
            };
            let sleep = tokio::time::sleep_until(deadline);
            tokio::pin!(sleep);
            tokio::select! {
                _ = notify.notified() => {}
                _ = &mut sleep => {}
            }
        }
    }

    pub async fn ack(
        &self,
        project: ProjectId,
        queue: &str,
        job_id: Ulid,
        worker_id: &str,
        result: Option<serde_json::Value>,
    ) -> Result<(), ApplyError> {
        let token = {
            let map = self.leases.lock().await;
            map.get(&LeaseKey {
                job: job_id.clone(),
                worker: worker_id.to_string(),
            })
            .copied()
            .ok_or(ApplyError::LeaseMismatch)?
        };
        let (outcome, fx) = self
            .store
            .apply(QueueCommand::Ack {
                project,
                queue: queue.to_string(),
                job_id,
                worker_id: worker_id.to_string(),
                lease_token: token,
                result,
                now_ms: now_ms(),
            })
            .await?;
        self.after_apply(&fx).await;
        match outcome {
            ApplyOutcome::Acked => Ok(()),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn job_counts(
        &self,
        project: ProjectId,
        queue: &str,
    ) -> Result<JobCounts, ApplyError> {
        let (outcome, _fx) = self
            .store
            .apply(QueueCommand::GetCounts {
                project,
                queue: queue.to_string(),
            })
            .await?;
        match outcome {
            ApplyOutcome::Counts(c) => Ok(c),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub fn store_metrics(&self) -> (u64, u64) {
        self.store.metrics()
    }

    pub fn store(&self) -> &QueueStore {
        &self.store
    }

    pub async fn upsert_queue(
        &self,
        project: ProjectId,
        name: &str,
        max_attempts: Option<i32>,
        webhook_url: Option<String>,
        webhook_secret: Option<String>,
    ) -> Result<QueueConfig, ApplyError> {
        let (outcome, fx) = self
            .store
            .apply(QueueCommand::UpsertQueue {
                project,
                name: name.to_string(),
                max_attempts,
                webhook_url,
                webhook_secret,
            })
            .await?;
        self.after_apply(&fx).await;
        match outcome {
            ApplyOutcome::Queue(cfg) => Ok(cfg),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn nack(
        &self,
        project: ProjectId,
        queue: &str,
        job_id: Ulid,
        worker_id: &str,
        reason: &str,
        retry_delay_ms: Option<u64>,
    ) -> Result<(), ApplyError> {
        let token = {
            let map = self.leases.lock().await;
            map.get(&LeaseKey {
                job: job_id.clone(),
                worker: worker_id.to_string(),
            })
            .copied()
            .ok_or(ApplyError::LeaseMismatch)?
        };
        let (outcome, fx) = self
            .store
            .apply(QueueCommand::Nack {
                project,
                queue: queue.to_string(),
                job_id: job_id.clone(),
                worker_id: worker_id.to_string(),
                lease_token: token,
                reason: reason.to_string(),
                retry_delay_ms,
                now_ms: now_ms(),
            })
            .await?;
        self.leases.lock().await.remove(&LeaseKey {
            job: job_id,
            worker: worker_id.to_string(),
        });
        self.after_apply(&fx).await;
        match outcome {
            ApplyOutcome::Nacked => Ok(()),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn cancel(
        &self,
        project: ProjectId,
        queue: &str,
        job_id: Ulid,
    ) -> Result<Job, ApplyError> {
        let (outcome, fx) = self
            .store
            .apply(QueueCommand::Cancel {
                project,
                queue: queue.to_string(),
                job_id,
                now_ms: now_ms(),
            })
            .await?;
        self.after_apply(&fx).await;
        match outcome {
            ApplyOutcome::Cancelled(job) => Ok(job),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn retry_job(
        &self,
        project: ProjectId,
        queue: &str,
        job_id: Ulid,
    ) -> Result<Job, ApplyError> {
        let (outcome, fx) = self
            .store
            .apply(QueueCommand::RetryFromControl {
                project,
                queue: queue.to_string(),
                job_id,
                now_ms: now_ms(),
            })
            .await?;
        self.after_apply(&fx).await;
        match outcome {
            ApplyOutcome::Retried(job) => Ok(job),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn get_job(
        &self,
        project: ProjectId,
        queue: &str,
        job_id: Ulid,
    ) -> Result<Job, ApplyError> {
        let (outcome, _) = self
            .store
            .apply(QueueCommand::GetJob {
                project,
                queue: queue.to_string(),
                job_id,
            })
            .await?;
        match outcome {
            ApplyOutcome::Job(job) => Ok(job),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn list_jobs(
        &self,
        project: ProjectId,
        queue: &str,
        status: Option<queue_sm::JobStatus>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<Job>, ApplyError> {
        let (outcome, _) = self
            .store
            .apply(QueueCommand::ListJobs {
                project,
                queue: queue.to_string(),
                status,
                limit,
                offset,
            })
            .await?;
        match outcome {
            ApplyOutcome::Jobs(jobs) => Ok(jobs),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn delete_queue(
        &self,
        project: ProjectId,
        name: &str,
        force: bool,
    ) -> Result<bool, ApplyError> {
        let (outcome, fx) = self
            .store
            .apply(QueueCommand::DeleteQueue {
                project,
                name: name.to_string(),
                force,
                now_ms: now_ms(),
            })
            .await?;
        self.after_apply(&fx).await;
        match outcome {
            ApplyOutcome::DeleteQueue { completed } => Ok(completed),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn register_worker(
        &self,
        project: ProjectId,
        name: &str,
        queues: Vec<String>,
    ) -> Result<queue_sm::WorkerRecord, ApplyError> {
        let worker_id = self.ulid.lock().await.generate();
        let (outcome, _) = self
            .store
            .apply(QueueCommand::RegisterWorker {
                project,
                worker_id,
                name: name.to_string(),
                queues,
                now_ms: now_ms(),
            })
            .await?;
        match outcome {
            ApplyOutcome::Workers(mut w) if !w.is_empty() => Ok(w.remove(0)),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn heartbeat_worker(
        &self,
        project: ProjectId,
        worker_id: Ulid,
    ) -> Result<queue_sm::WorkerRecord, ApplyError> {
        let (outcome, _) = self
            .store
            .apply(QueueCommand::HeartbeatWorker {
                project,
                worker_id,
                now_ms: now_ms(),
            })
            .await?;
        match outcome {
            ApplyOutcome::Workers(mut w) if !w.is_empty() => Ok(w.remove(0)),
            _ => Err(ApplyError::JobNotFound),
        }
    }

    pub async fn list_workers(
        &self,
        project: ProjectId,
    ) -> Result<Vec<queue_sm::WorkerRecord>, ApplyError> {
        let (outcome, _) = self
            .store
            .apply(QueueCommand::ListWorkers { project })
            .await?;
        match outcome {
            ApplyOutcome::Workers(w) => Ok(w),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn list_queues(
        &self,
        project: ProjectId,
    ) -> Result<Vec<(QueueConfig, JobCounts, String)>, ApplyError> {
        let (outcome, _) = self
            .store
            .apply(QueueCommand::ListQueues { project })
            .await?;
        match outcome {
            ApplyOutcome::Queues(q) => Ok(q),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn get_queue_summary(
        &self,
        project: ProjectId,
        name: &str,
    ) -> Result<(QueueConfig, JobCounts), ApplyError> {
        let (outcome, _) = self
            .store
            .apply(QueueCommand::GetQueueSummary {
                project,
                name: name.to_string(),
            })
            .await?;
        match outcome {
            ApplyOutcome::QueueSummary { config, counts, .. } => Ok((config, counts)),
            _ => Err(ApplyError::InvalidTransition),
        }
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
