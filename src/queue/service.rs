use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::{oneshot, Mutex};

use crate::id::{TenantId, Ulid, UlidGenerator};
use crate::mesh::wheel::{TimingWheel, WheelTimer};
use crate::raft::cluster::QueueShardClusterState;
use crate::raft::queue_sm::{
    self, queue_shard_id, ApplyError, ApplyOutcome, ApplySideEffect, Job, JobCounts, QueueCommand,
    QueueConfig, QueueResponse, QueueStore,
};

use super::cluster::{QueueClusterLanes, QueueRpcBody, QueueRpcEnvelope, QueueToMesh};
use super::waiter::{WaitKey, WaiterRegistry};
use super::webhook;

const FORWARD_TIMEOUT: Duration = Duration::from_secs(5);
const MAINTENANCE_BATCH: usize = 200;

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

struct TimerEntry {
    shard: usize,
    kind: TimerKind,
}

struct ShardHandle {
    store: QueueStore,
    cluster: Option<QueueShardClusterState>,
    webhook_notify: Arc<tokio::sync::Notify>,
    was_leader: AtomicBool,
}

struct WaiterGuard {
    waiters: Arc<StdMutex<WaiterRegistry>>,
    key: WaitKey,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        self.waiters.lock().expect("waiters").leave(&self.key);
    }
}

pub struct ShardInit {
    pub store: QueueStore,
    pub cluster: Option<QueueShardClusterState>,
}

pub struct QueueShardLeader {
    pub shard: usize,
    pub group_id: u64,
    pub raft_id: u64,
    pub leader_raft_id: Option<u64>,
    pub is_leader: bool,
    pub voters: usize,
}

pub struct QueueService {
    shards: Vec<ShardHandle>,
    shard_count: usize,
    ulid: Mutex<UlidGenerator>,
    waiters: Arc<StdMutex<WaiterRegistry>>,
    leases: Arc<Mutex<HashMap<LeaseKey, u64>>>,
    wheel: Arc<Mutex<TimingWheel>>,
    timers: Arc<Mutex<HashMap<u64, TimerEntry>>>,
    next_timer_id: Arc<AtomicU64>,
    lanes: Option<QueueClusterLanes>,
}

impl QueueService {
    pub fn new_sharded(shards: Vec<ShardInit>, lanes: Option<QueueClusterLanes>) -> Arc<Self> {
        let now = now_ms();
        let handles: Vec<ShardHandle> = shards
            .into_iter()
            .map(|s| {
                let webhook_notify = Arc::new(tokio::sync::Notify::new());
                webhook::WebhookDispatcher::spawn(
                    s.store.clone(),
                    Arc::clone(&webhook_notify),
                    s.cluster.clone(),
                );
                if s.cluster.is_none() {
                    webhook::WebhookDispatcher::poke(&webhook_notify);
                }
                ShardHandle {
                    store: s.store,
                    cluster: s.cluster,
                    webhook_notify,
                    was_leader: AtomicBool::new(false),
                }
            })
            .collect();
        let shard_count = handles.len().max(1);
        Arc::new(Self {
            shards: handles,
            shard_count,
            ulid: Mutex::new(UlidGenerator::new()),
            waiters: Arc::new(StdMutex::new(WaiterRegistry::new())),
            leases: Arc::new(Mutex::new(HashMap::new())),
            wheel: Arc::new(Mutex::new(TimingWheel::new(now))),
            timers: Arc::new(Mutex::new(HashMap::new())),
            next_timer_id: Arc::new(AtomicU64::new(1)),
            lanes,
        })
    }

    /// Runs on its own thread so 10ms ticks do not share the WebSocket
    /// `current_thread` runtime (see rust-engine-runtime.mdc).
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
                    // Reads go through Raft `client_write`, so listing deleting
                    // queues on every 10ms tick would flood the shard logs and
                    // the mesh. Once a second is enough for purge.
                    let mut ticks = 0u32;
                    loop {
                        interval.tick().await;
                        svc.reconcile_leadership().await;
                        if let Err(err) = svc.tick_wheel().await {
                            eprintln!("queue wheel tick: {err:?}");
                        }
                        ticks = ticks.wrapping_add(1);
                        if ticks.is_multiple_of(100) {
                            super::maintenance::run_maintenance_tick(&svc).await;
                        }
                    }
                });
            })
            .expect("spawn queue-wheel thread");
    }

    fn shard_for_queue(&self, tenant: TenantId, queue: &str) -> usize {
        queue_shard_id(tenant, queue, self.shard_count)
    }

    fn shard_for_cmd(&self, cmd: &QueueCommand) -> usize {
        match cmd {
            QueueCommand::EnsureQueue { tenant, name }
            | QueueCommand::UpsertQueue { tenant, name, .. }
            | QueueCommand::DeleteQueue { tenant, name, .. }
            | QueueCommand::GetQueueSummary { tenant, name } => self.shard_for_queue(*tenant, name),
            QueueCommand::Enqueue { tenant, queue, .. }
            | QueueCommand::Claim { tenant, queue, .. }
            | QueueCommand::Ack { tenant, queue, .. }
            | QueueCommand::Nack { tenant, queue, .. }
            | QueueCommand::Cancel { tenant, queue, .. }
            | QueueCommand::RetryFromControl { tenant, queue, .. }
            | QueueCommand::GetCounts { tenant, queue }
            | QueueCommand::GetJob { tenant, queue, .. }
            | QueueCommand::ListJobs { tenant, queue, .. }
            | QueueCommand::PurgeTerminalBatch { tenant, queue, .. } => {
                self.shard_for_queue(*tenant, queue)
            }
            _ => 0,
        }
    }

    fn is_leader_or_standalone(&self, shard: usize) -> bool {
        match &self.shards[shard].cluster {
            None => true,
            Some(cl) => cl.is_leader(),
        }
    }

    async fn apply_on_shard(
        &self,
        shard: usize,
        cmd: QueueCommand,
    ) -> Result<(ApplyOutcome, ApplySideEffect), ApplyError> {
        match &self.shards[shard].cluster {
            None => {
                let (outcome, fx) = self.shards[shard].store.apply(cmd).await?;
                self.after_apply(shard, &fx).await;
                Ok((outcome, fx))
            }
            Some(cl) if cl.is_leader() => {
                let (outcome, fx) = self.shards[shard].store.apply(cmd).await?;
                self.after_apply(shard, &fx).await;
                Ok((outcome, fx))
            }
            Some(cl) => {
                let resp = self.forward_to_leader(cl, cmd).await?;
                Ok((resp.outcome, ApplySideEffect::default()))
            }
        }
    }

    async fn forward_to_leader(
        &self,
        cl: &QueueShardClusterState,
        cmd: QueueCommand,
    ) -> Result<QueueResponse, ApplyError> {
        let lanes = self.lanes.as_ref().ok_or(ApplyError::Unavailable)?;
        let peer = cl.leader_node().ok_or(ApplyError::Unavailable)?;
        if !cl.node_is_reachable(&peer) {
            return Err(ApplyError::Unavailable);
        }
        if peer == lanes.node_id {
            let (outcome, fx) = self.shards[cl.shard].store.apply(cmd).await?;
            self.after_apply(cl.shard, &fx).await;
            return Ok(QueueResponse {
                outcome,
                side_effect: fx,
            });
        }
        let id = lanes.pending.next_correlation();
        let envelope = QueueRpcEnvelope::request(&lanes.node_id, id, QueueRpcBody::Forward(cmd));
        let (reply_tx, reply_rx) = oneshot::channel();
        lanes.pending.register(id, reply_tx);
        if lanes
            .to_mesh
            .send(QueueToMesh::Rpc { peer, envelope })
            .await
            .is_err()
        {
            lanes.pending.forget(id);
            return Err(ApplyError::Unavailable);
        }
        match tokio::time::timeout(FORWARD_TIMEOUT, reply_rx).await {
            Ok(Ok(Ok(env))) => match env.body {
                QueueRpcBody::ForwardReply(result) => result,
                QueueRpcBody::Forward(_) => Err(ApplyError::Unavailable),
            },
            _ => {
                lanes.pending.forget(id);
                Err(ApplyError::Unavailable)
            }
        }
    }

    async fn after_apply(&self, shard: usize, fx: &ApplySideEffect) {
        for key in &fx.wake {
            self.waiters.lock().expect("waiters").wake(&WaitKey {
                tenant: key.tenant,
                queue: key.name.clone(),
            });
            if let Some(lanes) = &self.lanes {
                let _ = lanes.to_mesh.try_send(QueueToMesh::Wake {
                    tenant: key.tenant,
                    queue: key.name.clone(),
                });
            }
        }
        for (job, token, deadline) in &fx.lease_deadlines {
            self.register_timer(
                shard,
                *deadline,
                TimerKind::Lease {
                    job: job.clone(),
                    token: *token,
                },
            )
            .await;
        }
        for (job, at) in &fx.promote_at {
            self.register_timer(shard, *at, TimerKind::Promote { job: job.clone() })
                .await;
        }
        if !fx.webhook_wake.is_empty() {
            webhook::WebhookDispatcher::poke(&self.shards[shard].webhook_notify);
        }
    }

    async fn register_timer(&self, shard: usize, deadline_ms: u64, kind: TimerKind) {
        let id = self.next_timer_id.fetch_add(1, Ordering::Relaxed);
        self.timers
            .lock()
            .await
            .insert(id, TimerEntry { shard, kind });
        self.wheel
            .lock()
            .await
            .insert(WheelTimer::new(deadline_ms, id));
    }

    async fn tick_wheel(&self) -> Result<(), ApplyError> {
        let now = now_ms();
        let fired = {
            let mut wheel = self.wheel.lock().await;
            wheel.advance(now)
        };
        for timer in fired {
            let entry = {
                let mut map = self.timers.lock().await;
                map.remove(&timer.id)
            };
            let Some(TimerEntry { shard, kind }) = entry else {
                continue;
            };
            if !self.is_leader_or_standalone(shard) {
                continue;
            }
            match kind {
                TimerKind::Lease { job, token } => {
                    match self.shards[shard]
                        .store
                        .apply(QueueCommand::LeaseExpired {
                            job_id: job.clone(),
                            lease_token: token,
                            now_ms: now,
                        })
                        .await
                    {
                        Ok((_, fx)) => self.after_apply(shard, &fx).await,
                        Err(ApplyError::InvalidTransition | ApplyError::JobNotFound) => {}
                        Err(_) => {
                            self.register_timer(
                                shard,
                                now.saturating_add(50),
                                TimerKind::Lease { job, token },
                            )
                            .await;
                        }
                    }
                }
                TimerKind::Promote { job } => {
                    match self.shards[shard]
                        .store
                        .apply(QueueCommand::PromoteScheduled {
                            job_id: job.clone(),
                            now_ms: now,
                        })
                        .await
                    {
                        Ok((_, fx)) => self.after_apply(shard, &fx).await,
                        Err(ApplyError::InvalidTransition | ApplyError::JobNotFound) => {}
                        Err(_) => {
                            self.register_timer(
                                shard,
                                now.saturating_add(50),
                                TimerKind::Promote { job },
                            )
                            .await;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn reconcile_leadership(&self) {
        for shard in 0..self.shard_count {
            let Some(cl) = &self.shards[shard].cluster else {
                continue;
            };
            let is_leader = cl.is_leader();
            let was = self.shards[shard].was_leader.load(Ordering::Relaxed);
            if is_leader && !was {
                if self.rearm_shard(shard).await.is_ok() {
                    self.shards[shard].was_leader.store(true, Ordering::Relaxed);
                    webhook::WebhookDispatcher::poke(&self.shards[shard].webhook_notify);
                }
            } else if !is_leader && was {
                self.shards[shard]
                    .was_leader
                    .store(false, Ordering::Relaxed);
            }
        }
    }

    async fn rearm_shard(&self, shard: usize) -> Result<(), ApplyError> {
        let (outcome, _) = self.shards[shard]
            .store
            .apply(QueueCommand::TimerSnapshot)
            .await?;
        if let ApplyOutcome::Timers { leases, promotes } = outcome {
            for (job, token, deadline) in leases {
                self.register_timer(shard, deadline, TimerKind::Lease { job, token })
                    .await;
            }
            for (job, at) in promotes {
                self.register_timer(shard, at, TimerKind::Promote { job })
                    .await;
            }
        }
        Ok(())
    }

    pub(crate) async fn maintenance_tick(&self) {
        let now = now_ms();
        for shard in 0..self.shard_count {
            if !self.is_leader_or_standalone(shard) {
                continue;
            }
            let Ok((ApplyOutcome::DeletingQueues(targets), _)) = self.shards[shard]
                .store
                .apply(QueueCommand::ListDeletingQueues)
                .await
            else {
                continue;
            };
            for (tenant, name) in targets {
                let _ = self.shards[shard]
                    .store
                    .apply(QueueCommand::PurgeTerminalBatch {
                        tenant,
                        queue: name,
                        limit: MAINTENANCE_BATCH,
                        now_ms: now,
                    })
                    .await;
            }
        }
    }

    pub async fn handle_forwarded(&self, env: QueueRpcEnvelope) -> QueueRpcEnvelope {
        let id = env.correlation_id;
        let from = self
            .lanes
            .as_ref()
            .map(|l| l.node_id.clone())
            .unwrap_or_default();
        let body = match env.body {
            QueueRpcBody::Forward(cmd) => {
                let shard = self.shard_for_cmd(&cmd);
                match self.apply_on_shard(shard, cmd).await {
                    Ok((outcome, side_effect)) => QueueRpcBody::ForwardReply(Ok(QueueResponse {
                        outcome,
                        side_effect,
                    })),
                    Err(e) => QueueRpcBody::ForwardReply(Err(e)),
                }
            }
            QueueRpcBody::ForwardReply(_) => {
                QueueRpcBody::ForwardReply(Err(ApplyError::Unavailable))
            }
        };
        QueueRpcEnvelope::response(&from, id, body)
    }

    pub async fn handle_wake(&self, tenant: TenantId, queue: String) {
        self.waiters
            .lock()
            .expect("waiters")
            .wake_remote(&WaitKey { tenant, queue });
    }

    pub fn queue_shard_leaders(&self) -> Vec<QueueShardLeader> {
        self.shards
            .iter()
            .filter_map(|h| {
                h.cluster.as_ref().map(|cl| QueueShardLeader {
                    shard: cl.shard,
                    group_id: cl.group_id,
                    raft_id: cl.raft_id,
                    leader_raft_id: cl.leader_raft_id(),
                    is_leader: cl.is_leader(),
                    voters: cl.voter_count(),
                })
            })
            .collect()
    }

    pub async fn ensure_queue(
        &self,
        tenant: TenantId,
        name: &str,
    ) -> Result<QueueConfig, ApplyError> {
        let shard = self.shard_for_queue(tenant, name);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::EnsureQueue {
                    tenant,
                    name: name.to_string(),
                },
            )
            .await?;
        match outcome {
            ApplyOutcome::Queue(cfg) => Ok(cfg),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn enqueue(
        &self,
        tenant: TenantId,
        queue: &str,
        payload: serde_json::Value,
    ) -> Result<Job, ApplyError> {
        let job_id = self.ulid.lock().await.generate();
        let shard = self.shard_for_queue(tenant, queue);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::Enqueue {
                    tenant,
                    queue: queue.to_string(),
                    job_id,
                    payload,
                    schedule_at_ms: None,
                    now_ms: now_ms(),
                },
            )
            .await?;
        match outcome {
            ApplyOutcome::Enqueued(job) => Ok(job),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn pull(
        &self,
        tenant: TenantId,
        queue: &str,
        worker_id: &str,
        batch: usize,
        wait: Duration,
    ) -> Result<Vec<Job>, ApplyError> {
        let shard = self.shard_for_queue(tenant, queue);
        let deadline = tokio::time::Instant::now() + wait;
        let key = WaitKey {
            tenant,
            queue: queue.to_string(),
        };
        let _guard = if wait.is_zero() {
            None
        } else {
            self.waiters.lock().expect("waiters").enter(&key);
            Some(WaiterGuard {
                waiters: Arc::clone(&self.waiters),
                key: key.clone(),
            })
        };
        self.pull_until(shard, tenant, queue, worker_id, batch, wait, deadline, &key)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn pull_until(
        &self,
        shard: usize,
        tenant: TenantId,
        queue: &str,
        worker_id: &str,
        batch: usize,
        wait: Duration,
        deadline: tokio::time::Instant,
        key: &WaitKey,
    ) -> Result<Vec<Job>, ApplyError> {
        loop {
            let (outcome, _) = self
                .apply_on_shard(
                    shard,
                    QueueCommand::Claim {
                        tenant,
                        queue: queue.to_string(),
                        worker_id: worker_id.to_string(),
                        batch,
                        now_ms: now_ms(),
                    },
                )
                .await?;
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
                        jobs.push(c.job);
                    }
                    return Ok(jobs);
                }
            }
            if wait.is_zero() || tokio::time::Instant::now() >= deadline {
                return Ok(Vec::new());
            }
            {
                let mut waiters = self.waiters.lock().expect("waiters");
                if waiters.consume_pending(key) {
                    continue;
                }
            }
            let notify = {
                let waiters = self.waiters.lock().expect("waiters");
                waiters.notify_clone(key)
            };
            let sleep = tokio::time::sleep_until(deadline);
            tokio::pin!(sleep);
            tokio::select! {
                _ = notify.notified() => {}
                _ = &mut sleep => {}
            }
        }
    }

    async fn resolve_lease_token(
        &self,
        job_id: &Ulid,
        worker_id: &str,
        provided: Option<u64>,
    ) -> Result<u64, ApplyError> {
        if let Some(token) = provided.filter(|t| *t != 0) {
            return Ok(token);
        }
        let map = self.leases.lock().await;
        map.get(&LeaseKey {
            job: job_id.clone(),
            worker: worker_id.to_string(),
        })
        .copied()
        .ok_or(ApplyError::LeaseMismatch)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn ack(
        &self,
        tenant: TenantId,
        queue: &str,
        job_id: Ulid,
        worker_id: &str,
        result: Option<serde_json::Value>,
        lease_token: Option<u64>,
    ) -> Result<(), ApplyError> {
        let token = self
            .resolve_lease_token(&job_id, worker_id, lease_token)
            .await?;
        let shard = self.shard_for_queue(tenant, queue);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::Ack {
                    tenant,
                    queue: queue.to_string(),
                    job_id: job_id.clone(),
                    worker_id: worker_id.to_string(),
                    lease_token: token,
                    result,
                    now_ms: now_ms(),
                },
            )
            .await?;
        self.leases.lock().await.remove(&LeaseKey {
            job: job_id,
            worker: worker_id.to_string(),
        });
        match outcome {
            ApplyOutcome::Acked => Ok(()),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn job_counts(&self, tenant: TenantId, queue: &str) -> Result<JobCounts, ApplyError> {
        let shard = self.shard_for_queue(tenant, queue);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::GetCounts {
                    tenant,
                    queue: queue.to_string(),
                },
            )
            .await?;
        match outcome {
            ApplyOutcome::Counts(c) => Ok(c),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub fn store_metrics(&self) -> (u64, u64) {
        self.shards.iter().fold((0, 0), |(s, p), h| {
            let (hs, hp) = h.store.metrics();
            (s + hs, p + hp)
        })
    }

    pub async fn upsert_queue(
        &self,
        tenant: TenantId,
        name: &str,
        max_attempts: Option<i32>,
        webhook_url: Option<String>,
        webhook_secret: Option<String>,
    ) -> Result<QueueConfig, ApplyError> {
        let shard = self.shard_for_queue(tenant, name);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::UpsertQueue {
                    tenant,
                    name: name.to_string(),
                    max_attempts,
                    webhook_url,
                    webhook_secret,
                },
            )
            .await?;
        match outcome {
            ApplyOutcome::Queue(cfg) => Ok(cfg),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn nack(
        &self,
        tenant: TenantId,
        queue: &str,
        job_id: Ulid,
        worker_id: &str,
        reason: &str,
        retry_delay_ms: Option<u64>,
        lease_token: Option<u64>,
    ) -> Result<(), ApplyError> {
        let token = self
            .resolve_lease_token(&job_id, worker_id, lease_token)
            .await?;
        let shard = self.shard_for_queue(tenant, queue);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::Nack {
                    tenant,
                    queue: queue.to_string(),
                    job_id: job_id.clone(),
                    worker_id: worker_id.to_string(),
                    lease_token: token,
                    reason: reason.to_string(),
                    retry_delay_ms,
                    now_ms: now_ms(),
                },
            )
            .await?;
        self.leases.lock().await.remove(&LeaseKey {
            job: job_id,
            worker: worker_id.to_string(),
        });
        match outcome {
            ApplyOutcome::Nacked => Ok(()),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn cancel(
        &self,
        tenant: TenantId,
        queue: &str,
        job_id: Ulid,
    ) -> Result<Job, ApplyError> {
        let shard = self.shard_for_queue(tenant, queue);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::Cancel {
                    tenant,
                    queue: queue.to_string(),
                    job_id,
                    now_ms: now_ms(),
                },
            )
            .await?;
        match outcome {
            ApplyOutcome::Cancelled(job) => Ok(job),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn retry_job(
        &self,
        tenant: TenantId,
        queue: &str,
        job_id: Ulid,
    ) -> Result<Job, ApplyError> {
        let shard = self.shard_for_queue(tenant, queue);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::RetryFromControl {
                    tenant,
                    queue: queue.to_string(),
                    job_id,
                    now_ms: now_ms(),
                },
            )
            .await?;
        match outcome {
            ApplyOutcome::Retried(job) => Ok(job),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn get_job(
        &self,
        tenant: TenantId,
        queue: &str,
        job_id: Ulid,
    ) -> Result<Job, ApplyError> {
        let shard = self.shard_for_queue(tenant, queue);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::GetJob {
                    tenant,
                    queue: queue.to_string(),
                    job_id,
                },
            )
            .await?;
        match outcome {
            ApplyOutcome::Job(job) => Ok(job),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn list_jobs(
        &self,
        tenant: TenantId,
        queue: &str,
        status: Option<queue_sm::JobStatus>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<Job>, ApplyError> {
        let shard = self.shard_for_queue(tenant, queue);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::ListJobs {
                    tenant,
                    queue: queue.to_string(),
                    status,
                    limit,
                    offset,
                },
            )
            .await?;
        match outcome {
            ApplyOutcome::Jobs(jobs) => Ok(jobs),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn delete_queue(
        &self,
        tenant: TenantId,
        name: &str,
        force: bool,
    ) -> Result<bool, ApplyError> {
        let shard = self.shard_for_queue(tenant, name);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::DeleteQueue {
                    tenant,
                    name: name.to_string(),
                    force,
                    now_ms: now_ms(),
                },
            )
            .await?;
        match outcome {
            ApplyOutcome::DeleteQueue { completed } => Ok(completed),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn register_worker(
        &self,
        tenant: TenantId,
        name: &str,
        queues: Vec<String>,
    ) -> Result<queue_sm::WorkerRecord, ApplyError> {
        let worker_id = self.ulid.lock().await.generate();
        let (outcome, _) = self
            .apply_on_shard(
                0,
                QueueCommand::RegisterWorker {
                    tenant,
                    worker_id,
                    name: name.to_string(),
                    queues,
                    now_ms: now_ms(),
                },
            )
            .await?;
        match outcome {
            ApplyOutcome::Workers(mut w) if !w.is_empty() => Ok(w.remove(0)),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn heartbeat_worker(
        &self,
        tenant: TenantId,
        worker_id: Ulid,
    ) -> Result<queue_sm::WorkerRecord, ApplyError> {
        let (outcome, _) = self
            .apply_on_shard(
                0,
                QueueCommand::HeartbeatWorker {
                    tenant,
                    worker_id,
                    now_ms: now_ms(),
                },
            )
            .await?;
        match outcome {
            ApplyOutcome::Workers(mut w) if !w.is_empty() => Ok(w.remove(0)),
            _ => Err(ApplyError::JobNotFound),
        }
    }

    pub async fn list_workers(
        &self,
        tenant: TenantId,
    ) -> Result<Vec<queue_sm::WorkerRecord>, ApplyError> {
        let (outcome, _) = self
            .apply_on_shard(0, QueueCommand::ListWorkers { tenant })
            .await?;
        match outcome {
            ApplyOutcome::Workers(w) => Ok(w),
            _ => Err(ApplyError::InvalidTransition),
        }
    }

    pub async fn list_queues(
        &self,
        tenant: TenantId,
    ) -> Result<Vec<(QueueConfig, JobCounts, String)>, ApplyError> {
        let mut out = Vec::new();
        for shard in 0..self.shard_count {
            match self
                .apply_on_shard(shard, QueueCommand::ListQueues { tenant })
                .await
            {
                Ok((ApplyOutcome::Queues(q), _)) => out.extend(q),
                Ok(_) => return Err(ApplyError::InvalidTransition),
                Err(err) => return Err(err),
            }
        }
        out.sort_by(|a, b| a.2.cmp(&b.2));
        Ok(out)
    }

    pub async fn get_queue_summary(
        &self,
        tenant: TenantId,
        name: &str,
    ) -> Result<(QueueConfig, JobCounts), ApplyError> {
        let shard = self.shard_for_queue(tenant, name);
        let (outcome, _) = self
            .apply_on_shard(
                shard,
                QueueCommand::GetQueueSummary {
                    tenant,
                    name: name.to_string(),
                },
            )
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
