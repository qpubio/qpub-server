//! Deterministic queue shard state machine (Group 1).

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::id::{TenantId, Ulid};

pub const DEFAULT_VISIBILITY_MS: u64 = 30_000;
pub const DEFAULT_MAX_ATTEMPTS: i32 = 25;

pub fn queue_shard_id(tenant: TenantId, queue_name: &str, k: usize) -> usize {
    let k = k.max(1);
    if k == 1 {
        return 0;
    }
    let mut bytes = Vec::with_capacity(8 + queue_name.len());
    bytes.extend_from_slice(&tenant.0.to_le_bytes());
    bytes.extend_from_slice(queue_name.as_bytes());
    (xxhash_rust::xxh64::xxh64(&bytes, 0) % (k as u64)) as usize
}

fn lease_token_matches(job_token: u64, provided: u64) -> bool {
    provided != 0 && job_token == provided
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QueueKey {
    pub tenant: TenantId,
    pub name: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Pending,
    Scheduled,
    Running,
    Completed,
    Failed,
    Cancelled,
    Dlq,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct JobCounts {
    pub pending: i64,
    pub scheduled: i64,
    pub running: i64,
    pub completed: i64,
    pub failed: i64,
    pub cancelled: i64,
    pub dlq: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueLifecycle {
    Active,
    Deleting,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueueConfig {
    pub visibility_ms: u64,
    pub max_attempts: i32,
    pub status: QueueLifecycle,
    #[serde(default)]
    pub webhook_url: String,
    #[serde(default)]
    pub webhook_secret: String,
    pub created_at: String,
    pub updated_at: String,
}

impl Default for QueueConfig {
    fn default() -> Self {
        let now = now_rfc3339();
        Self {
            visibility_ms: DEFAULT_VISIBILITY_MS,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            status: QueueLifecycle::Active,
            webhook_url: String::new(),
            webhook_secret: String::new(),
            created_at: now.clone(),
            updated_at: now,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    pub id: Ulid,
    pub tenant: TenantId,
    pub queue: String,
    pub status: JobStatus,
    pub payload: serde_json::Value,
    pub result: Option<serde_json::Value>,
    pub attempt: i32,
    pub max_attempts: i32,
    pub schedule_at: Option<String>,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    pub terminal_at: Option<String>,
    pub worker_id: String,
    pub lease_token: u64,
    pub error_message: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WebhookOutboxEntry {
    pub job_id: Ulid,
    pub tenant: TenantId,
    pub queue: String,
    pub payload: serde_json::Value,
    pub attempt: i32,
    pub url: String,
    pub secret: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerRecord {
    pub id: Ulid,
    pub tenant: TenantId,
    pub name: String,
    pub queues: Vec<String>,
    pub last_seen_ms: u64,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum QueueCommand {
    EnsureQueue {
        tenant: TenantId,
        name: String,
    },
    Enqueue {
        tenant: TenantId,
        queue: String,
        job_id: Ulid,
        payload: serde_json::Value,
        schedule_at_ms: Option<u64>,
        now_ms: u64,
    },
    Claim {
        tenant: TenantId,
        queue: String,
        worker_id: String,
        batch: usize,
        now_ms: u64,
    },
    Ack {
        tenant: TenantId,
        queue: String,
        job_id: Ulid,
        worker_id: String,
        lease_token: u64,
        result: Option<serde_json::Value>,
        now_ms: u64,
    },
    LeaseExpired {
        job_id: Ulid,
        lease_token: u64,
        now_ms: u64,
    },
    PromoteScheduled {
        job_id: Ulid,
        now_ms: u64,
    },
    GetCounts {
        tenant: TenantId,
        queue: String,
    },
    UpsertQueue {
        tenant: TenantId,
        name: String,
        max_attempts: Option<i32>,
        webhook_url: Option<String>,
        webhook_secret: Option<String>,
    },
    CommitWebhookDelivered {
        job_id: Ulid,
    },
    ListWebhookOutbox,
    Nack {
        tenant: TenantId,
        queue: String,
        job_id: Ulid,
        worker_id: String,
        lease_token: u64,
        reason: String,
        retry_delay_ms: Option<u64>,
        now_ms: u64,
    },
    Cancel {
        tenant: TenantId,
        queue: String,
        job_id: Ulid,
        now_ms: u64,
    },
    RetryFromControl {
        tenant: TenantId,
        queue: String,
        job_id: Ulid,
        now_ms: u64,
    },
    GetJob {
        tenant: TenantId,
        queue: String,
        job_id: Ulid,
    },
    ListJobs {
        tenant: TenantId,
        queue: String,
        status: Option<JobStatus>,
        limit: usize,
        offset: usize,
    },
    DeleteQueue {
        tenant: TenantId,
        name: String,
        force: bool,
        now_ms: u64,
    },
    PurgeTerminalBatch {
        tenant: TenantId,
        queue: String,
        limit: usize,
        now_ms: u64,
    },
    RegisterWorker {
        tenant: TenantId,
        worker_id: Ulid,
        name: String,
        queues: Vec<String>,
        now_ms: u64,
    },
    HeartbeatWorker {
        tenant: TenantId,
        worker_id: Ulid,
        now_ms: u64,
    },
    ListWorkers {
        tenant: TenantId,
    },
    ListQueues {
        tenant: TenantId,
    },
    GetQueueSummary {
        tenant: TenantId,
        name: String,
    },
    ListDeletingQueues,
    TimerSnapshot,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ApplyError {
    QueueNotFound,
    JobNotFound,
    InvalidTransition,
    WorkerMismatch,
    LeaseMismatch,
    ActiveJobs,
    QueueDeleting,
    Unavailable,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ClaimedJob {
    pub job: Job,
    pub lease_token: u64,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ApplyOutcome {
    Ack,
    Queue(QueueConfig),
    Enqueued(Job),
    Claimed(Vec<ClaimedJob>),
    Acked,
    Counts(JobCounts),
    Job(Job),
    Jobs(Vec<Job>),
    DeleteQueue {
        completed: bool,
    },
    Nacked,
    Cancelled(Job),
    Retried(Job),
    Workers(Vec<WorkerRecord>),
    Queues(Vec<(QueueConfig, JobCounts, String)>),
    QueueSummary {
        config: QueueConfig,
        counts: JobCounts,
        name: String,
    },
    Purged {
        removed: usize,
        jobs_remaining: usize,
    },
    DeletingQueues(Vec<(TenantId, String)>),
    WebhookOutbox(Vec<WebhookOutboxEntry>),
    Timers {
        leases: Vec<(Ulid, u64, u64)>,
        promotes: Vec<(Ulid, u64)>,
    },
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ApplySideEffect {
    pub wake: Vec<QueueKey>,
    pub lease_deadlines: Vec<(Ulid, u64, u64)>,
    pub promote_at: Vec<(Ulid, u64)>,
    pub webhook_wake: Vec<Ulid>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueueState {
    queues: HashMap<QueueKey, QueueConfig>,
    jobs: HashMap<Ulid, Job>,
    ready: HashMap<QueueKey, BTreeSet<(u64, Ulid)>>,
    counts: HashMap<QueueKey, JobCounts>,
    workers: HashMap<Ulid, WorkerRecord>,
    #[serde(default)]
    webhook_outbox: HashMap<Ulid, WebhookOutboxEntry>,
    next_lease_token: u64,
}

impl QueueState {
    pub fn new() -> Self {
        Self {
            queues: HashMap::new(),
            jobs: HashMap::new(),
            ready: HashMap::new(),
            counts: HashMap::new(),
            workers: HashMap::new(),
            webhook_outbox: HashMap::new(),
            next_lease_token: 1,
        }
    }

    pub fn counts(&self, key: &QueueKey) -> JobCounts {
        self.counts.get(key).cloned().unwrap_or_default()
    }
}

pub fn apply(
    state: &mut QueueState,
    cmd: QueueCommand,
) -> Result<(ApplyOutcome, ApplySideEffect), ApplyError> {
    let mut fx = ApplySideEffect::default();
    let outcome = match cmd {
        QueueCommand::EnsureQueue { tenant, name } => {
            let key = QueueKey { tenant, name };
            let entry = state.queues.entry(key).or_insert_with(|| {
                let mut cfg = QueueConfig::default();
                touch(&mut cfg);
                cfg
            });
            ApplyOutcome::Queue(entry.clone())
        }
        QueueCommand::Enqueue {
            tenant,
            queue,
            job_id,
            payload,
            schedule_at_ms,
            now_ms,
        } => {
            let key = QueueKey {
                tenant,
                name: queue.clone(),
            };
            ensure_queue(state, &key);
            let qcfg = state.queues.get(&key).cloned().unwrap_or_default();
            let now = ms_to_rfc3339(now_ms);
            let (status, schedule_at) = match schedule_at_ms {
                Some(at) if at > now_ms => (JobStatus::Scheduled, Some(ms_to_rfc3339(at))),
                _ => (JobStatus::Pending, None),
            };
            let job = Job {
                id: job_id,
                tenant,
                queue,
                status,
                payload,
                result: None,
                attempt: 0,
                max_attempts: qcfg.max_attempts,
                schedule_at,
                started_at: None,
                completed_at: None,
                terminal_at: None,
                worker_id: String::new(),
                lease_token: 0,
                error_message: String::new(),
                created_at: now.clone(),
                updated_at: now,
            };
            state.jobs.insert(job.id.clone(), job.clone());
            index_job(state, &job, now_ms, &mut fx);
            bump_count(state, &key, job.status, 1);
            fx.wake.push(key);
            ApplyOutcome::Enqueued(job)
        }
        QueueCommand::Claim {
            tenant,
            queue,
            worker_id,
            batch,
            now_ms,
        } => {
            let key = QueueKey {
                tenant,
                name: queue.clone(),
            };
            ensure_queue(state, &key);
            let visibility = state
                .queues
                .get(&key)
                .map(|q| q.visibility_ms)
                .unwrap_or(DEFAULT_VISIBILITY_MS);
            let mut claimed = Vec::new();
            let limit = batch.max(1);
            while claimed.len() < limit {
                let next = state
                    .ready
                    .get(&key)
                    .and_then(|ready| ready.iter().next().map(|(v, id)| (*v, id.clone())));
                let Some((visible_at, job_id)) = next else {
                    break;
                };
                if visible_at > now_ms {
                    break;
                }
                if let Some(ready) = state.ready.get_mut(&key) {
                    ready.remove(&(visible_at, job_id.clone()));
                }
                let claimable = state
                    .jobs
                    .get(&job_id)
                    .is_some_and(|job| is_claimable(job, now_ms));
                if !claimable {
                    continue;
                }
                let token = state.next_lease_token;
                state.next_lease_token = state.next_lease_token.wrapping_add(1).max(1);
                transition_job(state, &key, &job_id, JobStatus::Running);
                let Some(job) = state.jobs.get_mut(&job_id) else {
                    continue;
                };
                job.attempt += 1;
                job.worker_id = worker_id.clone();
                job.lease_token = token;
                let started = ms_to_rfc3339(now_ms);
                job.started_at = Some(started.clone());
                job.updated_at = started;
                let lease_end = now_ms.saturating_add(visibility);
                fx.lease_deadlines.push((job.id.clone(), token, lease_end));
                claimed.push(ClaimedJob {
                    job: job.clone(),
                    lease_token: token,
                });
            }
            ApplyOutcome::Claimed(claimed)
        }
        QueueCommand::Ack {
            tenant,
            queue,
            job_id,
            worker_id,
            lease_token,
            result,
            now_ms,
        } => {
            let key = QueueKey {
                tenant,
                name: queue,
            };
            {
                let Some(job) = state.jobs.get(&job_id) else {
                    return Err(ApplyError::JobNotFound);
                };
                if job.tenant != key.tenant || job.queue != key.name {
                    return Err(ApplyError::JobNotFound);
                }
                if job.status != JobStatus::Running {
                    return Err(ApplyError::InvalidTransition);
                }
                if job.worker_id != worker_id {
                    return Err(ApplyError::WorkerMismatch);
                }
                if !lease_token_matches(job.lease_token, lease_token) {
                    return Err(ApplyError::LeaseMismatch);
                }
            }
            transition_job(state, &key, &job_id, JobStatus::Completed);
            let job = state.jobs.get_mut(&job_id).expect("job");
            let now = ms_to_rfc3339(now_ms);
            job.result = result;
            job.completed_at = Some(now.clone());
            job.terminal_at = Some(now.clone());
            job.updated_at = now;
            job.lease_token = 0;
            let snapshot = job.clone();
            if let Some(qcfg) = state.queues.get(&key) {
                if !qcfg.webhook_url.is_empty() {
                    state.webhook_outbox.insert(
                        snapshot.id.clone(),
                        WebhookOutboxEntry {
                            job_id: snapshot.id.clone(),
                            tenant: snapshot.tenant,
                            queue: snapshot.queue.clone(),
                            payload: snapshot.payload.clone(),
                            attempt: snapshot.attempt,
                            url: qcfg.webhook_url.clone(),
                            secret: qcfg.webhook_secret.clone(),
                        },
                    );
                    fx.webhook_wake.push(snapshot.id.clone());
                }
            }
            ApplyOutcome::Acked
        }
        QueueCommand::LeaseExpired {
            job_id,
            lease_token,
            now_ms,
        } => {
            let key = {
                let Some(job) = state.jobs.get(&job_id) else {
                    return Err(ApplyError::JobNotFound);
                };
                if job.status != JobStatus::Running || job.lease_token != lease_token {
                    return Err(ApplyError::InvalidTransition);
                }
                QueueKey {
                    tenant: job.tenant,
                    name: job.queue.clone(),
                }
            };
            transition_job(state, &key, &job_id, JobStatus::Pending);
            let job = state.jobs.get_mut(&job_id).expect("job");
            job.worker_id.clear();
            job.started_at = None;
            job.lease_token = 0;
            job.updated_at = ms_to_rfc3339(now_ms);
            let snapshot = job.clone();
            index_job(state, &snapshot, now_ms, &mut fx);
            fx.wake.push(key);
            ApplyOutcome::Ack
        }
        QueueCommand::GetCounts { tenant, queue } => {
            let key = QueueKey {
                tenant,
                name: queue,
            };
            ensure_queue(state, &key);
            ApplyOutcome::Counts(state.counts(&key))
        }
        QueueCommand::UpsertQueue {
            tenant,
            name,
            max_attempts,
            webhook_url,
            webhook_secret,
        } => {
            let key = QueueKey {
                tenant,
                name: name.clone(),
            };
            ensure_queue(state, &key);
            if let Some(entry) = state.queues.get_mut(&key) {
                if let Some(max) = max_attempts {
                    if max > 0 {
                        entry.max_attempts = max;
                    }
                }
                if let Some(url) = webhook_url {
                    entry.webhook_url = url;
                }
                if let Some(secret) = webhook_secret {
                    entry.webhook_secret = secret;
                }
                touch(entry);
            }
            let cfg = state.queues.get(&key).cloned().unwrap_or_default();
            ApplyOutcome::Queue(cfg)
        }
        QueueCommand::CommitWebhookDelivered { job_id } => {
            state.webhook_outbox.remove(&job_id);
            ApplyOutcome::Ack
        }
        QueueCommand::ListWebhookOutbox => {
            let mut entries: Vec<_> = state.webhook_outbox.values().cloned().collect();
            entries.sort_by(|a, b| a.job_id.as_str().cmp(b.job_id.as_str()));
            ApplyOutcome::WebhookOutbox(entries)
        }
        QueueCommand::Nack {
            tenant,
            queue,
            job_id,
            worker_id,
            lease_token,
            reason,
            retry_delay_ms,
            now_ms,
        } => {
            let key = QueueKey {
                tenant,
                name: queue.clone(),
            };
            assert_queue_active(state, &key)?;
            {
                let Some(job) = state.jobs.get(&job_id) else {
                    return Err(ApplyError::JobNotFound);
                };
                if job.tenant != key.tenant || job.queue != key.name {
                    return Err(ApplyError::JobNotFound);
                }
                if job.status != JobStatus::Running {
                    return Err(ApplyError::InvalidTransition);
                }
                if job.worker_id != worker_id {
                    return Err(ApplyError::WorkerMismatch);
                }
                if !lease_token_matches(job.lease_token, lease_token) {
                    return Err(ApplyError::LeaseMismatch);
                }
            }
            let attempt = state.jobs.get(&job_id).map(|j| j.attempt).unwrap_or(0);
            let max = state
                .queues
                .get(&key)
                .map(|q| q.max_attempts)
                .unwrap_or(DEFAULT_MAX_ATTEMPTS);
            if attempt < max {
                let delay = retry_delay_ms
                    .filter(|d| *d > 0)
                    .unwrap_or_else(|| default_nack_delay_ms(attempt));
                let visible = now_ms.saturating_add(delay);
                transition_job(state, &key, &job_id, JobStatus::Pending);
                let job = state.jobs.get_mut(&job_id).expect("job");
                job.worker_id.clear();
                job.started_at = None;
                job.lease_token = 0;
                job.schedule_at = Some(ms_to_rfc3339(visible));
                job.updated_at = ms_to_rfc3339(now_ms);
                let snapshot = job.clone();
                index_job(state, &snapshot, now_ms, &mut fx);
                fx.wake.push(key);
            } else {
                transition_job(state, &key, &job_id, JobStatus::Dlq);
                let job = state.jobs.get_mut(&job_id).expect("job");
                job.worker_id.clear();
                job.lease_token = 0;
                job.error_message = reason;
                let now = ms_to_rfc3339(now_ms);
                job.terminal_at = Some(now.clone());
                job.updated_at = now;
            }
            ApplyOutcome::Nacked
        }
        QueueCommand::Cancel {
            tenant,
            queue,
            job_id,
            now_ms,
        } => {
            let key = QueueKey {
                tenant,
                name: queue.clone(),
            };
            let Some(job) = state.jobs.get(&job_id).cloned() else {
                return Err(ApplyError::JobNotFound);
            };
            if job.tenant != key.tenant || job.queue != key.name {
                return Err(ApplyError::JobNotFound);
            }
            match job.status {
                JobStatus::Completed | JobStatus::Cancelled | JobStatus::Dlq => {
                    return Err(ApplyError::InvalidTransition);
                }
                JobStatus::Running => {
                    transition_job(state, &key, &job_id, JobStatus::Cancelled);
                }
                JobStatus::Pending | JobStatus::Scheduled => {
                    unindex_job(state, &key, &job_id);
                    transition_job(state, &key, &job_id, JobStatus::Cancelled);
                }
                JobStatus::Failed => {
                    transition_job(state, &key, &job_id, JobStatus::Cancelled);
                }
            }
            let job = state.jobs.get_mut(&job_id).expect("job");
            job.worker_id.clear();
            job.lease_token = 0;
            let now = ms_to_rfc3339(now_ms);
            job.terminal_at = Some(now.clone());
            job.updated_at = now;
            let out = job.clone();
            ApplyOutcome::Cancelled(out)
        }
        QueueCommand::RetryFromControl {
            tenant,
            queue,
            job_id,
            now_ms,
        } => {
            let key = QueueKey {
                tenant,
                name: queue.clone(),
            };
            let Some(job) = state.jobs.get(&job_id) else {
                return Err(ApplyError::JobNotFound);
            };
            if job.tenant != key.tenant || job.queue != key.name {
                return Err(ApplyError::JobNotFound);
            }
            if job.status != JobStatus::Failed && job.status != JobStatus::Dlq {
                return Err(ApplyError::InvalidTransition);
            }
            transition_job(state, &key, &job_id, JobStatus::Pending);
            let job = state.jobs.get_mut(&job_id).expect("job");
            job.schedule_at = None;
            job.error_message.clear();
            job.started_at = None;
            job.completed_at = None;
            job.worker_id.clear();
            job.lease_token = 0;
            job.terminal_at = None;
            job.updated_at = ms_to_rfc3339(now_ms);
            let snapshot = job.clone();
            index_job(state, &snapshot, now_ms, &mut fx);
            fx.wake.push(key);
            ApplyOutcome::Retried(snapshot)
        }
        QueueCommand::GetJob {
            tenant,
            queue,
            job_id,
        } => {
            let Some(job) = state.jobs.get(&job_id) else {
                return Err(ApplyError::JobNotFound);
            };
            if job.tenant != tenant || job.queue != queue {
                return Err(ApplyError::JobNotFound);
            }
            ApplyOutcome::Job(job.clone())
        }
        QueueCommand::ListJobs {
            tenant,
            queue,
            status,
            limit,
            offset,
        } => {
            let key = QueueKey {
                tenant,
                name: queue.clone(),
            };
            let mut jobs: Vec<Job> = state
                .jobs
                .values()
                .filter(|j| j.tenant == key.tenant && j.queue == key.name)
                .filter(|j| status.is_none() || Some(j.status) == status)
                .cloned()
                .collect();
            jobs.sort_by(|a, b| a.created_at.cmp(&b.created_at));
            let slice = jobs
                .into_iter()
                .skip(offset)
                .take(limit.clamp(1, 100))
                .collect();
            ApplyOutcome::Jobs(slice)
        }
        QueueCommand::DeleteQueue {
            tenant,
            name,
            force,
            now_ms,
        } => {
            let key = QueueKey {
                tenant,
                name: name.clone(),
            };
            let Some(q) = state.queues.get(&key).cloned() else {
                return Err(ApplyError::QueueNotFound);
            };
            if q.status == QueueLifecycle::Deleting {
                ApplyOutcome::DeleteQueue { completed: false }
            } else {
                let active = count_active(state, &key);
                if active > 0 && !force {
                    return Err(ApplyError::ActiveJobs);
                }
                if force && active > 0 {
                    force_cancel_active(state, &key, now_ms, &mut fx);
                }
                if let Some(cfg) = state.queues.get_mut(&key) {
                    cfg.status = QueueLifecycle::Deleting;
                    touch(cfg);
                }
                let remaining = count_jobs(state, &key);
                if remaining == 0 {
                    remove_queue(state, &key);
                    ApplyOutcome::DeleteQueue { completed: true }
                } else {
                    ApplyOutcome::DeleteQueue { completed: false }
                }
            }
        }
        QueueCommand::PurgeTerminalBatch {
            tenant,
            queue,
            limit,
            now_ms: _,
        } => {
            let key = QueueKey {
                tenant,
                name: queue.clone(),
            };
            let mut removed = 0usize;
            let terminal = [
                JobStatus::Completed,
                JobStatus::Cancelled,
                JobStatus::Failed,
                JobStatus::Dlq,
            ];
            let ids: Vec<Ulid> = state
                .jobs
                .values()
                .filter(|j| j.tenant == key.tenant && j.queue == key.name)
                .filter(|j| terminal.contains(&j.status))
                .take(limit)
                .map(|j| j.id.clone())
                .collect();
            for id in ids {
                if let Some(job) = state.jobs.remove(&id) {
                    if let Some(counts) = state.counts.get_mut(&key) {
                        adjust_count(counts, job.status, -1);
                    }
                    removed += 1;
                }
            }
            let jobs_remaining = count_jobs(state, &key);
            if jobs_remaining == 0
                && state
                    .queues
                    .get(&key)
                    .is_some_and(|q| q.status == QueueLifecycle::Deleting)
            {
                remove_queue(state, &key);
            }
            ApplyOutcome::Purged {
                removed,
                jobs_remaining,
            }
        }
        QueueCommand::RegisterWorker {
            tenant,
            worker_id,
            name,
            queues,
            now_ms,
        } => {
            let now = ms_to_rfc3339(now_ms);
            let rec = WorkerRecord {
                id: worker_id.clone(),
                tenant,
                name,
                queues,
                last_seen_ms: now_ms,
                created_at: now.clone(),
                updated_at: now,
            };
            state.workers.insert(worker_id, rec.clone());
            ApplyOutcome::Workers(vec![rec])
        }
        QueueCommand::HeartbeatWorker {
            tenant,
            worker_id,
            now_ms,
        } => {
            let Some(w) = state.workers.get_mut(&worker_id) else {
                return Err(ApplyError::JobNotFound);
            };
            if w.tenant != tenant {
                return Err(ApplyError::JobNotFound);
            }
            w.last_seen_ms = now_ms;
            w.updated_at = ms_to_rfc3339(now_ms);
            ApplyOutcome::Workers(vec![w.clone()])
        }
        QueueCommand::ListWorkers { tenant } => {
            let workers: Vec<WorkerRecord> = state
                .workers
                .values()
                .filter(|w| w.tenant == tenant)
                .cloned()
                .collect();
            ApplyOutcome::Workers(workers)
        }
        QueueCommand::ListQueues { tenant } => {
            let mut out = Vec::new();
            for (key, cfg) in &state.queues {
                if key.tenant == tenant {
                    out.push((cfg.clone(), state.counts(key), key.name.clone()));
                }
            }
            out.sort_by(|a, b| a.2.cmp(&b.2));
            ApplyOutcome::Queues(out)
        }
        QueueCommand::GetQueueSummary { tenant, name } => {
            let key = QueueKey { tenant, name };
            let Some(cfg) = state.queues.get(&key).cloned() else {
                return Err(ApplyError::QueueNotFound);
            };
            let counts = state.counts(&key);
            ApplyOutcome::QueueSummary {
                config: cfg,
                counts,
                name: key.name,
            }
        }
        QueueCommand::ListDeletingQueues => {
            let mut out = Vec::new();
            for (key, cfg) in &state.queues {
                if cfg.status == QueueLifecycle::Deleting {
                    out.push((key.tenant, key.name.clone()));
                }
            }
            ApplyOutcome::DeletingQueues(out)
        }
        QueueCommand::TimerSnapshot => {
            let mut leases = Vec::new();
            let mut promotes = Vec::new();
            for job in state.jobs.values() {
                match job.status {
                    JobStatus::Running => {
                        let key = QueueKey {
                            tenant: job.tenant,
                            name: job.queue.clone(),
                        };
                        let visibility = state
                            .queues
                            .get(&key)
                            .map(|q| q.visibility_ms)
                            .unwrap_or(DEFAULT_VISIBILITY_MS);
                        let started = job
                            .started_at
                            .as_ref()
                            .and_then(|s| rfc3339_to_ms(s))
                            .unwrap_or(0);
                        leases.push((
                            job.id.clone(),
                            job.lease_token,
                            started.saturating_add(visibility),
                        ));
                    }
                    JobStatus::Scheduled => {
                        if let Some(at) = job.schedule_at.as_ref().and_then(|s| rfc3339_to_ms(s)) {
                            promotes.push((job.id.clone(), at));
                        }
                    }
                    _ => {}
                }
            }
            ApplyOutcome::Timers { leases, promotes }
        }
        QueueCommand::PromoteScheduled { job_id, now_ms } => {
            let key = {
                let Some(job) = state.jobs.get(&job_id) else {
                    return Err(ApplyError::JobNotFound);
                };
                if job.status != JobStatus::Scheduled {
                    return Err(ApplyError::InvalidTransition);
                }
                QueueKey {
                    tenant: job.tenant,
                    name: job.queue.clone(),
                }
            };
            transition_job(state, &key, &job_id, JobStatus::Pending);
            let job = state.jobs.get_mut(&job_id).expect("job");
            job.schedule_at = None;
            job.updated_at = ms_to_rfc3339(now_ms);
            let snapshot = job.clone();
            index_job(state, &snapshot, now_ms, &mut fx);
            fx.wake.push(key);
            ApplyOutcome::Ack
        }
    };
    Ok((outcome, fx))
}

fn default_nack_delay_ms(attempt: i32) -> u64 {
    let a = u64::try_from(attempt).unwrap_or(0);
    a.saturating_mul(a).saturating_mul(60_000)
}

fn assert_queue_active(state: &QueueState, key: &QueueKey) -> Result<(), ApplyError> {
    let Some(q) = state.queues.get(key) else {
        return Err(ApplyError::QueueNotFound);
    };
    if q.status == QueueLifecycle::Deleting {
        return Err(ApplyError::QueueDeleting);
    }
    Ok(())
}

fn count_active(state: &QueueState, key: &QueueKey) -> usize {
    state
        .jobs
        .values()
        .filter(|j| j.tenant == key.tenant && j.queue == key.name)
        .filter(|j| {
            matches!(
                j.status,
                JobStatus::Pending | JobStatus::Scheduled | JobStatus::Running
            )
        })
        .count()
}

fn count_jobs(state: &QueueState, key: &QueueKey) -> usize {
    state
        .jobs
        .values()
        .filter(|j| j.tenant == key.tenant && j.queue == key.name)
        .count()
}

fn force_cancel_active(
    state: &mut QueueState,
    key: &QueueKey,
    now_ms: u64,
    _fx: &mut ApplySideEffect,
) {
    let ids: Vec<Ulid> = state
        .jobs
        .values()
        .filter(|j| j.tenant == key.tenant && j.queue == key.name)
        .filter(|j| {
            matches!(
                j.status,
                JobStatus::Pending | JobStatus::Scheduled | JobStatus::Running
            )
        })
        .map(|j| j.id.clone())
        .collect();
    for job_id in ids {
        if let Some(job) = state.jobs.get(&job_id) {
            if matches!(job.status, JobStatus::Pending | JobStatus::Scheduled) {
                unindex_job(state, key, &job_id);
            }
        }
        transition_job(state, key, &job_id, JobStatus::Cancelled);
        if let Some(job) = state.jobs.get_mut(&job_id) {
            job.worker_id.clear();
            job.lease_token = 0;
            let now = ms_to_rfc3339(now_ms);
            job.terminal_at = Some(now.clone());
            job.updated_at = now;
        }
    }
}

fn remove_queue(state: &mut QueueState, key: &QueueKey) {
    state.queues.remove(key);
    state.ready.remove(key);
    state.counts.remove(key);
}

fn unindex_job(state: &mut QueueState, key: &QueueKey, job_id: &Ulid) {
    if let Some(ready) = state.ready.get_mut(key) {
        ready.retain(|(_, id)| id != job_id);
    }
}

fn ensure_queue(state: &mut QueueState, key: &QueueKey) {
    state.queues.entry(key.clone()).or_insert_with(|| {
        let mut cfg = QueueConfig::default();
        touch(&mut cfg);
        cfg
    });
    state.counts.entry(key.clone()).or_default();
}

fn is_claimable(job: &Job, now_ms: u64) -> bool {
    match job.status {
        JobStatus::Pending => job
            .schedule_at
            .as_ref()
            .map(|s| rfc3339_to_ms(s).unwrap_or(0) <= now_ms)
            .unwrap_or(true),
        JobStatus::Scheduled => job
            .schedule_at
            .as_ref()
            .map(|s| rfc3339_to_ms(s).unwrap_or(u64::MAX) <= now_ms)
            .unwrap_or(false),
        _ => false,
    }
}

fn index_job(state: &mut QueueState, job: &Job, now_ms: u64, fx: &mut ApplySideEffect) {
    let key = QueueKey {
        tenant: job.tenant,
        name: job.queue.clone(),
    };
    match job.status {
        JobStatus::Pending => {
            let visible = job
                .schedule_at
                .as_ref()
                .and_then(|s| rfc3339_to_ms(s))
                .unwrap_or(now_ms);
            state
                .ready
                .entry(key)
                .or_default()
                .insert((visible, job.id.clone()));
        }
        JobStatus::Scheduled => {
            if let Some(at) = job.schedule_at.as_ref().and_then(|s| rfc3339_to_ms(s)) {
                fx.promote_at.push((job.id.clone(), at));
            }
        }
        _ => {}
    }
}

fn transition_job(state: &mut QueueState, key: &QueueKey, job_id: &Ulid, new_status: JobStatus) {
    let Some(old) = state.jobs.get(job_id).map(|j| j.status) else {
        return;
    };
    if old == new_status {
        return;
    }
    let counts = state.counts.entry(key.clone()).or_default();
    adjust_count(counts, old, -1);
    adjust_count(counts, new_status, 1);
    if let Some(job) = state.jobs.get_mut(job_id) {
        job.status = new_status;
    }
}

fn bump_count(state: &mut QueueState, key: &QueueKey, status: JobStatus, delta: i64) {
    let counts = state.counts.entry(key.clone()).or_default();
    adjust_count(counts, status, delta);
}

fn adjust_count(counts: &mut JobCounts, status: JobStatus, delta: i64) {
    match status {
        JobStatus::Pending => counts.pending += delta,
        JobStatus::Scheduled => counts.scheduled += delta,
        JobStatus::Running => counts.running += delta,
        JobStatus::Completed => counts.completed += delta,
        JobStatus::Failed => counts.failed += delta,
        JobStatus::Cancelled => counts.cancelled += delta,
        JobStatus::Dlq => counts.dlq += delta,
    }
}

fn touch(cfg: &mut QueueConfig) {
    let now = now_rfc3339();
    cfg.updated_at = now;
}

fn now_rfc3339() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".into())
}

fn ms_to_rfc3339(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    let nanos = ((ms % 1000) * 1_000_000) as i32;
    let dt = OffsetDateTime::from_unix_timestamp(secs).unwrap_or(OffsetDateTime::UNIX_EPOCH)
        + time::Duration::nanoseconds(i64::from(nanos));
    dt.format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".into())
}

fn rfc3339_to_ms(s: &str) -> Option<u64> {
    let dt = OffsetDateTime::parse(s, &Rfc3339).ok()?;
    let ms = dt.unix_timestamp() as u64 * 1000 + (dt.nanosecond() / 1_000_000) as u64;
    Some(ms)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueueResponse {
    pub outcome: ApplyOutcome,
    pub side_effect: ApplySideEffect,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum QueueRaftResponse {
    Applied(QueueResponse),
    Rejected(ApplyError),
}

impl fmt::Display for QueueCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl fmt::Display for QueueRaftResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

pub struct QueueWrite {
    pub cmd: QueueCommand,
    pub reply: tokio::sync::oneshot::Sender<Result<QueueResponse, ApplyError>>,
}

#[derive(Clone)]
pub struct QueueStore {
    raft_tx: tokio::sync::mpsc::Sender<QueueWrite>,
    raft_proposals: Arc<std::sync::atomic::AtomicU64>,
    raft_log_syncs: Arc<std::sync::atomic::AtomicU64>,
}

impl QueueStore {
    pub fn from_parts(
        raft_tx: tokio::sync::mpsc::Sender<QueueWrite>,
        raft_proposals: Arc<std::sync::atomic::AtomicU64>,
        raft_log_syncs: Arc<std::sync::atomic::AtomicU64>,
    ) -> Self {
        Self {
            raft_tx,
            raft_proposals,
            raft_log_syncs,
        }
    }

    pub async fn apply(
        &self,
        cmd: QueueCommand,
    ) -> Result<(ApplyOutcome, ApplySideEffect), ApplyError> {
        self.raft_proposals
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.raft_tx
            .send(QueueWrite { cmd, reply: tx })
            .await
            .map_err(|_| ApplyError::Unavailable)?;
        let resp = rx.await.map_err(|_| ApplyError::Unavailable)??;
        Ok((resp.outcome, resp.side_effect))
    }

    pub fn metrics(&self) -> (u64, u64) {
        (
            self.raft_log_syncs
                .load(std::sync::atomic::Ordering::Relaxed),
            self.raft_proposals
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::UlidGenerator;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    fn replay(cmds: &[QueueCommand]) -> QueueState {
        let mut state = QueueState::new();
        for cmd in cmds {
            let _ = apply(&mut state, cmd.clone());
        }
        state
    }

    #[test]
    fn property_replay_identical_state() {
        let mut rng = StdRng::seed_from_u64(7);
        let mut gen = UlidGenerator::new();
        let mut cmds = Vec::new();
        let tenant = TenantId(99);
        let queue = "prop".to_string();
        cmds.push(QueueCommand::EnsureQueue {
            tenant,
            name: queue.clone(),
        });
        let mut now = 1_000u64;
        let mut job_ids = Vec::new();
        for _ in 0..80 {
            match rng.random_range(0..4) {
                0 => {
                    let id = gen.generate();
                    job_ids.push(id.clone());
                    cmds.push(QueueCommand::Enqueue {
                        tenant,
                        queue: queue.clone(),
                        job_id: id,
                        payload: serde_json::json!({}),
                        schedule_at_ms: None,
                        now_ms: now,
                    });
                }
                1 if !job_ids.is_empty() => {
                    cmds.push(QueueCommand::Claim {
                        tenant,
                        queue: queue.clone(),
                        worker_id: "w".into(),
                        batch: 1,
                        now_ms: now,
                    });
                }
                2 if !job_ids.is_empty() => {
                    let idx = rng.random_range(0..job_ids.len());
                    cmds.push(QueueCommand::LeaseExpired {
                        job_id: job_ids[idx].clone(),
                        lease_token: 1,
                        now_ms: now,
                    });
                }
                _ => {}
            }
            now += rng.random_range(1..50);
        }
        let a = replay(&cmds);
        let b = replay(&cmds);
        assert_eq!(a.jobs.len(), b.jobs.len());
        for (id, ja) in &a.jobs {
            let jb = b.jobs.get(id).unwrap();
            assert_eq!(ja.status, jb.status);
            assert_eq!(ja.attempt, jb.attempt);
        }
    }

    #[test]
    fn nack_to_dlq_after_max_attempts() {
        let mut state = QueueState::new();
        let tenant = TenantId(7);
        let queue = "dlq".to_string();
        apply(
            &mut state,
            QueueCommand::UpsertQueue {
                tenant,
                name: queue.clone(),
                max_attempts: Some(1),
                webhook_url: None,
                webhook_secret: None,
            },
        )
        .unwrap();
        let job_id = UlidGenerator::new().generate();
        apply(
            &mut state,
            QueueCommand::Enqueue {
                tenant,
                queue: queue.clone(),
                job_id: job_id.clone(),
                payload: serde_json::json!({}),
                schedule_at_ms: None,
                now_ms: 1,
            },
        )
        .unwrap();
        let (ApplyOutcome::Claimed(claimed), _) = apply(
            &mut state,
            QueueCommand::Claim {
                tenant,
                queue: queue.clone(),
                worker_id: "w".into(),
                batch: 1,
                now_ms: 2,
            },
        )
        .unwrap() else {
            panic!("claimed");
        };
        let token = claimed[0].lease_token;
        apply(
            &mut state,
            QueueCommand::Nack {
                tenant,
                queue,
                job_id,
                worker_id: "w".into(),
                lease_token: token,
                reason: "fail".into(),
                retry_delay_ms: Some(1),
                now_ms: 3,
            },
        )
        .unwrap();
        let job = state.jobs.values().next().expect("job");
        assert_eq!(job.status, JobStatus::Dlq);
    }

    #[test]
    fn webhook_outbox_survives_replay_and_commits() {
        let tenant = TenantId(3);
        let queue = "hooks".to_string();
        let job_id = UlidGenerator::new().generate();
        let mut cmds = vec![
            QueueCommand::UpsertQueue {
                tenant,
                name: queue.clone(),
                max_attempts: None,
                webhook_url: Some("http://127.0.0.1:9".into()),
                webhook_secret: Some("s".into()),
            },
            QueueCommand::Enqueue {
                tenant,
                queue: queue.clone(),
                job_id: job_id.clone(),
                payload: serde_json::json!({"k": 1}),
                schedule_at_ms: None,
                now_ms: 1,
            },
            QueueCommand::Claim {
                tenant,
                queue: queue.clone(),
                worker_id: "w".into(),
                batch: 1,
                now_ms: 2,
            },
        ];
        let mut state = QueueState::new();
        let mut token = 0u64;
        for cmd in &cmds {
            if let QueueCommand::Claim { .. } = cmd {
                let (ApplyOutcome::Claimed(claimed), _) = apply(&mut state, cmd.clone()).unwrap()
                else {
                    panic!("claim");
                };
                token = claimed[0].lease_token;
            } else {
                apply(&mut state, cmd.clone()).unwrap();
            }
        }
        cmds.push(QueueCommand::Ack {
            tenant,
            queue: queue.clone(),
            job_id: job_id.clone(),
            worker_id: "w".into(),
            lease_token: token,
            result: None,
            now_ms: 3,
        });
        let (_, fx) = apply(&mut state, cmds.last().unwrap().clone()).unwrap();
        assert_eq!(fx.webhook_wake, vec![job_id.clone()]);
        assert_eq!(state.webhook_outbox.len(), 1);
        let restored = replay(&cmds);
        assert_eq!(restored.webhook_outbox.len(), 1);
        apply(
            &mut state,
            QueueCommand::CommitWebhookDelivered {
                job_id: job_id.clone(),
            },
        )
        .unwrap();
        assert!(state.webhook_outbox.is_empty());
    }

    #[test]
    fn shard_routing_matches_frozen_table() {
        // Expected shard ids for K=8 were produced by an independent xxhash64
        // implementation (Python `xxhash`), not by the function under test.
        let golden: &[(TenantId, &str, usize)] = &[
            (TenantId(0), "jobs", 7),
            (TenantId(0), "emails", 7),
            (TenantId(1), "jobs", 1),
            (TenantId(1), "emails", 6),
            (TenantId(42), "orders", 0),
            (TenantId(42), "orders.high", 5),
            (TenantId(1000), "default", 1),
            (TenantId(-7), "weird-queue", 5),
            (TenantId(9223372036854775807), "q", 3),
            (TenantId(123456789), "image-processing", 5),
        ];
        for (tenant, queue, want) in golden {
            assert_eq!(
                queue_shard_id(*tenant, queue, 8),
                *want,
                "shard for ({tenant:?}, {queue})"
            );
        }
    }

    #[test]
    fn shard_routing_is_stable_and_bounded() {
        for k in [1usize, 2, 4, 8, 16] {
            for t in 0..50i64 {
                for q in ["a", "b", "orders", "q.high", "q.low"] {
                    let s = queue_shard_id(TenantId(t), q, k);
                    assert!(s < k, "shard {s} out of range for k={k}");
                    assert_eq!(s, queue_shard_id(TenantId(t), q, k), "unstable");
                }
            }
        }
        assert_eq!(queue_shard_id(TenantId(999), "whatever", 1), 0);
    }

    #[test]
    fn stale_lease_token_ack_rejected() {
        let mut state = QueueState::new();
        let tenant = TenantId(1);
        let queue = "q".to_string();
        let job_id = UlidGenerator::new().generate();
        apply(
            &mut state,
            QueueCommand::Enqueue {
                tenant,
                queue: queue.clone(),
                job_id: job_id.clone(),
                payload: serde_json::json!({}),
                schedule_at_ms: None,
                now_ms: 1,
            },
        )
        .unwrap();
        let (ApplyOutcome::Claimed(jobs), _) = apply(
            &mut state,
            QueueCommand::Claim {
                tenant,
                queue: queue.clone(),
                worker_id: "w".into(),
                batch: 1,
                now_ms: 2,
            },
        )
        .unwrap() else {
            panic!("claimed");
        };
        let token = jobs[0].lease_token;
        assert!(matches!(
            apply(
                &mut state,
                QueueCommand::Ack {
                    tenant,
                    queue,
                    job_id: job_id.clone(),
                    worker_id: "w".into(),
                    lease_token: token + 1,
                    result: None,
                    now_ms: 3,
                },
            ),
            Err(ApplyError::LeaseMismatch)
        ));
        assert!(matches!(
            apply(
                &mut state,
                QueueCommand::Nack {
                    tenant: TenantId(1),
                    queue: "q".into(),
                    job_id,
                    worker_id: "w".into(),
                    lease_token: token + 1,
                    reason: "fail".into(),
                    retry_delay_ms: None,
                    now_ms: 4,
                },
            ),
            Err(ApplyError::LeaseMismatch)
        ));
    }

    #[test]
    fn stale_token_and_token_zero_rejected_after_repull() {
        let mut state = QueueState::new();
        let tenant = TenantId(1);
        let queue = "q".to_string();
        let job_id = UlidGenerator::new().generate();
        apply(
            &mut state,
            QueueCommand::Enqueue {
                tenant,
                queue: queue.clone(),
                job_id: job_id.clone(),
                payload: serde_json::json!({}),
                schedule_at_ms: None,
                now_ms: 1,
            },
        )
        .unwrap();
        let (ApplyOutcome::Claimed(first), _) = apply(
            &mut state,
            QueueCommand::Claim {
                tenant,
                queue: queue.clone(),
                worker_id: "w".into(),
                batch: 1,
                now_ms: 2,
            },
        )
        .unwrap() else {
            panic!("claimed");
        };
        let old = first[0].lease_token;
        apply(
            &mut state,
            QueueCommand::LeaseExpired {
                job_id: job_id.clone(),
                lease_token: old,
                now_ms: 2 + DEFAULT_VISIBILITY_MS + 1,
            },
        )
        .unwrap();
        let (ApplyOutcome::Claimed(second), _) = apply(
            &mut state,
            QueueCommand::Claim {
                tenant,
                queue: queue.clone(),
                worker_id: "w".into(),
                batch: 1,
                now_ms: 2 + DEFAULT_VISIBILITY_MS + 2,
            },
        )
        .unwrap() else {
            panic!("reclaimed");
        };
        let new = second[0].lease_token;
        assert_ne!(old, new);
        assert!(matches!(
            apply(
                &mut state,
                QueueCommand::Ack {
                    tenant,
                    queue: queue.clone(),
                    job_id: job_id.clone(),
                    worker_id: "w".into(),
                    lease_token: old,
                    result: None,
                    now_ms: 2 + DEFAULT_VISIBILITY_MS + 3,
                },
            ),
            Err(ApplyError::LeaseMismatch)
        ));
        assert!(matches!(
            apply(
                &mut state,
                QueueCommand::Ack {
                    tenant,
                    queue: queue.clone(),
                    job_id: job_id.clone(),
                    worker_id: "w".into(),
                    lease_token: 0,
                    result: None,
                    now_ms: 2 + DEFAULT_VISIBILITY_MS + 3,
                },
            ),
            Err(ApplyError::LeaseMismatch)
        ));
        apply(
            &mut state,
            QueueCommand::Ack {
                tenant,
                queue,
                job_id,
                worker_id: "w".into(),
                lease_token: new,
                result: None,
                now_ms: 2 + DEFAULT_VISIBILITY_MS + 4,
            },
        )
        .unwrap();
    }

    #[test]
    fn token_zero_ack_is_rejected() {
        let mut state = QueueState::new();
        let tenant = TenantId(1);
        let queue = "q".to_string();
        let job_id = UlidGenerator::new().generate();
        apply(
            &mut state,
            QueueCommand::Enqueue {
                tenant,
                queue: queue.clone(),
                job_id: job_id.clone(),
                payload: serde_json::json!({}),
                schedule_at_ms: None,
                now_ms: 1,
            },
        )
        .unwrap();
        apply(
            &mut state,
            QueueCommand::Claim {
                tenant,
                queue: queue.clone(),
                worker_id: "w".into(),
                batch: 1,
                now_ms: 2,
            },
        )
        .unwrap();
        assert!(matches!(
            apply(
                &mut state,
                QueueCommand::Ack {
                    tenant,
                    queue: queue.clone(),
                    job_id: job_id.clone(),
                    worker_id: "other".into(),
                    lease_token: 0,
                    result: None,
                    now_ms: 3,
                },
            ),
            Err(ApplyError::WorkerMismatch)
        ));
        assert!(matches!(
            apply(
                &mut state,
                QueueCommand::Ack {
                    tenant,
                    queue,
                    job_id,
                    worker_id: "w".into(),
                    lease_token: 0,
                    result: None,
                    now_ms: 4,
                },
            ),
            Err(ApplyError::LeaseMismatch)
        ));
    }
}
