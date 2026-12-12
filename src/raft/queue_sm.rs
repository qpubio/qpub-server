//! Deterministic queue shard state machine (Group 1).

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::id::{ProjectId, Ulid};

pub const DEFAULT_VISIBILITY_MS: u64 = 30_000;
pub const DEFAULT_MAX_ATTEMPTS: i32 = 25;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QueueKey {
    pub project: ProjectId,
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueueConfig {
    pub visibility_ms: u64,
    pub max_attempts: i32,
    pub created_at: String,
    pub updated_at: String,
}

impl Default for QueueConfig {
    fn default() -> Self {
        let now = now_rfc3339();
        Self {
            visibility_ms: DEFAULT_VISIBILITY_MS,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            created_at: now.clone(),
            updated_at: now,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    pub id: Ulid,
    pub project: ProjectId,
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
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum QueueCommand {
    EnsureQueue {
        project: ProjectId,
        name: String,
    },
    Enqueue {
        project: ProjectId,
        queue: String,
        job_id: Ulid,
        payload: serde_json::Value,
        schedule_at_ms: Option<u64>,
        now_ms: u64,
    },
    Claim {
        project: ProjectId,
        queue: String,
        worker_id: String,
        batch: usize,
        now_ms: u64,
    },
    Ack {
        project: ProjectId,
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
        project: ProjectId,
        queue: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ApplyError {
    QueueNotFound,
    JobNotFound,
    InvalidTransition,
    WorkerMismatch,
    LeaseMismatch,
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
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ApplySideEffect {
    pub wake: Vec<QueueKey>,
    pub lease_deadlines: Vec<(Ulid, u64)>,
    pub promote_at: Vec<(Ulid, u64)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueueState {
    queues: HashMap<QueueKey, QueueConfig>,
    jobs: HashMap<Ulid, Job>,
    ready: HashMap<QueueKey, BTreeSet<(u64, Ulid)>>,
    counts: HashMap<QueueKey, JobCounts>,
    next_lease_token: u64,
}

impl QueueState {
    pub fn new() -> Self {
        Self {
            queues: HashMap::new(),
            jobs: HashMap::new(),
            ready: HashMap::new(),
            counts: HashMap::new(),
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
        QueueCommand::EnsureQueue { project, name } => {
            let key = QueueKey { project, name };
            let entry = state.queues.entry(key).or_insert_with(|| {
                let mut cfg = QueueConfig::default();
                touch(&mut cfg);
                cfg
            });
            ApplyOutcome::Queue(entry.clone())
        }
        QueueCommand::Enqueue {
            project,
            queue,
            job_id,
            payload,
            schedule_at_ms,
            now_ms,
        } => {
            let key = QueueKey {
                project,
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
                project,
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
            project,
            queue,
            worker_id,
            batch,
            now_ms,
        } => {
            let key = QueueKey {
                project,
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
                fx.lease_deadlines.push((job.id.clone(), lease_end));
                claimed.push(ClaimedJob {
                    job: job.clone(),
                    lease_token: token,
                });
            }
            ApplyOutcome::Claimed(claimed)
        }
        QueueCommand::Ack {
            project,
            queue,
            job_id,
            worker_id,
            lease_token,
            result,
            now_ms,
        } => {
            let key = QueueKey {
                project,
                name: queue,
            };
            {
                let Some(job) = state.jobs.get(&job_id) else {
                    return Err(ApplyError::JobNotFound);
                };
                if job.project != key.project || job.queue != key.name {
                    return Err(ApplyError::JobNotFound);
                }
                if job.status != JobStatus::Running {
                    return Err(ApplyError::InvalidTransition);
                }
                if job.worker_id != worker_id {
                    return Err(ApplyError::WorkerMismatch);
                }
                if job.lease_token != lease_token {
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
                    project: job.project,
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
        QueueCommand::GetCounts { project, queue } => {
            let key = QueueKey {
                project,
                name: queue,
            };
            ensure_queue(state, &key);
            ApplyOutcome::Counts(state.counts(&key))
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
                    project: job.project,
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
        project: job.project,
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
            .map_err(|_| ApplyError::InvalidTransition)?;
        let resp = rx.await.map_err(|_| ApplyError::InvalidTransition)??;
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
    use rand::{Rng, SeedableRng};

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
        let project = ProjectId(99);
        let queue = "prop".to_string();
        cmds.push(QueueCommand::EnsureQueue {
            project,
            name: queue.clone(),
        });
        let mut now = 1_000u64;
        let mut job_ids = Vec::new();
        for _ in 0..80 {
            match rng.gen_range(0..4) {
                0 => {
                    let id = gen.generate();
                    job_ids.push(id.clone());
                    cmds.push(QueueCommand::Enqueue {
                        project,
                        queue: queue.clone(),
                        job_id: id,
                        payload: serde_json::json!({}),
                        schedule_at_ms: None,
                        now_ms: now,
                    });
                }
                1 if !job_ids.is_empty() => {
                    cmds.push(QueueCommand::Claim {
                        project,
                        queue: queue.clone(),
                        worker_id: "w".into(),
                        batch: 1,
                        now_ms: now,
                    });
                }
                2 if !job_ids.is_empty() => {
                    let idx = rng.gen_range(0..job_ids.len());
                    cmds.push(QueueCommand::LeaseExpired {
                        job_id: job_ids[idx].clone(),
                        lease_token: 1,
                        now_ms: now,
                    });
                }
                _ => {}
            }
            now += rng.gen_range(1..50);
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
    fn stale_lease_token_ack_rejected() {
        let mut state = QueueState::new();
        let project = ProjectId(1);
        let queue = "q".to_string();
        let job_id = UlidGenerator::new().generate();
        apply(
            &mut state,
            QueueCommand::Enqueue {
                project,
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
                project,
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
                    project,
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
    }
}
