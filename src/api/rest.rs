//! Product REST API (`:8111`, `/v1`).

use std::time::Duration;

use axum::body::Bytes;
use axum::extract::Query;
use axum::extract::{Extension, Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{middleware, Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{health, AppState};
use crate::auth::{self, Permission};
use crate::id::{self, ProjectId};
use crate::raft::queue_sm::{ApplyError, Job, JobStatus, QueueConfig, QueueLifecycle};

pub fn router(state: AppState) -> Router {
    let api = Router::new()
        .route("/queue/{queue_name}", put(upsert_queue).get(get_queue))
        .route("/queue/{queue_name}/jobs", post(enqueue_job).get(list_jobs))
        .route(
            "/queue/{queue_name}/jobs/{job_id}",
            get(get_job).delete(cancel_job),
        )
        .route("/queue/{queue_name}/jobs/{job_id}/retry", post(retry_job))
        .route("/queue/{queue_name}/pull", post(pull_jobs))
        .route("/queue/{queue_name}/jobs/{job_id}/ack", post(ack_job))
        .route("/queue/{queue_name}/jobs/{job_id}/nack", post(nack_job))
        .route("/workers/register", post(register_worker))
        .route("/workers/heartbeat", post(heartbeat_worker))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_api_key,
        ))
        .with_state(state);
    Router::new().route("/health", get(health)).nest("/v1", api)
}

#[derive(Clone)]
struct Authed {
    project: ProjectId,
    permission: Permission,
}

async fn require_api_key(
    State(app): State<AppState>,
    mut request: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    match authenticate(&app, request.headers()) {
        Ok(authed) => {
            request.extensions_mut().insert(authed);
            next.run(request).await
        }
        Err(response) => response,
    }
}

fn authenticate(app: &AppState, headers: &HeaderMap) -> Result<Authed, Response> {
    let header = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .filter(|value| value.starts_with("Basic "));
    let parts = if let Some(header) = header {
        auth::parse_basic_authorization(header).map_err(|_| unauthorized())?
    } else {
        return Err(unauthorized());
    };
    let internal =
        id::parse_hash_id(&parts.public_id, app.cfg.hash_length).map_err(|_| unauthorized())?;
    let meta = app.meta.load();
    let Some(key) = meta.key(internal) else {
        return Err(unauthorized());
    };
    if key.secret != parts.secret {
        return Err(unauthorized());
    }
    Ok(Authed {
        project: key.tenant,
        permission: key.permission.clone(),
    })
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": "Invalid API key or token"})),
    )
        .into_response()
}

fn forbidden() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({"error": "Insufficient permissions"})),
    )
        .into_response()
}

#[derive(Deserialize, Default)]
struct UpsertQueueBody {
    #[serde(default)]
    max_attempts: Option<i32>,
    #[serde(default)]
    webhook_url: Option<String>,
    #[serde(default)]
    webhook_secret: Option<String>,
}

async fn upsert_queue(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path(queue_name): Path<String>,
    body: Bytes,
) -> Response {
    let resource = format!("queue:{queue_name}");
    if !authed.permission.allows_enqueue(&resource) {
        return forbidden();
    }
    let (max_attempts, webhook_url, webhook_secret) = if body.is_empty() || body.as_ref() == b"null"
    {
        (None, None, None)
    } else {
        match serde_json::from_slice::<UpsertQueueBody>(&body) {
            Ok(b) => (b.max_attempts, b.webhook_url, b.webhook_secret),
            Err(_) => return bad_request("Invalid request body"),
        }
    };
    match app
        .queues
        .upsert_queue(
            authed.project,
            &queue_name,
            max_attempts,
            webhook_url,
            webhook_secret,
        )
        .await
    {
        Ok(cfg) => Json(queue_json(&queue_name, &cfg)).into_response(),
        Err(_) => internal(),
    }
}

async fn get_queue(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path(queue_name): Path<String>,
) -> Response {
    match app.queues.ensure_queue(authed.project, &queue_name).await {
        Ok(cfg) => Json(queue_json(&queue_name, &cfg)).into_response(),
        Err(ApplyError::QueueNotFound) => not_found("Queue not found"),
        Err(_) => internal(),
    }
}

#[derive(Deserialize, Default)]
struct EnqueueBody {
    #[serde(default)]
    payload: Value,
}

async fn enqueue_job(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path(queue_name): Path<String>,
    Json(body): Json<EnqueueBody>,
) -> Response {
    let resource = format!("queue:{queue_name}");
    if !authed.permission.allows_enqueue(&resource) {
        return forbidden();
    }
    match app
        .queues
        .enqueue(authed.project, &queue_name, body.payload)
        .await
    {
        Ok(job) => (
            StatusCode::CREATED,
            Json(json!({"job_id": job.id.as_str(), "status": status_str(job.status)})),
        )
            .into_response(),
        Err(_) => internal(),
    }
}

#[derive(Deserialize)]
struct PullBody {
    worker_id: String,
    #[serde(default)]
    batch_size: usize,
    #[serde(default)]
    wait: String,
}

async fn pull_jobs(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path(queue_name): Path<String>,
    Json(body): Json<PullBody>,
) -> Response {
    let resource = format!("queue:{queue_name}");
    if !authed.permission.allows_dequeue(&resource) {
        return forbidden();
    }
    if body.worker_id.is_empty() {
        return bad_request("Invalid request body");
    }
    let wait = parse_duration(&body.wait).unwrap_or(Duration::from_secs(20));
    match app
        .queues
        .pull(
            authed.project,
            &queue_name,
            &body.worker_id,
            body.batch_size,
            wait,
        )
        .await
    {
        Ok(jobs) => Json(json!({
            "jobs": jobs.iter().map(job_dto).collect::<Vec<_>>(),
        }))
        .into_response(),
        Err(_) => internal(),
    }
}

#[derive(Deserialize)]
struct AckBody {
    worker_id: String,
    #[serde(default)]
    result: Option<Value>,
}

async fn ack_job(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path((queue_name, job_id)): Path<(String, String)>,
    Json(body): Json<AckBody>,
) -> Response {
    let resource = format!("queue:{queue_name}");
    if !authed.permission.allows_dequeue(&resource) {
        return forbidden();
    }
    if body.worker_id.is_empty() {
        return bad_request("Invalid request body");
    }
    let job_id = id::Ulid::from_encoded(job_id);
    match app
        .queues
        .ack(
            authed.project,
            &queue_name,
            job_id,
            &body.worker_id,
            body.result,
        )
        .await
    {
        Ok(()) => Json(json!({"status": "acknowledged"})).into_response(),
        Err(ApplyError::JobNotFound) => not_found("job not found"),
        Err(ApplyError::WorkerMismatch) => forbidden_job("worker mismatch"),
        Err(ApplyError::InvalidTransition) => conflict("invalid job transition"),
        Err(ApplyError::LeaseMismatch) => conflict("invalid job transition"),
        Err(_) => bad_request("invalid ack"),
    }
}

#[derive(Deserialize)]
struct NackBody {
    worker_id: String,
    #[serde(default)]
    reason: String,
    #[serde(default)]
    retry_delay: String,
}

async fn nack_job(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path((queue_name, job_id)): Path<(String, String)>,
    Json(body): Json<NackBody>,
) -> Response {
    let resource = format!("queue:{queue_name}");
    if !authed.permission.allows_dequeue(&resource) {
        return forbidden();
    }
    if body.worker_id.is_empty() {
        return bad_request("Invalid request body");
    }
    let job_id = id::Ulid::from_encoded(job_id);
    let retry_delay_ms = parse_duration(&body.retry_delay).map(|d| d.as_millis() as u64);
    match app
        .queues
        .nack(
            authed.project,
            &queue_name,
            job_id,
            &body.worker_id,
            &body.reason,
            retry_delay_ms,
        )
        .await
    {
        Ok(()) => Json(json!({"status": "nacked"})).into_response(),
        Err(ApplyError::JobNotFound) => not_found("job not found"),
        Err(ApplyError::InvalidTransition) => conflict("invalid job transition"),
        Err(ApplyError::WorkerMismatch) => forbidden_job("worker mismatch"),
        Err(ApplyError::LeaseMismatch) => conflict("invalid job transition"),
        Err(_) => bad_request("invalid nack"),
    }
}

async fn cancel_job(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path((queue_name, job_id)): Path<(String, String)>,
) -> Response {
    let resource = format!("queue:{queue_name}");
    if !authed.permission.allows_enqueue(&resource) {
        return forbidden();
    }
    let job_id = id::Ulid::from_encoded(job_id);
    match app.queues.cancel(authed.project, &queue_name, job_id).await {
        Ok(job) => Json(job_dto(&job)).into_response(),
        Err(ApplyError::JobNotFound) => not_found("Job not found"),
        Err(ApplyError::InvalidTransition) => bad_request("invalid transition"),
        Err(_) => internal(),
    }
}

async fn retry_job(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path((queue_name, job_id)): Path<(String, String)>,
) -> Response {
    let resource = format!("queue:{queue_name}");
    if !authed.permission.allows_enqueue(&resource) {
        return forbidden();
    }
    let job_id = id::Ulid::from_encoded(job_id);
    match app
        .queues
        .retry_job(authed.project, &queue_name, job_id)
        .await
    {
        Ok(job) => Json(job_dto(&job)).into_response(),
        Err(ApplyError::JobNotFound) => not_found("Job not found"),
        Err(ApplyError::InvalidTransition) => bad_request("invalid transition"),
        Err(_) => internal(),
    }
}

async fn get_job(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path((queue_name, job_id)): Path<(String, String)>,
) -> Response {
    let resource = format!("queue:{queue_name}");
    if !authed.permission.allows_enqueue(&resource) {
        return forbidden();
    }
    let job_id = id::Ulid::from_encoded(job_id);
    match app
        .queues
        .get_job(authed.project, &queue_name, job_id)
        .await
    {
        Ok(job) => Json(job_dto(&job)).into_response(),
        Err(ApplyError::JobNotFound) => not_found("Job not found"),
        Err(_) => internal(),
    }
}

#[derive(Deserialize, Default)]
struct ListJobsQuery {
    #[serde(default)]
    status: String,
}

async fn list_jobs(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path(queue_name): Path<String>,
    Query(q): Query<ListJobsQuery>,
) -> Response {
    let resource = format!("queue:{queue_name}");
    if !authed.permission.allows_enqueue(&resource) {
        return forbidden();
    }
    let status = if q.status.is_empty() {
        None
    } else {
        Some(parse_status(&q.status))
    };
    match app
        .queues
        .list_jobs(authed.project, &queue_name, status, 100, 0)
        .await
    {
        Ok(jobs) => Json(json!({
            "jobs": jobs.iter().map(job_dto).collect::<Vec<_>>(),
        }))
        .into_response(),
        Err(_) => internal(),
    }
}

#[derive(Deserialize)]
struct RegisterWorkerBody {
    name: String,
    #[serde(default)]
    queues: Vec<String>,
}

async fn register_worker(
    State(app): State<AppState>,
    Extension(_authed): Extension<Authed>,
    Json(body): Json<RegisterWorkerBody>,
) -> Response {
    if body.name.is_empty() {
        return bad_request("Invalid request body");
    }
    match app
        .queues
        .register_worker(_authed.project, &body.name, body.queues)
        .await
    {
        Ok(w) => (
            StatusCode::CREATED,
            Json(json!({
                "id": w.id.as_str(),
                "project_id": id::project_public_id(w.project, app.cfg.hash_length).as_str(),
                "name": w.name,
                "queues": w.queues,
                "last_seen_at": ms_to_rfc3339(w.last_seen_ms),
                "stale": false,
                "created_at": w.created_at,
                "updated_at": w.updated_at,
            })),
        )
            .into_response(),
        Err(_) => internal(),
    }
}

#[derive(Deserialize)]
struct HeartbeatBody {
    worker_id: String,
}

async fn heartbeat_worker(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Json(body): Json<HeartbeatBody>,
) -> Response {
    if body.worker_id.is_empty() {
        return bad_request("Invalid request body");
    }
    let wid = id::Ulid::from_encoded(body.worker_id);
    match app.queues.heartbeat_worker(authed.project, wid).await {
        Ok(w) => Json(json!({
            "id": w.id.as_str(),
            "project_id": id::project_public_id(w.project, app.cfg.hash_length).as_str(),
            "name": w.name,
            "queues": w.queues,
            "last_seen_at": ms_to_rfc3339(w.last_seen_ms),
            "stale": false,
            "created_at": w.created_at,
            "updated_at": w.updated_at,
        }))
        .into_response(),
        Err(ApplyError::JobNotFound) => not_found("Worker not found"),
        Err(_) => internal(),
    }
}

fn parse_status(raw: &str) -> JobStatus {
    match raw {
        "scheduled" => JobStatus::Scheduled,
        "running" => JobStatus::Running,
        "completed" => JobStatus::Completed,
        "failed" => JobStatus::Failed,
        "cancelled" => JobStatus::Cancelled,
        "dlq" => JobStatus::Dlq,
        _ => JobStatus::Pending,
    }
}

fn ms_to_rfc3339(ms: u64) -> String {
    use time::format_description::well_known::Rfc3339;
    use time::OffsetDateTime;
    let secs = (ms / 1000) as i64;
    let nanos = ((ms % 1000) * 1_000_000) as i32;
    let dt = OffsetDateTime::from_unix_timestamp(secs).unwrap_or(OffsetDateTime::UNIX_EPOCH)
        + time::Duration::nanoseconds(i64::from(nanos));
    dt.format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".into())
}

fn job_dto(job: &Job) -> Value {
    json!({
        "id": job.id.as_str(),
        "queue_name": job.queue,
        "status": status_str(job.status),
        "payload": job.payload,
        "result": job.result,
        "attempt": job.attempt,
        "max_attempts": job.max_attempts,
        "schedule_at": job.schedule_at,
        "started_at": job.started_at,
        "completed_at": job.completed_at,
        "terminal_at": job.terminal_at,
        "worker_id": job.worker_id,
        "error_message": job.error_message,
        "created_at": job.created_at,
        "updated_at": job.updated_at,
    })
}

fn queue_json(name: &str, cfg: &QueueConfig) -> Value {
    json!({
        "name": name,
        "status": queue_status_str(&cfg.status),
        "execution_profile": "external",
        "visibility_timeout": format!("{}s", cfg.visibility_ms / 1000),
        "max_attempts": cfg.max_attempts,
        "retention": "168h0m0s",
        "max_payload_bytes": 1_048_576,
        "webhook_url": cfg.webhook_url,
        "created_at": cfg.created_at,
        "updated_at": cfg.updated_at,
    })
}

fn queue_status_str(status: &QueueLifecycle) -> &'static str {
    match status {
        QueueLifecycle::Active => "active",
        QueueLifecycle::Deleting => "deleting",
    }
}

fn status_str(status: JobStatus) -> &'static str {
    match status {
        JobStatus::Pending => "pending",
        JobStatus::Scheduled => "scheduled",
        JobStatus::Running => "running",
        JobStatus::Completed => "completed",
        JobStatus::Failed => "failed",
        JobStatus::Cancelled => "cancelled",
        JobStatus::Dlq => "dlq",
    }
}

fn parse_duration(raw: &str) -> Option<Duration> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    if let Some(s) = raw.strip_suffix("ms") {
        if let Ok(ms) = s.parse::<u64>() {
            return Some(Duration::from_millis(ms));
        }
    }
    if let Some(s) = raw.strip_suffix('s') {
        if !raw.contains('m') {
            if let Ok(secs) = s.parse::<u64>() {
                return Some(Duration::from_secs(secs));
            }
        }
    }
    None
}

fn bad_request(msg: &str) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error": msg}))).into_response()
}

fn not_found(msg: &str) -> Response {
    (StatusCode::NOT_FOUND, Json(json!({"error": msg}))).into_response()
}

fn conflict(msg: &str) -> Response {
    (StatusCode::CONFLICT, Json(json!({"error": msg}))).into_response()
}

fn forbidden_job(msg: &str) -> Response {
    (StatusCode::FORBIDDEN, Json(json!({"error": msg}))).into_response()
}

fn internal() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({"error": "internal error"})),
    )
        .into_response()
}
