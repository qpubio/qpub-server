//! Product REST API (`:8111`, `/v1`).

use std::time::Duration;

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
use crate::raft::queue_sm::{ApplyError, Job, JobStatus, QueueConfig};

pub fn router(state: AppState) -> Router {
    let api = Router::new()
        .route("/queue/{queue_name}", put(upsert_queue).get(get_queue))
        .route("/queue/{queue_name}/jobs", post(enqueue_job))
        .route("/queue/{queue_name}/pull", post(pull_jobs))
        .route("/queue/{queue_name}/jobs/{job_id}/ack", post(ack_job))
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

async fn upsert_queue(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path(queue_name): Path<String>,
) -> Response {
    let resource = format!("queue:{queue_name}");
    if !authed.permission.allows_enqueue(&resource) {
        return forbidden();
    }
    match app.queues.ensure_queue(authed.project, &queue_name).await {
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
        "created_at": job.created_at,
        "updated_at": job.updated_at,
    })
}

fn queue_json(name: &str, cfg: &QueueConfig) -> Value {
    json!({
        "name": name,
        "status": "active",
        "execution_profile": "external",
        "visibility_timeout": format!("{}s", cfg.visibility_ms / 1000),
        "max_attempts": cfg.max_attempts,
        "retention": "168h0m0s",
        "max_payload_bytes": 1_048_576,
        "webhook_url": "",
        "created_at": cfg.created_at,
        "updated_at": cfg.updated_at,
    })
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
