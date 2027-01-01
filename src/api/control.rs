use axum::extract::{Path, Query, Request, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::Json;
use axum::{middleware, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::auth::{self, Permission};
use crate::id::{self, TenantId};
use crate::raft::meta_sm::{self, ApplyError, ApplyOutcome, KeyStatus, MetaCommand, MetaStore};
use crate::raft::queue_sm::{self, ApplyError as QueueError, Job, JobStatus, QueueLifecycle};

use super::{health, AppState};

pub fn router(state: AppState) -> Router {
    let api = Router::new()
        .route("/tenants", get(list_tenants).post(create_tenant))
        .route("/tenants/{id}", get(get_tenant).delete(delete_tenant))
        .route("/tenants/{id}/queues", get(list_queues))
        .route(
            "/tenants/{id}/queues/{queue_name}",
            get(get_queue).delete(delete_queue),
        )
        .route(
            "/tenants/{id}/queues/{queue_name}/jobs",
            get(list_control_jobs),
        )
        .route(
            "/tenants/{id}/queues/{queue_name}/jobs/{job_id}",
            get(get_control_job).delete(cancel_control_job),
        )
        .route(
            "/tenants/{id}/queues/{queue_name}/jobs/{job_id}/retry",
            post(retry_control_job),
        )
        .route("/tenants/{id}/workers", get(list_workers))
        .route("/tenants/{id}/limits", get(get_limits).put(set_limits))
        .route("/tenants/{id}/keys", get(list_keys).post(create_key))
        .route(
            "/tenants/{id}/keys/{key_id}",
            put(update_key).delete(delete_key),
        )
        .route("/tenants/{id}/stats", get(get_stats))
        .route("/tenants/{id}/connections", get(list_connections))
        .route("/tenants/{id}/channels", get(list_channels))
        .route("/stats/harvest", post(harvest_stats))
        .route(
            "/tenants/{id}/queues/{queue_name}/jobs/counts",
            get(get_job_counts),
        )
        .route("/metrics", get(get_metrics))
        .route("/server", get(get_server))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_control_token,
        ))
        .with_state(state);
    Router::new()
        .route("/health", get(health))
        .nest("/control/v1", api)
}

async fn require_control_token(
    State(app): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if app.cfg.control_token.is_empty() {
        return next.run(request).await;
    }
    let presented = control_token(request.headers(), &app.cfg.control_token);
    if presented {
        next.run(request).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response()
    }
}

fn control_token(headers: &HeaderMap, expected: &str) -> bool {
    if let Some(value) = headers.get("x-control-token").and_then(|v| v.to_str().ok()) {
        return value == expected;
    }
    let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    value
        .strip_prefix("Bearer ")
        .is_some_and(|token| token == expected)
}

#[derive(Deserialize)]
struct CreateTenantBody {
    id: FlexibleId,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum FlexibleId {
    Int(i64),
    Str(String),
}

#[derive(Deserialize)]
struct LimitsBody {
    inbound_per_second: i64,
    outbound_per_second: i64,
}

#[derive(Deserialize)]
struct CreateKeyBody {
    name: String,
    #[serde(default)]
    permission: Option<Value>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    expires_at: Option<String>,
}

#[derive(Serialize)]
struct TenantCreated {
    id: i64,
    created_at: String,
}

#[derive(Serialize)]
struct TenantView {
    id: i64,
    status: String,
    created_at: String,
}

#[derive(Serialize)]
struct LimitsView {
    tenant_id: i64,
    inbound_per_second: i64,
    outbound_per_second: i64,
    updated_at: String,
}

#[derive(Serialize)]
struct KeyView {
    id: String,
    tenant_id: i64,
    name: String,
    secret_key: String,
    permission: Value,
    status: String,
    expires_at: Option<String>,
    created_at: String,
}

#[derive(Serialize)]
struct StatsView {
    tenant_id: i64,
    instance_id: String,
    stats: std::collections::BTreeMap<String, i64>,
    collected_at: String,
}

async fn create_tenant(
    State(app): State<AppState>,
    Json(body): Json<CreateTenantBody>,
) -> Response {
    let id = match resolve_create_id(&app, body.id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match app.meta.apply(MetaCommand::CreateTenant { id }).await {
        Ok(ApplyOutcome::Tenant(tenant)) => (
            StatusCode::CREATED,
            Json(TenantCreated {
                id: tenant.id.0,
                created_at: tenant.created_at,
            }),
        )
            .into_response(),
        Ok(_) => internal(),
        Err(ApplyError::InvalidTenant) => bad_request("invalid tenant id"),
        Err(ApplyError::Unavailable) => unavailable(),
        Err(_) => internal(),
    }
}

async fn get_tenant(State(app): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    Json(TenantView {
        id: tenant.id.0,
        status: tenant.status,
        created_at: tenant.created_at,
    })
    .into_response()
}

async fn get_limits(State(app): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tenant) = resolve_tenant(&app.meta, &id) else {
        return bad_request("invalid tenant id");
    };
    let meta = app.meta.load();
    let (inbound, outbound, updated_at) = match meta.limits(tenant) {
        Some(limits) => (
            limits.inbound_per_second,
            limits.outbound_per_second,
            limits.updated_at.clone(),
        ),
        None => (-1, -1, "0001-01-01T00:00:00Z".to_string()),
    };
    Json(LimitsView {
        tenant_id: tenant.0,
        inbound_per_second: inbound,
        outbound_per_second: outbound,
        updated_at,
    })
    .into_response()
}

async fn set_limits(
    State(app): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<LimitsBody>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    match app
        .meta
        .apply(MetaCommand::SetLimits {
            id: tenant.id,
            inbound_per_second: body.inbound_per_second,
            outbound_per_second: body.outbound_per_second,
        })
        .await
    {
        Ok(ApplyOutcome::Limits(limits)) => Json(LimitsView {
            tenant_id: tenant.id.0,
            inbound_per_second: limits.inbound_per_second,
            outbound_per_second: limits.outbound_per_second,
            updated_at: limits.updated_at,
        })
        .into_response(),
        Ok(_) => internal(),
        Err(ApplyError::UnknownTenant) => not_found("tenant not found"),
        Err(ApplyError::Unavailable) => unavailable(),
        Err(_) => internal(),
    }
}

async fn create_key(
    State(app): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<CreateKeyBody>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    if body.name.trim().is_empty() {
        return bad_request("name is required");
    }
    let permission = match permission_of(body.permission) {
        Ok(permission) => permission,
        Err(response) => return response,
    };
    let expires_at = match body.expires_at.as_deref() {
        None => None,
        Some(raw) => match canonical_rfc3339(raw) {
            Ok(value) => Some(value),
            Err(response) => return response,
        },
    };
    let secret = meta_sm::generate_api_secret(64);
    match app
        .meta
        .apply(MetaCommand::CreateKey {
            tenant: tenant.id,
            name: body.name,
            secret,
            permission,
            status: KeyStatus::parse(body.status.as_deref()),
            expires_at,
        })
        .await
    {
        Ok(ApplyOutcome::Key(key)) => (
            StatusCode::CREATED,
            Json(KeyView {
                id: key.public_id.as_str().to_string(),
                tenant_id: tenant.id.0,
                name: key.name,
                secret_key: key.secret,
                permission: key.permission.to_json(),
                status: key.status.as_str().to_string(),
                expires_at: key.expires_at,
                created_at: key.created_at,
            }),
        )
            .into_response(),
        Ok(_) => internal(),
        Err(ApplyError::InvalidName) => bad_request("name is required"),
        Err(ApplyError::UnknownTenant) => not_found("tenant not found"),
        Err(ApplyError::Unavailable) => unavailable(),
        Err(_) => internal(),
    }
}

#[derive(Deserialize)]
struct PageQuery {
    #[serde(default = "default_page")]
    page: usize,
    #[serde(default = "default_per_page")]
    per_page: usize,
}

fn default_page() -> usize {
    1
}

fn default_per_page() -> usize {
    10
}

#[derive(Serialize)]
struct PaginationView {
    total: usize,
    per_page: usize,
    current_page: usize,
    last_page: usize,
}

#[derive(Serialize)]
struct TenantListView {
    tenants: Vec<TenantView>,
    pagination: PaginationView,
}

#[derive(Serialize)]
struct KeyListView {
    keys: Vec<KeyView>,
}

async fn list_tenants(State(app): State<AppState>, Query(q): Query<PageQuery>) -> Response {
    let page = q.page.max(1);
    let per_page = q.per_page.clamp(1, 100);
    let snap = app.meta.load();
    let mut tenants: Vec<_> = snap.list_tenants();
    tenants.sort_by_key(|t| t.id.0);
    let total = tenants.len();
    let start = (page - 1) * per_page;
    let slice = tenants
        .into_iter()
        .skip(start)
        .take(per_page)
        .collect::<Vec<_>>();
    let last_page = if total == 0 {
        0
    } else {
        total.div_ceil(per_page)
    };
    Json(TenantListView {
        tenants: slice
            .into_iter()
            .map(|t| TenantView {
                id: t.id.0,
                status: t.status,
                created_at: t.created_at,
            })
            .collect(),
        pagination: PaginationView {
            total,
            per_page,
            current_page: page,
            last_page,
        },
    })
    .into_response()
}

async fn list_keys(State(app): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tenant) = resolve_tenant(&app.meta, &id) else {
        return bad_request("invalid tenant id");
    };
    let snap = app.meta.load();
    let keys = snap.keys_for_tenant(tenant);
    Json(KeyListView {
        keys: keys
            .into_iter()
            .map(|key| KeyView {
                id: key.public_id.as_str().to_string(),
                tenant_id: tenant.0,
                name: key.name,
                secret_key: key.secret,
                permission: key.permission.to_json(),
                status: key.status.as_str().to_string(),
                expires_at: key.expires_at,
                created_at: key.created_at,
            })
            .collect(),
    })
    .into_response()
}

#[derive(Deserialize)]
struct UpdateKeyBody {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    permission: Option<Value>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    expires_at: Option<Option<String>>,
}

async fn update_key(
    State(app): State<AppState>,
    Path((id, key_id)): Path<(String, String)>,
    Json(body): Json<UpdateKeyBody>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    let snap = app.meta.load();
    let Some(key) = snap.key_by_public(&key_id) else {
        return not_found("api key not found");
    };
    if key.tenant != tenant.id {
        return not_found("api key not found");
    }
    let permission = match body.permission {
        None => None,
        Some(value) => match permission_of(Some(value)) {
            Ok(p) => Some(p),
            Err(response) => return response,
        },
    };
    if let Some(Some(ref raw)) = body.expires_at {
        if let Err(response) = canonical_rfc3339(raw) {
            return response;
        }
    }
    let status = body.status.as_deref().map(|s| KeyStatus::parse(Some(s)));
    match app
        .meta
        .apply(MetaCommand::UpdateKey {
            tenant: tenant.id,
            internal_id: key.internal_id,
            name: body.name,
            permission,
            status,
            expires_at: body.expires_at,
        })
        .await
    {
        Ok(ApplyOutcome::Key(key)) => Json(KeyView {
            id: key.public_id.as_str().to_string(),
            tenant_id: tenant.id.0,
            name: key.name,
            secret_key: key.secret,
            permission: key.permission.to_json(),
            status: key.status.as_str().to_string(),
            expires_at: key.expires_at,
            created_at: key.created_at,
        })
        .into_response(),
        Ok(_) => internal(),
        Err(ApplyError::InvalidName) => bad_request("name is required"),
        Err(ApplyError::UnknownKey) => not_found("api key not found"),
        Err(ApplyError::UnknownTenant) => not_found("tenant not found"),
        Err(ApplyError::Unavailable) => unavailable(),
        Err(_) => internal(),
    }
}

async fn delete_key(
    State(app): State<AppState>,
    Path((id, key_id)): Path<(String, String)>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    let snap = app.meta.load();
    let Some(key) = snap.key_by_public(&key_id) else {
        return not_found("api key not found");
    };
    if key.tenant != tenant.id {
        return not_found("api key not found");
    }
    match app
        .meta
        .apply(MetaCommand::DeleteKey {
            tenant: tenant.id,
            internal_id: key.internal_id,
        })
        .await
    {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(ApplyError::UnknownKey) => not_found("api key not found"),
        Err(ApplyError::UnknownTenant) => not_found("tenant not found"),
        Err(ApplyError::Unavailable) => unavailable(),
        Err(_) => internal(),
    }
}

async fn delete_tenant(State(app): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    match app
        .meta
        .apply(MetaCommand::MarkTenantDeleting { id: tenant.id })
        .await
    {
        Ok(ApplyOutcome::Tenant(_)) => (
            StatusCode::ACCEPTED,
            Json(json!({
                "status": "deleting",
                "tenant_id": tenant.id.0,
            })),
        )
            .into_response(),
        Ok(_) => internal(),
        Err(ApplyError::UnknownTenant) => not_found("tenant not found"),
        Err(ApplyError::Unavailable) => unavailable(),
        Err(_) => internal(),
    }
}

#[derive(Deserialize, Default)]
struct ForceQuery {
    #[serde(default)]
    force: String,
}

async fn delete_queue(
    State(app): State<AppState>,
    Path((id, queue_name)): Path<(String, String)>,
    Query(q): Query<ForceQuery>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    let force = q.force == "true";
    match app.queues.delete_queue(tenant.id, &queue_name, force).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => (
            StatusCode::ACCEPTED,
            Json(json!({"status": "deleting", "queue_name": queue_name})),
        )
            .into_response(),
        Err(QueueError::QueueNotFound) => not_found("queue not found"),
        Err(QueueError::ActiveJobs) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "queue has active jobs; use force=true to delete"})),
        )
            .into_response(),
        Err(QueueError::Unavailable) => queue_unavailable(),
        Err(_) => internal(),
    }
}

async fn list_queues(State(app): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    match app.queues.list_queues(tenant.id).await {
        Ok(rows) => {
            let queues: Vec<Value> = rows
                .into_iter()
                .map(|(cfg, counts, name)| {
                    json!({
                        "name": name,
                        "status": queue_lifecycle_str(&cfg.status),
                        "execution_profile": "external",
                        "visibility_timeout": format!("{}s", cfg.visibility_ms / 1000),
                        "max_attempts": cfg.max_attempts,
                        "retention": "168h0m0s",
                        "max_payload_bytes": 1_048_576,
                        "webhook_url": cfg.webhook_url,
                        "created_at": cfg.created_at,
                        "updated_at": cfg.updated_at,
                        "counts": job_counts_json(&counts),
                    })
                })
                .collect();
            Json(json!({"queues": queues})).into_response()
        }
        Err(QueueError::Unavailable) => queue_unavailable(),
        Err(_) => internal(),
    }
}

async fn get_queue(
    State(app): State<AppState>,
    Path((id, queue_name)): Path<(String, String)>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    match app.queues.get_queue_summary(tenant.id, &queue_name).await {
        Ok((cfg, counts)) => Json(json!({
            "name": queue_name,
            "status": queue_lifecycle_str(&cfg.status),
            "execution_profile": "external",
            "visibility_timeout": format!("{}s", cfg.visibility_ms / 1000),
            "max_attempts": cfg.max_attempts,
            "retention": "168h0m0s",
            "max_payload_bytes": 1_048_576,
            "webhook_url": cfg.webhook_url,
            "created_at": cfg.created_at,
            "updated_at": cfg.updated_at,
            "counts": job_counts_json(&counts),
        }))
        .into_response(),
        Err(QueueError::QueueNotFound) => not_found("queue not found"),
        Err(QueueError::Unavailable) => queue_unavailable(),
        Err(_) => internal(),
    }
}

#[derive(Deserialize, Default)]
struct JobsQuery {
    #[serde(default)]
    status: String,
    #[serde(default)]
    limit: usize,
    #[serde(default)]
    offset: usize,
}

async fn list_control_jobs(
    State(app): State<AppState>,
    Path((id, queue_name)): Path<(String, String)>,
    Query(q): Query<JobsQuery>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    let status = if q.status.is_empty() {
        None
    } else {
        Some(parse_job_status(&q.status))
    };
    let limit = if q.limit == 0 { 100 } else { q.limit.min(100) };
    match app
        .queues
        .list_jobs(tenant.id, &queue_name, status, limit, q.offset)
        .await
    {
        Ok(jobs) => Json(json!({
            "jobs": jobs.iter().map(control_job_json).collect::<Vec<_>>(),
        }))
        .into_response(),
        Err(QueueError::Unavailable) => queue_unavailable(),
        Err(_) => internal(),
    }
}

async fn get_control_job(
    State(app): State<AppState>,
    Path((id, queue_name, job_id)): Path<(String, String, String)>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    let job_id = id::Ulid::from_encoded(job_id);
    match app.queues.get_job(tenant.id, &queue_name, job_id).await {
        Ok(job) => Json(control_job_json(&job)).into_response(),
        Err(QueueError::JobNotFound) => not_found("Job not found"),
        Err(QueueError::Unavailable) => queue_unavailable(),
        Err(_) => internal(),
    }
}

async fn cancel_control_job(
    State(app): State<AppState>,
    Path((id, queue_name, job_id)): Path<(String, String, String)>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    let job_id = id::Ulid::from_encoded(job_id);
    match app.queues.cancel(tenant.id, &queue_name, job_id).await {
        Ok(job) => Json(control_job_json(&job)).into_response(),
        Err(QueueError::JobNotFound) => not_found("Job not found"),
        Err(QueueError::InvalidTransition) => bad_request("invalid transition"),
        Err(QueueError::Unavailable) => queue_unavailable(),
        Err(_) => internal(),
    }
}

async fn retry_control_job(
    State(app): State<AppState>,
    Path((id, queue_name, job_id)): Path<(String, String, String)>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    let job_id = id::Ulid::from_encoded(job_id);
    match app.queues.retry_job(tenant.id, &queue_name, job_id).await {
        Ok(job) => Json(control_job_json(&job)).into_response(),
        Err(QueueError::JobNotFound) => not_found("Job not found"),
        Err(QueueError::InvalidTransition) => bad_request("invalid transition"),
        Err(QueueError::Unavailable) => queue_unavailable(),
        Err(_) => internal(),
    }
}

async fn list_workers(State(app): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    match app.queues.list_workers(tenant.id).await {
        Ok(workers) => {
            let out: Vec<Value> = workers
                .into_iter()
                .map(|w| {
                    json!({
                        "id": w.id.as_str(),
                        "tenant_id": tenant.id.0,
                        "name": w.name,
                        "queues": w.queues,
                        "last_seen_at": ms_to_rfc3339(w.last_seen_ms),
                        "stale": false,
                        "created_at": w.created_at,
                        "updated_at": w.updated_at,
                    })
                })
                .collect();
            Json(json!({"workers": out})).into_response()
        }
        Err(QueueError::Unavailable) => queue_unavailable(),
        Err(_) => internal(),
    }
}

fn job_counts_json(counts: &queue_sm::JobCounts) -> Value {
    json!({
        "pending": counts.pending,
        "scheduled": counts.scheduled,
        "running": counts.running,
        "completed": counts.completed,
        "failed": counts.failed,
        "cancelled": counts.cancelled,
        "dlq": counts.dlq,
    })
}

fn control_job_json(job: &Job) -> Value {
    json!({
        "id": job.id.as_str(),
        "queue_name": job.queue,
        "status": job_status_str(job.status),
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

fn job_status_str(s: JobStatus) -> &'static str {
    match s {
        JobStatus::Pending => "pending",
        JobStatus::Scheduled => "scheduled",
        JobStatus::Running => "running",
        JobStatus::Completed => "completed",
        JobStatus::Failed => "failed",
        JobStatus::Cancelled => "cancelled",
        JobStatus::Dlq => "dlq",
    }
}

fn queue_lifecycle_str(s: &QueueLifecycle) -> &'static str {
    match s {
        QueueLifecycle::Active => "active",
        QueueLifecycle::Deleting => "deleting",
    }
}

fn parse_job_status(raw: &str) -> JobStatus {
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
    let secs = (ms / 1000) as i64;
    let nanos = ((ms % 1000) * 1_000_000) as i32;
    let dt = OffsetDateTime::from_unix_timestamp(secs).unwrap_or(OffsetDateTime::UNIX_EPOCH)
        + time::Duration::nanoseconds(i64::from(nanos));
    dt.format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".into())
}

async fn get_job_counts(
    State(app): State<AppState>,
    Path((id, queue_name)): Path<(String, String)>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    match app.queues.job_counts(tenant.id, &queue_name).await {
        Ok(counts) => Json(json!({
            "pending": counts.pending,
            "scheduled": counts.scheduled,
            "running": counts.running,
            "completed": counts.completed,
            "failed": counts.failed,
            "cancelled": counts.cancelled,
            "dlq": counts.dlq,
        }))
        .into_response(),
        Err(QueueError::Unavailable) => queue_unavailable(),
        Err(_) => internal(),
    }
}

async fn get_server(State(app): State<AppState>) -> Response {
    let vm_name = std::env::var("VM_NAME").unwrap_or_else(|_| "core-d-us1a-api-01".into());
    let server_id = format!("{vm_name}.{}", app.instance_id.as_str());
    let cluster_mode = match app.cfg.cluster_mode {
        crate::config::ClusterMode::Standalone => "standalone",
        crate::config::ClusterMode::Cluster => "cluster",
    };
    let node_id = app
        .cfg
        .mesh
        .as_ref()
        .map(|m| m.node_id.as_str())
        .unwrap_or("");
    let members = app.mesh.as_ref().map(|mesh| {
        mesh.snapshot()
            .members
            .iter()
            .map(|m| {
                json!({
                    "node_id": m.node_id,
                    "state": match m.state {
                        crate::mesh::MemberState::Alive => "alive",
                        crate::mesh::MemberState::Suspect => "suspect",
                        crate::mesh::MemberState::Down => "down",
                    },
                    "swim_addr": m.swim_addr,
                    "mesh_tcp_addr": m.mesh_tcp_addr,
                })
            })
            .collect::<Vec<_>>()
    });
    let mut doc = json!({
        "instance_id": app.instance_id.as_str(),
        "server_id": server_id,
        "vm_name": vm_name,
        "version": env!("CARGO_PKG_VERSION"),
        "started_at": app.started_at,
        "uptime_sec": app.started.elapsed().as_secs() as i64,
        "cluster_mode": cluster_mode,
        "node_id": node_id,
        "members": members,
        "group0_applied_index": app.meta.group0_applied_index(),
        "group0_auth": "local_applied_mirror",
    });
    if let Some(leader) = app.meta.group0_leader_raft_id() {
        doc["group0_leader_raft_id"] = json!(leader);
    }
    if let Some(rid) = app.meta.group0_raft_id() {
        doc["group0_raft_id"] = json!(rid);
    }
    let shard_leaders = app.queues.queue_shard_leaders();
    if !shard_leaders.is_empty() {
        doc["queue_shards"] = json!(shard_leaders
            .iter()
            .map(|s| json!({
                "shard": s.shard,
                "group_id": s.group_id,
                "raft_id": s.raft_id,
                "leader_raft_id": s.leader_raft_id,
                "is_leader": s.is_leader,
                "voters": s.voters,
            }))
            .collect::<Vec<_>>());
    }
    Json(doc).into_response()
}

async fn harvest_stats(State(app): State<AppState>) -> Response {
    let tenants: Vec<Value> = app
        .telemetry
        .harvest()
        .into_iter()
        .map(|(id, stats)| {
            json!({
                "tenant_id": id.0,
                "stats": stats,
            })
        })
        .collect();
    Json(json!({
        "instance_id": app.instance_id.as_str(),
        "collected_at": crate::raft::meta_sm::now_rfc3339(),
        "tenants": tenants,
    }))
    .into_response()
}

async fn list_connections(
    State(app): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<PageQuery>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    let page = q.page.max(1);
    let per_page = q.per_page.clamp(1, 100);
    let all = app.hub.list_connections(tenant.id);
    let total = all.len();
    let start = (page - 1) * per_page;
    let slice = all.into_iter().skip(start).take(per_page);
    let connections: Vec<Value> = slice
        .map(|session| {
            let mut item = json!({
                "id": session.connection_id.as_str(),
                "tenant_id": tenant.id.0,
                "remote_addr": session.remote_addr,
                "user_agent": session.user_agent,
                "state": "open",
                "created_at": session.created_at,
                "last_recv_at": crate::pubsub::ms_rfc3339(session.last_recv_ms.load(std::sync::atomic::Ordering::Relaxed)),
                "last_sent_at": crate::pubsub::ms_rfc3339(session.last_sent_ms.load(std::sync::atomic::Ordering::Relaxed)),
                "messages_sent": session.messages_sent.load(std::sync::atomic::Ordering::Relaxed),
                "messages_recv": session.messages_recv.load(std::sync::atomic::Ordering::Relaxed),
                "bytes_sent": session.bytes_sent.load(std::sync::atomic::Ordering::Relaxed),
                "bytes_recv": session.bytes_recv.load(std::sync::atomic::Ordering::Relaxed),
            });
            if !session.alias.is_empty() {
                item["alias"] = json!(session.alias);
            }
            item
        })
        .collect();
    Json(json!({
        "connections": connections,
        "pagination": page_json(total, per_page, page),
    }))
    .into_response()
}

async fn list_channels(
    State(app): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<PageQuery>,
) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    let page = q.page.max(1);
    let per_page = q.per_page.clamp(1, 100);
    let all = app.hub.list_channels(tenant.id);
    let total = all.len();
    let start = (page - 1) * per_page;
    let channels: Vec<Value> = all
        .into_iter()
        .skip(start)
        .take(per_page)
        .map(|(name, local)| {
            json!({
                "name": name,
                "tenant_id": tenant.id.0,
                "local_subscriptions": local,
                "is_active": local > 0,
            })
        })
        .collect();
    Json(json!({
        "channels": channels,
        "pagination": page_json(total, per_page, page),
    }))
    .into_response()
}

fn page_json(total: usize, per_page: usize, current_page: usize) -> Value {
    let last_page = if total == 0 {
        0
    } else {
        total.div_ceil(per_page)
    };
    let mut page = json!({
        "total": total,
        "per_page": per_page,
        "current_page": current_page,
        "last_page": last_page,
    });
    if current_page < last_page {
        page["next_page"] = json!(current_page + 1);
    }
    if current_page > 1 {
        page["prev_page"] = json!(current_page - 1);
    }
    page
}

async fn get_metrics(State(app): State<AppState>) -> Response {
    let snap = app.meta.load();
    let tenant_count = snap.list_tenants().len() as i64;
    let (syncs_g0, proposals_g0) = app.meta.metrics();
    let (syncs_g1, proposals_g1) = app.queues.store_metrics();
    let syncs = syncs_g0 + syncs_g1;
    let proposals = proposals_g0 + proposals_g1;
    let mut stats = app.telemetry.rollup();
    stats.insert("raft_log_syncs".into(), syncs as i64);
    stats.insert("raft_proposals".into(), proposals as i64);
    let mesh = app
        .mesh
        .as_ref()
        .and_then(|m| m.cluster())
        .map(|c| c.metrics_json());
    Json(serde_json::json!({
        "instance_id": app.instance_id.as_str(),
        "tenant_count": tenant_count,
        "stats": stats,
        "mesh": mesh,
        "collected_at": crate::raft::meta_sm::now_rfc3339(),
    }))
    .into_response()
}

async fn get_stats(State(app): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    Json(StatsView {
        tenant_id: tenant.id.0,
        instance_id: app.instance_id.as_str().to_string(),
        stats: app.telemetry.snapshot(tenant.id),
        collected_at: crate::raft::meta_sm::now_rfc3339(),
    })
    .into_response()
}

fn resolve_create_id(_app: &AppState, id: FlexibleId) -> Result<TenantId, Response> {
    match id {
        FlexibleId::Int(n) => {
            if n < 0 {
                Err(bad_request("invalid tenant id"))
            } else {
                Ok(TenantId(n))
            }
        }
        FlexibleId::Str(raw) => {
            id::parse_tenant_id_str(&raw).map_err(|_| bad_request("invalid tenant id"))
        }
    }
}

fn resolve_tenant(_meta: &MetaStore, raw: &str) -> Option<TenantId> {
    id::parse_tenant_id_str(raw).ok()
}

fn resolve_existing(meta: &MetaStore, raw: &str) -> Option<crate::raft::meta_sm::Tenant> {
    let tenant = resolve_tenant(meta, raw)?;
    meta.load().tenant(tenant).cloned()
}

fn missing_or_invalid(meta: &MetaStore, raw: &str) -> Response {
    if resolve_tenant(meta, raw).is_some() {
        not_found("tenant not found")
    } else {
        bad_request("invalid tenant id")
    }
}

fn permission_of(raw: Option<Value>) -> Result<Permission, Response> {
    match raw {
        None | Some(Value::Null) => Ok(auth::wildcard_permission()),
        Some(value) => {
            let bytes =
                serde_json::to_vec(&value).map_err(|_| bad_request("invalid permission"))?;
            auth::permission_from_json(&bytes).map_err(|_| bad_request("invalid permission"))
        }
    }
}

fn canonical_rfc3339(raw: &str) -> Result<String, Response> {
    let parsed =
        OffsetDateTime::parse(raw, &Rfc3339).map_err(|_| bad_request("invalid expires_at"))?;
    parsed
        .format(&Rfc3339)
        .map_err(|_| bad_request("invalid expires_at"))
}

fn bad_request(message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"code": "BAD_REQUEST", "message": message})),
    )
        .into_response()
}

fn not_found(message: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({"code": "NOT_FOUND", "message": message})),
    )
        .into_response()
}

fn internal() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({"code": "INTERNAL_ERROR", "message": "internal error"})),
    )
        .into_response()
}

fn unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"code": "UNAVAILABLE", "message": "metadata unavailable"})),
    )
        .into_response()
}

fn queue_unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"code": "UNAVAILABLE", "message": "queue shard has no leader"})),
    )
        .into_response()
}
