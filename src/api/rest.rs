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
use crate::auth::{self, token, Permission};
use crate::id::{self, TenantId};
use crate::pubsub::PublishResult;
use crate::raft::queue_sm::{ApplyError, Job, JobStatus, QueueConfig, QueueLifecycle};

pub fn router(state: AppState) -> Router {
    let product = Router::new()
        .route(
            "/channel/{channel_name}/messages",
            post(publish_channel_messages),
        )
        .route("/channels/messages", post(publish_channels_messages))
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
            require_api_key_or_token,
        ));

    let issue = Router::new()
        .route("/key/{key_id}/token/issue", post(issue_token))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_api_key,
        ));

    let request = Router::new().route("/key/{key_id}/token/request", post(request_token));

    let v1 = issue.merge(request).merge(product).with_state(state);
    Router::new().route("/health", get(health)).nest("/v1", v1)
}

#[derive(Clone)]
struct Authed {
    tenant: TenantId,
    permission: Permission,
    public_id: String,
    secret: String,
}

async fn require_api_key(
    State(app): State<AppState>,
    mut request: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    match authenticate_api_key(&app, request.headers(), None) {
        Ok(authed) => {
            request.extensions_mut().insert(authed);
            next.run(request).await
        }
        Err(_) => unauthorized_api_key(),
    }
}

async fn require_api_key_or_token(
    State(app): State<AppState>,
    mut request: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    let query = request.uri().query().unwrap_or_default().to_string();
    match authenticate_api_key(&app, request.headers(), Some(&query)) {
        Ok(authed) => {
            request.extensions_mut().insert(authed);
            next.run(request).await
        }
        Err(api_key_err) => {
            if let Ok(authed) = authenticate_bearer(&app, request.headers(), &query) {
                request.extensions_mut().insert(authed);
                next.run(request).await
            } else {
                api_key_err
            }
        }
    }
}

fn authenticate_api_key(
    app: &AppState,
    headers: &HeaderMap,
    query: Option<&str>,
) -> Result<Authed, Response> {
    let parts = if let Some(hdr) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .filter(|value| value.starts_with("Basic "))
    {
        auth::parse_basic_authorization(hdr).map_err(|_| unauthorized_or_token())?
    } else if let Some(q) = query.and_then(api_key_from_query) {
        auth::parse_api_key_query(q).map_err(|_| unauthorized_or_token())?
    } else {
        return Err(unauthorized_or_token());
    };
    resolve_key(app, &parts)
}

fn api_key_from_query(query: &str) -> Option<&str> {
    for pair in query.split('&') {
        let (k, v) = pair.split_once('=')?;
        if k == "api_key" {
            return Some(v);
        }
    }
    None
}

fn authenticate_bearer(
    app: &AppState,
    headers: &HeaderMap,
    query: &str,
) -> Result<Authed, Response> {
    let token_str = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(token::bearer_from_header)
        .or_else(|| access_token_from_query(query))
        .ok_or_else(unauthorized_or_token)?;
    let token_str = if headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.starts_with("Bearer "))
        .unwrap_or(false)
    {
        token_str.to_string()
    } else {
        token::query_unescape_token(token_str)
    };
    let meta = app.meta.load();
    let (key, verified) =
        token::authenticate_api_key_token(&app.cfg.token, &meta, &token_str, app.cfg.hash_length)
            .map_err(|_| unauthorized_or_token())?;
    let permission =
        token::effective_permission(&key, &verified).map_err(|_| unauthorized_or_token())?;
    Ok(Authed {
        tenant: key.tenant,
        permission,
        public_id: key.public_id.as_str().to_string(),
        secret: key.secret.clone(),
    })
}

fn access_token_from_query(query: &str) -> Option<&str> {
    for pair in query.split('&') {
        let (k, v) = pair.split_once('=')?;
        if k == "access_token" && !v.is_empty() {
            return Some(v);
        }
    }
    None
}

fn resolve_key(app: &AppState, parts: &auth::ApiKeyParts) -> Result<Authed, Response> {
    let internal = id::parse_hash_id(&parts.public_id, app.cfg.hash_length)
        .map_err(|_| unauthorized_or_token())?;
    let meta = app.meta.load();
    let Some(key) = meta.key(internal) else {
        return Err(unauthorized_or_token());
    };
    if key.secret != parts.secret || key.status != crate::raft::meta_sm::KeyStatus::Active {
        return Err(unauthorized_or_token());
    }
    Ok(Authed {
        tenant: key.tenant,
        permission: key.permission.clone(),
        public_id: key.public_id.as_str().to_string(),
        secret: key.secret.clone(),
    })
}

fn unauthorized_or_token() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": "Invalid API key or token"})),
    )
        .into_response()
}

fn unauthorized_api_key() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": "Invalid or missing API key"})),
    )
        .into_response()
}

fn unauthorized_msg(msg: &str) -> Response {
    (StatusCode::UNAUTHORIZED, Json(json!({"error": msg}))).into_response()
}

fn forbidden() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({"error": "Insufficient permissions"})),
    )
        .into_response()
}

fn forbidden_publish(channel: &str) -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({"error": format!("Permission denied to publish to channel: {channel}")})),
    )
        .into_response()
}

#[derive(Deserialize, Default)]
struct IssueTokenBody {
    #[serde(default)]
    permission: Option<Value>,
    #[serde(default)]
    alias: String,
    #[serde(default, rename = "expiresIn")]
    expires_in: Option<i64>,
}

async fn issue_token(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    body: Bytes,
) -> Response {
    let body: IssueTokenBody = if body.is_empty() || body.as_ref() == b"null" {
        IssueTokenBody::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(b) => b,
            Err(_) => return bad_request("Invalid request body"),
        }
    };
    let mut permission = body.permission;
    if permission
        .as_ref()
        .is_none_or(|p| !token::permission_has_data(p))
    {
        permission = Some(authed.permission.to_json());
    }
    let mut expires = app.cfg.token.api_key_duration_secs;
    if let Some(secs) = body.expires_in {
        if secs <= 0 {
            return bad_request("expiresIn must be greater than 0");
        }
        if secs as u64 > app.cfg.token.api_key_max_duration_secs {
            return bad_request("expiresIn exceeds maximum allowed duration");
        }
        expires = secs as u64;
    }
    match token::issue_api_key_token(
        &app.cfg.token,
        &authed.public_id,
        &authed.secret,
        permission,
        &body.alias,
        expires,
    ) {
        Ok(tok) => Json(json!({"token": tok})).into_response(),
        Err(_) => internal(),
    }
}

async fn request_token(
    State(app): State<AppState>,
    Path(key_id): Path<String>,
    Json(body): Json<token::TokenRequestBody>,
) -> Response {
    let meta = app.meta.load();
    let key_internal = match id::parse_hash_id(&body.aki, app.cfg.hash_length) {
        Ok(id) => id,
        Err(_) => return bad_request("Invalid API key identifier (aki)"),
    };
    let Some(key) = meta.key(key_internal) else {
        return unauthorized_msg("API key not found");
    };
    let permission = match token::verify_token_request(key, &key_id, &body) {
        Ok(p) => p,
        Err(token::TokenError::BadSignature) => {
            return unauthorized_msg("Invalid token request signature");
        }
        Err(_) => return bad_request("Invalid token request payload"),
    };
    let expires = app.cfg.token.api_key_duration_secs;
    match token::issue_api_key_token(
        &app.cfg.token,
        key.public_id.as_str(),
        &key.secret,
        Some(permission.to_json()),
        &body.alias,
        expires,
    ) {
        Ok(tok) => Json(json!({"token": tok})).into_response(),
        Err(_) => internal(),
    }
}

#[derive(Deserialize, Default)]
struct RestPublishBody {
    #[serde(default)]
    channels: Vec<String>,
    #[serde(default)]
    messages: Vec<Value>,
}

async fn publish_channel_messages(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path(channel_name): Path<String>,
    Json(body): Json<RestPublishBody>,
) -> Response {
    publish_messages(&app, &authed, vec![channel_name], body.messages).await
}

async fn publish_channels_messages(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Json(body): Json<RestPublishBody>,
) -> Response {
    if body.channels.is_empty() {
        return bad_request("Channel name is required");
    }
    publish_messages(&app, &authed, body.channels, body.messages).await
}

async fn publish_messages(
    app: &AppState,
    authed: &Authed,
    channels: Vec<String>,
    messages: Vec<Value>,
) -> Response {
    if messages.is_empty() {
        return bad_request("At least one message is required");
    }
    let messages = Value::Array(messages);
    let inbound = messages.to_string().len();
    let mut published = Vec::new();
    for channel in &channels {
        if !authed.permission.allows_publish(channel) {
            return forbidden_publish(channel);
        }
        let result =
            match app
                .hub
                .fanout_publish(authed.tenant, channel, &messages, inbound, false, false)
            {
                Ok(result) => result,
                Err(crate::pubsub::RateLimited) => return rate_limited(),
            };
        published.push(publish_dto(channel, &result));
    }
    (StatusCode::CREATED, Json(json!({"published": published}))).into_response()
}

fn publish_dto(channel: &str, result: &PublishResult) -> Value {
    json!({
        "channel": channel,
        "message_id": result.message_id.as_str(),
        "published_at": result.timestamp,
        "payload_count": result.payload_count,
    })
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
            authed.tenant,
            &queue_name,
            max_attempts,
            webhook_url,
            webhook_secret,
        )
        .await
    {
        Ok(cfg) => Json(queue_json(&queue_name, &cfg)).into_response(),
        Err(ApplyError::Unavailable) => service_unavailable(),
        Err(_) => internal(),
    }
}

async fn get_queue(
    State(app): State<AppState>,
    Extension(authed): Extension<Authed>,
    Path(queue_name): Path<String>,
) -> Response {
    match app.queues.ensure_queue(authed.tenant, &queue_name).await {
        Ok(cfg) => Json(queue_json(&queue_name, &cfg)).into_response(),
        Err(ApplyError::QueueNotFound) => not_found("Queue not found"),
        Err(ApplyError::Unavailable) => service_unavailable(),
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
    if !app.limiter.allow_enqueue(authed.tenant, -1) {
        return rate_limited();
    }
    match app
        .queues
        .enqueue(authed.tenant, &queue_name, body.payload)
        .await
    {
        Ok(job) => (
            StatusCode::CREATED,
            Json(json!({"job_id": job.id.as_str(), "status": status_str(job.status)})),
        )
            .into_response(),
        Err(ApplyError::Unavailable) => service_unavailable(),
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
    if !app.limiter.allow_dequeue(authed.tenant, -1) {
        return rate_limited();
    }
    if body.worker_id.is_empty() {
        return bad_request("Invalid request body");
    }
    let wait = parse_duration(&body.wait).unwrap_or(Duration::from_secs(20));
    match app
        .queues
        .pull(
            authed.tenant,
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
        Err(ApplyError::Unavailable) => service_unavailable(),
        Err(_) => internal(),
    }
}

#[derive(Deserialize)]
struct AckBody {
    worker_id: String,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    lease_token: Option<u64>,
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
            authed.tenant,
            &queue_name,
            job_id,
            &body.worker_id,
            body.result,
            body.lease_token,
        )
        .await
    {
        Ok(()) => Json(json!({"status": "acknowledged"})).into_response(),
        Err(ApplyError::JobNotFound) => not_found("job not found"),
        Err(ApplyError::WorkerMismatch) => forbidden_job("worker mismatch"),
        Err(ApplyError::InvalidTransition) => conflict("invalid job transition"),
        Err(ApplyError::LeaseMismatch) => conflict("invalid job transition"),
        Err(ApplyError::Unavailable) => service_unavailable(),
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
    #[serde(default)]
    lease_token: Option<u64>,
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
            authed.tenant,
            &queue_name,
            job_id,
            &body.worker_id,
            &body.reason,
            retry_delay_ms,
            body.lease_token,
        )
        .await
    {
        Ok(()) => Json(json!({"status": "nacked"})).into_response(),
        Err(ApplyError::JobNotFound) => not_found("job not found"),
        Err(ApplyError::InvalidTransition) => conflict("invalid job transition"),
        Err(ApplyError::WorkerMismatch) => forbidden_job("worker mismatch"),
        Err(ApplyError::LeaseMismatch) => conflict("invalid job transition"),
        Err(ApplyError::Unavailable) => service_unavailable(),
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
    match app.queues.cancel(authed.tenant, &queue_name, job_id).await {
        Ok(job) => Json(job_dto(&job)).into_response(),
        Err(ApplyError::JobNotFound) => not_found("Job not found"),
        Err(ApplyError::InvalidTransition) => bad_request("invalid transition"),
        Err(ApplyError::Unavailable) => service_unavailable(),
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
        .retry_job(authed.tenant, &queue_name, job_id)
        .await
    {
        Ok(job) => Json(job_dto(&job)).into_response(),
        Err(ApplyError::JobNotFound) => not_found("Job not found"),
        Err(ApplyError::InvalidTransition) => bad_request("invalid transition"),
        Err(ApplyError::Unavailable) => service_unavailable(),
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
    match app.queues.get_job(authed.tenant, &queue_name, job_id).await {
        Ok(job) => Json(job_dto(&job)).into_response(),
        Err(ApplyError::JobNotFound) => not_found("Job not found"),
        Err(ApplyError::Unavailable) => service_unavailable(),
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
        .list_jobs(authed.tenant, &queue_name, status, 100, 0)
        .await
    {
        Ok(jobs) => Json(json!({
            "jobs": jobs.iter().map(job_dto).collect::<Vec<_>>(),
        }))
        .into_response(),
        Err(ApplyError::Unavailable) => service_unavailable(),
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
        .register_worker(_authed.tenant, &body.name, body.queues)
        .await
    {
        Ok(w) => (
            StatusCode::CREATED,
            Json(json!({
                "id": w.id.as_str(),
                "tenant_id": w.tenant.0,
                "name": w.name,
                "queues": w.queues,
                "last_seen_at": ms_to_rfc3339(w.last_seen_ms),
                "stale": false,
                "created_at": w.created_at,
                "updated_at": w.updated_at,
            })),
        )
            .into_response(),
        Err(ApplyError::Unavailable) => service_unavailable(),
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
    match app.queues.heartbeat_worker(authed.tenant, wid).await {
        Ok(w) => Json(json!({
            "id": w.id.as_str(),
            "tenant_id": w.tenant.0,
            "name": w.name,
            "queues": w.queues,
            "last_seen_at": ms_to_rfc3339(w.last_seen_ms),
            "stale": false,
            "created_at": w.created_at,
            "updated_at": w.updated_at,
        }))
        .into_response(),
        Err(ApplyError::JobNotFound) => not_found("Worker not found"),
        Err(ApplyError::Unavailable) => service_unavailable(),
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
        "lease_token": job.lease_token,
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

fn rate_limited() -> Response {
    (
        StatusCode::TOO_MANY_REQUESTS,
        Json(json!({"code": "RATE_LIMITED", "message": "Rate limit exceeded"})),
    )
        .into_response()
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

fn service_unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"error": "queue shard has no leader"})),
    )
        .into_response()
}
