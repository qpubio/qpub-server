//! Control API for tenants, limits, keys, and stats.

use axum::extract::{Path, Query, Request, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use axum::Json;
use axum::{middleware, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::auth::{self, Permission};
use crate::id::{self, ProjectId};
use crate::raft::meta_sm::{self, ApplyError, ApplyOutcome, KeyStatus, MetaCommand, MetaStore};

use super::{health, AppState};

pub fn router(state: AppState) -> Router {
    let api = Router::new()
        .route("/tenants", get(list_tenants).post(create_tenant))
        .route("/tenants/{id}", get(get_tenant))
        .route("/tenants/{id}/limits", get(get_limits).put(set_limits))
        .route("/tenants/{id}/keys", get(list_keys).post(create_key))
        .route(
            "/tenants/{id}/keys/{key_id}",
            put(update_key).delete(delete_key),
        )
        .route("/tenants/{id}/stats", get(get_stats))
        .route(
            "/tenants/{id}/queues/{queue_name}/jobs/counts",
            get(get_job_counts),
        )
        .route("/metrics", get(get_metrics))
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
    id: String,
    created_at: String,
}

#[derive(Serialize)]
struct TenantView {
    id: String,
    status: String,
    created_at: String,
}

#[derive(Serialize)]
struct LimitsView {
    tenant_id: String,
    inbound_per_second: i64,
    outbound_per_second: i64,
    updated_at: String,
}

#[derive(Serialize)]
struct KeyView {
    id: String,
    project_id: String,
    name: String,
    secret_key: String,
    permission: Value,
    status: String,
    expires_at: Option<String>,
    created_at: String,
}

#[derive(Serialize)]
struct StatsView {
    tenant_id: String,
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
                id: tenant.public_id.as_str().to_string(),
                created_at: tenant.created_at,
            }),
        )
            .into_response(),
        Ok(_) => internal(),
        Err(ApplyError::InvalidTenant) => bad_request("invalid tenant id"),
        Err(_) => internal(),
    }
}

async fn get_tenant(State(app): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    Json(TenantView {
        id: tenant.public_id.as_str().to_string(),
        status: tenant.status,
        created_at: tenant.created_at,
    })
    .into_response()
}

async fn get_limits(State(app): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(project) = resolve_project(&app.meta, &id) else {
        return bad_request("invalid tenant id");
    };
    let meta = app.meta.load();
    let public_id = meta
        .tenant(project)
        .map(|t| t.public_id.as_str().to_string())
        .unwrap_or_else(|| {
            if project.0 == 0 {
                "0".to_string()
            } else {
                id::project_public_id(project, app.cfg.hash_length)
                    .as_str()
                    .to_string()
            }
        });
    let (inbound, outbound, updated_at) = match meta.limits(project) {
        Some(limits) => (
            limits.inbound_per_second,
            limits.outbound_per_second,
            limits.updated_at.clone(),
        ),
        None => (-1, -1, "0001-01-01T00:00:00Z".to_string()),
    };
    Json(LimitsView {
        tenant_id: public_id,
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
            tenant_id: tenant.public_id.as_str().to_string(),
            inbound_per_second: limits.inbound_per_second,
            outbound_per_second: limits.outbound_per_second,
            updated_at: limits.updated_at,
        })
        .into_response(),
        Ok(_) => internal(),
        Err(ApplyError::UnknownTenant) => not_found("tenant not found"),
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
                project_id: tenant.public_id.as_str().to_string(),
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
                id: t.public_id.as_str().to_string(),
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
    let Some(project) = resolve_project(&app.meta, &id) else {
        return bad_request("invalid tenant id");
    };
    let snap = app.meta.load();
    let keys = snap.keys_for_tenant(project);
    Json(KeyListView {
        keys: keys
            .into_iter()
            .map(|key| {
                let tenant_public = snap
                    .tenant(project)
                    .map(|t| t.public_id.as_str().to_string())
                    .unwrap_or_else(|| id.clone());
                KeyView {
                    id: key.public_id.as_str().to_string(),
                    project_id: tenant_public,
                    name: key.name,
                    secret_key: key.secret,
                    permission: key.permission.to_json(),
                    status: key.status.as_str().to_string(),
                    expires_at: key.expires_at,
                    created_at: key.created_at,
                }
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
            project_id: tenant.public_id.as_str().to_string(),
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
        Err(_) => internal(),
    }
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
        Err(_) => internal(),
    }
}

async fn get_metrics(State(app): State<AppState>) -> Response {
    let snap = app.meta.load();
    let tenant_count = snap.list_tenants().len() as i64;
    let (syncs_g0, proposals_g0) = app.meta.metrics();
    let (syncs_g1, proposals_g1) = app.queues.store_metrics();
    let syncs = syncs_g0 + syncs_g1;
    let proposals = proposals_g0 + proposals_g1;
    let mut stats: std::collections::BTreeMap<String, i64> = std::collections::BTreeMap::new();
    stats.insert("conn".into(), 0);
    stats.insert("chan".into(), 0);
    stats.insert("sub".into(), 0);
    stats.insert("msg:in".into(), 0);
    stats.insert("msg:out".into(), 0);
    stats.insert("msg:drop".into(), 0);
    stats.insert("bw:in".into(), 0);
    stats.insert("bw:out".into(), 0);
    stats.insert("raft_log_syncs".into(), syncs as i64);
    stats.insert("raft_proposals".into(), proposals as i64);
    Json(serde_json::json!({
        "instance_id": app.instance_id.as_str(),
        "tenant_count": tenant_count,
        "stats": stats,
        "collected_at": crate::raft::meta_sm::now_rfc3339(),
    }))
    .into_response()
}

async fn get_stats(State(app): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tenant) = resolve_existing(&app.meta, &id) else {
        return missing_or_invalid(&app.meta, &id);
    };
    Json(StatsView {
        tenant_id: tenant.public_id.as_str().to_string(),
        instance_id: app.instance_id.as_str().to_string(),
        stats: app.telemetry.snapshot(tenant.id),
        collected_at: crate::raft::meta_sm::now_rfc3339(),
    })
    .into_response()
}

fn resolve_create_id(app: &AppState, id: FlexibleId) -> Result<ProjectId, Response> {
    match id {
        FlexibleId::Int(n) => {
            if n < 0 {
                Err(bad_request("invalid tenant id"))
            } else {
                Ok(ProjectId(n))
            }
        }
        FlexibleId::Str(raw) => {
            if raw == "0" {
                return Ok(ProjectId(0));
            }
            let snap = app.meta.load();
            if let Some(tenant) = snap.tenant_by_public(&raw) {
                return Ok(tenant.id);
            }
            id::parse_project_public_id(&raw, app.cfg.hash_length)
                .map_err(|_| bad_request("invalid tenant id"))
        }
    }
}

fn resolve_project(meta: &MetaStore, raw: &str) -> Option<ProjectId> {
    if raw == "0" {
        return Some(ProjectId(0));
    }
    meta.load().tenant_by_public(raw).map(|t| t.id)
}

fn resolve_existing(meta: &MetaStore, raw: &str) -> Option<crate::raft::meta_sm::Tenant> {
    let project = resolve_project(meta, raw)?;
    meta.load().tenant(project).cloned()
}

fn missing_or_invalid(meta: &MetaStore, raw: &str) -> Response {
    if resolve_project(meta, raw).is_some() {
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
