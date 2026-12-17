//! The only writer of tenant, limit, and API-key state.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use arc_swap::ArcSwap;
use rand::RngCore;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::auth::Permission;
use crate::id::{self, ProjectId, PublicId};

const SECRET_CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Tenant {
    pub id: ProjectId,
    pub public_id: PublicId,
    pub status: String,
    pub created_at: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Limits {
    pub inbound_per_second: i64,
    pub outbound_per_second: i64,
    pub updated_at: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum KeyStatus {
    Active,
    Inactive,
}

impl KeyStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            KeyStatus::Active => "active",
            KeyStatus::Inactive => "inactive",
        }
    }

    /// Anything other than `inactive` is active, matching the Go handler.
    pub fn parse(raw: Option<&str>) -> Self {
        if raw == Some("inactive") {
            KeyStatus::Inactive
        } else {
            KeyStatus::Active
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ApiKey {
    pub internal_id: i64,
    pub public_id: PublicId,
    pub tenant: ProjectId,
    pub name: String,
    pub secret: String,
    pub permission: Permission,
    pub status: KeyStatus,
    pub expires_at: Option<String>,
    pub created_at: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Meta {
    hash_length: usize,
    tenants: BTreeMap<ProjectId, Tenant>,
    by_public: BTreeMap<String, ProjectId>,
    limits: BTreeMap<ProjectId, Limits>,
    keys: BTreeMap<i64, ApiKey>,
    next_key_id: i64,
    revoked_jtis: BTreeSet<String>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum MetaCommand {
    CreateTenant {
        id: ProjectId,
    },
    SetLimits {
        id: ProjectId,
        inbound_per_second: i64,
        outbound_per_second: i64,
    },
    CreateKey {
        tenant: ProjectId,
        name: String,
        secret: String,
        permission: Permission,
        status: KeyStatus,
        expires_at: Option<String>,
    },
    UpdateKey {
        tenant: ProjectId,
        internal_id: i64,
        name: Option<String>,
        permission: Option<Permission>,
        status: Option<KeyStatus>,
        expires_at: Option<Option<String>>,
    },
    DeleteKey {
        tenant: ProjectId,
        internal_id: i64,
    },
    MarkTenantDeleting {
        id: ProjectId,
    },
    RevokeToken {
        jti: String,
    },
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum MetaResponse {
    Applied(ApplyOutcome),
    Rejected(ApplyError),
}

impl fmt::Display for MetaCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl fmt::Display for MetaResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum ApplyOutcome {
    Tenant(Tenant),
    Limits(Limits),
    Key(ApiKey),
    Ack,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ApplyError {
    InvalidTenant,
    UnknownTenant,
    InvalidName,
    UnknownKey,
}

impl Meta {
    pub fn new(hash_length: usize) -> Self {
        Self {
            hash_length,
            tenants: BTreeMap::new(),
            by_public: BTreeMap::new(),
            limits: BTreeMap::new(),
            keys: BTreeMap::new(),
            next_key_id: 1,
            revoked_jtis: BTreeSet::new(),
        }
    }

    pub fn is_revoked(&self, jti: &str) -> bool {
        self.revoked_jtis.contains(jti)
    }

    #[allow(dead_code)] // unit test asserts a single tenant remains
    pub fn len(&self) -> usize {
        self.tenants.len()
    }

    pub fn tenant(&self, id: ProjectId) -> Option<&Tenant> {
        self.tenants.get(&id)
    }

    pub fn tenant_by_public(&self, public_id: &str) -> Option<&Tenant> {
        let id = self.by_public.get(public_id)?;
        self.tenants.get(id)
    }

    pub fn limits(&self, id: ProjectId) -> Option<&Limits> {
        self.limits.get(&id)
    }

    pub fn key(&self, internal_id: i64) -> Option<&ApiKey> {
        self.keys.get(&internal_id)
    }

    pub fn key_by_public(&self, public: &str) -> Option<&ApiKey> {
        self.keys.values().find(|k| k.public_id.as_str() == public)
    }

    pub fn keys_for_tenant(&self, tenant: ProjectId) -> Vec<ApiKey> {
        self.keys
            .values()
            .filter(|k| k.tenant == tenant)
            .cloned()
            .collect()
    }

    pub fn list_tenants(&self) -> Vec<Tenant> {
        self.tenants.values().cloned().collect()
    }
}

/// Applies one command. Callers swap the resulting `Meta` into the snapshot.
pub fn apply(meta: &mut Meta, cmd: MetaCommand) -> Result<ApplyOutcome, ApplyError> {
    match cmd {
        MetaCommand::CreateTenant { id } => create_tenant(meta, id),
        MetaCommand::SetLimits {
            id,
            inbound_per_second,
            outbound_per_second,
        } => set_limits(meta, id, inbound_per_second, outbound_per_second),
        MetaCommand::CreateKey {
            tenant,
            name,
            secret,
            permission,
            status,
            expires_at,
        } => create_key(meta, tenant, name, secret, permission, status, expires_at),
        MetaCommand::UpdateKey {
            tenant,
            internal_id,
            name,
            permission,
            status,
            expires_at,
        } => update_key(
            meta,
            tenant,
            internal_id,
            name,
            permission,
            status,
            expires_at,
        ),
        MetaCommand::DeleteKey {
            tenant,
            internal_id,
        } => delete_key(meta, tenant, internal_id),
        MetaCommand::MarkTenantDeleting { id } => mark_tenant_deleting(meta, id),
        MetaCommand::RevokeToken { jti } => {
            if !jti.is_empty() {
                meta.revoked_jtis.insert(jti);
            }
            Ok(ApplyOutcome::Ack)
        }
    }
}

fn mark_tenant_deleting(meta: &mut Meta, id: ProjectId) -> Result<ApplyOutcome, ApplyError> {
    let Some(tenant) = meta.tenants.get_mut(&id) else {
        return Err(ApplyError::UnknownTenant);
    };
    tenant.status = "deleting".to_string();
    Ok(ApplyOutcome::Tenant(tenant.clone()))
}

fn create_tenant(meta: &mut Meta, id: ProjectId) -> Result<ApplyOutcome, ApplyError> {
    if id.0 < 0 {
        return Err(ApplyError::InvalidTenant);
    }
    if let Some(existing) = meta.tenants.get(&id) {
        return Ok(ApplyOutcome::Tenant(existing.clone()));
    }
    let tenant = Tenant {
        id,
        public_id: id::project_public_id(id, meta.hash_length),
        status: "active".to_string(),
        created_at: now_rfc3339(),
    };
    meta.by_public
        .insert(tenant.public_id.as_str().to_string(), id);
    meta.tenants.insert(id, tenant.clone());
    Ok(ApplyOutcome::Tenant(tenant))
}

fn set_limits(
    meta: &mut Meta,
    id: ProjectId,
    inbound_per_second: i64,
    outbound_per_second: i64,
) -> Result<ApplyOutcome, ApplyError> {
    if !meta.tenants.contains_key(&id) {
        return Err(ApplyError::UnknownTenant);
    }
    let limits = Limits {
        inbound_per_second,
        outbound_per_second,
        updated_at: now_rfc3339(),
    };
    meta.limits.insert(id, limits.clone());
    Ok(ApplyOutcome::Limits(limits))
}

fn update_key(
    meta: &mut Meta,
    tenant: ProjectId,
    internal_id: i64,
    name: Option<String>,
    permission: Option<Permission>,
    status: Option<KeyStatus>,
    expires_at: Option<Option<String>>,
) -> Result<ApplyOutcome, ApplyError> {
    if !meta.tenants.contains_key(&tenant) {
        return Err(ApplyError::UnknownTenant);
    }
    let Some(key) = meta.keys.get_mut(&internal_id) else {
        return Err(ApplyError::UnknownKey);
    };
    if key.tenant != tenant {
        return Err(ApplyError::UnknownKey);
    }
    if let Some(name) = name {
        let name = name.trim().to_string();
        if name.is_empty() {
            return Err(ApplyError::InvalidName);
        }
        key.name = name;
    }
    if let Some(permission) = permission {
        key.permission = permission;
    }
    if let Some(status) = status {
        key.status = status;
    }
    if let Some(expires_at) = expires_at {
        key.expires_at = expires_at;
    }
    Ok(ApplyOutcome::Key(key.clone()))
}

fn delete_key(
    meta: &mut Meta,
    tenant: ProjectId,
    internal_id: i64,
) -> Result<ApplyOutcome, ApplyError> {
    if !meta.tenants.contains_key(&tenant) {
        return Err(ApplyError::UnknownTenant);
    }
    let Some(key) = meta.keys.get(&internal_id).cloned() else {
        return Err(ApplyError::UnknownKey);
    };
    if key.tenant != tenant {
        return Err(ApplyError::UnknownKey);
    }
    meta.keys.remove(&internal_id);
    Ok(ApplyOutcome::Key(key))
}

fn create_key(
    meta: &mut Meta,
    tenant: ProjectId,
    name: String,
    secret: String,
    permission: Permission,
    status: KeyStatus,
    expires_at: Option<String>,
) -> Result<ApplyOutcome, ApplyError> {
    if !meta.tenants.contains_key(&tenant) {
        return Err(ApplyError::UnknownTenant);
    }
    let name = name.trim().to_string();
    if name.is_empty() {
        return Err(ApplyError::InvalidName);
    }
    let internal_id = meta.next_key_id;
    meta.next_key_id += 1;
    let key = ApiKey {
        internal_id,
        public_id: PublicId::from_encoded(id::encode_base62_fixed(internal_id, meta.hash_length)),
        tenant,
        name,
        secret,
        permission,
        status,
        expires_at,
        created_at: now_rfc3339(),
    };
    meta.keys.insert(internal_id, key.clone());
    Ok(ApplyOutcome::Key(key))
}

pub fn generate_api_secret(len: usize) -> String {
    generate_secret(len)
}

fn generate_secret(len: usize) -> String {
    let mut bytes = vec![0u8; len];
    rand::rng().fill_bytes(&mut bytes);
    bytes
        .into_iter()
        .map(|b| SECRET_CHARSET[(b & 63) as usize] as char)
        .collect()
}

pub fn now_rfc3339() -> String {
    OffsetDateTime::now_utc().format(&Rfc3339).expect("rfc3339")
}

/// Proposal queued for the dedicated Group 0 runtime thread.
pub(crate) struct RaftWrite {
    pub cmd: MetaCommand,
    pub reply: tokio::sync::oneshot::Sender<Result<ApplyOutcome, ApplyError>>,
}

/// Readers load the Raft mirror. Writers propose to Group 0.
#[derive(Clone)]
pub struct MetaStore {
    snap: Arc<ArcSwap<Meta>>,
    raft_tx: tokio::sync::mpsc::Sender<RaftWrite>,
    raft_proposals: Arc<std::sync::atomic::AtomicU64>,
    raft_log_syncs: Arc<std::sync::atomic::AtomicU64>,
}

impl MetaStore {
    pub fn from_parts(
        snap: Arc<ArcSwap<Meta>>,
        raft_tx: tokio::sync::mpsc::Sender<RaftWrite>,
        raft_proposals: Arc<std::sync::atomic::AtomicU64>,
        raft_log_syncs: Arc<std::sync::atomic::AtomicU64>,
    ) -> Self {
        Self {
            snap,
            raft_tx,
            raft_proposals,
            raft_log_syncs,
        }
    }

    pub async fn apply(&self, cmd: MetaCommand) -> Result<ApplyOutcome, ApplyError> {
        self.raft_proposals
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        self.raft_tx
            .send(RaftWrite {
                cmd,
                reply: reply_tx,
            })
            .await
            .map_err(|_| ApplyError::InvalidTenant)?;
        reply_rx.await.map_err(|_| ApplyError::InvalidTenant)?
    }

    pub fn load(&self) -> Arc<Meta> {
        self.snap.load_full()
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
mod snapshot_tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn snapshot_matches_straight_apply() {
        let mut direct = Meta::new(11);
        let cmds = [
            MetaCommand::CreateTenant { id: ProjectId(9) },
            MetaCommand::SetLimits {
                id: ProjectId(9),
                inbound_per_second: 3,
                outbound_per_second: 4,
            },
        ];
        for cmd in cmds.clone() {
            apply(&mut direct, cmd).unwrap();
        }
        let snap_bytes = bincode::serialize(&direct).unwrap();
        let restored: Meta = bincode::deserialize(&snap_bytes).unwrap();
        let mut replay = Meta::new(11);
        for cmd in cmds {
            apply(&mut replay, cmd).unwrap();
        }
        assert_eq!(direct.tenants.len(), restored.tenants.len());
        assert_eq!(
            restored
                .limits
                .get(&ProjectId(9))
                .unwrap()
                .inbound_per_second,
            3
        );
        assert_eq!(
            replay.limits.get(&ProjectId(9)).unwrap().inbound_per_second,
            3
        );
        let _ = Cursor::new(snap_bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::wildcard_permission;

    #[test]
    fn second_create_keeps_a_single_tenant() {
        let mut meta = Meta::new(11);
        let first = apply(&mut meta, MetaCommand::CreateTenant { id: ProjectId(42) }).unwrap();
        let second = apply(&mut meta, MetaCommand::CreateTenant { id: ProjectId(42) }).unwrap();
        let ApplyOutcome::Tenant(a) = first else {
            panic!("tenant");
        };
        let ApplyOutcome::Tenant(b) = second else {
            panic!("tenant");
        };
        assert_eq!(a.public_id, b.public_id);
        assert_eq!(a.created_at, b.created_at);
        assert_eq!(a.public_id.as_str(), id::encode_base62_fixed(42, 11));
        assert_eq!(meta.len(), 1);
        assert!(apply(&mut meta, MetaCommand::CreateTenant { id: ProjectId(-1) },).is_err());
    }

    #[test]
    fn project_zero_uses_the_sentinel_public_id() {
        let mut meta = Meta::new(11);
        let ApplyOutcome::Tenant(tenant) =
            apply(&mut meta, MetaCommand::CreateTenant { id: ProjectId(0) }).unwrap()
        else {
            panic!("tenant");
        };
        assert_eq!(tenant.public_id.as_str(), "0");
        assert_eq!(meta.len(), 1);
        let _ = apply(&mut meta, MetaCommand::CreateTenant { id: ProjectId(0) }).unwrap();
        assert_eq!(meta.len(), 1);
    }

    #[test]
    fn create_key_stores_one_secret() {
        let mut meta = Meta::new(11);
        apply(&mut meta, MetaCommand::CreateTenant { id: ProjectId(7) }).unwrap();
        let ApplyOutcome::Key(key) = apply(
            &mut meta,
            MetaCommand::CreateKey {
                tenant: ProjectId(7),
                name: " probe ".to_string(),
                secret: generate_secret(64),
                permission: wildcard_permission(),
                status: KeyStatus::Active,
                expires_at: None,
            },
        )
        .unwrap() else {
            panic!("key");
        };
        assert_eq!(key.name, "probe");
        assert_eq!(key.secret.len(), 64);
        assert!(key
            .secret
            .chars()
            .all(|c| { c.is_ascii_alphanumeric() || c == '-' || c == '_' }));
        assert_eq!(key.public_id.as_str().len(), 11);
        assert!(key.permission.allows_publish("bench"));
        assert!(apply(
            &mut meta,
            MetaCommand::CreateKey {
                tenant: ProjectId(7),
                name: "   ".to_string(),
                secret: generate_secret(64),
                permission: wildcard_permission(),
                status: KeyStatus::Active,
                expires_at: None,
            },
        )
        .is_err());
    }
}
