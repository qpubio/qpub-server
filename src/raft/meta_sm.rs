//! The only writer of tenant, limit, and API-key state.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arc_swap::ArcSwap;
use rand::RngCore;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::auth::Permission;
use crate::id::{self, ProjectId, PublicId};

const SECRET_CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

#[derive(Clone, Debug)]
pub struct Tenant {
    pub id: ProjectId,
    pub public_id: PublicId,
    pub status: String,
    pub created_at: String,
}

#[derive(Clone, Debug)]
pub struct Limits {
    pub inbound_per_second: i64,
    pub outbound_per_second: i64,
    pub updated_at: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug)]
pub struct Meta {
    hash_length: usize,
    tenants: BTreeMap<ProjectId, Tenant>,
    by_public: BTreeMap<String, ProjectId>,
    limits: BTreeMap<ProjectId, Limits>,
    keys: BTreeMap<i64, ApiKey>,
    next_key_id: i64,
}

#[derive(Clone, Debug)]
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
        permission: Permission,
        status: KeyStatus,
        expires_at: Option<String>,
    },
}

#[derive(Clone, Debug)]
pub enum ApplyOutcome {
    Tenant(Tenant),
    Limits(Limits),
    Key(ApiKey),
}

#[derive(Debug, PartialEq, Eq)]
pub enum ApplyError {
    InvalidTenant,
    UnknownTenant,
    InvalidName,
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
        }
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
            permission,
            status,
            expires_at,
        } => create_key(meta, tenant, name, permission, status, expires_at),
    }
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

fn create_key(
    meta: &mut Meta,
    tenant: ProjectId,
    name: String,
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
        secret: generate_secret(64),
        permission,
        status,
        expires_at,
        created_at: now_rfc3339(),
    };
    meta.keys.insert(internal_id, key.clone());
    Ok(ApplyOutcome::Key(key))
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

/// Readers load this. Writers clone, apply, then store.
#[derive(Clone)]
pub struct MetaStore {
    snap: Arc<ArcSwap<Meta>>,
    write: Arc<Mutex<()>>,
}

impl MetaStore {
    pub fn new(hash_length: usize) -> Self {
        Self {
            snap: Arc::new(ArcSwap::from_pointee(Meta::new(hash_length))),
            write: Arc::new(Mutex::new(())),
        }
    }

    pub fn apply(&self, cmd: MetaCommand) -> Result<ApplyOutcome, ApplyError> {
        let _guard = self.write.lock().unwrap_or_else(|err| err.into_inner());
        let mut meta = (*self.snap.load_full()).clone();
        let outcome = apply(&mut meta, cmd)?;
        self.snap.store(Arc::new(meta));
        Ok(outcome)
    }

    pub fn load(&self) -> Arc<Meta> {
        self.snap.load_full()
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
                permission: wildcard_permission(),
                status: KeyStatus::Active,
                expires_at: None,
            },
        )
        .is_err());
    }
}
