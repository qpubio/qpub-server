//! Per-tenant subscription trie. One mutex owns the trie and its generation cache.

use std::collections::HashMap;
use std::sync::Mutex;

use crate::id::{TenantId, Ulid, UlidGenerator};
use crate::pubsub::conn::ConnIdx;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SubRef {
    id_key: u64,
    conn: ConnIdx,
}

#[derive(Default)]
struct Node {
    literals: HashMap<String, Node>,
    star: Option<Box<Node>>,
    exact: Vec<SubRef>,
    greater: Vec<SubRef>,
}

struct Record {
    tenant: TenantId,
    conn: ConnIdx,
    pattern: String,
    id: Ulid,
}

#[derive(Default)]
struct TenantPartition {
    generation: u64,
    root: Node,
    /// Subject -> (generation, matching connections). A stale generation misses.
    cache: HashMap<String, (u64, Vec<ConnIdx>)>,
}

struct Inner {
    tenants: HashMap<TenantId, TenantPartition>,
    records: HashMap<u64, Record>,
    by_conn: HashMap<(TenantId, ConnIdx), Vec<u64>>,
    next_key: u64,
    ids: UlidGenerator,
}

/// Subscription index partitioned by tenant.
pub struct Sublist {
    inner: Mutex<Inner>,
}

impl Sublist {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                tenants: HashMap::new(),
                records: HashMap::new(),
                by_conn: HashMap::new(),
                next_key: 1,
                ids: UlidGenerator::new(),
            }),
        }
    }

    pub fn subscribe_new(&self, tenant: TenantId, conn: ConnIdx, pattern: &str) -> (Ulid, bool) {
        let mut inner = self.inner.lock().expect("sublist");
        if let Some(existing) =
            tenant_partition_find(&inner.records, &inner.by_conn, tenant, conn, pattern)
        {
            if let Some(state) = inner.tenants.get_mut(&tenant) {
                state.generation = state.generation.saturating_add(1);
            }
            return (existing, false);
        }
        let key = inner.next_key;
        inner.next_key += 1;
        let id = inner.ids.generate();
        {
            let state = inner.tenants.entry(tenant).or_default();
            insert(
                &mut state.root,
                &split(pattern),
                SubRef { id_key: key, conn },
            );
            state.generation = state.generation.saturating_add(1);
        }
        inner.by_conn.entry((tenant, conn)).or_default().push(key);
        inner.records.insert(
            key,
            Record {
                tenant,
                conn,
                pattern: pattern.to_string(),
                id: id.clone(),
            },
        );
        (id, true)
    }

    pub fn unsubscribe(&self, tenant: TenantId, conn: ConnIdx, pattern: &str) -> Option<Ulid> {
        let mut inner = self.inner.lock().expect("sublist");
        let key = {
            let keys = inner.by_conn.get(&(tenant, conn))?;
            keys.iter().copied().find(|key| {
                inner
                    .records
                    .get(key)
                    .is_some_and(|rec| rec.pattern == pattern)
            })?
        };
        Some(remove_key(&mut inner, key))
    }

    pub fn remove_conn(&self, tenant: TenantId, conn: ConnIdx) {
        let mut inner = self.inner.lock().expect("sublist");
        let keys = inner.by_conn.remove(&(tenant, conn)).unwrap_or_default();
        for key in keys {
            remove_key(&mut inner, key);
        }
    }

    pub fn matches(&self, tenant: TenantId, subject: &str) -> Vec<ConnIdx> {
        let mut inner = self.inner.lock().expect("sublist");
        let Some(tenant_partition) = inner.tenants.get_mut(&tenant) else {
            return Vec::new();
        };
        if let Some((gen, hits)) = tenant_partition.cache.get(subject) {
            if *gen == tenant_partition.generation {
                return hits.clone();
            }
        }
        let mut hits = Vec::new();
        walk(&tenant_partition.root, &split(subject), &mut hits);
        let gen = tenant_partition.generation;
        tenant_partition
            .cache
            .insert(subject.to_string(), (gen, hits.clone()));
        hits
    }

    pub fn live_counts(&self, tenant: TenantId) -> (i64, i64) {
        let inner = self.inner.lock().expect("sublist");
        let mut chans = std::collections::BTreeSet::new();
        let mut subs = 0i64;
        for rec in inner.records.values() {
            if rec.tenant == tenant {
                subs += 1;
                chans.insert(rec.pattern.clone());
            }
        }
        (chans.len() as i64, subs)
    }

    pub fn list_channels(&self, tenant: TenantId) -> Vec<(String, i64)> {
        let inner = self.inner.lock().expect("sublist");
        let mut counts: std::collections::BTreeMap<String, i64> = std::collections::BTreeMap::new();
        for rec in inner.records.values() {
            if rec.tenant == tenant {
                *counts.entry(rec.pattern.clone()).or_insert(0) += 1;
            }
        }
        counts.into_iter().collect()
    }

    #[allow(dead_code)] // unit tests assert the generation bump
    pub fn generation(&self, tenant: TenantId) -> u64 {
        self.inner
            .lock()
            .expect("sublist")
            .tenants
            .get(&tenant)
            .map(|p| p.generation)
            .unwrap_or(0)
    }

    /// Generation stamped on the cached match for `subject`, if any.
    #[allow(dead_code)] // unit tests read the stale cache stamp
    pub fn cache_generation(&self, tenant: TenantId, subject: &str) -> Option<u64> {
        self.inner
            .lock()
            .expect("sublist")
            .tenants
            .get(&tenant)?
            .cache
            .get(subject)
            .map(|(gen, _)| *gen)
    }
}

impl Default for Sublist {
    fn default() -> Self {
        Self::new()
    }
}

fn tenant_partition_find(
    records: &HashMap<u64, Record>,
    by_conn: &HashMap<(TenantId, ConnIdx), Vec<u64>>,
    tenant: TenantId,
    conn: ConnIdx,
    pattern: &str,
) -> Option<Ulid> {
    let keys = by_conn.get(&(tenant, conn))?;
    keys.iter().find_map(|key| {
        let rec = records.get(key)?;
        (rec.pattern == pattern).then(|| rec.id.clone())
    })
}

fn remove_key(inner: &mut Inner, key: u64) -> Ulid {
    let rec = inner.records.remove(&key).expect("record");
    if let Some(keys) = inner.by_conn.get_mut(&(rec.tenant, rec.conn)) {
        keys.retain(|k| *k != key);
    }
    if let Some(tenant_partition) = inner.tenants.get_mut(&rec.tenant) {
        detach(&mut tenant_partition.root, &split(&rec.pattern), key);
        tenant_partition.generation = tenant_partition.generation.saturating_add(1);
    }
    rec.id
}

fn split(name: &str) -> Vec<&str> {
    name.split('.').collect()
}

fn insert(node: &mut Node, tokens: &[&str], sub: SubRef) {
    if tokens.is_empty() {
        node.exact.push(sub);
        return;
    }
    if tokens[0] == ">" && tokens.len() == 1 {
        node.greater.push(sub);
        return;
    }
    if tokens[0] == "*" {
        insert(
            node.star.get_or_insert_with(Box::default),
            &tokens[1..],
            sub,
        );
        return;
    }
    insert(
        node.literals.entry(tokens[0].to_string()).or_default(),
        &tokens[1..],
        sub,
    );
}

fn detach(node: &mut Node, tokens: &[&str], key: u64) -> bool {
    if tokens.is_empty() {
        node.exact.retain(|sub| sub.id_key != key);
        return node.exact.is_empty()
            && node.greater.is_empty()
            && node.star.is_none()
            && node.literals.is_empty();
    }
    if tokens[0] == ">" && tokens.len() == 1 {
        node.greater.retain(|sub| sub.id_key != key);
        return node.exact.is_empty()
            && node.greater.is_empty()
            && node.star.is_none()
            && node.literals.is_empty();
    }
    if tokens[0] == "*" {
        if let Some(child) = node.star.as_mut() {
            if detach(child, &tokens[1..], key) {
                node.star = None;
            }
        }
        return false;
    }
    if let Some(child) = node.literals.get_mut(tokens[0]) {
        if detach(child, &tokens[1..], key) {
            node.literals.remove(tokens[0]);
        }
    }
    false
}

fn walk(node: &Node, tokens: &[&str], out: &mut Vec<ConnIdx>) {
    if !tokens.is_empty() {
        out.extend(node.greater.iter().map(|sub| sub.conn));
    }
    if tokens.is_empty() {
        out.extend(node.exact.iter().map(|sub| sub.conn));
        return;
    }
    if let Some(child) = node.literals.get(tokens[0]) {
        walk(child, &tokens[1..], out);
    }
    if let Some(child) = node.star.as_deref() {
        walk(child, &tokens[1..], out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn idx(n: u32) -> ConnIdx {
        ConnIdx(n)
    }

    #[test]
    fn exact_star_greater_and_tenant_isolation() {
        let list = Sublist::new();
        let a = TenantId(1);
        let b = TenantId(2);
        list.subscribe_new(a, idx(1), "foo.bar");
        list.subscribe_new(a, idx(2), "foo.*");
        list.subscribe_new(a, idx(3), "foo.>");
        list.subscribe_new(b, idx(9), "foo.bar");

        let exact = list.matches(a, "foo.bar");
        assert!(exact.contains(&idx(1)));
        assert!(exact.contains(&idx(2)));
        assert!(exact.contains(&idx(3)));
        assert!(!exact.contains(&idx(9)));

        let deep = list.matches(a, "foo.bar.baz");
        assert!(!deep.contains(&idx(1)));
        assert!(!deep.contains(&idx(2)));
        assert!(deep.contains(&idx(3)));

        assert!(list.matches(b, "foo.bar") == vec![idx(9)]);
        assert!(list.matches(a, "other").is_empty());
    }

    #[test]
    fn generation_bumps_and_stale_cache_misses() {
        let list = Sublist::new();
        let tenant = TenantId(4);
        assert_eq!(list.generation(tenant), 0);
        list.subscribe_new(tenant, idx(1), "news");
        assert_eq!(list.generation(tenant), 1);
        assert_eq!(list.matches(tenant, "news"), vec![idx(1)]);
        let stamped = list.cache_generation(tenant, "news").unwrap();
        assert_eq!(stamped, 1);

        let removed = list.unsubscribe(tenant, idx(1), "news").unwrap();
        assert!(!removed.as_str().is_empty());
        assert!(list.generation(tenant) > stamped);
        assert_eq!(list.cache_generation(tenant, "news"), Some(stamped));
        assert!(list.matches(tenant, "news").is_empty());
        assert_eq!(
            list.cache_generation(tenant, "news"),
            Some(list.generation(tenant))
        );
    }
}
