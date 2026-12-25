//! Remote interest: peers that advertised `OP_SUB` for a `(tenant, pattern)`.

use std::collections::{HashMap, HashSet};

use crate::id::TenantId;
use crate::pubsub::pattern::pattern_matches_subject;

#[derive(Default)]
pub struct RemoteInterest {
    by_pattern: HashMap<(TenantId, String), HashSet<String>>,
}

impl RemoteInterest {
    pub fn subscribe(&mut self, peer: &str, tenant: TenantId, pattern: &str) {
        self.by_pattern
            .entry((tenant, pattern.to_string()))
            .or_default()
            .insert(peer.to_string());
    }

    pub fn unsubscribe(&mut self, peer: &str, tenant: TenantId, pattern: &str) {
        let key = (tenant, pattern.to_string());
        if let Some(set) = self.by_pattern.get_mut(&key) {
            set.remove(peer);
            if set.is_empty() {
                self.by_pattern.remove(&key);
            }
        }
    }

    pub fn drop_peer(&mut self, peer: &str) {
        let mut empty = Vec::new();
        for (key, set) in self.by_pattern.iter_mut() {
            set.remove(peer);
            if set.is_empty() {
                empty.push(key.clone());
            }
        }
        for key in empty {
            self.by_pattern.remove(&key);
        }
    }

    /// Peers that may have subscribers for `channel` (one `OP_MSG` each at publish).
    pub fn peers_for_channel(&self, tenant: TenantId, channel: &str) -> HashSet<String> {
        let mut out = HashSet::new();
        for ((t, pattern), peers) in &self.by_pattern {
            if *t == tenant && pattern_matches_subject(pattern, channel) {
                out.extend(peers.iter().cloned());
            }
        }
        out
    }

}
