//! Rendezvous (HRW) hashing over live cluster node ids (P10+ routing uses this).
#![allow(dead_code)]

use xxhash_rust::xxh64::Xxh64;

/// Picks the owning node for `key` among `members` (must be sorted for stable HRW).
pub fn hrw_owner(members: &[String], key: &[u8]) -> Option<String> {
    let mut best_id: Option<&String> = None;
    let mut best_score = 0u64;
    for id in members {
        let score = hrw_score(id, key);
        if best_id.is_none() || score > best_score {
            best_score = score;
            best_id = Some(id);
        }
    }
    best_id.cloned()
}

fn hrw_score(member_id: &str, key: &[u8]) -> u64 {
    let mut h = Xxh64::new(0);
    h.update(key);
    h.update(member_id.as_bytes());
    h.digest()
}

/// Sorted alive node ids for HRW input.
pub fn alive_node_ids(members: &[super::MemberView]) -> Vec<String> {
    let mut ids: Vec<String> = members
        .iter()
        .filter(|m| m.state == super::MemberState::Alive)
        .map(|m| m.node_id.clone())
        .collect();
    ids.sort();
    ids
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn removal_only_moves_keys_owned_by_removed_node() {
        let nodes: Vec<String> = (1..=5).map(|n| format!("node-{n}")).collect();
        let keys: Vec<Vec<u8>> = (0..10_000)
            .map(|i| format!("key-{i}").into_bytes())
            .collect();

        let owners_before: Vec<String> =
            keys.iter().map(|k| hrw_owner(&nodes, k).unwrap()).collect();

        let removed = "node-3".to_string();
        let survivors: Vec<String> = nodes.iter().filter(|n| **n != removed).cloned().collect();

        for (key, owner_before) in keys.iter().zip(&owners_before) {
            let owner_after = hrw_owner(&survivors, key).unwrap();
            if owner_before != &removed {
                assert_eq!(
                    owner_before,
                    &owner_after,
                    "key {:?} moved from {} to {} but should stay",
                    String::from_utf8_lossy(key),
                    owner_before,
                    owner_after
                );
            }
        }

        let moved = owners_before.iter().filter(|o| **o == removed).count();
        assert!(
            moved > 0,
            "sanity: removed node should have owned some keys"
        );
    }
}
