//! Long-poll waiters woken when the queue shard applies new ready work.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use tokio::sync::Notify;

use crate::id::TenantId;

#[derive(Clone, Debug, Eq)]
pub struct WaitKey {
    pub tenant: TenantId,
    pub queue: String,
}

impl PartialEq for WaitKey {
    fn eq(&self, other: &Self) -> bool {
        self.tenant == other.tenant && self.queue == other.queue
    }
}

impl Hash for WaitKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.tenant.hash(state);
        self.queue.hash(state);
    }
}

struct WaitSlot {
    notify: Arc<Notify>,
    waiters: u32,
}

#[derive(Default)]
pub struct WaiterRegistry {
    inner: HashMap<WaitKey, WaitSlot>,
    pending: HashMap<WaitKey, u32>,
}

impl WaiterRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn wake(&mut self, key: &WaitKey) {
        *self.pending.entry(key.clone()).or_default() += 1;
        if let Some(slot) = self.inner.get(key) {
            slot.notify.notify_waiters();
        }
    }

    pub fn wake_remote(&mut self, key: &WaitKey) {
        self.wake(key);
    }

    pub fn consume_pending(&mut self, key: &WaitKey) -> bool {
        match self.pending.get_mut(key) {
            Some(count) if *count > 0 => {
                *count -= 1;
                if *count == 0 {
                    self.pending.remove(key);
                }
                true
            }
            _ => false,
        }
    }

    pub fn enter(&mut self, key: &WaitKey) -> Arc<Notify> {
        let slot = self.inner.entry(key.clone()).or_insert_with(|| WaitSlot {
            notify: Arc::new(Notify::new()),
            waiters: 0,
        });
        slot.waiters = slot.waiters.saturating_add(1);
        slot.notify.clone()
    }

    pub fn notify_clone(&self, key: &WaitKey) -> Arc<Notify> {
        self.inner
            .get(key)
            .map(|slot| slot.notify.clone())
            .unwrap_or_else(|| Arc::new(Notify::new()))
    }

    pub fn leave(&mut self, key: &WaitKey) {
        let drop_slot = if let Some(slot) = self.inner.get_mut(key) {
            slot.waiters = slot.waiters.saturating_sub(1);
            slot.waiters == 0
        } else {
            false
        };
        if drop_slot {
            self.inner.remove(key);
            if self.pending.get(key).copied().unwrap_or(0) == 0 {
                self.pending.remove(key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::TenantId;

    fn key() -> WaitKey {
        WaitKey {
            tenant: TenantId(1),
            queue: "q".into(),
        }
    }

    #[test]
    fn remote_wake_before_waiter_is_kept() {
        let mut reg = WaiterRegistry::new();
        let k = key();
        reg.wake_remote(&k);
        assert!(reg.consume_pending(&k));
        assert!(!reg.consume_pending(&k));
    }

    #[test]
    fn wake_after_enter_is_consumed_on_next_claim() {
        let mut reg = WaiterRegistry::new();
        let k = key();
        let _n = reg.enter(&k);
        assert!(!reg.consume_pending(&k));
        reg.wake_remote(&k);
        assert!(reg.consume_pending(&k));
        reg.leave(&k);
    }

    #[test]
    fn leave_drops_idle_waiter_entry() {
        let mut reg = WaiterRegistry::new();
        let k = key();
        let _n = reg.enter(&k);
        assert!(reg.inner.contains_key(&k));
        reg.leave(&k);
        assert!(!reg.inner.contains_key(&k));
    }
}
