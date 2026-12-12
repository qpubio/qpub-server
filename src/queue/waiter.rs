//! Long-poll waiters woken when the queue shard applies new ready work.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use tokio::sync::Notify;

use crate::id::ProjectId;

#[derive(Clone, Debug, Eq)]
pub struct WaitKey {
    pub project: ProjectId,
    pub queue: String,
}

impl PartialEq for WaitKey {
    fn eq(&self, other: &Self) -> bool {
        self.project == other.project && self.queue == other.queue
    }
}

impl Hash for WaitKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.project.hash(state);
        self.queue.hash(state);
    }
}

#[derive(Default)]
pub struct WaiterRegistry {
    inner: HashMap<WaitKey, Arc<Notify>>,
    pending: HashMap<WaitKey, u32>,
}

impl WaiterRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn wake(&mut self, key: &WaitKey) {
        *self.pending.entry(key.clone()).or_default() += 1;
        if let Some(n) = self.inner.get(key) {
            n.notify_waiters();
        }
    }

    pub fn consume_pending(&mut self, key: &WaitKey) -> bool {
        match self.pending.get_mut(key) {
            Some(count) if *count > 0 => {
                *count -= 1;
                true
            }
            _ => false,
        }
    }

    pub fn notify_for(&mut self, key: &WaitKey) -> Arc<Notify> {
        self.inner
            .entry(key.clone())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }
}
