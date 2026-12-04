//! Per-project counters for the control stats route.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use crate::id::ProjectId;

#[derive(Default)]
struct Counters {
    conn: AtomicI64,
    chan: AtomicI64,
    sub: AtomicI64,
    msg_in: AtomicI64,
    msg_out: AtomicI64,
    msg_drop: AtomicI64,
    bw_in: AtomicI64,
    bw_out: AtomicI64,
}

#[derive(Default)]
pub struct Telemetry {
    projects: Mutex<BTreeMap<ProjectId, Arc<Counters>>>,
}

impl Telemetry {
    pub fn new() -> Self {
        Self::default()
    }

    fn row(&self, project: ProjectId) -> Arc<Counters> {
        let mut projects = self.projects.lock().expect("telemetry");
        projects
            .entry(project)
            .or_insert_with(|| Arc::new(Counters::default()))
            .clone()
    }

    /// One accepted publish. `payload_bytes` is the inbound text frame.
    pub fn record_publish(&self, project: ProjectId, payload_bytes: i64) {
        let row = self.row(project);
        row.msg_in.fetch_add(1, Ordering::Relaxed);
        row.bw_in.fetch_add(payload_bytes, Ordering::Relaxed);
    }

    /// One delivered action-10 frame.
    pub fn record_delivery(&self, project: ProjectId, frame_bytes: i64) {
        let row = self.row(project);
        row.msg_out.fetch_add(1, Ordering::Relaxed);
        row.bw_out.fetch_add(frame_bytes, Ordering::Relaxed);
    }

    pub fn record_drop(&self, project: ProjectId) {
        self.row(project).msg_drop.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self, project: ProjectId) -> BTreeMap<String, i64> {
        let counters = self
            .projects
            .lock()
            .expect("telemetry")
            .get(&project)
            .cloned();
        let read = |cell: Option<&AtomicI64>| cell.map(|c| c.load(Ordering::Relaxed)).unwrap_or(0);
        let row = counters.as_ref();
        BTreeMap::from([
            ("bw:in".to_string(), read(row.map(|c| &c.bw_in))),
            ("bw:out".to_string(), read(row.map(|c| &c.bw_out))),
            ("chan".to_string(), read(row.map(|c| &c.chan))),
            ("conn".to_string(), read(row.map(|c| &c.conn))),
            ("msg:drop".to_string(), read(row.map(|c| &c.msg_drop))),
            ("msg:in".to_string(), read(row.map(|c| &c.msg_in))),
            ("msg:out".to_string(), read(row.map(|c| &c.msg_out))),
            ("sub".to_string(), read(row.map(|c| &c.sub))),
        ])
    }
}
