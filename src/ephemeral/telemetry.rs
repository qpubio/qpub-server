//! Per-tenant counters for the control stats route.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use crate::id::TenantId;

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
    tenants: Mutex<BTreeMap<TenantId, Arc<Counters>>>,
}

impl Telemetry {
    pub fn new() -> Self {
        Self::default()
    }

    fn row(&self, tenant: TenantId) -> Arc<Counters> {
        let mut tenants = self.tenants.lock().expect("telemetry");
        tenants
            .entry(tenant)
            .or_insert_with(|| Arc::new(Counters::default()))
            .clone()
    }

    /// One accepted publish. `payload_bytes` is the inbound text frame.
    pub fn record_publish(&self, tenant: TenantId, payload_bytes: i64) {
        let row = self.row(tenant);
        row.msg_in.fetch_add(1, Ordering::Relaxed);
        row.bw_in.fetch_add(payload_bytes, Ordering::Relaxed);
    }

    /// One delivered action-10 frame.
    pub fn record_delivery(&self, tenant: TenantId, frame_bytes: i64) {
        let row = self.row(tenant);
        row.msg_out.fetch_add(1, Ordering::Relaxed);
        row.bw_out.fetch_add(frame_bytes, Ordering::Relaxed);
    }

    pub fn record_drop(&self, tenant: TenantId) {
        self.row(tenant).msg_drop.fetch_add(1, Ordering::Relaxed);
    }

    pub fn add_conn(&self, tenant: TenantId, delta: i64) {
        self.row(tenant).conn.fetch_add(delta, Ordering::Relaxed);
    }

    pub fn set_live(&self, tenant: TenantId, chan: i64, sub: i64) {
        let row = self.row(tenant);
        row.chan.store(chan, Ordering::Relaxed);
        row.sub.store(sub, Ordering::Relaxed);
    }

    pub fn snapshot(&self, tenant: TenantId) -> BTreeMap<String, i64> {
        let counters = self
            .tenants
            .lock()
            .expect("telemetry")
            .get(&tenant)
            .cloned();
        read_all(counters.as_deref())
    }

    pub fn rollup(&self) -> BTreeMap<String, i64> {
        let tenants = self.tenants.lock().expect("telemetry");
        let mut stats = empty_stats();
        for row in tenants.values() {
            add_map(&mut stats, &read_all(Some(row)));
        }
        stats
    }

    /// Swap accumulating counters to zero. Gauges stay.
    pub fn harvest(&self) -> Vec<(TenantId, BTreeMap<String, i64>)> {
        let tenants = self.tenants.lock().expect("telemetry");
        tenants
            .iter()
            .map(|(id, row)| {
                (
                    *id,
                    BTreeMap::from([
                        ("bw:in".to_string(), row.bw_in.swap(0, Ordering::AcqRel)),
                        ("bw:out".to_string(), row.bw_out.swap(0, Ordering::AcqRel)),
                        (
                            "msg:drop".to_string(),
                            row.msg_drop.swap(0, Ordering::AcqRel),
                        ),
                        ("msg:in".to_string(), row.msg_in.swap(0, Ordering::AcqRel)),
                        ("msg:out".to_string(), row.msg_out.swap(0, Ordering::AcqRel)),
                    ]),
                )
            })
            .collect()
    }
}

fn empty_stats() -> BTreeMap<String, i64> {
    BTreeMap::from([
        ("bw:in".to_string(), 0),
        ("bw:out".to_string(), 0),
        ("chan".to_string(), 0),
        ("conn".to_string(), 0),
        ("msg:drop".to_string(), 0),
        ("msg:in".to_string(), 0),
        ("msg:out".to_string(), 0),
        ("sub".to_string(), 0),
    ])
}

fn read_all(row: Option<&Counters>) -> BTreeMap<String, i64> {
    let read = |cell: Option<&AtomicI64>| cell.map(|c| c.load(Ordering::Relaxed)).unwrap_or(0);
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

fn add_map(dst: &mut BTreeMap<String, i64>, src: &BTreeMap<String, i64>) {
    for (k, v) in src {
        *dst.entry(k.clone()).or_insert(0) += *v;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use std::thread;

    #[test]
    fn concurrent_harvest_keeps_every_increment() {
        let tel = Arc::new(Telemetry::new());
        let tenant = TenantId(7);
        let stop = Arc::new(AtomicBool::new(false));
        let harvested = Arc::new(AtomicI64::new(0));
        let published = Arc::new(AtomicI64::new(0));
        let mut joins = Vec::new();
        for _ in 0..4 {
            let tel = Arc::clone(&tel);
            let stop = Arc::clone(&stop);
            let published = Arc::clone(&published);
            joins.push(thread::spawn(move || {
                while !stop.load(AtomicOrdering::Relaxed) {
                    tel.record_publish(tenant, 1);
                    published.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }
        for _ in 0..2 {
            let tel = Arc::clone(&tel);
            let stop = Arc::clone(&stop);
            let harvested = Arc::clone(&harvested);
            joins.push(thread::spawn(move || {
                while !stop.load(AtomicOrdering::Relaxed) {
                    for (_, stats) in tel.harvest() {
                        harvested.fetch_add(stats["msg:in"], Ordering::Relaxed);
                    }
                }
            }));
        }
        thread::sleep(std::time::Duration::from_millis(50));
        stop.store(true, AtomicOrdering::Relaxed);
        for join in joins {
            join.join().unwrap();
        }
        for (_, stats) in tel.harvest() {
            harvested.fetch_add(stats["msg:in"], Ordering::Relaxed);
        }
        let snap = tel.snapshot(tenant);
        assert_eq!(snap["msg:in"], 0);
        assert_eq!(
            harvested.load(Ordering::Relaxed),
            published.load(Ordering::Relaxed)
        );
        assert_eq!(snap["conn"], 0);
    }
}
