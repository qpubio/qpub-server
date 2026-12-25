//! Per-tenant token buckets. Unlimited limits return before any atomic op.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::id::TenantId;

pub trait Millis: Send + Sync {
    fn now_ms(&self) -> i64;
}

struct MonoClock {
    start: Instant,
}

impl Millis for MonoClock {
    fn now_ms(&self) -> i64 {
        self.start.elapsed().as_millis() as i64
    }
}

#[cfg(test)]
pub struct FakeClock {
    now: AtomicI64,
}

#[cfg(test)]
impl FakeClock {
    pub fn new(now: i64) -> Arc<Self> {
        Arc::new(Self {
            now: AtomicI64::new(now),
        })
    }

    pub fn set(&self, now: i64) {
        self.now.store(now, Ordering::SeqCst);
    }
}

#[cfg(test)]
impl Millis for FakeClock {
    fn now_ms(&self) -> i64 {
        self.now.load(Ordering::SeqCst)
    }
}

struct Bucket {
    tokens: AtomicI64,
    last_ms: AtomicI64,
    limit: AtomicI64,
}

impl Bucket {
    fn new() -> Self {
        Self {
            tokens: AtomicI64::new(0),
            last_ms: AtomicI64::new(0),
            limit: AtomicI64::new(0),
        }
    }
}

struct TenantBuckets {
    inbound: Bucket,
    outbound: Bucket,
    enqueue: Bucket,
    dequeue: Bucket,
}

impl TenantBuckets {
    fn new() -> Self {
        Self {
            inbound: Bucket::new(),
            outbound: Bucket::new(),
            enqueue: Bucket::new(),
            dequeue: Bucket::new(),
        }
    }
}

pub struct RateLimiter {
    tenants: Mutex<HashMap<TenantId, Arc<TenantBuckets>>>,
    clock: Arc<dyn Millis>,
}

impl RateLimiter {
    pub fn new() -> Self {
        Self::with_clock(Arc::new(MonoClock {
            start: Instant::now(),
        }))
    }

    pub fn with_clock(clock: Arc<dyn Millis>) -> Self {
        Self {
            tenants: Mutex::new(HashMap::new()),
            clock,
        }
    }

    pub fn allow_inbound(&self, tenant: TenantId, limit: i64) -> bool {
        self.allow(tenant, limit, |b| &b.inbound)
    }

    pub fn allow_outbound(&self, tenant: TenantId, limit: i64) -> bool {
        self.allow(tenant, limit, |b| &b.outbound)
    }

    pub fn allow_enqueue(&self, tenant: TenantId, limit: i64) -> bool {
        self.allow(tenant, limit, |b| &b.enqueue)
    }

    pub fn allow_dequeue(&self, tenant: TenantId, limit: i64) -> bool {
        self.allow(tenant, limit, |b| &b.dequeue)
    }

    fn allow(
        &self,
        tenant: TenantId,
        limit: i64,
        pick: impl Fn(&TenantBuckets) -> &Bucket,
    ) -> bool {
        if limit <= 0 {
            return true;
        }
        let buckets = self.buckets(tenant);
        allow_bucket(pick(&buckets), limit, self.clock.now_ms())
    }

    fn buckets(&self, tenant: TenantId) -> Arc<TenantBuckets> {
        let mut tenants = self.tenants.lock().expect("ratelimit");
        tenants
            .entry(tenant)
            .or_insert_with(|| Arc::new(TenantBuckets::new()))
            .clone()
    }
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

fn allow_bucket(bucket: &Bucket, limit: i64, now: i64) -> bool {
    loop {
        let stored = bucket.limit.load(Ordering::Acquire);
        if stored != limit {
            if bucket
                .limit
                .compare_exchange(stored, limit, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                bucket.tokens.store(limit, Ordering::Release);
                bucket.last_ms.store(now, Ordering::Release);
            }
            continue;
        }
        let last = bucket.last_ms.load(Ordering::Acquire);
        let tokens = bucket.tokens.load(Ordering::Acquire);
        let elapsed = now.saturating_sub(last).max(0);
        let refill = elapsed.saturating_mul(limit) / 1000;
        let filled = tokens.saturating_add(refill).min(limit);
        if filled < 1 {
            if refill == 0 {
                return false;
            }
            if bucket
                .tokens
                .compare_exchange(tokens, filled, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                let _ =
                    bucket
                        .last_ms
                        .compare_exchange(last, now, Ordering::AcqRel, Ordering::Acquire);
                return false;
            }
            continue;
        }
        let next = filled - 1;
        if bucket
            .tokens
            .compare_exchange(tokens, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            if refill > 0 || last == 0 {
                let _ =
                    bucket
                        .last_ms
                        .compare_exchange(last, now, Ordering::AcqRel, Ordering::Acquire);
            }
            return true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fake_clock_admits_two_then_denies() {
        let clock = FakeClock::new(0);
        let limiter = RateLimiter::with_clock(clock.clone());
        let tenant = TenantId(1);
        assert!(limiter.allow_inbound(tenant, 2));
        assert!(limiter.allow_inbound(tenant, 2));
        assert!(!limiter.allow_inbound(tenant, 2));
        clock.set(1000);
        assert!(limiter.allow_inbound(tenant, 2));
    }

    #[test]
    fn unlimited_skips_buckets() {
        let limiter = RateLimiter::new();
        assert!(limiter.allow_inbound(TenantId(9), -1));
        assert!(limiter.allow_inbound(TenantId(9), 0));
        assert!(limiter.tenants.lock().unwrap().is_empty());
    }

    #[test]
    fn raised_limit_is_usable_immediately() {
        let clock = FakeClock::new(0);
        let limiter = RateLimiter::with_clock(clock);
        let tenant = TenantId(3);
        assert!(limiter.allow_inbound(tenant, 1));
        assert!(!limiter.allow_inbound(tenant, 1));
        assert!(limiter.allow_inbound(tenant, 4));
    }
}
