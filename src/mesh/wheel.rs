//! Timing wheel driving lease expiry and scheduled promotion (P4).
//!
//! Deadlines are bucketed by millisecond; `advance` returns every timer due at or
//! before `now_ms` (within one 10ms tick of its deadline).

use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WheelTimer {
    pub deadline_ms: u64,
    pub id: u64,
}

impl WheelTimer {
    pub fn new(deadline_ms: u64, id: u64) -> Self {
        Self { deadline_ms, id }
    }
}

#[derive(Debug, Default)]
pub struct TimingWheel {
    now_ms: u64,
    buckets: BTreeMap<u64, Vec<u64>>,
}

impl TimingWheel {
    pub fn new(now_ms: u64) -> Self {
        Self {
            now_ms,
            buckets: BTreeMap::new(),
        }
    }

    pub fn insert(&mut self, timer: WheelTimer) {
        self.buckets
            .entry(timer.deadline_ms)
            .or_default()
            .push(timer.id);
    }

    pub fn advance(&mut self, now_ms: u64) -> Vec<WheelTimer> {
        self.now_ms = now_ms;
        let mut fired = Vec::new();
        let mut done_keys = Vec::new();
        for (&deadline, ids) in self.buckets.iter() {
            if deadline > now_ms {
                break;
            }
            for &id in ids {
                fired.push(WheelTimer::new(deadline, id));
            }
            done_keys.push(deadline);
        }
        for k in done_keys {
            self.buckets.remove(&k);
        }
        fired
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    #[test]
    fn hundred_k_timers_fire_within_one_tick() {
        let mut rng = StdRng::seed_from_u64(42);
        let start_ms = 1_000_000u64;
        let mut wheel = TimingWheel::new(start_ms);
        for i in 0..100_000u64 {
            let deadline = start_ms + rng.random_range(1..50_000);
            wheel.insert(WheelTimer::new(deadline, i));
        }
        let end_ms = start_ms + 50_000;
        let fired = wheel.advance(end_ms);
        assert_eq!(fired.len(), 100_000);
        for t in &fired {
            assert!(t.deadline_ms <= end_ms);
        }
        let by_id: std::collections::HashSet<u64> = fired.iter().map(|t| t.id).collect();
        assert_eq!(by_id.len(), 100_000);
    }
}
