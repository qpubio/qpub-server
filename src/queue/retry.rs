//! Go-compatible nack retry delays (edefc7c router).
#![allow(dead_code)]

/// Milliseconds until a nacked job becomes claimable again.
/// When `explicit_ms` is Some and > 0, use it; else `attempt² × 1 minute`.
pub fn nack_delay_ms(attempt: i32, explicit_ms: Option<u64>) -> u64 {
    if let Some(ms) = explicit_ms {
        if ms > 0 {
            return ms;
        }
    }
    let a = u64::try_from(attempt).unwrap_or(0);
    a.saturating_mul(a).saturating_mul(60_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_delay_wins() {
        assert_eq!(nack_delay_ms(2, Some(50)), 50);
    }

    #[test]
    fn default_quadratic_minutes() {
        assert_eq!(nack_delay_ms(1, None), 60_000);
        assert_eq!(nack_delay_ms(2, None), 4 * 60_000);
        assert_eq!(nack_delay_ms(3, Some(0)), 9 * 60_000);
    }
}
