use std::time::Duration;
use uuid::Uuid;

pub fn exponential(attempt: usize, initial: Duration, maximum: Duration) -> Duration {
    let multiplier = 1u32.checked_shl(attempt.min(20) as u32).unwrap_or(u32::MAX);
    let base = initial.saturating_mul(multiplier).min(maximum);
    let jitter = if base.is_zero() {
        Duration::ZERO
    } else {
        Duration::from_millis((Uuid::now_v7().as_u128() % (base.as_millis() / 4 + 1)) as u64)
    };
    base.saturating_add(jitter).min(maximum)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exponential_delay_is_bounded() {
        let initial = Duration::from_millis(100);
        let maximum = Duration::from_secs(2);
        for attempt in 0..100 {
            let delay = exponential(attempt, initial, maximum);
            assert!(delay >= initial);
            assert!(delay <= maximum);
        }
        assert!(exponential(0, initial, maximum) <= Duration::from_millis(125));
    }
}
