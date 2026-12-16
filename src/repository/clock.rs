//! The physical writer's clock. Checkpoint transitions receive no clock.
use std::time::{SystemTime, UNIX_EPOCH};

pub trait Clock: Send + Sync {
    fn seconds(&self) -> u64;
}
pub(crate) struct SystemClock;
impl Clock for SystemClock {
    fn seconds(&self) -> u64 {
        unix_seconds(SystemTime::now())
    }
}
fn unix_seconds(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::time::Duration;
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn prop_clock_seconds_and_pre_epoch(secs in 0u64..4_000_000_000, nanos in 0u32..1_000_000_000) {
            let elapsed = Duration::new(secs, nanos);
            prop_assert_eq!(unix_seconds(UNIX_EPOCH + elapsed), secs);
            prop_assert_eq!(unix_seconds(UNIX_EPOCH - elapsed), 0);
        }
    }
}
