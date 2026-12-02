use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RandomPurpose {
    CookieNonce,
    SessionId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScorerError {
    ClockUnavailable,
    RandomUnavailable(RandomPurpose),
}

impl ScorerError {
    pub fn fail_open_reason(self) -> &'static str {
        "internal-error"
    }
}

pub trait ScorerRuntime {
    fn elapsed_since_epoch(&self) -> Result<Duration, &'static str>;
    fn fill_random(&self, bytes: &mut [u8]) -> Result<(), &'static str>;
}

pub struct HostRuntime;

impl ScorerRuntime for HostRuntime {
    fn elapsed_since_epoch(&self) -> Result<Duration, &'static str> {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "clock_unavailable")
    }

    fn fill_random(&self, bytes: &mut [u8]) -> Result<(), &'static str> {
        compute_common::runtime::fill_random(bytes)
    }
}

pub fn request_time<R: ScorerRuntime>(runtime: &R) -> Result<Duration, ScorerError> {
    runtime
        .elapsed_since_epoch()
        .map_err(|_| ScorerError::ClockUnavailable)
}

pub fn random_bytes<const N: usize, R: ScorerRuntime>(
    runtime: &R,
    purpose: RandomPurpose,
) -> Result<[u8; N], ScorerError> {
    let mut bytes = [0; N];
    runtime
        .fill_random(&mut bytes)
        .map_err(|_| ScorerError::RandomUnavailable(purpose))?;
    Ok(bytes)
}

pub fn cookie_nonce<const N: usize, R: ScorerRuntime>(runtime: &R) -> Result<[u8; N], ScorerError> {
    random_bytes(runtime, RandomPurpose::CookieNonce)
}

pub fn session_id<const N: usize, R: ScorerRuntime>(runtime: &R) -> Result<[u8; N], ScorerError> {
    random_bytes(runtime, RandomPurpose::SessionId)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FailingClock;

    impl ScorerRuntime for FailingClock {
        fn elapsed_since_epoch(&self) -> Result<Duration, &'static str> {
            Err("clock_unavailable")
        }

        fn fill_random(&self, _bytes: &mut [u8]) -> Result<(), &'static str> {
            Ok(())
        }
    }

    struct FailingRandom;

    impl ScorerRuntime for FailingRandom {
        fn elapsed_since_epoch(&self) -> Result<Duration, &'static str> {
            Ok(Duration::from_secs(1_000))
        }

        fn fill_random(&self, _bytes: &mut [u8]) -> Result<(), &'static str> {
            Err("rng_failed")
        }
    }

    #[test]
    fn host_clock_failure_maps_to_documented_fail_open_reason() {
        let error = request_time(&FailingClock).unwrap_err();
        assert_eq!(error.fail_open_reason(), "internal-error");
    }

    #[test]
    fn nonce_rng_failure_maps_to_documented_fail_open_reason() {
        let error = cookie_nonce::<12, _>(&FailingRandom).unwrap_err();
        assert_eq!(error.fail_open_reason(), "internal-error");
    }

    #[test]
    fn session_id_rng_failure_maps_to_documented_fail_open_reason() {
        let error = session_id::<6, _>(&FailingRandom).unwrap_err();
        assert_eq!(error.fail_open_reason(), "internal-error");
    }
}
