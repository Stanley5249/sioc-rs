//! Reconnection delays, like socket.io-client's `Backoff` from backo2.

use std::time::Duration;

#[cfg(verus_only)]
use vstd::prelude::*;

use crate::client::ReconnectionConfig;

/// Attempt `n` waits `delay * 2^n`, moved up or down by a random share of up
/// to `randomization_factor` of itself, and capped at `delay_max`.
#[derive(Debug)]
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Backoff {
    config: ReconnectionConfig,
    attempts: u32,
    rng: fastrand::Rng,
}

#[cfg(verus_only)]
verus! {

impl Backoff {
    /// How many attempts are left, if there is a limit.
    pub(crate) closed spec fn left(self) -> Option<int> {
        match self.config.attempts {
            Some(max) => Some(if self.attempts < max { max - self.attempts } else { 0 }),
            None => None,
        }
    }

    pub(crate) closed spec fn limit(self) -> Option<int> {
        match self.config.attempts {
            Some(max) => Some(max as int),
            None => None,
        }
    }
}

} // verus!

#[cfg_attr(verus_only, verus_verify)]
impl Backoff {
    #[cfg_attr(verus_only, verus_spec(out => ensures out.left() == out.limit()))]
    pub(crate) fn new(config: ReconnectionConfig, rng: fastrand::Rng) -> Self {
        Self {
            config,
            attempts: 0,
            rng,
        }
    }

    /// Counts an attempt and returns its delay, or `None` once the attempts
    /// ran out.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        final(self).limit() == old(self).limit(),
        out is None <==> old(self).left() == Some(0int),
        out is Some && old(self).left() is Some ==> final(self).left() == Some(old(self).left()->0 - 1),
    ))]
    pub(crate) fn next_delay(&mut self) -> Option<Duration> {
        match self.config.attempts {
            Some(max) if self.attempts >= max => return None,
            _ => {}
        }
        let delay = delay(&self.config, self.attempts, self.rng.f64());
        self.attempts = self.attempts.saturating_add(1);
        Some(delay)
    }

    #[cfg_attr(verus_only, verus_spec(ensures
        final(self).limit() == old(self).limit(),
        final(self).left() == old(self).limit(),
    ))]
    pub(crate) fn reset(&mut self) {
        self.attempts = 0;
    }
}

/// `random` is at least 0 and less than 1.
#[cfg_attr(verus_only, verus_verify(external_body))]
fn delay(config: &ReconnectionConfig, attempts: u32, random: f64) -> Duration {
    // As in JS, a factor outside 0 to 1 means no jitter.
    let factor = Some(config.randomization_factor).filter(|factor| (0.0..=1.0).contains(factor));
    // Both operands stay finite, so a zero delay stays zero and jitter never
    // subtracts infinity from infinity.
    let exponent = i32::try_from(attempts).unwrap_or(i32::MAX);
    let millis = config.delay.as_secs_f64() * 1000.0 * 2_f64.powi(exponent).min(f64::MAX);
    let millis = millis.min(f64::MAX);
    let deviation = (random * factor.unwrap_or(0.0) * millis).floor();
    // One random number picks both the deviation and its sign, as in JS.
    let sign = if (random * 10.0).floor() % 2.0 == 0.0 {
        -1.0
    } else {
        1.0
    };
    let cap = config.delay_max.as_secs_f64();
    let seconds = (millis + sign * deviation).clamp(0.0, cap * 1000.0).floor() / 1000.0;
    // The cap may round past `Duration::MAX` as a float, so it is kept exact.
    if seconds >= cap {
        config.delay_max
    } else {
        Duration::from_secs_f64(seconds)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backoff(
        delay: Duration,
        delay_max: Duration,
        factor: f64,
        attempts: Option<u32>,
    ) -> Backoff {
        let config = ReconnectionConfig {
            attempts,
            delay,
            delay_max,
            randomization_factor: factor,
        };
        Backoff::new(config, fastrand::Rng::with_seed(7))
    }

    #[test]
    fn delays_double_up_to_the_cap_until_the_attempts_run_out() {
        let mut backoff = backoff(Duration::from_secs(1), Duration::from_secs(5), 1.5, Some(5));
        let delays: Vec<_> = std::iter::from_fn(|| backoff.next_delay())
            .map(|delay| delay.as_millis())
            .collect();
        assert_eq!(delays, [1000, 2000, 4000, 5000, 5000]);
        backoff.reset();
        assert_eq!(backoff.next_delay(), Some(Duration::from_secs(1)));
    }

    #[test]
    fn jitter_stays_within_the_factor() {
        let mut backoff = backoff(Duration::from_secs(1), Duration::from_secs(5), 0.5, None);
        let delays: Vec<_> = std::iter::repeat_with(|| {
            backoff.reset();
            backoff.next_delay().unwrap().as_millis()
        })
        .take(100)
        .collect();
        assert!(delays.iter().all(|delay| (500..=1500).contains(delay)));
        assert!(delays.iter().any(|delay| *delay < 750));
        assert!(delays.iter().any(|delay| *delay > 1250));
    }

    #[test]
    fn extreme_values_keep_zero_delays_and_exact_caps() {
        let cap = Duration::from_micros(2500);
        for (delay, delay_max, expected) in [
            (Duration::ZERO, Duration::MAX, Duration::ZERO),
            (Duration::from_nanos(1), cap, Duration::from_millis(2)),
            (Duration::from_nanos(1), Duration::MAX, Duration::MAX),
            (Duration::MAX, cap, Duration::from_millis(2)),
            (Duration::MAX, Duration::MAX, Duration::MAX),
        ] {
            for factor in [0.0, 0.5, 1.0] {
                let mut backoff = backoff(delay, delay_max, factor, None);
                backoff.attempts = u32::MAX - 1;
                let delays: [_; 3] = std::array::from_fn(|_| backoff.next_delay());
                assert_eq!(delays, [Some(expected); 3]);
            }
        }
    }
}
