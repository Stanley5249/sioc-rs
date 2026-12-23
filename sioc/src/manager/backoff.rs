//! Reconnection delays, like socket.io-client's `Backoff` from backo2.

use std::time::Duration;

use crate::client::ReconnectionConfig;

/// Attempt `n` waits `delay * 2^n`, moved up or down by a random share of up
/// to `randomization_factor` of itself, and capped at `delay_max`.
#[derive(Debug)]
pub(crate) struct Backoff {
    config: ReconnectionConfig,
    attempts: u32,
    rng: fastrand::Rng,
}

impl Backoff {
    pub fn new(mut config: ReconnectionConfig, rng: fastrand::Rng) -> Self {
        // As in JS, a factor outside 0 to 1 means no jitter.
        if !(config.randomization_factor > 0.0 && config.randomization_factor <= 1.0) {
            config.randomization_factor = 0.0;
        }
        Self {
            config,
            attempts: 0,
            rng,
        }
    }

    /// Counts an attempt and returns its delay, or `None` once the attempts
    /// ran out.
    pub fn next_delay(&mut self) -> Option<Duration> {
        let ReconnectionConfig {
            attempts,
            delay,
            delay_max,
            randomization_factor,
        } = self.config;
        if attempts.is_some_and(|max| self.attempts >= max) {
            return None;
        }
        // Both operands stay finite, so a zero delay stays zero and jitter
        // never subtracts infinity from infinity.
        let exponent = i32::try_from(self.attempts).unwrap_or(i32::MAX);
        let millis =
            (delay.as_secs_f64() * 1000.0 * 2_f64.powi(exponent).min(f64::MAX)).min(f64::MAX);
        self.attempts = self.attempts.saturating_add(1);

        let random = self.rng.f64();
        let deviation = (random * randomization_factor * millis).floor();
        // One random number picks both the deviation and its sign, as in JS.
        let millis = if (random * 10.0).floor() % 2.0 == 0.0 {
            millis - deviation
        } else {
            millis + deviation
        };
        let seconds = millis.clamp(0.0, delay_max.as_secs_f64() * 1000.0).floor() / 1000.0;
        // The cap may round past `Duration::MAX` as a float, so it is kept
        // exact.
        Some(if seconds >= delay_max.as_secs_f64() {
            delay_max
        } else {
            Duration::from_secs_f64(seconds)
        })
    }

    pub fn reset(&mut self) {
        self.attempts = 0;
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
