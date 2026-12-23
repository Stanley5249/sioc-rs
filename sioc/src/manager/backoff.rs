//! Reconnection delays, like socket.io-client's `Backoff` from backo2.

use std::time::Duration;

#[cfg(verus_only)]
use {crate::spec::outside::*, vstd::prelude::*};

use crate::client::ReconnectionConfig;

/// Doubles `delay` for each attempt, moves it up or down by a random share of
/// up to `randomization_factor` of itself, and caps it at `delay_max`.
#[derive(Debug)]
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Backoff {
    config: ReconnectionConfig,
    attempts: u32,
    /// The next delay before jitter and the cap.
    base: Duration,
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

    pub(crate) closed spec fn longest(self) -> Duration {
        self.config.delay_max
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
            base: config.delay,
            rng,
        }
    }

    /// Counts an attempt and returns its delay, or `None` once the attempts
    /// ran out.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        final(self).limit() == old(self).limit(),
        final(self).longest() == old(self).longest(),
        out is None <==> old(self).left() == Some(0int),
        out is Some ==> nanos(out->0) <= nanos(old(self).longest()),
        out is Some && old(self).left() is Some ==> final(self).left() == Some(old(self).left()->0 - 1),
    ))]
    pub(crate) fn next_delay(&mut self) -> Option<Duration> {
        match self.config.attempts {
            Some(max) if self.attempts >= max => return None,
            _ => {}
        }
        let share = share(self.config.randomization_factor, &mut self.rng);
        let part = self.base.checked_div(1000).unwrap_or(self.base);
        let delay = part.saturating_mul(share);
        self.base = self.base.saturating_mul(2);
        self.attempts = self.attempts.saturating_add(1);
        if delay.as_nanos() < self.config.delay_max.as_nanos() {
            Some(delay)
        } else {
            Some(self.config.delay_max)
        }
    }

    #[cfg_attr(verus_only, verus_spec(ensures
        final(self).limit() == old(self).limit(),
        final(self).longest() == old(self).longest(),
        final(self).left() == old(self).limit(),
    ))]
    pub(crate) fn reset(&mut self) {
        self.attempts = 0;
        self.base = self.config.delay;
    }
}

/// How much of the delay to wait, in thousandths. As in JS, a factor outside 0
/// to 1 means no jitter.
#[cfg_attr(verus_only, verus_verify(external_body))]
fn share(factor: f64, rng: &mut fastrand::Rng) -> u32 {
    let factor = Some(factor).filter(|factor| (0.0..=1.0).contains(factor));
    (1000.0 * (1.0 + factor.unwrap_or(0.0) * (rng.f64() * 2.0 - 1.0))) as u32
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
    fn extreme_delays_reach_the_cap_without_overflow() {
        let cap = Duration::from_secs(9);
        for (delay, expected) in [(Duration::ZERO, Duration::ZERO), (Duration::MAX, cap)] {
            for factor in [0.0, 0.5, 1.0] {
                let mut backoff = backoff(delay, cap, factor, None);
                let last = std::iter::from_fn(|| backoff.next_delay()).nth(200);
                assert_eq!(last, Some(expected));
            }
        }
    }
}
