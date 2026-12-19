//! Fair-use limits towards an exchange (NFR-10): request budgets, cooldown
//! after a rate-limit response, and reconnect backoff.

use std::{collections::VecDeque, sync::Mutex, time::Duration};

use rand::Rng;
use tokio::time::{Instant, sleep_until};

/// At most `max` permits in any sliding window of length `per`.
///
/// Exchanges limit by IP address. When several nodes share an egress IP, the
/// configured budget must be that IP's share, not the exchange's full limit.
pub struct Budget {
    max: usize,
    per: Duration,
    used: Mutex<VecDeque<Instant>>,
}

impl Budget {
    pub fn new(max: usize, per: Duration) -> Self {
        Self { max, per, used: Mutex::new(VecDeque::new()) }
    }

    pub async fn acquire(&self) {
        while let Some(free_at) = self.try_acquire(Instant::now()) {
            sleep_until(free_at).await;
        }
    }

    /// Takes a permit, or returns when the next one becomes free.
    fn try_acquire(&self, now: Instant) -> Option<Instant> {
        let mut used = self.used.lock().expect("budget lock");
        while used.front().is_some_and(|at| now.saturating_duration_since(*at) >= self.per) {
            used.pop_front();
        }
        if used.len() < self.max {
            used.push_back(now);
            return None;
        }
        used.front().map(|at| *at + self.per)
    }

    pub fn remaining(&self) -> usize {
        let now = Instant::now();
        let used = self.used.lock().expect("budget lock");
        let active = used.iter().filter(|at| now.saturating_duration_since(**at) < self.per).count();
        self.max - active
    }
}

/// A pause that applies to every caller, set by a 429, 418, or 403 response.
#[derive(Default)]
pub struct Cooldown(Mutex<Option<Instant>>);

impl Cooldown {
    pub fn start(&self, duration: Duration) {
        let until = Instant::now() + duration;
        let mut current = self.0.lock().expect("cooldown lock");
        *current = (*current).max(Some(until));
    }

    pub fn remaining(&self) -> Option<Duration> {
        let until = *self.0.lock().expect("cooldown lock");
        until.and_then(|at| at.checked_duration_since(Instant::now())).filter(|d| !d.is_zero())
    }

    pub async fn wait(&self) {
        while let Some(left) = self.remaining() {
            tokio::time::sleep(left).await;
        }
    }
}

/// Exponential backoff with full jitter.
pub struct Backoff {
    cap: Duration,
    failures: u32,
}

impl Backoff {
    const BASE: Duration = Duration::from_millis(500);

    pub fn new(cap: Duration) -> Self {
        Self { cap, failures: 0 }
    }

    pub fn reset(&mut self) {
        self.failures = 0;
    }

    pub fn next(&mut self) -> Duration {
        let ceiling = Self::BASE.saturating_mul(1 << self.failures.min(16)).min(self.cap);
        self.failures += 1;
        rand::rng().random_range(Duration::ZERO..=ceiling)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn budget_spreads_calls_over_the_window() {
        let budget = Budget::new(2, Duration::from_secs(60));
        let start = Instant::now();
        for _ in 0..5 {
            budget.acquire().await;
        }
        assert_eq!((Instant::now() - start).as_secs(), 120);
        assert_eq!(budget.remaining(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn cooldown_keeps_the_longest_pause() {
        let cooldown = Cooldown::default();
        cooldown.start(Duration::from_secs(60));
        cooldown.start(Duration::from_secs(5));
        let start = Instant::now();
        cooldown.wait().await;
        assert!((Instant::now() - start).as_secs() >= 59);
        assert!(cooldown.remaining().is_none());
    }

    #[test]
    fn backoff_never_exceeds_its_cap() {
        let mut backoff = Backoff::new(Duration::from_secs(15));
        assert!((0..100).all(|_| backoff.next() <= Duration::from_secs(15)));
    }
}
