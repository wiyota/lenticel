//! How long to wait before the next connection.

use std::time::{Duration, Instant};

/// Discord allows one `Identify` per 5 seconds (for a bot without higher concurrency).
const IDENTIFY_SPACING: Duration = Duration::from_secs(5);
/// Discord resets the bot's token after 1000 `Identify` in 24 hours. One per
/// this interval, plus the burst, is about half of that.
const IDENTIFY_REFILL: Duration = Duration::from_secs(180);
/// New sessions that may start in a row before [`IDENTIFY_REFILL`] applies.
const IDENTIFY_BURST: u32 = 10;
const FIRST_RETRY: Duration = Duration::from_secs(1);
const LONGEST_RETRY: Duration = Duration::from_secs(60);

/// What the next connection will ask Discord for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Purpose {
    Identify,
    Resume,
}

/// Retry backoff and identify budget of one runner.
#[derive(Debug, Clone)]
pub(super) struct Pace {
    retry: Option<Duration>,
    last_identify: Option<Instant>,
    /// When the identify budget will be full again.
    budget_full: Option<Instant>,
}

impl Pace {
    pub(super) const fn new() -> Self {
        Self {
            retry: None,
            last_identify: None,
            budget_full: None,
        }
    }

    /// A session is live: the next failure starts from the shortest retry.
    pub(super) const fn succeeded(&mut self) {
        self.retry = None;
    }

    /// Wait before connecting for `purpose`, counting that connection.
    pub(super) fn before(&mut self, purpose: Purpose, now: Instant) -> Duration {
        let retry = self.retry.unwrap_or(Duration::ZERO);
        self.retry = Some(retry.saturating_mul(2).clamp(FIRST_RETRY, LONGEST_RETRY));
        match purpose {
            Purpose::Resume => retry,
            Purpose::Identify => retry.max(self.identify(now)),
        }
    }

    fn identify(&mut self, now: Instant) -> Duration {
        let spacing = self.last_identify.map_or(Duration::ZERO, |last| {
            IDENTIFY_SPACING.saturating_sub(now.saturating_duration_since(last))
        });
        let owed = self
            .budget_full
            .map_or(Duration::ZERO, |full| full.saturating_duration_since(now));
        let allowed = IDENTIFY_REFILL.saturating_mul(IDENTIFY_BURST.saturating_sub(1));
        let wait = spacing.max(owed.saturating_sub(allowed));
        self.last_identify = now.checked_add(wait);
        self.budget_full = now.checked_add(owed.saturating_add(IDENTIFY_REFILL));
        wait
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_slow_down_until_a_session_is_live() {
        let mut pace = Pace::new();
        let now = Instant::now();
        let waits: Vec<u64> = (0..9)
            .map(|_| pace.before(Purpose::Resume, now).as_secs())
            .collect();
        assert_eq!(waits, [0, 1, 2, 4, 8, 16, 32, 60, 60], "backoff");
        pace.succeeded();
        let wait = pace.before(Purpose::Resume, now);
        assert_eq!(wait, Duration::ZERO, "first retry after success");
    }

    #[test]
    fn a_session_that_keeps_dying_stays_within_the_daily_identify_limit() {
        let mut pace = Pace::new();
        let start = Instant::now();
        let day = Duration::from_hours(24);
        let mut now = start;
        let mut identifies = 0_u32;
        while now.duration_since(start) < day {
            let wait = pace.before(Purpose::Identify, now);
            assert!(
                identifies == 0 || wait >= IDENTIFY_SPACING,
                "too close: {wait:?}"
            );
            now = now.checked_add(wait).expect("a day fits");
            identifies = identifies.checked_add(1).expect("few");
            // Every session opens and dies at once.
            pace.succeeded();
        }
        assert!((450..500).contains(&identifies), "{identifies} identifies");
    }
}
