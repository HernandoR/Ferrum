//! One request budget per GitHub host, shared by every `gh api` call the server makes.
//!
//! Every call through [`crate::provider_rpc::Github`] takes a token from its host's bucket before
//! it starts. The bucket refills at GitHub's hourly allowance and holds a burst of
//! [`CAPACITY`]. Work nobody is waiting on runs inside [`in_background`]: it never waits for a
//! token and never takes the last [`BACKGROUND_RESERVE`] of them, so a refresh sweep cannot
//! delay a read a person asked for. When GitHub answers that the limit is hit, the host gets no
//! requests for [`COOLDOWN`].

use std::{
    collections::HashMap,
    future::Future,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

/// GitHub's allowance for an authenticated account: 5,000 REST requests, or 5,000 GraphQL
/// points, an hour.
const PER_HOUR: f64 = 5_000.0;
const PER_SECOND: f64 = PER_HOUR / 3_600.0;
/// The most requests that can go out at once after a quiet period.
const CAPACITY: f64 = 100.0;
/// Background requests leave this many tokens for foreground ones.
const BACKGROUND_RESERVE: f64 = CAPACITY / 2.0;
/// How long a host gets no requests after it answers that the limit is hit.
const COOLDOWN: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Priority {
    Foreground,
    Background,
}

tokio::task_local! {
    static PRIORITY: Priority;
}

/// Runs `work` with background priority for every GitHub request it makes.
pub(crate) async fn in_background<F: Future>(work: F) -> F::Output {
    PRIORITY.scope(Priority::Background, work).await
}

fn priority() -> Priority {
    PRIORITY.try_with(|p| *p).unwrap_or(Priority::Foreground)
}

#[derive(Debug, PartialEq)]
enum Take {
    Taken,
    /// No token for this request; it fails as rate limited.
    Refused,
    /// Try again after this long.
    Wait(Duration),
}

#[derive(Clone, Debug)]
struct Bucket {
    tokens: f64,
    updated: Instant,
    paused_until: Option<Instant>,
}

impl Bucket {
    fn new(now: Instant) -> Self {
        Self {
            tokens: CAPACITY,
            updated: now,
            paused_until: None,
        }
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.updated).as_secs_f64();
        self.tokens = (self.tokens + elapsed * PER_SECOND).min(CAPACITY);
        self.updated = now;
    }

    fn take(&mut self, now: Instant, priority: Priority) -> Take {
        if let Some(until) = self.paused_until {
            // GitHub would refuse the request, so nobody waits for it.
            if now < until {
                return Take::Refused;
            }
            self.paused_until = None;
        }
        self.refill(now);
        let floor = match priority {
            Priority::Foreground => 0.0,
            Priority::Background => BACKGROUND_RESERVE,
        };
        // The tolerance absorbs float error, so a wait of exactly the time `Wait` names is enough.
        if self.tokens + 1e-9 - 1.0 >= floor {
            self.tokens -= 1.0;
            return Take::Taken;
        }
        match priority {
            Priority::Background => Take::Refused,
            Priority::Foreground => {
                Take::Wait(Duration::from_secs_f64((1.0 - self.tokens) / PER_SECOND))
            }
        }
    }

    fn pause(&mut self, now: Instant) {
        self.tokens = 0.0;
        self.updated = now;
        self.paused_until = Some(now + COOLDOWN);
    }
}

fn buckets() -> &'static Mutex<HashMap<String, Bucket>> {
    static BUCKETS: OnceLock<Mutex<HashMap<String, Bucket>>> = OnceLock::new();
    BUCKETS.get_or_init(Mutex::default)
}

fn with_bucket<T>(host: &str, f: impl FnOnce(&mut Bucket, Instant) -> T) -> T {
    let now = Instant::now();
    let mut buckets = buckets().lock().unwrap_or_else(|e| e.into_inner());
    let bucket = buckets
        .entry(host.to_ascii_lowercase())
        .or_insert_with(|| Bucket::new(now));
    f(bucket, now)
}

/// Would the detail read replaced by a permission result be admitted now?
/// Probe a copy so reusing an observed head never spends a second request.
pub(crate) fn admits_read(host: &str) -> bool {
    with_bucket(host, |bucket, now| {
        bucket.clone().take(now, priority()) == Take::Taken
    })
}

/// Takes a token for one request to `host`. False means the request must not be sent.
pub(crate) async fn acquire(host: &str) -> bool {
    let priority = priority();
    loop {
        match with_bucket(host, |bucket, now| bucket.take(now, priority)) {
            Take::Taken => return true,
            Take::Refused => return false,
            Take::Wait(wait) => tokio::time::sleep(wait).await,
        }
    }
}

/// Records that `host` answered that the rate limit is hit.
pub(crate) fn limit_hit(host: &str) {
    with_bucket(host, |bucket, now| bucket.pause(now));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checking_read_admission_does_not_spend_quota_or_bypass_a_pause() {
        let host = "test-read-admission.invalid";
        assert!(admits_read(host));
        assert_eq!(with_bucket(host, |bucket, _| bucket.tokens), CAPACITY);
        limit_hit(host);
        assert!(!admits_read(host));
    }

    #[test]
    fn a_full_bucket_lets_a_burst_through() {
        let now = Instant::now();
        let mut bucket = Bucket::new(now);
        for _ in 0..CAPACITY as usize {
            assert_eq!(bucket.take(now, Priority::Foreground), Take::Taken);
        }
        assert!(matches!(
            bucket.take(now, Priority::Foreground),
            Take::Wait(_)
        ));
    }

    #[test]
    fn an_empty_bucket_refills_at_the_hourly_rate() {
        let now = Instant::now();
        let mut bucket = Bucket::new(now);
        bucket.tokens = 0.0;
        let Take::Wait(wait) = bucket.take(now, Priority::Foreground) else {
            panic!("an empty bucket must make the caller wait");
        };
        assert_eq!(
            bucket.take(now + wait, Priority::Foreground),
            Take::Taken,
            "after the wait it names, one token is there"
        );
    }

    #[test]
    fn background_requests_leave_the_reserve_to_foreground_ones() {
        let now = Instant::now();
        let mut bucket = Bucket::new(now);
        let mut background = 0;
        while bucket.take(now, Priority::Background) == Take::Taken {
            background += 1;
        }
        assert_eq!(background, (CAPACITY - BACKGROUND_RESERVE) as usize);
        assert_eq!(bucket.take(now, Priority::Foreground), Take::Taken);
    }

    #[test]
    fn a_hit_limit_refuses_every_request_until_the_cooldown_ends() {
        let now = Instant::now();
        let mut bucket = Bucket::new(now);
        bucket.pause(now);
        assert_eq!(bucket.take(now, Priority::Foreground), Take::Refused);
        assert_eq!(bucket.take(now, Priority::Background), Take::Refused);
        let later = now + COOLDOWN + Duration::from_secs(1);
        assert_eq!(bucket.take(later, Priority::Foreground), Take::Taken);
    }

    #[tokio::test]
    async fn background_priority_reaches_requests_made_inside_it() {
        assert_eq!(priority(), Priority::Foreground);
        assert_eq!(
            in_background(async { priority() }).await,
            Priority::Background
        );
    }
}
