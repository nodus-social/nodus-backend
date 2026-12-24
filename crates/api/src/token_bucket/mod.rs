//! A deterministic token bucket shared by the inbound rate limiter and the outbound
//! fetch budget.
//!
//! One token is `UNITS_PER_TOKEN` units, chosen so that a per-minute refill rate maps
//! to whole units per millisecond: `per_minute` units are added for every elapsed
//! millisecond. That keeps the arithmetic integer and makes the tests independent of
//! wall-clock float rounding.

use std::collections::HashMap;
use std::time::Instant;

/// How many integer units make one token.
///
/// One minute is 60,000 milliseconds, so `per_minute` tokens per minute is exactly
/// `per_minute` units per millisecond. Keeping that identity means no division or
/// multiplication can accumulate a rounding error across refills.
pub(crate) const UNITS_PER_TOKEN: u64 = 60_000;

/// A configured bucket: an average rate and how many requests may burst past it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BucketSpec {
    pub(crate) per_minute: u32,
    pub(crate) burst: u32,
}

impl BucketSpec {
    /// The bucket capacity in integer units.
    pub(crate) fn capacity(self) -> u64 {
        u64::from(self.burst.max(1)) * UNITS_PER_TOKEN
    }

    /// The refill rate in units per millisecond.
    fn rate(self) -> u64 {
        u64::from(self.per_minute.max(1))
    }
}

/// What one token-bucket check decided, with the numbers a `RateLimit-*` header needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BucketDecision {
    pub(crate) allowed: bool,
    pub(crate) remaining: u32,
    pub(crate) retry_after_secs: u64,
    pub(crate) reset_secs: u64,
}

/// One token bucket whose clock is supplied by the caller.
#[derive(Debug)]
pub(crate) struct TokenBucket {
    spec: BucketSpec,
    units: u64,
    last: Instant,
}

impl TokenBucket {
    /// A full bucket that starts refilling at `now`.
    pub(crate) fn new(spec: BucketSpec, now: Instant) -> Self {
        Self {
            spec,
            units: spec.capacity(),
            last: now,
        }
    }

    /// Adds the tokens that elapsed since the last check, capped at the burst.
    pub(crate) fn refill_at(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.last);
        let millis = elapsed.as_millis();
        if millis == 0 {
            return;
        }
        let capacity = self.spec.capacity();
        let added = millis.saturating_mul(u128::from(self.spec.rate()));
        let total = u128::from(self.units).saturating_add(added);
        let capped = total.min(u128::from(capacity));
        self.units = match u64::try_from(capped) {
            Ok(units) => units,
            Err(_) => capacity,
        };
        self.last = now;
    }

    /// Whether one whole token is available after refilling to `now`.
    pub(crate) fn available_at(&self, now: Instant) -> bool {
        let mut copy = Self {
            spec: self.spec,
            units: self.units,
            last: self.last,
        };
        copy.refill_at(now);
        copy.units >= UNITS_PER_TOKEN
    }

    /// Whether the bucket would be at capacity after refilling to `now`.
    fn is_full_at(&self, now: Instant) -> bool {
        let mut copy = Self {
            spec: self.spec,
            units: self.units,
            last: self.last,
        };
        copy.refill_at(now);
        copy.units >= self.spec.capacity()
    }

    /// Spends one whole token. Callers check [`Self::available_at`] first.
    pub(crate) fn take(&mut self) {
        self.units = self.units.saturating_sub(UNITS_PER_TOKEN);
    }

    /// Refills, then takes one token when one is available.
    pub(crate) fn try_take(&mut self, now: Instant) -> BucketDecision {
        self.refill_at(now);
        if self.units >= UNITS_PER_TOKEN {
            self.take();
            BucketDecision {
                allowed: true,
                remaining: self.remaining(),
                retry_after_secs: 0,
                reset_secs: self.reset_secs(),
            }
        } else {
            BucketDecision {
                allowed: false,
                remaining: 0,
                retry_after_secs: self.retry_after_secs(),
                reset_secs: self.reset_secs(),
            }
        }
    }

    /// Whole tokens left after the last refill.
    fn remaining(&self) -> u32 {
        let wholes = self.units / UNITS_PER_TOKEN;
        match u32::try_from(wholes) {
            Ok(remaining) => remaining.min(self.spec.burst.max(1)),
            Err(_) => self.spec.burst.max(1),
        }
    }

    /// Seconds until one more token is available.
    fn retry_after_secs(&self) -> u64 {
        let deficit = UNITS_PER_TOKEN.saturating_sub(self.units);
        let millis = deficit.div_ceil(self.spec.rate());
        millis.div_ceil(1_000).max(1)
    }

    /// Seconds until the bucket is full again.
    fn reset_secs(&self) -> u64 {
        let capacity = self.spec.capacity();
        let deficit = capacity.saturating_sub(self.units);
        let millis = deficit.div_ceil(self.spec.rate());
        millis.div_ceil(1_000)
    }

    /// When this bucket was last refilled; used to evict the coldest entry.
    pub(crate) fn last_seen(&self) -> Instant {
        self.last
    }
}

/// Keeps room for one more bucket in a map with a `max` entries bound by dropping full
/// ones first, then the coldest.
///
/// A map keyed by a client-controlled string must never grow without bound. Buckets that
/// already refilled to capacity carry no state a fresh bucket would not have, so they are
/// safe to drop; only while every bucket is live does the oldest one get evicted. The
/// caller inserts its new bucket afterwards, so this leaves fewer than `max` entries.
pub(crate) fn make_room(buckets: &mut HashMap<String, TokenBucket>, max: usize, now: Instant) {
    if buckets.len() < max {
        return;
    }
    buckets.retain(|_, bucket| !bucket.is_full_at(now));
    while buckets.len() >= max {
        let Some(oldest) = buckets
            .iter()
            .min_by_key(|(_, bucket)| bucket.last_seen())
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        buckets.remove(&oldest);
    }
}

#[cfg(test)]
mod tests;
