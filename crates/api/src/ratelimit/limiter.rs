//! The rate-limit bucket store and decision type.
//!
//! All state lives behind one [`RateLimiter`] on `AppState`, so a future shared backend
//! replaces this struct without changing the middleware or handlers.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::token_bucket::{make_room, BucketDecision, BucketSpec, TokenBucket};

use super::config::RateLimitConfig;

/// How many distinct buckets one process tracks before evicting cold ones.
const MAX_TRACKED_KEYS: usize = 8192;
/// How many token-digest to account-id hints one process caches.
const MAX_CACHED_IDENTITIES: usize = 4096;
/// How long a verified token's account id is reused as a bucket key.
const IDENTITY_TTL: Duration = Duration::from_secs(60);

/// Which request surface is being limited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitTier {
    /// Ordinary public remote-expansion reads.
    Public,
    /// `resolve=true` search resolution.
    Resolve,
}

/// One bucket scope: the path tier plus whether the observed peer is an internal SSR
/// source. Internal keys are prefixed separately so SSR never consumes a visitor's bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LimitScope {
    pub(crate) tier: LimitTier,
    pub(crate) internal: bool,
}

impl LimitScope {
    pub(crate) fn key_prefix(self) -> &'static str {
        match (self.internal, self.tier) {
            (false, LimitTier::Public) => "public",
            (false, LimitTier::Resolve) => "resolve",
            (true, LimitTier::Public) => "internal",
            (true, LimitTier::Resolve) => "internal_resolve",
        }
    }
}

/// The decision returned to the middleware, including header values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LimitDecision {
    pub(crate) allowed: bool,
    pub(crate) limit: u32,
    pub(crate) remaining: u32,
    pub(crate) reset_secs: u64,
    pub(crate) retry_after_secs: u64,
}

impl LimitDecision {
    fn from_bucket(spec: BucketSpec, decision: BucketDecision) -> Self {
        Self {
            allowed: decision.allowed,
            limit: spec.per_minute,
            remaining: decision.remaining,
            reset_secs: decision.reset_secs,
            retry_after_secs: decision.retry_after_secs,
        }
    }
}

#[derive(Debug)]
struct CachedIdentity {
    account_id: String,
    expires_at: Instant,
}

/// Process-local token buckets and token-identity hints for inbound limited surfaces.
pub struct RateLimiter {
    config: RateLimitConfig,
    buckets: Mutex<HashMap<String, TokenBucket>>,
    identities: Mutex<HashMap<String, CachedIdentity>>,
}

impl std::fmt::Debug for RateLimiter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RateLimiter")
    }
}

impl RateLimiter {
    /// Builds a limiter from a deployment configuration.
    #[must_use]
    pub fn new(config: RateLimitConfig) -> Self {
        Self {
            config,
            buckets: Mutex::new(HashMap::new()),
            identities: Mutex::new(HashMap::new()),
        }
    }

    /// Whether an observed peer belongs to the internal SSR budget.
    pub(crate) fn is_internal(&self, peer: Option<IpAddr>) -> bool {
        self.config.is_internal_source(peer)
    }

    /// A recently verified token digest's account id, when still inside the short hint
    /// window. The hint is only a bucket key: a handler still authenticates normally.
    pub(crate) fn cached_account(&self, digest: &str, now: Instant) -> Option<String> {
        let mut identities = self
            .identities
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match identities.get(digest) {
            Some(entry) if entry.expires_at > now => Some(entry.account_id.clone()),
            Some(_) => {
                identities.remove(digest);
                None
            }
            None => None,
        }
    }

    /// Remembers a verified token's account id for the bucket key hint window.
    pub(crate) fn remember_account(&self, digest: &str, account_id: &str, now: Instant) {
        let mut identities = self
            .identities
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if identities.len() >= MAX_CACHED_IDENTITIES && !identities.contains_key(digest) {
            identities.retain(|_, entry| entry.expires_at > now);
            if identities.len() >= MAX_CACHED_IDENTITIES {
                identities.clear();
            }
        }
        identities.insert(
            digest.to_owned(),
            CachedIdentity {
                account_id: account_id.to_owned(),
                expires_at: now + IDENTITY_TTL,
            },
        );
    }

    /// Spends one token for `identity` in `scope`, at the current clock.
    pub(crate) fn check(&self, scope: LimitScope, identity: &str) -> LimitDecision {
        self.check_at(scope, identity, Instant::now())
    }

    /// The clock-injected form used by deterministic tests.
    pub(crate) fn check_at(
        &self,
        scope: LimitScope,
        identity: &str,
        now: Instant,
    ) -> LimitDecision {
        let spec = self.spec_for(scope);
        let key = format!("{}\u{1f}{identity}", scope.key_prefix());
        let mut buckets = self.buckets.lock().unwrap_or_else(PoisonError::into_inner);
        if !buckets.contains_key(&key) && buckets.len() >= MAX_TRACKED_KEYS {
            make_room(&mut buckets, MAX_TRACKED_KEYS, now);
        }
        let bucket = buckets
            .entry(key)
            .or_insert_with(|| TokenBucket::new(spec, now));
        LimitDecision::from_bucket(spec, bucket.try_take(now))
    }

    fn spec_for(&self, scope: LimitScope) -> BucketSpec {
        if scope.tier == LimitTier::Resolve {
            BucketSpec {
                per_minute: self.config.resolve_per_minute.max(1),
                burst: self.config.resolve_burst.max(1),
            }
        } else if scope.internal {
            BucketSpec {
                per_minute: self.config.internal_per_minute.max(1),
                burst: self.config.internal_burst.max(1),
            }
        } else {
            BucketSpec {
                per_minute: self.config.public_per_minute.max(1),
                burst: self.config.public_burst.max(1),
            }
        }
    }
}

/// Keeps the retry header at least one second so a client never loops on a zero wait.
#[must_use]
pub(crate) fn retry_seconds(decision: &LimitDecision) -> u64 {
    decision.retry_after_secs.max(1)
}
