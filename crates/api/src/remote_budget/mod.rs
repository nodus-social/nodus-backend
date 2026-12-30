//! Request-triggered outbound fetch budget.
//!
//! Crawling a remote instance used to mean every anonymous profile, thread or search view
//! could start its own outbound fetch chain. This module puts one process-local guard in
//! front of those request-triggered fetches: a bounded concurrency semaphore, a per-host
//! token bucket, a whole-process token bucket, and a per-key single-flight gate so two
//! parallel views of the same account collapse into one refresh.
//!
//! The guard covers request-triggered enrichment and the detached link-preview refresh a
//! local publish starts. Outbox delivery keeps its own client and never passes through
//! here, so a crawler cannot stop federation delivery. When the guard denies a fetch,
//! callers treat it as local truncation rather than a peer failure: stored rows stay
//! served, optional counts/thread enrichment is skipped, no peer-failure retry window is
//! recorded, and the request does not become a `500`, `502` or `503`.
//!
//! The state is process-local on purpose. With `N` replicas the fleet allows `N` times
//! the configured budget; deployment docs say to pair this with a reverse-proxy limit.

mod config;
#[cfg(test)]
mod tests;

pub use config::RemoteBudgetConfig;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::token_bucket::{make_room, BucketSpec, TokenBucket};

/// How many host buckets one process keeps before evicting cold entries.
const MAX_HOST_BUCKETS: usize = 1024;
/// How many single-flight gates one process keeps before dropping idle ones.
const MAX_FLIGHT_GATES: usize = 1024;
/// Longest single-flight key kept in memory; a caller-supplied URL is otherwise unbounded.
const MAX_FLIGHT_KEY_LEN: usize = 256;

/// A borrowed-out outbound fetch slot. Dropping it releases the concurrency permit.
#[derive(Debug)]
pub struct BudgetPermit {
    _permit: OwnedSemaphorePermit,
}

/// Why one request-triggered outbound fetch was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BudgetDenial {
    Host,
    Global,
    Concurrency,
}

impl BudgetDenial {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Host => "per_host_bucket",
            Self::Global => "global_bucket",
            Self::Concurrency => "concurrency",
        }
    }
}

#[derive(Debug)]
struct HostTokens {
    global: TokenBucket,
    hosts: HashMap<String, TokenBucket>,
}

/// The process-local outbound fetch guard held by [`crate::AppState`].
pub struct RemoteBudget {
    config: RemoteBudgetConfig,
    tokens: Mutex<HostTokens>,
    semaphore: Arc<Semaphore>,
    flights: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    denials: AtomicU64,
}

impl std::fmt::Debug for RemoteBudget {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RemoteBudget")
    }
}

impl RemoteBudget {
    /// Builds one guard from `config`. A zero concurrency is clamped to one so a test or
    /// direct caller cannot deadlock the process; the environment parser refuses zero.
    #[must_use]
    pub fn new(config: RemoteBudgetConfig) -> Self {
        let now = Instant::now();
        let global_spec = global_spec(&config);
        Self {
            config,
            tokens: Mutex::new(HostTokens {
                global: TokenBucket::new(global_spec, now),
                hosts: HashMap::new(),
            }),
            semaphore: Arc::new(Semaphore::new(config.concurrency.max(1))),
            flights: Mutex::new(HashMap::new()),
            denials: AtomicU64::new(0),
        }
    }

    /// Acquires room for one outbound request to `host`.
    ///
    /// The concurrency permit is taken first with a bounded wait, so a request dropped
    /// while queued consumes no token. Then the per-host and global buckets are checked
    /// together; `None` means the caller should degrade gracefully rather than wait.
    pub async fn acquire(&self, host: &str) -> Option<BudgetPermit> {
        self.acquire_until(host, None).await
    }

    /// Acquires room for one outbound request to `host`, waiting up to `timeout` for a
    /// token or concurrency slot to become available.
    ///
    /// This is for background federation work that already paces itself and must not
    /// silently drop rows merely because a burst was exhausted moments before the token
    /// bucket refills. Request-triggered paths keep using [`Self::acquire`].
    pub async fn acquire_wait(&self, host: &str, timeout: Duration) -> Option<BudgetPermit> {
        self.acquire_until(host, Some(Instant::now() + timeout))
            .await
    }

    async fn acquire_until(&self, host: &str, deadline: Option<Instant>) -> Option<BudgetPermit> {
        let mut last_denial = BudgetDenial::Concurrency;
        loop {
            let wait = match deadline {
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        self.record_denial(host, last_denial);
                        return None;
                    }
                    remaining.min(self.config.acquire_timeout)
                }
                None => self.config.acquire_timeout,
            };
            let Ok(Ok(permit)) =
                tokio::time::timeout(wait, Arc::clone(&self.semaphore).acquire_owned()).await
            else {
                last_denial = BudgetDenial::Concurrency;
                if let Some(deadline) = deadline {
                    let now = Instant::now();
                    if now < deadline {
                        tokio::time::sleep((deadline - now).min(Duration::from_millis(25))).await;
                        continue;
                    }
                }
                self.record_denial(host, last_denial);
                return None;
            };
            match self.try_tokens_at(host, Instant::now()) {
                Ok(()) => return Some(BudgetPermit { _permit: permit }),
                Err(denial) => {
                    drop(permit);
                    last_denial = denial;
                    if let Some(deadline) = deadline {
                        let now = Instant::now();
                        if now < deadline {
                            tokio::time::sleep((deadline - now).min(Duration::from_millis(25)))
                                .await;
                            continue;
                        }
                    }
                    self.record_denial(host, denial);
                    return None;
                }
            }
        }
    }

    /// The bounded single-flight gate for one logical fetch key.
    ///
    /// Callers take the gate, re-check whatever durable state their operation is about to
    /// refresh, and only then perform the fetch. The map is bounded by dropping gates no
    /// task currently holds.
    pub(crate) fn single_flight(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let key: String = key.chars().take(MAX_FLIGHT_KEY_LEN).collect();
        let mut gates = self.flights.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(gate) = gates.get(&key) {
            return Arc::clone(gate);
        }
        if gates.len() >= MAX_FLIGHT_GATES {
            gates.retain(|_, gate| Arc::strong_count(gate) > 1);
        }
        if gates.len() < MAX_FLIGHT_GATES {
            let gate = Arc::new(tokio::sync::Mutex::new(()));
            gates.insert(key, Arc::clone(&gate));
            return gate;
        }
        // The map is full of gates somebody still holds. Never clear them: an in-flight
        // caller depends on later callers joining its gate. This caller gets an unshared
        // gate instead, so the map stays bounded without breaking collapsing already in
        // progress.
        Arc::new(tokio::sync::Mutex::new(()))
    }

    /// The token-bucket half of [`Self::acquire`], split out so tests can supply a clock.
    fn try_tokens_at(&self, host: &str, now: Instant) -> Result<(), BudgetDenial> {
        let mut locked = self.tokens.lock().unwrap_or_else(PoisonError::into_inner);
        let host_spec = host_spec(&self.config);
        {
            let HostTokens { global, hosts } = &mut *locked;
            global.refill_at(now);
            if !hosts.contains_key(host) {
                if hosts.len() >= MAX_HOST_BUCKETS {
                    make_room(hosts, MAX_HOST_BUCKETS, now);
                }
                hosts.insert(host.to_owned(), TokenBucket::new(host_spec, now));
            }
        }
        let host_ok = locked.hosts.get_mut(host).is_some_and(|bucket| {
            bucket.refill_at(now);
            bucket.available_at(now)
        });
        if !host_ok {
            return Err(BudgetDenial::Host);
        }
        if !locked.global.available_at(now) {
            return Err(BudgetDenial::Global);
        }
        if let Some(bucket) = locked.hosts.get_mut(host) {
            bucket.refill_at(now);
            bucket.take();
        }
        locked.global.take();
        Ok(())
    }

    fn record_denial(&self, host: &str, denial: BudgetDenial) {
        let denials = self
            .denials
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        tracing::debug!(
            host,
            reason = denial.as_str(),
            denials,
            "request-triggered outbound fetch skipped: budget exhausted"
        );
    }
}

fn host_spec(config: &RemoteBudgetConfig) -> BucketSpec {
    BucketSpec {
        per_minute: config.per_host_per_minute.max(1),
        burst: config.per_host_burst.max(1),
    }
}

fn global_spec(config: &RemoteBudgetConfig) -> BucketSpec {
    BucketSpec {
        per_minute: config.global_per_minute.max(1),
        burst: config.global_burst.max(1),
    }
}
