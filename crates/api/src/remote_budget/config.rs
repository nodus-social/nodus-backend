//! Environment configuration for the outbound request guard.

use std::time::Duration;

/// How many outbound request-triggered fetches one process may have in flight.
pub const DEFAULT_OUTBOUND_CONCURRENCY: usize = 8;
/// Per-host steady rate for request-triggered fetches.
pub const DEFAULT_OUTBOUND_PER_HOST_RPM: u32 = 60;
/// Per-host burst allowance.
pub const DEFAULT_OUTBOUND_PER_HOST_BURST: u32 = 10;
/// Whole-process steady rate for request-triggered fetches.
pub const DEFAULT_OUTBOUND_GLOBAL_RPM: u32 = 240;
/// Whole-process burst allowance.
pub const DEFAULT_OUTBOUND_GLOBAL_BURST: u32 = 40;
/// How long a fetch may wait for a concurrency slot before it is skipped.
pub const DEFAULT_OUTBOUND_ACQUIRE_TIMEOUT_MS: u64 = 250;

/// Process-local outbound fetch budget.
///
/// The counters are this process's own: with `N` API replicas the effective fleet budget
/// is `N` times these values, which is why the deployment docs recommend sizing the
/// reverse proxy's global limit as well.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteBudgetConfig {
    /// Maximum concurrent request-triggered outbound fetches.
    pub concurrency: usize,
    /// Per-host token bucket refill, requests per minute.
    pub per_host_per_minute: u32,
    /// Per-host burst capacity.
    pub per_host_burst: u32,
    /// Whole-process token bucket refill, requests per minute.
    pub global_per_minute: u32,
    /// Whole-process burst capacity.
    pub global_burst: u32,
    /// How long a fetch waits for a concurrency slot before giving up.
    pub acquire_timeout: Duration,
}

impl Default for RemoteBudgetConfig {
    fn default() -> Self {
        Self {
            concurrency: DEFAULT_OUTBOUND_CONCURRENCY,
            per_host_per_minute: DEFAULT_OUTBOUND_PER_HOST_RPM,
            per_host_burst: DEFAULT_OUTBOUND_PER_HOST_BURST,
            global_per_minute: DEFAULT_OUTBOUND_GLOBAL_RPM,
            global_burst: DEFAULT_OUTBOUND_GLOBAL_BURST,
            acquire_timeout: Duration::from_millis(DEFAULT_OUTBOUND_ACQUIRE_TIMEOUT_MS),
        }
    }
}

impl RemoteBudgetConfig {
    /// Reads the `NODUS_OUTBOUND_*` variables, falling back to the documented defaults.
    ///
    /// # Errors
    ///
    /// Names the variable and the value when one is not a positive integer.
    pub fn from_env() -> Result<Self, String> {
        let defaults = Self::default();
        let timeout_ms = positive_u64(
            "NODUS_OUTBOUND_ACQUIRE_TIMEOUT_MS",
            DEFAULT_OUTBOUND_ACQUIRE_TIMEOUT_MS,
        )?;
        Ok(Self {
            concurrency: positive_usize("NODUS_OUTBOUND_CONCURRENCY", defaults.concurrency)?,
            per_host_per_minute: positive_u32(
                "NODUS_OUTBOUND_PER_HOST_RPM",
                defaults.per_host_per_minute,
            )?,
            per_host_burst: positive_u32("NODUS_OUTBOUND_PER_HOST_BURST", defaults.per_host_burst)?,
            global_per_minute: positive_u32(
                "NODUS_OUTBOUND_GLOBAL_RPM",
                defaults.global_per_minute,
            )?,
            global_burst: positive_u32("NODUS_OUTBOUND_GLOBAL_BURST", defaults.global_burst)?,
            acquire_timeout: Duration::from_millis(timeout_ms),
        })
    }
}

fn positive_usize(name: &str, default: usize) -> Result<usize, String> {
    let raw = std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty());
    let Some(raw) = raw else {
        return Ok(default);
    };
    let value = raw
        .trim()
        .parse::<usize>()
        .map_err(|_| format!("{name} must be a positive integer, not {raw:?}"))?;
    if value == 0 {
        return Err(format!("{name} must be at least 1"));
    }
    Ok(value)
}

fn positive_u32(name: &str, default: u32) -> Result<u32, String> {
    let raw = std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty());
    let Some(raw) = raw else {
        return Ok(default);
    };
    let value = raw
        .trim()
        .parse::<u32>()
        .map_err(|_| format!("{name} must be a positive integer, not {raw:?}"))?;
    if value == 0 {
        return Err(format!("{name} must be at least 1"));
    }
    Ok(value)
}

fn positive_u64(name: &str, default: u64) -> Result<u64, String> {
    let raw = std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty());
    let Some(raw) = raw else {
        return Ok(default);
    };
    let value = raw
        .trim()
        .parse::<u64>()
        .map_err(|_| format!("{name} must be a positive integer, not {raw:?}"))?;
    if value == 0 {
        return Err(format!("{name} must be at least 1"));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_match_the_documented_values() {
        let config = RemoteBudgetConfig::default();
        assert_eq!(config.concurrency, 8);
        assert_eq!(config.per_host_per_minute, 60);
        assert_eq!(config.per_host_burst, 10);
        assert_eq!(config.global_per_minute, 240);
        assert_eq!(config.global_burst, 40);
        assert_eq!(config.acquire_timeout, Duration::from_millis(250));
    }
}
