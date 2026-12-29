//! Configuration for `nodus-sync-provider`.

use std::collections::HashSet;
use std::net::SocketAddr;

use anyhow::anyhow;
use nodus_server_sdk::sync::{
    FullSyncPolicy, SyncPolicy, DEFAULT_INTERACTIONS_COALESCE_MS, DEFAULT_RETENTION_SECS,
};

/// Default HTTP/SSE/WS bind address for the standalone provider service.
pub const DEFAULT_HTTP_BIND: &str = "0.0.0.0:3010";

/// Default `Alt-Svc` header advertising HTTP/3 (QUIC) terminated at the edge proxy.
pub const DEFAULT_HTTP3_ALT_SVC: &str = "h3=\":443\"; ma=86400";

/// Runtime configuration for the NSP v1 provider.
#[derive(Debug, Clone)]
pub struct ProviderConfig {
    pub bind: SocketAddr,
    pub domain: String,
    pub base_url: String,
    pub full_sync_policy: FullSyncPolicy,
    pub full_sync_allowlist: HashSet<String>,
    pub interactions_coalesce_ms: u64,
    pub event_retention_secs: u64,
    pub alt_svc: Option<String>,
    pub policy: SyncPolicy,
}

impl ProviderConfig {
    /// Reads provider settings from the environment, falling back to documented defaults.
    pub fn from_env(default_domain: &str, default_base_url: &str) -> anyhow::Result<Self> {
        let bind_raw = std::env::var("NODUS_SYNC_PROVIDER_BIND")
            .or_else(|_| std::env::var("NODUS_BIND"))
            .unwrap_or_else(|_| DEFAULT_HTTP_BIND.to_owned());
        let bind: SocketAddr = bind_raw
            .parse()
            .map_err(|e| anyhow!("invalid NODUS_SYNC_PROVIDER_BIND `{bind_raw}`: {e}"))?;
        let domain = std::env::var("NODUS_DOMAIN")
            .ok()
            .map(|v| v.trim().to_ascii_lowercase())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| default_domain.to_ascii_lowercase());
        let base_url = std::env::var("NODUS_BASE_URL")
            .ok()
            .map(|v| v.trim().trim_end_matches('/').to_owned())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| default_base_url.trim_end_matches('/').to_owned());
        let full_sync_policy =
            parse_full_sync_policy(std::env::var("NODUS_SYNC_FULL_POLICY").ok().as_deref());
        let full_sync_allowlist =
            parse_allowlist(std::env::var("NODUS_SYNC_FULL_ALLOWLIST").ok().as_deref());
        let interactions_coalesce_ms = std::env::var("NODUS_SYNC_INTERACTIONS_COALESCE_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&v| v <= 30_000)
            .unwrap_or(DEFAULT_INTERACTIONS_COALESCE_MS);
        let event_retention_secs = std::env::var("NODUS_SYNC_EVENT_RETENTION_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&v| v >= 3_600)
            .unwrap_or(DEFAULT_RETENTION_SECS);
        let alt_svc = match std::env::var("NODUS_SYNC_HTTP3_ALT_SVC") {
            Ok(v) if v.trim().is_empty() => None,
            Ok(v) => Some(v.trim().to_owned()),
            Err(_) => Some(DEFAULT_HTTP3_ALT_SVC.to_owned()),
        };

        let policy = SyncPolicy {
            full_sync_policy,
            event_retention_secs,
            interactions_coalesce_ms,
            ..SyncPolicy::default()
        };

        Ok(Self {
            bind,
            domain,
            base_url,
            full_sync_policy,
            full_sync_allowlist,
            interactions_coalesce_ms,
            event_retention_secs,
            alt_svc,
            policy,
        })
    }

    /// Returns whether `peer_domain` is permitted to open an `instance_public` lease.
    #[must_use]
    pub fn allows_full_sync(&self, peer_domain: &str) -> bool {
        match self.full_sync_policy {
            FullSyncPolicy::Open => true,
            FullSyncPolicy::Disabled => false,
            FullSyncPolicy::Allowlist => self
                .full_sync_allowlist
                .contains(&peer_domain.to_ascii_lowercase()),
        }
    }
}

fn parse_full_sync_policy(raw: Option<&str>) -> FullSyncPolicy {
    match raw.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("open") => FullSyncPolicy::Open,
        Some("disabled" | "off" | "none") => FullSyncPolicy::Disabled,
        _ => FullSyncPolicy::Allowlist,
    }
}

fn parse_allowlist(raw: Option<&str>) -> HashSet<String> {
    raw.unwrap_or("")
        .split(',')
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_sync_policy_defaults_to_allowlist() {
        assert_eq!(parse_full_sync_policy(None), FullSyncPolicy::Allowlist);
        assert_eq!(
            parse_full_sync_policy(Some("allowlist")),
            FullSyncPolicy::Allowlist
        );
        assert_eq!(parse_full_sync_policy(Some("open")), FullSyncPolicy::Open);
        assert_eq!(
            parse_full_sync_policy(Some("disabled")),
            FullSyncPolicy::Disabled
        );
    }

    #[test]
    fn allowlist_parsing_lowercases_and_trims() {
        let set = parse_allowlist(Some(" Peer.Example , ,OTHER.TEST "));
        assert!(set.contains("peer.example"));
        assert!(set.contains("other.test"));
        assert_eq!(set.len(), 2);
    }
}
