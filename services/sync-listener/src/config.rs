//! Configuration for `nodus-sync-listener`.

use std::time::Duration;

use nodus_server_sdk::sync::{FilterMode, SyncFilter};

/// Transport selection for live Level 2 subscriptions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StreamTransport {
    #[default]
    Sse,
    WebSocket,
}

/// Optional peer seed parsed from `NODUS_SYNC_PEERS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedPeer {
    pub domain: String,
    pub base_url: String,
    pub filter_mode: FilterMode,
}

/// Runtime configuration for the NSP v1 listener worker.
#[derive(Debug, Clone)]
pub struct ListenerConfig {
    pub domain: String,
    pub base_url: String,
    pub key_id: String,
    pub private_key_pem: Option<String>,
    pub seed_peers: Vec<SeedPeer>,
    pub suppress_ap_push: bool,
    pub transport: StreamTransport,
    pub reconcile_interval: Duration,
}

impl ListenerConfig {
    /// Reads listener configuration from environment variables.
    pub fn from_env(default_domain: &str, default_base_url: &str) -> Self {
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
        let key_id = format!("{base_url}/actor#main-key");
        let private_key_pem = load_private_key_pem();
        let seed_peers = parse_seed_peers(std::env::var("NODUS_SYNC_PEERS").ok().as_deref());
        let suppress_ap_push = std::env::var("NODUS_SYNC_SUPPRESS_AP_PUSH").map_or(true, |v| {
            !matches!(v.trim(), "0" | "false" | "FALSE" | "no" | "NO")
        });
        let transport = match std::env::var("NODUS_SYNC_TRANSPORT")
            .ok()
            .map(|v| v.trim().to_ascii_lowercase())
            .as_deref()
        {
            Some("ws" | "websocket") => StreamTransport::WebSocket,
            _ => StreamTransport::Sse,
        };
        let reconcile_secs = std::env::var("NODUS_SYNC_RECONCILE_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&v| v >= 60)
            .unwrap_or(21_600);

        Self {
            domain,
            base_url,
            key_id,
            private_key_pem,
            seed_peers,
            suppress_ap_push,
            transport,
            reconcile_interval: Duration::from_secs(reconcile_secs),
        }
    }

    /// Converts a seed peer's mode into a default [`SyncFilter`].
    #[must_use]
    pub fn default_filter_for_mode(mode: FilterMode) -> SyncFilter {
        match mode {
            FilterMode::InstancePublic => SyncFilter::instance_public_origin_only(),
            FilterMode::Watch => SyncFilter::default(),
        }
    }
}

fn load_private_key_pem() -> Option<String> {
    if let Some(path) = std::env::var("NODUS_FEDERATION_KEY_PATH")
        .ok()
        .filter(|p| !p.trim().is_empty())
    {
        match std::fs::read_to_string(&path) {
            Ok(pem) if !pem.trim().is_empty() => return Some(pem),
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(%path, %error, "NODUS_FEDERATION_KEY_PATH is unreadable");
            }
        }
    }
    std::env::var("NODUS_FEDERATION_KEY")
        .ok()
        .filter(|pem| !pem.trim().is_empty())
}

/// Parses comma-separated `host` or `host:instance_public` entries from `NODUS_SYNC_PEERS`.
#[must_use]
pub fn parse_seed_peers(raw: Option<&str>) -> Vec<SeedPeer> {
    raw.unwrap_or("")
        .split(',')
        .filter_map(|entry| {
            let trimmed = entry.trim();
            if trimmed.is_empty() {
                return None;
            }
            let (host_part, mode_part) = match trimmed.split_once(':') {
                Some((h, m)) => (h.trim(), Some(m.trim())),
                None => (trimmed, None),
            };
            let domain = host_part
                .strip_prefix("https://")
                .or_else(|| host_part.strip_prefix("http://"))
                .unwrap_or(host_part)
                .trim_end_matches('/')
                .to_ascii_lowercase();
            if domain.is_empty() {
                return None;
            }
            let filter_mode = match mode_part.map(str::to_ascii_lowercase).as_deref() {
                Some("instance_public" | "full") => FilterMode::InstancePublic,
                _ => FilterMode::Watch,
            };
            Some(SeedPeer {
                base_url: format!("https://{domain}"),
                domain,
                filter_mode,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_seed_peers_with_optional_mode() {
        let peers = parse_seed_peers(Some("peer-a.example:instance_public, peer-b.example, "));
        assert_eq!(peers.len(), 2);
        assert_eq!(peers[0].domain, "peer-a.example");
        assert_eq!(peers[0].base_url, "https://peer-a.example");
        assert_eq!(peers[0].filter_mode, FilterMode::InstancePublic);
        assert_eq!(peers[1].domain, "peer-b.example");
        assert_eq!(peers[1].filter_mode, FilterMode::Watch);
    }
}
