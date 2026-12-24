//! Rate-limit configuration: two public tiers, a higher internal SSR tier, and the
//! observed-peer allowlist that selects it.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Ordinary public reads: `/api` profile, status, list and local search surfaces.
pub const DEFAULT_PUBLIC_RPM: u32 = 120;
pub const DEFAULT_PUBLIC_BURST: u32 = 30;
/// Resolution (`resolve=true`) and other search-resolution work.
pub const DEFAULT_RESOLVE_RPM: u32 = 10;
pub const DEFAULT_RESOLVE_BURST: u32 = 5;
/// The dedicated budget for internal SSR reads. It is separate from browser buckets,
/// so a page rendered from CT100 does not spend a visitor's budget.
pub const DEFAULT_INTERNAL_RPM: u32 = 600;
pub const DEFAULT_INTERNAL_BURST: u32 = 100;
/// Loopback is the default internal source: CT100's `nodus-ssr` calls the API through its
/// local Caddy/loopback path, and the transport observes that hop as `127.0.0.1`/`::1`.
const DEFAULT_INTERNAL_CIDRS: [IpCidr; 2] = [
    IpCidr {
        network: IpAddr::V4(Ipv4Addr::LOCALHOST),
        bits: 32,
    },
    IpCidr {
        network: IpAddr::V6(Ipv6Addr::LOCALHOST),
        bits: 128,
    },
];

/// A CIDR block used to recognise an internal request source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpCidr {
    network: IpAddr,
    bits: u8,
}

impl IpCidr {
    /// Parses an IP address or `address/prefix`.
    ///
    /// # Errors
    ///
    /// Returns a message naming the value when it is not an address or CIDR.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err("an empty CIDR is not an address".to_owned());
        }
        let (address, prefix) = raw
            .split_once('/')
            .map_or((raw, None), |(a, p)| (a, Some(p)));
        let address: IpAddr = address
            .parse()
            .map_err(|_| format!("{raw:?} is not an IP address or CIDR"))?;
        let address = canonical_ip(address);
        let max_bits = match address {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        };
        let bits = match prefix {
            Some(prefix) => prefix
                .parse::<u8>()
                .map_err(|_| format!("{raw:?} has an invalid prefix length"))?,
            None => max_bits,
        };
        if bits > max_bits {
            return Err(format!("{raw:?} has a prefix longer than {max_bits} bits"));
        }
        let network = match address {
            IpAddr::V4(ip) => IpAddr::V4(Ipv4Addr::from(u32::from(ip) & mask_v4(bits))),
            IpAddr::V6(ip) => IpAddr::V6(Ipv6Addr::from(u128::from(ip) & mask_v6(bits))),
        };
        Ok(Self { network, bits })
    }

    /// Whether `address` falls inside this block.
    #[must_use]
    pub fn contains(&self, address: IpAddr) -> bool {
        match (self.network, canonical_ip(address)) {
            (IpAddr::V4(network), IpAddr::V4(address)) => {
                u32::from(address) & mask_v4(self.bits) == u32::from(network)
            }
            (IpAddr::V6(network), IpAddr::V6(address)) => {
                u128::from(address) & mask_v6(self.bits) == u128::from(network)
            }
            _ => false,
        }
    }
}

fn canonical_ip(address: IpAddr) -> IpAddr {
    match address {
        IpAddr::V6(ip) => ip.to_ipv4_mapped().map_or(IpAddr::V6(ip), IpAddr::V4),
        IpAddr::V4(ip) => IpAddr::V4(ip),
    }
}

fn mask_v4(bits: u8) -> u32 {
    if bits == 0 {
        0
    } else {
        u32::MAX << (32 - u32::from(bits))
    }
}

fn mask_v6(bits: u8) -> u128 {
    if bits == 0 {
        0
    } else {
        u128::MAX << (128 - u32::from(bits))
    }
}

/// How inbound limits are configured. The defaults are the documented values; the binary
/// reads the `NODUS_RATE_LIMIT_*` and `NODUS_INTERNAL_SOURCES` variables once at startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimitConfig {
    /// Refill for ordinary public reads, requests per minute.
    pub public_per_minute: u32,
    /// Burst allowance for ordinary public reads.
    pub public_burst: u32,
    /// Refill for `resolve=true` search resolution, requests per minute.
    pub resolve_per_minute: u32,
    /// Burst allowance for search resolution.
    pub resolve_burst: u32,
    /// Refill for reads whose observed peer is an internal SSR source.
    pub internal_per_minute: u32,
    /// Burst allowance for internal SSR reads.
    pub internal_burst: u32,
    /// Observed peer blocks that receive the internal budget.
    pub internal_sources: Vec<IpCidr>,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            public_per_minute: DEFAULT_PUBLIC_RPM,
            public_burst: DEFAULT_PUBLIC_BURST,
            resolve_per_minute: DEFAULT_RESOLVE_RPM,
            resolve_burst: DEFAULT_RESOLVE_BURST,
            internal_per_minute: DEFAULT_INTERNAL_RPM,
            internal_burst: DEFAULT_INTERNAL_BURST,
            internal_sources: DEFAULT_INTERNAL_CIDRS.to_vec(),
        }
    }
}

impl RateLimitConfig {
    /// Reads the rate-limit environment variables.
    ///
    /// # Errors
    ///
    /// Names the offending variable when a number is not a positive integer or an internal
    /// source entry is not an IP/CIDR.
    pub fn from_env() -> Result<Self, String> {
        let defaults = Self::default();
        let raw_sources = match std::env::var("NODUS_INTERNAL_SOURCES") {
            Ok(raw) => Some(raw),
            Err(std::env::VarError::NotPresent) => None,
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err("NODUS_INTERNAL_SOURCES is not valid UTF-8".to_owned())
            }
        };
        let sources = internal_sources_from(raw_sources.as_deref(), &defaults.internal_sources)?;
        Ok(Self {
            public_per_minute: positive_u32(
                "NODUS_RATE_LIMIT_PUBLIC_RPM",
                defaults.public_per_minute,
            )?,
            public_burst: positive_u32("NODUS_RATE_LIMIT_PUBLIC_BURST", defaults.public_burst)?,
            resolve_per_minute: positive_u32(
                "NODUS_RATE_LIMIT_RESOLVE_RPM",
                defaults.resolve_per_minute,
            )?,
            resolve_burst: positive_u32("NODUS_RATE_LIMIT_RESOLVE_BURST", defaults.resolve_burst)?,
            internal_per_minute: positive_u32(
                "NODUS_RATE_LIMIT_INTERNAL_RPM",
                defaults.internal_per_minute,
            )?,
            internal_burst: positive_u32(
                "NODUS_RATE_LIMIT_INTERNAL_BURST",
                defaults.internal_burst,
            )?,
            internal_sources: sources,
        })
    }

    /// Whether an observed peer is an internal SSR source.
    pub(crate) fn is_internal_source(&self, peer: Option<IpAddr>) -> bool {
        peer.is_some_and(|ip| self.internal_sources.iter().any(|cidr| cidr.contains(ip)))
    }
}

/// The internal-source allowlist from the raw `NODUS_INTERNAL_SOURCES` value.
///
/// An unset or trimmed-empty value keeps the documented loopback defaults rather than
/// silently turning the internal SSR lane into an empty allowlist.
fn internal_sources_from(raw: Option<&str>, defaults: &[IpCidr]) -> Result<Vec<IpCidr>, String> {
    match raw {
        Some(raw) if !raw.trim().is_empty() => parse_sources(raw),
        _ => Ok(defaults.to_vec()),
    }
}

fn parse_sources(raw: &str) -> Result<Vec<IpCidr>, String> {
    let mut sources = Vec::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        sources.push(
            IpCidr::parse(entry).map_err(|error| format!("NODUS_INTERNAL_SOURCES: {error}"))?,
        );
    }
    Ok(sources)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_internal_sources_setting_keeps_the_loopback_defaults() {
        let defaults = RateLimitConfig::default().internal_sources;
        assert_eq!(
            internal_sources_from(None, &defaults).expect("unset"),
            defaults
        );
        assert_eq!(
            internal_sources_from(Some(""), &defaults).expect("empty"),
            defaults
        );
        assert_eq!(
            internal_sources_from(Some("   \t "), &defaults).expect("whitespace"),
            defaults
        );
        let custom = internal_sources_from(Some("10.0.1.0/24"), &defaults).expect("custom");
        assert_eq!(
            custom,
            vec![IpCidr::parse("10.0.1.0/24").expect("valid CIDR")]
        );
    }
}
