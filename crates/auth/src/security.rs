//! Privacy-preserving login novelty analysis and suspicious-session quarantine rules.
//!
//! Only truncated network prefixes (`/24` for IPv4, `/48` for IPv6) and coarse device
//! families (e.g. `"Firefox on Linux"`) are compared or stored, keeping user privacy intact
//! while catching unrecognized devices, new networks, and rapid network jumps.

use chrono::{DateTime, Duration, Utc};

/// How long an unverified suspicious session stays quarantined from revoking other sessions.
pub const SUSPICIOUS_QUARANTINE_HOURS: i64 = 24;
/// Window during which activity from another network counts as a rapid jump.
pub const RAPID_JUMP_MINUTES: i64 = 10;
/// Retention window for prunable `account_known_network` entries.
pub const KNOWN_NETWORK_RETENTION_DAYS: i64 = 90;

/// Coarse browser + OS classification matching the web client's `describe_agent`.
#[must_use]
pub fn device_family(user_agent: &str) -> String {
    if user_agent.trim().is_empty() {
        return "Unknown client".to_owned();
    }
    let browser = if user_agent.contains("Edg/") || user_agent.contains("Edge/") {
        "Edge"
    } else if user_agent.contains("OPR/") || user_agent.contains("Opera") {
        "Opera"
    } else if user_agent.contains("Firefox/") || user_agent.contains("FxiOS") {
        "Firefox"
    } else if user_agent.contains("CriOS") || user_agent.contains("Chrome/") {
        "Chrome"
    } else if user_agent.contains("Safari/") {
        "Safari"
    } else {
        return "Unknown client".to_owned();
    };
    let system = if user_agent.contains("Android") {
        "Android"
    } else if user_agent.contains("iPhone")
        || user_agent.contains("iPad")
        || user_agent.contains("iPod")
    {
        "iOS"
    } else if user_agent.contains("Windows") {
        "Windows"
    } else if user_agent.contains("Mac OS X") || user_agent.contains("Macintosh") {
        "macOS"
    } else if user_agent.contains("CrOS") {
        "ChromeOS"
    } else if user_agent.contains("Linux") || user_agent.contains("X11") {
        "Linux"
    } else {
        "an unknown system"
    };
    format!("{browser} on {system}")
}

/// Outcome of comparing a new login against an account's recent known networks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoginAnalysis {
    pub suspicious: bool,
    pub reason: Option<&'static str>,
    pub notify_user: bool,
}

/// Evaluates a sign-in using only truncated prefixes and coarse device families.
#[must_use]
pub fn analyze_login(
    known_networks: &[(String, String)],
    recent_active_prefixes: &[String],
    ip_prefix: Option<&str>,
    device: &str,
    used_2fa: bool,
) -> LoginAnalysis {
    if known_networks.is_empty() {
        return LoginAnalysis {
            suspicious: false,
            reason: None,
            notify_user: false,
        };
    }

    if let Some(prefix) = ip_prefix {
        if known_networks
            .iter()
            .any(|(known_prefix, known_device)| known_prefix == prefix && known_device == device)
        {
            return LoginAnalysis {
                suspicious: false,
                reason: None,
                notify_user: false,
            };
        }
    }

    let known_prefix =
        ip_prefix.is_some_and(|prefix| known_networks.iter().any(|(kp, _)| kp == prefix));
    let known_device = known_networks.iter().any(|(_, kd)| kd == device);
    let rapid_jump = ip_prefix.is_some_and(|prefix| {
        !known_prefix
            && recent_active_prefixes
                .iter()
                .any(|active| active != prefix)
    });

    if rapid_jump {
        return LoginAnalysis {
            suspicious: !used_2fa,
            reason: Some("rapid_network_change"),
            notify_user: true,
        };
    }
    if !known_prefix && !known_device && ip_prefix.is_some() {
        return LoginAnalysis {
            suspicious: !used_2fa,
            reason: Some("new_network_and_device"),
            notify_user: true,
        };
    }
    if !known_prefix && ip_prefix.is_some() {
        return LoginAnalysis {
            suspicious: false,
            reason: Some("new_network"),
            notify_user: true,
        };
    }
    if !known_device {
        return LoginAnalysis {
            suspicious: false,
            reason: Some("new_device"),
            notify_user: true,
        };
    }

    LoginAnalysis {
        suspicious: false,
        reason: None,
        notify_user: false,
    }
}

/// Whether a session is still inside its quarantine window.
#[must_use]
pub fn is_quarantined(
    suspicious: bool,
    verified_at: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> bool {
    suspicious && verified_at.is_none() && (now - created_at) < Duration::hours(SUSPICIOUS_QUARANTINE_HOURS)
}

/// Human-readable description of a login anomaly reason for notices and emails.
#[must_use]
pub fn reason_label(reason: &str) -> &'static str {
    match reason {
        "rapid_network_change" => "Rapid network change while another network was recently active",
        "new_network_and_device" => "Unrecognized network and device",
        "new_network" => "New network",
        "new_device" => "New device",
        _ => "Unrecognized sign-in",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn known(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(p, d)| ((*p).to_owned(), (*d).to_owned()))
            .collect()
    }

    #[test]
    fn first_login_seeds_baseline_without_alert() {
        let out = analyze_login(&[], &[], Some("203.0.113.0/24"), "Firefox on Linux", false);
        assert_eq!(
            out,
            LoginAnalysis {
                suspicious: false,
                reason: None,
                notify_user: false,
            }
        );
    }

    #[test]
    fn exact_known_pair_is_quiet() {
        let out = analyze_login(
            &known(&[("203.0.113.0/24", "Firefox on Linux")]),
            &["203.0.113.0/24".to_owned()],
            Some("203.0.113.0/24"),
            "Firefox on Linux",
            false,
        );
        assert!(!out.suspicious && !out.notify_user && out.reason.is_none());
    }

    #[test]
    fn new_network_with_known_device_notifies_without_quarantine() {
        let out = analyze_login(
            &known(&[("203.0.113.0/24", "Firefox on Linux")]),
            &[],
            Some("198.51.100.0/24"),
            "Firefox on Linux",
            false,
        );
        assert_eq!(
            out,
            LoginAnalysis {
                suspicious: false,
                reason: Some("new_network"),
                notify_user: true,
            }
        );
    }

    #[test]
    fn new_device_on_known_network_notifies_without_quarantine() {
        let out = analyze_login(
            &known(&[("203.0.113.0/24", "Firefox on Linux")]),
            &["203.0.113.0/24".to_owned()],
            Some("203.0.113.0/24"),
            "Chrome on macOS",
            false,
        );
        assert_eq!(
            out,
            LoginAnalysis {
                suspicious: false,
                reason: Some("new_device"),
                notify_user: true,
            }
        );
    }

    #[test]
    fn unseen_network_and_device_quarantines_only_without_2fa() {
        let without = analyze_login(
            &known(&[("203.0.113.0/24", "Firefox on Linux")]),
            &[],
            Some("198.51.100.0/24"),
            "Chrome on Windows",
            false,
        );
        assert!(without.suspicious && without.notify_user);
        assert_eq!(without.reason, Some("new_network_and_device"));

        let with = analyze_login(
            &known(&[("203.0.113.0/24", "Firefox on Linux")]),
            &[],
            Some("198.51.100.0/24"),
            "Chrome on Windows",
            true,
        );
        assert!(!with.suspicious && with.notify_user);
        assert_eq!(with.reason, Some("new_network_and_device"));
    }

    #[test]
    fn rapid_network_jump_quarantines_without_2fa() {
        let out = analyze_login(
            &known(&[("203.0.113.0/24", "Firefox on Linux")]),
            &["203.0.113.0/24".to_owned()],
            Some("198.51.100.0/24"),
            "Firefox on Linux",
            false,
        );
        assert_eq!(
            out,
            LoginAnalysis {
                suspicious: true,
                reason: Some("rapid_network_change"),
                notify_user: true,
            }
        );
    }

    #[test]
    fn quarantine_expires_after_window_or_upon_verification() {
        let now = Utc::now();
        assert!(is_quarantined(true, None, now - Duration::hours(1), now));
        assert!(!is_quarantined(true, None, now - Duration::hours(25), now));
        assert!(!is_quarantined(
            true,
            Some(now - Duration::minutes(5)),
            now - Duration::hours(1),
            now
        ));
        assert!(!is_quarantined(false, None, now, now));
    }

    #[test]
    fn device_family_classifies_coarse_browser_and_os() {
        assert_eq!(
            device_family("Mozilla/5.0 (X11; Linux x86_64; rv:128.0) Gecko/20100101 Firefox/128.0"),
            "Firefox on Linux"
        );
        assert_eq!(device_family("curl/8.5.0"), "Unknown client");
    }
}
