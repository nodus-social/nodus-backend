use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;

use super::config::RateLimitConfig;
use super::limiter::{LimitScope, LimitTier, RateLimiter};
use super::{classify, IpCidr};
use crate::state::{AppState, InstanceConfig};
use nodus_server_store::Store;

fn test_config() -> RateLimitConfig {
    RateLimitConfig {
        public_per_minute: 120,
        public_burst: 2,
        resolve_per_minute: 60,
        resolve_burst: 1,
        internal_per_minute: 600,
        internal_burst: 3,
        internal_sources: Vec::new(),
    }
}

#[test]
fn rate_limit_config_defaults_match_the_documented_values_and_loopback_sources() {
    let config = RateLimitConfig::default();
    assert_eq!(config.public_per_minute, 120);
    assert_eq!(config.public_burst, 30);
    assert_eq!(config.resolve_per_minute, 10);
    assert_eq!(config.resolve_burst, 5);
    assert_eq!(config.internal_per_minute, 600);
    assert_eq!(config.internal_burst, 100);
    assert_eq!(
        config.internal_sources,
        vec![
            IpCidr::parse("127.0.0.1/32").expect("loopback v4"),
            IpCidr::parse("::1/128").expect("loopback v6"),
        ]
    );
    assert!(config.is_internal_source(Some(IpAddr::V4(Ipv4Addr::LOCALHOST))));
    assert!(config.is_internal_source(Some(IpAddr::V6(Ipv6Addr::LOCALHOST))));
    assert!(!config.is_internal_source(Some(IpAddr::V4(Ipv4Addr::new(10, 0, 1, 2)))));
    assert!(!config.is_internal_source(None));
}

#[test]
fn remote_expansion_surfaces_are_classified_and_other_routes_are_not() {
    let get = axum::http::Method::GET;
    assert_eq!(
        classify(&get, "/api/v2/search", Some("q=ada")),
        Some(LimitTier::Public)
    );
    assert_eq!(
        classify(&get, "/api/v2/search", Some("q=ada&resolve=true")),
        Some(LimitTier::Resolve)
    );
    assert_eq!(
        classify(&get, "/api/v1/search", Some("q=ada&resolve=true")),
        Some(LimitTier::Resolve)
    );
    assert_eq!(
        classify(&get, "/api/v1/accounts/lookup", Some("acct=ada")),
        Some(LimitTier::Public)
    );
    for path in [
        "/api/v1/accounts/01j00000000000000000000000",
        "/api/v1/accounts/01j00000000000000000000000/statuses",
        "/api/v1/accounts/01j00000000000000000000000/followers",
        "/api/v1/accounts/01j00000000000000000000000/following",
        "/api/v1/statuses/01j00000000000000000000000",
        "/api/v1/statuses/01j00000000000000000000000/context",
        "/api/v1/pages/profile/01j00000000000000000000000",
        "/api/v1/pages/status/01j00000000000000000000000",
    ] {
        assert_eq!(
            classify(&get, path, None),
            Some(LimitTier::Public),
            "{path} should be limited"
        );
    }

    for path in [
        "/healthz",
        "/api/v1/timelines/public",
        "/api/v1/accounts/relationships",
        "/api/v1/accounts/verify_credentials",
        "/api/v1/statuses/01j00000000000000000000000/history",
        "/api/v1/pages/something/else",
    ] {
        assert_eq!(
            classify(&get, path, None),
            None,
            "{path} must stay unguarded"
        );
    }
    assert_eq!(
        classify(&axum::http::Method::POST, "/api/v2/search", None),
        None
    );
}

#[test]
fn resolve_true_is_parsed_as_a_boolean_query_value() {
    for query in ["resolve=true", "q=alice&resolve=TRUE", "resolve=true&q=x"] {
        assert_eq!(
            classify(&axum::http::Method::GET, "/api/v2/search", Some(query)),
            Some(LimitTier::Resolve),
            "{query}"
        );
    }
    assert_eq!(
        classify(
            &axum::http::Method::GET,
            "/api/v2/search",
            Some("q=resolve%3Dtrue")
        ),
        Some(LimitTier::Public)
    );
    assert_eq!(
        classify(
            &axum::http::Method::GET,
            "/api/v2/search",
            Some("q=alice&resolve=false")
        ),
        Some(LimitTier::Public)
    );
}

#[test]
fn scopes_have_independent_buckets_and_refill_on_the_configured_clock() {
    let limiter = RateLimiter::new(test_config());
    let start = Instant::now();
    let public = LimitScope {
        tier: LimitTier::Public,
        internal: false,
    };
    assert!(limiter.check_at(public, "account:a", start).allowed);
    assert!(limiter.check_at(public, "account:a", start).allowed);
    assert!(
        !limiter.check_at(public, "account:a", start).allowed,
        "the public burst is two"
    );
    assert!(
        limiter.check_at(public, "account:b", start).allowed,
        "a different account has its own bucket"
    );

    let resolve = LimitScope {
        tier: LimitTier::Resolve,
        internal: false,
    };
    assert!(
        limiter.check_at(resolve, "account:a", start).allowed,
        "resolution is a separate bucket from ordinary public reads"
    );
    assert!(!limiter.check_at(resolve, "account:a", start).allowed);

    let internal = LimitScope {
        tier: LimitTier::Public,
        internal: true,
    };
    for _ in 0..3 {
        assert!(
            limiter.check_at(internal, "account:a", start).allowed,
            "the internal SSR budget is separate"
        );
    }
    assert!(!limiter.check_at(internal, "account:a", start).allowed);

    let refilled = start + Duration::from_secs(1);
    assert!(
        limiter.check_at(public, "account:a", refilled).allowed,
        "120/min refills two tokens per second"
    );
}

#[test]
fn internal_sources_match_cidrs_and_canonical_ipv4_mapped_addresses() {
    let source = IpCidr::parse("10.0.1.2/32").expect("single host");
    assert!(source.contains(IpAddr::V4(Ipv4Addr::new(10, 0, 1, 2))));
    assert!(!source.contains(IpAddr::V4(Ipv4Addr::new(10, 0, 1, 3))));

    let loopback_v6 = IpCidr::parse("::1/128").expect("ipv6 host");
    assert!(loopback_v6.contains(IpAddr::V6(Ipv6Addr::LOCALHOST)));

    let subnet = IpCidr::parse("10.0.1.0/24").expect("subnet");
    assert!(subnet.contains(IpAddr::V4(Ipv4Addr::new(10, 0, 1, 99))));
    assert!(!subnet.contains(IpAddr::V4(Ipv4Addr::new(10, 0, 2, 1))));

    assert!(IpCidr::parse("not-an-address").is_err());
    assert!(IpCidr::parse("10.0.1.2/33").is_err());
}

fn instance_config() -> InstanceConfig {
    InstanceConfig {
        domain: "social.test".to_owned(),
        base_url: "https://social.test".to_owned(),
        title: "Nodus test".to_owned(),
        description: "A test instance".to_owned(),
        contact_email: None,
        api_version: "4.3.0".to_owned(),
        version: "0.1.0".to_owned(),
        registrations_open: false,
    }
}

fn limited_app(config: RateLimitConfig) -> axum::Router {
    let store = Store::connect_lazy("postgres://nodus:nodus@127.0.0.1:1/nodus", 1);
    crate::router(AppState::new(store, instance_config()).with_rate_limits(config))
}

async fn send(app: &axum::Router, path: &str) -> (StatusCode, axum::http::HeaderMap, String) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (
        status,
        headers,
        String::from_utf8_lossy(&bytes).into_owned(),
    )
}

#[tokio::test]
async fn resolve_search_requires_auth_and_rate_limits_with_retry_headers() {
    let app = limited_app(test_config());

    let (status, headers, body) =
        send(&app, "/api/v2/search?q=alice%40remote.example&resolve=true").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert!(body.contains("requires an authenticated user"), "{body}");
    assert_eq!(
        headers.get("ratelimit-limit").and_then(|v| v.to_str().ok()),
        Some("60")
    );
    assert_eq!(
        headers
            .get("ratelimit-remaining")
            .and_then(|v| v.to_str().ok()),
        Some("0"),
        "the request consumed the one resolution token"
    );

    let (status, headers, body) =
        send(&app, "/api/v2/search?q=alice%40remote.example&resolve=true").await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert!(body.contains("Too many requests"), "{body}");
    assert_eq!(
        headers.get("retry-after").and_then(|v| v.to_str().ok()),
        Some("1"),
        "60/min refills one token per second"
    );
    assert_eq!(
        headers
            .get("ratelimit-remaining")
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );
    assert_eq!(
        headers.get("ratelimit-reset").and_then(|v| v.to_str().ok()),
        Some("1")
    );
}

#[tokio::test]
async fn the_older_v1_search_path_enforces_the_same_resolve_gate() {
    let app = limited_app(test_config());
    let (status, _, body) =
        send(&app, "/api/v1/search?q=alice%40remote.example&resolve=true").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
}

#[tokio::test]
async fn health_is_not_given_rate_limit_headers() {
    let app = limited_app(test_config());
    let (status, headers, body) = send(&app, "/healthz").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        headers.get("ratelimit-limit").is_none(),
        "the guard must not attach to unguarded routes"
    );
}
