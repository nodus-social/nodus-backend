//! Inbound rate limiting for public remote-expansion surfaces.
//!
//! The surfaces covered are the ones an anonymous crawler can turn into outbound fetches:
//! search, account lookup/show/statuses/followers/following, status show/context and the
//! public page routes. Ordinary reads share one bucket; `resolve=true` search uses the
//! stricter resolution bucket. Requests are keyed by the authenticated account id when a
//! valid bearer token is present, otherwise by the observed client address from the
//! transport (`NODUS_TRUSTED_PROXIES` decides whether `X-Forwarded-For` is honoured).
//!
//! The bucket store is process-local; with `N` API replicas the fleet limit is `N` times
//! the configured value, so deployment docs pair this with reverse-proxy limits. All
//! bucket operations go through [`RateLimiter`], which is the seam a future shared backend
//! would replace.

mod config;
mod limiter;
#[cfg(test)]
mod tests;

pub use config::{IpCidr, RateLimitConfig};

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::auth;
use crate::error::ApiError;
use crate::state::AppState;

pub use self::limiter::RateLimiter;
use self::limiter::{retry_seconds, LimitDecision, LimitScope, LimitTier};

/// Every request without a `ConnectInfo` peer shares the `peer:unknown` bucket, so warn
/// once rather than letting an operator discover it only from a surprising `429` blast.
static WARNED_MISSING_PEER: AtomicBool = AtomicBool::new(false);

/// Account names that sit in the `/accounts/{...}` namespace but are not account ids.
const ACCOUNT_RESERVED_SEGMENTS: [&str; 6] = [
    "lookup",
    "relationships",
    "verify_credentials",
    "update_credentials",
    "move",
    "aliases",
];

/// The middleware installed on the API router. It is a no-op outside the limited route
/// set, and a `429` response carries the `Retry-After` and `RateLimit-*` headers.
pub async fn guard(State(state): State<AppState>, mut request: Request, next: Next) -> Response {
    let Some(tier) = classify(
        request.method(),
        request.uri().path(),
        request.uri().query(),
    ) else {
        return next.run(request).await;
    };
    let now = Instant::now();
    let peer = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(address)| address.ip());
    if peer.is_none() && !WARNED_MISSING_PEER.swap(true, Ordering::Relaxed) {
        tracing::warn!(
            identity = "peer:unknown",
            "rate-limited request has no ConnectInfo peer; all such requests share the peer:unknown bucket"
        );
    }
    let internal = state.rate_limiter().is_internal(peer);
    let account_id = resolve_account(&state, &mut request, now).await;
    let identity = if let Some(account_id) = account_id {
        format!("account:{account_id}")
    } else if let Some(peer) = peer {
        format!("peer:{peer}")
    } else {
        "peer:unknown".to_owned()
    };
    let scope = LimitScope { tier, internal };
    let decision = state.rate_limiter().check(scope, &identity);
    if !decision.allowed {
        tracing::warn!(
            tier = ?tier,
            internal,
            path = %request.uri().path(),
            identity = %identity,
            retry_after_secs = retry_seconds(&decision),
            "rate limit exceeded"
        );
        let mut response = ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "Too many requests. Please try again later.",
        )
        .into_response();
        apply_headers(&mut response, &decision, true);
        return response;
    }
    let mut response = next.run(request).await;
    apply_headers(&mut response, &decision, false);
    response
}

/// Resolves a valid bearer token to its account id, caching the id for the bucket key.
///
/// On a cache miss the verified `Authenticated` is planted in the request extensions so
/// the handler's [`crate::auth::Auth`] extractor reuses it instead of querying the token
/// table twice. That keeps authenticated requests' statement count unchanged by rate
/// limiting. The handler still checks network blocks in its extractor.
async fn resolve_account(state: &AppState, request: &mut Request, now: Instant) -> Option<String> {
    let token = auth::bearer_token(request.headers())?;
    let digest = auth::token_digest(token);
    if let Some(account_id) = state.rate_limiter().cached_account(&digest, now) {
        return Some(account_id);
    }
    match nodus_server_store::accounts::verify_token(state.store().pool(), &digest).await {
        Ok(Some(authenticated)) => {
            let account_id = authenticated.account.id.clone();
            state
                .rate_limiter()
                .remember_account(&digest, &account_id, now);
            request.extensions_mut().insert(authenticated);
            Some(account_id)
        }
        Ok(None) => None,
        Err(error) => {
            tracing::warn!(%error, "could not verify a token for rate limiting");
            None
        }
    }
}

/// Classifies one request into the limited surface it belongs to, or `None` when it is
/// outside the guard. The classifier is deliberately a pure function of method, path and
/// query so the route table's decisions are unit-tested without a database.
pub(crate) fn classify(method: &Method, path: &str, query: Option<&str>) -> Option<LimitTier> {
    if method != Method::GET && method != Method::HEAD {
        return None;
    }
    let parts: Vec<&str> = path.split('/').collect();
    match parts.as_slice() {
        ["", "api", "v2" | "v1", "search"] => Some(if resolve_requested(query) {
            LimitTier::Resolve
        } else {
            LimitTier::Public
        }),
        ["", "api", "v1", "accounts", "lookup"] => Some(LimitTier::Public),
        ["", "api", "v1", "accounts", id]
            if !id.is_empty() && !ACCOUNT_RESERVED_SEGMENTS.contains(id) =>
        {
            Some(LimitTier::Public)
        }
        ["", "api", "v1", "accounts", id, "statuses" | "followers" | "following"]
            if !id.is_empty() =>
        {
            Some(LimitTier::Public)
        }
        ["", "api", "v1", "statuses", id] if !id.is_empty() => Some(LimitTier::Public),
        ["", "api", "v1", "statuses", id, "context"] if !id.is_empty() => Some(LimitTier::Public),
        ["", "api", "v1", "pages", "profile" | "status", id] if !id.is_empty() => {
            Some(LimitTier::Public)
        }
        _ => None,
    }
}

/// Whether the raw query asks for search resolution.
fn resolve_requested(query: Option<&str>) -> bool {
    query.is_some_and(|raw| {
        url::form_urlencoded::parse(raw.as_bytes())
            .any(|(key, value)| key == "resolve" && value.eq_ignore_ascii_case("true"))
    })
}

fn apply_headers(response: &mut Response, decision: &LimitDecision, denied: bool) {
    insert_number(
        response.headers_mut(),
        "ratelimit-limit",
        u64::from(decision.limit),
    );
    insert_number(
        response.headers_mut(),
        "ratelimit-remaining",
        u64::from(decision.remaining),
    );
    insert_number(
        response.headers_mut(),
        "ratelimit-reset",
        decision.reset_secs,
    );
    if denied {
        insert_number(
            response.headers_mut(),
            "retry-after",
            retry_seconds(decision),
        );
    }
}

fn insert_number(headers: &mut HeaderMap, name: &'static str, value: u64) {
    if let Ok(value) = HeaderValue::from_str(&value.to_string()) {
        headers.insert(axum::http::header::HeaderName::from_static(name), value);
    }
}
