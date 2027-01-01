//! Finding a remote account from a handle or a link.
//!
//! A reader who pastes `@alice@remote.test` into search expects the instance to go and
//! look. That is one WebFinger request and one actor fetch, done only when the client
//! explicitly asks with `resolve=true`, and cached in `account` afterwards so the second
//! lookup is a row read.
//!
//! Both requests are made by [`client_for`], which resolves the host itself and then
//! pins the connection to the address it checked. Checking a name and then letting the
//! system resolve it again would leave a rebinding window; connecting to the address we
//! validated closes it.

use std::net::IpAddr;
use std::time::Duration;

use axum::http::StatusCode;
use serde_json::Value;

use crate::activitypub::{is_disallowed_ipv4, is_disallowed_ipv6, validate_remote_url};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

const USER_AGENT: &str = concat!("nodus/", env!("CARGO_PKG_VERSION"));
const TIMEOUT: Duration = Duration::from_secs(8);
/// Actor types we accept. A `Group` is a group account; `Application` is a bot.
const ACTOR_KINDS: [&str; 5] = ["Person", "Application", "Service", "Group", "Organization"];

/// One of our own actors, used to sign outgoing reads.
#[derive(Debug, Clone)]
pub struct Signer {
    key_id: String,
    private_key_pem: String,
}

impl Signer {
    /// Builds the `#main-key` id the way our own actor document publishes it: the stored
    /// actor `uri` when the account has one, otherwise the path this instance serves.
    #[must_use]
    pub fn new(
        instance: &crate::state::InstanceConfig,
        username: &str,
        uri: Option<&str>,
        private_key_pem: &str,
    ) -> Self {
        let actor = uri.map_or_else(
            || {
                format!(
                    "{}/users/{username}",
                    instance.base_url.trim_end_matches('/')
                )
            },
            str::to_owned,
        );
        Self {
            key_id: format!("{actor}#main-key"),
            private_key_pem: private_key_pem.to_owned(),
        }
    }
}

/// Signs an outgoing request with our own key, over the body it carries.
///
/// A read signs an empty body and still sends the digest header the format requires. The
/// Misskey `users/show` call is the one outbound write, and it signs the JSON it posts, so
/// a peer that checks the digest sees the body it actually received.
pub(crate) fn sign_request(
    signer: &Signer,
    method: &str,
    path: &str,
    host: &str,
    body: &[u8],
) -> Option<nodus_server_federation::SignedHeaders> {
    nodus_server_federation::sign(
        method,
        path,
        host,
        chrono::Utc::now(),
        body,
        &signer.key_id,
        &signer.private_key_pem,
    )
    .map_err(|error| tracing::warn!(%error, "signing failed"))
    .ok()
}

/// A remote account, ready to be stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteActor {
    pub uri: String,
    pub username: String,
    pub domain: String,
    pub display_name: String,
    pub note: String,
    pub avatar_url: Option<String>,
    pub header_url: Option<String>,
    pub inbox_url: Option<String>,
    pub shared_inbox_url: Option<String>,
    pub public_key_pem: Option<String>,
    pub locked: bool,
    pub bot: bool,
}

/// What a reader actually typed: a handle or a link to a profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Handle { user: String, host: String },
    Link { url: String, host: String },
}

/// Reads a handle (`@user@host`, `user@host`) or a profile link (`https://host/@user`).
///
/// A link is normally `https`. It may be `http` only when its host is named in
/// `NODUS_ALLOW_INSECURE_PEERS`, which is the one way an operator running a lab on the
/// local network can point this instance at a peer that has no certificate. Refusing an
/// unlisted plain-http link here, before any lookup, keeps that decision in one place.
#[must_use]
pub fn parse_target(raw: &str) -> Option<Target> {
    parse_target_with(raw, insecure_peer_hosts())
}

/// The same parse against an explicit allowlist, so the tests do not depend on the
/// process environment.
fn parse_target_with(raw: &str, insecure: &[String]) -> Option<Target> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.contains("://") {
        let url = url::Url::parse(trimmed).ok()?;
        let host = url.host_str()?.to_ascii_lowercase();
        if !scheme_allowed_with(url.scheme(), &host, insecure) {
            return None;
        }
        if !valid_host(&host) {
            return None;
        }
        return Some(Target::Link {
            url: url.to_string(),
            host,
        });
    }
    let without_prefix = strip_acct_prefix(trimmed).trim_start_matches('@');
    let (user, host) = without_prefix.rsplit_once('@')?;
    let host = host.to_ascii_lowercase();
    if !valid_user(user) || !valid_host(&host) {
        return None;
    }
    Some(Target::Handle {
        user: user.to_owned(),
        host,
    })
}

fn strip_acct_prefix(raw: &str) -> &str {
    if raw
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("acct:"))
    {
        &raw[5..]
    } else {
        raw
    }
}

/// Extracts `user` from a profile URL whose path is `/@{user}` (optional trailing `/`,
/// no extra path segments, query, or fragment).
fn profile_link_user(url: &str) -> Option<String> {
    let parsed = url::Url::parse(url).ok()?;
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return None;
    }
    let user = parsed.path().strip_prefix("/@")?;
    let user = user.strip_suffix('/').unwrap_or(user);
    valid_user(user).then(|| user.to_owned())
}

/// A host we are willing to connect to: a name, never an address literal.
fn valid_host(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && host.contains('.')
        && !host.starts_with('.')
        && !host.ends_with('.')
        && host.parse::<IpAddr>().is_err()
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

fn valid_user(user: &str) -> bool {
    !user.is_empty()
        && user.len() <= 64
        && user
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

/// Splits a comma-separated host list from the environment.
///
/// Both allowlists below share this parse: a name may be written bare or with an
/// `https://` prefix and a trailing slash, names are lowercased, and an empty variable
/// yields no hosts. One spelling for both means an operator does not have to remember
/// which variable expects which form.
fn env_host_list(name: &str) -> Vec<String> {
    std::env::var(name)
        .unwrap_or_default()
        .split(',')
        .map(|host| {
            host.trim()
                .trim_start_matches("https://")
                .trim_end_matches('/')
        })
        .filter(|host| !host.is_empty())
        .map(str::to_ascii_lowercase)
        .collect()
}

/// Hosts the operator has vouched for, which may resolve to a private address.
///
/// The guard below exists so a stranger cannot point us at `127.0.0.1` or the LAN. An
/// operator running several instances on one network is not a stranger: on a Proxmox host
/// `/etc/hosts` pins every service name to the bridge address, so `mastodon.example`
/// resolves to `10.0.1.x` from inside the container and a strict guard makes the whole
/// federation path unreachable. `NODUS_ALLOW_PRIVATE_HOSTS` names those hosts explicitly
/// (comma separated); nothing is trusted that is not named.
fn trusted_private_hosts() -> &'static [String] {
    static HOSTS: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    HOSTS.get_or_init(|| env_host_list("NODUS_ALLOW_PRIVATE_HOSTS"))
}

/// Hosts the operator has named as reachable without TLS.
///
/// This answers a different question from [`trusted_private_hosts`], not a stronger form
/// of the same one. A private address is still spoken to over TLS unless it is also named
/// here; a public host named here is spoken to in clear. The use case is a local
/// federation lab whose peers run in development mode with no certificate, where the only
/// alternative is terminating TLS for a peer that exists for an afternoon. The default,
/// an empty list, accepts `https` only and is the previous behaviour exactly; listing a
/// host does not lift the private-address guard, it only permits `http` and the port that
/// target names. This is an escape hatch with a real cost: traffic to a named host is
/// readable and modifiable on the path, and TLS no longer proves who answered.
fn insecure_peer_hosts() -> &'static [String] {
    static HOSTS: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    HOSTS.get_or_init(|| env_host_list("NODUS_ALLOW_INSECURE_PEERS"))
}

fn is_insecure_peer(host: &str) -> bool {
    insecure_peer_hosts()
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(host))
}

/// Whether this instance may speak to `host` with `scheme`.
///
/// `https` is the transport for everyone. `http` is permitted only for a host the
/// operator named in `NODUS_ALLOW_INSECURE_PEERS`; every other scheme is not a
/// federation transport at all. Both directions use this one decision: the outbound
/// client when it dials a peer, and `activitypub::validate_remote_url` when an inbound
/// document or a signer names a URL.
pub(crate) fn scheme_allowed(scheme: &str, host: &str) -> bool {
    scheme_allowed_with(scheme, host, insecure_peer_hosts())
}

/// The same decision against an explicit list, so a test does not depend on the process
/// environment.
fn scheme_allowed_with(scheme: &str, host: &str, insecure: &[String]) -> bool {
    scheme == "https" || (scheme == "http" && insecure.iter().any(|allowed| allowed == host))
}

/// Whether a link inside a document points somewhere this instance could fetch.
///
/// Actor ids and avatars are usually absolute `https` URLs, but a development-mode peer
/// publishes `http` ones. Such a link is acceptable only when its own host is named in
/// `NODUS_ALLOW_INSECURE_PEERS` — a document cannot smuggle in a plain-http link to some
/// other host.
pub(crate) fn acceptable_url(url: &str) -> bool {
    url::Url::parse(url).is_ok_and(|parsed| {
        scheme_allowed(
            parsed.scheme(),
            &parsed.host_str().unwrap_or_default().to_ascii_lowercase(),
        )
    })
}

/// Says once per host that its peer is being reached without TLS.
///
/// The warning is the operator's only signal that the escape hatch is in use: a lab left
/// configured this way otherwise looks exactly like a peer with a working certificate.
/// One line per host, not per request, so a busy timeline cannot bury it.
fn warn_insecure_peer(host: &str) {
    static WARNED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    let mut warned = WARNED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if warned.iter().any(|seen| seen.eq_ignore_ascii_case(host)) {
        return;
    }
    warned.push(host.to_owned());
    tracing::warn!(
        %host,
        "reaching this peer over plain http because NODUS_ALLOW_INSECURE_PEERS names it; \
         TLS is not used"
    );
}

/// The client for an outbound URL, with the default budget.
pub(crate) async fn client_for(url: &url::Url) -> ApiResult<reqwest::Client> {
    client_for_with(url, TIMEOUT).await
}

/// The same guard, with a budget of the caller's choosing.
///
/// A peer block list is a download, not a probe: the default eight seconds is right for
/// asking an actor's inbox to accept a delivery, and too little to read a few thousand
/// lines from a list host over a slow link. The address check is identical either way —
/// only how long we are willing to wait for the body changes.
///
/// The scheme and port come from `url`, never from a constant: a named plain-http peer is
/// dialled on the port its target names, and the address pinned for the SSRF guard is the
/// one resolved for that same port. For an `https` target this is 443 as before.
/// Resolves `host:port` and returns the first SSRF-safe public address (or an address
/// on a host explicitly allowlisted in `NODUS_TRUSTED_PRIVATE_HOSTS`).
pub(crate) async fn resolve_public_addr(host: &str, port: u16) -> ApiResult<std::net::SocketAddr> {
    let addrs: Vec<_> = tokio::net::lookup_host((host, port))
        .await
        .map_err(|_| unreachable(host))?
        .collect();
    let trusted = trusted_private_hosts()
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(host));
    addrs
        .iter()
        .find(|addr| {
            trusted
                || match addr.ip() {
                    IpAddr::V4(v4) => !is_disallowed_ipv4(v4),
                    IpAddr::V6(v6) => !is_disallowed_ipv6(v6),
                }
        })
        .copied()
        .ok_or_else(|| unreachable(host))
}

/// Validates a remote instance hostname supplied for live streaming.
///
/// Accepts a bare domain or `https://domain/` and rejects IP literals, ports, paths,
/// credentials, `localhost`, and this instance's own domain.
pub(crate) fn validate_remote_stream_host(raw: &str, own_domain: &str) -> ApiResult<String> {
    let trimmed = raw.trim().to_ascii_lowercase();
    let stripped = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or(&trimmed);
    let host = stripped.trim_end_matches('/');
    if host.is_empty()
        || host.len() > 253
        || host.contains('/')
        || host.contains('@')
        || host.contains(':')
        || host.contains('?')
        || host.contains('#')
        || !host.contains('.')
        || host.starts_with('.')
        || host.ends_with('.')
        || host.parse::<IpAddr>().is_ok()
        || !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.'))
        || host.split('.').any(|label| {
            label.is_empty() || label.len() > 63 || label.starts_with('-') || label.ends_with('-')
        })
    {
        return Err(ApiError::unprocessable("Invalid remote instance host."));
    }
    if host == "localhost"
        || host.ends_with(".localhost")
        || host
            .rsplit('.')
            .next()
            .is_some_and(|tld| tld.eq_ignore_ascii_case("local"))
    {
        return Err(ApiError::unprocessable(
            "Local addresses cannot be streamed.",
        ));
    }
    let own = own_domain.trim().to_ascii_lowercase();
    if !own.is_empty() && host == own {
        return Err(ApiError::unprocessable(
            "Use the local timeline for this instance.",
        ));
    }
    Ok(host.to_owned())
}

async fn client_for_with(url: &url::Url, timeout: Duration) -> ApiResult<reqwest::Client> {
    let host = url
        .host_str()
        .ok_or_else(|| ApiError::unprocessable("that URL has no host"))?
        .to_ascii_lowercase();
    if !scheme_allowed(url.scheme(), &host) {
        return Err(ApiError::unprocessable("only https URLs can be fetched"));
    }
    if url.scheme() == "http" {
        warn_insecure_peer(&host);
    }
    let port = url.port_or_known_default().unwrap_or(443);
    let address = resolve_public_addr(&host, port).await?;
    reqwest::Client::builder()
        .timeout(timeout)
        .user_agent(USER_AGENT)
        .redirect(reqwest::redirect::Policy::none())
        .resolve(&host, address)
        .build()
        .map_err(|error| {
            tracing::warn!(%host, %error, "could not build the outbound client");
            unavailable()
        })
}

/// The client for a URL an administrator supplied, built by the same guard.
///
/// The scheme check lives here rather than in the handler because it is the same decision
/// either way: what this instance is willing to talk to. `client_for_with` then resolves the
/// host once, refuses a private answer, and pins the connection to the address it checked,
/// so a host that answers differently on the second lookup gains nothing. `http` is
/// accepted only for a host named in `NODUS_ALLOW_INSECURE_PEERS`.
pub(crate) async fn outbound_client(url: &str, timeout: Duration) -> ApiResult<reqwest::Client> {
    let parsed =
        url::Url::parse(url).map_err(|_| ApiError::unprocessable("that URL is not a URL"))?;
    client_for_with(&parsed, timeout).await
}

fn unreachable(host: &str) -> ApiError {
    tracing::debug!(%host, "refused to reach a remote host");
    ApiError::unprocessable("That account's instance is not reachable from here.")
}

fn unavailable() -> ApiError {
    ApiError::new(StatusCode::BAD_GATEWAY, "That instance did not answer.")
}

/// The largest media file the content-set check will pull into memory.
///
/// The bytes are hashed and dropped, so this is a work budget rather than storage: eight
/// megabytes covers a photo at any sane size and refuses a video that would spend the whole
/// ingest window on a check nobody asked for.
const MEDIA_FETCH_MAX: usize = 8 * 1024 * 1024;

/// A media host that has not answered in this long is not going to answer usefully.
const MEDIA_FETCH_TIMEOUT: Duration = Duration::from_secs(4);
/// Total attempts for one media fetch, including the first request.
const MEDIA_FETCH_ATTEMPTS: usize = 3;
/// First retry delay when the host sends no usable `Retry-After`.
const MEDIA_RETRY_BASE_DELAY: Duration = Duration::from_millis(500);
/// Upper bound for an honoured `Retry-After`, so a hostile or broken peer cannot pin a
/// worker for hours.
const MEDIA_RETRY_AFTER_MAX: Duration = Duration::from_secs(5);
/// Background media federation waits this long for a token bucket refill instead of
/// dropping the row the moment a burst is exhausted.
const MEDIA_BUDGET_WAIT: Duration = Duration::from_secs(2);

/// Reads a remote attachment, so the content-set check can hash it.
///
/// The same client as every other outbound read: the host is resolved here, checked against
/// the private-address guard, and the connection pinned to the address that was checked.
/// Only `https`, only names (`client_for` refuses an address literal), and no redirects —
/// the target of a redirect was never checked. Every failure is `None`, because a media
/// host that is down is not a reason to refuse a post; it only means we cannot look.
pub(crate) async fn fetch_media_bytes(url: &str) -> Option<Vec<u8>> {
    fetch_media_bytes_inner(None, url, MEDIA_FETCH_MAX, MEDIA_FETCH_TIMEOUT).await
}

/// The same media read, charged to the request-triggered outbound budget.
pub(crate) async fn fetch_media_bytes_guarded(state: &AppState, url: &str) -> Option<Vec<u8>> {
    fetch_media_bytes_inner(Some(state), url, MEDIA_FETCH_MAX, MEDIA_FETCH_TIMEOUT).await
}

/// Reads a remote attachment along with its upstream `Content-Type` header (if sent),
/// using the SSRF-pinned client, byte limit, timeout, and outbound fetch budget.
///
/// Background federation uses this path: it waits briefly for a budget refill and
/// retries transient `429`/`5xx`/network failures with `Retry-After` respect.
pub(crate) async fn fetch_media_with_type_capped(
    state: &AppState,
    url: &str,
    max_bytes: usize,
    timeout: Duration,
) -> Option<(Vec<u8>, Option<String>)> {
    fetch_media_with_type_inner(
        Some(state),
        url,
        max_bytes,
        timeout,
        Some(MEDIA_BUDGET_WAIT),
    )
    .await
}

async fn fetch_media_bytes_inner(
    state: Option<&AppState>,
    url: &str,
    max_bytes: usize,
    timeout: Duration,
) -> Option<Vec<u8>> {
    fetch_media_with_type_inner(state, url, max_bytes, timeout, None)
        .await
        .map(|(bytes, _)| bytes)
}

async fn fetch_media_with_type_inner(
    state: Option<&AppState>,
    url: &str,
    max_bytes: usize,
    timeout: Duration,
    budget_wait: Option<Duration>,
) -> Option<(Vec<u8>, Option<String>)> {
    let parsed = url::Url::parse(url).ok()?;
    let host = parsed.host_str()?.to_ascii_lowercase();
    let client = match client_for_with(&parsed, timeout).await {
        Ok(client) => client,
        Err(error) => {
            tracing::debug!(%host, message = error.message(), "refused a media fetch");
            return None;
        }
    };
    fetch_media_with_retry(state, &host, &client, url, max_bytes, timeout, budget_wait).await
}

enum MediaFetchFailure {
    Retryable { retry_after: Option<Duration> },
    Permanent,
}

fn parse_retry_after(raw: Option<&str>, now: chrono::DateTime<chrono::Utc>) -> Option<Duration> {
    let raw = raw?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Ok(seconds) = raw.parse::<u64>() {
        return (seconds > 0).then(|| Duration::from_secs(seconds));
    }
    let target = chrono::DateTime::parse_from_rfc2822(raw).ok()?;
    let delta = target.with_timezone(&chrono::Utc) - now;
    if delta <= chrono::Duration::zero() {
        None
    } else {
        delta.to_std().ok().filter(|delay| !delay.is_zero())
    }
}

fn media_retry_delay(attempt: usize, retry_after: Option<Duration>) -> Duration {
    retry_after.filter(|delay| !delay.is_zero()).map_or_else(
        || {
            let multiplier = 1u32 << attempt.min(2);
            MEDIA_RETRY_BASE_DELAY.saturating_mul(multiplier)
        },
        |delay| delay.min(MEDIA_RETRY_AFTER_MAX),
    )
}

async fn fetch_media_with_retry(
    state: Option<&AppState>,
    host: &str,
    client: &reqwest::Client,
    url: &str,
    max_bytes: usize,
    timeout: Duration,
    budget_wait: Option<Duration>,
) -> Option<(Vec<u8>, Option<String>)> {
    for attempt in 0..MEDIA_FETCH_ATTEMPTS {
        let result = {
            let _permit = match (state, budget_wait) {
                (Some(state), Some(wait)) => {
                    Some(state.remote_budget().acquire_wait(host, wait).await?)
                }
                (Some(state), None) => Some(state.remote_budget().acquire(host).await?),
                (None, _) => None,
            };
            fetch_media_once(client, url, max_bytes, timeout).await
        };
        match result {
            Ok(result) => return Some(result),
            Err(MediaFetchFailure::Permanent) => return None,
            Err(MediaFetchFailure::Retryable { retry_after }) => {
                if attempt + 1 >= MEDIA_FETCH_ATTEMPTS {
                    tracing::warn!(
                        %url,
                        attempts = attempt + 1,
                        "media fetch failed after transient retries"
                    );
                    return None;
                }
                let delay = media_retry_delay(attempt, retry_after);
                tracing::warn!(
                    %url,
                    attempt = attempt + 1,
                    delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                    "media fetch hit a transient failure; retrying"
                );
                tokio::time::sleep(delay).await;
            }
        }
    }
    None
}

async fn fetch_media_once(
    client: &reqwest::Client,
    url: &str,
    max_bytes: usize,
    timeout: Duration,
) -> Result<(Vec<u8>, Option<String>), MediaFetchFailure> {
    let request = client.get(url).header(
        reqwest::header::ACCEPT,
        "image/*, video/*, audio/*, */*;q=0.1",
    );
    let mut response = match tokio::time::timeout(timeout, request.send()).await {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => {
            tracing::debug!(%url, %error, "media fetch failed");
            return Err(MediaFetchFailure::Retryable { retry_after: None });
        }
        Err(_) => {
            tracing::debug!(%url, "media fetch timed out");
            return Err(MediaFetchFailure::Retryable { retry_after: None });
        }
    };
    let status = response.status();
    if !status.is_success() {
        let retry_after_header = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        if status.is_client_error() || status.is_server_error() {
            tracing::warn!(
                %url,
                %status,
                retry_after = retry_after_header.as_deref().unwrap_or(""),
                "media host refused the read"
            );
        } else {
            tracing::debug!(%url, %status, "media host returned a non-success status");
        }
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            let retry_after = parse_retry_after(retry_after_header.as_deref(), chrono::Utc::now());
            return Err(MediaFetchFailure::Retryable { retry_after });
        }
        return Err(MediaFetchFailure::Permanent);
    }
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    if response.content_length().unwrap_or(0) > max_bytes as u64 {
        tracing::debug!(%url, "media is larger than the check will read");
        return Err(MediaFetchFailure::Permanent);
    }
    let mut bytes: Vec<u8> = Vec::new();
    loop {
        let chunk = match tokio::time::timeout(timeout, response.chunk()).await {
            Ok(Ok(Some(chunk))) => chunk,
            Ok(Ok(None)) => break,
            Ok(Err(error)) => {
                tracing::debug!(%url, %error, "media read failed midway");
                return Err(MediaFetchFailure::Retryable { retry_after: None });
            }
            Err(_) => {
                tracing::debug!(%url, "media read timed out midway");
                return Err(MediaFetchFailure::Retryable { retry_after: None });
            }
        };
        if bytes.len() + chunk.len() > max_bytes {
            tracing::debug!(%url, "media grew past the size the check will read");
            return Err(MediaFetchFailure::Permanent);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok((bytes, content_type))
}

/// Finds the actor document for `@user@host` through WebFinger.
async fn webfinger(
    state: &AppState,
    user: &str,
    host: &str,
    signer: Option<&Signer>,
) -> ApiResult<String> {
    let resource = url::form_urlencoded::byte_serialize(format!("acct:{user}@{host}").as_bytes())
        .collect::<String>();
    // A bare handle carries no port, so a named plain-http peer is asked on port 80. A
    // peer on any other port has to be named by actor URL, which does carry one.
    let scheme = if is_insecure_peer(host) {
        "http"
    } else {
        "https"
    };
    let url = url::Url::parse(&format!(
        "{scheme}://{host}/.well-known/webfinger?resource={resource}"
    ))
    .map_err(|_| ApiError::unprocessable("That account's host is not usable."))?;
    let body = get(
        state,
        &url,
        host,
        "application/jrd+json, application/json",
        signer,
    )
    .await?;
    let href = body
        .get("links")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .find(|link| {
            link.get("rel").and_then(Value::as_str) == Some("self")
                && link
                    .get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|kind| kind.contains("activity+json") || kind.contains("ld+json"))
        })
        .and_then(|link| link.get("href"))
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::not_found("That account was not found on its instance."))?;
    if !acceptable_url(href) {
        return Err(ApiError::unprocessable(
            "That instance pointed at a link we will not follow.",
        ));
    }
    Ok(href.to_owned())
}

/// Fetches an actor document. `expected` is the host the reader named: a document that
/// claims to live somewhere else is not the account they asked about.
async fn actor_document(
    state: &AppState,
    url: &str,
    expected: &str,
    signer: Option<&Signer>,
) -> ApiResult<Value> {
    let parsed = url::Url::parse(url)
        .map_err(|_| ApiError::unprocessable("That is not a link to an account."))?;
    if !scheme_allowed(parsed.scheme(), expected) || parsed.host_str() != Some(expected) {
        return Err(ApiError::unprocessable(
            "That link does not belong to the account's instance.",
        ));
    }
    get(
        state,
        &parsed,
        expected,
        "application/activity+json, application/ld+json",
        signer,
    )
    .await
}

/// Outcome of fetching a remote ActivityPub document when callers need to distinguish
/// confirmed deletion (`404`, `410`, or `Tombstone`) from transient or policy failures.
pub(crate) enum FetchDocument {
    Found(Value),
    Gone,
    Unavailable,
}

/// Whether an ActivityPub JSON-LD document represents a deleted `Tombstone`.
pub(crate) fn is_tombstone_document(document: &Value) -> bool {
    document.get("type").and_then(Value::as_str) == Some("Tombstone")
}

/// Classifies a `get()` response, mapping `404`, `410`, or `Tombstone` to
/// [`FetchDocument::Gone`] and all other failures to [`FetchDocument::Unavailable`].
pub(crate) fn classify_document(result: ApiResult<Value>) -> FetchDocument {
    match result {
        Ok(document) if is_tombstone_document(&document) => FetchDocument::Gone,
        Ok(document) => FetchDocument::Found(document),
        Err(error) if matches!(error.status(), StatusCode::NOT_FOUND | StatusCode::GONE) => {
            FetchDocument::Gone
        }
        Err(_) => FetchDocument::Unavailable,
    }
}

/// One signed `GET` through the guard, as JSON.
///
/// `host` is the host the URL must belong to; it is what the signature covers and what a
/// failure is logged against. Also read by the remote-profile backfill, which fetches an
/// actor's collections and outbox through the same guard rather than a second client.
pub(crate) async fn get(
    state: &AppState,
    url: &url::Url,
    host: &str,
    accept: &str,
    signer: Option<&Signer>,
) -> ApiResult<Value> {
    let Some(_permit) = state.remote_budget().acquire(host).await else {
        return Err(local_refusal());
    };
    fetch_get(url, host, accept, signer).await
}

/// One signed `GET` that waits up to `wait` for a host budget token.
///
/// Detached backfill crawls use this while the request-triggered paths keep the immediate
/// refusal of [`get`]: a deployment with a small per-host burst would otherwise truncate a
/// crawl after its first request even though the next token arrives moments later.
pub(crate) async fn get_wait(
    state: &AppState,
    url: &url::Url,
    host: &str,
    accept: &str,
    signer: Option<&Signer>,
    wait: Duration,
) -> ApiResult<Value> {
    let Some(_permit) = state.remote_budget().acquire_wait(host, wait).await else {
        return Err(local_refusal());
    };
    fetch_get(url, host, accept, signer).await
}

fn local_refusal() -> ApiError {
    ApiError::local_refusal(StatusCode::BAD_GATEWAY, "That instance did not answer.")
}

async fn fetch_get(
    url: &url::Url,
    host: &str,
    accept: &str,
    signer: Option<&Signer>,
) -> ApiResult<Value> {
    let client = client_for(url).await?;
    let mut request = client
        .get(url.as_str())
        .header(reqwest::header::ACCEPT, accept);
    if let Some(signer) = signer {
        let path = url.query().map_or_else(
            || url.path().to_owned(),
            |query| format!("{}?{query}", url.path()),
        );
        if let Some(headers) = sign_request(signer, "GET", &path, host, b"") {
            for (name, value) in headers.pairs() {
                request = request.header(name, value);
            }
        } else {
            tracing::warn!(%host, "could not sign the outgoing request");
        }
    }
    let response = request.send().await.map_err(|error| {
        tracing::debug!(%url, %error, "remote fetch failed");
        unavailable()
    })?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Err(ApiError::not_found(
            "That account was not found on its instance.",
        ));
    }
    if response.status() == reqwest::StatusCode::GONE {
        return Err(ApiError::new(
            StatusCode::GONE,
            "That record is no longer available on its instance.",
        ));
    }
    if !response.status().is_success() {
        return Err(unavailable());
    }
    response.json::<Value>().await.map_err(|error| {
        tracing::debug!(%url, %error, "remote answer was not JSON");
        unavailable()
    })
}

/// Resolves a handle or profile link into an account we can store.
pub async fn resolve(
    state: &AppState,
    term: &str,
    signer: Option<&Signer>,
) -> ApiResult<RemoteActor> {
    let target = parse_target(term)
        .ok_or_else(|| ApiError::unprocessable("That is not a handle or a link to an account."))?;
    let (document, user, host) = match target {
        Target::Handle { user, host } => {
            let document_url = webfinger(state, &user, &host, signer).await?;
            let document = actor_document(state, &document_url, &host, signer).await?;
            (document, user, host)
        }
        Target::Link { url, host } => match actor_document(state, &url, &host, signer).await {
            Ok(document) => (document, String::new(), host),
            Err(error) => {
                if let Some(user) = profile_link_user(&url) {
                    let document_url = webfinger(state, &user, &host, signer).await?;
                    let document = actor_document(state, &document_url, &host, signer).await?;
                    (document, user, host)
                } else {
                    return Err(error);
                }
            }
        },
    };
    actor_from_document(&document, &user, &host)
}

/// Reads the fields we keep out of an actor document.
pub fn actor_from_document(
    document: &Value,
    fallback_user: &str,
    host: &str,
) -> ApiResult<RemoteActor> {
    let kind = document
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(not_an_actor)?;
    if !ACTOR_KINDS.contains(&kind) {
        return Err(not_an_actor());
    }
    let uri = document
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| acceptable_url(id))
        .ok_or_else(not_an_actor)?
        .to_owned();
    let username = document
        .get("preferredUsername")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .unwrap_or(fallback_user);
    if username.is_empty() {
        return Err(not_an_actor());
    }
    let display_name = crate::html::escape_text(
        document
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    );
    let note = crate::html::sanitize_html(
        document
            .get("summary")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    );
    let picture = |field: &str| {
        document
            .get(field)
            .and_then(|image| match image {
                Value::String(url) => Some(url.clone()),
                other => other.get("url").and_then(Value::as_str).map(str::to_owned),
            })
            .filter(|url| acceptable_url(url))
    };
    let endpoints = document.get("endpoints");
    Ok(RemoteActor {
        uri,
        username: username.to_owned(),
        domain: host.to_owned(),
        display_name,
        note,
        avatar_url: picture("icon"),
        header_url: picture("image"),
        inbox_url: document
            .get("inbox")
            .and_then(Value::as_str)
            .filter(|url| validate_remote_url(url).is_ok())
            .map(str::to_owned),
        shared_inbox_url: endpoints
            .and_then(|value| value.get("sharedInbox"))
            .and_then(Value::as_str)
            .filter(|url| validate_remote_url(url).is_ok())
            .map(str::to_owned),
        public_key_pem: document
            .get("publicKey")
            .and_then(|key| key.get("publicKeyPem"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        locked: document
            .get("manuallyApprovesFollowers")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        bot: matches!(kind, "Application" | "Service"),
    })
}

fn not_an_actor() -> ApiError {
    ApiError::unprocessable("That instance did not describe an account.")
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Instant;

    use axum::response::IntoResponse;

    use super::*;

    #[test]
    fn handles_and_links_are_recognised() {
        assert_eq!(
            parse_target_with("@alice@remote.test", &[]),
            Some(Target::Handle {
                user: "alice".to_owned(),
                host: "remote.test".to_owned()
            })
        );
        assert_eq!(
            parse_target_with(" alice@Remote.Test ", &[]),
            Some(Target::Handle {
                user: "alice".to_owned(),
                host: "remote.test".to_owned()
            })
        );
        assert_eq!(
            parse_target_with("https://baraag.net/@Tomostrawberry", &[]),
            Some(Target::Link {
                url: "https://baraag.net/@Tomostrawberry".to_owned(),
                host: "baraag.net".to_owned()
            })
        );
        assert_eq!(
            parse_target_with("@123456seven89x@misskey.io", &[]),
            Some(Target::Handle {
                user: "123456seven89x".to_owned(),
                host: "misskey.io".to_owned()
            })
        );
        assert_eq!(
            parse_target_with("acct:123456seven89x@misskey.io", &[]),
            Some(Target::Handle {
                user: "123456seven89x".to_owned(),
                host: "misskey.io".to_owned()
            })
        );
        assert_eq!(
            parse_target_with("ACCT:@123456seven89x@Misskey.IO", &[]),
            Some(Target::Handle {
                user: "123456seven89x".to_owned(),
                host: "misskey.io".to_owned()
            })
        );
    }

    #[test]
    fn profile_link_user_extracts_bare_profile_paths() {
        assert_eq!(
            profile_link_user("https://misskey.io/@123456seven89x").as_deref(),
            Some("123456seven89x")
        );
        assert_eq!(
            profile_link_user("https://misskey.io/@123456seven89x/").as_deref(),
            Some("123456seven89x")
        );
        assert_eq!(
            profile_link_user("https://misskey.io/@123456seven89x/notes"),
            None
        );
        assert_eq!(
            profile_link_user("https://misskey.io/@123456seven89x?tab=notes"),
            None
        );
        assert_eq!(
            profile_link_user("https://misskey.io/@123456seven89x#bio"),
            None
        );
        assert_eq!(profile_link_user("https://misskey.io/users/9abc"), None);
    }

    #[test]
    fn an_http_link_is_accepted_only_for_a_named_peer() {
        let named = ["peer.test".to_owned()];
        assert!(parse_target_with("http://peer.test/@alice", &[]).is_none());
        assert!(parse_target_with("http://other.test/@alice", &named).is_none());
        assert_eq!(
            parse_target_with("http://peer.test:3000/@alice", &named),
            Some(Target::Link {
                url: "http://peer.test:3000/@alice".to_owned(),
                host: "peer.test".to_owned()
            })
        );
        assert_eq!(
            parse_target_with("https://peer.test/@alice", &[]),
            Some(Target::Link {
                url: "https://peer.test/@alice".to_owned(),
                host: "peer.test".to_owned()
            })
        );
    }

    #[test]
    fn nonsense_and_private_targets_are_refused() {
        for raw in [
            "",
            "alice",
            "@alice",
            "alice@localhost",
            "alice@127.0.0.1",
            "alice@[::1]",
            "alice@remote.test/@bob",
            "http://remote.test/@alice",
            "javascript:alert(1)",
            "https://127.0.0.1/@alice",
            "https://remote.test./@alice",
            "bob@-remote.test",
            "b ob@remote.test",
        ] {
            assert!(
                parse_target_with(raw, &[]).is_none(),
                "{raw} should not parse"
            );
        }
    }

    #[test]
    fn an_actor_document_becomes_a_remote_account() {
        let document = serde_json::json!({
            "id": "https://remote.test/users/alice",
            "type": "Person",
            "preferredUsername": "alice",
            "name": "<b>Alice</b>",
            "summary": "<p>Hi <script>alert(1)</script></p>",
            "icon": { "type": "Image", "url": "https://remote.test/alice.png" },
            "image": "https://remote.test/alice-header.png",
            "inbox": "https://remote.test/users/alice/inbox",
            "endpoints": { "sharedInbox": "https://remote.test/inbox" },
            "publicKey": { "publicKeyPem": "-----BEGIN PUBLIC KEY-----\n" },
            "manuallyApprovesFollowers": true
        });
        let actor = actor_from_document(&document, "alice", "remote.test").expect("actor");
        assert_eq!(actor.uri, "https://remote.test/users/alice");
        assert_eq!(actor.username, "alice");
        assert_eq!(actor.domain, "remote.test");
        assert_eq!(actor.display_name, "&lt;b&gt;Alice&lt;/b&gt;");
        assert!(!actor.note.contains("<script"));
        assert_eq!(
            actor.avatar_url.as_deref(),
            Some("https://remote.test/alice.png")
        );
        assert_eq!(
            actor.header_url.as_deref(),
            Some("https://remote.test/alice-header.png")
        );
        assert_eq!(
            actor.inbox_url.as_deref(),
            Some("https://remote.test/users/alice/inbox")
        );
        assert_eq!(
            actor.shared_inbox_url.as_deref(),
            Some("https://remote.test/inbox")
        );
        assert!(actor.locked);
        assert!(!actor.bot);
    }

    #[test]
    fn a_non_public_inbox_is_dropped() {
        let inboxes = [
            "https://127.0.0.1/inbox",
            "https://10.0.0.1/inbox",
            "http://remote.test/inbox",
            "https://localhost/inbox",
        ];
        let shared_inboxes = [
            "https://169.254.169.254/inbox",
            "https://[fe80::1]/inbox",
            "http://localhost/inbox",
            "https://192.168.1.5/inbox",
        ];
        for (inbox, shared_inbox) in inboxes.into_iter().zip(shared_inboxes) {
            let document = serde_json::json!({
                "id": "https://remote.test/users/alice",
                "type": "Person",
                "preferredUsername": "alice",
                "inbox": inbox,
                "endpoints": { "sharedInbox": shared_inbox },
            });
            let actor = actor_from_document(&document, "alice", "remote.test").expect("actor");
            assert_eq!(actor.inbox_url, None, "inbox {inbox} must be dropped");
            assert_eq!(
                actor.shared_inbox_url, None,
                "shared inbox {shared_inbox} must be dropped"
            );
        }
    }

    #[test]
    fn a_document_that_is_not_an_account_is_refused() {
        let page = serde_json::json!({ "id": "https://remote.test/notes/1", "type": "Note" });
        assert!(actor_from_document(&page, "alice", "remote.test").is_err());
        let anonymous = serde_json::json!({ "type": "Person" });
        assert!(actor_from_document(&anonymous, "alice", "remote.test").is_err());
        let plain = serde_json::json!({ "id": "http://remote.test/users/a", "type": "Person" });
        assert!(actor_from_document(&plain, "alice", "remote.test").is_err());
    }

    #[test]
    fn tombstone_document_is_detected() {
        assert!(is_tombstone_document(&serde_json::json!({
            "id": "https://remote.test/notes/1",
            "type": "Tombstone"
        })));
        assert!(!is_tombstone_document(&serde_json::json!({
            "id": "https://remote.test/notes/1",
            "type": "Note"
        })));
    }

    #[derive(Clone)]
    struct MockStep {
        status: u16,
        headers: Vec<(&'static str, &'static str)>,
        body: &'static [u8],
    }

    async fn spawn_media_mock(steps: Vec<MockStep>) -> (String, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock media server");
        let port = listener.local_addr().expect("mock address").port();
        let hits = Arc::new(AtomicUsize::new(0));
        let handler_hits = Arc::clone(&hits);
        let steps = Arc::new(steps);
        let app = axum::Router::new().route(
            "/image.png",
            axum::routing::get(move || {
                let hits = Arc::clone(&handler_hits);
                let steps = Arc::clone(&steps);
                async move {
                    let index = hits.fetch_add(1, Ordering::SeqCst);
                    let step = steps.get(index).cloned().unwrap_or_else(|| MockStep {
                        status: 500,
                        headers: Vec::new(),
                        body: &[],
                    });
                    let status = axum::http::StatusCode::from_u16(step.status)
                        .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR);
                    let mut headers = axum::http::HeaderMap::new();
                    if !step.body.is_empty() {
                        headers.insert(
                            axum::http::header::CONTENT_TYPE,
                            axum::http::HeaderValue::from_static("image/png"),
                        );
                    }
                    for (name, value) in step.headers {
                        headers.insert(
                            axum::http::HeaderName::from_static(name),
                            axum::http::HeaderValue::from_static(value),
                        );
                    }
                    (status, headers, step.body.to_vec()).into_response()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://127.0.0.1:{port}/image.png"), hits)
    }

    fn direct_client() -> reqwest::Client {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("direct test client")
    }

    #[tokio::test]
    async fn media_fetch_retries_transient_429_and_5xx_then_succeeds() {
        let (url, hits) = spawn_media_mock(vec![
            MockStep {
                status: 429,
                headers: Vec::new(),
                body: &[],
            },
            MockStep {
                status: 500,
                headers: Vec::new(),
                body: &[],
            },
            MockStep {
                status: 200,
                headers: Vec::new(),
                body: b"png-bytes",
            },
        ])
        .await;
        let client = direct_client();
        let (bytes, content_type) = fetch_media_with_retry(
            None,
            "media.test",
            &client,
            &url,
            1024,
            Duration::from_secs(1),
            None,
        )
        .await
        .expect("third attempt succeeds");
        assert_eq!(bytes, b"png-bytes");
        assert_eq!(content_type.as_deref(), Some("image/png"));
        assert_eq!(hits.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn media_fetch_honors_retry_after_header() {
        let (url, hits) = spawn_media_mock(vec![
            MockStep {
                status: 429,
                headers: vec![("retry-after", "1")],
                body: &[],
            },
            MockStep {
                status: 200,
                headers: Vec::new(),
                body: b"ok",
            },
        ])
        .await;
        let client = direct_client();
        let started = Instant::now();
        let result = fetch_media_with_retry(
            None,
            "media.test",
            &client,
            &url,
            1024,
            Duration::from_secs(1),
            None,
        )
        .await;
        assert_eq!(result.expect("retry succeeds").0, b"ok");
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        assert!(
            started.elapsed() >= Duration::from_millis(900),
            "Retry-After: 1 should delay the retry instead of using the 500ms default; elapsed {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn media_fetch_does_not_retry_permanent_404() {
        let (url, hits) = spawn_media_mock(vec![MockStep {
            status: 404,
            headers: Vec::new(),
            body: &[],
        }])
        .await;
        let client = direct_client();
        let result = fetch_media_with_retry(
            None,
            "media.test",
            &client,
            &url,
            1024,
            Duration::from_secs(1),
            None,
        )
        .await;
        assert!(result.is_none());
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn retry_after_and_backoff_delays_are_bounded() {
        let now = chrono::Utc::now();
        assert_eq!(
            parse_retry_after(Some("2"), now),
            Some(Duration::from_secs(2))
        );
        let past = now - chrono::Duration::seconds(5);
        assert_eq!(parse_retry_after(Some("0"), now), None);
        assert_eq!(parse_retry_after(Some(&past.to_rfc2822()), now), None);
        let future = now + chrono::Duration::seconds(3);
        let parsed = parse_retry_after(Some(&future.to_rfc2822()), now).expect("future date");
        assert!(parsed >= Duration::from_secs(2) && parsed <= Duration::from_secs(4));
        assert_eq!(parse_retry_after(Some("not-a-date"), now), None);
        assert_eq!(parse_retry_after(None, now), None);

        assert_eq!(media_retry_delay(0, None), Duration::from_millis(500));
        assert_eq!(media_retry_delay(1, None), Duration::from_millis(1_000));
        assert_eq!(media_retry_delay(5, None), Duration::from_millis(2_000));
        assert_eq!(
            media_retry_delay(0, Some(Duration::from_secs(9))),
            Duration::from_secs(5)
        );
        assert_eq!(
            media_retry_delay(0, Some(Duration::from_secs(3))),
            Duration::from_secs(3)
        );
        assert_eq!(
            media_retry_delay(0, Some(Duration::ZERO)),
            Duration::from_millis(500)
        );
    }
}
