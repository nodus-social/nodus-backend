//! Secure mode: who is allowed to read an ActivityPub document.
//!
//! Off by default (`NODUS_AUTHORIZED_FETCH`), and off is exactly the behaviour every
//! previous release had. On, a read of an ActivityPub surface has to be signed by the
//! instance that asks, which is what stops a hostile instance from scraping every post
//! on this one by pretending to be a browser — the setting Mastodon calls
//! `AUTHORIZED_FETCH`.
//!
//! The pieces are all existing ones: `nodus_server_federation` parses the header and
//! verifies RSA, and the signing client already used for outbound reads supplies the
//! identities. Nothing new is signed or hashed here.

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, Method};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use nodus_server_federation::{
    parse_header, signing_string, verify_digest, verify_prepared, PreparedRequest,
};

use crate::activitypub::{ensure_domain_allowed, validate_remote_url};
use crate::error::ApiError;
use crate::state::AppState;
use nodus_server_store::accounts;

/// How far a signed `Date` may be from now, in seconds.
///
/// One hour, because an ActivityPub read is cheap and re-signing is cheaper: a replay
/// window wider than this buys a replayer a signed request long after it was captured.
const MAX_DATE_SKEW_SECONDS: i64 = 3600;

/// Media types that ask for an ActivityPub representation of a resource.
const ACTIVITY_JSON_TYPES: [&str; 2] = ["application/activity+json", "application/ld+json"];

/// The middleware the root router installs. A no-op unless the switch is on, the
/// request is a read, and the request targets an ActivityPub surface.
pub async fn require_signature(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if !state.authorized_fetch() || !needs_signature(&request) {
        return next.run(request).await;
    }

    // A session of this instance is not a scrape. The browser and the app carry a
    // bearer token we issued, so they are asked for identity the way every other route
    // asks for it; requiring an HTTP signature from them would lock our own users out
    // of their own instance. This is the whole reason secure mode is safe to turn on:
    // it narrows anonymous reads to signed peers, it does not narrow authenticated
    // reads to anybody.
    if is_local_session(&state, request.headers()).await {
        return next.run(request).await;
    }

    // Owned copies, not borrows of the request: the verification future has to be
    // `Send` for the layer, and the body type is not shared across threads.
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let target = request
        .uri()
        .path_and_query()
        .map_or_else(|| path.clone(), |pq| pq.as_str().to_owned());
    let mut headers = Vec::with_capacity(request.headers().len());
    for (name, value) in request.headers() {
        let Ok(value) = value.to_str() else {
            return ApiError::unauthorized("a request header is not text").into_response();
        };
        headers.push((name.as_str().to_owned(), value.to_owned()));
    }

    if let Err(error) = verify(&state, &method, &target, &headers).await {
        tracing::info!(
            %method,
            %path,
            reason = %error.message(),
            "refused an unsigned secure-mode read"
        );
        return error.into_response();
    }
    next.run(request).await
}

/// Whether this request has to prove who it is with the switch on.
///
/// Reads only: inbox delivery is a POST that already requires a signature and keeps its
/// own path. WebFinger stays public because it is discovery, not content, and a peer
/// cannot sign a lookup it does not yet know the key for.
fn needs_signature(request: &Request) -> bool {
    if !matches!(*request.method(), Method::GET | Method::HEAD) {
        return false;
    }
    let path = request.uri().path();
    // Discovery stays public in both spellings: WebFinger because a peer cannot sign a
    // lookup it does not yet know the key for, and NodeInfo because a directory reads it
    // before it has any relationship with this instance. Neither is content.
    if path.starts_with("/.well-known/")
        || path.starts_with("/nodeinfo/")
        || path.starts_with("/api/")
        || path.starts_with("/media/")
    {
        return false;
    }
    if path == "/actor"
        || path.starts_with("/users/")
        || path.starts_with("/objects/")
        || path.starts_with("/statuses/")
    {
        return true;
    }
    wants_activity_json(request.headers())
}

fn wants_activity_json(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .any(|value| {
            value.split(',').any(|part| {
                let media = part.split(';').next().unwrap_or_default().trim();
                ACTIVITY_JSON_TYPES
                    .iter()
                    .any(|activity| media.eq_ignore_ascii_case(activity))
            })
        })
}

/// True when the request carries a bearer token this instance issued and that resolves.
///
/// Any failure (no header, malformed, unknown, revoked) is `false`: this is a bypass for
/// our own sessions, not an authentication error to report.
async fn is_local_session(state: &AppState, headers: &HeaderMap) -> bool {
    let Some(raw) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let Some(token) = raw
        .strip_prefix("Bearer ")
        .or_else(|| raw.strip_prefix("bearer "))
        .filter(|token| !token.is_empty())
    else {
        return false;
    };
    let digest = crate::auth::token_digest(token);
    matches!(
        accounts::verify_token(state.store().pool(), &digest).await,
        Ok(Some(_))
    )
}

/// Parses the `Signature` header, the date window and the digest, resolves the signer's
/// key, and verifies the signature over exactly the headers it names.
///
/// `headers` is the request's header pairs in wire order; `method` and `target` (path
/// and query) are what `(request-target)` covers.
async fn verify(
    state: &AppState,
    method: &Method,
    target: &str,
    headers: &[(String, String)],
) -> Result<(), ApiError> {
    let raw = single(headers, "signature")?.ok_or_else(|| ApiError::unauthorized(UNSIGNED))?;
    let params = parse_header(&raw).map_err(|error| ApiError::unauthorized(error.to_string()))?;
    if params.algorithm != "rsa-sha256" {
        return Err(ApiError::unauthorized(format!(
            "signed fetch requires rsa-sha256, not {}",
            params.algorithm
        )));
    }
    let signed_headers: Vec<&str> = params.headers.iter().map(String::as_str).collect();
    for required in ["(request-target)", "date"] {
        if !signed_headers.contains(&required) {
            return Err(ApiError::unauthorized(format!(
                "the signature must cover {required}"
            )));
        }
    }

    let date = single(headers, "date")?
        .ok_or_else(|| ApiError::unauthorized("signed fetch requires a Date header"))?;
    let signed_at = chrono::DateTime::parse_from_rfc2822(&date)
        .map_err(|_| ApiError::unauthorized("the Date header is not RFC 2822"))?
        .with_timezone(&Utc);
    if (Utc::now() - signed_at).num_seconds().abs() > MAX_DATE_SKEW_SECONDS {
        return Err(ApiError::unauthorized(
            "the signed Date is more than an hour from now",
        ));
    }

    // Read surfaces carry no body, so the only body a signature can cover here is the
    // empty one; a Digest header that disagrees means the signature was made for a
    // different payload.
    if let Some(digest) = single(headers, "digest")? {
        verify_digest(b"", &digest)
            .map_err(|error| ApiError::unauthorized(format!("digest mismatch: {error}")))?;
    }

    let (actor, key_id) = key_actor(&params.key_id)?;
    ensure_signer_allowed(state, &actor).await?;
    let resolved = key_for(state, &actor, &key_id).await?;

    let signing = signing_string(&params, method.as_str(), target, |name| {
        single(headers, name).ok().flatten()
    })
    .map_err(|error| ApiError::unauthorized(error.to_string()))?;
    let prepared = PreparedRequest {
        params,
        signing_string: signing,
    };
    verify_with_refresh(&prepared, resolved, || {
        refresh_actor_key(state, &actor, &key_id)
    })
    .await
}

/// Verifies `prepared` against `resolved`, re-reading the peer's key once when the key we
/// held fails.
///
/// A key we held may be one the peer rotated away from, which used to lock the peer out
/// of every signed read until it happened to send an inbox POST. Its actor document is
/// the authority on what it signs with now. A key read fresh for this request is not
/// refreshed again: it is already what the document published.
async fn verify_with_refresh<F, Fut>(
    prepared: &PreparedRequest,
    resolved: ResolvedKey,
    refresh: F,
) -> Result<(), ApiError>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<String, ApiError>>,
{
    match verify_prepared(prepared, &resolved.pem) {
        Ok(()) => Ok(()),
        Err(_error) if matches!(resolved.origin, KeyOrigin::Held) => {
            let pem = refresh().await.map_err(|refresh| {
                ApiError::unauthorized(format!(
                    "signature does not verify with the stored key and the signing key could not be refreshed: {}",
                    refresh.message()
                ))
            })?;
            verify_prepared(prepared, &pem).map_err(|error| {
                ApiError::unauthorized(format!("signature does not verify: {error}"))
            })
        }
        Err(error) => Err(ApiError::unauthorized(format!(
            "signature does not verify: {error}"
        ))),
    }
}

const UNSIGNED: &str =
    "this instance requires an HTTP signature for ActivityPub reads (secure mode is on)";

/// One header value by name (case-insensitive); a repeated header is refused, not guessed.
fn single(headers: &[(String, String)], name: &str) -> Result<Option<String>, ApiError> {
    let mut values = headers
        .iter()
        .filter(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value);
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(ApiError::unauthorized(format!(
            "the {name} header appears more than once"
        )));
    }
    Ok(Some(first.clone()))
}

/// The actor URL named by `keyId`, and the full key id to compare against the document.
fn key_actor(key_id: &str) -> Result<(String, String), ApiError> {
    let actor = key_id.split('#').next().unwrap_or(key_id);
    if actor.is_empty() {
        return Err(ApiError::unauthorized("the signature names no keyId"));
    }
    validate_remote_url(actor)
        .map_err(|_| ApiError::unauthorized("the signing keyId is not a public HTTPS URL"))?;
    Ok((actor.to_owned(), key_id.to_owned()))
}

/// The origin rule: our own origin always, a peer only when it is not a blocked domain —
/// the same gate the inbox applies before it parses a signature.
async fn ensure_signer_allowed(state: &AppState, actor: &str) -> Result<(), ApiError> {
    let host = url::Url::parse(actor)
        .ok()
        .and_then(|url| url.host_str().map(str::to_owned))
        .ok_or_else(|| ApiError::unauthorized("the signing keyId has no host"))?;
    if host == state.instance().domain {
        return Ok(());
    }
    ensure_domain_allowed(state, &host)
        .await
        .map_err(|_| ApiError::unauthorized("the signing domain is blocked"))
}

/// Resolves a signing key that belongs to this instance without issuing a request.
///
/// Fetching our own actor over HTTP is a loop that secure mode itself closes: the fetch
/// is unsigned, so this instance answers it with the same 401 it gives any unsigned
/// reader — and the signature most likely to be made by an operator or a debugging tool
/// is the one that then fails. So a `keyId` on our own domain is answered from memory
/// (`FederationKey` for `/actor`, the account row for `/users/<name>`).
///
/// `Ok(None)` means the actor is a peer and the caller may resolve it over the network;
/// `Ok(Some(pem))` means it is ours and no request was made. `Err` means it claims to be
/// ours but is not a key we publish, which is never a reason to go to the network.
pub(crate) async fn local_actor_key(
    state: &AppState,
    actor: &str,
    key_id: &str,
) -> Result<Option<String>, ApiError> {
    let Ok(url) = url::Url::parse(actor) else {
        return Ok(None);
    };
    let ours = url
        .host_str()
        .is_some_and(|host| host.eq_ignore_ascii_case(&state.instance().domain));
    if !ours {
        return Ok(None);
    }
    if url.path() == "/actor" {
        let Some(key) = state.federation() else {
            return Err(ApiError::unauthorized(
                "this instance has no signing key configured",
            ));
        };
        if key_id != key.key_id() {
            return Err(ApiError::unauthorized(
                "the signature keyId is not this actor's public key",
            ));
        }
        let pem = key.public_pem().to_owned();
        state.cache_actor_key(actor, pem.clone());
        return Ok(Some(pem));
    }
    let username = url
        .path()
        .strip_prefix("/users/")
        .filter(|name| !name.is_empty() && !name.contains('/'));
    let Some(username) = username else {
        return Err(ApiError::unauthorized(
            "the signing keyId does not name one of this instance's actors",
        ));
    };
    let Some(account) = accounts::local_by_username(state.store().pool(), username).await? else {
        return Err(ApiError::unauthorized(
            "the signing keyId names no local account",
        ));
    };
    let Some(pem) = account.public_key_pem else {
        return Err(ApiError::unauthorized(
            "the local account has published no public key",
        ));
    };
    if key_id != format!("{actor}#main-key") {
        return Err(ApiError::unauthorized(
            "the signature keyId is not this actor's public key",
        ));
    }
    state.cache_actor_key(actor, pem.clone());
    Ok(Some(pem))
}

/// A signing key we already hold for `actor`: the memory cache, then the account row.
///
/// No network. This is the whole reason inbox delivery does not dial the sender: the
/// peer that signs a request is a peer we have a row for — we ingested its earlier
/// activity, or it addressed us from a key it published — and asking its host again to
/// learn what we store locally turns every delivery into a request to a host that may
/// not even resolve. The document fetch stays as the refresh path, so a rotated key
/// still converges rather than locking the peer out.
///
/// The gate is taken around the store lookup so concurrent misses for one actor share a
/// single query instead of stampeding the pool.
pub(crate) async fn known_actor_key(
    state: &AppState,
    actor: &str,
) -> Result<Option<String>, ApiError> {
    if let Some(pem) = state.cached_actor_key(actor) {
        return Ok(Some(pem));
    }
    let gate = state.key_fetch_gate(actor);
    let _cold = gate.lock().await;
    if let Some(pem) = state.cached_actor_key(actor) {
        return Ok(Some(pem));
    }
    let stored = accounts::by_uri(state.store().pool(), actor)
        .await?
        .and_then(|account| account.public_key_pem);
    if let Some(pem) = &stored {
        state.cache_actor_key(actor, pem.clone());
    }
    Ok(stored)
}

/// A signing key and where it came from, which decides whether a failed verification
/// may re-read the peer's actor document.
struct ResolvedKey {
    pem: String,
    origin: KeyOrigin,
}

enum KeyOrigin {
    /// Our own instance's actor: answered from local data, never refreshed over HTTP.
    Local,
    /// A key from the memory cache or the account row; the peer may have rotated it.
    Held,
    /// A key read from the peer's document during this request.
    Fetched,
}

/// The signer's public key: our own data when the actor is local, then a key we already
/// hold, then its actor document.
///
/// Reaching the document costs one fetch. The fetch goes through the signing client
/// (`fediverse_client`), so a peer that also enforces secure mode accepts it. A fetch
/// that fails is an error and is never cached.
async fn key_for(state: &AppState, actor: &str, key_id: &str) -> Result<ResolvedKey, ApiError> {
    if let Some(pem) = local_actor_key(state, actor, key_id).await? {
        return Ok(ResolvedKey {
            pem,
            origin: KeyOrigin::Local,
        });
    }
    if let Some(pem) = known_actor_key(state, actor).await? {
        return Ok(ResolvedKey {
            pem,
            origin: KeyOrigin::Held,
        });
    }
    let pem = fetch_actor_key(state, actor, key_id).await?;
    adopt_actor_key(state, actor, &pem).await?;
    Ok(ResolvedKey {
        pem,
        origin: KeyOrigin::Fetched,
    })
}

/// Re-reads a peer's actor document after the key we held failed to verify, and records
/// the key it publishes now.
async fn refresh_actor_key(
    state: &AppState,
    actor: &str,
    key_id: &str,
) -> Result<String, ApiError> {
    let pem = fetch_actor_key(state, actor, key_id).await?;
    adopt_actor_key(state, actor, &pem).await?;
    Ok(pem)
}

/// Records a key just read from a peer's actor document: in memory so the next read is
/// answered without a query, and on the account row when we already hold one.
async fn adopt_actor_key(state: &AppState, actor: &str, pem: &str) -> Result<(), ApiError> {
    state.cache_actor_key(actor, pem.to_owned());
    let _ = accounts::set_public_key(state.store().pool(), actor, pem).await?;
    Ok(())
}

/// Reads the peer's actor document and returns the public key its `keyId` names.
async fn fetch_actor_key(state: &AppState, actor: &str, key_id: &str) -> Result<String, ApiError> {
    let document = state
        .fediverse_client()
        .actor_url(actor)
        .await
        .map_err(|error| {
            ApiError::unauthorized(format!("cannot fetch the signing actor's key: {error}"))
        })?;
    document_key(&document, actor, key_id)
}

/// The signing key a fetched actor document publishes for `key_id`.
///
/// The document's `id` must be the actor that was asked for, and the key id it names
/// (when it names one) must be the `keyId` that signed, so a host cannot answer a
/// refresh with a key belonging to another actor.
fn document_key(
    document: &nodus_activitypub_client::core::Actor,
    actor: &str,
    key_id: &str,
) -> Result<String, ApiError> {
    if document.id != actor {
        return Err(ApiError::unauthorized(
            "the fetched actor document names a different id",
        ));
    }
    if let Some(public_key_id) = document.public_key_id.as_deref() {
        if public_key_id != key_id {
            return Err(ApiError::unauthorized(
                "the signature keyId is not this actor's public key",
            ));
        }
    }
    document
        .public_key_pem
        .clone()
        .ok_or_else(|| ApiError::unauthorized("the signing actor document carries no public key"))
}

/// Unit tests for the surface decision, which needs no database and no network.
#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;

    fn read(uri: &str, accept: Option<&str>) -> Request {
        let mut builder = Request::builder().method("GET").uri(uri);
        if let Some(accept) = accept {
            builder = builder.header(header::ACCEPT, accept);
        }
        builder.body(Body::empty()).expect("request")
    }

    #[test]
    fn reads_of_activitypub_surfaces_need_a_signature() {
        assert!(needs_signature(&read("/actor", None)));
        assert!(needs_signature(&read("/users/alice", None)));
        assert!(needs_signature(&read(
            "/users/alice/outbox?page=true",
            None
        )));
        assert!(needs_signature(&read("/objects/1", None)));
        assert!(needs_signature(&read("/statuses/1", None)));
        assert!(needs_signature(&read(
            "/@alice/1",
            Some("application/activity+json")
        )));
    }

    #[test]
    fn discovery_delivery_and_the_client_api_keep_their_own_rules() {
        assert!(!needs_signature(&read(
            "/.well-known/webfinger?resource=acct:a@b",
            None
        )));
        assert!(!needs_signature(&read(
            "/api/v1/statuses/1",
            Some("application/json")
        )));
        assert!(!needs_signature(&read("/nodeinfo/2.0", None)));
        assert!(!needs_signature(&read("/@alice/1", Some("text/html"))));
        let post = Request::builder()
            .method("POST")
            .uri("/inbox")
            .body(Body::empty())
            .expect("request");
        assert!(!needs_signature(&post));
    }

    #[test]
    fn a_key_id_naming_a_fragment_is_resolved_to_its_actor() {
        let (actor, key_id) = key_actor("https://peer.test/users/bob#main-key").expect("actor");
        assert_eq!(actor, "https://peer.test/users/bob");
        assert_eq!(key_id, "https://peer.test/users/bob#main-key");
        assert!(key_actor("http://peer.test/users/bob#main-key").is_err());
        assert!(key_actor("https://127.0.0.1/users/bob#main-key").is_err());
    }

    fn actor_document(key_id: &str, pem: Option<&str>) -> nodus_activitypub_client::core::Actor {
        let mut value = serde_json::json!({
            "id": "https://peer.test/users/bob",
            "type": "Person",
            "preferredUsername": "bob",
        });
        if let Some(pem) = pem {
            value["publicKey"] = serde_json::json!({
                "id": key_id,
                "owner": "https://peer.test/users/bob",
                "publicKeyPem": pem,
            });
        }
        nodus_activitypub_client::core::Actor::from_json(&value).expect("actor document")
    }

    /// A refresh accepts only the key the signing `keyId` names in the document of the
    /// actor that was asked for; anything else is a different actor's key.
    #[test]
    fn a_fetched_document_yields_only_the_key_its_key_id_names() {
        let key_id = "https://peer.test/users/bob#main-key";
        let document = actor_document(key_id, Some("PUBLIC KEY"));
        assert_eq!(
            document_key(&document, "https://peer.test/users/bob", key_id).expect("key"),
            "PUBLIC KEY"
        );
        assert!(document_key(
            &document,
            "https://peer.test/users/bob",
            "https://peer.test/users/bob#other"
        )
        .is_err());
        assert!(document_key(&document, "https://peer.test/users/alice", key_id).is_err());
        let without_key = actor_document(key_id, None);
        assert!(document_key(&without_key, "https://peer.test/users/bob", key_id).is_err());
    }

    struct TestKey {
        pem: String,
        signer: nodus_federation::signature::crypto::RsaSigner,
    }

    fn rsa_key() -> TestKey {
        use rsa::pkcs8::{EncodePrivateKey as _, EncodePublicKey as _, LineEnding};

        let private = rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048).expect("rsa key");
        let pem = rsa::RsaPublicKey::from(&private)
            .to_public_key_pem(LineEnding::LF)
            .expect("public pem");
        let private_pem = private.to_pkcs8_pem(LineEnding::LF).expect("private pem");
        TestKey {
            pem,
            signer: nodus_federation::signature::crypto::RsaSigner::from_pkcs8_pem(
                private_pem.as_str(),
            )
            .expect("signer"),
        }
    }

    /// A prepared signed GET, built the way the outbound client signs one.
    fn signed_prepared(key: &TestKey) -> PreparedRequest {
        use nodus_federation::{HttpSignature, Signer as _};

        let key_id = "https://peer.test/users/bob#main-key";
        let mut signature = HttpSignature {
            key_id: key_id.to_owned(),
            algorithm: "rsa-sha256".to_owned(),
            headers: vec![
                "(request-target)".to_owned(),
                "host".to_owned(),
                "date".to_owned(),
            ],
            created: None,
            expires: None,
            signature: String::new(),
        };
        let signing = signature
            .signing_string(|name| match name {
                "(request-target)" => Some("get /actor".to_owned()),
                "host" => Some("social.test".to_owned()),
                "date" => Some("Sun, 01 Jan 2023 00:00:00 GMT".to_owned()),
                _ => None,
            })
            .expect("signing string");
        signature.signature = key
            .signer
            .sign(key_id, "rsa-sha256", signing.as_bytes())
            .expect("sign");
        let header = format!(
            "keyId=\"{key_id}\",algorithm=\"rsa-sha256\",headers=\"(request-target) host date\",signature=\"{}\"",
            signature.signature
        );
        let params = parse_header(&header).expect("signature header");
        let signing_string = signing_string(&params, "GET", "/actor", |name| match name {
            "host" => Some("social.test".to_owned()),
            "date" => Some("Sun, 01 Jan 2023 00:00:00 GMT".to_owned()),
            _ => None,
        })
        .expect("server signing string");
        PreparedRequest {
            params,
            signing_string,
        }
    }

    /// The regression this issue names: a signature made with the peer's rotated key used
    /// to fail forever against the key we held. One refresh from the actor document makes
    /// the same request verify.
    #[tokio::test]
    async fn a_rotated_key_is_adopted_and_the_signature_verifies() {
        let stale = rsa_key();
        let rotated = rsa_key();
        let prepared = signed_prepared(&rotated);
        let refreshes = std::cell::Cell::new(0);
        let resolved = ResolvedKey {
            pem: stale.pem,
            origin: KeyOrigin::Held,
        };
        verify_with_refresh(&prepared, resolved, || {
            let pem = rotated.pem.clone();
            refreshes.set(refreshes.get() + 1);
            async move { Ok(pem) }
        })
        .await
        .expect("the rotated key verifies");
        assert_eq!(refreshes.get(), 1, "the actor document is read once");
    }

    /// A key read fresh for this request is already what the document published; a
    /// failure against it must not send another fetch.
    #[tokio::test]
    async fn a_fresh_key_that_fails_is_not_refreshed() {
        let wrong = rsa_key();
        let signer = rsa_key();
        let prepared = signed_prepared(&signer);
        let refreshes = std::cell::Cell::new(0);
        let resolved = ResolvedKey {
            pem: wrong.pem,
            origin: KeyOrigin::Fetched,
        };
        let error = verify_with_refresh(&prepared, resolved, || {
            refreshes.set(refreshes.get() + 1);
            async { Ok(String::new()) }
        })
        .await
        .expect_err("the wrong key must fail");
        assert_eq!(refreshes.get(), 0, "a fresh key is not fetched again");
        assert!(
            error.message().contains("signature does not verify"),
            "{error:?}"
        );
    }
}
