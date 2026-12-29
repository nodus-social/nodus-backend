//! HTTP Signature verification and block/pause enforcement for NSP v1 peers.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::http::{HeaderMap, Method, StatusCode};
use chrono::Utc;
use nodus_server_federation::{
    parse_header, signing_string, verify_digest, verify_prepared, PreparedRequest, VerifyError,
};
use nodus_server_sdk::sync::{SyncErrorBody, SyncErrorCode};
use nodus_server_store::{accounts, blocks, pauses, Store};
use url::Url;

const MAX_CLOCK_SKEW_SECS: i64 = 720;

/// A cryptographically verified remote peer instance.
#[derive(Debug, Clone)]
pub struct VerifiedPeer {
    pub domain: String,
    pub actor_uri: String,
}

/// Auth failure carrying the canonical NSP HTTP status & error envelope.
#[derive(Debug)]
pub struct AuthError {
    pub status: StatusCode,
    pub body: SyncErrorBody,
}

impl AuthError {
    fn new(status: StatusCode, code: SyncErrorCode, message: impl Into<String>) -> Self {
        Self {
            status,
            body: SyncErrorBody::new(code, message),
        }
    }
}

/// Verifies incoming NSP peer requests using draft-cavage HTTP Signatures (`rsa-sha256`).
#[derive(Clone)]
pub struct PeerAuth {
    store: Store,
    http: reqwest::Client,
    key_cache: Arc<RwLock<HashMap<String, String>>>,
}

impl PeerAuth {
    /// Creates a new peer verifier backed by `store` and an in-memory public key cache.
    pub fn new(store: Store) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            store,
            http,
            key_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Verifies `method`, `target` (path + optional query), `headers`, and `body`.
    #[allow(clippy::too_many_lines)]
    pub async fn verify_request(
        &self,
        method: &Method,
        target: &str,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<VerifiedPeer, AuthError> {
        let mut pairs = Vec::with_capacity(headers.len());
        for (name, value) in headers {
            let value = value.to_str().map_err(|_| {
                AuthError::new(
                    StatusCode::UNAUTHORIZED,
                    SyncErrorCode::SignatureInvalid,
                    "request header is not valid UTF-8",
                )
            })?;
            pairs.push((name.as_str().to_owned(), value.to_owned()));
        }

        let raw_sig = single_header(&pairs, "signature").ok_or_else(|| {
            AuthError::new(
                StatusCode::UNAUTHORIZED,
                SyncErrorCode::SignatureInvalid,
                "missing HTTP Signature header",
            )
        })?;
        let params = parse_header(&raw_sig).map_err(|e| {
            AuthError::new(
                StatusCode::UNAUTHORIZED,
                SyncErrorCode::SignatureInvalid,
                format!("malformed Signature header: {e}"),
            )
        })?;
        if params.algorithm != "rsa-sha256" {
            return Err(AuthError::new(
                StatusCode::UNAUTHORIZED,
                SyncErrorCode::SignatureInvalid,
                format!("unsupported signature algorithm: {}", params.algorithm),
            ));
        }
        let date = single_header(&pairs, "date").ok_or_else(|| {
            AuthError::new(
                StatusCode::UNAUTHORIZED,
                SyncErrorCode::ClockSkew,
                "missing Date header",
            )
        })?;
        let signed_at = chrono::DateTime::parse_from_rfc2822(&date)
            .map_err(|_| {
                AuthError::new(
                    StatusCode::UNAUTHORIZED,
                    SyncErrorCode::ClockSkew,
                    "invalid RFC 2822 Date header",
                )
            })?
            .with_timezone(&Utc);
        if (Utc::now() - signed_at).num_seconds().abs() > MAX_CLOCK_SKEW_SECS {
            return Err(AuthError::new(
                StatusCode::UNAUTHORIZED,
                SyncErrorCode::ClockSkew,
                "Date header is outside the allowed clock skew window",
            ));
        }

        // POST/PATCH/DELETE must carry a matching SHA-256 Digest; GET may omit Digest for empty body.
        let requires_digest = matches!(
            *method,
            Method::POST | Method::PATCH | Method::PUT | Method::DELETE
        );
        if let Some(digest) = single_header(&pairs, "digest") {
            verify_digest(body, &digest).map_err(|e| {
                AuthError::new(
                    StatusCode::UNAUTHORIZED,
                    SyncErrorCode::SignatureInvalid,
                    format!("digest verification failed: {e}"),
                )
            })?;
        } else if requires_digest {
            return Err(AuthError::new(
                StatusCode::UNAUTHORIZED,
                SyncErrorCode::SignatureInvalid,
                "missing Digest header",
            ));
        }

        let actor_uri = params
            .key_id
            .split('#')
            .next()
            .unwrap_or(&params.key_id)
            .to_owned();
        let parsed_actor = validate_public_https(&actor_uri).map_err(|msg| {
            AuthError::new(
                StatusCode::UNAUTHORIZED,
                SyncErrorCode::SignatureInvalid,
                msg,
            )
        })?;
        let domain = parsed_actor
            .host_str()
            .map(str::to_ascii_lowercase)
            .ok_or_else(|| {
                AuthError::new(
                    StatusCode::UNAUTHORIZED,
                    SyncErrorCode::SignatureInvalid,
                    "signing keyId has no host",
                )
            })?;

        self.ensure_domain_allowed(&domain).await?;

        let signing = signing_string(&params, method.as_str(), target, |name| {
            single_header(&pairs, name)
        })
        .map_err(|e| {
            AuthError::new(
                StatusCode::UNAUTHORIZED,
                SyncErrorCode::SignatureInvalid,
                format!("cannot construct signing string: {e}"),
            )
        })?;
        let prepared = PreparedRequest {
            params,
            signing_string: signing,
        };

        let key_pem = self.resolve_actor_key(&actor_uri).await?;
        match verify_prepared(&prepared, &key_pem) {
            Ok(()) => {}
            Err(VerifyError::BadSignature | VerifyError::MissingKey) => {
                // Retry once after refreshing the remote actor document in case the peer rotated keys.
                let fresh = self.fetch_actor_key(&actor_uri).await?;
                verify_prepared(&prepared, &fresh).map_err(|e| {
                    AuthError::new(
                        StatusCode::UNAUTHORIZED,
                        SyncErrorCode::SignatureInvalid,
                        format!("signature verification failed: {e}"),
                    )
                })?;
                self.cache_key(&actor_uri, fresh);
            }
            Err(e) => {
                return Err(AuthError::new(
                    StatusCode::UNAUTHORIZED,
                    SyncErrorCode::SignatureInvalid,
                    format!("signature verification failed: {e}"),
                ));
            }
        }

        Ok(VerifiedPeer { domain, actor_uri })
    }

    async fn ensure_domain_allowed(&self, domain: &str) -> Result<(), AuthError> {
        let blocked = blocks::blocked_hosts(self.store.pool())
            .await
            .unwrap_or_default();
        if blocked.iter().any(|h| h.eq_ignore_ascii_case(domain)) {
            return Err(AuthError::new(
                StatusCode::FORBIDDEN,
                SyncErrorCode::PeerSuspended,
                "peer domain is blocked",
            ));
        }
        let paused = pauses::active_domains(self.store.pool())
            .await
            .unwrap_or_default();
        if paused.iter().any(|h| h.eq_ignore_ascii_case(domain)) {
            let mut body = SyncErrorBody::new(SyncErrorCode::PeerPaused, "peer domain is paused");
            body.retry_after_secs = Some(60);
            return Err(AuthError {
                status: StatusCode::SERVICE_UNAVAILABLE,
                body,
            });
        }
        Ok(())
    }

    async fn resolve_actor_key(&self, actor_uri: &str) -> Result<String, AuthError> {
        if let Ok(guard) = self.key_cache.read() {
            if let Some(pem) = guard.get(actor_uri) {
                return Ok(pem.clone());
            }
        }
        if let Ok(Some(account)) = accounts::by_uri(self.store.pool(), actor_uri).await {
            if let Some(pem) = account.public_key_pem {
                self.cache_key(actor_uri, pem.clone());
                return Ok(pem);
            }
        }
        let pem = self.fetch_actor_key(actor_uri).await?;
        self.cache_key(actor_uri, pem.clone());
        Ok(pem)
    }

    async fn fetch_actor_key(&self, actor_uri: &str) -> Result<String, AuthError> {
        let _ = validate_public_https(actor_uri).map_err(|msg| {
            AuthError::new(
                StatusCode::UNAUTHORIZED,
                SyncErrorCode::SignatureInvalid,
                msg,
            )
        })?;
        let resp = self
            .http
            .get(actor_uri)
            .header("accept", "application/activity+json, application/ld+json")
            .send()
            .await
            .map_err(|e| {
                AuthError::new(
                    StatusCode::UNAUTHORIZED,
                    SyncErrorCode::SignatureInvalid,
                    format!("could not fetch signing actor document: {e}"),
                )
            })?;
        if !resp.status().is_success() {
            return Err(AuthError::new(
                StatusCode::UNAUTHORIZED,
                SyncErrorCode::SignatureInvalid,
                format!("signing actor document returned HTTP {}", resp.status()),
            ));
        }
        let doc: serde_json::Value = resp.json().await.map_err(|e| {
            AuthError::new(
                StatusCode::UNAUTHORIZED,
                SyncErrorCode::SignatureInvalid,
                format!("signing actor document is not valid JSON: {e}"),
            )
        })?;
        let pem = doc
            .get("publicKey")
            .and_then(|pk| pk.get("publicKeyPem"))
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                AuthError::new(
                    StatusCode::UNAUTHORIZED,
                    SyncErrorCode::SignatureInvalid,
                    "signing actor document lacks publicKeyPem",
                )
            })?;
        Ok(pem.to_owned())
    }

    fn cache_key(&self, actor_uri: &str, pem: String) {
        if let Ok(mut guard) = self.key_cache.write() {
            if guard.len() > 2_048 {
                guard.clear();
            }
            guard.insert(actor_uri.to_owned(), pem);
        }
    }
}

fn single_header(headers: &[(String, String)], name: &str) -> Option<String> {
    let mut matches = headers
        .iter()
        .filter(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.clone());
    let first = matches.next()?;
    if matches.next().is_some() {
        return None;
    }
    Some(first)
}

/// Validates that `raw` is a public HTTPS URL (basic SSRF defense for actor key lookups).
pub fn validate_public_https(raw: &str) -> Result<Url, &'static str> {
    let url = Url::parse(raw).map_err(|_| "signing keyId is not a valid URL")?;
    if url.scheme() != "https" {
        return Err("signing keyId must use https");
    }
    let host = url.host_str().ok_or("signing keyId has no host")?;
    if host.eq_ignore_ascii_case("localhost")
        || std::path::Path::new(host)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("local"))
    {
        return Err("signing keyId host is not public");
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        if is_non_public_ip(ip) {
            return Err("signing keyId IP is not public");
        }
    }
    Ok(url)
}

fn is_non_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_unspecified()
        }
        IpAddr::V6(v6) => v6.is_loopback() || v6.is_unspecified() || v6.is_unique_local(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_https_validator_rejects_local_and_http() {
        assert!(validate_public_https("https://peer.example/actor").is_ok());
        assert!(validate_public_https("http://peer.example/actor").is_err());
        assert!(validate_public_https("https://127.0.0.1/actor").is_err());
        assert!(validate_public_https("https://10.0.0.1/actor").is_err());
        assert!(validate_public_https("https://localhost/actor").is_err());
    }
}
