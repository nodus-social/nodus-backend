//! Custom `OpenID` Connect (OIDC) provider support for `nodus-auth`.
//!
//! Configured purely via environment variables so any standards-compliant OIDC `IdP`
//! (Keycloak, Authentik, Authelia, Pocket ID, Okta, etc.) works out of the box:
//! - `NODUS_OIDC_ISSUER` (e.g. `https://auth.example.com/realms/main`)
//! - `NODUS_OIDC_CLIENT_ID`
//! - `NODUS_OIDC_CLIENT_SECRET`
//! - `NODUS_OIDC_PROVIDER_NAME` (optional display label, default `"SSO"`)
//! - `NODUS_OIDC_SCOPES` (optional, default `"openid profile email"`)
//! - `NODUS_OIDC_REDIRECT_URI` (optional; defaults to `https://{NODUS_DOMAIN}/auth/oidc/callback`)
//!
//! Preserves `?invite=<code>` across the OIDC redirect inside an `HttpOnly` cookie so
//! invite-only and approval-gated onboarding work identically for OIDC and local sign-ups.

use axum::extract::Query;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Redirect, Response};
use axum_extra::extract::cookie::{Cookie, CookieJar, SameSite};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use rand::RngCore as _;
use serde::Deserialize;
use sha2::{Digest as _, Sha256};
use tracing::warn;

const OIDC_STATE_COOKIE: &str = "nodus_oidc_state";

#[derive(Debug, Clone)]
pub struct OidcConfig {
    pub issuer: String,
    pub client_id: String,
    pub client_secret: String,
    pub provider_name: String,
    pub scopes: String,
    pub redirect_uri: String,
}

impl OidcConfig {
    pub fn from_env() -> Option<Self> {
        let issuer = std::env::var("NODUS_OIDC_ISSUER").ok()?;
        let issuer = issuer.trim().trim_end_matches('/').to_owned();
        let client_id = std::env::var("NODUS_OIDC_CLIENT_ID").ok()?;
        let client_secret = std::env::var("NODUS_OIDC_CLIENT_SECRET").ok()?;
        if issuer.is_empty() || client_id.trim().is_empty() || client_secret.trim().is_empty() {
            return None;
        }
        let provider_name = std::env::var("NODUS_OIDC_PROVIDER_NAME")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "SSO".to_owned());
        let scopes = std::env::var("NODUS_OIDC_SCOPES")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "openid profile email".to_owned());
        let redirect_uri = std::env::var("NODUS_OIDC_REDIRECT_URI")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                let domain =
                    std::env::var("NODUS_DOMAIN").unwrap_or_else(|_| "localhost".to_owned());
                format!("https://{domain}/auth/oidc/callback")
            });
        Some(Self {
            issuer,
            client_id: client_id.trim().to_owned(),
            client_secret: client_secret.trim().to_owned(),
            provider_name,
            scopes,
            redirect_uri,
        })
    }
}

#[derive(Debug, Deserialize)]
#[expect(
    clippy::struct_field_names,
    reason = "field names match the OIDC Discovery 1.0 JSON schema verbatim"
)]
struct DiscoveryDoc {
    authorization_endpoint: String,
    token_endpoint: String,
    userinfo_endpoint: String,
}

#[derive(Debug, Deserialize)]
pub struct OidcLoginQuery {
    pub return_to: Option<String>,
    pub invite: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct OidcCallbackQuery {
    pub code: Option<String>,
    pub state: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TokenResponse {
    access_token: String,
}

#[derive(Debug, Deserialize)]
pub struct UserInfo {
    pub sub: String,
    pub preferred_username: Option<String>,
    pub email: Option<String>,
    pub name: Option<String>,
}

fn random_token(len: usize) -> String {
    let mut bytes = vec![0u8; len];
    rand::rng().fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

async fn discover(client: &reqwest::Client, issuer: &str) -> Result<DiscoveryDoc, String> {
    let url = format!("{issuer}/.well-known/openid-configuration");
    let resp = client
        .get(&url)
        .send()
        .await
        .map_err(|e| format!("OIDC discovery request failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("OIDC discovery returned {}", resp.status()));
    }
    resp.json::<DiscoveryDoc>()
        .await
        .map_err(|e| format!("invalid OIDC discovery document: {e}"))
}

/// `GET /auth/oidc/login` — starts the PKCE S256 OIDC authorization flow, preserving any
/// `?invite=<code>` token across the `IdP` redirect.
pub async fn login(jar: CookieJar, Query(query): Query<OidcLoginQuery>) -> Response {
    let Some(cfg) = OidcConfig::from_env() else {
        return (StatusCode::NOT_FOUND, "Custom OIDC is not configured.").into_response();
    };
    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
    else {
        return (StatusCode::BAD_GATEWAY, "OIDC client unavailable.").into_response();
    };
    let doc = match discover(&client, &cfg.issuer).await {
        Ok(doc) => doc,
        Err(err) => {
            warn!(%err, "OIDC discovery failed");
            return (StatusCode::BAD_GATEWAY, "OIDC provider unavailable.").into_response();
        }
    };

    let state = random_token(24);
    let verifier = random_token(32);
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    let return_to = query.return_to.unwrap_or_else(|| "/home".to_owned());
    let invite = query.invite.unwrap_or_default();

    let payload = serde_json::json!({
        "state": state,
        "verifier": verifier,
        "return_to": return_to,
        "invite": invite,
    })
    .to_string();

    let cookie = Cookie::build((OIDC_STATE_COOKIE, URL_SAFE_NO_PAD.encode(payload)))
        .path("/auth/oidc")
        .http_only(true)
        .same_site(SameSite::Lax)
        .max_age(time::Duration::minutes(10))
        .build();

    let Ok(mut auth_url) = url::Url::parse(&doc.authorization_endpoint) else {
        return (
            StatusCode::BAD_GATEWAY,
            "Invalid OIDC authorization endpoint.",
        )
            .into_response();
    };
    auth_url
        .query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &cfg.client_id)
        .append_pair("redirect_uri", &cfg.redirect_uri)
        .append_pair("scope", &cfg.scopes)
        .append_pair("state", &state)
        .append_pair("code_challenge", &challenge)
        .append_pair("code_challenge_method", "S256");

    (jar.add(cookie), Redirect::temporary(auth_url.as_str())).into_response()
}

/// `GET /auth/oidc/callback` — completes the OIDC code exchange and returns the verified
/// identity (`sub`, `preferred_username`, `email`) plus any preserved invite code.
#[expect(
    clippy::too_many_lines,
    reason = "one handler validates state/PKCE, exchanges the code, and resolves the user"
)]
pub async fn callback(jar: CookieJar, Query(query): Query<OidcCallbackQuery>) -> Response {
    let Some(cfg) = OidcConfig::from_env() else {
        return (StatusCode::NOT_FOUND, "Custom OIDC is not configured.").into_response();
    };
    if let Some(err) = query.error {
        return (
            StatusCode::BAD_REQUEST,
            format!("OIDC sign-in cancelled: {err}"),
        )
            .into_response();
    }
    let (Some(code), Some(returned_state)) = (query.code, query.state) else {
        return (StatusCode::BAD_REQUEST, "Missing OIDC code or state.").into_response();
    };
    let Some(raw_cookie) = jar.get(OIDC_STATE_COOKIE).map(|c| c.value().to_owned()) else {
        return (StatusCode::BAD_REQUEST, "Missing OIDC state cookie.").into_response();
    };
    let Ok(decoded) = URL_SAFE_NO_PAD.decode(&raw_cookie) else {
        return (StatusCode::BAD_REQUEST, "Malformed OIDC state cookie.").into_response();
    };
    let Ok(saved) = serde_json::from_slice::<serde_json::Value>(&decoded) else {
        return (StatusCode::BAD_REQUEST, "Malformed OIDC state payload.").into_response();
    };
    if saved.get("state").and_then(|v| v.as_str()) != Some(returned_state.as_str()) {
        return (StatusCode::BAD_REQUEST, "OIDC state mismatch.").into_response();
    }
    let verifier = saved
        .get("verifier")
        .and_then(|v| v.as_str())
        .unwrap_or_default();

    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
    else {
        return (StatusCode::BAD_GATEWAY, "OIDC client unavailable.").into_response();
    };
    let doc = match discover(&client, &cfg.issuer).await {
        Ok(doc) => doc,
        Err(err) => {
            warn!(%err, "OIDC discovery failed during callback");
            return (StatusCode::BAD_GATEWAY, "OIDC provider unavailable.").into_response();
        }
    };

    let form_body: String = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("grant_type", "authorization_code")
        .append_pair("code", code.as_str())
        .append_pair("redirect_uri", cfg.redirect_uri.as_str())
        .append_pair("client_id", cfg.client_id.as_str())
        .append_pair("client_secret", cfg.client_secret.as_str())
        .append_pair("code_verifier", verifier)
        .finish();
    let token_resp = match client
        .post(&doc.token_endpoint)
        .header(
            reqwest::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .body(form_body)
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => match resp.json::<TokenResponse>().await {
            Ok(tok) => tok,
            Err(err) => {
                warn!(%err, "invalid OIDC token response");
                return (StatusCode::BAD_GATEWAY, "Invalid OIDC token response.").into_response();
            }
        },
        Ok(resp) => {
            warn!(status = %resp.status(), "OIDC token exchange rejected");
            return (StatusCode::BAD_GATEWAY, "OIDC token exchange failed.").into_response();
        }
        Err(err) => {
            warn!(%err, "OIDC token exchange failed");
            return (StatusCode::BAD_GATEWAY, "OIDC token exchange failed.").into_response();
        }
    };

    let userinfo: UserInfo = match client
        .get(&doc.userinfo_endpoint)
        .bearer_auth(&token_resp.access_token)
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => match resp.json::<UserInfo>().await {
            Ok(info) => info,
            Err(err) => {
                warn!(%err, "invalid OIDC userinfo response");
                return (StatusCode::BAD_GATEWAY, "Invalid OIDC userinfo.").into_response();
            }
        },
        _ => {
            return (StatusCode::BAD_GATEWAY, "OIDC userinfo request failed.").into_response();
        }
    };

    let cleared = jar.remove(Cookie::build(OIDC_STATE_COOKIE).path("/auth/oidc").build());
    let return_to = saved
        .get("return_to")
        .and_then(|v| v.as_str())
        .filter(|s| s.starts_with('/') && !s.starts_with("//"))
        .unwrap_or("/home");
    let invite = saved
        .get("invite")
        .and_then(|v| v.as_str())
        .unwrap_or_default();

    let mut next = format!(
        "/auth/register?oidc_sub={}&oidc_user={}&return_to={}",
        urlencoding_component(&userinfo.sub),
        urlencoding_component(
            userinfo
                .preferred_username
                .as_deref()
                .or(userinfo.name.as_deref())
                .unwrap_or("user")
        ),
        urlencoding_component(return_to),
    );
    if !invite.is_empty() {
        next.push_str("&invite=");
        next.push_str(&urlencoding_component(invite));
    }
    if let Some(email) = userinfo.email.as_deref() {
        next.push_str("&oidc_email=");
        next.push_str(&urlencoding_component(email));
    }
    (cleared, Redirect::temporary(&next)).into_response()
}

fn urlencoding_component(input: &str) -> String {
    url::form_urlencoded::byte_serialize(input.as_bytes()).collect()
}
