//! Nodus auth service.
//!
//! One process renders the login/consent pages and speaks the OAuth endpoints Mastodon
//! clients expect. Storage is behind [`AuthStore`]; the service never opens a second
//! database abstraction of its own.

use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, LazyLock};

use argon2::password_hash::{PasswordHash, PasswordVerifier};
use argon2::Argon2;
use axum::extract::{
    ConnectInfo, Form, FromRequest, FromRequestParts, Path, Query, RawQuery, Request, State,
};
use axum::http::request::Parts;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use axum_extra::extract::cookie::{Cookie, CookieJar, SameSite};
use chrono::{DateTime, Duration, Utc};
use leptos::prelude::*;
use nodus_server_store::registration::RegistrationPolicy;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

use crate::domain::{
    constant_time_eq, csrf_token, is_admin_scope, is_safe_redirect_uri, opaque_token,
    redirect_allowed, redirect_with, token_hash, verify_csrf, verify_pkce, AuthorizeRequest,
    CSRF_COOKIE,
};
use crate::outbox::Confirmation;
use crate::store::{
    AccountOverview, AuthStore, Credential, IpBlockVerdict, PgAuthStore, RegisterError,
    SessionAccount, TotpState,
};

pub mod domain;
pub mod oidc;
pub mod outbox;
mod password_reset;
mod password_reset_mail;
mod password_reset_pages;
pub mod security;
pub mod store;
pub mod totp;

/// Hashes a bootstrap password with Argon2id's default parameters.
pub fn hash_password(password: &str) -> Result<String, argon2::password_hash::Error> {
    use argon2::password_hash::{PasswordHasher, SaltString};

    let salt = SaltString::encode_b64(&rand::random::<[u8; 16]>())?;
    Ok(Argon2::default()
        .hash_password(password.as_bytes(), &salt)?
        .to_string())
}

pub const SESSION_COOKIE: &str = "nodus_auth";
const SESSION_DAYS: i64 = 30;
/// The password was accepted but the second factor has not been; the cookie is not a
/// session and no token is issued until it is exchanged.
const TWO_FACTOR_COOKIE: &str = "nodus_2fa";
/// Long enough to open an authenticator app, short enough that a stolen challenge is not
/// a standing key. The database row enforces the same deadline.
const CHALLENGE_MINUTES: i64 = 5;
/// Five wrong codes consume the challenge. The ±1 step window holds three valid codes in a
/// million, so five guesses leave an attacker about one chance in sixty thousand; a sixth
/// only keeps a stolen password useful longer. The lockout ends with the challenge rather
/// than the account (see `0065_two_factor_attempts.sql`), so it cannot be used to deny the
/// owner a login.
pub const CHALLENGE_ATTEMPTS: i32 = 5;
/// Five consecutive wrong codes lock the session-authenticated disable route for
/// [`DISABLE_LOCK_MINUTES`]. The budget is account-scoped (see
/// `0068_2fa_disable_budget.sql`) because the caller already has a session and therefore
/// no challenge to spend; a successful disable clears it.
const DISABLE_ATTEMPTS: i32 = 5;
const DISABLE_LOCK_MINUTES: i64 = 15;
/// Long enough to survive a mail queue and a weekend, short enough to be worthless later.
const CONFIRMATION_HOURS: i64 = 48;
const CODE_MINUTES: i64 = 5;
/// Enough for every user agent in the wild; the header is attacker-controlled, so a
/// session row must not be a place to park kilobytes.
const USER_AGENT_MAX: usize = 512;

/// The peer address the transport observed, when it observed one.
///
/// A TCP listener's peer is the accepted socket, unless that socket is a configured
/// trusted proxy: then the transport takes the rightmost `X-Forwarded-For` hop the proxy
/// appended. Behind a socket path only the local ingress can dial it, so its rightmost
/// forwarded hop is the caller it observed; client-supplied entries to the left are never
/// read.
struct Peer(Option<SocketAddr>);

// The trait's method is async; reading an extension is not. There is nothing to wait
// for, and a second await point would only be noise.
#[allow(clippy::unused_async_trait_impl)]
impl<S: Send + Sync> FromRequestParts<S> for Peer {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Self(
            parts
                .extensions
                .get::<ConnectInfo<SocketAddr>>()
                .map(|ConnectInfo(address)| *address),
        ))
    }
}

/// The session's device: the user agent it announced and the network it came from.
fn session_device(headers: &HeaderMap, peer: Option<SocketAddr>) -> (String, Option<String>) {
    let user_agent = headers
        .get(header::USER_AGENT)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .chars()
        .take(USER_AGENT_MAX)
        .collect();
    (user_agent, peer.map(|address| network_prefix(address.ip())))
}

/// Keeps the network and drops the host: `/24` for IPv4, `/48` for IPv6.
///
/// A session list answers "which network was this", and the host bits do not add to
/// that answer. Thirty days of a full address is a location record; a prefix is not.
pub fn network_prefix(address: IpAddr) -> String {
    match address {
        IpAddr::V4(address) => {
            let octets = address.octets();
            format!("{}.{}.{}.0/24", octets[0], octets[1], octets[2])
        }
        // A dual-stack listener reports an IPv4 caller as `::ffff:a.b.c.d`; treating that
        // as native IPv6 would truncate every IPv4 visitor to the same useless prefix.
        IpAddr::V6(address) => {
            if let Some(mapped) = address.to_ipv4_mapped() {
                network_prefix(IpAddr::V4(mapped))
            } else {
                let segments = address.segments();
                format!("{:x}:{:x}:{:x}::/48", segments[0], segments[1], segments[2])
            }
        }
    }
}

static DUMMY_PASSWORD_HASH: LazyLock<String> = LazyLock::new(|| {
    hash_password("nodus-dummy-timing-oracle-guard").expect("dummy password hash")
});

/// Builds the per-browser CSRF nonce cookie.
#[must_use]
pub fn csrf_cookie(nonce: String, secure: bool) -> Cookie<'static> {
    let mut cookie = Cookie::new(CSRF_COOKIE, nonce);
    cookie.set_path("/");
    cookie.set_http_only(true);
    cookie.set_same_site(SameSite::Lax);
    cookie.set_secure(secure);
    cookie
}

/// Returns `(jar, csrf_form_token)` reusing an existing `nodus_csrf` cookie or minting one.
pub fn ensure_csrf(
    jar: CookieJar,
    session_secret: Option<&str>,
    secure: bool,
) -> (CookieJar, String) {
    let existing = jar
        .get(CSRF_COOKIE)
        .map(Cookie::value)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    if let Some(nonce) = existing {
        let token = csrf_token(&nonce, session_secret);
        (jar, token)
    } else {
        let nonce = opaque_token();
        let token = csrf_token(&nonce, session_secret);
        (jar.add(csrf_cookie(nonce, secure)), token)
    }
}

/// Checks a submitted form CSRF token against the `nodus_csrf` cookie and optional session secret.
#[must_use]
pub fn has_valid_csrf(
    jar: &CookieJar,
    submitted_token: Option<&str>,
    session_secret: Option<&str>,
) -> bool {
    verify_csrf(
        jar.get(CSRF_COOKIE).map(Cookie::value),
        submitted_token,
        session_secret,
    )
}

#[derive(Clone)]
pub struct Config {
    pub domain: String,
    pub issuer: String,
    pub secure_cookies: bool,
    /// Whether a stranger may create an account from `/auth/register`.
    ///
    /// Off unless the operator says otherwise: an instance that is reachable before
    /// anyone has decided to open it should not be fillable by a script. This is the
    /// fallback default for the runtime policy when no row has been saved.
    pub registrations_open: bool,
    /// Whether an unconfirmed address is refused at login. This is the fallback default
    /// for the runtime policy when no row has been saved.
    pub require_email_confirmation: bool,
}

/// Where a confirmation link points, and the base every link must use.
///
/// Held on [`AppState`] rather than in [`Config`] because it is only ever present when a
/// real sender exists; a `Config` literal therefore never has to invent a value for mail.
#[derive(Clone)]
pub struct EmailConfirmation {
    pub base_url: String,
}

impl Config {
    #[must_use]
    pub fn new(domain: impl Into<String>) -> Self {
        let domain = domain.into();
        Self {
            issuer: format!("https://{domain}"),
            domain,
            secure_cookies: true,
            registrations_open: false,
            require_email_confirmation: false,
        }
    }
}

#[derive(Clone)]
pub struct AppState<S: AuthStore> {
    store: S,
    config: Arc<Config>,
    email_confirmation: Option<EmailConfirmation>,
}

impl<S: AuthStore> AppState<S> {
    pub fn new(store: S, config: Config) -> Self {
        Self {
            store,
            config: Arc::new(config),
            email_confirmation: None,
        }
    }

    /// Turns on the confirmation mail queued by registration.
    #[must_use]
    pub fn with_email_confirmation(mut self, confirmation: EmailConfirmation) -> Self {
        self.email_confirmation = Some(confirmation);
        self
    }
}

/// Reads the runtime registration policy, falling back to the configured defaults when
/// the database cannot answer. A login page or sign-up form must still render during a
/// database outage; the write path reports its own errors.
async fn effective_policy<S: AuthStore>(state: &AppState<S>) -> RegistrationPolicy {
    match state
        .store
        .registration_policy(
            state.config.registrations_open,
            state.config.require_email_confirmation,
        )
        .await
    {
        Ok(policy) => policy,
        Err(error) => {
            tracing::warn!(%error, "registration policy could not be read; using configured defaults");
            RegistrationPolicy::fallback(
                state.config.registrations_open,
                state.config.require_email_confirmation,
            )
        }
    }
}

/// Refuses any request from a network under a live `no_access` block.
///
/// One check on the auth router covers every page and every session-minting completion
/// (login, registration, 2FA, password reset and OAuth), so a challenge or reset link
/// opened after the block was written cannot mint a session either.
async fn refuse_no_access<S: AuthStore>(
    State(state): State<AppState<S>>,
    request: Request,
    next: axum::middleware::Next,
) -> Response {
    let peer = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(address)| *address);
    if let Some(prefix) = peer.map(|address| network_prefix(address.ip())) {
        if matches!(
            state.store.ip_block_verdict(&prefix).await.ok().flatten(),
            Some(IpBlockVerdict::NoAccess)
        ) {
            return (
                StatusCode::FORBIDDEN,
                "This network is not permitted to use this instance.",
            )
                .into_response();
        }
    }
    next.run(request).await
}

pub fn router<S: AuthStore>(state: AppState<S>) -> Router {
    Router::new()
        .route("/", get(|| async { Redirect::to("/auth/login") }))
        .route("/auth/login", get(login_page::<S>).post(login_submit::<S>))
        .route(
            "/auth/register",
            get(register_page::<S>).post(register_submit::<S>),
        )
        .route("/auth/logout", post(logout::<S>))
        .route(
            "/auth/password/reset",
            get(password_reset::request_page::<S>).post(password_reset::request_submit::<S>),
        )
        .route(
            "/auth/password/reset/{token}",
            get(password_reset::form_page::<S>).post(password_reset::form_submit::<S>),
        )
        .route("/auth/confirm/{token}", get(confirm_page::<S>))
        .route("/auth/account", get(account_page::<S>))
        .route("/auth/account/password", post(change_password_submit::<S>))
        .route(
            "/auth/account/verify-session",
            post(verify_session_submit::<S>),
        )
        .route(
            "/auth/2fa",
            get(two_factor_entry::<S>).post(two_factor_submit::<S>),
        )
        .route(
            "/auth/2fa/enroll",
            get(enrol_page::<S>).post(enrol_submit::<S>),
        )
        .route("/auth/2fa/enable", post(enable_json::<S>))
        .route("/auth/2fa/disable", post(disable_entry::<S>))
        .route("/auth/2fa/recovery", post(regenerate_recovery::<S>))
        .route("/auth/session", get(session::<S>))
        .route(
            "/.well-known/oauth-authorization-server",
            get(metadata::<S>),
        )
        .route("/oauth/authorize", get(authorize::<S>).post(consent::<S>))
        .route("/oauth/token", post(token::<S>))
        .route("/oauth/revoke", post(revoke::<S>))
        .route("/auth/oidc/login", get(oidc::login))
        .route("/auth/oidc/callback", get(oidc::callback))
        .route("/auth/openapi.json", get(auth_openapi_spec))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            refuse_no_access::<S>,
        ))
        .with_state(state)
}

include!(concat!(env!("OUT_DIR"), "/openapi_routes.rs"));

/// `GET /auth/openapi.json` — compile-time autogenerated `OpenAPI` 3.1 spec for this auth container.
async fn auth_openapi_spec() -> axum::Json<serde_json::Value> {
    let mut paths = serde_json::Map::new();
    for &(path, method) in AUTH_ENDPOINTS {
        let entry = paths
            .entry(path.to_owned())
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
        if let serde_json::Value::Object(map) = entry {
            map.insert(
                method.to_owned(),
                serde_json::json!({
                    "tags": ["Auth & OAuth"],
                    "summary": format!("{} {path}", method.to_uppercase()),
                    "responses": { "200": { "description": "OK" } }
                }),
            );
        }
    }
    axum::Json(serde_json::json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Nodus Auth & OAuth Service API",
            "version": concat!(env!("CARGO_PKG_VERSION"), "+", env!("NODUS_BUILD_SHA")),
            "x-service": "nodus-auth",
            "x-git-sha": env!("NODUS_BUILD_SHA"),
            "description": "Compile-time autogenerated OpenAPI 3.1 spec for the Nodus Auth & OAuth container."
        },
        "tags": [{ "name": "Auth & OAuth", "description": "Authentication, 2FA, sessions, and OAuth2 endpoints." }],
        "paths": serde_json::Value::Object(paths)
    }))
}

#[derive(Debug, Deserialize)]
struct LoginQuery {
    return_to: Option<String>,
    invite: Option<String>,
}

#[derive(Debug, Deserialize)]
struct LoginForm {
    email: String,
    password: String,
    return_to: Option<String>,
    #[serde(default)]
    csrf_token: String,
}

async fn login_page<S: AuthStore>(
    State(state): State<AppState<S>>,
    Query(query): Query<LoginQuery>,
    jar: CookieJar,
) -> (CookieJar, Html<String>) {
    let signed_in = jar.get(SESSION_COOKIE).is_some();
    let policy = effective_policy(&state).await;
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    (
        jar,
        Html(render_login(LoginView {
            domain: &state.config.domain,
            registrations_open: policy.registrations_open,
            return_to: query.return_to.as_deref(),
            signed_in,
            error: None,
            filled: None,
            csrf_token: &csrf_token,
        })),
    )
}

/// Re-renders the sign-in form with the reason the password alone was not enough.
fn login_error<S: AuthStore>(
    state: &AppState<S>,
    jar: CookieJar,
    registrations_open: bool,
    return_to: Option<&str>,
    email: &str,
    message: &str,
) -> Response {
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    (
        jar,
        Html(render_login(LoginView {
            domain: &state.config.domain,
            registrations_open,
            return_to,
            signed_in: false,
            error: Some(message),
            filled: Some(email),
            csrf_token: &csrf_token,
        })),
    )
        .into_response()
}

fn verify_login_password(credential: Option<&Credential>, password: &str) -> bool {
    let hash_str = credential.map_or(DUMMY_PASSWORD_HASH.as_str(), |cred| {
        cred.password_hash.as_str()
    });
    let parsed = PasswordHash::new(hash_str)
        .unwrap_or_else(|_| PasswordHash::new(DUMMY_PASSWORD_HASH.as_str()).expect("dummy hash"));
    let verified = Argon2::default()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok();
    credential.is_some() && verified
}

async fn login_submit<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    headers: HeaderMap,
    peer: Peer,
    Form(form): Form<LoginForm>,
) -> Response {
    if !has_valid_csrf(&jar, Some(form.csrf_token.as_str()), None) {
        return (StatusCode::FORBIDDEN, "invalid CSRF token").into_response();
    }
    let policy = effective_policy(&state).await;
    let credential = state
        .store
        .credential_by_email(form.email.trim())
        .await
        .ok()
        .flatten();
    if !verify_login_password(credential.as_ref(), &form.password) {
        return login_error(
            &state,
            jar,
            policy.registrations_open,
            form.return_to.as_deref(),
            form.email.trim(),
            "Wrong email or password.",
        );
    }
    let Some(credential) = credential else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "credential missing").into_response();
    };
    if !credential.approved {
        return login_error(
            &state,
            jar,
            policy.registrations_open,
            form.return_to.as_deref(),
            form.email.trim(),
            "Your account is waiting for approval. You can sign in once a moderator has approved it.",
        );
    }
    if policy.require_email_confirmation && !credential.confirmed {
        return login_error(
            &state,
            jar,
            policy.registrations_open,
            form.return_to.as_deref(),
            form.email.trim(),
            "Confirm your email address before signing in. Open the link in the message we sent you.",
        );
    }

    // A confirmed authenticator moves the login to a challenge: the password alone must
    // not mint a session, and the challenge expires independently of this request.
    let totp = state
        .store
        .totp_state(&credential.account_id)
        .await
        .ok()
        .flatten();
    if totp.is_some_and(|state| state.confirmed) {
        let challenge = opaque_token();
        let expiry = Utc::now() + Duration::minutes(CHALLENGE_MINUTES);
        if state
            .store
            .create_2fa_challenge(&token_hash(&challenge), &credential.account_id, expiry)
            .await
            .is_err()
        {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "challenge could not be stored",
            )
                .into_response();
        }
        let redirect = with_return("/auth/2fa", form.return_to.as_deref());
        return (
            jar.add(two_factor_cookie(challenge, state.config.secure_cookies)),
            Redirect::to(&redirect),
        )
            .into_response();
    }

    let Ok(cookie) = issue_session(&state, &credential.account_id, &headers, peer, false).await
    else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "session could not be stored",
        )
            .into_response();
    };
    let rotated_csrf = csrf_cookie(opaque_token(), state.config.secure_cookies);
    let target = safe_return_to(form.return_to.as_deref()).unwrap_or("/");
    (jar.add(cookie).add(rotated_csrf), Redirect::to(target)).into_response()
}

/// Mints the only thing a completed login produces: an opaque session token whose hash is
/// stored. Both the password-only path and the second-factor path end here.
async fn issue_session<S: AuthStore>(
    state: &AppState<S>,
    account_id: &str,
    headers: &HeaderMap,
    peer: Peer,
    used_2fa: bool,
) -> Result<Cookie<'static>, ()> {
    let session = opaque_token();
    let expiry = Utc::now() + Duration::days(SESSION_DAYS);
    let (user_agent, ip) = session_device(headers, peer.0);
    let device = security::device_family(&user_agent);
    let known = state
        .store
        .known_networks(account_id)
        .await
        .unwrap_or_default();
    let recent_prefixes = state
        .store
        .recent_active_prefixes(account_id, security::RAPID_JUMP_MINUTES)
        .await
        .unwrap_or_default();
    let analysis =
        security::analyze_login(&known, &recent_prefixes, ip.as_deref(), &device, used_2fa);
    let verified_at = (!analysis.suspicious).then(Utc::now);
    state
        .store
        .create_session_with_security(
            &token_hash(&session),
            account_id,
            expiry,
            &user_agent,
            ip.as_deref(),
            &device,
            analysis.suspicious,
            analysis.reason,
            verified_at,
        )
        .await
        .map_err(|_| ())?;
    if !analysis.suspicious {
        if let Some(prefix) = ip.as_deref() {
            let _ = state
                .store
                .record_known_network(account_id, prefix, &device)
                .await;
        }
    }
    if analysis.notify_user {
        let reason_code = analysis.reason.unwrap_or("unrecognized_sign_in");
        tracing::warn!(
            account_id = %account_id,
            suspicious = analysis.suspicious,
            reason = reason_code,
            device = %device,
            ip_prefix = ?ip,
            "new login network or device detected"
        );
        if let Some(mail) = state.email_confirmation.as_ref() {
            if let Ok(Some(overview)) = state.store.account_overview(account_id).await {
                if let Some(to) = overview.email {
                    let message = security_alert_message(
                        &mail.base_url,
                        &overview.username,
                        &to,
                        &device,
                        ip.as_deref(),
                        reason_code,
                        analysis.suspicious,
                    );
                    if let Err(error) = state.store.enqueue_security_alert(&message).await {
                        tracing::warn!(%error, "could not queue login security alert");
                    }
                }
            }
        }
    }
    Ok(session_cookie(session, expiry, state.config.secure_cookies))
}

fn security_alert_message(
    base_url: &str,
    username: &str,
    email: &str,
    device: &str,
    ip_prefix: Option<&str>,
    reason: &str,
    quarantined: bool,
) -> nodus_mail::Message {
    let sessions_link = format!("{}/settings/sessions", base_url.trim_end_matches('/'));
    let reason_text = security::reason_label(reason);
    let network_text = ip_prefix.unwrap_or("unknown network");
    let quarantine_line = if quarantined {
        "For your protection, revoking other sessions or apps is temporarily blocked from this sign-in for 24 hours until you confirm it."
    } else {
        "If this was you, no action is needed."
    };
    let subject = "New sign-in to your Nodus account".to_owned();
    let text = format!(
        "Hello @{username},\n\nWe noticed a sign-in to your account:\n\n\
         Reason: {reason_text}\nDevice: {device}\nNetwork: {network_text}\n\n\
         {quarantine_line}\n\nReview active sessions:\n{sessions_link}\n"
    );
    let username_html = escape_html(username);
    let reason_html = escape_html(reason_text);
    let device_html = escape_html(device);
    let network_html = escape_html(network_text);
    let quarantine_html = escape_html(quarantine_line);
    let html = format!(
        "<!doctype html><html><body>\
         <p>Hello @{username_html},</p>\
         <p>We noticed a sign-in to your account:</p>\
         <ul><li>Reason: {reason_html}</li><li>Device: {device_html}</li><li>Network: {network_html}</li></ul>\
         <p>{quarantine_html}</p>\
         <p><a href=\"{sessions_link}\">Review active sessions</a></p>\
         </body></html>"
    );
    nodus_mail::Message {
        to: email.to_owned(),
        subject,
        text,
        html: Some(html),
    }
}

#[derive(Debug, Deserialize)]
struct RegisterForm {
    username: String,
    email: String,
    password: String,
    password_confirmation: String,
    return_to: Option<String>,
    invite: Option<String>,
    #[serde(default)]
    csrf_token: String,
}

const USERNAME_MIN: usize = 3;
const USERNAME_MAX: usize = 30;
const PASSWORD_MIN: usize = 8;
const PASSWORD_MAX: usize = 200;

/// Names a new account may not take.
///
/// These are the first path segment of routes the instance answers, plus the names people
/// read as staff; a local account holding one would shadow a page or sound official.
const RESERVED_USERNAMES: &[&str] = &[
    "about",
    "admin",
    "administrator",
    "api",
    "ap",
    "auth",
    "explore",
    "help",
    "inbox",
    "media",
    "moderator",
    "nodus",
    "oauth",
    "outbox",
    "root",
    "settings",
    "staff",
    "statuses",
    "support",
    "system",
    "users",
    "web",
];

struct Registration {
    username: String,
    email: String,
    password: String,
}

/// Normalises a submitted form into the values that are written, or the one sentence
/// that tells the reader what to change.
fn normalized_registration(form: &RegisterForm) -> Result<Registration, &'static str> {
    let username = form.username.trim().to_ascii_lowercase();
    if !(USERNAME_MIN..=USERNAME_MAX).contains(&username.chars().count()) {
        return Err("A username is 3 to 30 characters.");
    }
    if !username.chars().all(|character| {
        character.is_ascii_lowercase() || character.is_ascii_digit() || character == '_'
    }) {
        return Err("Use only letters, numbers and underscores in the username.");
    }
    if RESERVED_USERNAMES.contains(&username.as_str()) {
        return Err("That username is reserved on this instance.");
    }
    let email = form.email.trim();
    if !plausible_email(email) {
        return Err("That does not look like an email address.");
    }
    let password = form.password.clone();
    validated_password(&password, &form.password_confirmation)?;
    Ok(Registration {
        username,
        email: email.to_owned(),
        password,
    })
}

/// The one password rule, shared by registration and password reset.
///
/// A second rule would drift, and a reset would then accept something sign-up refuses.
fn validated_password(password: &str, confirmation: &str) -> Result<(), &'static str> {
    if password.chars().count() < PASSWORD_MIN {
        return Err("A password is at least 8 characters.");
    }
    if password.chars().count() > PASSWORD_MAX {
        return Err("That password is too long.");
    }
    if password != confirmation {
        return Err("The two passwords do not match.");
    }
    Ok(())
}

/// What passes for an email check here: one `@`, a local part, and a domain with a dot.
///
/// Deliverability is not decided at sign-up — nothing on this page sends mail — and a
/// stricter check only rejects addresses that happen to be unusual.
fn plausible_email(value: &str) -> bool {
    if value.is_empty() || value.len() > 254 || value.chars().any(char::is_whitespace) {
        return false;
    }
    let mut parts = value.split('@');
    let (Some(local), Some(domain), None) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    !local.is_empty() && domain.contains('.') && !domain.starts_with('.') && !domain.ends_with('.')
}

fn normalized_invite(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|code| !code.is_empty())
}

async fn register_page<S: AuthStore>(
    State(state): State<AppState<S>>,
    Query(query): Query<LoginQuery>,
    jar: CookieJar,
) -> (CookieJar, Html<String>) {
    let policy = effective_policy(&state).await;
    let invite = normalized_invite(query.invite.as_deref());
    let invite_valid = match invite {
        Some(code) if policy.invites_enabled => match state.store.invite_valid(code).await {
            Ok(valid) => valid,
            Err(error) => {
                tracing::warn!(%error, "invite validity check failed");
                false
            }
        },
        _ => false,
    };
    let open = policy.registrations_open || (policy.invites_enabled && invite_valid);
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    (
        jar,
        Html(render_register(RegisterView {
            domain: &state.config.domain,
            open,
            invites_enabled: policy.invites_enabled,
            require_email_confirmation: policy.require_email_confirmation,
            invite,
            return_to: query.return_to.as_deref(),
            error: None,
            filled: None,
            csrf_token: &csrf_token,
        })),
    )
}

/// What the source network's block says about this attempt, if anything.
async fn sign_up_verdict<S: AuthStore>(
    state: &AppState<S>,
    peer: Option<SocketAddr>,
) -> Option<IpBlockVerdict> {
    let prefix = peer.map(|address| network_prefix(address.ip()))?;
    state.store.ip_block_verdict(&prefix).await.ok().flatten()
}

/// The confirmation mail a registration must queue in its own transaction, when mail is
/// configured at all.
fn queued_confirmation<S: AuthStore>(
    state: &AppState<S>,
    registration: &Registration,
) -> Option<Confirmation> {
    state.email_confirmation.as_ref().map(|mail| {
        let token = opaque_token();
        Confirmation {
            token_hash: token_hash(&token),
            expires_at: Utc::now() + Duration::hours(CONFIRMATION_HOURS),
            message: confirmation_message(
                &mail.base_url,
                &registration.username,
                &registration.email,
                &token,
            ),
        }
    })
}

fn registration_notice(
    jar: CookieJar,
    title: &str,
    heading: &str,
    message: &str,
    sign_in_href: &str,
) -> Response {
    let heading = heading.to_owned();
    let message = message.to_owned();
    let sign_in_href = sign_in_href.to_owned();
    (
        jar,
        Html(shell(
            title,
            None,
            view! {
                <h1>{heading}</h1>
                <p class="muted">{message}</p>
                <p><a href=sign_in_href>"Sign in"</a></p>
            },
        )),
    )
        .into_response()
}

#[expect(
    clippy::too_many_lines,
    reason = "one handler checks invite/policy, creates account, and issues session"
)]
async fn register_submit<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    headers: HeaderMap,
    peer: Peer,
    Form(form): Form<RegisterForm>,
) -> Response {
    let policy = effective_policy(&state).await;
    let invite = normalized_invite(form.invite.as_deref());
    let mut invite_valid = false;
    if let Some(code) = invite {
        if !policy.invites_enabled {
            return registration_error(
                &state,
                jar,
                &form,
                &policy,
                policy.registrations_open,
                "Invitation links are not enabled on this instance.",
            );
        }
        match state.store.invite_valid(code).await {
            Ok(true) => invite_valid = true,
            Ok(false) => {
                return registration_error(
                    &state,
                    jar,
                    &form,
                    &policy,
                    policy.registrations_open,
                    "That invitation link is not valid, has expired, or has been used up.",
                );
            }
            Err(error) => {
                tracing::error!(%error, "invite validation failed");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "the invitation could not be checked",
                )
                    .into_response();
            }
        }
    }
    if !policy.registrations_open && !invite_valid {
        return (
            StatusCode::FORBIDDEN,
            "registration is closed on this instance",
        )
            .into_response();
    }
    if !has_valid_csrf(&jar, Some(form.csrf_token.as_str()), None) {
        return (StatusCode::FORBIDDEN, "invalid CSRF token").into_response();
    }
    let open = policy.registrations_open || invite_valid;
    let verdict = sign_up_verdict(&state, peer.0).await;
    if matches!(
        verdict,
        Some(IpBlockVerdict::NoAccess | IpBlockVerdict::SignUpBlock)
    ) {
        return registration_error(
            &state,
            jar,
            &form,
            &policy,
            open,
            "Registration is not available from this network.",
        );
    }
    // An address that must be reviewed still registers: the account exists and the
    // moderator's queue is where it waits. Refusing it here would put the decision in a
    // block table instead of the approval queue that already exists for exactly this.
    // A valid invitation is an explicit approval by whoever issued it, so it overrides
    // both the global approval gate and an IP approval verdict.
    let approved = if invite_valid {
        true
    } else {
        !policy.approval_required && !matches!(verdict, Some(IpBlockVerdict::RequiresApproval))
    };
    let registration = match normalized_registration(&form) {
        Ok(registration) => registration,
        Err(message) => return registration_error(&state, jar, &form, &policy, open, message),
    };
    if policy.require_email_confirmation && state.email_confirmation.is_none() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "email confirmation is required, but this instance has no mail sender configured",
        )
            .into_response();
    }
    let Ok(password_hash) = hash_password(&registration.password) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "password could not be hashed",
        )
            .into_response();
    };
    let confirmation = queued_confirmation(&state, &registration);
    let invite_code = invite.filter(|_| invite_valid);
    let account = match state
        .store
        .register_local(
            &registration.username,
            &registration.email,
            &password_hash,
            approved,
            confirmation,
            invite_code,
        )
        .await
    {
        Ok(account) => account,
        Err(RegisterError::UsernameTaken) => {
            return registration_error(
                &state,
                jar,
                &form,
                &policy,
                open,
                "That username is already taken.",
            );
        }
        Err(RegisterError::EmailTaken) => {
            return registration_error(
                &state,
                jar,
                &form,
                &policy,
                open,
                "That email address already has a login.",
            );
        }
        Err(RegisterError::InviteInvalid) => {
            return registration_error(
                &state,
                jar,
                &form,
                &policy,
                open,
                "That invitation link is not valid, has expired, or has been used up.",
            );
        }
        Err(RegisterError::Database(error)) => {
            tracing::error!(%error, "registration failed");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "the account could not be created",
            )
                .into_response();
        }
    };

    let sign_in_href = with_return("/auth/login", form.return_to.as_deref());
    if !approved {
        return registration_notice(
            jar,
            "Account awaiting approval · Nodus",
            "Your account is waiting for approval",
            &format!(
                "Thanks, @{}. A moderator needs to approve this account before you can sign in.",
                account.username
            ),
            &sign_in_href,
        );
    }
    if policy.require_email_confirmation {
        return registration_notice(
            jar,
            "Confirm your email · Nodus",
            "Check your email to confirm your address",
            &format!(
                "We sent a confirmation link to {}. Open it to activate your account, then sign in.",
                registration.email
            ),
            &sign_in_href,
        );
    }

    // A new account arrives signed in: making someone type the password they just chose
    // into the same page is a step that only exists to be clicked past.
    let session = opaque_token();
    let expiry = Utc::now() + Duration::days(SESSION_DAYS);
    let (user_agent, ip) = session_device(&headers, peer.0);
    let device = security::device_family(&user_agent);
    if state
        .store
        .create_session_with_security(
            &token_hash(&session),
            &account.account_id,
            expiry,
            &user_agent,
            ip.as_deref(),
            &device,
            false,
            None,
            Some(Utc::now()),
        )
        .await
        .is_err()
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "session could not be stored",
        )
            .into_response();
    }
    if let Some(prefix) = ip.as_deref() {
        let _ = state
            .store
            .record_known_network(&account.account_id, prefix, &device)
            .await;
    }
    tracing::info!(username = %account.username, "account registered");

    let cookie = session_cookie(session, expiry, state.config.secure_cookies);
    let rotated_csrf = csrf_cookie(opaque_token(), state.config.secure_cookies);
    let target = safe_return_to(form.return_to.as_deref()).unwrap_or("/");
    (jar.add(cookie).add(rotated_csrf), Redirect::to(target)).into_response()
}

/// Answers a confirmation link.
///
/// A GET because the link is opened from a mail client. The token is single-use, so a
/// second visit reports the expired case instead of confirming twice.
async fn confirm_page<S: AuthStore>(
    State(state): State<AppState<S>>,
    Path(token): Path<String>,
) -> Response {
    match state.store.confirm_email(&token_hash(&token)).await {
        Ok(Some(username)) => {
            let heading = format!("@{username}, your address is confirmed.");
            Html(shell(
                "Address confirmed · Nodus",
                None,
                view! {
                    <h1>{heading}</h1>
                    <p class="muted">"You can close this page and return to Nodus."</p>
                    <p><a href="/">"Go to Nodus"</a></p>
                },
            ))
            .into_response()
        }
        Ok(None) => (
            StatusCode::GONE,
            Html(shell(
                "Confirmation expired · Nodus",
                None,
                view! {
                    <h1>"This link is no longer valid."</h1>
                    <p class="muted">"It may have expired or already been used."</p>
                },
            )),
        )
            .into_response(),
        Err(error) => {
            tracing::error!(%error, "confirmation failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "confirmation failed").into_response()
        }
    }
}

/// The message a new account receives.
///
/// Both bodies carry the same absolute link. The HTML has no images, fonts or tracking
/// pixel: opening a confirmation must not tell a third party which address exists.
fn confirmation_message(
    base_url: &str,
    username: &str,
    email: &str,
    token: &str,
) -> nodus_mail::Message {
    let link = format!("{}/auth/confirm/{token}", base_url.trim_end_matches('/'));
    let subject = "Confirm your Nodus address".to_owned();
    let text = format!(
        "Hello @{username},\n\nConfirm this address for your Nodus account by opening:\n\n{link}\n\n\
         The link is valid for {CONFIRMATION_HOURS} hours and can be used once.\n\
         If you did not create an account, ignore this message.\n"
    );
    let username_html = escape_html(username);
    let email_html = escape_html(email);
    let html = format!(
        "<!doctype html><html><body>\
         <p>Hello @{username_html},</p>\
         <p>Confirm this address for your Nodus account:</p>\
         <p><a href=\"{link}\">Confirm {email_html}</a></p>\
         <p>The link is valid for {CONFIRMATION_HOURS} hours and can be used once.</p>\
         <p>If you did not create an account, ignore this message.</p>\
         </body></html>"
    );
    nodus_mail::Message {
        to: email.to_owned(),
        subject,
        text,
        html: Some(html),
    }
}

fn escape_html(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

/// Re-renders the form with the submitted name and email still in it.
fn registration_error<S: AuthStore>(
    state: &AppState<S>,
    jar: CookieJar,
    form: &RegisterForm,
    policy: &RegistrationPolicy,
    open: bool,
    message: &str,
) -> Response {
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    (
        jar,
        Html(render_register(RegisterView {
            domain: &state.config.domain,
            open,
            invites_enabled: policy.invites_enabled,
            require_email_confirmation: policy.require_email_confirmation,
            invite: normalized_invite(form.invite.as_deref()),
            return_to: form.return_to.as_deref(),
            error: Some(message),
            filled: Some(RegisterFilled {
                username: form.username.trim(),
                email: form.email.trim(),
            }),
            csrf_token: &csrf_token,
        })),
    )
        .into_response()
}

fn parse_logout_form(body: &[u8]) -> (Option<String>, Option<String>) {
    let mut account_id = None;
    let mut seen_account_id = false;
    let mut return_to = None;
    for (key, value) in url::form_urlencoded::parse(body) {
        if key == "account_id" && !seen_account_id {
            seen_account_id = true;
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                account_id = Some(trimmed.to_owned());
            }
        } else if key == "return_to" && return_to.is_none() {
            return_to = Some(value.into_owned());
        }
    }
    (account_id, return_to)
}

fn should_clear_logout_session(
    target_account_id: Option<&str>,
    current_account_id: Option<&str>,
) -> bool {
    match target_account_id {
        None => true,
        Some(target) => current_account_id == Some(target),
    }
}

fn logout_wants_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("application/json"))
        || headers.contains_key("x-requested-with")
}

fn logout_removal_cookies(secure: bool) -> (Cookie<'static>, Cookie<'static>) {
    let mut removal = Cookie::new(SESSION_COOKIE, "");
    removal.set_path("/");
    removal.set_max_age(Some(time::Duration::ZERO));
    removal.set_http_only(true);
    removal.set_same_site(SameSite::Lax);
    removal.set_secure(secure);
    let mut csrf_removal = Cookie::new(CSRF_COOKIE, "");
    csrf_removal.set_path("/");
    csrf_removal.set_max_age(Some(time::Duration::ZERO));
    csrf_removal.set_same_site(SameSite::Lax);
    csrf_removal.set_secure(secure);
    (removal, csrf_removal)
}

async fn logout<S: AuthStore>(
    State(state): State<AppState<S>>,
    headers: HeaderMap,
    mut jar: CookieJar,
    body: axum::body::Bytes,
) -> Response {
    let (account_id, return_to) = parse_logout_form(&body);
    let should_clear = match account_id.as_deref() {
        None => true,
        Some(target) => {
            let current = current_account(&state, &jar).await;
            should_clear_logout_session(
                Some(target),
                current.as_ref().map(|acc| acc.account_id.as_str()),
            )
        }
    };
    if should_clear {
        if let Some(cookie) = jar.get(SESSION_COOKIE) {
            let _ = state
                .store
                .delete_session(&token_hash(cookie.value()))
                .await;
        }
        let (removal, csrf_removal) = logout_removal_cookies(state.config.secure_cookies);
        jar = jar.remove(removal).remove(csrf_removal);
    }
    if logout_wants_json(&headers) {
        return (jar, StatusCode::NO_CONTENT).into_response();
    }
    let target = with_return("/auth/login", return_to.as_deref());
    (jar, Redirect::to(&target)).into_response()
}

async fn session<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
) -> Result<Json<SessionJson>, StatusCode> {
    let Some(account) = current_account(&state, &jar).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    Ok(Json(SessionJson {
        account_id: account.account_id,
        username: account.username,
        display_name: account.display_name,
    }))
}

fn two_factor_cookie(value: String, secure: bool) -> Cookie<'static> {
    let mut cookie = Cookie::new(TWO_FACTOR_COOKIE, value);
    // The challenge is only useful under the auth routes; a wider path would carry it to
    // every page for no reason.
    cookie.set_path("/auth");
    cookie.set_http_only(true);
    cookie.set_same_site(SameSite::Lax);
    cookie.set_secure(secure);
    cookie.set_max_age(time::Duration::minutes(CHALLENGE_MINUTES));
    cookie
}

fn expired_two_factor_cookie() -> Cookie<'static> {
    let mut cookie = Cookie::new(TWO_FACTOR_COOKIE, "");
    cookie.set_path("/auth");
    cookie.set_max_age(Some(time::Duration::ZERO));
    cookie
}

#[derive(Debug, Deserialize)]
struct TwoFactorForm {
    code: String,
    return_to: Option<String>,
    #[serde(default)]
    csrf_token: String,
}

fn accepts_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.to_ascii_lowercase().contains("application/json"))
}

fn is_json_content(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.to_ascii_lowercase().contains("application/json"))
}

fn json_error(status: StatusCode, error: &str) -> Response {
    (status, Json(serde_json::json!({ "error": error }))).into_response()
}

fn attempts_left(attempts: i32) -> u32 {
    u32::try_from((CHALLENGE_ATTEMPTS - attempts).max(0)).unwrap_or(0)
}

#[derive(Debug, Serialize)]
struct TwoFactorStateJson {
    enabled: bool,
    recovery_codes_remaining: u32,
    attempts_remaining: Option<u32>,
}

#[derive(Debug, Default, Deserialize)]
struct TwoFactorJson {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    csrf_token: String,
}

#[derive(Debug, Serialize)]
struct EnrolmentJson {
    secret: String,
    otpauth_url: String,
    recovery_codes: Vec<String>,
}

/// Answers a browser with the page it has always seen and a JSON client with the same
/// state it could read from the page.
async fn two_factor_entry<S: AuthStore>(
    state: State<AppState<S>>,
    jar: CookieJar,
    headers: HeaderMap,
    Query(query): Query<LoginQuery>,
) -> Response {
    if accepts_json(&headers) {
        two_factor_state(state, jar).await
    } else {
        two_factor_page(state, jar, Query(query)).await
    }
}

async fn two_factor_state<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
) -> Response {
    let challenge = jar.get(TWO_FACTOR_COOKIE).map(Cookie::value);
    let account_id = if let Some(account) = current_account(&state, &jar).await {
        account.account_id
    } else {
        let Some(challenge) = challenge else {
            return json_error(StatusCode::UNAUTHORIZED, "unauthorized");
        };
        let Some(account_id) = state
            .store
            .challenge_account(&token_hash(challenge))
            .await
            .ok()
            .flatten()
        else {
            return json_error(StatusCode::UNAUTHORIZED, "unauthorized");
        };
        account_id
    };
    let enabled = state
        .store
        .totp_state(&account_id)
        .await
        .ok()
        .flatten()
        .is_some_and(|state| state.confirmed);
    let recovery_codes_remaining = state
        .store
        .unspent_recovery_codes(&account_id)
        .await
        .unwrap_or(0);
    // The count belongs to the sign-in challenge, not the account: once the challenge is
    // gone there is nothing left to spend, so the honest answer is `null`.
    let attempts_remaining = match challenge {
        Some(challenge) => state
            .store
            .challenge_attempts(&token_hash(challenge))
            .await
            .ok()
            .flatten()
            .map(attempts_left),
        None => None,
    };
    (
        StatusCode::OK,
        Json(TwoFactorStateJson {
            enabled,
            recovery_codes_remaining,
            attempts_remaining,
        }),
    )
        .into_response()
}

async fn two_factor_page<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    Query(query): Query<LoginQuery>,
) -> Response {
    let Some(challenge) = jar.get(TWO_FACTOR_COOKIE).map(Cookie::value) else {
        return if current_account(&state, &jar).await.is_some() {
            Redirect::to("/auth/2fa/enroll").into_response()
        } else {
            Redirect::to(&with_return("/auth/login", Some("/auth/2fa/enroll"))).into_response()
        };
    };
    if state
        .store
        .challenge_account(&token_hash(challenge))
        .await
        .ok()
        .flatten()
        .is_none()
    {
        return (
            jar.remove(expired_two_factor_cookie()),
            Redirect::to("/auth/login"),
        )
            .into_response();
    }
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    (
        jar,
        Html(render_two_factor(
            query.return_to.as_deref(),
            None,
            &csrf_token,
        )),
    )
        .into_response()
}

async fn two_factor_submit<S: AuthStore>(
    state: State<AppState<S>>,
    jar: CookieJar,
    headers: HeaderMap,
    peer: Peer,
    request: Request,
) -> Response {
    if is_json_content(&headers) {
        match Json::<TwoFactorJson>::from_request(request, &state.0).await {
            Ok(Json(body)) => two_factor_submit_json(state, jar, headers, peer, body).await,
            Err(rejection) => rejection.into_response(),
        }
    } else {
        match Form::<TwoFactorForm>::from_request(request, &state.0).await {
            Ok(Form(form)) => two_factor_submit_form(state, jar, headers, peer, form).await,
            Err(rejection) => rejection.into_response(),
        }
    }
}

async fn two_factor_submit_form<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    headers: HeaderMap,
    peer: Peer,
    form: TwoFactorForm,
) -> Response {
    let (jar, _csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    if !has_valid_csrf(&jar, Some(form.csrf_token.as_str()), None) {
        return (StatusCode::FORBIDDEN, "invalid CSRF token").into_response();
    }
    let Some(challenge) = jar.get(TWO_FACTOR_COOKIE).map(Cookie::value) else {
        return Redirect::to("/auth/login").into_response();
    };
    let challenge_hash = token_hash(challenge);
    let Some(account_id) = state
        .store
        .challenge_account(&challenge_hash)
        .await
        .ok()
        .flatten()
    else {
        return (
            jar.remove(expired_two_factor_cookie()),
            Redirect::to("/auth/login"),
        )
            .into_response();
    };
    let Some(totp_state) = state
        .store
        .totp_state(&account_id)
        .await
        .ok()
        .flatten()
        .filter(|state| state.confirmed)
    else {
        return (
            jar.remove(expired_two_factor_cookie()),
            Redirect::to("/auth/login"),
        )
            .into_response();
    };

    let step = totp::step_at(Utc::now().timestamp());
    let accepted = match totp::verify(
        &totp_state.secret,
        &form.code,
        step,
        totp_state.last_used_step,
    ) {
        // The step is recorded in the same UPDATE that admits it, so a replay in the same
        // window loses the race rather than issuing a second session.
        Some(step) => state
            .store
            .advance_totp_step(&account_id, step)
            .await
            .unwrap_or(false),
        None => state
            .store
            .consume_recovery_code(&account_id, &totp::recovery_code_hash(&form.code))
            .await
            .unwrap_or(false),
    };
    if !accepted {
        return refuse_two_factor(&state, jar, form.return_to.as_deref(), &challenge_hash).await;
    }

    // Only the request that removes the challenge may issue the session: a concurrent
    // request that saw the same challenge row fails here.
    if !state
        .store
        .delete_2fa_challenge(&challenge_hash)
        .await
        .unwrap_or(false)
    {
        return (
            jar.remove(expired_two_factor_cookie()),
            Redirect::to("/auth/login"),
        )
            .into_response();
    }
    let Ok(cookie) = issue_session(&state, &account_id, &headers, peer, true).await else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "session could not be stored",
        )
            .into_response();
    };
    let rotated_csrf = csrf_cookie(opaque_token(), state.config.secure_cookies);
    let target = safe_return_to(form.return_to.as_deref()).unwrap_or("/");
    (
        jar.add(cookie)
            .add(rotated_csrf)
            .remove(expired_two_factor_cookie()),
        Redirect::to(target),
    )
        .into_response()
}

/// Answers a live sign-in challenge for a JSON client and issues the session cookie.
///
/// A wrong code reports the remaining budget in the body and keeps the challenge cookie,
/// because that cookie is what the next attempt spends; a browser sees the same rule
/// through the re-rendered form.
async fn two_factor_submit_json<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    headers: HeaderMap,
    peer: Peer,
    body: TwoFactorJson,
) -> Response {
    let (jar, _csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    if !has_valid_csrf(&jar, Some(body.csrf_token.as_str()), None) {
        return json_error(StatusCode::FORBIDDEN, "invalid_csrf_token");
    }
    let Some(challenge) = jar.get(TWO_FACTOR_COOKIE).map(Cookie::value) else {
        return json_error(StatusCode::UNAUTHORIZED, "challenge_expired");
    };
    let challenge_hash = token_hash(challenge);
    let Some(account_id) = state
        .store
        .challenge_account(&challenge_hash)
        .await
        .ok()
        .flatten()
    else {
        return (
            jar.remove(expired_two_factor_cookie()),
            json_error(StatusCode::UNAUTHORIZED, "challenge_expired"),
        )
            .into_response();
    };
    let Some(totp_state) = state
        .store
        .totp_state(&account_id)
        .await
        .ok()
        .flatten()
        .filter(|state| state.confirmed)
    else {
        return (
            jar.remove(expired_two_factor_cookie()),
            json_error(StatusCode::UNAUTHORIZED, "challenge_expired"),
        )
            .into_response();
    };
    let code = body.code.as_deref().unwrap_or_default();
    let step = totp::step_at(Utc::now().timestamp());
    let accepted = match totp::verify(&totp_state.secret, code, step, totp_state.last_used_step) {
        Some(step) => state
            .store
            .advance_totp_step(&account_id, step)
            .await
            .unwrap_or(false),
        None => state
            .store
            .consume_recovery_code(&account_id, &totp::recovery_code_hash(code))
            .await
            .unwrap_or(false),
    };
    if !accepted {
        return refuse_challenge_json(&state, jar, &challenge_hash).await;
    }
    if !state
        .store
        .delete_2fa_challenge(&challenge_hash)
        .await
        .unwrap_or(false)
    {
        return (
            jar.remove(expired_two_factor_cookie()),
            json_error(StatusCode::UNAUTHORIZED, "challenge_expired"),
        )
            .into_response();
    }
    let Ok(cookie) = issue_session(&state, &account_id, &headers, peer, true).await else {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "session_could_not_be_stored",
        );
    };
    let rotated_csrf = csrf_cookie(opaque_token(), state.config.secure_cookies);
    (
        jar.add(cookie)
            .add(rotated_csrf)
            .remove(expired_two_factor_cookie()),
        Json(serde_json::json!({ "ok": true })),
    )
        .into_response()
}

/// Spends one attempt and answers 401 with the remaining budget, or `challenge_expired`
/// once the row is gone (which also clears the cookie that would otherwise point at it).
async fn refuse_challenge_json<S: AuthStore>(
    state: &AppState<S>,
    jar: CookieJar,
    challenge_hash: &str,
) -> Response {
    let survives = state
        .store
        .record_failed_2fa_attempt(challenge_hash, CHALLENGE_ATTEMPTS)
        .await
        .unwrap_or(false);
    if !survives {
        return (
            jar.remove(expired_two_factor_cookie()),
            json_error(StatusCode::UNAUTHORIZED, "challenge_expired"),
        )
            .into_response();
    }
    let attempts_remaining = state
        .store
        .challenge_attempts(challenge_hash)
        .await
        .ok()
        .flatten()
        .map(attempts_left);
    (
        jar,
        (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({
                "error": "invalid_code",
                "attempts_remaining": attempts_remaining,
            })),
        )
            .into_response(),
    )
        .into_response()
}

/// Answers a wrong code while spending one of the challenge's attempts.
///
/// The count and the decision to burn the row happen under one row lock, so parallel
/// guesses cannot each read the same count and exceed the limit. Once the row is gone the
/// next answer needs a fresh password, which is the only thing that mints a new challenge.
async fn refuse_two_factor<S: AuthStore>(
    state: &AppState<S>,
    jar: CookieJar,
    return_to: Option<&str>,
    challenge_hash: &str,
) -> Response {
    let survives = state
        .store
        .record_failed_2fa_attempt(challenge_hash, CHALLENGE_ATTEMPTS)
        .await
        .unwrap_or(false);
    if !survives {
        return (
            jar.remove(expired_two_factor_cookie()),
            Redirect::to("/auth/login"),
        )
            .into_response();
    }
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    (
        jar,
        Html(render_two_factor(
            return_to,
            Some("That code did not work. Try the next one, or a recovery code."),
            &csrf_token,
        )),
    )
        .into_response()
}

async fn enrol_page<S: AuthStore>(State(state): State<AppState<S>>, jar: CookieJar) -> Response {
    let Some(account) = current_account(&state, &jar).await else {
        return Redirect::to(&with_return("/auth/login", Some("/auth/2fa/enroll"))).into_response();
    };
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    let totp_state = state
        .store
        .totp_state(&account.account_id)
        .await
        .ok()
        .flatten();
    if totp_state.as_ref().is_some_and(|state| state.confirmed) {
        return (jar, Html(render_enrolled(&csrf_token, None))).into_response();
    }
    // Reuse an unfinished secret: reloading the page must not silently invalidate the
    // QR the user already scanned.
    let secret = if let Some(state) = totp_state {
        state.secret
    } else {
        let secret = totp::generate_secret();
        if state
            .store
            .start_totp_enrolment(&account.account_id, &secret)
            .await
            .is_err()
        {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "enrolment could not be stored",
            )
                .into_response();
        }
        secret
    };
    let uri = totp::provisioning_uri(&state.config.domain, &account.username, &secret);
    (
        jar,
        Html(render_enrolment(
            &account.username,
            &secret,
            &uri,
            None,
            &csrf_token,
        )),
    )
        .into_response()
}

async fn enrol_submit<S: AuthStore>(
    state: State<AppState<S>>,
    jar: CookieJar,
    headers: HeaderMap,
    request: Request,
) -> Response {
    if is_json_content(&headers) {
        match Json::<TwoFactorJson>::from_request(request, &state.0).await {
            Ok(Json(body)) => enrol_submit_json(state, jar, body).await,
            Err(rejection) => rejection.into_response(),
        }
    } else {
        match Form::<TwoFactorForm>::from_request(request, &state.0).await {
            Ok(Form(form)) => enrol_submit_form(state, jar, form).await,
            Err(rejection) => rejection.into_response(),
        }
    }
}

/// Starts an enrolment and, when a `code` is present, confirms the secret that a previous
/// call returned. Confirmation is still the moment the factor starts gating logins, so the
/// JSON surface adds a representation, not a state.
async fn enrol_submit_json<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    body: TwoFactorJson,
) -> Response {
    let Some(account) = current_account(&state, &jar).await else {
        return json_error(StatusCode::UNAUTHORIZED, "unauthorized");
    };
    let (jar, _csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    if !has_valid_csrf(&jar, Some(body.csrf_token.as_str()), None) {
        return json_error(StatusCode::FORBIDDEN, "invalid_csrf_token");
    }
    let totp_state = state
        .store
        .totp_state(&account.account_id)
        .await
        .ok()
        .flatten();
    if totp_state.as_ref().is_some_and(|state| state.confirmed) {
        return json_error(StatusCode::CONFLICT, "two_factor_already_enabled");
    }
    if let Some(code) = body
        .code
        .as_deref()
        .map(str::trim)
        .filter(|code| !code.is_empty())
    {
        let Some(totp_state) = totp_state else {
            return json_error(StatusCode::BAD_REQUEST, "enrolment_not_started");
        };
        return match confirm_enrolment_json(&state, &account, totp_state, code).await {
            Ok(enrolment) => (jar, Json(enrolment)).into_response(),
            Err((status, error)) => json_error(status, error),
        };
    }
    // Reuse an unfinished secret for the same reason the page does: a reload must not
    // invalidate a QR the user already scanned.
    let secret = if let Some(totp_state) = totp_state {
        totp_state.secret
    } else {
        let secret = totp::generate_secret();
        if state
            .store
            .start_totp_enrolment(&account.account_id, &secret)
            .await
            .is_err()
        {
            return json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "enrolment_could_not_be_stored",
            );
        }
        secret
    };
    let otpauth_url = totp::provisioning_uri(&state.config.domain, &account.username, &secret);
    (
        jar,
        Json(EnrolmentJson {
            secret,
            otpauth_url,
            recovery_codes: Vec::new(),
        }),
    )
        .into_response()
}

async fn confirm_enrolment_json<S: AuthStore>(
    state: &AppState<S>,
    account: &SessionAccount,
    totp_state: TotpState,
    code: &str,
) -> Result<EnrolmentJson, (StatusCode, &'static str)> {
    if totp_state.confirmed {
        return Err((StatusCode::CONFLICT, "two_factor_already_enabled"));
    }
    let step = totp::step_at(Utc::now().timestamp());
    let Some(step) = totp::verify(&totp_state.secret, code, step, None) else {
        return Err((StatusCode::BAD_REQUEST, "invalid_code"));
    };
    let codes: Vec<String> = (0..totp::RECOVERY_CODES)
        .map(|_| totp::generate_recovery_code())
        .collect();
    let hashes: Vec<String> = codes
        .iter()
        .map(|code| totp::recovery_code_hash(code))
        .collect();
    if state
        .store
        .confirm_totp(&account.account_id, step, &hashes)
        .await
        .is_err()
    {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "enrolment_could_not_be_confirmed",
        ));
    }
    let otpauth_url =
        totp::provisioning_uri(&state.config.domain, &account.username, &totp_state.secret);
    Ok(EnrolmentJson {
        secret: totp_state.secret,
        otpauth_url,
        recovery_codes: codes,
    })
}

async fn enable_json<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    Json(body): Json<TwoFactorJson>,
) -> Response {
    let Some(account) = current_account(&state, &jar).await else {
        return json_error(StatusCode::UNAUTHORIZED, "unauthorized");
    };
    let (jar, _csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    if !has_valid_csrf(&jar, Some(body.csrf_token.as_str()), None) {
        return json_error(StatusCode::FORBIDDEN, "invalid_csrf_token");
    }
    let Some(totp_state) = state
        .store
        .totp_state(&account.account_id)
        .await
        .ok()
        .flatten()
    else {
        return json_error(StatusCode::BAD_REQUEST, "enrolment_not_started");
    };
    let Some(code) = body
        .code
        .as_deref()
        .map(str::trim)
        .filter(|code| !code.is_empty())
    else {
        return json_error(StatusCode::BAD_REQUEST, "missing_code");
    };
    match confirm_enrolment_json(&state, &account, totp_state, code).await {
        Ok(enrolment) => (jar, Json(enrolment)).into_response(),
        Err((status, error)) => json_error(status, error),
    }
}

async fn disable_entry<S: AuthStore>(
    state: State<AppState<S>>,
    jar: CookieJar,
    headers: HeaderMap,
    request: Request,
) -> Response {
    if is_json_content(&headers) {
        match Json::<TwoFactorJson>::from_request(request, &state.0).await {
            Ok(Json(body)) => disable_json(state, jar, Json(body)).await,
            Err(rejection) => rejection.into_response(),
        }
    } else {
        match Form::<TwoFactorForm>::from_request(request, &state.0).await {
            Ok(Form(form)) => disable_form(state, jar, form).await,
            Err(rejection) => rejection.into_response(),
        }
    }
}

async fn disable_form<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    form: TwoFactorForm,
) -> Response {
    let Some(account) = current_account(&state, &jar).await else {
        return Redirect::to(&with_return("/auth/login", Some("/auth/2fa/enroll"))).into_response();
    };
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    if !has_valid_csrf(&jar, Some(form.csrf_token.as_str()), None) {
        return (StatusCode::FORBIDDEN, "invalid CSRF token").into_response();
    }
    let Some(totp_state) = state
        .store
        .totp_state(&account.account_id)
        .await
        .ok()
        .flatten()
        .filter(|state| state.confirmed)
    else {
        return Redirect::to("/auth/account?notice=two_factor_disabled").into_response();
    };
    let code = form.code.trim();
    if code.is_empty() {
        return (
            jar,
            (
                StatusCode::BAD_REQUEST,
                Html(render_enrolled(
                    &csrf_token,
                    Some("Enter a code from your authenticator app or a recovery code."),
                )),
            ),
        )
            .into_response();
    }
    match spend_factor_attempt(&state, &account.account_id, &totp_state, code, true).await {
        FactorCodeAttempt::Accepted => {}
        FactorCodeAttempt::Wrong => {
            return (
                jar,
                (
                    StatusCode::BAD_REQUEST,
                    Html(render_enrolled(
                        &csrf_token,
                        Some("That code did not match. Try again, or use a recovery code."),
                    )),
                ),
            )
                .into_response();
        }
        FactorCodeAttempt::Locked(locked_until) => return too_many_codes(locked_until),
        FactorCodeAttempt::Unavailable => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "attempt budget unavailable",
            )
                .into_response();
        }
    }
    if state.store.disable_totp(&account.account_id).await.is_err() {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "two-factor could not be disabled",
        )
            .into_response();
    }
    (
        jar,
        Redirect::to("/auth/account?notice=two_factor_disabled"),
    )
        .into_response()
}

/// Disables the factor after a current TOTP code or an unused recovery code.
///
/// The account-scoped attempt budget (five misses, then a fifteen-minute lock) is what
/// stops a stolen session from looping over a six-digit code; the sign-in budget cannot
/// cover this caller, who has no challenge row. A lock also has to hold against the
/// enrolment route, which refuses to start while a confirmed factor exists.
async fn disable_json<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    Json(body): Json<TwoFactorJson>,
) -> Response {
    let Some(account) = current_account(&state, &jar).await else {
        return json_error(StatusCode::UNAUTHORIZED, "unauthorized");
    };
    let (jar, _csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    if !has_valid_csrf(&jar, Some(body.csrf_token.as_str()), None) {
        return json_error(StatusCode::FORBIDDEN, "invalid_csrf_token");
    }
    let Some(totp_state) = state
        .store
        .totp_state(&account.account_id)
        .await
        .ok()
        .flatten()
        .filter(|state| state.confirmed)
    else {
        return json_error(StatusCode::CONFLICT, "two_factor_not_enabled");
    };
    let Some(code) = body
        .code
        .as_deref()
        .map(str::trim)
        .filter(|code| !code.is_empty())
    else {
        return json_error(StatusCode::BAD_REQUEST, "missing_code");
    };
    // The attempt is reserved before the code is looked at, under a row lock, so a
    // correct code cannot end a lock early and concurrent wrong codes take different
    // numbers.
    match spend_factor_attempt(&state, &account.account_id, &totp_state, code, true).await {
        FactorCodeAttempt::Accepted => {}
        FactorCodeAttempt::Wrong => return json_error(StatusCode::BAD_REQUEST, "invalid_code"),
        FactorCodeAttempt::Locked(locked_until) => return too_many_codes(locked_until),
        FactorCodeAttempt::Unavailable => {
            return json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "attempt_budget_unavailable",
            );
        }
    }
    if state.store.disable_totp(&account.account_id).await.is_err() {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "two_factor_could_not_be_disabled",
        );
    }
    (
        jar,
        Json(TwoFactorStateJson {
            enabled: false,
            recovery_codes_remaining: 0,
            attempts_remaining: None,
        }),
    )
        .into_response()
}

/// The outcome of spending one account-scoped attempt at proving the second factor.
enum FactorCodeAttempt {
    Accepted,
    Wrong,
    Locked(DateTime<Utc>),
    Unavailable,
}

/// Reserves one attempt from the account-scoped budget, then checks `code`.
///
/// The attempt is counted before the code is looked at, under a row lock, so a request
/// that finds the budget spent cannot keep guessing and concurrent guesses take
/// different numbers. `allow_recovery` lets disabling accept an unused recovery code;
/// regenerating only accepts an authenticator code because it is replacing that set.
async fn spend_factor_attempt<S: AuthStore>(
    state: &AppState<S>,
    account_id: &str,
    totp_state: &TotpState,
    code: &str,
    allow_recovery: bool,
) -> FactorCodeAttempt {
    let Ok(locked_until) = state
        .store
        .begin_2fa_disable_attempt(account_id, DISABLE_ATTEMPTS, DISABLE_LOCK_MINUTES)
        .await
    else {
        return FactorCodeAttempt::Unavailable;
    };
    if let Some(locked_until) = locked_until {
        return FactorCodeAttempt::Locked(locked_until);
    }
    let step = totp::step_at(Utc::now().timestamp());
    let accepted = match totp::verify(&totp_state.secret, code, step, totp_state.last_used_step) {
        Some(step) => state
            .store
            .advance_totp_step(account_id, step)
            .await
            .unwrap_or(false),
        None if allow_recovery => state
            .store
            .consume_recovery_code(account_id, &totp::recovery_code_hash(code))
            .await
            .unwrap_or(false),
        None => false,
    };
    if accepted {
        return FactorCodeAttempt::Accepted;
    }
    // A miss ends the run. The fifth miss starts the lock and answers 429; earlier
    // misses are a plain refusal.
    match state
        .store
        .record_failed_2fa_disable(account_id, DISABLE_ATTEMPTS, DISABLE_LOCK_MINUTES)
        .await
    {
        Ok(Some(locked_until)) => FactorCodeAttempt::Locked(locked_until),
        Ok(None) | Err(_) => FactorCodeAttempt::Wrong,
    }
}

/// A refusal that says the window, not the counter: the exact count is a progress meter
/// for an attacker, while the deadline is what a legitimate client needs to back off.
fn too_many_codes(locked_until: DateTime<Utc>) -> Response {
    let retry_after = (locked_until - Utc::now()).num_seconds().max(1);
    (
        StatusCode::TOO_MANY_REQUESTS,
        [(header::RETRY_AFTER, retry_after.to_string())],
        Json(serde_json::json!({
            "error": "too_many_codes",
            "message": format!(
                "Too many codes tried. Try again in {DISABLE_LOCK_MINUTES} minutes."
            ),
        })),
    )
        .into_response()
}

async fn enrol_submit_form<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    form: TwoFactorForm,
) -> Response {
    let Some(account) = current_account(&state, &jar).await else {
        return Redirect::to(&with_return("/auth/login", Some("/auth/2fa/enroll"))).into_response();
    };
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    if !has_valid_csrf(&jar, Some(form.csrf_token.as_str()), None) {
        return (StatusCode::FORBIDDEN, "invalid CSRF token").into_response();
    }
    let Some(totp_state) = state
        .store
        .totp_state(&account.account_id)
        .await
        .ok()
        .flatten()
    else {
        return Redirect::to("/auth/2fa/enroll").into_response();
    };
    if totp_state.confirmed {
        return (jar, Html(render_enrolled(&csrf_token, None))).into_response();
    }
    let step = totp::step_at(Utc::now().timestamp());
    let Some(step) = totp::verify(&totp_state.secret, &form.code, step, None) else {
        let uri =
            totp::provisioning_uri(&state.config.domain, &account.username, &totp_state.secret);
        return (
            jar,
            Html(render_enrolment(
                &account.username,
                &totp_state.secret,
                &uri,
                Some("That code did not match. Check the app's clock and try again."),
                &csrf_token,
            )),
        )
            .into_response();
    };
    let codes: Vec<String> = (0..totp::RECOVERY_CODES)
        .map(|_| totp::generate_recovery_code())
        .collect();
    let hashes: Vec<String> = codes
        .iter()
        .map(|code| totp::recovery_code_hash(code))
        .collect();
    if state
        .store
        .confirm_totp(&account.account_id, step, &hashes)
        .await
        .is_err()
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "enrolment could not be confirmed",
        )
            .into_response();
    }
    (jar, Html(render_recovery_codes(&codes))).into_response()
}

async fn regenerate_recovery<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    Form(form): Form<TwoFactorForm>,
) -> Response {
    let Some(account) = current_account(&state, &jar).await else {
        return Redirect::to(&with_return("/auth/login", Some("/auth/2fa/enroll"))).into_response();
    };
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    if !has_valid_csrf(&jar, Some(form.csrf_token.as_str()), None) {
        return (StatusCode::FORBIDDEN, "invalid CSRF token").into_response();
    }
    let Some(totp_state) = state
        .store
        .totp_state(&account.account_id)
        .await
        .ok()
        .flatten()
        .filter(|state| state.confirmed)
    else {
        return Redirect::to("/auth/2fa/enroll").into_response();
    };
    // Regenerating needs a fresh proof from the caller for the same reason disabling
    // does: a stolen session must not mint a new recovery set. The two routes share the
    // account's attempt budget so guesses on one count against the other.
    let code = form.code.trim();
    if code.is_empty() {
        return (
            jar,
            (
                StatusCode::BAD_REQUEST,
                Html(render_enrolled(
                    &csrf_token,
                    Some("Enter the code from your authenticator app."),
                )),
            ),
        )
            .into_response();
    }
    match spend_factor_attempt(&state, &account.account_id, &totp_state, code, false).await {
        FactorCodeAttempt::Accepted => {}
        FactorCodeAttempt::Wrong => {
            return (
                jar,
                (
                    StatusCode::BAD_REQUEST,
                    Html(render_enrolled(
                        &csrf_token,
                        Some("That code did not match. Check the app's clock and try again."),
                    )),
                ),
            )
                .into_response();
        }
        FactorCodeAttempt::Locked(locked_until) => return too_many_codes(locked_until),
        FactorCodeAttempt::Unavailable => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "attempt budget unavailable",
            )
                .into_response();
        }
    }
    let codes: Vec<String> = (0..totp::RECOVERY_CODES)
        .map(|_| totp::generate_recovery_code())
        .collect();
    let hashes: Vec<String> = codes
        .iter()
        .map(|code| totp::recovery_code_hash(code))
        .collect();
    // The delete and the insert share a transaction, so the old set stops working at the
    // same moment the new one appears.
    if state
        .store
        .replace_recovery_codes(&account.account_id, &hashes)
        .await
        .is_err()
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "recovery codes could not be replaced",
        )
            .into_response();
    }
    (jar, Html(render_recovery_codes(&codes))).into_response()
}

#[derive(Debug, Deserialize)]
struct AccountQuery {
    notice: Option<String>,
    account: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ChangePasswordForm {
    current_password: String,
    password: String,
    password_confirmation: String,
    #[serde(default)]
    csrf_token: String,
}

fn local_username_hint(hint: &str) -> &str {
    let trimmed = hint.trim().trim_start_matches('@');
    trimmed.split('@').next().unwrap_or(trimmed)
}

async fn load_account_view_data<S: AuthStore>(
    state: &AppState<S>,
    account: &SessionAccount,
) -> (AccountOverview, bool, u32) {
    let overview = state
        .store
        .account_overview(&account.account_id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| AccountOverview {
            account_id: account.account_id.clone(),
            username: account.username.clone(),
            display_name: account.display_name.clone(),
            email: None,
            confirmed: false,
            admin: account.admin,
        });
    let two_factor_enabled = state
        .store
        .totp_state(&account.account_id)
        .await
        .ok()
        .flatten()
        .is_some_and(|totp| totp.confirmed);
    let recovery_codes_remaining = if two_factor_enabled {
        state
            .store
            .unspent_recovery_codes(&account.account_id)
            .await
            .unwrap_or(0)
    } else {
        0
    };
    (overview, two_factor_enabled, recovery_codes_remaining)
}

#[derive(Debug, Deserialize)]
struct VerifySessionForm {
    #[serde(default)]
    current_password: String,
    #[serde(default)]
    code: String,
    #[serde(default)]
    csrf_token: String,
}

async fn account_page<S: AuthStore>(
    State(state): State<AppState<S>>,
    Query(query): Query<AccountQuery>,
    jar: CookieJar,
) -> Response {
    let Some(account) = current_account(&state, &jar).await else {
        return Redirect::to(&with_return("/auth/login", Some("/auth/account"))).into_response();
    };
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    let (overview, two_factor_enabled, recovery_codes_remaining) =
        load_account_view_data(&state, &account).await;
    let notice = match query.notice.as_deref() {
        Some("password_changed") => Some("Password updated."),
        Some("two_factor_disabled") => Some("Two-factor authentication turned off."),
        Some("session_verified") => Some("This session is now confirmed."),
        _ => None,
    };
    let account_mismatch = query.account.as_deref().and_then(|hint| {
        let expected = local_username_hint(hint);
        (!expected.is_empty() && !overview.username.eq_ignore_ascii_case(expected))
            .then_some(expected)
    });
    let current_quarantined = security::is_quarantined(
        account.suspicious,
        account.verified_at,
        account.created_at,
        Utc::now(),
    );
    let suspicious_reason = current_quarantined
        .then_some(account.suspicious_reason.as_deref())
        .flatten();
    let other_suspicious = match jar.get(SESSION_COOKIE).map(Cookie::value) {
        Some(cookie) => state
            .store
            .has_other_suspicious_session(&account.account_id, &token_hash(cookie))
            .await
            .unwrap_or(false),
        None => false,
    };
    (
        jar,
        Html(render_account(AccountView {
            domain: &state.config.domain,
            overview: &overview,
            two_factor_enabled,
            recovery_codes_remaining,
            notice,
            error: None,
            account_mismatch,
            current_quarantined,
            suspicious_reason,
            other_suspicious,
            csrf_token: &csrf_token,
        })),
    )
        .into_response()
}

async fn verify_session_submit<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    Form(form): Form<VerifySessionForm>,
) -> Response {
    let Some(account) = current_account(&state, &jar).await else {
        return Redirect::to(&with_return("/auth/login", Some("/auth/account"))).into_response();
    };
    if !has_valid_csrf(&jar, Some(form.csrf_token.as_str()), None) {
        return (StatusCode::FORBIDDEN, "invalid CSRF token").into_response();
    }
    let Some(cookie_value) = jar
        .get(SESSION_COOKIE)
        .map(Cookie::value)
        .map(str::to_owned)
    else {
        return Redirect::to(&with_return("/auth/login", Some("/auth/account"))).into_response();
    };
    let credential = state
        .store
        .credential_by_account(&account.account_id)
        .await
        .ok()
        .flatten();
    let totp = state
        .store
        .totp_state(&account.account_id)
        .await
        .ok()
        .flatten()
        .filter(|totp| totp.confirmed);

    if credential.is_none() && totp.is_none() {
        return render_account_error(
            &state,
            jar,
            &account,
            "No password or authenticator is configured to confirm this session.",
        )
        .await;
    }
    if credential.is_some() && !verify_login_password(credential.as_ref(), &form.current_password) {
        return render_account_error(&state, jar, &account, "Your current password is incorrect.")
            .await;
    }
    if let Some(totp_state) = totp.as_ref() {
        let code = form.code.trim();
        if code.is_empty() {
            return render_account_error(
                &state,
                jar,
                &account,
                "Enter a code from your authenticator app or a recovery code.",
            )
            .await;
        }
        match spend_factor_attempt(&state, &account.account_id, totp_state, code, true).await {
            FactorCodeAttempt::Accepted => {}
            FactorCodeAttempt::Wrong => {
                return render_account_error(
                    &state,
                    jar,
                    &account,
                    "That authenticator or recovery code did not match.",
                )
                .await;
            }
            FactorCodeAttempt::Locked(locked_until) => return too_many_codes(locked_until),
            FactorCodeAttempt::Unavailable => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "attempt budget unavailable",
                )
                    .into_response();
            }
        }
    }
    if state
        .store
        .verify_session(&token_hash(&cookie_value), &account.account_id)
        .await
        .is_err()
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "session could not be verified",
        )
            .into_response();
    }
    let rotated_csrf = csrf_cookie(opaque_token(), state.config.secure_cookies);
    (
        jar.add(rotated_csrf),
        Redirect::to("/auth/account?notice=session_verified"),
    )
        .into_response()
}

async fn render_account_error<S: AuthStore>(
    state: &AppState<S>,
    jar: CookieJar,
    account: &SessionAccount,
    message: &str,
) -> Response {
    let (jar, csrf_token) = ensure_csrf(jar, None, state.config.secure_cookies);
    let (overview, two_factor_enabled, recovery_codes_remaining) =
        load_account_view_data(state, account).await;
    let current_quarantined = security::is_quarantined(
        account.suspicious,
        account.verified_at,
        account.created_at,
        Utc::now(),
    );
    let suspicious_reason = current_quarantined
        .then_some(account.suspicious_reason.as_deref())
        .flatten();
    let other_suspicious = match jar.get(SESSION_COOKIE).map(Cookie::value) {
        Some(cookie) => state
            .store
            .has_other_suspicious_session(&account.account_id, &token_hash(cookie))
            .await
            .unwrap_or(false),
        None => false,
    };
    (
        jar,
        (
            StatusCode::BAD_REQUEST,
            Html(render_account(AccountView {
                domain: &state.config.domain,
                overview: &overview,
                two_factor_enabled,
                recovery_codes_remaining,
                notice: None,
                error: Some(message),
                account_mismatch: None,
                current_quarantined,
                suspicious_reason,
                other_suspicious,
                csrf_token: &csrf_token,
            })),
        ),
    )
        .into_response()
}

async fn change_password_submit<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    Form(form): Form<ChangePasswordForm>,
) -> Response {
    let Some(account) = current_account(&state, &jar).await else {
        return Redirect::to(&with_return("/auth/login", Some("/auth/account"))).into_response();
    };
    if !has_valid_csrf(&jar, Some(form.csrf_token.as_str()), None) {
        return (StatusCode::FORBIDDEN, "invalid CSRF token").into_response();
    }
    let credential = state
        .store
        .credential_by_account(&account.account_id)
        .await
        .ok()
        .flatten();
    if !verify_login_password(credential.as_ref(), &form.current_password) {
        return render_account_error(&state, jar, &account, "Your current password is incorrect.")
            .await;
    }
    if let Err(message) = validated_password(&form.password, &form.password_confirmation) {
        return render_account_error(&state, jar, &account, message).await;
    }
    let Ok(password_hash) = hash_password(&form.password) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "password could not be hashed",
        )
            .into_response();
    };
    if state
        .store
        .update_password(&account.account_id, &password_hash)
        .await
        .is_err()
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "password could not be updated",
        )
            .into_response();
    }
    let rotated_csrf = csrf_cookie(opaque_token(), state.config.secure_cookies);
    (
        jar.add(rotated_csrf),
        Redirect::to("/auth/account?notice=password_changed"),
    )
        .into_response()
}

struct AccountView<'a> {
    domain: &'a str,
    overview: &'a AccountOverview,
    two_factor_enabled: bool,
    recovery_codes_remaining: u32,
    notice: Option<&'a str>,
    error: Option<&'a str>,
    account_mismatch: Option<&'a str>,
    current_quarantined: bool,
    suspicious_reason: Option<&'a str>,
    other_suspicious: bool,
    csrf_token: &'a str,
}

#[expect(
    clippy::too_many_lines,
    clippy::needless_pass_by_value,
    reason = "renders the full account security form from a borrowed AccountView"
)]
fn render_account(view: AccountView<'_>) -> String {
    let handle = format!("@{}@{}", view.overview.username, view.domain);
    let email_line = match &view.overview.email {
        Some(email) if view.overview.confirmed => format!("{email} (confirmed)"),
        Some(email) => format!("{email} (unconfirmed)"),
        None => "No password login configured for this account.".to_owned(),
    };
    let has_password = view.overview.email.is_some();
    let admin = view.overview.admin;
    let notice = view.notice.map(str::to_owned);
    let error = view.error.map(str::to_owned);
    let mismatch = view.account_mismatch.map(|expected| {
        format!(
            "You asked for @{expected}, but this browser is signed in as @{}.",
            view.overview.username
        )
    });
    let switch_href = with_return("/auth/login", Some("/auth/account"));
    let mismatch_switch_href = switch_href.clone();
    let two_factor_summary = if view.two_factor_enabled {
        format!(
            "On ({} recovery codes remaining).",
            view.recovery_codes_remaining
        )
    } else {
        "Off.".to_owned()
    };
    let two_factor_label = if view.two_factor_enabled {
        "Manage two-factor"
    } else {
        "Set up two-factor"
    };
    let csrf_token = view.csrf_token.to_owned();
    let verify_csrf_token = csrf_token.clone();
    let current_quarantined = view.current_quarantined;
    let suspicious_detail = view
        .suspicious_reason
        .map_or("Unrecognized sign-in", security::reason_label)
        .to_owned();
    let other_suspicious = view.other_suspicious;
    let needs_totp = view.two_factor_enabled;
    shell(
        "Account · Nodus",
        Some(("/home".to_owned(), "Back to Nodus".to_owned())),
        view! {
            <h1>"Account"</h1>
            <p class="muted">
                <strong>{handle}</strong>
                {admin.then(|| view! { <span>" · Administrator"</span> })}
            </p>
            <p class="muted">{email_line}</p>
            {current_quarantined.then(|| {
                view! {
                    <section class="alert" role="alert">
                        <p>
                            <strong>"Confirm this session: "</strong>
                            {suspicious_detail}
                            ". Revoking other sessions or apps is temporarily paused from this sign-in for 24 hours."
                        </p>
                        <form method="post" action="/auth/account/verify-session">
                            <input type="hidden" name="csrf_token" value=verify_csrf_token/>
                            {has_password.then(|| {
                                view! {
                                    <div class="field">
                                        <label for="verify_password">"Current password"</label>
                                        <input
                                            id="verify_password"
                                            name="current_password"
                                            type="password"
                                            autocomplete="current-password"
                                            required
                                        />
                                    </div>
                                }
                            })}
                            {needs_totp.then(|| {
                                view! {
                                    <div class="field">
                                        <label for="verify_code">"Authenticator or recovery code"</label>
                                        <input
                                            id="verify_code"
                                            name="code"
                                            autocomplete="one-time-code"
                                            required
                                        />
                                    </div>
                                }
                            })}
                            <button type="submit">"Confirm this session"</button>
                        </form>
                    </section>
                }
            })}
            {other_suspicious.then(|| {
                view! {
                    <div class="alert" role="status">
                        "Another active session came from an unrecognized network or device. "
                        <a href="/settings/sessions">"Review active sessions"</a>
                    </div>
                }
            })}
            {mismatch.map(|message| {
                view! {
                    <div class="alert" role="status">
                        {message}
                        " "
                        <a href=mismatch_switch_href>"Switch account"</a>
                    </div>
                }
            })}
            {notice.map(|message| view! { <p role="status"><strong>{message}</strong></p> })}
            {error.map(|message| view! { <div class="alert" role="alert">{message}</div> })}
            {has_password.then(|| {
                view! {
                    <section>
                        <h2>"Password"</h2>
                        <form method="post" action="/auth/account/password">
                            <input type="hidden" name="csrf_token" value=csrf_token/>
                            <div class="field">
                                <label for="current_password">"Current password"</label>
                                <input
                                    id="current_password"
                                    name="current_password"
                                    type="password"
                                    autocomplete="current-password"
                                    required
                                />
                            </div>
                            <div class="field">
                                <label for="password">"New password"</label>
                                <input
                                    id="password"
                                    name="password"
                                    type="password"
                                    autocomplete="new-password"
                                    minlength="8"
                                    required
                                />
                            </div>
                            <div class="field">
                                <label for="password_confirmation">"Repeat new password"</label>
                                <input
                                    id="password_confirmation"
                                    name="password_confirmation"
                                    type="password"
                                    autocomplete="new-password"
                                    minlength="8"
                                    required
                                />
                            </div>
                            <button type="submit">"Update password"</button>
                        </form>
                        <p class="hint">
                            <a href="/auth/password/reset">"Forgot password?"</a>
                        </p>
                    </section>
                }
            })}
            <section>
                <h2>"Two-factor authentication"</h2>
                <p class="muted">{two_factor_summary}</p>
                <p><a href="/auth/2fa/enroll">{two_factor_label}</a></p>
            </section>
            <section>
                <h2>"Sessions and connected apps"</h2>
                <p><a href="/settings/sessions">"Manage sessions and authorizations in Nodus"</a></p>
            </section>
            <footer>
                <p><a href=switch_href>"Switch account"</a></p>
                <form method="post" action="/auth/logout">
                    <button class="secondary" type="submit">"Sign out"</button>
                </form>
            </footer>
        },
    )
}

fn render_two_factor(return_to: Option<&str>, error: Option<&str>, csrf_token: &str) -> String {
    let return_to = return_to.unwrap_or_default().to_owned();
    let csrf_token = csrf_token.to_owned();
    let error = error.map(str::to_owned);
    shell(
        "Two-factor · Nodus",
        None,
        view! {
            <h1>"Two-factor authentication"</h1>
            <p class="muted">
                "Enter the six-digit code from your authenticator app, or one of your recovery codes."
            </p>
            {error.map(|message| view! { <p class="error">{message}</p> })}
            <form method="post" action="/auth/2fa">
                <input type="hidden" name="return_to" value=return_to/>
                <input type="hidden" name="csrf_token" value=csrf_token/>
                <label for="code">"Code"</label>
                <input id="code" name="code" inputmode="numeric" autocomplete="one-time-code"
                    autofocus required/>
                <div class="actions">
                    <button type="submit">"Continue"</button>
                </div>
            </form>
        },
    )
}

fn render_enrolment(
    username: &str,
    secret: &str,
    uri: &str,
    error: Option<&str>,
    csrf_token: &str,
) -> String {
    let username = username.to_owned();
    let secret = secret.to_owned();
    let uri = uri.to_owned();
    let csrf_token = csrf_token.to_owned();
    let error = error.map(str::to_owned);
    shell(
        "Set up two-factor · Nodus",
        Some(("/auth/account".to_owned(), "Account".to_owned())),
        view! {
            <h1>"Set up two-factor authentication"</h1>
            <p class="muted">
                "Add this secret to your authenticator app, then enter the code it shows. "
                "The factor is not required until you confirm it."
            </p>
            <p>"Account: "<strong>{username}</strong></p>
            <p>"Secret: "<code>{secret}</code></p>
            <p class="muted">"Or open this link on the device with the app:"</p>
            <p><code class="break">{uri}</code></p>
            {error.map(|message| view! { <p class="error">{message}</p> })}
            <form method="post" action="/auth/2fa/enroll">
                <input type="hidden" name="csrf_token" value=csrf_token/>
                <label for="code">"Code from the app"</label>
                <input id="code" name="code" inputmode="numeric" autocomplete="one-time-code"
                    autofocus required/>
                <div class="actions">
                    <button type="submit">"Turn on two-factor"</button>
                </div>
            </form>
            <footer>
                <a href="/settings/two-factor">"Back to Nodus"</a>
            </footer>
        },
    )
}

fn render_enrolled(csrf_token: &str, error: Option<&str>) -> String {
    let recovery_csrf = csrf_token.to_owned();
    let disable_csrf = csrf_token.to_owned();
    let error = error.map(str::to_owned);
    shell(
        "Two-factor · Nodus",
        Some(("/auth/account".to_owned(), "Account".to_owned())),
        view! {
            <h1>"Two-factor authentication is on"</h1>
            <p class="muted">
                "Signing in now asks for a code after your password. Keep the recovery codes "
                "somewhere you can reach without your phone."
            </p>
            {error.map(|message| view! { <div class="alert" role="alert">{message}</div> })}
            <form method="post" action="/auth/2fa/recovery">
                <input type="hidden" name="csrf_token" value=recovery_csrf/>
                <label for="code">"Code from the app"</label>
                <input id="code" name="code" inputmode="numeric" autocomplete="one-time-code"
                    autofocus required/>
                <button type="submit" class="secondary">"Replace recovery codes"</button>
            </form>
            <p class="muted">"Replacing them invalidates every code shown before."</p>
            <footer>
                <form method="post" action="/auth/2fa/disable">
                    <input type="hidden" name="csrf_token" value=disable_csrf/>
                    <label for="disable_code">"Authenticator or recovery code"</label>
                    <input id="disable_code" name="code" autocomplete="one-time-code" required/>
                    <button type="submit" class="secondary">"Disable two-factor"</button>
                </form>
                <p><a href="/settings/two-factor">"Back to Nodus"</a></p>
            </footer>
        },
    )
}

fn render_recovery_codes(codes: &[String]) -> String {
    let codes: Vec<String> = codes.to_vec();
    shell(
        "Recovery codes · Nodus",
        Some(("/auth/account".to_owned(), "Account".to_owned())),
        view! {
            <h1>"Save your recovery codes"</h1>
            <p class="error">
                "These are shown once. Each works one time, in place of an authenticator code."
            </p>
            <ul>
                {codes
                    .into_iter()
                    .map(|code| view! { <li><code>{code}</code></li> })
                    .collect_view()}
            </ul>
            <p><a href="/settings/two-factor">"Back to Nodus"</a></p>
        },
    )
}

fn query_without_param(pairs: &[(String, String)], dropped: &str) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        if key != dropped {
            serializer.append_pair(key, value);
        }
    }
    serializer.finish()
}

#[expect(
    clippy::too_many_lines,
    reason = "one OAuth authorize handler handles login_hint, prompt, and auto-approve"
)]
async fn authorize<S: AuthStore>(
    State(state): State<AppState<S>>,
    RawQuery(query): RawQuery,
    jar: CookieJar,
) -> Response {
    let raw = query.unwrap_or_default();
    let pairs = parse_pairs(&raw);
    let Ok(request) = AuthorizeRequest::parse(&pairs) else {
        return (StatusCode::BAD_REQUEST, "invalid authorization request").into_response();
    };
    let Ok(Some(app)) = state.store.client_app(&request.client_id).await else {
        return (StatusCode::BAD_REQUEST, "unknown client").into_response();
    };
    if !redirect_allowed(&app.redirect_uris, &request.redirect_uri) {
        return (StatusCode::BAD_REQUEST, "redirect_uri is not registered").into_response();
    }
    if request.scopes.is_empty()
        || !request
            .scopes
            .iter()
            .all(|scope| app.scopes.contains(scope))
    {
        return (
            StatusCode::BAD_REQUEST,
            "requested scope is not allowed for this client",
        )
            .into_response();
    }
    if request.prompt.as_deref() == Some("login") {
        let stripped = query_without_param(&pairs, "prompt");
        let return_to = format!("/oauth/authorize?{stripped}");
        return Redirect::to(&with_return("/auth/login", Some(&return_to))).into_response();
    }
    let Some(account) = current_account(&state, &jar).await else {
        let return_to = format!("/oauth/authorize?{raw}");
        return Redirect::to(&with_return("/auth/login", Some(&return_to))).into_response();
    };
    if let Some(hint) = request.login_hint.as_deref() {
        let expected = local_username_hint(hint);
        if !expected.is_empty() && !account.username.eq_ignore_ascii_case(expected) {
            let stripped = query_without_param(&pairs, "login_hint");
            let return_to = format!("/oauth/authorize?{stripped}");
            return Redirect::to(&with_return("/auth/login", Some(&return_to))).into_response();
        }
    }
    if !account.admin && request.scopes.iter().any(|scope| is_admin_scope(scope)) {
        return (
            StatusCode::FORBIDDEN,
            "admin scope requires an administrator account",
        )
            .into_response();
    }
    let first_party = domain::is_first_party_callback(
        &request.redirect_uri,
        &state.config.domain,
        state.config.secure_cookies,
    );
    if first_party
        && !request.scopes.iter().any(|scope| is_admin_scope(scope))
        && request.prompt.as_deref() != Some("consent")
    {
        let code = opaque_token();
        let expires = Utc::now() + Duration::minutes(CODE_MINUTES);
        let quarantined = security::is_quarantined(
            account.suspicious,
            account.verified_at,
            account.created_at,
            Utc::now(),
        );
        let suspicious_reason = quarantined
            .then_some(account.suspicious_reason.as_deref())
            .flatten();
        if state
            .store
            .create_code_with_security(
                &token_hash(&code),
                &app.id,
                &account.account_id,
                &request.redirect_uri,
                &request.scopes,
                &request.code_challenge,
                expires,
                quarantined,
                suspicious_reason,
            )
            .await
            .is_err()
        {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "code could not be stored",
            )
                .into_response();
        }
        return match redirect_with(&request.redirect_uri, &code, request.state.as_deref()) {
            Ok(url) => Redirect::to(&url).into_response(),
            Err(_) => (StatusCode::BAD_REQUEST, "bad redirect_uri").into_response(),
        };
    }
    let session_secret = jar
        .get(SESSION_COOKIE)
        .map(Cookie::value)
        .map(str::to_owned);
    let (jar, csrf_token) =
        ensure_csrf(jar, session_secret.as_deref(), state.config.secure_cookies);
    (
        jar,
        Html(render_consent(
            &app.name,
            &request,
            &account,
            &csrf_token,
            &raw,
        )),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct ConsentForm {
    client_id: String,
    redirect_uri: String,
    scopes: String,
    state: Option<String>,
    code_challenge: String,
    decision: String,
    #[serde(default)]
    csrf_token: String,
}

async fn consent<S: AuthStore>(
    State(state): State<AppState<S>>,
    jar: CookieJar,
    Form(form): Form<ConsentForm>,
) -> Response {
    let Some(account) = current_account(&state, &jar).await else {
        return Redirect::to("/auth/login").into_response();
    };
    let session_secret = jar.get(SESSION_COOKIE).map(Cookie::value);
    if !has_valid_csrf(&jar, Some(form.csrf_token.as_str()), session_secret) {
        return (StatusCode::FORBIDDEN, "invalid CSRF token").into_response();
    }
    let Ok(Some(app)) = state.store.client_app(&form.client_id).await else {
        return (StatusCode::BAD_REQUEST, "unknown client").into_response();
    };
    if !redirect_allowed(&app.redirect_uris, &form.redirect_uri) {
        return (StatusCode::BAD_REQUEST, "redirect_uri is not registered").into_response();
    }
    let scopes: Vec<String> = form.scopes.split_whitespace().map(str::to_owned).collect();
    if scopes.is_empty() || !scopes.iter().all(|scope| app.scopes.contains(scope)) {
        return (
            StatusCode::BAD_REQUEST,
            "requested scope is not allowed for this client",
        )
            .into_response();
    }
    if !account.admin && scopes.iter().any(|scope| is_admin_scope(scope)) {
        return (
            StatusCode::FORBIDDEN,
            "admin scope requires an administrator account",
        )
            .into_response();
    }
    if form.decision != "allow" {
        if !is_safe_redirect_uri(&form.redirect_uri) {
            return (StatusCode::BAD_REQUEST, "bad redirect_uri").into_response();
        }
        let Ok(mut url) = url::Url::parse(&form.redirect_uri) else {
            return (StatusCode::BAD_REQUEST, "bad redirect_uri").into_response();
        };
        url.query_pairs_mut().append_pair("error", "access_denied");
        if let Some(state_val) = form.state.as_deref().filter(|s| !s.is_empty()) {
            url.query_pairs_mut().append_pair("state", state_val);
        }
        return Redirect::to(url.as_str()).into_response();
    }

    let code = opaque_token();
    let expires = Utc::now() + Duration::minutes(CODE_MINUTES);
    let quarantined = security::is_quarantined(
        account.suspicious,
        account.verified_at,
        account.created_at,
        Utc::now(),
    );
    let suspicious_reason = quarantined
        .then_some(account.suspicious_reason.as_deref())
        .flatten();
    if state
        .store
        .create_code_with_security(
            &token_hash(&code),
            &app.id,
            &account.account_id,
            &form.redirect_uri,
            &scopes,
            &form.code_challenge,
            expires,
            quarantined,
            suspicious_reason,
        )
        .await
        .is_err()
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "code could not be stored",
        )
            .into_response();
    }
    match redirect_with(&form.redirect_uri, &code, form.state.as_deref()) {
        Ok(url) => Redirect::to(&url).into_response(),
        Err(_) => (StatusCode::BAD_REQUEST, "bad redirect_uri").into_response(),
    }
}

#[derive(Debug, Deserialize)]
struct TokenForm {
    grant_type: String,
    code: Option<String>,
    redirect_uri: Option<String>,
    client_id: String,
    client_secret: Option<String>,
    code_verifier: Option<String>,
}

#[derive(Debug, Serialize)]
struct TokenResponse {
    access_token: String,
    token_type: &'static str,
    scope: String,
    created_at: i64,
}

async fn token<S: AuthStore>(
    State(state): State<AppState<S>>,
    Form(form): Form<TokenForm>,
) -> Response {
    if form.grant_type != crate::domain::AUTHORIZATION_CODE {
        return oauth_error("unsupported_grant_type");
    }
    let (Some(code), Some(redirect_uri), Some(verifier)) = (
        form.code.as_deref(),
        form.redirect_uri.as_deref(),
        form.code_verifier.as_deref(),
    ) else {
        return oauth_error("invalid_request");
    };
    let Ok(Some(app)) = state.store.client_app(&form.client_id).await else {
        return oauth_error("invalid_client");
    };
    // A public client cannot keep a secret: a browser bundle and a mobile app are both
    // readable by whoever runs them. PKCE is what makes that safe — the verifier proves
    // the same thing the secret would, that whoever redeems the code is whoever started
    // the flow — so the exchange is allowed without one. A secret that *is* presented
    // still has to match, which keeps a leaked confidential client from being replayed.
    if form
        .client_secret
        .as_deref()
        .filter(|value| !value.is_empty())
        .is_some_and(|secret| {
            !constant_time_eq(
                token_hash(secret).as_bytes(),
                app.client_secret_hash.as_bytes(),
            )
        })
    {
        return oauth_error("invalid_client");
    }
    let Ok(Some(stored)) = state.store.consume_code(&token_hash(code)).await else {
        return oauth_error("invalid_grant");
    };
    if stored.app_id != app.id || stored.redirect_uri != redirect_uri {
        return oauth_error("invalid_grant");
    }
    if verify_pkce(verifier, &stored.code_challenge).is_err() {
        return oauth_error("invalid_grant");
    }
    if stored.scopes.is_empty() || !stored.scopes.iter().all(|scope| app.scopes.contains(scope)) {
        return oauth_error("invalid_scope");
    }
    if !stored.account_admin && stored.scopes.iter().any(|scope| is_admin_scope(scope)) {
        return oauth_error("access_denied");
    }
    let access_token = opaque_token();
    if state
        .store
        .issue_token_with_security(
            &token_hash(&access_token),
            &stored.app_id,
            &stored.account_id,
            &stored.scopes,
            stored.suspicious,
            stored.suspicious_reason.as_deref(),
        )
        .await
        .is_err()
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "token could not be stored",
        )
            .into_response();
    }
    Json(TokenResponse {
        access_token,
        token_type: "Bearer",
        scope: stored.scopes.join(" "),
        created_at: Utc::now().timestamp(),
    })
    .into_response()
}

#[derive(Debug, Deserialize)]
struct RevokeForm {
    token: String,
}

async fn revoke<S: AuthStore>(
    State(state): State<AppState<S>>,
    Form(form): Form<RevokeForm>,
) -> StatusCode {
    let _ = state.store.revoke_token(&token_hash(&form.token)).await;
    StatusCode::OK
}

async fn metadata<S: AuthStore>(State(state): State<AppState<S>>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "issuer": state.config.issuer,
        "authorization_endpoint": format!("{}/oauth/authorize", state.config.issuer),
        "token_endpoint": format!("{}/oauth/token", state.config.issuer),
        "revocation_endpoint": format!("{}/oauth/revoke", state.config.issuer),
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["client_secret_post"],
        "scopes_supported": ["read", "write", "follow", "push"]
    }))
}

async fn current_account<S: AuthStore>(
    state: &AppState<S>,
    jar: &CookieJar,
) -> Option<SessionAccount> {
    let cookie = jar.get(SESSION_COOKIE)?;
    state
        .store
        .session_account(&token_hash(cookie.value()))
        .await
        .ok()
        .flatten()
}

fn session_cookie(value: String, expires: chrono::DateTime<Utc>, secure: bool) -> Cookie<'static> {
    let mut cookie = Cookie::new(SESSION_COOKIE, value);
    cookie.set_path("/");
    cookie.set_http_only(true);
    cookie.set_same_site(SameSite::Lax);
    cookie.set_secure(secure);
    cookie.set_expires(
        time::OffsetDateTime::from_unix_timestamp(expires.timestamp())
            .unwrap_or_else(|_| time::OffsetDateTime::now_utc()),
    );
    cookie
}

fn safe_return_to(value: Option<&str>) -> Option<&str> {
    value.filter(|target| target.starts_with('/') && !target.starts_with("//"))
}

fn parse_pairs(raw: &str) -> Vec<(String, String)> {
    url::form_urlencoded::parse(raw.as_bytes())
        .into_owned()
        .collect()
}

fn oauth_error(code: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "error": code })),
    )
        .into_response()
}

#[derive(Debug, Serialize)]
struct SessionJson {
    account_id: String,
    username: String,
    display_name: String,
}

/// The stylesheet the auth pages wear.
///
/// These pages are answered by the backend, not by the client, so they cannot link the
/// client's compiled stylesheet: its name is a content hash. The tokens below are copied
/// from `web/crates/web-shared/style/theme.css`, so the door and the room behind it look
/// like one product — keep them in step when that palette changes.
const STYLES: &str = "\
:root{color-scheme:light dark;\
--sans:ui-sans-serif,system-ui,-apple-system,'Segoe UI',Roboto,'Helvetica Neue',Arial,'Noto Sans',sans-serif;\
--mono:ui-monospace,SFMono-Regular,'SF Mono',Menlo,Consolas,'Liberation Mono',monospace;\
--radius:0.5rem;\
--base-100:oklch(99% 0.003 250);--base-200:oklch(97% 0.004 250);--base-300:oklch(93% 0.006 250);\
--base-content:oklch(28% 0.012 255);--primary:oklch(58% 0.16 258);\
--primary-content:oklch(99% 0.005 258);--error:oklch(60% 0.19 25)}\
@media (prefers-color-scheme:dark){:root{\
--base-100:oklch(22% 0.01 255);--base-200:oklch(19% 0.01 255);--base-300:oklch(16% 0.01 255);\
--base-content:oklch(92% 0.006 255);--primary:oklch(72% 0.13 258);\
--primary-content:oklch(18% 0.02 258);--error:oklch(70% 0.16 25)}}\
*{box-sizing:border-box}\
body{margin:0;min-height:100vh;background:var(--base-200);color:var(--base-content);\
font-family:var(--sans);font-size:1rem;line-height:1.5;-webkit-font-smoothing:antialiased}\
a{color:var(--primary)}\
.top{display:flex;align-items:center;justify-content:space-between;gap:.75rem;\
border-bottom:1px solid var(--base-300);background:var(--base-100);padding:.5rem .75rem}\
.brand{font-weight:600;letter-spacing:-.01em;color:var(--base-content);text-decoration:none}\
.top nav{font-size:.875rem}\
main{width:min(26rem,calc(100vw - 2rem));margin:2rem auto 3rem;padding:1.5rem;\
background:var(--base-100);border:1px solid var(--base-300);border-radius:var(--radius);\
box-shadow:0 1px 2px 0 color-mix(in oklch,#000 8%,transparent)}\
h1{font-size:1.25rem;font-weight:600;letter-spacing:-.01em;margin:0 0 .25rem}\
p{margin:0 0 .75rem;font-size:.875rem}\
p.muted,.muted{color:color-mix(in oklch,var(--base-content) 65%,transparent)}\
.field{margin:0 0 .75rem}\
label{display:block;margin:0 0 .25rem;font-size:.875rem}\
.hint{margin:.25rem 0 0;font-size:.75rem;color:color-mix(in oklch,var(--base-content) 60%,transparent)}\
input{width:100%;padding:.5rem .625rem;font:inherit;font-size:.9375rem;color:var(--base-content);\
background:var(--base-100);border:1px solid var(--base-300);border-radius:var(--radius)}\
input:focus-visible{outline:2px solid var(--primary);outline-offset:1px}\
button{display:block;width:100%;padding:.55rem .75rem;font:inherit;font-size:.9375rem;\
font-weight:600;color:var(--primary-content);background:var(--primary);border:1px solid transparent;\
border-radius:var(--radius);cursor:pointer}\
button:hover{background:color-mix(in oklch,var(--primary) 88%,var(--base-content))}\
button:focus-visible{outline:2px solid var(--primary);outline-offset:2px}\
button.secondary{color:var(--base-content);background:var(--base-200);border-color:var(--base-300)}\
button.secondary:hover{background:var(--base-300)}\
.actions{display:flex;gap:.5rem}.actions button{flex:1}\
.alert{margin:0 0 .75rem;padding:.5rem .75rem;font-size:.875rem;color:var(--error);\
background:color-mix(in oklch,var(--error) 12%,transparent);\
border:1px solid color-mix(in oklch,var(--error) 35%,transparent);border-radius:var(--radius)}\
.scopes{list-style:none;margin:0 0 .75rem;padding:0;display:flex;flex-direction:column;gap:.375rem}\
.scopes li{display:flex;gap:.5rem;align-items:baseline;padding:.375rem .5rem;font-size:.8125rem;\
border:1px solid var(--base-300);border-radius:var(--radius);background:var(--base-200)}\
.scopes code{font-family:var(--mono);font-size:.8125rem;font-weight:600}\
.scopes span{color:color-mix(in oklch,var(--base-content) 70%,transparent)}\
footer{margin:1.25rem 0 0;padding:.875rem 0 0;border-top:1px solid var(--base-300);font-size:.875rem}\
footer button{width:auto;margin:0;padding:.35rem .6rem;font-size:.8125rem}\
";

fn shell(title: &str, nav: Option<(String, String)>, content: impl IntoView + 'static) -> String {
    let title = title.to_owned();
    let body = Owner::new().with(|| {
        view! {
            <html lang="en">
                <head>
                    <meta charset="utf-8"/>
                    <meta name="viewport" content="width=device-width, initial-scale=1"/>
                    <meta name="robots" content="noindex"/>
                    <link rel="icon" type="image/svg+xml" href="/icon.svg"/>
                    <title>{title}</title>
                    <style>{STYLES}</style>
                </head>
                <body>
                    <header class="top">
                        <a class="brand" href="/">"Nodus"</a>
                        <nav>
                            {nav.map(|(href, label)| view! { <a href=href>{label}</a> })}
                        </nav>
                    </header>
                    <main>{content}</main>
                </body>
            </html>
        }
        .to_html()
    });
    format!("<!DOCTYPE html>{body}")
}

/// Rebuilds a link that carries the caller's `return_to`, so a detour through a form still
/// ends where the reader was going.
fn with_return(path: &str, return_to: Option<&str>) -> String {
    match safe_return_to(return_to) {
        Some(target) => format!(
            "{path}?return_to={}",
            url::form_urlencoded::byte_serialize(target.as_bytes()).collect::<String>()
        ),
        None => path.to_owned(),
    }
}

/// The one line the consent screen shows for a scope.
fn scope_label(scope: &str) -> &'static str {
    match scope {
        "read" => "Read your timelines, notifications and profile",
        "write" => "Post, edit, boost and delete on your behalf",
        "follow" => "Follow and unfollow accounts for you",
        "push" => "Receive push notifications",
        _ => "An ability this instance does not describe",
    }
}

#[derive(Clone, Copy)]
struct LoginView<'a> {
    domain: &'a str,
    registrations_open: bool,
    return_to: Option<&'a str>,
    signed_in: bool,
    error: Option<&'a str>,
    filled: Option<&'a str>,
    csrf_token: &'a str,
}

fn render_login(view: LoginView<'_>) -> String {
    let return_to = view.return_to.unwrap_or("/").to_owned();
    let email = view.filled.unwrap_or_default().to_owned();
    let csrf_token = view.csrf_token.to_owned();
    let domain = view.domain.to_owned();
    let error = view.error.map(str::to_owned);
    let signed_in = view.signed_in;
    let register_href = with_return("/auth/register", view.return_to);
    let oidc_link = oidc::OidcConfig::from_env().map(|cfg| {
        (
            with_return("/auth/oidc/login", view.return_to),
            format!("Sign in with {}", cfg.provider_name),
        )
    });
    let nav = view
        .registrations_open
        .then(|| (register_href.clone(), "Create account".to_owned()));
    let open = view.registrations_open;
    shell(
        "Sign in · Nodus",
        nav,
        view! {
            <h1>"Sign in"</h1>
            <p class="muted">{format!("Use your {domain} account to continue.")}</p>
            {signed_in.then(|| {
                view! {
                    <p class="muted">
                        "You are already signed in. "
                        <a href="/auth/account">"Manage account"</a>
                        " · "
                        <a href="/home">"Back to Nodus"</a>
                    </p>
                }
            })}
            {error.map(|message| view! { <div class="alert" role="alert">{message}</div> })}
            <form method="post" action="/auth/login">
                <input type="hidden" name="return_to" value=return_to/>
                <input type="hidden" name="csrf_token" value=csrf_token/>
                <div class="field">
                    <label for="email">"Email"</label>
                    <input
                        id="email"
                        name="email"
                        type="email"
                        autocomplete="username"
                        value=email
                        required
                    />
                </div>
                <div class="field">
                    <label for="password">"Password"</label>
                    <input
                        id="password"
                        name="password"
                        type="password"
                        autocomplete="current-password"
                        required
                    />
                </div>
                <button type="submit">"Sign in"</button>
            </form>
            <p class="hint"><a href="/auth/password/reset">"Forgot password?"</a></p>
            {oidc_link.map(|(href, label)| {
                view! { <p><a href=href>{label}</a></p> }
            })}
            {open
                .then(|| {
                    view! {
                        <footer>
                            <span class="muted">"No account yet? "</span>
                            <a href=register_href>"Create one"</a>
                        </footer>
                    }
                })}
        },
    )
}

struct RegisterFilled<'a> {
    username: &'a str,
    email: &'a str,
}

struct RegisterView<'a> {
    domain: &'a str,
    open: bool,
    invites_enabled: bool,
    require_email_confirmation: bool,
    invite: Option<&'a str>,
    return_to: Option<&'a str>,
    error: Option<&'a str>,
    filled: Option<RegisterFilled<'a>>,
    csrf_token: &'a str,
}

#[allow(
    clippy::too_many_lines,
    reason = "one page renders both the closed notice and the full registration form"
)]
fn render_register(view: RegisterView<'_>) -> String {
    let domain = view.domain.to_owned();
    let sign_in_href = with_return("/auth/login", view.return_to);
    let nav = Some((sign_in_href.clone(), "Sign in".to_owned()));
    let error = view.error.map(str::to_owned);
    let invites_enabled = view.invites_enabled;

    if !view.open {
        let closed_message = if invites_enabled {
            format!(
                "{domain} is not accepting open sign-ups right now. If you have been given an invitation link, open it to create an account.",
            )
        } else {
            format!(
                "{domain} is not accepting new accounts right now. Ask an administrator to create one for you.",
            )
        };
        return shell(
            "Create account · Nodus",
            nav,
            view! {
                <h1>"Registration is closed"</h1>
                {error.map(|message| view! { <div class="alert" role="alert">{message}</div> })}
                <p class="muted">{closed_message}</p>
            },
        );
    }

    let return_to = view.return_to.unwrap_or("/").to_owned();
    let csrf_token = view.csrf_token.to_owned();
    let invite = view.invite.map(str::to_owned);
    let require_email_confirmation = view.require_email_confirmation;
    let (username, email) = view.filled.map_or_else(
        || (String::new(), String::new()),
        |filled| (filled.username.to_owned(), filled.email.to_owned()),
    );
    let handle = if username.is_empty() {
        "name".to_owned()
    } else {
        username.clone()
    };
    let email_hint = if require_email_confirmation {
        "We will email you a link to confirm this address."
    } else {
        "Used to sign in. Nothing is sent to it."
    };
    shell(
        "Create account · Nodus",
        nav,
        view! {
            <h1>"Create account"</h1>
            <p class="muted">{format!("Pick a name and a password for {domain}.")}</p>
            {error.map(|message| view! { <div class="alert" role="alert">{message}</div> })}
            <form method="post" action="/auth/register">
                <input type="hidden" name="return_to" value=return_to/>
                <input type="hidden" name="csrf_token" value=csrf_token/>
                {invite.map(|code| view! { <input type="hidden" name="invite" value=code/> })}
                <div class="field">
                    <label for="username">"Username"</label>
                    <input
                        id="username"
                        name="username"
                        type="text"
                        autocomplete="username"
                        value=username
                        required
                        minlength="3"
                        maxlength="30"
                        pattern="[A-Za-z0-9_]+"
                    />
                    <p class="hint">{format!(
                        "Letters, numbers and underscores. Others will see you as @{handle}@{domain}.",
                    )}</p>
                </div>
                <div class="field">
                    <label for="email">"Email"</label>
                    <input
                        id="email"
                        name="email"
                        type="email"
                        autocomplete="email"
                        value=email
                        required
                    />
                    <p class="hint">{email_hint}</p>
                </div>
                <div class="field">
                    <label for="password">"Password"</label>
                    <input
                        id="password"
                        name="password"
                        type="password"
                        autocomplete="new-password"
                        minlength="8"
                        required
                    />
                </div>
                <div class="field">
                    <label for="password_confirmation">"Repeat password"</label>
                    <input
                        id="password_confirmation"
                        name="password_confirmation"
                        type="password"
                        autocomplete="new-password"
                        minlength="8"
                        required
                    />
                </div>
                <button type="submit">"Create account"</button>
            </form>
            <footer>
                <span class="muted">"Already have an account? "</span>
                <a href=sign_in_href>"Sign in"</a>
            </footer>
        },
    )
}

fn render_consent(
    app_name: &str,
    request: &AuthorizeRequest,
    account: &SessionAccount,
    csrf_token: &str,
    raw_query: &str,
) -> String {
    let scopes = request.scopes.join(" ");
    let state = request.state.clone().unwrap_or_default();
    let csrf_token = csrf_token.to_owned();
    let heading = format!("Authorize {app_name}");
    let signed_in = format!("Signed in as @{}.", account.username);
    let asks = format!("{app_name} is asking for:");
    let return_to = format!("/oauth/authorize?{raw_query}");
    let switch_href = with_return("/auth/login", Some(&return_to));
    let rows: Vec<(String, &'static str)> = request
        .scopes
        .iter()
        .map(|scope| (scope.clone(), scope_label(scope)))
        .collect();
    shell(
        "Authorize · Nodus",
        None,
        view! {
            <h1>{heading}</h1>
            <p class="muted">{signed_in}</p>
            <p>{asks}</p>
            <ul class="scopes">
                {rows
                    .into_iter()
                    .map(|(scope, label)| view! { <li><code>{scope}</code><span>{label}</span></li> })
                    .collect_view()}
            </ul>
            <form method="post" action="/oauth/authorize">
                <input type="hidden" name="client_id" value=request.client_id.clone()/>
                <input type="hidden" name="redirect_uri" value=request.redirect_uri.clone()/>
                <input type="hidden" name="scopes" value=scopes/>
                <input type="hidden" name="state" value=state/>
                <input type="hidden" name="code_challenge" value=request.code_challenge.clone()/>
                <input type="hidden" name="csrf_token" value=csrf_token/>
                <div class="actions">
                    <button class="secondary" type="submit" name="decision" value="deny">
                        "Deny"
                    </button>
                    <button type="submit" name="decision" value="allow">"Allow"</button>
                </div>
            </form>
            <footer>
                <p><a href=switch_href>"Switch account"</a></p>
                <form method="post" action="/auth/logout">
                    <input type="hidden" name="return_to" value=return_to/>
                    <button class="secondary" type="submit">"Not you? Sign out"</button>
                </form>
            </footer>
        },
    )
}

/// Builds the runtime. The binary owns the listener; this owns the surface.
pub async fn run(
    pool: PgPool,
    config: Config,
    listener: tokio::net::TcpListener,
) -> std::io::Result<()> {
    let state = AppState::new(PgAuthStore::new(pool), config);
    axum::serve(
        listener,
        router(state).into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn return_to_cannot_leave_the_instance() {
        assert_eq!(
            safe_return_to(Some("/oauth/authorize?x=1")),
            Some("/oauth/authorize?x=1")
        );
        assert_eq!(safe_return_to(Some("//evil.test")), None);
        assert_eq!(safe_return_to(Some("https://evil.test")), None);
    }

    #[test]
    fn login_page_escapes_the_return_target() {
        let html = render_login(LoginView {
            domain: "social.test",
            registrations_open: true,
            return_to: Some("/ok"),
            signed_in: false,
            error: None,
            filled: None,
            csrf_token: "csrf-sample",
        });
        assert!(html.contains("name=\"return_to\" value=\"/ok\""));
        assert!(html.contains("name=\"csrf_token\" value=\"csrf-sample\""));
        assert!(!html.contains("<script>"));
    }

    #[test]
    fn a_closed_instance_shows_no_form() {
        let html = render_register(RegisterView {
            domain: "social.test",
            open: false,
            invites_enabled: true,
            require_email_confirmation: false,
            invite: None,
            return_to: None,
            error: None,
            filled: None,
            csrf_token: "csrf-sample",
        });
        assert!(html.contains("Registration is closed"));
        assert!(html.contains("invitation link"));
        assert!(!html.contains("action=\"/auth/register\""));
    }

    #[test]
    fn an_invitation_is_preserved_in_the_form_and_confirmation_is_explained() {
        let html = render_register(RegisterView {
            domain: "social.test",
            open: true,
            invites_enabled: true,
            require_email_confirmation: true,
            invite: Some("invite-code"),
            return_to: Some("/home"),
            error: Some("That username is already taken."),
            filled: None,
            csrf_token: "csrf-sample",
        });
        assert!(
            html.contains("name=\"invite\" value=\"invite-code\""),
            "{html}"
        );
        assert!(html.contains("confirm this address"), "{html}");
        assert!(html.contains("That username is already taken."), "{html}");
    }

    #[test]
    fn registration_normalises_the_username_and_keeps_the_password_verbatim() {
        let form = RegisterForm {
            username: "  Lux_Test ".to_owned(),
            email: " Lux@Test.example ".to_owned(),
            password: "correct horse".to_owned(),
            password_confirmation: "correct horse".to_owned(),
            return_to: None,
            invite: None,
            csrf_token: String::new(),
        };
        let registration = normalized_registration(&form).expect("valid form");
        assert_eq!(registration.username, "lux_test");
        assert_eq!(registration.email, "Lux@Test.example");
        assert_eq!(registration.password, "correct horse");
    }

    #[test]
    fn registration_refuses_the_usual_mistakes() {
        let base = |username: &str, email: &str, password: &str| RegisterForm {
            username: username.to_owned(),
            email: email.to_owned(),
            password: password.to_owned(),
            password_confirmation: password.to_owned(),
            return_to: None,
            invite: None,
            csrf_token: String::new(),
        };
        assert!(normalized_registration(&base("ab", "a@b.test", "longenough")).is_err());
        assert!(normalized_registration(&base("has space", "a@b.test", "longenough")).is_err());
        assert!(normalized_registration(&base("admin", "a@b.test", "longenough")).is_err());
        assert!(normalized_registration(&base("fine", "not-an-email", "longenough")).is_err());
        assert!(normalized_registration(&base("fine", "a@b.test", "short")).is_err());
        let mut mismatch = base("fine", "a@b.test", "longenough");
        mismatch.password_confirmation = "different".to_owned();
        assert!(normalized_registration(&mismatch).is_err());
    }

    #[test]
    fn verify_login_password_parses_dummy_hash_without_oracle() {
        assert!(!verify_login_password(None, "anything"));
        let parsed = PasswordHash::new(DUMMY_PASSWORD_HASH.as_str()).expect("valid dummy hash");
        assert_eq!(parsed.algorithm.as_str(), "argon2id");
    }

    #[test]
    fn the_network_prefix_drops_the_host_and_unwraps_mapped_ipv4() {
        assert_eq!(
            network_prefix("203.0.113.7".parse().expect("ipv4")),
            "203.0.113.0/24"
        );
        assert_eq!(
            network_prefix("2001:db8:abcd:12::1".parse().expect("ipv6")),
            "2001:db8:abcd::/48"
        );
        assert_eq!(
            network_prefix("::ffff:203.0.113.7".parse().expect("mapped ipv4")),
            "203.0.113.0/24",
            "a dual-stack peer keeps the IPv4 network instead of collapsing to ::/48"
        );
    }

    #[test]
    fn a_core_error_is_not_an_oauth_error_code() {
        assert_eq!(
            crate::domain::Error::Pkce.to_string(),
            "code_verifier does not match the challenge"
        );
    }

    #[test]
    fn render_account_links_password_2fa_sessions_and_switch() {
        let overview = AccountOverview {
            account_id: "acct-1".to_owned(),
            username: "alice".to_owned(),
            display_name: "Alice".to_owned(),
            email: Some("alice@social.test".to_owned()),
            confirmed: true,
            admin: false,
        };
        let html = render_account(AccountView {
            domain: "social.test",
            overview: &overview,
            two_factor_enabled: true,
            recovery_codes_remaining: 4,
            notice: Some("Password updated."),
            error: None,
            account_mismatch: Some("bob"),
            current_quarantined: true,
            suspicious_reason: Some("new_network_and_device"),
            other_suspicious: true,
            csrf_token: "csrf-1",
        });
        assert!(html.contains("@alice@social.test"));
        assert!(html.contains("alice@social.test (confirmed)"));
        assert!(html.contains("action=\"/auth/account/password\""));
        assert!(html.contains("action=\"/auth/account/verify-session\""));
        assert!(html.contains("Review active sessions"));
        assert!(html.contains("href=\"/auth/2fa/enroll\""));
        assert!(html.contains("href=\"/settings/sessions\""));
        assert!(html.contains("href=\"/auth/login?return_to=%2Fauth%2Faccount\""));
        assert!(html.contains("4 recovery codes remaining"));
        assert!(html.contains("Password updated."));
    }

    #[test]
    fn render_login_shows_reset_and_signed_in_links() {
        let html = render_login(LoginView {
            domain: "social.test",
            registrations_open: true,
            return_to: Some("/home"),
            signed_in: true,
            error: None,
            filled: None,
            csrf_token: "csrf-2",
        });
        assert!(html.contains("href=\"/auth/password/reset\""));
        assert!(html.contains("href=\"/auth/account\""));
        assert!(html.contains("href=\"/home\""));
    }

    #[test]
    fn render_consent_preserves_return_to_for_switch_and_logout() {
        let request = AuthorizeRequest {
            client_id: "cid".to_owned(),
            redirect_uri: "https://client.test/cb".to_owned(),
            response_type: "code".to_owned(),
            scopes: vec!["read".to_owned()],
            state: Some("st".to_owned()),
            code_challenge: "chal".to_owned(),
            prompt: None,
            login_hint: None,
        };
        let account = SessionAccount {
            account_id: "a1".to_owned(),
            username: "alice".to_owned(),
            display_name: "Alice".to_owned(),
            admin: false,
            suspicious: false,
            suspicious_reason: None,
            verified_at: Some(Utc::now()),
            created_at: Utc::now(),
        };
        let html = render_consent(
            "App",
            &request,
            &account,
            "csrf-3",
            "client_id=cid&state=st",
        );
        assert!(html.contains("Switch account"));
        assert!(html.contains("return_to=%2Foauth%2Fauthorize%3Fclient_id%3Dcid%26state%3Dst"));
        assert!(html
            .contains("name=\"return_to\" value=\"/oauth/authorize?client_id=cid&amp;state=st\""));
    }

    #[test]
    fn parse_logout_form_trims_account_id_and_preserves_return_to() {
        assert_eq!(parse_logout_form(b""), (None, None));
        assert_eq!(
            parse_logout_form(b"account_id=%20%20&return_to=%2Fhome"),
            (None, Some("/home".to_owned()))
        );
        assert_eq!(
            parse_logout_form(b"account_id=+acct-42+&return_to=%2Foauth%2Fauthorize%3Fx%3D1"),
            (
                Some("acct-42".to_owned()),
                Some("/oauth/authorize?x=1".to_owned())
            )
        );
        assert_eq!(
            parse_logout_form(b"account_id=&account_id=acct-99"),
            (None, None)
        );
    }

    #[test]
    fn should_clear_logout_session_matches_target_account() {
        assert!(should_clear_logout_session(None, None));
        assert!(should_clear_logout_session(None, Some("acct-1")));
        assert!(should_clear_logout_session(Some("acct-1"), Some("acct-1")));
        assert!(!should_clear_logout_session(Some("acct-1"), Some("acct-2")));
        assert!(!should_clear_logout_session(Some("acct-1"), None));
    }

    #[test]
    fn logout_wants_json_checks_accept_and_x_requested_with() {
        let mut headers = HeaderMap::new();
        assert!(!logout_wants_json(&headers));

        headers.insert(header::ACCEPT, "text/html".parse().expect("header value"));
        assert!(!logout_wants_json(&headers));

        headers.insert(
            header::ACCEPT,
            "application/json, text/plain"
                .parse()
                .expect("header value"),
        );
        assert!(logout_wants_json(&headers));

        let mut xhr_headers = HeaderMap::new();
        xhr_headers.insert("x-requested-with", "fetch".parse().expect("header value"));
        assert!(logout_wants_json(&xhr_headers));
    }

    #[test]
    fn logout_removal_cookies_match_expected_attributes() {
        let (session, csrf) = logout_removal_cookies(true);
        assert_eq!(session.name(), SESSION_COOKIE);
        assert_eq!(session.value(), "");
        assert_eq!(session.path(), Some("/"));
        assert_eq!(session.max_age(), Some(time::Duration::ZERO));
        assert_eq!(session.http_only(), Some(true));
        assert_eq!(session.same_site(), Some(SameSite::Lax));
        assert_eq!(session.secure(), Some(true));

        assert_eq!(csrf.name(), CSRF_COOKIE);
        assert_eq!(csrf.value(), "");
        assert_eq!(csrf.path(), Some("/"));
        assert_eq!(csrf.max_age(), Some(time::Duration::ZERO));
        assert_eq!(csrf.same_site(), Some(SameSite::Lax));
        assert_eq!(csrf.secure(), Some(true));

        let (insecure_session, insecure_csrf) = logout_removal_cookies(false);
        assert_eq!(insecure_session.secure(), Some(false));
        assert_eq!(insecure_csrf.secure(), Some(false));
    }
}
