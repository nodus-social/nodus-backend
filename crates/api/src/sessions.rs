//! The credential list behind the settings page: browsers signed in with the login
//! cookie, and applications holding an OAuth token.
//!
//! "Current" is never a flag the client sends. A browser session is current when the
//! presented login cookie hashes to its stored token; an application is current when the
//! presented bearer token does. A bearer token never names a browser session, so a
//! settings page reached with one gets every row unmarked rather than a `401`.

use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::routing::{delete, get};
use axum::{Json, Router};
use axum_extra::extract::cookie::CookieJar;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use nodus_server_store::apps;
use nodus_server_store::sessions;

use crate::auth::{token_digest, Auth};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/auth/sessions",
            get(list_sessions).delete(revoke_sessions),
        )
        .route("/api/v1/auth/sessions/{id}", delete(revoke_session))
        .route("/api/v1/oauth/authorizations", get(list_authorizations))
        .route(
            "/api/v1/oauth/authorizations/{id}",
            delete(revoke_authorization),
        )
}

#[derive(Debug, Serialize)]
struct SessionDto {
    id: String,
    created_at: DateTime<Utc>,
    last_used_at: Option<DateTime<Utc>>,
    user_agent: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    ip: Option<String>,
    current: bool,
    suspicious: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    suspicious_reason: Option<String>,
}

/// The digest of the login cookie on this request, if it carries one.
fn cookie_digest(headers: &HeaderMap) -> Option<String> {
    CookieJar::from_headers(headers)
        .get(nodus_auth::SESSION_COOKIE)
        .map(|cookie| token_digest(cookie.value()))
}

fn bearer_digest(headers: &HeaderMap) -> Option<String> {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(token_digest)
}

async fn ensure_revocation_allowed(
    state: &AppState,
    account_id: &str,
    headers: &HeaderMap,
    peer: &crate::auth::Peer,
) -> ApiResult<()> {
    let caller_ip_prefix = peer
        .0
        .map(|address| nodus_auth::network_prefix(address.ip()));
    let reason = sessions::revocation_block_reason(
        state.store().pool(),
        account_id,
        bearer_digest(headers).as_deref(),
        cookie_digest(headers).as_deref(),
        caller_ip_prefix.as_deref(),
    )
    .await?;
    if let Some(reason) = reason {
        tracing::warn!(
            account_id = %account_id,
            caller_ip_prefix = ?caller_ip_prefix,
            "blocked suspicious session or authorization revocation"
        );
        return Err(ApiError::forbidden(reason));
    }
    Ok(())
}

/// The row the presented login cookie names, when it matches one of `rows`.
///
/// `None` — no cookie, or one this list does not hold — is not a refusal. The web
/// settings page calls with the bearer token it signs in with, which names an app
/// authorization rather than a browser session; it still has rows to show and revoke.
fn current_session<'a>(
    rows: &'a [sessions::SessionRow],
    digest: Option<&str>,
) -> Option<&'a sessions::SessionRow> {
    digest.and_then(|digest| rows.iter().find(|row| row.token_hash == digest))
}

async fn list_sessions(
    State(state): State<AppState>,
    auth: Auth,
    headers: HeaderMap,
) -> ApiResult<Json<Vec<SessionDto>>> {
    auth.require_scope("read:accounts")?;
    let rows = sessions::list(state.store().pool(), &auth.0.account.id).await?;
    let current_id =
        current_session(&rows, cookie_digest(&headers).as_deref()).map(|row| row.id.clone());
    let now = Utc::now();
    Ok(Json(
        rows.into_iter()
            .map(|row| {
                let marked = current_id.as_deref() == Some(row.id.as_str());
                let quarantined = nodus_auth::security::is_quarantined(
                    row.suspicious,
                    row.verified_at,
                    row.created_at,
                    now,
                );
                SessionDto {
                    current: marked,
                    id: row.id,
                    created_at: row.created_at,
                    last_used_at: row.last_used_at,
                    user_agent: row.user_agent,
                    ip: row.ip,
                    suspicious: quarantined,
                    suspicious_reason: quarantined.then_some(row.suspicious_reason).flatten(),
                }
            })
            .collect(),
    ))
}

async fn revoke_session(
    State(state): State<AppState>,
    auth: Auth,
    headers: HeaderMap,
    peer: crate::auth::Peer,
    Path(id): Path<String>,
) -> ApiResult<axum::http::StatusCode> {
    auth.require_scope("write:accounts")?;
    let cookie = cookie_digest(&headers);
    let is_self = if let Some(digest) = cookie.as_deref() {
        let rows = sessions::list(state.store().pool(), &auth.0.account.id).await?;
        current_session(&rows, Some(digest)).is_some_and(|row| row.id == id)
    } else {
        false
    };
    if !is_self {
        ensure_revocation_allowed(&state, &auth.0.account.id, &headers, &peer).await?;
    }
    if sessions::revoke(state.store().pool(), &auth.0.account.id, &id).await? {
        Ok(axum::http::StatusCode::NO_CONTENT)
    } else {
        // Another account's id and an id that is already gone answer the same way, which
        // is also what makes a repeated DELETE harmless.
        Err(ApiError::not_found("No such session"))
    }
}

#[derive(Debug, Deserialize)]
struct RevokeSessionsQuery {
    /// `others` (the default) keeps the session the login cookie names; `all` must be said
    /// explicitly. A bearer caller names no browser session, so for it `others` is every
    /// row: the token it revokes with is not one of them.
    #[serde(default)]
    scope: Option<String>,
}

async fn revoke_sessions(
    State(state): State<AppState>,
    auth: Auth,
    headers: HeaderMap,
    peer: crate::auth::Peer,
    Query(query): Query<RevokeSessionsQuery>,
) -> ApiResult<axum::http::StatusCode> {
    auth.require_scope("write:accounts")?;
    ensure_revocation_allowed(&state, &auth.0.account.id, &headers, &peer).await?;
    match query.scope.as_deref() {
        None | Some("others") => {
            let rows = sessions::list(state.store().pool(), &auth.0.account.id).await?;
            if let Some(current) = current_session(&rows, cookie_digest(&headers).as_deref()) {
                sessions::revoke_others(state.store().pool(), &auth.0.account.id, &current.id)
                    .await?;
            } else {
                sessions::revoke_all(state.store().pool(), &auth.0.account.id).await?;
            }
            Ok(axum::http::StatusCode::NO_CONTENT)
        }
        Some("all") => {
            sessions::revoke_all(state.store().pool(), &auth.0.account.id).await?;
            Ok(axum::http::StatusCode::NO_CONTENT)
        }
        Some(_) => Err(ApiError::unprocessable("scope is either 'others' or 'all'")),
    }
}

#[derive(Debug, Serialize)]
struct AppDto {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    website: Option<String>,
}

#[derive(Debug, Serialize)]
struct AuthorizationDto {
    id: String,
    app: AppDto,
    scopes: Vec<String>,
    created_at: DateTime<Utc>,
    last_used_at: Option<DateTime<Utc>>,
    current: bool,
}

async fn list_authorizations(
    State(state): State<AppState>,
    auth: Auth,
    headers: HeaderMap,
) -> ApiResult<Json<Vec<AuthorizationDto>>> {
    auth.require_scope("read:accounts")?;
    let digest = bearer_digest(&headers);
    let rows = apps::list_authorizations(state.store().pool(), &auth.0.account.id).await?;
    Ok(Json(
        rows.into_iter()
            .map(|row| AuthorizationDto {
                current: digest.as_deref() == Some(row.token_hash.as_str()),
                id: row.id,
                app: AppDto {
                    name: row.app_name,
                    website: row.app_website,
                },
                scopes: row.scopes,
                created_at: row.created_at,
                last_used_at: row.last_used_at,
            })
            .collect(),
    ))
}

async fn revoke_authorization(
    State(state): State<AppState>,
    auth: Auth,
    headers: HeaderMap,
    peer: crate::auth::Peer,
    Path(id): Path<String>,
) -> ApiResult<axum::http::StatusCode> {
    auth.require_scope("write:accounts")?;
    let digest = bearer_digest(&headers);
    let is_self = if let Some(digest) = digest.as_deref() {
        let rows = apps::list_authorizations(state.store().pool(), &auth.0.account.id).await?;
        rows.iter()
            .any(|row| row.id == id && row.token_hash == digest)
    } else {
        false
    };
    if !is_self {
        ensure_revocation_allowed(&state, &auth.0.account.id, &headers, &peer).await?;
    }
    if apps::revoke_authorization(state.store().pool(), &auth.0.account.id, &id).await? {
        Ok(axum::http::StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::not_found("No such authorization"))
    }
}
