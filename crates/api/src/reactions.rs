//! Reaction endpoints.
//!
//! Mastodon has favourites; Misskey has one reaction per account per note. This
//! surface exposes the latter without making the storage layer depend on a
//! particular client dialect.

use axum::extract::{Path, State};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

use nodus_server_sdk::misskey::Reaction;
use nodus_server_store::statuses::{self, ReactionCount};

use crate::auth::{Auth, MaybeAuth};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;
use crate::statuses::visible_status;

#[derive(Debug, Deserialize)]
pub struct ReactionBody {
    reaction: String,
}

/// `PUT /api/v1/statuses/{id}/reaction`
pub async fn set(
    auth: Auth,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<ReactionBody>,
) -> ApiResult<Json<Value>> {
    auth.require_scope("write")?;
    let status = visible_status(&state, Some(&auth), &id).await?;
    let origin_host =
        host_of(status.uri.as_deref()).unwrap_or_else(|| state.instance().domain.clone());
    let normalized = normalize_reaction(
        &body.reaction,
        &state.instance().domain,
        Some(origin_host.as_str()),
    );
    let reaction =
        Reaction::parse(&normalized).map_err(|error| ApiError::unprocessable(error.to_string()))?;
    statuses::set_reaction(
        state.store().pool(),
        &status.id,
        &auth.0.account.id,
        reaction.as_str(),
    )
    .await?;
    // An emoji reaction is also a favourite: it sets `favourited`, counts in
    // `favourites_count`, notifies the author once, and shows in the favourites shelf.
    nodus_server_store::social::favourite(state.store().pool(), &auth.0.account.id, &status.id)
        .await?;
    crate::federated_media::refresh_status_reaction_emoji_refs(&state, &status.id).await;
    crate::outbox::deliver_emoji_react(
        &state,
        &auth.0.account.id,
        &status,
        reaction.as_str(),
        true,
    )
    .await;
    Ok(Json(json!({ "ok": true })))
}

/// `DELETE /api/v1/statuses/{id}/reaction`
pub async fn remove(
    auth: Auth,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    auth.require_scope("write")?;
    let status = visible_status(&state, Some(&auth), &id).await?;
    let previous = statuses::viewer_reactions(
        state.store().pool(),
        &auth.0.account.id,
        std::slice::from_ref(&status.id),
    )
    .await
    .ok()
    .and_then(|mut map| map.remove(&status.id));
    statuses::remove_reaction(state.store().pool(), &status.id, &auth.0.account.id).await?;
    nodus_server_store::social::unfavourite(state.store().pool(), &auth.0.account.id, &status.id)
        .await?;
    crate::federated_media::refresh_status_reaction_emoji_refs(&state, &status.id).await;
    if let Some(prev) = previous {
        crate::outbox::deliver_emoji_react(&state, &auth.0.account.id, &status, &prev, false).await;
    }
    Ok(Json(json!({ "ok": true })))
}

/// `GET /api/v1/statuses/{id}/reactions`
pub async fn list(
    State(state): State<AppState>,
    MaybeAuth(auth): MaybeAuth,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<ReactionCount>>> {
    let mut status = visible_status(&state, auth.as_ref(), &id).await?;
    crate::remote_counts::refresh_show(&state, &mut status).await;
    Ok(Json(
        statuses::reactions(state.store().pool(), &status.id).await?,
    ))
}

/// Translates the spellings a Misskey client uses into this instance's canonical key.
///
/// Our canonical custom-emoji reaction always names the server that hosts the emoji:
/// `:name@server:`. A bare `:name:` is this instance's own emoji, `:name@.:` means the
/// note origin's own emoji, and an explicit remote host passes through unchanged. Unicode
/// emoji pass through untouched.
pub(crate) fn normalize_reaction(raw: &str, own_domain: &str, origin_host: Option<&str>) -> String {
    let trimmed = raw.trim();
    let Some(inner) = trimmed
        .strip_prefix(':')
        .and_then(|rest| rest.strip_suffix(':'))
    else {
        return trimmed.to_owned();
    };
    let (name, host) = match inner.split_once('@') {
        Some((name, host)) => (name.trim(), Some(host.trim())),
        None => (inner.trim(), None),
    };
    if name.is_empty() {
        return trimmed.to_owned();
    }
    let target = match host {
        None => own_domain.trim(),
        Some(".") => origin_host
            .map(str::trim)
            .filter(|host| !host.is_empty())
            .unwrap_or(own_domain.trim()),
        Some(host) => host,
    };
    format!(":{name}@{target}:")
}

/// The host part of an object URI, when it is an absolute http(s) URL.
pub(crate) fn host_of(uri: Option<&str>) -> Option<String> {
    let url = uri?.trim();
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let host = rest.split(['/', '?', '#']).next()?.trim();
    (!host.is_empty()).then(|| host.to_owned())
}
