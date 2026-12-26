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
    let normalized = normalize_reaction(&body.reaction, &state.instance().domain);
    let reaction =
        Reaction::parse(&normalized).map_err(|error| ApiError::unprocessable(error.to_string()))?;
    statuses::set_reaction(
        state.store().pool(),
        &status.id,
        &auth.0.account.id,
        reaction.as_str(),
    )
    .await?;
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
    statuses::remove_reaction(state.store().pool(), &status.id, &auth.0.account.id).await?;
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

/// Translates the spellings a Misskey client uses into this instance's reaction key.
///
/// `:name@.:` means the note origin's own custom emoji; `:name@<our host>:` is the same
/// emoji named by its origin. Both are our local `:name:` custom emoji. Other keys,
/// including explicit remote hosts and Unicode emoji, pass through.
pub(crate) fn normalize_reaction(raw: &str, own_domain: &str) -> String {
    let trimmed = raw.trim();
    let Some(inner) = trimmed
        .strip_prefix(':')
        .and_then(|rest| rest.strip_suffix(':'))
    else {
        return trimmed.to_owned();
    };
    let Some((name, host)) = inner.split_once('@') else {
        return trimmed.to_owned();
    };
    let host = host.trim();
    if !name.is_empty() && (host == "." || host.eq_ignore_ascii_case(own_domain)) {
        format!(":{name}:")
    } else {
        trimmed.to_owned()
    }
}
