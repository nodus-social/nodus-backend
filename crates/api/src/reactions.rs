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
use nodus_server_store::statuses::{self, ReactionCount, StatusRow};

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
    let reaction = Reaction::parse(&body.reaction)
        .map_err(|error| ApiError::unprocessable(error.to_string()))?;
    set_for_account(&state, &auth.0.account.id, &status, reaction.as_str()).await?;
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
    remove_for_account(&state, &auth.0.account.id, &status).await?;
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

/// Stores an account's reaction and queues the `EmojiReact`/`Undo` a peer should hear.
///
/// One account holds one reaction per note, so replacing a different glyph withdraws the
/// old `EmojiReact` before announcing the new one. The queue dedupes by activity id, which
/// keeps a repeated request from publishing twice.
pub(crate) async fn set_for_account(
    state: &AppState,
    account_id: &str,
    status: &StatusRow,
    reaction: &str,
) -> ApiResult<()> {
    let pool = state.store().pool();
    let previous = statuses::reaction_of(pool, &status.id, account_id).await?;
    statuses::set_reaction(pool, &status.id, account_id, reaction).await?;
    if let Some(previous) = previous.filter(|old| old != reaction) {
        crate::outbox::deliver_emoji_reaction(state, account_id, status, &previous, false).await;
    }
    crate::outbox::deliver_emoji_reaction(state, account_id, status, reaction, true).await;
    Ok(())
}

/// Removes an account's reaction and queues the `Undo(EmojiReact)` for the glyph it held.
pub(crate) async fn remove_for_account(
    state: &AppState,
    account_id: &str,
    status: &StatusRow,
) -> ApiResult<()> {
    let pool = state.store().pool();
    let previous = statuses::reaction_of(pool, &status.id, account_id).await?;
    statuses::remove_reaction(pool, &status.id, account_id).await?;
    if let Some(previous) = previous {
        crate::outbox::deliver_emoji_reaction(state, account_id, status, &previous, false).await;
    }
    Ok(())
}
