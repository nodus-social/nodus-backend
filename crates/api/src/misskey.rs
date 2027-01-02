//! The Misskey client API.
//!
//! Misskey speaks JSON with a token in the body (`i`) and its own id space. The
//! handlers translate at the edge: storage stays Mastodon-shaped, and Misskey's
//! `aid` mapping lives in `external_id`.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};

use nodus_server_core::id::Id;
use nodus_server_core::limits::STATUS_MAX_CHARS;
use nodus_server_core::pagination::{PageParams, PageSize};
use nodus_server_core::Visibility;
use nodus_server_sdk::misskey::api::{File, Meta, Note, NoteVisibility, User};
use nodus_server_sdk::misskey::Reaction;
use nodus_server_store::accounts::{self, AccountRow};
use nodus_server_store::media::{self, MediaRow};
use nodus_server_store::statuses::{self, StatusRow};
use nodus_server_store::{events, external_ids, social};

use crate::auth::{Auth, Peer};
use crate::error::{ApiError, ApiResult};
use crate::misskey_page::{page_dialect_id, page_reads, user_for, user_for_with, PageReads};
use crate::state::AppState;

/// Misskey routes, with `AppState` still to be attached by the caller.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/meta", post(meta))
        .route("/api/i", post(me))
        .route("/api/users/show", post(show_user))
        .route("/api/users/notes", post(user_notes))
        .route("/api/following/create", post(follow_user))
        .route("/api/following/delete", post(unfollow_user))
        .route("/api/notes/favorites/create", post(favorite_note))
        .route("/api/notes/favorites/delete", post(unfavorite_note))
        .route("/api/i/notifications", post(notifications))
        .route("/api/notes/show", post(show_note))
        .route("/api/notes/local-timeline", post(local_timeline))
        .route("/api/notes/global-timeline", post(global_timeline))
        .route("/api/notes/timeline", post(home_timeline))
        .route("/streaming", get(streaming))
        .route("/api/notes/create", post(create_note))
        .route("/api/notes/delete", post(delete_note))
        .route("/api/notes/reactions/create", post(create_reaction))
        .route("/api/notes/reactions/delete", post(delete_reaction))
}

#[derive(Debug, Deserialize)]
struct TokenBody {
    #[serde(default)]
    i: Option<String>,
}

/// Resolves the token a Misskey client put in the body (`i`) through the same path the
/// Mastodon routes take, and hands back the [`Auth`] that carries its scopes — the scope
/// checks below then read the same on both dialects.
async fn authenticate(state: &AppState, token: Option<&str>, peer: Peer) -> ApiResult<Auth> {
    let token = token.ok_or_else(|| ApiError::unauthorized("Authentication required"))?;
    Ok(Auth(crate::auth::authenticate(state, token, peer).await?))
}

/// A note's tags and custom emoji: the page's parked read when there is one, one note's
/// own tables when there is not.
///
/// Absence from the parked read is not a cache miss — the page asked for this note's id —
/// so it means the note has none, and a page never falls back to a per-note query.
async fn note_decorations(
    state: &AppState,
    row: &StatusRow,
    reads: Option<&PageReads>,
) -> ApiResult<nodus_server_store::StatusDecorations> {
    if let Some(reads) = reads {
        Ok(reads.decorations.get(&row.id).cloned().unwrap_or_default())
    } else {
        let mut emojis = statuses::emojis_of(state.store().pool(), &row.id).await?;
        for emoji in statuses::reaction_emojis_of(state.store().pool(), &row.id).await? {
            if !emojis.iter().any(|held| held.shortcode == emoji.shortcode) {
                emojis.push(emoji);
            }
        }
        Ok(nodus_server_store::StatusDecorations {
            tags: statuses::tags_of(state.store().pool(), &row.id).await?,
            emojis,
            mentions: Vec::new(),
            attendance: nodus_server_store::statuses::EventAttendanceCounts::default(),
        })
    }
}

/// A note's renote, reply and reaction totals, using the origin's counts when stored.
fn note_counts(row: &StatusRow) -> (u64, u64, u64) {
    let count =
        |remote, local| u64::try_from(crate::dto::status_count(remote, local)).unwrap_or_default();
    (
        count(row.remote_reblogs_count, row.reblogs_count),
        count(row.remote_replies_count, row.replies_count),
        count(row.remote_favourites_count, 0),
    )
}

/// Translates one stored reaction key into Misskey's spelling: a local custom emoji
/// `:name:` becomes `:name@.:`, while Unicode and explicit-host keys pass through.
fn misskey_reaction_key(reaction: &str, origin_domain: &str) -> String {
    let Some(inner) = reaction
        .strip_prefix(':')
        .and_then(|rest| rest.strip_suffix(':'))
    else {
        return reaction.to_owned();
    };
    match inner.split_once('@') {
        Some((name, host)) if !name.is_empty() && host.eq_ignore_ascii_case(origin_domain) => {
            format!(":{name}@.:")
        }
        Some(_) => reaction.to_owned(),
        None => format!(":{inner}@.:"),
    }
}

/// Translates a canonical reaction-emoji shortcode (`name@host`) to Misskey's local
/// `name@.` spelling when the host is the note's own origin, keeping bare/external tokens.
fn misskey_emoji_key(shortcode: &str, origin_domain: &str) -> String {
    let Some((name, host)) = shortcode.split_once('@') else {
        return shortcode.to_owned();
    };
    if !name.is_empty() && host.eq_ignore_ascii_case(origin_domain) {
        format!("{name}@.")
    } else {
        shortcode.to_owned()
    }
}

/// A Misskey note's `reactionCount` follows the merged map; when a peer reported only a
/// total without a map, that stored total is the fallback.
fn merged_reaction_count(reaction_map: &BTreeMap<String, u64>, row: &StatusRow) -> u64 {
    if reaction_map.is_empty() {
        note_counts(row).2
    } else {
        reaction_map
            .values()
            .copied()
            .fold(0_u64, u64::saturating_add)
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "assembles the Misskey Note wire payload from preloaded status relations"
)]
async fn note_for(
    state: &AppState,
    row: &StatusRow,
    account: &AccountRow,
    viewer_id: Option<&str>,
    reads: Option<&PageReads>,
) -> ApiResult<Note> {
    let id = page_dialect_id(state, "status", &row.id, row.created_at, reads).await?;
    let user_id = page_dialect_id(state, "account", &account.id, account.created_at, reads).await?;
    // A page loop passes what it already read; a single-note endpoint, or a renote that is
    // not on the page, still asks for one note's worth on its own.
    let fetched;
    let (reactions, attachments) = if let Some(reads) = reads {
        (
            reads.reactions.get(&row.id).map_or(&[][..], Vec::as_slice),
            reads.media.get(&row.id).map_or(&[][..], Vec::as_slice),
        )
    } else {
        fetched = (
            statuses::reactions(state.store().pool(), &row.id).await?,
            media::by_status(state.store().pool(), &row.id).await?,
        );
        (fetched.0.as_slice(), fetched.1.as_slice())
    };
    // A note's `tags` and `emojis` were hardcoded empty while a status carried them.
    let decorations = note_decorations(state, row, reads).await?;
    let status_sensitive =
        crate::dto::effective_sensitive(row.sensitive, account, !attachments.is_empty());
    // Misskey spells the note origin's own custom emoji as `:name@.:`; translate our
    // always-hosted canonical key into that dialect on the way out.
    let origin_domain = account
        .domain
        .as_deref()
        .unwrap_or(&state.instance().domain);
    let reaction_map: BTreeMap<String, u64> = reactions
        .iter()
        .map(|entry| {
            let key = misskey_reaction_key(&entry.reaction, origin_domain);
            (key, u64::try_from(entry.count).unwrap_or_default())
        })
        .collect();
    let reaction_count = merged_reaction_count(&reaction_map, row);
    let (renote_count, replies_count, _) = note_counts(row);
    let (renote_id, renote) = match &row.reblog_of_id {
        Some(renote) => match statuses::by_id(state.store().pool(), renote).await? {
            Some(inner)
                if crate::statuses::can_view_for_viewer(state, viewer_id, &inner).await? =>
            {
                let inner_id =
                    page_dialect_id(state, "status", &inner.id, inner.created_at, reads).await?;
                let inner_note = match state.store().account(&inner.account_id).await? {
                    Some(author) => Some(Box::new(
                        Box::pin(note_for(state, &inner, &author, viewer_id, None)).await?,
                    )),
                    None => None,
                };
                (Some(inner_id), inner_note)
            }
            _ => (None, None),
        },
        None => (None, None),
    };
    let reply_id = match &row.in_reply_to_id {
        Some(reply) => match statuses::by_id(state.store().pool(), reply).await? {
            Some(inner)
                if crate::statuses::can_view_for_viewer(state, viewer_id, &inner).await? =>
            {
                Some(page_dialect_id(state, "status", &inner.id, inner.created_at, reads).await?)
            }
            _ => None,
        },
        None => None,
    };
    Ok(Note {
        id,
        created_at: row.created_at.to_rfc3339(),
        user_id,
        user: Some(user_for_with(state, account, reads).await?),
        text: Some(row.content.clone()).filter(|text| !text.is_empty()),
        cw: Some(row.spoiler_text.clone()).filter(|cw| !cw.is_empty()),
        visibility: visibility_out(&row.visibility),
        local_only: row.visibility == "unlisted",
        renote_count,
        replies_count,
        reactions: reaction_map,
        reaction_count,
        renote_id,
        renote,
        reply_id,
        reply: None,
        uri: row.uri.clone(),
        url: row
            .uri
            .clone()
            .or_else(|| Some(state.instance().url(&format!("/notes/{}", row.id)))),
        file_ids: attachments.iter().map(|file| file.id.clone()).collect(),
        files: attachments
            .iter()
            .map(|file| file_for(state, file, status_sensitive))
            .collect(),
        tags: decorations.tags,
        poll: None,
        emojis: decorations
            .emojis
            .iter()
            .filter(|emoji| crate::federated_media::is_local_url(&emoji.url, state.instance()))
            .map(|emoji| {
                (
                    misskey_emoji_key(&emoji.shortcode, origin_domain),
                    emoji.url.clone(),
                )
            })
            .collect(),
        channel_id: None,
        is_hidden: row.visibility != "public",
    })
}

fn file_for(state: &AppState, row: &MediaRow, status_sensitive: bool) -> File {
    let url = state.instance().url(&format!("/media/{}", row.id));
    File {
        id: row.id.clone(),
        name: None,
        kind: Some(row.content_type.clone()),
        mime_type: Some(row.content_type.clone()),
        url: url.clone(),
        thumbnail_url: Some(url),
        size: u64::try_from(row.size).unwrap_or_default(),
        is_sensitive: status_sensitive || row.sensitive,
        blurhash: row.blurhash.clone(),
    }
}

fn visibility_out(visibility: &str) -> NoteVisibility {
    match visibility {
        "private" => NoteVisibility::Followers,
        "direct" => NoteVisibility::Specified,
        _ => NoteVisibility::Public,
    }
}

fn visibility_in(visibility: Option<NoteVisibility>) -> &'static str {
    match visibility.unwrap_or_default() {
        NoteVisibility::Public => "public",
        NoteVisibility::Home => "unlisted",
        NoteVisibility::Followers => "private",
        NoteVisibility::Specified => "direct",
    }
}

fn escape_html(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

async fn resolve_account(state: &AppState, external: &str) -> ApiResult<AccountRow> {
    let local = external_ids::resolve(state.store().pool(), "account", external)
        .await?
        .unwrap_or_else(|| external.to_owned());
    state
        .store()
        .account(&local)
        .await?
        .ok_or_else(|| ApiError::not_found("No such user"))
}

async fn resolve_note_target(
    state: &AppState,
    viewer_id: &str,
    external: &str,
    not_found_message: &str,
) -> ApiResult<StatusRow> {
    let local = external_ids::resolve(state.store().pool(), "status", external)
        .await?
        .ok_or_else(|| ApiError::not_found(not_found_message))?;
    let row = statuses::by_id(state.store().pool(), &local)
        .await?
        .ok_or_else(|| ApiError::not_found(not_found_message))?;
    if crate::statuses::can_view_for_viewer(state, Some(viewer_id), &row).await? {
        Ok(row)
    } else {
        Err(ApiError::not_found(not_found_message))
    }
}

async fn resolve_visible_note(
    state: &AppState,
    viewer_id: &str,
    external: &str,
) -> ApiResult<StatusRow> {
    resolve_note_target(state, viewer_id, external, "No such note").await
}

async fn meta(State(state): State<AppState>) -> Json<Meta> {
    let instance = state.instance();
    Json(Meta {
        name: instance.title.clone(),
        version: instance.version.clone(),
        uri: instance.base_url.clone(),
        description: Some(instance.description.clone()),
        disable_registration: false,
        max_note_text_length: STATUS_MAX_CHARS,
    })
}

async fn me(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<TokenBody>,
) -> ApiResult<Json<User>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    auth.require_scope("read")?;
    Ok(Json(user_for(&state, &auth.0.account).await?))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UserBody {
    #[serde(default)]
    i: Option<String>,
    #[serde(default)]
    user_id: Option<String>,
    #[serde(default)]
    username: Option<String>,
    #[serde(default)]
    host: Option<String>,
}

async fn show_user(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<UserBody>,
) -> ApiResult<Json<User>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    if let Some(host) = body.host.as_deref().filter(|host| !host.is_empty()) {
        if host != state.instance().domain {
            return Err(ApiError::not_found(
                "Remote users are not served by this endpoint",
            ));
        }
    }
    let account = match (body.user_id.as_deref(), body.username.as_deref()) {
        (Some(user_id), _) => {
            let local = external_ids::resolve(state.store().pool(), "account", user_id)
                .await?
                .unwrap_or_else(|| user_id.to_owned());
            state.store().account(&local).await?
        }
        (None, Some(username)) => {
            accounts::local_by_username(state.store().pool(), username).await?
        }
        (None, None) => return Err(ApiError::unprocessable("userId or username is required")),
    }
    .ok_or_else(|| ApiError::not_found("No such user"))?;
    if !crate::visibility::account_viewable(&state, &account, Some(&auth.0.account.id)).await? {
        return Err(ApiError::not_found("No such user"));
    }
    Ok(Json(user_for(&state, &account).await?))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TimelineBody {
    #[serde(default)]
    i: Option<String>,
    #[serde(default)]
    limit: Option<u32>,
    #[serde(default)]
    until_id: Option<String>,
    #[serde(default)]
    since_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UserNoteBody {
    #[serde(default)]
    i: Option<String>,
    user_id: String,
    #[serde(default)]
    limit: Option<u32>,
    #[serde(default)]
    until_id: Option<String>,
}

async fn user_notes(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<UserNoteBody>,
) -> ApiResult<Json<Vec<Note>>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    let account = resolve_account(&state, &body.user_id).await?;
    if !crate::visibility::account_viewable(&state, &account, Some(&auth.0.account.id)).await? {
        return Err(ApiError::not_found("No such user"));
    }
    let mut params = PageParams::new();
    params.limit = body.limit;
    if let Some(until) = body.until_id.as_deref() {
        let local = external_ids::resolve(state.store().pool(), "status", until)
            .await?
            .ok_or_else(|| ApiError::unprocessable("untilId is not a known note"))?;
        params.max_id = Some(
            local
                .parse::<Id>()
                .map_err(|_| ApiError::unprocessable("untilId is not a known note"))?,
        );
    }
    let page = statuses::account_page(state.store().pool(), &account.id, params).await?;
    let ids: Vec<String> = page.items.iter().map(|row| row.id.clone()).collect();
    let reads = page_reads(&state, &ids, std::slice::from_ref(&account.id)).await?;
    let mut notes = Vec::with_capacity(page.items.len());
    for row in &page.items {
        notes.push(
            note_for(
                &state,
                row,
                &account,
                Some(&auth.0.account.id),
                Some(&reads),
            )
            .await?,
        );
    }
    Ok(Json(notes))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FollowBody {
    #[serde(default)]
    i: Option<String>,
    user_id: String,
}

async fn follow_user(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<FollowBody>,
) -> ApiResult<Json<User>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    auth.require_scope("write:follows")?;
    crate::auth::require_confirmed_email(&state, &auth.0.account.id).await?;
    let target = resolve_account(&state, &body.user_id).await?;
    let outcome = social::follow(
        state.store().pool(),
        &auth.0.account.id,
        &target.id,
        true,
        false,
    )
    .await?;
    if outcome == social::FollowOutcome::Following {
        social::notify(
            state.store().pool(),
            &target.id,
            "follow",
            &auth.0.account.id,
            None,
        )
        .await?;
    }
    Ok(Json(user_for(&state, &target).await?))
}

async fn unfollow_user(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<FollowBody>,
) -> ApiResult<Json<User>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    auth.require_scope("write:follows")?;
    let target = resolve_account(&state, &body.user_id).await?;
    social::unfollow(state.store().pool(), &auth.0.account.id, &target.id).await?;
    Ok(Json(user_for(&state, &target).await?))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FavoriteBody {
    #[serde(default)]
    i: Option<String>,
    note_id: String,
}

async fn favorite_note(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<FavoriteBody>,
) -> ApiResult<Json<Note>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    auth.require_scope("write:favourites")?;
    let row = resolve_visible_note(&state, &auth.0.account.id, &body.note_id).await?;
    social::favourite(state.store().pool(), &auth.0.account.id, &row.id).await?;
    let account = state
        .store()
        .account(&row.account_id)
        .await?
        .ok_or_else(|| ApiError::not_found("No such note"))?;
    Ok(Json(
        note_for(&state, &row, &account, Some(&auth.0.account.id), None).await?,
    ))
}

async fn unfavorite_note(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<FavoriteBody>,
) -> ApiResult<Json<Note>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    auth.require_scope("write:favourites")?;
    let row = resolve_visible_note(&state, &auth.0.account.id, &body.note_id).await?;
    social::unfavourite(state.store().pool(), &auth.0.account.id, &row.id).await?;
    let account = state
        .store()
        .account(&row.account_id)
        .await?
        .ok_or_else(|| ApiError::not_found("No such note"))?;
    Ok(Json(
        note_for(&state, &row, &account, Some(&auth.0.account.id), None).await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct NotificationsBody {
    #[serde(default)]
    i: Option<String>,
    #[serde(default)]
    limit: Option<u32>,
    #[serde(default)]
    until_id: Option<String>,
}

async fn notifications(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<NotificationsBody>,
) -> ApiResult<Json<Vec<Value>>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    auth.require_scope("read:notifications")?;
    let limit = PageSize::clamp(body.limit, nodus_server_core::limits::PAGE_MAX);
    let rows = social::notifications(
        state.store().pool(),
        &auth.0.account.id,
        body.until_id.as_deref(),
        i64::from(limit.get()),
        &[],
        Some(false),
    )
    .await?;
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(from) = state.store().account(&row.from_account_id).await? else {
            continue;
        };
        let user = user_for(&state, &from).await?;
        let note = match row.status_id.as_deref() {
            Some(id) => match statuses::by_id(state.store().pool(), id).await? {
                Some(status)
                    if crate::statuses::can_view_for_viewer(
                        &state,
                        Some(&auth.0.account.id),
                        &status,
                    )
                    .await? =>
                {
                    match state.store().account(&status.account_id).await? {
                        Some(author) => Some(
                            note_for(&state, &status, &author, Some(&auth.0.account.id), None)
                                .await?,
                        ),
                        None => None,
                    }
                }
                _ => None,
            },
            None => None,
        };
        items.push(json!({
            "id": row.id,
            "createdAt": row.created_at.to_rfc3339(),
            "type": row.kind,
            "userId": user.id,
            "user": user,
            "note": note,
            "isRead": row.seen_at.is_some(),
        }));
    }
    Ok(Json(items))
}

async fn local_timeline(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<TimelineBody>,
) -> ApiResult<Json<Vec<Note>>> {
    timeline(&state, &body, Timeline::Local, peer).await
}

async fn global_timeline(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<TimelineBody>,
) -> ApiResult<Json<Vec<Note>>> {
    timeline(&state, &body, Timeline::Global, peer).await
}

async fn home_timeline(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<TimelineBody>,
) -> ApiResult<Json<Vec<Note>>> {
    timeline(&state, &body, Timeline::Home, peer).await
}

#[derive(Clone, Copy)]
enum Timeline {
    Local,
    Global,
    Home,
}

async fn timeline(
    state: &AppState,
    body: &TimelineBody,
    timeline: Timeline,
    peer: Peer,
) -> ApiResult<Json<Vec<Note>>> {
    let mut params = nodus_server_core::pagination::PageParams::new();
    if let Some(limit) = body.limit {
        params.limit = Some(limit);
    }
    if let Some(until) = body.until_id.as_deref() {
        let local = external_ids::resolve(state.store().pool(), "status", until)
            .await?
            .ok_or_else(|| ApiError::unprocessable("untilId is not a known note"))?;
        params.max_id = Some(
            local
                .parse::<Id>()
                .map_err(|_| ApiError::unprocessable("untilId is not a known note"))?,
        );
    }
    if let Some(since) = body.since_id.as_deref() {
        let local = external_ids::resolve(state.store().pool(), "status", since)
            .await?
            .ok_or_else(|| ApiError::unprocessable("sinceId is not a known note"))?;
        params.since_id = Some(
            local
                .parse::<Id>()
                .map_err(|_| ApiError::unprocessable("sinceId is not a known note"))?,
        );
    }
    let (page, viewer_id) = match timeline {
        Timeline::Local => (
            statuses::public_page(state.store().pool(), params, true, None).await?,
            None,
        ),
        Timeline::Global => (
            statuses::public_page(state.store().pool(), params, false, None).await?,
            None,
        ),
        Timeline::Home => {
            let auth = authenticate(state, body.i.as_deref(), peer).await?;
            auth.require_scope("read")?;
            let page =
                statuses::home_page(state.store().pool(), &auth.0.account.id, params).await?;
            (page, Some(auth.0.account.id))
        }
    };
    let ids: Vec<String> = page.items.iter().map(|row| row.id.clone()).collect();
    let mut author_ids: Vec<String> = page
        .items
        .iter()
        .map(|row| row.account_id.clone())
        .collect();
    author_ids.sort_unstable();
    author_ids.dedup();
    let hydrated = state
        .store()
        .batch()
        .accounts(&author_ids)
        .media_by_status(&ids)
        .reactions(&ids)
        .decorations(&ids, viewer_id.as_deref())
        .external_ids(&ids, &author_ids)
        .run()
        .await?;
    let reads = PageReads {
        reactions: hydrated.reactions.unwrap_or_default(),
        media: hydrated.media_by_status,
        decorations: hydrated.decorations,
        external: hydrated.external_ids,
    };
    let mut notes = Vec::with_capacity(page.items.len());
    for row in &page.items {
        let Some(account) = hydrated.accounts.get(&row.account_id) else {
            continue;
        };
        notes.push(note_for(state, row, account, viewer_id.as_deref(), Some(&reads)).await?);
    }
    Ok(Json(notes))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct NoteBody {
    #[serde(default)]
    i: Option<String>,
    note_id: String,
}

async fn show_note(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<NoteBody>,
) -> ApiResult<Json<Note>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    let mut row = resolve_visible_note(&state, &auth.0.account.id, &body.note_id).await?;
    crate::remote_counts::refresh_show(&state, &mut row).await;
    let account = state
        .store()
        .account(&row.account_id)
        .await?
        .ok_or_else(|| ApiError::not_found("No such note"))?;
    Ok(Json(
        note_for(&state, &row, &account, Some(&auth.0.account.id), None).await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateNoteBody {
    #[serde(default)]
    i: Option<String>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    cw: Option<String>,
    #[serde(default)]
    visibility: Option<NoteVisibility>,
    #[serde(default)]
    sensitive: bool,
    #[serde(default)]
    reply_id: Option<String>,
    #[serde(default)]
    renote_id: Option<String>,
    #[serde(default, alias = "fileIds")]
    file_ids: Vec<String>,
}

#[expect(
    clippy::too_many_lines,
    reason = "one handler validates note fields, attachments, and replies"
)]
async fn create_note(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<CreateNoteBody>,
) -> ApiResult<Json<Note>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    auth.require_scope("write:statuses")?;
    crate::auth::require_confirmed_email(&state, &auth.0.account.id).await?;
    let attachments = media::by_ids(state.store().pool(), &body.file_ids).await?;
    if attachments.len() != body.file_ids.len()
        || attachments.iter().any(|attachment| {
            attachment.account_id != auth.0.account.id || attachment.status_id.is_some()
        })
    {
        return Err(ApiError::unprocessable("Unknown file id"));
    }
    let media_sensitive = attachments.iter().any(|attachment| attachment.sensitive);
    let sensitive = crate::dto::effective_sensitive(
        body.sensitive || media_sensitive,
        &auth.0.account,
        !attachments.is_empty(),
    );
    let renote_target = match body.renote_id.as_deref() {
        Some(external) => {
            let target = resolve_note_target(
                &state,
                &auth.0.account.id,
                external,
                "No such renote target",
            )
            .await?;
            if !Visibility::from_str(&target.visibility).is_ok_and(Visibility::boostable) {
                return Err(ApiError::unprocessable("This note cannot be renoted"));
            }
            Some(target)
        }
        None => None,
    };
    let text = body.text.unwrap_or_default();
    if renote_target.is_none() && text.trim().is_empty() {
        return Err(ApiError::unprocessable("text is required"));
    }
    if text.chars().count() > usize::try_from(STATUS_MAX_CHARS).unwrap_or(usize::MAX) {
        return Err(ApiError::unprocessable("text is too long"));
    }
    let reply_target = match body.reply_id.as_deref() {
        Some(external) => {
            let reply =
                resolve_note_target(&state, &auth.0.account.id, external, "No such reply target")
                    .await?;
            Some(reply)
        }
        None => None,
    };
    let mention_ids = crate::statuses::resolve_mentions(&state, &text).await?;
    let tags = crate::statuses::extract_tags(&text);
    let id = Id::new().to_string();
    let html = format!("<p>{}</p>", escape_html(&text).replace('\n', "<br>"));
    let cw = body.cw.unwrap_or_default();
    let row = statuses::create(
        state.store().pool(),
        &statuses::NewStatus {
            id: &id,
            account_id: &auth.0.account.id,
            content: &text,
            content_html: &html,
            content_source: Some(&text),
            content_format: "mfm",
            spoiler_text: &cw,
            visibility: visibility_in(body.visibility),
            sensitive,
            in_reply_to_id: reply_target.as_ref().map(|reply| reply.id.as_str()),
            in_reply_to_account_id: reply_target.as_ref().map(|reply| reply.account_id.as_str()),
            reblog_of_id: renote_target.as_ref().map(|target| target.id.as_str()),
            language: None,
        },
        &body.file_ids,
        &mention_ids,
        &tags,
    )
    .await?;
    // A note is a local status with followers like any other: it fans out the same way.
    crate::home::fan_out(&state, &row).await;
    // A note is a local status: the same rules that read a Mastodon post read this one.
    crate::rulewatch::screen(
        state.store().pool(),
        "local",
        &row.id,
        &auth.0.account.id,
        &row.content,
    )
    .await;
    crate::statuses::notify_mentions(
        state.store().pool(),
        &auth.0.account.id,
        &row.id,
        reply_target.as_ref().map(|reply| reply.account_id.as_str()),
        &mention_ids,
    )
    .await?;
    crate::federated_media::record_local_status_emoji_refs(
        &state,
        &auth.0.account.id,
        &row.id,
        &[&row.content, &row.spoiler_text],
    )
    .await;
    if let Some(target) = &renote_target {
        social::notify(
            state.store().pool(),
            &target.account_id,
            "reblog",
            &auth.0.account.id,
            Some(&target.id),
        )
        .await?;
    }
    if row.visibility == "public" {
        events::append(
            state.store().pool(),
            "timeline:local",
            "status",
            &json!({ "status_id": row.id }),
        )
        .await?;
    }
    let account = state
        .store()
        .account(&row.account_id)
        .await?
        .ok_or_else(|| ApiError::not_found("No such note"))?;
    Ok(Json(
        note_for(&state, &row, &account, Some(&auth.0.account.id), None).await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeleteBody {
    #[serde(default)]
    i: Option<String>,
    note_id: String,
}

async fn delete_note(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<DeleteBody>,
) -> ApiResult<Json<Value>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    auth.require_scope("write:statuses")?;
    let local = external_ids::resolve(state.store().pool(), "status", &body.note_id)
        .await?
        .unwrap_or_else(|| body.note_id.clone());
    let author = statuses::by_id(state.store().pool(), &local)
        .await?
        .map(|row| row.account_id);
    if !statuses::delete_owned(state.store().pool(), &local, &auth.0.account.id).await? {
        return Err(ApiError::not_found("No such note"));
    }
    crate::federated_media::clear_status_media_references(&state, &local).await;
    if let Some(author) = author {
        crate::home::hide(&state, &author, &local).await;
    }
    events::append(
        state.store().pool(),
        "timeline:local",
        "delete",
        &json!({ "status_id": local }),
    )
    .await?;
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize)]
struct StreamingQuery {
    #[serde(default)]
    i: Option<String>,
}

async fn streaming(
    State(state): State<AppState>,
    Query(query): Query<StreamingQuery>,
    peer: Peer,
    upgrade: WebSocketUpgrade,
) -> Response {
    let Some(token) = query.i else {
        return ApiError::unauthorized("token is required").into_response();
    };
    // The socket tails the public local timeline, so the token has to be one that may read
    // statuses; the WebSocket upgrade cannot go through `authenticate`'s `Json` body.
    match crate::auth::authenticate(&state, &token, peer).await {
        Ok(account) => {
            if let Err(error) = Auth(account).require_scope("read:statuses") {
                return error.into_response();
            }
        }
        Err(error) => return error.into_response(),
    }
    upgrade.on_upgrade(move |socket| stream_events(state, socket))
}

async fn stream_events(state: AppState, socket: WebSocket) {
    let (mut sink, mut source) = socket.split();
    let _ = sink
        .send(Message::Text(r#"{"type":"connected","body":{}}"#.into()))
        .await;
    let mut last = events::root(state.store().pool(), "timeline:local")
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = tick.tick() => {
                let rows = events::after(state.store().pool(), "timeline:local", &last, 50)
                    .await
                    .unwrap_or_default();
                for row in rows {
                    last.clone_from(&row.hash);
                    if row.kind == "status" {
                        if let Some(status_id) =
                            row.payload.get("status_id").and_then(Value::as_str)
                        {
                            if matches!(
                                statuses::by_id(state.store().pool(), status_id).await,
                                Ok(Some(status)) if status.visibility != "public"
                            ) {
                                continue;
                            }
                        }
                    }
                    let body = json!({
                        "id": row.id,
                        "type": "note",
                        "body": row.payload,
                    });
                    if sink.send(Message::Text(body.to_string().into())).await.is_err() {
                        return;
                    }
                }
            }
            message = source.next() => {
                match message {
                    Some(Ok(Message::Close(_)) | Err(_)) | None => return,
                    Some(Ok(Message::Ping(payload))) => {
                        if sink.send(Message::Pong(payload)).await.is_err() {
                            return;
                        }
                    }
                    Some(Ok(_)) => {}
                }
            }
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReactionBody {
    #[serde(default)]
    i: Option<String>,
    note_id: String,
    reaction: String,
}

async fn create_reaction(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<ReactionBody>,
) -> ApiResult<Json<Value>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    auth.require_scope("write")?;
    let row = resolve_visible_note(&state, &auth.0.account.id, &body.note_id).await?;
    let origin_host = crate::reactions::host_of(row.uri.as_deref())
        .unwrap_or_else(|| state.instance().domain.clone());
    let normalized = crate::reactions::normalize_reaction(
        &body.reaction,
        &state.instance().domain,
        Some(origin_host.as_str()),
    );
    let reaction =
        Reaction::parse(&normalized).map_err(|error| ApiError::unprocessable(error.to_string()))?;
    statuses::set_reaction(
        state.store().pool(),
        &row.id,
        &auth.0.account.id,
        reaction.as_str(),
    )
    .await?;
    // A Misskey reaction is also a favourite, matching the Mastodon-facing endpoint.
    social::favourite(state.store().pool(), &auth.0.account.id, &row.id).await?;
    crate::federated_media::refresh_status_reaction_emoji_refs(&state, &row.id).await;
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeleteReactionBody {
    #[serde(default)]
    i: Option<String>,
    note_id: String,
}

async fn delete_reaction(
    State(state): State<AppState>,
    peer: Peer,
    Json(body): Json<DeleteReactionBody>,
) -> ApiResult<Json<Value>> {
    let auth = authenticate(&state, body.i.as_deref(), peer).await?;
    auth.require_scope("write")?;
    let row = resolve_visible_note(&state, &auth.0.account.id, &body.note_id).await?;
    statuses::remove_reaction(state.store().pool(), &row.id, &auth.0.account.id).await?;
    social::unfavourite(state.store().pool(), &auth.0.account.id, &row.id).await?;
    crate::federated_media::refresh_status_reaction_emoji_refs(&state, &row.id).await;
    Ok(Json(json!({})))
}
