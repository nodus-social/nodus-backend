//! The Nodus performance surface: capabilities and hash-chain sync.
//!
//! Everything here is additive. A Mastodon client never calls it; a client that
//! negotiated `nodus-1` uses it to replace a timeline refresh with a diff.

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use nodus_server_core::id::Id;
use nodus_server_core::pagination::PageParams;
use nodus_server_sdk::nodus::{
    BatchCall, BatchResponse, BatchResult, SyncDiff, SyncEvent, SyncRoot, Verb, CONTRACT_VERSION,
};
use nodus_server_store::{events, statuses};

use crate::auth::Auth;
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

/// The Nodus routes, without a state attached.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/nodus/capabilities", get(capabilities))
        .route("/api/v1/nodus/media/referenced", get(media_referenced))
        .route("/api/v1/nodus/batch", post(batch))
        .route("/api/v1/nodus/events", get(events_gone))
        .route("/api/v1/nodus/sync/root", get(root))
        .route("/api/v1/nodus/sync/diff", post(diff))
        .route("/api/v1/nodus/account/role", get(account_role))
        .route("/api/v1/nodus/presence", post(presence))
        .route("/api/v1/nodus/social", get(get_social).patch(update_social))
        .route(
            "/api/v1/nodus/emojis",
            get(list_user_emojis).post(create_user_emoji),
        )
        .route(
            "/api/v1/nodus/emojis/{shortcode}",
            delete(delete_user_emoji),
        )
        .route(
            "/api/v1/nodus/remote-timeline",
            get(crate::remote_stream::get_remote_timeline),
        )
        .route(
            "/api/v1/nodus/remote-timeline/stream",
            get(crate::remote_stream::stream_remote_timeline),
        )
        .merge(crate::client_metadata::router())
}

#[derive(Debug, serde::Serialize)]
struct AccountRoleDto {
    /// `none`, `moderator` or `admin`.
    role: String,
    /// What this particular token may do, which can be narrower than the role: an
    /// administrator whose token only asked for `read` cannot write with it either.
    scopes: Vec<String>,
}

/// Which door this account walks through, so a console can offer the right one before it
/// tries an admin route at all.
///
/// Any signed-in account may ask: a plain user is told `none` and to ask an administrator,
/// rather than being walked into a permission error that only a database edit could fix.
async fn account_role(auth: Auth) -> Json<AccountRoleDto> {
    Json(AccountRoleDto {
        role: auth.0.account.staff_role.clone(),
        scopes: auth.0.scopes.clone(),
    })
}

/// Default maximum number of personal custom emojis per local user.
const DEFAULT_USER_EMOJI_LIMIT: i64 = 20;

fn user_emoji_limit() -> i64 {
    std::env::var("NODUS_USER_EMOJI_LIMIT")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|v| (0..=500).contains(v))
        .unwrap_or(DEFAULT_USER_EMOJI_LIMIT)
}

fn valid_collection_visibility(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "public" => Some("public"),
        "followers" => Some("followers"),
        "private" | "hidden" | "specified" => Some("private"),
        _ => None,
    }
}

/// `POST /api/v1/nodus/presence` — refreshes the signed-in user's online presence.
/// The `Auth` extractor already records activity for every authenticated request (throttled
/// to once per minute), so the explicit heartbeat only needs to answer success.
async fn presence(
    State(_state): State<AppState>,
    _auth: Auth,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(serde_json::json!({ "ok": true })))
}

#[derive(Debug, Serialize)]
struct SocialPreferencesDto {
    is_cat: bool,
    online_status_visibility: String,
    followers_visibility: String,
    following_visibility: String,
    avatar_decorations: Vec<serde_json::Value>,
}

async fn get_social(
    State(state): State<AppState>,
    auth: Auth,
) -> ApiResult<Json<SocialPreferencesDto>> {
    let row = state
        .store()
        .account(&auth.0.account.id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    Ok(Json(SocialPreferencesDto {
        is_cat: row.is_cat,
        online_status_visibility: row.online_status_visibility,
        followers_visibility: row.followers_visibility,
        following_visibility: row.following_visibility,
        avatar_decorations: crate::roles::dto_decorations(
            &row.avatar_decorations,
            state.instance(),
        ),
    }))
}

#[derive(Debug, Deserialize)]
struct UpdateSocialRequest {
    is_cat: Option<bool>,
    online_status_visibility: Option<String>,
    followers_visibility: Option<String>,
    following_visibility: Option<String>,
    avatar_decorations: Option<serde_json::Value>,
}

async fn update_social(
    State(state): State<AppState>,
    auth: Auth,
    Json(body): Json<UpdateSocialRequest>,
) -> ApiResult<Json<SocialPreferencesDto>> {
    auth.require_scope("write:accounts")?;
    let online_vis = match body.online_status_visibility.as_deref() {
        Some(raw) => Some(
            valid_collection_visibility(raw)
                .ok_or_else(|| ApiError::unprocessable("invalid online_status_visibility"))?,
        ),
        None => None,
    };
    let followers_vis = match body.followers_visibility.as_deref() {
        Some(raw) => Some(
            valid_collection_visibility(raw)
                .ok_or_else(|| ApiError::unprocessable("invalid followers_visibility"))?,
        ),
        None => None,
    };
    let following_vis = match body.following_visibility.as_deref() {
        Some(raw) => Some(
            valid_collection_visibility(raw)
                .ok_or_else(|| ApiError::unprocessable("invalid following_visibility"))?,
        ),
        None => None,
    };
    let sanitized_decorations = match body.avatar_decorations.as_ref() {
        Some(raw) => {
            let wrapper = serde_json::json!({ "avatarDecorations": raw });
            let parsed = crate::roles::from_misskey_show_decorations(&wrapper).unwrap_or_default();
            Some(crate::roles::stored_decorations(&parsed))
        }
        None => None,
    };
    let prefs = nodus_server_store::accounts::SocialPreferences {
        is_cat: body.is_cat,
        online_status_visibility: online_vis,
        followers_visibility: followers_vis,
        following_visibility: following_vis,
        avatar_decorations: sanitized_decorations.as_ref(),
    };
    let row = nodus_server_store::accounts::update_social_preferences(
        state.store().pool(),
        &auth.0.account.id,
        &prefs,
    )
    .await?
    .ok_or_else(|| ApiError::not_found("Record not found"))?;
    Ok(Json(SocialPreferencesDto {
        is_cat: row.is_cat,
        online_status_visibility: row.online_status_visibility,
        followers_visibility: row.followers_visibility,
        following_visibility: row.following_visibility,
        avatar_decorations: crate::roles::dto_decorations(
            &row.avatar_decorations,
            state.instance(),
        ),
    }))
}

#[derive(Debug, Serialize)]
struct UserEmojiListDto {
    limit: i64,
    used: usize,
    emojis: Vec<crate::discovery::EmojiDto>,
}

async fn list_user_emojis(
    State(state): State<AppState>,
    auth: Auth,
) -> ApiResult<Json<UserEmojiListDto>> {
    let rows = nodus_server_store::collections::user_custom_emojis(
        state.store().pool(),
        &auth.0.account.id,
    )
    .await?;
    let emojis: Vec<crate::discovery::EmojiDto> = rows
        .into_iter()
        .map(|row| crate::discovery::EmojiDto {
            shortcode: row.shortcode,
            url: row.url,
            category: row.category,
            visible_in_picker: row.visible_in_picker,
        })
        .collect();
    let used = emojis.len();
    Ok(Json(UserEmojiListDto {
        limit: user_emoji_limit(),
        used,
        emojis,
    }))
}

#[derive(Debug, Deserialize)]
struct CreateUserEmojiRequest {
    shortcode: String,
    url: String,
    category: Option<String>,
}

fn valid_shortcode(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_matches(':');
    if trimmed.len() < 2
        || trimmed.len() > 64
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return None;
    }
    Some(trimmed.to_owned())
}

async fn create_user_emoji(
    State(state): State<AppState>,
    auth: Auth,
    Json(body): Json<CreateUserEmojiRequest>,
) -> ApiResult<Json<crate::discovery::EmojiDto>> {
    auth.require_scope("write:accounts")?;
    let shortcode = valid_shortcode(&body.shortcode).ok_or_else(|| {
        ApiError::unprocessable("invalid shortcode (2-64 ASCII letters, digits, _ or -)")
    })?;
    let url = crate::emoji::sanitize_url(&body.url)
        .ok_or_else(|| ApiError::unprocessable("invalid emoji URL (must be http or https)"))?;
    let category = body
        .category
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(64).collect::<String>());
    let limit = user_emoji_limit();
    match nodus_server_store::collections::create_user_custom_emoji(
        state.store().pool(),
        &auth.0.account.id,
        &shortcode,
        &url,
        category.as_deref(),
        limit,
    )
    .await?
    {
        Ok(row) => Ok(Json(crate::discovery::EmojiDto {
            shortcode: row.shortcode,
            url: row.url,
            category: row.category,
            visible_in_picker: row.visible_in_picker,
        })),
        Err("emoji_limit_reached") => Err(ApiError::unprocessable(format!(
            "Personal custom emoji limit reached ({limit})"
        ))),
        Err(_) => Err(ApiError::unprocessable(
            "You already have an emoji with that shortcode",
        )),
    }
}

async fn delete_user_emoji(
    State(state): State<AppState>,
    auth: Auth,
    Path(shortcode): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    auth.require_scope("write:accounts")?;
    let deleted = nodus_server_store::collections::delete_user_custom_emoji(
        state.store().pool(),
        &auth.0.account.id,
        shortcode.trim().trim_matches(':'),
    )
    .await?;
    if !deleted {
        return Err(ApiError::not_found("Emoji not found"));
    }
    Ok(Json(serde_json::json!({ "deleted": true })))
}

/// Rejects a collection the caller may not read, before any row is touched.
///
/// Authored for the sync routes, which used to branch on the answer; `snapshot` was the
/// reader that needed the distinction and it is gone, so this now only authorises.
fn authorize_collection(collection: &str, viewer_id: &str) -> ApiResult<()> {
    if collection.trim().is_empty() {
        return Err(ApiError::unprocessable("collection is required"));
    }
    if collection == "timeline:local" {
        return Ok(());
    }
    if let Some(actor) = collection.strip_prefix("timeline:") {
        if actor.is_empty() {
            return Err(ApiError::unprocessable("unknown collection"));
        }
        if actor != viewer_id {
            return Err(ApiError::forbidden(
                "cannot access another account's collection",
            ));
        }
        return Ok(());
    }
    Err(ApiError::unprocessable("unknown collection"))
}

/// The scope one batch call reads with, named per verb rather than per batch: a `push`-only
/// or `write`-only token asking for a status or a timeline reads the same rows the Mastodon
/// routes guard with `read:statuses`, and an account lookup the ones behind `read:accounts`.
fn scope_of(verb: &Verb) -> &'static str {
    match verb {
        Verb::Account { .. } => "read:accounts",
        Verb::Status { .. } | Verb::Context { .. } | Verb::Timeline { .. } => "read:statuses",
    }
}

/// Authorises every call before any of them runs: a batch is one request, so a single call
/// the token cannot make refuses the batch rather than half-answering it.
fn authorize_calls(auth: &Auth, calls: &[BatchCall]) -> ApiResult<()> {
    for call in calls {
        auth.require_scope(scope_of(&call.call))?;
    }
    Ok(())
}

/// `GET /api/v1/nodus/events` — retired, and answered rather than removed.
///
/// It was the nodus-1 SSE tail of the same `events` table `/api/v1/streaming` now tails,
/// and nothing under `web/`, `sdk/` or `server-sdk/` ever subscribed to it. It is a `410`
/// rather than a deleted route because an SSE client cannot tell a `404` from a dropped
/// connection: it reconnects on both, forever. A `410` with the replacement in the body is
/// the one answer that stops the loop and tells the next reader where the surface went.
async fn events_gone() -> ApiError {
    ApiError::new(
        axum::http::StatusCode::GONE,
        "this endpoint was replaced by /api/v1/streaming",
    )
}

/// The capability vocabulary, as `GET /api/v1/meta` publishes it.
///
/// This document is a view of that one list, not a second one: `features` here is
/// [`crate::meta::features`], the same list `/api/v1/meta` answers, so
/// `/api/v1/nodus/capabilities` is a subset of the same set with the same meaning — in
/// practice, equal to it. The earlier
/// `["batch", "events", "state_sync"]` was a second vocabulary for the same idea:
/// `state_sync` named nothing a client could call, and none of the three told a console
/// anything `/api/v1/meta` did not. Only `contract` is this document's own; it says which
/// dialect answered, not what the instance can do. `tests/capabilities.rs` asserts that the
/// two lists are the same set.
#[derive(Debug, serde::Serialize)]
struct CapabilitiesDto {
    contract: String,
    features: Vec<String>,
}

async fn capabilities() -> Json<CapabilitiesDto> {
    Json(CapabilitiesDto {
        contract: CONTRACT.to_owned(),
        features: crate::meta::features(),
    })
}

#[derive(Debug, Deserialize)]
struct ReferencedMediaQuery {
    url: Option<String>,
}

/// The longest remote image URL the proxy and this checker accept.
const MAX_REFERENCED_MEDIA_URL_BYTES: usize = 2048;

/// The stored spelling of a valid remote image target, when `raw` is an absolute `https`
/// URL within the proxy's bound.
fn valid_referenced_media_url(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_REFERENCED_MEDIA_URL_BYTES {
        return None;
    }
    let parsed = url::Url::parse(trimmed).ok()?;
    (parsed.scheme() == "https" && parsed.host_str().is_some()).then_some(trimmed)
}

/// `GET /api/v1/nodus/media/referenced?url=…` — whether the database references a remote
/// image URL.
///
/// The web shell's `/public-api/image` proxy asks this before fetching a third-party
/// picture, so an arbitrary internet URL cannot be relayed on this origin's name. The
/// route requires no token because the proxy is public; it answers only a boolean and
/// never fetches anything. `204` means referenced, `404` means not referenced, and a
/// missing, non-`https`, or over-long URL is `400`.
async fn media_referenced(
    State(state): State<AppState>,
    Query(query): Query<ReferencedMediaQuery>,
) -> Result<Response, ApiError> {
    let Some(raw) = query.url.as_deref() else {
        return Err(ApiError::new(StatusCode::BAD_REQUEST, "url is required"));
    };
    let Some(url) = valid_referenced_media_url(raw) else {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "url must be an absolute https URL of at most 2048 bytes",
        ));
    };
    let referenced =
        nodus_server_store::media_refs::url_referenced(state.store().pool(), url).await?;
    if referenced {
        Ok(StatusCode::NO_CONTENT.into_response())
    } else {
        Err(ApiError::not_found("media URL is not referenced"))
    }
}

async fn batch(
    State(state): State<AppState>,
    auth: Auth,
    Json(calls): Json<Vec<BatchCall>>,
) -> ApiResult<Json<BatchResponse>> {
    if calls.len() > 20 {
        return Err(ApiError::unprocessable("at most 20 calls per batch"));
    }
    authorize_calls(&auth, &calls)?;
    let mut results = Vec::with_capacity(calls.len());
    for call in calls {
        let (value, error) = match call.call {
            Verb::Account { id } => match state.store().account(&id).await? {
                Some(account) if account.deleted_at.is_none() => {
                    let pictures = state
                        .store()
                        .batch()
                        .profile_pictures(std::slice::from_ref(&account.id))
                        .run()
                        .await?;
                    let mut documents = crate::dto::accounts_with_pictures(
                        std::slice::from_ref(&account),
                        &pictures,
                        state.instance(),
                    );
                    (
                        Some(
                            serde_json::to_value(documents.pop().expect("one account"))
                                .map_err(|error| serialise_error(&error))?,
                        ),
                        None,
                    )
                }
                _ => (None, Some("account not found".to_owned())),
            },
            Verb::Status { id } => match statuses::by_id(state.store().pool(), &id).await? {
                Some(row) if crate::statuses::can_view(&state, Some(&auth), &row).await? => {
                    match state.store().account(&row.account_id).await? {
                        Some(_) => (
                            Some(
                                serde_json::to_value(
                                    crate::statuses::dto(&state, &row, Some(&auth)).await?,
                                )
                                .map_err(|error| serialise_error(&error))?,
                            ),
                            None,
                        ),
                        None => (None, Some("status author not found".to_owned())),
                    }
                }
                _ => (None, Some("status not found".to_owned())),
            },
            Verb::Timeline {
                name,
                max_id,
                limit,
            } => {
                let mut params = PageParams::new();
                params.limit = limit;
                if let Some(max_id) = max_id.as_deref() {
                    params.max_id = Some(
                        max_id
                            .parse::<Id>()
                            .map_err(|_| ApiError::unprocessable("max_id is not an id"))?,
                    );
                }
                let local = !name.contains("global") && !name.contains("federated");
                // The viewer is passed through so the hosts they blocked are hidden here
                // exactly as they are on `/api/v1/timelines/public`.
                let page = statuses::public_page(
                    state.store().pool(),
                    params,
                    local,
                    Some(&auth.0.account.id),
                )
                .await?;
                let (documents, _, _) = crate::pages::hydrate_public_statuses(
                    &state,
                    page.items,
                    Some(&auth.0.account.id),
                    &[],
                    None,
                )
                .await?;
                let items = documents
                    .into_iter()
                    .map(serde_json::to_value)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| serialise_error(&error))?;
                (Some(serde_json::Value::Array(items)), None)
            }
            Verb::Context { .. } => (
                None,
                Some("context is not implemented in batch yet".to_owned()),
            ),
        };
        results.push(BatchResult {
            id: call.id,
            value,
            error,
        });
    }
    Ok(Json(BatchResponse { results }))
}

fn serialise_error(error: &serde_json::Error) -> ApiError {
    ApiError::new(
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        error.to_string(),
    )
}

#[derive(Debug, Deserialize)]
struct RootQuery {
    collection: String,
}

async fn root(
    State(state): State<AppState>,
    auth: Auth,
    axum::extract::Query(query): axum::extract::Query<RootQuery>,
) -> ApiResult<Json<SyncRoot>> {
    auth.require_scope("read:statuses")?;
    authorize_collection(&query.collection, &auth.0.account.id)?;
    let hash = events::root(state.store().pool(), &query.collection)
        .await?
        .unwrap_or_default();
    let count = events::count(state.store().pool(), &query.collection).await?;
    Ok(Json(SyncRoot {
        collection: query.collection,
        hash,
        count: u64::try_from(count).unwrap_or_default(),
    }))
}

#[derive(Debug, Deserialize)]
struct DiffBody {
    collection: String,
    since: String,
    #[serde(default)]
    limit: Option<u32>,
}

async fn diff(
    State(state): State<AppState>,
    auth: Auth,
    Json(body): Json<DiffBody>,
) -> ApiResult<Json<SyncDiff>> {
    if body.collection.trim().is_empty() || body.since.trim().is_empty() {
        return Err(ApiError::unprocessable("collection and since are required"));
    }
    auth.require_scope("read:statuses")?;
    authorize_collection(&body.collection, &auth.0.account.id)?;
    let to = events::root(state.store().pool(), &body.collection)
        .await?
        .unwrap_or_default();
    if body.since == to {
        return Ok(Json(SyncDiff {
            collection: body.collection,
            from: body.since,
            to,
            events: Vec::new(),
        }));
    }
    if !events::knows(state.store().pool(), &body.collection, &body.since).await? {
        return Err(ApiError::new(
            axum::http::StatusCode::CONFLICT,
            "history diverged; fetch the timeline and re-root",
        ));
    }
    let limit = i64::from(body.limit.unwrap_or(500).clamp(1, 500));
    let rows = events::after(state.store().pool(), &body.collection, &body.since, limit).await?;
    let events = rows
        .into_iter()
        .map(|row| SyncEvent {
            id: row.id,
            kind: row.kind,
            payload: row.payload,
        })
        .collect();
    Ok(Json(SyncDiff {
        collection: body.collection,
        from: body.since,
        to,
        events,
    }))
}

/// A stable contract string for tests and clients that only want the version.
pub const CONTRACT: &str = CONTRACT_VERSION;
