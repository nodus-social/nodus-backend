//! The Nodus performance surface: capabilities and hash-chain sync.
//!
//! Everything here is additive. A Mastodon client never calls it; a client that
//! negotiated `nodus-1` uses it to replace a timeline refresh with a diff.

use std::collections::HashMap;

use axum::extract::State;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;

use nodus_server_core::id::Id;
use nodus_server_core::pagination::PageParams;
use nodus_server_sdk::nodus::{
    BatchCall, BatchResponse, BatchResult, SyncDiff, SyncEvent, SyncRoot, Verb, CONTRACT_VERSION,
};
use nodus_server_store::{accounts, events, statuses};

use crate::auth::Auth;
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

/// The Nodus routes, without a state attached.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/nodus/capabilities", get(capabilities))
        .route("/api/v1/nodus/batch", post(batch))
        .route("/api/v1/nodus/events", get(events_gone))
        .route("/api/v1/nodus/sync/root", get(root))
        .route("/api/v1/nodus/sync/diff", post(diff))
        .route("/api/v1/nodus/account/role", get(account_role))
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
                        Some(account) => (
                            Some(
                                serde_json::to_value(
                                    status_document(&state, &row, &account).await?,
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
                let mut original_ids: Vec<String> = page
                    .items
                    .iter()
                    .filter_map(|row| row.reblog_of_id.clone())
                    .collect();
                original_ids.sort_unstable();
                original_ids.dedup();
                let originals = statuses::by_ids(state.store().pool(), &original_ids).await?;
                let original_rows: HashMap<&str, &statuses::StatusRow> =
                    originals.iter().map(|row| (row.id.as_str(), row)).collect();
                let mut author_ids: Vec<String> = page
                    .items
                    .iter()
                    .map(|row| row.account_id.clone())
                    .collect();
                author_ids.extend(originals.iter().map(|row| row.account_id.clone()));
                author_ids.sort_unstable();
                author_ids.dedup();
                let mut status_ids: Vec<String> =
                    page.items.iter().map(|row| row.id.clone()).collect();
                status_ids.extend(originals.iter().map(|row| row.id.clone()));
                status_ids.sort_unstable();
                status_ids.dedup();
                let hydrated = state
                    .store()
                    .batch()
                    .accounts(&author_ids)
                    .reactions(&status_ids)
                    .run()
                    .await?;
                let authors = hydrated.accounts;
                let reactions = hydrated.reactions.unwrap_or_default();
                let mut documents = Vec::with_capacity(page.items.len());
                for row in &page.items {
                    if let Some(account) = authors.get(&row.account_id) {
                        let original = row
                            .reblog_of_id
                            .as_deref()
                            .and_then(|original_id| original_rows.get(original_id).copied())
                            .and_then(|original| {
                                authors
                                    .get(&original.account_id)
                                    .map(|original_account| (original, original_account))
                            });
                        let mut document = crate::dto::StatusDto::from_row_with_media_and_original(
                            row,
                            account,
                            state.instance(),
                            &[],
                            original,
                        );
                        if let Some(counts) = reactions.get(&row.id) {
                            document.reactions.clone_from(counts);
                        }
                        documents.push(document);
                    }
                }
                crate::link_preview::attach_stored_for_dtos(&state, &mut documents).await;
                let mut items = Vec::with_capacity(documents.len());
                for document in documents {
                    items.push(
                        serde_json::to_value(document).map_err(|error| serialise_error(&error))?,
                    );
                }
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

async fn status_document(
    state: &AppState,
    row: &statuses::StatusRow,
    account: &accounts::AccountRow,
) -> ApiResult<crate::dto::StatusDto> {
    let original = match &row.reblog_of_id {
        Some(original_id) => match statuses::by_id(state.store().pool(), original_id).await? {
            Some(original) => state
                .store()
                .account(&original.account_id)
                .await?
                .map(|original_account| (original, original_account)),
            None => None,
        },
        None => None,
    };
    let mut dto = crate::dto::StatusDto::from_row_with_media_and_original(
        row,
        account,
        state.instance(),
        &[],
        original
            .as_ref()
            .map(|(original, original_account)| (original, original_account)),
    );
    let pool = state.store().pool();
    dto.reactions = statuses::reactions(pool, &row.id).await?;
    if let Some(reblog) = dto.reblog.as_mut() {
        reblog.reactions = statuses::reactions(pool, &reblog.id).await?;
    }
    crate::link_preview::attach_stored_for_dtos(state, std::slice::from_mut(&mut dto)).await;
    Ok(dto)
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
