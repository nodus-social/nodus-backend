//! Libraries: ordered, publishable reading lists.
//!
//! Two doors onto the same rows. The owner's endpoints under `/api/v1/libraries` are
//! scoped by the token and may see private libraries; the public endpoints under
//! `/api/v1/accounts/{id}/libraries` are readable without a token and refuse a private
//! library to everyone, the owner included, because a slug is not a capability.

use std::collections::{HashMap, HashSet};
use std::str::FromStr;

use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use nodus_server_core::limits::{LIBRARY_MAX_ITEMS, PAGE_MAX};
use nodus_server_core::{Id, PageSize};
use nodus_server_store::libraries::{
    self, CreateError, ItemsError, LibraryItemRow, LibraryPatch, LibraryRow, NewItem, NewLibrary,
    PatchError, ProgressError,
};
use nodus_server_store::media;

use crate::auth::{Auth, MaybeAuth};
use crate::body::JsonOrForm;
use crate::dto::{MediaAttachmentDto, StatusDto};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

#[derive(Debug, Serialize)]
pub struct LibraryCoverDto {
    pub id: String,
    pub url: String,
    pub preview_url: String,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub description: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct LibraryDto {
    pub id: String,
    pub slug: String,
    pub name: String,
    pub summary: String,
    pub visibility: String,
    pub format: String,
    pub cover: Option<LibraryCoverDto>,
    /// Every row, tombstones included: a gap is still an item a reader sees.
    pub item_count: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct LibraryItemDto {
    pub position: i32,
    pub status: Option<StatusDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct LibraryPageDto {
    pub library: LibraryDto,
    pub items: Vec<LibraryItemDto>,
    pub next_after_position: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct ProgressDto {
    pub status_id: Option<String>,
    pub page_index: i32,
    pub updated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct LibraryForm {
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub summary: String,
    pub format: String,
    #[serde(default)]
    pub visibility: Option<String>,
    #[serde(default)]
    pub cover_media_id: Option<String>,
}

/// Marks a field as present even when its value is `null`.
///
/// `Option<Option<T>>` alone cannot tell a missing field from an explicit `null`, and
/// clearing a cover is different from leaving it alone; this wraps the inner value as
/// present as soon as the field appears in the body.
#[expect(
    clippy::option_option,
    reason = "distinguishes an omitted JSON field from an explicit null that clears the cover"
)]
fn present_option<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Debug, Deserialize)]
pub struct LibraryPatchForm {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub visibility: Option<String>,
    #[serde(default)]
    pub format: Option<String>,
    #[serde(default, deserialize_with = "present_option")]
    pub cover_media_id: Option<Option<String>>,
    /// Accepted so a client can send back the object it was given; a different slug is a
    /// `422`, because the slug is the library's public identity.
    #[serde(default)]
    pub slug: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct LibraryPageQuery {
    pub max_id: Option<String>,
    pub limit: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub struct ItemPageQuery {
    pub after_position: Option<i32>,
    pub limit: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub struct ItemsForm {
    #[serde(default)]
    pub status_ids: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct ProgressForm {
    #[serde(default)]
    pub status_id: Option<String>,
    #[serde(default)]
    pub page_index: i32,
}

/// The router fragment, mounted by `crate::router`.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/libraries", get(list).post(create))
        .route(
            "/api/v1/libraries/{id}",
            get(show).patch(update).delete(destroy),
        )
        .route(
            "/api/v1/libraries/{id}/items",
            get(items).post(append).put(replace),
        )
        .route(
            "/api/v1/libraries/{id}/items/{position}",
            axum::routing::delete(remove),
        )
        .route(
            "/api/v1/libraries/{id}/progress",
            get(progress).put(save_progress),
        )
        .route("/api/v1/accounts/{id}/libraries", get(account_libraries))
        .route(
            "/api/v1/accounts/{id}/libraries/{slug}",
            get(account_library),
        )
        .route(
            "/api/v1/accounts/{id}/libraries/{slug}/items",
            get(account_library_items),
        )
}

/// `GET /api/v1/libraries`
pub async fn list(
    State(state): State<AppState>,
    auth: Auth,
    Query(query): Query<LibraryPageQuery>,
) -> ApiResult<Response> {
    auth.require_scope("read:statuses")?;
    let size = PageSize::default_max(query.limit);
    let cursor = parse_cursor(query.max_id.as_deref())?;
    let rows = libraries::libraries(
        state.store().pool(),
        &auth.0.account.id,
        cursor.as_deref(),
        i64::from(size.get()),
    )
    .await?;
    let next = next_cursor(&rows, size).map(|id| format!("?max_id={id}&limit={}", size.get()));
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        items.push(library_dto(&state, &row).await?);
    }
    Ok(paged_json(items, "/api/v1/libraries", next))
}

/// `POST /api/v1/libraries`
pub async fn create(
    State(state): State<AppState>,
    auth: Auth,
    JsonOrForm(form): JsonOrForm<LibraryForm>,
) -> ApiResult<Json<LibraryDto>> {
    auth.require_scope("write:statuses")?;
    let visibility = form.visibility.as_deref().unwrap_or("private");
    validate_library(
        &form.slug,
        &form.name,
        &form.summary,
        visibility,
        &form.format,
    )?;
    let new = NewLibrary {
        slug: &form.slug,
        name: form.name.trim(),
        summary: &form.summary,
        visibility,
        format: &form.format,
        cover_media_id: form.cover_media_id.as_deref(),
    };
    let row = libraries::create(state.store().pool(), &auth.0.account.id, &new)
        .await
        .map_err(create_error)?;
    Ok(Json(library_dto(&state, &row).await?))
}

/// `GET /api/v1/libraries/{id}` — the owner's view, first page included.
pub async fn show(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<LibraryPageDto>> {
    auth.require_scope("read:statuses")?;
    let row = libraries::library(state.store().pool(), &auth.0.account.id, &id)
        .await?
        .ok_or_else(|| ApiError::not_found("library does not exist"))?;
    let page = page_for(&state, &row, Some(&auth.0.account.id), -1).await?;
    Ok(Json(page))
}

/// `PATCH /api/v1/libraries/{id}`
pub async fn update(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    JsonOrForm(form): JsonOrForm<LibraryPatchForm>,
) -> ApiResult<Json<LibraryDto>> {
    auth.require_scope("write:statuses")?;
    if let Some(slug) = &form.slug {
        let current = libraries::library(state.store().pool(), &auth.0.account.id, &id)
            .await?
            .ok_or_else(|| ApiError::not_found("library does not exist"))?;
        if *slug != current.slug {
            return Err(ApiError::unprocessable("slug is immutable"));
        }
    }
    if let Some(visibility) = form.visibility.as_deref() {
        validate_visibility(visibility)?;
    }
    let patch = LibraryPatch {
        name: form.name.as_deref().map(str::trim),
        summary: form.summary.as_deref(),
        visibility: form.visibility.as_deref(),
        format: form.format.as_deref(),
        cover_media_id: form.cover_media_id.as_ref().map(|cover| cover.as_deref()),
    };
    if let Some(name) = patch.name {
        validate_name(name)?;
    }
    if let Some(summary) = patch.summary {
        validate_summary(summary)?;
    }
    if let Some(format) = patch.format {
        validate_format(format)?;
    }
    let row = libraries::update(state.store().pool(), &auth.0.account.id, &id, &patch)
        .await
        .map_err(patch_error)?;
    Ok(Json(library_dto(&state, &row).await?))
}

/// `DELETE /api/v1/libraries/{id}`
pub async fn destroy(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    auth.require_scope("write:statuses")?;
    if libraries::delete(state.store().pool(), &auth.0.account.id, &id).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::not_found("library does not exist"))
    }
}

/// `GET /api/v1/libraries/{id}/items`
pub async fn items(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    Query(query): Query<ItemPageQuery>,
) -> ApiResult<Response> {
    auth.require_scope("read:statuses")?;
    let row = libraries::library(state.store().pool(), &auth.0.account.id, &id)
        .await?
        .ok_or_else(|| ApiError::not_found("library does not exist"))?;
    let size = PageSize::default_max(query.limit);
    let after = query.after_position.unwrap_or(-1);
    let rows =
        libraries::items(state.store().pool(), &row.id, after, i64::from(size.get())).await?;
    let next = page_next(&rows, size)
        .map(|position| format!("?after_position={position}&limit={}", size.get()));
    let items = item_dtos(&state, &rows, Some(&auth.0.account.id)).await?;
    Ok(paged_json(
        items,
        &format!("/api/v1/libraries/{id}/items"),
        next,
    ))
}

/// `POST /api/v1/libraries/{id}/items` — append.
pub async fn append(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    JsonOrForm(form): JsonOrForm<ItemsForm>,
) -> ApiResult<Json<Vec<LibraryItemDto>>> {
    auth.require_scope("write:statuses")?;
    let owned = resolve_items(&state, &form.status_ids).await?;
    let new: Vec<NewItem<'_>> = owned
        .iter()
        .map(|(status_id, status_uri)| NewItem {
            status_id,
            status_uri,
        })
        .collect();
    let rows = libraries::append(state.store().pool(), &auth.0.account.id, &id, &new)
        .await
        .map_err(items_error)?;
    Ok(Json(
        item_dtos(&state, &rows, Some(&auth.0.account.id)).await?,
    ))
}

/// `PUT /api/v1/libraries/{id}/items` — replace and renumber from zero.
pub async fn replace(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    JsonOrForm(form): JsonOrForm<ItemsForm>,
) -> ApiResult<Json<Vec<LibraryItemDto>>> {
    auth.require_scope("write:statuses")?;
    let owned = resolve_items(&state, &form.status_ids).await?;
    let new: Vec<NewItem<'_>> = owned
        .iter()
        .map(|(status_id, status_uri)| NewItem {
            status_id,
            status_uri,
        })
        .collect();
    let rows = libraries::replace(state.store().pool(), &auth.0.account.id, &id, &new)
        .await
        .map_err(items_error)?;
    Ok(Json(
        item_dtos(&state, &rows, Some(&auth.0.account.id)).await?,
    ))
}

/// `DELETE /api/v1/libraries/{id}/items/{position}`
pub async fn remove(
    State(state): State<AppState>,
    auth: Auth,
    Path((id, position)): Path<(String, i32)>,
) -> ApiResult<StatusCode> {
    auth.require_scope("write:statuses")?;
    if libraries::remove(state.store().pool(), &auth.0.account.id, &id, position)
        .await
        .map_err(items_error)?
    {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::not_found("library item does not exist"))
    }
}

/// `GET /api/v1/libraries/{id}/progress`
pub async fn progress(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<ProgressDto>> {
    auth.require_scope("read:statuses")?;
    let row = readable_library(&state, &id, &auth.0.account.id).await?;
    let saved = libraries::progress(state.store().pool(), &auth.0.account.id, &row.id).await?;
    Ok(Json(match saved {
        Some(saved) => ProgressDto {
            status_id: saved.status_id,
            page_index: saved.page_index,
            updated_at: Some(saved.updated_at),
        },
        None => ProgressDto {
            status_id: None,
            page_index: 0,
            updated_at: None,
        },
    }))
}

/// `PUT /api/v1/libraries/{id}/progress`
pub async fn save_progress(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    JsonOrForm(form): JsonOrForm<ProgressForm>,
) -> ApiResult<Json<ProgressDto>> {
    auth.require_scope("write:statuses")?;
    let row = readable_library(&state, &id, &auth.0.account.id).await?;
    if !(0..=3).contains(&form.page_index) {
        return Err(ApiError::unprocessable(
            "page_index must be between 0 and 3",
        ));
    }
    if let Some(status_id) = &form.status_id {
        let attachments = media::by_status(state.store().pool(), status_id).await?;
        // A text-only post has one page (index 0); an attachment post has one per image.
        let pages = i32::try_from(attachments.len().max(1)).unwrap_or(i32::MAX);
        if form.page_index >= pages {
            return Err(ApiError::unprocessable(
                "page_index is past the last attachment",
            ));
        }
    }
    let saved = libraries::save_progress(
        state.store().pool(),
        &auth.0.account.id,
        &row.id,
        form.status_id.as_deref(),
        form.page_index,
    )
    .await
    .map_err(progress_error)?;
    Ok(Json(ProgressDto {
        status_id: saved.status_id,
        page_index: saved.page_index,
        updated_at: Some(saved.updated_at),
    }))
}

/// `GET /api/v1/accounts/{id}/libraries` — the public listing.
pub async fn account_libraries(
    State(state): State<AppState>,
    _maybe: MaybeAuth,
    Path(id): Path<String>,
    Query(query): Query<LibraryPageQuery>,
) -> ApiResult<Response> {
    let account = owned_account(&state, &id).await?;
    let size = PageSize::default_max(query.limit);
    let cursor = parse_cursor(query.max_id.as_deref())?;
    let rows = libraries::public_libraries(
        state.store().pool(),
        &account.id,
        cursor.as_deref(),
        i64::from(size.get()),
    )
    .await?;
    let next = next_cursor(&rows, size).map(|id| format!("?max_id={id}&limit={}", size.get()));
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        items.push(library_dto(&state, &row).await?);
    }
    Ok(paged_json(
        items,
        &format!("/api/v1/accounts/{id}/libraries"),
        next,
    ))
}

/// `GET /api/v1/accounts/{id}/libraries/{slug}`
pub async fn account_library(
    State(state): State<AppState>,
    MaybeAuth(maybe): MaybeAuth,
    Path((id, slug)): Path<(String, String)>,
) -> ApiResult<Json<LibraryPageDto>> {
    let account = owned_account(&state, &id).await?;
    let row = libraries::library_by_slug(state.store().pool(), &account.id, &slug)
        .await?
        .ok_or_else(|| ApiError::not_found("library does not exist"))?;
    let viewer = maybe.as_ref().map(|auth| auth.0.account.id.as_str());
    visible_to(&row, viewer)?;
    Ok(Json(page_for(&state, &row, viewer, -1).await?))
}

/// `GET /api/v1/accounts/{id}/libraries/{slug}/items`
pub async fn account_library_items(
    State(state): State<AppState>,
    MaybeAuth(maybe): MaybeAuth,
    Path((id, slug)): Path<(String, String)>,
    Query(query): Query<ItemPageQuery>,
) -> ApiResult<Response> {
    let account = owned_account(&state, &id).await?;
    let row = libraries::library_by_slug(state.store().pool(), &account.id, &slug)
        .await?
        .ok_or_else(|| ApiError::not_found("library does not exist"))?;
    let viewer = maybe.as_ref().map(|auth| auth.0.account.id.as_str());
    visible_to(&row, viewer)?;
    let size = PageSize::default_max(query.limit);
    let after = query.after_position.unwrap_or(-1);
    let rows =
        libraries::items(state.store().pool(), &row.id, after, i64::from(size.get())).await?;
    let next = page_next(&rows, size)
        .map(|position| format!("?after_position={position}&limit={}", size.get()));
    let items = item_dtos(&state, &rows, viewer).await?;
    Ok(paged_json(
        items,
        &format!("/api/v1/accounts/{id}/libraries/{slug}/items"),
        next,
    ))
}

async fn page_for(
    state: &AppState,
    row: &LibraryRow,
    viewer: Option<&str>,
    after: i32,
) -> ApiResult<LibraryPageDto> {
    let limit = i64::from(PAGE_MAX);
    let rows = libraries::items(state.store().pool(), &row.id, after, limit).await?;
    let full = i64::try_from(rows.len()).unwrap_or(i64::MAX) == limit;
    let next = full.then(|| rows.last().map_or(-1, |item| item.position));
    Ok(LibraryPageDto {
        library: library_dto(state, row).await?,
        items: item_dtos(state, &rows, viewer).await?,
        next_after_position: next,
    })
}

async fn library_dto(state: &AppState, row: &LibraryRow) -> ApiResult<LibraryDto> {
    let cover = match &row.cover_media_id {
        None => None,
        Some(id) => media::by_id(state.store().pool(), id).await?.map(|media| {
            let dto = MediaAttachmentDto::from_row(&media, state.instance());
            LibraryCoverDto {
                id: dto.id,
                url: dto.url,
                preview_url: dto.preview_url,
                width: media.width,
                height: media.height,
                description: dto.description,
            }
        }),
    };
    Ok(LibraryDto {
        id: row.id.clone(),
        slug: row.slug.clone(),
        name: row.name.clone(),
        summary: row.summary.clone(),
        visibility: row.visibility.clone(),
        format: row.format.clone(),
        cover,
        item_count: libraries::item_count(state.store().pool(), &row.id).await?,
        created_at: row.created_at,
        updated_at: row.updated_at,
    })
}

async fn item_dtos(
    state: &AppState,
    rows: &[LibraryItemRow],
    viewer: Option<&str>,
) -> ApiResult<Vec<LibraryItemDto>> {
    let ids: Vec<String> = rows
        .iter()
        .filter_map(|row| row.status_id.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let statuses = nodus_server_store::statuses::by_ids(state.store().pool(), &ids).await?;
    let by_id: HashMap<String, _> = statuses
        .into_iter()
        .map(|status| (status.id.clone(), status))
        .collect();
    let mut visible_ids = Vec::new();
    for status in by_id.values() {
        if crate::statuses::can_view_for_viewer(state, viewer, status).await? {
            visible_ids.push(status.id.clone());
        }
    }
    let visible: HashSet<&str> = visible_ids.iter().map(String::as_str).collect();
    let (dtos, _, _) = crate::pages::hydrate_statuses(
        state,
        by_id
            .values()
            .filter(|status| visible.contains(status.id.as_str()))
            .cloned()
            .collect(),
        viewer,
        &[],
        None,
    )
    .await?;
    let mut dto_by_id: HashMap<String, StatusDto> =
        dtos.into_iter().map(|dto| (dto.id.clone(), dto)).collect();

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut item = LibraryItemDto {
            position: row.position,
            status: None,
            status_uri: Some(row.status_uri.clone()),
            reason: None,
        };
        match &row.status_id {
            // The post's row is gone (hard delete): only the snapshot remains.
            None => item.reason = Some("deleted"),
            // The author deleted the post: the item still holds `status_id`, but
            // `statuses::by_ids` never returns a soft-deleted status, so `deleted_at`
            // is what separates this gap from a `restricted` one.
            Some(_) if row.deleted_at.is_some() => item.reason = Some("deleted"),
            Some(status_id) => {
                if let Some(dto) = dto_by_id.remove(status_id) {
                    item.status = Some(dto);
                } else {
                    item.reason = Some("restricted");
                    // The URI is the post's address, not a secret, but a reader who may
                    // not see the post is not handed a way to fetch it either.
                    item.status_uri = None;
                }
            }
        }
        out.push(item);
    }
    Ok(out)
}

async fn resolve_items(
    state: &AppState,
    status_ids: &[String],
) -> ApiResult<Vec<(String, String)>> {
    if status_ids.is_empty() || status_ids.len() > LIBRARY_MAX_ITEMS as usize {
        return Err(ApiError::unprocessable(format!(
            "status_ids must name between 1 and {LIBRARY_MAX_ITEMS} statuses"
        )));
    }
    let mut seen = HashSet::new();
    for id in status_ids {
        if !seen.insert(id) {
            return Err(ApiError::unprocessable("status_ids names a status twice"));
        }
    }
    let statuses = nodus_server_store::statuses::by_ids(state.store().pool(), status_ids).await?;
    let by_id: HashMap<&str, _> = statuses
        .iter()
        .map(|status| (status.id.as_str(), status))
        .collect();
    let mut owned = Vec::with_capacity(status_ids.len());
    for id in status_ids {
        let status = by_id
            .get(id.as_str())
            .ok_or_else(|| ApiError::unprocessable(format!("status {id} does not exist")))?;
        owned.push((
            status.id.clone(),
            crate::activitypub::status_url(state, status),
        ));
    }
    Ok(owned)
}

async fn readable_library(state: &AppState, id: &str, viewer: &str) -> ApiResult<LibraryRow> {
    let row = libraries::library_by_id(state.store().pool(), id)
        .await?
        .ok_or_else(|| ApiError::not_found("library does not exist"))?;
    visible_to(&row, Some(viewer))?;
    Ok(row)
}

fn visible_to(row: &LibraryRow, viewer: Option<&str>) -> ApiResult<()> {
    if row.visibility == "private" && Some(row.account_id.as_str()) != viewer {
        return Err(ApiError::not_found("library does not exist"));
    }
    Ok(())
}

async fn owned_account(
    state: &AppState,
    id: &str,
) -> ApiResult<nodus_server_store::accounts::AccountRow> {
    let account = state
        .store()
        .account(id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    if account.deleted_at.is_some() || account.suspended_at.is_some() {
        return Err(ApiError::not_found("Record not found"));
    }
    Ok(account)
}

fn parse_cursor(raw: Option<&str>) -> ApiResult<Option<String>> {
    match raw {
        None => Ok(None),
        Some(value) => Id::from_str(value)
            .map(|id| Some(id.to_string()))
            .map_err(|_| ApiError::unprocessable("max_id must be a valid id")),
    }
}

/// The id a full library page continues from; omitted on a short page.
fn next_cursor(rows: &[LibraryRow], size: PageSize) -> Option<String> {
    if u32::try_from(rows.len()).unwrap_or(u32::MAX) != size.get() {
        return None;
    }
    rows.last().map(|row| row.id.clone())
}

/// The position a full item page continues after; omitted on a short page.
fn page_next(rows: &[LibraryItemRow], size: PageSize) -> Option<i32> {
    if u32::try_from(rows.len()).unwrap_or(u32::MAX) != size.get() {
        return None;
    }
    rows.last().map(|row| row.position)
}

fn paged_json<T: Serialize>(items: Vec<T>, path: &str, next: Option<String>) -> Response {
    let mut response = Json(items).into_response();
    if let Some(next) = next {
        let link = format!("<{path}{next}>; rel=\"next\"");
        if let Ok(value) = HeaderValue::from_str(&link) {
            response.headers_mut().insert(header::LINK, value);
        }
    }
    response
}

fn validate_library(
    slug: &str,
    name: &str,
    summary: &str,
    visibility: &str,
    format: &str,
) -> ApiResult<()> {
    validate_slug(slug)?;
    validate_name(name.trim())?;
    validate_summary(summary)?;
    validate_visibility(visibility)?;
    validate_format(format)
}

fn validate_slug(slug: &str) -> ApiResult<()> {
    let bytes = slug.as_bytes();
    let valid = !bytes.is_empty()
        && bytes.len() <= 64
        && bytes[0].is_ascii_alphanumeric()
        && bytes[bytes.len() - 1].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-');
    if valid {
        Ok(())
    } else {
        Err(ApiError::unprocessable(
            "slug must be lowercase letters, digits and hyphens, 1 to 64 characters",
        ))
    }
}

fn validate_name(name: &str) -> ApiResult<()> {
    if name.is_empty() || name.chars().count() > 120 {
        return Err(ApiError::unprocessable("name must be 1 to 120 characters"));
    }
    Ok(())
}

fn validate_summary(summary: &str) -> ApiResult<()> {
    if summary.chars().count() > 2000 {
        return Err(ApiError::unprocessable(
            "summary must be at most 2000 characters",
        ));
    }
    Ok(())
}

fn validate_visibility(visibility: &str) -> ApiResult<()> {
    if matches!(visibility, "public" | "unlisted" | "private") {
        Ok(())
    } else {
        Err(ApiError::unprocessable(
            "visibility must be public, unlisted or private",
        ))
    }
}

fn validate_format(format: &str) -> ApiResult<()> {
    let bytes = format.as_bytes();
    let valid = !bytes.is_empty()
        && bytes.len() <= 64
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes[1..].iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        });
    if valid {
        Ok(())
    } else {
        Err(ApiError::unprocessable(
            "format must be a lowercase token such as epub",
        ))
    }
}

fn create_error(error: CreateError) -> ApiError {
    match error {
        CreateError::CoverNotOwned => ApiError::unprocessable("cover_media_id is not yours"),
        CreateError::CoverNotImage => ApiError::unprocessable("cover_media_id is not an image"),
        CreateError::SlugTaken => ApiError::unprocessable("slug is already taken"),
        CreateError::Database(error) => error.into(),
    }
}

fn patch_error(error: PatchError) -> ApiError {
    match error {
        PatchError::NotOwned => ApiError::not_found("library does not exist"),
        PatchError::CoverNotOwned => ApiError::unprocessable("cover_media_id is not yours"),
        PatchError::CoverNotImage => ApiError::unprocessable("cover_media_id is not an image"),
        PatchError::VisibilityConflict { position } => ApiError::unprocessable(format!(
            "item at position {position} is not public; remove it before publishing"
        )),
        PatchError::Database(error) => error.into(),
    }
}

fn items_error(error: ItemsError) -> ApiError {
    match error {
        ItemsError::NotOwned => ApiError::not_found("library does not exist"),
        ItemsError::StatusNotFound(id) => {
            ApiError::unprocessable(format!("status {id} does not exist"))
        }
        ItemsError::StatusDeleted(id) => ApiError::unprocessable(format!("status {id} is deleted")),
        ItemsError::StatusNotOwned(id) => {
            ApiError::unprocessable(format!("status {id} belongs to another account"))
        }
        ItemsError::StatusNotPublic(id) => ApiError::unprocessable(format!(
            "status {id} is private or direct and cannot be listed"
        )),
        ItemsError::StatusIsBoost(id) => {
            ApiError::unprocessable(format!("status {id} is a boost, not a post"))
        }
        ItemsError::Duplicate(id) => {
            ApiError::unprocessable(format!("status {id} is already in the library"))
        }
        ItemsError::TooMany => {
            ApiError::unprocessable(format!("a library holds at most {LIBRARY_MAX_ITEMS} items"))
        }
        ItemsError::Database(error) => error.into(),
    }
}

fn progress_error(error: ProgressError) -> ApiError {
    match error {
        ProgressError::NotInLibrary => ApiError::unprocessable("status_id is not in this library"),
        ProgressError::PageOutOfRange => {
            ApiError::unprocessable("page_index must be between 0 and 3")
        }
        ProgressError::Database(error) => error.into(),
    }
}
