//! Libraries: an account's ordered, publishable reading lists.
//!
//! A library is a first-class object with its own slug, visibility and format; its items
//! are statuses remembered by URI so a deleted post leaves a visible gap rather than
//! renumbering the list behind it.
//!
//! Every write here takes `account_id` as a predicate first. Where the schema can prove
//! ownership with a composite key it does, and where it cannot (an item's status may be
//! another account's post) the insert is validated against `status` inside the same
//! transaction while that row is share-locked.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};

use nodus_server_core::limits::LIBRARY_MAX_ITEMS;
use nodus_server_core::Id;

/// A row of `library`.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct LibraryRow {
    pub id: String,
    pub account_id: String,
    pub slug: String,
    pub name: String,
    pub summary: String,
    pub visibility: String,
    pub format: String,
    pub cover_media_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// A row of `library_item`; `status_id` is `None` once the post's row is gone.
///
/// `deleted_at` is the status's soft-delete flag, loaded here because a soft-deleted
/// post keeps its `status_id` and would otherwise be indistinguishable from one the
/// reader may not see.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct LibraryItemRow {
    pub position: i32,
    pub status_id: Option<String>,
    pub status_uri: String,
    pub deleted_at: Option<DateTime<Utc>>,
}

/// The fields a new library is created from.
pub struct NewLibrary<'a> {
    pub slug: &'a str,
    pub name: &'a str,
    pub summary: &'a str,
    pub visibility: &'a str,
    pub format: &'a str,
    pub cover_media_id: Option<&'a str>,
}

/// Fields to change; `None` leaves the column as it is, and `cover_media_id` is a nested
/// option because clearing the cover is a different request from leaving it alone.
#[derive(Default)]
pub struct LibraryPatch<'a> {
    pub name: Option<&'a str>,
    pub summary: Option<&'a str>,
    pub visibility: Option<&'a str>,
    pub format: Option<&'a str>,
    pub cover_media_id: Option<Option<&'a str>>,
}

#[derive(Debug)]
pub enum CreateError {
    CoverNotOwned,
    CoverNotImage,
    SlugTaken,
    Database(sqlx::Error),
}

#[derive(Debug)]
pub enum PatchError {
    NotOwned,
    CoverNotOwned,
    CoverNotImage,
    /// Publishing would expose an item at this position.
    VisibilityConflict {
        position: i32,
    },
    Database(sqlx::Error),
}

#[derive(Debug)]
pub enum ItemsError {
    NotOwned,
    StatusNotFound(String),
    StatusDeleted(String),
    StatusNotOwned(String),
    StatusNotPublic(String),
    StatusIsBoost(String),
    Duplicate(String),
    TooMany,
    Database(sqlx::Error),
}

#[derive(Debug)]
pub enum ProgressError {
    NotInLibrary,
    PageOutOfRange,
    Database(sqlx::Error),
}

impl From<sqlx::Error> for CreateError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

impl From<sqlx::Error> for PatchError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

impl From<sqlx::Error> for ItemsError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

impl From<sqlx::Error> for ProgressError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

const LIBRARY_COLUMNS: &str = "id, account_id, slug, name, summary, visibility, format, \
     cover_media_id, created_at, updated_at";

/// The account's own libraries, newest first.
pub async fn libraries(
    pool: &PgPool,
    account_id: &str,
    max_id: Option<&str>,
    limit: i64,
) -> Result<Vec<LibraryRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {LIBRARY_COLUMNS} FROM library \
         WHERE account_id = $1 AND ($2::text IS NULL OR id < $2) \
         ORDER BY id DESC LIMIT $3"
    );
    sqlx::query_as::<_, LibraryRow>(&sql)
        .bind(account_id)
        .bind(max_id)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// One library the account owns.
pub async fn library(
    pool: &PgPool,
    account_id: &str,
    id: &str,
) -> Result<Option<LibraryRow>, sqlx::Error> {
    let sql = format!("SELECT {LIBRARY_COLUMNS} FROM library WHERE id = $1 AND account_id = $2");
    sqlx::query_as::<_, LibraryRow>(&sql)
        .bind(id)
        .bind(account_id)
        .fetch_optional(pool)
        .await
}

/// One library of an account, found by its public slug.
pub async fn library_by_slug(
    pool: &PgPool,
    account_id: &str,
    slug: &str,
) -> Result<Option<LibraryRow>, sqlx::Error> {
    let sql = format!("SELECT {LIBRARY_COLUMNS} FROM library WHERE account_id = $1 AND slug = $2");
    sqlx::query_as::<_, LibraryRow>(&sql)
        .bind(account_id)
        .bind(slug)
        .fetch_optional(pool)
        .await
}

/// The account's public libraries, newest first. `unlisted` is served by slug but is not
/// part of this listing.
pub async fn public_libraries(
    pool: &PgPool,
    account_id: &str,
    max_id: Option<&str>,
    limit: i64,
) -> Result<Vec<LibraryRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {LIBRARY_COLUMNS} FROM library \
         WHERE account_id = $1 AND visibility = 'public' \
           AND ($2::text IS NULL OR id < $2) \
         ORDER BY id DESC LIMIT $3"
    );
    sqlx::query_as::<_, LibraryRow>(&sql)
        .bind(account_id)
        .bind(max_id)
        .bind(limit)
        .fetch_all(pool)
        .await
}

pub async fn create(
    pool: &PgPool,
    account_id: &str,
    new: &NewLibrary<'_>,
) -> Result<LibraryRow, CreateError> {
    let mut tx = pool.begin().await?;
    if let Some(cover) = new.cover_media_id {
        check_cover(&mut tx, account_id, cover)
            .await
            .map_err(|error| match error {
                CoverError::NotOwned => CreateError::CoverNotOwned,
                CoverError::NotImage => CreateError::CoverNotImage,
                CoverError::Database(error) => CreateError::Database(error),
            })?;
    }
    let id = Id::new().to_string();
    let sql = format!(
        "INSERT INTO library \
         (id, account_id, slug, name, summary, visibility, format, cover_media_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING {LIBRARY_COLUMNS}"
    );
    let row = sqlx::query_as::<_, LibraryRow>(&sql)
        .bind(&id)
        .bind(account_id)
        .bind(new.slug)
        .bind(new.name)
        .bind(new.summary)
        .bind(new.visibility)
        .bind(new.format)
        .bind(new.cover_media_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_create_error)?;
    tx.commit().await?;
    Ok(row)
}

pub async fn update(
    pool: &PgPool,
    account_id: &str,
    id: &str,
    patch: &LibraryPatch<'_>,
) -> Result<LibraryRow, PatchError> {
    let mut tx = pool.begin().await?;
    let current = lock_library(&mut tx, account_id, id)
        .await?
        .ok_or(PatchError::NotOwned)?;

    if let Some(Some(cover)) = patch.cover_media_id {
        check_cover(&mut tx, account_id, cover)
            .await
            .map_err(|error| match error {
                CoverError::NotOwned => PatchError::CoverNotOwned,
                CoverError::NotImage => PatchError::CoverNotImage,
                CoverError::Database(error) => PatchError::Database(error),
            })?;
    }

    let visibility = patch.visibility.unwrap_or(&current.visibility);
    if matches!(visibility, "public" | "unlisted") && current.visibility == "private" {
        let blocking: Option<i32> = sqlx::query_scalar(
            "SELECT i.position FROM library_item i JOIN status s ON s.id = i.status_id \
             WHERE i.library_id = $1 \
               AND (s.deleted_at IS NOT NULL OR s.visibility IN ('private', 'direct')) \
             ORDER BY i.position LIMIT 1",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(position) = blocking {
            return Err(PatchError::VisibilityConflict { position });
        }
    }

    let sql = format!(
        "UPDATE library SET \
           name = COALESCE($3, name), \
           summary = COALESCE($4, summary), \
           visibility = COALESCE($5, visibility), \
           format = COALESCE($6, format), \
           cover_media_id = CASE WHEN $7 THEN $8 ELSE cover_media_id END, \
           updated_at = now() \
         WHERE id = $1 AND account_id = $2 RETURNING {LIBRARY_COLUMNS}"
    );
    let changing_cover = patch.cover_media_id.is_some();
    let set_cover: Option<&str> = match patch.cover_media_id {
        Some(Some(cover)) => Some(cover),
        _ => None,
    };
    let row = sqlx::query_as::<_, LibraryRow>(&sql)
        .bind(id)
        .bind(account_id)
        .bind(patch.name)
        .bind(patch.summary)
        .bind(patch.visibility)
        .bind(patch.format)
        .bind(changing_cover)
        .bind(set_cover)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_patch_error)?
        .ok_or(PatchError::NotOwned)?;
    tx.commit().await?;
    Ok(row)
}

pub async fn delete(pool: &PgPool, account_id: &str, id: &str) -> Result<bool, sqlx::Error> {
    let done = sqlx::query("DELETE FROM library WHERE id = $1 AND account_id = $2")
        .bind(id)
        .bind(account_id)
        .execute(pool)
        .await?;
    Ok(done.rows_affected() > 0)
}

/// One page of items, ordered by position, starting after `after_position`.
pub async fn items(
    pool: &PgPool,
    library_id: &str,
    after_position: i32,
    limit: i64,
) -> Result<Vec<LibraryItemRow>, sqlx::Error> {
    sqlx::query_as::<_, LibraryItemRow>(
        "SELECT li.position, li.status_id, li.status_uri, s.deleted_at \
         FROM library_item li LEFT JOIN status s ON s.id = li.status_id \
         WHERE li.library_id = $1 AND li.position > $2 ORDER BY li.position LIMIT $3",
    )
    .bind(library_id)
    .bind(after_position)
    .bind(limit)
    .fetch_all(pool)
    .await
}

pub async fn item_count(pool: &PgPool, library_id: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM library_item WHERE library_id = $1")
        .bind(library_id)
        .fetch_one(pool)
        .await
}

/// The statuses a library may hold, in the order the caller gave them.
pub struct NewItem<'a> {
    pub status_id: &'a str,
    pub status_uri: &'a str,
}

pub async fn append(
    pool: &PgPool,
    account_id: &str,
    library_id: &str,
    items: &[NewItem<'_>],
) -> Result<Vec<LibraryItemRow>, ItemsError> {
    let mut tx = pool.begin().await?;
    let library = lock_library(&mut tx, account_id, library_id)
        .await?
        .ok_or(ItemsError::NotOwned)?;
    validate_items(&mut tx, account_id, &library.visibility, items).await?;

    let existing: i64 =
        sqlx::query_scalar("SELECT count(*) FROM library_item WHERE library_id = $1")
            .bind(library_id)
            .fetch_one(&mut *tx)
            .await?;
    let adding = i64::try_from(items.len()).unwrap_or(i64::MAX);
    if existing + adding > i64::from(LIBRARY_MAX_ITEMS) {
        return Err(ItemsError::TooMany);
    }

    let start: i32 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(position), -1) + 1 FROM library_item WHERE library_id = $1",
    )
    .bind(library_id)
    .fetch_one(&mut *tx)
    .await?;

    let inserted = insert_items(&mut tx, account_id, library_id, items, start).await?;
    bump(&mut tx, library_id).await?;
    tx.commit().await?;
    Ok(inserted)
}

pub async fn replace(
    pool: &PgPool,
    account_id: &str,
    library_id: &str,
    items: &[NewItem<'_>],
) -> Result<Vec<LibraryItemRow>, ItemsError> {
    let mut tx = pool.begin().await?;
    let library = lock_library(&mut tx, account_id, library_id)
        .await?
        .ok_or(ItemsError::NotOwned)?;
    validate_items(&mut tx, account_id, &library.visibility, items).await?;
    if i64::try_from(items.len()).unwrap_or(i64::MAX) > i64::from(LIBRARY_MAX_ITEMS) {
        return Err(ItemsError::TooMany);
    }
    sqlx::query("DELETE FROM library_item WHERE library_id = $1")
        .bind(library_id)
        .execute(&mut *tx)
        .await?;
    let inserted = insert_items(&mut tx, account_id, library_id, items, 0).await?;
    bump(&mut tx, library_id).await?;
    tx.commit().await?;
    Ok(inserted)
}

/// Removes one position, tombstone or not, and shifts the items behind it down by one.
pub async fn remove(
    pool: &PgPool,
    account_id: &str,
    library_id: &str,
    position: i32,
) -> Result<bool, ItemsError> {
    let mut tx = pool.begin().await?;
    lock_library(&mut tx, account_id, library_id)
        .await?
        .ok_or(ItemsError::NotOwned)?;
    sqlx::query("SET CONSTRAINTS library_item_pkey DEFERRED")
        .execute(&mut *tx)
        .await?;
    let done = sqlx::query("DELETE FROM library_item WHERE library_id = $1 AND position = $2")
        .bind(library_id)
        .bind(position)
        .execute(&mut *tx)
        .await?;
    if done.rows_affected() == 0 {
        return Ok(false);
    }
    sqlx::query(
        "UPDATE library_item SET position = position - 1 \
         WHERE library_id = $1 AND position > $2",
    )
    .bind(library_id)
    .bind(position)
    .execute(&mut *tx)
    .await?;
    bump(&mut tx, library_id).await?;
    tx.commit().await?;
    Ok(true)
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct ProgressRow {
    pub status_id: Option<String>,
    pub page_index: i32,
    pub updated_at: DateTime<Utc>,
}

pub async fn progress(
    pool: &PgPool,
    account_id: &str,
    library_id: &str,
) -> Result<Option<ProgressRow>, sqlx::Error> {
    sqlx::query_as::<_, ProgressRow>(
        "SELECT status_id, page_index, updated_at FROM library_progress \
         WHERE account_id = $1 AND library_id = $2",
    )
    .bind(account_id)
    .bind(library_id)
    .fetch_optional(pool)
    .await
}

pub async fn save_progress(
    pool: &PgPool,
    account_id: &str,
    library_id: &str,
    status_id: Option<&str>,
    page_index: i32,
) -> Result<ProgressRow, ProgressError> {
    if !(0..=3).contains(&page_index) {
        return Err(ProgressError::PageOutOfRange);
    }
    if let Some(status_id) = status_id {
        let present: Option<i32> = sqlx::query_scalar(
            "SELECT position FROM library_item WHERE library_id = $1 AND status_id = $2",
        )
        .bind(library_id)
        .bind(status_id)
        .fetch_optional(pool)
        .await?;
        if present.is_none() {
            return Err(ProgressError::NotInLibrary);
        }
    }
    sqlx::query_as::<_, ProgressRow>(
        "INSERT INTO library_progress (account_id, library_id, status_id, page_index) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT (account_id, library_id) DO UPDATE SET \
           status_id = EXCLUDED.status_id, \
           page_index = EXCLUDED.page_index, \
           updated_at = now() \
         RETURNING status_id, page_index, updated_at",
    )
    .bind(account_id)
    .bind(library_id)
    .bind(status_id)
    .bind(page_index)
    .fetch_one(pool)
    .await
    .map_err(ProgressError::Database)
}

pub async fn clear_progress(
    pool: &PgPool,
    account_id: &str,
    library_id: &str,
) -> Result<bool, sqlx::Error> {
    let done =
        sqlx::query("DELETE FROM library_progress WHERE account_id = $1 AND library_id = $2")
            .bind(account_id)
            .bind(library_id)
            .execute(pool)
            .await?;
    Ok(done.rows_affected() > 0)
}

async fn lock_library(
    tx: &mut Transaction<'_, Postgres>,
    account_id: &str,
    library_id: &str,
) -> Result<Option<LibraryRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {LIBRARY_COLUMNS} FROM library WHERE id = $1 AND account_id = $2 FOR UPDATE"
    );
    sqlx::query_as::<_, LibraryRow>(&sql)
        .bind(library_id)
        .bind(account_id)
        .fetch_optional(&mut **tx)
        .await
}

async fn bump(tx: &mut Transaction<'_, Postgres>, library_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE library SET updated_at = now() WHERE id = $1")
        .bind(library_id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

enum CoverError {
    NotOwned,
    NotImage,
    Database(sqlx::Error),
}

impl From<sqlx::Error> for CoverError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

async fn check_cover(
    tx: &mut Transaction<'_, Postgres>,
    account_id: &str,
    media_id: &str,
) -> Result<(), CoverError> {
    let content_type: Option<String> = sqlx::query_scalar(
        "SELECT content_type FROM media_attachment WHERE id = $1 AND account_id = $2",
    )
    .bind(media_id)
    .bind(account_id)
    .fetch_optional(&mut **tx)
    .await?;
    match content_type {
        None => Err(CoverError::NotOwned),
        Some(content_type) if !content_type.starts_with("image/") => Err(CoverError::NotImage),
        Some(_) => Ok(()),
    }
}

/// The status columns a library item write validates before it inserts.
type ItemRow = (
    String,
    String,
    String,
    Option<String>,
    Option<DateTime<Utc>>,
);

async fn validate_items(
    tx: &mut Transaction<'_, Postgres>,
    account_id: &str,
    library_visibility: &str,
    items: &[NewItem<'_>],
) -> Result<(), ItemsError> {
    let listed = matches!(library_visibility, "public" | "unlisted");
    let mut seen = HashSet::new();
    for item in items {
        if !seen.insert(item.status_id) {
            return Err(ItemsError::Duplicate(item.status_id.to_owned()));
        }
    }
    if items.is_empty() {
        return Ok(());
    }
    let ids: Vec<String> = items.iter().map(|item| item.status_id.to_owned()).collect();
    let rows: Vec<ItemRow> = sqlx::query_as(
        "SELECT id, account_id, visibility, reblog_of_id, deleted_at FROM status \
         WHERE id = ANY($1) FOR SHARE",
    )
    .bind(&ids)
    .fetch_all(&mut **tx)
    .await?;
    let found: HashSet<&str> = rows.iter().map(|row| row.0.as_str()).collect();
    for id in &ids {
        if !found.contains(id.as_str()) {
            return Err(ItemsError::StatusNotFound(id.clone()));
        }
    }
    for (id, author, visibility, reblog_of_id, deleted_at) in rows {
        if deleted_at.is_some() {
            return Err(ItemsError::StatusDeleted(id));
        }
        if author != account_id {
            return Err(ItemsError::StatusNotOwned(id));
        }
        if reblog_of_id.is_some() {
            return Err(ItemsError::StatusIsBoost(id));
        }
        if visibility == "direct" || (listed && visibility == "private") {
            return Err(ItemsError::StatusNotPublic(id));
        }
    }
    Ok(())
}

async fn insert_items(
    tx: &mut Transaction<'_, Postgres>,
    account_id: &str,
    library_id: &str,
    items: &[NewItem<'_>],
    start: i32,
) -> Result<Vec<LibraryItemRow>, ItemsError> {
    let mut inserted = Vec::with_capacity(items.len());
    for (offset, item) in items.iter().enumerate() {
        let position = start + i32::try_from(offset).unwrap_or(i32::MAX);
        sqlx::query(
            "INSERT INTO library_item (library_id, account_id, position, status_id, status_uri) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(library_id)
        .bind(account_id)
        .bind(position)
        .bind(item.status_id)
        .bind(item.status_uri)
        .execute(&mut **tx)
        .await
        .map_err(|error| match error {
            sqlx::Error::Database(ref database)
                if database.constraint() == Some("library_item_status_once") =>
            {
                ItemsError::Duplicate(item.status_id.to_owned())
            }
            other => ItemsError::Database(other),
        })?;
        inserted.push(LibraryItemRow {
            position,
            status_id: Some(item.status_id.to_owned()),
            status_uri: item.status_uri.to_owned(),
            deleted_at: None,
        });
    }
    Ok(inserted)
}

fn map_create_error(error: sqlx::Error) -> CreateError {
    if let sqlx::Error::Database(ref database) = error {
        if database.constraint() == Some("library_account_slug_idx") {
            return CreateError::SlugTaken;
        }
        if database.constraint() == Some("library_cover_owner_fk") {
            return CreateError::CoverNotOwned;
        }
    }
    CreateError::Database(error)
}

fn map_patch_error(error: sqlx::Error) -> PatchError {
    if let sqlx::Error::Database(ref database) = error {
        if database.constraint() == Some("library_cover_owner_fk") {
            return PatchError::CoverNotOwned;
        }
    }
    PatchError::Database(error)
}

/// One library by id, regardless of who owns it.
///
/// The owner-scoped [`library`] answers "may this account edit this?"; a reader is a
/// different account, so progress and the public slug routes need the row without the
/// owner predicate and enforce visibility in the handler.
pub async fn library_by_id(pool: &PgPool, id: &str) -> Result<Option<LibraryRow>, sqlx::Error> {
    let sql = format!("SELECT {LIBRARY_COLUMNS} FROM library WHERE id = $1");
    sqlx::query_as::<_, LibraryRow>(&sql)
        .bind(id)
        .fetch_optional(pool)
        .await
}
