//! The statuses a reader kept: favourites, bookmarks, and the instance's own emoji.
//!
//! Unlike a timeline these are keyed by the reader's own row, so a page never needs a
//! visibility check: `favourite` and `bookmark` are only writable through the API, which
//! already refused anything the reader could not see.

use sqlx::{FromRow, PgPool};

use crate::statuses::{StatusRow, STATUS_COLUMNS};

/// A page of favourited statuses, newest favourite first is not possible — the join
/// orders by status id so a cursor stays meaningful across additions and removals.
pub async fn favourites(
    pool: &PgPool,
    account_id: &str,
    max_id: Option<&str>,
    limit: i64,
) -> Result<Vec<StatusRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM favourite f JOIN status s ON s.id = f.status_id \
          WHERE f.account_id = $1 AND s.deleted_at IS NULL \
            AND ($2::text IS NULL OR s.id < $2) \
          ORDER BY s.id DESC LIMIT $3"
    );
    sqlx::query_as::<_, StatusRow>(&sql)
        .bind(account_id)
        .bind(max_id)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// A page of bookmarked statuses, oldest cursor first.
pub async fn bookmarks(
    pool: &PgPool,
    account_id: &str,
    max_id: Option<&str>,
    limit: i64,
) -> Result<Vec<StatusRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM bookmark b JOIN status s ON s.id = b.status_id \
          WHERE b.account_id = $1 AND s.deleted_at IS NULL \
            AND ($2::text IS NULL OR s.id < $2) \
          ORDER BY s.id DESC LIMIT $3"
    );
    sqlx::query_as::<_, StatusRow>(&sql)
        .bind(account_id)
        .bind(max_id)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// One row of `custom_emoji`, in the shape Mastodon's payload expects.
#[derive(Debug, Clone, FromRow)]
pub struct CustomEmojiRow {
    pub shortcode: String,
    pub url: String,
    pub category: Option<String>,
    pub visible_in_picker: bool,
}

/// The emoji a picker should offer: local ones, plus remote ones already in use.
///
/// `visible_in_picker = false` rows are hidden but still renderable inside text, which
/// is why the caller gets them separately rather than as a filter on the query.
pub async fn custom_emojis(
    pool: &PgPool,
    local_only: bool,
) -> Result<Vec<CustomEmojiRow>, sqlx::Error> {
    sqlx::query_as::<_, CustomEmojiRow>(
        "SELECT shortcode, url, category, visible_in_picker FROM custom_emoji \
          WHERE visible_in_picker AND owner_account_id IS NULL \
            AND ($1 = false OR host = '') \
          ORDER BY shortcode ASC",
    )
    .bind(local_only)
    .fetch_all(pool)
    .await
}

/// Instance emojis plus the signed-in viewer's personal custom emojis.
pub async fn custom_emojis_for_viewer(
    pool: &PgPool,
    viewer_account_id: &str,
) -> Result<Vec<CustomEmojiRow>, sqlx::Error> {
    sqlx::query_as::<_, CustomEmojiRow>(
        "SELECT shortcode, url, category, visible_in_picker FROM custom_emoji \
          WHERE visible_in_picker AND (owner_account_id IS NULL OR owner_account_id = $1) \
          ORDER BY owner_account_id IS NOT NULL ASC, shortcode ASC",
    )
    .bind(viewer_account_id)
    .fetch_all(pool)
    .await
}

/// All personal custom emojis owned by `account_id`.
pub async fn user_custom_emojis(
    pool: &PgPool,
    account_id: &str,
) -> Result<Vec<CustomEmojiRow>, sqlx::Error> {
    sqlx::query_as::<_, CustomEmojiRow>(
        "SELECT shortcode, url, category, visible_in_picker FROM custom_emoji \
          WHERE owner_account_id = $1 \
          ORDER BY shortcode ASC",
    )
    .bind(account_id)
    .fetch_all(pool)
    .await
}

/// Creates a personal custom emoji for `account_id` if under `limit`.
///
/// Uses `host = 'user:' || account_id` so two users can own the same shortcode without
/// conflicting with each other or with instance emojis (`host = ''`).
pub async fn create_user_custom_emoji(
    pool: &PgPool,
    account_id: &str,
    shortcode: &str,
    url: &str,
    category: Option<&str>,
    limit: i64,
) -> Result<Result<CustomEmojiRow, &'static str>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM custom_emoji WHERE owner_account_id = $1")
            .bind(account_id)
            .fetch_one(&mut *tx)
            .await?;
    if count >= limit {
        tx.rollback().await?;
        return Ok(Err("emoji_limit_reached"));
    }
    let host = format!("user:{account_id}");
    let inserted = sqlx::query_as::<_, CustomEmojiRow>(
        "INSERT INTO custom_emoji (shortcode, host, url, category, visible_in_picker, owner_account_id) \
         VALUES ($1, $2, $3, $4, true, $5) \
         ON CONFLICT (shortcode, host) DO NOTHING \
         RETURNING shortcode, url, category, visible_in_picker",
    )
    .bind(shortcode)
    .bind(&host)
    .bind(url)
    .bind(category)
    .bind(account_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = inserted else {
        tx.rollback().await?;
        return Ok(Err("emoji_already_exists"));
    };
    tx.commit().await?;
    Ok(Ok(row))
}

/// Deletes one personal custom emoji owned by `account_id`.
pub async fn delete_user_custom_emoji(
    pool: &PgPool,
    account_id: &str,
    shortcode: &str,
) -> Result<bool, sqlx::Error> {
    let result =
        sqlx::query("DELETE FROM custom_emoji WHERE owner_account_id = $1 AND shortcode = $2")
            .bind(account_id)
            .bind(shortcode)
            .execute(pool)
            .await?;
    Ok(result.rows_affected() == 1)
}
