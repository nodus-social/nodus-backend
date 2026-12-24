//! Stored link previews for statuses.
//!
//! A status's preview card is written once and read with the status page's batch, so a
//! timeline never fetches a remote page while rendering. The URL-level table is the
//! cross-status cache: two posts linking the same page share one read. Both tables use
//! the same timestamp-and-failure throttle as the remote profile backfill: a good read
//! expires after [`TTL`], a failed one is retried after [`RETRY_AFTER_FAILURE`].

use chrono::{DateTime, Duration, Utc};
use serde_json::Value;
use sqlx::{FromRow, PgPool};

use crate::hydrate::RowMap;

/// How long a successfully fetched preview card is trusted.
pub const TTL: Duration = Duration::hours(24);
/// How long a failed preview fetch is left alone before another attempt.
pub const RETRY_AFTER_FAILURE: Duration = Duration::minutes(15);

/// One stored preview card, for a status or a URL cache entry.
#[derive(Debug, Clone, PartialEq, FromRow)]
pub struct LinkPreview {
    /// The URL the card was built for (`status_link_preview.url` or the cache key).
    pub url: String,
    pub card: Value,
    pub fetched_at: DateTime<Utc>,
    pub failed: bool,
}

/// Stored previews for these statuses, in one statement.
///
/// A status with no preview row is absent from the map: a missing card is honest `null`
/// in the DTO rather than a placeholder object.
pub async fn by_statuses(
    pool: &PgPool,
    status_ids: &[String],
) -> Result<RowMap<LinkPreview>, sqlx::Error> {
    if status_ids.is_empty() {
        return Ok(RowMap::new());
    }
    let rows = sqlx::query_as::<_, (String, String, Value, DateTime<Utc>, bool)>(
        "SELECT status_id, url, card, fetched_at, failed \
           FROM status_link_preview WHERE status_id = ANY($1)",
    )
    .bind(status_ids)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(status_id, url, card, fetched_at, failed)| {
            (
                status_id,
                LinkPreview {
                    url,
                    card,
                    fetched_at,
                    failed,
                },
            )
        })
        .collect())
}

/// URL-cache entries for these URLs, keyed by URL.
pub async fn by_urls(pool: &PgPool, urls: &[String]) -> Result<RowMap<LinkPreview>, sqlx::Error> {
    if urls.is_empty() {
        return Ok(RowMap::new());
    }
    let rows = sqlx::query_as::<_, (String, Value, DateTime<Utc>, bool)>(
        "SELECT url, card, fetched_at, failed FROM link_preview_url WHERE url = ANY($1)",
    )
    .bind(urls)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(url, card, fetched_at, failed)| {
            (
                url.clone(),
                LinkPreview {
                    url,
                    card,
                    fetched_at,
                    failed,
                },
            )
        })
        .collect())
}

/// Writes (or replaces) the preview card for one status.
pub async fn save(
    pool: &PgPool,
    status_id: &str,
    url: &str,
    card: &Value,
    failed: bool,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO status_link_preview (status_id, url, card, fetched_at, failed) \
         VALUES ($1, $2, $3, now(), $4) \
         ON CONFLICT (status_id) DO UPDATE SET url = EXCLUDED.url, card = EXCLUDED.card, \
             fetched_at = now(), failed = EXCLUDED.failed",
    )
    .bind(status_id)
    .bind(url)
    .bind(card)
    .bind(failed)
    .execute(pool)
    .await?;
    Ok(())
}

/// Writes (or replaces) the shared URL-cache entry.
pub async fn save_url(
    pool: &PgPool,
    url: &str,
    card: &Value,
    failed: bool,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO link_preview_url (url, card, fetched_at, failed) \
         VALUES ($1, $2, now(), $3) \
         ON CONFLICT (url) DO UPDATE SET card = EXCLUDED.card, fetched_at = now(), \
             failed = EXCLUDED.failed",
    )
    .bind(url)
    .bind(card)
    .bind(failed)
    .execute(pool)
    .await?;
    Ok(())
}

/// Drops a status's stored preview, for content that no longer carries a link.
pub async fn clear_for_status(pool: &PgPool, status_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM status_link_preview WHERE status_id = $1")
        .bind(status_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Whether a status's preview for `url` must be fetched again.
///
/// A row built for a different URL is stale by definition: the post's first link moved.
pub fn due(preview: Option<&LinkPreview>, url: &str, now: DateTime<Utc>) -> bool {
    let Some(preview) = preview else {
        return true;
    };
    if preview.url != url {
        return true;
    }
    throttled_due(preview.fetched_at, preview.failed, now)
}

/// Whether a shared URL-cache entry must be fetched again.
pub fn due_url(preview: Option<&LinkPreview>, now: DateTime<Utc>) -> bool {
    preview.is_none_or(|preview| throttled_due(preview.fetched_at, preview.failed, now))
}

fn throttled_due(fetched_at: DateTime<Utc>, failed: bool, now: DateTime<Utc>) -> bool {
    let age = now - fetched_at;
    if failed {
        age >= RETRY_AFTER_FAILURE
    } else {
        age >= TTL
    }
}

/// Recent generic link cards for `GET /api/v1/trends/links`.
///
/// Only public/unlisted statuses on live, non-quarantined rows contribute, and each URL
/// appears once at its newest read. Account and status cards are not link trends.
pub async fn recent_link_cards(pool: &PgPool, limit: i64) -> Result<Vec<Value>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT card FROM ( \
             SELECT DISTINCT ON (p.url) p.url, p.card, p.fetched_at \
               FROM status_link_preview p JOIN status s ON s.id = p.status_id \
              WHERE NOT p.failed AND p.card->>'kind' = 'link' \
                AND s.deleted_at IS NULL AND s.quarantined_at IS NULL \
                AND s.visibility IN ('public', 'unlisted') \
                AND p.fetched_at > now() - interval '7 days' \
              ORDER BY p.url, p.fetched_at DESC \
         ) latest ORDER BY fetched_at DESC LIMIT $1",
    )
    .bind(limit)
    .fetch_all(pool)
    .await
}
