//! Statuses and the two timeline lanes.
//!
//! The home timeline is a union, not a single scan: statuses of ordinary accounts are
//! materialised into `timeline_entry` by the `fan_out` worker, while accounts above
//! [`BIG_ACCOUNT_THRESHOLD`] are merged at read time. Both lanes are ordered by the
//! same id and deduped, so a status that crosses the threshold never appears twice.

use std::collections::{BTreeMap, HashSet};
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::types::Json;
use sqlx::{FromRow, PgPool};

use nodus_server_core::limits::BIG_ACCOUNT_THRESHOLD;
use nodus_server_core::{PageOrder, PageParams, PageSize, Visibility};

/// A place a status points at, stored as the wire object's data.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StatusPlace {
    pub name: String,
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
    pub url: Option<String>,
}

/// When a status's event starts and (optionally) ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventWindow {
    pub start_time: DateTime<Utc>,
    pub end_time: Option<DateTime<Utc>>,
}

/// The optional place, event and group metadata a status is written with.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StatusDetails {
    pub place: Option<StatusPlace>,
    pub event: Option<EventWindow>,
    pub group_id: Option<String>,
}

/// What one account answered about an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attendance {
    WillAttend,
    MightAttend,
    WillNotAttend,
}

impl Attendance {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WillAttend => "will_attend",
            Self::MightAttend => "might_attend",
            Self::WillNotAttend => "will_not_attend",
        }
    }

    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "will_attend" => Some(Self::WillAttend),
            "might_attend" => Some(Self::MightAttend),
            "will_not_attend" => Some(Self::WillNotAttend),
            _ => None,
        }
    }
}

/// Event attendance tallies for one status, plus the viewer's own answer when present.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventAttendanceCounts {
    pub will_attend: i64,
    pub might_attend: i64,
    pub will_not_attend: i64,
    pub viewer_attendance: Option<Attendance>,
}

/// A row of `status`, as the timeline queries return it.
#[derive(Debug, Clone, FromRow)]
pub struct StatusRow {
    pub id: String,
    pub account_id: String,
    pub uri: Option<String>,
    pub content: String,
    pub content_html: String,
    pub content_source: Option<String>,
    pub content_format: String,
    pub spoiler_text: String,
    pub visibility: String,
    pub sensitive: bool,
    pub in_reply_to_id: Option<String>,
    pub in_reply_to_account_id: Option<String>,
    pub reblog_of_id: Option<String>,
    /// The group this status belongs to, when it was posted into one.
    pub group_id: Option<String>,
    pub language: Option<String>,
    pub local: bool,
    pub edited_at: Option<DateTime<Utc>>,
    /// When the author pinned the post to their profile; `None` means unpinned.
    pub pinned_at: Option<DateTime<Utc>>,
    /// The author's pin position (`0` is first), when pinned. Kept separate from
    /// `pinned_at` so a remote refresh preserves the peer's published order.
    pub pin_rank: Option<i32>,
    /// Set when moderation quarantines the post; the row stays readable to moderation
    /// but not to the public surfaces.
    pub quarantined_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub favourites_count: i64,
    pub reblogs_count: i64,
    pub replies_count: i64,
    /// What the origin published for a remote status, when its counts have been read.
    ///
    /// `None` is "the peer never told us", which is not `0`: the DTO prefers these for a
    /// remote status and falls back to the local counters above when they are absent.
    pub remote_favourites_count: Option<i64>,
    pub remote_reblogs_count: Option<i64>,
    pub remote_replies_count: Option<i64>,
    /// When the origin's counts were last read, and whether that read failed. A failed
    /// read is retried sooner than a good one expires, so a dead peer does not cost every
    /// status read its full fetch budget.
    pub remote_counts_at: Option<DateTime<Utc>>,
    pub remote_counts_failed: bool,
    /// The origin's reaction map, keyed by emoji or custom shortcode. Empty for a local
    /// status and until a remote note's reaction tally has been read.
    pub remote_reactions: Json<BTreeMap<String, i64>>,
    /// Place metadata, when the status names a location.
    pub place: Option<Json<StatusPlace>>,
    /// Event window start; `None` when the status is not an event.
    pub event_start_time: Option<DateTime<Utc>>,
    pub event_end_time: Option<DateTime<Utc>>,
}

/// Minimal identity of a status row including a soft-deleted tombstone, used by on-demand
/// resurrection to decide whether a direct link that missed can be fetched from its origin.
#[derive(Debug, Clone, FromRow)]
pub struct StatusTombstone {
    pub id: String,
    pub account_id: String,
    pub uri: Option<String>,
    pub reblog_of_id: Option<String>,
    pub local: bool,
    pub deleted_at: Option<DateTime<Utc>>,
}

pub(crate) const STATUS_COLUMNS: &str = "s.id, s.account_id, s.uri, s.content, s.content_html, \
     s.content_source, s.content_format, s.spoiler_text, s.visibility, s.sensitive, s.in_reply_to_id, s.in_reply_to_account_id, \
     s.reblog_of_id, s.group_id, s.language, s.local, s.edited_at, s.quarantined_at, s.pinned_at, s.pin_rank, s.created_at, \
     s.favourites_count, s.reblogs_count, s.replies_count, \
     s.remote_favourites_count, s.remote_reblogs_count, s.remote_replies_count, \
     s.remote_counts_at, s.remote_counts_failed, s.remote_reactions, \
     s.place, s.event_start_time, s.event_end_time";

/// The newest creation time among stored statuses of `account_id`, or `None` when none.
pub async fn latest_status_at(
    pool: &PgPool,
    account_id: &str,
) -> Result<Option<DateTime<Utc>>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT max(created_at) FROM status \
          WHERE account_id = $1 AND deleted_at IS NULL",
    )
    .bind(account_id)
    .fetch_one(pool)
    .await
}

/// The oldest stored status URI of `account_id` beginning with `prefix`.
pub async fn oldest_status_uri_with_prefix(
    pool: &PgPool,
    account_id: &str,
    prefix: &str,
) -> Result<Option<String>, sqlx::Error> {
    let pattern = format!("{}%", prefix.trim_end_matches('/'));
    sqlx::query_scalar(
        "SELECT uri FROM status \
          WHERE account_id = $1 AND deleted_at IS NULL AND uri IS NOT NULL \
            AND uri LIKE $2 \
          ORDER BY id ASC LIMIT 1",
    )
    .bind(account_id)
    .bind(pattern)
    .fetch_optional(pool)
    .await
}

/// A page of statuses, newest first.
#[derive(Debug, Clone)]
pub struct StatusPage {
    pub items: Vec<StatusRow>,
    /// The cursor for the next page: present only when another page exists, because a
    /// `Link` header on the last page makes clients loop on an empty response.
    pub next_max_id: Option<String>,
}

/// One revision of a status, as `GET /api/v1/statuses/{id}/history` reports it.
#[derive(Debug, Clone, FromRow)]
pub struct StatusEditRow {
    pub content: String,
    pub spoiler_text: String,
    pub sensitive: bool,
    pub created_at: DateTime<Utc>,
}

/// One status by id, tombstoned rows excluded.
pub async fn by_id(pool: &PgPool, id: &str) -> Result<Option<StatusRow>, sqlx::Error> {
    let sql =
        format!("SELECT {STATUS_COLUMNS} FROM status s WHERE s.id = $1 AND s.deleted_at IS NULL");
    sqlx::query_as::<_, StatusRow>(&sql)
        .bind(id)
        .fetch_optional(pool)
        .await
}

/// One status by id, including a soft-deleted tombstone.
///
/// [`by_id`] answers whether the row is live; this answers what a tombstone still carries
/// so a pruned remote link can be re-fetched and restored.
pub async fn by_id_including_deleted(
    pool: &PgPool,
    id: &str,
) -> Result<Option<StatusTombstone>, sqlx::Error> {
    sqlx::query_as::<_, StatusTombstone>(
        "SELECT id, account_id, uri, reblog_of_id, local, deleted_at \
           FROM status WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
}

/// Many statuses by id, for a page that points at several; deleted rows are absent.
pub async fn by_ids(pool: &PgPool, ids: &[String]) -> Result<Vec<StatusRow>, sqlx::Error> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s WHERE s.id = ANY($1) AND s.deleted_at IS NULL"
    );
    sqlx::query_as::<_, StatusRow>(&sql)
        .bind(ids)
        .fetch_all(pool)
        .await
}

/// The hashtags a status carries, alphabetically.
///
/// Tags live in `status_tag` rather than on the row, so every payload that shows a post
/// has to ask for them; without this a client renders `#tag` as plain text and a tag
/// timeline disagrees with the post that fed it.
pub async fn tags_of(pool: &PgPool, status_id: &str) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT tag::text FROM status_tag WHERE status_id = $1 ORDER BY tag")
        .bind(status_id)
        .fetch_all(pool)
        .await
}

/// The accounts a status mentions, so a client can link them instead of showing text.
pub async fn mentions_of(pool: &PgPool, status_id: &str) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT account_id FROM status_mention WHERE status_id = $1 ORDER BY account_id",
    )
    .bind(status_id)
    .fetch_all(pool)
    .await
}

/// Replaces the accounts a remote status mentions.
pub async fn replace_mentions(
    pool: &PgPool,
    status_id: &str,
    account_ids: &[String],
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM status_mention WHERE status_id = $1")
        .bind(status_id)
        .execute(&mut *tx)
        .await?;
    for account_id in account_ids {
        sqlx::query(
            "INSERT INTO status_mention (status_id, account_id) VALUES ($1, $2) \
             ON CONFLICT DO NOTHING",
        )
        .bind(status_id)
        .bind(account_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// A custom emoji a status uses, without the surrounding colons.
#[derive(Debug, Clone, PartialEq, Eq, FromRow, serde::Deserialize)]
pub struct StatusEmoji {
    pub shortcode: String,
    pub url: String,
}

/// The custom emoji a status uses, in the order the peer sent them.
pub async fn emojis_of(pool: &PgPool, status_id: &str) -> Result<Vec<StatusEmoji>, sqlx::Error> {
    sqlx::query_as::<_, StatusEmoji>(
        "SELECT shortcode, url FROM status_emoji WHERE status_id = $1 ORDER BY position, shortcode",
    )
    .bind(status_id)
    .fetch_all(pool)
    .await
}

/// The origin's emoji pictures for the reactions it reported, as status custom emoji.
///
/// Each reaction key `:name@host:` needs the emoji declared under the full token so a
/// renderer expands it; the stored map already keys by that token.
pub async fn reaction_emojis_of(
    pool: &PgPool,
    status_id: &str,
) -> Result<Vec<StatusEmoji>, sqlx::Error> {
    let row: Option<(Option<serde_json::Value>, Option<String>)> = sqlx::query_as(
        "SELECT s.remote_reaction_emojis, owner.domain::text \
           FROM status s JOIN account owner ON owner.id = s.account_id \
          WHERE s.id = $1",
    )
    .bind(status_id)
    .fetch_optional(pool)
    .await?;
    let Some((map, origin_host)) = row else {
        return Ok(Vec::new());
    };
    Ok(reaction_emojis_from(map.as_ref(), origin_host.as_deref()))
}

/// Turns a stored reaction emoji map into custom emoji entries, dropping unusable URLs and
/// normalizing legacy `name@.`/bare keys to the canonical `name@host` token.
pub(crate) fn reaction_emojis_from(
    map: Option<&serde_json::Value>,
    origin_host: Option<&str>,
) -> Vec<StatusEmoji> {
    let Some(object) = map.and_then(serde_json::Value::as_object) else {
        return Vec::new();
    };
    let mut out: Vec<StatusEmoji> = object
        .iter()
        .filter_map(|(name, url)| {
            let url = url.as_str()?.trim();
            let shortcode =
                crate::reactions::normalize_stored_reaction_emoji_key(name, origin_host);
            let safe = !shortcode.is_empty()
                && (url.starts_with("https://") || url.starts_with("http://"))
                && !url.chars().any(|c| c.is_control() || c.is_whitespace());
            safe.then(|| StatusEmoji {
                shortcode,
                url: url.to_owned(),
            })
        })
        .collect();
    out.sort_by(|a, b| a.shortcode.cmp(&b.shortcode));
    out
}

/// Replaces the custom emoji a remote status uses.
pub async fn replace_emojis(
    pool: &PgPool,
    status_id: &str,
    emojis: &[StatusEmoji],
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM status_emoji WHERE status_id = $1")
        .bind(status_id)
        .execute(&mut *tx)
        .await?;
    for (position, emoji) in emojis.iter().enumerate() {
        sqlx::query(
            "INSERT INTO status_emoji (status_id, shortcode, url, position) \
             VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
        )
        .bind(status_id)
        .bind(&emoji.shortcode)
        .bind(&emoji.url)
        .bind(i32::try_from(position).unwrap_or(i32::MAX))
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Adds custom emoji a status does not already have, keeping existing rows and URLs.
///
/// Returns how many rows were inserted. Repair paths use this instead of
/// [`replace_emojis`] so a peer document that omits a locally resolved emoji cannot
/// duplicate or overwrite an emoji already stored for the status.
pub async fn add_emojis(
    pool: &PgPool,
    status_id: &str,
    emojis: &[StatusEmoji],
) -> Result<usize, sqlx::Error> {
    if emojis.is_empty() {
        return Ok(0);
    }
    let mut tx = pool.begin().await?;
    let base: i32 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(position) + 1, 0) FROM status_emoji WHERE status_id = $1",
    )
    .bind(status_id)
    .fetch_one(&mut *tx)
    .await?;
    let mut added = 0usize;
    for (offset, emoji) in emojis.iter().enumerate() {
        let position = base.saturating_add(i32::try_from(offset).unwrap_or(i32::MAX));
        let result = sqlx::query(
            "INSERT INTO status_emoji (status_id, shortcode, url, position) \
             VALUES ($1, $2, $3, $4) ON CONFLICT (status_id, shortcode) DO NOTHING",
        )
        .bind(status_id)
        .bind(&emoji.shortcode)
        .bind(&emoji.url)
        .bind(position)
        .execute(&mut *tx)
        .await?;
        added += usize::try_from(result.rows_affected()).unwrap_or(0);
    }
    tx.commit().await?;
    Ok(added)
}

/// Counts direct stored replies to one status, excluding deleted rows.
pub async fn direct_replies_count(pool: &PgPool, status_id: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT count(*) FROM status WHERE in_reply_to_id = $1 AND deleted_at IS NULL",
    )
    .bind(status_id)
    .fetch_one(pool)
    .await
}

/// Replaces the hashtags a remote status carries.
pub async fn replace_tags(
    pool: &PgPool,
    status_id: &str,
    tags: &[String],
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM status_tag WHERE status_id = $1")
        .bind(status_id)
        .execute(&mut *tx)
        .await?;
    for tag in tags {
        sqlx::query(
            "INSERT INTO status_tag (status_id, tag) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        )
        .bind(status_id)
        .bind(tag)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// One status by its canonical `ActivityPub` URI.
pub async fn by_uri(pool: &PgPool, uri: &str) -> Result<Option<StatusRow>, sqlx::Error> {
    let sql =
        format!("SELECT {STATUS_COLUMNS} FROM status s WHERE s.uri = $1 AND s.deleted_at IS NULL");
    sqlx::query_as::<_, StatusRow>(&sql)
        .bind(uri)
        .fetch_optional(pool)
        .await
}

/// One status by canonical URI, including a soft-deleted tombstone.
pub async fn by_uri_including_deleted(
    pool: &PgPool,
    uri: &str,
) -> Result<Option<StatusTombstone>, sqlx::Error> {
    sqlx::query_as::<_, StatusTombstone>(
        "SELECT id, account_id, uri, reblog_of_id, local, deleted_at \
           FROM status WHERE uri = $1",
    )
    .bind(uri)
    .fetch_optional(pool)
    .await
}

/// Attaches a stored remote status to the original it renotes when the row was stored as
/// a bare note before its boost relation was known (for example a pure Misskey renote).
///
/// The wrapper keeps its tombstone so [`restore_deleted`] remains the only place that
/// clears `deleted_at`; returns whether the wrapper row was updated.
pub async fn attach_boost_original(
    pool: &PgPool,
    wrapper_id: &str,
    original_id: &str,
) -> Result<bool, sqlx::Error> {
    let updated = sqlx::query(
        "UPDATE status SET reblog_of_id = $2, last_touched_at = now() \
          WHERE id = $1 AND NOT local AND reblog_of_id IS NULL \
            AND EXISTS (SELECT 1 FROM status o WHERE o.id = $2 AND o.deleted_at IS NULL)",
    )
    .bind(wrapper_id)
    .bind(original_id)
    .execute(pool)
    .await?;
    Ok(updated.rows_affected() == 1)
}

/// Clears the soft-delete tombstone on a remote status and restarts its retention clock.
///
/// A boost wrapper whose original is also deleted restores both in the same transaction,
/// original first, then re-establishes the boost edge and boosted count. Reply counts of
/// the restored row and its live parent are recomputed so the row is consistent with the
/// rows around it. Local statuses are never restored by this seam, and the remote
/// account's `statuses_count` is left alone because prune never decremented it.
pub async fn restore_deleted(pool: &PgPool, id: &str) -> Result<Option<StatusRow>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let focal: Option<(String, Option<String>, bool)> =
        sqlx::query_as("SELECT id, reblog_of_id, local FROM status WHERE id = $1 FOR UPDATE")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
    let Some((focal_id, reblog_of_id, local)) = focal else {
        return Ok(None);
    };
    if local {
        return Ok(None);
    }
    if let Some(original_id) = reblog_of_id.as_deref() {
        let original: Option<(bool, Option<DateTime<Utc>>)> =
            sqlx::query_as("SELECT local, deleted_at FROM status WHERE id = $1 FOR UPDATE")
                .bind(original_id)
                .fetch_optional(&mut *tx)
                .await?;
        let Some((original_local, original_deleted)) = original else {
            return Ok(None);
        };
        if original_local && original_deleted.is_some() {
            return Ok(None);
        }
        if original_deleted.is_some() {
            sqlx::query(
                "UPDATE status SET deleted_at = NULL, last_touched_at = now() WHERE id = $1",
            )
            .bind(original_id)
            .execute(&mut *tx)
            .await?;
        } else if !original_local {
            sqlx::query("UPDATE status SET last_touched_at = now() WHERE id = $1")
                .bind(original_id)
                .execute(&mut *tx)
                .await?;
        }
        refresh_replies_count(&mut tx, original_id).await?;
        sqlx::query("UPDATE status SET deleted_at = NULL, last_touched_at = now() WHERE id = $1")
            .bind(&focal_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO status_boost \
                 (status_id, account_id, boost_status_id, activity_uri, local, created_at) \
             SELECT reblog_of_id, account_id, id, uri, local, created_at FROM status \
              WHERE id = $1 AND reblog_of_id IS NOT NULL \
             ON CONFLICT (status_id, account_id) DO UPDATE SET \
                 boost_status_id = COALESCE(status_boost.boost_status_id, EXCLUDED.boost_status_id), \
                 activity_uri = COALESCE(status_boost.activity_uri, EXCLUDED.activity_uri)",
        )
        .bind(&focal_id)
        .execute(&mut *tx)
        .await?;
        refresh_reblogs_count(&mut tx, original_id).await?;
    } else {
        sqlx::query("UPDATE status SET deleted_at = NULL, last_touched_at = now() WHERE id = $1")
            .bind(&focal_id)
            .execute(&mut *tx)
            .await?;
        refresh_replies_count(&mut tx, &focal_id).await?;
        let parent: Option<String> =
            sqlx::query_scalar("SELECT in_reply_to_id FROM status WHERE id = $1")
                .bind(&focal_id)
                .fetch_one(&mut *tx)
                .await?;
        if let Some(parent_id) = parent {
            sqlx::query(
                "UPDATE status SET replies_count = \
                     (SELECT count(*) FROM status WHERE in_reply_to_id = $1 AND deleted_at IS NULL), \
                     last_touched_at = now() \
                  WHERE id = $1 AND deleted_at IS NULL",
            )
            .bind(&parent_id)
            .execute(&mut *tx)
            .await?;
        }
    }
    let sql = format!("SELECT {STATUS_COLUMNS_SIMPLE} FROM status WHERE id = $1");
    let row = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(&focal_id)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Some(row))
}

/// Marks a live status as touched now, refreshing its local retention clock.
pub async fn touch(pool: &PgPool, status_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE status SET last_touched_at = now() WHERE id = $1 AND deleted_at IS NULL")
        .bind(status_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Trims and validates a peer-published language tag.
///
/// The accepted shape is a short BCP 47 tag: a two- or three-letter primary language
/// followed by hyphen-separated 2..=8 character alphanumeric subtags (`ja`, `en-US`,
/// `zh-Hans`). Free text, markup and empty values are rejected so a stored language is
/// always a hint a translation provider can use.
#[must_use]
pub fn normalize_language(raw: &str) -> Option<String> {
    let code = raw.trim();
    if code.is_empty() {
        return None;
    }
    let mut parts = code.split('-');
    let primary = parts.next().unwrap_or_default();
    if !(2..=3).contains(&primary.len()) || !primary.bytes().all(|byte| byte.is_ascii_alphabetic())
    {
        return None;
    }
    for part in parts {
        if !(2..=8).contains(&part.len()) || !part.bytes().all(|byte| byte.is_ascii_alphanumeric())
        {
            return None;
        }
    }
    Some(code.to_owned())
}

/// A remote note learned from an inbound activity.
#[derive(Debug, Clone)]
pub struct NewRemoteStatus<'a> {
    pub id: &'a str,
    pub account_id: &'a str,
    pub uri: &'a str,
    pub content: &'a str,
    pub content_html: &'a str,
    pub spoiler_text: &'a str,
    pub sensitive: bool,
    /// `public`, `unlisted`, `private` or `direct`, derived from the note's addressing.
    pub visibility: &'a str,
    /// The BCP 47-ish language tag the peer published, when it published a usable one.
    pub language: Option<&'a str>,
    pub in_reply_to_id: Option<&'a str>,
    pub in_reply_to_account_id: Option<&'a str>,
    pub created_at: DateTime<Utc>,
}

/// Inserts or refreshes a remote note, keyed by its canonical URI.
pub async fn upsert_remote(
    pool: &PgPool,
    new: &NewRemoteStatus<'_>,
) -> Result<StatusRow, sqlx::Error> {
    upsert_remote_with_details(pool, new, &StatusDetails::default()).await
}

/// Inserts or refreshes a remote note, carrying the place and event metadata it published.
pub async fn upsert_remote_with_details(
    pool: &PgPool,
    new: &NewRemoteStatus<'_>,
    details: &StatusDetails,
) -> Result<StatusRow, sqlx::Error> {
    let mut tx = pool.begin().await?;
    // The previous version is read before the upsert so the history can tell a real
    // change from a peer repeating itself.
    let previous: Option<(String, String, bool)> =
        sqlx::query_as("SELECT content, spoiler_text, sensitive FROM status WHERE uri = $1")
            .bind(new.uri)
            .fetch_optional(&mut *tx)
            .await?;
    // A row that already exists is a re-delivery, an edit, or a tombstone; only the first
    // insert adds a status the account did not have before.
    let inserted = previous.is_none();
    let sql = format!(
        "INSERT INTO status (id, account_id, uri, content, content_html, spoiler_text, \
             visibility, sensitive, in_reply_to_id, in_reply_to_account_id, language, local, \
             created_at, place, event_start_time, event_end_time) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, false, $12, $13, $14, $15) \
         ON CONFLICT (uri) DO UPDATE SET content = EXCLUDED.content, \
             content_html = EXCLUDED.content_html, spoiler_text = EXCLUDED.spoiler_text, \
             sensitive = EXCLUDED.sensitive, visibility = EXCLUDED.visibility, \
             language = COALESCE(EXCLUDED.language, status.language), \
             place = EXCLUDED.place, event_start_time = EXCLUDED.event_start_time, \
             event_end_time = EXCLUDED.event_end_time, edited_at = now(), \
             last_touched_at = now() \
         RETURNING {STATUS_COLUMNS_SIMPLE}"
    );
    let row = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(new.id)
        .bind(new.account_id)
        .bind(new.uri)
        .bind(new.content)
        .bind(new.content_html)
        .bind(new.spoiler_text)
        .bind(new.visibility)
        .bind(new.sensitive)
        .bind(new.in_reply_to_id)
        .bind(new.in_reply_to_account_id)
        .bind(new.language)
        .bind(new.created_at)
        .bind(details.place.as_ref().map(|place| Json(place.clone())))
        .bind(details.event.map(|event| event.start_time))
        .bind(details.event.and_then(|event| event.end_time))
        .fetch_one(&mut *tx)
        .await?;
    if let Some((old_content, old_spoiler, old_sensitive)) = previous {
        if old_content != new.content
            || old_spoiler != new.spoiler_text
            || old_sensitive != new.sensitive
        {
            record_edit(
                &mut tx,
                &row.id,
                new.content,
                new.spoiler_text,
                new.sensitive,
            )
            .await?;
        }
    }
    if let Some(parent_id) = new.in_reply_to_id {
        refresh_replies_count(&mut tx, parent_id).await?;
    }
    // The same one write `statuses::create` makes for a local author: the counter is the
    // account's count of the statuses this instance holds for it, and a remote profile's
    // Posts tab reads the same rows the number does. A re-delivered note is not a second
    // post, so it must not count twice.
    if inserted {
        sqlx::query(
            "UPDATE account SET statuses_count = statuses_count + 1, \
                 last_status_at = GREATEST(COALESCE(last_status_at, $2), $2) WHERE id = $1",
        )
        .bind(new.account_id)
        .bind(new.created_at)
        .execute(&mut *tx)
        .await?;
        // A remote note a local account follows belongs in its home timeline exactly like
        // a local post: materialise it for accepted followers below the big-account
        // threshold, which is the lane the read path unions with the big-account scan.
        fan_out_home(&mut tx, new.account_id, &row.id, &row.visibility).await?;
    }
    tx.commit().await?;
    Ok(row)
}

/// Links an already-stored remote reply to its parent after the parent was stored later.
///
/// `upsert_remote` writes `in_reply_to_id` once at insert. A note that arrived before its
/// parent existed stays a root in the thread query until a thread backfill stores the
/// parent; this fills that link in without touching a row that already has a parent. The
/// parent's reply counter is refreshed in the same transaction, so the context payload sees
/// the same count the thread will return. `true` means the child was linked by this call.
pub async fn link_remote_reply(
    pool: &PgPool,
    child_uri: &str,
    parent_uri: &str,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let child: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT id, in_reply_to_id FROM status \
          WHERE uri = $1 AND local = false AND deleted_at IS NULL FOR UPDATE",
    )
    .bind(child_uri)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((child_id, current_parent)) = child else {
        tx.commit().await?;
        return Ok(false);
    };
    if current_parent.is_some() {
        tx.commit().await?;
        return Ok(false);
    }
    let parent: Option<(String, String)> =
        sqlx::query_as("SELECT id, account_id FROM status WHERE uri = $1 AND deleted_at IS NULL")
            .bind(parent_uri)
            .fetch_optional(&mut *tx)
            .await?;
    let Some((parent_id, parent_account_id)) = parent else {
        tx.commit().await?;
        return Ok(false);
    };
    if parent_id == child_id {
        tx.commit().await?;
        return Ok(false);
    }
    sqlx::query(
        "UPDATE status SET in_reply_to_id = $2, in_reply_to_account_id = $3, \
             last_touched_at = now() WHERE id = $1",
    )
    .bind(&child_id)
    .bind(&parent_id)
    .bind(&parent_account_id)
    .execute(&mut *tx)
    .await?;
    refresh_replies_count(&mut tx, &parent_id).await?;
    tx.commit().await?;
    Ok(true)
}

/// Refreshes a remote note from an edit by its author.
#[expect(
    clippy::too_many_arguments,
    reason = "one statement replaces the editable content and visibility of a stored remote note"
)]
pub async fn update_remote_content(
    pool: &PgPool,
    uri: &str,
    account_id: &str,
    content: &str,
    content_html: &str,
    spoiler_text: &str,
    sensitive: bool,
    visibility: Option<&str>,
) -> Result<Option<StatusRow>, sqlx::Error> {
    update_remote_content_with_details(
        pool,
        uri,
        account_id,
        content,
        content_html,
        spoiler_text,
        sensitive,
        visibility,
        None,
        &StatusDetails::default(),
    )
    .await
}

/// The same edit, carrying the language, place and event metadata the edited note now
/// publishes. A `None` language keeps what the row already stored.
#[expect(
    clippy::too_many_arguments,
    reason = "one statement replaces the editable content, language, place and event fields of a stored remote note"
)]
pub async fn update_remote_content_with_details(
    pool: &PgPool,
    uri: &str,
    account_id: &str,
    content: &str,
    content_html: &str,
    spoiler_text: &str,
    sensitive: bool,
    visibility: Option<&str>,
    language: Option<&str>,
    details: &StatusDetails,
) -> Result<Option<StatusRow>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    // The row's own text decides whether this is a revision: an Update that says what we
    // already have is not one.
    let previous: Option<(String, String, bool, String)> = sqlx::query_as(
        "SELECT content, spoiler_text, sensitive, content_html FROM status \
          WHERE uri = $1 AND account_id = $2 AND NOT local AND deleted_at IS NULL",
    )
    .bind(uri)
    .bind(account_id)
    .fetch_optional(&mut *tx)
    .await?;
    let sql = format!(
        "UPDATE status SET content = $3, content_html = $4, spoiler_text = $5, \
             sensitive = $6, visibility = COALESCE($7, visibility), \
             language = COALESCE($8, language), \
             place = $9, event_start_time = $10, event_end_time = $11, edited_at = now(), \
             last_touched_at = now() \
          WHERE uri = $1 AND account_id = $2 AND NOT local AND deleted_at IS NULL \
          RETURNING {STATUS_COLUMNS_SIMPLE}"
    );
    let row = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(uri)
        .bind(account_id)
        .bind(content)
        .bind(content_html)
        .bind(spoiler_text)
        .bind(sensitive)
        .bind(visibility)
        .bind(language)
        .bind(details.place.as_ref().map(|place| Json(place.clone())))
        .bind(details.event.map(|event| event.start_time))
        .bind(details.event.and_then(|event| event.end_time))
        .fetch_optional(&mut *tx)
        .await?;
    if let (Some((old_content, old_spoiler, old_sensitive, old_html)), Some(row)) = (previous, &row)
    {
        let text_changed =
            old_content != content || old_spoiler != spoiler_text || old_sensitive != sensitive;
        if text_changed {
            record_edit(&mut tx, &row.id, content, spoiler_text, sensitive).await?;
        }
        if text_changed || old_html != content_html {
            crate::link_previews::purge_for_status(&mut tx, &row.id).await?;
        }
    }
    tx.commit().await?;
    Ok(row)
}

/// Appends one revision. The caller has already compared it with the previous text.
async fn record_edit(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    status_id: &str,
    content: &str,
    spoiler_text: &str,
    sensitive: bool,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO status_edit (status_id, content, spoiler_text, sensitive) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(status_id)
    .bind(content)
    .bind(spoiler_text)
    .bind(sensitive)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The revisions of a status, newest first. An unedited post has none.
pub async fn edits(pool: &PgPool, status_id: &str) -> Result<Vec<StatusEditRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT content, spoiler_text, sensitive, created_at FROM status_edit \
          WHERE status_id = $1 ORDER BY created_at DESC, id DESC",
    )
    .bind(status_id)
    .fetch_all(pool)
    .await
}

/// Soft-deletes a remote status by URI, scoped to its owning account.
pub async fn delete_remote(
    pool: &PgPool,
    uri: &str,
    account_id: &str,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let deleted: Option<(String, Option<String>, Option<String>)> = sqlx::query_as(
        "UPDATE status SET deleted_at = now() \
          WHERE uri = $1 AND account_id = $2 AND NOT local AND deleted_at IS NULL \
          RETURNING id, in_reply_to_id, reblog_of_id",
    )
    .bind(uri)
    .bind(account_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((status_id, in_reply_to_id, reblog_of_id)) = deleted else {
        return Ok(false);
    };
    cleanup_deleted_status(
        &mut tx,
        &status_id,
        in_reply_to_id.as_deref(),
        reblog_of_id.as_deref(),
    )
    .await?;
    crate::link_previews::purge_for_status(&mut tx, &status_id).await?;
    // The tombstone leaves the account's live set, so the count has to follow it, exactly
    // as `delete_owned` does for a local author. Remote notes are never boosts, but the
    // predicate is spelled out so a future remote reblog cannot start counting.
    if reblog_of_id.is_none() {
        sqlx::query(
            "UPDATE account SET statuses_count = GREATEST(0, statuses_count - 1) WHERE id = $1",
        )
        .bind(account_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Soft-deletes every live status one remote actor posted.
///
/// The account stays: a tombstoned post is enough to stop serving it, and keeping the row
/// makes a repeated `Delete` idempotent while replies still resolve their author.
pub async fn delete_remote_actor(pool: &PgPool, account_id: &str) -> Result<u64, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let rows: Vec<(String, Option<String>, Option<String>)> = sqlx::query_as(
        "UPDATE status SET deleted_at = now() \
          WHERE account_id = $1 AND NOT local AND deleted_at IS NULL \
          RETURNING id, in_reply_to_id, reblog_of_id",
    )
    .bind(account_id)
    .fetch_all(&mut *tx)
    .await?;
    for (status_id, in_reply_to_id, reblog_of_id) in &rows {
        cleanup_deleted_status(
            &mut tx,
            status_id,
            in_reply_to_id.as_deref(),
            reblog_of_id.as_deref(),
        )
        .await?;
        crate::link_previews::purge_for_status(&mut tx, status_id).await?;
    }
    // One write for the whole tombstone rather than one per status: the account lost
    // exactly the rows that counted toward its count.
    let counted = rows
        .iter()
        .filter(|(_, _, reblog)| reblog.is_none())
        .count();
    if counted > 0 {
        sqlx::query(
            "UPDATE account SET statuses_count = GREATEST(0, statuses_count - $2) WHERE id = $1",
        )
        .bind(account_id)
        .bind(i64::try_from(counted).unwrap_or(i64::MAX))
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(u64::try_from(rows.len()).unwrap_or_default())
}

/// Soft-deletes remote public/unlisted notes of `account_id` whose `created_at` falls
/// strictly inside `(after, before)` and whose URI is absent from `seen_uris`.
///
/// Used when reconciling a complete outbox page against cached rows so deleted posts on
/// unfollowed accounts vanish without extra HTTP requests.
pub async fn reconcile_remote_outbox_window(
    pool: &PgPool,
    account_id: &str,
    after: DateTime<Utc>,
    before: DateTime<Utc>,
    seen_uris: &[String],
) -> Result<Vec<String>, sqlx::Error> {
    if after >= before || seen_uris.is_empty() {
        return Ok(Vec::new());
    }
    let mut tx = pool.begin().await?;
    let rows: Vec<(String, Option<String>, Option<String>)> = sqlx::query_as(
        "UPDATE status SET deleted_at = now() \
          WHERE account_id = $1 \
            AND NOT local \
            AND deleted_at IS NULL \
            AND reblog_of_id IS NULL \
            AND visibility IN ('public', 'unlisted') \
            AND uri IS NOT NULL \
            AND created_at > $2 \
            AND created_at < $3 \
            AND NOT (uri = ANY($4)) \
          RETURNING id, in_reply_to_id, reblog_of_id",
    )
    .bind(account_id)
    .bind(after)
    .bind(before)
    .bind(seen_uris)
    .fetch_all(&mut *tx)
    .await?;
    let mut deleted_ids = Vec::with_capacity(rows.len());
    for (status_id, in_reply_to_id, reblog_of_id) in &rows {
        cleanup_deleted_status(
            &mut tx,
            status_id,
            in_reply_to_id.as_deref(),
            reblog_of_id.as_deref(),
        )
        .await?;
        crate::link_previews::purge_for_status(&mut tx, status_id).await?;
        deleted_ids.push(status_id.clone());
    }
    if !deleted_ids.is_empty() {
        sqlx::query(
            "UPDATE account SET statuses_count = GREATEST(0, statuses_count - $2) WHERE id = $1",
        )
        .bind(account_id)
        .bind(i64::try_from(deleted_ids.len()).unwrap_or(i64::MAX))
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(deleted_ids)
}

/// Soft-deletes up to `batch_limit` cached remote statuses untouched for `retention_days`
/// that have no local follower, interaction, reply, boost, quote, library, attendance,
/// mention, or notification tie.
///
/// Age is measured from `last_touched_at` (insert, refresh, edit or interaction) rather
/// than the post's original `created_at`: a backfilled old post is a fresh cache entry.
/// Remote `account.statuses_count` is deliberately untouched because it reflects the peer's
/// published total rather than local cache retention.
pub async fn prune_unreferenced_remote(
    pool: &PgPool,
    retention_days: i64,
    batch_limit: i64,
) -> Result<u64, sqlx::Error> {
    if retention_days <= 0 || batch_limit <= 0 {
        return Ok(0);
    }
    let mut tx = pool.begin().await?;
    let rows: Vec<(String, Option<String>, Option<String>)> = sqlx::query_as(
        "WITH stale AS ( \
             SELECT s.id FROM status s \
              WHERE NOT s.local \
                AND s.deleted_at IS NULL \
                AND s.pinned_at IS NULL \
                AND s.last_touched_at < now() - make_interval(days => $1::int) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM follow f \
                      JOIN account follower ON follower.id = f.account_id \
                     WHERE f.target_account_id = s.account_id \
                       AND follower.local \
                       AND f.state = 'accepted' \
                ) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM favourite fav \
                      JOIN account a ON a.id = fav.account_id \
                     WHERE fav.status_id = s.id AND a.local \
                ) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM bookmark b WHERE b.status_id = s.id \
                ) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM status_reaction sr \
                      JOIN account a ON a.id = sr.account_id \
                     WHERE sr.status_id = s.id AND a.local \
                ) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM status child \
                     WHERE child.in_reply_to_id = s.id \
                       AND child.local \
                       AND child.deleted_at IS NULL \
                ) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM status boost \
                     WHERE boost.reblog_of_id = s.id \
                       AND boost.local \
                       AND boost.deleted_at IS NULL \
                ) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM library_item li WHERE li.status_id = s.id \
                ) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM status_quote sq \
                      JOIN status qs ON qs.id = sq.status_id \
                     WHERE sq.quoted_status_id = s.id \
                       AND qs.local \
                       AND qs.deleted_at IS NULL \
                ) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM status_attendance sa \
                      JOIN account a ON a.id = sa.account_id \
                     WHERE sa.status_id = s.id AND a.local \
                ) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM status_mention sm \
                      JOIN account a ON a.id = sm.account_id \
                     WHERE sm.status_id = s.id AND a.local \
                ) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM notification n WHERE n.status_id = s.id \
                ) \
              ORDER BY s.last_touched_at ASC, s.id ASC \
              LIMIT $2 \
         ) \
         UPDATE status s SET deleted_at = now() \
           FROM stale \
          WHERE s.id = stale.id \
         RETURNING s.id, s.in_reply_to_id, s.reblog_of_id",
    )
    .bind(i32::try_from(retention_days).unwrap_or(i32::MAX))
    .bind(batch_limit)
    .fetch_all(&mut *tx)
    .await?;
    for (status_id, in_reply_to_id, reblog_of_id) in &rows {
        cleanup_deleted_status(
            &mut tx,
            status_id,
            in_reply_to_id.as_deref(),
            reblog_of_id.as_deref(),
        )
        .await?;
        crate::link_previews::purge_for_status(&mut tx, status_id).await?;
    }
    tx.commit().await?;
    Ok(u64::try_from(rows.len()).unwrap_or_default())
}

fn page_bounds(params: PageParams) -> (Option<String>, Option<String>, &'static str) {
    let max_id = params.max_id.map(|id| id.to_string());
    let lower_id = params.lower_bound().map(|id| id.to_string());
    let order = match params.order() {
        PageOrder::NewestFirst => "DESC",
        PageOrder::OldestFirst => "ASC",
    };
    (max_id, lower_id, order)
}

/// The SQL predicate hiding a boost wrapper when its original is filtered out.
///
/// The outer row of a boost is the booster, so the outer predicates admit a boost of a
/// blocked, muted, domain-blocked, paused-domain, quarantined or suspended author. Every
/// timeline that shows boost wrappers applies the same gate to the original status and
/// its author here. `viewer_expr` is the bound reader parameter; `public_gate` adds the
/// public timeline's wider moderation set (instance blocks and silenced remote actors)
/// while follower timelines keep their own narrower outer predicate.
fn hidden_boost_target_predicate(viewer_expr: &str, public_gate: bool) -> String {
    let moderation = if public_gate {
        "OR EXISTS (SELECT 1 FROM instance_block ib \
           WHERE ib.domain = oa.domain AND ib.severity IN ('suspend', 'silence')) \
         OR EXISTS (SELECT 1 FROM remote_moderation rm \
           WHERE rm.actor_uri = oa.uri AND rm.action IN ('silence', 'suspend') \
             AND (rm.expires_at IS NULL OR rm.expires_at > now()))"
            .to_owned()
    } else {
        "OR EXISTS (SELECT 1 FROM remote_moderation rm \
           WHERE rm.actor_uri = oa.uri AND rm.action = 'suspend' \
             AND (rm.expires_at IS NULL OR rm.expires_at > now()))"
            .to_owned()
    };
    format!(
        "NOT EXISTS (SELECT 1 FROM status o \
           JOIN account oa ON oa.id = o.account_id \
          WHERE o.id = s.reblog_of_id \
            AND (o.deleted_at IS NOT NULL \
              OR o.quarantined_at IS NOT NULL \
              OR oa.deleted_at IS NOT NULL \
              OR oa.suspended_at IS NOT NULL \
              OR oa.silenced_at IS NOT NULL \
              OR EXISTS (SELECT 1 FROM account_domain_block od \
                          WHERE od.account_id = {viewer_expr} AND od.host = oa.domain) \
              OR EXISTS (SELECT 1 FROM account_relation rel \
                          WHERE rel.account_id = {viewer_expr} \
                            AND rel.target_account_id = oa.id \
                            AND rel.kind IN ('block', 'mute')) \
              OR EXISTS (SELECT 1 FROM domain_pause dp \
                          WHERE dp.domain = oa.domain \
                            AND (dp.expires_at IS NULL OR dp.expires_at > now())) \
              {moderation}))"
    )
}

/// `/api/v1/timelines/public`: public visibility only.
///
/// `/api/v1/timelines/public`: public visibility only.
///
/// A paused domain is hidden here, not in `by_id`: a moderator opening a report must still
/// see the post. Unlike `instance_block` (permanent, severity-bearing), a pause expires on
/// its own and is not announced to the peer, so the predicate reads `expires_at` directly.
///
/// `viewer` is the account reading the page, if any. A personal domain block, account
/// block or mute is the reader's own policy, so the handler supplies the authenticated
/// id and an anonymous caller passes `None` — the public read is unchanged for them,
/// including for boost wrappers whose original author the reader blocked. The predicate
/// lives here rather than in the handler so every public reader gets it, and so a handler
/// that forgets to pass a viewer is a compile error instead of a leak.
/// Upper keyset bound for a status-id cursor in canonical `(created_at, id)` order.
fn page_upper_bound_sql(param: &str) -> String {
    format!(
        "({param}::text IS NULL OR (s.created_at, s.id) < \
          (SELECT c.created_at, c.id FROM status c WHERE c.id = {param}))"
    )
}

/// Lower keyset bound for a status-id cursor in canonical `(created_at, id)` order.
fn page_lower_bound_sql(param: &str) -> String {
    format!(
        "({param}::text IS NULL OR (s.created_at, s.id) > \
          (SELECT c.created_at, c.id FROM status c WHERE c.id = {param}))"
    )
}

pub async fn public_page(
    pool: &PgPool,
    params: PageParams,
    local_only: bool,
    viewer: Option<&str>,
) -> Result<StatusPage, sqlx::Error> {
    let size = PageSize::default_max(params.limit);
    let (max_id, lower_id, order) = page_bounds(params);
    let group_visible = crate::groups::status_group_visible_clause("s", "$5::text");
    let boost_target_visible = hidden_boost_target_predicate("$5", true);
    let upper = page_upper_bound_sql("$1");
    let lower = page_lower_bound_sql("$2");
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
           JOIN account a ON a.id = s.account_id \
         WHERE s.deleted_at IS NULL AND s.visibility = 'public' \
           AND s.quarantined_at IS NULL \
           AND a.suspended_at IS NULL AND a.silenced_at IS NULL \
           AND a.deleted_at IS NULL \
           AND NOT EXISTS (SELECT 1 FROM instance_block b WHERE b.domain = a.domain \
                           AND b.severity IN ('suspend', 'silence')) \
           AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                           AND (p.expires_at IS NULL OR p.expires_at > now())) \
           AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                           AND m.action IN ('silence', 'suspend') \
                           AND (m.expires_at IS NULL OR m.expires_at > now())) \
           AND {group_visible} \
           AND ($5::text IS NULL OR NOT EXISTS (SELECT 1 FROM account_domain_block d \
                           WHERE d.account_id = $5 AND d.host = a.domain)) \
           AND ($5::text IS NULL OR NOT EXISTS (SELECT 1 FROM account_relation rel \
                           WHERE rel.account_id = $5 \
                             AND rel.target_account_id = s.account_id \
                             AND rel.kind IN ('block', 'mute'))) \
           AND ($5::text IS NULL OR {boost_target_visible}) \
           AND {upper} \
           AND {lower} \
           AND (NOT $3 OR s.local) \
         ORDER BY s.created_at {order}, s.id {order} LIMIT $4"
    );
    let rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(max_id)
        .bind(lower_id)
        .bind(local_only)
        .bind(size.as_i64() + 1)
        .bind(viewer)
        .fetch_all(pool)
        .await?;
    Ok(finish(rows, size))
}

/// `GET /users/{username}/outbox`: local, publicly addressable statuses by one author.
///
/// Direct and followers-only posts are absent, not merely filtered by the caller. An
/// outbox is a protocol surface a stranger can read, so the visibility predicate is in
/// the query that every other outbox reader uses.
pub async fn account_page(
    pool: &PgPool,
    account_id: &str,
    params: PageParams,
) -> Result<StatusPage, sqlx::Error> {
    let size = PageSize::default_max(params.limit);
    let (max_id, lower_id, order) = page_bounds(params);
    let group_visible = crate::groups::status_group_visible_clause("s", "NULL::text");
    let upper = page_upper_bound_sql("$2");
    let lower = page_lower_bound_sql("$3");
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
           JOIN account a ON a.id = s.account_id \
         WHERE s.account_id = $1 AND s.deleted_at IS NULL \
           AND s.quarantined_at IS NULL \
           AND a.deleted_at IS NULL \
           AND s.visibility IN ('public', 'unlisted') \
           AND {group_visible} \
           AND NOT EXISTS (SELECT 1 FROM domain_pause p JOIN account a ON a.id = s.account_id \
                            WHERE p.domain = a.domain \
                              AND (p.expires_at IS NULL OR p.expires_at > now())) \
           AND NOT EXISTS (SELECT 1 FROM account a JOIN remote_moderation m \
                            ON m.actor_uri = a.uri \
                           WHERE a.id = s.account_id \
                             AND m.action = 'suspend' \
                             AND (m.expires_at IS NULL OR m.expires_at > now())) \
           AND {upper} \
           AND {lower} \
         ORDER BY s.created_at {order}, s.id {order} LIMIT $4"
    );
    let rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(account_id)
        .bind(max_id)
        .bind(lower_id)
        .bind(size.as_i64() + 1)
        .fetch_all(pool)
        .await?;
    Ok(finish(rows, size))
}

/// The optional narrowing on a profile page.
///
/// The flags come from the Mastodon account-statuses surface. `pinned` restricts the page
/// to statuses the author pinned to their profile; the other flags are the ordinary
/// profile filters.
#[derive(Debug, Clone, Copy, Default)]
#[allow(clippy::struct_excessive_bools)]
pub struct ProfileFilters {
    pub exclude_replies: bool,
    pub exclude_reblogs: bool,
    pub only_media: bool,
    pub only_replies: bool,
    pub pinned: bool,
}

impl ProfileFilters {
    /// True when any filter narrows the profile status list.
    #[must_use]
    pub const fn any_active(self) -> bool {
        self.exclude_replies
            || self.exclude_reblogs
            || self.only_media
            || self.only_replies
            || self.pinned
    }
}

/// Server-side sort order for an account's status list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProfileSort {
    #[default]
    Newest,
    Oldest,
    Liked,
    Boosted,
}

impl ProfileSort {
    #[must_use]
    pub fn from_opt(value: Option<&str>) -> Self {
        match value {
            Some("oldest") => Self::Oldest,
            Some("liked") => Self::Liked,
            Some("boosted") => Self::Boosted,
            _ => Self::Newest,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Newest => "newest",
            Self::Oldest => "oldest",
            Self::Liked => "liked",
            Self::Boosted => "boosted",
        }
    }
}

/// A page of filtered/sorted account statuses with either keyset or offset continuation.
#[derive(Debug, Clone)]
pub struct FilteredStatusPage {
    pub items: Vec<StatusRow>,
    pub next_max_id: Option<String>,
    pub next_offset: Option<u32>,
}

/// Maximum offset allowed for offset-paginated profile lists.
pub const MAX_PROFILE_OFFSET: u32 = 10_000;

/// The effective favourite total used to order `sort=liked`.
const LIKED_METRIC: &str = "CASE WHEN s.reblog_of_id IS NOT NULL THEN \
     CASE WHEN orig.local THEN orig.favourites_count ELSE orig.remote_favourites_count END \
   ELSE CASE WHEN s.local THEN s.favourites_count ELSE s.remote_favourites_count END END";
/// The effective boost total used to order `sort=boosted`.
const BOOSTED_METRIC: &str = "CASE WHEN s.reblog_of_id IS NOT NULL THEN \
     CASE WHEN orig.local THEN orig.reblogs_count ELSE orig.remote_reblogs_count END \
   ELSE CASE WHEN s.local THEN s.reblogs_count ELSE s.remote_reblogs_count END END";

fn rank_metric(sort: ProfileSort) -> &'static str {
    if sort == ProfileSort::Boosted {
        BOOSTED_METRIC
    } else {
        LIKED_METRIC
    }
}

/// Encodes the keyset cursor of a ranked page: `r<score>_<status id>`.
///
/// Only URL-unreserved characters are used so the web client's `max_id` parser keeps the
/// whole token inside a `Link` header.
#[must_use]
pub fn encode_rank_cursor(score: i64, status_id: &str) -> String {
    format!("r{score}_{status_id}")
}

/// Parses [`encode_rank_cursor`].
#[must_use]
pub fn parse_rank_cursor(raw: &str) -> Option<(i64, &str)> {
    let rest = raw.strip_prefix('r')?;
    let (score, id) = rest.split_once('_')?;
    if id.is_empty() {
        return None;
    }
    score.parse::<i64>().ok().map(|score| (score, id))
}

/// One status's effective rank score in the requested order.
pub async fn rank_score<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    status_id: &str,
    sort: ProfileSort,
) -> Result<Option<i64>, sqlx::Error> {
    let metric = rank_metric(sort);
    let sql = format!(
        "SELECT ({metric}) FROM status s \
           LEFT JOIN status orig ON orig.id = s.reblog_of_id \
          WHERE s.id = $1"
    );
    let score: Option<Option<i64>> = sqlx::query_scalar(&sql)
        .bind(status_id)
        .fetch_optional(executor)
        .await?;
    Ok(score.flatten())
}

/// Whether any stored status of `account_id` still lacks the score its requested order
/// claims to sort by.
pub async fn has_unscored_account_statuses(
    pool: &PgPool,
    account_id: &str,
    sort: ProfileSort,
) -> Result<bool, sqlx::Error> {
    let metric = rank_metric(sort);
    let sql = format!(
        "SELECT EXISTS ( \
             SELECT 1 FROM status s \
               JOIN account a ON a.id = s.account_id \
               LEFT JOIN status orig ON orig.id = s.reblog_of_id \
              WHERE s.account_id = $1 AND s.deleted_at IS NULL \
                AND s.quarantined_at IS NULL AND a.deleted_at IS NULL \
                AND s.visibility IN ('public', 'unlisted') \
                AND a.domain IS NOT NULL \
                AND ({metric}) IS NULL \
         )"
    );
    sqlx::query_scalar(&sql)
        .bind(account_id)
        .fetch_one(pool)
        .await
}

/// The distinct status/original ids one score refresh batch should ask a remote origin about.
pub async fn unscored_account_status_ids(
    pool: &PgPool,
    account_id: &str,
    sort: ProfileSort,
    limit: i64,
) -> Result<Vec<String>, sqlx::Error> {
    let metric = rank_metric(sort);
    let sql = format!(
        "SELECT DISTINCT CASE WHEN s.reblog_of_id IS NOT NULL THEN orig.id ELSE s.id END AS target_id \
           FROM status s \
           JOIN account a ON a.id = s.account_id \
           LEFT JOIN status orig ON orig.id = s.reblog_of_id \
          WHERE s.account_id = $1 AND s.deleted_at IS NULL \
            AND s.quarantined_at IS NULL AND a.deleted_at IS NULL \
            AND s.visibility IN ('public', 'unlisted') \
            AND a.domain IS NOT NULL \
            AND ({metric}) IS NULL \
            AND (CASE WHEN s.reblog_of_id IS NOT NULL THEN orig.id ELSE s.id END) IS NOT NULL \
          ORDER BY target_id DESC LIMIT $2"
    );
    sqlx::query_scalar(&sql)
        .bind(account_id)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// Filtered and sorted statuses for `/api/v1/accounts/{id}/statuses`.
///
/// Keyset pagination is used for `Newest` and `Oldest` (the cursor is interpreted as the
/// exclusive bound in the sort direction). `Liked`/`Boosted` use a scored keyset cursor so
/// newly inserted history never shifts a page by an `OFFSET`. Explicit `offset` is kept
/// for older clients.
/// Recent public/unlisted statuses cached from a remote instance domain.
pub async fn recent_by_domain(
    pool: &PgPool,
    domain: &str,
    limit: i64,
) -> Result<Vec<StatusRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s JOIN account a ON a.id = s.account_id \
          WHERE a.domain = $1 AND s.deleted_at IS NULL AND s.quarantined_at IS NULL \
            AND s.visibility IN ('public', 'unlisted') \
          ORDER BY s.created_at DESC, s.id DESC LIMIT $2"
    );
    sqlx::query_as::<_, StatusRow>(&sql)
        .bind(domain)
        .bind(limit)
        .fetch_all(pool)
        .await
}

#[allow(clippy::too_many_lines)]
pub async fn account_statuses_page(
    pool: &PgPool,
    account_id: &str,
    params: PageParams,
    filters: ProfileFilters,
    sort: ProfileSort,
    offset: Option<u32>,
    viewer: Option<&str>,
) -> Result<FilteredStatusPage, sqlx::Error> {
    let size = PageSize::default_max(params.limit);
    let limit = usize::try_from(size.get()).unwrap_or(usize::from(u16::MAX));

    if offset.is_none() && matches!(sort, ProfileSort::Liked | ProfileSort::Boosted) {
        return ranked_account_statuses_page(pool, account_id, params, filters, sort, size, viewer)
            .await;
    }

    if offset.is_none() {
        let (max_id, lower_id, order) = if sort == ProfileSort::Oldest {
            let lower = params
                .max_id
                .or(params.min_id)
                .or(params.since_id)
                .map(|id| id.to_string());
            (None, lower, "ASC")
        } else {
            page_bounds(params)
        };
        let order_by = if filters.pinned && sort == ProfileSort::Newest {
            "s.pin_rank ASC NULLS LAST, s.pinned_at DESC, s.created_at DESC, s.id DESC".to_owned()
        } else {
            format!("s.created_at {order}, s.id {order}")
        };
        let upper = page_upper_bound_sql("$2");
        let lower = page_lower_bound_sql("$3");
        let group_visible = crate::groups::status_group_visible_clause("s", "$10::text");
        let sql = format!(
            "SELECT {STATUS_COLUMNS} FROM status s \
               JOIN account a ON a.id = s.account_id \
             WHERE s.account_id = $1 AND s.deleted_at IS NULL \
               AND s.quarantined_at IS NULL \
               AND a.deleted_at IS NULL \
               AND s.visibility IN ('public', 'unlisted') \
               AND {group_visible} \
               AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                               AND (p.expires_at IS NULL OR p.expires_at > now())) \
               AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                               AND m.action = 'suspend' \
                               AND (m.expires_at IS NULL OR m.expires_at > now())) \
               AND {upper} \
               AND {lower} \
               AND (NOT $5 OR s.in_reply_to_id IS NULL) \
               AND (NOT $6 OR s.in_reply_to_id IS NOT NULL) \
               AND (NOT $7 OR s.reblog_of_id IS NULL) \
               AND (NOT $8 OR EXISTS (SELECT 1 FROM media_attachment m \
                               WHERE m.status_id = COALESCE(s.reblog_of_id, s.id))) \
               AND (NOT $9 OR s.pinned_at IS NOT NULL) \
             ORDER BY {order_by} LIMIT $4"
        );
        let rows = sqlx::query_as::<_, StatusRow>(&sql)
            .bind(account_id)
            .bind(max_id)
            .bind(lower_id)
            .bind(size.as_i64() + 1)
            .bind(filters.exclude_replies)
            .bind(filters.only_replies)
            .bind(filters.exclude_reblogs)
            .bind(filters.only_media)
            .bind(filters.pinned)
            .bind(viewer)
            .fetch_all(pool)
            .await?;
        let page = finish(rows, size);
        return Ok(FilteredStatusPage {
            items: page.items,
            next_max_id: page.next_max_id,
            next_offset: None,
        });
    }

    let off = offset.unwrap_or(0).min(MAX_PROFILE_OFFSET);
    let metric = rank_metric(sort);
    let order_by = match sort {
        ProfileSort::Newest => "s.created_at DESC, s.id DESC".to_owned(),
        ProfileSort::Oldest => "s.created_at ASC, s.id ASC".to_owned(),
        ProfileSort::Liked | ProfileSort::Boosted => {
            format!("({metric}) DESC, s.created_at DESC, s.id DESC")
        }
    };
    let scored_filter = if matches!(sort, ProfileSort::Liked | ProfileSort::Boosted) {
        format!("AND (({metric}) IS NOT NULL OR a.domain IS NULL)")
    } else {
        String::new()
    };
    let group_visible = crate::groups::status_group_visible_clause("s", "$9::text");
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
           JOIN account a ON a.id = s.account_id \
           LEFT JOIN status orig ON orig.id = s.reblog_of_id \
         WHERE s.account_id = $1 AND s.deleted_at IS NULL \
           AND s.quarantined_at IS NULL \
           AND a.deleted_at IS NULL \
           AND s.visibility IN ('public', 'unlisted') \
           AND {group_visible} \
           AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                           AND (p.expires_at IS NULL OR p.expires_at > now())) \
           AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                           AND m.action = 'suspend' \
                           AND (m.expires_at IS NULL OR m.expires_at > now())) \
           {scored_filter} \
           AND (NOT $4 OR s.in_reply_to_id IS NULL) \
           AND (NOT $5 OR s.in_reply_to_id IS NOT NULL) \
           AND (NOT $6 OR s.reblog_of_id IS NULL) \
           AND (NOT $7 OR EXISTS (SELECT 1 FROM media_attachment m \
                           WHERE m.status_id = COALESCE(s.reblog_of_id, s.id))) \
           AND (NOT $8 OR s.pinned_at IS NOT NULL) \
         ORDER BY {order_by} LIMIT $2 OFFSET $3"
    );
    let mut rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(account_id)
        .bind(size.as_i64() + 1)
        .bind(i64::from(off))
        .bind(filters.exclude_replies)
        .bind(filters.only_replies)
        .bind(filters.exclude_reblogs)
        .bind(filters.only_media)
        .bind(filters.pinned)
        .bind(viewer)
        .fetch_all(pool)
        .await?;
    let next_offset = if rows.len() > limit {
        rows.truncate(limit);
        let next = off.saturating_add(size.get());
        (next <= MAX_PROFILE_OFFSET).then_some(next)
    } else {
        None
    };
    Ok(FilteredStatusPage {
        items: rows,
        next_max_id: None,
        next_offset,
    })
}

/// Keyset page for the scored sorts (`liked`/`boosted`).
///
/// Rows whose origin count has never been read are not mixed into a claimed popularity
/// order: they are excluded until the scorer has fetched their totals, and the pending
/// header tells the client more rows are coming.
async fn ranked_account_statuses_page(
    pool: &PgPool,
    account_id: &str,
    params: PageParams,
    filters: ProfileFilters,
    sort: ProfileSort,
    size: PageSize,
    viewer: Option<&str>,
) -> Result<FilteredStatusPage, sqlx::Error> {
    let limit = usize::try_from(size.get()).unwrap_or(usize::from(u16::MAX));
    let metric = rank_metric(sort);
    let cursor_raw = params.max_id.map(|id| id.to_string());
    let (cursor_score, cursor_id) = match cursor_raw.as_deref() {
        Some(raw) => match parse_rank_cursor(raw) {
            Some((score, id)) => (Some(score), Some(id.to_owned())),
            None => (None, None),
        },
        None => (None, None),
    };
    let group_visible = crate::groups::status_group_visible_clause("s", "$10::text");
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
           JOIN account a ON a.id = s.account_id \
           LEFT JOIN status orig ON orig.id = s.reblog_of_id \
         WHERE s.account_id = $1 AND s.deleted_at IS NULL \
           AND s.quarantined_at IS NULL \
           AND a.deleted_at IS NULL \
           AND s.visibility IN ('public', 'unlisted') \
           AND {group_visible} \
           AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                           AND (p.expires_at IS NULL OR p.expires_at > now())) \
           AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                           AND m.action = 'suspend' \
                           AND (m.expires_at IS NULL OR m.expires_at > now())) \
           AND (({metric}) IS NOT NULL OR a.domain IS NULL) \
           AND ($2::bigint IS NULL OR ({metric}) < $2 \
                OR (({metric}) = $2 AND (s.created_at, s.id) < \
                    (SELECT c.created_at, c.id FROM status c WHERE c.id = $3))) \
           AND (NOT $5 OR s.in_reply_to_id IS NULL) \
           AND (NOT $6 OR s.in_reply_to_id IS NOT NULL) \
           AND (NOT $7 OR s.reblog_of_id IS NULL) \
           AND (NOT $8 OR EXISTS (SELECT 1 FROM media_attachment m \
                           WHERE m.status_id = COALESCE(s.reblog_of_id, s.id))) \
           AND (NOT $9 OR s.pinned_at IS NOT NULL) \
         ORDER BY ({metric}) DESC, s.created_at DESC, s.id DESC LIMIT $4"
    );
    let mut rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(account_id)
        .bind(cursor_score)
        .bind(cursor_id)
        .bind(size.as_i64() + 1)
        .bind(filters.exclude_replies)
        .bind(filters.only_replies)
        .bind(filters.exclude_reblogs)
        .bind(filters.only_media)
        .bind(filters.pinned)
        .bind(viewer)
        .fetch_all(pool)
        .await?;
    let next_max_id = if rows.len() > limit {
        rows.truncate(limit);
        let Some(last) = rows.last() else {
            return Ok(FilteredStatusPage {
                items: rows,
                next_max_id: None,
                next_offset: None,
            });
        };
        rank_score(pool, &last.id, sort)
            .await?
            .map(|score| encode_rank_cursor(score, &last.id))
    } else {
        None
    };
    Ok(FilteredStatusPage {
        items: rows,
        next_max_id,
        next_offset: None,
    })
}

/// A profile page: an account's own statuses under the direct-reference rules.
///
/// Deliberately not `account_page`: that one is the outbox predicate set, and an outbox
/// does not know about a reader's personal domain blocks. This applies the strict
/// moderation gate (suspended/deleted authors, suspended instance blocks, paused
/// domains, suspended remote actors, the reader's own domain blocks) so a direct
/// profile stays reachable for a silenced author while still hiding what moderation
/// removed outright.
pub async fn profile_page(
    pool: &PgPool,
    account_id: &str,
    params: PageParams,
    filters: ProfileFilters,
    sort: ProfileSort,
    viewer: Option<&str>,
) -> Result<StatusPage, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    profile_rows(&mut conn, account_id, params, filters, sort, viewer).await
}

/// A profile page reached by handle: the account resolution and the page rows read in
/// one `REPEATABLE READ READ ONLY` snapshot, so the account the reader lands on is the
/// account whose posts are painted, even if the handle is moving between two requests.
///
/// The rows are [`profile_page`]'s, predicate and all: the handle form cannot disagree
/// with the id form about what a suspended or paused author contributes. A handle that
/// names nobody here is `None`, which the caller reports as a 404.
///
/// `domain == None` means a local account.
///
/// # Errors
///
/// A database error, unchanged.
pub async fn profile_page_by_handle(
    pool: &PgPool,
    username: &str,
    domain: Option<&str>,
    params: PageParams,
    filters: ProfileFilters,
    sort: ProfileSort,
    viewer: Option<&str>,
) -> Result<Option<(crate::accounts::AccountRow, StatusPage)>, sqlx::Error> {
    // `begin_with` for the same reason the page batch uses it: the isolation level must be
    // part of the transaction's first statement.
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let Some(account) = crate::accounts::by_handle(&mut *tx, username, domain).await? else {
        return Ok(None);
    };
    let page = profile_rows(&mut tx, &account.id, params, filters, sort, viewer).await?;
    tx.commit().await?;
    Ok(Some((account, page)))
}

#[allow(clippy::too_many_lines)]
async fn profile_rows(
    conn: &mut sqlx::PgConnection,
    account_id: &str,
    params: PageParams,
    filters: ProfileFilters,
    sort: ProfileSort,
    viewer: Option<&str>,
) -> Result<StatusPage, sqlx::Error> {
    let size = PageSize::default_max(params.limit);
    let limit = usize::try_from(size.get()).unwrap_or(usize::from(u16::MAX));
    if matches!(sort, ProfileSort::Liked | ProfileSort::Boosted) {
        let metric = rank_metric(sort);
        let cursor_raw = params.max_id.map(|id| id.to_string());
        let (cursor_score, cursor_id) = match cursor_raw.as_deref() {
            Some(raw) => match parse_rank_cursor(raw) {
                Some((score, id)) => (Some(score), Some(id.to_owned())),
                None => (None, None),
            },
            None => (None, None),
        };
        let group_visible = crate::groups::status_group_visible_clause("s", "$5::text");
        let sql = format!(
            "SELECT {STATUS_COLUMNS} FROM status s \
               JOIN account a ON a.id = s.account_id \
               LEFT JOIN status orig ON orig.id = s.reblog_of_id \
             WHERE s.account_id = $1 AND s.deleted_at IS NULL \
               AND s.visibility IN ('public', 'unlisted') \
               AND s.quarantined_at IS NULL \
               AND a.suspended_at IS NULL \
               AND a.deleted_at IS NULL \
               AND {group_visible} \
               AND NOT EXISTS (SELECT 1 FROM instance_block b WHERE b.domain = a.domain \
                               AND b.severity = 'suspend') \
               AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                               AND (p.expires_at IS NULL OR p.expires_at > now())) \
               AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                               AND m.action = 'suspend' \
                               AND (m.expires_at IS NULL OR m.expires_at > now())) \
               AND ($5::text IS NULL OR NOT EXISTS (SELECT 1 FROM account_domain_block d \
                               WHERE d.account_id = $5 AND d.host = a.domain)) \
               AND (({metric}) IS NOT NULL OR a.domain IS NULL) \
               AND ($2::bigint IS NULL OR ({metric}) < $2 \
                    OR (({metric}) = $2 AND (s.created_at, s.id) < \
                        (SELECT c.created_at, c.id FROM status c WHERE c.id = $3))) \
               AND (NOT $6 OR s.in_reply_to_id IS NULL) \
               AND (NOT $7 OR s.reblog_of_id IS NULL) \
               AND (NOT $8 OR EXISTS (SELECT 1 FROM media_attachment m WHERE m.status_id = s.id)) \
               AND (NOT $9 OR s.in_reply_to_id IS NOT NULL) \
               AND (NOT $10 OR s.pinned_at IS NOT NULL) \
             ORDER BY ({metric}) DESC, s.created_at DESC, s.id DESC LIMIT $4"
        );
        let mut rows = sqlx::query_as::<_, StatusRow>(&sql)
            .bind(account_id)
            .bind(cursor_score)
            .bind(cursor_id)
            .bind(size.as_i64() + 1)
            .bind(viewer)
            .bind(filters.exclude_replies)
            .bind(filters.exclude_reblogs)
            .bind(filters.only_media)
            .bind(filters.only_replies)
            .bind(filters.pinned)
            .fetch_all(&mut *conn)
            .await?;
        let next_max_id = if rows.len() > limit {
            rows.truncate(limit);
            if let Some(last) = rows.last() {
                rank_score(conn, &last.id, sort)
                    .await?
                    .map(|score| encode_rank_cursor(score, &last.id))
            } else {
                None
            }
        } else {
            None
        };
        return Ok(StatusPage {
            items: rows,
            next_max_id,
        });
    }

    let (max_id, lower_id, order) = if sort == ProfileSort::Oldest {
        let lower = params
            .max_id
            .or(params.min_id)
            .or(params.since_id)
            .map(|id| id.to_string());
        (None, lower, "ASC")
    } else {
        page_bounds(params)
    };
    let order_by = if filters.pinned && sort == ProfileSort::Newest {
        "s.pin_rank ASC NULLS LAST, s.pinned_at DESC, s.created_at DESC, s.id DESC".to_owned()
    } else if order == "ASC" {
        "s.created_at ASC, s.id ASC".to_owned()
    } else {
        "s.created_at DESC, s.id DESC".to_owned()
    };
    let upper = page_upper_bound_sql("$2");
    let lower = page_lower_bound_sql("$3");
    let group_visible = crate::groups::status_group_visible_clause("s", "$5::text");
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
           JOIN account a ON a.id = s.account_id \
         WHERE s.account_id = $1 AND s.deleted_at IS NULL \
           AND s.visibility IN ('public', 'unlisted') \
           AND s.quarantined_at IS NULL \
           AND a.suspended_at IS NULL \
           AND a.deleted_at IS NULL \
           AND {group_visible} \
           AND NOT EXISTS (SELECT 1 FROM instance_block b WHERE b.domain = a.domain \
                           AND b.severity = 'suspend') \
           AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                           AND (p.expires_at IS NULL OR p.expires_at > now())) \
           AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                           AND m.action = 'suspend' \
                           AND (m.expires_at IS NULL OR m.expires_at > now())) \
           AND ($5::text IS NULL OR NOT EXISTS (SELECT 1 FROM account_domain_block d \
                           WHERE d.account_id = $5 AND d.host = a.domain)) \
           AND (NOT $6 OR s.in_reply_to_id IS NULL) \
           AND (NOT $7 OR s.reblog_of_id IS NULL) \
           AND (NOT $8 OR EXISTS (SELECT 1 FROM media_attachment m WHERE m.status_id = s.id)) \
           AND (NOT $9 OR s.in_reply_to_id IS NOT NULL) \
           AND (NOT $10 OR s.pinned_at IS NOT NULL) \
           AND {upper} \
           AND {lower} \
         ORDER BY {order_by} LIMIT $4"
    );
    let rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(account_id)
        .bind(max_id)
        .bind(lower_id)
        .bind(size.as_i64() + 1)
        .bind(viewer)
        .bind(filters.exclude_replies)
        .bind(filters.exclude_reblogs)
        .bind(filters.only_media)
        .bind(filters.only_replies)
        .bind(filters.pinned)
        .fetch_all(&mut *conn)
        .await?;
    Ok(finish(rows, size))
}

/// How many statuses one page of an account export may carry.
///
/// Larger than a timeline page because an export is read by a script, not a screen, and
/// bounded because the whole point is that a 50 000-post account streams through pages
/// instead of being assembled into one string.
pub const EXPORT_PAGE_MAX: u32 = 200;

/// A page of an account's own statuses for its data export, newest first.
///
/// Deliberately not `account_page`: that one is an outbox, so it hides direct posts, hides
/// the posts of a silenced actor and hides what moderation quarantined. An export is the
/// opposite reader — the account asking for what it wrote — so it filters on authorship
/// alone. Tombstones stay excluded because a deleted post is not a post the person has any
/// more, and the page is cursor-bounded because the export of a 50 000-post account must
/// not be assembled in memory in one query.
pub async fn export_page(
    pool: &PgPool,
    account_id: &str,
    max_id: Option<&str>,
    limit: i64,
) -> Result<StatusPage, sqlx::Error> {
    let size = PageSize::clamp(u32::try_from(limit).ok(), EXPORT_PAGE_MAX);
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
         WHERE s.account_id = $1 AND s.deleted_at IS NULL \
           AND ($2::text IS NULL OR (s.created_at, s.id) < \
                (SELECT c.created_at, c.id FROM status c WHERE c.id = $2)) \
         ORDER BY s.created_at DESC, s.id DESC LIMIT $3"
    );
    let rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(account_id)
        .bind(max_id)
        .bind(size.as_i64() + 1)
        .fetch_all(pool)
        .await?;
    Ok(finish(rows, size))
}

/// `/api/v1/timelines/home`: the materialised lane union the big-account lane.
///
/// Direct messages are excluded here and served by the notifications path: they reach
/// their mentions, not the follower timeline.
pub async fn home_page(
    pool: &PgPool,
    account_id: &str,
    params: PageParams,
) -> Result<StatusPage, sqlx::Error> {
    let size = PageSize::default_max(params.limit);
    let (max_id, lower_id, order) = page_bounds(params);
    let group_visible = crate::groups::status_group_visible_clause("s", "$1");
    let boost_target_visible = hidden_boost_target_predicate("$1", false);
    let upper = page_upper_bound_sql("$2");
    let lower = page_lower_bound_sql("$3");
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM timeline_entry e \
           JOIN status s ON s.id = e.status_id \
           JOIN account a ON a.id = s.account_id \
          WHERE e.account_id = $1 AND e.kind = 'home' AND s.deleted_at IS NULL \
            AND s.quarantined_at IS NULL \
            AND s.visibility <> 'direct' \
            AND {group_visible} \
            AND a.suspended_at IS NULL AND a.silenced_at IS NULL \
            AND a.deleted_at IS NULL \
            AND NOT EXISTS (SELECT 1 FROM account_domain_block d \
                            WHERE d.account_id = $1 AND d.host = a.domain) \
            AND NOT EXISTS (SELECT 1 FROM account_relation r WHERE r.account_id = $1 \
                            AND r.target_account_id = s.account_id \
                            AND r.kind IN ('block', 'mute')) \
            AND {boost_target_visible} \
            AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                            AND (p.expires_at IS NULL OR p.expires_at > now())) \
            AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                            AND m.action = 'suspend' \
                            AND (m.expires_at IS NULL OR m.expires_at > now())) \
            AND {upper} \
            AND {lower} \
         UNION \
         SELECT {STATUS_COLUMNS} FROM status s \
           JOIN account a ON a.id = s.account_id \
          WHERE s.account_id IN ( \
                  SELECT f.target_account_id FROM follow f \
                    JOIN account a2 ON a2.id = f.target_account_id \
                   WHERE f.account_id = $1 AND f.state = 'accepted' \
                     AND a2.followers_count >= $5) \
            AND s.deleted_at IS NULL AND s.quarantined_at IS NULL \
            AND s.visibility <> 'direct' \
            AND {group_visible} \
            AND a.suspended_at IS NULL AND a.silenced_at IS NULL \
            AND a.deleted_at IS NULL \
            AND NOT EXISTS (SELECT 1 FROM account_domain_block d \
                            WHERE d.account_id = $1 AND d.host = a.domain) \
            AND NOT EXISTS (SELECT 1 FROM account_relation r WHERE r.account_id = $1 \
                            AND r.target_account_id = s.account_id \
                            AND r.kind IN ('block', 'mute')) \
            AND {boost_target_visible} \
            AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                            AND (p.expires_at IS NULL OR p.expires_at > now())) \
            AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                            AND m.action = 'suspend' \
                            AND (m.expires_at IS NULL OR m.expires_at > now())) \
            AND {upper} \
            AND {lower} \
         ORDER BY created_at {order}, id {order} LIMIT $4"
    );
    let rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(account_id)
        .bind(max_id)
        .bind(lower_id)
        .bind(size.as_i64() + 1)
        .bind(BIG_ACCOUNT_THRESHOLD)
        .fetch_all(pool)
        .await?;
    Ok(finish(rows, size))
}

/// `/api/v1/timelines/list/{id}`: the statuses of one list's members.
///
/// `None` when the list is not the caller's: an id that names someone else's list must
/// answer like an id that names nothing, because a `403` would confirm the list exists.
/// Direct posts never appear (a list is a reading surface, not a mailbox), and a
/// followers-only post appears only when the reader actually follows its author — a list
/// can name an account the reader does not follow, and membership is not a visibility
/// grant.
pub async fn list_page(
    pool: &PgPool,
    account_id: &str,
    list_id: &str,
    params: PageParams,
) -> Result<Option<StatusPage>, sqlx::Error> {
    if crate::lists::list(pool, account_id, list_id)
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let size = PageSize::default_max(params.limit);
    let (max_id, lower_id, order) = page_bounds(params);
    let group_visible = crate::groups::status_group_visible_clause("s", "$1");
    let boost_target_visible = hidden_boost_target_predicate("$1", false);
    let upper = page_upper_bound_sql("$3");
    let lower = page_lower_bound_sql("$4");
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
           JOIN account a ON a.id = s.account_id \
           JOIN list_account l ON l.account_id = s.account_id AND l.list_id = $2 \
         WHERE s.deleted_at IS NULL \
           AND s.quarantined_at IS NULL \
           AND s.visibility <> 'direct' \
           AND {group_visible} \
           AND (s.visibility IN ('public', 'unlisted') \
                OR EXISTS (SELECT 1 FROM follow f WHERE f.account_id = $1 \
                            AND f.target_account_id = s.account_id \
                            AND f.state = 'accepted')) \
           AND a.suspended_at IS NULL AND a.silenced_at IS NULL \
           AND a.deleted_at IS NULL \
           AND NOT EXISTS (SELECT 1 FROM account_domain_block d \
                           WHERE d.account_id = $1 AND d.host = a.domain) \
           AND NOT EXISTS (SELECT 1 FROM account_relation r WHERE r.account_id = $1 \
                           AND r.target_account_id = s.account_id \
                           AND r.kind IN ('block', 'mute')) \
           AND {boost_target_visible} \
           AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                           AND (p.expires_at IS NULL OR p.expires_at > now())) \
           AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                           AND m.action = 'suspend' \
                           AND (m.expires_at IS NULL OR m.expires_at > now())) \
           AND {upper} \
           AND {lower} \
         ORDER BY s.created_at {order}, s.id {order} LIMIT $5"
    );
    let rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(account_id)
        .bind(list_id)
        .bind(max_id)
        .bind(lower_id)
        .bind(size.as_i64() + 1)
        .fetch_all(pool)
        .await?;
    Ok(Some(finish(rows, size)))
}

/// `/api/v1/timelines/tag/{tag}`: public statuses carrying one hashtag.
///
/// The visibility predicate is [`public_page`]'s, because a tag page is a public
/// document in every Mastodon client; `status_tag.tag` is `citext`, so the match is
/// case-insensitive without lowering anything here.
pub async fn tag_page(
    pool: &PgPool,
    tag: &str,
    params: PageParams,
) -> Result<StatusPage, sqlx::Error> {
    let size = PageSize::default_max(params.limit);
    let (max_id, lower_id, order) = page_bounds(params);
    let group_visible = crate::groups::status_group_visible_clause("s", "NULL::text");
    let upper = page_upper_bound_sql("$2");
    let lower = page_lower_bound_sql("$3");
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
           JOIN account a ON a.id = s.account_id \
           JOIN status_tag t ON t.status_id = s.id \
         WHERE t.tag = $1::citext AND s.deleted_at IS NULL \
           AND s.visibility = 'public' \
           AND {group_visible} \
           AND s.quarantined_at IS NULL \
           AND a.suspended_at IS NULL AND a.silenced_at IS NULL \
           AND a.deleted_at IS NULL \
           AND NOT EXISTS (SELECT 1 FROM instance_block b WHERE b.domain = a.domain \
                           AND b.severity IN ('suspend', 'silence')) \
           AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                           AND (p.expires_at IS NULL OR p.expires_at > now())) \
           AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                           AND m.action IN ('silence', 'suspend') \
                           AND (m.expires_at IS NULL OR m.expires_at > now())) \
           AND {upper} \
           AND {lower} \
         ORDER BY s.created_at {order}, s.id {order} LIMIT $4"
    );
    let rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(tag)
        .bind(max_id)
        .bind(lower_id)
        .bind(size.as_i64() + 1)
        .fetch_all(pool)
        .await?;
    Ok(finish(rows, size))
}

/// The accounts a status by `target_id` is materialised into, in keyset order.
///
/// The author is not included: the caller adds it, because the author's own entry exists
/// even when their follower count takes them out of the materialised lane. `after` is the
/// last account of the previous batch, so a 50 000-follower account streams instead of
/// being collected into one vector.
///
/// `max_followers` mirrors the cut-off in [`fan_out_home`]: at or above it the read path
/// merges the author's posts instead, nothing is materialised, and the caller pushes
/// nothing into a cache.
pub async fn home_fanout_accounts(
    pool: &PgPool,
    target_id: &str,
    after: Option<&str>,
    limit: i64,
    max_followers: Option<i64>,
) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT f.account_id FROM follow f \
           JOIN account a ON a.id = f.target_account_id \
          WHERE f.target_account_id = $1 AND f.state = 'accepted' \
            AND ($2::text IS NULL OR f.account_id > $2) \
            AND ($4::bigint IS NULL OR a.followers_count < $4) \
          ORDER BY f.account_id LIMIT $3",
    )
    .bind(target_id)
    .bind(after)
    .bind(limit)
    .bind(max_followers)
    .fetch_all(pool)
    .await
}

/// Whether the reader follows an account whose posts are merged at read time.
///
/// A home cache only ever holds the materialised lane, so a reader who follows a big
/// account cannot be served from it: those rows are merged by the SQL read.
pub async fn follows_big_account(
    pool: &PgPool,
    account_id: &str,
    threshold: i64,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM follow f \
           JOIN account a ON a.id = f.target_account_id \
          WHERE f.account_id = $1 AND f.state = 'accepted' \
            AND a.followers_count >= $2)",
    )
    .bind(account_id)
    .bind(threshold)
    .fetch_one(pool)
    .await
}

/// The rows of `ids` that a home timeline may still show, in no particular order.
///
/// The predicates are the materialised lane of [`home_page`], spelled out rather than
/// shared, because that query is a `UNION` with an alias per lane and this one is a plain
/// lookup by primary key. A cached read drops whatever this returns nothing for: a status
/// deleted or hidden since it was written to the cache.
pub async fn home_rows(
    pool: &PgPool,
    account_id: &str,
    ids: &[String],
) -> Result<Vec<StatusRow>, sqlx::Error> {
    let group_visible = crate::groups::status_group_visible_clause("s", "$1");
    let boost_target_visible = hidden_boost_target_predicate("$1", false);
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
           JOIN account a ON a.id = s.account_id \
          WHERE s.id = ANY($2) AND s.deleted_at IS NULL \
            AND s.quarantined_at IS NULL \
            AND s.visibility <> 'direct' \
            AND {group_visible} \
            AND a.suspended_at IS NULL AND a.silenced_at IS NULL \
            AND a.deleted_at IS NULL \
            AND NOT EXISTS (SELECT 1 FROM account_domain_block d \
                            WHERE d.account_id = $1 AND d.host = a.domain) \
            AND NOT EXISTS (SELECT 1 FROM account_relation r WHERE r.account_id = $1 \
                            AND r.target_account_id = s.account_id \
                            AND r.kind IN ('block', 'mute')) \
            AND {boost_target_visible} \
            AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                            AND (p.expires_at IS NULL OR p.expires_at > now())) \
            AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                            AND m.action = 'suspend' \
                            AND (m.expires_at IS NULL OR m.expires_at > now()))"
    );
    sqlx::query_as::<_, StatusRow>(&sql)
        .bind(account_id)
        .bind(ids)
        .fetch_all(pool)
        .await
}

/// A status being written. `id` is minted by the caller so the same id can be used for
/// the entry rows the fan-out writes.
#[derive(Debug, Clone)]
pub struct NewStatus<'a> {
    pub id: &'a str,
    pub account_id: &'a str,
    pub content: &'a str,
    pub content_html: &'a str,
    pub content_source: Option<&'a str>,
    pub content_format: &'a str,
    pub spoiler_text: &'a str,
    pub visibility: &'a str,
    pub sensitive: bool,
    pub in_reply_to_id: Option<&'a str>,
    pub in_reply_to_account_id: Option<&'a str>,
    pub reblog_of_id: Option<&'a str>,
    pub language: Option<&'a str>,
}

#[derive(FromRow)]
struct DeletedOwned {
    in_reply_to_id: Option<String>,
    reblog_of_id: Option<String>,
    content: String,
    content_source: Option<String>,
}
/// Soft-deletes a status owned by `account_id`, removes its timeline entries, and
/// updates `statuses_count`, `replies_count`, and `reblogs_count` in one transaction.
pub async fn delete_owned(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let deleted = sqlx::query_as::<_, DeletedOwned>(
        "UPDATE status SET deleted_at = now() \
          WHERE id = $1 AND account_id = $2 AND deleted_at IS NULL \
          RETURNING in_reply_to_id, reblog_of_id, content, content_source",
    )
    .bind(status_id)
    .bind(account_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(deleted) = deleted else {
        return Ok(false);
    };
    // `cleanup_deleted_status` removes the timeline rows, so the live stream's recipients
    // have to be read first: after it, nobody knows who had this status any more.
    let home = home_recipients_in(&mut tx, status_id).await?;
    cleanup_deleted_status(
        &mut tx,
        status_id,
        deleted.in_reply_to_id.as_deref(),
        deleted.reblog_of_id.as_deref(),
    )
    .await?;
    crate::link_previews::purge_for_status(&mut tx, status_id).await?;
    // `statuses::reblog` does not increment `account.statuses_count`, whereas `statuses::create`
    // does (including Misskey notes/renotes, which always carry `content_source`).
    let counts_toward_statuses_count = deleted.reblog_of_id.is_none()
        || deleted.content_source.is_some()
        || !deleted.content.is_empty();
    if counts_toward_statuses_count {
        sqlx::query(
            "UPDATE account SET statuses_count = GREATEST(0, statuses_count - 1) WHERE id = $1",
        )
        .bind(account_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    crate::live::status_deleted(account_id, status_id, &home);
    Ok(true)
}

/// The same read as [`home_recipients`], inside a transaction that is about to delete the
/// rows it reads.
async fn home_recipients_in(
    conn: &mut sqlx::PgConnection,
    status_id: &str,
) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT account_id FROM timeline_entry WHERE status_id = $1")
        .bind(status_id)
        .fetch_all(&mut *conn)
        .await
}

/// Marks a live status as sensitive.
///
/// Used when a scanner reports adult content the instance does not remove: the post keeps
/// its place on its author's profile, with its media behind a warning.
pub async fn mark_sensitive(pool: &PgPool, status_id: &str) -> Result<bool, sqlx::Error> {
    let updated = sqlx::query(
        "UPDATE status SET sensitive = true WHERE id = $1 AND deleted_at IS NULL AND NOT sensitive",
    )
    .bind(status_id)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(updated > 0)
}

/// Takes a status out of the public timelines without deleting it.
///
/// `by_id` deliberately keeps returning it: a link someone already has still resolves, and
/// the moderator deciding about the report has to be able to open what it is about.
pub async fn quarantine(pool: &PgPool, status_id: &str) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let updated = sqlx::query(
        "UPDATE status SET quarantined_at = now() WHERE id = $1 AND quarantined_at IS NULL",
    )
    .bind(status_id)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if updated > 0 {
        crate::link_previews::purge_for_status(&mut tx, status_id).await?;
    }
    tx.commit().await?;
    Ok(updated > 0)
}

/// Puts a status back into the timelines; the caller decides when nothing is left hidden.
pub async fn release_quarantine(pool: &PgPool, status_id: &str) -> Result<bool, sqlx::Error> {
    let updated = sqlx::query(
        "UPDATE status SET quarantined_at = NULL WHERE id = $1 AND quarantined_at IS NOT NULL",
    )
    .bind(status_id)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(updated > 0)
}

/// The maximum number of statuses one account may pin to its profile.
pub const MAX_PINNED_STATUSES: i64 = 5;

/// What pinning a status did.
#[derive(Debug, Clone)]
pub enum PinOutcome {
    /// The status belongs to the account and was pinned, or was already pinned.
    Updated(Box<StatusRow>),
    /// No live status with that id belongs to the account.
    NotFound,
    /// The account already has [`MAX_PINNED_STATUSES`] pinned statuses.
    LimitReached,
}

/// Pins a status owned by `account_id`.
///
/// The account row is locked for the transaction so two concurrent pins cannot both pass
/// the count check and leave the account with more than [`MAX_PINNED_STATUSES`] pinned
/// statuses. Pinning an already-pinned status is idempotent and does not consume another
/// slot.
pub async fn pin_owned(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
) -> Result<PinOutcome, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT id FROM account WHERE id = $1 FOR UPDATE")
        .bind(account_id)
        .execute(&mut *tx)
        .await?;
    let select = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
          WHERE s.id = $1 AND s.account_id = $2 AND s.deleted_at IS NULL \
          FOR UPDATE"
    );
    let Some(row) = sqlx::query_as::<_, StatusRow>(&select)
        .bind(status_id)
        .bind(account_id)
        .fetch_optional(&mut *tx)
        .await?
    else {
        tx.commit().await?;
        return Ok(PinOutcome::NotFound);
    };
    if row.pinned_at.is_some() {
        tx.commit().await?;
        return Ok(PinOutcome::Updated(Box::new(row)));
    }
    let pinned_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM status \
          WHERE account_id = $1 AND pinned_at IS NOT NULL AND deleted_at IS NULL",
    )
    .bind(account_id)
    .fetch_one(&mut *tx)
    .await?;
    if pinned_count >= MAX_PINNED_STATUSES {
        tx.commit().await?;
        return Ok(PinOutcome::LimitReached);
    }
    let update = format!(
        "UPDATE status SET pinned_at = now(), \
             pin_rank = (SELECT COALESCE(MAX(pin_rank), -1) + 1 FROM status \
                          WHERE account_id = $2 AND pinned_at IS NOT NULL AND deleted_at IS NULL) \
          WHERE id = $1 AND account_id = $2 AND deleted_at IS NULL \
          RETURNING {STATUS_COLUMNS_SIMPLE}"
    );
    let updated = sqlx::query_as::<_, StatusRow>(&update)
        .bind(status_id)
        .bind(account_id)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(PinOutcome::Updated(Box::new(updated)))
}

/// Removes the pin from a status owned by `account_id`.
///
/// `None` means no live status with that id belongs to the account. An already-unpinned
/// status is returned unchanged.
pub async fn unpin_owned(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
) -> Result<Option<StatusRow>, sqlx::Error> {
    let update = format!(
        "UPDATE status SET pinned_at = NULL, pin_rank = NULL \
          WHERE id = $1 AND account_id = $2 AND deleted_at IS NULL \
          RETURNING {STATUS_COLUMNS_SIMPLE}"
    );
    sqlx::query_as::<_, StatusRow>(&update)
        .bind(status_id)
        .bind(account_id)
        .fetch_optional(pool)
        .await
}

/// Replaces the pinned statuses of a remote account from the URIs its own instance
/// publishes as pinned.
///
/// Only rows stored as remote (`local = false`) are touched, so a local author's pins are
/// never rewritten by a remote profile refresh. At most [`MAX_PINNED_STATUSES`] URIs are
/// applied, in the order given; a row that is already pinned keeps its timestamp, so a
/// refresh that changes nothing rewrites nothing. Returns how many rows match the list.
pub async fn replace_remote_pins(
    pool: &PgPool,
    account_id: &str,
    uris: &[String],
) -> Result<u64, sqlx::Error> {
    let cap = usize::try_from(MAX_PINNED_STATUSES).unwrap_or(0);
    let mut selected: Vec<String> = Vec::new();
    for uri in uris {
        if selected.len() >= cap {
            break;
        }
        if !uri.is_empty() && !selected.iter().any(|seen| seen == uri) {
            selected.push(uri.clone());
        }
    }
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT id FROM account WHERE id = $1 FOR UPDATE")
        .bind(account_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE status SET pinned_at = NULL, pin_rank = NULL \
          WHERE account_id = $1 AND NOT local AND deleted_at IS NULL \
            AND pinned_at IS NOT NULL AND NOT (uri = ANY($2))",
    )
    .bind(account_id)
    .bind(&selected)
    .execute(&mut *tx)
    .await?;
    let pinned = sqlx::query(
        "UPDATE status s \
            SET pinned_at = COALESCE(s.pinned_at, now()), \
                pin_rank = (ordered.ord - 1)::integer \
           FROM unnest($2::text[]) WITH ORDINALITY AS ordered(uri, ord) \
          WHERE s.account_id = $1 AND NOT s.local AND s.deleted_at IS NULL \
            AND s.uri = ordered.uri",
    )
    .bind(account_id)
    .bind(&selected)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(pinned)
}

/// Inserts a local status and returns it exactly as a timeline would.
pub async fn insert(pool: &PgPool, new: &NewStatus<'_>) -> Result<StatusRow, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let row = insert_row(&mut tx, new).await?;
    if let Some(parent_id) = new.in_reply_to_id {
        refresh_replies_count(&mut tx, parent_id).await?;
    }
    if let Some(original_id) = new.reblog_of_id {
        refresh_reblogs_count(&mut tx, original_id).await?;
    }
    tx.commit().await?;
    Ok(row)
}

async fn insert_row(
    conn: &mut sqlx::PgConnection,
    new: &NewStatus<'_>,
) -> Result<StatusRow, sqlx::Error> {
    insert_row_with_details(conn, new, &StatusDetails::default()).await
}

async fn insert_row_with_details(
    conn: &mut sqlx::PgConnection,
    new: &NewStatus<'_>,
    details: &StatusDetails,
) -> Result<StatusRow, sqlx::Error> {
    let sql = format!(
        "INSERT INTO status (id, account_id, content, content_html, content_source, \
                             content_format, spoiler_text, visibility, sensitive, \
                             in_reply_to_id, in_reply_to_account_id, reblog_of_id, \
                             language, local, place, event_start_time, event_end_time, group_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, true, $14, $15, $16, $17) \
         RETURNING {STATUS_COLUMNS_SIMPLE}"
    );
    sqlx::query_as::<_, StatusRow>(&sql)
        .bind(new.id)
        .bind(new.account_id)
        .bind(new.content)
        .bind(new.content_html)
        .bind(new.content_source)
        .bind(new.content_format)
        .bind(new.spoiler_text)
        .bind(new.visibility)
        .bind(new.sensitive)
        .bind(new.in_reply_to_id)
        .bind(new.in_reply_to_account_id)
        .bind(new.reblog_of_id)
        .bind(new.language)
        .bind(details.place.as_ref().map(|place| Json(place.clone())))
        .bind(details.event.map(|event| event.start_time))
        .bind(details.event.and_then(|event| event.end_time))
        .bind(details.group_id.as_deref())
        .fetch_one(conn)
        .await
}

async fn refresh_replies_count(
    conn: &mut sqlx::PgConnection,
    parent_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE status SET replies_count = \
             (SELECT count(*) FROM status WHERE in_reply_to_id = $1 AND deleted_at IS NULL), \
             last_touched_at = now() \
         WHERE id = $1",
    )
    .bind(parent_id)
    .execute(conn)
    .await?;
    Ok(())
}

async fn refresh_reblogs_count(
    conn: &mut sqlx::PgConnection,
    original_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE status SET reblogs_count = \
             (SELECT count(*) FROM status_boost WHERE status_id = $1), \
             last_touched_at = now() \
         WHERE id = $1",
    )
    .bind(original_id)
    .execute(conn)
    .await?;
    Ok(())
}

async fn cleanup_deleted_status(
    conn: &mut sqlx::PgConnection,
    status_id: &str,
    in_reply_to_id: Option<&str>,
    reblog_of_id: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM timeline_entry WHERE status_id = $1")
        .bind(status_id)
        .execute(&mut *conn)
        .await?;
    sqlx::query(
        "DELETE FROM timeline_entry \
          WHERE status_id IN (SELECT id FROM status WHERE reblog_of_id = $1)",
    )
    .bind(status_id)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE status SET deleted_at = now() WHERE reblog_of_id = $1 AND deleted_at IS NULL",
    )
    .bind(status_id)
    .execute(&mut *conn)
    .await?;
    if let Some(parent_id) = in_reply_to_id {
        refresh_replies_count(&mut *conn, parent_id).await?;
    }
    if let Some(original_id) = reblog_of_id {
        sqlx::query("DELETE FROM status_boost WHERE boost_status_id = $1")
            .bind(status_id)
            .execute(&mut *conn)
            .await?;
        refresh_reblogs_count(&mut *conn, original_id).await?;
    }
    Ok(())
}

/// `RETURNING` cannot carry the `s.` alias the page queries use.
pub(crate) const STATUS_COLUMNS_SIMPLE: &str = "id, account_id, uri, content, content_html, \
     content_source, content_format, spoiler_text, visibility, sensitive, in_reply_to_id, in_reply_to_account_id, \
     reblog_of_id, group_id, language, local, edited_at, quarantined_at, pinned_at, pin_rank, created_at, \
     favourites_count, reblogs_count, replies_count, \
     remote_favourites_count, remote_reblogs_count, remote_replies_count, \
     remote_counts_at, remote_counts_failed, remote_reactions, \
     place, event_start_time, event_end_time";

/// Records an account's attendance answer on an event status, replacing any previous answer.
pub async fn set_attendance(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
    attendance: Attendance,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO status_attendance (status_id, account_id, attendance) \
         VALUES ($1, $2, $3) \
         ON CONFLICT (status_id, account_id) \
         DO UPDATE SET attendance = EXCLUDED.attendance, updated_at = now()",
    )
    .bind(status_id)
    .bind(account_id)
    .bind(attendance.as_str())
    .execute(pool)
    .await?;
    Ok(())
}

/// Removes an account's attendance answer from an event status.
pub async fn clear_attendance(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM status_attendance WHERE status_id = $1 AND account_id = $2")
        .bind(status_id)
        .bind(account_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Attendance tallies for one status plus the viewer's own answer when signed in.
pub async fn event_attendance(
    pool: &PgPool,
    status_id: &str,
    viewer: Option<&str>,
) -> Result<EventAttendanceCounts, sqlx::Error> {
    #[derive(FromRow)]
    struct Row {
        will_attend: i64,
        might_attend: i64,
        will_not_attend: i64,
        viewer_attendance: Option<String>,
    }
    let row = sqlx::query_as::<_, Row>(
        "SELECT \
            COUNT(*) FILTER (WHERE attendance = 'will_attend')::bigint AS will_attend, \
            COUNT(*) FILTER (WHERE attendance = 'might_attend')::bigint AS might_attend, \
            COUNT(*) FILTER (WHERE attendance = 'will_not_attend')::bigint AS will_not_attend, \
            (SELECT a.attendance FROM status_attendance a \
              WHERE a.status_id = $1 AND a.account_id = $2::text) AS viewer_attendance \
         FROM status_attendance WHERE status_id = $1",
    )
    .bind(status_id)
    .bind(viewer)
    .fetch_one(pool)
    .await?;
    Ok(EventAttendanceCounts {
        will_attend: row.will_attend,
        might_attend: row.might_attend,
        will_not_attend: row.will_not_attend,
        viewer_attendance: row.viewer_attendance.as_deref().and_then(Attendance::parse),
    })
}

/// Reaction storage and the merged remote/local tally live in [`crate::reactions`].
pub use crate::reactions::{
    reaction_of, reactions, reactions_for_statuses, remove_reaction, set_reaction,
    viewer_reactions, ReactionCount,
};

/// Truncates to the page size and reports the cursor when more rows exist.
///
/// One extra row is fetched on purpose: asking for `limit + 1` is how a server knows
/// whether a next page exists without a second `COUNT(*)`.
fn finish(mut rows: Vec<StatusRow>, size: PageSize) -> StatusPage {
    let limit = usize::try_from(size.get()).unwrap_or(usize::from(u16::MAX));
    let next_max_id = if rows.len() > limit {
        rows.truncate(limit);
        rows.last().map(|row| row.id.clone())
    } else {
        None
    };
    StatusPage {
        items: rows,
        next_max_id,
    }
}

/// Inserts the status into the author's and accepted followers' home timelines.
///
/// `private` is materialised exactly like `public`, because "followers only" is precisely
/// the audience `timeline_entry` holds. `direct` is skipped: [`home_page`] excludes it and
/// the notification path is what carries it to the mentioned accounts, so a home row
/// would be a row no reader is ever allowed to see.
async fn fan_out_home(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    status_id: &str,
    visibility: &str,
) -> Result<(), sqlx::Error> {
    if !Visibility::from_str(visibility).is_ok_and(Visibility::in_home_timeline) {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO timeline_entry (account_id, status_id, kind) \
         SELECT $1, $2, 'home' \
         UNION SELECT f.account_id, $2, 'home' \
                 FROM follow f \
                 JOIN account a ON a.id = f.target_account_id \
                WHERE f.target_account_id = $1 \
                  AND f.state = 'accepted' \
                  AND a.followers_count < $3 \
         ON CONFLICT DO NOTHING",
    )
    .bind(account_id)
    .bind(status_id)
    .bind(BIG_ACCOUNT_THRESHOLD)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The complete local write: status, media attachments, mentions, tags, timeline fan-out.
///
/// Fan-out is immediate here because a local follower timeline is a single indexed
/// insert. Remote delivery is a worker concern and must not hold this transaction.
pub async fn create(
    pool: &PgPool,
    new: &NewStatus<'_>,
    media_ids: &[String],
    mention_ids: &[String],
    tags: &[String],
) -> Result<StatusRow, sqlx::Error> {
    create_with_poll(pool, new, media_ids, mention_ids, tags, None).await
}

/// Inserts a status and, when one was composed with it, its poll.
///
/// Both rows commit together: a status that survived without the poll the reader attached
/// would be a post whose question vanished between request and response.
pub async fn create_with_poll(
    pool: &PgPool,
    new: &NewStatus<'_>,
    media_ids: &[String],
    mention_ids: &[String],
    tags: &[String],
    new_poll: Option<&crate::polls::NewPoll<'_>>,
) -> Result<StatusRow, sqlx::Error> {
    create_with_details(
        pool,
        new,
        media_ids,
        mention_ids,
        tags,
        new_poll,
        &StatusDetails::default(),
    )
    .await
}

/// Inserts a status with its poll, place and event window in one transaction.
pub async fn create_with_details(
    pool: &PgPool,
    new: &NewStatus<'_>,
    media_ids: &[String],
    mention_ids: &[String],
    tags: &[String],
    new_poll: Option<&crate::polls::NewPoll<'_>>,
    details: &StatusDetails,
) -> Result<StatusRow, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let row = insert_row_with_details(&mut tx, new, details).await?;
    if let Some(new_poll) = new_poll {
        crate::polls::create_in_tx(&mut tx, new_poll).await?;
    }

    if !media_ids.is_empty() {
        sqlx::query(
            "UPDATE media_attachment SET status_id = $1 \
             WHERE id = ANY($2) AND account_id = $3 AND status_id IS NULL",
        )
        .bind(new.id)
        .bind(media_ids)
        .bind(new.account_id)
        .execute(&mut *tx)
        .await?;
    }
    for mention in mention_ids {
        sqlx::query(
            "INSERT INTO status_mention (status_id, account_id) VALUES ($1, $2) \
             ON CONFLICT DO NOTHING",
        )
        .bind(new.id)
        .bind(mention)
        .execute(&mut *tx)
        .await?;
    }
    for tag in tags {
        sqlx::query(
            "INSERT INTO status_tag (status_id, tag) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        )
        .bind(new.id)
        .bind(tag)
        .execute(&mut *tx)
        .await?;
    }
    fan_out_home(&mut tx, new.account_id, new.id, new.visibility).await?;
    sqlx::query(
        "UPDATE account SET statuses_count = statuses_count + 1, last_status_at = now() \
         WHERE id = $1",
    )
    .bind(new.account_id)
    .execute(&mut *tx)
    .await?;
    if let Some(parent_id) = new.in_reply_to_id {
        refresh_replies_count(&mut tx, parent_id).await?;
    }
    if let Some(original_id) = new.reblog_of_id {
        refresh_reblogs_count(&mut tx, original_id).await?;
    }
    tx.commit().await?;
    // Published after the commit, with the recipients `fan_out_home` wrote in the same
    // transaction: a stream must never show a status the database does not have.
    let home = home_recipients(pool, new.id).await;
    crate::live::status_created(new.account_id, new.id, new.visibility, mention_ids, &home);
    Ok(row)
}

/// The accounts `fan_out_home` put this status in, for the live stream and a backfill's
/// dynamic delivery.
///
/// A read failure yields an empty list: a missed live event is a stale timeline until the
/// next fetch, which is smaller than failing a status create after it already committed.
pub async fn home_recipients(pool: &PgPool, status_id: &str) -> Vec<String> {
    sqlx::query_scalar("SELECT account_id FROM timeline_entry WHERE status_id = $1")
        .bind(status_id)
        .fetch_all(pool)
        .await
        .unwrap_or_default()
}

/// Copies a status into the booster's timeline.
pub async fn reblog(
    pool: &PgPool,
    account_id: &str,
    original_id: &str,
) -> Result<Option<StatusRow>, sqlx::Error> {
    Ok(reblog_status(pool, account_id, original_id)
        .await?
        .map(|(row, _created)| row))
}

/// Copies a status into the booster's timeline under an id the caller derived.
///
/// An inbound `Announce` names its activity id, so a remote actor's boost of a local status
/// is stored under the deterministic id every instance derives for that announcement. A
/// repeated delivery finds the active boost by `(reblog_of_id, account_id)` and returns it
/// unchanged, exactly as [`reblog`] does. `uri` is the announcement's canonical identity
/// when the peer published one; `None` leaves the wrapper without its own `uri` so the API
/// falls back to the wrapped status's canonical URL.
pub async fn reblog_with_id(
    pool: &PgPool,
    account_id: &str,
    original_id: &str,
    id: &str,
    uri: Option<&str>,
) -> Result<Option<StatusRow>, sqlx::Error> {
    Ok(
        insert_reblog(pool, account_id, original_id, true, Some(id), uri)
            .await?
            .map(|(row, _created)| row),
    )
}

/// Copies a status into the booster's timeline, returning the active reblog row and
/// whether it was newly created (`false` when an active reblog already existed).
pub async fn reblog_status(
    pool: &PgPool,
    account_id: &str,
    original_id: &str,
) -> Result<Option<(StatusRow, bool)>, sqlx::Error> {
    insert_reblog(pool, account_id, original_id, true, None, None).await
}

/// The same row for a boost that happened on another instance.
///
/// A remote account's boost belongs in no local-only timeline and in no local counter, so
/// the row is marked `local = false`. It is idempotent for the same reason the local one
/// is: an active boost of the same status by the same actor is the boost. `id` is the
/// backfill's id for the boost, dated to when it was announced; `None` mints one now.
/// `uri` carries the `Announce` activity's canonical identity when it has one.
pub async fn reblog_remote_status(
    pool: &PgPool,
    account_id: &str,
    original_id: &str,
    id: Option<&str>,
    uri: Option<&str>,
) -> Result<Option<(StatusRow, bool)>, sqlx::Error> {
    insert_reblog(pool, account_id, original_id, false, id, uri).await
}

async fn insert_reblog(
    pool: &PgPool,
    account_id: &str,
    original_id: &str,
    local: bool,
    id: Option<&str>,
    uri: Option<&str>,
) -> Result<Option<(StatusRow, bool)>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let original: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT visibility, uri FROM status WHERE id = $1 AND deleted_at IS NULL FOR UPDATE",
    )
    .bind(original_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((visibility, original_uri)) = original else {
        return Ok(None);
    };
    if !Visibility::from_str(&visibility).is_ok_and(Visibility::boostable) {
        return Ok(None);
    }
    let existing_sql = format!(
        "SELECT {STATUS_COLUMNS_SIMPLE} FROM status \
          WHERE reblog_of_id = $1 AND account_id = $2 AND deleted_at IS NULL \
          LIMIT 1"
    );
    if let Some(existing) = sqlx::query_as::<_, StatusRow>(&existing_sql)
        .bind(original_id)
        .bind(account_id)
        .fetch_optional(&mut *tx)
        .await?
    {
        tx.commit().await?;
        return Ok(Some((existing, false)));
    }
    let minted = nodus_server_core::Id::new().to_string();
    let id = id.unwrap_or(&minted);
    // A boost fetched from an outbox is dated to when it was announced, not when its
    // page happened to be read. A deterministic id whose announcement carried no usable
    // `published` time has a zero timestamp; deriving `created_at` from it would place
    // the wrapper at the Unix epoch, so fall back to the insertion time instead.
    let created_at = id
        .parse::<nodus_server_core::Id>()
        .ok()
        .map(nodus_server_core::Id::timestamp_ms)
        .filter(|timestamp| *timestamp > 0)
        .and_then(|timestamp| i64::try_from(timestamp).ok())
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    // The wrapper may carry the announcement's own URI, never the wrapped note's: reusing
    // the target URI would collide with the original row's UNIQUE `uri` and make the
    // wrapper and the original indistinguishable by URI. A taken candidate is dropped so
    // the wrapper still renders from the original's canonical URL.
    let wrapper_uri = match uri
        .filter(|candidate| !candidate.is_empty() && Some(*candidate) != original_uri.as_deref())
    {
        Some(candidate) => {
            let taken: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM status WHERE uri = $1)")
                    .bind(candidate)
                    .fetch_one(&mut *tx)
                    .await?;
            (!taken).then_some(candidate)
        }
        None => None,
    };
    let sql = format!(
        "INSERT INTO status (id, account_id, uri, content, content_html, content_format, \
                             visibility, reblog_of_id, local, created_at) \
         VALUES ($1, $2, $3, '', '', 'html', $4, $5, $6, $7) \
         RETURNING {STATUS_COLUMNS_SIMPLE}"
    );
    let row = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(id)
        .bind(account_id)
        .bind(wrapper_uri)
        .bind(&visibility)
        .bind(original_id)
        .bind(local)
        .bind(created_at)
        .fetch_one(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO status_boost \
             (status_id, account_id, boost_status_id, activity_uri, local, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (status_id, account_id) DO UPDATE SET \
             boost_status_id = COALESCE(EXCLUDED.boost_status_id, status_boost.boost_status_id), \
             activity_uri = COALESCE(EXCLUDED.activity_uri, status_boost.activity_uri), \
             local = status_boost.local OR EXCLUDED.local",
    )
    .bind(original_id)
    .bind(account_id)
    .bind(id)
    .bind(wrapper_uri)
    .bind(local)
    .bind(created_at)
    .execute(&mut *tx)
    .await?;
    refresh_reblogs_count(&mut tx, original_id).await?;
    // A boost that happened on another instance is not news to this instance's timelines:
    // it is older than the moment the outbox was read, so fanning it out would insert a
    // historical post into every local follower's home timeline — and a profile load is no
    // place to write to a big account's whole follower set anyway. Only a boost created
    // live here (a local boost or an inbound Announce of a local post) fans out.
    if local {
        fan_out_home(&mut tx, account_id, id, &visibility).await?;
    }
    tx.commit().await?;
    if local {
        let home = home_recipients(pool, id).await;
        crate::live::status_created(account_id, id, &visibility, &[], &home);
    }
    Ok(Some((row, true)))
}

/// Removes `account_id`'s boost of `original_id`, refreshes `reblogs_count`, and returns
/// the updated original status if it still exists, together with the ids of the boost rows
/// that were removed.
///
/// The removed ids are what the caller needs to evict the boost from a cached home
/// timeline: the rows are gone, so nothing else names them any more.
pub async fn unreblog(
    pool: &PgPool,
    account_id: &str,
    original_id: &str,
) -> Result<Option<(StatusRow, Vec<String>)>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let removed: Vec<String> = sqlx::query_scalar(
        "DELETE FROM status WHERE reblog_of_id = $1 AND account_id = $2 AND deleted_at IS NULL \
         RETURNING id",
    )
    .bind(original_id)
    .bind(account_id)
    .fetch_all(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM status_boost WHERE status_id = $1 AND account_id = $2")
        .bind(original_id)
        .bind(account_id)
        .execute(&mut *tx)
        .await?;
    let sql = format!(
        "UPDATE status SET reblogs_count = \
             (SELECT count(*) FROM status_boost WHERE status_id = $1), \
             last_touched_at = now() \
         WHERE id = $1 AND deleted_at IS NULL \
         RETURNING {STATUS_COLUMNS_SIMPLE}"
    );
    let row = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(original_id)
        .fetch_optional(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(row.map(|row| (row, removed)))
}

/// Returns whether `account_id` is mentioned in `status_id`.
pub async fn is_mentioned(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM status_mention WHERE status_id = $1 AND account_id = $2)",
    )
    .bind(status_id)
    .bind(account_id)
    .fetch_one(pool)
    .await
}

/// The reply chain above a status, oldest first, bounded to the nearest `limit` parents.
///
/// A page uses this instead of [`context`]: a thread hydrated for a reader needs the
/// posts they are about to see, not an unbounded walk to the root of a hostile reply
/// chain. `context` keeps the unbounded walk for the thread endpoint that already
/// returns the whole conversation.
pub async fn ancestor_chain(
    pool: &PgPool,
    id: &str,
    limit: i64,
) -> Result<Vec<StatusRow>, sqlx::Error> {
    let sql = format!(
        "WITH RECURSIVE chain AS ( \
             SELECT {STATUS_COLUMNS} FROM status s WHERE s.id = \
                 (SELECT in_reply_to_id FROM status WHERE id = $1) \
               AND s.deleted_at IS NULL \
             UNION ALL \
             SELECT {STATUS_COLUMNS} FROM status s \
               JOIN chain c ON s.id = c.in_reply_to_id \
              WHERE s.deleted_at IS NULL \
         ) SELECT * FROM chain ORDER BY id DESC LIMIT $2"
    );
    let mut rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(id)
        .bind(limit)
        .fetch_all(pool)
        .await?;
    rows.reverse();
    Ok(rows)
}

/// Every reply below a status, oldest first.
pub async fn descendants(pool: &PgPool, id: &str) -> Result<Vec<StatusRow>, sqlx::Error> {
    let sql = format!(
        "WITH RECURSIVE tree AS ( \
             SELECT {STATUS_COLUMNS} FROM status s \
              WHERE s.in_reply_to_id = $1 AND s.deleted_at IS NULL \
             UNION ALL \
             SELECT {STATUS_COLUMNS} FROM status s \
               JOIN tree t ON s.in_reply_to_id = t.id \
              WHERE s.deleted_at IS NULL \
         ) SELECT * FROM tree ORDER BY id ASC"
    );
    sqlx::query_as::<_, StatusRow>(&sql)
        .bind(id)
        .fetch_all(pool)
        .await
}

/// One page of the reply tree below `status_id`.
///
/// The tree is read as a whole so nested replies stay attached, but a page holds at most
/// `limit` rows: the newest window below `max_id` when one is sent, then the older rows
/// behind it. The returned items are oldest-first within the page (the order a thread
/// renders), and `next_max_id` is the oldest id on the page when more rows remain below
/// it, so a client's next `max_id` continues without overlap. `since_id`/`min_id` narrow
/// the same tree without reversing the cursor direction.
pub async fn descendants_page(
    pool: &PgPool,
    status_id: &str,
    params: PageParams,
) -> Result<StatusPage, sqlx::Error> {
    let size = PageSize::default_max(params.limit);
    let max_id = params.max_id.map(|id| id.to_string());
    let lower_id = params.lower_bound().map(|id| id.to_string());
    let sql = format!(
        "WITH RECURSIVE tree AS ( \
             SELECT {STATUS_COLUMNS} FROM status s \
              WHERE s.in_reply_to_id = $1 AND s.deleted_at IS NULL \
             UNION ALL \
             SELECT {STATUS_COLUMNS} FROM status s \
               JOIN tree t ON s.in_reply_to_id = t.id \
              WHERE s.deleted_at IS NULL \
         ) SELECT * FROM tree \
          WHERE ($2::text IS NULL OR id < $2) \
            AND ($3::text IS NULL OR id > $3) \
         ORDER BY id DESC LIMIT $4"
    );
    let mut rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(status_id)
        .bind(max_id)
        .bind(lower_id)
        .bind(size.as_i64() + 1)
        .fetch_all(pool)
        .await?;
    let limit = usize::try_from(size.get()).unwrap_or(usize::from(u16::MAX));
    let has_more = rows.len() > limit;
    if has_more {
        rows.truncate(limit);
    }
    rows.reverse();
    let next_max_id = has_more
        .then(|| rows.first().map(|row| row.id.clone()))
        .flatten();
    Ok(StatusPage {
        items: rows,
        next_max_id,
    })
}

/// Ancestors and descendants of a status, oldest first.
pub async fn context(
    pool: &PgPool,
    id: &str,
) -> Result<(Vec<StatusRow>, Vec<StatusRow>), sqlx::Error> {
    let ancestors = ancestor_chain(pool, id, i64::MAX).await?;
    let descendants = descendants(pool, id).await?;
    Ok((ancestors, descendants))
}

/// The ids among `status_ids` that a page surface must not show this reader.
///
/// This is the strict moderation gate shared by direct references (profiles, threads,
/// DMs, libraries and shelves): a tombstoned or quarantined status, a suspended or
/// deleted author, a suspended instance block, a paused domain, a suspended remote
/// actor, the reader's personal domain block, or a block of the status author or boost
/// target author. Silence is only a public-listing restriction and is applied by
/// [`public_hidden_status_ids`] instead.
/// The page handlers call this once for the whole payload instead of asking
/// `can_view_for_viewer` per row, which would pay its two reads for every post.
pub async fn hidden_status_ids(
    pool: &PgPool,
    status_ids: &[String],
    viewer: Option<&str>,
) -> Result<HashSet<String>, sqlx::Error> {
    hidden_status_ids_with(pool, status_ids, viewer, false).await
}

/// The ids among `status_ids` that a public listing (search, trends) must not show.
///
/// It is [`hidden_status_ids`] plus every form of silence: a silenced account, an
/// instance block whose severity is `silence`, or a remote-moderation `silence` row.
/// Direct surfaces use [`hidden_status_ids`] so a silenced actor's posts stay reachable
/// from their profile, DMs, libraries and links.
pub async fn public_hidden_status_ids(
    pool: &PgPool,
    status_ids: &[String],
    viewer: Option<&str>,
) -> Result<HashSet<String>, sqlx::Error> {
    hidden_status_ids_with(pool, status_ids, viewer, true).await
}

/// The ids among `status_ids` that are still live public/unlisted rows.
///
/// Used to revalidate a stored rich preview card whose target snapshot must stay public;
/// [`public_hidden_status_ids`] supplies the moderation predicate on top of this.
pub async fn public_status_ids(
    pool: &PgPool,
    status_ids: &[String],
) -> Result<HashSet<String>, sqlx::Error> {
    if status_ids.is_empty() {
        return Ok(HashSet::new());
    }
    let group_visible = crate::groups::status_group_visible_clause("s", "NULL::text");
    let sql = format!(
        "SELECT s.id FROM status s \
          WHERE s.id = ANY($1) AND s.deleted_at IS NULL AND s.quarantined_at IS NULL \
            AND s.visibility IN ('public', 'unlisted') \
            AND {group_visible}"
    );
    let rows: Vec<(String,)> = sqlx::query_as(&sql)
        .bind(status_ids)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().map(|(id,)| id).collect())
}

async fn hidden_status_ids_with(
    pool: &PgPool,
    status_ids: &[String],
    viewer: Option<&str>,
    include_silenced: bool,
) -> Result<HashSet<String>, sqlx::Error> {
    if status_ids.is_empty() {
        return Ok(HashSet::new());
    }
    let group_visible = crate::groups::status_group_visible_clause("s", "$2::text");
    let sql = format!(
        "SELECT s.id FROM status s JOIN account a ON a.id = s.account_id \
          WHERE s.id = ANY($1) AND ( \
                s.deleted_at IS NOT NULL OR s.quarantined_at IS NOT NULL \
             OR a.suspended_at IS NOT NULL \
             OR a.deleted_at IS NOT NULL \
             OR EXISTS (SELECT 1 FROM instance_block b WHERE b.domain = a.domain \
                        AND b.severity = 'suspend') \
             OR EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                        AND (p.expires_at IS NULL OR p.expires_at > now())) \
             OR EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                        AND m.action = 'suspend' \
                        AND (m.expires_at IS NULL OR m.expires_at > now())) \
             OR ($2::text IS NOT NULL AND EXISTS (SELECT 1 FROM account_domain_block d \
                        WHERE d.account_id = $2 AND d.host = a.domain)) \
             OR ($2::text IS NOT NULL AND EXISTS ( \
                  SELECT 1 FROM account_relation r \
                   WHERE r.account_id = $2 AND r.kind = 'block' \
                     AND (r.target_account_id = s.account_id \
                          OR r.target_account_id IN ( \
                              SELECT orig.account_id FROM status orig \
                               WHERE orig.id = s.reblog_of_id))) \
             ) \
             OR ($3::bool AND ( \
                  a.silenced_at IS NOT NULL \
               OR EXISTS (SELECT 1 FROM instance_block b WHERE b.domain = a.domain \
                          AND b.severity = 'silence') \
               OR EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                          AND m.action = 'silence' \
                          AND (m.expires_at IS NULL OR m.expires_at > now())) \
             )) \
             OR NOT {group_visible} \
          )"
    );
    let rows: Vec<(String,)> = sqlx::query_as(&sql)
        .bind(status_ids)
        .bind(viewer)
        .bind(include_silenced)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().map(|(id,)| id).collect())
}

/// Who may appear in the accounts behind a status's favourites or reblogs.
///
/// The status row decides this, not the interaction: a private post lists only accepted
/// followers of its author, and a direct one only the people it was addressed to. The
/// author is always part of their own audience.
#[derive(Debug, Clone, Copy)]
pub enum InteractionAudience<'a> {
    Everyone,
    Followers(&'a str),
    Participants(&'a str),
}

/// The accounts that favourited a status, newest interaction first by account id.
///
/// The id is the cursor: account ids are ULIDs, so `max_id` is a stable page boundary
/// without a separate favourite id the client API never exposed.
pub async fn favourited_by(
    pool: &PgPool,
    status_id: &str,
    audience: InteractionAudience<'_>,
    max_id: Option<&str>,
    offset: i64,
    limit: i64,
) -> Result<Vec<crate::accounts::AccountRow>, sqlx::Error> {
    let (audience_clause, author) = audience_clause(audience, "f.account_id");
    let sql = format!(
        "SELECT {columns} FROM favourite f JOIN account a ON a.id = f.account_id \
          WHERE f.status_id = $1 \
            AND a.suspended_at IS NULL AND a.deleted_at IS NULL \
            AND ($2::text IS NULL OR a.id < $2) \
            AND {audience_clause} \
          ORDER BY a.id DESC LIMIT $4 OFFSET $5",
        columns = crate::accounts::ACCOUNT_COLUMNS_ALIASED,
    );
    sqlx::query_as(&sql)
        .bind(status_id)
        .bind(max_id)
        .bind(author)
        .bind(limit)
        .bind(offset)
        .fetch_all(pool)
        .await
}

/// The accounts that boosted a status, newest boost first by account id.
pub async fn reblogged_by(
    pool: &PgPool,
    status_id: &str,
    audience: InteractionAudience<'_>,
    max_id: Option<&str>,
    offset: i64,
    limit: i64,
) -> Result<Vec<crate::accounts::AccountRow>, sqlx::Error> {
    let (audience_clause, author) = audience_clause(audience, "sb.account_id");
    let sql = format!(
        "SELECT {columns} FROM status_boost sb JOIN account a ON a.id = sb.account_id \
          WHERE sb.status_id = $1 \
            AND a.suspended_at IS NULL AND a.deleted_at IS NULL \
            AND ($2::text IS NULL OR a.id < $2) \
            AND {audience_clause} \
          ORDER BY a.id DESC LIMIT $4 OFFSET $5",
        columns = crate::accounts::ACCOUNT_COLUMNS_ALIASED,
    );
    sqlx::query_as(&sql)
        .bind(status_id)
        .bind(max_id)
        .bind(author)
        .bind(limit)
        .bind(offset)
        .fetch_all(pool)
        .await
}

/// The SQL fragment limiting an interaction list to the audience the status allows,
/// plus the author id it needs (bound as `$3`).
fn audience_clause<'a>(
    audience: InteractionAudience<'a>,
    actor: &str,
) -> (String, Option<&'a str>) {
    match audience {
        InteractionAudience::Everyone => ("TRUE".to_owned(), None),
        InteractionAudience::Followers(author) => (
            format!(
                "({actor} = $3 OR EXISTS ( \
                     SELECT 1 FROM follow ff WHERE ff.account_id = {actor} \
                       AND ff.target_account_id = $3 AND ff.state = 'accepted'))"
            ),
            Some(author),
        ),
        InteractionAudience::Participants(author) => (
            format!(
                "({actor} = $3 OR EXISTS ( \
                     SELECT 1 FROM status_mention m \
                      WHERE m.status_id = $1 AND m.account_id = {actor}))"
            ),
            Some(author),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::normalize_language;

    #[test]
    fn language_tags_are_short_bcp47_shaped() {
        assert_eq!(normalize_language(" en "), Some("en".to_owned()));
        assert_eq!(normalize_language("ja"), Some("ja".to_owned()));
        assert_eq!(normalize_language("ko"), Some("ko".to_owned()));
        assert_eq!(normalize_language("zh-Hans"), Some("zh-Hans".to_owned()));
        assert_eq!(normalize_language("en-US"), Some("en-US".to_owned()));
        assert_eq!(normalize_language("fil"), Some("fil".to_owned()));
        assert_eq!(normalize_language("en_US"), None);
        assert_eq!(normalize_language("english"), None);
        assert_eq!(normalize_language("e"), None);
        assert_eq!(normalize_language("en-"), None);
        assert_eq!(normalize_language("en; DROP TABLE"), None);
        assert_eq!(normalize_language("<script>alert(1)</script>"), None);
        assert_eq!(normalize_language("   "), None);
    }
}
