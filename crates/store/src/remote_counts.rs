//! The origin's counts for a remote status.
//!
//! A remote note's favourites, boosts and replies live on its own instance; the local
//! `favourites_count`/`reblogs_count`/`replies_count` columns only count what this
//! instance stores. Those columns stay untouched by this module — local interactions keep
//! recomputing them — and the peer's totals are stored in the nullable `remote_*` columns
//! beside them, with the same timestamp-and-failure throttle the remote profile backfill
//! uses.

use std::collections::BTreeMap;

use serde_json::Value;
use sqlx::types::Json;
use sqlx::PgPool;

use crate::statuses::{StatusRow, STATUS_COLUMNS_SIMPLE};

/// What one read of a remote status's origin reported for its three counters.
///
/// Every member is optional: a peer that publishes no total leaves it `None`, which keeps
/// whatever was stored before rather than replacing it with `0`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RemoteStatusCounts {
    pub favourites_count: Option<i64>,
    pub reblogs_count: Option<i64>,
    pub replies_count: Option<i64>,
    /// The origin's reaction tally keyed by emoji or shortcode. `None` means the answer
    /// carried no map (a plain `ActivityPub` note or an inline count read), so a refresh
    /// leaves whatever was stored before.
    ///
    /// Keys must already be validated at the API edge: the store seam persists the map
    /// verbatim, so an unvalidated key would surface in reaction chips. The map holds the
    /// origin's counts only; local reaction rows are overlaid at read time, so the merged
    /// chip total can exceed the Mastodon favourite count that stays origin-only.
    pub reactions: Option<BTreeMap<String, i64>>,
    /// The origin's picture URLs for custom emoji in its reaction map, keyed by the
    /// `name@host` token between the colons. `None` keeps what was stored before.
    pub reaction_emojis: Option<BTreeMap<String, String>>,
}

impl RemoteStatusCounts {
    /// Whether the read carried no count at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.favourites_count.is_none()
            && self.reblogs_count.is_none()
            && self.replies_count.is_none()
            && self.reactions.is_none()
            && self.reaction_emojis.is_none()
    }
}

/// Stores counts fetched from the status's origin and stamps `remote_counts_at`.
///
/// `None` means the id names no live remote status; a local status is never written
/// through this path, the same guard the local counters keep.
pub async fn save(
    pool: &PgPool,
    status_id: &str,
    counts: &RemoteStatusCounts,
) -> Result<Option<StatusRow>, sqlx::Error> {
    let reaction_emojis = match counts.reaction_emojis.as_ref() {
        Some(incoming) => Some(merged_reaction_emojis(pool, status_id, incoming).await?),
        None => None,
    };
    let sql = format!(
        "UPDATE status SET \
             remote_favourites_count = COALESCE($2, remote_favourites_count), \
             remote_reblogs_count = COALESCE($3, remote_reblogs_count), \
             remote_replies_count = COALESCE($4, remote_replies_count), \
             remote_reactions = CASE WHEN $5::jsonb IS NULL THEN remote_reactions ELSE $5::jsonb END, \
             remote_reaction_emojis = CASE WHEN $6::jsonb IS NULL THEN remote_reaction_emojis ELSE $6::jsonb END, \
             remote_counts_at = now(), remote_counts_failed = false, \
             last_touched_at = now() \
          WHERE id = $1 AND NOT local AND deleted_at IS NULL \
          RETURNING {STATUS_COLUMNS_SIMPLE}"
    );
    sqlx::query_as::<_, StatusRow>(&sql)
        .bind(status_id)
        .bind(counts.favourites_count)
        .bind(counts.reblogs_count)
        .bind(counts.replies_count)
        .bind(counts.reactions.as_ref().map(|map| Json(map.clone())))
        .bind(reaction_emojis.as_ref().map(Json))
        .fetch_optional(pool)
        .await
}

/// Records counts a note document carried at ingest without marking it refreshed.
///
/// A `Note` fetched during ingest may carry one total (its `replies` collection) while
/// leaving the others to a collection read later; stamping the timestamp here would make
/// the first status read wait out the whole TTL for the rest. The counts it does carry
/// are worth keeping immediately, so the profile list is not left at `0` until somebody
/// opens the post.
pub async fn record_inline(
    pool: &PgPool,
    status_id: &str,
    counts: &RemoteStatusCounts,
) -> Result<(), sqlx::Error> {
    let reaction_emojis = match counts.reaction_emojis.as_ref() {
        Some(incoming) => Some(merged_reaction_emojis(pool, status_id, incoming).await?),
        None => None,
    };
    sqlx::query(
        "UPDATE status SET \
             remote_favourites_count = COALESCE($2, remote_favourites_count), \
             remote_reblogs_count = COALESCE($3, remote_reblogs_count), \
             remote_replies_count = COALESCE($4, remote_replies_count), \
             remote_reactions = CASE WHEN $5::jsonb IS NULL THEN remote_reactions ELSE $5::jsonb END, \
             remote_reaction_emojis = CASE WHEN $6::jsonb IS NULL THEN remote_reaction_emojis ELSE $6::jsonb END, \
             last_touched_at = now() \
          WHERE id = $1 AND NOT local AND deleted_at IS NULL",
    )
    .bind(status_id)
    .bind(counts.favourites_count)
    .bind(counts.reblogs_count)
    .bind(counts.replies_count)
    .bind(counts.reactions.as_ref().map(|map| Json(map.clone())))
    .bind(reaction_emojis.as_ref().map(Json))
    .execute(pool)
    .await?;
    Ok(())
}

/// Records that a remote status's counts could not be read.
///
/// The timestamp still moves: it is what keeps a dead peer from being asked again on every
/// reload, and the flag makes the next attempt wait out the shorter retry window. The
/// stored counts are left untouched, so a transient failure keeps the last known totals.
pub async fn mark_failed(pool: &PgPool, status_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE status SET remote_counts_at = now(), remote_counts_failed = true \
          WHERE id = $1 AND NOT local AND deleted_at IS NULL",
    )
    .bind(status_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// The stored reaction emoji map a refresh lands, preserving values already rewritten to
/// this instance's local `/media/{id}` URLs.
async fn merged_reaction_emojis(
    pool: &PgPool,
    status_id: &str,
    incoming: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, sqlx::Error> {
    let existing: Option<Value> = sqlx::query_scalar(
        "SELECT remote_reaction_emojis FROM status \
          WHERE id = $1 AND NOT local AND deleted_at IS NULL",
    )
    .bind(status_id)
    .fetch_optional(pool)
    .await?;
    Ok(merge_reaction_emojis(existing.as_ref(), incoming))
}

/// Keeps a stored local `/media/{id}` value when a fresh read carries an external peer URL
/// for the same key, so a count refresh cannot regress a chip back to the origin CDN.
fn merge_reaction_emojis(
    existing: Option<&Value>,
    incoming: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let existing_map = existing.and_then(Value::as_object);
    let mut merged = BTreeMap::new();
    for (key, raw) in incoming {
        let raw = raw.trim();
        if raw.is_empty() {
            continue;
        }
        if crate::collections::extract_local_media_id(raw).is_some() {
            merged.insert(key.clone(), raw.to_owned());
            continue;
        }
        if let Some(previous) = existing_map
            .and_then(|map| map.get(key))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| crate::collections::extract_local_media_id(value).is_some())
        {
            merged.insert(key.clone(), previous.to_owned());
            continue;
        }
        merged.insert(key.clone(), raw.to_owned());
    }
    merged
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn map(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(key, url)| ((*key).to_owned(), (*url).to_owned()))
            .collect()
    }

    #[test]
    fn merge_keeps_a_local_media_value_over_a_raw_peer_url() {
        let local = format!("https://social.test/media/{}", nodus_server_core::Id::new());
        let existing = json!({ "blob@remote.test": local });
        let merged = merge_reaction_emojis(
            Some(&existing),
            &map(&[("blob@remote.test", "https://cdn.remote.test/blob.webp")]),
        );
        assert_eq!(merged.get("blob@remote.test"), Some(&local));
    }

    #[test]
    fn merge_accepts_a_new_local_value_and_clears_when_empty() {
        let local = format!("/media/{}", nodus_server_core::Id::new());
        let existing = json!({ "blob@remote.test": "https://cdn.remote.test/old.webp" });
        let merged = merge_reaction_emojis(
            Some(&existing),
            &map(&[("blob@remote.test", local.as_str())]),
        );
        assert_eq!(merged.get("blob@remote.test"), Some(&local));
        assert!(merge_reaction_emojis(Some(&existing), &BTreeMap::new()).is_empty());
    }

    #[test]
    fn merge_replaces_an_external_value_with_a_fresh_external_one() {
        let existing = json!({ "blob@remote.test": "https://cdn.remote.test/old.webp" });
        let merged = merge_reaction_emojis(
            Some(&existing),
            &map(&[("blob@remote.test", "https://cdn.remote.test/new.webp")]),
        );
        assert_eq!(
            merged.get("blob@remote.test").map(String::as_str),
            Some("https://cdn.remote.test/new.webp")
        );
    }
}
