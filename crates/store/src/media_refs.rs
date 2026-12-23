//! Who still names an uploaded media row, and which old uploads nothing names.
//!
//! Every live holder is checked here once so the prune worker, the library's delete refusal
//! and the library's usage report cannot disagree about whether a picture is still in use.
//! The references are:
//!
//! - a live status (`status.deleted_at IS NULL`);
//! - an account's profile picture or header (`<media id>/<layer>` in `avatar_ref` /
//!   `header_ref`);
//! - a picture in an account's published banners (`account_style_public.regions` slots);
//! - a picture in the owner's private client metadata (nested `media_id` values);
//! - a library cover (`library.cover_media_id`);
//! - a scheduled post's `media_ids` (stored in `scheduled_status.params`).
//!
//! Remote attachments never count: their bytes live on the peer and their digest is a
//! synthetic key, so only local uploads are pruned.

use std::collections::HashMap;

use sqlx::{FromRow, PgPool};

/// Every reference currently holding one media row.
///
/// An all-empty value means the upload is unreferenced and may be pruned by the worker or
/// deleted from the media library.
#[allow(
    clippy::struct_excessive_bools,
    reason = "each bool is one independent kind of live reference"
)]
#[derive(Debug, Clone, Default, PartialEq, Eq, FromRow)]
pub struct MediaReferences {
    /// The media row these facts describe.
    pub media_id: String,
    /// The live status this attachment is attached to, when it still exists.
    pub status_id: Option<String>,
    /// The scheduled post that names this media id, when one is queued.
    pub scheduled_id: Option<String>,
    /// True when an account's avatar references this media id.
    pub avatar: bool,
    /// True when an account's header references this media id.
    pub header: bool,
    /// True when a published style puts this media id in one of its banner slots.
    pub published_style: bool,
    /// True when the owner's private client metadata names this media id.
    pub private_style: bool,
    /// The library whose cover names this media id, when one does.
    pub library_id: Option<String>,
}

impl MediaReferences {
    /// Whether any live holder still names this upload.
    #[must_use]
    pub fn is_referenced(&self) -> bool {
        self.status_id.is_some()
            || self.scheduled_id.is_some()
            || self.avatar
            || self.header
            || self.published_style
            || self.private_style
            || self.library_id.is_some()
    }
}

/// The shared reference projection used by every query below.
///
/// One definition keeps the prune predicate and the library's detail lookup from drifting:
/// both select these aliases against `media_attachment m`.
const REFERENCE_COLUMNS: &str = "\
    (SELECT s.id FROM status s \
      WHERE s.id = m.status_id AND s.deleted_at IS NULL) AS status_id, \
    (SELECT sch.id FROM scheduled_status sch \
      WHERE EXISTS ( \
        SELECT 1 FROM jsonb_array_elements_text( \
          COALESCE(sch.params -> 'media_ids', '[]'::jsonb) \
        ) AS entry(value) \
        WHERE entry.value = m.id \
      ) ORDER BY sch.scheduled_at ASC, sch.id ASC LIMIT 1) AS scheduled_id, \
    EXISTS (SELECT 1 FROM account a \
             WHERE split_part(a.avatar_ref, '/', 1) = m.id) AS avatar, \
    EXISTS (SELECT 1 FROM account a \
             WHERE split_part(a.header_ref, '/', 1) = m.id) AS header, \
    EXISTS (SELECT 1 FROM account_style_public sp \
             CROSS JOIN LATERAL jsonb_array_elements( \
               COALESCE(sp.regions -> 'top' -> 'slots', '[]'::jsonb) \
               || COALESCE(sp.regions -> 'left' -> 'slots', '[]'::jsonb) \
               || COALESCE(sp.regions -> 'right' -> 'slots', '[]'::jsonb) \
             ) AS slot(value) \
             WHERE slot.value ->> 'media_id' = m.id) AS published_style, \
    EXISTS (SELECT 1 FROM account a \
             WHERE EXISTS ( \
               SELECT 1 FROM jsonb_path_query(a.client_metadata, '$.**.media_id') AS entry(value) \
               WHERE entry.value = to_jsonb(m.id) \
             )) AS private_style, \
    (SELECT l.id FROM library l \
      WHERE l.cover_media_id = m.id \
      ORDER BY l.created_at ASC, l.id ASC LIMIT 1) AS library_id";

/// References for one media row, or `None` when the row does not exist.
///
/// # Errors
///
/// When the lookup fails.
pub async fn references(
    pool: &PgPool,
    media_id: &str,
) -> Result<Option<MediaReferences>, sqlx::Error> {
    let sql = format!(
        "SELECT m.id AS media_id, {REFERENCE_COLUMNS} \
         FROM media_attachment m WHERE m.id = $1"
    );
    sqlx::query_as::<_, MediaReferences>(&sql)
        .bind(media_id)
        .fetch_optional(pool)
        .await
}

/// References for several media rows, keyed by media id.
///
/// Ids with no row are absent from the map, so a caller that already holds the row can
/// treat a missing entry as an unreferenced upload.
///
/// # Errors
///
/// When the lookup fails.
pub async fn references_for(
    pool: &PgPool,
    media_ids: &[String],
) -> Result<HashMap<String, MediaReferences>, sqlx::Error> {
    if media_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let sql = format!(
        "SELECT m.id AS media_id, {REFERENCE_COLUMNS} \
         FROM media_attachment m WHERE m.id = ANY($1)"
    );
    let rows = sqlx::query_as::<_, MediaReferences>(&sql)
        .bind(media_ids)
        .fetch_all(pool)
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.media_id.clone(), row))
        .collect())
}

/// Digests removed when pruning expired unreferenced media uploads.
#[derive(Debug, Clone, Default)]
pub struct PrunedMedia {
    /// Original digests whose rows are gone, for the blob sweep to check.
    pub original_digests: Vec<String>,
    /// Variant digests whose rows are gone, for the variant sweep to check.
    pub variant_digests: Vec<String>,
}

/// Deletes local uploads older than the 24-hour grace period that no live holder names.
///
/// A row whose `status_id` points at a soft-deleted status is unreferenced too: the status is
/// gone from every visible surface, so its media must not be kept forever. Variants go with
/// the attachment, and both sets of digests are returned so the caller can unlink the blobs
/// only after confirming no other row still names each digest.
///
/// # Errors
///
/// When the transaction or one of its statements fails.
pub async fn delete_expired_orphans(pool: &PgPool) -> Result<PrunedMedia, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let sql = format!(
        "WITH refs AS ( \
             SELECT m.id AS media_id, {REFERENCE_COLUMNS} \
             FROM media_attachment m \
             WHERE NOT m.remote AND m.created_at < now() - interval '24 hours' \
         ) \
         SELECT m.id FROM media_attachment m \
         JOIN refs r ON r.media_id = m.id \
         WHERE r.status_id IS NULL AND r.scheduled_id IS NULL \
           AND NOT r.avatar AND NOT r.header \
           AND NOT r.published_style AND NOT r.private_style \
           AND r.library_id IS NULL \
         ORDER BY m.created_at ASC, m.id ASC \
         LIMIT 200 \
         FOR UPDATE OF m SKIP LOCKED"
    );
    let ids: Vec<String> = sqlx::query_scalar(&sql).fetch_all(&mut *tx).await?;
    if ids.is_empty() {
        tx.commit().await?;
        return Ok(PrunedMedia::default());
    }
    let variant_digests: Vec<String> =
        sqlx::query_scalar("DELETE FROM media_variant WHERE media_id = ANY($1) RETURNING digest")
            .bind(&ids)
            .fetch_all(&mut *tx)
            .await?;
    let original_digests: Vec<String> =
        sqlx::query_scalar("DELETE FROM media_attachment WHERE id = ANY($1) RETURNING digest")
            .bind(&ids)
            .fetch_all(&mut *tx)
            .await?;
    tx.commit().await?;
    Ok(PrunedMedia {
        original_digests,
        variant_digests,
    })
}
