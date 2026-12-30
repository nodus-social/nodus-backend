//! Uploaded media rows.
//!
//! Bytes live in the object store; this module owns only the catalogue. An
//! attachment is uploaded before the status it belongs to exists, so `status_id`
//! starts null and is claimed by the author when the status is created.

use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool};

pub use crate::media_refs::{
    add_media_reference, delete_expired_orphans, delete_expired_remote_orphans,
    federated_media_by_url, prune_dangling_references, record_federated_media_source, references,
    references_for, replace_media_references, MediaReferences, PrunedMedia,
    HOLDER_ACCOUNT_DECORATION, HOLDER_ACCOUNT_EMOJI, HOLDER_ACCOUNT_ROLE_ICON, HOLDER_CUSTOM_EMOJI,
    HOLDER_LINK_PREVIEW_IMAGE, HOLDER_STATUS_EMOJI, HOLDER_STATUS_LINK_PREVIEW,
    HOLDER_STATUS_REACTION_EMOJI,
};

/// A row of `media_attachment`.
/// The flags are a row's state, not a bag of options: whether the bytes stayed on the
/// peer, whether the author marked it sensitive, whether it is lossless, and whether the
/// original was pruned are four independent facts about one attachment.
#[allow(
    clippy::struct_excessive_bools,
    reason = "a database row, not an option struct"
)]
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct MediaRow {
    pub id: String,
    pub account_id: String,
    pub status_id: Option<String>,
    pub digest: String,
    pub content_type: String,
    pub size: i64,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub blurhash: Option<String>,
    pub description: String,
    pub sensitive: bool,
    pub lossless: bool,
    pub processing_state: String,
    pub processing_progress: i16,
    pub processing_error: Option<String>,
    pub original_pruned: bool,
    /// True when the bytes stayed on the peer and only a link is stored here.
    pub remote: bool,
    /// Where a remote attachment lives when we never copied the bytes.
    pub remote_url: Option<String>,
    /// SHA-256 of the bytes as they arrived, lowercase hex; null until the check ran.
    pub content_hash: Option<String>,
    /// 64-bit dHash of the decoded image, 16 hex characters; null for anything that is
    /// not a picture we could decode.
    pub perceptual_hash: Option<String>,
    /// 'none', 'quarantined' or 'released'. See `0036_media_hashes.sql`.
    pub quarantine_state: String,
    /// The content set that matched, when one did.
    pub quarantine_set: Option<String>,
    pub created_at: DateTime<Utc>,
}

const MEDIA_COLUMNS: &str = "id, account_id, status_id, digest, content_type, size, width, \
     height, blurhash, description, sensitive, lossless, processing_state, processing_progress, \
     processing_error, original_pruned, remote, NULLIF(meta->>'url', '') AS remote_url, \
     content_hash, perceptual_hash, quarantine_state, quarantine_set, created_at";

/// Inserts an unattached upload.
pub async fn insert(pool: &PgPool, media: &MediaRow) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO media_attachment \
         (id, account_id, status_id, digest, content_type, size, width, height, blurhash, \
          description, sensitive, lossless, processing_state, processing_progress, \
          processing_error, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)",
    )
    .bind(&media.id)
    .bind(&media.account_id)
    .bind(&media.status_id)
    .bind(&media.digest)
    .bind(&media.content_type)
    .bind(media.size)
    .bind(media.width)
    .bind(media.height)
    .bind(&media.blurhash)
    .bind(&media.description)
    .bind(media.sensitive)
    .bind(media.lossless)
    .bind(&media.processing_state)
    .bind(media.processing_progress)
    .bind(&media.processing_error)
    .bind(media.created_at)
    .execute(pool)
    .await?;
    Ok(())
}

/// Promotes a remote `media_attachment` row into a local federated row with real bytes
/// on disk, real SHA-256 digest, MIME type, size, dimensions, and `BlurHash`.
#[allow(clippy::too_many_arguments)]
pub async fn promote_remote_attachment(
    pool: &PgPool,
    id: &str,
    digest: &str,
    content_type: &str,
    size: i64,
    width: Option<i32>,
    height: Option<i32>,
    blurhash: Option<&str>,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE media_attachment \
         SET remote = false, \
             digest = $2, \
             content_type = $3, \
             size = $4, \
             width = CASE WHEN $5 IS NOT NULL AND $5 > 0 THEN $5 ELSE width END, \
             height = CASE WHEN $6 IS NOT NULL AND $6 > 0 THEN $6 ELSE height END, \
             blurhash = COALESCE($7, blurhash), \
             processing_state = 'ready', \
             processing_progress = 100 \
         WHERE id = $1",
    )
    .bind(id)
    .bind(digest)
    .bind(content_type)
    .bind(size)
    .bind(width)
    .bind(height)
    .bind(blurhash)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Inserts an ingested federated media asset row (`remote = false`, `status_id = None`,
/// preserving the source URL in `meta.url`).
#[allow(clippy::too_many_arguments)]
pub async fn insert_federated_asset(
    pool: &PgPool,
    id: &str,
    account_id: &str,
    remote_url: &str,
    digest: &str,
    content_type: &str,
    size: i64,
    width: Option<i32>,
    height: Option<i32>,
    blurhash: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO media_attachment \
         (id, account_id, status_id, digest, content_type, size, width, height, blurhash, \
          description, sensitive, lossless, remote, processing_state, processing_progress, \
          meta, created_at) \
         VALUES ($1, $2, NULL, $3, $4, $5, $6, $7, $8, '', false, false, false, 'ready', 100, \
                 jsonb_build_object('url', $9::text), now())",
    )
    .bind(id)
    .bind(account_id)
    .bind(digest)
    .bind(content_type)
    .bind(size)
    .bind(width)
    .bind(height)
    .bind(blurhash)
    .bind(remote_url)
    .execute(pool)
    .await?;
    Ok(())
}

/// One attachment by id.
pub async fn by_id(pool: &PgPool, id: &str) -> Result<Option<MediaRow>, sqlx::Error> {
    let sql = format!("SELECT {MEDIA_COLUMNS} FROM media_attachment WHERE id = $1");
    sqlx::query_as::<_, MediaRow>(&sql)
        .bind(id)
        .fetch_optional(pool)
        .await
}

/// Attachments for a status, oldest first.
pub async fn by_status(pool: &PgPool, status_id: &str) -> Result<Vec<MediaRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {MEDIA_COLUMNS} FROM media_attachment \
         WHERE status_id = $1 ORDER BY created_at ASC, id ASC"
    );
    sqlx::query_as::<_, MediaRow>(&sql)
        .bind(status_id)
        .fetch_all(pool)
        .await
}

/// Attachments by id, in the order requested.
pub async fn by_ids(pool: &PgPool, ids: &[String]) -> Result<Vec<MediaRow>, sqlx::Error> {
    let sql = format!("SELECT {MEDIA_COLUMNS} FROM media_attachment WHERE id = ANY($1)");
    sqlx::query_as::<_, MediaRow>(&sql)
        .bind(ids)
        .fetch_all(pool)
        .await
}

/// Attachments for several statuses in one query.
pub async fn by_statuses(
    pool: &PgPool,
    status_ids: &[String],
) -> Result<Vec<MediaRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {MEDIA_COLUMNS} FROM media_attachment \
         WHERE status_id = ANY($1) ORDER BY created_at ASC, id ASC"
    );
    sqlx::query_as::<_, MediaRow>(&sql)
        .bind(status_ids)
        .fetch_all(pool)
        .await
}

/// Claims unattached uploads for a status. Only the owner may attach them.
pub async fn attach(
    pool: &PgPool,
    ids: &[String],
    account_id: &str,
    status_id: &str,
) -> Result<u64, sqlx::Error> {
    if ids.is_empty() {
        return Ok(0);
    }
    let result = sqlx::query(
        "UPDATE media_attachment SET status_id = $1 \
         WHERE id = ANY($2) AND account_id = $3 AND status_id IS NULL",
    )
    .bind(status_id)
    .bind(ids)
    .bind(account_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

/// An attachment a remote status points at.
#[derive(Debug, Clone)]
pub struct RemoteAttachment<'a> {
    pub url: &'a str,
    pub content_type: String,
    pub description: &'a str,
    pub width: Option<i32>,
    pub height: Option<i32>,
    /// The peer's placeholder, when it sent one; the bytes were never decoded here.
    pub blurhash: Option<&'a str>,
    /// Whether this specific attachment is marked sensitive by the peer.
    pub sensitive: bool,
}

/// Replaces the remote attachments of a status.
///
/// The bytes stay on the peer, so the row records only where they are; the digest is
/// synthetic because nothing was hashed here, and the state is `ready` because there is
/// no local processing to wait for.
pub async fn replace_remote(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
    sensitive: bool,
    attachments: &[RemoteAttachment<'_>],
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    // A moderator's release outlives the peer's edit: the state travels with the URL it was
    // decided about, so an `Update` that resends the same picture does not quarantine it
    // again. Without this the release would last until the author edited their post.
    let previous: Vec<(String, String)> = sqlx::query_as(
        "SELECT meta->>'url' AS url, quarantine_state FROM media_attachment \
         WHERE status_id = $1 AND remote AND meta->>'url' IS NOT NULL",
    )
    .bind(status_id)
    .fetch_all(&mut *tx)
    .await?;
    let carried: std::collections::HashMap<String, String> = previous.into_iter().collect();
    sqlx::query("DELETE FROM media_attachment WHERE status_id = $1 AND remote")
        .bind(status_id)
        .execute(&mut *tx)
        .await?;
    for (index, attachment) in attachments.iter().enumerate() {
        sqlx::query(
            "INSERT INTO media_attachment (id, account_id, status_id, digest, content_type, \
                 size, width, height, blurhash, description, sensitive, remote, \
                 processing_state, processing_progress, meta, quarantine_state, created_at) \
             VALUES ($1, $2, $3, $4, $5, 0, $6, $7, $8, $9, $10, true, 'ready', 100, \
                 jsonb_build_object('url', $11::text), $12, now())",
        )
        .bind(nodus_server_core::Id::new().to_string())
        .bind(account_id)
        .bind(status_id)
        .bind(format!("remote:{status_id}:{index}"))
        .bind(&attachment.content_type)
        .bind(attachment.width)
        .bind(attachment.height)
        .bind(attachment.blurhash)
        .bind(attachment.description)
        .bind(sensitive || attachment.sensitive)
        .bind(attachment.url)
        .bind(carried.get(attachment.url).map_or("none", String::as_str))
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Marks a status's remote attachment rows as deferred media.
///
/// Historical post backfill stores attachment metadata for rendering and media-only
/// filtering but must not fetch the bytes as part of the backfill. The deferral flag keeps
/// the background preview sweep away from the rows until a reader actually views the
/// status and [`claim_status_previews`] releases them.
pub async fn defer_remote_previews(pool: &PgPool, status_id: &str) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE media_attachment \
            SET meta = COALESCE(meta, '{}'::jsonb) \
                       || jsonb_build_object('deferred_media', true) \
          WHERE status_id = $1 AND remote = true",
    )
    .bind(status_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

/// Claims the deferred / never-attempted remote previews of one viewed status.
///
/// Clears the deferral flag and stamps `preview_attempted_at` in one statement so an
/// on-demand read releases media bytes for the background worker without looping on
/// subsequent views while the fetch is in flight. Only the presented status is touched.
pub async fn claim_status_previews(
    pool: &PgPool,
    status_id: &str,
) -> Result<Vec<MediaRow>, sqlx::Error> {
    let ids: Vec<String> = sqlx::query_scalar(
        "WITH claimed AS ( \
             SELECT id FROM media_attachment \
              WHERE status_id = $1 AND remote = true \
                AND NULLIF(BTRIM(COALESCE(meta->>'url', '')), '') IS NOT NULL \
                AND (content_type LIKE 'image/%' OR content_type LIKE 'video/%' \
                     OR content_type LIKE 'audio/%') \
                AND quarantine_state <> 'quarantined' \
                AND ( \
                    COALESCE(meta->>'deferred_media', 'false') = 'true' \
                    OR NULLIF(meta->>'preview_attempted_at', '') IS NULL \
                ) \
                AND NOT EXISTS ( \
                    SELECT 1 FROM domain_pause p \
                      JOIN account a ON a.id = media_attachment.account_id \
                     WHERE a.domain = p.domain \
                       AND (p.expires_at IS NULL OR p.expires_at > now()) \
                ) \
              ORDER BY created_at ASC, id ASC \
              LIMIT 16 \
              FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE media_attachment m \
            SET meta = (COALESCE(m.meta, '{}'::jsonb) - 'deferred_media') \
                       || jsonb_build_object('preview_attempted_at', to_jsonb(now())) \
           FROM claimed \
          WHERE m.id = claimed.id \
         RETURNING m.id",
    )
    .bind(status_id)
    .fetch_all(pool)
    .await?;
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    by_ids(pool, &ids).await
}

/// Strips `scheme://host` from an HTTP(S) URL, keeping its path and query string so
/// peer metadata refreshes still match across CDN host aliases.
fn url_path_key(url: &str) -> Option<&str> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let slash = rest.find('/')?;
    let path = &rest[slash..];
    (path.len() > 1).then_some(path)
}

/// Refreshes the peer-derived fields of existing remote attachments in place.
///
/// Backfill can see an outbox it already stored; deleting and reinserting would mint new
/// ids and drop moderation state or hashes. Each attachment is matched by its URL within
/// the status, so only the fields the peer re-published move. Missing values from the peer
/// never overwrite existing dimensions or blurhash.
pub async fn update_remote_metadata(
    pool: &PgPool,
    status_id: &str,
    sensitive: bool,
    attachments: &[RemoteAttachment<'_>],
) -> Result<u64, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let mut updated = 0u64;
    for attachment in attachments {
        let result = sqlx::query(
            "UPDATE media_attachment SET content_type = $3, \
                 width = COALESCE($4, width), height = COALESCE($5, height), \
                 blurhash = COALESCE($6, blurhash), description = $7, sensitive = $8 \
             WHERE status_id = $1 AND remote AND meta->>'url' = $2",
        )
        .bind(status_id)
        .bind(attachment.url)
        .bind(&attachment.content_type)
        .bind(attachment.width)
        .bind(attachment.height)
        .bind(attachment.blurhash)
        .bind(attachment.description)
        .bind(sensitive || attachment.sensitive)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() > 0 {
            updated += result.rows_affected();
        } else if let Some(path_key) = url_path_key(attachment.url) {
            let fallback = sqlx::query(
                "UPDATE media_attachment SET content_type = $2, \
                     width = COALESCE($3, width), height = COALESCE($4, height), \
                     blurhash = COALESCE($5, blurhash), description = $6, sensitive = $7 \
                 WHERE status_id = $1 AND remote \
                   AND regexp_replace(meta->>'url', '^https?://[^/]+', '') = $8",
            )
            .bind(status_id)
            .bind(&attachment.content_type)
            .bind(attachment.width)
            .bind(attachment.height)
            .bind(attachment.blurhash)
            .bind(attachment.description)
            .bind(sensitive || attachment.sensitive)
            .bind(path_key)
            .execute(&mut *tx)
            .await?;
            updated += fallback.rows_affected();
        }
    }
    tx.commit().await?;
    Ok(updated)
}

/// Updates the author-controlled fields.
pub async fn update(
    pool: &PgPool,
    id: &str,
    account_id: &str,
    description: &str,
    sensitive: bool,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE media_attachment SET description = $1, sensitive = $2 \
         WHERE id = $3 AND account_id = $4",
    )
    .bind(description)
    .bind(sensitive)
    .bind(id)
    .bind(account_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Stores the generated placeholder and dimensions.
pub async fn set_preview(
    pool: &PgPool,
    id: &str,
    blurhash: &str,
    width: i32,
    height: i32,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE media_attachment SET blurhash = $1, width = $2, height = $3 WHERE id = $4")
        .bind(blurhash)
        .bind(width)
        .bind(height)
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Updates the generated placeholder unconditionally and updates dimensions when > 0.
pub async fn overwrite_preview(
    pool: &PgPool,
    id: &str,
    blurhash: &str,
    width: Option<i32>,
    height: Option<i32>,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE media_attachment \
         SET blurhash = $2, \
             width = CASE WHEN $3 IS NOT NULL AND $3 > 0 THEN $3 ELSE width END, \
             height = CASE WHEN $4 IS NOT NULL AND $4 > 0 THEN $4 ELSE height END \
         WHERE id = $1",
    )
    .bind(id)
    .bind(blurhash)
    .bind(width)
    .bind(height)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Lists non-quarantined image and video attachments (local and remote) regardless of
/// whether `blurhash` is already set, ordered by id for keyset pagination.
pub async fn list_for_blurhash_recompute(
    pool: &PgPool,
    after_id: Option<&str>,
    limit: i64,
) -> Result<Vec<MediaRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {MEDIA_COLUMNS} FROM media_attachment \
         WHERE quarantine_state <> 'quarantined' \
           AND (content_type LIKE 'image/%' OR content_type LIKE 'video/%') \
           AND ($1::text IS NULL OR id > $1) \
         ORDER BY id ASC \
         LIMIT $2"
    );
    sqlx::query_as::<_, MediaRow>(&sql)
        .bind(after_id)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// Fills only currently missing placeholder and dimension fields.
pub async fn fill_preview_missing(
    pool: &PgPool,
    id: &str,
    blurhash: Option<&str>,
    width: Option<i32>,
    height: Option<i32>,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE media_attachment \
         SET blurhash = COALESCE(blurhash, $2), \
             width = COALESCE(width, $3), \
             height = COALESCE(height, $4) \
         WHERE id = $1 AND (blurhash IS NULL OR width IS NULL OR height IS NULL)",
    )
    .bind(id)
    .bind(blurhash)
    .bind(width)
    .bind(height)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Records the timestamp of the latest background preview fetch attempt.
pub async fn mark_preview_attempted(pool: &PgPool, id: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE media_attachment \
         SET meta = COALESCE(meta, '{}'::jsonb) \
             || jsonb_build_object('preview_attempted_at', to_jsonb(now())) \
         WHERE id = $1",
    )
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Claims remote attachments that still need local bytes, regardless of whether the peer
/// already supplied dimensions or a blurhash.
///
/// Never-attempted rows come before retries so a short retry window cannot let a small set
/// of repeatedly failing newer rows starve the older backlog. Retries become due again after
/// `15 minutes`, short enough to recover from a peer's temporary `429` without hammering it.
const CLAIM_PENDING_REMOTE_PREVIEWS_SQL: &str = "WITH claimed AS ( \
     SELECT id FROM media_attachment \
     WHERE remote = true \
       AND NULLIF(BTRIM(COALESCE(meta->>'url', '')), '') IS NOT NULL \
       AND (content_type LIKE 'image/%' OR content_type LIKE 'video/%' \
            OR content_type LIKE 'audio/%') \
       AND quarantine_state <> 'quarantined' \
       AND COALESCE(meta->>'deferred_media', 'false') <> 'true' \
       AND ( \
           NULLIF(meta->>'preview_attempted_at', '') IS NULL \
           OR NULLIF(meta->>'preview_attempted_at', '')::timestamptz < now() - interval '15 minutes' \
       ) \
     ORDER BY (NULLIF(meta->>'preview_attempted_at', '') IS NOT NULL) ASC, created_at DESC \
     LIMIT $1 \
     FOR UPDATE SKIP LOCKED \
 ) \
 UPDATE media_attachment m \
 SET meta = COALESCE(m.meta, '{}'::jsonb) \
     || jsonb_build_object('preview_attempted_at', to_jsonb(now())) \
 FROM claimed \
 WHERE m.id = claimed.id \
 RETURNING m.id, m.account_id, m.status_id, m.digest, m.content_type, m.size, \
           m.width, m.height, m.blurhash, m.description, m.sensitive, m.lossless, \
           m.processing_state, m.processing_progress, m.processing_error, \
           m.original_pruned, m.remote, NULLIF(m.meta->>'url', '') AS remote_url, \
           m.content_hash, m.perceptual_hash, m.quarantine_state, \
           m.quarantine_set, m.created_at";

/// Atomically claims up to `limit` remote image, video, or audio attachments that still
/// need local federation, marking the attempt so concurrent workers do not fetch the same
/// remote URL at once.
pub async fn claim_pending_remote_previews(
    pool: &PgPool,
    limit: i64,
) -> Result<Vec<MediaRow>, sqlx::Error> {
    sqlx::query_as::<_, MediaRow>(CLAIM_PENDING_REMOTE_PREVIEWS_SQL)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// A produced variant row.
#[derive(Debug, Clone, FromRow)]
pub struct VariantRow {
    pub media_id: String,
    pub layer: String,
    pub max_edge: i64,
    pub object_key: String,
    pub content_type: String,
    pub digest: String,
    pub size: i64,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub expires_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

const VARIANT_COLUMNS: &str = "media_id, layer, max_edge, object_key, content_type, digest, size, \
     width, height, expires_at, created_at";

/// Replaces every generated variant for one attachment.
pub async fn replace_variants(
    pool: &PgPool,
    media_id: &str,
    variants: &[VariantRow],
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM media_variant WHERE media_id = $1")
        .bind(media_id)
        .execute(&mut *tx)
        .await?;
    for variant in variants {
        sqlx::query(
            "INSERT INTO media_variant (media_id, layer, max_edge, object_key, content_type, \
             digest, size, width, height, expires_at, created_at) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
        )
        .bind(&variant.media_id)
        .bind(&variant.layer)
        .bind(variant.max_edge)
        .bind(&variant.object_key)
        .bind(&variant.content_type)
        .bind(&variant.digest)
        .bind(variant.size)
        .bind(variant.width)
        .bind(variant.height)
        .bind(variant.expires_at)
        .bind(variant.created_at)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await
}

/// Inserts or replaces one variant without touching the attachment's other layers.
///
/// Profile variants are rendered after the upload pipeline has already replaced the
/// post variants, so [`replace_variants`] would delete them the next time it runs.
pub async fn upsert_variant(pool: &PgPool, variant: &VariantRow) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO media_variant (media_id, layer, max_edge, object_key, content_type, \
         digest, size, width, height, expires_at, created_at) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) \
         ON CONFLICT (media_id, layer, max_edge) DO UPDATE SET \
         object_key = EXCLUDED.object_key, content_type = EXCLUDED.content_type, \
         digest = EXCLUDED.digest, size = EXCLUDED.size, width = EXCLUDED.width, \
         height = EXCLUDED.height, expires_at = EXCLUDED.expires_at",
    )
    .bind(&variant.media_id)
    .bind(&variant.layer)
    .bind(variant.max_edge)
    .bind(&variant.object_key)
    .bind(&variant.content_type)
    .bind(&variant.digest)
    .bind(variant.size)
    .bind(variant.width)
    .bind(variant.height)
    .bind(variant.expires_at)
    .bind(variant.created_at)
    .execute(pool)
    .await?;
    Ok(())
}

/// One variant by layer (picking the highest-resolution rendition when a layer has several).
pub async fn variant(
    pool: &PgPool,
    media_id: &str,
    layer: &str,
) -> Result<Option<VariantRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {VARIANT_COLUMNS} FROM media_variant \
         WHERE media_id = $1 AND layer = $2 ORDER BY max_edge DESC LIMIT 1"
    );
    sqlx::query_as::<_, VariantRow>(&sql)
        .bind(media_id)
        .bind(layer)
        .fetch_optional(pool)
        .await
}

/// All variants for one attachment.
pub async fn variants(pool: &PgPool, media_id: &str) -> Result<Vec<VariantRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {VARIANT_COLUMNS} FROM media_variant WHERE media_id = $1 ORDER BY layer, max_edge"
    );
    sqlx::query_as::<_, VariantRow>(&sql)
        .bind(media_id)
        .fetch_all(pool)
        .await
}

/// Updates the processing status shown to the author.
pub async fn set_processing(
    pool: &PgPool,
    id: &str,
    state: &str,
    progress: i16,
    error: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE media_attachment SET processing_state = $1, processing_progress = $2, \
         processing_error = $3 WHERE id = $4",
    )
    .bind(state)
    .bind(progress.clamp(0, 100))
    .bind(error)
    .bind(id)
    .execute(pool)
    .await
    .map(drop)
}

/// Deletes expired variants and returns the files that are no longer referenced.
pub async fn delete_expired_variants(pool: &PgPool) -> Result<Vec<String>, sqlx::Error> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "DELETE FROM media_variant WHERE expires_at IS NOT NULL AND expires_at < now() \
         RETURNING digest",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(digest,)| digest).collect())
}

/// One page of catalogue digests, ordered by id, strictly after the previous page's last
/// id.
///
/// Keyset paging rather than `OFFSET`: the repair walk must not skip a row because a
/// deletion earlier in the list shifted everything after it. The digest is returned with
/// the id only because the id is what the next page is asked for.
pub async fn digest_page(
    pool: &PgPool,
    after: Option<&str>,
    limit: i64,
) -> Result<Vec<(String, String)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, digest FROM media_attachment \
          WHERE $1::text IS NULL OR id > $1 \
          ORDER BY id LIMIT $2",
    )
    .bind(after)
    .bind(limit)
    .fetch_all(pool)
    .await
}

/// Whether any variant row still uses this content digest.
pub async fn variant_digest_referenced(pool: &PgPool, digest: &str) -> Result<bool, sqlx::Error> {
    let row: (i64,) = sqlx::query_as("SELECT count(*) FROM media_variant WHERE digest = $1")
        .bind(digest)
        .fetch_one(pool)
        .await?;
    Ok(row.0 > 0)
}

/// Whether any attachment still points at this untouched original.
pub async fn original_digest_referenced(pool: &PgPool, digest: &str) -> Result<bool, sqlx::Error> {
    let row: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM media_attachment WHERE digest = $1 AND original_pruned = false",
    )
    .bind(digest)
    .fetch_one(pool)
    .await?;
    Ok(row.0 > 0)
}

/// The account's attachment for bytes it already holds, when a new upload may reuse it.
///
/// Reuse means "these bytes are here, finished, and nothing has claimed them yet", so the
/// row must be `ready` and unattached; every other state fails one half of that.
/// `pending` and `processing` have no rendered variants to show, and a render whose worker
/// died leaves its row `processing` for good, so reusing it would answer every retry with
/// the same picture that never becomes available. `failed` never will have usable bytes.
/// A row with a `status_id` belongs to a post: `POST /api/v1/statuses` refuses to attach a
/// claimed attachment, so offering it would turn the re-upload into a 200 followed by a
/// 422. Several published rows for one digest are therefore all skipped, and the oldest
/// unattached ready row wins. Remote rows are excluded because their digest is the peer's
/// synthetic key, not a hash of bytes this instance stores.
///
/// # Errors
///
/// When the lookup against Postgres fails.
pub async fn reusable(
    pool: &PgPool,
    account_id: &str,
    digest: &str,
) -> Result<Option<MediaRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {MEDIA_COLUMNS} FROM media_attachment \
         WHERE account_id = $1 AND digest = $2 AND NOT remote \
           AND status_id IS NULL AND processing_state = 'ready' \
         ORDER BY created_at ASC, id ASC LIMIT 1"
    );
    sqlx::query_as::<_, MediaRow>(&sql)
        .bind(account_id)
        .bind(digest)
        .fetch_optional(pool)
        .await
}

/// Records what the accepted bytes hashed to.
///
/// Called once per attachment, right after the fetch that produced them; the hash is the
/// only thing kept, the bytes stay on the peer.
pub async fn set_hashes(
    pool: &PgPool,
    id: &str,
    content_hash: &str,
    perceptual_hash: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE media_attachment SET content_hash = $1, perceptual_hash = $2 WHERE id = $3",
    )
    .bind(content_hash)
    .bind(perceptual_hash)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Marks one attachment as matched by a named content set.
///
/// Only an unquarantined row moves: a second match on a picture a moderator already
/// released must not put it back in the queue. Returns whether this call changed
/// anything, so the caller can avoid opening a duplicate report.
pub async fn quarantine(pool: &PgPool, id: &str, set: &str) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE media_attachment SET quarantine_state = 'quarantined', quarantine_set = $2 \
         WHERE id = $1 AND quarantine_state = 'none'",
    )
    .bind(id)
    .bind(set)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Clears a quarantine, keeping the record that one happened.
pub async fn release_quarantine(pool: &PgPool, id: &str) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE media_attachment SET quarantine_state = 'released' \
         WHERE id = $1 AND quarantine_state = 'quarantined'",
    )
    .bind(id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// How many attachments of a status are still hidden, so the status itself can be
/// un-hidden only when the last one is cleared.
pub async fn quarantined_count(pool: &PgPool, status_id: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT count(*)::bigint FROM media_attachment \
         WHERE status_id = $1 AND quarantine_state = 'quarantined'",
    )
    .bind(status_id)
    .fetch_one(pool)
    .await
}

/// Every attachment a content set has acted on, newest first.
pub async fn quarantined(pool: &PgPool, limit: i64) -> Result<Vec<MediaRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {MEDIA_COLUMNS} FROM media_attachment \
         WHERE quarantine_state <> 'none' ORDER BY created_at DESC LIMIT $1"
    );
    sqlx::query_as::<_, MediaRow>(&sql)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// Removes an attachment row for good. Variants go with it (`ON DELETE CASCADE`); there is
/// no original to unlink, because a federated attachment never had one here.
pub async fn delete(pool: &PgPool, id: &str) -> Result<bool, sqlx::Error> {
    let result = sqlx::query("DELETE FROM media_attachment WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await?;
    Ok(result.rows_affected() == 1)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod claim_pending_remote_previews_tests {
    use super::CLAIM_PENDING_REMOTE_PREVIEWS_SQL;

    #[test]
    fn claim_query_selects_all_remote_media_types_without_requiring_missing_metadata() {
        let sql = CLAIM_PENDING_REMOTE_PREVIEWS_SQL;
        assert!(sql.contains("remote = true"));
        assert!(sql.contains("COALESCE(meta->>'url', '')"));
        assert!(sql.contains("content_type LIKE 'image/%'"));
        assert!(sql.contains("content_type LIKE 'video/%'"));
        assert!(sql.contains("content_type LIKE 'audio/%'"));
        assert!(sql.contains("quarantine_state <> 'quarantined'"));
        assert!(
            !sql.to_ascii_lowercase().contains("blurhash is null"),
            "full-metadata peer placeholders must still be claimed"
        );
        assert!(
            !sql.to_ascii_lowercase().contains("width is null")
                && !sql.to_ascii_lowercase().contains("height is null"),
            "rows with dimensions must still be claimed"
        );
        assert!(sql.contains("interval '15 minutes'"));
        assert!(sql.contains("FOR UPDATE SKIP LOCKED"));
        assert!(sql.contains("created_at DESC"));
        assert!(sql.contains("RETURNING"));
    }

    #[test]
    fn claim_query_prioritizes_never_attempted_rows() {
        assert!(CLAIM_PENDING_REMOTE_PREVIEWS_SQL.contains(
            "ORDER BY (NULLIF(meta->>'preview_attempted_at', '') IS NOT NULL) ASC, created_at DESC"
        ));
    }
}

#[cfg(test)]
mod url_path_key_tests {
    use super::url_path_key;

    #[test]
    fn url_path_key_strips_scheme_and_host_and_keeps_path_and_query() {
        assert_eq!(
            url_path_key("https://media.misskeyusercontent.com/misskey/abc.webp?w=100"),
            Some("/misskey/abc.webp?w=100")
        );
        assert_eq!(
            url_path_key("http://media.misskeyusercontent.jp/misskey/abc.webp"),
            Some("/misskey/abc.webp")
        );
        assert_eq!(url_path_key("https://media.misskeyusercontent.com/"), None);
        assert_eq!(url_path_key("https://media.misskeyusercontent.com"), None);
        assert_eq!(url_path_key("ftp://example.com/file.png"), None);
        assert_eq!(url_path_key("not a url"), None);
    }
}
