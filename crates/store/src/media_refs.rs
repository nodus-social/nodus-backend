//! Who still names an uploaded media row, and which old uploads nothing names.
//!
//! Every live holder is checked here once so the prune worker cannot mistake a picture
//! still in use for an orphan. The references are:
//!
//! - a live status (`status.deleted_at IS NULL`);
//! - an account's profile picture or header (`<media id>/<layer>` in `avatar_ref` /
//!   `header_ref`);
//! - a picture in an account's published banners (`account_style_public.regions` slots);
//! - a picture in the owner's private client metadata (nested `media_id` values);
//! - a library cover (`library.cover_media_id`);
//! - a scheduled post's `media_ids` (stored in `scheduled_status.params`);
//! - a custom emoji (`custom_emoji.media_id`);
//! - a live status link preview card (`status_link_preview.card` image/favicon);
//! - a live `media_reference` holder (status/reaction emojis, account emojis/role icons/
//!   avatar decorations, link preview images, custom emojis, status link previews).
//!
//! Remote attachments never count as local blobs: their bytes live on the peer and their
//! digest is a synthetic key, so only local uploads and federated media (`remote = false`)
//! are pruned by digest. Remote `media_attachment` metadata rows are still swept when no
//! live holder names them, through [`delete_expired_remote_orphans`].

use std::collections::HashMap;

use sqlx::{FromRow, PgConnection, PgPool};

/// Every reference currently holding one media row.
///
/// An all-empty value means the upload is unreferenced and may be pruned by the worker.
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
    /// True when a custom emoji, link preview card, or live `media_reference` names this
    /// media id.
    pub asset_referenced: bool,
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
            || self.asset_referenced
    }
}

/// Whether a preview card's `image` or `favicon` names `/media/{media_id}`.
///
/// The same predicate is shared with `link_previews::prune` so a cached URL expiring at
/// seven days can never make a live status card's image look unreferenced.
pub(crate) fn card_references_media(card_alias: &str, media_expr: &str) -> String {
    format!(
        "(strpos(COALESCE({card_alias}.card->>'image', ''), '/media/' || {media_expr}) > 0 \
          OR strpos(COALESCE({card_alias}.card->>'favicon', ''), '/media/' || {media_expr}) > 0)"
    )
}

/// The shared reference projection used by every query below.
///
/// One definition keeps the prune predicate and the reference lookups from drifting: both
/// select these aliases against `media_attachment m`.
fn reference_columns() -> String {
    let live_card = card_references_media("slp", "m.id");
    let live_url_card = card_references_media("lpu", "m.id");
    let url_card = card_references_media("lpu", "mr.media_id");
    let status_card = card_references_media("slp", "mr.media_id");
    format!(
        "  (SELECT s.id FROM status s \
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
       ORDER BY l.created_at ASC, l.id ASC LIMIT 1) AS library_id, \
     (EXISTS (SELECT 1 FROM custom_emoji ce WHERE ce.media_id = m.id) \
      OR EXISTS (SELECT 1 FROM status_link_preview slp \
                  JOIN status s ON s.id = slp.status_id AND s.deleted_at IS NULL \
                 WHERE {live_card}) \
      OR EXISTS (SELECT 1 FROM link_preview_url lpu WHERE {live_url_card}) \
      OR EXISTS (SELECT 1 FROM media_reference mr \
                  WHERE mr.media_id = m.id \
                    AND ((mr.holder_kind IN ('status_emoji', 'status_reaction_emoji') \
                          AND EXISTS (SELECT 1 FROM status s \
                                       WHERE s.id = mr.holder_id AND s.deleted_at IS NULL)) \
                         OR (mr.holder_kind IN ('account_emoji', 'account_role_icon', 'account_decoration') \
                             AND EXISTS (SELECT 1 FROM account a \
                                          WHERE a.id = mr.holder_id AND a.deleted_at IS NULL)) \
                         OR (mr.holder_kind = 'link_preview_image' \
                             AND (EXISTS (SELECT 1 FROM link_preview_url lpu \
                                           WHERE lpu.url = mr.holder_id AND {url_card}) \
                                  OR EXISTS (SELECT 1 FROM status_link_preview slp \
                                              JOIN status s ON s.id = slp.status_id AND s.deleted_at IS NULL \
                                             WHERE slp.url = mr.holder_id AND {status_card}))) \
                         OR (mr.holder_kind = 'custom_emoji' \
                             AND EXISTS (SELECT 1 FROM custom_emoji ce \
                                          WHERE ce.host || ':' || ce.shortcode = mr.holder_id \
                                            AND ce.media_id = mr.media_id)) \
                         OR (mr.holder_kind = 'status_link_preview' \
                             AND EXISTS (SELECT 1 FROM status_link_preview slp \
                                          JOIN status s ON s.id = slp.status_id AND s.deleted_at IS NULL \
                                         WHERE slp.status_id = mr.holder_id AND {status_card}))))) AS asset_referenced"
    )
}

/// References for one media row, or `None` when the row does not exist.
///
/// # Errors
///
/// When the lookup fails.
pub async fn references(
    pool: &PgPool,
    media_id: &str,
) -> Result<Option<MediaReferences>, sqlx::Error> {
    let columns = reference_columns();
    let sql = format!(
        "SELECT m.id AS media_id, {columns} \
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
    let columns = reference_columns();
    let sql = format!(
        "SELECT m.id AS media_id, {columns} \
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
    let columns = reference_columns();
    let sql = format!(
        "WITH refs AS ( \
             SELECT m.id AS media_id, {columns} \
             FROM media_attachment m \
             WHERE NOT m.remote AND m.created_at < now() - interval '24 hours' \
         ) \
         SELECT m.id FROM media_attachment m \
         JOIN refs r ON r.media_id = m.id \
         WHERE r.status_id IS NULL AND r.scheduled_id IS NULL \
           AND NOT r.avatar AND NOT r.header \
           AND NOT r.published_style AND NOT r.private_style \
           AND r.library_id IS NULL AND NOT r.asset_referenced \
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

/// Deletes expired `remote = true` attachment metadata rows that no live holder names.
///
/// These rows carry no local bytes or digests: they exist only while a status or other
/// holder refers to a peer-hosted attachment. Rows still attached to a live status survive;
/// rows left behind by a soft-deleted, replaced, or purged holder expire after the same
/// 24-hour grace window as local uploads.
///
/// # Errors
///
/// When the transaction or one of its statements fails.
pub async fn delete_expired_remote_orphans(pool: &PgPool) -> Result<u64, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let columns = reference_columns();
    let sql = format!(
        "WITH refs AS ( \
             SELECT m.id AS media_id, {columns} \
             FROM media_attachment m \
             WHERE m.remote AND m.created_at < now() - interval '24 hours' \
         ) \
         SELECT m.id FROM media_attachment m \
         JOIN refs r ON r.media_id = m.id \
         WHERE r.status_id IS NULL AND r.scheduled_id IS NULL \
           AND NOT r.avatar AND NOT r.header \
           AND NOT r.published_style AND NOT r.private_style \
           AND r.library_id IS NULL AND NOT r.asset_referenced \
         ORDER BY m.created_at ASC, m.id ASC \
         LIMIT 200 \
         FOR UPDATE OF m SKIP LOCKED"
    );
    let ids: Vec<String> = sqlx::query_scalar(&sql).fetch_all(&mut *tx).await?;
    if ids.is_empty() {
        tx.commit().await?;
        return Ok(0);
    }
    let deleted = sqlx::query("DELETE FROM media_attachment WHERE id = ANY($1)")
        .bind(&ids)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    tx.commit().await?;
    Ok(deleted)
}

/// Holder kinds recorded in `media_reference`.
pub const HOLDER_STATUS_EMOJI: &str = "status_emoji";
pub const HOLDER_STATUS_REACTION_EMOJI: &str = "status_reaction_emoji";
pub const HOLDER_ACCOUNT_EMOJI: &str = "account_emoji";
pub const HOLDER_ACCOUNT_ROLE_ICON: &str = "account_role_icon";
pub const HOLDER_ACCOUNT_DECORATION: &str = "account_decoration";
pub const HOLDER_LINK_PREVIEW_IMAGE: &str = "link_preview_image";
pub const HOLDER_CUSTOM_EMOJI: &str = "custom_emoji";
pub const HOLDER_STATUS_LINK_PREVIEW: &str = "status_link_preview";

/// Records one `(media_id, holder_kind, holder_id)` reference, ignoring duplicates.
pub async fn add_media_reference(
    pool: &PgPool,
    media_id: &str,
    holder_kind: &str,
    holder_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO media_reference (media_id, holder_kind, holder_id) \
         VALUES ($1, $2, $3) \
         ON CONFLICT (media_id, holder_kind, holder_id) DO NOTHING",
    )
    .bind(media_id)
    .bind(holder_kind)
    .bind(holder_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Replaces all `media_reference` rows owned by `(holder_kind, holder_id)`.
pub async fn replace_media_references(
    pool: &PgPool,
    holder_kind: &str,
    holder_id: &str,
    media_ids: &[String],
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    replace_media_references_conn(&mut tx, holder_kind, holder_id, media_ids).await?;
    tx.commit().await?;
    Ok(())
}

/// Replaces all `media_reference` rows owned by `(holder_kind, holder_id)` inside a
/// caller's transaction.
pub(crate) async fn replace_media_references_conn(
    conn: &mut PgConnection,
    holder_kind: &str,
    holder_id: &str,
    media_ids: &[String],
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM media_reference WHERE holder_kind = $1 AND holder_id = $2")
        .bind(holder_kind)
        .bind(holder_id)
        .execute(&mut *conn)
        .await?;
    if !media_ids.is_empty() {
        let mut unique: Vec<&str> = media_ids.iter().map(String::as_str).collect();
        unique.sort_unstable();
        unique.dedup();
        for media_id in unique {
            sqlx::query(
                "INSERT INTO media_reference (media_id, holder_kind, holder_id) \
                 VALUES ($1, $2, $3) \
                 ON CONFLICT (media_id, holder_kind, holder_id) DO NOTHING",
            )
            .bind(media_id)
            .bind(holder_kind)
            .bind(holder_id)
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}

/// Looks up an already-ingested local `media_attachment.id` for `remote_url`.
pub async fn federated_media_by_url(
    pool: &PgPool,
    remote_url: &str,
) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT f.media_id FROM federated_media_source f \
         JOIN media_attachment m ON m.id = f.media_id \
         WHERE f.remote_url = $1 AND NOT m.remote",
    )
    .bind(remote_url)
    .fetch_optional(pool)
    .await
}

/// Whether `url` is referenced by a live row in the database.
///
/// This is the allowlist behind the web shell's `/public-api/image` proxy: only a remote
/// URL the instance already stores for an account picture, emoji, attachment, banner, or
/// link preview may be fetched on a reader's behalf. The comparison is exact against each
/// stored source; nothing is fetched or rewritten here.
///
/// Soft-deleted statuses and accounts do not keep their profile/emoji/preview references
/// live, while `media_attachment` (`meta.url`) and `federated_media_source` rows stay
/// authoritative for the media lifecycle until the prune workers sweep them.
///
/// # Errors
///
/// When the lookup fails.
pub async fn url_referenced(pool: &PgPool, url: &str) -> Result<bool, sqlx::Error> {
    let (reaction_host, reaction_name) = misskey_derived_emoji_url(url)
        .map_or((None, None), |(host, name)| (Some(host), Some(name)));
    let content_pattern = reaction_name
        .as_deref()
        .map(|name| format!("%:{}:%", escape_like(name)));
    sqlx::query_scalar(
        "SELECT EXISTS ( \
             SELECT 1 FROM federated_media_source f WHERE f.remote_url = $1 \
             UNION ALL \
             SELECT 1 FROM media_attachment m WHERE m.meta->>'url' = $1 \
             UNION ALL \
             SELECT 1 FROM custom_emoji ce WHERE ce.url = $1 \
             UNION ALL \
             SELECT 1 FROM status_emoji se \
               JOIN status s ON s.id = se.status_id AND s.deleted_at IS NULL \
              WHERE se.url = $1 \
             UNION ALL \
             SELECT 1 FROM account a \
              WHERE a.deleted_at IS NULL \
                AND (a.avatar_url = $1 OR a.header_url = $1 \
                     OR a.emojis @> jsonb_build_array(jsonb_build_object('url', $1::text)) \
                     OR a.emojis @> jsonb_build_array(jsonb_build_object('static_url', $1::text)) \
                     OR a.roles @> jsonb_build_array(jsonb_build_object('icon_url', $1::text)) \
                     OR a.avatar_decorations @> jsonb_build_array(jsonb_build_object('url', $1::text))) \
             UNION ALL \
             SELECT 1 FROM status s \
              WHERE s.deleted_at IS NULL \
                AND s.remote_reaction_emojis <> '{}'::jsonb \
                AND EXISTS ( \
                    SELECT 1 FROM jsonb_each_text( \
                        CASE WHEN jsonb_typeof(s.remote_reaction_emojis) = 'object' \
                             THEN s.remote_reaction_emojis ELSE '{}'::jsonb END \
                    ) e WHERE e.value = $1 \
                ) \
             UNION ALL \
             SELECT 1 FROM status s \
              WHERE $2::text IS NOT NULL AND $3::text IS NOT NULL \
                AND s.deleted_at IS NULL \
                AND ( \
                    s.remote_reactions ? (':' || $3 || '@' || $2 || ':') \
                    OR (s.remote_reactions ? (':' || $3 || '@.:') \
                        AND EXISTS (SELECT 1 FROM account a \
                                     WHERE a.id = s.account_id AND a.domain = $2)) \
                ) \
             UNION ALL \
             SELECT 1 FROM status s \
               JOIN account owner ON owner.id = s.account_id \
              WHERE $2::text IS NOT NULL AND $4::text IS NOT NULL \
                AND s.deleted_at IS NULL \
                AND owner.deleted_at IS NULL \
                AND owner.domain = $2 \
                AND (s.content LIKE $4 ESCAPE '\\' \
                     OR s.spoiler_text LIKE $4 ESCAPE '\\') \
             UNION ALL \
             SELECT 1 FROM status_link_preview slp \
               JOIN status s ON s.id = slp.status_id AND s.deleted_at IS NULL \
              WHERE slp.card->>'image' = $1 OR slp.card->>'favicon' = $1 \
             UNION ALL \
             SELECT 1 FROM link_preview_url lpu \
              WHERE lpu.card->>'image' = $1 OR lpu.card->>'favicon' = $1 \
             UNION ALL \
             SELECT 1 FROM account_style_public sp \
               JOIN account a ON a.id = sp.account_id AND a.deleted_at IS NULL \
              WHERE sp.regions @> jsonb_build_object('top', jsonb_build_object('slots', jsonb_build_array(jsonb_build_object('url', $1::text)))) \
                 OR sp.regions @> jsonb_build_object('left', jsonb_build_object('slots', jsonb_build_array(jsonb_build_object('url', $1::text)))) \
                 OR sp.regions @> jsonb_build_object('right', jsonb_build_object('slots', jsonb_build_array(jsonb_build_object('url', $1::text)))) \
         )",
    )
    .bind(url)
    .bind(reaction_host)
    .bind(reaction_name)
    .bind(content_pattern)
    .fetch_one(pool)
    .await
}

/// Escapes `LIKE` metacharacters in a derived emoji name so a literal `_` cannot act as
/// a wildcard when matching the status text with the trigram index.
fn escape_like(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        if matches!(ch, '%' | '_' | '\\') {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    escaped
}

/// The host and emoji name of a Misskey local emoji URL
/// (`https://{host}/emoji/{name}.webp`).
///
/// Misskey local custom emoji declared only by shortcode render through this origin's
/// image proxy when the peer publishes no explicit emoji URL. Both reaction keys stored
/// on the status and a `:{name}:` token in a live status authored by that host can prove
/// the derived URL is referenced.
fn misskey_derived_emoji_url(url: &str) -> Option<(String, String)> {
    let rest = url.strip_prefix("https://")?;
    if rest.contains(['?', '#']) {
        return None;
    }
    let (host, path) = rest.split_once('/')?;
    if host.is_empty()
        || host.contains(['@', ':'])
        || !host
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_'))
    {
        return None;
    }
    let name = path.strip_prefix("emoji/")?.strip_suffix(".webp")?;
    let safe = !name.is_empty()
        && name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '+'));
    safe.then(|| (host.to_ascii_lowercase(), name.to_owned()))
}

/// Deletes `media_reference` rows whose holder is no longer live so a single pruning pass
/// can immediately release the underlying `media_attachment`, `federated_media_source`
/// (`ON DELETE CASCADE`), and unreferenced disk blobs.
///
/// Custom emoji references are validated against the live `custom_emoji` row (keyed by the
/// canonical `host:shortcode` holder id), and link preview references are validated against
/// either the live URL cache or a live status card whose `image`/`favicon` still names the
/// media row.
pub async fn prune_dangling_references(pool: &PgPool) -> Result<u64, sqlx::Error> {
    let lpu_card = card_references_media("lpu", "mr.media_id");
    let slp_card = card_references_media("slp", "mr.media_id");
    let sql = format!(
        "DELETE FROM media_reference mr \
         WHERE (mr.holder_kind IN ('status_emoji', 'status_reaction_emoji') \
                AND NOT EXISTS (SELECT 1 FROM status s \
                                 WHERE s.id = mr.holder_id AND s.deleted_at IS NULL)) \
            OR (mr.holder_kind IN ('account_emoji', 'account_role_icon', 'account_decoration') \
                AND NOT EXISTS (SELECT 1 FROM account a \
                                 WHERE a.id = mr.holder_id AND a.deleted_at IS NULL)) \
            OR (mr.holder_kind = 'link_preview_image' \
                AND NOT (EXISTS (SELECT 1 FROM link_preview_url lpu \
                                  WHERE lpu.url = mr.holder_id AND {lpu_card}) \
                         OR EXISTS (SELECT 1 FROM status_link_preview slp \
                                     JOIN status s ON s.id = slp.status_id AND s.deleted_at IS NULL \
                                    WHERE slp.url = mr.holder_id AND {slp_card}))) \
            OR (mr.holder_kind = 'custom_emoji' \
                AND NOT EXISTS (SELECT 1 FROM custom_emoji ce \
                                 WHERE ce.host || ':' || ce.shortcode = mr.holder_id \
                                   AND ce.media_id = mr.media_id)) \
            OR (mr.holder_kind = 'status_link_preview' \
                AND NOT EXISTS (SELECT 1 FROM status_link_preview slp \
                                 JOIN status s ON s.id = slp.status_id AND s.deleted_at IS NULL \
                                WHERE slp.status_id = mr.holder_id AND {slp_card})) \
            OR mr.holder_kind NOT IN ( \
                'status_emoji', 'status_reaction_emoji', 'account_emoji', \
                'account_role_icon', 'account_decoration', 'link_preview_image', \
                'custom_emoji', 'status_link_preview')",
    );
    let result = sqlx::query(&sql).execute(pool).await?;
    Ok(result.rows_affected())
}

/// Records the canonical `remote_url -> media_id` mapping.
pub async fn record_federated_media_source(
    pool: &PgPool,
    remote_url: &str,
    media_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO federated_media_source (remote_url, media_id) \
         VALUES ($1, $2) \
         ON CONFLICT (remote_url) DO UPDATE SET media_id = EXCLUDED.media_id",
    )
    .bind(remote_url)
    .bind(media_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// A media id owned by an account that another live holder still names.
///
/// Account-scoped holders belonging to the purged account are deliberately excluded: a
/// deleted author's own profile and posts must not keep their uploads alive, but shared
/// federated assets used by another account's live status, emoji, or preview must survive.
fn external_reference_clause() -> String {
    let live_card = card_references_media("slp", "m.id");
    let lpu_media_card = card_references_media("lpu", "m.id");
    let url_card = card_references_media("lpu", "mr.media_id");
    let status_card = card_references_media("slp", "mr.media_id");
    format!(
        "EXISTS (SELECT 1 FROM status s \
                  WHERE s.id = m.status_id AND s.deleted_at IS NULL AND s.account_id <> $1) \
         OR EXISTS (SELECT 1 FROM scheduled_status sch \
                    WHERE sch.account_id <> $1 AND EXISTS ( \
                      SELECT 1 FROM jsonb_array_elements_text( \
                        COALESCE(sch.params -> 'media_ids', '[]'::jsonb) \
                      ) AS entry(value) \
                      WHERE entry.value = m.id \
                    )) \
         OR EXISTS (SELECT 1 FROM account a \
                    WHERE a.id <> $1 \
                      AND (split_part(a.avatar_ref, '/', 1) = m.id \
                           OR split_part(a.header_ref, '/', 1) = m.id)) \
         OR EXISTS (SELECT 1 FROM account_style_public sp \
                    WHERE sp.account_id <> $1 AND EXISTS ( \
                      SELECT 1 FROM jsonb_array_elements( \
                        COALESCE(sp.regions -> 'top' -> 'slots', '[]'::jsonb) \
                        || COALESCE(sp.regions -> 'left' -> 'slots', '[]'::jsonb) \
                        || COALESCE(sp.regions -> 'right' -> 'slots', '[]'::jsonb) \
                      ) AS slot(value) \
                      WHERE slot.value ->> 'media_id' = m.id \
                    )) \
         OR EXISTS (SELECT 1 FROM account a \
                    WHERE a.id <> $1 AND EXISTS ( \
                      SELECT 1 FROM jsonb_path_query(a.client_metadata, '$.**.media_id') AS entry(value) \
                      WHERE entry.value = to_jsonb(m.id) \
                    )) \
         OR EXISTS (SELECT 1 FROM custom_emoji ce \
                    WHERE ce.media_id = m.id \
                      AND (ce.owner_account_id IS NULL OR ce.owner_account_id <> $1)) \
         OR EXISTS (SELECT 1 FROM status_link_preview slp \
                     JOIN status s ON s.id = slp.status_id AND s.deleted_at IS NULL \
                    WHERE s.account_id <> $1 AND {live_card}) \
         OR EXISTS (SELECT 1 FROM link_preview_url lpu WHERE {lpu_media_card}) \
         OR EXISTS (SELECT 1 FROM media_reference mr \
                    WHERE mr.media_id = m.id AND (( \
                      mr.holder_kind IN ('status_emoji', 'status_reaction_emoji') \
                      AND EXISTS (SELECT 1 FROM status s \
                                   WHERE s.id = mr.holder_id AND s.deleted_at IS NULL \
                                     AND s.account_id <> $1)) \
                      OR (mr.holder_kind IN ('account_emoji', 'account_role_icon', 'account_decoration') \
                          AND EXISTS (SELECT 1 FROM account a \
                                       WHERE a.id = mr.holder_id AND a.deleted_at IS NULL \
                                         AND a.id <> $1)) \
                      OR (mr.holder_kind = 'link_preview_image' \
                          AND (EXISTS (SELECT 1 FROM link_preview_url lpu \
                                        WHERE lpu.url = mr.holder_id AND {url_card}) \
                               OR EXISTS (SELECT 1 FROM status_link_preview slp \
                                           JOIN status s ON s.id = slp.status_id \
                                             AND s.deleted_at IS NULL AND s.account_id <> $1 \
                                          WHERE slp.url = mr.holder_id AND {status_card}))) \
                      OR (mr.holder_kind = 'custom_emoji' \
                          AND EXISTS (SELECT 1 FROM custom_emoji ce \
                                       WHERE ce.host || ':' || ce.shortcode = mr.holder_id \
                                         AND ce.media_id = mr.media_id \
                                         AND (ce.owner_account_id IS NULL \
                                              OR ce.owner_account_id <> $1))) \
                      OR (mr.holder_kind = 'status_link_preview' \
                          AND EXISTS (SELECT 1 FROM status_link_preview slp \
                                       JOIN status s ON s.id = slp.status_id \
                                         AND s.deleted_at IS NULL AND s.account_id <> $1 \
                                      WHERE slp.status_id = mr.holder_id AND {status_card}))))"
    )
}

/// System owner used only when a purged account owns shared media and no other live local
/// account exists to take it over. The sentinel is hidden from lookups/search and never
/// selected by `purge_due`.
const MEDIA_SYSTEM_OWNER_ID: &str = "00000000000000000000000000";

async fn fallback_media_owner(
    conn: &mut PgConnection,
    excluded_account_id: &str,
) -> Result<String, sqlx::Error> {
    let existing: Option<String> = sqlx::query_scalar(
        "SELECT id FROM account \
          WHERE local AND deleted_at IS NULL AND id <> $1 \
          ORDER BY created_at ASC, id ASC LIMIT 1",
    )
    .bind(excluded_account_id)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(id) = existing {
        return Ok(id);
    }
    sqlx::query(
        "INSERT INTO account \
             (id, username, display_name, note, local, deleted_at, suspended_at, approved) \
         VALUES ($1, $2, '', '', true, now(), now(), true) \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(MEDIA_SYSTEM_OWNER_ID)
    .bind(format!("__nodus_media_{MEDIA_SYSTEM_OWNER_ID}"))
    .execute(&mut *conn)
    .await?;
    Ok(MEDIA_SYSTEM_OWNER_ID.to_owned())
}

/// Detaches or deletes media owned by an account that is being erased.
///
/// Media still named by another live holder (another account's status, emoji, profile, or
/// preview, or a shared global custom emoji / URL preview cache) is reassigned to a surviving
/// owner before the account's own rows are deleted. This prevents `ON DELETE CASCADE` on
/// `media_attachment.account_id` from wiping shared federated assets. Returns the number of
/// unshared rows deleted.
pub(crate) async fn purge_account_media(
    conn: &mut PgConnection,
    account_id: &str,
) -> Result<u64, sqlx::Error> {
    let clause = external_reference_clause();
    let sql = format!(
        "SELECT m.id FROM media_attachment m \
          WHERE m.account_id = $1 AND ({clause}) \
          FOR UPDATE OF m"
    );
    let shared: Vec<String> = sqlx::query_scalar(&sql)
        .bind(account_id)
        .fetch_all(&mut *conn)
        .await?;
    if !shared.is_empty() {
        let owner = fallback_media_owner(&mut *conn, account_id).await?;
        sqlx::query(
            "UPDATE library SET cover_media_id = NULL \
              WHERE account_id = $1 AND cover_media_id = ANY($2)",
        )
        .bind(account_id)
        .bind(&shared)
        .execute(&mut *conn)
        .await?;
        sqlx::query("UPDATE media_attachment SET account_id = $2 WHERE id = ANY($1)")
            .bind(&shared)
            .bind(&owner)
            .execute(&mut *conn)
            .await?;
    }
    let deleted = sqlx::query("DELETE FROM media_attachment WHERE account_id = $1")
        .bind(account_id)
        .execute(&mut *conn)
        .await?
        .rows_affected();
    Ok(deleted)
}
