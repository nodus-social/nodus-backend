//! Background federation, blurhash, and dimension enrichment for media attachments,
//! account assets, custom emojis, status emojis, and link preview images.
//!
//! Remote attachments arrive as `remote = true` metadata rows. This worker fetches their
//! bytes into `<NODUS_MEDIA_DIR>/<digest>`, promotes them to `remote = false`, computes
//! color BlurHash placeholders and dimensions, and records `media_reference` rows across
//! all surfaces.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde::Serialize;
use serde_json::Value;
use tokio::sync::Semaphore;

use nodus_server_core::id::Id;
use nodus_server_store::accounts::{self, AccountRow};
use nodus_server_store::collections;
use nodus_server_store::media::{self, MediaRow, HOLDER_CUSTOM_EMOJI};

use crate::federated_media;
use crate::state::AppState;

const CONCURRENCY_LIMIT: usize = 3;
const RECOMPUTE_CONCURRENCY: usize = 4;
const RECOMPUTE_BATCH: i64 = 50;
const RECOMPUTE_REMOTE_SPACING: Duration = Duration::from_millis(100);
const STARTUP_DELAY: Duration = Duration::from_secs(15);
const SWEEP_INTERVAL: Duration = Duration::from_secs(15);
const SWEEP_BATCH: i64 = 16;
const FETCH_SPACING: Duration = Duration::from_millis(250);

static SEMAPHORE: OnceLock<Semaphore> = OnceLock::new();

fn semaphore() -> &'static Semaphore {
    SEMAPHORE.get_or_init(|| Semaphore::new(CONCURRENCY_LIMIT))
}

/// Summary counts returned by [`recompute_all`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct RecomputeReport {
    pub media_scanned: u64,
    pub media_federated: u64,
    pub media_updated: u64,
    pub media_failed: u64,
    pub media_skipped: u64,
    pub accounts_scanned: u64,
    pub accounts_updated: u64,
    pub accounts_failed: u64,
    pub statuses_scanned: u64,
    pub custom_emojis_scanned: u64,
    pub custom_emojis_federated: u64,
    pub link_previews_scanned: u64,
    pub link_previews_updated: u64,
}

/// Whether a media row is eligible for background federation / preview enrichment.
pub(crate) fn needs_preview(row: &MediaRow) -> bool {
    row.remote
        && row
            .remote_url
            .as_deref()
            .is_some_and(|url| !url.trim().is_empty())
        && row.quarantine_state != "quarantined"
        && (row.content_type.starts_with("image/")
            || row.content_type.starts_with("video/")
            || row.content_type.starts_with("audio/"))
}

pub(crate) async fn compute_preview(
    content_type: &str,
    bytes: Vec<u8>,
) -> Option<nodus_server_media::Preview> {
    if content_type.starts_with("image/") {
        let (bytes, result) = tokio::task::spawn_blocking(move || {
            let result = nodus_server_media::blurhash(&bytes);
            (bytes, result)
        })
        .await
        .ok()?;
        if let Ok(preview) = result {
            return Some(preview);
        }
        // Fall back to ffmpeg for formats the `image` crate cannot decode (e.g. AVIF).
        return compute_via_ffmpeg(&bytes).await;
    }
    if content_type.starts_with("video/") {
        return compute_via_ffmpeg(&bytes).await;
    }
    None
}

async fn compute_via_ffmpeg(bytes: &[u8]) -> Option<nodus_server_media::Preview> {
    let tmp = std::env::temp_dir().join(format!("nodus-preview-{}", Id::new()));
    if let Err(error) = tokio::fs::write(&tmp, bytes).await {
        let _ = tokio::fs::remove_file(&tmp).await;
        tracing::debug!(%error, path = %tmp.display(), "could not write temp file for preview");
        return None;
    }
    let result = nodus_server_media::process::video_thumbnail_preview(&tmp).await;
    let _ = tokio::fs::remove_file(&tmp).await;
    match result {
        Ok(preview) => Some(preview),
        Err(error) => {
            tracing::debug!(%error, "ffmpeg preview extraction failed");
            None
        }
    }
}

async fn enrich_row(state: &AppState, row: &MediaRow) {
    if !needs_preview(row) {
        return;
    }
    if !federated_media::federate_attachment_row(state, row).await {
        tracing::warn!(
            media = %row.id,
            status = ?row.status_id,
            url = row.remote_url.as_deref().unwrap_or_default(),
            content_type = %row.content_type,
            "background federated media fetch failed"
        );
    }
}

/// Schedules a non-blocking background task to federate and enrich any remote attachments
/// on `status_id`.
pub(crate) fn enqueue_status(state: AppState, status_id: String, domain: Option<String>) {
    tokio::spawn(async move {
        let Ok(_permit) = semaphore().acquire().await else {
            return;
        };
        let pool = state.store().pool();
        if let Some(domain) = domain.as_deref() {
            if nodus_server_store::pauses::in_force(pool, domain)
                .await
                .unwrap_or(false)
            {
                tracing::debug!(
                    status = %status_id,
                    %domain,
                    "skipping preview enrichment for paused domain"
                );
                return;
            }
        }
        let rows = match media::by_status(pool, &status_id).await {
            Ok(rows) => rows,
            Err(error) => {
                tracing::debug!(
                    status = %status_id,
                    %error,
                    "could not load attachments for preview enrichment"
                );
                return;
            }
        };
        for row in rows {
            if !needs_preview(&row) {
                continue;
            }
            if let Err(error) = media::mark_preview_attempted(pool, &row.id).await {
                tracing::debug!(media = %row.id, %error, "could not mark preview attempted");
            }
            enrich_row(&state, &row).await;
        }
    });
}

/// Federates all remaining remote media and recomputes BlurHash placeholders and
/// `media_reference` records across attachments, accounts, statuses, custom emojis, and
/// link previews.
#[allow(clippy::too_many_lines)]
pub async fn recompute_all(state: &AppState) -> RecomputeReport {
    let mut report = RecomputeReport::default();
    let pool = state.store().pool();
    let sem = Arc::new(Semaphore::new(RECOMPUTE_CONCURRENCY));
    let media_root = crate::media::storage_dir();

    // 1. Media attachments (federate remote rows + recompute BlurHash for all rows)
    let mut after_media: Option<String> = None;
    loop {
        let rows =
            match media::list_for_blurhash_recompute(pool, after_media.as_deref(), RECOMPUTE_BATCH)
                .await
            {
                Ok(rows) => rows,
                Err(error) => {
                    tracing::warn!(%error, "could not list media rows for blurhash recompute");
                    break;
                }
            };
        if rows.is_empty() {
            break;
        }
        after_media = rows.last().map(|row| row.id.clone());
        let mut tasks = tokio::task::JoinSet::new();
        for row in rows {
            report.media_scanned += 1;
            let state = state.clone();
            let sem = Arc::clone(&sem);
            let media_root = media_root.clone();
            tasks.spawn(async move {
                let Ok(_permit) = sem.acquire().await else {
                    return MediaRecomputeOutcome::Skipped;
                };
                recompute_media_row(&state, &media_root, &row).await
            });
        }
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(MediaRecomputeOutcome::Federated) => {
                    report.media_federated += 1;
                    report.media_updated += 1;
                }
                Ok(MediaRecomputeOutcome::Updated) => report.media_updated += 1,
                Ok(MediaRecomputeOutcome::Failed) => report.media_failed += 1,
                Ok(MediaRecomputeOutcome::Skipped) | Err(_) => report.media_skipped += 1,
            }
        }
    }

    // 2. Accounts (federate avatars/headers/emojis/roles/decorations + blurhashes)
    let mut after_account: Option<String> = None;
    loop {
        let rows = match accounts::list_for_blurhash_recompute(
            pool,
            after_account.as_deref(),
            RECOMPUTE_BATCH,
        )
        .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error, "could not list accounts for blurhash recompute");
                break;
            }
        };
        if rows.is_empty() {
            break;
        }
        after_account = rows.last().map(|row| row.id.clone());
        let mut tasks = tokio::task::JoinSet::new();
        for row in rows {
            report.accounts_scanned += 1;
            let state = state.clone();
            let sem = Arc::clone(&sem);
            let media_root = media_root.clone();
            tasks.spawn(async move {
                let Ok(_permit) = sem.acquire().await else {
                    return AccountRecomputeOutcome::Skipped;
                };
                recompute_account_row(&state, &media_root, &row).await
            });
        }
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(AccountRecomputeOutcome::Updated) => report.accounts_updated += 1,
                Ok(AccountRecomputeOutcome::Failed) => report.accounts_failed += 1,
                Ok(AccountRecomputeOutcome::Skipped) | Err(_) => {}
            }
        }
    }

    // 3. Custom emojis (federate external URLs and attach media_id + media_reference)
    let mut emoji_offset: i64 = 0;
    loop {
        let rows = match collections::list_custom_emojis_for_federation(
            pool,
            RECOMPUTE_BATCH,
            emoji_offset,
        )
        .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error, "could not list custom_emoji rows for federation");
                break;
            }
        };
        if rows.is_empty() {
            break;
        }
        emoji_offset += i64::try_from(rows.len()).unwrap_or(0);
        let fallback_owner: Option<String> = sqlx::query_scalar(
            "SELECT id FROM account WHERE local AND deleted_at IS NULL ORDER BY created_at ASC LIMIT 1",
        )
        .fetch_optional(pool)
        .await
        .ok()
        .flatten();
        for row in rows {
            report.custom_emojis_scanned += 1;
            let Some(owner_id) = row
                .owner_account_id
                .as_deref()
                .or(fallback_owner.as_deref())
            else {
                continue;
            };
            if let Some(media_id) = federated_media::ingest_url(
                state,
                owner_id,
                &row.url,
                federated_media::ASSET_MAX_BYTES,
            )
            .await
            {
                let local_url = state.instance().url(&format!("/media/{media_id}"));
                let _ = collections::set_custom_emoji_media(
                    pool,
                    &row.shortcode,
                    &row.host,
                    &local_url,
                    &media_id,
                )
                .await;
                let holder = format!("{}:{}", row.host, row.shortcode);
                let _ =
                    media::add_media_reference(pool, &media_id, HOLDER_CUSTOM_EMOJI, &holder).await;
                report.custom_emojis_federated += 1;
                if row.url != local_url {
                    tokio::time::sleep(RECOMPUTE_REMOTE_SPACING).await;
                }
            }
        }
    }

    // 4. Status emojis, remote reaction emojis, and local `:shortcode:` references
    let mut after_status: Option<String> = None;
    loop {
        let rows: Vec<(String, String, bool, String, String)> = match sqlx::query_as(
            "SELECT id, account_id, local, content, spoiler_text FROM status \
             WHERE deleted_at IS NULL \
               AND ($1::text IS NULL OR id > $1) \
               AND (EXISTS (SELECT 1 FROM status_emoji se WHERE se.status_id = status.id) \
                    OR (remote_reaction_emojis IS NOT NULL AND remote_reaction_emojis <> '{}'::jsonb) \
                    OR (local AND (content LIKE '%:%' OR spoiler_text LIKE '%:%'))) \
             ORDER BY id ASC \
             LIMIT $2",
        )
        .bind(after_status.as_deref())
        .bind(RECOMPUTE_BATCH)
        .fetch_all(pool)
        .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error, "could not list statuses for emoji reference backfill");
                break;
            }
        };
        if rows.is_empty() {
            break;
        }
        after_status = rows.last().map(|(id, _, _, _, _)| id.clone());
        for (status_id, account_id, local, content, spoiler_text) in rows {
            report.statuses_scanned += 1;
            if local {
                federated_media::record_local_status_emoji_refs(
                    state,
                    &account_id,
                    &status_id,
                    &[&content, &spoiler_text],
                )
                .await;
            } else {
                federated_media::federate_status_emoji_urls(state, &account_id, &status_id).await;
            }
        }
    }

    // 5. Link preview images & favicons
    let fallback_owner: Option<String> = sqlx::query_scalar(
        "SELECT id FROM account WHERE local AND deleted_at IS NULL ORDER BY created_at ASC LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();
    if let Some(owner_id) = fallback_owner {
        let mut after_url: Option<String> = None;
        loop {
            let rows: Vec<(String, Value)> = match sqlx::query_as(
                "SELECT url, card FROM link_preview_url \
                 WHERE ($1::text IS NULL OR url > $1) \
                   AND (card ? 'image' OR card ? 'favicon') \
                 ORDER BY url ASC \
                 LIMIT $2",
            )
            .bind(after_url.as_deref())
            .bind(RECOMPUTE_BATCH)
            .fetch_all(pool)
            .await
            {
                Ok(rows) => rows,
                Err(error) => {
                    tracing::warn!(%error, "could not list link_preview_url rows for federation");
                    break;
                }
            };
            if rows.is_empty() {
                break;
            }
            after_url = rows.last().map(|(url, _)| url.clone());
            for (url, mut card) in rows {
                report.link_previews_scanned += 1;
                if federated_media::federate_preview_image_fields(state, &owner_id, &url, &mut card)
                    .await
                {
                    let _ = sqlx::query("UPDATE link_preview_url SET card = $2 WHERE url = $1")
                        .bind(&url)
                        .bind(&card)
                        .execute(pool)
                        .await;
                    let _ = sqlx::query("UPDATE status_link_preview SET card = $2 WHERE url = $1")
                        .bind(&url)
                        .bind(&card)
                        .execute(pool)
                        .await;
                    report.link_previews_updated += 1;
                    tokio::time::sleep(RECOMPUTE_REMOTE_SPACING).await;
                }
            }
        }
    }

    report
}

enum MediaRecomputeOutcome {
    Federated,
    Updated,
    Failed,
    Skipped,
}

enum AccountRecomputeOutcome {
    Updated,
    Failed,
    Skipped,
}

async fn recompute_media_row(
    state: &AppState,
    media_root: &std::path::Path,
    row: &MediaRow,
) -> MediaRecomputeOutcome {
    if row.remote {
        if federated_media::federate_attachment_row(state, row).await {
            tokio::time::sleep(RECOMPUTE_REMOTE_SPACING).await;
            return MediaRecomputeOutcome::Federated;
        }
        return MediaRecomputeOutcome::Failed;
    }

    if !crate::media::is_digest(&row.digest) {
        return MediaRecomputeOutcome::Skipped;
    }
    let bytes = match tokio::fs::read(media_root.join(&row.digest)).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return MediaRecomputeOutcome::Skipped;
        }
        Err(error) => {
            tracing::debug!(media = %row.id, %error, "could not read local media for blurhash");
            return MediaRecomputeOutcome::Failed;
        }
    };

    let Some(preview) = compute_preview(&row.content_type, bytes).await else {
        return MediaRecomputeOutcome::Failed;
    };
    match media::overwrite_preview(
        state.store().pool(),
        &row.id,
        &preview.blurhash,
        i32::try_from(preview.width).ok(),
        i32::try_from(preview.height).ok(),
    )
    .await
    {
        Ok(_) => MediaRecomputeOutcome::Updated,
        Err(error) => {
            tracing::debug!(media = %row.id, %error, "could not overwrite media blurhash");
            MediaRecomputeOutcome::Failed
        }
    }
}

async fn recompute_local_picture_blurhash(
    state: &AppState,
    media_root: &std::path::Path,
    local_ref: Option<&str>,
) -> Option<String> {
    let reference = local_ref?;
    let id = reference.split('/').next()?;
    if id.parse::<Id>().is_err() {
        return None;
    }
    let media_row = media::by_id(state.store().pool(), id).await.ok()??;
    if !crate::media::is_digest(&media_row.digest) {
        return None;
    }
    let bytes = tokio::fs::read(media_root.join(&media_row.digest))
        .await
        .ok()?;
    compute_preview("image/png", bytes)
        .await
        .map(|preview| preview.blurhash)
}

async fn recompute_account_row(
    state: &AppState,
    media_root: &std::path::Path,
    row: &AccountRow,
) -> AccountRecomputeOutcome {
    let pool = state.store().pool();
    let mut emojis = row.emojis.clone();
    let mut roles = row.roles.clone();
    let mut decorations = row.avatar_decorations.clone();
    let assets = federated_media::federate_account_assets(
        state,
        &row.id,
        row.avatar_url.as_deref(),
        row.header_url.as_deref(),
        &mut emojis,
        &mut roles,
        &mut decorations,
    )
    .await;

    let mut avatar_blurhash = assets.avatar_blurhash;
    if avatar_blurhash.is_none() {
        let local_ref = assets.avatar_ref.as_deref().or(row.avatar_ref.as_deref());
        avatar_blurhash = recompute_local_picture_blurhash(state, media_root, local_ref).await;
    }
    let mut banner_blurhash = assets.banner_blurhash;
    if banner_blurhash.is_none() {
        let local_ref = assets.header_ref.as_deref().or(row.header_ref.as_deref());
        banner_blurhash = recompute_local_picture_blurhash(state, media_root, local_ref).await;
    }

    let mut updated = false;
    if assets.avatar_ref.is_some()
        || assets.header_ref.is_some()
        || avatar_blurhash.is_some()
        || banner_blurhash.is_some()
    {
        match accounts::set_profile_refs(
            pool,
            &row.id,
            assets.avatar_ref.as_deref(),
            assets.header_ref.as_deref(),
            avatar_blurhash.as_deref(),
            banner_blurhash.as_deref(),
        )
        .await
        {
            Ok(true) => updated = true,
            Ok(false) => {}
            Err(error) => {
                tracing::debug!(account = %row.id, %error, "could not update account profile refs");
                return AccountRecomputeOutcome::Failed;
            }
        }
    }
    if assets.changed_json {
        if let Some(uri) = row.uri.as_deref() {
            let _ = accounts::set_emojis(pool, uri, &emojis).await;
            let _ = accounts::set_roles(pool, uri, &roles).await;
            let _ = accounts::set_avatar_decorations(pool, uri, &decorations).await;
            updated = true;
        }
    }
    if updated {
        AccountRecomputeOutcome::Updated
    } else {
        AccountRecomputeOutcome::Skipped
    }
}

/// Periodically claims pending remote attachments and federates them with gentle spacing
/// so remote CDNs are never overwhelmed.
pub(crate) async fn run(state: AppState) {
    tokio::time::sleep(STARTUP_DELAY).await;
    let mut interval = tokio::time::interval(SWEEP_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let rows =
            match media::claim_pending_remote_previews(state.store().pool(), SWEEP_BATCH).await {
                Ok(rows) => rows,
                Err(error) => {
                    tracing::debug!(%error, "could not claim pending remote media previews");
                    continue;
                }
            };
        for (index, row) in rows.into_iter().enumerate() {
            if index > 0 {
                tokio::time::sleep(FETCH_SPACING).await;
            }
            let Ok(_permit) = semaphore().acquire().await else {
                return;
            };
            enrich_row(&state, &row).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use chrono::Utc;

    use super::*;

    fn sample_row() -> MediaRow {
        MediaRow {
            id: "01J00000000000000000000000".to_owned(),
            account_id: "01J00000000000000000000001".to_owned(),
            status_id: Some("01J00000000000000000000002".to_owned()),
            digest: "remote:test:0".to_owned(),
            content_type: "image/png".to_owned(),
            size: 0,
            width: None,
            height: None,
            blurhash: None,
            description: String::new(),
            sensitive: false,
            lossless: false,
            processing_state: "ready".to_owned(),
            processing_progress: 100,
            processing_error: None,
            original_pruned: false,
            remote: true,
            remote_url: Some("https://cdn.example/pic.png".to_owned()),
            content_hash: None,
            perceptual_hash: None,
            quarantine_state: "none".to_owned(),
            quarantine_set: None,
            created_at: Utc::now(),
        }
    }

    #[test]
    fn needs_preview_filters_ineligible_rows() {
        let base = sample_row();
        assert!(needs_preview(&base));

        let mut video = base.clone();
        video.content_type = "video/mp4".to_owned();
        assert!(needs_preview(&video));

        let mut audio = base.clone();
        audio.content_type = "audio/mpeg".to_owned();
        assert!(needs_preview(&audio));

        // Remote attachments with peer blurhash/dimensions still need local federation!
        let mut with_meta = base.clone();
        with_meta.blurhash = Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj".to_owned());
        with_meta.width = Some(640);
        with_meta.height = Some(480);
        assert!(needs_preview(&with_meta));

        let mut local = base.clone();
        local.remote = false;
        assert!(!needs_preview(&local));

        let mut no_url = base.clone();
        no_url.remote_url = None;
        assert!(!needs_preview(&no_url));

        let mut empty_url = base.clone();
        empty_url.remote_url = Some(String::new());
        assert!(!needs_preview(&empty_url));

        let mut blank_url = base.clone();
        blank_url.remote_url = Some("   ".to_owned());
        assert!(!needs_preview(&blank_url));

        let mut quarantined = base.clone();
        quarantined.quarantine_state = "quarantined".to_owned();
        assert!(!needs_preview(&quarantined));

        let mut other = base;
        other.content_type = "application/pdf".to_owned();
        assert!(!needs_preview(&other));
    }

    #[tokio::test]
    async fn compute_preview_builds_blurhash_for_synthetic_png() {
        let image = image::RgbaImage::from_pixel(16, 8, image::Rgba([40, 120, 220, 255]));
        let mut png = Cursor::new(Vec::new());
        image::DynamicImage::ImageRgba8(image)
            .write_to(&mut png, image::ImageFormat::Png)
            .expect("encode png");
        let preview = compute_preview("image/png", png.into_inner())
            .await
            .expect("compute_preview");
        assert!((4..=120).contains(&preview.blurhash.len()));
        assert_eq!((preview.width, preview.height), (16, 8));
    }
}
