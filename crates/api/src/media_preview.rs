//! Background blurhash and dimension enrichment for remote media attachments.
//!
//! Peers do not always include `blurhash`, `width`, or `height` on federated images and
//! videos. When an attachment arrives or refreshes without them, this module fetches the
//! bytes in memory (capped and respecting domain pauses), computes a placeholder and
//! dimensions, and writes only the missing fields back to Postgres.

use std::sync::OnceLock;
use std::time::Duration;

use tokio::sync::Semaphore;

use nodus_server_core::id::Id;
use nodus_server_store::media::{self, MediaRow};

use crate::state::AppState;

const IMAGE_MAX_BYTES: usize = 8 * 1024 * 1024;
const IMAGE_TIMEOUT: Duration = Duration::from_secs(4);
const VIDEO_MAX_BYTES: usize = 24 * 1024 * 1024;
const VIDEO_TIMEOUT: Duration = Duration::from_secs(8);
const CONCURRENCY_LIMIT: usize = 3;
const STARTUP_DELAY: Duration = Duration::from_secs(15);
const SWEEP_INTERVAL: Duration = Duration::from_secs(30);
const SWEEP_BATCH: i64 = 8;
const FETCH_SPACING: Duration = Duration::from_millis(250);

static SEMAPHORE: OnceLock<Semaphore> = OnceLock::new();

fn semaphore() -> &'static Semaphore {
    SEMAPHORE.get_or_init(|| Semaphore::new(CONCURRENCY_LIMIT))
}

/// Whether a media row is eligible for background preview enrichment.
pub(crate) fn needs_preview(row: &MediaRow) -> bool {
    row.remote
        && row.remote_url.is_some()
        && row.quarantine_state != "quarantined"
        && (row.content_type.starts_with("image/") || row.content_type.starts_with("video/"))
        && (row.blurhash.is_none() || row.width.is_none() || row.height.is_none())
}

async fn compute_preview(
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
    let Some(url) = row.remote_url.as_deref() else {
        return;
    };
    let Ok(parsed) = url::Url::parse(url) else {
        return;
    };
    if let Some(host) = parsed.host_str() {
        let host = host.to_ascii_lowercase();
        if nodus_server_store::pauses::in_force(state.store().pool(), &host)
            .await
            .unwrap_or(false)
        {
            tracing::debug!(
                media = %row.id,
                %host,
                "skipping preview fetch for paused media host"
            );
            return;
        }
    }
    let (max_bytes, timeout) = if row.content_type.starts_with("video/") {
        (VIDEO_MAX_BYTES, VIDEO_TIMEOUT)
    } else {
        (IMAGE_MAX_BYTES, IMAGE_TIMEOUT)
    };
    let Some(bytes) = crate::remote::fetch_media_bytes_capped(state, url, max_bytes, timeout).await
    else {
        return;
    };
    let Some(preview) = compute_preview(&row.content_type, bytes).await else {
        return;
    };
    if let Err(error) = media::fill_preview_missing(
        state.store().pool(),
        &row.id,
        Some(&preview.blurhash),
        i32::try_from(preview.width).ok(),
        i32::try_from(preview.height).ok(),
    )
    .await
    {
        tracing::debug!(media = %row.id, %error, "could not store remote preview metadata");
    }
}

/// Schedules a non-blocking background task to enrich any missing preview metadata on
/// `status_id`'s remote attachments.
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

/// Periodically claims pending remote attachments missing preview metadata and enriches
/// them with gentle spacing so remote CDNs are never overwhelmed.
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

        let mut partial = base.clone();
        partial.blurhash = Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj".to_owned());
        partial.width = Some(640);
        assert!(needs_preview(&partial));

        let mut complete = partial;
        complete.height = Some(480);
        assert!(!needs_preview(&complete));

        let mut local = base.clone();
        local.remote = false;
        assert!(!needs_preview(&local));

        let mut no_url = base.clone();
        no_url.remote_url = None;
        assert!(!needs_preview(&no_url));

        let mut quarantined = base.clone();
        quarantined.quarantine_state = "quarantined".to_owned();
        assert!(!needs_preview(&quarantined));

        let mut audio = base;
        audio.content_type = "audio/mpeg".to_owned();
        assert!(!needs_preview(&audio));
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
