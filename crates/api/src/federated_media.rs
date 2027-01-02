//! First-class federated media ingestion and cross-surface reference tracking.
//!
//! Instead of proxying origin servers on every client read, remote attachments, avatars,
//! headers, custom emojis, role icons, avatar decorations, and link preview images are
//! fetched once, validated, content-addressed under `<NODUS_MEDIA_DIR>/<digest>`, inserted
//! into `media_attachment` with `remote = false`, and served locally via `/media/{id}`.
//!
//! `federated_media_source` deduplicates repeat references to the same source URL, and
//! `media_reference` tracks every live non-attachment holder (including posts/reactions
//! that use an emoji) so orphan pruning keeps referenced media alive.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio::sync::Notify;

use nodus_server_core::id::Id;
use nodus_server_core::instance::InstanceConfig;
use nodus_server_store::accounts::{self, AccountRow};
use nodus_server_store::media::{
    self, MediaRow, HOLDER_ACCOUNT_DECORATION, HOLDER_ACCOUNT_EMOJI, HOLDER_ACCOUNT_ROLE_ICON,
    HOLDER_LINK_PREVIEW_IMAGE, HOLDER_STATUS_EMOJI, HOLDER_STATUS_REACTION_EMOJI,
};

use crate::state::AppState;

/// Max size for profile images, emojis, role icons, decorations, and preview thumbnails (8 MiB).
pub(crate) const ASSET_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Max size for federated post image attachments (16 MiB).
pub(crate) const IMAGE_MAX_BYTES: usize = 16 * 1024 * 1024;
/// Max size for federated post video/audio attachments (32 MiB).
pub(crate) const VIDEO_MAX_BYTES: usize = 32 * 1024 * 1024;
/// Timeout for one outbound federated media fetch.
pub(crate) const FETCH_TIMEOUT: Duration = Duration::from_secs(12);

static IN_FLIGHT: OnceLock<Mutex<HashMap<String, Arc<Notify>>>> = OnceLock::new();

fn in_flight_map() -> &'static Mutex<HashMap<String, Arc<Notify>>> {
    IN_FLIGHT.get_or_init(|| Mutex::new(HashMap::new()))
}

struct InFlightGuard {
    key: String,
    notify: Arc<Notify>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = in_flight_map().lock() {
            map.remove(&self.key);
        }
        self.notify.notify_waiters();
    }
}

enum FlightSlot {
    Leader(InFlightGuard),
    Follower(Arc<Notify>),
}

fn acquire_flight(key: &str) -> FlightSlot {
    let mut map = in_flight_map()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(existing) = map.get(key) {
        return FlightSlot::Follower(Arc::clone(existing));
    }
    let notify = Arc::new(Notify::new());
    map.insert(key.to_owned(), Arc::clone(&notify));
    FlightSlot::Leader(InFlightGuard {
        key: key.to_owned(),
        notify,
    })
}

/// Returns `true` when `raw` is a relative path (`/…`) or already matches `instance`'s origin.
#[must_use]
pub fn is_local_url(raw: &str, instance: &InstanceConfig) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.starts_with('/') && !trimmed.starts_with("//") {
        return true;
    }
    let Ok(parsed) = url::Url::parse(trimmed) else {
        return false;
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return false;
    }
    if let Ok(base) = url::Url::parse(&instance.base_url) {
        if base.origin().is_tuple() && base.origin() == parsed.origin() {
            return true;
        }
    }
    parsed
        .host_str()
        .is_some_and(|host| host.eq_ignore_ascii_case(&instance.domain))
}

/// Returns `Some(raw)` only when `raw` is already local to `instance`.
#[must_use]
pub fn local_url_opt(raw: Option<&str>, instance: &InstanceConfig) -> Option<String> {
    raw.map(str::trim)
        .filter(|value| is_local_url(value, instance))
        .map(ToOwned::to_owned)
}

/// Extracts a local `media_attachment.id` ULID from `/media/{id}` or same-origin URL.
#[must_use]
pub fn extract_local_media_id(raw: &str, instance: &InstanceConfig) -> Option<String> {
    if !is_local_url(raw, instance) {
        return None;
    }
    let path = if raw.starts_with('/') {
        raw.to_owned()
    } else {
        url::Url::parse(raw).ok()?.path().to_owned()
    };
    let rest = path.strip_prefix("/media/")?;
    let id = rest.split(['/', '?', '#']).next()?;
    if id.is_empty() || id == "default-avatar.png" {
        return None;
    }
    id.parse::<Id>().ok().map(|parsed| parsed.to_string())
}

/// Extracts unique custom emoji shortcodes (`:name:` or `:name@host:`) from plain text or HTML.
///
/// Only shortcodes starting with an ASCII alphanumeric or `_` and containing ASCII
/// alphanumeric, `_`, or `-` (length `2..=64`) are returned; `http://`, `https://`, and
/// numeric ratios like `12:30` are naturally ignored.
#[must_use]
pub fn extract_shortcodes(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b':' {
            i += 1;
            continue;
        }
        let start = i + 1;
        let mut j = start;
        let mut valid = true;
        while j < bytes.len() && bytes[j] != b':' {
            let b = bytes[j];
            if !(b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'@' || b == b'.') {
                valid = false;
                break;
            }
            if j - start > 128 {
                valid = false;
                break;
            }
            j += 1;
        }
        if valid && j < bytes.len() && bytes[j] == b':' && j > start {
            let raw_inner = &text[start..j];
            let name = raw_inner.split('@').next().unwrap_or(raw_inner);
            if name.len() >= 2
                && name.len() <= 64
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                && seen.insert(name.to_owned())
            {
                out.push(name.to_owned());
            }
            i = j + 1;
        } else {
            i += 1;
        }
    }
    out
}

/// Validates upstream MIME type or sniffs safe media magic bytes for generic streams.
///
/// Rejects active/scriptable formats (`text/html`, `image/svg+xml`, XML, JavaScript).
fn validate_media_type(header_ct: Option<&str>, bytes: &[u8]) -> Option<String> {
    let normalized = header_ct
        .and_then(|value| value.split(';').next())
        .map(|value| value.trim().to_ascii_lowercase())
        .unwrap_or_default();

    match normalized.as_str() {
        "" | "application/octet-stream" | "binary/octet-stream" => {
            sniff_magic(bytes).map(str::to_owned)
        }
        "text/html"
        | "application/xhtml+xml"
        | "image/svg+xml"
        | "text/xml"
        | "application/xml"
        | "text/javascript"
        | "application/javascript" => None,
        ct if ct.starts_with("image/") || ct.starts_with("video/") || ct.starts_with("audio/") => {
            Some(ct.to_owned())
        }
        _ => None,
    }
}

fn sniff_magic(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("image/jpeg");
    }
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        return Some("image/png");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("image/gif");
    }
    if bytes.len() >= 12 && bytes.starts_with(b"RIFF") {
        if &bytes[8..12] == b"WEBP" {
            return Some("image/webp");
        }
        if &bytes[8..12] == b"WAVE" {
            return Some("audio/wav");
        }
    }
    if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
        let brand = &bytes[8..12];
        if brand == b"avif" || brand == b"avis" {
            return Some("image/avif");
        }
        if brand == b"M4A " || brand == b"M4B " {
            return Some("audio/mp4");
        }
        return Some("video/mp4");
    }
    if bytes.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        return Some("video/webm");
    }
    if bytes.starts_with(b"OggS") {
        return Some("audio/ogg");
    }
    if bytes.starts_with(b"fLaC") {
        return Some("audio/flac");
    }
    if bytes.starts_with(b"ID3")
        || (bytes.len() >= 2 && bytes[0] == 0xFF && (bytes[1] & 0xE0) == 0xE0)
    {
        return Some("audio/mpeg");
    }
    if bytes.starts_with(b"BM") {
        return Some("image/bmp");
    }
    None
}

fn hex_lower(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

async fn write_blob_atomically(root: &Path, digest: &str, bytes: &[u8]) -> std::io::Result<()> {
    let target = root.join(digest);
    if tokio::fs::metadata(&target).await.is_ok() {
        return Ok(());
    }
    tokio::fs::create_dir_all(root).await?;
    let staged = root.join(format!(".{digest}.{}.part", Id::new()));
    if let Err(error) = tokio::fs::write(&staged, bytes).await {
        let _ = tokio::fs::remove_file(&staged).await;
        return Err(error);
    }
    if let Err(error) = tokio::fs::rename(&staged, &target).await {
        let _ = tokio::fs::remove_file(&staged).await;
        return Err(error);
    }
    Ok(())
}

/// Fetches a remote URL once (with single-flight coalescing, SSRF guard, pause check,
/// MIME validation, content-addressed disk storage, and BlurHash computation) and returns
/// its local `media_attachment.id`.
///
/// If `remote_url` is already local to `instance`, extracts and returns its ULID with
/// zero network or DB writes. If `federated_media_source` already has it, returns the
/// cached `media_id` with zero HTTP.
pub(crate) async fn ingest_url(
    state: &AppState,
    owner_account_id: &str,
    remote_url: &str,
    max_bytes: usize,
) -> Option<String> {
    let trimmed = remote_url.trim();
    if trimmed.is_empty() {
        return None;
    }
    if is_local_url(trimmed, state.instance()) {
        return extract_local_media_id(trimmed, state.instance());
    }

    let pool = state.store().pool();
    if let Ok(Some(existing)) = media::federated_media_by_url(pool, trimmed).await {
        return Some(existing);
    }

    let parsed = crate::activitypub::validate_remote_url(trimmed).ok()?;
    let host = parsed.host_str()?.to_ascii_lowercase();
    if nodus_server_store::pauses::in_force(pool, &host)
        .await
        .unwrap_or(false)
    {
        tracing::debug!(%host, url = %trimmed, "skipping federated media fetch for paused host");
        return None;
    }

    let _guard = match acquire_flight(trimmed) {
        FlightSlot::Leader(guard) => guard,
        FlightSlot::Follower(notify) => {
            notify.notified().await;
            return media::federated_media_by_url(pool, trimmed)
                .await
                .ok()
                .flatten();
        }
    };

    // Re-check after winning leadership.
    if let Ok(Some(existing)) = media::federated_media_by_url(pool, trimmed).await {
        return Some(existing);
    }

    let (bytes, header_ct) =
        crate::remote::fetch_media_with_type_capped(state, trimmed, max_bytes, FETCH_TIMEOUT)
            .await?;
    let content_type = validate_media_type(header_ct.as_deref(), &bytes)?;
    let digest = hex_lower(&Sha256::digest(&bytes));
    let size = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
    let media_root = crate::media::storage_dir();
    if let Err(error) = write_blob_atomically(&media_root, &digest, &bytes).await {
        tracing::warn!(%error, %digest, url = %trimmed, "could not store federated media blob");
        return None;
    }
    let preview = crate::media_preview::compute_preview(&content_type, bytes).await;
    let width = preview
        .as_ref()
        .and_then(|p| i32::try_from(p.width).ok())
        .filter(|w| *w > 0);
    let height = preview
        .as_ref()
        .and_then(|p| i32::try_from(p.height).ok())
        .filter(|h| *h > 0);
    let blurhash = preview.as_ref().map(|p| p.blurhash.as_str());

    let media_id = Id::new().to_string();
    if let Err(error) = media::insert_federated_asset(
        pool,
        &media_id,
        owner_account_id,
        trimmed,
        &digest,
        &content_type,
        size,
        width,
        height,
        blurhash,
    )
    .await
    {
        tracing::warn!(%error, url = %trimmed, "could not insert federated media_attachment");
        return None;
    }
    if let Err(error) = media::record_federated_media_source(pool, trimmed, &media_id).await {
        tracing::debug!(%error, url = %trimmed, "could not record federated_media_source");
    }
    Some(media_id)
}

/// Promotes an existing `remote = true` `media_attachment` row into a local federated row
/// by fetching its bytes, writing them to `<NODUS_MEDIA_DIR>/<digest>`, computing BlurHash
/// and dimensions, and setting `remote = false`.
pub(crate) async fn federate_attachment_row(state: &AppState, row: &MediaRow) -> bool {
    if !row.remote || row.quarantine_state == "quarantined" {
        return false;
    }
    let Some(url) = row.remote_url.as_deref() else {
        return false;
    };
    let Ok(parsed) = crate::activitypub::validate_remote_url(url) else {
        return false;
    };
    let Some(host) = parsed.host_str().map(str::to_ascii_lowercase) else {
        return false;
    };
    let pool = state.store().pool();
    if nodus_server_store::pauses::in_force(pool, &host)
        .await
        .unwrap_or(false)
    {
        tracing::debug!(media = %row.id, %host, "skipping attachment federation for paused host");
        return false;
    }

    let max_bytes =
        if row.content_type.starts_with("video/") || row.content_type.starts_with("audio/") {
            VIDEO_MAX_BYTES
        } else {
            IMAGE_MAX_BYTES
        };
    let Some((bytes, header_ct)) =
        crate::remote::fetch_media_with_type_capped(state, url, max_bytes, FETCH_TIMEOUT).await
    else {
        return false;
    };
    let Some(content_type) = validate_media_type(header_ct.as_deref(), &bytes) else {
        tracing::debug!(media = %row.id, %url, header_ct = ?header_ct, "rejected unsupported federated attachment type");
        return false;
    };
    let media_root = crate::media::storage_dir();
    let variant_dir = crate::media::variants_dir();
    promote_fetched_attachment(
        pool,
        row,
        url,
        &bytes,
        &content_type,
        &media_root,
        &variant_dir,
    )
    .await
}

/// Writes fetched bytes, promotes the remote row to `remote = false`, and renders the
/// post attachment's preview and compressed variants when its dimensions are known.
///
/// Variant rendering is best-effort after promotion: a renderer error is logged and the
/// original stays servable through the existing variant fallback.
#[allow(clippy::too_many_arguments)]
async fn promote_fetched_attachment(
    pool: &PgPool,
    row: &MediaRow,
    url: &str,
    bytes: &[u8],
    content_type: &str,
    media_root: &Path,
    variant_dir: &Path,
) -> bool {
    let digest = hex_lower(&Sha256::digest(bytes));
    let size = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
    if let Err(error) = write_blob_atomically(media_root, &digest, bytes).await {
        tracing::warn!(%error, media = %row.id, %digest, "could not write federated attachment blob");
        return false;
    }
    let preview = crate::media_preview::compute_preview(content_type, bytes.to_vec()).await;
    let preview_width = preview
        .as_ref()
        .and_then(|p| i32::try_from(p.width).ok())
        .filter(|w| *w > 0);
    let preview_height = preview
        .as_ref()
        .and_then(|p| i32::try_from(p.height).ok())
        .filter(|h| *h > 0);
    let blurhash = preview.as_ref().map(|p| p.blurhash.as_str());

    match media::promote_remote_attachment(
        pool,
        &row.id,
        &digest,
        content_type,
        size,
        preview_width,
        preview_height,
        blurhash,
    )
    .await
    {
        Ok(true) => {}
        Ok(false) => {
            tracing::warn!(media = %row.id, "remote media_attachment disappeared before promotion");
            return false;
        }
        Err(error) => {
            tracing::warn!(%error, media = %row.id, "could not promote remote media_attachment");
            return false;
        }
    }
    let _ = media::record_federated_media_source(pool, url, &row.id).await;

    let trimmed = content_type.split(';').next().unwrap_or_default().trim();
    let renderable = trimmed.starts_with("image/") || trimmed.starts_with("video/");
    if !renderable || row.status_id.is_none() {
        return true;
    }
    let source = media_root.join(&digest);
    let dimensions = attachment_variant_dimensions(
        trimmed,
        bytes,
        &source,
        preview_width,
        preview_height,
        row.width,
        row.height,
    )
    .await;
    if let Some((width, height)) = dimensions {
        if let Err(error) = crate::media::render_attachment_variants(
            pool,
            &row.id,
            &source,
            &digest,
            trimmed,
            width,
            height,
            variant_dir,
        )
        .await
        {
            tracing::warn!(
                %error,
                media = %row.id,
                %digest,
                "could not render federated attachment variants"
            );
        }
    } else {
        tracing::warn!(
            media = %row.id,
            %content_type,
            "skipping federated attachment variants: dimensions are unknown"
        );
    }
    true
}

/// Resolves the positive dimensions a variant plan needs, preferring the decoded preview
/// and falling back to peer metadata and then a probe of the stored bytes.
#[allow(clippy::too_many_arguments)]
async fn attachment_variant_dimensions(
    content_type: &str,
    bytes: &[u8],
    source: &Path,
    preview_width: Option<i32>,
    preview_height: Option<i32>,
    row_width: Option<i32>,
    row_height: Option<i32>,
) -> Option<(u32, u32)> {
    let mut width = preview_width.or_else(|| row_width.filter(|width| *width > 0));
    let mut height = preview_height.or_else(|| row_height.filter(|height| *height > 0));
    if width.is_none() || height.is_none() {
        if content_type.starts_with("image/") {
            if let Some((probed_width, probed_height)) =
                nodus_server_media::process::image_dimensions(bytes)
            {
                width = width.or_else(|| i32::try_from(probed_width).ok().filter(|w| *w > 0));
                height = height.or_else(|| i32::try_from(probed_height).ok().filter(|h| *h > 0));
            }
        } else if content_type.starts_with("video/") {
            if let Some((probed_width, probed_height)) =
                nodus_server_media::process::video_dimensions(source).await
            {
                width = width.or_else(|| i32::try_from(probed_width).ok().filter(|w| *w > 0));
                height = height.or_else(|| i32::try_from(probed_height).ok().filter(|h| *h > 0));
            }
        }
    }
    let width = width
        .and_then(|value| u32::try_from(value).ok())
        .filter(|value| *value > 0)?;
    let height = height
        .and_then(|value| u32::try_from(value).ok())
        .filter(|value| *value > 0)?;
    Some((width, height))
}

/// Summary of assets federated for one account.
#[derive(Debug, Default)]
pub(crate) struct AccountAssetResult {
    pub avatar_ref: Option<String>,
    pub header_ref: Option<String>,
    pub avatar_blurhash: Option<String>,
    pub banner_blurhash: Option<String>,
    pub changed_json: bool,
    pub failed: bool,
}

/// Clears stale profile picture references and their placeholders when a remote actor
/// republishes a new avatar or header URL, so DTO fallback serves the new URL and the
/// incremental sweep can re-federate it while any fetch is pending.
pub(crate) async fn clear_stale_profile_refs(
    pool: &PgPool,
    account_id: &str,
    avatar_changed: bool,
    header_changed: bool,
) -> Result<(), sqlx::Error> {
    if !avatar_changed && !header_changed {
        return Ok(());
    }
    sqlx::query(
        "UPDATE account SET \
             avatar_ref = CASE WHEN $2 THEN NULL ELSE avatar_ref END, \
             avatar_blurhash = CASE WHEN $2 THEN NULL ELSE avatar_blurhash END, \
             header_ref = CASE WHEN $3 THEN NULL ELSE header_ref END, \
             banner_blurhash = CASE WHEN $3 THEN NULL ELSE banner_blurhash END, \
             updated_at = now() \
         WHERE id = $1 AND NOT local",
    )
    .bind(account_id)
    .bind(avatar_changed)
    .bind(header_changed)
    .execute(pool)
    .await?;
    Ok(())
}

/// Whether an existing profile reference already points at `remote_url`.
async fn profile_ref_matches_url(
    pool: &PgPool,
    reference: Option<&str>,
    remote_url: Option<&str>,
) -> bool {
    let Some(reference) = reference else {
        return false;
    };
    let Some(remote_url) = remote_url.map(str::trim).filter(|url| !url.is_empty()) else {
        return false;
    };
    let Some(media_id) = reference.split('/').next().filter(|id| !id.is_empty()) else {
        return false;
    };
    match media::by_id(pool, media_id).await {
        Ok(Some(row)) => row.remote_url.as_deref() == Some(remote_url),
        _ => false,
    }
}

/// Federates and persists an account row's profile assets in the current task, returning
/// the federation result.
pub(crate) async fn persist_account_assets(
    state: &AppState,
    row: &AccountRow,
) -> AccountAssetResult {
    let pool = state.store().pool();
    let mut emojis = row.emojis.clone();
    let mut roles = row.roles.clone();
    let mut decorations = row.avatar_decorations.clone();
    let assets = federate_account_assets(
        state,
        &row.id,
        row.avatar_url.as_deref(),
        row.header_url.as_deref(),
        &mut emojis,
        &mut roles,
        &mut decorations,
    )
    .await;

    let clear_avatar = assets.avatar_ref.is_none()
        && row.avatar_ref.is_some()
        && row
            .avatar_url
            .as_deref()
            .is_some_and(|url| !url.trim().is_empty())
        && !profile_ref_matches_url(pool, row.avatar_ref.as_deref(), row.avatar_url.as_deref())
            .await;
    let clear_header = assets.header_ref.is_none()
        && row.header_ref.is_some()
        && row
            .header_url
            .as_deref()
            .is_some_and(|url| !url.trim().is_empty())
        && !profile_ref_matches_url(pool, row.header_ref.as_deref(), row.header_url.as_deref())
            .await;
    if clear_avatar || clear_header {
        let _ = clear_stale_profile_refs(pool, &row.id, clear_avatar, clear_header).await;
    }
    if assets.avatar_ref.is_some()
        || assets.header_ref.is_some()
        || assets.avatar_blurhash.is_some()
        || assets.banner_blurhash.is_some()
    {
        let _ = accounts::set_profile_refs(
            pool,
            &row.id,
            assets.avatar_ref.as_deref(),
            assets.header_ref.as_deref(),
            assets.avatar_blurhash.as_deref(),
            assets.banner_blurhash.as_deref(),
        )
        .await;
    }
    if assets.changed_json {
        if let Some(uri) = row.uri.as_deref() {
            let _ = accounts::set_emojis(pool, uri, &emojis).await;
            let _ = accounts::set_roles(pool, uri, &roles).await;
            let _ = accounts::set_avatar_decorations(pool, uri, &decorations).await;
        }
    }
    assets
}

/// Spawns background federation of an account's profile assets and persists the refs,
/// BlurHashes, and rewritten JSON.
pub(crate) fn spawn_account_asset_federation(state: AppState, row: AccountRow) {
    tokio::spawn(async move {
        let _ = persist_account_assets(&state, &row).await;
    });
}

/// Federates an account's avatar/header URLs and its `emojis`, `roles[].icon_url`, and
/// `avatar_decorations[].url` JSON arrays in place, recording `media_reference` rows.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(crate) async fn federate_account_assets(
    state: &AppState,
    account_id: &str,
    avatar_url: Option<&str>,
    header_url: Option<&str>,
    emojis: &mut Value,
    roles: &mut Value,
    decorations: &mut Value,
) -> AccountAssetResult {
    let mut result = AccountAssetResult::default();
    let pool = state.store().pool();
    let instance = state.instance();

    if let Some(url) = avatar_url.filter(|u| !u.trim().is_empty()) {
        if let Some(media_id) = ingest_url(state, account_id, url, ASSET_MAX_BYTES).await {
            result.avatar_blurhash = media::by_id(pool, &media_id)
                .await
                .ok()
                .flatten()
                .and_then(|row| row.blurhash);
            result.avatar_ref = Some(media_id);
        } else if !is_local_url(url, instance) {
            result.failed = true;
        }
    }
    if let Some(url) = header_url.filter(|u| !u.trim().is_empty()) {
        if let Some(media_id) = ingest_url(state, account_id, url, ASSET_MAX_BYTES).await {
            result.banner_blurhash = media::by_id(pool, &media_id)
                .await
                .ok()
                .flatten()
                .and_then(|row| row.blurhash);
            result.header_ref = Some(media_id);
        } else if !is_local_url(url, instance) {
            result.failed = true;
        }
    }

    // Emojis
    let mut emoji_refs = Vec::new();
    if let Some(items) = emojis.as_array_mut() {
        for item in items {
            let Some(map) = item.as_object_mut() else {
                continue;
            };
            let Some(raw) = map.get("url").and_then(Value::as_str).map(str::to_owned) else {
                continue;
            };
            if let Some(media_id) = ingest_url(state, account_id, &raw, ASSET_MAX_BYTES).await {
                let local_url = instance.url(&format!("/media/{media_id}"));
                if raw != local_url {
                    map.insert("url".to_owned(), Value::String(local_url));
                    result.changed_json = true;
                }
                emoji_refs.push(media_id);
            } else if !is_local_url(&raw, instance) {
                result.failed = true;
            }
        }
    }
    let _ =
        media::replace_media_references(pool, HOLDER_ACCOUNT_EMOJI, account_id, &emoji_refs).await;

    // Roles
    let mut role_refs = Vec::new();
    if let Some(items) = roles.as_array_mut() {
        for item in items {
            let Some(map) = item.as_object_mut() else {
                continue;
            };
            let Some(raw) = map
                .get("icon_url")
                .and_then(Value::as_str)
                .map(str::to_owned)
            else {
                continue;
            };
            if let Some(media_id) = ingest_url(state, account_id, &raw, ASSET_MAX_BYTES).await {
                let local_url = instance.url(&format!("/media/{media_id}"));
                if raw != local_url {
                    map.insert("icon_url".to_owned(), Value::String(local_url));
                    result.changed_json = true;
                }
                if map
                    .get("icon_blurhash")
                    .and_then(Value::as_str)
                    .is_none_or(|s| s.trim().is_empty())
                {
                    if let Ok(Some(row)) = media::by_id(pool, &media_id).await {
                        if let Some(hash) = row.blurhash {
                            map.insert("icon_blurhash".to_owned(), Value::String(hash));
                            result.changed_json = true;
                        }
                    }
                }
                role_refs.push(media_id);
            } else if !is_local_url(&raw, instance) {
                result.failed = true;
            }
        }
    }
    let _ = media::replace_media_references(pool, HOLDER_ACCOUNT_ROLE_ICON, account_id, &role_refs)
        .await;

    // Avatar decorations
    let mut deco_refs = Vec::new();
    if let Some(items) = decorations.as_array_mut() {
        for item in items {
            let Some(map) = item.as_object_mut() else {
                continue;
            };
            let Some(raw) = map.get("url").and_then(Value::as_str).map(str::to_owned) else {
                continue;
            };
            if let Some(media_id) = ingest_url(state, account_id, &raw, ASSET_MAX_BYTES).await {
                let local_url = instance.url(&format!("/media/{media_id}"));
                if raw != local_url {
                    map.insert("url".to_owned(), Value::String(local_url));
                    result.changed_json = true;
                }
                deco_refs.push(media_id);
            } else if !is_local_url(&raw, instance) {
                result.failed = true;
            }
        }
    }
    let _ =
        media::replace_media_references(pool, HOLDER_ACCOUNT_DECORATION, account_id, &deco_refs)
            .await;

    result
}

/// Parses `:shortcode:` tokens from `texts`, resolves matching `custom_emoji.media_id`
/// rows visible to `account_id`, and replaces the status's `HOLDER_STATUS_EMOJI`
/// references so an edit or removal cannot leave an old emoji held.
pub(crate) async fn record_local_status_emoji_refs(
    state: &AppState,
    account_id: &str,
    status_id: &str,
    texts: &[&str],
) {
    let mut shortcodes = Vec::new();
    let mut seen = HashSet::new();
    for text in texts {
        for code in extract_shortcodes(text) {
            if seen.insert(code.clone()) {
                shortcodes.push(code);
            }
        }
    }
    let pool = state.store().pool();
    let mut media_ids = Vec::new();
    if !shortcodes.is_empty() {
        if let Ok(ids) = nodus_server_store::collections::custom_emoji_media_ids_by_shortcodes(
            pool,
            &shortcodes,
            Some(account_id),
        )
        .await
        {
            media_ids = ids;
        }
    }
    let _ = media::replace_media_references(pool, HOLDER_STATUS_EMOJI, status_id, &media_ids).await;
}

/// Recomputes `HOLDER_STATUS_REACTION_EMOJI` references for `status_id` from every
/// reaction source currently held: the origin's `remote_reaction_emojis` map (whose
/// local `/media/{id}` values name media directly) and the local `status_reaction` rows
/// (`:shortcode:` keys resolved through `custom_emoji`). Replacing the whole holder set
/// clears references left behind by a replaced or removed reaction.
pub(crate) async fn refresh_status_reaction_emoji_refs(state: &AppState, status_id: &str) {
    let pool = state.store().pool();
    let instance = state.instance();
    let mut media_ids: Vec<String> = Vec::new();

    let reactions: Vec<(String, String)> =
        sqlx::query_as("SELECT account_id, reaction FROM status_reaction WHERE status_id = $1")
            .bind(status_id)
            .fetch_all(pool)
            .await
            .unwrap_or_default();
    for (account_id, reaction) in reactions {
        let shortcodes = extract_shortcodes(&reaction);
        if shortcodes.is_empty() {
            continue;
        }
        if let Ok(ids) = nodus_server_store::collections::custom_emoji_media_ids_by_shortcodes(
            pool,
            &shortcodes,
            Some(&account_id),
        )
        .await
        {
            media_ids.extend(ids);
        }
    }

    let map: Option<Value> = sqlx::query_scalar(
        "SELECT remote_reaction_emojis FROM status WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(status_id)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();
    if let Some(Value::Object(map)) = map {
        for value in map.values() {
            if let Some(url) = value.as_str() {
                if let Some(media_id) = extract_local_media_id(url, instance) {
                    media_ids.push(media_id);
                }
            }
        }
    }
    let _ =
        media::replace_media_references(pool, HOLDER_STATUS_REACTION_EMOJI, status_id, &media_ids)
            .await;
}

/// Drops all status emoji and reaction emoji references when a status is deleted.
pub(crate) async fn clear_status_media_references(state: &AppState, status_id: &str) {
    let pool = state.store().pool();
    let _ = media::replace_media_references(pool, HOLDER_STATUS_EMOJI, status_id, &[]).await;
    let _ =
        media::replace_media_references(pool, HOLDER_STATUS_REACTION_EMOJI, status_id, &[]).await;
}

/// The reaction emoji map a count read lands in storage and the external entries left
/// for background federation.
pub(crate) struct LandedReactionEmojiMap {
    pub landed: BTreeMap<String, String>,
    pub pending: BTreeMap<String, String>,
    /// Whether `landed` differs from the map that was stored before this read.
    pub changed: bool,
}

/// Resolves freshly read reaction emoji URLs against what is already stored without any
/// outbound fetch.
///
/// A value that is already local, or whose peer URL is present in
/// `federated_media_source`, resolves to its local `/media/{id}` URL. A stored local value
/// for the same key is kept when the fresh URL has no local row yet so a refresh cannot
/// regress a chip back to an external peer URL; any external URL with no source mapping
/// is returned in `pending` for the background federator.
pub(crate) async fn land_reaction_emoji_map(
    state: &AppState,
    status_id: &str,
    incoming: &BTreeMap<String, String>,
) -> LandedReactionEmojiMap {
    let pool = state.store().pool();
    let instance = state.instance();
    let previous: Option<Value> = sqlx::query_scalar(
        "SELECT remote_reaction_emojis FROM status WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(status_id)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();
    let previous_map = previous.as_ref().and_then(Value::as_object);
    let mut landed = BTreeMap::new();
    let mut pending = BTreeMap::new();
    for (key, raw) in incoming {
        let raw = raw.trim();
        if raw.is_empty() {
            continue;
        }
        if is_local_url(raw, instance) {
            landed.insert(key.clone(), raw.to_owned());
            continue;
        }
        if let Ok(Some(media_id)) = media::federated_media_by_url(pool, raw).await {
            landed.insert(key.clone(), instance.url(&format!("/media/{media_id}")));
            continue;
        }
        pending.insert(key.clone(), raw.to_owned());
        if let Some(previous_url) = previous_map
            .and_then(|map| map.get(key))
            .and_then(Value::as_str)
            .filter(|value| is_local_url(value, instance))
        {
            landed.insert(key.clone(), previous_url.to_owned());
        } else {
            landed.insert(key.clone(), raw.to_owned());
        }
    }
    let changed = match previous_map {
        Some(map) => {
            map.len() != landed.len()
                || landed.iter().any(|(key, value)| {
                    map.get(key).and_then(Value::as_str) != Some(value.as_str())
                })
        }
        None => !landed.is_empty(),
    };
    LandedReactionEmojiMap {
        landed,
        pending,
        changed,
    }
}

/// Spawns the background hop that fetches and rewrites external custom reaction emoji URLs
/// from one `notes/show` read so the read path never waits on an origin CDN.
pub(crate) fn spawn_reaction_emoji_federation(
    state: AppState,
    owner_account_id: String,
    status_id: String,
    pending: BTreeMap<String, String>,
) {
    tokio::spawn(async move {
        let instance = state.instance();
        let mut updates: Vec<(String, String)> = Vec::new();
        for (key, raw) in &pending {
            let raw = raw.trim();
            if raw.is_empty() || is_local_url(raw, instance) {
                continue;
            }
            if let Some(media_id) =
                ingest_url(&state, &owner_account_id, raw, ASSET_MAX_BYTES).await
            {
                updates.push((key.clone(), instance.url(&format!("/media/{media_id}"))));
            }
        }
        if updates.is_empty() {
            return;
        }
        let pool = state.store().pool();
        let current: Option<Value> = sqlx::query_scalar(
            "SELECT remote_reaction_emojis FROM status WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(&status_id)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten();
        let Some(Value::Object(mut map)) = current else {
            return;
        };
        let mut changed = false;
        for (key, url) in updates {
            if map.get(&key).and_then(Value::as_str) != Some(url.as_str()) {
                map.insert(key, Value::String(url));
                changed = true;
            }
        }
        if changed {
            let _ = sqlx::query(
                "UPDATE status SET remote_reaction_emojis = $2 WHERE id = $1 AND deleted_at IS NULL",
            )
            .bind(&status_id)
            .bind(Value::Object(map))
            .execute(pool)
            .await;
        }
        refresh_status_reaction_emoji_refs(&state, &status_id).await;
        if changed {
            notify_status_changed(&state, &status_id).await;
        }
    });
}

/// Federates all `status_emoji` and `status.remote_reaction_emojis` URLs for `status_id`,
/// rewriting their stored URLs to `/media/{id}` and updating `media_reference`.
/// Already-local values are preserved as written. Returns `false` when at least one
/// external URL could not be federated, so sweeps can keep it retryable.
pub(crate) async fn federate_status_emoji_urls(
    state: &AppState,
    owner_account_id: &str,
    status_id: &str,
) -> bool {
    let pool = state.store().pool();
    let instance = state.instance();
    let mut failed = false;
    let mut changed = false;

    // 1. status_emoji table
    if let Ok(rows) = nodus_server_store::statuses::emojis_of(pool, status_id).await {
        let mut refs = Vec::new();
        for row in rows {
            let raw = row.url.trim().to_owned();
            if raw.is_empty() {
                continue;
            }
            if is_local_url(&raw, instance) {
                if let Some(media_id) = extract_local_media_id(&raw, instance) {
                    refs.push(media_id);
                }
                continue;
            }
            if let Some(media_id) = ingest_url(state, owner_account_id, &raw, ASSET_MAX_BYTES).await
            {
                let local_url = instance.url(&format!("/media/{media_id}"));
                if raw != local_url {
                    let _ = sqlx::query(
                        "UPDATE status_emoji SET url = $3 WHERE status_id = $1 AND shortcode = $2",
                    )
                    .bind(status_id)
                    .bind(&row.shortcode)
                    .bind(&local_url)
                    .execute(pool)
                    .await;
                    changed = true;
                }
                refs.push(media_id);
            } else {
                failed = true;
            }
        }
        let _ = media::replace_media_references(pool, HOLDER_STATUS_EMOJI, status_id, &refs).await;
    }

    // 2. status.remote_reaction_emojis jsonb map
    let map_opt: Option<Value> =
        sqlx::query_scalar("SELECT remote_reaction_emojis FROM status WHERE id = $1")
            .bind(status_id)
            .fetch_optional(pool)
            .await
            .ok()
            .flatten();
    if let Some(Value::Object(mut map)) = map_opt {
        let mut map_changed = false;
        for value in map.values_mut() {
            let Some(raw) = value.as_str().map(str::to_owned) else {
                continue;
            };
            let raw = raw.trim();
            if raw.is_empty() || is_local_url(raw, instance) {
                continue;
            }
            if let Some(media_id) = ingest_url(state, owner_account_id, raw, ASSET_MAX_BYTES).await
            {
                let local_url = instance.url(&format!("/media/{media_id}"));
                if raw != local_url {
                    *value = Value::String(local_url);
                    map_changed = true;
                }
            } else {
                failed = true;
            }
        }
        if map_changed {
            let _ = sqlx::query("UPDATE status SET remote_reaction_emojis = $2 WHERE id = $1")
                .bind(status_id)
                .bind(Value::Object(map))
                .execute(pool)
                .await;
            changed = true;
        }
    }
    refresh_status_reaction_emoji_refs(state, status_id).await;
    if changed {
        notify_status_changed(state, status_id).await;
    }
    !failed
}

/// Tells live clients / home readers that a stored status's presentation changed (for
/// example its emoji URLs were federated and are now renderable locally).
pub(crate) async fn notify_status_changed(state: &AppState, status_id: &str) {
    let pool = state.store().pool();
    let Ok(Some(status)) = nodus_server_store::statuses::by_id(pool, status_id).await else {
        return;
    };
    let home = nodus_server_store::statuses::home_recipients(pool, status_id).await;
    nodus_server_store::live::status_created(
        &status.account_id,
        status_id,
        &status.visibility,
        &[],
        &home,
    );
}

/// Federates a link preview card's `image` and `favicon` URLs and replaces
/// `HOLDER_LINK_PREVIEW_IMAGE` references against `link_url` to match the card.
pub(crate) async fn federate_preview_image_fields(
    state: &AppState,
    owner_account_id: &str,
    link_url: &str,
    card: &mut Value,
) -> bool {
    let Some(obj) = card.as_object_mut() else {
        return false;
    };
    let mut changed = false;
    let instance = state.instance();
    let mut refs = Vec::new();
    for key in ["image", "favicon"] {
        let Some(raw) = obj.get(key).and_then(Value::as_str).map(str::to_owned) else {
            continue;
        };
        let raw = raw.trim().to_owned();
        if raw.is_empty() {
            continue;
        }
        if is_local_url(&raw, instance) {
            if let Some(media_id) = extract_local_media_id(&raw, instance) {
                refs.push(media_id);
            }
            continue;
        }
        if let Some(media_id) = ingest_url(state, owner_account_id, &raw, ASSET_MAX_BYTES).await {
            let local_url = instance.url(&format!("/media/{media_id}"));
            if raw != local_url {
                obj.insert(key.to_owned(), Value::String(local_url));
                changed = true;
            }
            refs.push(media_id);
        }
    }
    let _ = media::replace_media_references(
        state.store().pool(),
        HOLDER_LINK_PREVIEW_IMAGE,
        link_url,
        &refs,
    )
    .await;
    changed
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use nodus_server_store::accounts::{self, NewAccount};

    use super::*;

    fn test_png(width: u32, height: u32) -> Vec<u8> {
        let image = image::RgbImage::from_fn(width, height, |x, y| {
            let value = ((x
                .wrapping_mul(31)
                .wrapping_add(y.wrapping_mul(17))
                .wrapping_add(x.wrapping_mul(y)))
                & 0xFF) as u8;
            image::Rgb([
                value,
                value.wrapping_mul(3).wrapping_add((x & 0xFF) as u8),
                (y & 0xFF) as u8,
            ])
        });
        let mut png = Cursor::new(Vec::new());
        image::DynamicImage::ImageRgb8(image)
            .write_to(&mut png, image::ImageFormat::Png)
            .expect("encode png");
        png.into_inner()
    }

    fn test_instance() -> InstanceConfig {
        InstanceConfig {
            domain: "nodus.example".to_owned(),
            base_url: "https://nodus.example".to_owned(),
            title: "Test".to_owned(),
            description: String::new(),
            contact_email: None,
            api_version: "4.3.0".to_owned(),
            version: "0.1.0".to_owned(),
            registrations_open: false,
        }
    }

    #[test]
    fn is_local_url_and_media_id_extraction() {
        let instance = test_instance();
        let id = Id::new().to_string();
        assert!(is_local_url(&format!("/media/{id}"), &instance));
        assert!(is_local_url(
            &format!("https://nodus.example/media/{id}/preview"),
            &instance
        ));
        assert!(is_local_url(
            &format!("https://NODUS.EXAMPLE/media/{id}"),
            &instance
        ));
        assert!(!is_local_url("https://remote.example/a.png", &instance));
        assert!(!is_local_url("//remote.example/a.png", &instance));
        assert!(!is_local_url("", &instance));
        assert_eq!(
            extract_local_media_id(
                &format!("https://nodus.example/media/{id}/avatar"),
                &instance
            ),
            Some(id.clone())
        );
        assert_eq!(
            extract_local_media_id(&format!("/media/{id}"), &instance),
            Some(id)
        );
        assert_eq!(
            extract_local_media_id("/media/default-avatar.png", &instance),
            None
        );
        assert_eq!(
            extract_local_media_id(
                "https://remote.example/media/01J00000000000000000000000",
                &instance
            ),
            None
        );
    }

    #[test]
    fn extract_shortcodes_finds_custom_emoji_and_ignores_urls_and_times() {
        let codes = extract_shortcodes(
            "Hello :blob_cat: and :wave@misskey.test: at 12:30 https://example.com/:x: :a: :blob_cat:",
        );
        assert_eq!(codes, vec!["blob_cat".to_owned(), "wave".to_owned()]);
    }

    #[test]
    fn validate_media_type_sniffs_safe_bytes_and_rejects_active_content() {
        let png = [0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0, 0];
        assert_eq!(
            validate_media_type(Some("image/png; charset=utf-8"), &png),
            Some("image/png".to_owned())
        );
        assert_eq!(
            validate_media_type(Some("application/octet-stream"), &png),
            Some("image/png".to_owned())
        );
        assert_eq!(validate_media_type(Some("text/html"), &[]), None);
        assert_eq!(validate_media_type(Some("image/svg+xml"), &[]), None);
        assert_eq!(
            validate_media_type(Some("application/octet-stream"), b"<html>"),
            None
        );
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn promoted_federated_attachment_gets_preview_and_compressed_variants(pool: PgPool) {
        let dir = std::env::temp_dir().join(format!("nodus-api-federated-variants-{}", Id::new()));
        let media_root = dir.join("media");
        let variant_dir = dir.join("variants");
        tokio::fs::create_dir_all(&variant_dir).await.unwrap();

        let account = accounts::insert(
            &pool,
            &NewAccount {
                username: &format!("fedvariants_{}", Id::new()),
                display_name: "Federated Variants",
                note: "",
                bot: false,
                locked: false,
            },
        )
        .await
        .unwrap();
        let status_id = Id::new().to_string();
        sqlx::query("INSERT INTO status (id, account_id, visibility) VALUES ($1, $2, 'public')")
            .bind(&status_id)
            .bind(&account.id)
            .execute(&pool)
            .await
            .unwrap();
        let url = "https://remote.example/pic.png";
        media::replace_remote(
            &pool,
            &status_id,
            &account.id,
            false,
            &[media::RemoteAttachment {
                url,
                content_type: "image/png".to_owned(),
                description: "",
                width: None,
                height: None,
                blurhash: None,
                sensitive: false,
            }],
        )
        .await
        .unwrap();
        let remote = media::by_status(&pool, &status_id)
            .await
            .unwrap()
            .pop()
            .expect("remote placeholder row");
        assert!(remote.remote);

        let bytes = test_png(800, 600);
        let promoted = promote_fetched_attachment(
            &pool,
            &remote,
            url,
            &bytes,
            "image/png",
            &media_root,
            &variant_dir,
        )
        .await;
        assert!(promoted, "promotion should succeed");

        let row = media::by_id(&pool, &remote.id)
            .await
            .unwrap()
            .expect("promoted row");
        assert!(!row.remote);
        assert_eq!((row.width, row.height), (Some(800), Some(600)));

        let variants = media::variants(&pool, &row.id).await.unwrap();
        assert_eq!(variants.len(), 2, "only preview and compressed for remote");
        let preview = variants
            .iter()
            .find(|variant| variant.layer == "preview")
            .expect("preview variant row");
        let compressed = variants
            .iter()
            .find(|variant| variant.layer == "compressed")
            .expect("compressed variant row");
        assert_ne!(preview.digest, compressed.digest);
        assert_ne!(preview.digest, row.digest);
        assert_ne!(compressed.digest, row.digest);
        assert!(variant_dir.join(&preview.digest).exists());
        assert!(variant_dir.join(&compressed.digest).exists());
        assert!(media_root.join(&row.digest).exists());

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
