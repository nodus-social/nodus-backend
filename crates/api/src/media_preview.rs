//! Background federation, blurhash, and dimension enrichment for media attachments,
//! account assets, custom emojis, status emojis, and link preview images.
//!
//! Remote attachments arrive as `remote = true` metadata rows. This worker fetches their
//! bytes into `<NODUS_MEDIA_DIR>/<digest>`, promotes them to `remote = false`, computes
//! color BlurHash placeholders and dimensions, and records `media_reference` rows across
//! all surfaces.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::Value;
use tokio::sync::Semaphore;

use nodus_server_core::id::Id;
use nodus_server_store::accounts::{self, AccountRow};
use nodus_server_store::collections;
use nodus_server_store::media::{self, MediaRow, HOLDER_CUSTOM_EMOJI};
use nodus_server_store::statuses::StatusRow;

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
const INCREMENTAL_RETRY_COOLDOWN: Duration = Duration::from_secs(15 * 60);
const INCREMENTAL_RECENT_CAP: usize = 50_000;
const INCREMENTAL_ACCOUNT_BATCH: i64 = 12;
const INCREMENTAL_STATUS_BATCH: i64 = 24;
const INCREMENTAL_CONTENT_EMOJI_BATCH: i64 = 12;
const CONTENT_EMOJI_REPAIR_BUDGET: Duration = Duration::from_secs(5);
const INCREMENTAL_REACTION_MAP_BATCH: i64 = 8;
const REACTION_MAP_REPAIR_BUDGET: Duration = Duration::from_secs(5);
/// Minimum spacing before a status whose reaction map still needs repair is read again.
const REACTION_MAP_REPAIR_RETRY_MINUTES: i64 = 15;
const INCREMENTAL_EMOJI_BATCH: i64 = 12;
const INCREMENTAL_LINK_URL_BATCH: i64 = 6;
const INCREMENTAL_STATUS_CARD_BATCH: i64 = 6;
/// Attachment variant backfill runs on its own clock so local re-encoding never delays
/// the remote federation sweep.
const VARIANT_BACKFILL_STARTUP_DELAY: Duration = Duration::from_secs(30);
const VARIANT_BACKFILL_INTERVAL: Duration = Duration::from_secs(15);
const VARIANT_BACKFILL_BATCH: i64 = 16;
const VARIANT_BACKFILL_CONCURRENCY: usize = 2;
const VARIANT_BACKFILL_FAILURE_COOLDOWN: Duration = Duration::from_secs(15 * 60);
/// A row that keeps failing is retried on schedule this many times before the sweep lets
/// the cursor move past it until the next full pass.
const INCREMENTAL_MAX_FAILURE_ATTEMPTS: u32 = 3;
/// Bound on scheduled retry entries per sweep kind so a broken peer cannot grow memory.
const INCREMENTAL_RETRY_CAP: usize = 4096;
/// Cross-replica PostgreSQL advisory lock for one incremental sweep tick.
const MEDIA_SWEEP_LOCK_KEY: i64 = 0x6E6F_6475_7365_7770;
/// Cross-replica PostgreSQL advisory lock for one variant backfill tick.
const VARIANT_BACKFILL_LOCK_KEY: i64 = 0x6E6F_6475_7376_6172;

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

/// Schedules on-demand federation for the remote attachments of statuses actually shown.
///
/// Historical backfill defers media bytes; viewing a profile page, account statuses page,
/// thread or single status releases the deferral for just the returned rows (bounded to a
/// small batch) and hands the bytes to the same background worker live ingest uses.
pub(crate) fn enqueue_statuses_on_demand(state: &AppState, rows: &[StatusRow]) -> usize {
    const MAX_STATUSES: usize = 8;
    let mut ids: Vec<String> = Vec::new();
    for row in rows {
        if !row.local && !ids.contains(&row.id) {
            ids.push(row.id.clone());
        }
        if let Some(original) = row.reblog_of_id.as_deref() {
            if !ids.iter().any(|id| id == original) {
                ids.push(original.to_owned());
            }
        }
        if ids.len() >= MAX_STATUSES {
            break;
        }
    }
    ids.truncate(MAX_STATUSES);
    let scheduled = ids.len();
    for status_id in ids {
        let state = state.clone();
        tokio::spawn(async move {
            let Ok(_permit) = semaphore().acquire().await else {
                return;
            };
            let pool = state.store().pool();
            let rows = match media::claim_status_previews(pool, &status_id).await {
                Ok(rows) => rows,
                Err(error) => {
                    tracing::debug!(status = %status_id, %error, "could not claim on-demand media previews");
                    return;
                }
            };
            for row in rows {
                if !needs_preview(&row) {
                    continue;
                }
                enrich_row(&state, &row).await;
            }
        });
    }
    scheduled
}

/// Local-origin URL prefixes used by the incremental sweep's "still external" SQL
/// predicates. They mirror `federated_media::is_local_url`: a stored URL is skipped when
/// it is a relative path or belongs to this instance's origin or domain.
struct LocalUrlPatterns {
    media_prefix: String,
    origin_prefix: String,
    domain_https: String,
    domain_http: String,
}

impl LocalUrlPatterns {
    fn for_state(state: &AppState) -> Self {
        let instance = state.instance();
        let base = instance.base_url.trim_end_matches('/');
        Self {
            media_prefix: format!("{base}/media/"),
            origin_prefix: format!("{base}/"),
            domain_https: format!("https://{}/", instance.domain),
            domain_http: format!("http://{}/", instance.domain),
        }
    }
}

fn external_url_sql(expr: &str) -> String {
    format!(
        "(({expr}) LIKE 'http://%' OR ({expr}) LIKE 'https://%') \
         AND ({expr}) NOT LIKE $3 || '%' \
         AND ({expr}) NOT LIKE $4 || '%' \
         AND ({expr}) NOT LIKE $5 || '%' \
         AND ({expr}) NOT LIKE $6 || '%'"
    )
}

/// Remote accounts missing a local avatar/header ref or carrying external asset URLs in
/// their profile JSON. Paused domains are excluded in SQL so those rows never churn.
fn accounts_needing_asset_federation_sql() -> String {
    let emoji = external_url_sql("e->>'url'");
    let role = external_url_sql("r->>'icon_url'");
    let deco = external_url_sql("d->>'url'");
    format!(
        "SELECT a.id FROM account a \
         WHERE a.deleted_at IS NULL AND a.domain IS NOT NULL \
           AND ($1::text IS NULL OR a.id < $1) \
           AND NOT EXISTS ( \
               SELECT 1 FROM domain_pause dp \
                WHERE dp.domain = a.domain::text \
                  AND (dp.expires_at IS NULL OR dp.expires_at > now()) \
           ) \
           AND ( \
               (NULLIF(BTRIM(COALESCE(a.avatar_url, '')), '') IS NOT NULL AND a.avatar_ref IS NULL) \
               OR (NULLIF(BTRIM(COALESCE(a.header_url, '')), '') IS NOT NULL AND a.header_ref IS NULL) \
               OR EXISTS ( \
                   SELECT 1 FROM jsonb_array_elements( \
                       CASE WHEN jsonb_typeof(a.emojis) = 'array' THEN a.emojis ELSE '[]'::jsonb END \
                   ) e WHERE (e->>'url') IS NOT NULL AND {emoji} \
               ) \
               OR EXISTS ( \
                   SELECT 1 FROM jsonb_array_elements( \
                       CASE WHEN jsonb_typeof(a.roles) = 'array' THEN a.roles ELSE '[]'::jsonb END \
                   ) r WHERE (r->>'icon_url') IS NOT NULL AND {role} \
               ) \
               OR EXISTS ( \
                   SELECT 1 FROM jsonb_array_elements( \
                       CASE WHEN jsonb_typeof(a.avatar_decorations) = 'array' \
                            THEN a.avatar_decorations ELSE '[]'::jsonb END \
                   ) d WHERE (d->>'url') IS NOT NULL AND {deco} \
               ) \
           ) \
         ORDER BY a.id DESC LIMIT $2"
    )
}

/// Live remote statuses whose `status_emoji` rows or `remote_reaction_emojis` map still
/// contain an external URL. Paused author domains are excluded in SQL.
fn statuses_needing_emoji_federation_sql() -> String {
    let se = external_url_sql("se.url");
    let map = external_url_sql("r.value");
    format!(
        "SELECT s.id, s.account_id FROM status s \
         WHERE s.deleted_at IS NULL AND NOT s.local \
           AND ($1::text IS NULL OR s.id < $1) \
           AND NOT EXISTS ( \
               SELECT 1 FROM account a JOIN domain_pause dp ON dp.domain = a.domain::text \
                WHERE a.id = s.account_id \
                  AND (dp.expires_at IS NULL OR dp.expires_at > now()) \
           ) \
           AND ( \
               EXISTS (SELECT 1 FROM status_emoji se WHERE se.status_id = s.id AND {se}) \
               OR EXISTS ( \
                   SELECT 1 FROM jsonb_each_text( \
                       CASE WHEN jsonb_typeof(s.remote_reaction_emojis) = 'object' \
                            THEN s.remote_reaction_emojis ELSE '{{}}'::jsonb END \
                   ) r WHERE {map} \
               ) \
           ) \
         ORDER BY s.id DESC LIMIT $2"
    )
}

/// Remote Misskey note statuses whose stored text names a custom-emoji shortcode that has
/// no matching `status_emoji` row yet. Bounded by the caller's cursor and batch size so the
/// background repair sweep drains a backlog without scanning the whole table on every tick.
fn statuses_needing_content_emoji_sql() -> String {
    "SELECT s.id, s.account_id, s.uri, s.content, s.spoiler_text \
       FROM status s \
       JOIN account owner ON owner.id = s.account_id \
      WHERE s.deleted_at IS NULL AND NOT s.local \
        AND s.uri IS NOT NULL AND owner.domain IS NOT NULL \
        AND ($1::text IS NULL OR s.id < $1) \
        AND s.uri LIKE '%/notes/%' \
        AND NOT EXISTS ( \
            SELECT 1 FROM domain_pause dp \
             WHERE dp.domain = owner.domain::text \
               AND (dp.expires_at IS NULL OR dp.expires_at > now()) \
        ) \
        AND EXISTS ( \
            SELECT 1 FROM regexp_matches( \
                COALESCE(s.content, '') || ' ' || COALESCE(s.spoiler_text, ''), \
                ':[A-Za-z0-9_+-]*[A-Za-z][A-Za-z0-9_+-]*:', 'g' \
            ) AS m \
            WHERE NOT EXISTS ( \
                SELECT 1 FROM status_emoji se \
                 WHERE se.status_id = s.id AND se.shortcode = btrim(m[1], ':') \
            ) \
        ) \
      ORDER BY s.id DESC LIMIT $2"
        .to_owned()
}

/// Remote Misskey note statuses whose stored reaction map still holds legacy `:name@.:`
/// keys or names a custom `:name@host:` reaction whose emoji token is missing from
/// `remote_reaction_emojis`.
///
/// Rows refreshed within the retry window are skipped so a status whose origin cannot
/// supply a missing picture (or is down) is not polled on every 15-second sweep tick.
fn statuses_needing_reaction_map_repair_sql() -> String {
    format!(
        "SELECT s.id, s.uri \
           FROM status s \
           JOIN account owner ON owner.id = s.account_id \
          WHERE s.deleted_at IS NULL AND NOT s.local \
            AND s.uri IS NOT NULL AND s.reblog_of_id IS NULL \
            AND s.remote_reactions IS NOT NULL \
            AND jsonb_typeof(s.remote_reactions) = 'object' \
            AND s.remote_reactions <> '{{}}'::jsonb \
            AND ($1::text IS NULL OR s.id < $1) \
            AND NOT EXISTS ( \
                SELECT 1 FROM domain_pause dp \
                 WHERE dp.domain = owner.domain::text \
                   AND (dp.expires_at IS NULL OR dp.expires_at > now()) \
            ) \
            AND ( \
                s.remote_counts_at IS NULL \
                OR s.remote_counts_at < now() - interval '{REACTION_MAP_REPAIR_RETRY_MINUTES} minutes' \
            ) \
            AND ( \
                EXISTS ( \
                    SELECT 1 FROM jsonb_object_keys(s.remote_reactions) AS k \
                     WHERE k LIKE ':%@.:' \
                ) \
                OR EXISTS ( \
                    SELECT 1 FROM jsonb_object_keys(s.remote_reactions) AS k \
                     WHERE k LIKE ':%@%:%' \
                       AND length(k) > 4 \
                       AND NOT jsonb_exists( \
                           CASE WHEN jsonb_typeof(s.remote_reaction_emojis) = 'object' \
                                THEN s.remote_reaction_emojis \
                                ELSE '{{}}'::jsonb END, \
                           substring(k FROM 2 FOR length(k) - 2) \
                       ) \
                ) \
            ) \
          ORDER BY s.id DESC LIMIT $2"
    )
}

fn link_preview_urls_needing_federation_sql() -> String {
    let image = external_url_sql("card->>'image'");
    let favicon = external_url_sql("card->>'favicon'");
    format!(
        "SELECT url, card FROM link_preview_url \
         WHERE ($1::text IS NULL OR url < $1) \
           AND (((card->>'image') IS NOT NULL AND {image}) \
                OR ((card->>'favicon') IS NOT NULL AND {favicon})) \
         ORDER BY url DESC LIMIT $2"
    )
}

fn status_link_previews_needing_federation_sql() -> String {
    let image = external_url_sql("card->>'image'");
    let favicon = external_url_sql("card->>'favicon'");
    format!(
        "SELECT status_id, url, card FROM status_link_preview \
         WHERE ($1::text IS NULL OR status_id < $1) \
           AND (((card->>'image') IS NOT NULL AND {image}) \
                OR ((card->>'favicon') IS NOT NULL AND {favicon})) \
         ORDER BY status_id DESC LIMIT $2"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SweepDirection {
    /// Keyset queries walk `key < cursor ORDER BY key DESC`.
    Descending,
    /// Keyset queries walk `key > cursor ORDER BY key ASC`.
    Ascending,
}

#[derive(Debug, Clone, Copy)]
struct RetryEntry {
    attempts: u32,
    due: Instant,
}

/// Failed-key retry scheduler for one sweep query.
///
/// The normal cursor still advances so one broken row cannot stall the pass. Failed rows
/// remain here with a cooldown and, once due, override the query bound for one tick so the
/// row is re-read and retried before the full pass wraps. After
/// [`INCREMENTAL_MAX_FAILURE_ATTEMPTS`] failures the entry is dropped and the row waits
/// for the next pass instead of starving later rows indefinitely.
struct SweepRetries<K: Ord + Clone> {
    direction: SweepDirection,
    cooldown: Duration,
    entries: BTreeMap<K, RetryEntry>,
}

impl<K: Ord + Clone> SweepRetries<K> {
    fn new(direction: SweepDirection, cooldown: Duration) -> Self {
        Self {
            direction,
            cooldown,
            entries: BTreeMap::new(),
        }
    }

    fn due_anchor(&self, now: Instant) -> Option<K> {
        let due = |entry: &&RetryEntry| entry.due <= now;
        match self.direction {
            SweepDirection::Descending => self
                .entries
                .iter()
                .rev()
                .find(|(_, entry)| due(entry))
                .map(|(key, _)| key.clone()),
            SweepDirection::Ascending => self
                .entries
                .iter()
                .find(|(_, entry)| due(entry))
                .map(|(key, _)| key.clone()),
        }
    }

    fn record_failure(&mut self, key: K, now: Instant) {
        let attempts = self
            .entries
            .get(&key)
            .map_or(0, |entry| entry.attempts)
            .saturating_add(1);
        if attempts >= INCREMENTAL_MAX_FAILURE_ATTEMPTS {
            self.entries.remove(&key);
            return;
        }
        if !self.entries.contains_key(&key) && self.entries.len() >= INCREMENTAL_RETRY_CAP {
            self.entries.pop_first();
        }
        self.entries.insert(
            key,
            RetryEntry {
                attempts,
                due: now + self.cooldown,
            },
        );
    }

    fn record_success(&mut self, key: &K) {
        self.entries.remove(key);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Process-local cursors, failure/retry cooldown, and scheduled retries for the
/// incremental sweep.
struct IncrementalSweepState {
    account_cursor: Option<String>,
    status_cursor: Option<String>,
    content_emoji_cursor: Option<String>,
    reaction_map_cursor: Option<String>,
    emoji_cursor: Option<(String, String)>,
    link_url_cursor: Option<String>,
    status_card_cursor: Option<String>,
    recent: HashMap<String, Instant>,
    account_retries: SweepRetries<String>,
    status_retries: SweepRetries<String>,
    content_emoji_retries: SweepRetries<String>,
    reaction_map_retries: SweepRetries<String>,
    emoji_retries: SweepRetries<(String, String)>,
    link_url_retries: SweepRetries<String>,
    status_card_retries: SweepRetries<String>,
}

impl Default for IncrementalSweepState {
    fn default() -> Self {
        Self {
            account_cursor: None,
            status_cursor: None,
            content_emoji_cursor: None,
            reaction_map_cursor: None,
            emoji_cursor: None,
            link_url_cursor: None,
            status_card_cursor: None,
            recent: HashMap::new(),
            account_retries: SweepRetries::new(
                SweepDirection::Descending,
                INCREMENTAL_RETRY_COOLDOWN,
            ),
            status_retries: SweepRetries::new(
                SweepDirection::Descending,
                INCREMENTAL_RETRY_COOLDOWN,
            ),
            content_emoji_retries: SweepRetries::new(
                SweepDirection::Descending,
                INCREMENTAL_RETRY_COOLDOWN,
            ),
            reaction_map_retries: SweepRetries::new(
                SweepDirection::Descending,
                INCREMENTAL_RETRY_COOLDOWN,
            ),
            emoji_retries: SweepRetries::new(SweepDirection::Ascending, INCREMENTAL_RETRY_COOLDOWN),
            link_url_retries: SweepRetries::new(
                SweepDirection::Descending,
                INCREMENTAL_RETRY_COOLDOWN,
            ),
            status_card_retries: SweepRetries::new(
                SweepDirection::Descending,
                INCREMENTAL_RETRY_COOLDOWN,
            ),
        }
    }
}

impl IncrementalSweepState {
    fn prune_recent(&mut self) {
        self.recent
            .retain(|_, at| at.elapsed() < INCREMENTAL_RETRY_COOLDOWN);
        if self.recent.len() > INCREMENTAL_RECENT_CAP {
            let half = INCREMENTAL_RETRY_COOLDOWN / 2;
            self.recent.retain(|_, at| at.elapsed() < half);
        }
    }

    fn can_attempt(&mut self, key: &str) -> bool {
        self.prune_recent();
        self.recent
            .get(key)
            .is_none_or(|at| at.elapsed() >= INCREMENTAL_RETRY_COOLDOWN)
    }

    fn remember_attempt(&mut self, key: &str) {
        self.prune_recent();
        self.recent.insert(key.to_owned(), Instant::now());
    }
}

/// Upper bound that includes `key` itself in a `key < $1` keyset query.
fn inclusive_upper_bound(key: &str) -> String {
    let mut bound = String::with_capacity(key.len() + 4);
    bound.push_str(key);
    bound.push('\u{10FFFF}');
    bound
}

fn advance_desc_cursor(cursor: &mut Option<String>, last: &str) {
    if cursor
        .as_ref()
        .is_none_or(|current| last < current.as_str())
    {
        *cursor = Some(last.to_owned());
    }
}

fn advance_asc_tuple_cursor(cursor: &mut Option<(String, String)>, last: &(String, String)) {
    if cursor.as_ref().is_none_or(|current| last > current) {
        *cursor = Some(last.clone());
    }
}

fn preview_card_has_external_url(card: &Value, instance: &crate::state::InstanceConfig) -> bool {
    ["image", "favicon"].iter().any(|key| {
        card.get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(|url| !url.is_empty() && !federated_media::is_local_url(url, instance))
    })
}

async fn incremental_sweep(state: &AppState, sweep: &mut IncrementalSweepState) {
    let patterns = LocalUrlPatterns::for_state(state);
    let pool = state.store().pool();
    let media_root = crate::media::storage_dir();
    let fallback_owner: Option<String> = sqlx::query_scalar(
        "SELECT id FROM account WHERE local AND deleted_at IS NULL ORDER BY created_at ASC LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();

    // Content-emoji repair is newest-first and directly visible in posts/threads, so it
    // runs before the slow asset-federation sweeps can hold the loop for long stretches.
    sweep_content_emojis(state, sweep).await;
    sweep_reaction_maps(state, sweep).await;
    sweep_accounts(state, &patterns, sweep, &media_root).await;
    sweep_status_emojis(state, &patterns, sweep).await;
    sweep_custom_emojis(state, &patterns, sweep, fallback_owner.as_deref()).await;
    sweep_link_previews(state, &patterns, sweep, fallback_owner.as_deref()).await;
}

async fn sweep_accounts(
    state: &AppState,
    patterns: &LocalUrlPatterns,
    sweep: &mut IncrementalSweepState,
    media_root: &std::path::Path,
) {
    let pool = state.store().pool();
    let sql = accounts_needing_asset_federation_sql();
    let anchor = sweep.account_retries.due_anchor(Instant::now());
    let bound = anchor
        .clone()
        .or_else(|| sweep.account_cursor.clone())
        .map(|key| inclusive_upper_bound(&key));
    let rows: Vec<String> = match sqlx::query_scalar(&sql)
        .bind(bound.as_deref())
        .bind(INCREMENTAL_ACCOUNT_BATCH)
        .bind(&patterns.media_prefix)
        .bind(&patterns.origin_prefix)
        .bind(&patterns.domain_https)
        .bind(&patterns.domain_http)
        .fetch_all(pool)
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            tracing::debug!(%error, "incremental sweep could not list accounts needing asset federation");
            return;
        }
    };
    if rows.is_empty() {
        if let Some(anchor) = anchor {
            sweep.account_retries.record_success(&anchor);
        }
        sweep.account_cursor = None;
        return;
    }
    if let Some(anchor) = anchor.as_ref().filter(|anchor| !rows.contains(anchor)) {
        sweep.account_retries.record_success(anchor);
    }
    let accounts = match state.store().batch().accounts(&rows).run().await {
        Ok(outcome) => outcome.accounts,
        Err(error) => {
            tracing::debug!(%error, "incremental sweep could not read account batch");
            return;
        }
    };
    if let Some(last) = rows.last() {
        advance_desc_cursor(&mut sweep.account_cursor, last);
    }
    for id in &rows {
        let Some(account) = accounts.get(id) else {
            continue;
        };
        let key = format!("account:{id}");
        if !sweep.can_attempt(&key) {
            continue;
        }
        sweep.remember_attempt(&key);
        let outcome = recompute_account_row(state, media_root, account).await;
        if matches!(outcome, AccountRecomputeOutcome::Failed) {
            tracing::debug!(account = %id, "incremental sweep could not federate account assets");
            sweep
                .account_retries
                .record_failure(id.clone(), Instant::now());
        } else {
            sweep.account_retries.record_success(id);
        }
    }
}

async fn sweep_status_emojis(
    state: &AppState,
    patterns: &LocalUrlPatterns,
    sweep: &mut IncrementalSweepState,
) {
    let pool = state.store().pool();
    let sql = statuses_needing_emoji_federation_sql();
    let anchor = sweep.status_retries.due_anchor(Instant::now());
    let bound = anchor
        .clone()
        .or_else(|| sweep.status_cursor.clone())
        .map(|key| inclusive_upper_bound(&key));
    let rows: Vec<(String, String)> = match sqlx::query_as(&sql)
        .bind(bound.as_deref())
        .bind(INCREMENTAL_STATUS_BATCH)
        .bind(&patterns.media_prefix)
        .bind(&patterns.origin_prefix)
        .bind(&patterns.domain_https)
        .bind(&patterns.domain_http)
        .fetch_all(pool)
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            tracing::debug!(%error, "incremental sweep could not list statuses needing emoji federation");
            return;
        }
    };
    if rows.is_empty() {
        if let Some(anchor) = anchor {
            sweep.status_retries.record_success(&anchor);
        }
        sweep.status_cursor = None;
        return;
    }
    if let Some(anchor) = anchor
        .as_ref()
        .filter(|anchor| !rows.iter().any(|(id, _)| id == *anchor))
    {
        sweep.status_retries.record_success(anchor);
    }
    if let Some((last, _)) = rows.last() {
        advance_desc_cursor(&mut sweep.status_cursor, last);
    }
    for (status_id, account_id) in &rows {
        let key = format!("status:{status_id}");
        if !sweep.can_attempt(&key) {
            continue;
        }
        sweep.remember_attempt(&key);
        if federated_media::federate_status_emoji_urls(state, account_id, status_id).await {
            sweep.status_retries.record_success(status_id);
        } else {
            sweep
                .status_retries
                .record_failure(status_id.clone(), Instant::now());
        }
    }
}

/// Resolves local custom emoji named by stored Misskey note text into `status_emoji`
/// rows, bounded per tick and cooldown-throttled on failures.
async fn sweep_content_emojis(state: &AppState, sweep: &mut IncrementalSweepState) {
    let pool = state.store().pool();
    let sql = statuses_needing_content_emoji_sql();
    let anchor = sweep.content_emoji_retries.due_anchor(Instant::now());
    let bound = anchor
        .clone()
        .or_else(|| sweep.content_emoji_cursor.clone())
        .map(|key| inclusive_upper_bound(&key));
    let rows: Vec<(String, String, String, String, String)> = match sqlx::query_as(&sql)
        .bind(bound.as_deref())
        .bind(INCREMENTAL_CONTENT_EMOJI_BATCH)
        .fetch_all(pool)
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            tracing::debug!(%error, "incremental sweep could not list statuses missing content emoji");
            return;
        }
    };
    if rows.is_empty() {
        if let Some(anchor) = anchor {
            sweep.content_emoji_retries.record_success(&anchor);
        }
        sweep.content_emoji_cursor = None;
        return;
    }
    if let Some(anchor) = anchor
        .as_ref()
        .filter(|anchor| !rows.iter().any(|(id, ..)| id == *anchor))
    {
        sweep.content_emoji_retries.record_success(anchor);
    }
    if let Some((last, ..)) = rows.last() {
        advance_desc_cursor(&mut sweep.content_emoji_cursor, last);
    }
    let signer = crate::backfill::signer(state).await;
    for (status_id, account_id, uri, content, spoiler_text) in rows {
        let key = format!("content_emoji:{status_id}");
        if !sweep.can_attempt(&key) {
            continue;
        }
        sweep.remember_attempt(&key);
        let budget = crate::backfill::Budget::start(CONTENT_EMOJI_REPAIR_BUDGET);
        let repaired = repair_status_content_emojis(
            state,
            &status_id,
            &account_id,
            &uri,
            &content,
            &spoiler_text,
            signer.as_ref(),
            &budget,
        )
        .await;
        if repaired {
            sweep.content_emoji_retries.record_success(&status_id);
        } else {
            sweep
                .content_emoji_retries
                .record_failure(status_id, Instant::now());
        }
    }
}

/// Resolves and stores every local shortcode the stored status text names that has no
/// `status_emoji` row yet. Returns whether no unresolved shortcode remains.
#[allow(clippy::too_many_arguments)]
async fn repair_status_content_emojis(
    state: &AppState,
    status_id: &str,
    account_id: &str,
    uri: &str,
    content: &str,
    spoiler_text: &str,
    signer: Option<&crate::remote::Signer>,
    budget: &crate::backfill::Budget,
) -> bool {
    let Some(target) = crate::remote_counts::misskey_note_target(uri) else {
        return true;
    };
    let existing = nodus_server_store::statuses::emojis_of(state.store().pool(), status_id)
        .await
        .unwrap_or_default();
    let mut emoji_map = serde_json::Map::new();
    for emoji in existing {
        emoji_map.insert(emoji.shortcode, Value::String(emoji.url));
    }
    let mut document = serde_json::json!({
        "content": content,
        "summary": spoiler_text,
        "emojis": Value::Object(emoji_map),
    });
    if crate::backfill::missing_emoji_shortcodes(&document).is_empty() {
        return true;
    }
    crate::backfill::fill_missing_local_emojis(
        state,
        &target.origin,
        &target.host,
        Some(uri),
        &mut document,
        signer,
        budget,
    )
    .await;
    let emojis = crate::activitypub::status_emojis_from_document(&document);
    crate::backfill::merge_status_emojis(state, status_id, account_id, &emojis).await;
    crate::backfill::missing_emoji_shortcodes(&document).is_empty()
}

/// Re-reads a small batch of remote statuses whose stored reaction map is legacy or lacks
/// custom emoji pictures, updating `remote_reactions` and `remote_reaction_emojis` through
/// the same `notes/show` path a status read uses (bypassing the regular count TTL).
async fn sweep_reaction_maps(state: &AppState, sweep: &mut IncrementalSweepState) {
    let pool = state.store().pool();
    let sql = statuses_needing_reaction_map_repair_sql();
    let anchor = sweep.reaction_map_retries.due_anchor(Instant::now());
    let bound = anchor
        .clone()
        .or_else(|| sweep.reaction_map_cursor.clone())
        .map(|key| inclusive_upper_bound(&key));
    let rows: Vec<(String, String)> = match sqlx::query_as(&sql)
        .bind(bound.as_deref())
        .bind(INCREMENTAL_REACTION_MAP_BATCH)
        .fetch_all(pool)
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            tracing::debug!(%error, "incremental sweep could not list statuses needing reaction map repair");
            return;
        }
    };
    if rows.is_empty() {
        if let Some(anchor) = anchor {
            sweep.reaction_map_retries.record_success(&anchor);
        }
        sweep.reaction_map_cursor = None;
        return;
    }
    if let Some(anchor) = anchor
        .as_ref()
        .filter(|anchor| !rows.iter().any(|(id, _)| id == *anchor))
    {
        sweep.reaction_map_retries.record_success(anchor);
    }
    if let Some((last, _)) = rows.last() {
        advance_desc_cursor(&mut sweep.reaction_map_cursor, last);
    }
    for (status_id, uri) in rows {
        let key = format!("reaction_map:{status_id}");
        if !sweep.can_attempt(&key) {
            continue;
        }
        sweep.remember_attempt(&key);
        let Ok(Some(row)) = nodus_server_store::statuses::by_id(pool, &status_id).await else {
            sweep.reaction_map_retries.record_success(&status_id);
            continue;
        };
        let budget = crate::backfill::Budget::start(REACTION_MAP_REPAIR_BUDGET);
        let repaired = crate::remote_counts::repair_reaction_map(state, row, &budget).await;
        if repaired {
            sweep.reaction_map_retries.record_success(&status_id);
        } else {
            tracing::debug!(status = %status_id, uri = %uri, "reaction map repair read failed");
            sweep
                .reaction_map_retries
                .record_failure(status_id, Instant::now());
        }
    }
}

async fn sweep_custom_emojis(
    state: &AppState,
    patterns: &LocalUrlPatterns,
    sweep: &mut IncrementalSweepState,
    fallback_owner: Option<&str>,
) {
    let pool = state.store().pool();
    let anchor = sweep.emoji_retries.due_anchor(Instant::now());
    let after_owned: Option<(String, String)> = match anchor.as_ref() {
        Some((shortcode, host)) if !host.is_empty() => Some((shortcode.clone(), String::new())),
        Some(_) => None,
        None => sweep.emoji_cursor.clone(),
    };
    let after = after_owned
        .as_ref()
        .map(|(shortcode, host)| (shortcode.as_str(), host.as_str()));
    let rows = match collections::list_custom_emojis_needing_federation(
        pool,
        after,
        &patterns.media_prefix,
        &patterns.origin_prefix,
        &patterns.domain_https,
        &patterns.domain_http,
        INCREMENTAL_EMOJI_BATCH,
    )
    .await
    {
        Ok(rows) => rows,
        Err(error) => {
            tracing::debug!(%error, "incremental sweep could not list custom emoji needing federation");
            return;
        }
    };
    if rows.is_empty() {
        if let Some(anchor) = anchor {
            sweep.emoji_retries.record_success(&anchor);
        }
        sweep.emoji_cursor = None;
        return;
    }
    let anchor_key = anchor
        .as_ref()
        .map(|(shortcode, host)| (shortcode.clone(), host.clone()));
    if let Some(anchor_key) = anchor_key.as_ref().filter(|anchor_key| {
        !rows.iter().any(|row| {
            (row.shortcode.as_str(), row.host.as_str())
                == (anchor_key.0.as_str(), anchor_key.1.as_str())
        })
    }) {
        sweep.emoji_retries.record_success(anchor_key);
    }
    if let Some(last) = rows.last() {
        advance_asc_tuple_cursor(
            &mut sweep.emoji_cursor,
            &(last.shortcode.clone(), last.host.clone()),
        );
    }
    for row in rows {
        let key = format!("custom_emoji:{}@{}", row.host, row.shortcode);
        if !sweep.can_attempt(&key) {
            continue;
        }
        let Some(owner_id) = row.owner_account_id.as_deref().or(fallback_owner) else {
            continue;
        };
        sweep.remember_attempt(&key);
        let retry_key = (row.shortcode.clone(), row.host.clone());
        let local_url_only = federated_media::is_local_url(&row.url, state.instance());
        let media_id = federated_media::ingest_url(
            state,
            owner_id,
            &row.url,
            federated_media::ASSET_MAX_BYTES,
        )
        .await;
        if let Some(media_id) = media_id {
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
            let _ = media::add_media_reference(pool, &media_id, HOLDER_CUSTOM_EMOJI, &holder).await;
            sweep.emoji_retries.record_success(&retry_key);
        } else if local_url_only {
            sweep.emoji_retries.record_success(&retry_key);
        } else {
            sweep
                .emoji_retries
                .record_failure(retry_key, Instant::now());
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn sweep_link_previews(
    state: &AppState,
    patterns: &LocalUrlPatterns,
    sweep: &mut IncrementalSweepState,
    fallback_owner: Option<&str>,
) {
    let Some(owner_id) = fallback_owner else {
        return;
    };
    let pool = state.store().pool();
    let instance = state.instance();
    let sql = link_preview_urls_needing_federation_sql();
    let anchor = sweep.link_url_retries.due_anchor(Instant::now());
    let bound = anchor
        .clone()
        .or_else(|| sweep.link_url_cursor.clone())
        .map(|key| inclusive_upper_bound(&key));
    let rows: Vec<(String, Value)> = match sqlx::query_as(&sql)
        .bind(bound.as_deref())
        .bind(INCREMENTAL_LINK_URL_BATCH)
        .bind(&patterns.media_prefix)
        .bind(&patterns.origin_prefix)
        .bind(&patterns.domain_https)
        .bind(&patterns.domain_http)
        .fetch_all(pool)
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            tracing::debug!(%error, "incremental sweep could not list link preview URLs needing federation");
            return;
        }
    };
    if rows.is_empty() {
        if let Some(anchor) = anchor {
            sweep.link_url_retries.record_success(&anchor);
        }
        sweep.link_url_cursor = None;
    } else {
        if let Some(anchor) = anchor
            .as_ref()
            .filter(|anchor| !rows.iter().any(|(url, _)| url == *anchor))
        {
            sweep.link_url_retries.record_success(anchor);
        }
        if let Some((last, _)) = rows.last() {
            advance_desc_cursor(&mut sweep.link_url_cursor, last);
        }
        for (url, mut card) in rows {
            let key = format!("link_preview:{url}");
            if !sweep.can_attempt(&key) {
                continue;
            }
            sweep.remember_attempt(&key);
            if federated_media::federate_preview_image_fields(state, owner_id, &url, &mut card)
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
            }
            if preview_card_has_external_url(&card, instance) {
                sweep.link_url_retries.record_failure(url, Instant::now());
            } else {
                sweep.link_url_retries.record_success(&url);
            }
        }
    }

    let sql = status_link_previews_needing_federation_sql();
    let anchor = sweep.status_card_retries.due_anchor(Instant::now());
    let bound = anchor
        .clone()
        .or_else(|| sweep.status_card_cursor.clone())
        .map(|key| inclusive_upper_bound(&key));
    let rows: Vec<(String, String, Value)> = match sqlx::query_as(&sql)
        .bind(bound.as_deref())
        .bind(INCREMENTAL_STATUS_CARD_BATCH)
        .bind(&patterns.media_prefix)
        .bind(&patterns.origin_prefix)
        .bind(&patterns.domain_https)
        .bind(&patterns.domain_http)
        .fetch_all(pool)
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            tracing::debug!(%error, "incremental sweep could not list status preview cards needing federation");
            return;
        }
    };
    if rows.is_empty() {
        if let Some(anchor) = anchor {
            sweep.status_card_retries.record_success(&anchor);
        }
        sweep.status_card_cursor = None;
        return;
    }
    if let Some(anchor) = anchor
        .as_ref()
        .filter(|anchor| !rows.iter().any(|(status_id, _, _)| status_id == *anchor))
    {
        sweep.status_card_retries.record_success(anchor);
    }
    if let Some((last, _, _)) = rows.last() {
        advance_desc_cursor(&mut sweep.status_card_cursor, last);
    }
    for (status_id, url, mut card) in rows {
        let key = format!("status_link_preview:{status_id}");
        if !sweep.can_attempt(&key) {
            continue;
        }
        sweep.remember_attempt(&key);
        if federated_media::federate_preview_image_fields(state, owner_id, &url, &mut card).await {
            let _ = sqlx::query("UPDATE status_link_preview SET card = $2 WHERE status_id = $1")
                .bind(&status_id)
                .bind(&card)
                .execute(pool)
                .await;
            let _ = sqlx::query("UPDATE link_preview_url SET card = $2 WHERE url = $1")
                .bind(&url)
                .bind(&card)
                .execute(pool)
                .await;
        }
        if preview_card_has_external_url(&card, instance) {
            sweep
                .status_card_retries
                .record_failure(status_id, Instant::now());
        } else {
            sweep.status_card_retries.record_success(&status_id);
        }
    }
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
    let assets_failed = assets.failed;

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
    if assets_failed {
        AccountRecomputeOutcome::Failed
    } else if updated {
        AccountRecomputeOutcome::Updated
    } else {
        AccountRecomputeOutcome::Skipped
    }
}

/// Takes the cross-replica advisory lock for one sweep tick.
///
/// The lock is transaction-scoped, so committing or rolling back the returned transaction
/// releases it without leaking a session lock back into the connection pool.
async fn try_acquire_advisory_lock(
    pool: &sqlx::PgPool,
    key: i64,
) -> Result<Option<sqlx::Transaction<'static, sqlx::Postgres>>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
        .bind(key)
        .fetch_one(&mut *tx)
        .await?;
    if acquired {
        Ok(Some(tx))
    } else {
        tx.rollback().await?;
        Ok(None)
    }
}

async fn try_acquire_sweep_lock(
    pool: &sqlx::PgPool,
) -> Result<Option<sqlx::Transaction<'static, sqlx::Postgres>>, sqlx::Error> {
    try_acquire_advisory_lock(pool, MEDIA_SWEEP_LOCK_KEY).await
}

/// Local post attachments with no preview variant. Selecting on the long-lived preview
/// layer keeps completed attachments out of every pass and avoids re-encoding the
/// short-lived compressed layer after it expires.
const MISSING_VARIANT_ATTACHMENTS_SQL: &str =
    "SELECT m.id, m.digest, m.content_type, m.width, m.height \
     FROM media_attachment m \
     WHERE m.remote = false \
       AND m.status_id IS NOT NULL \
       AND m.quarantine_state <> 'quarantined' \
       AND (m.content_type LIKE 'image/%' OR m.content_type LIKE 'video/%') \
       AND ($1::text IS NULL OR m.id > $1) \
       AND NOT EXISTS ( \
           SELECT 1 FROM media_variant v \
            WHERE v.media_id = m.id AND v.layer = 'preview' \
       ) \
     ORDER BY m.id ASC \
     LIMIT $2";

#[derive(Debug, Clone, sqlx::FromRow)]
struct VariantBackfillRow {
    id: String,
    digest: String,
    content_type: String,
    width: Option<i32>,
    height: Option<i32>,
}

#[derive(Default)]
struct VariantBackfillState {
    cursor: Option<String>,
    cooldown: HashMap<String, Instant>,
}

impl VariantBackfillState {
    fn prune_cooldown(&mut self) {
        self.cooldown
            .retain(|_, at| at.elapsed() < VARIANT_BACKFILL_FAILURE_COOLDOWN);
        if self.cooldown.len() > INCREMENTAL_RECENT_CAP {
            let half = VARIANT_BACKFILL_FAILURE_COOLDOWN / 2;
            self.cooldown.retain(|_, at| at.elapsed() < half);
        }
    }

    fn cooling(&mut self, id: &str) -> bool {
        self.prune_cooldown();
        self.cooldown.contains_key(id)
    }

    fn cool(&mut self, id: &str) {
        self.prune_cooldown();
        self.cooldown.insert(id.to_owned(), Instant::now());
    }
}

async fn list_missing_variant_attachments(
    pool: &sqlx::PgPool,
    after: Option<&str>,
    limit: i64,
) -> Result<Vec<VariantBackfillRow>, sqlx::Error> {
    sqlx::query_as::<_, VariantBackfillRow>(MISSING_VARIANT_ATTACHMENTS_SQL)
        .bind(after)
        .bind(limit)
        .fetch_all(pool)
        .await
}

async fn backfill_attachment_variants_tick(
    pool: &sqlx::PgPool,
    sweep: &mut VariantBackfillState,
    media_root: &Path,
    variant_dir: &Path,
) -> usize {
    let rows = match list_missing_variant_attachments(
        pool,
        sweep.cursor.as_deref(),
        VARIANT_BACKFILL_BATCH,
    )
    .await
    {
        Ok(rows) => rows,
        Err(error) => {
            tracing::debug!(%error, "could not list attachments missing variants");
            return 0;
        }
    };
    if rows.is_empty() {
        sweep.cursor = None;
        return 0;
    }
    let page_len = rows.len();
    let last_id = rows.last().map(|row| row.id.clone());
    let mut pending = Vec::with_capacity(rows.len());
    for row in rows {
        if sweep.cooling(&row.id) {
            continue;
        }
        pending.push(row);
    }
    sweep.cursor = if page_len < usize::try_from(VARIANT_BACKFILL_BATCH).unwrap_or(usize::MAX) {
        None
    } else {
        last_id
    };
    if pending.is_empty() {
        return 0;
    }

    let sem = Arc::new(Semaphore::new(VARIANT_BACKFILL_CONCURRENCY));
    let mut tasks = tokio::task::JoinSet::new();
    for row in pending {
        let pool = pool.clone();
        let media_root = media_root.to_path_buf();
        let variant_dir = variant_dir.to_path_buf();
        let sem = Arc::clone(&sem);
        let row_id = row.id.clone();
        tasks.spawn(async move {
            let Ok(_permit) = sem.acquire().await else {
                return (row_id, false);
            };
            let rendered = render_backfill_row(&pool, &row, &media_root, &variant_dir).await;
            (row_id, rendered)
        });
    }
    let mut rendered = 0usize;
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok((_, true)) => rendered += 1,
            Ok((id, false)) => {
                tracing::debug!(media = %id, "attachment variant backfill failed; cooling down");
                sweep.cool(&id);
            }
            Err(error) => {
                tracing::debug!(%error, "attachment variant backfill task failed");
            }
        }
    }
    rendered
}

fn positive_dimension(value: Option<i32>) -> Option<u32> {
    value
        .and_then(|value| u32::try_from(value).ok())
        .filter(|value| *value > 0)
}

async fn backfill_dimensions(row: &VariantBackfillRow, source: &Path) -> Option<(u32, u32)> {
    let width = positive_dimension(row.width);
    let height = positive_dimension(row.height);
    if let (Some(width), Some(height)) = (width, height) {
        return Some((width, height));
    }
    let trimmed = row
        .content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim();
    let probed = if trimmed.starts_with("video/") {
        nodus_server_media::process::video_dimensions(source).await
    } else if trimmed.starts_with("image/") {
        match tokio::fs::read(source).await {
            Ok(bytes) => match nodus_server_media::process::image_dimensions(&bytes) {
                Some(dimensions) => Some(dimensions),
                None => nodus_server_media::process::video_thumbnail_preview(source)
                    .await
                    .ok()
                    .map(|preview| (preview.width, preview.height)),
            },
            Err(_) => None,
        }
    } else {
        None
    };
    match probed {
        Some((probed_width, probed_height)) if probed_width > 0 && probed_height > 0 => Some((
            width.unwrap_or(probed_width),
            height.unwrap_or(probed_height),
        )),
        _ => width.zip(height),
    }
}

async fn render_backfill_row(
    pool: &sqlx::PgPool,
    row: &VariantBackfillRow,
    media_root: &Path,
    variant_dir: &Path,
) -> bool {
    if !crate::media::is_digest(&row.digest) {
        tracing::debug!(
            media = %row.id,
            digest = %row.digest,
            "skipping variant backfill for a non-digest source"
        );
        return false;
    }
    let source = media_root.join(&row.digest);
    if tokio::fs::metadata(&source).await.is_err() {
        tracing::debug!(
            media = %row.id,
            digest = %row.digest,
            "attachment original is missing; skipping variant backfill"
        );
        return false;
    }
    let Some((width, height)) = backfill_dimensions(row, &source).await else {
        tracing::warn!(
            media = %row.id,
            content_type = %row.content_type,
            "skipping variant backfill: dimensions are unknown"
        );
        return false;
    };
    match crate::media::render_attachment_variants(
        pool,
        &row.id,
        &source,
        &row.digest,
        &row.content_type,
        width,
        height,
        variant_dir,
    )
    .await
    {
        Ok(()) => true,
        Err(error) => {
            tracing::debug!(media = %row.id, %error, "could not render backfilled attachment variants");
            false
        }
    }
}

/// Periodically renders missing preview/compressed variants for already-local post
/// attachments. One replica per tick is elected with a transaction-scoped advisory lock,
/// so two API replicas never encode the same batch at once.
pub(crate) async fn run_variant_backfill(state: AppState) {
    tokio::time::sleep(VARIANT_BACKFILL_STARTUP_DELAY).await;
    let mut interval = tokio::time::interval(VARIANT_BACKFILL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sweep = VariantBackfillState::default();
    loop {
        interval.tick().await;
        let pool = state.store().pool();
        match try_acquire_advisory_lock(pool, VARIANT_BACKFILL_LOCK_KEY).await {
            Ok(Some(tx)) => {
                let media_root = crate::media::storage_dir();
                let variant_dir = crate::media::variants_dir();
                let rendered =
                    backfill_attachment_variants_tick(pool, &mut sweep, &media_root, &variant_dir)
                        .await;
                if rendered > 0 {
                    tracing::debug!(rendered, "backfilled attachment media variants");
                }
                if let Err(error) = tx.commit().await {
                    tracing::debug!(%error, "could not release variant backfill advisory lock");
                }
            }
            Ok(None) => {
                tracing::debug!("another API replica holds the variant backfill lock");
            }
            Err(error) => {
                tracing::debug!(%error, "could not acquire variant backfill advisory lock");
            }
        }
    }
}

async fn run_sweep_tick(state: &AppState, sweep: &mut IncrementalSweepState) {
    // Metadata repairs (content/reaction emojis) are directly visible to readers and must
    // not queue behind slow media downloads and their retry backoffs.
    incremental_sweep(state, sweep).await;
    let rows = match media::claim_pending_remote_previews(state.store().pool(), SWEEP_BATCH).await {
        Ok(rows) => rows,
        Err(error) => {
            tracing::debug!(%error, "could not claim pending remote media previews");
            Vec::new()
        }
    };
    for (index, row) in rows.into_iter().enumerate() {
        if index > 0 {
            tokio::time::sleep(FETCH_SPACING).await;
        }
        let Ok(_permit) = semaphore().acquire().await else {
            return;
        };
        enrich_row(state, &row).await;
    }
}

/// Periodically claims pending remote attachments and federates them with gentle spacing
/// so remote CDNs are never overwhelmed. A PostgreSQL advisory lock makes only one API
/// replica run a sweep tick at a time; the lock is released at the end of every tick,
/// whether work ran, the batch was empty, or an error occurred.
pub(crate) async fn run(state: AppState) {
    tokio::time::sleep(STARTUP_DELAY).await;
    let mut interval = tokio::time::interval(SWEEP_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sweep = IncrementalSweepState::default();
    loop {
        interval.tick().await;
        let pool = state.store().pool();
        match try_acquire_sweep_lock(pool).await {
            Ok(Some(tx)) => {
                run_sweep_tick(&state, &mut sweep).await;
                if let Err(error) = tx.commit().await {
                    tracing::debug!(%error, "could not release media sweep advisory lock");
                }
            }
            Ok(None) => {
                tracing::debug!("another API replica holds the media sweep lock");
            }
            Err(error) => {
                tracing::debug!(%error, "could not acquire media sweep advisory lock");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use chrono::Utc;
    use sha2::Digest as _;

    use nodus_server_store::accounts::{self, NewAccount};
    use nodus_server_store::media::VariantRow;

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

    #[test]
    fn incremental_sweep_queries_narrow_to_missing_external_data_and_skip_pauses() {
        let accounts = accounts_needing_asset_federation_sql();
        assert!(accounts.contains("a.avatar_ref IS NULL"));
        assert!(accounts.contains("a.header_ref IS NULL"));
        assert!(accounts.contains("jsonb_array_elements"));
        assert!(accounts.contains("domain_pause"));
        assert!(accounts.contains("a.id < $1"));
        assert!(accounts.contains("ORDER BY a.id DESC"));
        assert!(accounts.contains("LIMIT $2"));

        let statuses = statuses_needing_emoji_federation_sql();
        assert!(statuses.contains("NOT s.local"));
        assert!(statuses.contains("status_emoji"));
        assert!(statuses.contains("remote_reaction_emojis"));
        assert!(statuses.contains("domain_pause"));
        assert!(statuses.contains("s.id < $1"));

        let content = statuses_needing_content_emoji_sql();
        assert!(content.contains("NOT s.local"));
        assert!(content.contains("/notes/"));
        assert!(content.contains("status_emoji"));
        assert!(content.contains("domain_pause"));
        assert!(content.contains("s.id < $1"));
        assert!(content.contains("LIMIT $2"));

        let reactions = statuses_needing_reaction_map_repair_sql();
        assert!(reactions.contains("NOT s.local"));
        assert!(reactions.contains("remote_reactions"));
        assert!(reactions.contains("remote_reaction_emojis"));
        assert!(reactions.contains("@.:"));
        assert!(reactions.contains("domain_pause"));
        assert!(reactions.contains("remote_counts_at"));
        assert!(reactions.contains("s.id < $1"));
        assert!(reactions.contains("LIMIT $2"));

        let links = link_preview_urls_needing_federation_sql();
        assert!(links.contains("card->>'image'"));
        assert!(links.contains("card->>'favicon'"));
        assert!(links.contains("url < $1"));
        assert!(links.contains("NOT LIKE $3"));

        let cards = status_link_previews_needing_federation_sql();
        assert!(cards.contains("status_id < $1"));
        assert!(cards.contains("card->>'image'"));
    }

    #[test]
    fn incremental_sweep_cooldown_skips_a_recently_failed_key() {
        let mut sweep = IncrementalSweepState::default();
        assert!(sweep.can_attempt("account:one"));
        sweep.remember_attempt("account:one");
        assert!(!sweep.can_attempt("account:one"));
        assert!(sweep.can_attempt("account:two"));
    }

    #[test]
    fn a_failed_key_is_retried_after_cooldown_without_blocking_the_scan() {
        let mut retries: SweepRetries<String> =
            SweepRetries::new(SweepDirection::Descending, Duration::from_secs(60));
        let start = Instant::now();
        retries.record_failure("03".to_owned(), start);
        assert_eq!(
            retries.due_anchor(start),
            None,
            "a cooling failure does not pin the query bound"
        );
        assert_eq!(retries.due_anchor(start + Duration::from_secs(59)), None);
        assert_eq!(
            retries.due_anchor(start + Duration::from_secs(60)),
            Some("03".to_owned()),
            "once the cooldown ends the failed key becomes the retry anchor"
        );
        retries.record_success(&"03".to_owned());
        assert_eq!(retries.due_anchor(start + Duration::from_secs(60)), None);
        assert_eq!(retries.len(), 0);
    }

    #[test]
    fn repeated_failures_drop_out_so_permanently_broken_rows_do_not_starve() {
        let mut retries: SweepRetries<String> =
            SweepRetries::new(SweepDirection::Descending, Duration::from_secs(60));
        let start = Instant::now();
        retries.record_failure("broken".to_owned(), start);
        assert_eq!(
            retries.due_anchor(start + Duration::from_secs(60)),
            Some("broken".to_owned())
        );
        retries.record_failure("broken".to_owned(), start + Duration::from_secs(60));
        assert_eq!(
            retries.due_anchor(start + Duration::from_secs(120)),
            Some("broken".to_owned())
        );
        retries.record_failure("broken".to_owned(), start + Duration::from_secs(120));
        assert_eq!(
            retries.due_anchor(start + Duration::from_secs(180)),
            None,
            "after the attempt budget is spent the cursor advances until the next pass"
        );
        assert_eq!(retries.len(), 0);
    }

    #[test]
    fn retry_anchor_picks_the_edge_of_the_scan_for_each_direction() {
        let start = Instant::now();
        let mut descending: SweepRetries<String> =
            SweepRetries::new(SweepDirection::Descending, Duration::from_secs(1));
        descending.record_failure("10".to_owned(), start);
        descending.record_failure("30".to_owned(), start);
        descending.record_failure("20".to_owned(), start);
        assert_eq!(
            descending.due_anchor(start + Duration::from_secs(1)),
            Some("30".to_owned()),
            "descending queries start at the highest due key so lower due keys are included"
        );

        let mut ascending: SweepRetries<(String, String)> =
            SweepRetries::new(SweepDirection::Ascending, Duration::from_secs(1));
        ascending.record_failure(("a".to_owned(), "z.test".to_owned()), start);
        ascending.record_failure(("c".to_owned(), "x.test".to_owned()), start);
        ascending.record_failure(("b".to_owned(), "y.test".to_owned()), start);
        assert_eq!(
            ascending.due_anchor(start + Duration::from_secs(1)),
            Some(("a".to_owned(), "z.test".to_owned())),
            "ascending queries start at the lowest due key so higher due keys are included"
        );
    }

    #[test]
    fn inclusive_upper_bound_stays_just_above_the_anchor() {
        let bound = inclusive_upper_bound("abc");
        assert!(bound.starts_with("abc"));
        assert!(bound.as_str() > "abc");
        assert!("abd" > bound.as_str());
        assert!("abb" < bound.as_str());
    }

    #[test]
    fn preview_card_external_url_detection_matches_local_urls() {
        let instance = crate::state::InstanceConfig {
            domain: "social.test".to_owned(),
            base_url: "https://social.test".to_owned(),
            title: "Nodus test".to_owned(),
            description: String::new(),
            contact_email: None,
            api_version: "4.3.0".to_owned(),
            version: "0.1.0".to_owned(),
            registrations_open: false,
        };
        assert!(!preview_card_has_external_url(
            &serde_json::json!({
                "image": "https://social.test/media/01J00000000000000000000000",
                "favicon": "/media/01J00000000000000000000001"
            }),
            &instance
        ));
        assert!(preview_card_has_external_url(
            &serde_json::json!({ "image": "https://cdn.example/pic.png" }),
            &instance
        ));
        assert!(preview_card_has_external_url(
            &serde_json::json!({ "favicon": "https://cdn.example/favicon.ico" }),
            &instance
        ));
        assert!(!preview_card_has_external_url(
            &serde_json::json!({}),
            &instance
        ));
    }

    #[tokio::test]
    async fn advisory_sweep_lock_allows_one_holder_at_a_time() {
        let Ok(url) = std::env::var("DATABASE_URL") else {
            return;
        };
        let Ok(pool) = sqlx::PgPool::connect(&url).await else {
            return;
        };
        let first = try_acquire_sweep_lock(&pool)
            .await
            .expect("lock query")
            .expect("first replica holds the sweep lock");
        let second = try_acquire_sweep_lock(&pool)
            .await
            .expect("second lock query");
        assert!(
            second.is_none(),
            "a second replica must skip the tick while the lock is held"
        );
        first.commit().await.expect("release the sweep lock");
        let third = try_acquire_sweep_lock(&pool)
            .await
            .expect("third lock query")
            .expect("lock is released at the end of the tick");
        third.rollback().await.expect("release the third lock");
    }

    #[test]
    fn missing_variant_query_targets_local_post_media_without_preview() {
        let sql = MISSING_VARIANT_ATTACHMENTS_SQL;
        assert!(sql.contains("m.remote = false"));
        assert!(sql.contains("m.status_id IS NOT NULL"));
        assert!(sql.contains("v.layer = 'preview'"));
        assert!(sql.contains("NOT EXISTS"));
        assert!(sql.contains("m.id > $1"));
        assert!(sql.contains("ORDER BY m.id ASC"));
        assert!(sql.contains("LIMIT $2"));
    }

    #[test]
    fn variant_backfill_cooldown_skips_a_recent_failure() {
        let mut sweep = VariantBackfillState::default();
        assert!(!sweep.cooling("row-a"));
        sweep.cool("row-a");
        assert!(sweep.cooling("row-a"));
        assert!(!sweep.cooling("row-b"));
    }

    fn backfill_test_png(width: u32, height: u32) -> Vec<u8> {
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

    fn hex_lower(bytes: &[u8]) -> String {
        use std::fmt::Write as _;
        let mut out = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            let _ = write!(out, "{byte:02x}");
        }
        out
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert_post_media(
        pool: &sqlx::PgPool,
        account_id: &str,
        status_id: &str,
        id: &str,
        digest: &str,
        content_type: &str,
        size: i64,
        width: Option<i32>,
        height: Option<i32>,
    ) {
        media::insert(
            pool,
            &MediaRow {
                id: id.to_owned(),
                account_id: account_id.to_owned(),
                status_id: Some(status_id.to_owned()),
                digest: digest.to_owned(),
                content_type: content_type.to_owned(),
                size,
                width,
                height,
                blurhash: None,
                description: String::new(),
                sensitive: false,
                lossless: false,
                processing_state: "ready".to_owned(),
                processing_progress: 100,
                processing_error: None,
                original_pruned: false,
                remote: false,
                content_hash: None,
                perceptual_hash: None,
                quarantine_state: "none".to_owned(),
                quarantine_set: None,
                remote_url: None,
                created_at: Utc::now(),
            },
        )
        .await
        .unwrap();
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn backfill_renders_missing_variants_and_skips_completed_rows(pool: sqlx::PgPool) {
        let dir = std::env::temp_dir().join(format!("nodus-api-variant-backfill-{}", Id::new()));
        let media_root = dir.join("media");
        let variant_dir = dir.join("variants");
        tokio::fs::create_dir_all(&media_root).await.unwrap();

        let account = accounts::insert(
            &pool,
            &NewAccount {
                username: &format!("backfill_{}", Id::new()),
                display_name: "Variant Backfill",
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

        let png = backfill_test_png(800, 600);
        let missing_id = Id::new().to_string();
        let missing_digest = hex_lower(&sha2::Sha256::digest(&png));
        tokio::fs::write(media_root.join(&missing_digest), &png)
            .await
            .unwrap();
        insert_post_media(
            &pool,
            &account.id,
            &status_id,
            &missing_id,
            &missing_digest,
            "image/png",
            i64::try_from(png.len()).unwrap(),
            None,
            None,
        )
        .await;

        let completed_id = Id::new().to_string();
        let completed_digest = "b".repeat(64);
        insert_post_media(
            &pool,
            &account.id,
            &status_id,
            &completed_id,
            &completed_digest,
            "image/png",
            10,
            Some(10),
            Some(10),
        )
        .await;
        let now = Utc::now();
        let dummy = |layer: &str| VariantRow {
            media_id: completed_id.clone(),
            layer: layer.to_owned(),
            max_edge: 64,
            object_key: format!("media/{completed_digest}/{layer}/dummy"),
            content_type: "image/webp".to_owned(),
            digest: "d".repeat(64),
            size: 4,
            width: Some(10),
            height: Some(10),
            expires_at: None,
            created_at: now,
        };
        media::replace_variants(
            &pool,
            &completed_id,
            &[dummy("preview"), dummy("compressed")],
        )
        .await
        .unwrap();

        let preview_only_id = Id::new().to_string();
        insert_post_media(
            &pool,
            &account.id,
            &status_id,
            &preview_only_id,
            &"e".repeat(64),
            "image/png",
            10,
            Some(10),
            Some(10),
        )
        .await;
        media::replace_variants(
            &pool,
            &preview_only_id,
            &[VariantRow {
                media_id: preview_only_id.clone(),
                ..dummy("preview")
            }],
        )
        .await
        .unwrap();

        let selected = list_missing_variant_attachments(&pool, None, 100)
            .await
            .unwrap();
        assert_eq!(
            selected
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec![missing_id.as_str()],
            "rows that already have preview/compressed must not be selected"
        );

        let mut sweep = VariantBackfillState::default();
        let rendered =
            backfill_attachment_variants_tick(&pool, &mut sweep, &media_root, &variant_dir).await;
        assert_eq!(rendered, 1, "only the row missing variants is rendered");

        let variants = media::variants(&pool, &missing_id).await.unwrap();
        assert_eq!(variants.len(), 2);
        let preview = variants
            .iter()
            .find(|variant| variant.layer == "preview")
            .expect("preview variant row");
        let compressed = variants
            .iter()
            .find(|variant| variant.layer == "compressed")
            .expect("compressed variant row");
        assert_ne!(preview.digest, compressed.digest);
        assert_ne!(preview.digest, missing_digest);
        assert!(variant_dir.join(&preview.digest).exists());
        assert!(variant_dir.join(&compressed.digest).exists());

        let completed_variants = media::variants(&pool, &completed_id).await.unwrap();
        assert_eq!(completed_variants.len(), 2);
        assert!(completed_variants
            .iter()
            .all(|variant| variant.digest == "d".repeat(64)));

        let rendered_again =
            backfill_attachment_variants_tick(&pool, &mut sweep, &media_root, &variant_dir).await;
        assert_eq!(
            rendered_again, 0,
            "rows that have preview and compressed are not selected again"
        );

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn content_emoji_repair_sweep_resolves_missing_local_shortcodes(pool: sqlx::PgPool) {
        use nodus_server_store::accounts::RemoteAccount;
        use nodus_server_store::statuses::{self, NewRemoteStatus, StatusEmoji};

        let state = AppState::new(
            nodus_server_store::Store::from_pool(pool.clone()),
            crate::state::InstanceConfig {
                domain: "social.test".to_owned(),
                base_url: "https://social.test".to_owned(),
                title: "Nodus test".to_owned(),
                description: "A test instance".to_owned(),
                contact_email: None,
                api_version: "4.3.0".to_owned(),
                version: "0.1.0".to_owned(),
                registrations_open: false,
            },
        );
        let tag = Id::new().to_string().to_lowercase();
        let user_id = format!("uid{tag}");
        let account = accounts::upsert_remote(
            &pool,
            &RemoteAccount {
                uri: &format!("https://misskey.test/users/{user_id}"),
                username: &format!("sweep{tag}"),
                domain: "misskey.test",
                display_name: "Sweep",
                note: "",
                avatar_url: None,
                header_url: None,
                inbox_url: None,
                shared_inbox_url: None,
                public_key_pem: None,
                locked: false,
                bot: false,
            },
        )
        .await
        .expect("seed remote author");
        let status_id = Id::new().to_string();
        let status = statuses::upsert_remote(
            &pool,
            &NewRemoteStatus {
                id: &status_id,
                account_id: &account.id,
                uri: &format!("https://misskey.test/notes/note{tag}"),
                content: "hello :kept: :sweep_emoji: :second_emoji:",
                content_html: "<p>hello :kept: :sweep_emoji: :second_emoji:</p>",
                spoiler_text: "",
                sensitive: false,
                visibility: "public",
                in_reply_to_id: None,
                in_reply_to_account_id: None,
                created_at: Utc::now(),
                language: None,
            },
        )
        .await
        .expect("seed stored status");
        let kept_url = format!("https://social.test/media/kept-{tag}");
        statuses::replace_emojis(
            &pool,
            &status.id,
            &[StatusEmoji {
                shortcode: "kept".to_owned(),
                url: kept_url.clone(),
            }],
        )
        .await
        .expect("seed existing emoji");
        let sweep_url = format!("https://social.test/media/sweep-{tag}");
        let second_url = format!("https://social.test/media/second-{tag}");
        crate::backfill::misskey_test_hook::install(
            "misskey.test",
            "sweep_emoji",
            Some(&sweep_url),
        );
        crate::backfill::misskey_test_hook::install(
            "misskey.test",
            "second_emoji",
            Some(&second_url),
        );

        let mut sweep = IncrementalSweepState::default();
        sweep_content_emojis(&state, &mut sweep).await;
        let emojis = statuses::emojis_of(&pool, &status.id)
            .await
            .expect("read repaired emoji");
        assert_eq!(
            emojis.len(),
            3,
            "existing row kept, both missing resolved: {emojis:?}"
        );
        let by_code = |code: &str| {
            emojis
                .iter()
                .find(|emoji| emoji.shortcode == code)
                .unwrap_or_else(|| panic!("missing emoji {code}: {emojis:?}"))
        };
        assert_eq!(by_code("kept").url, kept_url);
        assert_eq!(by_code("sweep_emoji").url, sweep_url);
        assert_eq!(by_code("second_emoji").url, second_url);

        let mut again = IncrementalSweepState::default();
        sweep_content_emojis(&state, &mut again).await;
        assert_eq!(
            statuses::emojis_of(&pool, &status.id)
                .await
                .expect("read emoji after second sweep")
                .len(),
            3,
            "a completed status is not duplicated by the next sweep"
        );
        assert!(
            again.content_emoji_cursor.is_none(),
            "the query stops selecting a status whose tokens are resolved"
        );
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn reaction_map_repair_query_selects_only_legacy_or_missing_rows(pool: sqlx::PgPool) {
        use nodus_server_store::accounts::RemoteAccount;
        use nodus_server_store::statuses::{self, NewRemoteStatus};

        let tag = Id::new().to_string().to_lowercase();
        let account = accounts::upsert_remote(
            &pool,
            &RemoteAccount {
                uri: &format!("https://misskey.test/users/map{tag}"),
                username: &format!("map{tag}"),
                domain: "misskey.test",
                display_name: "Map",
                note: "",
                avatar_url: None,
                header_url: None,
                inbox_url: None,
                shared_inbox_url: None,
                public_key_pem: None,
                locked: false,
                bot: false,
            },
        )
        .await
        .expect("seed remote author");
        let seed = |id: String, reactions: serde_json::Value, emojis: serde_json::Value| {
            let pool = pool.clone();
            let account_id = account.id.clone();
            async move {
                let uri = format!("https://misskey.test/notes/{id}");
                statuses::upsert_remote(
                    &pool,
                    &NewRemoteStatus {
                        id: &id,
                        account_id: &account_id,
                        uri: &uri,
                        content: "reaction map",
                        content_html: "<p>reaction map</p>",
                        spoiler_text: "",
                        sensitive: false,
                        visibility: "public",
                        in_reply_to_id: None,
                        in_reply_to_account_id: None,
                        created_at: Utc::now(),
                        language: None,
                    },
                )
                .await
                .expect("seed remote note");
                sqlx::query(
                    "UPDATE status SET remote_reactions = $2, remote_reaction_emojis = $3, \
                            remote_counts_at = NULL WHERE id = $1",
                )
                .bind(&id)
                .bind(reactions)
                .bind(emojis)
                .execute(&pool)
                .await
                .expect("seed reaction map");
                id
            }
        };
        let legacy = seed(
            format!("legacy{tag}"),
            serde_json::json!({ ":blob@.:": 3 }),
            serde_json::json!({}),
        )
        .await;
        let missing = seed(
            format!("missing{tag}"),
            serde_json::json!({ ":blob@misskey.test:": 4 }),
            serde_json::json!({}),
        )
        .await;
        let complete = seed(
            format!("complete{tag}"),
            serde_json::json!({ ":blob@misskey.test:": 4 }),
            serde_json::json!({ "blob@misskey.test": "https://cdn.misskey.test/blob.webp" }),
        )
        .await;
        let fresh = seed(
            format!("fresh{tag}"),
            serde_json::json!({ ":blob@.:": 3 }),
            serde_json::json!({}),
        )
        .await;
        sqlx::query("UPDATE status SET remote_counts_at = now() WHERE id = $1")
            .bind(&fresh)
            .execute(&pool)
            .await
            .expect("stamp fresh read");

        let sql = statuses_needing_reaction_map_repair_sql();
        let selected: Vec<(String, String)> = sqlx::query_as(&sql)
            .bind(Option::<String>::None)
            .bind(INCREMENTAL_REACTION_MAP_BATCH)
            .fetch_all(&pool)
            .await
            .expect("list reaction maps needing repair");
        let selected: Vec<&str> = selected.iter().map(|(id, _)| id.as_str()).collect();
        assert!(selected.contains(&legacy.as_str()), "{selected:?}");
        assert!(selected.contains(&missing.as_str()), "{selected:?}");
        assert!(!selected.contains(&complete.as_str()), "{selected:?}");
        assert!(
            !selected.contains(&fresh.as_str()),
            "a row read inside the retry window is not polled hot: {selected:?}"
        );

        for id in [&legacy, &missing] {
            sqlx::query("UPDATE status SET remote_counts_at = now() WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await
                .expect("stamp repaired read");
        }
        let remaining: Vec<(String, String)> = sqlx::query_as(&sql)
            .bind(Option::<String>::None)
            .bind(INCREMENTAL_REACTION_MAP_BATCH)
            .fetch_all(&pool)
            .await
            .expect("list reaction maps after refresh");
        assert!(
            remaining.is_empty(),
            "freshly refreshed rows wait out the retry window: {remaining:?}"
        );
    }
}
