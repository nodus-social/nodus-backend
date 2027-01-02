//! On-demand and background backfill of remote statuses' boost (`reblogged_by` / `shares`) graphs.
//!
//! Misskey-compatible instances expose `POST /api/notes/renotes` returning up to 100 renote
//! records per request with `untilId` cursor pagination, so that path is preferred when the
//! status URI has the `https://{host}/notes/{note_id}` shape. Every other server (and any
//! Misskey server that refuses the native endpoint) falls back to walking the ActivityPub
//! `shares` (or `announces`) `OrderedCollection` pages.
//!
//! Progress is persisted via [`nodus_server_store::boosts`] (`backfill_state`,
//! `save_backfill_cursor`, `mark_backfill_complete`) so background walks resume cleanly
//! across restarts and never diff-stop until the initial full backfill has completed.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use nodus_server_store::accounts::RemoteAccount;
use nodus_server_store::statuses::StatusRow;
use serde_json::Value;

use super::{fetchable_url, same_origin_url, signer, Budget, DOCUMENT_ACCEPT};
use crate::remote::{self, Signer};
use crate::roles::{self, AccountRole, AvatarDecoration};
use crate::state::AppState;

/// Maximum booster actor URIs resolved and linked synchronously per ActivityPub request.
const SYNC_MAX_ITEMS: usize = 10;
/// Maximum collection pages walked synchronously per ActivityPub request.
const SYNC_MAX_PAGES: usize = 1;
/// Maximum items requested synchronously on the first Misskey `/api/notes/renotes` load.
const MISSKEY_SYNC_LIMIT: usize = 10;
/// Maximum items requested per Misskey `/api/notes/renotes` page during background catchup.
const MISSKEY_PAGE_LIMIT: usize = 100;
/// Maximum collection pages walked by a detached background walker per burst.
const BG_MAX_PAGES: usize = 30;
/// Polite pause between consecutive pages during a background walk (~0.83 req/s per host).
const BG_PAGE_DELAY: Duration = Duration::from_millis(1200);
/// Polite pause between uncached ActivityPub actor fetches.
const ACTOR_FETCH_DELAY: Duration = Duration::from_millis(250);
/// Maximum concurrent actor resolutions while linking an ActivityPub page.
const MAX_CONCURRENCY: usize = 2;
/// Minimum host cooldown after receiving HTTP 429 or 503.
const MIN_COOLDOWN_SECS: u64 = 30;
/// Maximum host cooldown clamped from a `Retry-After` header.
const MAX_COOLDOWN_SECS: u64 = 900;
/// How long a remote boost graph walk is cached before asking the peer again.
const BOOST_TTL: Duration = Duration::from_secs(5 * 60);
/// Maximum time spent fetching the synchronous first page of a remote boost graph.
const SYNC_BUDGET: Duration = Duration::from_secs(6);
/// Wall-clock budget for one background boost graph walk.
const BG_BUDGET: Duration = Duration::from_secs(300);

static RECENT: LazyLock<Mutex<HashMap<String, Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static BG_IN_FLIGHT: LazyLock<Mutex<HashSet<String>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));
static HOST_BG_LOCKS: LazyLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static HOST_COOLDOWN: LazyLock<Mutex<HashMap<String, Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn host_bg_lock(host: &str) -> Arc<tokio::sync::Mutex<()>> {
    let key = host.trim().to_ascii_lowercase();
    let Ok(mut guard) = HOST_BG_LOCKS.lock() else {
        return Arc::new(tokio::sync::Mutex::new(()));
    };
    if guard.len() > 2048 {
        guard.retain(|_, lock| Arc::strong_count(lock) > 1);
    }
    Arc::clone(
        guard
            .entry(key)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
    )
}

fn is_host_cooling_down(host: &str) -> bool {
    let key = host.trim().to_ascii_lowercase();
    let Ok(mut guard) = HOST_COOLDOWN.lock() else {
        return false;
    };
    match guard.get(&key).copied() {
        Some(until) if Instant::now() < until => true,
        Some(_) => {
            guard.remove(&key);
            false
        }
        None => false,
    }
}

fn record_host_cooldown(host: &str, duration: Duration) {
    let key = host.trim().to_ascii_lowercase();
    let Ok(mut guard) = HOST_COOLDOWN.lock() else {
        return;
    };
    if guard.len() > 2048 {
        let now = Instant::now();
        guard.retain(|_, until| *until > now);
    }
    let until = Instant::now() + duration;
    guard
        .entry(key)
        .and_modify(|existing| {
            if until > *existing {
                *existing = until;
            }
        })
        .or_insert(until);
}

fn parse_retry_after(header: Option<&str>, default_secs: u64) -> Duration {
    let secs = header
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .unwrap_or(default_secs)
        .clamp(MIN_COOLDOWN_SECS, MAX_COOLDOWN_SECS);
    Duration::from_secs(secs)
}

enum MisskeyPage {
    Items(Vec<Value>),
    RateLimited,
    Unavailable,
}

struct BgGuard {
    status_id: String,
}

impl Drop for BgGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = BG_IN_FLIGHT.lock() {
            guard.remove(&self.status_id);
        }
    }
}

fn try_acquire_bg(status_id: &str) -> Option<BgGuard> {
    let key = status_id.to_owned();
    let mut guard = BG_IN_FLIGHT.lock().ok()?;
    if guard.insert(key.clone()) {
        Some(BgGuard { status_id: key })
    } else {
        None
    }
}

/// Whether a background boost graph backfill walk is currently running for `status_id`.
pub(crate) fn is_backfill_in_flight(status_id: &str) -> bool {
    let Ok(guard) = BG_IN_FLIGHT.lock() else {
        return false;
    };
    guard.contains(status_id)
}

fn is_fresh(status_id: &str) -> bool {
    let Ok(guard) = RECENT.lock() else {
        return false;
    };
    guard
        .get(status_id)
        .is_some_and(|at| at.elapsed() < BOOST_TTL)
}

fn mark_fresh(status_id: &str) {
    if let Ok(mut guard) = RECENT.lock() {
        if guard.len() > 4096 {
            guard.retain(|_, at| at.elapsed() < BOOST_TTL);
        }
        guard.insert(status_id.to_owned(), Instant::now());
    }
}

/// Only diff-stop after the initial full boost collection walk has completed at least once.
fn should_diff_stop(completed_before: bool, new_edges: usize) -> bool {
    completed_before && new_edges == 0
}

fn non_empty_str(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

/// Parses an optional RFC 3339 source timestamp. `None` lets the store fall back to the
/// boosted status's own time instead of stamping the backfill's wall-clock.
fn parse_rfc3339(value: Option<&Value>) -> Option<DateTime<Utc>> {
    value
        .and_then(Value::as_str)
        .and_then(|raw| DateTime::parse_from_rfc3339(raw.trim()).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

/// Parses a Misskey note URI of the shape `https://{host}/notes/{note_id}` into
/// `(origin, host, note_id)`. Rejects query strings, fragments, credentials, and extra
/// path segments.
fn misskey_note_target(uri: &str) -> Option<(String, String, String)> {
    let parsed = fetchable_url(uri)?;
    if parsed.scheme() != "https" || parsed.query().is_some() || parsed.fragment().is_some() {
        return None;
    }
    let host = parsed.host_str()?.to_ascii_lowercase();
    let note_id = parsed.path().strip_prefix("/notes/")?;
    if note_id.is_empty() || note_id.contains('/') {
        return None;
    }
    let origin = parsed.origin().ascii_serialization();
    Some((origin, host, note_id.to_owned()))
}

/// Extracts the `shares` (or `announces`) collection URL from an ActivityPub Note document.
fn extract_shares_url(doc: &Value) -> Option<String> {
    let field = doc.get("shares").or_else(|| doc.get("announces"))?;
    match field {
        Value::String(raw) => {
            let trimmed = raw.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        }
        Value::Object(map) => non_empty_str(map.get("id")),
        _ => None,
    }
}

#[derive(Debug, Clone)]
struct ParsedMisskeyRenote {
    entry_id: String,
    renote_uri: Option<String>,
    created_at: Option<DateTime<Utc>>,
    username: String,
    domain: String,
    display_name: String,
    note: String,
    avatar_url: Option<String>,
    header_url: Option<String>,
    bot: bool,
    locked: bool,
    uri: String,
    followers_count: Option<i64>,
    following_count: Option<i64>,
    statuses_count: Option<i64>,
    roles: Option<Vec<AccountRole>>,
    avatar_decorations: Option<Vec<AvatarDecoration>>,
    avatar_blurhash: Option<String>,
    banner_blurhash: Option<String>,
    emojis: Option<Value>,
    account_created_at: Option<DateTime<Utc>>,
}

fn parse_misskey_renote(
    item: &Value,
    origin: &str,
    origin_host: &str,
) -> Option<ParsedMisskeyRenote> {
    let entry_id = non_empty_str(item.get("id"))?;
    let user_val = item.get("user")?;
    let user = user_val.as_object()?;
    let username = non_empty_str(user.get("username"))?;
    let domain = non_empty_str(user.get("host")).unwrap_or_else(|| origin_host.trim().to_owned());
    if domain.is_empty() {
        return None;
    }
    let mk_id = non_empty_str(user.get("id"));
    let uri = non_empty_str(user.get("uri"))
        .filter(|s| s.starts_with("https://"))
        .or_else(|| mk_id.map(|id| format!("https://{domain}/users/{id}")))?;
    let renote_uri = non_empty_str(item.get("uri"))
        .filter(|s| s.starts_with("https://") || s.starts_with("http://"))
        .or_else(|| Some(format!("{origin}/notes/{entry_id}")));
    let created_at = parse_rfc3339(item.get("createdAt"));
    let display_name = non_empty_str(user.get("name")).unwrap_or_else(|| username.clone());
    let note = non_empty_str(user.get("description")).unwrap_or_default();
    let avatar_url = non_empty_str(user.get("avatarUrl")).filter(|s| s.starts_with("https://"));
    let header_url = non_empty_str(user.get("bannerUrl")).filter(|s| s.starts_with("https://"));
    let bot = user.get("isBot").and_then(Value::as_bool).unwrap_or(false);
    let locked = user
        .get("isLocked")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let followers_count = user.get("followersCount").and_then(Value::as_i64);
    let following_count = user.get("followingCount").and_then(Value::as_i64);
    let statuses_count = user.get("notesCount").and_then(Value::as_i64);
    let roles = roles::from_misskey_show(user_val);
    let avatar_decorations = roles::from_misskey_show_decorations(user_val);
    let avatar_blurhash = user
        .get("avatarBlurhash")
        .and_then(Value::as_str)
        .and_then(super::actor::blurhash_text);
    let banner_blurhash = user
        .get("bannerBlurhash")
        .and_then(Value::as_str)
        .and_then(super::actor::blurhash_text);
    let emojis = user
        .get("emojis")
        .map(|raw| crate::emoji::stored(&crate::emoji::from_misskey_map(Some(raw))));
    let account_created_at = user
        .get("createdAt")
        .and_then(Value::as_str)
        .and_then(|raw| DateTime::parse_from_rfc3339(raw.trim()).ok())
        .map(|dt| dt.with_timezone(&Utc));
    Some(ParsedMisskeyRenote {
        entry_id,
        renote_uri,
        created_at,
        username,
        domain,
        display_name,
        note,
        avatar_url,
        header_url,
        bot,
        locked,
        uri,
        followers_count,
        following_count,
        statuses_count,
        roles,
        avatar_decorations,
        avatar_blurhash,
        banner_blurhash,
        emojis,
        account_created_at,
    })
}

#[allow(clippy::too_many_arguments)]
async fn fetch_misskey_renotes_page(
    state: &AppState,
    origin: &str,
    host: &str,
    note_id: &str,
    until_id: Option<&str>,
    limit: usize,
    signer: Option<&Signer>,
    budget: &Budget,
) -> MisskeyPage {
    let path = "/api/notes/renotes";
    let Ok(url) = url::Url::parse(&format!("{origin}{path}")) else {
        return MisskeyPage::Unavailable;
    };
    let Some(_permit) = state.remote_budget().acquire(host).await else {
        budget.refuse();
        return MisskeyPage::Unavailable;
    };
    let Ok(client) = remote::client_for(&url).await else {
        return MisskeyPage::Unavailable;
    };
    let mut payload = serde_json::json!({
        "noteId": note_id,
        "limit": limit,
    });
    if let Some(cursor) = until_id {
        if let Some(map) = payload.as_object_mut() {
            map.insert("untilId".to_owned(), Value::String(cursor.to_owned()));
        }
    }
    let body = payload.to_string();
    let mut request = client
        .post(url.as_str())
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    if let Some(signer) = signer {
        if let Some(headers) = remote::sign_request(signer, "POST", path, host, body.as_bytes()) {
            for (name, value) in headers.pairs() {
                request = request.header(name, value);
            }
        }
    }
    let Some(left) = budget.left() else {
        return MisskeyPage::Unavailable;
    };
    let Ok(Ok(response)) = tokio::time::timeout(left, request.body(body).send()).await else {
        return MisskeyPage::Unavailable;
    };
    let status = response.status();
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || status == reqwest::StatusCode::SERVICE_UNAVAILABLE
    {
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok());
        let default_secs = if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            120
        } else {
            60
        };
        let wait = parse_retry_after(retry_after, default_secs);
        record_host_cooldown(host, wait);
        tracing::warn!(
            host = %host,
            status = %status.as_u16(),
            cooldown_secs = wait.as_secs(),
            "remote boost graph backfill hit rate limit; cooling down host"
        );
        return MisskeyPage::RateLimited;
    }
    if !status.is_success() {
        return MisskeyPage::Unavailable;
    }
    let Some(left) = budget.left() else {
        return MisskeyPage::Unavailable;
    };
    let Ok(Ok(answer)) = tokio::time::timeout(left, response.json::<Value>()).await else {
        return MisskeyPage::Unavailable;
    };
    match answer.as_array() {
        Some(items) => MisskeyPage::Items(items.clone()),
        None => MisskeyPage::Unavailable,
    }
}

#[allow(clippy::too_many_lines)]
async fn ingest_misskey_renotes_page(
    state: &AppState,
    status_id: &str,
    origin: &str,
    origin_host: &str,
    items: &[Value],
    sync_budget: Option<&Budget>,
) -> (usize, Option<String>) {
    let pool = state.store().pool();
    let local_domain = state.instance().domain.as_str();
    let mut new_edges = 0usize;
    let mut last_id: Option<String> = None;

    for item in items {
        let Some(mut entry) = parse_misskey_renote(item, origin, origin_host) else {
            if let Some(id) = non_empty_str(item.get("id")) {
                last_id = Some(id);
            }
            continue;
        };
        last_id = Some(entry.entry_id.clone());

        let account = if entry.domain.eq_ignore_ascii_case(local_domain) {
            match nodus_server_store::accounts::by_handle(pool, &entry.username, None).await {
                Ok(Some(row)) => row,
                _ => continue,
            }
        } else {
            let remote = RemoteAccount {
                uri: &entry.uri,
                username: &entry.username,
                domain: &entry.domain,
                display_name: &entry.display_name,
                note: &entry.note,
                avatar_url: entry.avatar_url.as_deref(),
                header_url: entry.header_url.as_deref(),
                inbox_url: None,
                shared_inbox_url: None,
                public_key_pem: None,
                locked: entry.locked,
                bot: entry.bot,
            };
            let Ok(row) = nodus_server_store::accounts::upsert_remote(pool, &remote).await else {
                continue;
            };
            if let Some(ref mut user_roles) = entry.roles {
                if let Some(budget) = sync_budget {
                    roles::populate_icon_blurhashes(state, user_roles, budget).await;
                } else {
                    roles::apply_cached_icon_blurhashes(user_roles);
                }
            }
            let stored_roles = entry.roles.as_deref().map(roles::stored);
            let stored_decorations = entry
                .avatar_decorations
                .as_deref()
                .map(roles::stored_decorations);
            if entry.followers_count.is_some()
                || entry.following_count.is_some()
                || entry.statuses_count.is_some()
                || stored_roles.is_some()
                || stored_decorations.is_some()
                || entry.avatar_blurhash.is_some()
                || entry.banner_blurhash.is_some()
                || entry.emojis.is_some()
                || entry.account_created_at.is_some()
            {
                let _ = sqlx::query(
                    "UPDATE account SET \
                        remote_followers_count = COALESCE($2, remote_followers_count), \
                        remote_following_count = COALESCE($3, remote_following_count), \
                        remote_statuses_count = COALESCE($4, remote_statuses_count), \
                        roles = COALESCE($5, roles), \
                        avatar_decorations = COALESCE($6, avatar_decorations), \
                        avatar_blurhash = COALESCE($7, avatar_blurhash), \
                        banner_blurhash = COALESCE($8, banner_blurhash), \
                        emojis = COALESCE($9, emojis), \
                        created_at = CASE WHEN $10 IS NOT NULL THEN LEAST(created_at, $10) ELSE created_at END \
                      WHERE id = $1",
                )
                .bind(&row.id)
                .bind(entry.followers_count)
                .bind(entry.following_count)
                .bind(entry.statuses_count)
                .bind(stored_roles.as_ref())
                .bind(stored_decorations.as_ref())
                .bind(entry.avatar_blurhash.as_deref())
                .bind(entry.banner_blurhash.as_deref())
                .bind(entry.emojis.as_ref())
                .bind(entry.account_created_at)
                .execute(pool)
                .await;
            }
            row
        };

        if let Ok(true) = nodus_server_store::boosts::record_edge(
            pool,
            status_id,
            &account.id,
            None,
            entry.renote_uri.as_deref(),
            false,
            entry.created_at,
        )
        .await
        {
            new_edges += 1;
        }
    }

    (new_edges, last_id)
}

#[allow(clippy::too_many_arguments)]
async fn walk_misskey_background(
    state: AppState,
    status_id: String,
    origin: String,
    host: String,
    note_id: String,
    start_cursor: String,
    completed_before: bool,
) {
    let Ok(_host_guard) = host_bg_lock(&host).try_lock_owned() else {
        tracing::debug!(
            status = %status_id,
            host = %host,
            "background misskey boost graph backfill deferred: host walk already active"
        );
        return;
    };
    let Some(permit) = super::try_background_permit() else {
        tracing::debug!(
            status = %status_id,
            "background misskey boost graph backfill deferred: pool full"
        );
        return;
    };
    let _permit = permit;
    let pool = state.store().pool();
    let budget = Budget::start(BG_BUDGET);
    let instance_signer = signer(&state).await;
    let mut cursor = Some(start_cursor);
    let mut total_processed = 0usize;

    for _ in 0..BG_MAX_PAGES {
        if budget.left().is_none() || is_host_cooling_down(&host) {
            break;
        }
        let Some(until_id) = cursor.take() else {
            let _ = nodus_server_store::boosts::mark_backfill_complete(pool, &status_id).await;
            break;
        };
        tokio::time::sleep(BG_PAGE_DELAY).await;
        if is_host_cooling_down(&host) {
            break;
        }
        let items = match fetch_misskey_renotes_page(
            &state,
            &origin,
            &host,
            &note_id,
            Some(&until_id),
            MISSKEY_PAGE_LIMIT,
            instance_signer.as_ref(),
            &budget,
        )
        .await
        {
            MisskeyPage::Items(items) => items,
            MisskeyPage::RateLimited | MisskeyPage::Unavailable => break,
        };
        if items.is_empty() {
            let _ = nodus_server_store::boosts::mark_backfill_complete(pool, &status_id).await;
            break;
        }
        let page_len = items.len();
        let (new_edges, last_id) =
            ingest_misskey_renotes_page(&state, &status_id, &origin, &host, &items, None).await;
        total_processed += page_len;
        if page_len < MISSKEY_PAGE_LIMIT || last_id.is_none() {
            let _ = nodus_server_store::boosts::mark_backfill_complete(pool, &status_id).await;
            tracing::debug!(
                status = %status_id,
                total_processed,
                "background misskey boost graph backfill completed"
            );
            break;
        }
        let _ =
            nodus_server_store::boosts::save_backfill_cursor(pool, &status_id, last_id.as_deref())
                .await;
        if should_diff_stop(completed_before, new_edges) {
            tracing::debug!(
                status = %status_id,
                total_processed,
                "background misskey boost graph backfill diff-stopped on known page"
            );
            break;
        }
        cursor = last_id;
    }
}

#[derive(Debug, Clone)]
struct BoostCollectionEntry {
    actor_uri: String,
    activity_uri: Option<String>,
    created_at: Option<DateTime<Utc>>,
}

fn extract_boost_entries(doc: &Value, out: &mut Vec<BoostCollectionEntry>, max_items: usize) {
    let items = doc
        .get("orderedItems")
        .or_else(|| doc.get("items"))
        .and_then(Value::as_array);
    let Some(items) = items else {
        return;
    };
    for item in items {
        if out.len() >= max_items {
            break;
        }
        let entry = match item {
            Value::String(raw) => {
                let actor_uri = raw.trim();
                if !actor_uri.starts_with("https://") {
                    continue;
                }
                BoostCollectionEntry {
                    actor_uri: actor_uri.to_owned(),
                    activity_uri: None,
                    created_at: None,
                }
            }
            Value::Object(map) => {
                let actor_uri = match map.get("actor") {
                    Some(Value::String(raw)) => Some(raw.trim().to_owned()),
                    Some(Value::Object(actor_obj)) => non_empty_str(actor_obj.get("id")),
                    _ => None,
                };
                let Some(actor_uri) = actor_uri.filter(|uri| uri.starts_with("https://")) else {
                    continue;
                };
                let activity_uri = non_empty_str(map.get("id"))
                    .filter(|uri| uri.starts_with("https://") || uri.starts_with("http://"));
                let created_at = parse_rfc3339(map.get("published"));
                BoostCollectionEntry {
                    actor_uri,
                    activity_uri,
                    created_at,
                }
            }
            _ => continue,
        };
        if !out
            .iter()
            .any(|existing| existing.actor_uri == entry.actor_uri)
        {
            out.push(entry);
        }
    }
}

async fn fetch_json(
    state: &AppState,
    url: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<Value> {
    let parsed = fetchable_url(url)?;
    let host = parsed.host_str()?;
    if is_host_cooling_down(host) {
        return None;
    }
    let left = budget.left()?;
    match tokio::time::timeout(
        left,
        remote::get(state, &parsed, host, DOCUMENT_ACCEPT, signer),
    )
    .await
    {
        Ok(Ok(value)) => Some(value),
        Ok(Err(err)) => {
            let msg = err.message();
            if msg.contains("429") || msg.contains("503") {
                let wait = Duration::from_secs(60);
                record_host_cooldown(host, wait);
                tracing::warn!(
                    host = %host,
                    cooldown_secs = wait.as_secs(),
                    "remote ActivityPub boost graph backfill hit rate limit; cooling down host"
                );
            }
            None
        }
        Err(_) => None,
    }
}

async fn collect_sync_shares_pages(
    state: &AppState,
    collection_url: &str,
    status_uri: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> (Vec<BoostCollectionEntry>, Option<String>) {
    let Some(root) = fetch_json(state, collection_url, signer, budget).await else {
        return (Vec::new(), None);
    };
    let mut out = Vec::new();
    extract_boost_entries(&root, &mut out, SYNC_MAX_ITEMS);
    let mut next_url = match root.get("first") {
        Some(Value::String(url)) => Some(url.clone()),
        Some(Value::Object(page)) => {
            extract_boost_entries(&Value::Object(page.clone()), &mut out, SYNC_MAX_ITEMS);
            page.get("next")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        }
        _ => root
            .get("next")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
    };

    if out.len() >= SYNC_MAX_ITEMS {
        return (out, next_url);
    }

    for _ in 0..SYNC_MAX_PAGES {
        if out.len() >= SYNC_MAX_ITEMS {
            break;
        }
        let Some(url) = next_url.take() else {
            break;
        };
        if same_origin_url(&url, status_uri).is_none() {
            break;
        }
        let Some(page) = fetch_json(state, &url, signer, budget).await else {
            break;
        };
        extract_boost_entries(&page, &mut out, SYNC_MAX_ITEMS);
        next_url = page
            .get("next")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
    }
    (out, next_url)
}

async fn link_boost_entries(
    state: &AppState,
    status_id: &str,
    entries: Vec<BoostCollectionEntry>,
    budget: &Budget,
) -> usize {
    let new_edges = Arc::new(AtomicUsize::new(0));
    let mut join_set = tokio::task::JoinSet::new();
    for entry in entries {
        if budget.left().is_none() {
            break;
        }
        while join_set.len() >= MAX_CONCURRENCY {
            let _ = join_set.join_next().await;
        }
        let state = state.clone();
        let status_id = status_id.to_owned();
        let remaining = budget.left().unwrap_or(Duration::from_millis(500));
        let new_edges = Arc::clone(&new_edges);
        join_set.spawn(async move {
            let pool = state.store().pool();
            let account = if let Ok(Some(existing)) =
                nodus_server_store::accounts::by_uri(pool, &entry.actor_uri).await
            {
                existing
            } else {
                tokio::time::sleep(ACTOR_FETCH_DELAY).await;
                let resolved = tokio::time::timeout(
                    remaining,
                    crate::activitypub::ensure_remote_actor_guarded(&state, &entry.actor_uri),
                )
                .await;
                match resolved {
                    Ok(Ok(row)) => row,
                    _ => return,
                }
            };
            if let Ok(true) = nodus_server_store::boosts::record_edge(
                pool,
                &status_id,
                &account.id,
                None,
                entry.activity_uri.as_deref(),
                false,
                entry.created_at,
            )
            .await
            {
                new_edges.fetch_add(1, Ordering::Relaxed);
            }
        });
    }
    while join_set.join_next().await.is_some() {}
    new_edges.load(Ordering::Relaxed)
}

async fn walk_shares_background(
    state: AppState,
    status_id: String,
    status_uri: String,
    start_url: String,
    completed_before: bool,
) {
    let host = url::Url::parse(&status_uri)
        .ok()
        .and_then(|u| u.host_str().map(str::to_ascii_lowercase))
        .unwrap_or_default();
    let Ok(_host_guard) = host_bg_lock(&host).try_lock_owned() else {
        tracing::debug!(
            status = %status_id,
            host = %host,
            "background shares boost graph backfill deferred: host walk already active"
        );
        return;
    };
    let Some(permit) = super::try_background_permit() else {
        tracing::debug!(
            status = %status_id,
            "background shares boost graph backfill deferred: pool full"
        );
        return;
    };
    let _permit = permit;
    let pool = state.store().pool();
    let budget = Budget::start(BG_BUDGET);
    let instance_signer = signer(&state).await;
    let mut seen: HashSet<String> = HashSet::new();
    let mut next_url = Some(start_url);
    let mut total_linked = 0usize;

    for _ in 0..BG_MAX_PAGES {
        if budget.left().is_none() || is_host_cooling_down(&host) {
            break;
        }
        let Some(url) = next_url.take() else {
            let _ = nodus_server_store::boosts::mark_backfill_complete(pool, &status_id).await;
            break;
        };
        if same_origin_url(&url, &status_uri).is_none() {
            break;
        }
        tokio::time::sleep(BG_PAGE_DELAY).await;
        if is_host_cooling_down(&host) {
            break;
        }
        let Some(page) = fetch_json(&state, &url, instance_signer.as_ref(), &budget).await else {
            break;
        };
        let mut page_entries = Vec::new();
        extract_boost_entries(&page, &mut page_entries, MISSKEY_PAGE_LIMIT);
        page_entries.retain(|entry| seen.insert(entry.actor_uri.clone()));
        if page_entries.is_empty() {
            let _ = nodus_server_store::boosts::mark_backfill_complete(pool, &status_id).await;
            break;
        }
        let page_len = page_entries.len();
        let new_edges = link_boost_entries(&state, &status_id, page_entries, &budget).await;
        total_linked += page_len;
        let upcoming = page
            .get("next")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        if upcoming.is_none() {
            let _ = nodus_server_store::boosts::mark_backfill_complete(pool, &status_id).await;
            break;
        }
        let _ =
            nodus_server_store::boosts::save_backfill_cursor(pool, &status_id, upcoming.as_deref())
                .await;
        if should_diff_stop(completed_before, new_edges) {
            tracing::debug!(
                status = %status_id,
                total_linked,
                "background shares boost graph backfill diff-stopped on known page"
            );
            break;
        }
        next_url = upcoming;
    }
}

/// Fetches the first page of a remote status's boost graph synchronously for a fast initial
/// response, and spawns a deduplicated background walk to backfill remaining pages with
/// persisted cursor resume.
#[allow(
    clippy::too_many_lines,
    reason = "single entry point coordinating Misskey fast path and ActivityPub shares fallback with persisted cursor resume"
)]
pub(crate) async fn refresh_boost_graph(state: &AppState, row: &StatusRow) {
    if row.local {
        return;
    }
    let Some(status_uri) = row.uri.as_deref() else {
        return;
    };
    let Some(parsed) = fetchable_url(status_uri) else {
        return;
    };
    let Some(host) = parsed.host_str().map(str::to_ascii_lowercase) else {
        return;
    };
    if is_host_cooling_down(&host) {
        return;
    }
    let pool = state.store().pool();
    let saved = nodus_server_store::boosts::backfill_state(pool, &row.id)
        .await
        .ok()
        .flatten();
    let completed_before = saved.as_ref().is_some_and(|s| s.completed_at.is_some());
    if is_fresh(&row.id) && (completed_before || is_backfill_in_flight(&row.id)) {
        return;
    }
    let gate = state
        .remote_budget()
        .single_flight(&format!("boosts:{}", row.id));
    let budget = Budget::start(SYNC_BUDGET);
    let Some(left) = budget.left() else {
        return;
    };
    let Ok(_flight) = tokio::time::timeout(left, gate.lock_owned()).await else {
        return;
    };
    let saved = nodus_server_store::boosts::backfill_state(pool, &row.id)
        .await
        .ok()
        .flatten();
    let completed_before = saved.as_ref().is_some_and(|s| s.completed_at.is_some());
    let saved_cursor = saved.and_then(|s| s.next_cursor).filter(|s| !s.is_empty());
    if is_fresh(&row.id) && (completed_before || is_backfill_in_flight(&row.id)) {
        return;
    }
    mark_fresh(&row.id);

    let instance_signer = signer(state).await;

    // Fast path: Misskey native `POST /api/notes/renotes`.
    if let Some((origin, mk_host, note_id)) = misskey_note_target(status_uri) {
        match fetch_misskey_renotes_page(
            state,
            &origin,
            &mk_host,
            &note_id,
            None,
            MISSKEY_SYNC_LIMIT,
            instance_signer.as_ref(),
            &budget,
        )
        .await
        {
            MisskeyPage::RateLimited => return,
            MisskeyPage::Unavailable => {}
            MisskeyPage::Items(items) => {
                let page_len = items.len();
                let (first_new, last_id) = ingest_misskey_renotes_page(
                    state,
                    &row.id,
                    &origin,
                    &mk_host,
                    &items,
                    Some(&budget),
                )
                .await;
                let resume_cursor = if !completed_before && saved_cursor.is_some() {
                    saved_cursor
                } else if page_len < MISSKEY_SYNC_LIMIT || last_id.is_none() {
                    let _ = nodus_server_store::boosts::mark_backfill_complete(pool, &row.id).await;
                    None
                } else {
                    let _ = nodus_server_store::boosts::save_backfill_cursor(
                        pool,
                        &row.id,
                        last_id.as_deref(),
                    )
                    .await;
                    last_id
                };
                if let Some(start_cursor) = resume_cursor {
                    if !completed_before || first_new > 0 {
                        if let Some(bg_guard) = try_acquire_bg(&row.id) {
                            let bg_state = state.clone();
                            let bg_status_id = row.id.clone();
                            tokio::spawn(async move {
                                let _guard = bg_guard;
                                walk_misskey_background(
                                    bg_state,
                                    bg_status_id,
                                    origin,
                                    mk_host,
                                    note_id,
                                    start_cursor,
                                    completed_before,
                                )
                                .await;
                            });
                        }
                    }
                }
                return;
            }
        }
    }

    // Fallback: ActivityPub `shares` OrderedCollection pages.
    let Some(status_doc) = fetch_json(state, status_uri, instance_signer.as_ref(), &budget).await
    else {
        return;
    };
    let (entries, next_url) = if let Some(shares_url) = extract_shares_url(&status_doc) {
        if same_origin_url(&shares_url, status_uri).is_none() {
            return;
        }
        collect_sync_shares_pages(
            state,
            &shares_url,
            status_uri,
            instance_signer.as_ref(),
            &budget,
        )
        .await
    } else if let Some(inline) = status_doc
        .get("shares")
        .or_else(|| status_doc.get("announces"))
    {
        let mut out = Vec::new();
        extract_boost_entries(inline, &mut out, SYNC_MAX_ITEMS);
        let next = inline
            .get("next")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        (out, next)
    } else {
        return;
    };

    if entries.is_empty() && saved_cursor.is_none() {
        return;
    }

    let first_new = if entries.is_empty() {
        0
    } else {
        link_boost_entries(state, &row.id, entries, &budget).await
    };
    let resume_url = if !completed_before && saved_cursor.is_some() {
        saved_cursor
    } else if next_url.is_none() {
        let _ = nodus_server_store::boosts::mark_backfill_complete(pool, &row.id).await;
        None
    } else {
        let _ =
            nodus_server_store::boosts::save_backfill_cursor(pool, &row.id, next_url.as_deref())
                .await;
        next_url
    };
    if let Some(start_url) = resume_url {
        if !completed_before || first_new > 0 {
            if let Some(bg_guard) = try_acquire_bg(&row.id) {
                let bg_state = state.clone();
                let bg_status_id = row.id.clone();
                let bg_status_uri = status_uri.to_owned();
                tokio::spawn(async move {
                    let _guard = bg_guard;
                    walk_shares_background(
                        bg_state,
                        bg_status_id,
                        bg_status_uri,
                        start_url,
                        completed_before,
                    )
                    .await;
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn misskey_note_target_parses_notes_urls() {
        assert_eq!(
            misskey_note_target("https://misskey.io/notes/9xyz123abc"),
            Some((
                "https://misskey.io".to_owned(),
                "misskey.io".to_owned(),
                "9xyz123abc".to_owned()
            ))
        );
        assert_eq!(
            misskey_note_target("https://Misskey.IO/notes/a1b2"),
            Some((
                "https://misskey.io".to_owned(),
                "misskey.io".to_owned(),
                "a1b2".to_owned()
            ))
        );
        assert_eq!(misskey_note_target("http://misskey.io/notes/abc"), None);
        assert_eq!(
            misskey_note_target("https://misskey.io/notes/abc?ref=1"),
            None
        );
        assert_eq!(
            misskey_note_target("https://misskey.io/notes/abc#frag"),
            None
        );
        assert_eq!(misskey_note_target("https://misskey.io/notes/a/b"), None);
        assert_eq!(misskey_note_target("https://misskey.io/notes/"), None);
        assert_eq!(
            misskey_note_target("https://mastodon.social/@alice/123"),
            None
        );
        assert_eq!(
            misskey_note_target("https://user:pass@misskey.io/notes/abc"),
            None
        );
    }

    #[test]
    fn extract_shares_url_reads_string_and_object_forms() {
        let str_doc = serde_json::json!({
            "shares": "https://mastodon.social/users/alice/statuses/123/shares"
        });
        assert_eq!(
            extract_shares_url(&str_doc),
            Some("https://mastodon.social/users/alice/statuses/123/shares".to_owned())
        );

        let obj_doc = serde_json::json!({
            "shares": {
                "id": "https://mastodon.social/users/alice/statuses/123/shares",
                "type": "OrderedCollection",
                "totalItems": 42
            }
        });
        assert_eq!(
            extract_shares_url(&obj_doc),
            Some("https://mastodon.social/users/alice/statuses/123/shares".to_owned())
        );

        let announces_doc = serde_json::json!({
            "announces": {
                "id": "https://example.social/objects/1/announces",
                "type": "OrderedCollection"
            }
        });
        assert_eq!(
            extract_shares_url(&announces_doc),
            Some("https://example.social/objects/1/announces".to_owned())
        );

        let empty_doc = serde_json::json!({ "shares": "" });
        assert_eq!(extract_shares_url(&empty_doc), None);

        let missing_doc = serde_json::json!({ "id": "https://example.social/objects/1" });
        assert_eq!(extract_shares_url(&missing_doc), None);
    }

    #[test]
    fn should_diff_stop_waits_for_initial_completion() {
        assert!(!should_diff_stop(false, 0));
        assert!(!should_diff_stop(false, 5));
        assert!(should_diff_stop(true, 0));
        assert!(!should_diff_stop(true, 1));
    }

    #[test]
    fn missing_source_timestamps_are_left_unset_for_store_fallback() {
        let mut entries = Vec::new();
        extract_boost_entries(
            &serde_json::json!({
                "orderedItems": [
                    {
                        "actor": "https://remote.test/users/b",
                        "id": "https://remote.test/announces/1"
                    },
                    "https://remote.test/users/c"
                ]
            }),
            &mut entries,
            10,
        );
        assert_eq!(entries.len(), 2);
        assert!(entries[0].created_at.is_none());
        assert!(entries[1].created_at.is_none());

        let missing = parse_misskey_renote(
            &serde_json::json!({
                "id": "renote1",
                "user": { "id": "u1", "username": "user", "host": null }
            }),
            "https://misskey.test",
            "misskey.test",
        )
        .expect("renote parses without createdAt");
        assert!(missing.created_at.is_none());

        let dated = parse_misskey_renote(
            &serde_json::json!({
                "id": "renote2",
                "createdAt": "2026-04-01T00:00:00Z",
                "user": { "id": "u1", "username": "user", "host": null }
            }),
            "https://misskey.test",
            "misskey.test",
        )
        .expect("dated renote parses");
        assert_eq!(
            dated.created_at,
            Some(
                DateTime::parse_from_rfc3339("2026-04-01T00:00:00Z")
                    .expect("timestamp")
                    .with_timezone(&Utc)
            )
        );
    }
}
