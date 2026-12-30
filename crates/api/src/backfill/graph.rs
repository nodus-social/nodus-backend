//! On-demand and background backfill of remote accounts' `followers` and `following` collections.
//!
//! Misskey-compatible instances expose `/api/users/followers` and `/api/users/following`
//! returning up to 100 full user records per request with `untilId` cursor pagination, so
//! those are preferred when the actor URI has the `/users/{id}` shape. Every other server
//! (and any Misskey server that refuses the native endpoint) falls back to walking the
//! ActivityPub `OrderedCollection` pages on `/followers` and `/following`.
//!
//! Progress is persisted in `account_graph_backfill` (`next_cursor`, `completed_at`) so
//! background walks resume cleanly across restarts and never diff-stop until the initial
//! full backfill has completed.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use nodus_server_store::accounts::{AccountRow, RemoteAccount};
use serde_json::Value;

use super::{fetchable_url, same_origin_url, signer, Budget, DOCUMENT_ACCEPT};
use crate::remote::{self, Signer};
use crate::roles::{self, AccountRole, AvatarDecoration};
use crate::state::AppState;

/// How long a remote graph walk is cached before asking the peer again.
const GRAPH_TTL: Duration = Duration::from_secs(5 * 60);
/// Maximum time spent fetching the synchronous first page of a remote followers/following collection.
const GRAPH_BUDGET: Duration = Duration::from_secs(6);
/// Maximum collection pages walked synchronously per ActivityPub request.
const SYNC_MAX_PAGES: usize = 1;
/// Maximum actor URIs resolved and linked synchronously per ActivityPub request.
const SYNC_MAX_ITEMS: usize = 10;
/// Maximum items requested synchronously on the first Misskey `/api/users/{followers,following}` load.
const MISSKEY_SYNC_LIMIT: usize = 10;
/// Maximum items requested per Misskey `/api/users/{followers,following}` page during background catchup.
const MISSKEY_PAGE_LIMIT: usize = 100;
/// Maximum collection pages walked by a detached background full-collection walker per burst.
const BG_MAX_PAGES: usize = 30;
/// Maximum actor URIs resolved and linked by the ActivityPub background walker.
const BG_MAX_ITEMS: usize = 5000;
/// Wall-clock budget for one background full-collection walk.
const BG_BUDGET: Duration = Duration::from_secs(300);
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

static RECENT: LazyLock<Mutex<HashMap<(String, bool), Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static BG_IN_FLIGHT: LazyLock<Mutex<HashSet<(String, bool)>>> =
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
    key: (String, bool),
}

impl Drop for BgGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = BG_IN_FLIGHT.lock() {
            guard.remove(&self.key);
        }
    }
}

fn try_acquire_bg(account_id: &str, followers: bool) -> Option<BgGuard> {
    let key = (account_id.to_owned(), followers);
    let mut guard = BG_IN_FLIGHT.lock().ok()?;
    if guard.insert(key.clone()) {
        Some(BgGuard { key })
    } else {
        None
    }
}

/// Whether a background backfill walk is currently running for `(account_id, followers)`.
pub(crate) fn is_backfill_in_flight(account_id: &str, followers: bool) -> bool {
    let Ok(guard) = BG_IN_FLIGHT.lock() else {
        return false;
    };
    guard.contains(&(account_id.to_owned(), followers))
}

fn is_fresh(account_id: &str, followers: bool) -> bool {
    let Ok(guard) = RECENT.lock() else {
        return false;
    };
    guard
        .get(&(account_id.to_owned(), followers))
        .is_some_and(|at| at.elapsed() < GRAPH_TTL)
}

fn mark_fresh(account_id: &str, followers: bool) {
    if let Ok(mut guard) = RECENT.lock() {
        if guard.len() > 4096 {
            guard.retain(|_, at| at.elapsed() < GRAPH_TTL);
        }
        guard.insert((account_id.to_owned(), followers), Instant::now());
    }
}

#[derive(Debug, Clone, Default)]
struct GraphBackfillState {
    next_cursor: Option<String>,
    completed: bool,
}

async fn load_state(pool: &sqlx::PgPool, account_id: &str, kind: &str) -> GraphBackfillState {
    let row: Option<(Option<String>, bool)> = sqlx::query_as(
        "SELECT next_cursor, completed_at IS NOT NULL \
           FROM account_graph_backfill \
          WHERE account_id = $1 AND kind = $2",
    )
    .bind(account_id)
    .bind(kind)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();
    match row {
        Some((next_cursor, completed)) => GraphBackfillState {
            next_cursor: next_cursor.filter(|s| !s.is_empty()),
            completed,
        },
        None => GraphBackfillState::default(),
    }
}

async fn save_cursor(pool: &sqlx::PgPool, account_id: &str, kind: &str, next_cursor: Option<&str>) {
    let _ = sqlx::query(
        "INSERT INTO account_graph_backfill (account_id, kind, next_cursor, updated_at) \
         VALUES ($1, $2, $3, now()) \
         ON CONFLICT (account_id, kind) DO UPDATE \
           SET next_cursor = EXCLUDED.next_cursor, updated_at = now()",
    )
    .bind(account_id)
    .bind(kind)
    .bind(next_cursor)
    .execute(pool)
    .await;
}

async fn mark_completed(pool: &sqlx::PgPool, account_id: &str, kind: &str) {
    let _ = sqlx::query(
        "INSERT INTO account_graph_backfill (account_id, kind, next_cursor, completed_at, updated_at) \
         VALUES ($1, $2, NULL, now(), now()) \
         ON CONFLICT (account_id, kind) DO UPDATE \
           SET next_cursor = NULL, completed_at = now(), updated_at = now()",
    )
    .bind(account_id)
    .bind(kind)
    .execute(pool)
    .await;
    crate::client_sync::notify_backfill_done(&format!("account:{account_id}"));
}

/// Only diff-stop after the initial full collection walk has completed at least once.
fn should_diff_stop(completed_before: bool, new_edges: usize) -> bool {
    completed_before && new_edges == 0
}

fn misskey_user_id_from_uri(actor_uri: &str, domain: &str) -> Option<String> {
    let parsed = url::Url::parse(actor_uri).ok()?;
    if parsed.scheme() != "https" {
        return None;
    }
    let host = parsed.host_str()?;
    if !host.eq_ignore_ascii_case(domain) {
        return None;
    }
    let user_id = parsed.path().strip_prefix("/users/")?;
    if user_id.is_empty() || user_id.contains('/') {
        return None;
    }
    Some(user_id.to_owned())
}

#[derive(Debug, Clone, PartialEq)]
struct ParsedMisskeyEntry {
    entry_id: String,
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
    created_at: Option<DateTime<Utc>>,
}

fn non_empty_str(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn parse_misskey_entry(
    item: &Value,
    origin_host: &str,
    followers: bool,
) -> Option<ParsedMisskeyEntry> {
    let entry_id = non_empty_str(item.get("id"))?;
    let user_key = if followers { "follower" } else { "followee" };
    let user_val = item.get(user_key)?;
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
    let created_at = user
        .get("createdAt")
        .and_then(Value::as_str)
        .and_then(|raw| DateTime::parse_from_rfc3339(raw.trim()).ok())
        .map(|dt| dt.with_timezone(&Utc));
    Some(ParsedMisskeyEntry {
        entry_id,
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
        created_at,
    })
}

#[allow(clippy::too_many_arguments)]
async fn fetch_misskey_page(
    state: &AppState,
    host: &str,
    user_id: &str,
    followers: bool,
    until_id: Option<&str>,
    limit: usize,
    signer: Option<&Signer>,
    budget: &Budget,
) -> MisskeyPage {
    let path = if followers {
        "/api/users/followers"
    } else {
        "/api/users/following"
    };
    let Ok(url) = url::Url::parse(&format!("https://{host}{path}")) else {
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
        "userId": user_id,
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
            "remote graph backfill hit rate limit; cooling down host"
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
async fn ingest_misskey_page(
    state: &AppState,
    target_account_id: &str,
    origin_host: &str,
    followers: bool,
    items: &[Value],
    sync_budget: Option<&Budget>,
) -> (usize, Option<String>) {
    let pool = state.store().pool();
    let local_domain = state.instance().domain.as_str();
    let mut new_edges = 0usize;
    let mut last_id: Option<String> = None;

    for item in items {
        let Some(mut entry) = parse_misskey_entry(item, origin_host, followers) else {
            if let Some(id) = non_empty_str(item.get("id")) {
                last_id = Some(id);
            }
            continue;
        };
        last_id = Some(entry.entry_id.clone());

        let peer = if entry.domain.eq_ignore_ascii_case(local_domain) {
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
                || entry.created_at.is_some()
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
                .bind(entry.created_at)
                .execute(pool)
                .await;
            }
            row
        };

        if peer.id == target_account_id {
            continue;
        }
        let (follower_id, target_id) = if followers {
            (peer.id.as_str(), target_account_id)
        } else {
            (target_account_id, peer.id.as_str())
        };
        let already_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM follow WHERE account_id = $1 AND target_account_id = $2)",
        )
        .bind(follower_id)
        .bind(target_id)
        .fetch_one(pool)
        .await
        .unwrap_or(false);
        if already_exists {
            continue;
        }
        if nodus_server_store::social::follow(pool, follower_id, target_id, true, false)
            .await
            .is_ok()
        {
            new_edges += 1;
        }
    }

    (new_edges, last_id)
}

async fn walk_misskey_background(
    state: AppState,
    account_id: String,
    host: String,
    user_id: String,
    followers: bool,
    start_cursor: String,
    completed_before: bool,
) {
    let Ok(_host_guard) = host_bg_lock(&host).try_lock_owned() else {
        tracing::debug!(
            account = %account_id,
            host = %host,
            followers,
            "background misskey graph backfill deferred: host walk already active"
        );
        return;
    };
    let Some(permit) = super::try_background_permit() else {
        tracing::debug!(
            account = %account_id,
            followers,
            "background misskey graph backfill deferred: pool full"
        );
        return;
    };
    let _permit = permit;
    let kind = if followers { "followers" } else { "following" };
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
            mark_completed(pool, &account_id, kind).await;
            break;
        };
        tokio::time::sleep(BG_PAGE_DELAY).await;
        if is_host_cooling_down(&host) {
            break;
        }
        let items = match fetch_misskey_page(
            &state,
            &host,
            &user_id,
            followers,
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
            mark_completed(pool, &account_id, kind).await;
            break;
        }
        let page_len = items.len();
        let (new_edges, last_id) =
            ingest_misskey_page(&state, &account_id, &host, followers, &items, None).await;
        total_processed += page_len;
        if page_len < MISSKEY_PAGE_LIMIT || last_id.is_none() {
            mark_completed(pool, &account_id, kind).await;
            tracing::debug!(
                account = %account_id,
                followers,
                total_processed,
                "background misskey graph backfill completed"
            );
            break;
        }
        let next_cursor = last_id.as_deref();
        save_cursor(pool, &account_id, kind, next_cursor).await;
        if should_diff_stop(completed_before, new_edges) {
            tracing::debug!(
                account = %account_id,
                followers,
                total_processed,
                "background misskey graph backfill diff-stopped on known page"
            );
            break;
        }
        cursor = last_id;
    }
}

/// Fetches the first page(s) of a remote account's `followers` or `following` collection
/// synchronously for a fast initial response, and spawns a deduplicated background walk to
/// backfill the remaining pages with persisted cursor resume.
///
/// Errors or privacy refusals (401/403, missing `first`/`orderedItems`) are swallowed
/// quietly after marking the TTL so the endpoint still returns whatever local/known
/// rows exist without hanging or repeatedly hammering a private peer.
#[allow(
    clippy::too_many_lines,
    reason = "single entry point coordinating Misskey fast path and ActivityPub fallback with persisted cursor resume"
)]
pub(crate) async fn refresh_follow_list(state: &AppState, account: &AccountRow, followers: bool) {
    let Some(domain) = account.domain.as_deref() else {
        return;
    };
    if is_host_cooling_down(domain) {
        return;
    }
    let kind = if followers { "followers" } else { "following" };
    let pool = state.store().pool();
    let saved = load_state(pool, &account.id, kind).await;
    // Allow immediate resume if an earlier walk is still incomplete and not running.
    if is_fresh(&account.id, followers)
        && (saved.completed || is_backfill_in_flight(&account.id, followers))
    {
        return;
    }
    let Some(actor_uri) = account.uri.as_deref() else {
        return;
    };
    let gate = state
        .remote_budget()
        .single_flight(&format!("graph:{}:{kind}", account.id));
    let budget = Budget::start(GRAPH_BUDGET);
    let Some(left) = budget.left() else {
        return;
    };
    let Ok(_flight) = tokio::time::timeout(left, gate.lock_owned()).await else {
        return;
    };
    let saved = load_state(pool, &account.id, kind).await;
    if is_fresh(&account.id, followers)
        && (saved.completed || is_backfill_in_flight(&account.id, followers))
    {
        return;
    }
    // Mark fresh up front so a slow/private peer is not retried on every page load.
    mark_fresh(&account.id, followers);

    let instance_signer = signer(state).await;

    // Fast path: Misskey native `/api/users/{followers,following}` (100 full user records/POST).
    if let Some(mk_user_id) = misskey_user_id_from_uri(actor_uri, domain) {
        match fetch_misskey_page(
            state,
            domain,
            &mk_user_id,
            followers,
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
                let (first_new, last_id) = ingest_misskey_page(
                    state,
                    &account.id,
                    domain,
                    followers,
                    &items,
                    Some(&budget),
                )
                .await;
                let resume_cursor = if !saved.completed && saved.next_cursor.is_some() {
                    saved.next_cursor.clone()
                } else if page_len < MISSKEY_SYNC_LIMIT || last_id.is_none() {
                    mark_completed(pool, &account.id, kind).await;
                    None
                } else {
                    save_cursor(pool, &account.id, kind, last_id.as_deref()).await;
                    last_id
                };
                if let Some(start_cursor) = resume_cursor {
                    if !saved.completed || first_new > 0 {
                        if let Some(bg_guard) = try_acquire_bg(&account.id, followers) {
                            let bg_state = state.clone();
                            let bg_account_id = account.id.clone();
                            let bg_host = domain.to_owned();
                            let completed_before = saved.completed;
                            tokio::spawn(async move {
                                let _guard = bg_guard;
                                walk_misskey_background(
                                    bg_state,
                                    bg_account_id,
                                    bg_host,
                                    mk_user_id,
                                    followers,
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

    // Fallback: ActivityPub `OrderedCollection` pages.
    let direct_url = format!("{}/{kind}", actor_uri.trim_end_matches('/'));
    let (mut uris, mut next_url) = collect_sync_pages(
        state,
        &direct_url,
        actor_uri,
        instance_signer.as_ref(),
        &budget,
    )
    .await;
    if uris.is_empty() && next_url.is_none() {
        if let Some(actor_doc) =
            fetch_json(state, actor_uri, instance_signer.as_ref(), &budget).await
        {
            if let Some(collection_url) = collection_field(&actor_doc, kind) {
                if collection_url != direct_url
                    && same_origin_url(&collection_url, actor_uri).is_some()
                {
                    let (found, next) = collect_sync_pages(
                        state,
                        &collection_url,
                        actor_uri,
                        instance_signer.as_ref(),
                        &budget,
                    )
                    .await;
                    uris = found;
                    next_url = next;
                }
            }
        }
    }
    if uris.is_empty() && saved.next_cursor.is_none() {
        return;
    }

    let first_new = if uris.is_empty() {
        0
    } else {
        link_actor_uris(state, &account.id, followers, uris, &budget).await
    };
    let resume_url = if !saved.completed && saved.next_cursor.is_some() {
        saved.next_cursor.clone()
    } else if next_url.is_none() {
        mark_completed(pool, &account.id, kind).await;
        None
    } else {
        save_cursor(pool, &account.id, kind, next_url.as_deref()).await;
        next_url
    };
    if let Some(start_url) = resume_url {
        if !saved.completed || first_new > 0 {
            if let Some(bg_guard) = try_acquire_bg(&account.id, followers) {
                let bg_state = state.clone();
                let bg_account_id = account.id.clone();
                let bg_actor_uri = actor_uri.to_owned();
                let completed_before = saved.completed;
                tokio::spawn(async move {
                    let _guard = bg_guard;
                    walk_remaining_background(
                        bg_state,
                        bg_account_id,
                        bg_actor_uri,
                        followers,
                        start_url,
                        completed_before,
                    )
                    .await;
                });
            }
        }
    }
}

/// Continues walking a remote ActivityPub collection's `next` pages in the background until
/// exhausted, capped (`BG_MAX_PAGES` / `BG_MAX_ITEMS`), or diff-stopped (only after the
/// initial full walk completed).
async fn walk_remaining_background(
    state: AppState,
    account_id: String,
    actor_uri: String,
    followers: bool,
    start_url: String,
    completed_before: bool,
) {
    let host = url::Url::parse(&actor_uri)
        .ok()
        .and_then(|u| u.host_str().map(ToOwned::to_owned))
        .unwrap_or_default();
    let Ok(_host_guard) = host_bg_lock(&host).try_lock_owned() else {
        tracing::debug!(
            account = %account_id,
            host = %host,
            followers,
            "background graph backfill deferred: host walk already active"
        );
        return;
    };
    let Some(permit) = super::try_background_permit() else {
        tracing::debug!(
            account = %account_id,
            followers,
            "background graph backfill deferred: pool full"
        );
        return;
    };
    let _permit = permit;
    let kind = if followers { "followers" } else { "following" };
    let pool = state.store().pool();
    let budget = Budget::start(BG_BUDGET);
    let instance_signer = signer(&state).await;
    let mut seen: HashSet<String> = HashSet::new();
    let mut next_url = Some(start_url);
    let mut total_linked = 0usize;

    for _ in 0..BG_MAX_PAGES {
        if total_linked >= BG_MAX_ITEMS || budget.left().is_none() || is_host_cooling_down(&host) {
            break;
        }
        let Some(url) = next_url.take() else {
            mark_completed(pool, &account_id, kind).await;
            break;
        };
        if same_origin_url(&url, &actor_uri).is_none() {
            break;
        }
        tokio::time::sleep(BG_PAGE_DELAY).await;
        if is_host_cooling_down(&host) {
            break;
        }
        let Some(page) = fetch_json(&state, &url, instance_signer.as_ref(), &budget).await else {
            break;
        };
        let mut page_uris = Vec::new();
        extract_uris(
            &page,
            &mut page_uris,
            BG_MAX_ITEMS.saturating_sub(total_linked),
        );
        page_uris.retain(|uri| seen.insert(uri.clone()));
        if page_uris.is_empty() {
            mark_completed(pool, &account_id, kind).await;
            break;
        }
        let page_len = page_uris.len();
        let new_edges = link_actor_uris(&state, &account_id, followers, page_uris, &budget).await;
        total_linked += page_len;
        let upcoming = page
            .get("next")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        if upcoming.is_none() {
            mark_completed(pool, &account_id, kind).await;
            break;
        }
        save_cursor(pool, &account_id, kind, upcoming.as_deref()).await;
        if should_diff_stop(completed_before, new_edges) {
            tracing::debug!(
                account = %account_id,
                followers,
                total_linked,
                "background graph backfill diff-stopped on known page"
            );
            break;
        }
        next_url = upcoming;
    }
}

/// Resolves actor URIs with bounded concurrency (skipping network fetches for actors
/// already in Postgres) and returns the number of newly inserted follow edges.
async fn link_actor_uris(
    state: &AppState,
    target_account_id: &str,
    followers: bool,
    uris: Vec<String>,
    budget: &Budget,
) -> usize {
    let new_edges = std::sync::Arc::new(AtomicUsize::new(0));
    let mut join_set = tokio::task::JoinSet::new();
    for uri in uris {
        if budget.left().is_none() {
            break;
        }
        while join_set.len() >= MAX_CONCURRENCY {
            let _ = join_set.join_next().await;
        }
        let state = state.clone();
        let target_account_id = target_account_id.to_owned();
        let remaining = budget.left().unwrap_or(Duration::from_millis(500));
        let new_edges = std::sync::Arc::clone(&new_edges);
        join_set.spawn(async move {
            let peer = if let Ok(Some(existing)) =
                nodus_server_store::accounts::by_uri(state.store().pool(), &uri).await
            {
                existing
            } else {
                tokio::time::sleep(ACTOR_FETCH_DELAY).await;
                let resolved = tokio::time::timeout(
                    remaining,
                    crate::activitypub::ensure_remote_actor_guarded(&state, &uri),
                )
                .await;
                match resolved {
                    Ok(Ok(row)) => row,
                    _ => return,
                }
            };
            if peer.id == target_account_id {
                return;
            }
            let (follower_id, target_id) = if followers {
                (&peer.id, &target_account_id)
            } else {
                (&target_account_id, &peer.id)
            };
            let already_exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM follow WHERE account_id = $1 AND target_account_id = $2)",
            )
            .bind(follower_id)
            .bind(target_id)
            .fetch_one(state.store().pool())
            .await
            .unwrap_or(false);
            if already_exists {
                return;
            }
            if nodus_server_store::social::follow(
                state.store().pool(),
                follower_id,
                target_id,
                true,
                false,
            )
            .await
            .is_ok()
            {
                new_edges.fetch_add(1, Ordering::Relaxed);
            }
        });
    }
    while join_set.join_next().await.is_some() {}
    new_edges.load(Ordering::Relaxed)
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
                    "remote ActivityPub graph backfill hit rate limit; cooling down host"
                );
            }
            None
        }
        Err(_) => None,
    }
}

fn collection_field(doc: &Value, key: &str) -> Option<String> {
    match doc.get(key)? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Object(map) => map
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
        _ => None,
    }
}

async fn collect_sync_pages(
    state: &AppState,
    collection_url: &str,
    actor_uri: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> (Vec<String>, Option<String>) {
    let Some(root) = fetch_json(state, collection_url, signer, budget).await else {
        return (Vec::new(), None);
    };
    let mut out = Vec::new();
    extract_uris(&root, &mut out, SYNC_MAX_ITEMS);
    let mut next_url = match root.get("first") {
        Some(Value::String(url)) => Some(url.clone()),
        Some(Value::Object(page)) => {
            extract_uris(&Value::Object(page.clone()), &mut out, SYNC_MAX_ITEMS);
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
        if same_origin_url(&url, actor_uri).is_none() {
            break;
        }
        let Some(page) = fetch_json(state, &url, signer, budget).await else {
            break;
        };
        extract_uris(&page, &mut out, SYNC_MAX_ITEMS);
        next_url = page
            .get("next")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
    }
    (out, next_url)
}

fn extract_uris(doc: &Value, out: &mut Vec<String>, max_items: usize) {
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
        let uri = match item {
            Value::String(s) => Some(s.as_str()),
            Value::Object(map) => map.get("id").and_then(Value::as_str),
            _ => None,
        };
        if let Some(uri) = uri {
            if uri.starts_with("https://") && !out.iter().any(|existing| existing == uri) {
                out.push(uri.to_owned());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diff_stop_only_triggers_after_initial_backfill_completed() {
        assert!(!should_diff_stop(false, 0));
        assert!(!should_diff_stop(false, 5));
        assert!(should_diff_stop(true, 0));
        assert!(!should_diff_stop(true, 1));
    }

    #[test]
    fn parses_local_and_federated_misskey_entries() {
        let local_item = serde_json::json!({
            "id": "avayr8vhniua5ili",
            "follower": {
                "id": "9rizp496r6pf02ie",
                "name": "inahi",
                "username": "t17hi",
                "host": null,
                "avatarUrl": "https://misskey.io/identicon/t17hi@misskey.io",
                "bannerUrl": null,
                "isBot": false,
                "isLocked": false,
                "description": null,
                "uri": null,
                "followersCount": 1,
                "followingCount": 46,
                "notesCount": 0
            }
        });
        let local = parse_misskey_entry(&local_item, "misskey.io", true)
            .expect("local misskey entry parses");
        assert_eq!(local.entry_id, "avayr8vhniua5ili");
        assert_eq!(local.username, "t17hi");
        assert_eq!(local.domain, "misskey.io");
        assert_eq!(local.display_name, "inahi");
        assert_eq!(local.uri, "https://misskey.io/users/9rizp496r6pf02ie");
        assert_eq!(local.followers_count, Some(1));
        assert_eq!(local.following_count, Some(46));
        assert_eq!(local.statuses_count, Some(0));

        let federated_item = serde_json::json!({
            "id": "avb68z5iae283h52",
            "follower": {
                "id": "9hav43wetn",
                "name": "maso23",
                "username": "maso23",
                "host": "mastodon.world",
                "avatarUrl": "https://misskey.io/identicon/maso23@mastodon.world",
                "uri": "https://mastodon.world/users/maso23",
                "isBot": false,
                "isLocked": true,
                "followersCount": 9,
                "followingCount": 402,
                "notesCount": 2636
            }
        });
        let federated = parse_misskey_entry(&federated_item, "misskey.io", true)
            .expect("federated misskey entry parses");
        assert_eq!(federated.domain, "mastodon.world");
        assert_eq!(federated.uri, "https://mastodon.world/users/maso23");
        assert!(federated.locked);
        assert_eq!(federated.statuses_count, Some(2636));
    }

    #[test]
    fn extracts_misskey_user_id_only_for_matching_origin() {
        assert_eq!(
            misskey_user_id_from_uri("https://misskey.io/users/9cfiu1z3bt", "misskey.io"),
            Some("9cfiu1z3bt".to_owned())
        );
        assert_eq!(
            misskey_user_id_from_uri("https://mastodon.social/users/alice", "misskey.io"),
            None
        );
        assert_eq!(
            misskey_user_id_from_uri("https://misskey.io/users/a/b", "misskey.io"),
            None
        );
    }

    #[test]
    fn retry_after_header_is_parsed_and_clamped() {
        assert_eq!(parse_retry_after(Some("10"), 120), Duration::from_secs(30));
        assert_eq!(
            parse_retry_after(Some("180"), 120),
            Duration::from_secs(180)
        );
        assert_eq!(
            parse_retry_after(Some("99999"), 120),
            Duration::from_secs(900)
        );
        assert_eq!(parse_retry_after(None, 120), Duration::from_secs(120));
        assert_eq!(
            parse_retry_after(Some("invalid"), 60),
            Duration::from_secs(60)
        );
    }

    #[test]
    fn host_cooldown_blocks_until_expiry() {
        let host = "cooldown-unit-test.example";
        assert!(!is_host_cooling_down(host));
        record_host_cooldown(host, Duration::from_secs(30));
        assert!(is_host_cooling_down(host));
        assert!(!is_host_cooling_down("unrelated-unit-test.example"));
    }
}
