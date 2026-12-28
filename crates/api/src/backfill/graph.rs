//! On-demand bounded backfill of remote accounts' `followers` and `following` collections.
//!
//! Many Fediverse servers (Pleroma, Akkoma, GoToSocial, Misskey, and Mastodon instances
//! where the user has not hidden their social graph) expose paginated ActivityPub
//! `OrderedCollection` pages on `/followers` and `/following`. Others withhold them for
//! privacy (omitting `first`/`orderedItems` or returning 401/403). This module walks at
//! most a couple of pages within a short request budget, resolves the actor URIs through
//! the guarded remote fetcher, and records accepted `follow` edges so `/api/v1/accounts/{id}/followers`
//! and `/following` can return real accounts when the remote server shares them.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use nodus_server_store::accounts::AccountRow;
use serde_json::Value;

use super::{fetchable_url, same_origin_url, signer, Budget, DOCUMENT_ACCEPT};
use crate::remote::{self, Signer};
use crate::state::AppState;

/// How long a remote graph walk is cached before asking the peer again.
const GRAPH_TTL: Duration = Duration::from_secs(5 * 60);
/// Maximum time spent fetching the synchronous first page of a remote followers/following collection.
const GRAPH_BUDGET: Duration = Duration::from_secs(6);
/// Maximum collection pages walked synchronously per request.
const SYNC_MAX_PAGES: usize = 2;
/// Maximum actor URIs resolved and linked synchronously per request.
const SYNC_MAX_ITEMS: usize = 40;
/// Maximum collection pages walked by the detached background full-collection walker.
const BG_MAX_PAGES: usize = 100;
/// Maximum actor URIs resolved and linked by the detached background full-collection walker.
const BG_MAX_ITEMS: usize = 5000;
/// Wall-clock budget for one background full-collection walk.
const BG_BUDGET: Duration = Duration::from_secs(180);
/// Polite pause between consecutive pages during a background walk.
const BG_PAGE_DELAY: Duration = Duration::from_millis(150);
/// Maximum concurrent actor resolutions while linking a page.
const MAX_CONCURRENCY: usize = 6;

static RECENT: LazyLock<Mutex<HashMap<(String, bool), Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static BG_IN_FLIGHT: LazyLock<Mutex<HashSet<(String, bool)>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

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

/// Fetches the first page(s) of a remote account's `followers` or `following` collection
/// synchronously for a fast initial response, and spawns a deduplicated background walk to
/// backfill the remaining `next` pages with diff-stop (halting as soon as a page contains
/// only edges already present in Postgres).
///
/// Errors or privacy refusals (401/403, missing `first`/`orderedItems`) are swallowed
/// quietly after marking the TTL so the endpoint still returns whatever local/known
/// rows exist without hanging or repeatedly hammering a private peer.
pub(crate) async fn refresh_follow_list(state: &AppState, account: &AccountRow, followers: bool) {
    if account.domain.is_none() || is_fresh(&account.id, followers) {
        return;
    }
    let Some(actor_uri) = account.uri.as_deref() else {
        return;
    };
    let kind = if followers { "followers" } else { "following" };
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
    if is_fresh(&account.id, followers) {
        return;
    }
    // Mark fresh up front so a slow/private peer is not retried on every page load.
    mark_fresh(&account.id, followers);

    let instance_signer = signer(state).await;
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
    if uris.is_empty() {
        return;
    }

    let first_new = link_actor_uris(state, &account.id, followers, uris, &budget).await;
    // If the collection has more pages and the initial page had new edges (or we aren't
    // sure yet because it hit the sync cap), continue walking in the background with
    // diff-stop so subsequent refreshes stop in O(1) page once caught up.
    if let Some(resume_url) = next_url {
        if first_new > 0 {
            if let Some(bg_guard) = try_acquire_bg(&account.id, followers) {
                let bg_state = state.clone();
                let bg_account_id = account.id.clone();
                let bg_actor_uri = actor_uri.to_owned();
                tokio::spawn(async move {
                    let _guard = bg_guard;
                    walk_remaining_background(
                        bg_state,
                        bg_account_id,
                        bg_actor_uri,
                        followers,
                        resume_url,
                    )
                    .await;
                });
            }
        }
    }
}

/// Continues walking a remote collection's `next` pages in the background until
/// exhausted, capped (`BG_MAX_PAGES` / `BG_MAX_ITEMS`), or diff-stopped (a page yields
/// `0` newly inserted follow edges).
async fn walk_remaining_background(
    state: AppState,
    account_id: String,
    actor_uri: String,
    followers: bool,
    start_url: String,
) {
    let Some(permit) = super::try_background_permit() else {
        tracing::debug!(
            account = %account_id,
            followers,
            "background graph backfill deferred: pool full"
        );
        return;
    };
    let _permit = permit;
    let budget = Budget::start(BG_BUDGET);
    let instance_signer = signer(&state).await;
    let mut seen: HashSet<String> = HashSet::new();
    let mut next_url = Some(start_url);
    let mut total_linked = 0usize;

    for _ in 0..BG_MAX_PAGES {
        if total_linked >= BG_MAX_ITEMS || budget.left().is_none() {
            break;
        }
        let Some(url) = next_url.take() else {
            break;
        };
        if same_origin_url(&url, &actor_uri).is_none() {
            break;
        }
        tokio::time::sleep(BG_PAGE_DELAY).await;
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
            break;
        }
        let page_len = page_uris.len();
        let new_edges = link_actor_uris(&state, &account_id, followers, page_uris, &budget).await;
        total_linked += page_len;
        // Diff-stop: every edge on this page was already stored locally.
        if new_edges == 0 {
            tracing::debug!(
                account = %account_id,
                followers,
                total_linked,
                "background graph backfill diff-stopped on known page"
            );
            break;
        }
        next_url = page
            .get("next")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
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
    let left = budget.left()?;
    tokio::time::timeout(
        left,
        remote::get(state, &parsed, host, DOCUMENT_ACCEPT, signer),
    )
    .await
    .ok()?
    .ok()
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
