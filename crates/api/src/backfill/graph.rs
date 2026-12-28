//! On-demand bounded backfill of remote accounts' `followers` and `following` collections.
//!
//! Many Fediverse servers (Pleroma, Akkoma, GoToSocial, Misskey, and Mastodon instances
//! where the user has not hidden their social graph) expose paginated ActivityPub
//! `OrderedCollection` pages on `/followers` and `/following`. Others withhold them for
//! privacy (omitting `first`/`orderedItems` or returning 401/403). This module walks at
//! most a couple of pages within a short request budget, resolves the actor URIs through
//! the guarded remote fetcher, and records accepted `follow` edges so `/api/v1/accounts/{id}/followers`
//! and `/following` can return real accounts when the remote server shares them.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use nodus_server_store::accounts::AccountRow;
use serde_json::Value;

use super::{Budget, DOCUMENT_ACCEPT, fetchable_url, same_origin_url, signer};
use crate::remote::{self, Signer};
use crate::state::AppState;

/// How long a remote graph walk is cached before asking the peer again.
const GRAPH_TTL: Duration = Duration::from_secs(5 * 60);
/// Maximum time spent fetching a remote followers/following collection per request.
const GRAPH_BUDGET: Duration = Duration::from_secs(10);
/// Maximum collection pages walked per request.
const MAX_PAGES: usize = 8;
/// Maximum actor URIs resolved and linked per walk.
const MAX_ITEMS: usize = 160;

static RECENT: LazyLock<Mutex<HashMap<(String, bool), Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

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

/// Fetches a bounded slice of a remote account's `followers` or `following` collection
/// and records any resolved remote actors in the `follow` table.
///
/// Errors or privacy refusals (401/403, missing `first`/`orderedItems`) are swallowed
/// quietly after marking the TTL so the endpoint still returns whatever local/known
/// rows exist without hanging or repeatedly hammering a private peer.
pub(crate) async fn refresh_follow_list(
    state: &AppState,
    account: &AccountRow,
    followers: bool,
) {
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
    let mut uris = collect_actor_uris(
        state,
        &direct_url,
        actor_uri,
        instance_signer.as_ref(),
        &budget,
    )
    .await;
    if uris.is_empty() {
        if let Some(actor_doc) =
            fetch_json(state, actor_uri, instance_signer.as_ref(), &budget).await
        {
            if let Some(collection_url) = collection_field(&actor_doc, kind) {
                if collection_url != direct_url
                    && same_origin_url(&collection_url, actor_uri).is_some()
                {
                    uris = collect_actor_uris(
                        state,
                        &collection_url,
                        actor_uri,
                        instance_signer.as_ref(),
                        &budget,
                    )
                    .await;
                }
            }
        }
    }
    if uris.is_empty() {
        return;
    }

    // Resolve actor URIs with bounded concurrency (max 6 in flight) and skip network
    // fetches for actors already present in Postgres.
    const MAX_CONCURRENCY: usize = 6;
    let mut join_set = tokio::task::JoinSet::new();
    for uri in uris.into_iter().take(MAX_ITEMS) {
        if budget.left().is_none() {
            break;
        }
        while join_set.len() >= MAX_CONCURRENCY {
            let _ = join_set.join_next().await;
        }
        let state = state.clone();
        let target_account_id = account.id.clone();
        let remaining = budget.left().unwrap_or(Duration::from_millis(500));
        join_set.spawn(async move {
            let peer = match nodus_server_store::accounts::by_uri(state.store().pool(), &uri).await
            {
                Ok(Some(existing)) => existing,
                _ => {
                    let resolved = tokio::time::timeout(
                        remaining,
                        crate::activitypub::ensure_remote_actor_guarded(&state, &uri),
                    )
                    .await;
                    match resolved {
                        Ok(Ok(row)) => row,
                        _ => return,
                    }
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
            let _ = nodus_server_store::social::follow(
                state.store().pool(),
                follower_id,
                target_id,
                true,
                false,
            )
            .await;
        });
    }
    while join_set.join_next().await.is_some() {}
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

async fn collect_actor_uris(
    state: &AppState,
    collection_url: &str,
    actor_uri: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Vec<String> {
    let Some(root) = fetch_json(state, collection_url, signer, budget).await else {
        return Vec::new();
    };
    let mut out = Vec::new();
    extract_uris(&root, &mut out);
    if out.len() >= MAX_ITEMS {
        return out;
    }

    let mut next_url = match root.get("first") {
        Some(Value::String(url)) => Some(url.clone()),
        Some(Value::Object(page)) => {
            extract_uris(&Value::Object(page.clone()), &mut out);
            page.get("next").and_then(Value::as_str).map(ToOwned::to_owned)
        }
        _ => None,
    };

    for _ in 0..MAX_PAGES {
        if out.len() >= MAX_ITEMS {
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
        extract_uris(&page, &mut out);
        next_url = page
            .get("next")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
    }
    out
}

fn extract_uris(doc: &Value, out: &mut Vec<String>) {
    let items = doc
        .get("orderedItems")
        .or_else(|| doc.get("items"))
        .and_then(Value::as_array);
    let Some(items) = items else {
        return;
    };
    for item in items {
        if out.len() >= MAX_ITEMS {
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
