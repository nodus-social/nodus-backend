//! Server-side link previews for statuses.
//!
//! A status carries one primary preview card. Generic web links are fetched through the
//! guarded outbound client and reduced to Mastodon's `PreviewCard` fields plus a `kind`
//! discriminator; fediverse account and status links paint richer account/status cards
//! from stored rows (resolving an unknown remote account through the existing guarded
//! account lookup). Cards are stored per status and cached per URL with a 24-hour TTL.
//!
//! Read paths emit stored cards only: an anonymous or signed-in read never performs an
//! outbound fetch of a post's link. A local publish schedules one bounded background
//! refresh so the next ordinary read already finds the card.

mod cards;
mod extract;
mod fetch;
mod html_meta;
mod hydrate;
mod resolve;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::Duration as StdDuration;

use serde_json::Value;
use tokio::sync::Semaphore;

use nodus_server_store::hydrate::RowMap;
use nodus_server_store::statuses::{self, StatusRow};

use crate::dto::StatusDto;
use crate::state::AppState;

/// How many detached local-publish refreshes may run at once.
///
/// These process-local semaphores stay the link-preview-specific ceiling alongside the
/// hardening guard's global/per-host `RemoteBudget`: the background task takes both
/// before any outbound read, so a request-triggered crawler and a burst of local posts
/// share one outbound ceiling without either taking the other's path to federation.
const BACKGROUND_PERMITS: usize = 4;
/// How many refreshes one host may have in flight at once.
const PER_HOST_PERMITS: usize = 2;
/// Upper bound on tracked hosts so a local user posting many links cannot grow the map.
const MAX_TRACKED_HOSTS: usize = 256;
/// The wall-clock budget one detached local-publish refresh may spend.
const BACKGROUND_BUDGET: StdDuration = StdDuration::from_secs(4);
/// How long a refresh waits for its per-host slot before giving up.
const HOST_WAIT: StdDuration = StdDuration::from_secs(4);

/// Bounds detached refresh tasks so an outbox walk cannot start dozens of fetches.
static BACKGROUND_GATE: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(BACKGROUND_PERMITS)));
/// One semaphore per outbound host, bounded by [`MAX_TRACKED_HOSTS`].
static HOST_GATES: LazyLock<Mutex<HashMap<String, Arc<Semaphore>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Reads only already-stored cards for `rows`, without any network read.
///
/// The link pre-scan keeps a page without a link from paying even the stored-preview
/// query, exactly as the DTO attachment path does.
pub(crate) async fn stored_cards_for_rows(state: &AppState, rows: &[StatusRow]) -> RowMap<Value> {
    if rows.is_empty() {
        return RowMap::new();
    }
    let local_domain = &state.instance().domain;
    let carries_link = rows.iter().any(|row| {
        extract::extract_candidate(&row.content_html, &row.content, local_domain, &[]).is_some()
    });
    if !carries_link {
        return RowMap::new();
    }
    let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
    stored_cards_for_ids(state, &ids).await
}

/// Attaches stored cards to DTOs, with no status read beyond the stored preview lookup.
///
/// The link pre-scan keeps the common no-link path free of even this read.
pub(crate) async fn attach_stored_for_dtos(state: &AppState, dtos: &mut [StatusDto]) {
    let local_domain = &state.instance().domain;
    if !dtos
        .iter()
        .any(|dto| any_dto_has_link(dto, local_domain, 0))
    {
        return;
    }
    let ids = collect_dto_ids(dtos);
    if ids.is_empty() {
        return;
    }
    let cards = stored_cards_for_ids(state, &ids).await;
    attach_cards(dtos, &cards);
}

async fn stored_cards_for_ids(state: &AppState, ids: &[String]) -> RowMap<Value> {
    let cards: RowMap<Value> =
        match nodus_server_store::link_previews::by_statuses(state.store().pool(), ids).await {
            Ok(stored) => stored
                .into_iter()
                .map(|(id, preview)| (id, preview.card))
                .collect(),
            Err(error) => {
                tracing::warn!(%error, "could not read stored link previews");
                return RowMap::new();
            }
        };
    let mut cards = filter_visible_rich_cards(state, cards).await;
    let instance = state.instance();
    for card in cards.values_mut() {
        scrub_external_card_urls(card, instance);
    }
    cards
}

fn scrub_json_url_field(
    obj: &mut serde_json::Map<String, Value>,
    key: &str,
    blank_with_null: bool,
    instance: &nodus_server_core::instance::InstanceConfig,
) {
    if let Some(Value::String(raw)) = obj.get_mut(key) {
        if !raw.is_empty() && !crate::federated_media::is_local_url(raw, instance) {
            if blank_with_null {
                obj.insert(key.to_owned(), Value::Null);
            } else {
                raw.clear();
            }
        }
    }
}

fn scrub_account_json(account: &mut Value, instance: &nodus_server_core::instance::InstanceConfig) {
    let Some(obj) = account.as_object_mut() else {
        return;
    };
    if let Some(Value::String(raw)) = obj.get_mut("avatar") {
        if !crate::federated_media::is_local_url(raw, instance) {
            *raw = instance.url("/media/default-avatar.png");
        }
    }
    if let Some(Value::String(raw)) = obj.get_mut("avatar_static") {
        if !crate::federated_media::is_local_url(raw, instance) {
            *raw = instance.url("/media/default-avatar.png");
        }
    }
    scrub_json_url_field(obj, "header", false, instance);
    scrub_json_url_field(obj, "header_static", false, instance);
    if let Some(Value::Array(emojis)) = obj.get_mut("emojis") {
        emojis.retain(|emoji| {
            emoji
                .get("url")
                .and_then(Value::as_str)
                .is_some_and(|url| crate::federated_media::is_local_url(url, instance))
        });
    }
    if let Some(Value::Array(roles)) = obj.get_mut("roles") {
        for role in roles {
            if let Some(map) = role.as_object_mut() {
                scrub_json_url_field(map, "icon_url", true, instance);
            }
        }
    }
    if let Some(Value::Array(decos)) = obj.get_mut("avatar_decorations") {
        decos.retain(|deco| {
            deco.get("url")
                .and_then(Value::as_str)
                .is_some_and(|url| crate::federated_media::is_local_url(url, instance))
        });
    }
}

/// Ensures link preview cards never expose un-federated external media URLs to clients.
pub(crate) fn scrub_external_card_urls(
    card: &mut Value,
    instance: &nodus_server_core::instance::InstanceConfig,
) {
    let Some(obj) = card.as_object_mut() else {
        return;
    };
    scrub_json_url_field(obj, "image", true, instance);
    scrub_json_url_field(obj, "favicon", true, instance);
    if let Some(account) = obj.get_mut("account") {
        scrub_account_json(account, instance);
    }
    if let Some(status) = obj.get_mut("status").and_then(Value::as_object_mut) {
        if let Some(account) = status.get_mut("account") {
            scrub_account_json(account, instance);
        }
        if let Some(Value::Array(media)) = status.get_mut("media_attachments") {
            for item in media {
                if let Some(map) = item.as_object_mut() {
                    scrub_json_url_field(map, "url", false, instance);
                    scrub_json_url_field(map, "preview_url", false, instance);
                }
            }
        }
        if let Some(Value::Array(emojis)) = status.get_mut("emojis") {
            emojis.retain(|emoji| {
                emoji
                    .get("url")
                    .and_then(Value::as_str)
                    .is_some_and(|url| crate::federated_media::is_local_url(url, instance))
            });
        }
    }
}

/// The embedded target ids named by the rich cards in one read.
struct RichCardTargets {
    status_ids: Vec<String>,
    account_ids: Vec<String>,
}

fn rich_card_targets(cards: &RowMap<Value>) -> RichCardTargets {
    let mut targets = RichCardTargets {
        status_ids: Vec::new(),
        account_ids: Vec::new(),
    };
    for card in cards.values() {
        match card.get("kind").and_then(Value::as_str) {
            Some("status") => {
                let Some(target) = card.get("status") else {
                    continue;
                };
                if let Some(id) = target.get("id").and_then(Value::as_str) {
                    targets.status_ids.push(id.to_owned());
                }
                if let Some(id) = target
                    .get("account")
                    .and_then(|account| account.get("id"))
                    .and_then(Value::as_str)
                {
                    targets.account_ids.push(id.to_owned());
                }
            }
            Some("account") => {
                if let Some(id) = card
                    .get("account")
                    .and_then(|account| account.get("id"))
                    .and_then(Value::as_str)
                {
                    targets.account_ids.push(id.to_owned());
                }
            }
            _ => {}
        }
    }
    targets.status_ids.sort_unstable();
    targets.status_ids.dedup();
    targets.account_ids.sort_unstable();
    targets.account_ids.dedup();
    targets
}

/// Drops stored rich cards whose embedded target is no longer a live public status or a
/// live account.
///
/// Lifecycle seams purge a target's referring preview rows when it is deleted,
/// quarantined or suspended; this read-side check is the second line of defence for a
/// target that was narrowed later, was hidden by moderation on another surface, or had a
/// stale row written before the purge existed.
async fn filter_visible_rich_cards(state: &AppState, mut cards: RowMap<Value>) -> RowMap<Value> {
    let RichCardTargets {
        status_ids: target_status_ids,
        account_ids: target_account_ids,
    } = rich_card_targets(&cards);
    if target_status_ids.is_empty() && target_account_ids.is_empty() {
        return cards;
    }

    let pool = state.store().pool();
    let public_statuses = match statuses::public_status_ids(pool, &target_status_ids).await {
        Ok(ids) => ids,
        Err(error) => {
            tracing::warn!(%error, "could not revalidate link preview status targets");
            return drop_rich_cards(cards);
        }
    };
    let hidden_statuses =
        match statuses::public_hidden_status_ids(pool, &target_status_ids, None).await {
            Ok(ids) => ids,
            Err(error) => {
                tracing::warn!(%error, "could not revalidate link preview status visibility");
                return drop_rich_cards(cards);
            }
        };
    let live_accounts: HashSet<String> = if target_account_ids.is_empty() {
        HashSet::new()
    } else {
        match state
            .store()
            .batch()
            .accounts(&target_account_ids)
            .run()
            .await
        {
            Ok(outcome) => outcome
                .accounts
                .values()
                .filter(|account| account.deleted_at.is_none() && account.suspended_at.is_none())
                .map(|account| account.id.clone())
                .collect(),
            Err(error) => {
                tracing::warn!(%error, "could not revalidate link preview account targets");
                return drop_rich_cards(cards);
            }
        }
    };

    cards.retain(|_, card| match card.get("kind").and_then(Value::as_str) {
        Some("status") => {
            let Some(target) = card.get("status") else {
                return false;
            };
            let Some(status_id) = target.get("id").and_then(Value::as_str) else {
                return false;
            };
            let Some(account_id) = target
                .get("account")
                .and_then(|account| account.get("id"))
                .and_then(Value::as_str)
            else {
                return false;
            };
            public_statuses.contains(status_id)
                && !hidden_statuses.contains(status_id)
                && live_accounts.contains(account_id)
        }
        Some("account") => card
            .get("account")
            .and_then(|account| account.get("id"))
            .and_then(Value::as_str)
            .is_some_and(|id| live_accounts.contains(id)),
        _ => true,
    });
    cards
}

fn drop_rich_cards(cards: RowMap<Value>) -> RowMap<Value> {
    cards
        .into_iter()
        .filter(|(_, card)| {
            !matches!(
                card.get("kind").and_then(Value::as_str),
                Some("status" | "account")
            )
        })
        .collect()
}

/// Attaches one card map to a DTO tree (self, boost target and one-level quote).
pub(crate) fn attach_cards(dtos: &mut [StatusDto], cards: &RowMap<Value>) {
    for dto in dtos {
        attach_recursive(dto, cards, 0);
    }
}

fn attach_recursive(dto: &mut StatusDto, cards: &RowMap<Value>, depth: u8) {
    if depth > 2 {
        return;
    }
    if let Some(card) = cards.get(&dto.id) {
        dto.card = Some(card.clone());
    }
    if let Some(reblog) = dto.reblog.as_mut() {
        attach_recursive(reblog, cards, depth + 1);
    }
    if let Some(quote) = dto.quote.as_mut() {
        attach_recursive(quote, cards, depth + 1);
    }
}

fn collect_dto_ids(dtos: &[StatusDto]) -> Vec<String> {
    let mut ids = Vec::new();
    for dto in dtos {
        collect_dto_ids_recursive(dto, &mut ids, 0);
    }
    ids.sort_unstable();
    ids.dedup();
    ids
}

fn collect_dto_ids_recursive(dto: &StatusDto, ids: &mut Vec<String>, depth: u8) {
    if depth > 2 {
        return;
    }
    ids.push(dto.id.clone());
    if let Some(reblog) = dto.reblog.as_deref() {
        collect_dto_ids_recursive(reblog, ids, depth + 1);
    }
    if let Some(quote) = dto.quote.as_deref() {
        collect_dto_ids_recursive(quote, ids, depth + 1);
    }
}

fn any_dto_has_link(dto: &StatusDto, local_domain: &str, depth: u8) -> bool {
    if depth > 2 {
        return false;
    }
    let content_source = dto.content_source.as_deref().unwrap_or_default();
    if extract::extract_candidate(&dto.content, content_source, local_domain, &[]).is_some() {
        return true;
    }
    dto.reblog
        .as_deref()
        .is_some_and(|reblog| any_dto_has_link(reblog, local_domain, depth + 1))
        || dto
            .quote
            .as_deref()
            .is_some_and(|quote| any_dto_has_link(quote, local_domain, depth + 1))
}

/// Starts a bounded background refresh for a locally published status carrying a link.
///
/// Read paths never call this: it runs only after a local create (including a scheduled
/// publish), so remote posts and anonymous reads cannot turn link previews into an
/// outbound fetch proxy. A full background pool or host gate skips the refresh; a later
/// create retries for the same content.
pub(crate) fn schedule_for_row(state: &AppState, row: &StatusRow) {
    if row.reblog_of_id.is_some() {
        return;
    }
    let local_domain = &state.instance().domain;
    let Some(link) = extract::extract_candidate(&row.content_html, &row.content, local_domain, &[])
    else {
        return;
    };
    let Some(host_gate) = host_gate(&link.host) else {
        return;
    };
    let Ok(permit) = BACKGROUND_GATE.clone().try_acquire_owned() else {
        tracing::debug!(
            host = %link.host,
            "link preview refresh skipped: background permit pool is full"
        );
        return;
    };
    let state = state.clone();
    let host = link.host;
    let row = row.clone();
    tokio::spawn(async move {
        let _permit = permit;
        let Ok(Ok(_host_permit)) = tokio::time::timeout(HOST_WAIT, host_gate.acquire_owned()).await
        else {
            return;
        };
        // A budget refusal is local truncation, not a peer failure: skip the refresh and
        // leave the stored card or retry state untouched rather than recording a failed
        // fetch. Account links resolved inside the refresh also pass through the guarded
        // remote client, which takes its own slot for that fetch.
        let Some(_budget) = state.remote_budget().acquire(&host).await else {
            tracing::debug!(
                host = %host,
                "link preview refresh skipped: outbound fetch budget exhausted"
            );
            return;
        };
        let _ = hydrate::refresh_cards_for_rows(
            &state,
            std::slice::from_ref(&row),
            1,
            BACKGROUND_BUDGET,
        )
        .await;
    });
}

fn host_gate(host: &str) -> Option<Arc<Semaphore>> {
    let mut gates = HOST_GATES.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(gate) = gates.get(host) {
        return Some(Arc::clone(gate));
    }
    if gates.len() >= MAX_TRACKED_HOSTS {
        // Drop only gates nobody else holds, so the map tracks in-flight fetches and a
        // saturated host keeps its existing semaphore instead of being replaced.
        gates.retain(|_, gate| Arc::strong_count(gate) > 1);
    }
    if gates.len() >= MAX_TRACKED_HOSTS {
        tracing::warn!(
            host,
            tracked = gates.len(),
            "link preview host gate map is full; skipping this host"
        );
        return None;
    }
    let gate = Arc::new(Semaphore::new(PER_HOST_PERMITS));
    gates.insert(host.to_owned(), Arc::clone(&gate));
    Some(gate)
}
