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

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::Duration as StdDuration;

use serde_json::Value;
use tokio::sync::Semaphore;

use nodus_server_store::hydrate::RowMap;
use nodus_server_store::statuses::StatusRow;

use crate::dto::StatusDto;
use crate::state::AppState;

/// How many detached local-publish refreshes may run at once.
///
/// These process-local gates are the seam the hardening worker's global/per-host
/// `RemoteBudget` replaces: the background task acquires them before any outbound read,
/// so routing both through that budget later changes this one module, not the callers.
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
    match nodus_server_store::link_previews::by_statuses(state.store().pool(), ids).await {
        Ok(stored) => stored
            .into_iter()
            .map(|(id, preview)| (id, preview.card))
            .collect(),
        Err(error) => {
            tracing::warn!(%error, "could not read stored link previews");
            RowMap::new()
        }
    }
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
/// Read paths never call this: it runs only after a local create/edit, so remote posts
/// and anonymous reads cannot turn link previews into an outbound fetch proxy. A full
/// permit pool skips the refresh; a later edit or create retries for the same content.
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
        return;
    };
    let state = state.clone();
    let row = row.clone();
    tokio::spawn(async move {
        let _permit = permit;
        let Ok(Ok(_host_permit)) = tokio::time::timeout(HOST_WAIT, host_gate.acquire_owned()).await
        else {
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
        gates.retain(|_, gate| gate.available_permits() > 0);
    }
    if gates.len() >= MAX_TRACKED_HOSTS {
        return None;
    }
    let gate = Arc::new(Semaphore::new(PER_HOST_PERMITS));
    gates.insert(host.to_owned(), Arc::clone(&gate));
    Some(gate)
}
