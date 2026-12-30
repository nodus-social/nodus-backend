//! Building and storing preview cards for a locally published status.
//!
//! This is the one outbound path for link previews: it runs only from the detached
//! background refresh scheduled by a local publish, never from a read handler. The
//! per-task budget and attempt cap keep a burst of local posts from becoming a burst of
//! network timeouts; a link whose fetch fails keeps its previous card and retries after
//! the shorter failure window.

use std::collections::HashSet;

use chrono::Utc;
use serde_json::Value;

use nodus_server_store::hydrate::RowMap;
use nodus_server_store::link_previews::{self, LinkPreview};
use nodus_server_store::media;
use nodus_server_store::statuses::StatusRow;

use crate::backfill::Budget;
use crate::state::AppState;

use super::cards;
use super::extract::{self, ClassifiedLink};
use super::resolve;

async fn candidate_links<'a>(
    state: &AppState,
    eligible: &[&'a StatusRow],
) -> Vec<(&'a StatusRow, ClassifiedLink)> {
    let local_domain = &state.instance().domain;
    let preliminary: Vec<(&StatusRow, Option<ClassifiedLink>)> = eligible
        .iter()
        .map(|row| {
            (
                *row,
                extract::extract_candidate(&row.content_html, &row.content, local_domain, &[]),
            )
        })
        .collect();
    if preliminary.iter().all(|(_, link)| link.is_none()) {
        return Vec::new();
    }
    let media_ids: Vec<String> = preliminary
        .iter()
        .filter_map(|(row, link)| link.as_ref().map(|_| row.id.clone()))
        .collect();
    let excluded = excluded_media_urls(state, &media_ids).await;
    preliminary
        .into_iter()
        .filter_map(|(row, _)| {
            let urls = excluded.get(&row.id).map_or(&[][..], Vec::as_slice);
            extract::extract_candidate(&row.content_html, &row.content, local_domain, urls)
                .map(|link| (row, link))
        })
        .collect()
}

pub(super) async fn refresh_cards_for_rows(
    state: &AppState,
    rows: &[StatusRow],
    max_attempts: usize,
    budget_limit: std::time::Duration,
) -> RowMap<Value> {
    let eligible = unique_non_wrappers(rows);
    if eligible.is_empty() {
        return RowMap::new();
    }
    let candidates = candidate_links(state, &eligible).await;
    if candidates.is_empty() {
        return RowMap::new();
    }

    let pool = state.store().pool();
    let status_ids: Vec<String> = candidates.iter().map(|(row, _)| row.id.clone()).collect();
    let stored = match link_previews::by_statuses(pool, &status_ids).await {
        Ok(map) => map,
        Err(error) => {
            tracing::warn!(%error, "could not read stored link previews");
            RowMap::new()
        }
    };
    let now = Utc::now();
    let mut result: RowMap<Value> = RowMap::new();
    let mut pending: Vec<(&StatusRow, ClassifiedLink, Option<LinkPreview>)> = Vec::new();
    for (row, link) in candidates {
        let previous = stored.get(&row.id).cloned();
        if link_previews::due(previous.as_ref(), &link.url, now) {
            pending.push((row, link, previous));
        } else if let Some(previous) = previous {
            result.insert(row.id.clone(), previous.card);
        }
    }
    if pending.is_empty() {
        return result;
    }

    let urls: Vec<String> = pending
        .iter()
        .map(|(_, link, _)| link.url.clone())
        .collect();
    let url_cache = match link_previews::by_urls(pool, &urls).await {
        Ok(map) => map,
        Err(error) => {
            tracing::warn!(%error, "could not read cached link preview URLs");
            RowMap::new()
        }
    };
    let budget = Budget::start(budget_limit);
    let mut attempts = 0_usize;
    for (row, link, previous) in pending {
        if let Some(cached) = url_cache.get(&link.url) {
            if !link_previews::due_url(Some(cached), now) {
                let mut card = cached.card.clone();
                if federate_card(state, &row.account_id, &link.url, &mut card).await {
                    save_url(pool, &link.url, &card, cached.failed).await;
                }
                save_status(pool, &row.id, &link.url, &card, cached.failed).await;
                result.insert(row.id.clone(), card);
                continue;
            }
        }
        if attempts >= max_attempts || budget.left().is_none() {
            if let Some(previous) = previous {
                result.insert(row.id.clone(), previous.card);
            }
            continue;
        }
        attempts += 1;
        let resolved = resolve::resolve_link(state, &row.account_id, &link, &budget).await;
        let old_card = previous
            .as_ref()
            .map(|previous| previous.card.clone())
            .or_else(|| url_cache.get(&link.url).map(|cached| cached.card.clone()));
        let failed = resolved.failed;
        let mut card = match (resolved.card, old_card) {
            (Some(card), _) => card.to_json(),
            (None, Some(old)) => old,
            (None, None) => cards::fallback_card(&link.url).to_json(),
        };
        federate_card(state, &row.account_id, &link.url, &mut card).await;
        save_url(pool, &link.url, &card, failed).await;
        save_status(pool, &row.id, &link.url, &card, failed).await;
        result.insert(row.id.clone(), card);
    }
    result
}

async fn federate_card(
    state: &AppState,
    owner_account_id: &str,
    link_url: &str,
    card: &mut Value,
) -> bool {
    crate::federated_media::federate_preview_image_fields(state, owner_account_id, link_url, card)
        .await
}

fn unique_non_wrappers(rows: &[StatusRow]) -> Vec<&StatusRow> {
    let mut seen = HashSet::new();
    rows.iter()
        .filter(|row| row.reblog_of_id.is_none())
        .filter(|row| seen.insert(row.id.as_str()))
        .collect()
}

async fn excluded_media_urls(state: &AppState, row_ids: &[String]) -> RowMap<Vec<String>> {
    if row_ids.is_empty() {
        return RowMap::new();
    }
    let media_rows = match media::by_statuses(state.store().pool(), row_ids).await {
        Ok(rows) => rows,
        Err(error) => {
            tracing::warn!(%error, "could not read media URLs for link extraction");
            return RowMap::new();
        }
    };
    let instance = state.instance();
    let mut excluded = RowMap::new();
    for item in media_rows {
        let Some(status_id) = item.status_id.clone() else {
            continue;
        };
        let urls = excluded.entry(status_id).or_insert_with(Vec::new);
        if let Some(remote) = item.remote_url.clone() {
            urls.push(remote);
        }
        urls.push(instance.url(&format!("/media/{}/original", item.id)));
        urls.push(instance.url(&format!("/media/{}/preview", item.id)));
        urls.push(instance.url(&format!("/media/{}/compressed", item.id)));
    }
    excluded
}

async fn save_status(pool: &sqlx::PgPool, status_id: &str, url: &str, card: &Value, failed: bool) {
    if let Err(error) = link_previews::save(pool, status_id, url, card, failed).await {
        tracing::warn!(status = %status_id, %error, "could not store a status link preview");
    }
}

async fn save_url(pool: &sqlx::PgPool, url: &str, card: &Value, failed: bool) {
    if let Err(error) = link_previews::save_url(pool, url, card, failed).await {
        tracing::warn!(url = %url, %error, "could not store a cached link preview");
    }
}
