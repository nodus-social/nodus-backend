//! Walking a remote account's outbox into the local status table.
//!
//! An outbox page is a list of activities: `Create` with the note inline is the shape
//! Mastodon and Misskey both publish, and `Announce` naming (or embedding) somebody else's
//! note is how a boost is published. Both are stored through the paths an inbound activity
//! uses — `activitypub::ingest_note` for a note, `statuses::reblog_remote_status` for a
//! boost — so a post backfilled here is the same row a delivery would have written (media,
//! custom emoji, tags and poll included) and storing it twice stores it once.
//!
//! [`page`] is what a peer's outbox says, [`ingest`] is what this instance stores for it;
//! the loop here is the only place that decides how far one request walks.

pub(super) mod ingest;
pub(super) mod page;
#[cfg(test)]
mod refresh_tests;
#[cfg(test)]
mod tests;

use nodus_server_store::accounts::{self, AccountRow};

use super::{Budget, REQUEST_BUDGET};
use crate::error::ApiResult;
use crate::state::AppState;

use ingest::{ingest_page, Fetches};
use page::{actor_outbox, outbox_next as next_page, read_page};

/// The most outbox pages one request walks, so one cold profile renders its first page
/// quickly and leaves the rest of the history for "load older".
const PAGES_PER_REQUEST: usize = 1;

/// One extra page is walked when the page read stored nothing and the outbox names a next
/// page: an outbox whose first page is only unsupported or failed activities must not read
/// as an empty profile while there is content behind it.
const EMPTY_PAGE_FALLBACK_MAX: usize = 1;

/// Whether the walk may read another page after `walked` pages stored `stored` rows.
///
/// One page ends the request once it stored statuses: the caller's page query reads them
/// back and `remote_outbox_next` offers "load older". A page that stored nothing gets at
/// most one fallback page, never a crawl through an unroutable history.
pub(super) fn may_read_next(walked: usize, stored: usize) -> bool {
    walked < PAGES_PER_REQUEST
        || (stored == 0 && walked < PAGES_PER_REQUEST + EMPTY_PAGE_FALLBACK_MAX)
}

/// Walks `account`'s outbox when the stored copy is missing or stale.
pub(super) async fn refresh(
    state: &AppState,
    account: AccountRow,
    want: u32,
) -> ApiResult<AccountRow> {
    walk(state, &account, want).await
}

/// Walks as much of `account`'s outbox as this request is allowed to.
///
/// Returns the row with the walk's state stored: the page a later walk continues from, when
/// it ran, and whether it failed. The rows it stores are read back by the caller's ordinary
/// page query, which is the one ordering every profile page uses.
pub(super) async fn walk(
    state: &AppState,
    account: &AccountRow,
    want: u32,
) -> ApiResult<AccountRow> {
    let Some(actor_uri) = account.uri.as_deref() else {
        return Ok(account.clone());
    };
    let Some(actor) = super::same_origin_url(actor_uri, actor_uri) else {
        return Ok(account.clone());
    };
    let Some(host) = actor.host_str().map(str::to_ascii_lowercase) else {
        return Ok(account.clone());
    };
    let signer = super::signer(state).await;
    let budget = Budget::start(REQUEST_BUDGET);
    let limit = usize::try_from(want).unwrap_or(usize::from(u16::MAX));
    // `{actor}/outbox` is where both Mastodon and Misskey publish the outbox, so it is the
    // first read; a stored page takes precedence, which is how a walk resumes.
    let derived = format!("{}/outbox", actor_uri.trim_end_matches('/'));
    let stored_next = account
        .remote_outbox_next
        .as_deref()
        .and_then(|next| super::same_origin_url(next, actor_uri))
        .map(|url| url.to_string());
    let mut cursor = stored_next.clone().or_else(|| Some(derived.clone()));
    let mut tried_actor_link = cursor.as_deref() != Some(derived.as_str());
    let mut failed = false;
    let mut truncated = false;
    let mut walked = 0usize;
    let mut stored = 0usize;
    let mut fetches = Fetches::default();
    while let Some(page_url) = cursor.clone() {
        if !may_read_next(walked, stored) || stored >= limit {
            break;
        }
        if budget.left().is_none() {
            truncated = true;
            break;
        }
        let before = budget.refusals();
        if let Some(document) =
            read_page(state, &page_url, actor_uri, &host, signer.as_ref(), &budget).await
        {
            walked += 1;
            cursor = next_page(&document, actor_uri);
            let before_ingest = budget.refusals();
            stored += ingest_page(
                state,
                account,
                &document,
                signer.as_ref(),
                &budget,
                &mut fetches,
            )
            .await?;
            if budget.refused_since(before_ingest) {
                truncated = true;
                break;
            }
        } else if budget.refused_since(before) {
            // A local refusal (outbound budget or spent request time) is truncation, not
            // a peer failure: keep the cursor we had and leave the retry window unpoisoned.
            truncated = true;
            break;
        } else if !tried_actor_link {
            tried_actor_link = true;
            let before = budget.refusals();
            if let Ok(link) =
                actor_outbox(state, &actor, actor_uri, &host, signer.as_ref(), &budget).await
            {
                cursor = link;
            } else if budget.refused_since(before) {
                truncated = true;
                break;
            } else {
                // `cursor` still names the page that failed, so the retry resumes there
                // instead of starting the history over.
                failed = true;
                break;
            }
        } else {
            failed = true;
            break;
        }
    }
    // A locally truncated walk keeps its resume point; a stored-empty account drops a
    // cursor that would otherwise make the empty page answer `502` (`missing_posts_error`)
    // even though this instance, not the peer, refused the fetch.
    let next = if truncated {
        if account.statuses_count == 0 && stored == 0 {
            None
        } else if walked == 0 {
            stored_next.as_deref()
        } else {
            cursor.as_deref()
        }
    } else {
        cursor.as_deref()
    };
    let saved = accounts::save_remote_outbox(state.store().pool(), &account.id, next, failed)
        .await?
        .unwrap_or_else(|| account.clone());
    Ok(saved)
}
