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

use std::time::Duration as StdDuration;

use nodus_server_store::accounts::{self, AccountRow};

use super::{publish_backfilled_statuses, try_background_permit, Budget};
use crate::error::ApiResult;
use crate::state::AppState;

use ingest::{ingest_page, Fetches};
use page::{actor_outbox, outbox_next as next_page, read_page};

/// The most outbox pages one step reads, so a page query between pages can see what the
/// previous one stored and a slow peer cannot stretch a single step.
const PAGES_PER_REQUEST: usize = 1;

/// Extra pages walked when a page stored nothing and the outbox names a next page:
/// an outbox whose first pages are only unsupported or failed activities must not read
/// as an empty profile while there is content behind them.
const EMPTY_PAGE_FALLBACK_MAX: usize = 4;

/// The most pages one background run walks before yielding and rescheduling itself.
const BACKGROUND_PAGES_PER_RUN: usize = 4;
/// The most wall-clock time one background run may spend on the peer.
const BACKGROUND_WALK_BUDGET: StdDuration = StdDuration::from_secs(20);
/// How long a capped run waits before the next run on the same account.
const BACKGROUND_RESCHEDULE_DELAY: StdDuration = StdDuration::from_millis(100);

/// Whether the walk may read another page after `walked` pages stored `stored` rows.
///
/// One page ends the step once it stored statuses: the caller's page query reads them
/// back and `remote_outbox_next` offers "load older". A page that stored nothing gets at
/// most one fallback page, never a crawl through an unroutable history.
pub(super) fn may_read_next(walked: usize, stored: usize) -> bool {
    walked < PAGES_PER_REQUEST
        || (stored == 0 && walked < PAGES_PER_REQUEST + EMPTY_PAGE_FALLBACK_MAX)
}

/// What one [`walk_within`] step did, for the background runner and its live updates.
pub(super) struct WalkOutcome {
    pub(super) account: AccountRow,
    pub(super) pages: usize,
    pub(super) new_status_ids: Vec<String>,
    pub(super) failed: bool,
    pub(super) truncated: bool,
}

/// Walks `account`'s outbox one step inside a caller's shared budget.
///
/// Returns the row with the walk's state stored: the page a later walk continues from,
/// when it ran, and whether it failed. The rows it stores are read back by the caller's
/// ordinary page query, which is the one ordering every profile page uses.
#[allow(clippy::too_many_lines)]
pub(super) async fn walk_within(
    state: &AppState,
    account: &AccountRow,
    want: u32,
    budget: &Budget,
) -> ApiResult<WalkOutcome> {
    let Some(actor_uri) = account.uri.as_deref() else {
        return Ok(WalkOutcome {
            account: account.clone(),
            pages: 0,
            new_status_ids: Vec::new(),
            failed: false,
            truncated: false,
        });
    };
    let Some(actor) = super::same_origin_url(actor_uri, actor_uri) else {
        return Ok(WalkOutcome {
            account: account.clone(),
            pages: 0,
            new_status_ids: Vec::new(),
            failed: false,
            truncated: false,
        });
    };
    let Some(host) = actor.host_str().map(str::to_ascii_lowercase) else {
        return Ok(WalkOutcome {
            account: account.clone(),
            pages: 0,
            new_status_ids: Vec::new(),
            failed: false,
            truncated: false,
        });
    };
    let signer = super::signer(state).await;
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
    let mut new_status_ids = Vec::new();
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
            read_page(state, &page_url, actor_uri, &host, signer.as_ref(), budget).await
        {
            walked += 1;
            cursor = next_page(&document, actor_uri);
            let is_first_page = walked == 1 && stored_next.is_none();
            let page_ids = ingest_page(
                state,
                account,
                &document,
                signer.as_ref(),
                budget,
                &mut fetches,
                is_first_page,
            )
            .await?;
            stored += page_ids.len();
            new_status_ids.extend(page_ids);
            // Note: optional enrichment refusals inside `ingest_page` (boost targets /
            // reply parents) must NOT abort the outbox walk itself; the inline notes on
            // the page were already stored and `cursor` points to the next valid page.
        } else if budget.refused_since(before) {
            // A local refusal (outbound budget or spent request time) is truncation, not
            // a peer failure: keep the cursor we had and leave the retry window unpoisoned.
            truncated = true;
            break;
        } else if !tried_actor_link {
            tried_actor_link = true;
            let before = budget.refusals();
            if let Ok(link) =
                actor_outbox(state, &actor, actor_uri, &host, signer.as_ref(), budget).await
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
    Ok(WalkOutcome {
        account: saved,
        pages: walked,
        new_status_ids,
        failed,
        truncated,
    })
}

/// Runs the outbox walk in the background, one page per step, until exhausted or capped.
///
/// Single-flight per account and bounded by the shared background permit pool. Each step
/// persists `remote_outbox_next` and publishes an `update` event for the rows it stored.
/// A run that hits its page cap with pages left reschedules itself after a short pause;
/// a local budget refusal or failure stops and leaves the durable cursor for the next read.
pub(super) async fn run_background(
    state: &AppState,
    account_id: &str,
    want: u32,
    viewer: Option<&str>,
    mut force_first: bool,
) {
    let gate = state
        .remote_budget()
        .single_flight(&format!("outbox:{account_id}"));
    let Ok(_flight) = gate.try_lock_owned() else {
        return;
    };
    loop {
        let Some(permit) = try_background_permit() else {
            tracing::debug!(account = %account_id, "outbox backfill deferred: background pool full");
            return;
        };
        let more = run_once(state, account_id, want, viewer, force_first).await;
        force_first = false;
        drop(permit);
        if !more {
            return;
        }
        tokio::time::sleep(BACKGROUND_RESCHEDULE_DELAY).await;
    }
}

/// One bounded background run; `true` means it stopped at its page cap with work left.
async fn run_once(
    state: &AppState,
    account_id: &str,
    want: u32,
    viewer: Option<&str>,
    mut force_first: bool,
) -> bool {
    let budget = Budget::start(BACKGROUND_WALK_BUDGET);
    let mut pages = 0usize;
    loop {
        if budget.left().is_none() {
            // If we made progress before hitting the wall-clock slice, yield and
            // reschedule so slow peers finish walking instead of stalling mid-outbox.
            return pages > 0;
        }
        if pages >= BACKGROUND_PAGES_PER_RUN {
            return true;
        }
        let account = match state.store().account(account_id).await {
            Ok(Some(account)) => account,
            Ok(None) => return false,
            Err(error) => {
                tracing::warn!(account = %account_id, %error, "could not re-read account for outbox backfill");
                return false;
            }
        };
        if !force_first && !super::outbox_pending(&account) {
            return false;
        }
        force_first = false;
        let outcome = match walk_within(state, &account, want, &budget).await {
            Ok(outcome) => outcome,
            Err(error) => {
                tracing::warn!(account = %account_id, message = error.message(), "outbox background walk failed");
                return false;
            }
        };
        publish_backfilled_statuses(state, viewer, &outcome.new_status_ids).await;
        pages += outcome.pages;
        if outcome.pages == 0 || outcome.failed {
            return false;
        }
        if outcome.truncated {
            return outcome.account.remote_outbox_next.is_some();
        }
        if outcome.account.remote_outbox_next.is_none() {
            crate::client_sync::notify_backfill_done(&format!("account:{account_id}"));
            return false;
        }
    }
}
