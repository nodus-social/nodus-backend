//! The origin's favourites, boosts and replies for a remote status.
//!
//! A remote note's local counters only count what this instance stores, so a Misskey note
//! with 28 reactions and 15 renotes answered `0, 0, 0` everywhere. This module reads the
//! totals from the source — Misskey's `notes/show` for a `/notes/{id}` URI, otherwise the
//! note's `ActivityPub` document and the collections it links — stores them beside the
//! local counters, and throttles the work with the same TTL and failure retry the remote
//! profile backfill uses.
//!
//! Refresh is triggered where a single status, a thread or a page of statuses is read.
//! A page refresh asks only due Misskey notes and stops at a small cap inside one shared
//! budget, so reaction tallies and their custom emoji URLs reach feed cards, quoted cards
//! and replies without opening each post; the outbox-first profile load still stays one
//! page. Ingest records any counters a delivered note carries inline, which costs no
//! request.

mod activitypub;
mod misskey;
#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use nodus_server_store::remote_counts::{self as store_counts, RemoteStatusCounts};
use nodus_server_store::statuses::{self, StatusRow};

use crate::backfill::{self, Budget};
use crate::state::AppState;

/// How long a fetched remote status's counts are trusted before the next read asks again.
const COUNTS_TTL: Duration = Duration::seconds(60);
/// How long a failed count read is left alone before the next attempt.
const RETRY_AFTER_FAILURE: Duration = Duration::minutes(1);
/// The most time one single-status read may add asking the origin.
const STATUS_BUDGET: StdDuration = StdDuration::from_secs(4);
/// The most time one thread read may add for all of its statuses and authors together.
const THREAD_BUDGET: StdDuration = StdDuration::from_secs(4);
/// The most due remote statuses one thread read asks about; the rest keep stored counts.
const THREAD_STATUS_MAX: usize = 8;
/// The most due remote authors one thread read refreshes.
const THREAD_AUTHOR_MAX: usize = 6;
/// The most due Misskey notes one page read refreshes for reaction chips.
///
/// A page read happens on every timeline load, so this stays small and shares the same
/// outbound budget as a thread read: the first page a reader sees gets its reaction
/// tallies and custom emoji URLs, and the rest follow on the next refresh.
const PAGE_STATUS_MAX: usize = 8;
/// The most time a page read may add asking Misskey origins for reaction tallies.
const PAGE_BUDGET: StdDuration = StdDuration::from_secs(4);
/// A single status read only has its own status (and its boost target) and their authors.
const SHOW_STATUS_MAX: usize = 2;
const SHOW_AUTHOR_MAX: usize = 2;

/// The counters a delivered note carries inline, for recording at ingest without a fetch.
pub(crate) fn inline_counts(value: &serde_json::Value) -> RemoteStatusCounts {
    activitypub::inline_counts(value)
}

/// Refreshes the due Misskey notes on a page so reaction chips render without opening
/// each post.
///
/// Only Misskey note URIs are asked here: their `notes/show` answer carries the reaction
/// map and the `reactionEmojis` URLs the feed, quoted cards and replies draw. A plain
/// ActivityPub note has no reaction map to load, so hydrating a list does not turn every
/// federation post into an outbound document read. Rows are updated in place; rows the
/// budget could not reach keep their stored values.
pub(crate) async fn refresh_page(state: &AppState, rows: &mut [StatusRow]) {
    let budget = Budget::start(PAGE_BUDGET);
    let mut attempted = 0_usize;
    for row in rows {
        if attempted >= PAGE_STATUS_MAX || budget.left().is_none() {
            break;
        }
        if !is_misskey_note(row) || !status_due(row) {
            continue;
        }
        attempted += 1;
        let current = row.clone();
        *row = refresh_row_within(state, current, &budget).await;
    }
}

/// Whether a stored remote row names a Misskey note endpoint this module can ask.
fn is_misskey_note(row: &StatusRow) -> bool {
    row.uri
        .as_deref()
        .is_some_and(|uri| misskey::note_target(uri).is_some())
}

/// Refreshes one status a reader opened, plus its boost target when it is a boost.
///
/// A local status is returned untouched and costs no request. The updated status row is
/// written back so the caller's DTO carries the fresh totals; the boost target and both
/// authors are refreshed into the store, which the DTO reads after this returns.
pub(crate) async fn refresh_show(state: &AppState, row: &mut StatusRow) {
    // A status whose counts were read before serves its stored numbers immediately and
    // revalidates in the background when the TTL lapses; only a status never counted
    // blocks the read to ask the origin.
    if row.remote_counts_at.is_some() {
        if status_due(row) {
            let state = state.clone();
            let mut snapshot = row.clone();
            tokio::spawn(async move {
                refresh_show_inline(&state, &mut snapshot).await;
            });
        }
        return;
    }
    refresh_show_inline(state, row).await;
}

/// The blocking half of [`refresh_show`].
async fn refresh_show_inline(state: &AppState, row: &mut StatusRow) {
    let budget = Budget::start(STATUS_BUDGET);
    let mut rows = vec![row.clone()];
    if let Some(original_id) = row.reblog_of_id.as_deref() {
        if let Some(original) = original_for(state, original_id).await {
            rows.push(original);
        }
    }
    refresh_rows_within(state, &mut rows, SHOW_STATUS_MAX, &budget).await;
    *row = rows[0].clone();
    refresh_authors_within(state, &rows, SHOW_AUTHOR_MAX, &budget).await;
}

/// Refreshes the remote statuses and remote authors of one thread/context page.
pub(crate) async fn refresh_thread(state: &AppState, rows: &mut [StatusRow]) {
    // Once every due row already has stored counts, the thread serves those and refreshes
    // in the background; a row the origin has never counted still asks inline.
    let any_never_counted = rows
        .iter()
        .any(|row| !row.local && row.remote_counts_at.is_none() && status_due(row));
    if !any_never_counted {
        let any_due = rows.iter().any(|row| !row.local && status_due(row));
        if any_due {
            let state = state.clone();
            let mut snapshot = rows.to_vec();
            tokio::spawn(async move {
                refresh_thread_inline(&state, &mut snapshot).await;
            });
        }
        return;
    }
    refresh_thread_inline(state, rows).await;
}

/// The blocking half of [`refresh_thread`].
async fn refresh_thread_inline(state: &AppState, rows: &mut [StatusRow]) {
    let budget = Budget::start(THREAD_BUDGET);
    refresh_rows_within(state, rows, THREAD_STATUS_MAX, &budget).await;
    refresh_authors_within(state, rows, THREAD_AUTHOR_MAX, &budget).await;
}

async fn original_for(state: &AppState, status_id: &str) -> Option<StatusRow> {
    match statuses::by_id(state.store().pool(), status_id).await {
        Ok(row) => row,
        Err(error) => {
            tracing::warn!(status = %status_id, %error, "could not read a boost target");
            None
        }
    }
}

/// Refreshes the due rows in `rows`, stopping at `max` attempts or when the budget is gone.
async fn refresh_rows_within(
    state: &AppState,
    rows: &mut [StatusRow],
    max: usize,
    budget: &Budget,
) {
    let mut attempted = 0_usize;
    for row in rows {
        if attempted >= max || budget.left().is_none() {
            break;
        }
        if !status_due(row) {
            continue;
        }
        attempted += 1;
        let current = row.clone();
        *row = refresh_row_within(state, current, budget).await;
    }
}

/// Reads one due status's counts and stores them, or records the failed read.
async fn refresh_row_within(state: &AppState, row: StatusRow, budget: &Budget) -> StatusRow {
    let before = budget.refusals();
    let Some(counts) = fetch_counts(state, &row, budget).await else {
        if budget.refused_since(before) {
            tracing::debug!(
                status = %row.id,
                "remote status count refresh truncated by local budget"
            );
            return record_truncated(state, row).await;
        }
        record_failure(state, &row.id).await;
        return row;
    };
    match store_counts::save(state.store().pool(), &row.id, &counts).await {
        Ok(Some(updated)) => updated,
        Ok(None) => row,
        Err(error) => {
            tracing::warn!(status = %row.id, %error, "could not store remote status counts");
            row
        }
    }
}

/// Stamps a locally truncated count read on the regular TTL without the failure flag, so
/// the stored counts stay served and the next view does not retry the denied fetch at once.
async fn record_truncated(state: &AppState, row: StatusRow) -> StatusRow {
    match store_counts::save(
        state.store().pool(),
        &row.id,
        &RemoteStatusCounts::default(),
    )
    .await
    {
        Ok(Some(updated)) => updated,
        Ok(None) => row,
        Err(error) => {
            tracing::warn!(status = %row.id, %error, "could not stamp a truncated count refresh");
            row
        }
    }
}

async fn record_failure(state: &AppState, status_id: &str) {
    if let Err(error) = store_counts::mark_failed(state.store().pool(), status_id).await {
        tracing::warn!(status = %status_id, %error, "could not record a status count failure");
    }
}

/// Asks the status's origin for its counters. `None` means the peer did not answer;
/// `Some` with empty counts means it answered and publishes no total.
async fn fetch_counts(
    state: &AppState,
    row: &StatusRow,
    budget: &Budget,
) -> Option<RemoteStatusCounts> {
    let uri = row.uri.as_deref()?;
    let url = backfill::fetchable_url(uri)?;
    let host = url.host_str()?.to_ascii_lowercase();
    let signer = backfill::signer(state).await;
    if let Some(target) = misskey::note_target(uri) {
        if let Some(counts) = misskey::show_note(state, &target, signer.as_ref(), budget).await {
            return Some(counts);
        }
    }
    let document = backfill::get_json(state, &url, &host, signer.as_ref(), budget).await?;
    Some(
        activitypub::counts_with_collections(state, &document, uri, &host, signer.as_ref(), budget)
            .await,
    )
}

/// Refreshes the due remote authors of `rows`, sharing `budget`.
///
/// Authors are read in one batch and each remote profile is refreshed at most once, so a
/// thread where several replies share an author does not ask for that actor twice.
async fn refresh_authors_within(state: &AppState, rows: &[StatusRow], max: usize, budget: &Budget) {
    // Every local row's author is local, whose own columns are the source of truth; a
    // local-only thread must not pay an extra account read to learn that.
    let remote_rows: Vec<&StatusRow> = rows.iter().filter(|row| !row.local).collect();
    if max == 0 || remote_rows.is_empty() {
        return;
    }
    let mut ids: Vec<String> = remote_rows
        .iter()
        .map(|row| row.account_id.clone())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let accounts = match state.store().batch().accounts(&ids).run().await {
        Ok(outcome) => outcome.accounts,
        Err(error) => {
            tracing::warn!(%error, "could not read thread authors for backfill");
            return;
        }
    };
    let mut attempted = 0_usize;
    let mut seen = HashSet::new();
    for row in remote_rows {
        if attempted >= max || budget.left().is_none() {
            break;
        }
        if !seen.insert(row.account_id.as_str()) {
            continue;
        }
        let Some(account) = accounts.get(&row.account_id) else {
            continue;
        };
        if account.domain.is_none() || !backfill::profile_due(account) {
            continue;
        }
        attempted += 1;
        if let Err(error) = backfill::refresh_metadata_within(state, account.clone(), budget).await
        {
            tracing::warn!(
                account = %account.id,
                reason = %error.message(),
                "could not refresh a remote author"
            );
        }
    }
}

/// Whether a stored status's counts are due to be read from their origin.
///
/// A local status keeps its derived columns, and a boost row has no counts of its own:
/// its target is the status that carries them, and [`refresh_show`] refreshes that too.
fn status_due(row: &StatusRow) -> bool {
    if row.local || row.uri.is_none() || row.reblog_of_id.is_some() {
        return false;
    }
    due(row.remote_counts_at, row.remote_counts_failed, Utc::now())
}

/// One throttle rule for status counts: a good read expires after the TTL, a failed one
/// after the shorter retry window, and a row never read is always due.
fn due(at: Option<DateTime<Utc>>, failed: bool, now: DateTime<Utc>) -> bool {
    let Some(at) = at else {
        return true;
    };
    let age = now - at;
    if failed {
        age >= RETRY_AFTER_FAILURE
    } else {
        age >= COUNTS_TTL
    }
}
