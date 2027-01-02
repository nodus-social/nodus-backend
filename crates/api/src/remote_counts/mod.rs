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
//! A page refresh asks only due remote statuses and stops at a small cap inside one shared
//! budget, so accurate counts, reaction tallies and their custom emoji URLs reach feed
//! cards, profile lists, quoted cards and replies without opening each post. Ingest records
//! any counters a delivered note carries inline, which costs no request.

mod activitypub;
mod misskey;

pub(crate) use misskey::{note_target as misskey_note_target, NoteTarget as MisskeyNoteTarget};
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
/// The most due remote statuses one page read refreshes.
///
/// A page read happens on every timeline or profile load, so this stays small and shares
/// the same outbound budget as a thread read: the first page a reader sees gets accurate
/// counters, reaction tallies and custom emoji URLs, and the rest follow on the next
/// refresh.
const PAGE_STATUS_MAX: usize = 8;
/// The most time a page read may add asking remote origins for counters.
const PAGE_BUDGET: StdDuration = StdDuration::from_secs(4);
/// A single status read only has its own status (and its boost target) and their authors.
const SHOW_STATUS_MAX: usize = 2;
const SHOW_AUTHOR_MAX: usize = 2;

/// The counters a delivered note carries inline, for recording at ingest without a fetch.
pub(crate) fn inline_counts(value: &serde_json::Value) -> RemoteStatusCounts {
    activitypub::inline_counts(value)
}

/// The full counters a Misskey API note object carries (`users/notes`, `notes/show`).
pub(crate) fn misskey_note_counts(note: &serde_json::Value) -> RemoteStatusCounts {
    misskey::shown_note(note)
}

/// Whether any stored status of `account_id` still lacks `sort`'s effective score.
pub(crate) async fn has_unscored(
    state: &AppState,
    account_id: &str,
    sort: nodus_server_store::statuses::ProfileSort,
) -> bool {
    nodus_server_store::statuses::has_unscored_account_statuses(
        state.store().pool(),
        account_id,
        sort,
    )
    .await
    .unwrap_or(false)
}

/// Refreshes up to `max` unscored stored statuses of one account for `liked`/`boosted`
/// ordering, returning how many origins were asked.
///
/// The scorer is invoked on demand by a popularity-sorted profile request. Rows whose
/// origin count could not be read stay unscored and are excluded from the claimed order
/// until a later request retries them.
pub(crate) async fn refresh_account_scores(
    state: &AppState,
    account_id: &str,
    sort: nodus_server_store::statuses::ProfileSort,
    max: usize,
) -> usize {
    let pool = state.store().pool();
    let limit = i64::try_from(max).unwrap_or(i64::from(i16::MAX));
    let targets = match nodus_server_store::statuses::unscored_account_status_ids(
        pool, account_id, sort, limit,
    )
    .await
    {
        Ok(ids) => ids,
        Err(error) => {
            tracing::debug!(account = %account_id, %error, "could not list unscored profile statuses");
            return 0;
        }
    };
    let budget = Budget::start(StdDuration::from_secs(4));
    let mut attempted = 0usize;
    for id in targets {
        if attempted >= max || budget.left().is_none() {
            break;
        }
        let Ok(Some(row)) = statuses::by_id(pool, &id).await else {
            continue;
        };
        if row.local {
            continue;
        }
        attempted += 1;
        let _ = refresh_row_within_inner(state, row, &budget, true).await;
    }
    attempted
}

/// Forces one stored remote status's counts and reaction map to be re-read from its
/// origin for the background repair sweep, bypassing the regular TTL.
///
/// Returns whether the origin answered and the refreshed row was stored. The caller
/// throttles failures and retries so a dead peer cannot turn the sweep into a hot loop;
/// the read still goes through the shared outbound budget.
pub(crate) async fn repair_reaction_map(state: &AppState, row: StatusRow, budget: &Budget) -> bool {
    if row.local || row.uri.is_none() || row.reblog_of_id.is_some() {
        return false;
    }
    refresh_row_within_inner(state, row, budget, true).await.1
}

/// Refreshes the due remote statuses on a page so counters and reaction chips render
/// without opening each post.
///
/// Misskey notes ask `notes/show` for the full counters, reaction map and `reactionEmojis`
/// URLs; other peers fall back to their `ActivityPub` document and published collections.
/// Rows are updated in place; rows the budget could not reach keep their stored values.
pub(crate) async fn refresh_page(state: &AppState, rows: &mut [StatusRow]) {
    let budget = Budget::start(PAGE_BUDGET);
    let mut attempted = 0_usize;
    for row in rows {
        if attempted >= PAGE_STATUS_MAX || budget.left().is_none() {
            break;
        }
        if !status_due(row) {
            continue;
        }
        attempted += 1;
        let current = row.clone();
        *row = refresh_row_within(state, current, &budget).await;
    }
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
    refresh_row_within_inner(state, row, budget, false).await.0
}

/// Reads one status's counts, optionally bypassing the TTL for a rank-building pass.
/// The boolean is true when the origin answered and the updated row was stored.
async fn refresh_row_within_inner(
    state: &AppState,
    row: StatusRow,
    budget: &Budget,
    force: bool,
) -> (StatusRow, bool) {
    if !force && !status_due(&row) {
        return (row, false);
    }
    let before = budget.refusals();
    let Some(mut counts) = fetch_counts(state, &row, budget).await else {
        if budget.refused_since(before) {
            tracing::debug!(
                status = %row.id,
                "remote status count refresh truncated by local budget"
            );
            return (record_truncated(state, row).await, false);
        }
        record_failure(state, &row.id).await;
        return (row, false);
    };
    let reactions_emojis_updated = counts.reaction_emojis.is_some();
    let reactions_changed = counts
        .reactions
        .as_ref()
        .is_some_and(|map| map != &row.remote_reactions.0);
    let mut reaction_emojis_changed = false;
    let mut pending_reaction_emojis = None;
    if let Some(incoming) = counts.reaction_emojis.as_ref() {
        let landed =
            crate::federated_media::land_reaction_emoji_map(state, &row.id, incoming).await;
        reaction_emojis_changed = landed.changed;
        if !landed.pending.is_empty() {
            pending_reaction_emojis = Some(landed.pending);
        }
        counts.reaction_emojis = Some(landed.landed);
    }
    match store_counts::save(state.store().pool(), &row.id, &counts).await {
        Ok(Some(updated)) => {
            if reactions_emojis_updated {
                crate::federated_media::refresh_status_reaction_emoji_refs(state, &row.id).await;
            }
            if reactions_changed || reaction_emojis_changed {
                crate::federated_media::notify_status_changed(state, &row.id).await;
            }
            if let Some(pending) = pending_reaction_emojis {
                crate::federated_media::spawn_reaction_emoji_federation(
                    state.clone(),
                    row.account_id.clone(),
                    row.id.clone(),
                    pending,
                );
            }
            (updated, true)
        }
        Ok(None) => (row, false),
        Err(error) => {
            tracing::warn!(status = %row.id, %error, "could not store remote status counts");
            (row, false)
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
        if let Some(counts) = misskey::show_note(state, row, &target, signer.as_ref(), budget).await
        {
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
