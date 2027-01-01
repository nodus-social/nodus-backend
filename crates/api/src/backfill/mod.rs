//! Filling in a remote account's profile and posts the first time somebody opens it.
//!
//! A remote account row is created by the first activity that mentions it, and an activity
//! carries a note, not a follower count or a timeline. Without this module the profile page
//! of such an account answered with the local columns alone — `0` followers, `0` posts, no
//! fields — which a reader cannot tell from an account that really is empty.
//!
//! A profile load therefore asks the peer itself, at most once per [`PROFILE_TTL`] for the
//! profile and once per [`OUTBOX_TTL`] for the posts. Every outbound request goes through
//! [`crate::remote`], which resolves the host, refuses a private address and pins the
//! connection to the address it checked; the writes go through the store, so the same
//! account read twice is never stored twice.

mod actor;
mod boosts;
mod graph;
mod misskey;
mod outbox;
#[cfg(test)]
mod tests;
mod thread;

pub(crate) use boosts::{is_backfill_in_flight as is_boost_graph_backfilling, refresh_boost_graph};
pub(crate) use graph::{is_backfill_in_flight as is_follow_list_backfilling, refresh_follow_list};
pub(crate) use misskey::UserNotesOutcome;
pub(crate) use outbox::ingest::{boost_id, boost_uri, published_id};
#[cfg(test)]
pub(crate) use outbox::ingest_recent_outbox_page;
pub(crate) use outbox::{ingest_recent_misskey_notes, misskey_user_target, refresh_recent_outbox};
#[cfg(test)]
pub(crate) use thread::misskey_test_hook;
pub(crate) use thread::{
    missing_emoji_shortcodes, misskey_note_document, misskey_note_uri, misskey_note_uri_for_id,
    misskey_reply_parent_uri, prepare_thread, remember_local_emoji, resolve_local_emoji_url,
    resolve_missing_local_emojis,
};

pub(crate) use actor::{
    actor_extra_details, actor_profile_details, changed_profile_details, collection_total,
    total_items,
};

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration as StdDuration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use axum::http::StatusCode;
use chrono::{Duration, Utc};
use nodus_server_core::{PageParams, PageSize};
use nodus_server_store::accounts::{self, AccountRow};
use nodus_server_store::statuses::{ProfileSort, StatusPage};

use crate::error::{ApiError, ApiResult};
use crate::remote::{self, Signer};
use crate::state::AppState;

/// How long a fetched remote profile is trusted before the next load asks the peer again.
const PROFILE_TTL: Duration = Duration::minutes(5);
/// The same window for the outbox walk: at most one walk per profile per quarter hour.
const OUTBOX_TTL: Duration = Duration::minutes(5);
/// How long a failed fetch is left alone before the next attempt.
///
/// Long enough that a peer which is down does not cost every profile load its full budget,
/// short enough that a reader who reloads a minute later gets a fresh try.
const RETRY_AFTER_FAILURE: Duration = Duration::minutes(1);
/// The most time one request may spend talking to the remote before it serves what it has.
const REQUEST_BUDGET: StdDuration = StdDuration::from_secs(8);
/// The most pinned notes one profile refresh reads from a peer's profile answer.
pub(crate) const PINNED_NOTES_MAX: usize = 10;
/// How many detached backfill tasks may talk to peers at once. A full pool leaves the
/// durable due/cursor state in place, so the next read schedules the work again.
const BACKGROUND_PERMITS: usize = 16;
/// The process-local ceiling shared by the outbox walk and the thread crawl.
static BACKGROUND_GATE: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(BACKGROUND_PERMITS)));
/// The `Accept` both `ActivityPub` documents and their collections are read with.
pub(crate) const DOCUMENT_ACCEPT: &str = "application/activity+json, application/ld+json";

/// Refreshes a remote account's profile when the stored copy is missing or stale.
///
/// A local account is returned untouched: its own columns are the source of truth. A peer
/// that does not answer leaves the row's profile as it was — a profile with an old follower
/// count is still a profile — and records the failure, so the next load waits out the retry
/// window instead of asking the same dead peer again.
pub(crate) async fn refresh_metadata(
    state: &AppState,
    account: AccountRow,
) -> ApiResult<AccountRow> {
    // A profile already backfilled once answers from storage while a stale copy is
    // revalidated in the background; a profile never read still waits for the peer so the
    // first view is not an empty shell.
    if account.domain.is_some()
        && account.remote_backfill_at.is_some()
        && profile_due(&account)
        && !crate::roles::roles_need_upgrade(&account.roles)
    {
        let state = state.clone();
        let stale_account = account.clone();
        tokio::spawn(async move {
            let budget = Budget::start(REQUEST_BUDGET);
            let _ = refresh_metadata_within(&state, stale_account, &budget).await;
        });
        return Ok(account);
    }
    let budget = Budget::start(REQUEST_BUDGET);
    refresh_metadata_within(state, account, &budget).await
}

/// The same refresh inside a caller's shared budget.
///
/// A thread or an ingest that refreshes several authors shares one deadline instead of
/// giving each author its own eight seconds, so a slow peer cannot stretch a page past
/// the budget it started with.
pub(crate) async fn refresh_metadata_within(
    state: &AppState,
    account: AccountRow,
    budget: &Budget,
) -> ApiResult<AccountRow> {
    if account.domain.is_none() || !profile_due(&account) {
        return Ok(account);
    }
    // Parallel anonymous profile views for one account collapse into one refresh: the
    // first caller owns the gate, later callers wait for it and then re-read the durable
    // row, which the leader's save_remote_backfill has already refreshed.
    let gate = state
        .remote_budget()
        .single_flight(&format!("account:{}", account.id));
    let Some(left) = budget.left() else {
        return Ok(account);
    };
    let Ok(guard) = tokio::time::timeout(left, gate.lock_owned()).await else {
        tracing::debug!(
            account = %account.id,
            "profile refresh already in flight; serving stored row"
        );
        return Ok(account);
    };
    let _flight = guard;
    let account = match state.store().account(&account.id).await {
        Ok(Some(current)) => current,
        Ok(None) => return Ok(account),
        Err(error) => {
            tracing::warn!(account = %account.id, %error, "could not re-read account for refresh");
            account
        }
    };
    if account.domain.is_none() || !profile_due(&account) {
        return Ok(account);
    }
    let signer = signer(state).await;
    let before = budget.refusals();
    let failure = match actor::fetch_and_store(state, &account, signer.as_ref(), budget).await {
        Ok(Some(row)) => return Ok(row),
        Ok(None) => "the peer did not answer with an actor document".to_owned(),
        Err(error) => error.message().to_owned(),
    };
    if budget.refused_since(before) {
        // A local refusal (the outbound fetch budget or this request's own time budget)
        // is truncation, not a peer failure: serve the stored profile and stamp the
        // regular TTL without the shorter failure retry window.
        tracing::debug!(
            account = %account.id,
            "remote profile refresh truncated by local budget; serving stored row"
        );
        return match accounts::save_remote_backfill(
            state.store().pool(),
            &account.id,
            &accounts::RemoteBackfill::default(),
        )
        .await
        {
            Ok(Some(row)) => Ok(row),
            Ok(None) => Ok(account),
            Err(error) => {
                tracing::warn!(
                    account = %account.id,
                    %error,
                    "could not stamp a truncated profile refresh"
                );
                Ok(account)
            }
        };
    }
    tracing::warn!(
        account = %account.id,
        domain = ?account.domain,
        reason = %failure,
        "remote profile backfill failed"
    );
    // The attempt is recorded even though it failed: the flag makes the next load wait out
    // the retry window instead of spending the request budget on the same dead peer again.
    if let Err(error) =
        accounts::mark_remote_backfill_failed(state.store().pool(), &account.id).await
    {
        tracing::warn!(account = %account.id, %error, "could not record a backfill failure");
    }
    Ok(account)
}

/// Rate-limit window for recovery walks triggered when a reader paginates past the stored
/// rows of a remote account whose earlier backfill stopped short of `remote_statuses_count`.
const RECOVERY_TTL: StdDuration = StdDuration::from_secs(5 * 60);

static RECOVERY_RECENT: LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>,
> = LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

fn recovery_allowed(account_id: &str) -> bool {
    let Ok(mut guard) = RECOVERY_RECENT.lock() else {
        return false;
    };
    if guard.len() > 4096 {
        guard.retain(|_, at| at.elapsed() < RECOVERY_TTL);
    }
    if guard
        .get(account_id)
        .is_some_and(|at| at.elapsed() < RECOVERY_TTL)
    {
        return false;
    }
    guard.insert(account_id.to_owned(), std::time::Instant::now());
    true
}

/// The remote work one profile page needs before it reads local rows.
///
/// Profile metadata is still read inline on the very first load so the account has a
/// name and counters to answer with. History never blocks the read: when the outbox walk
/// is due, one bounded background task reads a single outbox page, persists
/// `remote_outbox_next` and stops. It does not reschedule itself, so one profile view
/// cannot drain an entire remote history; later explicit older-page requests continue
/// from the saved cursor. The page the caller gets is always what is stored now;
/// `profile_backfill_pending` says whether background work is due or in progress.
pub(crate) async fn prepare_profile(
    state: &AppState,
    account: AccountRow,
    params: PageParams,
    sort: ProfileSort,
) -> ApiResult<AccountRow> {
    let account = refresh_metadata(state, account).await?;
    if account.domain.is_some() && matches!(sort, ProfileSort::Liked | ProfileSort::Boosted) {
        // Popularity order asks the origin for the counters the order claims to use
        // before sorting. Unscored rows stay out of the claimed order until a later read
        // finishes scoring them.
        crate::remote_counts::refresh_account_scores(state, &account.id, sort, 8).await;
    }
    let explicit_cursor =
        params.max_id.is_some() || params.min_id.is_some() || params.since_id.is_some();
    let needs_recovery = history_recovery_needed(&account) && recovery_allowed(&account.id);
    // An explicit older-page read continues from `remote_outbox_next` synchronously in
    // the profile/statuses handlers; scheduling a background run for the same cursor would
    // race it for the single-flight gate and let the request return before the page it
    // asked for.
    let continued_by_request =
        explicit_cursor && outbox_can_continue(&account) && !outbox_in_backoff(&account);
    // A non-default order first page asks for different-order history on demand: one
    // bounded background step runs while the stored rows answer the first paint.
    let order_needs_history = sort != ProfileSort::Newest
        && !explicit_cursor
        && outbox_can_continue(&account)
        && !outbox_in_backoff(&account);
    if (outbox_pending(&account) && !continued_by_request) || needs_recovery || order_needs_history
    {
        let want = PageSize::default_max(params.limit).get();
        let state = state.clone();
        let account_id = account.id.clone();
        tokio::spawn(async move {
            outbox::run_background(&state, &account_id, want, needs_recovery).await;
        });
    }
    Ok(account)
}

/// Whether a profile or statuses read still has automatic remote work pending.
///
/// True while the profile metadata or outbox walk is due, while a saved outbox/order
/// cursor has remaining history, or while a failed walk waits to retry. Clients use this
/// to keep their cursor and resume instead of treating a partial page as the end.
pub(crate) fn profile_backfill_pending(account: &AccountRow) -> bool {
    account.domain.is_some()
        && (profile_due(account)
            || outbox_pending(account)
            || outbox_has_more(account)
            || history_recovery_needed(account))
}

/// Whether a remote profile reports more history than is stored and its complete history
/// walk has not reached the end of the source yet.
pub(crate) fn history_recovery_needed(account: &AccountRow) -> bool {
    account.domain.is_some()
        && !account.remote_history_complete
        && account.remote_outbox_next.is_none()
        && !account.remote_outbox_failed
        && account
            .remote_statuses_count
            .is_some_and(|reported| reported > account.statuses_count)
}

/// Whether a profile read in `sort` order still has remote work queued.
///
/// `liked`/`boosted` also report pending while any stored row still lacks the counter
/// that order sorts by, so clients keep their cursor and poll instead of hitting `HitEnd`
/// over an unscored prefix.
pub(crate) async fn order_backfill_pending(
    state: &AppState,
    account: &AccountRow,
    sort: ProfileSort,
) -> bool {
    let mut pending = profile_backfill_pending(account);
    if account.domain.is_none() {
        return false;
    }
    if matches!(sort, ProfileSort::Liked | ProfileSort::Boosted) {
        if crate::remote_counts::has_unscored(state, &account.id, sort).await {
            pending = true;
        }
        if let Ok(Some(row)) = nodus_server_store::backfill_orders::get(
            state.store().pool(),
            &account.id,
            sort.as_str(),
        )
        .await
        {
            if row.state != "complete" {
                pending = true;
            }
            if let Some(retry_after) = row.retry_after {
                if Utc::now() < retry_after {
                    pending = true;
                }
            }
        }
    }
    pending
}

/// Stores the per-order durable state for one profile request.
pub(crate) async fn record_order_state(
    state: &AppState,
    account: &AccountRow,
    sort: ProfileSort,
    pending: bool,
) {
    if account.domain.is_none() {
        return;
    }
    let pool = state.store().pool();
    let kind = sort.as_str();
    if !pending {
        let _ = nodus_server_store::backfill_orders::mark_complete(pool, &account.id, kind).await;
    } else if let Some(seconds) = outbox_retry_after_secs(account) {
        let retry_at = Utc::now() + Duration::seconds(i64::try_from(seconds).unwrap_or(60));
        let _ = nodus_server_store::backfill_orders::mark_failed(
            pool,
            &account.id,
            kind,
            account.remote_outbox_next.as_deref(),
            "remote backfill retry pending",
            retry_at,
        )
        .await;
    } else {
        let _ = nodus_server_store::backfill_orders::mark_pending(
            pool,
            &account.id,
            kind,
            account.remote_outbox_next.as_deref(),
        )
        .await;
    }
}

/// Whether automatic background outbox work is due now.
///
/// A fresh successful walk is due again after the TTL; a failed walk waits out
/// [`RETRY_AFTER_FAILURE`] before it is due again.
pub(crate) fn outbox_pending(account: &AccountRow) -> bool {
    account.domain.is_some() && outbox_due(account)
}

/// Whether a stored outbox cursor remains (including a failed walk's resume point).
pub(crate) fn outbox_has_more(account: &AccountRow) -> bool {
    account.domain.is_some() && account.remote_outbox_next.is_some()
}

/// Whether an explicit page request may continue or retry the outbox walk.
pub(crate) fn outbox_can_continue(account: &AccountRow) -> bool {
    outbox_has_more(account) || outbox_pending(account) || history_recovery_needed(account)
}

/// Seconds until a failed outbox walk may be retried, while its cooldown is active.
pub(crate) fn outbox_retry_after_secs(account: &AccountRow) -> Option<u64> {
    if !account.remote_outbox_failed {
        return None;
    }
    let at = account.remote_outbox_at?;
    let retry_at = at + Duration::seconds(RETRY_AFTER_FAILURE.num_seconds());
    let now = Utc::now();
    (now < retry_at).then(|| {
        u64::try_from((retry_at - now).num_seconds())
            .unwrap_or(1)
            .max(1)
    })
}

/// Whether a failed walk's retry window is still active.
pub(crate) fn outbox_in_backoff(account: &AccountRow) -> bool {
    outbox_retry_after_secs(account).is_some()
}

/// One permit from the shared detached-backfill pool, or `None` when it is full.
pub(crate) fn try_background_permit() -> Option<OwnedSemaphorePermit> {
    BACKGROUND_GATE.clone().try_acquire_owned().ok()
}

/// Walks a bounded synchronous outbox step (up to several pages) when a reader paginates
/// past stored rows while remote history remains.
pub(crate) async fn walk_outbox_step(
    state: &AppState,
    account: &AccountRow,
    want: u32,
) -> ApiResult<AccountRow> {
    if !outbox_can_continue(account) || outbox_in_backoff(account) {
        return Ok(account.clone());
    }
    let gate = state
        .remote_budget()
        .single_flight(&format!("outbox:{}", account.id));
    let budget = Budget::start(StdDuration::from_secs(5));
    let Some(left) = budget.left() else {
        return Ok(account.clone());
    };
    let Ok(_flight) = tokio::time::timeout(left, gate.lock_owned()).await else {
        return Ok(account.clone());
    };
    let Some(current) = state.store().account(&account.id).await? else {
        return Ok(account.clone());
    };
    if !outbox_can_continue(&current) || outbox_in_backoff(&current) {
        return Ok(current);
    }
    match outbox::walk_within_explicit(state, &current, want, &budget).await {
        Ok(outcome) => Ok(outcome.account),
        Err(error) => {
            tracing::warn!(
                account = %current.id,
                message = error.message(),
                "synchronous outbox step failed"
            );
            Ok(current)
        }
    }
}

/// The resumable cursor for an empty explicit page while remote work is pending/failed.
///
/// The client keeps this cursor and retries once the pending header/Retry-After suggests
/// more rows are available. A truly exhausted account gets `None` instead of a loop.
pub(crate) fn resumable_cursor(account: &AccountRow, params: PageParams) -> Option<String> {
    if !outbox_can_continue(account) && outbox_retry_after_secs(account).is_none() {
        return None;
    }
    params
        .max_id
        .or(params.min_id)
        .or(params.since_id)
        .map(|id| id.to_string())
}

/// Finishes a profile page: adds the remote cursor when the local page has none, and
/// refuses an empty first page for an account whose posts could not be fetched.
pub(crate) async fn finish_page(
    state: &AppState,
    account: &AccountRow,
    params: PageParams,
    page: StatusPage,
) -> ApiResult<StatusPage> {
    if account.domain.is_none() {
        return Ok(page);
    }
    if !page.items.is_empty() {
        let next_max_id = page.next_max_id.or_else(|| {
            let oldest = page.items.last().map(|row| row.id.clone());
            outbox_has_more(account).then_some(oldest).flatten()
        });
        return Ok(StatusPage {
            items: page.items,
            next_max_id,
        });
    }
    if is_first_page(&params) && !hidden_by_moderation(state, account).await {
        missing_posts_error(account)?;
    }
    // An empty explicit cursor page with pending/failed remote work keeps a resumable
    // cursor; a truly exhausted outbox has no next page.
    let next_max_id = if is_first_page(&params) {
        None
    } else {
        resumable_cursor(account, params)
    };
    Ok(StatusPage {
        items: page.items,
        next_max_id,
    })
}

/// Whether moderation hides everything this account would show.
///
/// A failed profile backfill is not an error for an account moderation has taken down:
/// the empty page is the answer there, not a `502` inviting a retry.
async fn hidden_by_moderation(state: &AppState, account: &AccountRow) -> bool {
    if account.suspended_at.is_some() || account.deleted_at.is_some() {
        return true;
    }
    let pool = state.store().pool();
    if let Some(domain) = account.domain.as_deref() {
        if nodus_server_store::pauses::in_force(pool, domain)
            .await
            .unwrap_or(false)
        {
            return true;
        }
    }
    matches!(
        nodus_server_store::remote_moderation::action_for_account(pool, &account.id)
            .await
            .ok()
            .flatten()
            .as_deref(),
        Some(nodus_server_store::remote_moderation::SUSPEND)
    )
}

/// Refuses to answer `[]` for a remote account that says it has posts, when the walk that
/// would have fetched them did not get them.
///
/// An empty array is the one answer a reader cannot tell from "this account posted
/// nothing", so the gap is reported instead. Two ways the walk leaves one: it failed, or it
/// spent its page budget without reaching a post and still has pages left. Stored rows are
/// served whenever there are any — a profile with history is not broken by a failed
/// refresh — and an outbox that really ended with nothing in it stays an empty page. A
/// locally truncated walk clears a stored-empty account's cursor, so a budget refusal
/// answers the stored empty page rather than this error.
fn missing_posts_error(account: &AccountRow) -> ApiResult<()> {
    let reported = account.remote_statuses_count.unwrap_or(0);
    if reported == 0 || account.statuses_count > 0 {
        return Ok(());
    }
    if !account.remote_outbox_failed && account.remote_outbox_next.is_none() {
        return Ok(());
    }
    tracing::warn!(
        account = %account.id,
        reported,
        failed = account.remote_outbox_failed,
        "remote outbox backfill did not reach a post"
    );
    Err(ApiError::new(
        StatusCode::BAD_GATEWAY,
        format!(
            "That account's instance did not answer, so its {reported} posts could not be \
             loaded. Try again in a minute."
        ),
    ))
}

/// Whether the stored profile is due to be read again.
pub(crate) fn profile_due(account: &AccountRow) -> bool {
    due(
        account.remote_backfill_at,
        account.remote_backfill_failed,
        PROFILE_TTL,
    )
}

/// Whether the outbox walk is due: never walked, stale, or a failure old enough to retry.
fn outbox_due(account: &AccountRow) -> bool {
    due(
        account.remote_outbox_at,
        account.remote_outbox_failed,
        OUTBOX_TTL,
    )
}

/// Whether one of the two remote reads is due, given when it last ran and how it went.
///
/// One rule for both: a peer that answered is asked again after `ttl`, a peer that did not
/// after [`RETRY_AFTER_FAILURE`].
fn due(at: Option<chrono::DateTime<Utc>>, failed: bool, ttl: Duration) -> bool {
    let Some(at) = at else {
        return true;
    };
    let age = Utc::now() - at;
    if failed {
        age >= RETRY_AFTER_FAILURE
    } else {
        age >= ttl
    }
}

/// Whether the request names no cursor, so it is the first page of the profile.
fn is_first_page(params: &PageParams) -> bool {
    params.max_id.is_none() && params.since_id.is_none() && params.min_id.is_none()
}

/// One of our own actors to sign outbound reads with, when this instance has a key.
///
/// A peer in authorised-fetch mode refuses an unsigned read, so this is the same lookup
/// search resolution makes rather than a second rule about who signs.
pub(crate) async fn signer(state: &AppState) -> Option<Signer> {
    accounts::local_signer(state.store().pool())
        .await
        .ok()
        .flatten()
        .map(|(username, uri, key)| Signer::new(state.instance(), &username, uri.as_deref(), &key))
}

/// Adds custom emoji rows named by a note document to an already stored status.
///
/// Existing rows and URLs are kept, so a repair cannot duplicate or overwrite an emoji
/// already stored for the status. Returns whether any row was added; a newly added row's
/// external URL is federated in the background like any other status emoji.
pub(crate) async fn merge_status_emojis(
    state: &AppState,
    status_id: &str,
    account_id: &str,
    emojis: &[nodus_server_store::statuses::StatusEmoji],
) -> bool {
    if emojis.is_empty() {
        return false;
    }
    match nodus_server_store::statuses::add_emojis(state.store().pool(), status_id, emojis).await {
        Ok(0) => false,
        Ok(_) => {
            let state = state.clone();
            let account_id = account_id.to_owned();
            let status_id = status_id.to_owned();
            tokio::spawn(async move {
                crate::federated_media::federate_status_emoji_urls(&state, &account_id, &status_id)
                    .await;
            });
            true
        }
        Err(error) => {
            tracing::debug!(status = %status_id, %error, "could not merge repaired status emoji");
            false
        }
    }
}

/// Reads the newest `users/notes` page for a user without a cursor.
pub(crate) async fn fetch_recent_user_notes(
    state: &AppState,
    origin: &str,
    host: &str,
    user_id: &str,
    limit: u32,
    signer: Option<&Signer>,
    budget: &Budget,
) -> UserNotesOutcome {
    misskey::fetch_user_notes(state, origin, host, user_id, None, limit, signer, budget).await
}

/// Reads the roles/tags and avatar decorations a Misskey account publishes in `users/show`.
///
/// Used by refresh paths outside the full profile backfill. `None` when the peer did not
/// answer; each inner `Option` is `None` when the answer omitted that list so the caller
/// preserves what is stored.
pub(crate) async fn misskey_roles(
    state: &AppState,
    account: &AccountRow,
) -> Option<(Option<serde_json::Value>, Option<serde_json::Value>)> {
    let actor_uri = account.uri.as_deref()?;
    let actor = same_origin_url(actor_uri, actor_uri)?;
    let host = actor.host_str()?.to_ascii_lowercase();
    if Some(host.as_str()) != account.domain.as_deref() {
        return None;
    }
    let origin = actor.origin().ascii_serialization();
    let signer = signer(state).await;
    let budget = Budget::start(REQUEST_BUDGET);
    let mut shown = misskey::show_user(
        state,
        &origin,
        &host,
        &account.username,
        signer.as_ref(),
        &budget,
    )
    .await?;
    if let Some(ref mut roles) = shown.roles {
        crate::roles::populate_icon_blurhashes(state, roles, &budget).await;
    }
    let roles = shown.roles.as_deref().map(crate::roles::stored);
    let decorations = shown
        .avatar_decorations
        .as_deref()
        .map(crate::roles::stored_decorations);
    Some((roles, decorations))
}

/// The wall-clock budget one request may spend talking to a peer.
///
/// A profile page is a page, not a download: eight seconds is already longer than a reader
/// waits, so the work stops there and keeps what it stored. Every fetch is raced against
/// what is left instead of getting the full budget again, so four slow replies cannot add
/// up to half a minute.
pub(crate) struct Budget {
    deadline: tokio::time::Instant,
    /// How many fetches were refused locally (outbound budget, expired time budget or a
    /// timed-out fetch) instead of failing at the peer. Callers compare this counter
    /// around one operation so a local refusal degrades/truncates without recording a
    /// peer failure.
    refusals: AtomicU64,
}

impl Budget {
    pub(crate) fn start(limit: StdDuration) -> Self {
        Self {
            deadline: tokio::time::Instant::now() + limit,
            refusals: AtomicU64::new(0),
        }
    }

    /// What is left of the budget, or `None` once it is spent.
    pub(crate) fn left(&self) -> Option<StdDuration> {
        self.deadline
            .checked_duration_since(tokio::time::Instant::now())
            .filter(|left| !left.is_zero())
    }

    /// Records that a local refusal cut this attempt short.
    pub(crate) fn refuse(&self) {
        self.refusals.fetch_add(1, Ordering::Relaxed);
    }

    /// The local-refusal counter at a point in time, for [`Self::refused_since`].
    pub(crate) fn refusals(&self) -> u64 {
        self.refusals.load(Ordering::Relaxed)
    }

    /// Whether any local refusal was recorded after `before`.
    pub(crate) fn refused_since(&self, before: u64) -> bool {
        self.refusals() > before
    }

    /// A share of this budget for optional side fetches: at most `limit`, and nothing at
    /// all unless `reserve` is still unspent.
    ///
    /// A page read runs first; enrichment (a boost target, a reply parent) only gets this
    /// share, so a slow page serves what it already holds instead of spending the rest of
    /// the request budget on optional work.
    pub(crate) fn optional(&self, limit: StdDuration, reserve: StdDuration) -> Self {
        let share = self
            .left()
            .filter(|left| *left >= reserve)
            .map_or(StdDuration::ZERO, |left| left.min(limit));
        Self::start(share)
    }
}

/// A document the backfill may fetch: a URL on the account's own origin, without
/// credentials in it.
///
/// The scheme and the host are not decided here — [`crate::remote::get`] resolves the host,
/// refuses a private address and pins the connection to the address it checked, which is
/// the same guard every other outbound read uses.
pub(crate) fn same_origin_url(raw: &str, actor_uri: &str) -> Option<url::Url> {
    let parsed = fetchable_url(raw)?;
    crate::activitypub::same_origin(parsed.as_str(), actor_uri).then_some(parsed)
}

/// A URL a document named, ready to parse, or `None` when it is not one we would fetch.
///
/// Credentials in the URL are refused: no `ActivityPub` document needs them, and the
/// outbound client would send them to the peer.
pub(crate) fn fetchable_url(raw: &str) -> Option<url::Url> {
    let parsed = url::Url::parse(raw).ok()?;
    let credentials = !parsed.username().is_empty() || parsed.password().is_some();
    (!credentials).then_some(parsed)
}

/// Whether a link inside a document may be stored for a client to open.
///
/// Used for pictures and profile links, which this server stores and a browser fetches:
/// the transport has to be one this instance speaks to that host, and the URL may not
/// carry credentials.
fn link_allowed(raw: &str) -> bool {
    fetchable_url(raw).is_some() && crate::remote::acceptable_url(raw)
}

/// Reads one JSON document through the outbound guard, inside what is left of `budget`.
///
/// `None` for every failure — a local refusal, an expired budget, a refused host, a peer
/// that answered `403` — because a profile backfill treats all of them as "this peer did
/// not tell us". A local refusal is recorded on `budget` so callers can tell truncation
/// from a peer failure.
pub(crate) async fn get_json(
    state: &AppState,
    url: &url::Url,
    host: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<serde_json::Value> {
    #[cfg(test)]
    if let Some(document) = test_hook::json(url.as_str()) {
        return Some(document);
    }
    within(
        budget,
        remote::get(state, url, host, DOCUMENT_ACCEPT, signer),
    )
    .await
}

/// Reads one note's canonical `ActivityPub` document with a bounded wait for a host token.
pub(crate) async fn get_json_wait(
    state: &AppState,
    url: &url::Url,
    host: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<serde_json::Value> {
    #[cfg(test)]
    if let Some(document) = test_hook::json(url.as_str()) {
        return Some(document);
    }
    let left = budget.left()?;
    let wait = left.min(StdDuration::from_secs(10));
    within(
        budget,
        crate::remote::get_wait(state, url, host, DOCUMENT_ACCEPT, signer, wait),
    )
    .await
}

/// Fills missing local custom-emoji URLs in a note document.
///
/// Cache hits are applied first. Remaining shortcodes are read in one canonical
/// `ActivityPub` note request when possible, which carries every emoji used by the post in
/// its `tag` array, and only unresolved ones fall back to per-name `/api/emoji` lookups.
pub(crate) async fn fill_missing_local_emojis(
    state: &AppState,
    origin: &str,
    host: &str,
    uri: Option<&str>,
    document: &mut serde_json::Value,
    signer: Option<&Signer>,
    budget: &Budget,
) {
    if missing_emoji_shortcodes(document).is_empty() {
        return;
    }
    let cache_budget = Budget::start(StdDuration::ZERO);
    resolve_missing_local_emojis(state, origin, host, document, signer, &cache_budget).await;
    if missing_emoji_shortcodes(document).is_empty() {
        return;
    }
    if let Some(url) = uri.and_then(|uri| url::Url::parse(uri).ok()) {
        if let Some(note) = get_json_wait(state, &url, host, signer, budget).await {
            let emojis = crate::activitypub::status_emojis_from_document(&note);
            if !emojis.is_empty() {
                if let Some(map) = document.as_object_mut() {
                    let entry = map
                        .entry("emojis".to_owned())
                        .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
                    if let Some(emojis_map) = entry.as_object_mut() {
                        for emoji in emojis {
                            remember_local_emoji(host, &emoji.shortcode, &emoji.url);
                            emojis_map
                                .entry(emoji.shortcode)
                                .or_insert(serde_json::Value::String(emoji.url));
                        }
                    }
                }
            }
        }
    }
    if missing_emoji_shortcodes(document).is_empty() {
        return;
    }
    resolve_missing_local_emojis(state, origin, host, document, signer, budget).await;
}

/// Runs one fetch inside what is left of the budget.
///
/// `None` when the budget is spent, the fetch did not finish in time, or the fetch was
/// refused locally; those cases are recorded on `budget` as local refusals. A peer failure
/// also returns `None` but leaves the counters alone, so callers can distinguish the two.
pub(crate) async fn within<T>(
    budget: &Budget,
    fetch: impl std::future::Future<Output = ApiResult<T>>,
) -> Option<T> {
    let Some(left) = budget.left() else {
        budget.refuse();
        return None;
    };
    match tokio::time::timeout(left, fetch).await {
        Ok(Ok(value)) => Some(value),
        Ok(Err(error)) => {
            if error.is_local_refusal() {
                budget.refuse();
            }
            None
        }
        Err(_) => {
            budget.refuse();
            None
        }
    }
}

#[cfg(test)]
pub(crate) mod test_hook {
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex, PoisonError};

    use serde_json::Value;

    static JSON_RESPONSES: LazyLock<Mutex<HashMap<String, Value>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(crate) fn install_json(url: &str, document: Value) {
        JSON_RESPONSES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(url.to_owned(), document);
    }

    pub(super) fn json(url: &str) -> Option<Value> {
        JSON_RESPONSES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(url)
            .cloned()
    }
}
