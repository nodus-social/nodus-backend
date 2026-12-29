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
pub(crate) use outbox::ingest::{boost_id, boost_uri, published_id};
pub(crate) use thread::{
    misskey_note_document, misskey_note_uri, misskey_note_uri_for_id, misskey_reply_parent_uri,
    prepare_thread, resolve_local_emoji_url, resolve_missing_local_emojis,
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
use nodus_server_store::statuses::StatusPage;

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

/// The remote work one profile page needs before it reads local rows.
///
/// Profile metadata is still read inline on the very first load so the account has a
/// name and counters to answer with. History never blocks the read: when the outbox walk
/// is due, or a previous walk left a next cursor, one bounded background task walks
/// outbox pages progressively, persists `remote_outbox_next` after each page and emits an
/// update for every newly stored status. The page the caller gets is always what is
/// stored now; `profile_backfill_pending` says whether more is on the way.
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

pub(crate) async fn prepare_profile(
    state: &AppState,
    account: AccountRow,
    params: PageParams,
    viewer: Option<&str>,
) -> ApiResult<AccountRow> {
    let account = refresh_metadata(state, account).await?;
    let needs_recovery = account.domain.is_some()
        && params.max_id.is_some()
        && account.remote_outbox_next.is_none()
        && !account.remote_outbox_failed
        && account
            .remote_statuses_count
            .is_some_and(|reported| reported > account.statuses_count)
        && recovery_allowed(&account.id);
    if outbox_pending(&account) || needs_recovery {
        let want = PageSize::default_max(params.limit).get();
        let state = state.clone();
        let account_id = account.id.clone();
        let viewer = viewer.map(str::to_owned);
        tokio::spawn(async move {
            outbox::run_background(&state, &account_id, want, viewer.as_deref(), needs_recovery)
                .await;
        });
    }
    Ok(account)
}

/// Whether a profile or statuses read still has remote history to fetch.
///
/// True while the outbox walk is due, while a successful walk left a next page (the
/// background task was capped or deferred), and while a stale profile metadata refresh is
/// scheduled. A failed walk in its retry window is false: the backoff is not pending work.
pub(crate) fn profile_backfill_pending(account: &AccountRow) -> bool {
    account.domain.is_some() && (profile_due(account) || outbox_pending(account))
}

/// Whether the background outbox walk has work it may start now.
///
/// A fresh successful walk with a next cursor is continued even inside the TTL; a failed
/// walk waits out [`RETRY_AFTER_FAILURE`] before it is due again.
pub(crate) fn outbox_pending(account: &AccountRow) -> bool {
    account.domain.is_some()
        && (outbox_due(account)
            || (account.remote_outbox_next.is_some() && !account.remote_outbox_failed))
}

/// One permit from the shared detached-backfill pool, or `None` when it is full.
pub(crate) fn try_background_permit() -> Option<OwnedSemaphorePermit> {
    BACKGROUND_GATE.clone().try_acquire_owned().ok()
}

/// Publishes the live `update` for rows a background backfill has just stored.
///
/// Each new status is told to its author, to the home timelines `fan_out_home` wrote (and
/// the home cache `ingest_note`/`store_boost` already fanned out) and to the viewer whose
/// read scheduled the work when that viewer may see the row. `render` in the streaming
/// handler turns each id into the same DTO every other surface serves.
pub(crate) async fn publish_backfilled_statuses(
    state: &AppState,
    viewer: Option<&str>,
    status_ids: &[String],
) {
    if status_ids.is_empty() {
        return;
    }
    let pool = state.store().pool();
    for status_id in status_ids {
        let row = match nodus_server_store::statuses::by_id(pool, status_id).await {
            Ok(Some(row)) => row,
            Ok(None) => continue,
            Err(error) => {
                tracing::warn!(status = %status_id, %error, "could not read a backfilled status for live delivery");
                continue;
            }
        };
        let home = nodus_server_store::statuses::home_recipients(pool, &row.id).await;
        let mut viewers = Vec::new();
        if let Some(viewer) = viewer {
            if crate::statuses::can_view_for_viewer(state, Some(viewer), &row)
                .await
                .unwrap_or(false)
            {
                viewers.push(viewer.to_owned());
            }
        }
        nodus_server_store::live::status_backfilled(&row.account_id, &row.id, &home, &viewers);
    }
}

/// Walks one bounded synchronous outbox step when a reader paginates past stored rows
/// while the remote outbox still has a next cursor.
pub(crate) async fn walk_outbox_step(
    state: &AppState,
    account: &AccountRow,
    want: u32,
) -> ApiResult<AccountRow> {
    if !outbox_pending(account) {
        return Ok(account.clone());
    }
    let gate = state
        .remote_budget()
        .single_flight(&format!("outbox:{}", account.id));
    let budget = Budget::start(StdDuration::from_secs(3));
    let Some(left) = budget.left() else {
        return Ok(account.clone());
    };
    let Ok(_flight) = tokio::time::timeout(left, gate.lock_owned()).await else {
        return Ok(account.clone());
    };
    let Some(current) = state.store().account(&account.id).await? else {
        return Ok(account.clone());
    };
    if !outbox_pending(&current) {
        return Ok(current);
    }
    match outbox::walk_within(state, &current, want, &budget).await {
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

/// Finishes a profile page: adds the remote cursor when the local page has none, and
/// refuses an empty first page for an account whose posts could not be fetched.
///
/// A page with rows is the answer. A cursor is added when the remote outbox has more pages
/// than this instance has fetched, so a client offers "load older" — the oldest id on the
/// page is the boundary, which is the id-dated history the outbox walk keeps in order. An
/// empty first page of an account that reports posts it does not have here is an error,
/// never `[]`. Anything else is the empty page the store returned.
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
            account
                .remote_outbox_next
                .is_some()
                .then_some(oldest)
                .flatten()
        });
        return Ok(StatusPage {
            items: page.items,
            next_max_id,
        });
    }
    if is_first_page(&params) && !hidden_by_moderation(state, account).await {
        missing_posts_error(account)?;
    }
    if page.items.is_empty() && params.max_id.is_some() && account.remote_outbox_next.is_some() {
        return Ok(StatusPage {
            items: page.items,
            next_max_id: params.max_id.map(|id| id.to_string()),
        });
    }
    Ok(page)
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
    fn optional(&self, limit: StdDuration, reserve: StdDuration) -> Self {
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
    within(
        budget,
        remote::get(state, url, host, DOCUMENT_ACCEPT, signer),
    )
    .await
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
