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

use chrono::{DateTime, Utc};
use nodus_server_store::accounts::{self, AccountRow};

use super::Budget;
use crate::error::ApiResult;
use crate::remote::Signer;
use crate::state::AppState;

use ingest::{ingest_page, Fetches};
use page::{actor_outbox, outbox_next as next_page, read_page};

/// The most outbox pages one background step reads, so a profile query between pages can
/// see what the previous one stored and a slow peer cannot stretch a single step.
const PAGES_PER_REQUEST: usize = 1;

/// Extra pages walked by a background step when a page stored nothing and the outbox
/// names a next page: an outbox whose first pages are only unsupported or failed activities
/// must not read as an empty profile while there is content behind them.
const EMPTY_PAGE_FALLBACK_MAX: usize = 4;

/// How many pages one explicit older-page request may walk to fill a short/empty page.
/// Bounded so a peer cannot hold a request open forever, and large enough to cross pages
/// of replies/boosts/duplicates that store no rows.
pub(super) const EXPLICIT_PAGES_PER_REQUEST: usize = 6;

/// How many Misskey `users/notes` pages one cursor-anchored older-page request may read.
/// Bounded so a profile cursor page cannot drain the whole history, while still crossing
/// duplicate/filtered pages when the local page is short.
const CURSOR_PAGES_MAX: usize = 3;

/// Cursor prefix for Misskey's `users/notes` history walker, stored in
/// `account.remote_outbox_next` once the ActivityPub outbox is exhausted but the peer
/// reports more posts.
const MISSKEY_CURSOR_PREFIX: &str = "misskey-until:";

/// Whether a background step may read another page after `walked` pages stored `stored`
/// rows.
#[cfg(test)]
pub(super) fn may_read_next(walked: usize, stored: usize) -> bool {
    walked < PAGES_PER_REQUEST
        || (stored == 0 && walked < PAGES_PER_REQUEST + EMPTY_PAGE_FALLBACK_MAX)
}

/// How far one walk step may continue.
#[derive(Debug, Clone, Copy)]
struct WalkPolicy {
    max_pages: usize,
    fill_page: bool,
}

impl WalkPolicy {
    #[cfg(test)]
    const fn background() -> Self {
        Self {
            max_pages: PAGES_PER_REQUEST + EMPTY_PAGE_FALLBACK_MAX,
            fill_page: false,
        }
    }

    const fn explicit() -> Self {
        Self {
            max_pages: EXPLICIT_PAGES_PER_REQUEST,
            fill_page: true,
        }
    }

    /// Whether another page may be read.
    ///
    /// Background steps keep the historical one-page (plus empty fallback) behaviour;
    /// explicit older-page requests keep walking while they still have fewer than the
    /// requested rows and less than the page cap.
    fn should_continue(self, walked: usize, stored: usize, limit: usize) -> bool {
        if self.fill_page {
            walked < self.max_pages && stored < limit
        } else {
            walked < PAGES_PER_REQUEST
                || (stored == 0 && walked < PAGES_PER_REQUEST + EMPTY_PAGE_FALLBACK_MAX)
        }
    }
}

/// What one [`walk_within`] step did, for the background runner and explicit page requests.
pub(super) struct WalkOutcome {
    pub(super) account: AccountRow,
    pub(super) failed: bool,
    pub(super) truncated: bool,
}

/// The origin, host and Misskey user id of an account whose actor URI has `/users/<id>`.
pub(crate) fn misskey_user_target(
    account: &AccountRow,
    actor_uri: &str,
) -> Option<(String, String, String)> {
    let url = url::Url::parse(actor_uri).ok()?;
    let host = url.host_str()?.to_ascii_lowercase();
    if Some(host.as_str()) != account.domain.as_deref() {
        return None;
    }
    let segments: Vec<&str> = url
        .path_segments()?
        .filter(|segment| !segment.is_empty())
        .collect();
    if segments.len() != 2 || segments[0] != "users" || segments[1].is_empty() {
        return None;
    }
    Some((
        url.origin().ascii_serialization(),
        host,
        segments[1].to_owned(),
    ))
}

/// What one cursor-anchored Misskey older-page fetch did.
pub(super) struct CursorPageOutcome {
    pub(super) stored: usize,
    pub(super) exhausted: bool,
    pub(super) unsupported: bool,
}

/// Fetches Misskey API notes strictly older than one cursor note id without touching the
/// account's saved full-history outbox cursor.
///
/// The API is paged with `untilId` starting at `cursor_note_id`; each page goes through
/// the same ingest path as the history walker (emoji resolution, remote counts, budgets).
#[allow(clippy::too_many_arguments)]
pub(super) async fn fetch_older_misskey_notes(
    state: &AppState,
    account: &AccountRow,
    origin: &str,
    host: &str,
    user_id: &str,
    cursor_note_id: &str,
    want: u32,
    signer: Option<&Signer>,
    budget: &Budget,
) -> CursorPageOutcome {
    let want_usize = usize::try_from(want).unwrap_or(usize::MAX);
    let fetch_limit = want.clamp(10, 50);
    let mut until = Some(cursor_note_id.trim().to_owned()).filter(|id| !id.is_empty());
    let mut fetches = Fetches::default();
    let mut stored = 0usize;
    let mut exhausted = false;
    let mut unsupported = false;
    let mut pages = 0usize;
    while pages < CURSOR_PAGES_MAX && stored < want_usize && !exhausted && !unsupported {
        if budget.left().is_none() {
            break;
        }
        match super::misskey::fetch_user_notes(
            state,
            origin,
            host,
            user_id,
            until.as_deref(),
            fetch_limit,
            signer,
            budget,
        )
        .await
        {
            super::misskey::UserNotesOutcome::Notes(notes) if notes.is_empty() => {
                exhausted = true;
            }
            super::misskey::UserNotesOutcome::Notes(notes) => {
                pages += 1;
                let oldest = notes
                    .last()
                    .and_then(|note| note.get("id").and_then(serde_json::Value::as_str))
                    .filter(|id| !id.is_empty())
                    .map(str::to_owned);
                match ingest::ingest_misskey_notes_page(
                    state,
                    account,
                    &notes,
                    origin,
                    signer,
                    budget,
                    &mut fetches,
                )
                .await
                {
                    Ok(count) => stored = stored.saturating_add(count),
                    Err(error) => {
                        tracing::debug!(
                            account = %account.id,
                            message = error.message(),
                            "skipped a cursor Misskey history page"
                        );
                        break;
                    }
                }
                if budget.left().is_none() {
                    break;
                }
                let Some(oldest) = oldest else {
                    exhausted = true;
                    break;
                };
                until = Some(oldest);
            }
            super::misskey::UserNotesOutcome::Unsupported => {
                unsupported = true;
            }
            super::misskey::UserNotesOutcome::Failed => {
                break;
            }
        }
    }
    CursorPageOutcome {
        stored,
        exhausted,
        unsupported,
    }
}

/// Walks up to several outbox/Misskey pages for an explicit older-page request until the
/// requested number of rows has been stored, the source is exhausted, or the bounded page
/// cap/budget is reached.
pub(super) async fn walk_within_explicit(
    state: &AppState,
    account: &AccountRow,
    want: u32,
    budget: &Budget,
) -> ApiResult<WalkOutcome> {
    walk_within_policy(state, account, want, budget, WalkPolicy::explicit()).await
}

#[allow(clippy::too_many_lines)]
async fn walk_within_policy(
    state: &AppState,
    account: &AccountRow,
    want: u32,
    budget: &Budget,
    policy: WalkPolicy,
) -> ApiResult<WalkOutcome> {
    let Some(actor_uri) = account.uri.as_deref() else {
        return Ok(WalkOutcome {
            account: account.clone(),
            failed: false,
            truncated: false,
        });
    };
    let Some(actor) = super::same_origin_url(actor_uri, actor_uri) else {
        return Ok(WalkOutcome {
            account: account.clone(),
            failed: false,
            truncated: false,
        });
    };
    let Some(host) = actor.host_str().map(str::to_ascii_lowercase) else {
        return Ok(WalkOutcome {
            account: account.clone(),
            failed: false,
            truncated: false,
        });
    };
    let signer = super::signer(state).await;
    let limit = usize::try_from(want).unwrap_or(usize::from(u16::MAX));
    let raw_stored_next = account.remote_outbox_next.as_deref();
    let misskey_marker = raw_stored_next
        .and_then(|next| next.strip_prefix(MISSKEY_CURSOR_PREFIX))
        .map(str::to_owned);
    let stored_next = raw_stored_next
        .filter(|next| !next.starts_with(MISSKEY_CURSOR_PREFIX))
        .and_then(|next| super::same_origin_url(next, actor_uri))
        .map(|url| url.to_string());

    if let Some(until) = misskey_marker {
        let Some((origin, host, user_id)) = misskey_user_target(account, actor_uri) else {
            let saved =
                accounts::save_remote_outbox(state.store().pool(), &account.id, None, false)
                    .await?
                    .unwrap_or_else(|| account.clone());
            return Ok(WalkOutcome {
                account: saved,
                failed: false,
                truncated: false,
            });
        };
        let mut fetches = Fetches::default();
        let (_pages, stored, next, failed, truncated) = walk_misskey_history(
            state,
            account,
            &origin,
            &host,
            &user_id,
            if until.is_empty() { None } else { Some(until) },
            want,
            signer.as_ref(),
            budget,
            &mut fetches,
            policy,
            0,
            0,
            limit,
        )
        .await;
        let _ = stored;
        let next = if truncated {
            if account.statuses_count == 0 && stored == 0 {
                None
            } else {
                next.as_deref()
            }
        } else {
            next.as_deref()
        };
        let mut saved =
            accounts::save_remote_outbox(state.store().pool(), &account.id, next, failed)
                .await?
                .unwrap_or_else(|| account.clone());
        if !truncated && !failed && next.is_none() && !saved.remote_history_complete {
            if let Ok(Some(updated)) =
                accounts::mark_remote_history_complete(state.store().pool(), &saved.id).await
            {
                saved = updated;
            }
        }
        return Ok(WalkOutcome {
            account: saved,
            failed,
            truncated,
        });
    }

    // `{actor}/outbox` is where both Mastodon and Misskey publish the outbox, so it is the
    // first read; a stored page takes precedence, which is how a walk resumes.
    let derived = format!("{}/outbox", actor_uri.trim_end_matches('/'));
    let mut cursor = stored_next.clone().or_else(|| Some(derived.clone()));
    let mut tried_actor_link = cursor.as_deref() != Some(derived.as_str());
    let mut failed = false;
    let mut truncated = false;
    let mut walked = 0usize;
    let mut stored = 0usize;
    let mut fetches = Fetches::default();
    while let Some(page_url) = cursor.clone() {
        if !policy.should_continue(walked, stored, limit) {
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
            let next_url = next_page(&document, actor_uri);
            // A peer repeating the page URL as `next` would loop this request forever with
            // no progress. Treat it as the end of the outbox instead.
            cursor = if next_url.as_deref() == Some(page_url.as_str()) {
                None
            } else {
                next_url
            };
            let is_first_page = walked == 1 && stored_next.is_none();
            let stored_on_page = ingest_page(
                state,
                account,
                &document,
                signer.as_ref(),
                budget,
                &mut fetches,
                is_first_page,
            )
            .await?;
            stored += stored_on_page;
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

    // Misskey's ActivityPub outbox can stop well before its reported note count. Once the
    // AP outbox ends cleanly with a count shortfall, continue through the instance's
    // `users/notes` history API (and retry from its marker) instead of declaring the
    // profile exhausted. The fallback is gated only by the shortfall, not by the
    // background page cap the AP read just spent: one stored AP note must not hide the
    // rest of the history behind `users/notes`.
    let current_stored = account
        .statuses_count
        .saturating_add(i64::try_from(stored).unwrap_or(i64::MAX));
    let count_shortfall = account
        .remote_statuses_count
        .is_some_and(|reported| reported > current_stored);
    // The AP outbox read can also stop locally (for example when this process's
    // per-host outbound budget had just been spent by the profile metadata refresh).
    // That refusal leaves `walked == 0` and no cursor; the Misskey API history walker
    // waits for a token within the background budget, so it still gets its turn.
    let fallback_allowed = cursor.is_none() || (truncated && walked == 0 && stored == 0);
    if fallback_allowed && !failed && count_shortfall {
        if let Some((origin, host, user_id)) = misskey_user_target(account, actor_uri)
            .filter(|(_, _, user_id)| !user_id.eq_ignore_ascii_case(&account.username))
        {
            // Start from the newest Misskey page rather than the oldest stored row: the
            // ActivityPub outbox may have skipped newer notes/renotes, so the history gap
            // is usually at the top of the timeline. Existing rows are deduplicated.
            let until = None;
            let (start_walked, start_stored) = if policy.fill_page {
                (walked, stored)
            } else {
                // A background trigger gets its own one-page allowance for the Misskey
                // walker even when the AP outbox page it came from already stored rows.
                (0, 0)
            };
            let (pages, stored_more, next, failed_misskey, truncated_misskey) =
                walk_misskey_history(
                    state,
                    account,
                    &origin,
                    &host,
                    &user_id,
                    until,
                    want,
                    signer.as_ref(),
                    budget,
                    &mut fetches,
                    policy,
                    start_walked,
                    start_stored,
                    limit,
                )
                .await;
            if policy.fill_page {
                walked = pages;
                stored = stored_more;
            } else {
                walked = walked.saturating_add(pages);
                stored = stored.saturating_add(stored_more);
            }
            cursor = next;
            failed = failed_misskey;
            truncated = truncated_misskey;
        }
    }

    // A locally truncated walk keeps its resume point; a stored-empty account drops a
    // cursor that would otherwise make the empty page answer `502` (`missing_posts_error`)
    // even though this instance, not the peer, refused the fetch.
    let misskey_resume = cursor
        .as_deref()
        .is_some_and(|next| next.starts_with(MISSKEY_CURSOR_PREFIX));
    let next = if truncated {
        if account.statuses_count == 0 && stored == 0 {
            None
        } else if walked == 0 && !misskey_resume {
            stored_next.as_deref()
        } else {
            cursor.as_deref()
        }
    } else {
        cursor.as_deref()
    };
    let mut saved = accounts::save_remote_outbox(state.store().pool(), &account.id, next, failed)
        .await?
        .unwrap_or_else(|| account.clone());
    if !truncated && !failed && next.is_none() && !saved.remote_history_complete {
        if let Ok(Some(updated)) =
            accounts::mark_remote_history_complete(state.store().pool(), &saved.id).await
        {
            saved = updated;
        }
    }
    let _ = walked;
    Ok(WalkOutcome {
        account: saved,
        failed,
        truncated,
    })
}

/// Walks up to the policy's page cap through Misskey `users/notes`, starting older than
/// `until` (or from the newest page when `None`). Returns the cumulative walked/stored
/// counts, the next cursor marker and failure/truncation flags.
#[allow(clippy::too_many_arguments)]
async fn walk_misskey_history(
    state: &AppState,
    account: &AccountRow,
    origin: &str,
    host: &str,
    user_id: &str,
    initial_until: Option<String>,
    want: u32,
    signer: Option<&Signer>,
    budget: &Budget,
    fetches: &mut Fetches,
    policy: WalkPolicy,
    mut walked: usize,
    mut stored: usize,
    limit: usize,
) -> (usize, usize, Option<String>, bool, bool) {
    let fetch_limit = want.clamp(10, 50);
    let mut until = initial_until;
    let mut cursor = Some(format!(
        "{MISSKEY_CURSOR_PREFIX}{}",
        until.as_deref().unwrap_or_default()
    ));
    let mut failed = false;
    let mut truncated = false;
    loop {
        if !policy.should_continue(walked, stored, limit) {
            break;
        }
        if budget.left().is_none() {
            truncated = true;
            break;
        }
        let before = budget.refusals();
        match super::misskey::fetch_user_notes(
            state,
            origin,
            host,
            user_id,
            until.as_deref(),
            fetch_limit,
            signer,
            budget,
        )
        .await
        {
            super::misskey::UserNotesOutcome::Notes(notes) if notes.is_empty() => {
                cursor = None;
                break;
            }
            super::misskey::UserNotesOutcome::Notes(notes) => {
                walked += 1;
                let oldest = notes
                    .last()
                    .and_then(|note| note.get("id").and_then(serde_json::Value::as_str))
                    .filter(|id| !id.is_empty())
                    .map(str::to_owned);
                match ingest::ingest_misskey_notes_page(
                    state, account, &notes, origin, signer, budget, fetches,
                )
                .await
                {
                    Ok(count) => stored += count,
                    Err(error) => {
                        tracing::debug!(
                            account = %account.id,
                            message = error.message(),
                            "skipped a Misskey history page"
                        );
                        // Keep the cursor at the page that failed so the next attempt
                        // re-fetches it instead of skipping its rows.
                        cursor = Some(format!(
                            "{MISSKEY_CURSOR_PREFIX}{}",
                            until.as_deref().unwrap_or_default()
                        ));
                        failed = true;
                        break;
                    }
                }
                let Some(oldest) = oldest else {
                    cursor = None;
                    break;
                };
                if budget.left().is_none() {
                    // The page was cut short locally; keep the pre-page cursor so the
                    // unprocessed notes are not skipped by advancing past the page.
                    cursor = Some(format!(
                        "{MISSKEY_CURSOR_PREFIX}{}",
                        until.as_deref().unwrap_or_default()
                    ));
                    truncated = true;
                    break;
                }
                until = Some(oldest.clone());
                cursor = Some(format!("{MISSKEY_CURSOR_PREFIX}{oldest}"));
            }
            super::misskey::UserNotesOutcome::Unsupported => {
                cursor = None;
                break;
            }
            super::misskey::UserNotesOutcome::Failed => {
                let resume = format!(
                    "{MISSKEY_CURSOR_PREFIX}{}",
                    until.as_deref().unwrap_or_default()
                );
                if budget.refused_since(before) {
                    truncated = true;
                } else {
                    failed = true;
                }
                cursor = Some(resume);
                break;
            }
        }
    }
    (walked, stored, cursor, failed, truncated)
}

/// Stores recent Misskey API notes for freshness polling, skipping stored rows and notes
/// older than `newer_than`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn ingest_recent_misskey_notes(
    state: &AppState,
    account: &AccountRow,
    notes: &[serde_json::Value],
    origin: &str,
    signer: Option<&Signer>,
    budget: &Budget,
    newer_than: Option<DateTime<Utc>>,
) -> ApiResult<usize> {
    let mut fetches = Fetches::default();
    ingest::ingest_misskey_recent_notes(
        state,
        account,
        notes,
        origin,
        signer,
        budget,
        &mut fetches,
        newer_than,
    )
    .await
}

/// Stores only the new, newer-than-watermark items of one `ActivityPub` outbox page.
pub(crate) async fn ingest_recent_outbox_page(
    state: &AppState,
    account: &AccountRow,
    document: &serde_json::Value,
    signer: Option<&Signer>,
    budget: &Budget,
    newer_than: Option<DateTime<Utc>>,
) -> ApiResult<usize> {
    let mut fetches = Fetches::default();
    ingest::ingest_fresh_page(
        state,
        account,
        document,
        signer,
        budget,
        &mut fetches,
        newer_than,
    )
    .await
}

/// Reads the newest page of `account`'s ActivityPub outbox without moving the historical
/// outbox cursor, storing only notes/announces that are new and newer than `newer_than`.
pub(crate) async fn refresh_recent_outbox(
    state: &AppState,
    account: &AccountRow,
    signer: Option<&Signer>,
    budget: &Budget,
    newer_than: Option<DateTime<Utc>>,
) -> ApiResult<usize> {
    let Some(actor_uri) = account.uri.as_deref() else {
        return Ok(0);
    };
    let Some(actor) = super::same_origin_url(actor_uri, actor_uri) else {
        return Ok(0);
    };
    let Some(host) = actor.host_str().map(str::to_ascii_lowercase) else {
        return Ok(0);
    };
    if account.domain.as_deref() != Some(host.as_str()) {
        return Ok(0);
    }
    let derived = format!("{}/outbox", actor_uri.trim_end_matches('/'));
    let mut document = read_page(state, &derived, actor_uri, &host, signer, budget).await;
    if document.is_none() && budget.left().is_some() {
        if let Ok(Some(link)) = actor_outbox(state, &actor, actor_uri, &host, signer, budget).await
        {
            document = read_page(state, &link, actor_uri, &host, signer, budget).await;
        }
    }
    let Some(document) = document else {
        return Ok(0);
    };
    ingest_recent_outbox_page(state, account, &document, signer, budget, newer_than).await
}
