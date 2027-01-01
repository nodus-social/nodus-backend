//! Backfilling a remote post's conversation when a reader opens its thread.
//!
//! A remote note that arrived through a delivery or an outbox walk carries the post, not
//! the replies around it. Without this module the thread endpoint of such a post shows
//! only the rows this instance happened to hold. The focal note's `ActivityPub` document
//! is the index: its `inReplyTo` chain is walked upward and its `replies` collection
//! downward, storing every note through the ingest path an inbound delivery uses so reply
//! links, media, emoji, tags, polls and quarantine screening are the same. Misskey omits
//! `replies` from its notes, so its public `notes/children` and `notes/conversation` API
//! is the fallback there.
//!
//! The work is bounded on every axis — time, total requests, reply depth, reply count and
//! collection pages — and throttled per focal status in `remote_thread_backfill`, so a
//! busy or huge thread costs one bounded attempt per window rather than one per view.

mod ancestors;
mod crawl;
mod misskey;
mod parse;
#[cfg(test)]
mod regression_tests;
mod replies;
#[cfg(test)]
mod tests;

pub(crate) use misskey::parse::{
    file_is_sensitive as misskey_file_is_sensitive, note_document as misskey_note_document,
    note_uri as misskey_note_uri, note_uri_for_id as misskey_note_uri_for_id,
    reply_parent_uri as misskey_reply_parent_uri,
};
#[cfg(test)]
pub(crate) use misskey::test_hook as misskey_test_hook;
pub(crate) use misskey::{
    missing_emoji_shortcodes, remember_local_emoji, resolve_local_emoji_url,
    resolve_missing_local_emojis,
};

use std::collections::VecDeque;
use std::time::Duration as StdDuration;

use serde_json::Value;

use nodus_server_store::remote_thread_backfill;
use nodus_server_store::statuses::{self, StatusRow};

use self::crawl::Crawl;
use super::{signer, Budget};
use crate::error::ApiResult;
use crate::state::AppState;

/// The whole backfill must finish inside this window, not spend it on every request.
const THREAD_REQUEST_BUDGET: StdDuration = StdDuration::from_secs(20);
/// How many parent notes above the focal post one attempt may fetch.
const MAX_ANCESTOR_DEPTH: usize = 20;
/// How many reply levels below the focal post one attempt may fetch.
const MAX_REPLY_DEPTH: usize = 3;
/// How many new reply rows one attempt may store.
const MAX_REPLIES: usize = 80;
/// The outbound request cap across note, page, actor and Misskey API reads.
const MAX_REQUESTS: usize = 60;
/// The collection-page cap across the whole crawl, including nested collections.
const MAX_COLLECTION_PAGES: usize = 6;

/// One note whose replies still have to be read.
struct ReplyTask {
    document: Option<Value>,
    uri: String,
    level: usize,
}

/// Schedules the ancestors and replies crawl of a remote focal status when due.
///
/// A local status is untouched and an already-fresh thread does no work; both return
/// `false`. When the crawl is due this returns `true` to say `backfill_pending` and starts
/// one bounded background task (single-flight per focal status, inside the shared
/// background permit pool). The caller serves whatever ancestors and replies are already
/// stored instead of waiting on the peer. Every failure is recorded against the focal
/// status; the stored rows are historical backfill, not per-row live updates.
pub(crate) async fn prepare_thread(state: &AppState, row: &StatusRow) -> ApiResult<bool> {
    let focal = focal_status(state, row).await?;
    if focal.local {
        return Ok(false);
    }
    if focal.uri.is_none() {
        return Ok(false);
    }
    if !thread_backfill_due(state, &focal).await? {
        return Ok(false);
    }
    let state = state.clone();
    let row = row.clone();
    let focal_id = focal.id.clone();
    let focal_for_check = focal.clone();
    tokio::spawn(async move {
        let gate = state
            .remote_budget()
            .single_flight(&format!("thread:{focal_id}"));
        let Ok(_flight) = gate.try_lock_owned() else {
            return;
        };
        let Some(_permit) = crate::backfill::try_background_permit() else {
            tracing::debug!(status = %focal_id, "thread backfill deferred: background pool full");
            return;
        };
        match thread_backfill_due(&state, &focal_for_check).await {
            Ok(true) => {}
            _ => return,
        }
        if let Err(error) = prepare_thread_inline(&state, &row).await {
            tracing::warn!(status = %focal_id, message = error.message(), "remote thread backfill failed");
        }
    });
    Ok(true)
}

/// Whether one focal status is due for a thread crawl, including a recent reply shortfall.
async fn thread_backfill_due(state: &AppState, focal: &StatusRow) -> ApiResult<bool> {
    let pool = state.store().pool();
    let last = remote_thread_backfill::state(pool, &focal.id).await?;
    let now = chrono::Utc::now();
    if remote_thread_backfill::is_due(last.as_ref(), now) {
        return Ok(true);
    }
    let remote = focal.remote_replies_count.unwrap_or(0);
    if remote <= 0 || remote <= statuses::direct_replies_count(pool, &focal.id).await? {
        return Ok(false);
    }
    Ok(last
        .as_ref()
        .is_none_or(|entry| now - entry.fetched_at >= chrono::Duration::seconds(30)))
}

/// One bounded crawl, recorded against the focal status.
async fn prepare_thread_inline(state: &AppState, row: &StatusRow) -> ApiResult<()> {
    prepare_thread_inline_with(state, row, None).await
}

/// The same crawl with an optional fixed focal outcome for deterministic tests.
async fn prepare_thread_inline_with(
    state: &AppState,
    row: &StatusRow,
    outcome: Option<crate::remote::FetchDocument>,
) -> ApiResult<()> {
    let focal = focal_status(state, row).await?;
    if focal.local {
        return Ok(());
    }
    let Some(focal_uri) = focal.uri.as_deref() else {
        return Ok(());
    };
    let pool = state.store().pool();
    let signer = signer(state).await;
    let budget = Budget::start(THREAD_REQUEST_BUDGET);
    let mut crawl = Crawl::new(state, signer.as_ref(), &budget);
    if let Some(outcome) = outcome {
        apply_focal_outcome(&mut crawl, focal_uri, outcome).await;
    } else {
        run(&mut crawl, focal_uri).await;
    }
    if crawl.failed {
        let reason = crawl.failure.unwrap_or("remote thread backfill failed");
        tracing::warn!(
            status = %focal.id,
            uri = %focal_uri,
            reason,
            "remote thread backfill failed"
        );
        remote_thread_backfill::mark_failed(pool, &focal.id, reason).await?;
    } else if crawl.retry_later {
        tracing::debug!(
            status = %focal.id,
            uri = %focal_uri,
            "remote thread backfill paused at outbound budget; retrying later"
        );
        remote_thread_backfill::mark_failed(
            pool,
            &focal.id,
            "remote thread backfill paused for outbound capacity",
        )
        .await?;
    } else {
        remote_thread_backfill::mark_complete(pool, &focal.id).await?;
        crate::client_sync::notify_backfill_done(&format!("thread:{}", focal.id));
    }
    Ok(())
}

/// The status whose note is the thread's focal post: a boost resolves to its original.
async fn focal_status(state: &AppState, row: &StatusRow) -> ApiResult<StatusRow> {
    let Some(original_id) = row.reblog_of_id.as_deref() else {
        return Ok(row.clone());
    };
    let original = statuses::by_id(state.store().pool(), original_id).await?;
    Ok(original.unwrap_or_else(|| row.clone()))
}

async fn run(crawl: &mut Crawl<'_>, focal_uri: &str) {
    let outcome = match parse::validated_url(focal_uri) {
        Some(url) => crawl.fetch_document(&url).await,
        None => crate::remote::FetchDocument::Unavailable,
    };
    apply_focal_outcome(crawl, focal_uri, outcome).await;
}

/// Records or stores the result of fetching the focal note.
///
/// A missing canonical document is a failed backfill, never a deletion: a remote post is
/// only removed by an authoritative `Delete` or a complete outbox reconciliation.
async fn apply_focal_outcome(
    crawl: &mut Crawl<'_>,
    focal_uri: &str,
    outcome: crate::remote::FetchDocument,
) {
    match outcome {
        crate::remote::FetchDocument::Found(document) => {
            if let Ok(Some(row)) = statuses::by_uri(crawl.state.store().pool(), focal_uri).await {
                if let Ok(Some(author)) = crawl.state.store().account(&row.account_id).await {
                    let quote_fetch = crate::quote::QuoteFetch::Follow {
                        signer: crawl.signer,
                        budget: crawl.budget,
                    };
                    if let Err(error) = crate::activitypub::refresh_note_in_mode(
                        crawl.state,
                        &author,
                        &document,
                        quote_fetch,
                        crate::activitypub::IngestMode::Backfill,
                    )
                    .await
                    {
                        tracing::debug!(
                            note = %focal_uri,
                            message = error.message(),
                            "could not refresh focal note from canonical document"
                        );
                    } else {
                        let status_id = row.id.clone();
                        let author_id = author.id.clone();
                        crate::federated_media::federate_status_emoji_urls(
                            crawl.state,
                            &author_id,
                            &status_id,
                        )
                        .await;
                    }
                }
            }
            ancestors::store_ancestors(crawl, &document).await;
            if let Some(parent) = parse::in_reply_to(&document) {
                link_parent(crawl, focal_uri, parent).await;
            }
            walk_replies(crawl, Some(document), focal_uri).await;
        }
        crate::remote::FetchDocument::Gone => {
            crawl.fetch_failed("the post origin reported it gone");
        }
        crate::remote::FetchDocument::Unavailable => {
            if misskey::parse::note_route(focal_uri).is_some() {
                misskey::store_ancestors(crawl, focal_uri).await;
                walk_replies(crawl, None, focal_uri).await;
            } else {
                crawl.fetch_failed("the post document could not be fetched");
            }
        }
    }
}

/// Walks the replies breadth-first so every parent is stored before its children.
async fn walk_replies(crawl: &mut Crawl<'_>, focal_document: Option<Value>, focal_uri: &str) {
    crawl.visit_note(focal_uri);
    let mut queue = VecDeque::new();
    queue.push_back(ReplyTask {
        document: focal_document,
        uri: focal_uri.to_owned(),
        level: 0,
    });
    while let Some(task) = queue.pop_front() {
        if task.level >= MAX_REPLY_DEPTH {
            continue;
        }
        if crawl.replies >= MAX_REPLIES {
            crawl.truncate();
            break;
        }
        if crawl.left().is_none() {
            break;
        }
        let source = task
            .document
            .as_ref()
            .and_then(|document| parse::replies_source(document, &task.uri));
        if let Some(source) = source {
            replies::collect_replies(crawl, source, &task.uri, task.level, &mut queue).await;
        } else if misskey::is_misskey_task(task.document.as_ref(), &task.uri) {
            misskey::collect_children(crawl, &task.uri, task.level, &mut queue).await;
        }
    }
}

/// Links a stored focal row to a parent the backfill has just stored.
///
/// A note ingested before its parent existed has no `in_reply_to_id`, and an upsert never
/// rewrites it. Linking here is what makes the ancestors show up in the thread query.
async fn link_parent(crawl: &mut Crawl<'_>, child_uri: &str, parent_uri: &str) {
    let pool = crawl.state.store().pool();
    match statuses::by_uri(pool, parent_uri).await {
        Ok(Some(_)) => {
            if let Err(error) = statuses::link_remote_reply(pool, child_uri, parent_uri).await {
                tracing::warn!(
                    child = %child_uri,
                    parent = %parent_uri,
                    %error,
                    "could not link a backfilled reply"
                );
            }
        }
        Ok(None) => {}
        Err(error) => tracing::warn!(
            parent = %parent_uri,
            %error,
            "could not read a backfilled parent"
        ),
    }
}
