//! The downward `ActivityPub` walk: a note's `replies` collection and nested replies.
//!
//! A collection page is read on the note's own origin; its members may be inline `Note`
//! objects, `Create` activities carrying one, or note URIs to fetch. Each new reply is
//! stored through `activitypub::ingest_note_with_id` under its publication-dated id, then
//! queued for its own replies collection up to the depth and count caps.

use std::collections::VecDeque;

use serde_json::Value;

use nodus_server_store::statuses;

use super::parse::{self, RepliesSource, ReplyEntry};
use super::{Crawl, ReplyTask, MAX_REPLIES, MAX_REPLY_DEPTH};
use crate::backfill::published_id;

/// Reads one note's replies collection and queues its direct replies for their own walk.
pub(super) async fn collect_replies(
    crawl: &mut Crawl<'_>,
    source: RepliesSource,
    parent_uri: &str,
    level: usize,
    queue: &mut VecDeque<ReplyTask>,
) {
    let mut document = match source {
        RepliesSource::Inline(value) => {
            if !crawl.claim_page(None) {
                return;
            }
            value
        }
        RepliesSource::Link(link) => {
            let Some(page) = fetch_link_page(crawl, &link, parent_uri).await else {
                return;
            };
            page
        }
    };
    loop {
        let Some(page) = entries_page(crawl, document, parent_uri).await else {
            return;
        };
        process_entries(crawl, &page, parent_uri, level, queue).await;
        if crawl.truncated || crawl.failed {
            return;
        }
        if crawl.left().is_none() {
            return;
        }
        let Some(next) = parse::collection_next(&page, parent_uri) else {
            return;
        };
        let Some(next_document) = fetch_link_page(crawl, &next, parent_uri).await else {
            return;
        };
        document = next_document;
    }
}

/// Fetches one replies page on the note's own origin, inside the page cap.
async fn fetch_link_page(crawl: &mut Crawl<'_>, link: &str, parent_uri: &str) -> Option<Value> {
    let link = parse::same_origin_link(link, parent_uri)?;
    let url = parse::validated_url(&link)?;
    if !crawl.claim_page(Some(&url)) {
        return None;
    }
    let fetched = crawl.fetch_json(&url).await;
    if fetched.is_none() {
        crawl.fetch_failed("a replies page could not be fetched");
    }
    fetched
}

/// Descends from a collection header through inline or linked `first` pages to one page
/// that actually carries members.
async fn entries_page(
    crawl: &mut Crawl<'_>,
    mut document: Value,
    parent_uri: &str,
) -> Option<Value> {
    loop {
        if parse::has_entries(&document) {
            return Some(document);
        }
        let first = document.get("first")?.clone();
        if parse::has_entries(&first) {
            return Some(first);
        }
        let link = parse::reference_link(&first)?;
        document = fetch_link_page(crawl, &link, parent_uri).await?;
    }
}

/// Ingests every reply of one page, queueing the ones still within the depth cap.
async fn process_entries(
    crawl: &mut Crawl<'_>,
    page: &Value,
    parent_uri: &str,
    level: usize,
    queue: &mut VecDeque<ReplyTask>,
) {
    let child_level = level + 1;
    for entry in parse::reply_entries(page) {
        if crawl.replies >= MAX_REPLIES {
            crawl.truncate();
            return;
        }
        if crawl.left().is_none() {
            return;
        }
        let document = match entry {
            ReplyEntry::Note(document) => document,
            ReplyEntry::Reference(raw) => {
                let Some(url) = parse::validated_url(&raw) else {
                    continue;
                };
                let fetched = crawl.fetch_json(&url).await;
                let Some(document) = fetched else {
                    crawl.fetch_failed("a reply note could not be fetched");
                    if crawl.truncated {
                        return;
                    }
                    continue;
                };
                document
            }
        };
        let Some(uri) = parse::note_uri(&document).map(str::to_owned) else {
            continue;
        };
        if !crawl.visit_note(&uri) {
            continue;
        }
        if !ingest_reply(crawl, &document, parent_uri, &uri).await {
            continue;
        }
        if child_level < MAX_REPLY_DEPTH {
            queue.push_back(ReplyTask {
                document: Some(document),
                uri,
                level: child_level,
            });
        }
    }
}

/// Stores one reply, after checking it really answers `parent_uri`.
pub(super) async fn ingest_reply(
    crawl: &mut Crawl<'_>,
    document: &Value,
    parent_uri: &str,
    uri: &str,
) -> bool {
    if parse::in_reply_to(document) != Some(parent_uri) {
        tracing::debug!(
            note = %uri,
            parent = %parent_uri,
            "skipped a reply whose inReplyTo does not name the parent"
        );
        return false;
    }
    let pool = crawl.state.store().pool();
    match statuses::by_uri(pool, uri).await {
        Ok(Some(existing)) => {
            crawl.replies += 1;
            // Re-ingest an existing reply when the crawl sees it again: peers may have
            // repaired its custom emoji, mentions or links since the first store, and the
            // reply row must refresh without waiting for a manual reload.
            if let Some(actor_uri) = parse::attributed_to(document) {
                if let Some(author) = crawl.ensure_actor(actor_uri).await {
                    let quote_fetch = crate::quote::QuoteFetch::Follow {
                        signer: crawl.signer,
                        budget: crawl.budget,
                    };
                    if crate::activitypub::refresh_note_in_mode(
                        crawl.state,
                        &author,
                        document,
                        quote_fetch,
                        crate::activitypub::IngestMode::Backfill,
                    )
                    .await
                    .is_ok()
                    {
                        crate::federated_media::federate_status_emoji_urls(
                            crawl.state,
                            &author.id,
                            &existing.id,
                        )
                        .await;
                    }
                }
            }
            if let Err(error) = statuses::link_remote_reply(pool, uri, parent_uri).await {
                tracing::warn!(note = %uri, %error, "could not link an existing reply");
            }
            return true;
        }
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(note = %uri, %error, "could not read a stored reply");
            return false;
        }
    }
    crawl.replies += 1;
    let Some(actor_uri) = parse::attributed_to(document) else {
        return false;
    };
    let author = crawl.ensure_actor(actor_uri).await;
    let Some(author) = author else {
        crawl.fetch_failed("a reply author could not be fetched");
        return false;
    };
    let id = published_id(uri, document.get("published").and_then(Value::as_str));
    let quote_fetch = crate::quote::QuoteFetch::Follow {
        signer: crawl.signer,
        budget: crawl.budget,
    };
    if let Err(error) = crate::activitypub::ingest_note_backfill(
        crawl.state,
        &author,
        document,
        Some(&id),
        quote_fetch,
    )
    .await
    {
        tracing::debug!(
            note = %uri,
            message = error.message(),
            "skipped a reply note"
        );
        return false;
    }
    // The reply may be repainted as soon as the crawl completes; make its custom emoji
    // URLs local before then so the first render does not omit them.
    crate::federated_media::federate_status_emoji_urls(crawl.state, &author.id, &id).await;
    true
}
