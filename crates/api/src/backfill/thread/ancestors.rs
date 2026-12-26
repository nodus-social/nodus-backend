//! The upward `ActivityPub` walk: the `inReplyTo` chain above the focal note.
//!
//! The chain stops at a parent already stored here, a repeated URI, the depth cap or the
//! budget. Fetched documents are stored in reverse so every ancestor finds its own parent,
//! and every row goes through `activitypub::ingest_note_with_id` with an id dated to its
//! publication.

use std::collections::HashSet;

use serde_json::Value;

use nodus_server_store::accounts::AccountRow;
use nodus_server_store::statuses;

use super::parse;
use super::{Crawl, MAX_ANCESTOR_DEPTH};
use crate::backfill::published_id;

/// Tracks the upward chain so a cycle or a hostile depth cannot run forever.
#[derive(Debug, Default)]
pub(super) struct AncestorWalk {
    seen: HashSet<String>,
    accepted: usize,
}

impl AncestorWalk {
    /// The parent URI to fetch next, or `None` when the chain is exhausted, cyclic,
    /// deeper than the cap, or names a URL this instance will not fetch.
    pub(super) fn accept(&mut self, raw: &str) -> Option<String> {
        if self.accepted >= MAX_ANCESTOR_DEPTH {
            return None;
        }
        parse::validated_url(raw)?;
        let uri = raw.to_owned();
        if !self.seen.insert(uri.clone()) {
            return None;
        }
        self.accepted += 1;
        Some(uri)
    }
}

/// Fetches and stores the ancestors of the focal note, outermost parent first.
///
/// A stored parent stops the walk: it is already this instance's row, and its own thread
/// can fill in anything above it if opened. The fetched chain is stored in reverse so each
/// reply finds the parent it answers.
pub(super) async fn store_ancestors(crawl: &mut Crawl<'_>, focal_document: &Value) {
    let mut walk = AncestorWalk::default();
    let mut parent = parse::in_reply_to(focal_document).map(str::to_owned);
    let mut chain: Vec<(Value, AccountRow)> = Vec::new();
    while let Some(raw) = parent.take() {
        let Some(uri) = walk.accept(&raw) else {
            break;
        };
        if !crawl.visit_note(&uri) {
            break;
        }
        let pool = crawl.state.store().pool();
        match statuses::by_uri(pool, &uri).await {
            Ok(Some(_)) => break,
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(parent = %uri, %error, "could not read a stored parent");
                crawl.fail("could not read a stored parent");
                break;
            }
        }
        let Some(url) = parse::validated_url(&uri) else {
            break;
        };
        let fetched = crawl.fetch_json(&url).await;
        let Some(document) = fetched else {
            crawl.fetch_failed("a parent note could not be fetched");
            break;
        };
        let Some(actor_uri) = parse::attributed_to(&document) else {
            break;
        };
        let author = crawl.ensure_actor(actor_uri).await;
        let Some(author) = author else {
            crawl.fetch_failed("a parent author could not be fetched");
            break;
        };
        parent = parse::in_reply_to(&document).map(str::to_owned);
        chain.push((document, author));
    }
    for (document, author) in chain.iter().rev() {
        ingest_known_author(crawl, document, author).await;
    }
}

/// Stores one note under its publication-dated id, skipping one already stored.
async fn ingest_known_author(crawl: &mut Crawl<'_>, document: &Value, author: &AccountRow) {
    let Some(uri) = parse::note_uri(document) else {
        return;
    };
    let pool = crawl.state.store().pool();
    match statuses::by_uri(pool, uri).await {
        Ok(Some(_)) => return,
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(note = %uri, %error, "could not read a stored note");
            return;
        }
    }
    let id = published_id(uri, document.get("published").and_then(Value::as_str));
    let quote_fetch = crate::quote::QuoteFetch::Follow {
        signer: crawl.signer,
        budget: crawl.budget,
    };
    if let Err(error) = crate::activitypub::ingest_note_with_id(
        crawl.state,
        author,
        document,
        Some(&id),
        quote_fetch,
    )
    .await
    {
        tracing::debug!(
            note = %uri,
            message = error.message(),
            "skipped a backfilled thread note"
        );
        return;
    }
    if let Ok(Some(row)) = statuses::by_uri(pool, uri).await {
        crawl.record_new_status(row.id);
    }
}
