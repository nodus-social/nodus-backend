//! Request budget and crawl state shared by one remote-thread backfill attempt.
//!
//! Every outbound read — note, collection page, actor document and Misskey API call —
//! reserves a slot here and is raced against the same deadline, so a long thread cannot
//! multiply request time. Failures and clean truncation are distinct: a peer that did not
//! answer marks the attempt failed for a quick retry, while reaching a cap keeps the
//! partial rows and waits for the regular TTL.

use std::collections::HashSet;
use std::time::Duration;

use serde_json::Value;

use nodus_server_store::accounts::{self, AccountRow};

use super::parse;
use super::{MAX_COLLECTION_PAGES, MAX_REQUESTS};
use crate::backfill::{Budget, DOCUMENT_ACCEPT};
use crate::remote::{self, Signer};
use crate::state::AppState;

/// Longest a detached crawl request will wait for a per-host outbound token.
const TOKEN_WAIT_CAP: Duration = Duration::from_secs(10);

/// Everything one backfill attempt shares across the ActivityPub and Misskey walks.
pub(super) struct Crawl<'a> {
    pub(super) state: &'a AppState,
    pub(super) signer: Option<&'a Signer>,
    pub(super) budget: &'a Budget,
    pub(super) visited: HashSet<String>,
    pub(super) seen_pages: HashSet<String>,
    pub(super) requests: usize,
    pub(super) pages: usize,
    pub(super) replies: usize,
    pub(super) truncated: bool,
    /// Whether the crawl stopped at a local capacity boundary and should be retried soon
    /// rather than trusted as a complete snapshot until the regular TTL.
    pub(super) retry_later: bool,
    pub(super) failed: bool,
    pub(super) failure: Option<&'static str>,
}

impl<'a> Crawl<'a> {
    pub(super) fn new(state: &'a AppState, signer: Option<&'a Signer>, budget: &'a Budget) -> Self {
        Self {
            state,
            signer,
            budget,
            visited: HashSet::new(),
            seen_pages: HashSet::new(),
            requests: 0,
            pages: 0,
            replies: 0,
            truncated: false,
            retry_later: false,
            failed: false,
            failure: None,
        }
    }

    pub(super) fn fail(&mut self, reason: &'static str) {
        if !self.failed {
            self.failure = Some(reason);
        }
        self.failed = true;
    }

    /// Stops cleanly at a local boundary (a cap, a local budget refusal or spent time).
    /// Partial rows stay, and the attempt is not recorded as a peer failure.
    pub(super) fn truncate(&mut self) {
        self.truncated = true;
    }

    /// Records a fetch failure unless the crawl stopped cleanly at its request cap or a
    /// local refusal.
    pub(super) fn fetch_failed(&mut self, reason: &'static str) {
        if !self.truncated {
            self.fail(reason);
        }
    }

    /// What is left of the request time budget, truncating the crawl when it is spent.
    pub(super) fn left(&mut self) -> Option<std::time::Duration> {
        let left = self.budget.left();
        if left.is_none() {
            self.retry_later = true;
            self.truncate();
        }
        left
    }

    /// Reserves one outbound request, or `false` once time or the request cap is spent.
    pub(super) fn begin_request(&mut self) -> bool {
        if self.left().is_none() {
            tracing::debug!("thread backfill ran out of time");
            return false;
        }
        if self.requests >= MAX_REQUESTS {
            self.truncate();
            tracing::debug!(
                requests = self.requests,
                "thread backfill reached its request cap"
            );
            return false;
        }
        self.requests += 1;
        true
    }

    pub(super) fn visit_note(&mut self, uri: &str) -> bool {
        self.visited.insert(uri.to_owned())
    }

    /// Reserves one collection page; a URL seen before is a cycle and consumes no slot.
    pub(super) fn claim_page(&mut self, url: Option<&url::Url>) -> bool {
        if let Some(url) = url {
            if !self.seen_pages.insert(url.as_str().to_owned()) {
                return false;
            }
        }
        if self.pages >= MAX_COLLECTION_PAGES {
            self.truncated = true;
            return false;
        }
        self.pages += 1;
        true
    }

    pub(super) async fn fetch_document(&mut self, url: &url::Url) -> remote::FetchDocument {
        if parse::validated_url(url.as_str()).is_none() {
            return remote::FetchDocument::Unavailable;
        }
        let Some(host) = url.host_str().map(str::to_ascii_lowercase) else {
            return remote::FetchDocument::Unavailable;
        };
        if !self.begin_request() {
            return remote::FetchDocument::Unavailable;
        }
        let Some(left) = self.left() else {
            return remote::FetchDocument::Unavailable;
        };
        let state = self.state;
        let signer = self.signer;
        let wait = left.min(TOKEN_WAIT_CAP);
        if let Ok(result) = tokio::time::timeout(
            left,
            remote::get_wait(state, url, &host, DOCUMENT_ACCEPT, signer, wait),
        )
        .await
        {
            if let Err(ref error) = result {
                if error.is_local_refusal() {
                    self.budget.refuse();
                    self.retry_later = true;
                    self.truncate();
                }
            }
            remote::classify_document(result)
        } else {
            self.budget.refuse();
            self.retry_later = true;
            self.truncate();
            remote::FetchDocument::Unavailable
        }
    }

    pub(super) async fn fetch_json(&mut self, url: &url::Url) -> Option<Value> {
        parse::validated_url(url.as_str())?;
        let host = url.host_str()?.to_ascii_lowercase();
        if !self.begin_request() {
            return None;
        }
        let before = self.budget.refusals();
        let left = self.left()?;
        let state = self.state;
        let signer = self.signer;
        let wait = left.min(TOKEN_WAIT_CAP);
        let fetched = match tokio::time::timeout(
            left,
            remote::get_wait(state, url, &host, DOCUMENT_ACCEPT, signer, wait),
        )
        .await
        {
            Ok(Ok(value)) => Some(value),
            Ok(Err(error)) => {
                if error.is_local_refusal() {
                    self.budget.refuse();
                    self.retry_later = true;
                    self.truncate();
                }
                None
            }
            Err(_) => {
                self.budget.refuse();
                self.retry_later = true;
                self.truncate();
                None
            }
        };
        if fetched.is_none() && self.budget.refused_since(before) {
            self.retry_later = true;
            self.truncate();
        }
        fetched
    }

    pub(super) async fn ensure_actor(&mut self, actor_uri: &str) -> Option<AccountRow> {
        parse::validated_url(actor_uri)?;
        let pool = self.state.store().pool();
        match accounts::by_uri(pool, actor_uri).await {
            Ok(Some(row)) => return Some(row),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(actor = %actor_uri, %error, "could not look up a thread author");
                return None;
            }
        }
        if !self.begin_request() {
            return None;
        }
        let before = self.budget.refusals();
        let left = self.left()?;
        let state = self.state;
        let wait = left.min(TOKEN_WAIT_CAP);
        let actor = match tokio::time::timeout(
            left,
            crate::activitypub::ensure_remote_actor_waiting(state, actor_uri, wait),
        )
        .await
        {
            Ok(Ok(actor)) => Some(actor),
            Ok(Err(error)) => {
                if error.is_local_refusal() {
                    self.budget.refuse();
                    self.retry_later = true;
                    self.truncate();
                }
                None
            }
            Err(_) => {
                self.budget.refuse();
                self.retry_later = true;
                self.truncate();
                None
            }
        };
        if actor.is_none() && self.budget.refused_since(before) {
            self.retry_later = true;
            self.truncate();
        }
        actor
    }
}
