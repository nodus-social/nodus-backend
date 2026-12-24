//! Storing and resolving the quote relation of an ingested note.

use std::time::Duration as StdDuration;

use serde_json::Value;

use nodus_server_sdk::activitypub::Note;
use nodus_server_store::accounts::AccountRow;
use nodus_server_store::quotes;
use nodus_server_store::statuses::{self, StatusRow};

use crate::backfill::{Budget, DOCUMENT_ACCEPT};
use crate::error::ApiResult;
use crate::remote::{self, Signer};
use crate::state::AppState;

/// How much time one inbound activity may spend fetching its quoted note and author.
pub(crate) const INBOUND_QUOTE_BUDGET: StdDuration = StdDuration::from_secs(2);

/// How an ingest path may resolve a quoted note it does not already hold.
#[derive(Clone, Copy)]
pub(crate) enum QuoteFetch<'a> {
    /// Fetch the quoted note and its author inside the caller's signer and time budget.
    Follow {
        signer: Option<&'a Signer>,
        budget: &'a Budget,
    },
    /// Do not touch the network; quote-of-quote targets are stored as unresolved links.
    LocalOnly,
}

/// Saves, updates or clears the quote relation of one ingested status.
///
/// A local target is linked without a request. Otherwise the target is fetched at most one
/// level deep, and every failure still leaves the relation with its URI so the target can
/// resolve later; the inline `RE:` markup was already stripped by the caller when a quote
/// was detected.
pub(crate) async fn apply(
    state: &AppState,
    row: &StatusRow,
    quote_uri: Option<&str>,
    fetch: QuoteFetch<'_>,
) -> ApiResult<()> {
    let pool = state.store().pool();
    let Some(uri) = quote_uri else {
        quotes::remove(pool, &row.id).await?;
        return Ok(());
    };
    if row.uri.as_deref() == Some(uri) {
        quotes::remove(pool, &row.id).await?;
        return Ok(());
    }
    if let Some(target) = existing_target(state, &row.id, uri).await? {
        quotes::save(pool, &row.id, Some(&target), uri).await?;
        return Ok(());
    }
    if let QuoteFetch::Follow { signer, budget } = fetch {
        if let Some((author, document)) = fetch_quoted(state, uri, signer, budget).await {
            if let Err(error) =
                crate::activitypub::ingest_quoted_note(state, &author, &document).await
            {
                tracing::debug!(
                    quote = %uri,
                    message = error.message(),
                    "skipped an ingested quote target"
                );
            }
        } else {
            tracing::debug!(quote = %uri, "could not fetch quoted note");
        }
    }
    let target = existing_target(state, &row.id, uri).await?;
    quotes::save(pool, &row.id, target.as_deref(), uri).await?;
    Ok(())
}

async fn existing_target(
    state: &AppState,
    source_id: &str,
    uri: &str,
) -> ApiResult<Option<String>> {
    let target = statuses::by_uri(state.store().pool(), uri).await?;
    Ok(target
        .map(|row| row.id)
        .filter(|target_id| target_id != source_id))
}

async fn fetch_quoted(
    state: &AppState,
    uri: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<(AccountRow, Value)> {
    let url = crate::activitypub::validate_remote_url(uri).ok()?;
    let host = url.host_str()?.to_ascii_lowercase();
    let left = budget.left()?;
    let response = tokio::time::timeout(
        left,
        remote::get(state, &url, &host, DOCUMENT_ACCEPT, signer),
    )
    .await
    .ok()?
    .ok()?;
    let note = Note::from_json(&response).ok()?;
    if note.id != uri {
        tracing::debug!(quote = %uri, fetched = %note.id, "quoted note id does not match quote URI");
        return None;
    }
    let actor_uri = note.attributed_to.as_deref()?;
    crate::activitypub::validate_remote_url(actor_uri).ok()?;
    let left = budget.left()?;
    let author = tokio::time::timeout(
        left,
        crate::activitypub::ensure_remote_actor_guarded(state, actor_uri),
    )
    .await
    .ok()?
    .ok()?;
    Some((author, response))
}
