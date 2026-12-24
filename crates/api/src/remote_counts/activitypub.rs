//! Reading a remote note's counters from its `ActivityPub` document.
//!
//! Mastodon and most `ActivityPub` servers publish the reply total on the note's
//! `replies` collection, and some publish like/share totals too. A collection may carry
//! `totalItems` inline or only a URL; the URL is followed through the same guarded client
//! as every other outbound read, with the note's own origin as the anchor, and is never
//! followed when the document points at another host.

use serde_json::Value;

use nodus_server_store::remote_counts::RemoteStatusCounts;

use crate::backfill::{self, Budget};
use crate::remote::Signer;
use crate::state::AppState;

/// The counts a note document publishes, plus the collection URLs still worth reading
/// for the counters it does not inline.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct NoteCounts {
    pub favourites_count: Option<i64>,
    pub reblogs_count: Option<i64>,
    pub replies_count: Option<i64>,
    pub likes_url: Option<String>,
    pub reblogs_url: Option<String>,
    pub replies_url: Option<String>,
}

impl NoteCounts {
    /// Only the totals already in the document, for a caller that cannot spend a fetch.
    pub(super) fn inline(&self) -> RemoteStatusCounts {
        RemoteStatusCounts {
            favourites_count: self.favourites_count,
            reblogs_count: self.reblogs_count,
            replies_count: self.replies_count,
            reactions: None,
            reaction_emojis: None,
        }
    }
}

/// The note object inside a `Create`/`Update` wrapper, or the value itself.
///
/// Ingest accepts both a bare note and the activity wrapping it; the counters live on the
/// note either way.
pub(super) fn note_object(value: &Value) -> &Value {
    let wrapped = matches!(
        value.get("type").and_then(Value::as_str),
        Some("Create" | "Update")
    );
    if wrapped {
        if let Some(object) = value.get("object").filter(|object| object.is_object()) {
            return object;
        }
    }
    value
}

/// The counters a note document publishes inline.
pub(super) fn parse_note(value: &Value) -> NoteCounts {
    let object = note_object(value);
    let (replies_count, replies_url) = collection_field(object.get("replies"));
    let (favourites_count, likes_url) = collection_field(object.get("likes"));
    let (reblogs_count, reblogs_url) =
        first_collection(object, &["shares", "announces", "reblogs"]);
    NoteCounts {
        favourites_count,
        reblogs_count,
        replies_count,
        likes_url,
        reblogs_url,
        replies_url,
    }
}

/// The inline totals of a note, for recording during ingest without a network read.
pub(super) fn inline_counts(value: &Value) -> RemoteStatusCounts {
    parse_note(value).inline()
}

/// The full counts for a fetched note, reading the collection URLs it links when needed.
pub(super) async fn counts_with_collections(
    state: &AppState,
    document: &Value,
    note_uri: &str,
    host: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> RemoteStatusCounts {
    let parsed = parse_note(document);
    let favourites_count = match parsed.favourites_count {
        Some(count) => Some(count),
        None => {
            fetch_collection(
                state,
                parsed.likes_url.as_deref(),
                note_uri,
                host,
                signer,
                budget,
            )
            .await
        }
    };
    let reblogs_count = match parsed.reblogs_count {
        Some(count) => Some(count),
        None => {
            fetch_collection(
                state,
                parsed.reblogs_url.as_deref(),
                note_uri,
                host,
                signer,
                budget,
            )
            .await
        }
    };
    let replies_count = match parsed.replies_count {
        Some(count) => Some(count),
        None => {
            fetch_collection(
                state,
                parsed.replies_url.as_deref(),
                note_uri,
                host,
                signer,
                budget,
            )
            .await
        }
    };
    RemoteStatusCounts {
        favourites_count,
        reblogs_count,
        replies_count,
        reactions: None,
        reaction_emojis: None,
    }
}

/// One collection member from the note, reading its `totalItems` wherever the peer put it.
fn collection_field(value: Option<&Value>) -> (Option<i64>, Option<String>) {
    let Some(value) = value else {
        return (None, None);
    };
    if let Some(total) = backfill::total_items(value) {
        return (Some(total), None);
    }
    let raw = match value {
        Value::String(raw) => Some(raw.as_str()),
        Value::Object(map) => map
            .get("id")
            .and_then(Value::as_str)
            .or_else(|| map.get("first").and_then(Value::as_str))
            .or_else(|| map.get("url").and_then(Value::as_str)),
        _ => None,
    };
    let url = raw.and_then(|raw| backfill::fetchable_url(raw).map(|url| url.to_string()));
    (None, url)
}

/// The first of `keys` that publishes an inline total, else the first it links.
///
/// An inline total on any alias is better than following another alias's URL, so a
/// document carrying both `shares` as a link and `announces` with `totalItems` answers
/// without a fetch.
fn first_collection(object: &Value, keys: &[&str]) -> (Option<i64>, Option<String>) {
    let parsed: Vec<(Option<i64>, Option<String>)> = keys
        .iter()
        .filter_map(|key| object.get(*key))
        .map(|value| collection_field(Some(value)))
        .collect();
    if let Some((count, _)) = parsed.iter().find(|(count, _)| count.is_some()) {
        return (*count, None);
    }
    parsed
        .into_iter()
        .find(|(_, url)| url.is_some())
        .unwrap_or((None, None))
}

/// One collection's total, fetched only when it stays on the note's own origin and the
/// shared budget still has time for it.
async fn fetch_collection(
    state: &AppState,
    url: Option<&str>,
    note_uri: &str,
    host: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<i64> {
    backfill::collection_total(state, url, note_uri, host, signer, budget).await
}
