//! What a peer's outbox says: its pages, its `next` link, and the activities worth storing.
//!
//! Everything here is either a parse of an `ActivityPub` collection or a read of one, and
//! every URL is held to the account's own origin except a boost's target, which is another
//! instance's note by definition.

use serde_json::Value;

use crate::backfill::actor::{first_page_url, has_members};
use crate::backfill::{fetchable_url, get_json, same_origin_url, Budget};
use crate::remote::Signer;
use crate::state::AppState;

/// Reads an outbox page, following a collection header's inline or linked `first`.
///
/// A collection that publishes its first page inline returns the same document shape as one
/// that links it, which is what lets the walk treat both as one page.
pub(super) async fn read_page(
    state: &AppState,
    raw: &str,
    actor_uri: &str,
    host: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<Value> {
    let url = same_origin_url(raw, actor_uri)?;
    let document = get_json(state, &url, host, signer, budget).await?;
    if has_members(&document) {
        return Some(document);
    }
    if let Some(first) = document.get("first") {
        if has_members(first) {
            return Some(first.clone());
        }
    }
    // A collection with neither members nor a first page is an empty outbox, not a
    // failure, and neither is one whose first page lives on a host we will not follow: both
    // are a peer with nothing this instance can read, which is what an empty page says.
    let Some(first) = first_page_url(&document) else {
        return Some(document);
    };
    let Some(page) = same_origin_url(&first, actor_uri) else {
        return Some(document);
    };
    get_json(state, &page, host, signer, budget).await
}

/// The outbox link of the actor document, read when `{actor}/outbox` did not answer.
///
/// `Err(())` is a peer that did not answer at all; `Ok(None)` is a server that publishes no
/// outbox, which is an account with nothing to walk rather than a failure.
pub(super) async fn actor_outbox(
    state: &AppState,
    actor: &url::Url,
    actor_uri: &str,
    host: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Result<Option<String>, ()> {
    let document = get_json(state, actor, host, signer, budget)
        .await
        .ok_or(())?;
    let Some(outbox) = document.get("outbox") else {
        return Ok(None);
    };
    let raw = match outbox {
        Value::String(url) => url.as_str(),
        object => object.get("id").and_then(Value::as_str).unwrap_or_default(),
    };
    Ok(same_origin_url(raw, actor_uri).map(|url| url.to_string()))
}

/// The next page of the outbox, when the page names one on the account's own origin.
///
/// A `next` on another host is dropped: following it would let a page turn one profile load
/// into a request to an arbitrary host, and the origin is what the actor's identity is
/// checked against everywhere else in this module.
pub(crate) fn outbox_next(document: &Value, actor_uri: &str) -> Option<String> {
    let next = document.get("next")?;
    let raw = match next {
        Value::String(url) => url.as_str(),
        object => object.get("id").and_then(Value::as_str)?,
    };
    same_origin_url(raw, actor_uri).map(|url| url.to_string())
}

/// One member of an outbox page, reduced to what this backfill stores.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum OutboxItem {
    /// A note the account published: a `Create` with the object inline, or the note itself.
    Note(Value),
    /// A boost: the `Announce` activity's own id when it published one, the URL of the
    /// note being announced, when it was announced, and the note itself when the `Announce`
    /// embedded it.
    Boost {
        activity_id: Option<String>,
        target: String,
        published: Option<String>,
        embedded: Option<Value>,
    },
}

/// The activities of one outbox page worth storing, in the order published.
///
/// A `Create` that only cites its object is skipped: fetching it costs one request per post,
/// and the outbox is walked for one page at a time, not for a whole history. Anything else
/// (`Update`, `Delete`, `Like`) is an event this backfill does not replay.
pub(crate) fn page_items(document: &Value) -> Vec<OutboxItem> {
    let Some(members) = document
        .get("orderedItems")
        .or_else(|| document.get("items"))
    else {
        return Vec::new();
    };
    let members: Vec<&Value> = match members {
        Value::Array(items) => items.iter().collect(),
        single => vec![single],
    };
    members.into_iter().filter_map(item_of).collect()
}

fn item_of(member: &Value) -> Option<OutboxItem> {
    match member.get("type").and_then(Value::as_str) {
        Some("Create") => match member.get("object")? {
            object @ Value::Object(_) => Some(OutboxItem::Note(object.clone())),
            _ => None,
        },
        Some("Announce") => {
            let object = member.get("object")?;
            Some(OutboxItem::Boost {
                activity_id: member.get("id").and_then(Value::as_str).map(str::to_owned),
                target: announce_target(object)?,
                published: member
                    .get("published")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                embedded: matches!(object, Value::Object(_)).then(|| object.clone()),
            })
        }
        Some("Note" | "Question") => Some(OutboxItem::Note(member.clone())),
        _ => None,
    }
}

/// The note an `Announce` names, whether it cites the URL or embeds the object.
fn announce_target(object: &Value) -> Option<String> {
    let raw = match object {
        Value::String(url) => url.as_str(),
        embedded => embedded.get("id").and_then(Value::as_str)?,
    };
    fetchable_url(raw).map(|url| url.to_string())
}
