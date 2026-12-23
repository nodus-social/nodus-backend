//! Pure parsing rules of the remote-thread backfill.
//!
//! Everything here is a function over one JSON document: which note URI a reply collection
//! member names, whether a collection link stays on the note's origin, and which parent a
//! note replies to. Keeping these pure means the security and cycle rules are unit-tested
//! without a peer, a listener or a database.

use serde_json::Value;

use crate::backfill::{fetchable_url, same_origin_url};

const NOTE_KINDS: [&str; 4] = ["Note", "Question", "Article", "Page"];
const NOTE_FIELDS: [&str; 6] = [
    "content",
    "attributedTo",
    "inReplyTo",
    "published",
    "summary",
    "attachment",
];

/// One member of a replies collection, either an inline note or a note URI to fetch.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum ReplyEntry {
    Note(Value),
    Reference(String),
}

/// Where a note's replies collection lives, inline or behind a same-origin link.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum RepliesSource {
    Inline(Value),
    Link(String),
}

/// A URL a fetched document named, only when this instance may fetch it at all.
pub(super) fn validated_url(raw: &str) -> Option<url::Url> {
    crate::activitypub::validate_remote_url(raw).ok()
}

/// A link a note named, kept only on the note's own origin.
pub(super) fn same_origin_link(raw: &str, note_uri: &str) -> Option<String> {
    same_origin_url(raw, note_uri).map(|url| url.to_string())
}

/// The canonical id of a note document.
pub(super) fn note_uri(document: &Value) -> Option<&str> {
    document.get("id").and_then(Value::as_str)
}

/// The actor a note document is attributed to, whether a string or an object.
pub(super) fn attributed_to(document: &Value) -> Option<&str> {
    object_id(document.get("attributedTo")?)
}

/// The parent a note replies to, whether a string or an object.
pub(super) fn in_reply_to(document: &Value) -> Option<&str> {
    object_id(document.get("inReplyTo")?)
}

fn object_id(value: &Value) -> Option<&str> {
    match value {
        Value::String(text) => Some(text),
        Value::Object(_) => value.get("id").and_then(Value::as_str),
        _ => None,
    }
}

/// A reference to another document, as a string URL or an object carrying an `id`.
pub(super) fn reference_link(value: &Value) -> Option<String> {
    match value {
        Value::String(raw) => fetchable_url(raw).map(|url| url.to_string()),
        Value::Object(_) => value
            .get("id")
            .and_then(Value::as_str)
            .and_then(|raw| fetchable_url(raw).map(|url| url.to_string())),
        _ => None,
    }
}

/// Whether a collection or page carries its members inline in this document.
pub(super) fn has_entries(document: &Value) -> bool {
    matches!(
        document
            .get("orderedItems")
            .or_else(|| document.get("items")),
        Some(Value::Array(_) | Value::Object(_))
    )
}

/// The replies source of a note, validated to the note's own origin.
///
/// A replies collection on another host is refused: following it would let a note aim one
/// thread load at a host its author does not control. A collection that only carries a
/// `totalItems` count names nothing to fetch and yields `None`.
pub(super) fn replies_source(note: &Value, note_uri: &str) -> Option<RepliesSource> {
    let replies = note.get("replies")?;
    match replies {
        Value::String(raw) => same_origin_link(raw, note_uri).map(RepliesSource::Link),
        Value::Object(_) => {
            if has_entries(replies) {
                return Some(RepliesSource::Inline(replies.clone()));
            }
            if let Some(first) = replies.get("first") {
                if has_entries(first) {
                    return Some(RepliesSource::Inline(first.clone()));
                }
                if let Some(link) = reference_link(first) {
                    return same_origin_link(&link, note_uri).map(RepliesSource::Link);
                }
            }
            let raw = replies.get("id").and_then(Value::as_str)?;
            same_origin_link(raw, note_uri).map(RepliesSource::Link)
        }
        _ => None,
    }
}

/// The next page of a collection, kept only on the note's own origin.
pub(super) fn collection_next(document: &Value, note_uri: &str) -> Option<String> {
    let next = document.get("next")?;
    let raw = match next {
        Value::String(raw) => raw.as_str(),
        object => object.get("id").and_then(Value::as_str)?,
    };
    same_origin_link(raw, note_uri)
}

/// Every member of a replies page worth storing, in collection order.
pub(super) fn reply_entries(page: &Value) -> Vec<ReplyEntry> {
    let Some(members) = page.get("orderedItems").or_else(|| page.get("items")) else {
        return Vec::new();
    };
    let members: Vec<&Value> = match members {
        Value::Array(items) => items.iter().collect(),
        single => vec![single],
    };
    members.into_iter().filter_map(entry_of).collect()
}

fn entry_of(member: &Value) -> Option<ReplyEntry> {
    match member {
        Value::String(raw) => reference_entry(raw),
        Value::Object(map) => match map.get("type").and_then(Value::as_str) {
            Some("Create") => match map.get("object")? {
                Value::String(raw) => reference_entry(raw),
                object @ Value::Object(_) => note_or_reference(object),
                _ => None,
            },
            Some(kind) if NOTE_KINDS.contains(&kind) => note_or_reference(member),
            Some(_) => None,
            None => note_or_reference(member),
        },
        _ => None,
    }
}

/// An inline note, or the reference its id makes when the item is only a stub.
fn note_or_reference(value: &Value) -> Option<ReplyEntry> {
    if is_inline_note(value) {
        return Some(ReplyEntry::Note(value.clone()));
    }
    value
        .get("id")
        .and_then(Value::as_str)
        .and_then(reference_entry)
}

fn is_inline_note(value: &Value) -> bool {
    let kind_ok = match value.get("type").and_then(Value::as_str) {
        Some(kind) => NOTE_KINDS.contains(&kind),
        None => true,
    };
    kind_ok
        && value.get("id").and_then(Value::as_str).is_some()
        && NOTE_FIELDS.iter().any(|key| value.get(*key).is_some())
}

fn reference_entry(raw: &str) -> Option<ReplyEntry> {
    fetchable_url(raw).map(|url| ReplyEntry::Reference(url.to_string()))
}
