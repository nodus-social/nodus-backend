//! Misskey's `notes/show` call, for the counts an `ActivityPub` note does not carry.
//!
//! A Misskey note's canonical URI has the shape `https://{host}/notes/{id}`, and its
//! instance answers `POST /api/notes/show` with `repliesCount`, `renoteCount` and a
//! reaction total. Those are the numbers a reader sees on Misskey itself, so a note
//! recognised by that URL shape is asked for through the instance's own JSON API first;
//! a host that does not answer that API falls back to the `ActivityPub` document.

use serde_json::Value;

use nodus_server_store::remote_counts::RemoteStatusCounts;

use crate::backfill::Budget;
use crate::remote::{self, Signer};

/// The path Misskey answers a single-note lookup on.
const SHOW_NOTE_PATH: &str = "/api/notes/show";

/// The three parts of a Misskey note URI this module needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct NoteTarget {
    pub origin: String,
    pub host: String,
    pub note_id: String,
}

/// A Misskey note URI, when the stored URI has the `/notes/{id}` shape.
pub(super) fn note_target(uri: &str) -> Option<NoteTarget> {
    let parsed = url::Url::parse(uri).ok()?;
    let host = parsed.host_str()?.to_ascii_lowercase();
    let segments: Vec<&str> = parsed
        .path_segments()?
        .filter(|segment| !segment.is_empty())
        .collect();
    if segments.len() != 2 || segments[0] != "notes" || segments[1].is_empty() {
        return None;
    }
    Some(NoteTarget {
        origin: parsed.origin().ascii_serialization(),
        host,
        note_id: segments[1].to_owned(),
    })
}

/// Asks the target's instance for one note's counters.
///
/// Every failure is `None`: the caller falls back to the note's `ActivityPub` document,
/// which is still a source of some counts. An answer without any counter is treated the
/// same way, so an error-shaped JSON body does not mask the document.
pub(super) async fn show_note(
    target: &NoteTarget,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<RemoteStatusCounts> {
    let url = url::Url::parse(&format!("{}{}", target.origin, SHOW_NOTE_PATH)).ok()?;
    let client = remote::client_for(&url).await.ok()?;
    let body = serde_json::json!({ "noteId": target.note_id }).to_string();
    let mut request = client
        .post(url.as_str())
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    if let Some(signer) = signer {
        if let Some(headers) = remote::sign_request(
            signer,
            "POST",
            SHOW_NOTE_PATH,
            &target.host,
            body.as_bytes(),
        ) {
            for (name, value) in headers.pairs() {
                request = request.header(name, value);
            }
        }
    }
    let response = tokio::time::timeout(budget.left()?, request.body(body).send())
        .await
        .ok()?
        .ok()?;
    if !response.status().is_success() {
        return None;
    }
    let answer: Value = tokio::time::timeout(budget.left()?, response.json())
        .await
        .ok()?
        .ok()?;
    if !answer.is_object() {
        return None;
    }
    let counts = shown_note(&answer);
    (!counts.is_empty()).then_some(counts)
}

/// One `notes/show` answer's counters.
///
/// `reactionCount` is the total reactions the instance reports; older or partial answers
/// carry only the `reactions` map, whose values are summed instead. A member the answer
/// does not carry stays `None`, so the caller keeps what it already had rather than `0`.
pub(super) fn shown_note(answer: &Value) -> RemoteStatusCounts {
    RemoteStatusCounts {
        favourites_count: reaction_total(answer),
        reblogs_count: count(answer, "renoteCount"),
        replies_count: count(answer, "repliesCount"),
    }
}

fn reaction_total(answer: &Value) -> Option<i64> {
    count(answer, "reactionCount").or_else(|| reactions_sum(answer.get("reactions")))
}

/// The sum of a `reactions` map's counts, or of an array of numeric counts.
fn reactions_sum(value: Option<&Value>) -> Option<i64> {
    let values: Vec<&Value> = match value? {
        Value::Object(map) => map.values().collect(),
        Value::Array(items) => items.iter().collect(),
        _ => return None,
    };
    let mut total = 0_i64;
    let mut any = false;
    for value in values {
        if let Some(count) = non_negative(value) {
            total = total.saturating_add(count);
            any = true;
        }
    }
    any.then_some(total)
}

fn count(answer: &Value, key: &str) -> Option<i64> {
    non_negative(answer.get(key)?)
}

fn non_negative(value: &Value) -> Option<i64> {
    value.as_i64().filter(|count| *count >= 0)
}
