//! Misskey's `users/show` call, for the counts an actor document does not carry.
//!
//! A Misskey actor document is a valid `ActivityPub` actor with a summary and its
//! `PropertyValue` rows, and nothing else: `followersCount`, `followingCount` and
//! `notesCount` live behind the instance's own JSON API. The document marks itself with
//! `_misskey_*` keys and a `@context` naming the Misskey namespace, so asking is one
//! `POST` to the account's own instance rather than a guess about every peer.

use serde_json::Value;

use super::actor::{blurhash_text, detail_text, plain_row, ProfileRow};
use super::Budget;
use crate::emoji::{self, CustomEmoji};
use crate::profile_fields::PROFILE_FIELDS_MAX;
use crate::remote::{self, Signer};
use crate::roles::AccountRole;
use crate::state::AppState;

/// The path Misskey answers a user lookup on.
const SHOW_USER_PATH: &str = "/api/users/show";

/// A Misskey user, reduced to the profile members this instance stores.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct ShownUser {
    pub followers_count: Option<i64>,
    pub following_count: Option<i64>,
    pub statuses_count: Option<i64>,
    pub fields: Vec<ProfileRow>,
    /// Custom emoji from the answer's `emojis` map, when it carried one.
    pub emojis: Vec<CustomEmoji>,
    /// Roles/tags from the answer's `roles` and `badgeRoles`, when it carried either list.
    pub roles: Option<Vec<AccountRole>>,
    /// The bio as sanitised HTML, when the answer carried one.
    pub note: Option<String>,
    pub avatar_url: Option<String>,
    pub header_url: Option<String>,
    pub language: Option<String>,
    pub location: Option<String>,
    pub birthday: Option<String>,
    pub avatar_blurhash: Option<String>,
    pub banner_blurhash: Option<String>,
    pub bot: Option<bool>,
    pub locked: Option<bool>,
    /// Pinned notes from `pinnedNotes` and/or `pinnedNoteIds`. `None` when the answer
    /// named neither, so the caller leaves what was stored alone rather than clearing it.
    pub pinned: Option<Vec<PinnedNote>>,
}

/// One pinned note a `users/show` answer names, with what is needed to resolve and map it.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct PinnedNote {
    /// The expanded API note object, when the answer carried one.
    pub(super) note: Option<Value>,
    /// The note id, from the expanded object or `pinnedNoteIds`.
    pub(super) id: Option<String>,
    /// The canonical note URI the answer named, when it carried a usable one.
    pub(super) uri: Option<String>,
}

/// Whether an actor document was published by Misskey.
///
/// Either marker is enough: the extension keys an actor document carries today, or a
/// context naming Misskey, which an instance that has not added the keys still publishes.
pub(super) fn actor_is_misskey(document: &Value) -> bool {
    let keyed = document
        .as_object()
        .is_some_and(|map| map.keys().any(|key| key.starts_with("_misskey_")));
    keyed || context_names_misskey(document.get("@context"))
}

/// Whether a `@context` names Misskey.
///
/// A context is a string, an object or an array of both, so every shape is walked rather
/// than assuming the array Mastodon publishes.
fn context_names_misskey(context: Option<&Value>) -> bool {
    match context {
        Some(Value::String(text)) => names_misskey(text),
        Some(Value::Array(items)) => items.iter().any(|item| context_names_misskey(Some(item))),
        Some(Value::Object(map)) => map.values().any(|value| match value {
            Value::String(text) => names_misskey(text),
            _ => false,
        }),
        _ => false,
    }
}

fn names_misskey(text: &str) -> bool {
    text.to_ascii_lowercase().contains("misskey")
}

/// Asks `origin`'s Misskey API who `username` is.
///
/// The request is the same guarded client every other outbound read uses, signed with our
/// own actor when this instance has a key. Every failure is `None`: a profile that cannot
/// use the API is still a profile, and the caller keeps what the actor document said.
pub(super) async fn show_user(
    state: &AppState,
    origin: &str,
    host: &str,
    username: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<ShownUser> {
    let url = url::Url::parse(&format!("{origin}{SHOW_USER_PATH}")).ok()?;
    let Some(_permit) = state.remote_budget().acquire(host).await else {
        budget.refuse();
        return None;
    };
    let client = remote::client_for(&url).await.ok()?;
    let body = serde_json::json!({ "username": username, "host": Value::Null }).to_string();
    let mut request = client
        .post(url.as_str())
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    if let Some(signer) = signer {
        if let Some(headers) =
            remote::sign_request(signer, "POST", SHOW_USER_PATH, host, body.as_bytes())
        {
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
    Some(shown_user(&answer))
}

/// The profile members one `users/show` answer carries.
///
/// `fields` is Misskey's pair list, `description` is plain text, and the three counts are
/// the ones the actor document lacks. A member the answer does not carry stays `None`, so
/// the caller keeps what it already had rather than `0`.
pub(super) fn shown_user(answer: &Value) -> ShownUser {
    ShownUser {
        followers_count: count(answer, "followersCount"),
        following_count: count(answer, "followingCount"),
        statuses_count: count(answer, "notesCount"),
        fields: shown_fields(answer.get("fields")),
        emojis: emoji::from_misskey_map(answer.get("emojis")),
        roles: crate::roles::from_misskey_show(answer),
        note: note_of(answer),
        avatar_url: picture(answer, "avatarUrl"),
        header_url: picture(answer, "bannerUrl"),
        language: detail(answer, "lang"),
        location: detail(answer, "location"),
        birthday: detail(answer, "birthday"),
        avatar_blurhash: blurhash(answer, "avatarBlurhash"),
        banner_blurhash: blurhash(answer, "bannerBlurhash"),
        bot: answer.get("isBot").and_then(Value::as_bool),
        locked: answer.get("isLocked").and_then(Value::as_bool),
        pinned: shown_pins(answer),
    }
}

/// The pinned notes a `users/show` answer carries, or `None` when it carried neither a
/// `pinnedNotes` nor a `pinnedNoteIds` list.
///
/// `Some(vec![])` is an answer that explicitly lists no pins, which clears a previous pin
/// list; `None` is a peer that does not tell us, which leaves the stored pins untouched.
fn shown_pins(answer: &Value) -> Option<Vec<PinnedNote>> {
    let notes = answer.get("pinnedNotes").and_then(Value::as_array);
    let ids = answer.get("pinnedNoteIds").and_then(Value::as_array);
    if notes.is_none() && ids.is_none() {
        return None;
    }
    let mut pinned = Vec::new();
    if let Some(notes) = notes {
        for note in notes {
            if pinned.len() >= super::PINNED_NOTES_MAX {
                break;
            }
            if let Some(entry) = pinned_note(note) {
                pinned.push(entry);
            }
        }
    }
    if pinned.is_empty() {
        if let Some(ids) = ids {
            for id in ids {
                if pinned.len() >= super::PINNED_NOTES_MAX {
                    break;
                }
                if let Some(entry) = pinned_id(id) {
                    pinned.push(entry);
                }
            }
        }
    }
    Some(pinned)
}

/// One entry of `pinnedNotes`, either an expanded note object or a bare id.
fn pinned_note(value: &Value) -> Option<PinnedNote> {
    if let Some(id) = value.as_str() {
        return (!id.is_empty()).then(|| PinnedNote {
            note: None,
            id: Some(id.to_owned()),
            uri: None,
        });
    }
    if !value.is_object() {
        return None;
    }
    Some(PinnedNote {
        note: Some(value.clone()),
        id: value.get("id").and_then(Value::as_str).map(str::to_owned),
        uri: value.get("uri").and_then(Value::as_str).map(str::to_owned),
    })
}

/// One entry of `pinnedNoteIds` (or a string in `pinnedNotes`), as a bare id.
fn pinned_id(value: &Value) -> Option<PinnedNote> {
    let id = match value {
        Value::String(id) => id.as_str(),
        object => object.get("id").and_then(Value::as_str)?,
    };
    (!id.is_empty()).then(|| PinnedNote {
        note: None,
        id: Some(id.to_owned()),
        uri: None,
    })
}

/// The canonical URI of one pinned note on the account's own origin.
pub(super) fn pinned_uri(pin: &PinnedNote, origin: &str) -> Option<String> {
    if let Some(uri) = pin.uri.as_deref() {
        if super::fetchable_url(uri).is_some() {
            return Some(uri.to_owned());
        }
    }
    if let Some(note) = pin.note.as_ref() {
        if let Some(uri) = super::thread::misskey_note_uri(note, origin) {
            return Some(uri);
        }
    }
    let id = pin.id.as_deref()?;
    super::thread::misskey_note_uri_for_id(id, origin)
}

fn count(answer: &Value, key: &str) -> Option<i64> {
    answer
        .get(key)
        .and_then(Value::as_i64)
        .filter(|count| *count >= 0)
}

/// The profile fields of a `users/show` answer, capped and reduced to plain text.
fn shown_fields(fields: Option<&Value>) -> Vec<ProfileRow> {
    let Some(rows) = fields.and_then(Value::as_array) else {
        return Vec::new();
    };
    rows.iter()
        .filter_map(|row| {
            let name = crate::html::plain_text(
                row.get("name").and_then(Value::as_str).unwrap_or_default(),
            );
            let value = crate::html::plain_text(
                row.get("value").and_then(Value::as_str).unwrap_or_default(),
            );
            plain_row(&name, &value)
        })
        .take(PROFILE_FIELDS_MAX)
        .collect()
}

/// The bio as escaped HTML: Misskey publishes it as text, so the markup it did not have is
/// escaped rather than trusted.
fn note_of(answer: &Value) -> Option<String> {
    let description = answer
        .get("description")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim();
    (!description.is_empty()).then(|| crate::html::escape_text(description))
}

/// A picture URL from the answer, when a client could open it.
fn picture(answer: &Value, key: &str) -> Option<String> {
    let raw = answer.get(key).and_then(Value::as_str)?;
    super::link_allowed(raw).then(|| raw.to_owned())
}

/// A plain-text profile detail from the answer, trimmed and capped.
fn detail(answer: &Value, key: &str) -> Option<String> {
    answer
        .get(key)
        .and_then(Value::as_str)
        .and_then(detail_text)
}

/// A blurhash placeholder from the answer, trimmed and capped.
fn blurhash(answer: &Value, key: &str) -> Option<String> {
    answer
        .get(key)
        .and_then(Value::as_str)
        .and_then(blurhash_text)
}
