//! Misskey's `users/show` call, for the counts an actor document does not carry.
//!
//! A Misskey actor document is a valid `ActivityPub` actor with a summary and its
//! `PropertyValue` rows, and nothing else: `followersCount`, `followingCount` and
//! `notesCount` live behind the instance's own JSON API. The document marks itself with
//! `_misskey_*` keys and a `@context` naming the Misskey namespace, so asking is one
//! `POST` to the account's own instance rather than a guess about every peer.

use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;

use super::actor::{blurhash_text, detail_text, plain_row, ProfileRow};
use super::Budget;
use crate::emoji::{self, CustomEmoji};
use crate::profile_fields::PROFILE_FIELDS_MAX;
use crate::remote::{self, Signer};
use crate::remote_budget::BudgetPermit;
use crate::roles::{AccountRole, AvatarDecoration};
use crate::state::AppState;

/// The path Misskey answers a user lookup on.
const SHOW_USER_PATH: &str = "/api/users/show";
/// The path Misskey answers a user's paginated notes history on.
const USER_NOTES_PATH: &str = "/api/users/notes";
/// The path Misskey answers a user's Skeb link status on.
const GET_SKEB_STATUS_PATH: &str = "/api/users/get-skeb-status";

/// Waits for an outbound token while the caller still has budget left.
///
/// Background walks pace themselves across accounts, so a momentarily empty host
/// bucket must wait for the next token instead of dropping the poll.
async fn acquire_within(state: &AppState, host: &str, budget: &Budget) -> Option<BudgetPermit> {
    let left = budget.left()?;
    state
        .remote_budget()
        .acquire_wait(host, left.min(Duration::from_secs(10)))
        .await
}

/// What one Misskey `users/notes` page answered.
pub(crate) enum UserNotesOutcome {
    /// A page of note objects, newest first; an empty vector is a confirmed end.
    Notes(Vec<Value>),
    /// The host does not answer the Misskey API (a non-Misskey peer).
    Unsupported,
    /// A transient failure or rate limit; the same cursor can be retried later.
    Failed,
}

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
    /// Avatar decorations from the answer's `avatarDecorations`, when it carried that list.
    pub avatar_decorations: Option<Vec<AvatarDecoration>>,
    /// Account creation timestamp from the answer's `createdAt`, when valid RFC3339.
    pub created_at: Option<DateTime<Utc>>,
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
    pub is_cat: Option<bool>,
    pub online_status: Option<String>,
    pub followers_visibility: Option<String>,
    pub following_visibility: Option<String>,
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
    let answer: Value = {
        let Some(_permit) = acquire_within(state, host, budget).await else {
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
        tokio::time::timeout(budget.left()?, response.json())
            .await
            .ok()?
            .ok()?
    };
    let mut shown = shown_user(&answer);
    if has_skeb_badge(&answer)
        && !has_skeb_link(&shown.fields)
        && shown.fields.len() < PROFILE_FIELDS_MAX
    {
        if let Some(user_id) = answer
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        {
            if let Some(skeb_url) =
                fetch_skeb_link(state, origin, host, user_id, signer, budget).await
            {
                shown.fields.push(ProfileRow {
                    name: "Skeb".to_owned(),
                    value: skeb_url,
                });
            }
        }
    }
    Some(shown)
}

/// Reads one page of a user's notes through Misskey's own API.
///
/// `until_id` asks for notes older than that Misskey note id, which is how the history
/// walker pages past the ActivityPub outbox's truncation (Misskey's AP outbox stops well
/// short of the reported `notesCount`). Returns [`UserNotesOutcome::Unsupported`] on a
/// non-Misskey host so the caller can settle the walk without treating it as a failure.
#[allow(clippy::too_many_arguments)]
pub(super) async fn fetch_user_notes(
    state: &AppState,
    origin: &str,
    host: &str,
    user_id: &str,
    until_id: Option<&str>,
    limit: u32,
    signer: Option<&Signer>,
    budget: &Budget,
) -> UserNotesOutcome {
    #[cfg(test)]
    if let Some(outcome) = test_hook::user_notes(origin, user_id, until_id) {
        return outcome;
    }
    let Some(url) = url::Url::parse(&format!("{origin}{USER_NOTES_PATH}")).ok() else {
        return UserNotesOutcome::Unsupported;
    };
    let Some(_permit) = acquire_within(state, host, budget).await else {
        budget.refuse();
        return UserNotesOutcome::Failed;
    };
    let Ok(client) = remote::client_for(&url).await else {
        return UserNotesOutcome::Failed;
    };
    let mut payload = serde_json::json!({
        "userId": user_id,
        "limit": limit,
        "withReplies": true,
        "withRenotes": true,
    });
    if let Some(until_id) = until_id.map(str::trim).filter(|id| !id.is_empty()) {
        payload["untilId"] = Value::String(until_id.to_owned());
    }
    let body = payload.to_string();
    let mut request = client
        .post(url.as_str())
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    if let Some(signer) = signer {
        if let Some(headers) =
            remote::sign_request(signer, "POST", USER_NOTES_PATH, host, body.as_bytes())
        {
            for (name, value) in headers.pairs() {
                request = request.header(name, value);
            }
        }
    }
    let Some(left) = budget.left() else {
        budget.refuse();
        return UserNotesOutcome::Failed;
    };
    let response = match tokio::time::timeout(left, request.body(body).send()).await {
        Ok(Ok(response)) => response,
        Ok(Err(_)) => return UserNotesOutcome::Failed,
        Err(_) => {
            budget.refuse();
            return UserNotesOutcome::Failed;
        }
    };
    let status = response.status();
    if status.as_u16() == 429 || status.is_server_error() {
        return UserNotesOutcome::Failed;
    }
    if status.is_client_error() {
        return UserNotesOutcome::Unsupported;
    }
    if !status.is_success() {
        return UserNotesOutcome::Failed;
    }
    let Some(left) = budget.left() else {
        budget.refuse();
        return UserNotesOutcome::Failed;
    };
    let answer: Value = match tokio::time::timeout(left, response.json()).await {
        Ok(Ok(value)) => value,
        Ok(Err(_)) => return UserNotesOutcome::Failed,
        Err(_) => {
            budget.refuse();
            return UserNotesOutcome::Failed;
        }
    };
    match answer {
        Value::Array(notes) => UserNotesOutcome::Notes(notes),
        Value::Object(_) => UserNotesOutcome::Unsupported,
        _ => UserNotesOutcome::Failed,
    }
}

/// Best-effort lookup for a Misskey user's Skeb profile URL.
async fn fetch_skeb_link(
    state: &AppState,
    origin: &str,
    host: &str,
    user_id: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<String> {
    let url = url::Url::parse(&format!("{origin}{GET_SKEB_STATUS_PATH}")).ok()?;
    let Some(_permit) = acquire_within(state, host, budget).await else {
        budget.refuse();
        return None;
    };
    let client = remote::client_for(&url).await.ok()?;
    let body = serde_json::json!({ "userId": user_id }).to_string();
    let mut request = client
        .post(url.as_str())
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    if let Some(signer) = signer {
        if let Some(headers) =
            remote::sign_request(signer, "POST", GET_SKEB_STATUS_PATH, host, body.as_bytes())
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
    parse_skeb_profile_url(&answer)
}

fn has_skeb_badge(answer: &Value) -> bool {
    answer
        .get("badgeRoles")
        .and_then(Value::as_array)
        .is_some_and(|roles| {
            roles
                .iter()
                .any(|role| role.get("behavior").and_then(Value::as_str) == Some("skeb"))
        })
}

fn has_skeb_link(fields: &[ProfileRow]) -> bool {
    fields.iter().any(|row| {
        url::Url::parse(&row.value)
            .ok()
            .and_then(|parsed| {
                parsed
                    .host_str()
                    .map(|host| host.eq_ignore_ascii_case("skeb.jp"))
            })
            .unwrap_or(false)
    })
}

fn parse_skeb_profile_url(answer: &Value) -> Option<String> {
    let screen_name = answer.get("screenName").and_then(Value::as_str)?.trim();
    if screen_name.is_empty()
        || screen_name.len() > 64
        || !screen_name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return None;
    }
    Some(format!("https://skeb.jp/@{screen_name}"))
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
        fields: shown_fields(answer),
        emojis: emoji::from_misskey_map(answer.get("emojis")),
        roles: crate::roles::from_misskey_show(answer),
        avatar_decorations: crate::roles::from_misskey_show_decorations(answer),
        created_at: answer
            .get("createdAt")
            .and_then(Value::as_str)
            .and_then(|raw| DateTime::parse_from_rfc3339(raw.trim()).ok())
            .map(|dt| dt.with_timezone(&Utc)),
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
        is_cat: answer.get("isCat").and_then(Value::as_bool),
        online_status: detail(answer, "onlineStatus"),
        followers_visibility: collection_visibility(answer, "followersVisibility"),
        following_visibility: collection_visibility(answer, "followingVisibility"),
        pinned: shown_pins(answer),
    }
}

fn collection_visibility(answer: &Value, key: &str) -> Option<String> {
    let raw = answer
        .get(key)
        .or_else(|| answer.get("ffVisibility"))
        .and_then(Value::as_str)?
        .trim()
        .to_ascii_lowercase();
    let normalized = match raw.as_str() {
        "public" => "public",
        "followers" => "followers",
        "private" | "specified" => "private",
        _ => return None,
    };
    Some(normalized.to_owned())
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
///
/// Combines `fields`, `verifiedLinks`, and `mutualLinkSections[].mutualLinks[]`,
/// deduplicating by normalized URL/value while keeping `fields` first.
fn shown_fields(answer: &Value) -> Vec<ProfileRow> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    if let Some(rows) = answer.get("fields").and_then(Value::as_array) {
        for row in rows {
            if out.len() >= PROFILE_FIELDS_MAX {
                break;
            }
            let name = crate::html::plain_text(
                row.get("name").and_then(Value::as_str).unwrap_or_default(),
            );
            let value = crate::html::plain_text(
                row.get("value").and_then(Value::as_str).unwrap_or_default(),
            );
            if let Some(profile_row) = plain_row(&name, &value) {
                if seen.insert(normalize_field_value(&profile_row.value)) {
                    out.push(profile_row);
                }
            }
        }
    }

    if let Some(links) = answer.get("verifiedLinks").and_then(Value::as_array) {
        for link in links {
            if out.len() >= PROFILE_FIELDS_MAX {
                break;
            }
            let Some(url) = link.as_str().map(str::trim) else {
                continue;
            };
            push_link_row(&mut out, &mut seen, url, None);
        }
    }

    if let Some(sections) = answer.get("mutualLinkSections").and_then(Value::as_array) {
        for section in sections {
            if out.len() >= PROFILE_FIELDS_MAX {
                break;
            }
            let Some(links) = section.get("mutualLinks").and_then(Value::as_array) else {
                continue;
            };
            for link in links {
                if out.len() >= PROFILE_FIELDS_MAX {
                    break;
                }
                let Some(url) = link.get("url").and_then(Value::as_str).map(str::trim) else {
                    continue;
                };
                let description = link.get("description").and_then(Value::as_str);
                push_link_row(&mut out, &mut seen, url, description);
            }
        }
    }

    out
}

fn push_link_row(
    out: &mut Vec<ProfileRow>,
    seen: &mut HashSet<String>,
    url: &str,
    description: Option<&str>,
) {
    if !super::link_allowed(url) {
        return;
    }
    let normalized = normalize_field_value(url);
    if seen.contains(&normalized) {
        return;
    }
    let label = link_label(url, description);
    if let Some(row) = plain_row(&label, url) {
        seen.insert(normalized);
        seen.insert(normalize_field_value(&row.value));
        out.push(row);
    }
}

fn normalize_field_value(value: &str) -> String {
    let trimmed = value.trim().trim_end_matches('/');
    if let Ok(parsed) = url::Url::parse(trimmed) {
        if let Some(host) = parsed.host_str() {
            let mut normalized = format!(
                "{}://{}",
                parsed.scheme().to_ascii_lowercase(),
                host.to_ascii_lowercase()
            );
            if let Some(port) = parsed.port() {
                normalized.push(':');
                normalized.push_str(&port.to_string());
            }
            normalized.push_str(parsed.path().trim_end_matches('/'));
            if let Some(query) = parsed.query() {
                normalized.push('?');
                normalized.push_str(query);
            }
            if let Some(fragment) = parsed.fragment() {
                normalized.push('#');
                normalized.push_str(fragment);
            }
            return normalized;
        }
    }
    trimmed.to_ascii_lowercase()
}

fn link_label(url: &str, description: Option<&str>) -> String {
    if let Some(desc) = description {
        let trimmed = crate::html::plain_text(desc);
        let trimmed = trimmed.trim();
        if !trimmed.is_empty() {
            return trimmed.to_owned();
        }
    }
    if let Ok(parsed) = url::Url::parse(url) {
        if let Some(host) = parsed.host_str() {
            if host.eq_ignore_ascii_case("skeb.jp") {
                return "Skeb".to_owned();
            }
            return host.to_owned();
        }
    }
    "Link".to_owned()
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

#[cfg(test)]
pub(crate) mod test_hook {
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex, PoisonError};

    use serde_json::Value;

    use super::UserNotesOutcome;

    #[derive(Clone)]
    pub(crate) enum ScriptedNotes {
        Page(Vec<Value>),
        Failed,
    }

    type RequestKey = (String, String, String);

    static RESPONSES: LazyLock<Mutex<HashMap<RequestKey, ScriptedNotes>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    static REQUESTS: LazyLock<Mutex<Vec<RequestKey>>> = LazyLock::new(|| Mutex::new(Vec::new()));

    pub(crate) fn install(
        origin: &str,
        user_id: &str,
        until_id: Option<&str>,
        response: ScriptedNotes,
    ) {
        let key = (
            origin.to_owned(),
            user_id.to_owned(),
            until_id.unwrap_or_default().to_owned(),
        );
        RESPONSES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, response);
    }

    pub(crate) fn requests(origin: &str, user_id: &str) -> Vec<Option<String>> {
        REQUESTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(entry_origin, entry_user, _)| entry_origin == origin && entry_user == user_id)
            .map(|(_, _, until)| (!until.is_empty()).then(|| until.clone()))
            .collect()
    }

    pub(super) fn user_notes(
        origin: &str,
        user_id: &str,
        until_id: Option<&str>,
    ) -> Option<UserNotesOutcome> {
        let key = (
            origin.to_owned(),
            user_id.to_owned(),
            until_id.unwrap_or_default().to_owned(),
        );
        REQUESTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(key.clone());
        let scripted = RESPONSES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .cloned()?;
        Some(match scripted {
            ScriptedNotes::Page(notes) => UserNotesOutcome::Notes(notes),
            ScriptedNotes::Failed => UserNotesOutcome::Failed,
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn shown_fields_includes_verified_and_mutual_links_with_dedup() {
        let answer = json!({
            "fields": [
                { "name": "FANBOX", "value": "https://example.test/fanbox/" }
            ],
            "verifiedLinks": [
                "https://EXAMPLE.TEST/fanbox",
                "https://skeb.jp/@artist",
                "https://portfolio.example.test",
                "javascript:alert(1)"
            ],
            "mutualLinkSections": [
                {
                    "title": "Links",
                    "mutualLinks": [
                        { "url": "https://skeb.jp/@artist/", "description": "Duplicate Skeb" },
                        { "url": "https://pixiv.example.test/users/1", "description": "  pixiv  " },
                        { "url": "https://skeb.jp/@other", "description": "   " },
                        { "url": "https://other.example.test/page" },
                        { "url": "data:text/html,bad", "description": "Bad" }
                    ]
                }
            ]
        });

        let rows = shown_fields(&answer);
        assert_eq!(
            rows,
            vec![
                ProfileRow {
                    name: "FANBOX".to_owned(),
                    value: "https://example.test/fanbox/".to_owned(),
                },
                ProfileRow {
                    name: "Skeb".to_owned(),
                    value: "https://skeb.jp/@artist".to_owned(),
                },
                ProfileRow {
                    name: "portfolio.example.test".to_owned(),
                    value: "https://portfolio.example.test".to_owned(),
                },
                ProfileRow {
                    name: "pixiv".to_owned(),
                    value: "https://pixiv.example.test/users/1".to_owned(),
                },
                ProfileRow {
                    name: "Skeb".to_owned(),
                    value: "https://skeb.jp/@other".to_owned(),
                },
                ProfileRow {
                    name: "other.example.test".to_owned(),
                    value: "https://other.example.test/page".to_owned(),
                },
            ]
        );
    }

    #[test]
    fn shown_fields_respects_max_cap_across_sources() {
        let answer = json!({
            "fields": [
                { "name": "1", "value": "https://one.example.test" },
                { "name": "2", "value": "https://two.example.test" }
            ],
            "verifiedLinks": [
                "https://three.example.test",
                "https://four.example.test",
                "https://five.example.test"
            ],
            "mutualLinkSections": [
                {
                    "mutualLinks": [
                        { "url": "https://six.example.test", "description": "Six" },
                        { "url": "https://seven.example.test", "description": "Seven" },
                        { "url": "https://eight.example.test", "description": "Eight" }
                    ]
                }
            ]
        });

        let rows = shown_fields(&answer);
        assert_eq!(rows.len(), PROFILE_FIELDS_MAX);
    }

    #[test]
    fn parse_skeb_profile_url_validates_screen_name() {
        assert_eq!(
            parse_skeb_profile_url(&json!({ "screenName": "artist_01-jp" })).as_deref(),
            Some("https://skeb.jp/@artist_01-jp")
        );
        assert_eq!(parse_skeb_profile_url(&json!({ "screenName": "" })), None);
        assert_eq!(
            parse_skeb_profile_url(&json!({ "screenName": "bad/name" })),
            None
        );
        assert_eq!(
            parse_skeb_profile_url(&json!({ "screenName": "a".repeat(65) })),
            None
        );
        assert_eq!(parse_skeb_profile_url(&json!({})), None);
    }
}
