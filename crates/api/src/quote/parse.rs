//! Pure quote-URI extraction from a raw `ActivityPub` note document.

use serde_json::Value;

const QUOTE_FIELDS: [&str; 4] = ["quoteUrl", "_misskey_quote", "quoteUri", "quote"];

/// The quoted note URI a raw `ActivityPub` note names, validated to a note-shaped public
/// URL and never the note itself.
///
/// The peer's fields are tried in a fixed order; a malformed value in one field does not
/// mask a valid value in another, and the first valid note URI wins. The returned string
/// is the parsed URL's canonical spelling.
pub(crate) fn quote_uri(note: &Value) -> Option<String> {
    let note_uri = note.get("id").and_then(Value::as_str);
    let fields = note.as_object()?;
    for field in QUOTE_FIELDS {
        let Some(value) = fields.get(field) else {
            continue;
        };
        for raw in candidates(value).into_iter().flatten() {
            if let Some(uri) = validated(raw, note_uri) {
                return Some(uri);
            }
        }
    }
    None
}

fn candidates(value: &Value) -> [Option<&str>; 2] {
    match value {
        Value::String(raw) => [Some(raw.as_str()), None],
        Value::Object(_) => [
            value.get("id").and_then(Value::as_str),
            value.get("url").and_then(Value::as_str),
        ],
        _ => [None, None],
    }
}

fn validated(raw: &str, note_uri: Option<&str>) -> Option<String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    let url = crate::activitypub::validate_remote_url(raw).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || url.fragment().is_some()
        || !looks_like_note_uri(&url)
    {
        return None;
    }
    if note_uri.is_some_and(|note| note == raw || note == url.as_str()) {
        return None;
    }
    if let Some(note) = note_uri.and_then(|note| url::Url::parse(note).ok()) {
        if note == url {
            return None;
        }
    }
    Some(url.to_string())
}

/// A path shaped like an `ActivityPub` note rather than a profile, collection or activity.
///
/// The segment before the last one names the kind: `.../notes/<id>`,
/// `.../users/<name>/statuses/<id>`, `.../notice/<id>`, `.../objects/<id>` and common
/// video paths all qualify. A profile (`/users/alice`) or an activity wrapper
/// (`/notes/1/activity`) does not.
fn looks_like_note_uri(url: &url::Url) -> bool {
    let segments: Vec<&str> = url
        .path_segments()
        .into_iter()
        .flatten()
        .filter(|segment| !segment.is_empty())
        .collect();
    if segments.len() < 2 {
        return false;
    }
    let Some(kind) = segments.get(segments.len() - 2) else {
        return false;
    };
    matches!(
        kind.to_ascii_lowercase().as_str(),
        "notes"
            | "note"
            | "statuses"
            | "status"
            | "notice"
            | "notices"
            | "posts"
            | "post"
            | "objects"
            | "p"
            | "videos"
            | "watch"
            | "w"
    )
}
