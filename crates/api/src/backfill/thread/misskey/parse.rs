//! Pure parsing and mapping of Misskey's `notes/*` API payloads.
//!
//! Kept separate from the HTTP calls so the note shape, visibility mapping and attachment
//! conversion are unit-testable without a peer.

use std::fmt::Write as _;

use serde_json::Value;

use super::super::parse;

const PUBLIC: &str = "https://www.w3.org/ns/activitystreams#Public";

/// The origin and note id of a Misskey-shaped note URI (`https://host/notes/<id>`).
pub(crate) fn note_route(uri: &str) -> Option<(String, String)> {
    let url = url::Url::parse(uri).ok()?;
    let segments: Vec<&str> = url
        .path_segments()?
        .filter(|segment| !segment.is_empty())
        .collect();
    if segments.len() != 2 || segments.first().copied() != Some("notes") {
        return None;
    }
    Some((url.origin().ascii_serialization(), segments[1].to_owned()))
}

/// The note array a `notes/children` or `notes/conversation` answer carries.
pub(crate) fn children_notes(answer: &Value) -> Vec<Value> {
    match answer {
        Value::Array(notes) => notes.clone(),
        Value::Object(_) => answer
            .get("notes")
            .or_else(|| answer.get("items"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// The canonical note URI: the API's `uri` when present, else the origin's `/notes/<id>`.
pub(crate) fn note_uri(note: &Value, origin: &str) -> Option<String> {
    if let Some(uri) = note.get("uri").and_then(Value::as_str) {
        if parse::validated_url(uri).is_some() {
            return Some(uri.to_owned());
        }
    }
    let id = note.get("id").and_then(Value::as_str)?;
    note_uri_for_id(id, origin)
}

/// The canonical note URI for one Misskey note id on `origin`.
pub(crate) fn note_uri_for_id(id: &str, origin: &str) -> Option<String> {
    let candidate = format!("{}/notes/{id}", origin.trim_end_matches('/'));
    parse::validated_url(&candidate).map(|_| candidate)
}

/// The parent URI a Misskey API note replies to, from its expanded `reply` or `replyId`.
pub(crate) fn reply_parent_uri(note: &Value, origin: &str) -> Option<String> {
    let reply = note.get("reply").filter(|value| value.is_object());
    if let Some(uri) = reply.and_then(|reply| note_uri(reply, origin)) {
        return Some(uri);
    }
    let id = note.get("replyId").and_then(Value::as_str)?;
    note_uri_for_id(id, origin)
}

/// The actor URI of a Misskey API note's author, when the response names one we can build.
fn actor_uri(note: &Value, origin: &str) -> Option<String> {
    let user = note.get("user");
    if let Some(uri) = user
        .and_then(|user| user.get("uri"))
        .and_then(Value::as_str)
    {
        if parse::validated_url(uri).is_some() {
            return Some(uri.to_owned());
        }
    }
    let remote_host = user
        .and_then(|user| user.get("host"))
        .and_then(Value::as_str);
    if remote_host.is_some_and(|host| !host.is_empty()) {
        return None;
    }
    let user_id = user
        .and_then(|user| user.get("id"))
        .and_then(Value::as_str)
        .or_else(|| note.get("userId").and_then(Value::as_str))?;
    let candidate = format!("{}/users/{user_id}", origin.trim_end_matches('/'));
    parse::validated_url(&candidate).map(|_| candidate)
}

/// Whether a Misskey API file object marks itself sensitive via flag or URL query param.
pub(crate) fn file_is_sensitive(file: &Value) -> bool {
    if file.get("isSensitive").and_then(Value::as_bool) == Some(true)
        || file.get("sensitive").and_then(Value::as_bool) == Some(true)
    {
        return true;
    }
    file.get("url")
        .and_then(Value::as_str)
        .is_some_and(crate::activitypub::url_has_sensitive_param)
}

/// Formats plain text into Mastodon-safe `<p>` HTML with `<br />` line breaks,
/// auto-linked URLs, mentions and hashtags.
/// Formats plain text with the note origin's host, so bare `@user` mentions get a full
/// origin URL and become clickable through the same rewrite as canonical AP content.
pub(crate) fn format_plain_text_html_for_origin(text: &str, origin_host: Option<&str>) -> String {
    let normalized = text.replace("\r\n", "\n").replace('\r', "\n");
    if normalized.is_empty() {
        return String::new();
    }
    let mut paragraphs = Vec::new();
    for para in normalized.split("\n\n") {
        let mut lines = Vec::new();
        for line in para.split('\n') {
            lines.push(linkify_escaped_line(line, origin_host));
        }
        paragraphs.push(format!("<p>{}</p>", lines.join("<br />")));
    }
    paragraphs.join("")
}

fn is_boundary_before(line: &str, idx: usize) -> bool {
    line[..idx]
        .chars()
        .next_back()
        .is_none_or(|ch| !(ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.' | '@' | '/')))
}

fn mention_link(rest: &str, origin_host: Option<&str>) -> Option<(usize, String)> {
    let bytes = rest.as_bytes();
    if bytes.first() != Some(&b'@') {
        return None;
    }
    let mut end = 1usize;
    while end < bytes.len()
        && (bytes[end].is_ascii_alphanumeric() || matches!(bytes[end], b'_' | b'-' | b'.'))
    {
        end += 1;
    }
    if end == 1 {
        return None;
    }
    let user = &rest[1..end];
    let mut host: Option<&str> = None;
    if bytes.get(end) == Some(&b'@') {
        let host_start = end + 1;
        let mut host_end = host_start;
        while host_end < bytes.len()
            && (bytes[host_end].is_ascii_alphanumeric() || matches!(bytes[host_end], b'.' | b'-'))
        {
            host_end += 1;
        }
        if host_end == host_start {
            return None;
        }
        let parsed = &rest[host_start..host_end];
        if !parsed.contains('.') {
            return None;
        }
        host = Some(parsed);
        end = host_end;
    }
    let host = host.or(origin_host)?.trim_matches('/');
    if host.is_empty() {
        return None;
    }
    let display = &rest[..end];
    let href = format!("https://{host}/@{user}");
    Some((
        end,
        format!(
            r#"<a class="mention" href="{}">{}</a>"#,
            crate::html::escape_text(&href),
            crate::html::escape_text(display)
        ),
    ))
}

fn hashtag_link(rest: &str, origin_host: Option<&str>) -> Option<(usize, String)> {
    let bytes = rest.as_bytes();
    if bytes.first() != Some(&b'#') {
        return None;
    }
    let mut end = 1usize;
    while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
        end += 1;
    }
    if end == 1 {
        return None;
    }
    let tag = &rest[1..end];
    let host = origin_host?.trim_matches('/');
    if host.is_empty() {
        return None;
    }
    let display = &rest[..end];
    let href = format!("https://{host}/tags/{tag}");
    Some((
        end,
        format!(
            r#"<a class="hashtag" href="{}">{}</a>"#,
            crate::html::escape_text(&href),
            crate::html::escape_text(display)
        ),
    ))
}

fn linkify_escaped_line(line: &str, origin_host: Option<&str>) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while !rest.is_empty() {
        let mut marker: Option<(usize, u8)> = None;
        for (idx, ch) in rest.char_indices() {
            if rest[idx..].starts_with("https://") {
                marker = Some((idx, b'u'));
                break;
            }
            if rest[idx..].starts_with("http://") {
                marker = Some((idx, b'u'));
                break;
            }
            if ch == '@'
                && is_boundary_before(rest, idx)
                && mention_link(&rest[idx..], origin_host).is_some()
            {
                marker = Some((idx, b'm'));
                break;
            }
            if ch == '#'
                && is_boundary_before(rest, idx)
                && hashtag_link(&rest[idx..], origin_host).is_some()
            {
                marker = Some((idx, b'h'));
                break;
            }
        }
        let Some((idx, kind)) = marker else {
            out.push_str(&crate::html::escape_text(rest));
            break;
        };
        out.push_str(&crate::html::escape_text(&rest[..idx]));
        let tail = &rest[idx..];
        match kind {
            b'u' => {
                let raw_end = tail
                    .find(|ch: char| ch.is_whitespace() || matches!(ch, '<' | '>' | '"' | '\''))
                    .unwrap_or(tail.len());
                let raw_url = &tail[..raw_end];
                let trimmed_url = raw_url.trim_end_matches(|ch: char| {
                    matches!(ch, '.' | ',' | ';' | ':' | '!' | '?' | ')' | ']' | '}')
                });
                if trimmed_url == "http://" || trimmed_url == "https://" {
                    out.push_str(&crate::html::escape_text(raw_url));
                } else {
                    let escaped_url = crate::html::escape_text(trimmed_url);
                    let _ = write!(
                        out,
                        r#"<a href="{escaped_url}" target="_blank" rel="nofollow noopener noreferrer">{escaped_url}</a>"#
                    );
                    out.push_str(&crate::html::escape_text(&raw_url[trimmed_url.len()..]));
                }
                rest = &tail[raw_end..];
            }
            b'm' => {
                let (consumed, anchor) = mention_link(tail, origin_host).expect("checked");
                out.push_str(&anchor);
                rest = &tail[consumed..];
            }
            _ => {
                let (consumed, anchor) = hashtag_link(tail, origin_host).expect("checked");
                out.push_str(&anchor);
                rest = &tail[consumed..];
            }
        }
    }
    out
}

/// Maps one Misskey API note to the minimal `ActivityPub` note shape the ingest path reads.
///
/// This is the fallback when the canonical `ActivityPub` note endpoint failed. It keeps
/// the text, content warning, author, parent link, public visibility and file attachments;
/// the canonical fetch is preferred because it also carries custom emoji, tags and polls.
pub(crate) fn note_document(note: &Value, origin: &str, parent_uri: Option<&str>) -> Option<Value> {
    if note.get("localOnly").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    let id = note_uri(note, origin)?;
    let actor = actor_uri(note, origin)?;
    let summary = note.get("cw").and_then(Value::as_str).unwrap_or_default();
    let origin_host = url::Url::parse(origin)
        .ok()
        .and_then(|url| url.host_str().map(str::to_ascii_lowercase));
    let content = match note.get("content").and_then(Value::as_str) {
        Some(content) => content.to_owned(),
        None => format_plain_text_html_for_origin(
            note.get("text").and_then(Value::as_str).unwrap_or_default(),
            origin_host.as_deref(),
        ),
    };
    let files = note.get("files").and_then(Value::as_array);
    let has_body =
        !content.is_empty() || !summary.is_empty() || files.is_some_and(|files| !files.is_empty());
    let renote = note.get("renoteId").is_some_and(|value| !value.is_null());
    if renote && !has_body {
        return None;
    }
    let all_files_sensitive =
        files.is_some_and(|files| !files.is_empty() && files.iter().all(file_is_sensitive));
    let sensitive = note
        .get("isSensitive")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || !summary.is_empty()
        || all_files_sensitive;
    let attachments: Vec<Value> = files.map_or_else(Vec::new, |files| {
        files.iter().filter_map(attachment_of).collect()
    });
    let (to, cc) = audience(note, &actor);
    let mut document = serde_json::json!({
        "id": id,
        "type": "Note",
        "attributedTo": actor,
        "content": content,
        "published": note.get("createdAt").and_then(Value::as_str),
        "inReplyTo": parent_uri,
        "sensitive": sensitive,
        "summary": summary,
        "to": to,
        "cc": cc,
    });
    if !attachments.is_empty() {
        if let Some(map) = document.as_object_mut() {
            map.insert("attachment".to_owned(), Value::Array(attachments));
        }
    }
    if renote {
        if let Some(quote) = quote_target(note, origin) {
            if let Some(map) = document.as_object_mut() {
                map.insert("quoteUrl".to_owned(), Value::String(quote));
            }
        }
    }
    preserve_emojis(note, &mut document);
    preserve_mentions(note, origin_host.as_deref(), &mut document);
    preserve_language(note, &mut document);
    Some(document)
}

/// Carries the API note's mentioned user ids into ActivityPub `Mention` tags so the
/// ordinary ingest path records `status_mention` rows even when the canonical AP note
/// could not be fetched.
fn preserve_mentions(note: &Value, origin_host: Option<&str>, document: &mut Value) {
    let Some(host) = origin_host else {
        return;
    };
    let Some(ids) = note.get("mentions").and_then(Value::as_array) else {
        return;
    };
    let mut tags = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for id in ids {
        let Some(id) = id.as_str().filter(|id| !id.is_empty()) else {
            continue;
        };
        if !seen.insert(id) {
            continue;
        }
        tags.push(serde_json::json!({
            "type": "Mention",
            "href": format!("https://{host}/users/{id}"),
        }));
    }
    if !tags.is_empty() {
        if let Some(map) = document.as_object_mut() {
            map.insert("tag".to_owned(), Value::Array(tags));
        }
    }
}

/// Copies the API note's shortcode-to-URL emoji map onto the mapped document, where the
/// ingest path reads it as a Misskey emoji map.
fn preserve_emojis(note: &Value, document: &mut Value) {
    if let Some(emojis) = note.get("emojis").filter(|value| value.is_object()) {
        if let Some(map) = document.as_object_mut() {
            map.insert("emojis".to_owned(), emojis.clone());
        }
    }
}

/// Copies a valid `language` or `lang` tag from the API note onto the mapped document,
/// where the ActivityPub ingest path reads it as the status language.
fn preserve_language(note: &Value, document: &mut Value) {
    let tag = ["language", "lang"].into_iter().find_map(|key| {
        note.get(key)
            .and_then(Value::as_str)
            .and_then(nodus_server_store::statuses::normalize_language)
    });
    if let Some(tag) = tag {
        if let Some(map) = document.as_object_mut() {
            map.insert("language".to_owned(), Value::String(tag));
        }
    }
}

/// The quoted note a Misskey API renote names, from its expanded object or derived from the
/// local id. A pure renote never reaches here; a quote renote with a body does.
fn quote_target(note: &Value, origin: &str) -> Option<String> {
    let renote = note.get("renote").filter(|value| value.is_object());
    let raw = renote
        .and_then(|value| {
            value
                .get("uri")
                .and_then(Value::as_str)
                .or_else(|| value.get("url").and_then(Value::as_str))
                .or_else(|| value.get("id").and_then(Value::as_str))
        })
        .or_else(|| note.get("renoteId").and_then(Value::as_str))?;
    if raw.starts_with("http://") || raw.starts_with("https://") {
        return Some(raw.to_owned());
    }
    Some(format!("{}/notes/{raw}", origin.trim_end_matches('/')))
}

fn audience(note: &Value, actor: &str) -> (Vec<String>, Vec<String>) {
    match note
        .get("visibility")
        .and_then(Value::as_str)
        .unwrap_or("public")
    {
        "public" => (vec![PUBLIC.to_owned()], Vec::new()),
        "home" => (Vec::new(), vec![PUBLIC.to_owned()]),
        "followers" => (vec![format!("{actor}/followers")], Vec::new()),
        _ => (Vec::new(), Vec::new()),
    }
}

fn attachment_of(file: &Value) -> Option<Value> {
    let url = file.get("url").and_then(Value::as_str)?;
    parse::validated_url(url)?;
    let mime = file
        .get("mimeType")
        .and_then(Value::as_str)
        .or_else(|| file.get("type").and_then(Value::as_str))
        .unwrap_or("application/octet-stream");
    let kind = if mime.starts_with("image/") {
        "Image"
    } else if mime.starts_with("video/") {
        "Video"
    } else if mime.starts_with("audio/") {
        "Audio"
    } else {
        "Document"
    };
    let name = file
        .get("comment")
        .and_then(Value::as_str)
        .or_else(|| file.get("name").and_then(Value::as_str))
        .unwrap_or_default();
    let mut attachment = serde_json::json!({
        "type": kind,
        "url": url,
        "mediaType": mime,
        "name": name,
    });
    if file_is_sensitive(file) {
        if let Some(map) = attachment.as_object_mut() {
            map.insert("sensitive".to_owned(), Value::Bool(true));
        }
    }
    if let Some(blurhash) = file.get("blurhash").and_then(Value::as_str) {
        if let Some(map) = attachment.as_object_mut() {
            map.insert("blurhash".to_owned(), Value::String(blurhash.to_owned()));
        }
    }
    if let Some(properties) = file.get("properties") {
        if let Some(map) = attachment.as_object_mut() {
            if let Some(width) = properties.get("width").and_then(Value::as_u64) {
                map.insert("width".to_owned(), Value::from(width));
            }
            if let Some(height) = properties.get("height").and_then(Value::as_u64) {
                map.insert("height".to_owned(), Value::from(height));
            }
        }
    }
    Some(attachment)
}
