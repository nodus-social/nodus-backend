//! Custom emoji carried by remote accounts and statuses.
//!
//! A peer publishes custom emoji as `ActivityPub` `Emoji` tags (`tag` entries with a
//! `name` and an `icon` URL) or, on Misskey's API, as a shortcode-to-URL map. Either
//! shape names something a remote server controls, so every entry is sanitised here
//! before it reaches storage or a response: the shortcode is trimmed and capped, the
//! URL must be an `http`/`https` image link without credentials, duplicates keep the
//! first entry and the list is bounded.

use std::collections::HashSet;

use serde_json::{json, Value};

use crate::state::InstanceConfig;

/// The most custom emoji one account or status may carry.
pub(crate) const CUSTOM_EMOJI_MAX_COUNT: usize = 100;

/// Characters a shortcode may hold after the surrounding colons are stripped.
pub(crate) const CUSTOM_EMOJI_SHORTCODE_MAX_CHARS: usize = 64;

/// The longest emoji URL kept, in bytes.
pub(crate) const CUSTOM_EMOJI_URL_MAX_BYTES: usize = 2048;

/// One sanitised custom emoji, without the surrounding colons.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CustomEmoji {
    pub shortcode: String,
    pub url: String,
}

impl CustomEmoji {
    /// A shortcode and URL pair after both have passed validation.
    fn sanitized(shortcode: &str, url: &str) -> Option<Self> {
        Some(Self {
            shortcode: sanitize_shortcode(shortcode)?,
            url: sanitize_url(url)?,
        })
    }
}

/// Sanitises `(shortcode, url)` pairs, preserving order, keeping the first duplicate and
/// stopping at [`CUSTOM_EMOJI_MAX_COUNT`].
pub(crate) fn from_pairs<I, S, T>(pairs: I) -> Vec<CustomEmoji>
where
    I: IntoIterator<Item = (S, T)>,
    S: AsRef<str>,
    T: AsRef<str>,
{
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for (shortcode, url) in pairs {
        if out.len() >= CUSTOM_EMOJI_MAX_COUNT {
            break;
        }
        let Some(emoji) = CustomEmoji::sanitized(shortcode.as_ref(), url.as_ref()) else {
            continue;
        };
        if seen.insert(emoji.shortcode.clone()) {
            out.push(emoji);
        }
    }
    out
}

/// The `Emoji` entries of an `ActivityPub` `tag` value.
///
/// Mastodon and Misskey both publish `tag` as an array; a single tag object is accepted
/// as well because the SDK's collection readers treat both shapes the same.
pub(crate) fn from_tags(tags: Option<&Value>) -> Vec<CustomEmoji> {
    let items: &[Value] = match tags {
        Some(Value::Array(items)) => items,
        Some(item @ Value::Object(_)) => std::slice::from_ref(item),
        _ => return Vec::new(),
    };
    from_pairs(items.iter().filter_map(|item| {
        if item.get("type").and_then(Value::as_str) != Some("Emoji") {
            return None;
        }
        let name = item.get("name").and_then(Value::as_str)?;
        let url = image_url(item.get("icon")?)?;
        Some((name, url))
    }))
}

/// The shortcode map Misskey's `users/show` returns in `emojis`.
pub(crate) fn from_misskey_map(emojis: Option<&Value>) -> Vec<CustomEmoji> {
    let Some(map) = emojis.and_then(Value::as_object) else {
        return Vec::new();
    };
    from_pairs(
        map.iter()
            .filter_map(|(shortcode, value)| Some((shortcode.as_str(), image_url(value)?))),
    )
}

/// Merges two already-sanitised lists, keeping the first shortcode and the cap.
pub(crate) fn merge(first: &[CustomEmoji], second: &[CustomEmoji]) -> Vec<CustomEmoji> {
    let mut out = Vec::with_capacity(first.len() + second.len());
    let mut seen = HashSet::new();
    for emoji in first.iter().chain(second) {
        if out.len() >= CUSTOM_EMOJI_MAX_COUNT {
            break;
        }
        if seen.insert(emoji.shortcode.clone()) {
            out.push(emoji.clone());
        }
    }
    out
}

/// The JSONB shape stored in `account.emojis`: shortcode and URL only, because the
/// client-specific fields are added when a DTO is rendered.
pub(crate) fn stored(emojis: &[CustomEmoji]) -> Value {
    Value::Array(
        emojis
            .iter()
            .map(|emoji| json!({ "shortcode": emoji.shortcode, "url": emoji.url }))
            .collect(),
    )
}

/// The stored `account.emojis` array rendered in Mastodon's emoji shape, with each
/// shortcode qualified by the server that hosts it (`:name@host:` is the wire standard
/// everywhere in Nodus; an emoji that already names a host keeps it).
pub(crate) fn dto_list(
    stored: &Value,
    host: Option<&str>,
    instance: &InstanceConfig,
) -> Vec<Value> {
    stored
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let shortcode = item.get("shortcode")?.as_str()?;
                    let url = item.get("url")?.as_str()?;
                    dto_entry(&qualified(shortcode, host), url, instance)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Qualifies a shortcode with the server that hosts it, unless it already carries one.
///
/// Misskey spells an emoji hosted on the note's own origin as `name@.`; resolving the
/// placeholder to the origin host makes it match the translated reaction key and the
/// status's own custom emoji list.
pub(crate) fn qualified(shortcode: &str, host: Option<&str>) -> String {
    let shortcode = shortcode.trim();
    let host = host.map(str::trim).filter(|host| !host.is_empty());
    if let Some((name, ".")) = shortcode.split_once('@') {
        if let Some(host) = host {
            return format!("{name}@{host}");
        }
    }
    if shortcode.contains('@') {
        return shortcode.to_owned();
    }
    match host {
        Some(host) => format!("{shortcode}@{host}"),
        None => shortcode.to_owned(),
    }
}

/// One emoji in the Mastodon wire shape shared by statuses and accounts.
///
/// A not-yet-federated remote emoji keeps its public `https` URL so the post renders as
/// emoji immediately; the web client rewrites external picture URLs through this origin's
/// allowlisted image proxy and background media federation replaces the URL with the local
/// `/media/{id}` copy. Unsafe schemes, credentials and plain HTTP are still dropped.
pub(crate) fn dto_entry(shortcode: &str, url: &str, instance: &InstanceConfig) -> Option<Value> {
    if !crate::federated_media::is_local_url(url, instance) {
        let parsed = url::Url::parse(url).ok()?;
        if parsed.scheme() != "https"
            || !parsed.username().is_empty()
            || parsed.password().is_some()
        {
            return None;
        }
    }
    Some(dto_entry_raw(shortcode, url))
}

/// One emoji in the Mastodon wire shape using the stored URL (for canonical storage
/// inside `link_preview` rows that are scrubbed at read time).
pub(crate) fn dto_entry_raw(shortcode: &str, url: &str) -> Value {
    json!({
        "shortcode": shortcode,
        "url": url,
        "static_url": url,
        "visible_in_picker": true,
    })
}

/// Strips surrounding colons, trims, caps and validates one shortcode.
fn sanitize_shortcode(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_matches(':');
    if trimmed.is_empty()
        || trimmed.chars().count() > CUSTOM_EMOJI_SHORTCODE_MAX_CHARS
        || !trimmed
            .chars()
            .all(|ch| ch.is_alphanumeric() || matches!(ch, '_' | '-'))
    {
        return None;
    }
    Some(trimmed.to_owned())
}

/// A URL a browser may load an emoji from: `http`/`https` (plain `http` only for a
/// configured insecure peer), no credentials, capped.
pub(crate) fn sanitize_url(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > CUSTOM_EMOJI_URL_MAX_BYTES {
        return None;
    }
    let parsed = url::Url::parse(trimmed).ok()?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return None;
    }
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    crate::remote::acceptable_url(trimmed).then(|| trimmed.to_owned())
}

/// The URL of an `icon`-like value, accepting a bare URL, an object with `url`/`href`/`id`,
/// or an array of either, matching the SDK's `link` lookup.
fn image_url(value: &Value) -> Option<String> {
    match value {
        Value::String(raw) => Some(raw.clone()),
        Value::Array(items) => items.iter().find_map(image_url),
        Value::Object(map) => ["url", "href", "id"]
            .iter()
            .find_map(|key| map.get(*key).and_then(image_url)),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
