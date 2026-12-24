//! Finding the one link a status previews, and saying what kind of link it is.
//!
//! The candidate order is the post's own reading order: links in the sanitised HTML
//! first, then bare URLs in plain text when the HTML carried none. Mentions, hashtags,
//! media attachments and links back into this instance are skipped; fediverse profile
//! and post links stay so they can become account or status cards instead of generic
//! web previews.

use std::collections::HashSet;

use url::Url;

use super::html_meta::{decode_entities, parse_attributes, starts_with_ci, URL_MAX_CHARS};

/// What a candidate link points at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LinkTarget {
    Account(AccountTarget),
    Status(StatusTarget),
    Web,
}

/// A fediverse profile link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AccountTarget {
    pub url: String,
    /// The username when the path names one (`/@user`, `/users/<name>`).
    pub username: Option<String>,
    /// The host the account belongs to, which differs from the URL host on an
    /// `@user@host` path served by another instance.
    pub host: String,
    /// True for `/@user` shapes that WebFinger resolves; `/users/<name>` is fetched as
    /// an actor document.
    pub via_handle: bool,
}

/// A fediverse post/status link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StatusTarget {
    pub url: String,
    pub host: String,
}

/// A candidate URL with its classification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClassifiedLink {
    pub url: String,
    pub host: String,
    pub target: LinkTarget,
}

/// Extracts the first meaningful external link from a status body.
///
/// `local_domain` is this instance's domain: ordinary links back into it are skipped,
/// while links to a local profile or post are kept so they can paint an account or
/// status card.
pub(crate) fn extract_candidate(
    content_html: &str,
    content: &str,
    local_domain: &str,
    excluded_urls: &[String],
) -> Option<ClassifiedLink> {
    let excluded: HashSet<String> = excluded_urls
        .iter()
        .filter_map(|raw| normalise_url(raw))
        .collect();
    let mut seen = HashSet::new();
    let mut candidates = Vec::new();
    scan_html(content_html, &mut candidates);
    if candidates.is_empty() && !content.trim().is_empty() {
        for raw in bare_urls(&decode_entities(content)) {
            candidates.push(RawCandidate {
                raw,
                skip_hashtag_path: true,
            });
        }
    }
    for candidate in candidates {
        if let Some(link) = accept(&candidate, local_domain, &excluded, &mut seen) {
            return Some(link);
        }
    }
    None
}

struct RawCandidate {
    raw: String,
    skip_hashtag_path: bool,
}

fn scan_html(html: &str, out: &mut Vec<RawCandidate>) {
    let chars: Vec<char> = html.chars().collect();
    let mut index = 0;
    while index < chars.len() {
        if chars[index] != '<' {
            let start = index;
            while index < chars.len() && chars[index] != '<' {
                index += 1;
            }
            let text: String = chars[start..index].iter().collect();
            for raw in bare_urls(&decode_entities(&text)) {
                out.push(RawCandidate {
                    raw,
                    skip_hashtag_path: true,
                });
            }
            continue;
        }
        if starts_with_ci(&chars, index, "<!--") {
            skip_until(&chars, &mut index, "-->");
            continue;
        }
        if chars
            .get(index + 1)
            .is_some_and(|ch| matches!(ch, '!' | '?'))
            || chars.get(index + 1) == Some(&'/')
        {
            skip_tag(&chars, &mut index);
            continue;
        }
        let mut cursor = index + 1;
        while cursor < chars.len()
            && (chars[cursor].is_ascii_alphanumeric() || matches!(chars[cursor], '-' | ':' | '_'))
        {
            cursor += 1;
        }
        let name: String = chars[index + 1..cursor]
            .iter()
            .collect::<String>()
            .to_ascii_lowercase();
        index = cursor;
        let attrs = parse_attributes(&chars, &mut index);
        match name.as_str() {
            "a" => {
                let Some(href) = super::html_meta::attribute(&attrs, "href") else {
                    continue;
                };
                let classes = super::html_meta::attribute(&attrs, "class").unwrap_or_default();
                if is_mention_or_hashtag(classes) {
                    continue;
                }
                out.push(RawCandidate {
                    raw: href.trim().to_owned(),
                    skip_hashtag_path: true,
                });
            }
            "script" | "style" | "noscript" => {
                let close = format!("</{name}");
                skip_element(&chars, &mut index, &close);
            }
            _ => {}
        }
    }
}

fn is_mention_or_hashtag(classes: &str) -> bool {
    classes
        .split_whitespace()
        .any(|class| matches!(class.to_ascii_lowercase().as_str(), "mention" | "hashtag"))
}

fn bare_urls(text: &str) -> Vec<String> {
    let mut urls = Vec::new();
    let bytes = text.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let rest = &text[index..];
        let lower = rest.get(..8).unwrap_or(rest).to_ascii_lowercase();
        let prefix = if lower.starts_with("https://") {
            Some(8)
        } else if lower.starts_with("http://") {
            Some(7)
        } else {
            None
        };
        if let Some(length) = prefix {
            let start = index;
            let mut end = index + length;
            while end < bytes.len() {
                let Some(ch) = rest[end - start..].chars().next() else {
                    break;
                };
                if ch.is_whitespace() || matches!(ch, '<' | '>' | '"' | '\'' | '`') {
                    break;
                }
                end += ch.len_utf8();
            }
            let candidate = trim_trailing_punctuation(&text[start..end]).to_owned();
            if !candidate.is_empty() {
                urls.push(candidate);
            }
            index = end.max(index + 1);
        } else {
            let Some(ch) = rest.chars().next() else {
                break;
            };
            index += ch.len_utf8();
        }
    }
    urls
}

fn trim_trailing_punctuation(raw: &str) -> &str {
    let mut candidate = raw.trim();
    loop {
        let Some(last) = candidate.chars().last() else {
            return candidate;
        };
        let strip = match last {
            '.' | ',' | ';' | ':' | '!' | '?' | '"' | '\'' | '>' => true,
            ')' => candidate.matches('(').count() < candidate.matches(')').count(),
            ']' => candidate.matches('[').count() < candidate.matches(']').count(),
            '}' => candidate.matches('{').count() < candidate.matches('}').count(),
            _ => false,
        };
        if !strip {
            return candidate;
        }
        let new_len = candidate.len() - last.len_utf8();
        candidate = &candidate[..new_len];
    }
}

fn accept(
    candidate: &RawCandidate,
    local_domain: &str,
    excluded: &HashSet<String>,
    seen: &mut HashSet<String>,
) -> Option<ClassifiedLink> {
    let url = normalise_url(&candidate.raw)?;
    if excluded.contains(&url) || !seen.insert(url.clone()) {
        return None;
    }
    let parsed = Url::parse(&url).ok()?;
    if candidate.skip_hashtag_path && is_hashtag_path(&parsed) {
        return None;
    }
    let host = parsed.host_str()?.to_ascii_lowercase();
    let target = classify_parsed(&parsed, &host);
    if host == local_domain.to_ascii_lowercase() && matches!(target, LinkTarget::Web) {
        return None;
    }
    Some(ClassifiedLink { url, host, target })
}

fn normalise_url(raw: &str) -> Option<String> {
    let trimmed = trim_trailing_punctuation(raw.trim());
    if trimmed.len() > URL_MAX_CHARS {
        return None;
    }
    let lower = trimmed.get(..8).unwrap_or(trimmed).to_ascii_lowercase();
    if !lower.starts_with("http://") && !lower.starts_with("https://") {
        return None;
    }
    let mut parsed = Url::parse(trimmed).ok()?;
    if !matches!(parsed.scheme(), "http" | "https")
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.host_str().is_none()
    {
        return None;
    }
    parsed.set_fragment(None);
    Some(parsed.to_string())
}

fn is_hashtag_path(parsed: &Url) -> bool {
    parsed
        .path_segments()
        .and_then(|mut segments| segments.next())
        .is_some_and(|segment| matches!(segment.to_ascii_lowercase().as_str(), "tag" | "tags"))
}

/// Classifies an absolute URL. `None` when it is not an http(s) URL.
#[cfg(test)]
pub(crate) fn classify(url: &str) -> Option<LinkTarget> {
    let parsed = Url::parse(url).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    let host = parsed.host_str()?.to_ascii_lowercase();
    Some(classify_parsed(&parsed, &host))
}

fn classify_parsed(parsed: &Url, host: &str) -> LinkTarget {
    let segments: Vec<&str> = parsed
        .path_segments()
        .into_iter()
        .flatten()
        .filter(|segment| !segment.is_empty())
        .collect();
    if looks_like_status_path(&segments) {
        return LinkTarget::Status(StatusTarget {
            url: parsed.to_string(),
            host: host.to_owned(),
        });
    }
    if segments.len() == 1 {
        if let Some(rest) = segments[0].strip_prefix('@') {
            let (username, identity_host) = match rest.split_once('@') {
                Some((user, identity_host)) if !identity_host.is_empty() => {
                    (user.to_owned(), identity_host.to_ascii_lowercase())
                }
                _ => (rest.to_owned(), host.to_owned()),
            };
            if !username.is_empty() {
                return LinkTarget::Account(AccountTarget {
                    url: parsed.to_string(),
                    username: Some(username),
                    host: identity_host,
                    via_handle: true,
                });
            }
        }
    }
    if segments.len() == 2 && segments[0].eq_ignore_ascii_case("users") {
        return LinkTarget::Account(AccountTarget {
            url: parsed.to_string(),
            username: Some(segments[1].to_owned()),
            host: host.to_owned(),
            via_handle: false,
        });
    }
    LinkTarget::Web
}

fn looks_like_status_path(segments: &[&str]) -> bool {
    if segments.len() < 2 {
        return false;
    }
    let previous = segments[segments.len() - 2];
    if previous.starts_with('@') {
        return true;
    }
    matches!(
        previous.to_ascii_lowercase().as_str(),
        "statuses"
            | "status"
            | "notes"
            | "note"
            | "notice"
            | "notices"
            | "posts"
            | "post"
            | "p"
            | "objects"
    )
}

fn skip_until(chars: &[char], index: &mut usize, pattern: &str) {
    if let Some(at) = (*index..chars.len()).find(|&at| starts_with_ci(chars, at, pattern)) {
        *index = at + pattern.chars().count();
    } else {
        *index = chars.len();
    }
}

fn skip_tag(chars: &[char], index: &mut usize) {
    while *index < chars.len() {
        let ch = chars[*index];
        *index += 1;
        if ch == '>' {
            break;
        }
    }
}

fn skip_element(chars: &[char], index: &mut usize, close: &str) {
    if let Some(at) = (*index..chars.len()).find(|&at| starts_with_ci(chars, at, close)) {
        let mut cursor = at;
        while cursor < chars.len() && chars[cursor] != '>' {
            cursor += 1;
        }
        *index = if cursor < chars.len() {
            cursor + 1
        } else {
            cursor
        };
    } else {
        *index = chars.len();
    }
}
