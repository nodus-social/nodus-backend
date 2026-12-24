//! HTML metadata parsing for link previews.
//!
//! The parser is deliberately small: it scans tags in order, decodes the common entities
//! a page uses for titles and descriptions, and never builds a DOM. Link previews only
//! need `<title>`, `<meta>` and `<link rel=...>`; a full HTML5 tree builder would make a
//! malformed page expensive without changing the card a reader sees.

use url::Url;

pub(crate) const TITLE_MAX_CHARS: usize = 200;
pub(crate) const DESCRIPTION_MAX_CHARS: usize = 500;
pub(crate) const AUTHOR_MAX_CHARS: usize = 120;
pub(crate) const PROVIDER_MAX_CHARS: usize = 100;
pub(crate) const IMAGE_DESCRIPTION_MAX_CHARS: usize = 300;
pub(crate) const URL_MAX_CHARS: usize = 2048;
const DIMENSION_MAX: i64 = 100_000;
const ENTITY_MAX_CHARS: usize = 32;

/// The metadata a generic link card is built from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PageMetadata {
    pub title: Option<String>,
    pub description: Option<String>,
    pub site_name: Option<String>,
    pub canonical_url: Option<String>,
    pub og_url: Option<String>,
    pub image: Option<String>,
    pub image_width: Option<i64>,
    pub image_height: Option<i64>,
    pub image_description: Option<String>,
    pub og_type: Option<String>,
    pub author: Option<String>,
    pub author_url: Option<String>,
    pub favicon: Option<String>,
    pub twitter_card: Option<String>,
}

impl PageMetadata {
    /// The page address the card opens: canonical, then `og:url`, then the fetched URL.
    pub(crate) fn preferred_url(&self, fetched_url: &str) -> String {
        self.canonical_url
            .clone()
            .or_else(|| self.og_url.clone())
            .unwrap_or_else(|| fetched_url.to_owned())
    }
}

/// Decodes the HTML entities that appear in titles, descriptions and attributes.
///
/// Unknown or unterminated entities are left as written: a stray `&` in a title is text,
/// not a decoding failure.
pub(crate) fn decode_entities(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '&' {
            out.push(ch);
            continue;
        }
        let mut entity = String::new();
        let mut terminated = false;
        while let Some(&next) = chars.peek() {
            if next == ';' {
                chars.next();
                terminated = true;
                break;
            }
            if matches!(next, '&' | '<' | '>' | ' ' | '\t' | '\n' | '\r')
                || entity.chars().count() >= ENTITY_MAX_CHARS
            {
                break;
            }
            entity.push(next);
            chars.next();
        }
        if terminated {
            if let Some(decoded) = decode_entity(&entity) {
                out.push(decoded);
                continue;
            }
            out.push('&');
            out.push_str(&entity);
            out.push(';');
            continue;
        }
        out.push('&');
        out.push_str(&entity);
    }
    out
}

fn decode_entity(entity: &str) -> Option<char> {
    if let Some(hex) = entity
        .strip_prefix("#x")
        .or_else(|| entity.strip_prefix("#X"))
    {
        return u32::from_str_radix(hex, 16).ok().and_then(char::from_u32);
    }
    if let Some(decimal) = entity.strip_prefix('#') {
        return decimal.parse::<u32>().ok().and_then(char::from_u32);
    }
    let lower = entity.to_ascii_lowercase();
    let decoded = match lower.as_str() {
        "amp" => '&',
        "lt" => '<',
        "gt" => '>',
        "quot" => '"',
        "apos" => '\'',
        "nbsp" => ' ',
        "ndash" => '–',
        "mdash" => '—',
        "hellip" => '…',
        "lsquo" => '‘',
        "rsquo" => '’',
        "ldquo" => '“',
        "rdquo" => '”',
        "laquo" => '«',
        "raquo" => '»',
        "copy" => '©',
        "reg" => '®',
        "trade" => '™',
        "euro" => '€',
        "pound" => '£',
        "yen" => '¥',
        "middot" => '·',
        "bull" => '•',
        "deg" => '°',
        "plusmn" => '±',
        "times" => '×',
        "divide" => '÷',
        "frac12" => '½',
        "sect" => '§',
        "para" => '¶',
        _ => return None,
    };
    Some(decoded)
}

/// Parses metadata out of an HTML document, resolving relative URLs against it.
pub(crate) fn parse_metadata(html: &str, page_url: &str) -> PageMetadata {
    let raw = scan_tags(html);
    let base = Url::parse(page_url).ok();
    let first = |keys: &[&str]| -> Option<&str> { first_meta(&raw, keys) };
    let title = first(&["og:title", "twitter:title"])
        .and_then(|text| bounded_text(text, TITLE_MAX_CHARS))
        .or_else(|| {
            raw.title
                .as_deref()
                .and_then(|text| bounded_text(text, TITLE_MAX_CHARS))
        });
    let description = first(&["og:description", "twitter:description", "description"])
        .and_then(|text| bounded_text(text, DESCRIPTION_MAX_CHARS));
    let image = first(&[
        "og:image:secure_url",
        "og:image",
        "twitter:image",
        "twitter:image:src",
    ])
    .and_then(|raw| resolve_url(base.as_ref(), raw));
    let image_description = first(&["og:image:alt", "twitter:image:alt"])
        .and_then(|text| bounded_text(text, IMAGE_DESCRIPTION_MAX_CHARS));
    let image_width = first(&["og:image:width", "twitter:image:width"]).and_then(parse_dimension);
    let image_height =
        first(&["og:image:height", "twitter:image:height"]).and_then(parse_dimension);
    let canonical_url = raw
        .canonical
        .as_deref()
        .and_then(|raw| resolve_url(base.as_ref(), raw));
    let og_url = first(&["og:url"]).and_then(|raw| resolve_url(base.as_ref(), raw));
    let site_name = first(&["og:site_name", "twitter:site"])
        .and_then(|text| bounded_text(text, PROVIDER_MAX_CHARS));
    let article_author = first(&["article:author"]);
    let author = first(&["author"])
        .and_then(|text| bounded_text(text, AUTHOR_MAX_CHARS))
        .or_else(|| {
            article_author
                .filter(|text| !text.contains("://"))
                .and_then(|text| bounded_text(text, AUTHOR_MAX_CHARS))
        });
    let author_url = raw
        .author_link
        .as_deref()
        .and_then(|raw| resolve_url(base.as_ref(), raw))
        .or_else(|| article_author.and_then(|raw| resolve_url(base.as_ref(), raw)));
    let favicon = raw
        .favicon
        .as_deref()
        .and_then(|raw| resolve_url(base.as_ref(), raw));
    let og_type = first(&["og:type"]).and_then(|text| bounded_text(text, 40));
    let twitter_card = first(&["twitter:card"]).and_then(|text| bounded_text(text, 40));
    PageMetadata {
        title,
        description,
        site_name,
        canonical_url,
        og_url,
        image,
        image_width,
        image_height,
        image_description,
        og_type,
        author,
        author_url,
        favicon,
        twitter_card,
    }
}

fn parse_dimension(raw: &str) -> Option<i64> {
    raw.trim()
        .parse::<i64>()
        .ok()
        .filter(|value| (0..=DIMENSION_MAX).contains(value))
}

fn resolve_url(base: Option<&Url>, raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let joined = match base {
        Some(base) => base.join(trimmed).ok()?,
        None => Url::parse(trimmed).ok()?,
    };
    if !matches!(joined.scheme(), "http" | "https")
        || !joined.username().is_empty()
        || joined.password().is_some()
        || joined.as_str().len() > URL_MAX_CHARS
    {
        return None;
    }
    crate::activitypub::validate_remote_url(joined.as_str()).ok()?;
    Some(joined.to_string())
}

fn bounded_text(raw: &str, max_chars: usize) -> Option<String> {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    Some(truncate_chars(&collapsed, max_chars))
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let keep = max_chars.saturating_sub(3);
    let mut out: String = text.chars().take(keep).collect();
    out.push_str("...");
    out
}

#[derive(Debug, Default)]
struct RawTags {
    title: Option<String>,
    metas: Vec<(String, String)>,
    canonical: Option<String>,
    favicon: Option<String>,
    author_link: Option<String>,
}

fn first_meta<'a>(raw: &'a RawTags, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|key| {
        raw.metas
            .iter()
            .find(|(name, value)| name.eq_ignore_ascii_case(key) && !value.trim().is_empty())
            .map(|(_, value)| value.as_str())
    })
}

fn scan_tags(html: &str) -> RawTags {
    let chars: Vec<char> = html.chars().collect();
    let mut raw = RawTags::default();
    let mut index = 0;
    while index < chars.len() {
        if chars[index] != '<' {
            index += 1;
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
            skip_to_gt(&chars, &mut index);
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
            "meta" => read_meta(&attrs, &mut raw),
            "link" => read_link(&attrs, &mut raw),
            "title" => {
                let text = read_raw_text(&chars, &mut index, "</title");
                if raw.title.is_none() {
                    raw.title = Some(text);
                }
            }
            "script" | "style" | "noscript" => {
                let close = format!("</{name}");
                skip_element(&chars, &mut index, &close);
            }
            _ => {}
        }
    }
    raw
}

fn read_meta(attrs: &[(String, String)], raw: &mut RawTags) {
    let content = attribute(attrs, "content");
    let Some(content) = content else {
        return;
    };
    let content = content.trim().to_owned();
    if content.is_empty() {
        return;
    }
    for key in ["property", "name", "itemprop"] {
        if let Some(name) = attribute(attrs, key) {
            let name = name.trim().to_ascii_lowercase();
            if !name.is_empty() {
                raw.metas.push((name, content.clone()));
            }
            break;
        }
    }
}

fn read_link(attrs: &[(String, String)], raw: &mut RawTags) {
    let Some(href) = attribute(attrs, "href") else {
        return;
    };
    let Some(rel) = attribute(attrs, "rel") else {
        return;
    };
    let rel = rel.to_ascii_lowercase();
    let tokens: Vec<&str> = rel.split_whitespace().collect();
    if tokens.contains(&"canonical") && raw.canonical.is_none() {
        raw.canonical = Some(href.to_owned());
    } else if tokens.contains(&"author") && raw.author_link.is_none() {
        raw.author_link = Some(href.to_owned());
    } else if (tokens.contains(&"icon") || tokens.contains(&"apple-touch-icon"))
        && raw.favicon.is_none()
    {
        raw.favicon = Some(href.to_owned());
    }
}

/// Parses a tag's attributes, advancing past its closing `>`.
pub(super) fn parse_attributes(chars: &[char], index: &mut usize) -> Vec<(String, String)> {
    let mut attrs = Vec::new();
    loop {
        while *index < chars.len() && chars[*index].is_ascii_whitespace() {
            *index += 1;
        }
        if *index >= chars.len() {
            break;
        }
        match chars[*index] {
            '>' => {
                *index += 1;
                break;
            }
            '/' => {
                *index += 1;
                continue;
            }
            _ => {}
        }
        let start = *index;
        while *index < chars.len()
            && !chars[*index].is_ascii_whitespace()
            && !matches!(chars[*index], '=' | '>' | '/')
        {
            *index += 1;
        }
        if *index == start {
            *index += 1;
            continue;
        }
        let name: String = chars[start..*index]
            .iter()
            .collect::<String>()
            .to_ascii_lowercase();
        while *index < chars.len() && chars[*index].is_ascii_whitespace() {
            *index += 1;
        }
        let mut value = String::new();
        if chars.get(*index) == Some(&'=') {
            *index += 1;
            while *index < chars.len() && chars[*index].is_ascii_whitespace() {
                *index += 1;
            }
            if let Some(&quote) = chars.get(*index) {
                if matches!(quote, '"' | '\'') {
                    *index += 1;
                    let value_start = *index;
                    while *index < chars.len() && chars[*index] != quote {
                        *index += 1;
                    }
                    value = chars[value_start..*index].iter().collect::<String>();
                    if *index < chars.len() {
                        *index += 1;
                    }
                } else {
                    let value_start = *index;
                    while *index < chars.len()
                        && !chars[*index].is_ascii_whitespace()
                        && chars[*index] != '>'
                    {
                        *index += 1;
                    }
                    value = chars[value_start..*index].iter().collect::<String>();
                }
            }
        }
        attrs.push((name, decode_entities(&value)));
    }
    attrs
}

pub(super) fn attribute<'a>(attrs: &'a [(String, String)], name: &str) -> Option<&'a str> {
    attrs
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn read_raw_text(chars: &[char], index: &mut usize, close: &str) -> String {
    let start = *index;
    let close_at = find_ci(chars, start, close);
    let end = close_at.unwrap_or(chars.len());
    let text: String = chars[start..end].iter().collect();
    *index = match close_at {
        Some(at) => {
            let mut cursor = at;
            while cursor < chars.len() && chars[cursor] != '>' {
                cursor += 1;
            }
            if cursor < chars.len() {
                cursor + 1
            } else {
                cursor
            }
        }
        None => chars.len(),
    };
    decode_entities(&text)
}

fn skip_element(chars: &[char], index: &mut usize, close: &str) {
    let close_at = find_ci(chars, *index, close);
    *index = match close_at {
        Some(at) => {
            let mut cursor = at;
            while cursor < chars.len() && chars[cursor] != '>' {
                cursor += 1;
            }
            if cursor < chars.len() {
                cursor + 1
            } else {
                cursor
            }
        }
        None => chars.len(),
    };
}

fn skip_until(chars: &[char], index: &mut usize, pattern: &str) {
    match find_ci(chars, *index, pattern) {
        Some(at) => *index = at + pattern.chars().count(),
        None => *index = chars.len(),
    }
}

fn skip_to_gt(chars: &[char], index: &mut usize) {
    while *index < chars.len() {
        let ch = chars[*index];
        *index += 1;
        if ch == '>' {
            break;
        }
    }
}

fn find_ci(chars: &[char], from: usize, needle: &str) -> Option<usize> {
    if needle.is_empty() || from >= chars.len() {
        return None;
    }
    (from..chars.len()).find(|&at| starts_with_ci(chars, at, needle))
}

pub(super) fn starts_with_ci(chars: &[char], at: usize, needle: &str) -> bool {
    needle.chars().enumerate().all(|(offset, expected)| {
        chars
            .get(at + offset)
            .is_some_and(|actual| actual.eq_ignore_ascii_case(&expected))
    })
}
