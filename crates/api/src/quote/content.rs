//! Removing the inline `RE:` quote link a peer repeats in the note body.

/// Removes every `<span class="quote-inline">...</span>` block, including its nested link.
///
/// Runs on already-sanitised HTML: the `span` wrapper and its `RE: <a>` child are the
/// duplicate rendering of a quote the client paints as a card. Other elements and text
/// are copied byte-for-byte, and nested spans inside the removed block are tracked so a
/// stray inner tag cannot end the removal early.
pub(crate) fn strip_quote_inline(html: &str) -> String {
    let bytes = html.as_bytes();
    let mut out = String::with_capacity(html.len());
    let mut index = 0usize;
    let mut skip_depth = 0usize;
    while index < bytes.len() {
        if bytes[index] != b'<' {
            let end = html[index..]
                .find('<')
                .map_or(bytes.len(), |offset| index + offset);
            if skip_depth == 0 {
                out.push_str(&html[index..end]);
            }
            index = end;
            continue;
        }
        let Some(offset) = html[index..].find('>') else {
            if skip_depth == 0 {
                out.push_str(&html[index..]);
            }
            break;
        };
        let end = index + offset;
        let tag = &html[index + 1..end];
        let closing = tag.starts_with('/');
        let inner = if closing {
            tag[1..].trim_start()
        } else {
            tag.trim_start()
        };
        let name_end = inner
            .find(|ch: char| ch.is_ascii_whitespace() || ch == '/')
            .unwrap_or(inner.len());
        let name = &inner[..name_end];
        let is_span = name.eq_ignore_ascii_case("span");
        let self_closing = tag.trim_end().ends_with('/');
        if closing {
            if skip_depth > 0 {
                if is_span {
                    skip_depth = skip_depth.saturating_sub(1);
                }
            } else {
                out.push_str(&html[index..=end]);
            }
        } else if skip_depth > 0 {
            if is_span && !self_closing {
                skip_depth += 1;
            }
        } else if is_span && !self_closing && class_contains(tag, "quote-inline") {
            skip_depth = 1;
        } else {
            out.push_str(&html[index..=end]);
        }
        index = end + 1;
    }
    out
}

/// Whether an opening `span` tag's attributes include the `quote-inline` class token.
fn class_contains(tag: &str, wanted: &str) -> bool {
    let mut rest = tag.trim_start();
    let name_end = rest
        .find(|ch: char| ch.is_ascii_whitespace() || ch == '/')
        .unwrap_or(rest.len());
    rest = rest[name_end..].trim_start();
    while !rest.is_empty() {
        rest = rest.trim_start_matches(|ch: char| ch.is_ascii_whitespace() || ch == '/');
        if rest.is_empty() {
            break;
        }
        let name_end = rest
            .find(|ch: char| ch.is_ascii_whitespace() || ch == '=' || ch == '/')
            .unwrap_or(rest.len());
        let name = &rest[..name_end];
        rest = rest[name_end..].trim_start();
        let value = if let Some(after) = rest.strip_prefix('=') {
            let after = after.trim_start();
            let (value, tail) =
                if let Some(quote) = after.chars().next().filter(|ch| *ch == '"' || *ch == '\'') {
                    let after_quote = &after[quote.len_utf8()..];
                    let end = after_quote.find(quote).unwrap_or(after_quote.len());
                    (&after_quote[..end], &after_quote[end..])
                } else {
                    let end = after
                        .find(|ch: char| ch.is_ascii_whitespace() || ch == '/')
                        .unwrap_or(after.len());
                    (&after[..end], &after[end..])
                };
            rest = tail.trim_start_matches(|ch: char| ch.is_ascii_whitespace() || ch == '/');
            value
        } else {
            ""
        };
        if name.eq_ignore_ascii_case("class")
            && value
                .split_whitespace()
                .any(|token| token.eq_ignore_ascii_case(wanted))
        {
            return true;
        }
    }
    false
}
