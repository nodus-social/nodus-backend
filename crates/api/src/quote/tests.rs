//! Pure quote parsing and inline-markup stripping.

use serde_json::json;

use super::{quote_uri, strip_quote_inline};

const NOTE: &str = "https://misskey.io/notes/av3fvlm6misl3fzj";
const QUOTED: &str = "https://misskey.io/notes/auc9cgdy8zgo25ts";

#[test]
fn reads_every_quote_field_shape() {
    let cases = [
        json!({ "quoteUrl": QUOTED }),
        json!({ "quoteUrl": QUOTED, "_misskey_quote": QUOTED }),
        json!({ "_misskey_quote": QUOTED }),
        json!({ "quoteUri": QUOTED }),
        json!({ "quote": QUOTED }),
        json!({ "quote": { "type": "Note", "id": QUOTED } }),
        json!({ "quote": { "type": "Note", "url": QUOTED } }),
    ];
    for note in cases {
        assert_eq!(quote_uri(&note).as_deref(), Some(QUOTED), "note: {note}");
    }
}

#[test]
fn rejects_malformed_private_self_and_non_note_uris() {
    let cases = [
        json!({ "quoteUrl": "not a url" }),
        json!({ "quoteUrl": "" }),
        json!({ "quoteUrl": 7 }),
        json!({ "quoteUrl": "ftp://misskey.io/notes/auc9cgdy8zgo25ts" }),
        json!({ "quoteUrl": "javascript:alert(1)" }),
        json!({ "quoteUrl": "http://127.0.0.1/notes/auc9cgdy8zgo25ts" }),
        json!({ "quoteUrl": "https://user:secret@misskey.io/notes/auc9cgdy8zgo25ts" }),
        json!({ "id": NOTE, "quoteUrl": NOTE }),
        json!({ "quoteUrl": "https://misskey.io/users/alice" }),
        json!({ "quoteUrl": "https://misskey.io/notes/auc9cgdy8zgo25ts/activity" }),
        json!({ "quoteUrl": "https://misskey.io/notes/auc9cgdy8zgo25ts#fragment" }),
        json!({ "quoteUrl": "https://misskey.io/users/alice/outbox" }),
    ];
    for note in cases {
        assert_eq!(quote_uri(&note), None, "note: {note}");
    }
}

#[test]
fn a_self_quote_compares_normalised_urls_and_an_invalid_field_falls_through() {
    let with_id = json!({
        "id": NOTE,
        "quoteUrl": "https://misskey.io:443/notes/av3fvlm6misl3fzj"
    });
    assert_eq!(quote_uri(&with_id), None);

    let fallback = json!({
        "quoteUrl": "https://misskey.io/users/alice",
        "_misskey_quote": QUOTED
    });
    assert_eq!(quote_uri(&fallback).as_deref(), Some(QUOTED));

    let note_without_id = json!({ "quoteUrl": QUOTED });
    assert_eq!(quote_uri(&note_without_id).as_deref(), Some(QUOTED));
}

#[test]
fn strips_misskey_quote_inline_span_and_re_link_but_keeps_the_body() {
    let raw = format!(
        r#"<p>Hello <span class="h-card"><a class="u-url mention" href="https://misskey.io/@alice">@alice</a></span> look at this</p><p><span class="quote-inline">RE: <a href="{QUOTED}">{QUOTED}</a></span></p>"#
    );
    let sanitized = crate::html::sanitize_html(&raw);
    let stripped = strip_quote_inline(&sanitized);
    assert!(!stripped.contains("quote-inline"), "out: {stripped}");
    assert!(!stripped.contains("RE:"), "out: {stripped}");
    assert!(!stripped.contains(QUOTED), "out: {stripped}");
    assert!(
        stripped.contains(r#"<span class="h-card"><a class="u-url mention" href="https://misskey.io/@alice" target="_blank" rel="nofollow noopener noreferrer">@alice</a></span>"#),
        "out: {stripped}"
    );
    assert!(stripped.contains("look at this"), "out: {stripped}");
    assert!(
        crate::html::sanitize_html(&stripped) == stripped,
        "output stays sanitised"
    );
}

#[test]
fn strips_nested_spans_and_leaves_other_spans_alone() {
    let raw = r#"<p>keep <span class="ok">this</span></p><span class="quote-inline extra"><span class="inner">RE: <a href="https://misskey.io/notes/auc9cgdy8zgo25ts">x</a></span></span><p>after</p>"#;
    let stripped = strip_quote_inline(raw);
    assert_eq!(
        stripped,
        r#"<p>keep <span class="ok">this</span></p><p>after</p>"#
    );
}
