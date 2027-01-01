//! Pure parsing and bound rules of the remote-thread backfill.
//!
//! No test here touches the network or the database: reply collection members, Misskey
//! API payloads, URL origin checks and the ancestor walk are functions over JSON so every
//! cap and cycle rule is checked directly.

use serde_json::json;

use super::ancestors::AncestorWalk;
use super::misskey::parse::{
    children_notes, note_document, note_route, note_uri, reply_parent_uri,
};
use super::parse::{self, RepliesSource, ReplyEntry};
use super::MAX_ANCESTOR_DEPTH;
use crate::backfill::published_id;

const NOTE: &str = "https://remote.test/notes/1";
const ACTOR: &str = "https://remote.test/users/alice";

#[test]
fn reply_collection_yields_inline_notes_create_activities_and_references() {
    let page = json!({
        "type": "OrderedCollectionPage",
        "orderedItems": [
            {
                "id": "https://remote.test/notes/2",
                "type": "Note",
                "content": "<p>first</p>",
                "attributedTo": ACTOR,
                "inReplyTo": NOTE
            },
            {
                "type": "Create",
                "id": "https://remote.test/notes/3/activity",
                "object": {
                    "id": "https://remote.test/notes/3",
                    "type": "Note",
                    "content": "<p>created</p>",
                    "attributedTo": ACTOR,
                    "inReplyTo": NOTE
                }
            },
            {
                "type": "Note",
                "id": "https://remote.test/notes/4"
            },
            "https://remote.test/notes/5",
            { "type": "Like", "object": NOTE }
        ]
    });
    let entries = parse::reply_entries(&page);
    assert_eq!(entries.len(), 4, "an unsupported activity is skipped");
    assert!(matches!(
        &entries[0],
        ReplyEntry::Note(note) if note["id"] == "https://remote.test/notes/2"
    ));
    assert!(matches!(
        &entries[1],
        ReplyEntry::Note(note) if note["id"] == "https://remote.test/notes/3"
    ));
    assert_eq!(
        entries[2],
        ReplyEntry::Reference("https://remote.test/notes/4".to_owned()),
        "a note stub without content is fetched by its id"
    );
    assert_eq!(
        entries[3],
        ReplyEntry::Reference("https://remote.test/notes/5".to_owned())
    );
}

#[test]
fn a_nested_replies_collection_is_read_inline_or_through_first_and_next() {
    let inline = json!({
        "id": NOTE,
        "type": "Note",
        "replies": {
            "type": "Collection",
            "first": {
                "type": "CollectionPage",
                "orderedItems": [
                    { "id": "https://remote.test/notes/2", "type": "Note", "content": "inline" }
                ]
            }
        }
    });
    let Some(RepliesSource::Inline(page)) = parse::replies_source(&inline, NOTE) else {
        panic!("an inline first page is read without fetching");
    };
    assert_eq!(parse::reply_entries(&page).len(), 1);

    let linked = json!({
        "id": NOTE,
        "type": "Note",
        "replies": {
            "id": "https://remote.test/notes/1/replies",
            "type": "Collection",
            "first": "https://remote.test/notes/1/replies?page=1"
        }
    });
    assert_eq!(
        parse::replies_source(&linked, NOTE),
        Some(RepliesSource::Link(
            "https://remote.test/notes/1/replies?page=1".to_owned()
        ))
    );
    let page = json!({
        "type": "OrderedCollectionPage",
        "next": "https://remote.test/notes/1/replies?page=2"
    });
    assert_eq!(
        parse::collection_next(&page, NOTE).as_deref(),
        Some("https://remote.test/notes/1/replies?page=2")
    );
}

#[test]
fn collection_links_on_another_host_or_with_credentials_are_refused() {
    let note = json!({
        "id": NOTE,
        "type": "Note",
        "replies": "https://elsewhere.test/notes/1/replies"
    });
    assert_eq!(parse::replies_source(&note, NOTE), None);

    let private = json!({
        "id": NOTE,
        "type": "Note",
        "replies": "http://127.0.0.1/notes/1/replies"
    });
    assert_eq!(parse::replies_source(&private, NOTE), None);

    let credentials = json!({
        "id": NOTE,
        "type": "Note",
        "replies": "https://user:secret@remote.test/notes/1/replies"
    });
    assert_eq!(parse::replies_source(&credentials, NOTE), None);

    let foreign_next = json!({ "next": "https://elsewhere.test/notes/1/replies?page=2" });
    assert_eq!(parse::collection_next(&foreign_next, NOTE), None);

    let object_parent = json!({ "inReplyTo": { "id": "https://remote.test/notes/0" } });
    assert_eq!(
        parse::in_reply_to(&object_parent),
        Some("https://remote.test/notes/0")
    );
}

#[test]
fn ancestor_walk_bounds_depth_and_breaks_cycles() {
    let mut walk = AncestorWalk::default();
    assert_eq!(
        walk.accept("https://remote.test/notes/0").as_deref(),
        Some("https://remote.test/notes/0")
    );
    assert_eq!(
        walk.accept("https://remote.test/notes/0"),
        None,
        "a repeated parent is a cycle"
    );
    assert_eq!(
        walk.accept("http://127.0.0.1/notes/private"),
        None,
        "a private address is never fetched"
    );

    let mut bounded = AncestorWalk::default();
    for index in 0..MAX_ANCESTOR_DEPTH {
        let uri = format!("https://remote.test/notes/parent-{index}");
        assert!(bounded.accept(&uri).is_some(), "parent {index} is in depth");
    }
    assert_eq!(
        bounded.accept("https://remote.test/notes/too-deep"),
        None,
        "the ancestor cap stops the chain"
    );
}

#[test]
fn misskey_children_payload_maps_to_notes_and_documents() {
    let answer = json!([{
        "id": "av1",
        "createdAt": "2026-01-01T00:00:00Z",
        "text": "hello <world>",
        "cw": null,
        "replyId": "root",
        "visibility": "public",
        "lang": "ja-JP",
        "user": { "id": "u1", "username": "bob", "host": null },
        "files": [{
            "url": "https://misskey.io/files/a.png",
            "type": "image/png",
            "comment": "alt",
            "blurhash": "hash",
            "properties": { "width": 640, "height": 480 }
        }]
    }]);
    let notes = children_notes(&answer);
    assert_eq!(notes.len(), 1);
    let document = note_document(
        &notes[0],
        "https://misskey.io",
        Some("https://misskey.io/notes/root"),
    )
    .expect("fallback note document");
    assert_eq!(document["id"], "https://misskey.io/notes/av1");
    assert_eq!(document["attributedTo"], "https://misskey.io/users/u1");
    assert_eq!(document["inReplyTo"], "https://misskey.io/notes/root");
    assert_eq!(document["content"], "<p>hello &lt;world&gt;</p>");
    assert_eq!(document["language"], "ja-JP");
    assert_eq!(
        document["to"][0],
        "https://www.w3.org/ns/activitystreams#Public"
    );
    assert_eq!(document["attachment"][0]["type"], "Image");
    assert_eq!(document["attachment"][0]["mediaType"], "image/png");
    assert_eq!(document["attachment"][0]["width"], 640);
    assert_eq!(
        note_route("https://misskey.io/notes/av1"),
        Some(("https://misskey.io".to_owned(), "av1".to_owned()))
    );
    assert_eq!(note_route("https://misskey.io/users/u1"), None);
    assert_eq!(
        note_uri(&notes[0], "https://misskey.io").as_deref(),
        Some("https://misskey.io/notes/av1")
    );
}

#[test]
fn a_misskey_fallback_note_derives_its_id_from_the_canonical_uri_and_time() {
    let note = json!({
        "id": "av9",
        "createdAt": "2026-01-01T00:00:00Z",
        "text": "hello",
        "user": { "id": "u1", "username": "bob", "host": null }
    });
    let fallback = note_document(&note, "https://misskey.io", None).expect("fallback note");
    let canonical = parse::note_uri(&fallback).expect("canonical uri");
    assert_eq!(canonical, "https://misskey.io/notes/av9");
    let published = fallback["published"].as_str();
    let id = published_id(canonical, published);
    assert_eq!(
        id,
        published_id(canonical, Some("2026-01-01T00:00:00Z")),
        "the fallback document's canonical uri and publication time pick the id"
    );
    assert_eq!(id, published_id("https://misskey.io/notes/av9", published));
    assert_ne!(
        id,
        published_id("https://misskey.io/notes/av10", published),
        "another note at the same time is another id"
    );
    assert_ne!(
        id,
        published_id(canonical, Some("2026-01-02T00:00:00Z")),
        "the same note at another time is another id"
    );
}

#[test]
fn misskey_fallback_keeps_only_a_usable_language_tag() {
    let with_language = json!({
        "id": "lang1",
        "text": "bonjour",
        "language": " fr ",
        "user": { "id": "u1", "host": null }
    });
    let document = note_document(&with_language, "https://misskey.io", None).expect("note");
    assert_eq!(document["language"], "fr");

    let with_lang = json!({
        "id": "lang2",
        "text": "你好",
        "lang": "zh-Hans",
        "user": { "id": "u1", "host": null }
    });
    let document = note_document(&with_lang, "https://misskey.io", None).expect("note");
    assert_eq!(document["language"], "zh-Hans");

    let invalid = json!({
        "id": "lang3",
        "text": "text",
        "lang": "<script>alert(1)</script>",
        "language": "english",
        "user": { "id": "u1", "host": null }
    });
    let document = note_document(&invalid, "https://misskey.io", None).expect("note");
    assert!(document.get("language").is_none());

    let missing = json!({
        "id": "lang4",
        "text": "no tag",
        "user": { "id": "u1", "host": null }
    });
    let document = note_document(&missing, "https://misskey.io", None).expect("note");
    assert!(document.get("language").is_none());
}

#[test]
fn misskey_fallback_keeps_visibility_and_skips_local_only_notes() {
    let base = json!({
        "id": "av2",
        "createdAt": "2026-01-01T00:00:00Z",
        "text": "followers only",
        "visibility": "followers",
        "user": { "id": "u2", "username": "carol", "host": null }
    });
    let followers = note_document(
        &base,
        "https://misskey.io",
        Some("https://misskey.io/notes/root"),
    )
    .expect("note document");
    assert_eq!(
        followers["to"][0], "https://misskey.io/users/u2/followers",
        "a followers-only note is not written as public"
    );

    let home = json!({
        "id": "av3",
        "text": "home",
        "visibility": "home",
        "user": { "id": "u3", "host": null }
    });
    let home = note_document(
        &home,
        "https://misskey.io",
        Some("https://misskey.io/notes/root"),
    )
    .expect("note document");
    assert_eq!(
        home["cc"][0], "https://www.w3.org/ns/activitystreams#Public",
        "a home-visibility reply is not put in the public timeline"
    );

    let local_only = json!({
        "id": "av4",
        "text": "local",
        "localOnly": true,
        "user": { "id": "u4", "host": null }
    });
    assert_eq!(
        note_document(
            &local_only,
            "https://misskey.io",
            Some("https://misskey.io/notes/root")
        ),
        None,
        "a local-only note must not be mirrored locally"
    );

    let remote_author_without_uri = json!({
        "id": "av5",
        "text": "remote",
        "user": { "id": "local-id", "host": "other.test" }
    });
    assert_eq!(
        note_document(
            &remote_author_without_uri,
            "https://misskey.io",
            Some("https://misskey.io/notes/root")
        ),
        None,
        "a remote actor id from the API cannot be turned into an actor URL"
    );
}

#[test]
fn a_misskey_quote_renote_keeps_its_body_and_maps_the_quoted_uri() {
    let pure_renote = json!({
        "id": "renote1",
        "renoteId": "av9",
        "text": null,
        "user": { "id": "u9", "host": null }
    });
    assert_eq!(
        note_document(&pure_renote, "https://misskey.io", None),
        None,
        "a pure renote stays a boost, not a note"
    );

    let quote = json!({
        "id": "quote1",
        "renoteId": "av9",
        "text": "my comment",
        "content": "<p>my comment</p>",
        "user": { "id": "u9", "host": null }
    });
    let document = note_document(&quote, "https://misskey.io", None).expect("quote note");
    assert_eq!(document["quoteUrl"], "https://misskey.io/notes/av9");
    assert_eq!(document["content"], "<p>my comment</p>");

    let remote = json!({
        "id": "quote2",
        "renoteId": "local-copy",
        "text": "remote comment",
        "renote": { "id": "local-copy", "uri": "https://other.test/notes/remote9" },
        "user": { "id": "u9", "host": null }
    });
    let document = note_document(&remote, "https://misskey.io", None).expect("remote quote");
    assert_eq!(document["quoteUrl"], "https://other.test/notes/remote9");
}

#[test]
fn a_misskey_fallback_note_keeps_its_emojis_creation_time_and_reply_parent() {
    let note = json!({
        "id": "e1",
        "uri": "https://misskey.io/notes/e1",
        "createdAt": "2026-02-03T04:05:06Z",
        "text": "hi :blob:",
        "cw": "warning",
        "replyId": "parent1",
        "emojis": {
            "blob": "https://misskey.io/emoji/blob.png",
            "bad": "javascript:alert(1)"
        },
        "user": { "id": "u1", "host": null }
    });
    let parent = reply_parent_uri(&note, "https://misskey.io");
    assert_eq!(parent.as_deref(), Some("https://misskey.io/notes/parent1"));
    let document = note_document(&note, "https://misskey.io", parent.as_deref()).expect("note");
    assert_eq!(document["published"], "2026-02-03T04:05:06Z");
    assert_eq!(
        document["emojis"]["blob"],
        "https://misskey.io/emoji/blob.png"
    );
    assert_eq!(document["inReplyTo"], "https://misskey.io/notes/parent1");
    assert_eq!(document["summary"], "warning");

    let remote_reply = json!({
        "id": "e2",
        "text": "reply",
        "replyId": "local-id",
        "reply": { "id": "local-id", "uri": "https://other.test/notes/remote-parent" },
        "user": { "id": "u1", "host": null }
    });
    assert_eq!(
        reply_parent_uri(&remote_reply, "https://misskey.io").as_deref(),
        Some("https://other.test/notes/remote-parent"),
        "an expanded reply keeps the remote canonical parent URI"
    );
}

#[test]
fn misskey_file_sensitivity_propagates_to_note_and_attachment() {
    let note = json!({
        "id": "sens1",
        "text": "check this",
        "isSensitive": false,
        "user": { "id": "u1", "host": null },
        "files": [
            {
                "url": "https://misskey.io/files/a.png",
                "type": "image/png",
                "isSensitive": true
            },
            {
                "url": "https://misskey.io/files/b.png?sensitive=true",
                "type": "image/png"
            }
        ]
    });
    let doc = note_document(&note, "https://misskey.io", None).expect("note document");
    assert_eq!(doc["sensitive"], true);
    assert_eq!(doc["attachment"][0]["sensitive"], true);
    assert_eq!(doc["attachment"][1]["sensitive"], true);
    assert!(super::misskey::parse::file_is_sensitive(&json!({
        "url": "https://misskey.io/files/c.png",
        "sensitive": true
    })));
    assert!(!super::misskey::parse::file_is_sensitive(&json!({
        "url": "https://misskey.io/files/d.png",
        "isSensitive": false
    })));

    let mixed = json!({
        "id": "sens-mixed",
        "text": "mixed",
        "isSensitive": false,
        "user": { "id": "u1", "host": null },
        "files": [
            {
                "url": "https://misskey.io/files/safe.png",
                "type": "image/png",
                "isSensitive": false
            },
            {
                "url": "https://misskey.io/files/nsfw.png",
                "type": "image/png",
                "isSensitive": true
            }
        ]
    });
    let mixed_doc = note_document(&mixed, "https://misskey.io", None).expect("mixed document");
    assert_eq!(mixed_doc["sensitive"], false);
    assert!(mixed_doc["attachment"][0].get("sensitive").is_none());
    assert_eq!(mixed_doc["attachment"][1]["sensitive"], true);
}

#[test]
fn misskey_plain_text_formats_paragraphs_breaks_and_links() {
    let note = json!({
        "id": "fmt1",
        "text": "line 1\nsee https://example.test/path?a=1&b=2.\n\npara 2 <tag>",
        "user": { "id": "u1", "host": null }
    });
    let doc = note_document(&note, "https://misskey.io", None).expect("note document");
    assert_eq!(
        doc["content"],
        r#"<p>line 1<br />see <a href="https://example.test/path?a=1&amp;b=2" target="_blank" rel="nofollow noopener noreferrer">https://example.test/path?a=1&amp;b=2</a>.</p><p>para 2 &lt;tag&gt;</p>"#
    );
}

#[test]
fn missing_emoji_shortcodes_ignores_existing_html_and_remote_mentions() {
    let doc = json!({
        "content": r#"<p>hi :blob: :known: :remote@other.test: <a href="https://example.test/:notemoji:">link</a> at 12:34:56</p>"#,
        "summary": "cw :alert_1:",
        "emojis": {
            "known": "https://misskey.io/emoji/known.png"
        }
    });
    assert_eq!(
        super::misskey::missing_emoji_shortcodes(&doc),
        vec!["blob".to_owned(), "alert_1".to_owned()]
    );
}

#[test]
fn misskey_plain_text_mentions_become_links_and_tags_for_ingest() {
    let note = json!({
        "id": "mentions1",
        "text": "@alice hello @bob@other.test #rust",
        "mentions": ["uid1", "uid2"],
        "user": { "id": "u1", "host": null }
    });
    let doc = note_document(&note, "https://misskey.io", None).expect("note document");
    let content = doc["content"].as_str().expect("content");
    assert!(
        content.contains(r#"<a class="mention" href="https://misskey.io/@alice">@alice</a>"#),
        "{content}"
    );
    assert!(
        content
            .contains(r#"<a class="mention" href="https://other.test/@bob">@bob@other.test</a>"#),
        "{content}"
    );
    assert!(
        content.contains(r#"<a class="hashtag" href="https://misskey.io/tags/rust">#rust</a>"#),
        "{content}"
    );
    let tags = doc["tag"].as_array().expect("mention tags");
    assert_eq!(tags.len(), 2);
    assert_eq!(tags[0]["href"], "https://misskey.io/users/uid1");
    assert_eq!(tags[1]["href"], "https://misskey.io/users/uid2");
}
