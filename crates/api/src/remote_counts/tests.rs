//! Pure parsing and throttle rules for remote status counts.
//!
//! Nothing here touches the network or the database: the rules that decide what a note
//! document publishes, what a Misskey `notes/show` answer means, which URIs are Misskey
//! notes, and when a stored count is due are all functions over values, so they are
//! checked here instead of through a peer.

use std::collections::BTreeMap;

use chrono::{Duration, Utc};
use serde_json::json;

use super::activitypub::{inline_counts, parse_note};
use super::due;
use super::misskey::{normalize_reaction_emojis, note_target, shown_note, translate_reaction_key};

#[test]
fn a_note_publishes_inline_reply_like_and_share_counts() {
    let note = json!({
        "id": "https://peer.test/notes/1",
        "type": "Note",
        "replies": { "id": "https://peer.test/notes/1/replies", "totalItems": 4 },
        "likes": { "id": "https://peer.test/notes/1/likes", "totalItems": 28 },
        "shares": { "id": "https://peer.test/notes/1/shares", "totalItems": 15 }
    });
    let counts = inline_counts(&note);
    assert_eq!(counts.replies_count, Some(4));
    assert_eq!(counts.favourites_count, Some(28));
    assert_eq!(counts.reblogs_count, Some(15));
}

#[test]
fn a_note_reads_a_count_from_the_collection_or_its_first_page() {
    let note = json!({
        "type": "Note",
        "replies": { "first": { "totalItems": 7 } },
        "likes": { "first": { "totalItems": 9 } },
        "announces": { "totalItems": 3 }
    });
    let counts = inline_counts(&note);
    assert_eq!(counts.replies_count, Some(7));
    assert_eq!(counts.favourites_count, Some(9));
    assert_eq!(
        counts.reblogs_count,
        Some(3),
        "`announces` is a boost total"
    );

    let mixed = parse_note(&json!({
        "type": "Note",
        "shares": "https://peer.test/notes/1/shares",
        "announces": { "totalItems": 5 }
    }));
    assert_eq!(mixed.reblogs_count, Some(5));
    assert_eq!(mixed.reblogs_url, None);
}

#[test]
fn a_create_wrapper_is_read_as_the_note_it_carries() {
    let activity = json!({
        "id": "https://peer.test/notes/1/activity",
        "type": "Create",
        "object": {
            "id": "https://peer.test/notes/1",
            "type": "Note",
            "replies": { "totalItems": 2 }
        }
    });
    let counts = inline_counts(&activity);
    assert_eq!(counts.replies_count, Some(2));
    assert_eq!(counts.favourites_count, None);
    assert_eq!(counts.reblogs_count, None);
}

#[test]
fn a_collection_link_is_kept_for_a_later_fetch_but_inline_counts_do_not_fetch() {
    let note = json!({
        "type": "Note",
        "replies": "https://peer.test/notes/1/replies",
        "likes": { "id": "https://peer.test/notes/1/likes" },
        "reblogs": { "first": "https://peer.test/notes/1/reblogs?page=1" }
    });
    let parsed = parse_note(&note);
    assert_eq!(parsed.replies_count, None);
    assert_eq!(
        parsed.replies_url.as_deref(),
        Some("https://peer.test/notes/1/replies")
    );
    assert_eq!(
        parsed.likes_url.as_deref(),
        Some("https://peer.test/notes/1/likes")
    );
    assert_eq!(
        parsed.reblogs_url.as_deref(),
        Some("https://peer.test/notes/1/reblogs?page=1")
    );
    assert!(
        parsed.inline().is_empty(),
        "no total is invented from a URL"
    );
}

#[test]
fn a_negative_or_unknown_count_is_not_a_count() {
    let note = json!({
        "type": "Note",
        "replies": { "totalItems": -1 },
        "likes": { "totalItems": "28" },
        "shares": { "totalItems": 0 }
    });
    let counts = inline_counts(&note);
    assert_eq!(counts.replies_count, None);
    assert_eq!(counts.favourites_count, None);
    assert_eq!(
        counts.reblogs_count,
        Some(0),
        "zero is a published total, not a missing one"
    );
}

#[test]
fn misskey_notes_are_recognised_by_their_uri_shape() {
    let target = note_target("https://misskey.io/notes/9abc").expect("misskey note");
    assert_eq!(target.origin, "https://misskey.io");
    assert_eq!(target.host, "misskey.io");
    assert_eq!(target.note_id, "9abc");
    assert_eq!(
        note_target("https://misskey.io/notes/9abc/").map(|target| target.note_id),
        Some("9abc".to_owned())
    );
    assert!(note_target("https://mastodon.test/users/alice/statuses/1").is_none());
    assert!(note_target("https://misskey.io/users/9abc").is_none());
    assert!(note_target("https://misskey.io/notes/").is_none());
}

#[test]
fn a_misskey_notes_show_answer_maps_to_the_three_counters() {
    let answer = json!({
        "id": "9abc",
        "repliesCount": 4,
        "renoteCount": 15,
        "reactionCount": 28,
        "reactions": { "👍": 20, "⭐": 8 }
    });
    let counts = shown_note(&answer);
    assert_eq!(counts.replies_count, Some(4));
    assert_eq!(counts.reblogs_count, Some(15));
    assert_eq!(
        counts.favourites_count,
        Some(28),
        "reactionCount is the total, not the map sum"
    );
}

#[test]
fn a_misskey_answer_without_reaction_count_sums_the_reaction_map() {
    let answer = json!({
        "repliesCount": 0,
        "renoteCount": 0,
        "reactions": { "👍": 21, "⭐": 7 }
    });
    let counts = shown_note(&answer);
    assert_eq!(counts.favourites_count, Some(28));
    assert_eq!(counts.replies_count, Some(0));
    assert_eq!(counts.reblogs_count, Some(0));
}

#[test]
fn a_misskey_answer_without_counts_leaves_them_unknown() {
    let counts = shown_note(&json!({
        "repliesCount": -1,
        "renoteCount": "15",
        "reactions": { "👍": "not a count" }
    }));
    assert_eq!(counts.replies_count, None);
    assert_eq!(counts.reblogs_count, None);
    assert_eq!(counts.favourites_count, None);
    assert!(counts.is_empty());
}

#[test]
fn a_misskey_answer_keeps_a_sanitized_reaction_map() {
    let answer = json!({
        "repliesCount": 0,
        "renoteCount": 0,
        "reactions": {
            "❤": 4,
            ":blob_uooo@.:": 18,
            "bad key": 9,
            "<script>": 3,
            "zero": 0,
            "negative": -2,
            "string": "7"
        }
    });
    let counts = shown_note(&answer);
    let reactions = counts.reactions.expect("reaction map");
    assert_eq!(reactions.get("❤"), Some(&4));
    assert_eq!(reactions.get(":blob_uooo@.:"), Some(&18));
    assert!(!reactions.contains_key("bad key"));
    assert!(!reactions.contains_key("<script>"));
    assert!(!reactions.contains_key("zero"));
    assert!(!reactions.contains_key("negative"));
    assert!(!reactions.contains_key("string"));
    assert_eq!(
        counts.favourites_count,
        Some(22),
        "without reactionCount the sanitized map sums the total"
    );
}

#[test]
fn a_misskey_answer_rejects_shortcodes_outside_the_sdk_rules() {
    let counts = shown_note(&json!({
        "reactions": {
            ":blob_uooo@.:": 2,
            ":blob@remote.test:": 3,
            ":two@hosts@.:": 4,
            ":dot.name@.:": 5,
            ":missing-host@:": 6
        }
    }));
    let reactions = counts.reactions.expect("reaction map");
    assert_eq!(reactions.get(":blob_uooo@.:"), Some(&2));
    assert_eq!(reactions.get(":blob@remote.test:"), Some(&3));
    assert!(!reactions.contains_key(":two@hosts@.:"));
    assert!(!reactions.contains_key(":dot.name@.:"));
    assert!(!reactions.contains_key(":missing-host@:"));
}

#[test]
fn a_misskey_answer_without_a_reaction_map_leaves_it_unknown() {
    let counts = shown_note(&json!({ "reactionCount": 4, "reactions": [] }));
    assert_eq!(counts.reactions, None);
    assert_eq!(counts.favourites_count, Some(4));
}

#[test]
fn a_misskey_answer_keeps_only_the_highest_128_reaction_entries() {
    let mut map = serde_json::Map::new();
    for index in 0_u64..130 {
        map.insert(format!(":{index}:"), json!(index + 1));
    }
    let counts = shown_note(&json!({ "reactions": map }));
    let reactions = counts.reactions.expect("reaction map");
    assert_eq!(reactions.len(), 128);
    assert!(!reactions.contains_key(":0:"));
    assert!(!reactions.contains_key(":1:"));
    assert_eq!(reactions.get(":129:"), Some(&130));
}

#[test]
fn a_misskey_answer_caps_reaction_counts_and_key_length() {
    let max_key = format!(":{}:", "a".repeat(62));
    let too_long_key = format!(":{}:", "b".repeat(63));
    let mut map = serde_json::Map::new();
    map.insert("🔥".to_owned(), json!(2_000_000_000_i64));
    map.insert(max_key.clone(), json!(4));
    map.insert(too_long_key.clone(), json!(5));
    let counts = shown_note(&json!({ "reactions": map }));
    let reactions = counts.reactions.expect("reaction map");
    assert_eq!(reactions.get("🔥"), Some(&1_000_000_000));
    assert_eq!(reactions.get(&max_key), Some(&4));
    assert!(!reactions.contains_key(&too_long_key));
    assert_eq!(counts.favourites_count, Some(1_000_000_004));
}

#[test]
fn a_stored_count_expires_after_the_ttl_and_a_failure_retries_sooner() {
    let now = Utc::now();
    let fresh = now - Duration::seconds(30);
    let stale = now - Duration::minutes(2);
    let failed_just_now = now - Duration::seconds(20);
    let failed_a_while_ago = now - Duration::minutes(2);

    assert!(due(None, false, now), "never read is due");
    assert!(!due(Some(fresh), false, now));
    assert!(due(Some(stale), false, now));
    assert!(
        !due(Some(failed_just_now), true, now),
        "a failed read waits out the retry window"
    );
    assert!(due(Some(failed_a_while_ago), true, now));
}

#[test]
fn legacy_local_reaction_keys_translate_to_the_note_host() {
    assert_eq!(
        translate_reaction_key(":blob@.:", Some("misskey.io")),
        ":blob@misskey.io:"
    );
    assert_eq!(
        translate_reaction_key(":blob@other.test:", Some("misskey.io")),
        ":blob@other.test:",
        "an explicit host is left as the origin reported it"
    );
    assert_eq!(translate_reaction_key("👍", Some("misskey.io")), "👍");
    assert_eq!(translate_reaction_key(":blob@.:", None), ":blob@.:");
}

#[test]
fn legacy_local_reaction_emoji_keys_gain_the_note_host() {
    let emojis = BTreeMap::from([
        (
            "blob@.".to_owned(),
            "https://cdn.remote.test/emoji/blob.webp".to_owned(),
        ),
        (
            "far@other.test".to_owned(),
            "https://cdn.other.test/far.webp".to_owned(),
        ),
        (
            "local".to_owned(),
            "https://cdn.remote.test/emoji/local.webp".to_owned(),
        ),
    ]);
    let normalized = normalize_reaction_emojis(emojis, Some("misskey.io"));
    assert_eq!(
        normalized.get("blob@misskey.io").map(String::as_str),
        Some("https://cdn.remote.test/emoji/blob.webp")
    );
    assert!(
        normalized.get("blob@.").is_none(),
        "the legacy token is replaced, not kept beside the canonical one"
    );
    assert_eq!(
        normalized.get("far@other.test").map(String::as_str),
        Some("https://cdn.other.test/far.webp"),
        "an explicit remote host survives unchanged"
    );
    assert_eq!(
        normalized.get("local@misskey.io").map(String::as_str),
        Some("https://cdn.remote.test/emoji/local.webp"),
        "a bare local name becomes the canonical host token"
    );
}
