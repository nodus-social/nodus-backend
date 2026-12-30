//! Pure parsing rules of the remote-profile backfill.
//!
//! Nothing here touches the network or the database: every rule that decides what a peer
//! may put on a profile — a field is plain text, a count is non-negative, a `next` link
//! stays on the account's own origin — is a function over a document, so it is checked
//! here rather than through a listener.

use serde_json::json;

use super::actor::{
    actor_facts, featured_items, featured_next, fields_json, first_page_url, has_members,
    plain_row, profile_rows, total_items, ActorProfileDetails,
};
use super::misskey::{actor_is_misskey, pinned_uri, shown_user};
use super::outbox::page::{outbox_next, page_items, OutboxItem};
use super::outbox::{may_read_next, BACKGROUND_PAGES_PER_RUN};
use super::{boost_id, boost_uri, fetchable_url, published_id, same_origin_url, PINNED_NOTES_MAX};

const ACTOR: &str = "https://misskey.io/users/9abc";

#[test]
fn profile_fields_become_plain_text_rows() {
    let attachment = json!([
        { "type": "PropertyValue", "name": "FANBOX", "value": "https://example.test/fanbox" },
        {
            "type": "PropertyValue",
            "name": " <b>pixiv</b> ",
            "value": "<a href=\"https://example.test/px\">px</a><script>alert(1)</script>"
        },
        { "type": "Document", "name": "ignored", "value": "ignored" },
        { "type": "PropertyValue", "name": "  ", "value": "a row with no name" }
    ]);
    let rows = profile_rows(Some(&attachment));
    assert_eq!(
        rows,
        vec![
            plain_row("FANBOX", "https://example.test/fanbox").expect("row"),
            plain_row("pixiv", "px").expect("row"),
        ]
    );
    assert_eq!(
        fields_json(&rows),
        Some(json!([
            { "name": "FANBOX", "value": "https://example.test/fanbox", "verified_at": null },
            { "name": "pixiv", "value": "px", "verified_at": null }
        ])),
        "the stored shape is Mastodon's, with no verification claimed"
    );
}

#[test]
fn profile_fields_are_capped_and_a_long_value_is_cut_at_the_character_limit() {
    let rows: Vec<_> = (0..12)
        .map(|index| {
            json!({
                "type": "PropertyValue",
                "name": format!("row{index}"),
                "value": "x".repeat(400)
            })
        })
        .collect();
    let parsed = profile_rows(Some(&json!(rows)));
    assert_eq!(parsed.len(), crate::profile_fields::PROFILE_FIELDS_MAX);
    assert_eq!(
        parsed[0].value.chars().count(),
        crate::profile_fields::PROFILE_FIELD_MAX_CHARS
    );
    assert_eq!(fields_json(&[]), None, "no rows keeps what was stored");
}

#[test]
fn an_actor_document_maps_to_the_profile_it_publishes() {
    let document = json!({
        "id": ACTOR,
        "type": "Person",
        "preferredUsername": "coffee_oishii",
        "name": "<b>Coffee</b>",
        "summary": "<p>Hi <script>alert(1)</script></p>",
        "icon": { "type": "Image", "url": "https://misskey.io/avatar.png" },
        "image": "https://misskey.io/banner.png",
        "manuallyApprovesFollowers": true,
        "followers": "https://misskey.io/users/9abc/followers",
        "following": { "id": "https://misskey.io/users/9abc/following" },
        "outbox": "https://elsewhere.test/users/9abc/outbox",
        "attachment": [
            { "type": "PropertyValue", "name": "FANBOX", "value": "https://example.test/fanbox" }
        ],
        "_misskey_theme": "dark"
    });
    let facts = actor_facts(&document, "misskey.io");
    assert_eq!(facts.display_name, "&lt;b&gt;Coffee&lt;/b&gt;");
    assert!(!facts.note.contains("<script"));
    assert_eq!(
        facts.avatar_url.as_deref(),
        Some("https://misskey.io/avatar.png")
    );
    assert_eq!(
        facts.header_url.as_deref(),
        Some("https://misskey.io/banner.png")
    );
    assert!(facts.locked);
    assert!(!facts.bot);
    assert!(facts.misskey);
    // A collection URL is parsed first and only kept as a fetch target when it is on the
    // account's own origin: a document must not be able to point a profile load at another
    // host.
    assert_eq!(
        facts.outbox.as_deref(),
        Some("https://elsewhere.test/users/9abc/outbox")
    );
    assert!(same_origin_url(facts.outbox.as_deref().expect("outbox"), ACTOR).is_none());
    assert!(same_origin_url(facts.followers.as_deref().expect("followers"), ACTOR).is_some());
}

#[test]
fn a_collection_count_is_read_wherever_the_peer_put_it() {
    assert_eq!(total_items(&json!({ "totalItems": 1006 })), Some(1006));
    assert_eq!(
        total_items(&json!({ "first": { "totalItems": 20 } })),
        Some(20)
    );
    assert_eq!(total_items(&json!({ "totalItems": -1 })), None);
    assert_eq!(total_items(&json!({ "totalItems": "1006" })), None);
    assert_eq!(
        total_items(&json!({ "totalItems": 0 })),
        Some(0),
        "a peer that answered 0 is an answer, not a missing count"
    );
    assert_eq!(total_items(&json!({})), None);
}

#[test]
fn a_collection_first_page_is_followed_only_when_it_is_a_link() {
    assert_eq!(
        first_page_url(&json!({ "first": "https://misskey.io/users/9abc/outbox?page=1" }))
            .as_deref(),
        Some("https://misskey.io/users/9abc/outbox?page=1")
    );
    assert!(has_members(&json!({ "orderedItems": [] })));
    assert!(!has_members(&json!({ "totalItems": 2 })));
    assert_eq!(
        first_page_url(&json!({ "first": { "orderedItems": [] } })),
        None,
        "an inline first page is read from the same document, not fetched again"
    );
}

#[test]
fn misskey_is_recognised_by_its_keys_or_its_context() {
    assert!(actor_is_misskey(&json!({ "_misskey_theme": "dark" })));
    assert!(actor_is_misskey(&json!({
        "@context": ["https://www.w3.org/ns/activitystreams", "https://misskey.io/ns#identity"]
    })));
    assert!(actor_is_misskey(&json!({
        "@context": { "misskey": "https://misskey.io/ns#identity" }
    })));
    assert!(!actor_is_misskey(&json!({
        "id": "https://mastodon.test/users/alice",
        "type": "Person",
        "@context": "https://www.w3.org/ns/activitystreams"
    })));
}

#[test]
fn a_misskey_users_show_answer_maps_to_the_profile_columns() {
    let answer = json!({
        "username": "coffee_oishii",
        "host": null,
        "description": "Coffee & <tea>",
        "avatarUrl": "https://misskey.io/avatar.png",
        "bannerUrl": "https://misskey.io/banner.png",
        "lang": "ja-JP",
        "location": "Tokyo",
        "birthday": "2000-01-01",
        "avatarBlurhash": "LEHV6nWB2yk8pyo0adR*.7kCMdnj",
        "bannerBlurhash": "L6PZfSi_.AyE_3t7t7R**0o#DgR4",
        "followersCount": 12,
        "followingCount": 34,
        "notesCount": 1006,
        "isBot": false,
        "isLocked": true,
        "fields": [
            { "name": "FANBOX", "value": "https://example.test/fanbox" },
            { "name": "pixiv", "value": "https://example.test/px" },
            { "name": "", "value": "no name" }
        ]
    });
    let shown = shown_user(&answer);
    assert_eq!(shown.followers_count, Some(12));
    assert_eq!(shown.following_count, Some(34));
    assert_eq!(shown.statuses_count, Some(1006));
    assert_eq!(shown.fields.len(), 2);
    assert_eq!(shown.fields[0].name, "FANBOX");
    assert_eq!(shown.note.as_deref(), Some("Coffee &amp; &lt;tea&gt;"));
    assert_eq!(
        shown.avatar_url.as_deref(),
        Some("https://misskey.io/avatar.png")
    );
    assert_eq!(
        shown.header_url.as_deref(),
        Some("https://misskey.io/banner.png")
    );
    assert_eq!(shown.language.as_deref(), Some("ja-JP"));
    assert_eq!(shown.location.as_deref(), Some("Tokyo"));
    assert_eq!(shown.birthday.as_deref(), Some("2000-01-01"));
    assert_eq!(
        shown.avatar_blurhash.as_deref(),
        Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj")
    );
    assert_eq!(
        shown.banner_blurhash.as_deref(),
        Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4")
    );
    assert_eq!(shown.bot, Some(false));
    assert_eq!(shown.locked, Some(true));
}

#[test]
fn misskey_profile_details_drop_empty_values_and_strip_markup() {
    let shown = shown_user(&json!({
        "lang": " <b>ja-JP</b> ",
        "location": "  ",
        "birthday": "2000-01-01<script>alert(1)</script>",
        "avatarBlurhash": "   ",
        "bannerBlurhash": "banner-hash"
    }));
    assert_eq!(shown.language.as_deref(), Some("ja-JP"));
    assert_eq!(shown.location, None);
    assert_eq!(shown.birthday.as_deref(), Some("2000-01-01"));
    assert_eq!(shown.avatar_blurhash, None);
    assert_eq!(shown.banner_blurhash.as_deref(), Some("banner-hash"));
}

#[test]
fn an_actor_document_reads_profile_details_and_image_blurhashes() {
    let document = json!({
        "id": ACTOR,
        "type": "Person",
        "language": "ja-JP",
        "location": "Kyoto",
        "birthday": "2000-01-01",
        "icon": {
            "type": "Image",
            "url": "https://misskey.io/avatar.png",
            "blurhash": "LEHV6nWB2yk8pyo0adR*.7kCMdnj"
        },
        "image": [{
            "type": "Image",
            "url": "https://misskey.io/banner.png",
            "blurhash": "  L6PZfSi_.AyE_3t7t7R**0o#DgR4  "
        }]
    });
    let facts = actor_facts(&document, "misskey.io");
    assert_eq!(facts.details.language.as_deref(), Some("ja-JP"));
    assert_eq!(facts.details.location.as_deref(), Some("Kyoto"));
    assert_eq!(facts.details.birthday.as_deref(), Some("2000-01-01"));
    assert_eq!(
        facts.details.avatar_blurhash.as_deref(),
        Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj")
    );
    assert_eq!(
        facts.details.banner_blurhash.as_deref(),
        Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4")
    );
}

#[test]
fn an_actor_document_falls_back_to_vcard_bday_and_ignores_empty_details() {
    let document = json!({
        "id": ACTOR,
        "type": "Person",
        "vcard:bday": "1999-12-31",
        "icon": { "url": "https://misskey.io/avatar.png", "blurhash": "  " }
    });
    let facts = actor_facts(&document, "misskey.io");
    assert_eq!(facts.details.birthday.as_deref(), Some("1999-12-31"));
    assert_eq!(facts.details.avatar_blurhash, None);
    assert_eq!(facts.details.language, None);
    assert_eq!(facts.details.location, None);

    let empty = actor_facts(&json!({ "id": ACTOR, "type": "Person" }), "misskey.io");
    assert_eq!(empty.details, ActorProfileDetails::default());
}

#[test]
fn an_actor_document_maps_its_emoji_tags() {
    let document = json!({
        "id": ACTOR,
        "type": "Person",
        "preferredUsername": "coffee_oishii",
        "tag": [
            { "type": "Emoji", "name": ":nsfw:", "icon": { "url": "https://misskey.io/emoji/nsfw.png" } },
            { "type": "Emoji", "name": "bad", "icon": { "url": "javascript:alert(1)" } }
        ]
    });
    let facts = actor_facts(&document, "misskey.io");
    assert_eq!(facts.emojis.len(), 1);
    assert_eq!(facts.emojis[0].shortcode, "nsfw");
    assert_eq!(facts.emojis[0].url, "https://misskey.io/emoji/nsfw.png");
}

#[test]
fn a_misskey_users_show_answer_maps_its_emoji_map() {
    let answer = json!({
        "username": "coffee_oishii",
        "emojis": {
            "nsfw": "https://misskey.io/emoji/nsfw.png",
            "bad": "data:image/png;base64,AAAA"
        }
    });
    let shown = shown_user(&answer);
    assert_eq!(shown.emojis.len(), 1);
    assert_eq!(shown.emojis[0].shortcode, "nsfw");
    assert_eq!(shown.emojis[0].url, "https://misskey.io/emoji/nsfw.png");
}

#[test]
fn a_misskey_users_show_answer_maps_roles_and_marks_badges() {
    let answer = json!({
        "username": "coffee_oishii",
        "roles": [
            {
                "id": "9ddb0r6efm",
                "name": "1年生",
                "color": null,
                "iconUrl": null,
                "description": "Misskey.ioを使い始めて0年経過",
                "displayOrder": 0
            },
            {
                "id": "member",
                "name": "Member",
                "color": "#abc",
                "iconUrl": "javascript:alert(1)",
                "description": "plain",
                "displayOrder": 10
            }
        ],
        "badgeRoles": [
            {
                "id": "9ddb0r6efm",
                "name": "1年生",
                "color": null,
                "iconUrl": null,
                "description": "Misskey.ioを使い始めて0年経過",
                "displayOrder": 0
            }
        ]
    });
    let shown = shown_user(&answer);
    let roles = shown.roles.expect("the answer carries roles");
    assert_eq!(roles.len(), 2);
    assert_eq!(roles[0].name, "Member");
    assert!(!roles[0].badge);
    assert_eq!(roles[0].color.as_deref(), Some("#abc"));
    assert_eq!(roles[0].icon_url, None, "an unsafe icon URL is dropped");
    assert_eq!(roles[1].name, "1年生");
    assert!(
        roles[1].badge,
        "badgeRoles marks the shared role as a badge"
    );
    assert_eq!(roles[1].description, "Misskey.ioを使い始めて0年経過");
}

#[test]
fn a_misskey_answer_without_roles_keeps_what_was_stored() {
    let shown = shown_user(&json!({ "username": "coffee_oishii" }));
    assert_eq!(shown.roles, None);
}

#[test]
fn an_actor_document_can_carry_roles_in_its_extension() {
    let document = json!({
        "id": ACTOR,
        "type": "Person",
        "preferredUsername": "coffee_oishii",
        "roles": [
            { "name": "1年生", "color": null, "description": "", "displayOrder": 0 }
        ]
    });
    let facts = actor_facts(&document, "misskey.io");
    let roles = facts.roles.expect("actor extension roles");
    assert_eq!(roles.len(), 1);
    assert_eq!(roles[0].name, "1年生");
}

#[test]
fn a_misskey_answer_without_counts_leaves_them_unknown() {
    let shown = shown_user(&json!({ "username": "coffee_oishii", "notesCount": -1 }));
    assert_eq!(shown.followers_count, None);
    assert_eq!(
        shown.statuses_count, None,
        "a negative count is not a count"
    );
    assert_eq!(shown.fields, Vec::new());
    assert_eq!(shown.note, None);

    let zero = shown_user(&json!({
        "followersCount": 0,
        "followingCount": 0,
        "notesCount": 0
    }));
    assert_eq!(zero.followers_count, Some(0));
    assert_eq!(zero.following_count, Some(0));
    assert_eq!(zero.statuses_count, Some(0));
}

#[test]
fn an_outbox_page_yields_the_notes_and_boosts_it_publishes() {
    let note = json!({
        "type": "Create",
        "id": "https://misskey.io/notes/1/activity",
        "object": { "id": "https://misskey.io/notes/1", "type": "Note", "content": "hi" }
    });
    let page = json!({
        "type": "OrderedCollectionPage",
        "orderedItems": [
            note,
        {
                "type": "Announce",
                "id": "https://misskey.io/notes/2/activity",
                "published": "2026-01-02T00:00:00Z",
                "object": "https://other.test/notes/2"
            },
            {
                "type": "Announce",
                "object": { "id": "https://other.test/notes/3", "type": "Note" }
            },
            { "type": "Note", "id": "https://misskey.io/notes/4", "content": "bare" },
            { "type": "Create", "object": "https://misskey.io/notes/5" },
            { "type": "Like", "object": "https://misskey.io/notes/1" }
        ]
    });
    let items = page_items(&page);
    assert_eq!(items.len(), 4, "an unsupported activity is skipped");
    assert!(
        matches!(&items[0], OutboxItem::Note(value) if value["id"] == "https://misskey.io/notes/1")
    );
    assert_eq!(
        items[1],
        OutboxItem::Boost {
            activity_id: Some("https://misskey.io/notes/2/activity".to_owned()),
            target: "https://other.test/notes/2".to_owned(),
            published: Some("2026-01-02T00:00:00Z".to_owned()),
            embedded: None,
        }
    );
    assert_eq!(
        items[2],
        OutboxItem::Boost {
            activity_id: None,
            target: "https://other.test/notes/3".to_owned(),
            published: None,
            embedded: Some(json!({ "id": "https://other.test/notes/3", "type": "Note" })),
        },
        "an embedded boost object is kept so storing it costs no fetch"
    );
    assert!(
        matches!(&items[3], OutboxItem::Note(value) if value["id"] == "https://misskey.io/notes/4")
    );
}

#[test]
fn one_request_walks_one_outbox_page_unless_it_stored_nothing() {
    assert!(may_read_next(0, 0), "the first page is always read");
    assert!(
        !may_read_next(1, 12),
        "a page that stored statuses ends the request and leaves the next cursor"
    );
    assert!(
        !may_read_next(1, 4),
        "partial pages return immediately instead of filling to the page limit"
    );
    assert!(
        may_read_next(1, 0),
        "a page that stored nothing gets one fallback page while the outbox has more"
    );
    assert!(
        may_read_next(4, 0),
        "empty pages get fallback pages up to EMPTY_PAGE_FALLBACK_MAX while the outbox has more"
    );
    assert!(
        !may_read_next(5, 0),
        "the fallback is bounded, not a loop through the rest of the outbox"
    );
}

#[test]
fn one_profile_trigger_caps_background_outbox_walking_to_one_page() {
    assert_eq!(
        BACKGROUND_PAGES_PER_RUN, 1,
        "a profile read must not drain the outbox automatically"
    );
    assert!(
        !may_read_next(1, 20),
        "a page that stored rows leaves the rest for explicit older-page requests"
    );
}

#[test]
fn an_outbox_next_page_must_stay_on_the_accounts_own_origin() {
    let same = json!({ "next": "https://misskey.io/users/9abc/outbox?page=2" });
    assert_eq!(
        outbox_next(&same, ACTOR).as_deref(),
        Some("https://misskey.io/users/9abc/outbox?page=2")
    );
    let foreign = json!({ "next": "https://elsewhere.test/users/9abc/outbox?page=2" });
    assert_eq!(outbox_next(&foreign, ACTOR), None);
    let plain = json!({ "next": "http://misskey.io/users/9abc/outbox?page=2" });
    assert_eq!(outbox_next(&plain, ACTOR), None);
    let credentials = json!({ "next": "https://user:pass@misskey.io/outbox?page=2" });
    assert_eq!(outbox_next(&credentials, ACTOR), None);
    assert_eq!(outbox_next(&json!({ "totalItems": 3 }), ACTOR), None);
}

#[test]
fn a_backfilled_row_is_dated_by_its_publication_time() {
    let uri = "https://misskey.test/notes/1";
    let older = published_id(uri, Some("2026-01-01T00:00:00Z"));
    let newer = published_id(uri, Some("2026-02-01T00:00:00Z"));
    assert!(
        older < newer,
        "the row's place in an id-ordered page is when it was published"
    );
    assert_eq!(
        published_id(uri, Some("2026-01-01T00:00:00Z")),
        older,
        "the same canonical note and time always derive the same id"
    );
    assert_ne!(
        published_id("https://misskey.test/notes/2", Some("2026-01-01T00:00:00Z")),
        older,
        "another note at the same time is another id"
    );
    let unparseable = published_id(uri, Some("last tuesday"));
    let missing = published_id(uri, None);
    assert_eq!(
        unparseable, missing,
        "a missing or unreadable time lands on the Unix epoch, not a random id"
    );
    assert_eq!(
        published_id(uri, Some("2999-01-01T00:00:00Z")),
        unparseable,
        "a far-future date cannot pin a post to the top of the profile"
    );
    assert_eq!(
        missing
            .parse::<nodus_server_core::Id>()
            .expect("a valid ULID")
            .timestamp_ms(),
        0,
        "the unusable date sorts at the bottom"
    );
}

#[test]
fn a_boost_id_is_derived_from_the_announce_not_the_wrapped_note() {
    let target = "https://other.test/notes/1";
    let actor = "https://misskey.test/users/alice";
    let published = Some("2026-01-02T00:00:00Z");
    let announce = Some("https://misskey.test/notes/activity/1");
    let from_announce = boost_id(announce, actor, target, published);
    assert_eq!(
        from_announce,
        boost_id(announce, actor, target, published),
        "the same announcement always derives the same boost id"
    );
    assert_ne!(
        from_announce,
        published_id(target, published),
        "the boost wrapper never collides with the note it wraps"
    );
    let without_id = boost_id(None, actor, target, published);
    assert_eq!(
        without_id,
        boost_id(None, actor, target, published),
        "the fallback identity is deterministic too"
    );
    assert_ne!(
        without_id,
        boost_id(None, "https://misskey.test/users/bob", target, published),
        "another booster is another boost"
    );
    assert_ne!(
        without_id,
        boost_id(None, actor, "https://other.test/notes/2", published),
        "another boosted note is another boost"
    );
}

#[test]
fn a_boost_wrapper_uri_is_the_announce_activity_id_when_it_is_http() {
    let announce = "https://misskey.test/notes/activity/1";
    assert_eq!(boost_uri(Some(announce)), Some(announce));
    assert_eq!(
        boost_uri(None),
        None,
        "without an announce id the wrapper falls back to the original's URL"
    );
    assert_eq!(boost_uri(Some("")), None);
    assert_eq!(
        boost_uri(Some("urn:example:activity")),
        None,
        "a non-http activity id is not a usable canonical URL"
    );
}

#[test]
fn a_url_with_credentials_is_never_fetched() {
    assert!(fetchable_url("https://misskey.io/api/users/show").is_some());
    assert!(fetchable_url("https://user:secret@misskey.io/x").is_none());
    assert!(fetchable_url("not a url").is_none());
}

#[test]
fn a_misskey_users_show_answer_captures_pinned_notes() {
    let answer = json!({
        "username": "coffee_oishii",
        "pinnedNotes": [
            {
                "id": "p1",
                "uri": "https://misskey.io/notes/p1",
                "text": "pinned one",
                "emojis": { "blob": "https://misskey.io/emoji/blob.png" },
                "createdAt": "2026-01-01T00:00:00Z"
            },
            { "id": "p2", "text": "no uri" }
        ],
        "pinnedNoteIds": ["p2", "p3"]
    });
    let shown = shown_user(&answer);
    let pinned = shown.pinned.expect("pinnedNotes captured");
    assert_eq!(
        pinned.len(),
        2,
        "expanded notes take priority over the id list"
    );
    assert_eq!(pinned[0].id.as_deref(), Some("p1"));
    assert_eq!(
        pinned[0].uri.as_deref(),
        Some("https://misskey.io/notes/p1")
    );
    assert_eq!(
        pinned[0].note.as_ref().expect("expanded note")["text"],
        "pinned one"
    );
    assert_eq!(
        pinned_uri(&pinned[0], "https://misskey.io").as_deref(),
        Some("https://misskey.io/notes/p1")
    );
    assert_eq!(
        pinned_uri(&pinned[1], "https://misskey.io").as_deref(),
        Some("https://misskey.io/notes/p2"),
        "an expanded note without a uri falls back to its id on the account origin"
    );
}

#[test]
fn a_misskey_users_show_answer_falls_back_to_pinned_note_ids() {
    let shown = shown_user(&json!({ "pinnedNoteIds": ["a", "b", ""] }));
    let pinned = shown.pinned.expect("pinnedNoteIds captured");
    assert_eq!(pinned.len(), 2);
    assert!(pinned[0].note.is_none());
    assert_eq!(pinned[0].id.as_deref(), Some("a"));
    assert_eq!(
        pinned_uri(&pinned[0], "https://misskey.io").as_deref(),
        Some("https://misskey.io/notes/a")
    );

    let explicit_empty = shown_user(&json!({ "pinnedNotes": [], "pinnedNoteIds": [] }));
    assert!(
        explicit_empty.pinned.is_some_and(|pins| pins.is_empty()),
        "an explicit empty list clears the stored pins"
    );
    let unspecified = shown_user(&json!({ "username": "coffee_oishii" }));
    assert_eq!(
        unspecified.pinned, None,
        "a peer that names no pins leaves the stored pins alone"
    );
}

#[test]
fn a_misskey_users_show_answer_caps_its_pinned_notes() {
    let notes: Vec<_> = (0..(PINNED_NOTES_MAX + 5))
        .map(|index| json!({ "id": format!("n{index}") }))
        .collect();
    let shown = shown_user(&json!({ "pinnedNotes": notes }));
    assert_eq!(shown.pinned.expect("pinned").len(), PINNED_NOTES_MAX);
}

#[test]
fn an_actor_document_captures_the_featured_collection_url() {
    let document = json!({
        "id": ACTOR,
        "type": "Person",
        "featured": "https://misskey.io/users/9abc/collections/featured"
    });
    let facts = actor_facts(&document, "misskey.io");
    assert_eq!(
        facts.featured.as_deref(),
        Some("https://misskey.io/users/9abc/collections/featured")
    );

    let object = json!({
        "id": ACTOR,
        "type": "Person",
        "featured": { "id": "https://misskey.io/users/9abc/collections/featured" }
    });
    assert_eq!(
        actor_facts(&object, "misskey.io").featured.as_deref(),
        Some("https://misskey.io/users/9abc/collections/featured")
    );

    let fallback = json!({
        "id": ACTOR,
        "type": "Person",
        "pinned": "https://misskey.io/users/9abc/pinned"
    });
    assert_eq!(
        actor_facts(&fallback, "misskey.io").featured.as_deref(),
        Some("https://misskey.io/users/9abc/pinned")
    );

    let foreign = json!({
        "id": ACTOR,
        "type": "Person",
        "featured": "https://elsewhere.test/users/9abc/featured"
    });
    let facts = actor_facts(&foreign, "misskey.io");
    assert!(
        same_origin_url(facts.featured.as_deref().expect("featured"), ACTOR).is_none(),
        "a featured link on another host is rejected before it is fetched"
    );
}

#[test]
fn a_featured_collection_yields_its_pinned_note_uris() {
    let page = json!({
        "id": "https://misskey.io/users/9abc/collections/featured",
        "type": "OrderedCollectionPage",
        "orderedItems": [
            "https://misskey.io/notes/1",
            { "id": "https://misskey.io/notes/2", "type": "Note" },
            { "url": "https://misskey.io/notes/3" },
            { "href": "https://misskey.io/notes/4" },
            { "type": "Hashtag", "href": "https://misskey.io/tags/rust", "name": "#rust" },
            { "url": { "href": "https://misskey.io/notes/5" } },
            { "url": [{ "href": "https://misskey.io/notes/6" }] },
            "not a url",
            "https://user:secret@misskey.io/notes/7"
        ]
    });
    assert_eq!(
        featured_items(&page),
        vec![
            "https://misskey.io/notes/1".to_owned(),
            "https://misskey.io/notes/2".to_owned(),
            "https://misskey.io/notes/3".to_owned(),
            "https://misskey.io/notes/4".to_owned(),
            "https://misskey.io/notes/5".to_owned(),
            "https://misskey.io/notes/6".to_owned(),
        ]
    );

    let inline_first = json!({
        "type": "OrderedCollection",
        "first": {
            "type": "OrderedCollectionPage",
            "orderedItems": ["https://misskey.io/notes/7"]
        }
    });
    assert_eq!(
        featured_items(&inline_first),
        vec!["https://misskey.io/notes/7".to_owned()]
    );
    let single = json!({
        "type": "Collection",
        "items": { "id": "https://misskey.io/notes/8" }
    });
    assert_eq!(
        featured_items(&single),
        vec!["https://misskey.io/notes/8".to_owned()]
    );
}

#[test]
fn a_featured_collection_is_capped_and_follows_next_only_on_origin() {
    let items: Vec<_> = (0..(PINNED_NOTES_MAX + 4))
        .map(|index| json!(format!("https://misskey.io/notes/{index}")))
        .collect();
    assert_eq!(
        featured_items(&json!({ "orderedItems": items })).len(),
        PINNED_NOTES_MAX
    );

    let next = json!({ "next": "https://misskey.io/users/9abc/collections/featured?page=2" });
    assert_eq!(
        featured_next(&next, ACTOR)
            .map(|url| url.to_string())
            .as_deref(),
        Some("https://misskey.io/users/9abc/collections/featured?page=2")
    );
    let object_next = json!({
        "next": { "id": "https://misskey.io/users/9abc/collections/featured?page=3" }
    });
    assert_eq!(
        featured_next(&object_next, ACTOR)
            .map(|url| url.to_string())
            .as_deref(),
        Some("https://misskey.io/users/9abc/collections/featured?page=3")
    );
    let inline = json!({
        "type": "OrderedCollection",
        "first": {
            "type": "OrderedCollectionPage",
            "orderedItems": ["https://misskey.io/notes/1"],
            "next": "https://misskey.io/users/9abc/collections/featured?page=2"
        }
    });
    assert_eq!(
        featured_next(&inline, ACTOR)
            .map(|url| url.to_string())
            .as_deref(),
        Some("https://misskey.io/users/9abc/collections/featured?page=2")
    );
    assert_eq!(
        featured_next(
            &json!({ "next": "https://elsewhere.test/users/9abc/featured?page=2" }),
            ACTOR
        ),
        None
    );
    assert_eq!(
        featured_next(
            &json!({ "next": "https://user:pass@misskey.io/featured?page=2" }),
            ACTOR
        ),
        None
    );
}

#[test]
fn misskey_shown_user_parses_avatar_decorations_and_created_at() {
    let answer = json!({
        "username": "coffee_oishii",
        "createdAt": "2021-05-10T12:34:56Z",
        "avatarDecorations": [
            { "id": "d1", "url": "https://misskey.io/deco/1.png", "offsetX": 0.5 },
            { "id": "d1", "url": "https://misskey.io/deco/1.png", "showBelow": true }
        ]
    });
    let shown = shown_user(&answer);
    assert_eq!(
        shown.created_at.map(|dt| dt.to_rfc3339()),
        Some("2021-05-10T12:34:56+00:00".to_owned())
    );
    let decos = shown.avatar_decorations.expect("decorations parsed");
    assert_eq!(decos.len(), 2, "duplicate ids preserved");
    assert_eq!(decos[0].offset_x, 0.5);
    assert!(decos[1].show_below);

    let invalid = shown_user(&json!({ "createdAt": "not-a-date" }));
    assert_eq!(invalid.created_at, None);
    assert_eq!(invalid.avatar_decorations, None);
}

#[test]
fn actor_document_parses_avatar_decorations_from_extension() {
    let document = json!({
        "id": ACTOR,
        "type": "Person",
        "avatarDecorations": [
            { "id": "ext", "url": "https://misskey.io/deco/ext.png", "flipH": true }
        ]
    });
    let facts = actor_facts(&document, "misskey.io");
    let decos = facts.avatar_decorations.expect("decorations parsed");
    assert_eq!(decos.len(), 1);
    assert!(decos[0].flip_h);
}
