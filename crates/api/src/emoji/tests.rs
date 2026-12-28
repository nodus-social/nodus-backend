//! Parsing and sanitisation rules for remote custom emoji.

use serde_json::json;

use super::{
    from_misskey_map, from_pairs, from_tags, stored, CustomEmoji, CUSTOM_EMOJI_MAX_COUNT,
    CUSTOM_EMOJI_SHORTCODE_MAX_CHARS, CUSTOM_EMOJI_URL_MAX_BYTES,
};

#[test]
fn actor_tags_parse_with_and_without_surrounding_colons() {
    let tags = json!([
        {"type": "Emoji", "name": ":nsfw:", "icon": {"type": "Image", "url": "https://remote.test/emoji/nsfw.png"}},
        {"type": "Emoji", "name": "blob", "icon": {"type": "Image", "url": "https://remote.test/emoji/blob.png"}},
        {"type": "Hashtag", "name": "#rust"}
    ]);
    assert_eq!(
        from_tags(Some(&tags)),
        vec![
            CustomEmoji {
                shortcode: "nsfw".to_owned(),
                url: "https://remote.test/emoji/nsfw.png".to_owned(),
            },
            CustomEmoji {
                shortcode: "blob".to_owned(),
                url: "https://remote.test/emoji/blob.png".to_owned(),
            },
        ]
    );
}

#[test]
fn a_single_tag_object_and_href_icon_are_read_too() {
    let tag = json!({
        "type": "Emoji",
        "name": ":role_nsfw:",
        "icon": {"type": "Image", "href": "https://remote.test/emoji/role.png"}
    });
    assert_eq!(
        from_tags(Some(&tag)),
        vec![CustomEmoji {
            shortcode: "role_nsfw".to_owned(),
            url: "https://remote.test/emoji/role.png".to_owned(),
        }]
    );
}

#[test]
fn misskey_users_show_emoji_map_becomes_entries() {
    let map = json!({
        "nsfw": "https://remote.test/emoji/nsfw.png",
        "blob": "https://remote.test/emoji/blob.png",
    });
    let emojis = from_misskey_map(Some(&map));
    assert_eq!(emojis.len(), 2);
    assert!(emojis.contains(&CustomEmoji {
        shortcode: "nsfw".to_owned(),
        url: "https://remote.test/emoji/nsfw.png".to_owned(),
    }));
    assert_eq!(from_misskey_map(Some(&json!([]))), Vec::new());
}

#[test]
fn unsafe_urls_and_shortcodes_are_dropped() {
    let long_fill = "a".repeat(CUSTOM_EMOJI_URL_MAX_BYTES);
    let too_long_url = format!("https://remote.test/{long_fill}");
    let long_name = "a".repeat(CUSTOM_EMOJI_SHORTCODE_MAX_CHARS + 1);
    let too_long_name = format!(":{long_name}:");
    let tags = json!([
        {"type": "Emoji", "name": ":ok:", "icon": {"url": "https://remote.test/ok.png"}},
        {"type": "Emoji", "name": ":script:", "icon": {"url": "javascript:alert(1)"}},
        {"type": "Emoji", "name": ":data:", "icon": {"url": "data:image/png;base64,AAAA"}},
        {"type": "Emoji", "name": ":ftp:", "icon": {"url": "ftp://remote.test/f.emoji"}},
        {"type": "Emoji", "name": ":creds:", "icon": {"url": "https://user:pass@remote.test/cred.png"}},
        {"type": "Emoji", "name": ":bad name:", "icon": {"url": "https://remote.test/bad.png"}},
        {"type": "Emoji", "name": "::", "icon": {"url": "https://remote.test/empty.png"}},
        {"type": "Emoji", "name": ":long:", "icon": {"url": too_long_url}},
        {"type": "Emoji", "name": too_long_name, "icon": {"url": "https://remote.test/long.png"}},
    ]);
    assert_eq!(
        from_tags(Some(&tags)),
        vec![CustomEmoji {
            shortcode: "ok".to_owned(),
            url: "https://remote.test/ok.png".to_owned(),
        }]
    );
}

#[test]
fn duplicates_keep_the_first_and_the_list_is_capped() {
    let pairs = (0..CUSTOM_EMOJI_MAX_COUNT + 20).map(|index| {
        (
            format!("e{index}"),
            format!("https://remote.test/emoji/{index}.png"),
        )
    });
    let mut pairs: Vec<(String, String)> = pairs.collect();
    pairs.push((
        "e0".to_owned(),
        "https://remote.test/emoji/replaced.png".to_owned(),
    ));
    let emojis = from_pairs(pairs);
    assert_eq!(emojis.len(), CUSTOM_EMOJI_MAX_COUNT);
    assert_eq!(emojis[0].url, "https://remote.test/emoji/0.png");
}

#[test]
fn the_stored_shape_contains_only_shortcode_and_url() {
    let emojis = from_pairs([("nsfw", "https://remote.test/emoji/nsfw.png")]);
    assert_eq!(
        stored(&emojis),
        json!([{"shortcode": "nsfw", "url": "https://remote.test/emoji/nsfw.png"}])
    );
}

#[test]
fn a_misskey_origin_placeholder_resolves_to_the_origin_host() {
    assert_eq!(
        super::qualified("blob@.", Some("misskey.test")),
        "blob@misskey.test"
    );
    assert_eq!(super::qualified("blob@.", None), "blob@.");
    assert_eq!(
        super::qualified("blob@other.test", Some("misskey.test")),
        "blob@other.test"
    );
}
