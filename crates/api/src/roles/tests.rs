//! Parsing, sanitisation and DTO shape of Misskey account roles/tags and avatar decorations.

use serde_json::{json, Map};

use super::{
    dto_decorations, dto_list, from_actor_extra, from_actor_extra_decorations, from_misskey_show,
    from_misskey_show_decorations, roles_need_upgrade, store_icon_blurhash, stored,
    stored_decorations, AccountRole, AvatarDecoration, ACCOUNT_ROLES_MAX_COUNT,
    ACCOUNT_ROLE_DESCRIPTION_MAX_CHARS, ACCOUNT_ROLE_NAME_MAX_CHARS, AVATAR_DECORATIONS_MAX_COUNT,
};

fn test_instance() -> nodus_server_core::instance::InstanceConfig {
    nodus_server_core::instance::InstanceConfig {
        domain: "social.test".to_owned(),
        base_url: "https://social.test".to_owned(),
        title: "Test".to_owned(),
        description: String::new(),
        contact_email: None,
        api_version: "4.3.0".to_owned(),
        version: "0.1.0".to_owned(),
        registrations_open: false,
    }
}

fn answer() -> serde_json::Value {
    json!({
        "roles": [
            {
                "id": "r2",
                "name": "Member",
                "color": "#abc",
                "iconUrl": "https://misskey.test/roles/member.png",
                "description": "Regular member",
                "displayOrder": 20
            },
            {
                "id": "r1",
                "name": "1年生",
                "color": null,
                "iconUrl": null,
                "description": "Misskey.ioを使い始めて0年経過",
                "displayOrder": 10
            }
        ],
        "badgeRoles": [
            {
                "id": "r1",
                "name": "1年生",
                "color": null,
                "iconUrl": null,
                "description": "Misskey.ioを使い始めて0年経過",
                "displayOrder": 10
            },
            {
                "id": "r0",
                "name": "Badge Only",
                "color": "#00FF00",
                "iconUrl": "https://misskey.test/roles/badge.png",
                "description": "Only in badgeRoles",
                "displayOrder": 5
            }
        ]
    })
}

#[test]
fn roles_and_badge_roles_merge_dedupe_and_sort_by_display_order() {
    let roles = from_misskey_show(&answer()).expect("the answer carries role lists");
    assert_eq!(roles.len(), 3, "the role shared by both lists appears once");
    assert_eq!(
        roles,
        vec![
            AccountRole {
                name: "Member".to_owned(),
                color: Some("#abc".to_owned()),
                icon_url: Some("https://misskey.test/roles/member.png".to_owned()),
                icon_blurhash: None,
                description: "Regular member".to_owned(),
                badge: false,
            },
            AccountRole {
                name: "1年生".to_owned(),
                color: None,
                icon_url: None,
                icon_blurhash: None,
                description: "Misskey.ioを使い始めて0年経過".to_owned(),
                badge: true,
            },
            AccountRole {
                name: "Badge Only".to_owned(),
                color: Some("#00FF00".to_owned()),
                icon_url: Some("https://misskey.test/roles/badge.png".to_owned()),
                icon_blurhash: None,
                description: "Only in badgeRoles".to_owned(),
                badge: true,
            },
        ]
    );
}

#[test]
fn absent_lists_keep_stored_roles_but_empty_lists_clear_them() {
    assert_eq!(from_misskey_show(&json!({ "username": "user" })), None);
    assert_eq!(
        from_misskey_show(&json!({ "roles": [], "badgeRoles": [] })),
        Some(Vec::new())
    );
    let only_badges = from_misskey_show(&json!({
        "badgeRoles": [{ "id": "b", "name": "Badge" }]
    }))
    .expect("badgeRoles alone is a role list");
    assert_eq!(
        only_badges,
        vec![AccountRole {
            name: "Badge".to_owned(),
            color: None,
            icon_url: None,
            icon_blurhash: None,
            description: String::new(),
            badge: true,
        }]
    );
}

#[test]
fn unsafe_colors_urls_and_names_are_sanitised() {
    let roles = from_misskey_show(&json!({
        "roles": [
            {
                "id": "ok",
                "name": "  <b>Staff</b> & Friends\u{0}  ",
                "color": "#A1B2C3",
                "iconUrl": "https://misskey.test/roles/staff.png",
                "description": "<p>Hi <script>alert(1)</script>&amp; bye</p>"
            },
            {
                "id": "bad-urls",
                "name": "Bad URLs",
                "color": "red; background:url(javascript:alert(1))",
                "iconUrl": "javascript:alert(1)",
                "description": 42
            },
            {
                "id": "creds",
                "name": "Credentialed",
                "color": "#12345",
                "iconUrl": "https://user:pass@misskey.test/roles/cred.png",
                "description": "kept"
            },
            {
                "id": "data",
                "name": "Data URL",
                "color": "",
                "iconUrl": "data:image/png;base64,AAAA",
                "description": "kept"
            },
            { "id": "empty-name", "name": "   ", "description": "dropped" }
        ]
    }))
    .expect("role list");

    assert_eq!(roles.len(), 4, "the empty-named role is dropped");
    assert_eq!(roles[0].name, "Staff & Friends");
    assert_eq!(roles[0].color.as_deref(), Some("#A1B2C3"));
    assert_eq!(
        roles[0].icon_url.as_deref(),
        Some("https://misskey.test/roles/staff.png")
    );
    assert_eq!(roles[0].description, "Hi & bye");
    assert_eq!(
        dto_list(&stored(&roles), &test_instance())[0]["name"],
        serde_json::json!("Staff & Friends"),
        "the DTO carries the plain text unchanged, not HTML-escaped"
    );
    assert_eq!(roles[1].color, None);
    assert_eq!(roles[1].icon_url, None);
    assert_eq!(roles[1].description, "");
    assert_eq!(roles[2].name, "Credentialed");
    assert_eq!(roles[2].color, None, "a five-digit hex is not a colour");
    assert_eq!(roles[2].icon_url, None, "a credentialed URL is dropped");
    assert_eq!(roles[3].name, "Data URL");
    assert_eq!(roles[3].color, None);
    assert_eq!(roles[3].icon_url, None);
}

#[test]
fn names_and_descriptions_are_capped() {
    let long_name = "n".repeat(ACCOUNT_ROLE_NAME_MAX_CHARS + 20);
    let long_description = "d".repeat(ACCOUNT_ROLE_DESCRIPTION_MAX_CHARS + 20);
    let roles = from_misskey_show(&json!({
        "roles": [
            { "name": long_name, "description": long_description }
        ]
    }))
    .expect("role list");
    assert_eq!(roles.len(), 1);
    assert_eq!(roles[0].name.chars().count(), ACCOUNT_ROLE_NAME_MAX_CHARS);
    assert_eq!(
        roles[0].description.chars().count(),
        ACCOUNT_ROLE_DESCRIPTION_MAX_CHARS
    );
}

#[test]
fn roles_are_capped_after_sorting_and_missing_order_comes_last() {
    let highest = ACCOUNT_ROLES_MAX_COUNT + 19;
    let mut roles: Vec<serde_json::Value> = (0..ACCOUNT_ROLES_MAX_COUNT + 20)
        .map(|index| json!({ "id": format!("r{index}"), "name": format!("Role {index}"), "displayOrder": index }))
        .collect();
    roles.push(json!({ "id": "no-order", "name": "No Order" }));
    let merged = from_misskey_show(&json!({ "roles": roles })).expect("role list");
    assert_eq!(merged.len(), ACCOUNT_ROLES_MAX_COUNT);
    assert_eq!(
        merged[0].name,
        format!("Role {highest}"),
        "a high displayOrder beyond the cap still sorts first"
    );
    assert!(
        merged.iter().all(|role| role.name != "No Order"),
        "an entry without displayOrder sorts after every ordered role"
    );
}

#[test]
fn stored_json_and_dto_share_the_documented_shape() {
    let roles = from_misskey_show(&answer()).expect("role list");
    let stored = stored(&roles);
    assert_eq!(
        stored[0],
        json!({
            "name": "Member",
            "color": "#abc",
            "icon_url": "https://misskey.test/roles/member.png",
            "icon_blurhash": null,
            "description": "Regular member",
            "badge": false,
        })
    );
    let dto = dto_list(&stored, &test_instance());
    assert_eq!(dto.len(), stored.as_array().expect("stored array").len());
    assert_eq!(dto[0]["name"], stored[0]["name"]);
    assert_eq!(dto[0]["color"], stored[0]["color"]);
    assert_eq!(dto[0]["icon_url"], json!(null));
    assert_eq!(dto[0]["description"], stored[0]["description"]);
    assert_eq!(dto[0]["badge"], stored[0]["badge"]);
    assert_eq!(
        dto_list(
            &json!([{ "name": "" }, { "description": "no name" }]),
            &test_instance()
        ),
        Vec::<serde_json::Value>::new()
    );
}

#[test]
fn icon_blurhash_is_serialized_and_falls_back_to_cache() {
    let roles = from_misskey_show(&json!({
        "roles": [{
            "id": "b1",
            "name": "Verified",
            "iconUrl": "https://misskey.test/roles/verified.png",
            "iconBlurhash": "LEHV6nWB2yk8pyo0adR*.7kCMdnj"
        }]
    }))
    .expect("role list");
    let persisted = stored(&roles);
    assert_eq!(
        persisted[0]["icon_blurhash"],
        "LEHV6nWB2yk8pyo0adR*.7kCMdnj"
    );
    // Un-federated external role icon URLs are scrubbed from DTO output; local ones pass through.
    assert_eq!(
        dto_list(&persisted, &test_instance())[0]["icon_url"],
        json!(null)
    );
    assert_eq!(
        dto_list(&persisted, &test_instance())[0]["icon_blurhash"],
        "LEHV6nWB2yk8pyo0adR*.7kCMdnj"
    );
    assert!(!roles_need_upgrade(&persisted));

    let local_persisted = json!([{
        "name": "LocalIcon",
        "icon_url": "https://social.test/media/01J00000000000000000000001",
        "icon_blurhash": "LEHV6nWB2yk8pyo0adR*.7kCMdnj",
        "description": "",
        "badge": true
    }]);
    assert_eq!(
        dto_list(&local_persisted, &test_instance())[0]["icon_url"],
        "https://social.test/media/01J00000000000000000000001"
    );

    let stale = json!([{
        "name": "Cached",
        "icon_url": "https://misskey.test/roles/cached-icon-test.png",
        "description": "",
        "badge": true
    }]);
    assert!(roles_need_upgrade(&stale));
    store_icon_blurhash(
        "https://misskey.test/roles/cached-icon-test.png",
        Some("L6PZfSi_.AyE_3t7t7R**0o#DgR4".to_owned()),
    );
    assert_eq!(
        dto_list(&stale, &test_instance())[0]["icon_blurhash"],
        "L6PZfSi_.AyE_3t7t7R**0o#DgR4"
    );
}

#[test]
fn eighteen_plus_badge_roles_keep_plain_names_and_display_order() {
    let roles = from_misskey_show(&json!({
        "roles": [
            {
                "id": "adult",
                "name": "18+",
                "color": "#ff0000",
                "description": "Adults only",
                "displayOrder": 20
            },
            {
                "id": "member",
                "name": "Member",
                "description": "plain",
                "displayOrder": 30
            }
        ],
        "badgeRoles": [
            {
                "id": "adult",
                "name": "18+",
                "color": "#ff0000",
                "description": "Adults only",
                "displayOrder": 20
            },
            {
                "id": "crossed",
                "name": "crossed-18",
                "description": "Crossed 18",
                "displayOrder": 10
            }
        ]
    }))
    .expect("the answer carries role lists");
    assert_eq!(
        roles,
        vec![
            AccountRole {
                name: "Member".to_owned(),
                color: None,
                icon_url: None,
                icon_blurhash: None,
                description: "plain".to_owned(),
                badge: false,
            },
            AccountRole {
                name: "18+".to_owned(),
                color: Some("#ff0000".to_owned()),
                icon_url: None,
                icon_blurhash: None,
                description: "Adults only".to_owned(),
                badge: true,
            },
            AccountRole {
                name: "crossed-18".to_owned(),
                color: None,
                icon_url: None,
                icon_blurhash: None,
                description: "Crossed 18".to_owned(),
                badge: true,
            },
        ]
    );
}

#[test]
fn an_actor_extension_uses_the_same_role_shape() {
    let mut extra = Map::new();
    extra.insert(
        "roles".to_owned(),
        json!([{ "name": "Extended", "color": "#fff", "displayOrder": 1 }]),
    );
    let roles = from_actor_extra(&extra).expect("extension roles");
    assert_eq!(
        roles,
        vec![AccountRole {
            name: "Extended".to_owned(),
            color: Some("#fff".to_owned()),
            icon_url: None,
            icon_blurhash: None,
            description: String::new(),
            badge: false,
        }]
    );
    assert_eq!(from_actor_extra(&Map::new()), None);
}

#[test]
fn avatar_decorations_preserve_duplicate_ids() {
    let items: Vec<_> = (0..5)
        .map(|i| {
            json!({
                "id": "same-deco",
                "url": "https://social.test/media/01J00000000000000000000002",
                "angle": f64::from(i) * 0.1,
                "flipH": i % 2 == 1,
                "offsetX": 0.25,
                "offsetY": -0.25,
                "showBelow": i == 4
            })
        })
        .collect();
    let parsed = from_misskey_show_decorations(&json!({ "avatarDecorations": items }))
        .expect("decorations present");
    assert_eq!(parsed.len(), 5, "duplicate ids must be preserved");
    assert!(parsed.iter().all(|d| d.id.as_deref() == Some("same-deco")));
    assert!(parsed[1].flip_h);
    assert!(!parsed[0].flip_h);
    assert!(parsed[4].show_below);

    let persisted = stored_decorations(&parsed);
    let dto = dto_decorations(&persisted, &test_instance());
    assert_eq!(dto.len(), 5);
    assert_eq!(dto[4]["show_below"], true);
    assert_eq!(dto[1]["flip_h"], true);

    let external = json!([{
        "id": "ext",
        "url": "https://misskey.test/deco/external.png"
    }]);
    assert!(dto_decorations(&external, &test_instance()).is_empty());
}

#[test]
fn avatar_decorations_clamp_offsets_sanitize_urls_and_cap_count() {
    let mut items = vec![
        json!({
            "id": "clamped",
            "url": "https://misskey.test/deco/a.png",
            "angle": 1.5,
            "offsetX": 99.0,
            "offsetY": -42.5,
            "flip_h": true,
            "show_below": true
        }),
        json!({
            "id": "bad-url",
            "url": "javascript:alert(1)"
        }),
        json!({
            "id": "cred-url",
            "url": "https://user:pass@misskey.test/deco/b.png"
        }),
    ];
    for i in 0..20 {
        items.push(json!({
            "id": format!("d{i}"),
            "url": "https://misskey.test/deco/extra.png"
        }));
    }
    let mut extra = Map::new();
    extra.insert("avatarDecorations".to_owned(), json!(items));
    let parsed = from_actor_extra_decorations(&extra).expect("decorations present");
    assert_eq!(parsed.len(), AVATAR_DECORATIONS_MAX_COUNT);
    assert_eq!(parsed[0].offset_x, 1.0);
    assert_eq!(parsed[0].offset_y, -1.0);
    assert!(parsed[0].flip_h);
    assert!(parsed[0].show_below);
    assert!(parsed.iter().all(|d| d.id.as_deref() != Some("bad-url")));
    assert!(parsed.iter().all(|d| d.id.as_deref() != Some("cred-url")));

    let non_finite = stored_decorations(&[AvatarDecoration {
        id: Some("nf".to_owned()),
        url: "https://misskey.test/deco/nf.png".to_owned(),
        angle: f64::NAN,
        flip_h: false,
        offset_x: f64::INFINITY,
        offset_y: f64::NEG_INFINITY,
        show_below: false,
    }]);
    assert_eq!(non_finite[0]["angle"], 0.0);
    assert_eq!(non_finite[0]["offset_x"], 0.0);
    assert_eq!(non_finite[0]["offset_y"], 0.0);

    assert_eq!(from_misskey_show_decorations(&json!({})), None);
    assert_eq!(
        from_misskey_show_decorations(&json!({ "avatarDecorations": [] })),
        Some(Vec::new())
    );
}
