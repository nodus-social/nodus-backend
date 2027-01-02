//! The database-backed allowlist the image proxy consults before fetching a remote URL.
//!
//! Every stored source of remote image URLs is checked here: federated media mappings,
//! remote attachment metadata, account avatars/headers/emojis/roles/decorations, custom
//! and status emoji rows, reaction emoji maps, preview cards, and published style banners.

use serde_json::json;
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::media_refs::url_referenced;

async fn create_account(pool: &PgPool, label: &str) -> String {
    let username = format!("mediaref_{label}_{}", Id::new()).to_lowercase();
    accounts::insert(
        pool,
        &NewAccount {
            username: &username,
            display_name: &username,
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("insert account")
    .id
}

async fn insert_media(pool: &PgPool, account_id: &str, meta: serde_json::Value) -> String {
    let id = Id::new().to_string();
    let digest = format!("digest-{id}");
    sqlx::query(
        "INSERT INTO media_attachment (id, account_id, digest, content_type, size, meta) \
         VALUES ($1, $2, $3, 'image/png', 1, $4)",
    )
    .bind(&id)
    .bind(account_id)
    .bind(digest)
    .bind(meta)
    .execute(pool)
    .await
    .expect("insert media attachment");
    id
}

async fn insert_status(pool: &PgPool, account_id: &str) -> String {
    let id = Id::new().to_string();
    sqlx::query("INSERT INTO status (id, account_id, visibility) VALUES ($1, $2, 'public')")
        .bind(&id)
        .bind(account_id)
        .execute(pool)
        .await
        .expect("insert status");
    id
}

async fn assert_referenced(pool: &PgPool, url: &str) {
    assert!(
        url_referenced(pool, url).await.expect("lookup"),
        "expected {url} to be allowlisted"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn every_live_stored_media_source_is_allowlisted(pool: PgPool) {
    let account = create_account(&pool, "sources").await;
    let status = insert_status(&pool, &account).await;

    let attachment_url = "https://cdn.example/attachments/full.png";
    let media_id = insert_media(&pool, &account, json!({ "url": attachment_url })).await;

    let federated_url = "https://cdn.example/avatars/remote.png";
    sqlx::query("INSERT INTO federated_media_source (remote_url, media_id) VALUES ($1, $2)")
        .bind(federated_url)
        .bind(&media_id)
        .execute(&pool)
        .await
        .expect("insert federated source");

    let custom_emoji_url = "https://cdn.example/emoji/custom.png";
    sqlx::query("INSERT INTO custom_emoji (shortcode, host, url) VALUES ('custom', '', $1)")
        .bind(custom_emoji_url)
        .execute(&pool)
        .await
        .expect("insert custom emoji");

    let status_emoji_url = "https://cdn.example/emoji/status.png";
    sqlx::query("INSERT INTO status_emoji (status_id, shortcode, url) VALUES ($1, 'status', $2)")
        .bind(&status)
        .bind(status_emoji_url)
        .execute(&pool)
        .await
        .expect("insert status emoji");

    let reaction_emoji_url = "https://cdn.example/emoji/reaction.png";
    sqlx::query("UPDATE status SET remote_reaction_emojis = $2 WHERE id = $1")
        .bind(&status)
        .bind(json!({ ":reaction@remote.example:": reaction_emoji_url }))
        .execute(&pool)
        .await
        .expect("set reaction emojis");

    let avatar_url = "https://cdn.example/profile/avatar.png";
    let header_url = "https://cdn.example/profile/header.png";
    let account_emoji_url = "https://cdn.example/profile/emoji.png";
    let account_emoji_static_url = "https://cdn.example/profile/emoji-static.png";
    let role_icon_url = "https://cdn.example/profile/role.png";
    let decoration_url = "https://cdn.example/profile/decoration.png";
    sqlx::query(
        "UPDATE account SET avatar_url = $2, header_url = $3, emojis = $4, roles = $5, \
         avatar_decorations = $6 WHERE id = $1",
    )
    .bind(&account)
    .bind(avatar_url)
    .bind(header_url)
    .bind(json!([
        { "shortcode": "a", "url": account_emoji_url },
        { "shortcode": "b", "static_url": account_emoji_static_url }
    ]))
    .bind(json!([{ "name": "Role", "icon_url": role_icon_url }]))
    .bind(json!([{ "id": "deco", "url": decoration_url }]))
    .execute(&pool)
    .await
    .expect("set account profile URLs");

    let banner_top_url = "https://cdn.example/style/top.png";
    let banner_left_url = "https://cdn.example/style/left.png";
    let banner_right_url = "https://cdn.example/style/right.png";
    sqlx::query("INSERT INTO account_style_public (account_id, regions) VALUES ($1, $2)")
        .bind(&account)
        .bind(json!({
            "top": { "slots": [{ "url": banner_top_url }] },
            "left": { "slots": [{ "url": banner_left_url }] },
            "right": { "slots": [{ "url": banner_right_url }] }
        }))
        .execute(&pool)
        .await
        .expect("publish account style");

    let status_card_image = "https://cdn.example/preview/status-image.png";
    let status_card_favicon = "https://cdn.example/preview/status-favicon.ico";
    sqlx::query(
        "INSERT INTO status_link_preview (status_id, url, card) VALUES ($1, 'https://links.example/a', $2)",
    )
    .bind(&status)
    .bind(json!({ "image": status_card_image, "favicon": status_card_favicon }))
    .execute(&pool)
    .await
    .expect("insert status preview card");

    let cached_card_image = "https://cdn.example/preview/cached-image.png";
    let cached_card_favicon = "https://cdn.example/preview/cached-favicon.ico";
    sqlx::query("INSERT INTO link_preview_url (url, card) VALUES ('https://links.example/b', $1)")
        .bind(json!({ "image": cached_card_image, "favicon": cached_card_favicon }))
        .execute(&pool)
        .await
        .expect("insert cached preview card");

    for url in [
        attachment_url,
        federated_url,
        custom_emoji_url,
        status_emoji_url,
        reaction_emoji_url,
        avatar_url,
        header_url,
        account_emoji_url,
        account_emoji_static_url,
        role_icon_url,
        decoration_url,
        banner_top_url,
        banner_left_url,
        banner_right_url,
        status_card_image,
        status_card_favicon,
        cached_card_image,
        cached_card_favicon,
    ] {
        assert_referenced(&pool, url).await;
    }

    assert!(
        !url_referenced(&pool, "https://cdn.example/never-stored.png")
            .await
            .expect("lookup"),
        "an arbitrary internet URL is not allowlisted"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn deleted_statuses_and_accounts_drop_their_profile_references(pool: PgPool) {
    let account = create_account(&pool, "deleted").await;
    let status = insert_status(&pool, &account).await;

    let attachment_url = "https://cdn.example/attached/kept.png";
    let media_id = insert_media(&pool, &account, json!({ "url": attachment_url })).await;
    sqlx::query("UPDATE media_attachment SET status_id = $2 WHERE id = $1")
        .bind(&media_id)
        .bind(&status)
        .execute(&pool)
        .await
        .expect("attach media to status");

    let status_emoji_url = "https://cdn.example/status/emoji.png";
    sqlx::query("INSERT INTO status_emoji (status_id, shortcode, url) VALUES ($1, 'gone', $2)")
        .bind(&status)
        .bind(status_emoji_url)
        .execute(&pool)
        .await
        .expect("insert status emoji");

    let reaction_url = "https://cdn.example/status/reaction.png";
    sqlx::query("UPDATE status SET remote_reaction_emojis = $2 WHERE id = $1")
        .bind(&status)
        .bind(json!({ ":gone@remote.example:": reaction_url }))
        .execute(&pool)
        .await
        .expect("set reaction emojis");

    let status_card_image = "https://cdn.example/status/card.png";
    sqlx::query(
        "INSERT INTO status_link_preview (status_id, url, card) VALUES ($1, 'https://links.example/gone', $2)",
    )
    .bind(&status)
    .bind(json!({ "image": status_card_image }))
    .execute(&pool)
    .await
    .expect("insert status preview");

    let avatar_url = "https://cdn.example/deleted/avatar.png";
    let account_emoji_url = "https://cdn.example/deleted/emoji.png";
    let banner_url = "https://cdn.example/deleted/banner.png";
    sqlx::query(
        "UPDATE account SET avatar_url = $2, emojis = $3, deleted_at = now() WHERE id = $1",
    )
    .bind(&account)
    .bind(avatar_url)
    .bind(json!([{ "shortcode": "gone", "url": account_emoji_url }]))
    .execute(&pool)
    .await
    .expect("delete account");
    sqlx::query("INSERT INTO account_style_public (account_id, regions) VALUES ($1, $2)")
        .bind(&account)
        .bind(json!({ "top": { "slots": [{ "url": banner_url }] } }))
        .execute(&pool)
        .await
        .expect("publish deleted account style");
    sqlx::query("UPDATE status SET deleted_at = now() WHERE id = $1")
        .bind(&status)
        .execute(&pool)
        .await
        .expect("delete status");

    for url in [
        status_emoji_url,
        reaction_url,
        status_card_image,
        avatar_url,
        account_emoji_url,
        banner_url,
    ] {
        assert!(
            !url_referenced(&pool, url).await.expect("lookup"),
            "{url} belongs to a soft-deleted row and must not stay allowlisted"
        );
    }

    assert_referenced(&pool, attachment_url).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn misskey_default_reaction_emoji_urls_follow_stored_reaction_keys(pool: PgPool) {
    let account = create_account(&pool, "reaction").await;
    sqlx::query("UPDATE account SET domain = 'misskey.io', local = false WHERE id = $1")
        .bind(&account)
        .execute(&pool)
        .await
        .expect("make account remote");
    let status = insert_status(&pool, &account).await;
    sqlx::query("UPDATE status SET remote_reactions = $2 WHERE id = $1")
        .bind(&status)
        .bind(json!({
            ":kaaiine_unchikun@.:": 1,
            ":blobcat@other.example:": 2
        }))
        .execute(&pool)
        .await
        .expect("set stored reaction keys");

    assert_referenced(&pool, "https://misskey.io/emoji/kaaiine_unchikun.webp").await;
    assert_referenced(&pool, "https://other.example/emoji/blobcat.webp").await;
    assert!(
        !url_referenced(&pool, "https://misskey.io/emoji/not-a-stored-key.webp")
            .await
            .expect("lookup"),
        "an unrecorded default emoji URL stays refused"
    );
    assert!(
        !url_referenced(&pool, "https://third.example/emoji/kaaiine_unchikun.webp")
            .await
            .expect("lookup"),
        "the host must match the stored reaction key"
    );
    sqlx::query("UPDATE status SET deleted_at = now() WHERE id = $1")
        .bind(&status)
        .execute(&pool)
        .await
        .expect("delete status");
    assert!(
        !url_referenced(&pool, "https://misskey.io/emoji/kaaiine_unchikun.webp")
            .await
            .expect("lookup"),
        "a deleted status drops its derived reaction emoji URL"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn misskey_content_emoji_urls_require_a_matching_token_on_that_host(pool: PgPool) {
    let account = create_account(&pool, "content_emoji").await;
    sqlx::query("UPDATE account SET domain = 'misskey.io', local = false WHERE id = $1")
        .bind(&account)
        .execute(&pool)
        .await
        .expect("make account remote");
    let status = insert_status(&pool, &account).await;
    sqlx::query(
        "UPDATE status SET content = 'hello :blobcat: and :blob_cat:', \
                spoiler_text = 'cw :spoiler_emoji:' WHERE id = $1",
    )
    .bind(&status)
    .execute(&pool)
    .await
    .expect("set status text");
    let wildcard_probe = insert_status(&pool, &account).await;
    sqlx::query("UPDATE status SET content = ':onlyXunder:' WHERE id = $1")
        .bind(&wildcard_probe)
        .execute(&pool)
        .await
        .expect("set wildcard probe text");

    assert_referenced(&pool, "https://misskey.io/emoji/blobcat.webp").await;
    assert_referenced(&pool, "https://misskey.io/emoji/blob_cat.webp").await;
    assert_referenced(&pool, "https://misskey.io/emoji/spoiler_emoji.webp").await;
    assert!(
        !url_referenced(&pool, "https://misskey.io/emoji/only_under.webp")
            .await
            .expect("lookup"),
        "an underscore in a derived name is a literal token character, not a LIKE wildcard"
    );
    assert!(
        !url_referenced(&pool, "https://misskey.io/emoji/absent_token.webp")
            .await
            .expect("lookup"),
        "a token that appears in no status text stays refused"
    );
    assert!(
        !url_referenced(&pool, "https://other.example/emoji/blobcat.webp")
            .await
            .expect("lookup"),
        "the author account's domain must match the emoji URL host"
    );

    sqlx::query("UPDATE status SET deleted_at = now() WHERE id = $1")
        .bind(&status)
        .execute(&pool)
        .await
        .expect("delete status");
    assert!(
        !url_referenced(&pool, "https://misskey.io/emoji/blobcat.webp")
            .await
            .expect("lookup"),
        "a deleted status drops its derived content emoji URL"
    );
}
