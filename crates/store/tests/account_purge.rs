//! A tombstone purge erases every profile column, including roles and emojis.
//!
//! The due predicate has to name a column too: a tombstone whose only leftover state is
//! its roles or emojis must still be selected, or those columns would survive forever.

use chrono::{Duration, Utc};
use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::Store;
use sqlx::PgPool;

#[sqlx::test(migrations = "./migrations")]
async fn purge_due_erases_roles_and_emojis_even_when_they_are_the_only_leftovers(pool: PgPool) {
    let account = accounts::insert(
        &pool,
        &NewAccount {
            username: "leaver",
            display_name: "",
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("seed local account");
    let roles = serde_json::json!([
        {
            "name": "Rust",
            "color": null,
            "icon_url": null,
            "description": "",
            "badge": true
        }
    ]);
    let emojis = serde_json::json!([
        { "shortcode": "nsfw", "url": "https://social.test/emoji/nsfw.png" }
    ]);
    sqlx::query(
        "UPDATE account SET discoverable = false, indexable = false, roles = $1, emojis = $2 \
          WHERE id = $3",
    )
    .bind(&roles)
    .bind(&emojis)
    .bind(&account.id)
    .execute(&pool)
    .await
    .expect("seed roles and emojis");

    accounts::request_deletion(&pool, &account.id, Utc::now() - Duration::seconds(1))
        .await
        .expect("delete request")
        .expect("local account");
    let erased = accounts::purge_due(&pool, 100).await.expect("first purge");
    assert_eq!(erased, 1, "roles and emojis make the tombstone due");

    let row = Store::from_pool(pool.clone())
        .account(&account.id)
        .await
        .expect("read account")
        .expect("tombstone remains");
    assert_eq!(row.roles, serde_json::json!([]));
    assert_eq!(row.emojis, serde_json::json!([]));

    let again = accounts::purge_due(&pool, 100).await.expect("second purge");
    assert_eq!(again, 0, "purge must be idempotent");
}

#[sqlx::test(migrations = "./migrations")]
async fn purge_due_erases_profile_details_even_when_they_are_the_only_leftovers(pool: PgPool) {
    let account = accounts::insert(
        &pool,
        &NewAccount {
            username: "detail_leaver",
            display_name: "",
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("seed local account");
    sqlx::query(
        "UPDATE account SET discoverable = false, indexable = false, language = 'ja-JP', \
             location = 'Tokyo', birthday = '2000-01-01', \
             avatar_blurhash = 'LEHV6nWB2yk8pyo0adR*.7kCMdnj', \
             banner_blurhash = 'L6PZfSi_.AyE_3t7t7R**0o#DgR4' \
          WHERE id = $1",
    )
    .bind(&account.id)
    .execute(&pool)
    .await
    .expect("seed profile details");

    accounts::request_deletion(&pool, &account.id, Utc::now() - Duration::seconds(1))
        .await
        .expect("delete request")
        .expect("local account");
    let erased = accounts::purge_due(&pool, 100).await.expect("first purge");
    assert_eq!(erased, 1, "profile details make the tombstone due");

    let row = Store::from_pool(pool.clone())
        .account(&account.id)
        .await
        .expect("read account")
        .expect("tombstone remains");
    assert_eq!(row.language, None);
    assert_eq!(row.location, None);
    assert_eq!(row.birthday, None);
    assert_eq!(row.avatar_blurhash, None);
    assert_eq!(row.banner_blurhash, None);

    let again = accounts::purge_due(&pool, 100).await.expect("second purge");
    assert_eq!(again, 0, "purge must be idempotent");
}
