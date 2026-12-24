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
