//! Local account tags stored in `account.roles`.
//!
//! `set_local_tags` is the credentials endpoint's write seam: it touches only a live local
//! account, so a remote profile's roles (and a tombstone) are never rewritten by it.

use nodus_server_store::accounts::{self, NewAccount, RemoteAccount, RemoteBackfill};
use nodus_server_store::Store;
use sqlx::PgPool;

fn local_tags() -> serde_json::Value {
    serde_json::json!([
        {
            "name": "Rust",
            "color": null,
            "icon_url": null,
            "description": "",
            "badge": true
        }
    ])
}

async fn seed_local(pool: &PgPool, username: &str) -> String {
    accounts::insert(
        pool,
        &NewAccount {
            username,
            display_name: username,
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("seed local account")
    .id
}

async fn seed_remote(pool: &PgPool, uri: &str) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri,
            username: "remote",
            domain: "remote.test",
            display_name: "Remote",
            note: "",
            avatar_url: None,
            header_url: None,
            inbox_url: None,
            shared_inbox_url: None,
            public_key_pem: None,
            locked: false,
            bot: false,
        },
    )
    .await
    .expect("seed remote account")
    .id
}

async fn read_account(pool: &PgPool, id: &str) -> accounts::AccountRow {
    Store::from_pool(pool.clone())
        .account(id)
        .await
        .expect("read account")
        .expect("account exists")
}

#[sqlx::test(migrations = "./migrations")]
async fn set_local_tags_replaces_and_clears_a_local_account(pool: PgPool) {
    let id = seed_local(&pool, "alice").await;
    let tags = local_tags();
    let row = accounts::set_local_tags(&pool, &id, &tags)
        .await
        .expect("set local tags")
        .expect("the id names a local account");
    assert_eq!(row.roles, tags);

    let cleared = accounts::set_local_tags(&pool, &id, &serde_json::json!([]))
        .await
        .expect("clear local tags")
        .expect("the id names a local account");
    assert_eq!(cleared.roles, serde_json::json!([]));
}

#[sqlx::test(migrations = "./migrations")]
async fn set_local_tags_never_writes_a_remote_account(pool: PgPool) {
    let id = seed_remote(&pool, "https://remote.test/users/alice").await;
    let written = accounts::set_local_tags(&pool, &id, &local_tags())
        .await
        .expect("attempt to set remote tags");
    assert!(
        written.is_none(),
        "the update is scoped to local rows, so a remote account's roles stay remote-owned"
    );
    assert_eq!(read_account(&pool, &id).await.roles, serde_json::json!([]));
}

#[sqlx::test(migrations = "./migrations")]
async fn a_remote_backfill_never_overwrites_local_tags(pool: PgPool) {
    let id = seed_local(&pool, "bob").await;
    let tags = local_tags();
    accounts::set_local_tags(&pool, &id, &tags)
        .await
        .expect("set local tags");

    let remote_roles = serde_json::json!([
        { "name": "Member", "color": null, "icon_url": null, "description": "", "badge": false }
    ]);
    let saved = accounts::save_remote_backfill(
        &pool,
        &id,
        &RemoteBackfill {
            roles: Some(&remote_roles),
            ..RemoteBackfill::default()
        },
    )
    .await
    .expect("attempt remote backfill");
    assert!(saved.is_none(), "the remote path is scoped to remote rows");
    assert_eq!(
        read_account(&pool, &id).await.roles,
        tags,
        "a local account's owner-set tags survive a remote write attempt"
    );
}
