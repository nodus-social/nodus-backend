//! A bearer token's `last_used_at` is display metadata, not a security clock.
//!
//! The settings page reads it to say when an application last acted. It must stay true
//! to a coarse interval, but a client that reuses one token must not make every request
//! take the same row lock just to move the timestamp.

use chrono::{Duration, Utc};
use sha2::{Digest, Sha256};
use sqlx::PgPool;

use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::apps;

/// A local account with one live OAuth token; returns the token digest.
async fn issue_token(pool: &PgPool) -> String {
    let account = accounts::insert(
        pool,
        &NewAccount {
            username: "tokenused",
            display_name: "tokenused",
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("insert account")
    .id;

    apps::register(
        pool,
        "app-1",
        "client-1",
        "unused",
        "Test app",
        None,
        &["urn:ietf:wg:oauth:2.0:oob".to_owned()],
        &["read".to_owned()],
    )
    .await
    .expect("register app");

    let token = "secret-token";
    let digest = format!("{:x}", Sha256::digest(token.as_bytes()));
    sqlx::query(
        "INSERT INTO oauth_token (id, app_id, account_id, token_hash, scopes) \
         VALUES ('token-1', 'app-1', $1, $2, ARRAY['read'])",
    )
    .bind(&account)
    .bind(&digest)
    .execute(pool)
    .await
    .expect("insert token");
    digest
}

async fn stamp(pool: &PgPool, digest: &str) -> chrono::DateTime<Utc> {
    sqlx::query_scalar("SELECT last_used_at FROM oauth_token WHERE token_hash = $1")
        .bind(digest)
        .fetch_one(pool)
        .await
        .expect("stored last_used_at")
}

async fn make_stale(pool: &PgPool, digest: &str) {
    sqlx::query(
        "UPDATE oauth_token SET last_used_at = now() - interval '10 minutes' \
         WHERE token_hash = $1",
    )
    .bind(digest)
    .execute(pool)
    .await
    .expect("make the stamp stale");
}

#[sqlx::test(migrations = "./migrations")]
async fn last_used_at_advances_once_inside_the_interval(pool: PgPool) {
    let digest = issue_token(&pool).await;
    make_stale(&pool, &digest).await;

    assert!(accounts::verify_token(&pool, &digest)
        .await
        .expect("first use")
        .is_some());
    let first = stamp(&pool, &digest).await;
    assert!(
        first > Utc::now() - Duration::seconds(30),
        "a stale stamp moves on the next use: {first}"
    );

    // A second request inside the interval authenticates against the same value. On the
    // old unconditional UPDATE this second call overwrote `first`, which is the write
    // every request took the row lock for.
    assert!(accounts::verify_token(&pool, &digest)
        .await
        .expect("second use")
        .is_some());
    let second = stamp(&pool, &digest).await;
    assert_eq!(
        first, second,
        "a second request in the same interval does not write"
    );

    make_stale(&pool, &digest).await;
    assert!(accounts::verify_token(&pool, &digest)
        .await
        .expect("third use")
        .is_some());
    let third = stamp(&pool, &digest).await;
    assert!(third > first, "the stamp moves again once it is stale");
}

#[sqlx::test(migrations = "./migrations")]
async fn a_held_last_used_at_lock_does_not_block_authentication(pool: PgPool) {
    let digest = issue_token(&pool).await;

    // A fresh stamp is what a request inside the interval finds. The old code rewrote the
    // row unconditionally, so it queued behind any writer holding this row's lock.
    sqlx::query("UPDATE oauth_token SET last_used_at = now() WHERE token_hash = $1")
        .bind(&digest)
        .execute(&pool)
        .await
        .expect("fresh stamp");

    let mut held = pool.begin().await.expect("begin holder");
    sqlx::query("UPDATE oauth_token SET last_used_at = now() WHERE token_hash = $1")
        .bind(&digest)
        .execute(&mut *held)
        .await
        .expect("hold the row lock");

    let resolved = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        accounts::verify_token(&pool, &digest),
    )
    .await;

    // Release the row before asserting so a failure reports cleanly.
    held.rollback().await.expect("release holder");

    let resolved = resolved
        .expect("authentication waited on the held last_used_at lock")
        .expect("verify token");
    assert!(resolved.is_some(), "the token still authenticates");
}
