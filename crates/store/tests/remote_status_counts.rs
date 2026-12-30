//! What a remote status count read stores, and what it must never overwrite.
//!
//! The remote counters live beside the local derived columns so a favourite or boost in
//! this instance recalculates only its own column and cannot clobber the origin's total;
//! these tests pin the `COALESCE` rule, the timestamp/failure throttle, and the guard that
//! keeps a local status untouched.

use chrono::Utc;
use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount, RemoteAccount};
use nodus_server_store::remote_counts::{self, RemoteStatusCounts};
use nodus_server_store::social;
use nodus_server_store::statuses::{self, NewRemoteStatus, NewStatus};
use nodus_server_store::Store;
use sqlx::PgPool;

async fn seed_remote(pool: &PgPool) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri: "https://remote.test/users/alice",
            username: "alice",
            domain: "remote.test",
            display_name: "Alice",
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
    .expect("seed remote actor")
    .id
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

async fn remote_note(pool: &PgPool, account_id: &str) -> String {
    let id = Id::new().to_string();
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &id,
            account_id,
            uri: "https://remote.test/notes/abc",
            content: "hi",
            content_html: "<p>hi</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: Utc::now(),
            language: None,
        },
    )
    .await
    .expect("store remote note")
    .id
}

fn counts(
    favourites: Option<i64>,
    reblogs: Option<i64>,
    replies: Option<i64>,
) -> RemoteStatusCounts {
    RemoteStatusCounts {
        favourites_count: favourites,
        reblogs_count: reblogs,
        replies_count: replies,
        reactions: None,
        reaction_emojis: None,
    }
}

async fn read(pool: &PgPool, id: &str) -> statuses::StatusRow {
    statuses::by_id(pool, id)
        .await
        .expect("read status")
        .expect("status exists")
}

#[sqlx::test(migrations = "./migrations")]
async fn fetched_counts_are_stored_beside_local_interactions(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let reader = seed_local(&pool, "reader").await;
    let status = remote_note(&pool, &author).await;
    social::favourite(&pool, &reader, &status)
        .await
        .expect("local favourite");

    let saved = remote_counts::save(&pool, &status, &counts(Some(28), Some(15), Some(4)))
        .await
        .expect("save counts")
        .expect("the id names a remote status");

    assert_eq!(saved.remote_favourites_count, Some(28));
    assert_eq!(saved.remote_reblogs_count, Some(15));
    assert_eq!(saved.remote_replies_count, Some(4));
    assert_eq!(
        saved.favourites_count, 1,
        "the local derived column keeps the local interaction"
    );
    assert!(saved.remote_counts_at.is_some());
    assert!(!saved.remote_counts_failed);

    let reopened = read(&pool, &status).await;
    assert_eq!(reopened.remote_favourites_count, Some(28));
    assert_eq!(reopened.remote_replies_count, Some(4));
    assert!(reopened.remote_counts_at.is_some());
    assert_eq!(
        Store::from_pool(pool.clone())
            .account(&author)
            .await
            .expect("read author")
            .expect("author exists")
            .statuses_count,
        1
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn a_partial_read_keeps_the_previously_stored_totals(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let status = remote_note(&pool, &author).await;
    remote_counts::save(&pool, &status, &counts(Some(28), Some(15), Some(4)))
        .await
        .expect("first save")
        .expect("remote status");

    let saved = remote_counts::save(&pool, &status, &counts(None, None, Some(5)))
        .await
        .expect("partial save")
        .expect("remote status");
    assert_eq!(saved.remote_favourites_count, Some(28));
    assert_eq!(saved.remote_reblogs_count, Some(15));
    assert_eq!(saved.remote_replies_count, Some(5));
}

#[sqlx::test(migrations = "./migrations")]
async fn inline_counts_are_kept_without_marking_the_row_refreshed(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let status = remote_note(&pool, &author).await;

    remote_counts::record_inline(&pool, &status, &counts(None, None, Some(3)))
        .await
        .expect("record inline");

    let row = read(&pool, &status).await;
    assert_eq!(row.remote_replies_count, Some(3));
    assert!(
        row.remote_counts_at.is_none(),
        "the rest of the counters still need a full read"
    );
    assert!(!row.remote_counts_failed);
}

#[sqlx::test(migrations = "./migrations")]
async fn a_failed_read_keeps_the_stored_counts_and_flags_the_row(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let status = remote_note(&pool, &author).await;
    remote_counts::save(&pool, &status, &counts(Some(28), Some(15), Some(4)))
        .await
        .expect("save counts")
        .expect("remote status");

    remote_counts::mark_failed(&pool, &status)
        .await
        .expect("mark failed");

    let row = read(&pool, &status).await;
    assert_eq!(row.remote_favourites_count, Some(28));
    assert_eq!(row.remote_reblogs_count, Some(15));
    assert_eq!(row.remote_replies_count, Some(4));
    assert!(row.remote_counts_at.is_some());
    assert!(
        row.remote_counts_failed,
        "the next read waits out the shorter retry window"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn a_local_status_is_never_written_through_the_remote_path(pool: PgPool) {
    let local = seed_local(&pool, "alice").await;
    let status = statuses::create(
        &pool,
        &NewStatus {
            id: &Id::new().to_string(),
            account_id: &local,
            content: "local",
            content_html: "<p>local</p>",
            content_source: Some("local"),
            content_format: "html",
            spoiler_text: "",
            visibility: "public",
            sensitive: false,
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            reblog_of_id: None,
            language: None,
        },
        &[],
        &[],
        &[],
    )
    .await
    .expect("store local status")
    .id;

    assert!(
        remote_counts::save(&pool, &status, &counts(Some(28), Some(15), Some(4)))
            .await
            .expect("save attempt")
            .is_none()
    );
    remote_counts::record_inline(&pool, &status, &counts(Some(28), None, None))
        .await
        .expect("inline attempt");
    remote_counts::mark_failed(&pool, &status)
        .await
        .expect("failure attempt");

    let row = read(&pool, &status).await;
    assert_eq!(row.remote_favourites_count, None);
    assert_eq!(row.remote_reblogs_count, None);
    assert_eq!(row.remote_replies_count, None);
    assert!(row.remote_counts_at.is_none());
    assert!(!row.remote_counts_failed);
}
