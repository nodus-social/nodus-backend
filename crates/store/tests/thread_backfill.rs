//! The throttle table and the late parent link a remote-thread backfill relies on.
//!
//! These tests run against a migrated PostgreSQL schema (`#[sqlx::test]`) like the rest of
//! the store integration tests; a checkout without a database skips them rather than
//! failing compilation.

use chrono::{Duration, Utc};
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, RemoteAccount};
use nodus_server_store::remote_thread_backfill::{self, RETRY_AFTER_FAILURE, TTL};
use nodus_server_store::statuses::{self, NewRemoteStatus};

const ACTOR: &str = "https://remote.test/users/alice";
const NOTE: &str = "https://remote.test/notes/1";
const PARENT: &str = "https://remote.test/notes/0";

async fn seed_remote(pool: &PgPool) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri: ACTOR,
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

async fn store_note(pool: &PgPool, account_id: &str, uri: &str, parent_id: Option<&str>) -> String {
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &Id::new().to_string(),
            account_id,
            uri,
            content: "hi",
            content_html: "<p>hi</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: parent_id,
            in_reply_to_account_id: parent_id.map(|_| account_id),
            created_at: Utc::now(),
            language: None,
        },
    )
    .await
    .expect("store remote note")
    .id
}

#[sqlx::test(migrations = "./migrations")]
async fn thread_backfill_state_throttles_then_retries(pool: PgPool) {
    let account = seed_remote(&pool).await;
    let status = store_note(&pool, &account, NOTE, None).await;

    assert!(remote_thread_backfill::state(&pool, &status)
        .await
        .expect("read state")
        .is_none());
    assert!(remote_thread_backfill::due(&pool, &status)
        .await
        .expect("never attempted is due"));

    remote_thread_backfill::mark_complete(&pool, &status)
        .await
        .expect("mark complete");
    let saved = remote_thread_backfill::state(&pool, &status)
        .await
        .expect("read state")
        .expect("row written");
    assert!(!saved.failed);
    assert_eq!(saved.last_error, None);
    assert!(!remote_thread_backfill::due(&pool, &status)
        .await
        .expect("fresh success is not due"));

    // A completion older than the TTL is asked again.
    let stale = Utc::now() - TTL - Duration::seconds(1);
    sqlx::query("UPDATE remote_thread_backfill SET fetched_at = $1 WHERE status_id = $2")
        .bind(stale)
        .bind(&status)
        .execute(&pool)
        .await
        .expect("backdate completion");
    assert!(remote_thread_backfill::due(&pool, &status)
        .await
        .expect("stale success is due"));

    remote_thread_backfill::mark_failed(&pool, &status, "peer did not answer")
        .await
        .expect("mark failed");
    let failed = remote_thread_backfill::state(&pool, &status)
        .await
        .expect("read state")
        .expect("row written");
    assert!(failed.failed);
    assert_eq!(failed.last_error.as_deref(), Some("peer did not answer"));
    assert!(!remote_thread_backfill::due(&pool, &status)
        .await
        .expect("a fresh failure waits out the retry window"));

    // A failure older than the retry window is asked again, long before the full TTL.
    let retryable = Utc::now() - RETRY_AFTER_FAILURE - Duration::seconds(1);
    sqlx::query("UPDATE remote_thread_backfill SET fetched_at = $1 WHERE status_id = $2")
        .bind(retryable)
        .bind(&status)
        .execute(&pool)
        .await
        .expect("backdate failure");
    assert!(remote_thread_backfill::due(&pool, &status)
        .await
        .expect("expired failure is due"));

    remote_thread_backfill::mark_complete(&pool, &status)
        .await
        .expect("clear failure");
    let cleared = remote_thread_backfill::state(&pool, &status)
        .await
        .expect("read state")
        .expect("row updated");
    assert!(!cleared.failed);
    assert_eq!(cleared.last_error, None);
}

#[sqlx::test(migrations = "./migrations")]
async fn a_reply_stored_before_its_parent_is_linked_once_the_parent_arrives(pool: PgPool) {
    let account = seed_remote(&pool).await;
    // The reply arrived first, so the row was stored as a root with no parent link.
    let reply = store_note(&pool, &account, NOTE, None).await;
    let parent = store_note(&pool, &account, PARENT, None).await;

    let linked = statuses::link_remote_reply(&pool, NOTE, PARENT)
        .await
        .expect("link reply");
    assert!(linked, "the late parent is attached to the stored reply");
    let reply_row = statuses::by_id(&pool, &reply)
        .await
        .expect("read reply")
        .expect("reply exists");
    assert_eq!(reply_row.in_reply_to_id.as_deref(), Some(parent.as_str()));
    assert_eq!(
        reply_row.in_reply_to_account_id.as_deref(),
        Some(account.as_str())
    );
    let parent_row = statuses::by_id(&pool, &parent)
        .await
        .expect("read parent")
        .expect("parent exists");
    assert_eq!(parent_row.replies_count, 1);

    assert!(
        !statuses::link_remote_reply(&pool, NOTE, PARENT)
            .await
            .expect("second link is a no-op"),
        "an already-linked reply is not rewritten"
    );
}
