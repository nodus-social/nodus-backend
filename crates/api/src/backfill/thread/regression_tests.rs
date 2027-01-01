//! Store-backed regressions for the remote thread backfill's focal fetch outcome.
//!
//! A missing canonical document (404/410, tombstone or transient failure) is a failed
//! attempt, never an authoritative delete: the stored remote post, its boost wrapper and
//! its replies must stay live while the retry throttle records the failure.

use axum::http::StatusCode;
use chrono::Utc;
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount, RemoteAccount};
use nodus_server_store::remote_thread_backfill;
use nodus_server_store::statuses::{self, NewRemoteStatus};
use nodus_server_store::Store;

use super::prepare_thread_inline_with;
use crate::error::ApiError;
use crate::remote::{classify_document, FetchDocument};
use crate::state::{AppState, InstanceConfig};

fn test_state(pool: PgPool) -> AppState {
    AppState::new(
        Store::from_pool(pool),
        InstanceConfig {
            domain: "social.test".to_owned(),
            base_url: "https://social.test".to_owned(),
            title: "Nodus test".to_owned(),
            description: "A test instance".to_owned(),
            contact_email: None,
            api_version: "4.3.0".to_owned(),
            version: "0.1.0".to_owned(),
            registrations_open: false,
        },
    )
}

struct StoredThread {
    focal: statuses::StatusRow,
    boost_id: String,
    reply_id: String,
}

async fn seed_stored_thread(pool: &PgPool, focal_uri: &str) -> StoredThread {
    let author = accounts::upsert_remote(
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
    .expect("seed remote actor");
    let reader = accounts::insert(
        pool,
        &NewAccount {
            username: &format!("reader_{}", Id::new()),
            display_name: "Reader",
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("seed local reader")
    .id;
    let focal_id = Id::new().to_string();
    let focal = statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &focal_id,
            account_id: &author.id,
            uri: focal_uri,
            content: "focal post",
            content_html: "<p>focal post</p>",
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
    .expect("store focal post");
    let reply_id = Id::new().to_string();
    let reply = statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &reply_id,
            account_id: &author.id,
            uri: &format!("{focal_uri}/reply"),
            content: "focal reply",
            content_html: "<p>focal reply</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: Some(&focal.id),
            in_reply_to_account_id: Some(&author.id),
            created_at: Utc::now(),
            language: None,
        },
    )
    .await
    .expect("store focal reply");
    let boost = statuses::reblog(pool, &reader, &focal.id)
        .await
        .expect("boost focal post")
        .expect("boost row");
    StoredThread {
        focal,
        boost_id: boost.id,
        reply_id: reply.id,
    }
}

async fn assert_thread_survived(pool: &PgPool, thread: &StoredThread) {
    let kept = statuses::by_id(pool, &thread.focal.id)
        .await
        .expect("read focal")
        .expect("the stored focal post must not be deleted");
    assert_eq!(kept.content, "focal post");
    assert!(
        statuses::by_id(pool, &thread.boost_id)
            .await
            .expect("read boost")
            .is_some(),
        "the boost wrapper must not be soft-deleted"
    );
    assert!(
        statuses::by_id(pool, &thread.reply_id)
            .await
            .expect("read reply")
            .is_some(),
        "the stored reply must remain in the thread"
    );
    assert_eq!(
        statuses::descendants(pool, &thread.focal.id)
            .await
            .expect("read descendants")
            .len(),
        1,
        "the thread content is left intact"
    );
}

async fn assert_failed_backoff(pool: &PgPool, status_id: &str, expected_error: &str) {
    let backoff = remote_thread_backfill::state(pool, status_id)
        .await
        .expect("read backoff")
        .expect("failed attempt recorded");
    assert!(backoff.failed);
    assert_eq!(backoff.last_error.as_deref(), Some(expected_error));
    assert!(
        !remote_thread_backfill::due(pool, status_id)
            .await
            .expect("check due"),
        "a fresh failure waits out the retry window"
    );
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_gone_focal_post_is_kept_and_records_failed_backoff(pool: PgPool) {
    for status in [StatusCode::NOT_FOUND, StatusCode::GONE] {
        assert!(
            matches!(
                classify_document(Err(ApiError::new(status, "gone"))),
                FetchDocument::Gone
            ),
            "HTTP {status} classifies as Gone"
        );
    }
    let state = test_state(pool.clone());
    let thread = seed_stored_thread(&pool, "https://remote.test/notes/gone").await;

    prepare_thread_inline_with(&state, &thread.focal, Some(FetchDocument::Gone))
        .await
        .expect("prepare thread");

    assert_thread_survived(&pool, &thread).await;
    assert_failed_backoff(&pool, &thread.focal.id, "the post origin reported it gone").await;
    let scheduled = super::prepare_thread(&state, &thread.focal)
        .await
        .expect("prepare thread gate");
    assert!(!scheduled, "a repeated read does not start another crawl");
    assert_thread_survived(&pool, &thread).await;
}

#[sqlx::test(migrations = "../store/migrations")]
async fn an_unavailable_focal_post_is_kept_and_records_failed_backoff(pool: PgPool) {
    let state = test_state(pool.clone());
    let thread = seed_stored_thread(&pool, "https://remote.test/objects/unavailable").await;

    prepare_thread_inline_with(&state, &thread.focal, Some(FetchDocument::Unavailable))
        .await
        .expect("prepare thread");

    assert_thread_survived(&pool, &thread).await;
    assert_failed_backoff(
        &pool,
        &thread.focal.id,
        "the post document could not be fetched",
    )
    .await;
    let scheduled = super::prepare_thread(&state, &thread.focal)
        .await
        .expect("prepare thread gate");
    assert!(!scheduled, "a repeated read does not start another crawl");
    assert_thread_survived(&pool, &thread).await;
}

#[sqlx::test(migrations = "../store/migrations")]
async fn a_reply_count_shortfall_refreshes_a_recently_completed_thread(pool: PgPool) {
    let state = test_state(pool.clone());
    let thread = seed_stored_thread(&pool, "https://remote.test/notes/shortfall").await;
    sqlx::query("UPDATE status SET remote_replies_count = 2 WHERE id = $1")
        .bind(&thread.focal.id)
        .execute(&pool)
        .await
        .expect("set remote reply count");
    remote_thread_backfill::mark_complete(&pool, &thread.focal.id)
        .await
        .expect("mark complete");
    sqlx::query(
        "UPDATE remote_thread_backfill SET fetched_at = now() - interval '31 seconds' \
          WHERE status_id = $1",
    )
    .bind(&thread.focal.id)
    .execute(&pool)
    .await
    .expect("age completion");
    let focal = statuses::by_id(&pool, &thread.focal.id)
        .await
        .expect("read focal")
        .expect("focal row");
    let scheduled = super::prepare_thread(&state, &focal)
        .await
        .expect("shortfall check");
    assert!(
        scheduled,
        "remote reply count above stored direct replies re-checks after 30s"
    );
}
