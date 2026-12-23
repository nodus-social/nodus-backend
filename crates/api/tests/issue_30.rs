//! Issue #30: a scheduled post whose account was suspended or deleted must not publish.
//!
//! Suspension and soft deletion leave the account row and its queued schedules in place,
//! so the scheduler has to check the account before calling `statuses::publish`; the row
//! is dropped rather than left to fail every pass.

mod support;

use chrono::Utc;
use serde_json::json;
use sqlx::PgPool;

use nodus_server_api::AppState;
use nodus_server_core::Id;
use nodus_server_store::{schedules, Store};

use support::{create_account, instance_config, run_db_test};

async fn queue_due_post(pool: &PgPool, account_id: &str, text: &str) -> String {
    let id = Id::new().to_string();
    let params = json!({
        "text": text,
        "visibility": "public",
        "sensitive": false,
        "spoiler_text": "",
    });
    schedules::create(
        pool,
        &id,
        account_id,
        Utc::now() - chrono::Duration::minutes(1),
        &params,
    )
    .await
    .expect("queue scheduled post");
    id
}

async fn assert_scheduled_post_is_dropped(store: &Store, label: &str, mark_account: &str) {
    let pool = store.pool();
    let account = create_account(pool, &format!("issue30-{label}")).await;
    let content = format!("post scheduled for a {label} account");
    let schedule_id = queue_due_post(pool, &account, &content).await;

    sqlx::query(mark_account)
        .bind(&account)
        .execute(pool)
        .await
        .expect("mark account");
    let published =
        nodus_server_api::schedules::publish_due(&AppState::new(store.clone(), instance_config()))
            .await
            .expect("publish due");

    assert_eq!(
        published, 0,
        "a {label} account's scheduled post must not publish"
    );
    let statuses: i64 = sqlx::query_scalar("SELECT count(*) FROM status WHERE account_id = $1")
        .bind(&account)
        .fetch_one(pool)
        .await
        .expect("count statuses");
    assert_eq!(
        statuses, 0,
        "no status may be created for a {label} account: {content}"
    );
    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduled_status WHERE id = $1")
        .bind(&schedule_id)
        .fetch_one(pool)
        .await
        .expect("count scheduled row");
    assert_eq!(
        remaining, 0,
        "the dropped schedule row must be deleted for a {label} account"
    );
}

#[tokio::test]
async fn scheduled_posts_for_suspended_or_deleted_accounts_are_dropped() {
    run_db_test(|store, _app| async move {
        assert_scheduled_post_is_dropped(
            &store,
            "suspended",
            "UPDATE account SET suspended_at = now() WHERE id = $1",
        )
        .await;
        assert_scheduled_post_is_dropped(
            &store,
            "deleted",
            "UPDATE account SET deleted_at = now() WHERE id = $1",
        )
        .await;
    })
    .await;
}
