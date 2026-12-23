//! Two replicas claiming one outbox row, against a real Postgres.
//!
//! Each queue is drained by a background worker in every API process. The claim statement
//! is what makes that safe: one worker stamps the lease and every other worker skips the
//! row, and an expired lease lets a crashed worker's row be picked up again.

use chrono::Utc;
use serde_json::json;
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::{delivery, push, schedules, social};

async fn create_account(pool: &PgPool, label: &str) -> String {
    let username = format!("claim_{label}_{}", Id::new()).to_lowercase();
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

#[sqlx::test(migrations = "./migrations")]
async fn one_concurrent_claim_takes_a_queued_push_row(pool: PgPool) {
    let recipient = create_account(&pool, "push-recipient").await;
    let actor = create_account(&pool, "push-actor").await;
    social::notify_with_note(&pool, &recipient, "follow", &actor, None, None)
        .await
        .expect("queue follow notification");
    let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM push_outbox")
        .fetch_one(&pool)
        .await
        .expect("count push outbox");
    assert_eq!(queued, 1);

    let left = tokio::spawn({
        let pool = pool.clone();
        async move { push::claim(&pool, 10, 60).await }
    });
    let right = tokio::spawn({
        let pool = pool.clone();
        async move { push::claim(&pool, 10, 60).await }
    });
    let left = left.await.expect("left task").expect("left claim");
    let right = right.await.expect("right task").expect("right claim");

    assert_eq!(
        left.len() + right.len(),
        1,
        "exactly one worker may claim the queued push row"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn one_concurrent_claim_takes_a_queued_delivery(pool: PgPool) {
    let author = create_account(&pool, "delivery-author").await;
    let queued = delivery::enqueue(
        &pool,
        &author,
        &json!({ "id": "https://social.test/activities/claim-30", "type": "Create" }),
        &["https://remote.test/inbox".to_owned()],
    )
    .await
    .expect("queue delivery");
    assert_eq!(queued, 1);

    let left = tokio::spawn({
        let pool = pool.clone();
        async move { delivery::claim(&pool, 10, 60).await }
    });
    let right = tokio::spawn({
        let pool = pool.clone();
        async move { delivery::claim(&pool, 10, 60).await }
    });
    let left = left.await.expect("left task").expect("left claim");
    let right = right.await.expect("right task").expect("right claim");

    assert_eq!(
        left.len() + right.len(),
        1,
        "exactly one worker may claim the queued delivery"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn one_concurrent_claim_takes_a_due_scheduled_post(pool: PgPool) {
    let author = create_account(&pool, "schedule-author").await;
    let params = json!({
        "text": "queued for one publisher",
        "visibility": "public",
        "sensitive": false,
        "spoiler_text": "",
    });
    schedules::create(
        &pool,
        &Id::new().to_string(),
        &author,
        Utc::now() - chrono::Duration::minutes(1),
        &params,
    )
    .await
    .expect("queue scheduled post");

    let left = tokio::spawn({
        let pool = pool.clone();
        async move { schedules::claim(&pool, 10, 60).await }
    });
    let right = tokio::spawn({
        let pool = pool.clone();
        async move { schedules::claim(&pool, 10, 60).await }
    });
    let left = left.await.expect("left task").expect("left claim");
    let right = right.await.expect("right task").expect("right claim");

    assert_eq!(
        left.len() + right.len(),
        1,
        "exactly one worker may claim the due scheduled post"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn an_expired_lease_makes_a_claimed_delivery_due_again(pool: PgPool) {
    let author = create_account(&pool, "lease-author").await;
    delivery::enqueue(
        &pool,
        &author,
        &json!({ "id": "https://social.test/activities/lease-30", "type": "Create" }),
        &["https://remote.test/inbox".to_owned()],
    )
    .await
    .expect("queue delivery");

    let first = delivery::claim(&pool, 10, 60).await.expect("first claim");
    assert_eq!(first.len(), 1);
    let blocked = delivery::claim(&pool, 10, 60).await.expect("blocked claim");
    assert!(
        blocked.is_empty(),
        "a live lease must keep the row with its worker"
    );

    sqlx::query("UPDATE federation_delivery SET claimed_until = now() - interval '1 second'")
        .execute(&pool)
        .await
        .expect("expire lease");
    let recovered = delivery::claim(&pool, 10, 60)
        .await
        .expect("recovered claim");
    assert_eq!(
        recovered.len(),
        1,
        "an expired lease must make the row claimable again"
    );
}
