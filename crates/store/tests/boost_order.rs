//! Keyset pagination of a remote account's boost graph edges.
//!
//! The query orders by `(sb.created_at, sb.status_id)` descending; its cursor is a status
//! id from the previous page, so the filter has to resolve that edge's full tuple rather
//! than comparing `status_id` alone.

use chrono::{TimeZone, Utc};
use nodus_server_core::Id;
use nodus_server_store::accounts::{self, RemoteAccount};
use nodus_server_store::boosts;
use nodus_server_store::statuses::{self, NewRemoteStatus};
use sqlx::PgPool;

async fn seed_remote_account(pool: &PgPool, uri: &str, username: &str) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri,
            username,
            domain: "remote.test",
            display_name: username,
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

async fn seed_note(pool: &PgPool, account_id: &str, id: &str, uri: &str) -> String {
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id,
            account_id,
            uri,
            content: "note",
            content_html: "<p>note</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap(),
            language: None,
        },
    )
    .await
    .expect("seed note")
    .id
}

#[sqlx::test(migrations = "./migrations")]
async fn boosted_statuses_keyset_cursor_follows_created_at_then_status_id(pool: PgPool) {
    let author = seed_remote_account(&pool, "https://origin.test/users/alice", "alice").await;
    let booster = seed_remote_account(&pool, "https://remote.test/users/booster", "booster").await;

    // Newest created_at has the lexicographically smallest status id, which is exactly
    // the shape that broke a cursor comparing only `status_id < max_id`.
    let newest_id = Id::at(100, 1).to_string();
    let middle_id = Id::at(300, 3).to_string();
    let oldest_id = Id::at(200, 2).to_string();
    let newest = seed_note(
        &pool,
        &author,
        &newest_id,
        "https://origin.test/notes/newest",
    )
    .await;
    let middle = seed_note(
        &pool,
        &author,
        &middle_id,
        "https://origin.test/notes/middle",
    )
    .await;
    let oldest = seed_note(
        &pool,
        &author,
        &oldest_id,
        "https://origin.test/notes/oldest",
    )
    .await;

    for (status_id, at) in [
        (&newest, Utc.with_ymd_and_hms(2026, 1, 5, 0, 0, 0).unwrap()),
        (&middle, Utc.with_ymd_and_hms(2026, 1, 4, 0, 0, 0).unwrap()),
        (&oldest, Utc.with_ymd_and_hms(2026, 1, 3, 0, 0, 0).unwrap()),
    ] {
        assert!(
            boosts::record_edge(&pool, status_id, &booster, None, None, false, Some(at))
                .await
                .expect("record boost edge")
        );
    }

    let first = boosts::boosted_statuses_of(&pool, &booster, None, 0, 1)
        .await
        .expect("first page");
    assert_eq!(
        first
            .iter()
            .map(|edge| edge.status_id.as_str())
            .collect::<Vec<_>>(),
        vec![newest.as_str()]
    );

    let second = boosts::boosted_statuses_of(&pool, &booster, Some(&newest), 0, 1)
        .await
        .expect("second page");
    assert_eq!(
        second
            .iter()
            .map(|edge| edge.status_id.as_str())
            .collect::<Vec<_>>(),
        vec![middle.as_str()],
        "the cursor must compare (created_at, status_id), not status_id alone"
    );

    let third = boosts::boosted_statuses_of(&pool, &booster, Some(&middle), 0, 1)
        .await
        .expect("third page");
    assert_eq!(
        third
            .iter()
            .map(|edge| edge.status_id.as_str())
            .collect::<Vec<_>>(),
        vec![oldest.as_str()]
    );

    let end = boosts::boosted_statuses_of(&pool, &booster, Some(&oldest), 0, 1)
        .await
        .expect("last page");
    assert_eq!(end.len(), 0);
}
