//! Profile pages sort canonically by `(created_at, id)` and their keyset cursors follow
//! that order, even when a row's ULID timestamp disagrees with its publication time.

use chrono::{TimeZone, Utc};
use nodus_server_core::{Id, PageParams};
use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::statuses::{self, NewStatus, ProfileFilters, ProfileSort};
use sqlx::PgPool;

async fn seed_account(pool: &PgPool, username: &str) -> String {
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
    .expect("seed account")
    .id
}

async fn seed_status(
    pool: &PgPool,
    account_id: &str,
    content: &str,
    created_at: chrono::DateTime<Utc>,
) -> String {
    let id = Id::new().to_string();
    statuses::create(
        pool,
        &NewStatus {
            id: &id,
            account_id,
            content,
            content_html: content,
            content_source: Some(content),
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
    .expect("seed status");
    sqlx::query("UPDATE status SET created_at = $2 WHERE id = $1")
        .bind(&id)
        .bind(created_at)
        .execute(pool)
        .await
        .expect("set created_at");
    id
}

#[sqlx::test(migrations = "./migrations")]
async fn profile_pages_sort_by_created_at_then_id_and_page_with_keyset_cursors(pool: PgPool) {
    let alice = seed_account(&pool, "order_alice").await;
    // Ids increase with insertion order, while publication times run the other way: a
    // page ordered by id alone would return these newest first by mistake.
    let newest = seed_status(
        &pool,
        &alice,
        "newest",
        Utc.with_ymd_and_hms(2026, 1, 3, 0, 0, 0).unwrap(),
    )
    .await;
    let middle = seed_status(
        &pool,
        &alice,
        "middle",
        Utc.with_ymd_and_hms(2026, 1, 2, 0, 0, 0).unwrap(),
    )
    .await;
    let oldest = seed_status(
        &pool,
        &alice,
        "oldest",
        Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
    )
    .await;

    let first = statuses::profile_page(
        &pool,
        &alice,
        PageParams {
            limit: Some(2),
            ..PageParams::default()
        },
        ProfileFilters::default(),
        ProfileSort::Newest,
        None,
    )
    .await
    .expect("first profile page");
    let first_ids: Vec<&str> = first.items.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(first_ids, vec![newest.as_str(), middle.as_str()]);
    let cursor = first.next_max_id.expect("cursor for the older page");

    let second = statuses::profile_page(
        &pool,
        &alice,
        PageParams {
            max_id: Some(cursor.parse().expect("cursor id")),
            limit: Some(2),
            ..PageParams::default()
        },
        ProfileFilters::default(),
        ProfileSort::Newest,
        None,
    )
    .await
    .expect("second profile page");
    let second_ids: Vec<&str> = second.items.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(second_ids, vec![oldest.as_str()]);
    assert!(second.next_max_id.is_none());

    let oldest_first = statuses::account_statuses_page(
        &pool,
        &alice,
        PageParams {
            limit: Some(2),
            ..PageParams::default()
        },
        ProfileFilters::default(),
        ProfileSort::Oldest,
        None,
        None,
    )
    .await
    .expect("oldest-first page");
    let oldest_ids: Vec<&str> = oldest_first
        .items
        .iter()
        .map(|row| row.id.as_str())
        .collect();
    assert_eq!(oldest_ids, vec![oldest.as_str(), middle.as_str()]);
    let next_cursor = oldest_first.next_max_id.expect("oldest cursor");
    let oldest_next = statuses::account_statuses_page(
        &pool,
        &alice,
        PageParams {
            max_id: Some(next_cursor.parse().expect("cursor id")),
            limit: Some(2),
            ..PageParams::default()
        },
        ProfileFilters::default(),
        ProfileSort::Oldest,
        None,
        None,
    )
    .await
    .expect("oldest-first second page");
    let oldest_next_ids: Vec<&str> = oldest_next
        .items
        .iter()
        .map(|row| row.id.as_str())
        .collect();
    assert_eq!(oldest_next_ids, vec![newest.as_str()]);
}

async fn seed_explicit_status(
    pool: &PgPool,
    account_id: &str,
    id: &str,
    content: &str,
    created_at: chrono::DateTime<Utc>,
) -> String {
    statuses::create(
        pool,
        &NewStatus {
            id,
            account_id,
            content,
            content_html: content,
            content_source: Some(content),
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
    .expect("seed explicit status");
    sqlx::query("UPDATE status SET created_at = $2 WHERE id = $1")
        .bind(id)
        .bind(created_at)
        .execute(pool)
        .await
        .expect("set created_at");
    id.to_owned()
}

#[sqlx::test(migrations = "./migrations")]
async fn max_id_cursor_pages_canonically_when_ids_disagree_with_created_at(pool: PgPool) {
    let author = seed_account(&pool, "cursor_order").await;
    let cursor_id = Id::at(100, 1).to_string();
    let cursor = seed_explicit_status(
        &pool,
        &author,
        &cursor_id,
        "cursor",
        Utc.with_ymd_and_hms(2026, 5, 1, 0, 0, 0).unwrap(),
    )
    .await;
    // Created older than the cursor, but their ids sort above it: a cursor filter comparing
    // only id strings would return them on the wrong side.
    let older_new_id = Id::at(400, 4).to_string();
    let older_new = seed_explicit_status(
        &pool,
        &author,
        &older_new_id,
        "older new",
        Utc.with_ymd_and_hms(2026, 4, 2, 0, 0, 0).unwrap(),
    )
    .await;
    let older_old_id = Id::at(300, 3).to_string();
    let older_old = seed_explicit_status(
        &pool,
        &author,
        &older_old_id,
        "older old",
        Utc.with_ymd_and_hms(2026, 4, 1, 0, 0, 0).unwrap(),
    )
    .await;

    let page = statuses::account_statuses_page(
        &pool,
        &author,
        PageParams {
            max_id: Some(cursor.parse().expect("cursor id")),
            limit: Some(2),
            ..PageParams::default()
        },
        ProfileFilters::default(),
        ProfileSort::Newest,
        None,
        None,
    )
    .await
    .expect("cursor older page");
    let ids: Vec<&str> = page.items.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(ids, vec![older_new.as_str(), older_old.as_str()]);
    assert!(page.next_max_id.is_none());

    let empty = statuses::account_statuses_page(
        &pool,
        &author,
        PageParams {
            max_id: Some(older_old.parse().expect("oldest id")),
            limit: Some(2),
            ..PageParams::default()
        },
        ProfileFilters::default(),
        ProfileSort::Newest,
        None,
        None,
    )
    .await
    .expect("past the end");
    assert!(empty.items.is_empty());
    assert!(empty.next_max_id.is_none());
}
