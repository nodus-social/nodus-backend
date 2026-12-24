//! Stored link previews against a migrated schema: save, read, upsert, TTL, failure and
//! the recent-link ranking used by `/api/v1/trends/links`.

use chrono::{Duration, Utc};
use serde_json::json;
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::link_previews;
use nodus_server_store::statuses::{self, NewStatus};

async fn seed_status(pool: &PgPool, label: &str, visibility: &str) -> String {
    let username = format!("pgtest_{label}_{}", Id::new()).to_lowercase();
    let account = accounts::insert(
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
    .expect("seed account");
    let id = Id::new().to_string();
    statuses::create(
        pool,
        &NewStatus {
            id: &id,
            account_id: &account.id,
            content: "a link",
            content_html: "<p>a link</p>",
            content_source: None,
            content_format: "html",
            spoiler_text: "",
            visibility,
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
    id
}

#[sqlx::test(migrations = "./migrations")]
async fn save_read_upsert_and_clear_one_status_preview(pool: PgPool) {
    let status = seed_status(&pool, "preview", "public").await;
    let first = json!({ "url": "https://example.test/a", "title": "A", "kind": "link" });
    let second = json!({ "url": "https://example.test/b", "title": "B", "kind": "account" });

    link_previews::save(&pool, &status, "https://example.test/a", &first, false)
        .await
        .expect("save preview");
    let map = link_previews::by_statuses(&pool, std::slice::from_ref(&status))
        .await
        .expect("read previews");
    let stored = map.get(&status).expect("stored preview");
    assert_eq!(stored.url, "https://example.test/a");
    assert_eq!(stored.card, first);
    assert!(!stored.failed);

    link_previews::save(&pool, &status, "https://example.test/b", &second, true)
        .await
        .expect("upsert preview");
    let map = link_previews::by_statuses(&pool, std::slice::from_ref(&status))
        .await
        .expect("read previews");
    let stored = map.get(&status).expect("stored preview");
    assert_eq!(stored.url, "https://example.test/b");
    assert_eq!(stored.card, second);
    assert!(stored.failed);

    let missing = link_previews::by_statuses(&pool, &["missing".to_owned()])
        .await
        .expect("read missing");
    assert!(missing.is_empty(), "a status with no preview is absent");

    link_previews::clear_for_status(&pool, &status)
        .await
        .expect("clear preview");
    let map = link_previews::by_statuses(&pool, &[status])
        .await
        .expect("read cleared");
    assert!(map.is_empty());
}

#[sqlx::test(migrations = "./migrations")]
async fn ttl_and_failure_retry_windows_are_checked_by_due(pool: PgPool) {
    let status = seed_status(&pool, "ttl", "public").await;
    let card = json!({ "url": "https://example.test/ttl", "kind": "link" });
    let url = "https://example.test/ttl";
    let now = Utc::now();

    assert!(link_previews::due(None, url, now), "missing is due");
    assert!(
        link_previews::due_url(None, now),
        "missing URL cache is due"
    );

    link_previews::save(&pool, &status, url, &card, false)
        .await
        .expect("save preview");
    let stored = link_previews::by_statuses(&pool, std::slice::from_ref(&status))
        .await
        .expect("read")
        .remove(&status)
        .expect("stored");
    assert!(!link_previews::due(Some(&stored), url, now));
    assert!(
        link_previews::due(Some(&stored), "https://example.test/other", now),
        "a changed URL invalidates the stored card"
    );

    sqlx::query("UPDATE status_link_preview SET fetched_at = now() - interval '25 hours' WHERE status_id = $1")
        .bind(&status)
        .execute(&pool)
        .await
        .expect("age preview");
    let stale = link_previews::by_statuses(&pool, std::slice::from_ref(&status))
        .await
        .expect("read stale")
        .remove(&status)
        .expect("stored");
    assert!(
        link_previews::due(Some(&stale), url, now),
        "25h old is stale"
    );

    link_previews::save(&pool, &status, url, &card, true)
        .await
        .expect("save failed");
    let failed = link_previews::by_statuses(&pool, std::slice::from_ref(&status))
        .await
        .expect("read failed")
        .remove(&status)
        .expect("stored");
    assert!(failed.failed);
    assert!(
        !link_previews::due(Some(&failed), url, now),
        "a fresh failure waits out the retry window"
    );
    sqlx::query("UPDATE status_link_preview SET fetched_at = now() - interval '20 minutes' WHERE status_id = $1")
        .bind(&status)
        .execute(&pool)
        .await
        .expect("age failure");
    let failed_old = link_previews::by_statuses(&pool, std::slice::from_ref(&status))
        .await
        .expect("read failed old")
        .remove(&status)
        .expect("stored");
    assert!(link_previews::due(Some(&failed_old), url, now));

    link_previews::save_url(&pool, url, &card, false)
        .await
        .expect("save url");
    let cached = link_previews::by_urls(&pool, &[url.to_owned()])
        .await
        .expect("read url")
        .remove(url)
        .expect("cached");
    assert!(!link_previews::due_url(Some(&cached), now));
    assert_eq!(cached.card, card);
    assert_eq!(
        link_previews::TTL,
        Duration::hours(24),
        "a successful card is trusted for a day"
    );
    assert!(link_previews::RETRY_AFTER_FAILURE < link_previews::TTL);
}

#[sqlx::test(migrations = "./migrations")]
async fn recent_link_cards_are_public_generic_and_deduplicated_by_url(pool: PgPool) {
    let public = seed_status(&pool, "recent-public", "public").await;
    let other_public = seed_status(&pool, "recent-public-account", "public").await;
    let private = seed_status(&pool, "recent-private", "private").await;
    let link = json!({
        "url": "https://example.test/shared",
        "title": "Shared",
        "kind": "link"
    });
    let account = json!({
        "url": "https://example.test/@alice",
        "title": "Alice",
        "kind": "account"
    });
    link_previews::save(&pool, &public, "https://example.test/shared", &link, false)
        .await
        .expect("public link");
    link_previews::save(
        &pool,
        &private,
        "https://example.test/private",
        &link,
        false,
    )
    .await
    .expect("private link");
    link_previews::save(
        &pool,
        &other_public,
        "https://example.test/@alice",
        &account,
        false,
    )
    .await
    .expect("account card");

    let cards = link_previews::recent_link_cards(&pool, 10)
        .await
        .expect("recent cards");
    assert_eq!(
        cards.len(),
        1,
        "only public generic link cards are ranked: {cards:?}"
    );
    assert_eq!(cards[0]["url"], "https://example.test/shared");
}
