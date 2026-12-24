//! Stored link previews against a migrated schema: save, read, upsert, TTL, failure and
//! the recent-link ranking used by `/api/v1/trends/links`.

use chrono::{Duration, Utc};
use serde_json::{json, Value};
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::link_previews;
use nodus_server_store::moderation::{self, Action};
use nodus_server_store::statuses::{self, NewStatus};

async fn seed_status(pool: &PgPool, label: &str, visibility: &str) -> (String, String) {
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
    (id, account.id)
}

#[sqlx::test(migrations = "./migrations")]
async fn save_read_upsert_and_clear_one_status_preview(pool: PgPool) {
    let (status, _) = seed_status(&pool, "preview", "public").await;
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
    let (status, _) = seed_status(&pool, "ttl", "public").await;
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
    let (public, _) = seed_status(&pool, "recent-public", "public").await;
    let (other_public, _) = seed_status(&pool, "recent-public-account", "public").await;
    let (private, _) = seed_status(&pool, "recent-private", "private").await;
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
    assert_eq!(cards[0].card["url"], "https://example.test/shared");
}

fn rich_status_card(target_status: &str, target_author: &str, body: &str) -> Value {
    json!({
        "url": format!("https://social.test/statuses/{target_status}"),
        "title": "Target card",
        "description": body,
        "type": "link",
        "kind": "status",
        "status": {
            "id": target_status,
            "content": format!("<p>{body}</p>"),
            "content_text": body,
            "spoiler_text": "",
            "sensitive": false,
            "account": { "id": target_author, "acct": "target", "display_name": "Target" }
        }
    })
}

fn rich_account_card(account_id: &str, body: &str) -> Value {
    json!({
        "url": "https://social.test/@target",
        "title": "Target account",
        "description": body,
        "type": "link",
        "kind": "account",
        "account": { "id": account_id, "acct": "target", "display_name": body }
    })
}

#[sqlx::test(migrations = "./migrations")]
async fn lifecycle_seams_purge_referring_rich_cards_before_a_target_leaks(pool: PgPool) {
    // A deleted target status clears both its own snapshot and the shared URL cache.
    let (target, author) = seed_status(&pool, "purge-target-del", "public").await;
    let (referring, _) = seed_status(&pool, "purge-referrer-del", "public").await;
    let status_url = format!("https://social.test/statuses/{target}");
    link_previews::save(
        &pool,
        &referring,
        &status_url,
        &rich_status_card(&target, &author, "secret target body"),
        false,
    )
    .await
    .expect("save referring status card");
    link_previews::save_url(
        &pool,
        &status_url,
        &rich_status_card(&target, &author, "secret target body"),
        false,
    )
    .await
    .expect("save cached status card");
    assert!(statuses::delete_owned(&pool, &target, &author)
        .await
        .expect("delete target"));
    assert!(
        link_previews::by_statuses(&pool, std::slice::from_ref(&referring))
            .await
            .expect("read referring")
            .is_empty(),
        "deleting a target clears the card that embedded it"
    );
    assert!(
        link_previews::by_urls(&pool, std::slice::from_ref(&status_url))
            .await
            .expect("read cached")
            .is_empty(),
        "deleting a target clears the URL cache that embedded it"
    );

    // Quarantining a target clears the same rows.
    let (target, author) = seed_status(&pool, "purge-target-quarantine", "public").await;
    let (referring, _) = seed_status(&pool, "purge-referrer-quarantine", "public").await;
    let status_url = format!("https://social.test/statuses/{target}");
    link_previews::save(
        &pool,
        &referring,
        &status_url,
        &rich_status_card(&target, &author, "quarantined secret body"),
        false,
    )
    .await
    .expect("save referring quarantined card");
    link_previews::save_url(
        &pool,
        &status_url,
        &rich_status_card(&target, &author, "quarantined secret body"),
        false,
    )
    .await
    .expect("save cached quarantined card");
    assert!(statuses::quarantine(&pool, &target)
        .await
        .expect("quarantine target"));
    assert!(
        link_previews::by_statuses(&pool, std::slice::from_ref(&referring))
            .await
            .expect("read referring")
            .is_empty(),
        "quarantining a target clears the card that embedded it"
    );
    assert!(
        link_previews::by_urls(&pool, std::slice::from_ref(&status_url))
            .await
            .expect("read cached")
            .is_empty(),
        "quarantining a target clears the URL cache that embedded it"
    );

    // Deleting an account clears status and account cards that name it or its statuses.
    let (target, author) = seed_status(&pool, "purge-target-account", "public").await;
    let (referring, _) = seed_status(&pool, "purge-referrer-account", "public").await;
    let status_url = format!("https://social.test/statuses/{target}");
    let account_url = "https://social.test/@target";
    link_previews::save(
        &pool,
        &referring,
        &status_url,
        &rich_status_card(&target, &author, "erased account status body"),
        false,
    )
    .await
    .expect("save status card for deleted account");
    link_previews::save(
        &pool,
        &referring,
        account_url,
        &rich_account_card(&author, "erased account profile body"),
        false,
    )
    .await
    .expect("save account card for deleted account");
    link_previews::save_url(
        &pool,
        account_url,
        &rich_account_card(&author, "erased account profile body"),
        false,
    )
    .await
    .expect("save cached account card for deleted account");
    accounts::request_deletion(&pool, &author, Utc::now())
        .await
        .expect("request account deletion");
    let stored = link_previews::by_statuses(&pool, std::slice::from_ref(&referring))
        .await
        .expect("read referring after account deletion");
    assert!(
        stored.is_empty(),
        "account deletion clears cards that embedded the account or its status"
    );
    assert!(
        link_previews::by_urls(&pool, &[account_url.to_owned()])
            .await
            .expect("read cached account card")
            .is_empty(),
        "account deletion clears the cached card that embedded the account"
    );

    // Suspension runs through the moderation seam and clears the same references.
    let (target, author) = seed_status(&pool, "purge-target-suspend", "public").await;
    let (referring, _) = seed_status(&pool, "purge-referrer-suspend", "public").await;
    let status_url = format!("https://social.test/statuses/{target}");
    link_previews::save(
        &pool,
        &referring,
        &status_url,
        &rich_status_card(&target, &author, "suspended secret body"),
        false,
    )
    .await
    .expect("save status card for suspended account");
    moderation::apply_action(&pool, &author, Action::Suspend)
        .await
        .expect("suspend account");
    assert!(
        link_previews::by_statuses(&pool, std::slice::from_ref(&referring))
            .await
            .expect("read referring after suspension")
            .is_empty(),
        "suspension clears cards that embedded the account's status"
    );

    // Hard purge also removes card references even if the account was never suspended.
    let (target, author) = seed_status(&pool, "purge-target-hard", "public").await;
    let (referring, _) = seed_status(&pool, "purge-referrer-hard", "public").await;
    let status_url = format!("https://social.test/statuses/{target}");
    link_previews::save(
        &pool,
        &referring,
        &status_url,
        &rich_status_card(&target, &author, "hard-purged secret body"),
        false,
    )
    .await
    .expect("save status card for purged account");
    assert!(accounts::purge(&pool, &author).await.expect("hard purge"));
    assert!(
        link_previews::by_statuses(&pool, std::slice::from_ref(&referring))
            .await
            .expect("read referring after hard purge")
            .is_empty(),
        "hard purge clears cards that embedded the account's status"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn prune_removes_stale_url_cache_and_orphan_status_previews(pool: PgPool) {
    let (live, _) = seed_status(&pool, "prune-live", "public").await;
    let (gone, _) = seed_status(&pool, "prune-gone", "public").await;
    let card = json!({ "url": "https://example.test/prune", "kind": "link" });
    for (status, url) in [
        (&live, "https://example.test/prune-live"),
        (&gone, "https://example.test/prune-gone"),
    ] {
        link_previews::save(&pool, status, url, &card, false)
            .await
            .expect("save status preview");
        link_previews::save_url(&pool, url, &card, false)
            .await
            .expect("save cached preview");
    }
    // Simulate a pre-fix soft delete that left its preview row behind, and age one URL
    // cache entry past the 7-day relevance window.
    sqlx::query("UPDATE status SET deleted_at = now() WHERE id = $1")
        .bind(&gone)
        .execute(&pool)
        .await
        .expect("soft delete orphan status");
    sqlx::query(
        "UPDATE link_preview_url SET fetched_at = now() - interval '8 days' WHERE url = $1",
    )
    .bind("https://example.test/prune-gone")
    .execute(&pool)
    .await
    .expect("age cached URL");

    let (status_rows, url_rows) = link_previews::prune(&pool).await.expect("prune previews");
    assert_eq!((status_rows, url_rows), (1, 1));
    assert!(
        link_previews::by_statuses(&pool, std::slice::from_ref(&live))
            .await
            .expect("read live")
            .contains_key(&live),
        "a live status keeps its preview"
    );
    assert!(
        link_previews::by_statuses(&pool, std::slice::from_ref(&gone))
            .await
            .expect("read gone")
            .is_empty(),
        "an orphaned status preview is pruned"
    );
    assert!(
        link_previews::by_urls(&pool, &["https://example.test/prune-live".to_owned()])
            .await
            .expect("read fresh cached")
            .contains_key("https://example.test/prune-live"),
        "a fresh URL cache entry stays"
    );
    assert!(
        link_previews::by_urls(&pool, &["https://example.test/prune-gone".to_owned()])
            .await
            .expect("read stale cached")
            .is_empty(),
        "a stale URL cache entry is pruned"
    );
}
