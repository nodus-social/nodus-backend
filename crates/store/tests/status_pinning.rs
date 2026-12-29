//! Pinned status storage: ownership, the per-account cap, and the pinned-at marker.
//!
//! A pin is a property of the author's own row, so a pin attempt from another account
//! must leave the row untouched, and the cap must count only live pinned rows.

use nodus_server_core::{Id, PageParams};
use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::statuses::{
    self, NewStatus, PinOutcome, ProfileFilters, ProfileSort, MAX_PINNED_STATUSES,
};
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
    .expect("insert account")
    .id
}

async fn seed_status(pool: &PgPool, account_id: &str, content: &str) -> String {
    let id = Id::new().to_string();
    statuses::create(
        pool,
        &NewStatus {
            id: &id,
            account_id,
            content,
            content_html: content,
            content_source: None,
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
    .expect("create status");
    id
}

#[sqlx::test(migrations = "./migrations")]
async fn pinning_and_unpinning_require_ownership_and_skip_deleted_rows(pool: PgPool) {
    let alice = seed_account(&pool, "pin_alice").await;
    let bob = seed_account(&pool, "pin_bob").await;
    let alice_status = seed_status(&pool, &alice, "alice post").await;
    let bob_status = seed_status(&pool, &bob, "bob post").await;

    // Bob cannot pin Alice's status, and his own status stays untouched.
    assert!(matches!(
        statuses::pin_owned(&pool, &alice_status, &bob)
            .await
            .expect("pin non-owned status"),
        PinOutcome::NotFound
    ));
    let untouched = statuses::by_id(&pool, &alice_status)
        .await
        .expect("read alice status")
        .expect("status exists");
    assert!(untouched.pinned_at.is_none());
    assert!(statuses::unpin_owned(&pool, &bob_status, &alice)
        .await
        .expect("unpin non-owned status")
        .is_none());

    let PinOutcome::Updated(pinned) = statuses::pin_owned(&pool, &alice_status, &alice)
        .await
        .expect("pin owned status")
    else {
        panic!("the owner's pin must update the row");
    };
    assert!(pinned.pinned_at.is_some());
    let stored = statuses::by_id(&pool, &alice_status)
        .await
        .expect("read pinned status")
        .expect("status exists");
    assert!(stored.pinned_at.is_some());

    let unpinned = statuses::unpin_owned(&pool, &alice_status, &alice)
        .await
        .expect("unpin owned status")
        .expect("status exists");
    assert!(unpinned.pinned_at.is_none());
    let stored = statuses::by_id(&pool, &alice_status)
        .await
        .expect("read unpinned status")
        .expect("status exists");
    assert!(stored.pinned_at.is_none());

    assert!(statuses::delete_owned(&pool, &alice_status, &alice)
        .await
        .expect("delete status"));
    assert!(matches!(
        statuses::pin_owned(&pool, &alice_status, &alice)
            .await
            .expect("pin deleted status"),
        PinOutcome::NotFound
    ));
    assert!(statuses::unpin_owned(&pool, &alice_status, &alice)
        .await
        .expect("unpin deleted status")
        .is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn pinning_stops_at_the_account_cap_and_allows_a_slot_after_unpin(pool: PgPool) {
    let alice = seed_account(&pool, "cap_alice").await;
    let cap = usize::try_from(MAX_PINNED_STATUSES).expect("positive cap");
    let mut ids = Vec::new();
    for index in 0..=cap {
        ids.push(seed_status(&pool, &alice, &format!("post {index}")).await);
    }

    for id in &ids[..cap] {
        let outcome = statuses::pin_owned(&pool, id, &alice)
            .await
            .expect("pin within cap");
        assert!(
            matches!(outcome, PinOutcome::Updated(row) if row.pinned_at.is_some()),
            "each pin up to the cap must succeed"
        );
    }

    // Re-pinning an already-pinned post is idempotent even at the cap.
    assert!(matches!(
        statuses::pin_owned(&pool, &ids[0], &alice)
            .await
            .expect("re-pin"),
        PinOutcome::Updated(row) if row.pinned_at.is_some()
    ));

    assert!(matches!(
        statuses::pin_owned(&pool, &ids[cap], &alice)
            .await
            .expect("pin past cap"),
        PinOutcome::LimitReached
    ));
    let refused = statuses::by_id(&pool, &ids[cap])
        .await
        .expect("read refused status")
        .expect("status exists");
    assert!(refused.pinned_at.is_none());

    assert!(statuses::unpin_owned(&pool, &ids[0], &alice)
        .await
        .expect("unpin one")
        .is_some());
    assert!(matches!(
        statuses::pin_owned(&pool, &ids[cap], &alice)
            .await
            .expect("pin after unpin"),
        PinOutcome::Updated(row) if row.pinned_at.is_some()
    ));
    let pinned_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM status \
          WHERE account_id = $1 AND pinned_at IS NOT NULL AND deleted_at IS NULL",
    )
    .bind(&alice)
    .fetch_one(&pool)
    .await
    .expect("count pinned statuses");
    assert_eq!(pinned_count, MAX_PINNED_STATUSES);
}

#[sqlx::test(migrations = "./migrations")]
async fn pinned_filter_narrows_profile_and_account_status_pages(pool: PgPool) {
    let alice = seed_account(&pool, "filter_alice").await;
    let first = seed_status(&pool, &alice, "first").await;
    let second = seed_status(&pool, &alice, "second").await;
    let third = seed_status(&pool, &alice, "third").await;
    for id in [&first, &third] {
        assert!(matches!(
            statuses::pin_owned(&pool, id, &alice)
                .await
                .expect("pin status"),
            PinOutcome::Updated(_)
        ));
    }

    let pinned_filters = ProfileFilters {
        pinned: true,
        ..ProfileFilters::default()
    };
    assert!(pinned_filters.any_active());

    let profile =
        statuses::profile_page(&pool, &alice, PageParams::default(), pinned_filters, None)
            .await
            .expect("pinned profile page");
    let profile_ids: Vec<&str> = profile.items.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(profile_ids, vec![third.as_str(), first.as_str()]);

    let account_page = statuses::account_statuses_page(
        &pool,
        &alice,
        PageParams::default(),
        pinned_filters,
        ProfileSort::Newest,
        None,
        None,
    )
    .await
    .expect("pinned account statuses page");
    let account_ids: Vec<&str> = account_page
        .items
        .iter()
        .map(|row| row.id.as_str())
        .collect();
    assert_eq!(account_ids, vec![third.as_str(), first.as_str()]);

    // The default filter set still returns every status, including the unpinned second.
    let all = statuses::profile_page(
        &pool,
        &alice,
        PageParams::default(),
        ProfileFilters::default(),
        None,
    )
    .await
    .expect("default profile page");
    let all_ids: Vec<&str> = all.items.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(
        all_ids,
        vec![third.as_str(), second.as_str(), first.as_str()]
    );
}
