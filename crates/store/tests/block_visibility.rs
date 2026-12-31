//! A blocked account must disappear from timelines, including through someone else's boost.
//!
//! A boost wrapper is authored by the booster, so the outer-author predicates alone keep
//! admitting it when its original belongs to an account the reader blocked or muted. These
//! cases pin the read predicates on the boosted target, the cleanup `social::block` does
//! to the blocker's `timeline_entry` rows, and the cached hydration path.

use nodus_server_core::limits::BIG_ACCOUNT_THRESHOLD;
use nodus_server_core::PageParams;
use nodus_server_store::account_blocks::{self, BlockOptions};
use nodus_server_store::accounts::{self, NewAccount, RemoteAccount};
use nodus_server_store::lists;
use nodus_server_store::social;
use nodus_server_store::statuses::{self, NewStatus};
use sqlx::PgPool;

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
    .expect("insert account")
    .id
}

async fn seed_remote(pool: &PgPool, uri: &str) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri,
            username: "author",
            domain: "blocked.test",
            display_name: "Remote",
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
    .expect("upsert remote")
    .id
}

async fn follow(pool: &PgPool, follower: &str, target: &str) {
    social::follow(pool, follower, target, true, false)
        .await
        .expect("follow");
}

async fn publish(pool: &PgPool, account_id: &str, content: &str) -> String {
    let id = nodus_server_core::Id::new().to_string();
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
    .expect("create status");
    id
}

async fn boost(pool: &PgPool, account_id: &str, original_id: &str) -> String {
    statuses::reblog_status(pool, account_id, original_id)
        .await
        .expect("boost")
        .expect("boostable")
        .0
        .id
}

async fn home_ids(pool: &PgPool, account_id: &str) -> Vec<String> {
    statuses::home_page(pool, account_id, PageParams::default())
        .await
        .expect("home page")
        .items
        .into_iter()
        .map(|row| row.id)
        .collect()
}

async fn home_row_ids(pool: &PgPool, account_id: &str, ids: &[String]) -> Vec<String> {
    statuses::home_rows(pool, account_id, ids)
        .await
        .expect("home rows")
        .into_iter()
        .map(|row| row.id)
        .collect()
}

async fn list_ids(pool: &PgPool, account_id: &str, list_id: &str) -> Vec<String> {
    statuses::list_page(pool, account_id, list_id, PageParams::default())
        .await
        .expect("list page")
        .expect("owned list")
        .items
        .into_iter()
        .map(|row| row.id)
        .collect()
}

fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}

#[sqlx::test(migrations = "./migrations")]
async fn block_hides_target_posts_and_boost_wrappers_everywhere(pool: PgPool) {
    let target = seed_local(&pool, "target").await;
    let booster = seed_local(&pool, "booster").await;
    let reader = seed_local(&pool, "reader").await;
    follow(&pool, &reader, &target).await;
    follow(&pool, &reader, &booster).await;

    let target_post = publish(&pool, &target, "target post").await;
    let booster_post = publish(&pool, &booster, "booster post").await;
    let boost_wrapper = boost(&pool, &booster, &target_post).await;
    let list = lists::create(&pool, &reader, "Following", "list", false)
        .await
        .expect("create list");
    lists::add_account(&pool, &list.id, &target)
        .await
        .expect("add target");
    lists::add_account(&pool, &list.id, &booster)
        .await
        .expect("add booster");

    let before = home_ids(&pool, &reader).await;
    for id in [&target_post, &booster_post, &boost_wrapper] {
        assert!(
            before.contains(id),
            "home before block lacks {id}: {before:?}"
        );
    }
    let hydrated = home_row_ids(
        &pool,
        &reader,
        &[
            target_post.clone(),
            booster_post.clone(),
            boost_wrapper.clone(),
        ],
    )
    .await;
    assert_eq!(
        sorted(hydrated),
        sorted(vec![
            target_post.clone(),
            booster_post.clone(),
            boost_wrapper.clone()
        ])
    );
    let listed = list_ids(&pool, &reader, &list.id).await;
    assert_eq!(
        sorted(listed),
        sorted(vec![
            target_post.clone(),
            booster_post.clone(),
            boost_wrapper.clone()
        ])
    );

    let purged = social::block(&pool, &reader, &target).await.expect("block");
    assert_eq!(
        sorted(purged),
        sorted(vec![target_post.clone(), boost_wrapper.clone()]),
        "block returns the blocker's direct and boost-wrapper entries"
    );

    let remaining: Vec<String> = sqlx::query_scalar(
        "SELECT status_id FROM timeline_entry \
          WHERE account_id = $1 AND kind = 'home' ORDER BY status_id",
    )
    .bind(&reader)
    .fetch_all(&pool)
    .await
    .expect("read timeline_entry");
    assert_eq!(
        remaining,
        vec![booster_post.clone()],
        "the blocker keeps only the followed account's own post"
    );

    assert_eq!(home_ids(&pool, &reader).await, vec![booster_post.clone()]);
    assert_eq!(
        list_ids(&pool, &reader, &list.id).await,
        vec![booster_post.clone()]
    );
    assert_eq!(
        home_row_ids(
            &pool,
            &reader,
            &[
                target_post.clone(),
                booster_post.clone(),
                boost_wrapper.clone()
            ]
        )
        .await,
        vec![booster_post.clone()],
        "cached hydration drops both the blocked post and its boost"
    );

    // Defense in depth: a stale timeline_entry row (a purge lost on another replica) must
    // still be filtered by the read SQL.
    sqlx::query(
        "INSERT INTO timeline_entry (account_id, status_id, kind) \
         VALUES ($1, $2, 'home'), ($1, $3, 'home') ON CONFLICT DO NOTHING",
    )
    .bind(&reader)
    .bind(&target_post)
    .bind(&boost_wrapper)
    .execute(&pool)
    .await
    .expect("insert stale entries");
    assert_eq!(
        home_ids(&pool, &reader).await,
        vec![booster_post.clone()],
        "the read SQL hides a blocked post and boost even with stale entries"
    );

    social::unblock(&pool, &reader, &target)
        .await
        .expect("unblock");
    let restored_list = list_ids(&pool, &reader, &list.id).await;
    assert_eq!(
        sorted(restored_list),
        sorted(vec![
            target_post.clone(),
            booster_post.clone(),
            boost_wrapper.clone()
        ]),
        "unblock clears the read predicate"
    );
    assert_eq!(
        sorted(
            home_row_ids(
                &pool,
                &reader,
                &[target_post.clone(), boost_wrapper.clone()]
            )
            .await
        ),
        sorted(vec![target_post, boost_wrapper]),
        "unblock restores cached hydration of the same rows"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn home_page_big_account_lane_hides_a_blocked_targets_boost(pool: PgPool) {
    let target = seed_local(&pool, "target").await;
    let booster = seed_local(&pool, "booster").await;
    let reader = seed_local(&pool, "reader").await;
    follow(&pool, &reader, &booster).await;
    sqlx::query("UPDATE account SET followers_count = $2 WHERE id = $1")
        .bind(&booster)
        .bind(BIG_ACCOUNT_THRESHOLD)
        .execute(&pool)
        .await
        .expect("promote booster to a big account");

    let target_post = publish(&pool, &target, "target post").await;
    let boost_wrapper = boost(&pool, &booster, &target_post).await;
    let materialized: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM timeline_entry WHERE account_id = $1 AND status_id = $2",
    )
    .bind(&reader)
    .bind(&boost_wrapper)
    .fetch_one(&pool)
    .await
    .expect("count entries");
    assert_eq!(
        materialized, 0,
        "a big account's posts are merged at read time, not materialised"
    );

    let before = home_ids(&pool, &reader).await;
    assert!(
        before.contains(&boost_wrapper),
        "big-account lane shows the boost before the block: {before:?}"
    );

    social::block(&pool, &reader, &target).await.expect("block");
    let after = home_ids(&pool, &reader).await;
    assert!(
        !after.contains(&boost_wrapper),
        "big-account lane must apply the original author's block: {after:?}"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn hidden_status_ids_hide_blocked_authors_and_boost_targets(pool: PgPool) {
    let blocked = seed_local(&pool, "blocked").await;
    let booster = seed_local(&pool, "booster").await;
    let reader = seed_local(&pool, "reader").await;
    let blocked_post = publish(&pool, &blocked, "blocked post").await;
    let booster_post = publish(&pool, &booster, "booster post").await;
    let boost_wrapper = boost(&pool, &booster, &blocked_post).await;
    let ids = vec![
        blocked_post.clone(),
        booster_post.clone(),
        boost_wrapper.clone(),
    ];

    assert!(statuses::hidden_status_ids(&pool, &ids, Some(&reader))
        .await
        .expect("hidden before")
        .is_empty());
    assert!(statuses::hidden_status_ids(&pool, &ids, None)
        .await
        .expect("anon hidden before")
        .is_empty());

    social::block(&pool, &reader, &blocked)
        .await
        .expect("block");
    let hidden = statuses::hidden_status_ids(&pool, &ids, Some(&reader))
        .await
        .expect("hidden after");
    assert!(hidden.contains(&blocked_post));
    assert!(hidden.contains(&boost_wrapper));
    assert!(!hidden.contains(&booster_post));
    assert!(
        statuses::hidden_status_ids(&pool, &ids, None)
            .await
            .expect("anon hidden after")
            .is_empty(),
        "anonymous hydration is unchanged"
    );

    social::unblock(&pool, &reader, &blocked)
        .await
        .expect("unblock");
    assert!(statuses::hidden_status_ids(&pool, &ids, Some(&reader))
        .await
        .expect("hidden after unblock")
        .is_empty());
}

#[sqlx::test(migrations = "./migrations")]
async fn domain_block_pause_quarantine_and_suspension_hide_boosted_originals(pool: PgPool) {
    let target = seed_remote(&pool, "https://blocked.test/users/author").await;
    let booster = seed_local(&pool, "booster").await;
    let reader = seed_local(&pool, "reader").await;
    follow(&pool, &reader, &booster).await;

    let original = publish(&pool, &target, "remote post").await;
    let booster_post = publish(&pool, &booster, "booster post").await;
    let boost_wrapper = boost(&pool, &booster, &original).await;

    let before = home_ids(&pool, &reader).await;
    assert!(
        before.contains(&boost_wrapper) && before.contains(&booster_post),
        "both the boost and the booster's own post start visible: {before:?}"
    );

    account_blocks::add(&pool, &reader, "blocked.test", BlockOptions::default())
        .await
        .expect("add domain block");
    let after_domain = home_ids(&pool, &reader).await;
    assert!(
        !after_domain.contains(&boost_wrapper) && after_domain.contains(&booster_post),
        "personal domain block hides the boosted remote author: {after_domain:?}"
    );
    account_blocks::remove(&pool, &reader, "blocked.test")
        .await
        .expect("remove domain block");
    assert!(home_ids(&pool, &reader).await.contains(&boost_wrapper));

    statuses::quarantine(&pool, &original)
        .await
        .expect("quarantine original");
    assert!(!home_ids(&pool, &reader).await.contains(&boost_wrapper));
    statuses::release_quarantine(&pool, &original)
        .await
        .expect("release quarantine");
    assert!(home_ids(&pool, &reader).await.contains(&boost_wrapper));

    sqlx::query("INSERT INTO domain_pause (domain, reason) VALUES ($1, 'test')")
        .bind("blocked.test")
        .execute(&pool)
        .await
        .expect("pause domain");
    assert!(!home_ids(&pool, &reader).await.contains(&boost_wrapper));
    sqlx::query("DELETE FROM domain_pause WHERE domain = $1")
        .bind("blocked.test")
        .execute(&pool)
        .await
        .expect("unpause domain");
    assert!(home_ids(&pool, &reader).await.contains(&boost_wrapper));

    sqlx::query("UPDATE account SET suspended_at = now() WHERE id = $1")
        .bind(&target)
        .execute(&pool)
        .await
        .expect("suspend original author");
    assert!(!home_ids(&pool, &reader).await.contains(&boost_wrapper));
    sqlx::query("UPDATE account SET suspended_at = NULL WHERE id = $1")
        .bind(&target)
        .execute(&pool)
        .await
        .expect("restore original author");
    assert!(home_ids(&pool, &reader).await.contains(&boost_wrapper));

    sqlx::query("UPDATE account SET deleted_at = now() WHERE id = $1")
        .bind(&target)
        .execute(&pool)
        .await
        .expect("delete original author");
    assert!(!home_ids(&pool, &reader).await.contains(&boost_wrapper));
}
