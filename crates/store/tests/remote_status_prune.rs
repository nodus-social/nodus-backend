//! Remote cache retention is measured from local activity, not publication age.
//!
//! A backfilled old post is inserted now and must survive repeated prune sweeps until it
//! has been untouched for the retention window; a touched, refreshed or interacted post
//! stays alive and is only pruned once the interaction is gone and the clock elapses.

use chrono::{DateTime, Duration, Utc};
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount, RemoteAccount};
use nodus_server_store::reactions;
use nodus_server_store::remote_counts::{self, RemoteStatusCounts};
use nodus_server_store::social;
use nodus_server_store::statuses::{self, NewRemoteStatus, NewStatus};

const RETENTION_DAYS: i64 = 14;
const BATCH_LIMIT: i64 = 500;

async fn seed_remote(pool: &PgPool) -> String {
    accounts::upsert_remote(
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
    .expect("seed remote actor")
    .id
}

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
    .expect("seed local account")
    .id
}

async fn store_remote(
    pool: &PgPool,
    account_id: &str,
    uri: &str,
    created_at: DateTime<Utc>,
) -> statuses::StatusRow {
    let id = Id::new().to_string();
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &id,
            account_id,
            uri,
            content: "remote post",
            content_html: "<p>remote post</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at,
            language: None,
        },
    )
    .await
    .expect("store remote note")
}

async fn last_touched(pool: &PgPool, status_id: &str) -> DateTime<Utc> {
    sqlx::query_scalar("SELECT last_touched_at FROM status WHERE id = $1")
        .bind(status_id)
        .fetch_one(pool)
        .await
        .expect("read last_touched_at")
}

async fn backdate_touch(pool: &PgPool, status_id: &str, days: i32) {
    sqlx::query(
        "UPDATE status SET last_touched_at = now() - make_interval(days => $2) WHERE id = $1",
    )
    .bind(status_id)
    .bind(days)
    .execute(pool)
    .await
    .expect("backdate last_touched_at");
}

async fn prune(pool: &PgPool) -> u64 {
    statuses::prune_unreferenced_remote(pool, RETENTION_DAYS, BATCH_LIMIT)
        .await
        .expect("prune unreferenced remote statuses")
}

#[sqlx::test(migrations = "./migrations")]
async fn backfilled_old_posts_survive_repeated_prune_until_untouched(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let old = Utc::now() - Duration::days(730);
    let first = store_remote(&pool, &author, "https://remote.test/notes/old-1", old).await;
    let second = store_remote(&pool, &author, "https://remote.test/notes/old-2", old).await;

    assert!(
        last_touched(&pool, &first.id).await > Utc::now() - Duration::minutes(1),
        "a backfilled old post is inserted with a fresh local touch time"
    );
    assert_eq!(
        prune(&pool).await,
        0,
        "freshly backfilled old posts are kept"
    );
    assert_eq!(prune(&pool).await, 0, "a repeated sweep deletes nothing");
    assert!(statuses::by_id(&pool, &first.id)
        .await
        .expect("read first")
        .is_some());
    assert!(statuses::by_id(&pool, &second.id)
        .await
        .expect("read second")
        .is_some());

    backdate_touch(&pool, &first.id, 15).await;
    assert_eq!(prune(&pool).await, 1, "only the untouched status expires");
    assert!(statuses::by_id(&pool, &first.id)
        .await
        .expect("read pruned first")
        .is_none());
    assert!(statuses::by_id(&pool, &second.id)
        .await
        .expect("read fresh second")
        .is_some());
    assert_eq!(
        prune(&pool).await,
        0,
        "the pruned row is not selected again"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn an_interacted_old_post_survives_until_interaction_ends_and_clock_elapses(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let reader = seed_local(&pool, "reader").await;
    let old = Utc::now() - Duration::days(730);
    let status = store_remote(&pool, &author, "https://remote.test/notes/favourited", old).await;

    social::favourite(&pool, &reader, &status.id)
        .await
        .expect("favourite");
    backdate_touch(&pool, &status.id, 30).await;
    assert_eq!(
        prune(&pool).await,
        0,
        "a local favourite keeps the post alive"
    );
    assert!(statuses::by_id(&pool, &status.id)
        .await
        .expect("read favourited")
        .is_some());

    social::unfavourite(&pool, &reader, &status.id)
        .await
        .expect("unfavourite");
    sqlx::query("DELETE FROM notification WHERE status_id = $1")
        .bind(&status.id)
        .execute(&pool)
        .await
        .expect("drop the favourite notification tie");
    assert!(
        last_touched(&pool, &status.id).await > Utc::now() - Duration::minutes(1),
        "removing the interaction touches the post"
    );
    assert_eq!(prune(&pool).await, 0, "the fresh touch restarts retention");
    backdate_touch(&pool, &status.id, 15).await;
    assert_eq!(prune(&pool).await, 1, "with no tie and no touch it expires");
}

#[sqlx::test(migrations = "./migrations")]
async fn bookmarks_and_reactions_touch_and_protect_old_posts(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let reader = seed_local(&pool, "reader").await;
    let old = Utc::now() - Duration::days(730);
    let bookmarked =
        store_remote(&pool, &author, "https://remote.test/notes/bookmarked", old).await;
    let reacted = store_remote(&pool, &author, "https://remote.test/notes/reacted", old).await;

    social::bookmark(&pool, &reader, &bookmarked.id)
        .await
        .expect("bookmark");
    assert!(
        last_touched(&pool, &bookmarked.id).await > Utc::now() - Duration::minutes(1),
        "bookmarking touches the post"
    );
    reactions::set_reaction(&pool, &reacted.id, &reader, "🔥")
        .await
        .expect("react");
    assert!(
        last_touched(&pool, &reacted.id).await > Utc::now() - Duration::minutes(1),
        "reacting touches the post"
    );

    backdate_touch(&pool, &bookmarked.id, 30).await;
    backdate_touch(&pool, &reacted.id, 30).await;
    assert_eq!(
        prune(&pool).await,
        0,
        "bookmark and reaction keep posts alive"
    );

    social::unbookmark(&pool, &reader, &bookmarked.id)
        .await
        .expect("remove bookmark");
    reactions::remove_reaction(&pool, &reacted.id, &reader)
        .await
        .expect("remove reaction");
    backdate_touch(&pool, &bookmarked.id, 15).await;
    backdate_touch(&pool, &reacted.id, 15).await;
    assert_eq!(
        prune(&pool).await,
        2,
        "both expire once interactions are gone"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn refreshes_edits_and_count_reads_touch_the_retention_clock(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let old = Utc::now() - Duration::days(730);
    let uri = "https://remote.test/notes/refreshed";
    let status = store_remote(&pool, &author, uri, old).await;

    backdate_touch(&pool, &status.id, 30).await;
    let updated = statuses::upsert_remote(
        &pool,
        &NewRemoteStatus {
            id: &status.id,
            account_id: &author,
            uri,
            content: "edited remotely",
            content_html: "<p>edited remotely</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: old,
            language: None,
        },
    )
    .await
    .expect("refresh remote status");
    assert_eq!(updated.id, status.id);
    assert_eq!(
        updated.created_at, status.created_at,
        "publication time is preserved"
    );
    assert!(
        last_touched(&pool, &status.id).await > Utc::now() - Duration::minutes(1),
        "an upsert refresh touches the post"
    );

    backdate_touch(&pool, &status.id, 30).await;
    statuses::update_remote_content(
        &pool,
        uri,
        &author,
        "edited again",
        "<p>edited again</p>",
        "",
        false,
        None,
    )
    .await
    .expect("update remote content")
    .expect("status exists");
    assert!(
        last_touched(&pool, &status.id).await > Utc::now() - Duration::minutes(1),
        "an edit touches the post"
    );

    let counts = RemoteStatusCounts {
        favourites_count: Some(3),
        reblogs_count: None,
        replies_count: Some(1),
        reactions: None,
        reaction_emojis: None,
    };
    backdate_touch(&pool, &status.id, 30).await;
    remote_counts::record_inline(&pool, &status.id, &counts)
        .await
        .expect("record inline counts");
    assert!(
        last_touched(&pool, &status.id).await > Utc::now() - Duration::minutes(1),
        "inline count ingest touches the post"
    );

    backdate_touch(&pool, &status.id, 30).await;
    remote_counts::save(&pool, &status.id, &counts)
        .await
        .expect("save counts")
        .expect("remote status");
    assert!(
        last_touched(&pool, &status.id).await > Utc::now() - Duration::minutes(1),
        "a remote count refresh touches the post"
    );

    let reader = seed_local(&pool, "booster").await;
    let boosted = store_remote(&pool, &author, "https://remote.test/notes/boosted", old).await;
    backdate_touch(&pool, &boosted.id, 30).await;
    let boost = statuses::reblog(&pool, &reader, &boosted.id)
        .await
        .expect("boost remote status")
        .expect("boost row");
    assert!(
        last_touched(&pool, &boost.id).await > Utc::now() - Duration::minutes(1),
        "a boost row is inserted freshly touched"
    );
    assert!(
        last_touched(&pool, &boosted.id).await > Utc::now() - Duration::minutes(1),
        "boosting refreshes the original post"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn local_and_pinned_remote_statuses_ignore_the_retention_clock(pool: PgPool) {
    let author = seed_remote(&pool).await;
    let local_author = seed_local(&pool, "local_author").await;
    let old = Utc::now() - Duration::days(730);

    let remote = store_remote(&pool, &author, "https://remote.test/notes/pinned", old).await;
    sqlx::query("UPDATE status SET pinned_at = now() WHERE id = $1")
        .bind(&remote.id)
        .execute(&pool)
        .await
        .expect("pin remote status");

    let local_id = Id::new().to_string();
    statuses::create(
        &pool,
        &NewStatus {
            id: &local_id,
            account_id: &local_author,
            content: "local",
            content_html: "local",
            content_source: Some("local"),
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
    .expect("create local status");

    backdate_touch(&pool, &remote.id, 30).await;
    backdate_touch(&pool, &local_id, 30).await;
    assert_eq!(prune(&pool).await, 0);
    assert!(statuses::by_id(&pool, &remote.id)
        .await
        .expect("read pinned")
        .is_some());
    assert!(statuses::by_id(&pool, &local_id)
        .await
        .expect("read local")
        .is_some());
}
