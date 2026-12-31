//! Store seam for on-demand resurrection of soft-deleted remote status links.

use chrono::{Duration, Utc};
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::accounts::{self, NewAccount, RemoteAccount};
use nodus_server_store::status_refetch;
use nodus_server_store::statuses::{self, NewRemoteStatus, NewStatus};

const RETENTION_DAYS: i64 = 14;

async fn seed_remote(pool: &PgPool, handle: &str) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri: &format!("https://remote.test/users/{handle}"),
            username: handle,
            domain: "remote.test",
            display_name: handle,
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

async fn seed_remote_note(pool: &PgPool, account_id: &str, uri: &str) -> statuses::StatusRow {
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
            created_at: Utc::now() - Duration::days(700),
            language: None,
        },
    )
    .await
    .expect("store remote note")
}

async fn soft_delete_row(pool: &PgPool, status_id: &str) {
    sqlx::query("UPDATE status SET deleted_at = now() WHERE id = $1")
        .bind(status_id)
        .execute(pool)
        .await
        .expect("soft-delete status");
}

async fn backdate_touch(pool: &PgPool, status_id: &str) {
    sqlx::query(
        "UPDATE status SET last_touched_at = now() - make_interval(days => $2) WHERE id = $1",
    )
    .bind(status_id)
    .bind(15_i32)
    .execute(pool)
    .await
    .expect("backdate last_touched_at");
}

#[sqlx::test(migrations = "./migrations")]
async fn a_deleted_row_is_visible_to_the_tombstone_lookup_and_restores_live(pool: PgPool) {
    let author = seed_remote(&pool, "alice").await;
    let uri = format!("https://remote.test/notes/{}", Id::new());
    let note = seed_remote_note(&pool, &author, &uri).await;
    backdate_touch(&pool, &note.id).await;
    assert_eq!(
        statuses::prune_unreferenced_remote(&pool, RETENTION_DAYS, 500)
            .await
            .expect("prune"),
        1
    );

    assert!(statuses::by_id(&pool, &note.id)
        .await
        .expect("live read")
        .is_none());
    let tombstone = statuses::by_id_including_deleted(&pool, &note.id)
        .await
        .expect("tombstone read")
        .expect("row is retained with its tombstone");
    assert!(tombstone.deleted_at.is_some());
    assert!(!tombstone.local);
    assert_eq!(tombstone.uri.as_deref(), Some(uri.as_str()));
    assert_eq!(tombstone.account_id, author);
    assert_eq!(
        statuses::by_uri_including_deleted(&pool, &uri)
            .await
            .expect("tombstone by uri")
            .expect("row found by uri")
            .id,
        note.id
    );

    let restored = statuses::restore_deleted(&pool, &note.id)
        .await
        .expect("restore")
        .expect("restored row");
    assert!(statuses::by_id(&pool, &note.id)
        .await
        .expect("live read")
        .is_some());
    let touched: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT last_touched_at FROM status WHERE id = $1")
            .bind(&note.id)
            .fetch_one(&pool)
            .await
            .expect("read touched clock");
    assert!(
        touched > Utc::now() - Duration::minutes(1),
        "restore refreshes the retention clock"
    );
    assert!(statuses::by_id_including_deleted(&pool, &note.id)
        .await
        .expect("tombstone re-read")
        .expect("row")
        .deleted_at
        .is_none());
    assert_eq!(restored.id, note.id);
}

#[sqlx::test(migrations = "./migrations")]
async fn restoring_a_deleted_boost_restores_original_first_and_rebuilds_the_edge(pool: PgPool) {
    let author = seed_remote(&pool, "alice").await;
    let booster = seed_remote(&pool, "bob").await;
    let original = seed_remote_note(
        &pool,
        &author,
        &format!("https://remote.test/notes/{}", Id::new()),
    )
    .await;
    let wrapper_id = Id::new().to_string();
    let (wrapper, created) = statuses::reblog_remote_status(
        &pool,
        &booster,
        &original.id,
        Some(&wrapper_id),
        Some(&format!("https://remote.test/announce/{}", Id::new())),
    )
    .await
    .expect("create remote boost")
    .expect("boost wrapper");
    assert!(created);

    backdate_touch(&pool, &original.id).await;
    backdate_touch(&pool, &wrapper.id).await;
    let pruned = statuses::prune_unreferenced_remote(&pool, RETENTION_DAYS, 500)
        .await
        .expect("prune");
    assert_eq!(pruned, 2, "both the original and wrapper are unreferenced");
    assert!(statuses::by_id(&pool, &original.id)
        .await
        .expect("original live read")
        .is_none());
    assert!(statuses::by_id(&pool, &wrapper.id)
        .await
        .expect("wrapper live read")
        .is_none());
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM status_boost WHERE status_id = $1 AND boost_status_id = $2",
        )
        .bind(&original.id)
        .bind(&wrapper.id)
        .fetch_one(&pool)
        .await
        .expect("read boost edge"),
        0,
        "prune removes the boost edge with the wrapper"
    );

    let restored = statuses::restore_deleted(&pool, &wrapper.id)
        .await
        .expect("restore wrapper")
        .expect("restored wrapper");
    assert_eq!(restored.id, wrapper.id);
    assert_eq!(restored.reblog_of_id.as_deref(), Some(original.id.as_str()));
    assert!(
        statuses::by_id(&pool, &original.id)
            .await
            .expect("original live read")
            .is_some(),
        "the deleted original is restored in the same transaction"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM status_boost WHERE status_id = $1 AND boost_status_id = $2",
        )
        .bind(&original.id)
        .bind(&wrapper.id)
        .fetch_one(&pool)
        .await
        .expect("read boost edge"),
        1,
        "the restored wrapper re-establishes its boost edge"
    );
    let reblogs: i64 = sqlx::query_scalar("SELECT reblogs_count FROM status WHERE id = $1")
        .bind(&original.id)
        .fetch_one(&pool)
        .await
        .expect("read reblogs_count");
    assert_eq!(reblogs, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn a_pure_renote_row_without_a_boost_relation_can_be_linked_before_restore(pool: PgPool) {
    let author = seed_remote(&pool, "alice").await;
    let other = seed_remote(&pool, "bob").await;
    let original = seed_remote_note(
        &pool,
        &other,
        &format!("https://misskey.test/notes/{}", Id::new()),
    )
    .await;
    let wrapper = seed_remote_note(
        &pool,
        &author,
        &format!("https://misskey.test/notes/{}", Id::new()),
    )
    .await;
    soft_delete_row(&pool, &wrapper.id).await;
    assert!(
        statuses::attach_boost_original(&pool, &wrapper.id, &original.id)
            .await
            .expect("attach renote target")
    );
    let restored = statuses::restore_deleted(&pool, &wrapper.id)
        .await
        .expect("restore wrapper")
        .expect("wrapper live");
    assert_eq!(restored.reblog_of_id.as_deref(), Some(original.id.as_str()));
    assert!(statuses::by_id(&pool, &original.id)
        .await
        .expect("original live read")
        .is_some());
}

#[sqlx::test(migrations = "./migrations")]
async fn local_deleted_statuses_are_never_restored(pool: PgPool) {
    let local = accounts::insert(
        &pool,
        &NewAccount {
            username: &format!("local_{}", Id::new()).to_lowercase(),
            display_name: "Local",
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("seed local account")
    .id;
    let id = Id::new().to_string();
    statuses::create(
        &pool,
        &NewStatus {
            id: &id,
            account_id: &local,
            content: "local post",
            content_html: "local post",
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
    .expect("create local status");
    sqlx::query("UPDATE status SET deleted_at = now() WHERE id = $1")
        .bind(&id)
        .execute(&pool)
        .await
        .expect("soft-delete local status");

    assert!(statuses::restore_deleted(&pool, &id)
        .await
        .expect("restore local")
        .is_none());
    assert!(statuses::by_id(&pool, &id)
        .await
        .expect("local live read")
        .is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn failed_refetch_cooldown_is_persistent_and_expires(pool: PgPool) {
    let author = seed_remote(&pool, "alice").await;
    let note = seed_remote_note(
        &pool,
        &author,
        &format!("https://remote.test/notes/{}", Id::new()),
    )
    .await;
    assert!(status_refetch::due(&pool, &note.id).await.expect("due"));
    status_refetch::mark_failed(&pool, &note.id, "the post origin reported it gone")
        .await
        .expect("mark failed");
    let state = status_refetch::state(&pool, &note.id)
        .await
        .expect("read state")
        .expect("state persisted");
    assert!(state.failed);
    assert_eq!(
        state.last_error.as_deref(),
        Some("the post origin reported it gone")
    );
    assert!(
        !status_refetch::due(&pool, &note.id).await.expect("due"),
        "a fresh failure waits out the cooldown"
    );

    sqlx::query("UPDATE status_refetch SET attempted_at = now() - interval '31 minutes' WHERE status_id = $1")
        .bind(&note.id)
        .execute(&pool)
        .await
        .expect("age failed attempt");
    assert!(
        status_refetch::due(&pool, &note.id).await.expect("due"),
        "the retry window elapses"
    );

    status_refetch::mark_success(&pool, &note.id)
        .await
        .expect("mark success");
    let state = status_refetch::state(&pool, &note.id)
        .await
        .expect("read state")
        .expect("state persisted");
    assert!(!state.failed);
    assert!(state.last_error.is_none());
    assert!(
        status_refetch::due(&pool, &note.id).await.expect("due"),
        "a success lets a later prune be resurrected without waiting"
    );
}
