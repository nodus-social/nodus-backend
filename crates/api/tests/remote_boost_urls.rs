//! Status URLs for remote boost wrappers and ordinary remote/local statuses.
//!
//! A boost wrapper has no page of its own on the peer, so its API URL must be the
//! announcement's canonical identity or the wrapped status's canonical URL — never a
//! fabricated `https://{remote-domain}/@{username}/{our-local-id}`.

mod support;

use serde_json::Value;
use sqlx::PgPool;

use chrono::Utc;
use nodus_server_core::Id;
use nodus_server_store::accounts::{self, RemoteAccount};
use nodus_server_store::statuses::{self, NewRemoteStatus, StatusRow};

use support::{create_account, create_status, expect_ok, json_of, run_db_test, send_anon};

async fn seed_remote(pool: &PgPool, uri: &str, username: &str, domain: &str) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri,
            username,
            domain,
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

async fn seed_note(pool: &PgPool, account_id: &str, uri: &str) -> StatusRow {
    let id = Id::new().to_string();
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id: &id,
            account_id,
            uri,
            content: "boosted note",
            content_html: "<p>boosted note</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: None,
            in_reply_to_account_id: None,
            created_at: Utc::now(),
            language: None,
        },
    )
    .await
    .expect("store the boosted note")
}

/// Stops single-status and thread reads from fetching the fake `.test` origins.
async fn quiet_remote_reads(pool: &PgPool, account_ids: &[&str], note_ids: &[&str]) {
    for id in account_ids {
        sqlx::query(
            "UPDATE account SET remote_backfill_at = now(), remote_outbox_at = now() \
              WHERE id = $1",
        )
        .bind(id)
        .execute(pool)
        .await
        .expect("throttle remote account");
    }
    for id in note_ids {
        sqlx::query("UPDATE status SET remote_counts_at = now() WHERE id = $1")
            .bind(id)
            .execute(pool)
            .await
            .expect("throttle remote status");
        sqlx::query(
            "INSERT INTO remote_thread_backfill (status_id, fetched_at, failed) \
             VALUES ($1, now(), false) \
             ON CONFLICT (status_id) DO UPDATE SET fetched_at = now(), failed = false",
        )
        .bind(id)
        .execute(pool)
        .await
        .expect("mark thread backfilled");
    }
}

fn timeline_item<'a>(items: &'a Value, id: &str) -> &'a Value {
    items
        .as_array()
        .expect("timeline array")
        .iter()
        .find(|item| item["id"] == id)
        .unwrap_or_else(|| panic!("status {id} absent from timeline"))
}

/// Checks the single-status, Mastodon timeline and pages hydration surfaces agree.
async fn assert_boost_url(app: &axum::Router, wrapper_id: &str, expected: &str) {
    let (status, body) = send_anon(app, "GET", &format!("/api/v1/statuses/{wrapper_id}")).await;
    let dto = json_of(&expect_ok(status, &body, "single status"));
    assert_eq!(dto["url"], expected, "single status url: {dto}");
    assert_eq!(dto["uri"], expected, "single status uri: {dto}");
    assert!(
        !dto["url"].as_str().expect("url").contains(wrapper_id),
        "url must not embed the local status id: {dto}"
    );

    let (status, body) = send_anon(app, "GET", "/api/v1/timelines/public").await;
    let timeline = json_of(&expect_ok(status, &body, "public timeline"));
    let item = timeline_item(&timeline, wrapper_id);
    assert_eq!(item["url"], expected, "timeline url: {item}");
    assert_eq!(item["uri"], expected, "timeline uri: {item}");

    let (status, body) = send_anon(app, "GET", &format!("/api/v1/pages/status/{wrapper_id}")).await;
    let page = json_of(&expect_ok(status, &body, "status page"));
    assert_eq!(page["status"]["url"], expected, "page status url: {page}");
    assert_eq!(page["status"]["uri"], expected, "page status uri: {page}");
}

#[tokio::test]
async fn a_remote_boost_with_an_announce_uri_keeps_that_canonical_identity() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let booster = seed_remote(
            pool,
            "https://misskey.io/users/coffee_oishii",
            "coffee_oishii",
            "misskey.io",
        )
        .await;
        let author = seed_remote(pool, "https://origin.test/users/bob", "bob", "origin.test").await;
        let original = seed_note(pool, &author, "https://origin.test/notes/1").await;
        let announce = "https://misskey.io/notes/announce-1/activity";
        let boost_id = Id::new().to_string();
        let (wrapper, created) = statuses::reblog_remote_status(
            pool,
            &booster,
            &original.id,
            Some(&boost_id),
            Some(announce),
        )
        .await
        .expect("boost the note")
        .expect("a public note can be boosted");
        assert!(created);
        assert_eq!(wrapper.uri.as_deref(), Some(announce));

        quiet_remote_reads(pool, &[&booster, &author], &[&original.id]).await;
        assert_boost_url(&app, &wrapper.id, announce).await;
    })
    .await;
}

#[tokio::test]
async fn a_legacy_remote_boost_without_uri_falls_back_to_the_original_url() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let booster = seed_remote(
            pool,
            "https://misskey.io/users/coffee_oishii",
            "coffee_oishii",
            "misskey.io",
        )
        .await;
        let author = seed_remote(pool, "https://origin.test/users/bob", "bob", "origin.test").await;
        let note_uri = "https://origin.test/notes/2";
        let original = seed_note(pool, &author, note_uri).await;
        let boost_id = Id::new().to_string();
        let (wrapper, _) = statuses::reblog_remote_status(
            pool,
            &booster,
            &original.id,
            Some(&boost_id),
            Some("https://misskey.io/notes/announce-2/activity"),
        )
        .await
        .expect("boost the note")
        .expect("a public note can be boosted");
        sqlx::query("UPDATE status SET uri = NULL WHERE id = $1")
            .bind(&wrapper.id)
            .execute(pool)
            .await
            .expect("clear the wrapper uri like an old row");

        quiet_remote_reads(pool, &[&booster, &author], &[&original.id]).await;
        assert_boost_url(&app, &wrapper.id, note_uri).await;

        let (status, body) =
            send_anon(&app, "GET", &format!("/api/v1/statuses/{}", wrapper.id)).await;
        let dto = json_of(&expect_ok(status, &body, "legacy boost"));
        assert!(
            !dto["url"]
                .as_str()
                .expect("url")
                .starts_with("https://misskey.io/@coffee_oishii/"),
            "a legacy wrapper must not fabricate a remote profile link: {dto}"
        );
    })
    .await;
}

#[tokio::test]
async fn an_inbound_boost_of_a_local_status_falls_back_to_the_local_original() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let local_author = create_account(pool, "boosted").await;
        let local_username = store
            .account(&local_author)
            .await
            .expect("read local account")
            .expect("local account")
            .username;
        let local_status =
            create_status(pool, &local_author, "local post", "public", &[], &[]).await;
        let booster = seed_remote(
            pool,
            "https://misskey.io/users/coffee_oishii",
            "coffee_oishii",
            "misskey.io",
        )
        .await;
        let announce = "https://misskey.io/notes/announce-3/activity";
        let boost_id = Id::new().to_string();
        let wrapper =
            statuses::reblog_with_id(pool, &booster, &local_status, &boost_id, Some(announce))
                .await
                .expect("boost the local status")
                .expect("a public note can be boosted");
        assert_eq!(wrapper.uri.as_deref(), Some(announce));

        quiet_remote_reads(pool, &[&booster], &[]).await;
        assert_boost_url(&app, &wrapper.id, announce).await;

        sqlx::query("UPDATE status SET uri = NULL WHERE id = $1")
            .bind(&wrapper.id)
            .execute(pool)
            .await
            .expect("clear the wrapper uri like an old row");
        let expected = format!("https://social.test/@{local_username}/{local_status}");
        assert_boost_url(&app, &wrapper.id, &expected).await;
    })
    .await;
}

#[tokio::test]
async fn ordinary_remote_and_local_statuses_keep_their_own_urls() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let local_author = create_account(pool, "plain").await;
        let local_username = store
            .account(&local_author)
            .await
            .expect("read local account")
            .expect("local account")
            .username;
        let local_status =
            create_status(pool, &local_author, "local post", "public", &[], &[]).await;
        let expected_local = format!("https://social.test/@{local_username}/{local_status}");

        let (status, body) =
            send_anon(&app, "GET", &format!("/api/v1/statuses/{local_status}")).await;
        let dto = json_of(&expect_ok(status, &body, "local status"));
        assert_eq!(
            dto["url"].as_str(),
            Some(expected_local.as_str()),
            "local url: {dto}"
        );
        assert_eq!(
            dto["uri"].as_str(),
            Some(expected_local.as_str()),
            "local uri: {dto}"
        );

        let author = seed_remote(pool, "https://origin.test/users/bob", "bob", "origin.test").await;
        let note_uri = "https://origin.test/notes/3";
        let remote = seed_note(pool, &author, note_uri).await;
        quiet_remote_reads(pool, &[&author], &[&remote.id]).await;

        let (status, body) =
            send_anon(&app, "GET", &format!("/api/v1/statuses/{}", remote.id)).await;
        let dto = json_of(&expect_ok(status, &body, "remote status"));
        assert_eq!(dto["url"], note_uri, "remote url: {dto}");
        assert_eq!(dto["uri"], note_uri, "remote uri: {dto}");

        let (status, body) = send_anon(&app, "GET", "/api/v1/timelines/public").await;
        let timeline = json_of(&expect_ok(status, &body, "public timeline"));
        assert_eq!(
            timeline_item(&timeline, &local_status)["url"].as_str(),
            Some(expected_local.as_str())
        );
        assert_eq!(timeline_item(&timeline, &remote.id)["url"], note_uri);
    })
    .await;
}
