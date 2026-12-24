//! Link-preview cards across the status surfaces and the local-publish refresh path.
//!
//! Read surfaces attach only stored cards; the background refresh a local publish starts
//! is the one path that fills a card, so the tests poll the stored-only read after a
//! create instead of assuming the detached task already ran.

mod support;

use std::time::Duration;

use serde_json::{json, Value};
use sqlx::PgPool;

use nodus_server_core::Id;
use nodus_server_store::link_previews;
use nodus_server_store::moderation::{self, Action};
use nodus_server_store::quotes;
use nodus_server_store::social;
use nodus_server_store::statuses::{self, NewStatus};

use support::{
    create_account, create_status, create_token, expect_ok, json_of, run_db_test, send, send_anon,
};

fn card(url: &str, title: &str) -> Value {
    json!({
        "url": url,
        "title": title,
        "description": "A stored description",
        "type": "link",
        "author_name": "",
        "author_url": "",
        "provider_name": "example.test",
        "provider_url": "https://example.test",
        "html": "",
        "width": 0,
        "height": 0,
        "image": null,
        "image_description": null,
        "embed_url": "",
        "blurhash": null,
        "kind": "link"
    })
}

async fn create_reply(
    pool: &PgPool,
    account_id: &str,
    parent_id: &str,
    parent_author: &str,
    content: &str,
) -> String {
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
            in_reply_to_id: Some(parent_id),
            in_reply_to_account_id: Some(parent_author),
            reblog_of_id: None,
            language: None,
        },
        &[],
        &[],
        &[],
    )
    .await
    .expect("create reply");
    id
}

fn find_status<'a>(items: &'a [Value], id: &str) -> &'a Value {
    items
        .iter()
        .find(|item| item["id"] == id)
        .unwrap_or_else(|| panic!("status {id} not in {items:?}"))
}

async fn create_link_status(app: &axum::Router, token: &str, text: &str) -> String {
    let (status, body) = send(
        app,
        token,
        "POST",
        "/api/v1/statuses",
        Some(json!({ "status": text })),
    )
    .await;
    let created = json_of(&expect_ok(status, &body, "create status"));
    created["id"].as_str().expect("created id").to_owned()
}

/// Polls the stored-only read until the local publish's background refresh stored a card.
async fn wait_for_card(app: &axum::Router, token: &str, id: &str, kind: &str) -> Value {
    for _ in 0..120 {
        let (status, body) = send(app, token, "GET", &format!("/api/v1/statuses/{id}"), None).await;
        let body = json_of(&expect_ok(status, &body, "poll status card"));
        if body["card"]["kind"] == kind {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("status {id} never stored a {kind} card");
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one fixture exercises every stored-card surface at once"
)]
async fn stored_cards_reach_status_timeline_context_page_search_notification_and_quote() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "preview-author").await;
        let reader = create_account(pool, "preview-reader").await;
        let booster = create_account(pool, "preview-booster").await;
        let reader_token = create_token(pool, &reader, &["read", "write"]).await;
        let author_token = create_token(pool, &author, &["read", "write"]).await;

        let root = create_status(
            pool,
            &author,
            "previewterm root https://example.test/root",
            "public",
            &[],
            &[],
        )
        .await;
        let reply = create_reply(
            pool,
            &reader,
            &root,
            &author,
            "reply https://example.test/reply",
        )
        .await;
        let quoted = create_status(
            pool,
            &author,
            "quoted https://example.test/quoted",
            "public",
            &[],
            &[],
        )
        .await;
        let quoting = create_status(pool, &reader, "a quote post", "public", &[], &[]).await;
        quotes::save(
            pool,
            &quoting,
            Some(&quoted),
            "https://example.test/quoted-uri",
        )
        .await
        .expect("quote relation");
        let boost = statuses::reblog(pool, &booster, &root)
            .await
            .expect("boost query")
            .expect("boost row");

        for (status, url, title) in [
            (&root, "https://example.test/root", "Root card"),
            (&reply, "https://example.test/reply", "Reply card"),
            (&quoted, "https://example.test/quoted", "Quoted card"),
        ] {
            link_previews::save(pool, status, url, &card(url, title), false)
                .await
                .expect("save preview");
        }

        let (status, body) = send(
            &app,
            &reader_token,
            "GET",
            &format!("/api/v1/statuses/{root}"),
            None,
        )
        .await;
        let body = json_of(&expect_ok(status, &body, "status show"));
        assert_eq!(body["card"]["title"], "Root card");
        assert_eq!(body["card"]["url"], "https://example.test/root");
        assert_eq!(body["card"]["kind"], "link");

        let (status, body) = send(
            &app,
            &reader_token,
            "GET",
            &format!("/api/v1/statuses/{root}/context"),
            None,
        )
        .await;
        let body = json_of(&expect_ok(status, &body, "context"));
        let reply_item = find_status(body["descendants"].as_array().expect("descendants"), &reply);
        assert_eq!(reply_item["card"]["title"], "Reply card");

        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/pages/status/{root}")).await;
        let body = json_of(&expect_ok(status, &body, "status page"));
        assert_eq!(body["status"]["card"]["title"], "Root card");
        let descendant = find_status(body["descendants"].as_array().expect("descendants"), &reply);
        assert_eq!(descendant["card"]["title"], "Reply card");

        let (status, body) =
            send(&app, &reader_token, "GET", "/api/v1/timelines/public", None).await;
        let body = json_of(&expect_ok(status, &body, "public timeline"));
        let timeline = body.as_array().expect("timeline array");
        assert_eq!(find_status(timeline, &root)["card"]["title"], "Root card");
        let quoting_item = find_status(timeline, &quoting);
        assert_eq!(quoting_item["quote"]["card"]["title"], "Quoted card");

        let (status, body) = send(
            &app,
            &reader_token,
            "GET",
            &format!("/api/v1/accounts/{booster}/statuses"),
            None,
        )
        .await;
        let body = json_of(&expect_ok(status, &body, "boost page"));
        let boost_item = find_status(body.as_array().expect("account statuses"), &boost.id);
        assert!(
            boost_item["card"].is_null(),
            "a boost wrapper has no card of its own: {boost_item}"
        );
        assert_eq!(boost_item["reblog"]["card"]["title"], "Root card");

        let (status, body) = send(
            &app,
            &reader_token,
            "GET",
            &format!("/api/v1/statuses/{quoting}"),
            None,
        )
        .await;
        let body = json_of(&expect_ok(status, &body, "quoting status"));
        assert_eq!(body["quote"]["card"]["title"], "Quoted card");

        let (status, body) = send(
            &app,
            &reader_token,
            "GET",
            "/api/v2/search?q=previewterm&type=statuses",
            None,
        )
        .await;
        let body = json_of(&expect_ok(status, &body, "search"));
        let found = body["statuses"].as_array().expect("search statuses");
        assert_eq!(find_status(found, &root)["card"]["title"], "Root card");

        social::favourite(pool, &reader, &root)
            .await
            .expect("favourite");
        let (status, body) = send(&app, &author_token, "GET", "/api/v1/notifications", None).await;
        let body = json_of(&expect_ok(status, &body, "notifications"));
        let notification = body
            .as_array()
            .expect("notifications")
            .iter()
            .find(|item| item["status"]["id"] == root)
            .expect("notification for root");
        assert_eq!(notification["status"]["card"]["title"], "Root card");

        let (status, body) = send_anon(&app, "GET", "/api/v1/trends/links").await;
        let body = json_of(&expect_ok(status, &body, "trends links"));
        let trends = body.as_array().expect("trends array");
        assert!(
            trends
                .iter()
                .any(|item| item["url"] == "https://example.test/root"),
            "the recent public link card is listed: {body}"
        );
    })
    .await;
}

#[tokio::test]
async fn local_account_and_status_links_store_rich_cards_without_the_network() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let target = create_account(pool, "preview-target").await;
        let reader = create_account(pool, "preview-local-reader").await;
        let token = create_token(pool, &reader, &["read", "write"]).await;
        let target_username = store
            .account(&target)
            .await
            .expect("target account")
            .expect("row")
            .username;
        let target_status =
            create_status(pool, &target, "the target body", "public", &[], &[]).await;
        let private_target =
            create_status(pool, &target, "private body", "private", &[], &[]).await;

        let account_link = create_link_status(
            &app,
            &token,
            &format!("profile https://social.test/users/{target_username}"),
        )
        .await;
        let status_link = create_link_status(
            &app,
            &token,
            &format!("post https://social.test/statuses/{target_status}"),
        )
        .await;
        let private_link = create_link_status(
            &app,
            &token,
            &format!("secret https://social.test/statuses/{private_target}"),
        )
        .await;

        let body = wait_for_card(&app, &token, &account_link, "account").await;
        assert_eq!(body["card"]["account"]["id"], target);
        assert_eq!(body["card"]["account"]["acct"], target_username);
        assert_eq!(
            body["card"]["url"],
            format!("https://social.test/@{target_username}")
        );
        assert!(
            body["card"]["account"].get("private_key_pem").is_none(),
            "the nested account is the public DTO: {body}"
        );

        let body = wait_for_card(&app, &token, &status_link, "status").await;
        assert_eq!(body["card"]["status"]["id"], target_status);
        assert_eq!(body["card"]["status"]["account"]["id"], target);
        assert!(
            body["card"]["status"]["content"]
                .as_str()
                .is_some_and(|content| content.contains("the target body")),
            "the nested status carries its public content: {body}"
        );

        let body = wait_for_card(&app, &token, &private_link, "link").await;
        assert_eq!(
            body["card"]["url"],
            format!("https://social.test/statuses/{private_target}"),
            "a non-public target falls back to a generic card: {body}"
        );
        assert!(body["card"]["status"].is_null());
        assert!(
            !body.to_string().contains("private body"),
            "the private target's content must not leak into the preview: {body}"
        );

        let stored = link_previews::by_statuses(
            pool,
            &[
                account_link.clone(),
                status_link.clone(),
                private_link.clone(),
            ],
        )
        .await
        .expect("stored previews");
        assert_eq!(stored[&account_link].card["kind"], "account");
        assert_eq!(stored[&status_link].card["kind"], "status");
        assert_eq!(stored[&private_link].card["kind"], "link");
        assert!(
            !stored[&private_link]
                .card
                .to_string()
                .contains("private body"),
            "the stored fallback never carries the hidden target's content"
        );
    })
    .await;
}

#[tokio::test]
async fn a_blocked_fetch_stores_a_fallback_card_and_the_url_cache_reuses_cards() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "preview-fallback").await;
        let token = create_token(pool, &author, &["read", "write"]).await;

        let failed = create_link_status(&app, &token, "broken https://127.0.0.1/private").await;
        let body = wait_for_card(&app, &token, &failed, "link").await;
        assert_eq!(body["card"]["url"], "https://127.0.0.1/private");
        assert_eq!(body["card"]["title"], "127.0.0.1");
        let stored = link_previews::by_statuses(pool, std::slice::from_ref(&failed))
            .await
            .expect("stored failure");
        assert!(
            stored[&failed].failed,
            "the failed fetch is marked for retry"
        );

        let shared = "https://example.test/shared";
        let cached = card(shared, "Cached card");
        link_previews::save_url(pool, shared, &cached, false)
            .await
            .expect("seed url cache");
        let first = create_link_status(&app, &token, &format!("one {shared}")).await;
        let second = create_link_status(&app, &token, &format!("two {shared}")).await;
        for status_id in [&first, &second] {
            let body = wait_for_card(&app, &token, status_id, "link").await;
            assert_eq!(body["card"]["title"], "Cached card");
        }
        let stored = link_previews::by_statuses(pool, &[first.clone(), second.clone()])
            .await
            .expect("stored url cache hits");
        assert_eq!(stored[&first].card["title"], "Cached card");
        assert_eq!(stored[&second].card["title"], "Cached card");
    })
    .await;
}

#[tokio::test]
async fn creating_a_post_with_a_blocked_link_returns_without_waiting_for_the_fetch() {
    run_db_test(|store, app| async move {
        let author = create_account(store.pool(), "preview-create").await;
        let token = create_token(store.pool(), &author, &["read", "write"]).await;
        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/statuses",
            Some(json!({ "status": "composed https://127.0.0.1/blocked" })),
        )
        .await;
        let created = json_of(&expect_ok(status, &body, "create status"));
        let created_id = created["id"].as_str().expect("created id").to_owned();
        assert!(
            created["card"].is_null() || created["card"]["kind"].is_string(),
            "the create response is a complete status document: {created}"
        );
        // The background refresh is best effort; the stored-only read is the deterministic path.
        let shown = wait_for_card(&app, &token, &created_id, "link").await;
        assert_eq!(shown["card"]["title"], "127.0.0.1");
    })
    .await;
}

#[tokio::test]
async fn a_stored_rich_card_is_withheld_once_its_target_turns_private_or_is_deleted() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let target = create_account(pool, "preview-stale-target").await;
        let reader = create_account(pool, "preview-stale-reader").await;
        let token = create_token(pool, &reader, &["read", "write"]).await;
        let target_status = create_status(
            pool,
            &target,
            "stale target secret body 731",
            "public",
            &[],
            &[],
        )
        .await;
        let referring = create_link_status(
            &app,
            &token,
            &format!("see https://social.test/statuses/{target_status}"),
        )
        .await;

        let body = wait_for_card(&app, &token, &referring, "status").await;
        assert!(
            body["card"]["status"]["content"]
                .as_str()
                .is_some_and(|content| content.contains("stale target secret body 731")),
            "the public target is embedded first: {body}"
        );

        // A visibility narrowing with no purge hook must still not paint the frozen body.
        sqlx::query("UPDATE status SET visibility = 'private' WHERE id = $1")
            .bind(&target_status)
            .execute(pool)
            .await
            .expect("narrow target visibility");
        let (status, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/statuses/{referring}"),
            None,
        )
        .await;
        let body = json_of(&expect_ok(status, &body, "status after narrowing"));
        assert!(
            body["card"].is_null(),
            "a rich card whose target turned private is withheld: {body}"
        );
        assert!(
            !body.to_string().contains("stale target secret body 731"),
            "the narrowed target body does not leak: {body}"
        );

        // Deleting the target purges the stored row so the same card never comes back.
        assert!(statuses::delete_owned(pool, &target_status, &target)
            .await
            .expect("delete target"));
        let stored = link_previews::by_statuses(pool, std::slice::from_ref(&referring))
            .await
            .expect("read referring preview");
        assert!(
            stored.is_empty(),
            "deleting the target clears the card that embedded it"
        );
        let (status, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/statuses/{referring}"),
            None,
        )
        .await;
        let body = json_of(&expect_ok(status, &body, "status after deletion"));
        assert!(body["card"].is_null());
        assert!(!body.to_string().contains("stale target secret body 731"));
    })
    .await;
}

#[tokio::test]
async fn a_sensitive_target_status_card_omits_the_body_outside_its_warning() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let target = create_account(pool, "preview-sensitive-target").await;
        let reader = create_account(pool, "preview-sensitive-reader").await;
        let token = create_token(pool, &reader, &["read", "write"]).await;
        let target_status = create_status(
            pool,
            &target,
            "sensitive target secret body 914",
            "public",
            &[],
            &[],
        )
        .await;
        sqlx::query(
            "UPDATE status SET sensitive = true, spoiler_text = 'CW warning 914' WHERE id = $1",
        )
        .bind(&target_status)
        .execute(pool)
        .await
        .expect("mark target sensitive");
        let referring = create_link_status(
            &app,
            &token,
            &format!("see https://social.test/statuses/{target_status}"),
        )
        .await;

        let body = wait_for_card(&app, &token, &referring, "status").await;
        assert_eq!(body["card"]["status"]["sensitive"], true);
        assert_eq!(body["card"]["status"]["spoiler_text"], "CW warning 914");
        assert_eq!(body["card"]["description"], "CW warning 914");
        assert!(
            body["card"]["status"].get("content").is_none(),
            "a sensitive status card omits content: {body}"
        );
        assert!(
            body["card"]["status"].get("content_text").is_none(),
            "a sensitive status card omits content_text: {body}"
        );
        assert!(
            !body
                .to_string()
                .contains("sensitive target secret body 914"),
            "the sensitive body never reaches the card: {body}"
        );
    })
    .await;
}

#[tokio::test]
async fn trends_links_applies_the_public_listing_moderation_gate() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "preview-trend-author").await;
        let status = create_status(
            pool,
            &author,
            "trend link https://example.test/silenced",
            "public",
            &[],
            &[],
        )
        .await;
        let card = card("https://example.test/silenced", "Silenced link card");
        link_previews::save(pool, &status, "https://example.test/silenced", &card, false)
            .await
            .expect("seed trend card");

        let (status_code, body) = send_anon(&app, "GET", "/api/v1/trends/links").await;
        let body = json_of(&expect_ok(
            status_code,
            &body,
            "trends links before silence",
        ));
        assert!(
            body.as_array()
                .expect("trends array")
                .iter()
                .any(|item| item["url"] == "https://example.test/silenced"),
            "a public author's link is listed first: {body}"
        );

        moderation::apply_action(pool, &author, Action::Silence)
            .await
            .expect("silence author");
        let (status_code, body) = send_anon(&app, "GET", "/api/v1/trends/links").await;
        let body = json_of(&expect_ok(status_code, &body, "trends links after silence"));
        assert!(
            body.as_array()
                .expect("trends array")
                .iter()
                .all(|item| item["url"] != "https://example.test/silenced"),
            "a silenced author's link is hidden from trends/links: {body}"
        );
    })
    .await;
}
