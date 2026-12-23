//! Quote-post wire shape: single status, reblog wrapper, page batches and missing targets.

mod support;

use serde_json::Value;

use nodus_server_store::{quotes, statuses};

use support::{create_account, create_status, expect_ok, json_of, run_db_test, send_anon};

const TARGET_URI: &str = "https://remote.test/notes/target";
const MISSING_URI: &str = "https://remote.test/notes/missing";

fn find_status<'a>(body: &'a Value, id: &str) -> &'a Value {
    body.as_array()
        .expect("status page")
        .iter()
        .find(|item| item["id"] == id)
        .unwrap_or_else(|| panic!("status {id} absent from {body}"))
}

#[tokio::test]
async fn a_single_status_carries_one_level_of_quote_without_looping() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let alice = create_account(pool, "quote_author").await;
        let bob = create_account(pool, "quote_booster").await;
        let target = create_status(pool, &alice, "target body", "public", &[], &[]).await;
        let source = create_status(pool, &alice, "source body", "public", &[], &[]).await;

        quotes::save(pool, &source, Some(&target), TARGET_URI)
            .await
            .expect("store quote");
        // A cycle in storage must not make the one-level hydration recurse forever.
        quotes::save(
            pool,
            &target,
            Some(&source),
            "https://remote.test/notes/source",
        )
        .await
        .expect("store back-reference");

        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{source}")).await;
        let body = json_of(&expect_ok(status, &body, "single quoted status"));
        assert_eq!(body["quote"]["id"], target);
        assert!(
            body["quote"]["quote"].is_null(),
            "quote hydrates one level only"
        );

        let boost = statuses::reblog(pool, &bob, &source)
            .await
            .expect("boost")
            .expect("boost row");
        let (status, body) =
            send_anon(&app, "GET", &format!("/api/v1/statuses/{}", boost.id)).await;
        let body = json_of(&expect_ok(status, &body, "boosted quote"));
        assert!(
            body["quote"].is_null(),
            "quote belongs to the original, not the wrapper"
        );
        assert_eq!(body["reblog"]["id"], source);
        assert_eq!(body["reblog"]["quote"]["id"], target);
        assert!(body["reblog"]["quote"]["quote"].is_null());
    })
    .await;
}

#[tokio::test]
async fn timelines_and_account_pages_batch_hydrate_quotes_and_strip_inline_markup() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let alice = create_account(pool, "quote_batch").await;
        let target = create_status(pool, &alice, "quoted target", "public", &[], &[]).await;
        let source = create_status(pool, &alice, "quoting body", "public", &[], &[]).await;
        quotes::save(pool, &source, Some(&target), TARGET_URI)
            .await
            .expect("store quote");

        let inline = format!(
            r#"<p>still visible</p><span class="quote-inline">RE: <a href="{MISSING_URI}">{MISSING_URI}</a></span>"#
        );
        let orphan = create_status(pool, &alice, &inline, "public", &[], &[]).await;
        quotes::save(pool, &orphan, None, MISSING_URI)
            .await
            .expect("store unresolved quote");

        let (status, body) = send_anon(&app, "GET", "/api/v1/timelines/public").await;
        let timeline = json_of(&expect_ok(status, &body, "public timeline"));
        let item = find_status(&timeline, &source);
        assert_eq!(item["quote"]["id"], target);
        assert!(item["quote"]["quote"].is_null());

        let orphan_item = find_status(&timeline, &orphan);
        assert!(orphan_item["quote"].is_null(), "a missing target is omitted");
        let content = orphan_item["content"].as_str().expect("content");
        assert!(content.contains("still visible"));
        assert!(!content.contains("quote-inline"));
        assert!(!content.contains("RE:"));
        assert!(!content.contains(MISSING_URI));

        let (status, body) = send_anon(
            &app,
            "GET",
            &format!("/api/v1/accounts/{alice}/statuses"),
        )
        .await;
        let page = json_of(&expect_ok(status, &body, "account statuses"));
        assert_eq!(find_status(&page, &source)["quote"]["id"], target);
        assert!(find_status(&page, &orphan)["quote"].is_null());

        let (status, body) = send_anon(
            &app,
            "GET",
            &format!("/api/v1/pages/profile/{alice}"),
        )
        .await;
        let profile = json_of(&expect_ok(status, &body, "profile page"));
        assert_eq!(
            find_status(&profile["statuses"], &source)["quote"]["id"],
            target
        );
        assert!(find_status(&profile["statuses"], &orphan)["quote"].is_null());
    })
    .await;
}

#[tokio::test]
async fn a_deleted_quote_target_is_omitted_from_a_single_status() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let alice = create_account(pool, "quote_deleted").await;
        let target = create_status(pool, &alice, "soon gone", "public", &[], &[]).await;
        let source = create_status(pool, &alice, "quotes soon gone", "public", &[], &[]).await;
        quotes::save(pool, &source, Some(&target), TARGET_URI)
            .await
            .expect("store quote");
        assert!(statuses::delete_owned(pool, &target, &alice)
            .await
            .expect("delete target"));

        let (status, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{source}")).await;
        let body = json_of(&expect_ok(status, &body, "status with deleted quote"));
        assert!(body["quote"].is_null());
    })
    .await;
}
