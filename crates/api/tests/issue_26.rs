//! Issue #26 regressions: repeated boosts and silenced-account reachability.
//!
//! A hydrated page used to consume each boost's original on the first wrapper, so a
//! second boost of the same post on the same page rendered `reblog: null`; a boost whose
//! original was hidden still rendered a ghost wrapper. And silence was applied by the
//! shared hydration gate to every surface, so a silenced account disappeared from its
//! own profile, DMs, libraries and direct page links as well as public search.

#![allow(clippy::too_many_lines)]

mod support;

use serde_json::{json, Value};

use nodus_server_core::Id;
use nodus_server_store::social;
use nodus_server_store::statuses;

use support::{
    create_account, create_status, create_token, expect_ok, json_of, run_db_test, send, send_anon,
};

#[tokio::test]
async fn repeated_boosts_keep_their_original_and_hidden_originals_skip_the_boost() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "issue26-author").await;
        let original =
            create_status(pool, &author, "a post worth boosting", "public", &[], &[]).await;
        let first_booster = create_account(pool, "issue26-booster-one").await;
        let second_booster = create_account(pool, "issue26-booster-two").await;
        let first_boost = statuses::reblog(pool, &first_booster, &original)
            .await
            .expect("first boost query")
            .expect("first boost row");
        let second_boost = statuses::reblog(pool, &second_booster, &original)
            .await
            .expect("second boost query")
            .expect("second boost row");

        let reader = create_account(pool, "issue26-reader").await;
        let token = create_token(pool, &reader, &["read", "write"]).await;
        social::favourite(pool, &reader, &first_boost.id)
            .await
            .expect("favourite first boost");
        social::favourite(pool, &reader, &second_boost.id)
            .await
            .expect("favourite second boost");

        let (status, body) = send(&app, &token, "GET", "/api/v1/favourites", None).await;
        let body = json_of(&expect_ok(status, &body, "/api/v1/favourites"));
        let items = body.as_array().expect("favourites array");
        assert_eq!(
            items.len(),
            2,
            "both boost wrappers are on the page: {body}"
        );
        let mut seen: Vec<&str> = items
            .iter()
            .map(|item| item["id"].as_str().expect("boost id"))
            .collect();
        let mut expected = vec![first_boost.id.as_str(), second_boost.id.as_str()];
        seen.sort_unstable();
        expected.sort_unstable();
        assert_eq!(seen, expected, "both boosts are the saved rows: {body}");
        for item in items {
            assert_eq!(
                item["reblog"]["id"], original,
                "every boost wrapper must carry its populated original: {item}"
            );
            assert_eq!(
                item["reblog"]["content"], "a post worth boosting",
                "the original's body must be painted, not a ghost: {item}"
            );
            assert_eq!(
                item["reblog"]["account"]["id"], author,
                "the original's author must be painted: {item}"
            );
        }

        // Once the original is hidden (quarantined, not cascaded onto the boost rows),
        // the wrappers have nothing to show and must be skipped rather than emitted with
        // `reblog: null`.
        sqlx::query("UPDATE status SET quarantined_at = now() WHERE id = $1")
            .bind(&original)
            .execute(pool)
            .await
            .expect("quarantine original");
        let (status, body) = send(&app, &token, "GET", "/api/v1/favourites", None).await;
        let body = json_of(&expect_ok(status, &body, "favourites after quarantine"));
        assert_eq!(
            body.as_array().map(Vec::len),
            Some(0),
            "a boost whose original is hidden must be skipped: {body}"
        );
    })
    .await;
}

#[tokio::test]
async fn a_silenced_account_stays_visible_on_direct_surfaces_but_not_in_public_search() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let term = format!("silencedquokka{}", Id::new()).to_lowercase();
        let author = create_account(pool, "issue26-silenced").await;
        let reader = create_account(pool, "issue26-dm-reader").await;
        let author_token = create_token(pool, &author, &["read", "write"]).await;
        let reader_token = create_token(pool, &reader, &["read", "write"]).await;

        let status = create_status(
            pool,
            &author,
            &format!("{term} still readable"),
            "public",
            &[],
            &[],
        )
        .await;
        let dm = create_status(
            pool,
            &author,
            &format!("{term} direct message"),
            "direct",
            std::slice::from_ref(&reader),
            &[],
        )
        .await;

        let (code, body) = send(
            &app,
            &author_token,
            "POST",
            "/api/v1/libraries",
            Some(json!({
                "slug": "issue26-shelf",
                "name": "Issue 26 shelf",
                "summary": "Still readable after silence",
                "visibility": "public",
                "format": "epub",
            })),
        )
        .await;
        let library = json_of(&expect_ok(code, &body, "create library"));
        let library_id = library["id"].as_str().expect("library id").to_owned();
        let (code, body) = send(
            &app,
            &author_token,
            "POST",
            &format!("/api/v1/libraries/{library_id}/items"),
            Some(json!({ "status_ids": [status.clone()] })),
        )
        .await;
        expect_ok(code, &body, "add library item");

        sqlx::query("UPDATE account SET silenced_at = now() WHERE id = $1")
            .bind(&author)
            .execute(pool)
            .await
            .expect("silence account");

        // Direct status page.
        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/pages/status/{status}")).await;
        let page = json_of(&expect_ok(code, &body, "silenced status page"));
        assert_eq!(
            page["status"]["id"], status,
            "a silenced status stays reachable by its direct page link: {page}"
        );

        // Direct profile page, by id and handle.
        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/pages/profile/{author}")).await;
        let profile = json_of(&expect_ok(code, &body, "silenced profile page"));
        let profile_ids: Vec<&str> = profile["statuses"]
            .as_array()
            .expect("profile statuses")
            .iter()
            .map(|item| item["id"].as_str().expect("profile status id"))
            .collect();
        assert!(
            profile_ids.contains(&status.as_str()),
            "a silenced account's post stays on its own profile: {profile}"
        );

        // The account's own library item.
        let (code, body) = send(
            &app,
            &author_token,
            "GET",
            &format!("/api/v1/libraries/{library_id}/items"),
            None,
        )
        .await;
        let items = json_of(&expect_ok(code, &body, "silenced library items"));
        let items = items.as_array().expect("library items array");
        assert_eq!(items.len(), 1, "one shelved item: {body}");
        assert_eq!(
            items[0]["status"]["id"], status,
            "a silenced account's own library still paints its post: {body}"
        );
        assert!(
            items[0].get("reason").is_none(),
            "the item is not restricted just because its author is silenced: {body}"
        );

        // The DM thread's last status, seen by the recipient.
        let (code, body) = send(&app, &reader_token, "GET", "/api/v1/conversations", None).await;
        let conversations = json_of(&expect_ok(code, &body, "/api/v1/conversations"));
        let thread = conversations
            .as_array()
            .expect("conversations array")
            .iter()
            .find(|thread| thread["id"] == dm)
            .unwrap_or_else(|| panic!("the DM thread is listed: {body}"));
        assert_eq!(
            thread["last_status"]["id"], dm,
            "a silenced participant's DM still paints in the conversation: {body}"
        );

        // Public search and the default public timeline still leave silence out.
        let (code, body) = send_anon(
            &app,
            "GET",
            &format!("/api/v2/search?q={term}&type=statuses"),
        )
        .await;
        let results: Value = json_of(&expect_ok(code, &body, "public search"));
        assert!(
            results["statuses"].as_array().is_some_and(Vec::is_empty),
            "a silenced account must stay out of public search: {results}"
        );
        let (code, body) = send_anon(&app, "GET", "/api/v1/timelines/public").await;
        let timeline = json_of(&expect_ok(code, &body, "public timeline"));
        let timeline_ids: Vec<&str> = timeline
            .as_array()
            .expect("timeline array")
            .iter()
            .map(|item| item["id"].as_str().expect("timeline status id"))
            .collect();
        assert!(
            !timeline_ids.contains(&status.as_str()),
            "a silenced account must stay out of the public timeline: {timeline}"
        );
    })
    .await;
}
