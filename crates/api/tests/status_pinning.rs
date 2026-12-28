//! Pin/unpin and the pinned profile listing.
//!
//! Pinning is an author-only edit to the status DTO, and `pinned=true` narrows both the
//! Mastodon account-statuses endpoint and the profile page without changing the ordinary
//! profile read.

mod support;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

use nodus_server_core::Id;
use nodus_server_store::statuses;

use support::{
    create_account, create_status, create_token, expect_ok, json_of, run_db_test, send, send_anon,
};

fn status_ids(body: &Value) -> Vec<String> {
    body.as_array()
        .expect("array of statuses")
        .iter()
        .map(|item| item["id"].as_str().expect("status id").to_owned())
        .collect()
}

async fn get_with_link(app: &axum::Router, uri: &str) -> (StatusCode, Option<String>, String) {
    let request = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let link = response
        .headers()
        .get(header::LINK)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, link, String::from_utf8_lossy(&bytes).into_owned())
}

fn link_target(link: &str) -> String {
    let start = link.find('<').expect("link opening angle bracket") + 1;
    let end = link.find('>').expect("link closing angle bracket");
    link[start..end].to_owned()
}

#[tokio::test]
async fn pin_and_unpin_enforce_ownership_scope_and_return_the_flag() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "pin_author").await;
        let stranger = create_account(pool, "pin_stranger").await;
        let author_token = create_token(pool, &author, &["read", "write:statuses"]).await;
        let read_only_token = create_token(pool, &author, &["read"]).await;
        let stranger_token = create_token(pool, &stranger, &["read", "write:statuses"]).await;
        let status = create_status(pool, &author, "pin me", "public", &[], &[]).await;
        let missing = Id::new().to_string();

        let (code, _) = send_anon(&app, "POST", &format!("/api/v1/statuses/{status}/pin")).await;
        assert_eq!(code, StatusCode::UNAUTHORIZED);

        let (code, body) = send(
            &app,
            &read_only_token,
            "POST",
            &format!("/api/v1/statuses/{status}/pin"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("write:statuses"), "{body}");

        // Another account cannot pin or unpin Alice's status.
        let (code, body) = send(
            &app,
            &stranger_token,
            "POST",
            &format!("/api/v1/statuses/{status}/pin"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
        assert!(statuses::by_id(pool, &status)
            .await
            .expect("read status")
            .expect("status exists")
            .pinned_at
            .is_none());

        let (code, body) = send(
            &app,
            &author_token,
            "POST",
            &format!("/api/v1/statuses/{status}/pin"),
            None,
        )
        .await;
        let pinned = json_of(&expect_ok(code, &body, "POST …/pin"));
        assert_eq!(pinned["id"], status);
        assert_eq!(pinned["pinned"], true, "{pinned}");

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        let shown = json_of(&expect_ok(code, &body, "GET …/statuses/{id}"));
        assert_eq!(shown["pinned"], true, "{shown}");

        let (code, body) = send(
            &app,
            &stranger_token,
            "POST",
            &format!("/api/v1/statuses/{status}/unpin"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
        let still_pinned = statuses::by_id(pool, &status)
            .await
            .expect("read status")
            .expect("status exists");
        assert!(still_pinned.pinned_at.is_some());

        let (code, body) = send(
            &app,
            &author_token,
            "POST",
            &format!("/api/v1/statuses/{status}/unpin"),
            None,
        )
        .await;
        let unpinned = json_of(&expect_ok(code, &body, "POST …/unpin"));
        assert_eq!(unpinned["pinned"], false, "{unpinned}");

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/statuses/{status}")).await;
        let shown = json_of(&expect_ok(code, &body, "GET …/statuses/{id}"));
        assert_eq!(shown["pinned"], false, "{shown}");

        for verb in ["pin", "unpin"] {
            let (code, _) = send(
                &app,
                &author_token,
                "POST",
                &format!("/api/v1/statuses/{missing}/{verb}"),
                None,
            )
            .await;
            assert_eq!(code, StatusCode::NOT_FOUND, "missing status {verb}");
        }
    })
    .await;
}

#[tokio::test]
async fn pinned_listing_and_link_cursor_include_only_pinned_posts() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "listing_author").await;
        let author_token = create_token(pool, &author, &["read", "write:statuses"]).await;
        let first = create_status(pool, &author, "first", "public", &[], &[]).await;
        let second = create_status(pool, &author, "second", "public", &[], &[]).await;
        let third = create_status(pool, &author, "third", "public", &[], &[]).await;

        for status in [&first, &third] {
            let (code, body) = send(
                &app,
                &author_token,
                "POST",
                &format!("/api/v1/statuses/{status}/pin"),
                None,
            )
            .await;
            expect_ok(code, &body, "pin fixture status");
        }

        let statuses_path = format!("/api/v1/accounts/{author}/statuses");
        let (code, body) = send_anon(&app, "GET", &statuses_path).await;
        let all = json_of(&expect_ok(code, &body, "all account statuses"));
        assert_eq!(
            status_ids(&all),
            vec![third.clone(), second.clone(), first.clone()]
        );

        let (code, link, body) =
            get_with_link(&app, &format!("{statuses_path}?pinned=true&limit=1")).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        let page_one = json_of(&body);
        assert_eq!(status_ids(&page_one), vec![third.clone()]);
        assert_eq!(page_one[0]["pinned"], true, "{page_one}");
        let link = link.expect("pinned page carries a Link header");
        assert!(link.contains("pinned=true"), "{link}");
        assert!(link.contains("max_id="), "{link}");

        let next = link_target(&link);
        let (code, link, body) = get_with_link(&app, &next).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        let page_two = json_of(&body);
        assert_eq!(status_ids(&page_two), vec![first.clone()]);
        assert_eq!(page_two[0]["pinned"], true, "{page_two}");
        assert!(
            link.is_none(),
            "the last pinned page has no next Link: {link:?}"
        );

        // The profile page honours the same flag, and the ordinary page keeps all posts.
        let (code, body) = send_anon(
            &app,
            "GET",
            &format!("/api/v1/pages/profile/{author}?pinned=true"),
        )
        .await;
        let pinned_page = json_of(&expect_ok(code, &body, "pinned profile page"));
        assert_eq!(
            status_ids(&pinned_page["statuses"]),
            vec![third.clone(), first.clone()]
        );

        let (code, body) = send_anon(&app, "GET", &format!("/api/v1/pages/profile/{author}")).await;
        let full_page = json_of(&expect_ok(code, &body, "ordinary profile page"));
        assert_eq!(
            status_ids(&full_page["statuses"]),
            vec![third.clone(), second, first]
        );
    })
    .await;
}

#[tokio::test]
async fn pinning_a_sixth_status_is_refused_until_one_is_unpinned() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "cap_author").await;
        let author_token = create_token(pool, &author, &["read", "write:statuses"]).await;
        let cap = usize::try_from(statuses::MAX_PINNED_STATUSES).expect("positive cap");
        let mut ids = Vec::new();
        for index in 0..=cap {
            ids.push(
                create_status(
                    pool,
                    &author,
                    &format!("cap post {index}"),
                    "public",
                    &[],
                    &[],
                )
                .await,
            );
        }

        for id in &ids[..cap] {
            let (code, body) = send(
                &app,
                &author_token,
                "POST",
                &format!("/api/v1/statuses/{id}/pin"),
                None,
            )
            .await;
            let pinned = json_of(&expect_ok(code, &body, "pin within cap"));
            assert_eq!(pinned["pinned"], true, "{pinned}");
        }

        let (code, body) = send(
            &app,
            &author_token,
            "POST",
            &format!("/api/v1/statuses/{}/pin", ids[cap]),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert!(body.contains("maximum number of posts"), "{body}");

        let (code, body) = send(
            &app,
            &author_token,
            "POST",
            &format!("/api/v1/statuses/{}/unpin", ids[0]),
            None,
        )
        .await;
        expect_ok(code, &body, "unpin one slot");

        let (code, body) = send(
            &app,
            &author_token,
            "POST",
            &format!("/api/v1/statuses/{}/pin", ids[cap]),
            None,
        )
        .await;
        let pinned = json_of(&expect_ok(code, &body, "pin after freeing a slot"));
        assert_eq!(pinned["pinned"], true, "{pinned}");
    })
    .await;
}
