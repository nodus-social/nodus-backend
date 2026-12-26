//! Non-blocking remote backfill state, thread pagination and the explicit pending signal.
//!
//! The profile-side background walk is covered against a loopback outbox peer in
//! `remote_backfill.rs`; this file pins the thread endpoint's stored-first behaviour, the
//! `max_id`/`Link` and `context.next` cursors for descendants, and that a budget refusal
//! ends the pending state without recording a peer failure.

#![allow(clippy::too_many_lines)]

mod support;

use std::time::Duration;

use axum::body::Body;
use axum::http::{header, HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::Value;
use sqlx::PgPool;
use tower::ServiceExt;

use nodus_server_api::remote_budget::RemoteBudgetConfig;
use nodus_server_store::accounts::{self, RemoteAccount};
use nodus_server_store::remote_thread_backfill;
use nodus_server_store::statuses::{self, NewRemoteStatus, NewStatus};
use support::{
    create_account, create_status, json_of, run_db_test, run_db_test_with_budget,
};

async fn send_with_headers(
    app: &axum::Router,
    method: &str,
    uri: &str,
) -> (StatusCode, HeaderMap, String) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::empty())
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("router response");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, headers, String::from_utf8_lossy(&bytes).into_owned())
}

fn header_value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

fn link_target(headers: &HeaderMap) -> Option<String> {
    let link = header_value(headers, header::LINK.as_str())?;
    let start = link.find('<')? + 1;
    let end = link.find('>')?;
    Some(link[start..end].to_owned())
}

fn ids(value: &Value) -> Vec<String> {
    value
        .as_array()
        .expect("array")
        .iter()
        .map(|item| item["id"].as_str().expect("id").to_owned())
        .collect()
}

async fn create_reply(
    pool: &PgPool,
    account_id: &str,
    parent_id: &str,
    parent_author: &str,
    content: &str,
) -> String {
    let id = nodus_server_core::Id::new().to_string();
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
    .expect("insert reply");
    id
}

#[tokio::test]
async fn thread_descendants_paginate_with_max_id_and_next_cursor() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let author = create_account(pool, "thread-page").await;
        let parent = create_status(pool, &author, "root parent", "public", &[], &[]).await;
        let root = create_reply(pool, &author, &parent, &author, "focal root").await;
        let mut replies = Vec::new();
        for index in 0..5 {
            replies.push(
                create_reply(pool, &author, &root, &author, &format!("reply {index}")).await,
            );
        }

        // A full thread stays oldest-first and carries no Link when it fits one page.
        let (status, headers, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/statuses/{root}/context"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "full context: {body}");
        assert_eq!(header_value(&headers, "x-nodus-backfill"), Some("complete"));
        assert!(link_target(&headers).is_none(), "all replies fit one page");
        let full = json_of(&body);
        assert_eq!(ids(&full["descendants"]), replies, "oldest-first full tree");
        assert_eq!(full["ancestors"].as_array().map(Vec::len), Some(1));

        // `/context?limit=2`: newest window below the cursor, ascending within the page,
        // ancestors still whole, a Link to the older replies.
        let (status, headers, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/statuses/{root}/context?limit=2"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "context page one: {body}");
        let page_one = json_of(&body);
        assert_eq!(
            ids(&page_one["descendants"]),
            vec![replies[3].clone(), replies[4].clone()],
            "the newest two replies in ascending order: {page_one}"
        );
        assert_eq!(
            page_one["ancestors"][0]["id"], parent,
            "ancestors are not paginated: {page_one}"
        );
        let next_one = link_target(&headers).expect("Link for the older replies");
        assert!(
            next_one.contains(&format!("/api/v1/statuses/{root}/context?max_id={}",
                replies[3]
            )),
            "the Link carries the oldest id in the page: {next_one}"
        );
        assert!(
            next_one.contains("limit=2"),
            "the Link keeps the requested size: {next_one}"
        );

        let (status, headers, body) = send_with_headers(&app, "GET", &next_one).await;
        assert_eq!(status, StatusCode::OK, "context page two: {body}");
        let page_two = json_of(&body);
        assert_eq!(
            ids(&page_two["descendants"]),
            vec![replies[1].clone(), replies[2].clone()],
            "the next older window: {page_two}"
        );
        let next_two = link_target(&headers).expect("Link for the final reply");
        let (status, headers, body) = send_with_headers(&app, "GET", &next_two).await;
        assert_eq!(status, StatusCode::OK, "context page three: {body}");
        assert_eq!(ids(&json_of(&body)["descendants"]), vec![replies[0].clone()]);
        assert!(
            link_target(&headers).is_none(),
            "the last page must not advertise another Link"
        );

        // The page endpoint exposes the same cursor as `context.next` and carries the
        // explicit pending flag.
        let (status, _, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/pages/status/{root}?limit=2"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "status page one: {body}");
        let page = json_of(&body);
        assert_eq!(
            ids(&page["descendants"]),
            vec![replies[3].clone(), replies[4].clone()],
            "{page}"
        );
        assert_eq!(page["context"]["next"], replies[3], "{page}");
        assert_eq!(page["backfill_pending"], false, "{page}");
        assert_eq!(page["ancestors"][0]["id"], parent, "{page}");

        let (status, _, body) = send_with_headers(
            &app,
            "GET",
            &format!(
                "/api/v1/pages/status/{root}?limit=2&max_id={}",
                replies[3]
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "status page two: {body}");
        let page = json_of(&body);
        assert_eq!(
            ids(&page["descendants"]),
            vec![replies[1].clone(), replies[2].clone()],
            "{page}"
        );
        assert_eq!(page["context"]["next"], replies[1], "{page}");

        let (status, _, body) = send_with_headers(
            &app,
            "GET",
            &format!(
                "/api/v1/pages/status/{root}?limit=2&max_id={}",
                replies[1]
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "status page three: {body}");
        let page = json_of(&body);
        assert_eq!(ids(&page["descendants"]), vec![replies[0].clone()], "{page}");
        assert!(page["context"]["next"].is_null(), "{page}");
    })
    .await;
}

#[tokio::test]
async fn a_local_profile_page_reports_no_pending_backfill() {
    run_db_test(|store, app| async move {
        let author = create_account(store.pool(), "local-page").await;
        create_status(store.pool(), &author, "hello", "public", &[], &[]).await;
        let (status, _, body) = send_with_headers(
            &app,
            "GET",
            &format!("/api/v1/pages/profile/{author}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let page = json_of(&body);
        assert_eq!(page["backfill_pending"], false, "{page}");
        assert_eq!(page["statuses"].as_array().map(Vec::len), Some(1), "{page}");
    })
    .await;
}

async fn seed_remote_note(
    pool: &PgPool,
    author: &str,
    id: &str,
    uri: &str,
    parent: Option<&str>,
) -> String {
    statuses::upsert_remote(
        pool,
        &NewRemoteStatus {
            id,
            account_id: author,
            uri,
            content: "remote post",
            content_html: "<p>remote post</p>",
            spoiler_text: "",
            sensitive: false,
            visibility: "public",
            in_reply_to_id: parent,
            in_reply_to_account_id: None,
            created_at: chrono::Utc::now(),
        },
    )
    .await
    .expect("seed remote note")
    .id
}

async fn seed_remote_account(pool: &PgPool) -> String {
    accounts::upsert_remote(
        pool,
        &RemoteAccount {
            uri: "https://remote.test/users/alice",
            username: "alice",
            domain: "remote.test",
            display_name: "alice",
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

#[tokio::test]
async fn a_remote_thread_read_serves_stored_context_and_reports_pending() {
    let budget = RemoteBudgetConfig {
        concurrency: 1,
        acquire_timeout: Duration::from_millis(20),
        ..RemoteBudgetConfig::default()
    };
    run_db_test_with_budget(budget, |store, state, app| async move {
        let pool = store.pool();
        let author = seed_remote_account(pool).await;
        // Stored focal row and one stored reply the context must serve immediately.
        let root = seed_remote_note(
            pool,
            &author,
            &nodus_server_core::Id::new().to_string(),
            "https://remote.test/notes/root",
            None,
        )
        .await;
        let reply = seed_remote_note(
            pool,
            &author,
            &nodus_server_core::Id::new().to_string(),
            "https://remote.test/notes/reply",
            Some(&root),
        )
        .await;
        // Keep the count refresh out of the way so the held budget only exercises the
        // thread crawl.
        sqlx::query("UPDATE status SET remote_counts_at = now() WHERE id = ANY($1)")
            .bind(vec![root.clone(), reply.clone()])
            .execute(pool)
            .await
            .expect("throttle counts");
        sqlx::query("UPDATE account SET remote_backfill_at = now() WHERE id = $1")
            .bind(&author)
            .execute(pool)
            .await
            .expect("throttle profile");

        let held = state
            .remote_budget()
            .acquire("remote.test")
            .await
            .expect("hold the only outbound slot");

        // The first read answers from storage (the stored reply), reports pending, and
        // does not wait on the peer.
        let (status, headers, body) =
            send_with_headers(&app, "GET", &format!("/api/v1/statuses/{root}/context")).await;
        assert_eq!(status, StatusCode::OK, "context read: {body}");
        assert_eq!(
            header_value(&headers, "x-nodus-backfill"),
            Some("pending"),
            "the crawl was due and is now running in the background"
        );
        let context = json_of(&body);
        assert_eq!(context["descendants"][0]["id"], reply);

        // The background crawl hits the held budget, truncates cleanly (no peer failure)
        // and marks the attempt complete; the next read reports complete.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        loop {
            if let Some(state) = remote_thread_backfill::state(pool, &root)
                .await
                .expect("read thread state")
            {
                assert!(
                    !state.failed,
                    "a budget refusal is truncation, not a peer failure: {state:?}"
                );
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for the background crawl to finish"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let (status, headers, body) =
            send_with_headers(&app, "GET", &format!("/api/v1/statuses/{root}/context")).await;
        assert_eq!(status, StatusCode::OK, "second context read: {body}");
        assert_eq!(header_value(&headers, "x-nodus-backfill"), Some("complete"));
        let (status, _, body) =
            send_with_headers(&app, "GET", &format!("/api/v1/pages/status/{root}")).await;
        assert_eq!(status, StatusCode::OK, "status page: {body}");
        let page = json_of(&body);
        assert_eq!(page["backfill_pending"], false, "{page}");
        assert_eq!(page["descendants"][0]["id"], reply, "{page}");
        drop(held);
    })
    .await;
}
