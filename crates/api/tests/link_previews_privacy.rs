//! Anonymous and signed-in read paths attach stored preview cards only.
//!
//! A read may never open an outbound connection or enter the link-preview refresh path:
//! the counting listener sees no TCP while the preview table stays untouched across the
//! public status, timeline, profile, context, page, search and trends surfaces. Seeding
//! a stored card afterwards still paints it and still performs no fetch.

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use axum::Router;
use serde_json::{json, Value};

use nodus_server_store::link_previews;

use support::{
    create_account, create_status, create_token, expect_ok, json_of, run_db_test, send, send_anon,
};

fn find_status<'a>(items: &'a [Value], id: &str) -> &'a Value {
    items
        .iter()
        .find(|item| item["id"] == id)
        .unwrap_or_else(|| panic!("status {id} not in {items:?}"))
}

async fn counting_listener() -> (u16, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind counting listener");
    let port = listener.local_addr().expect("listener address").port();
    let hits = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::clone(&hits);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            accepted.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });
    (port, hits)
}

async fn read_surfaces(
    app: &Router,
    status_id: &str,
    author_id: &str,
    token: Option<&str>,
) -> Vec<String> {
    let uris = [
        format!("/api/v1/statuses/{status_id}"),
        format!("/api/v1/statuses/{status_id}/context"),
        format!("/api/v1/accounts/{author_id}/statuses"),
        format!("/api/v1/pages/profile/{author_id}"),
        format!("/api/v1/pages/status/{status_id}"),
        "/api/v1/timelines/public".to_owned(),
        "/api/v2/search?q=privacyprobe&type=statuses".to_owned(),
        "/api/v1/trends/statuses".to_owned(),
        "/api/v1/trends/links".to_owned(),
    ];
    let mut bodies = Vec::with_capacity(uris.len());
    for uri in uris {
        let (status, body) = match token {
            Some(token) => send(app, token, "GET", &uri, None).await,
            None => send_anon(app, "GET", &uri).await,
        };
        bodies.push(expect_ok(status, &body, &uri));
    }
    bodies
}

#[tokio::test]
async fn public_and_signed_in_reads_never_fetch_and_paint_only_stored_cards() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let (port, hits) = counting_listener().await;
        let author = create_account(pool, "preview-privacy").await;
        let reader = create_account(pool, "preview-privacy-reader").await;
        let token = create_token(pool, &reader, &["read", "write"]).await;
        let listener_link = format!("http://127.0.0.1:{port}/should-never-be-fetched");
        let link_status = create_status(
            pool,
            &author,
            &format!("privacyprobe {listener_link}"),
            "public",
            &[],
            &[],
        )
        .await;
        let account_status = create_status(
            pool,
            &author,
            "privacyprobe https://social.test/users/preview-privacy-unknown",
            "public",
            &[],
            &[],
        )
        .await;
        let private_status = create_status(
            pool,
            &author,
            "privacyprobe a private post",
            "private",
            &[],
            &[],
        )
        .await;
        link_previews::save(
            pool,
            &private_status,
            "https://example.test/private",
            &json!({ "url": "https://example.test/private", "title": "Secret card", "kind": "link" }),
            false,
        )
        .await
        .expect("store private card");

        for token in [None, Some(token.as_str())] {
            let first = read_surfaces(&app, &link_status, &author, token).await;
            assert!(
                !first.iter().any(|body| body.contains("Secret card")),
                "a private post's stored card never reaches a public or signed-in surface"
            );
            let _ = read_surfaces(&app, &account_status, &author, token).await;
        }
        let (status, _) = send_anon(&app, "GET", &format!("/api/v1/statuses/{private_status}")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "private status hidden");

        // Give a buggy detached path a chance to run before asserting.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "read paths must not open any outbound connection"
        );
        let stored = link_previews::by_statuses(pool, &[link_status.clone(), account_status])
            .await
            .expect("read stored previews");
        assert!(
            stored.is_empty(),
            "read paths must not enter the refresh path: {stored:?}"
        );

        let stored_card = json!({
            "url": listener_link,
            "title": "Stored card",
            "description": "",
            "type": "link",
            "kind": "link"
        });
        link_previews::save(pool, &link_status, &listener_link, &stored_card, false)
            .await
            .expect("seed stored card");

        for token in [None, Some(token.as_str())] {
            let bodies = read_surfaces(&app, &link_status, &author, token).await;
            let status_body = json_of(&bodies[0]);
            assert_eq!(status_body["card"]["title"], "Stored card");
            let profile_body = json_of(&bodies[3]);
            let profile_item = find_status(
                profile_body["statuses"]
                    .as_array()
                    .expect("profile statuses"),
                &link_status,
            );
            assert_eq!(profile_item["card"]["title"], "Stored card");
            let page_body = json_of(&bodies[4]);
            assert_eq!(page_body["status"]["card"]["title"], "Stored card");
            let timeline_body = json_of(&bodies[5]);
            let timeline_item = find_status(
                timeline_body.as_array().expect("timeline array"),
                &link_status,
            );
            assert_eq!(timeline_item["card"]["title"], "Stored card");
        }
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "stored-card reads (public and signed-in) still perform no outbound fetch"
        );
    })
    .await;
}
