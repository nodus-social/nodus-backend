//! The library surface: the owner's API, the public API, and the AS2 document.
//!
//! The AP document matters most: it is the only view a peer ever gets, so the tests
//! assert the exact JSON keys a reader parses (`totalItems`, `first`, `attachment`,
//! `orderedItems`) and the omissions that keep a private post out of a public document.

mod support;

use serde_json::{json, Value};
use support::{create_account, create_status, create_token, run_db_test, send, send_anon};

async fn create_library(app: &axum::Router, token: &str, slug: &str, visibility: &str) -> String {
    let (status, body) = send(
        app,
        token,
        "POST",
        "/api/v1/libraries",
        Some(json!({
            "slug": slug,
            "name": "Reading",
            "summary": "Things worth keeping",
            "visibility": visibility,
            "format": "epub",
        })),
    )
    .await;
    assert_eq!(status, 200, "create library: {body}");
    serde_json::from_str::<Value>(&body).unwrap()["id"]
        .as_str()
        .expect("library id")
        .to_owned()
}

async fn add_items(app: &axum::Router, token: &str, library_id: &str, ids: &[String]) {
    let (status, body) = send(
        app,
        token,
        "POST",
        &format!("/api/v1/libraries/{library_id}/items"),
        Some(json!({ "status_ids": ids })),
    )
    .await;
    assert_eq!(status, 200, "add items: {body}");
}

fn item_uris(document: &Value) -> Vec<&str> {
    document["orderedItems"]
        .as_array()
        .expect("orderedItems")
        .iter()
        .map(|uri| uri.as_str().expect("uri string"))
        .collect()
}

/// The reader's item page as the public API serves it, after the response proves
/// that one dead item does not fail the page.
async fn reader_items(app: &axum::Router, account_id: &str, slug: &str) -> Vec<Value> {
    let (status, body) = send_anon(
        app,
        "GET",
        &format!("/api/v1/accounts/{account_id}/libraries/{slug}/items"),
    )
    .await;
    assert_eq!(status, 200, "a gap must not fail the page: {body}");
    serde_json::from_str::<Value>(&body)
        .unwrap()
        .as_array()
        .expect("items array")
        .clone()
}

#[tokio::test]
async fn an_empty_public_library_is_an_ordered_collection_without_first() {
    run_db_test(|store, app| async move {
        let owner = create_account(store.pool(), "libempty").await;
        let token = create_token(store.pool(), &owner, &["read", "write"]).await;
        create_library(&app, &token, "shelf", "public").await;

        let (status, body) = send_anon(&app, "GET", "/users/pgtest_nobody/libraries/shelf").await;
        assert_eq!(status, 404, "unknown account: {body}");

        let account = store.account(&owner).await.unwrap().expect("account");
        let path = format!("/users/{}/libraries/shelf", account.username);
        let (status, body) = send_anon(&app, "GET", &path).await;
        assert_eq!(status, 200, "{body}");
        let document: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(document["type"], "OrderedCollection");
        assert_eq!(document["totalItems"], 0);
        assert!(
            document.get("first").is_none(),
            "an empty collection must not publish an empty first page: {document}"
        );
        assert_eq!(document["name"], "Reading");
        assert_eq!(document["summary"], "Things worth keeping");
        assert_eq!(document["attachment"][0]["type"], "Document");
        assert_eq!(
            document["attachment"][0]["mediaType"],
            "application/vnd.nodus.library+json"
        );
        assert_eq!(document["attachment"][0]["name"], "format");
        assert_eq!(document["attachment"][0]["content"], "epub");
        assert!(document["published"].is_string());
        assert!(document["updated"].is_string());
    })
    .await;
}

#[tokio::test]
async fn a_deleted_status_is_a_gap_to_the_api_and_absent_from_the_document() {
    run_db_test(|store, app| async move {
        let owner = create_account(store.pool(), "libgap").await;
        let token = create_token(store.pool(), &owner, &["read", "write"]).await;
        let library_id = create_library(&app, &token, "gaps", "public").await;

        let first = create_status(store.pool(), &owner, "one", "public", &[], &[]).await;
        let second = create_status(store.pool(), &owner, "two", "public", &[], &[]).await;
        add_items(&app, &token, &library_id, &[first.clone(), second.clone()]).await;

        sqlx::query("DELETE FROM status WHERE id = $1")
            .bind(&first)
            .execute(store.pool())
            .await
            .expect("hard delete");

        let (status, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/libraries/{library_id}/items"),
            None,
        )
        .await;
        assert_eq!(status, 200, "{body}");
        let page: Value = serde_json::from_str(&body).unwrap();
        let items = page.as_array().expect("items array");
        assert_eq!(items.len(), 2, "the gap keeps its row and its position");
        assert_eq!(items[0]["position"], 0);
        assert!(items[0]["status"].is_null());
        assert_eq!(items[0]["reason"], "deleted");
        assert_eq!(
            items[0]["status_uri"],
            format!("https://social.test/statuses/{first}"),
            "the snapshot survives the post"
        );
        assert_eq!(items[1]["position"], 1);
        assert_eq!(items[1]["status"]["id"], second);

        let account = store.account(&owner).await.unwrap().expect("account");
        let path = format!("/users/{}/libraries/gaps", account.username);
        let (status, body) = send_anon(&app, "GET", &path).await;
        assert_eq!(status, 200, "{body}");
        let header: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(header["totalItems"], 1);
        assert!(header.get("first").is_some());

        let (status, body) = send_anon(&app, "GET", &format!("{path}?page=true")).await;
        assert_eq!(status, 200, "{body}");
        let page: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(page["type"], "OrderedCollectionPage");
        assert_eq!(page["totalItems"], 1);
        let expected = format!("https://social.test/statuses/{second}");
        assert_eq!(item_uris(&page), vec![expected.as_str()]);
        assert!(
            page.get("next").is_none(),
            "a short page is the last page: {page}"
        );
    })
    .await;
}

#[tokio::test]
async fn a_visible_item_is_served_without_a_reason() {
    run_db_test(|store, app| async move {
        let owner = create_account(store.pool(), "libvisible").await;
        let token = create_token(store.pool(), &owner, &["read", "write"]).await;
        let library_id = create_library(&app, &token, "whole", "public").await;
        let status = create_status(store.pool(), &owner, "here", "public", &[], &[]).await;
        add_items(&app, &token, &library_id, std::slice::from_ref(&status)).await;
        let account = store.account(&owner).await.unwrap().expect("account");

        let items = reader_items(&app, &account.id, "whole").await;
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["status"]["id"], status);
        assert!(
            items[0].get("reason").is_none(),
            "a served page carries no reason: {}",
            items[0]
        );
    })
    .await;
}

#[tokio::test]
async fn an_item_the_reader_may_not_see_is_restricted_and_unnamed() {
    run_db_test(|store, app| async move {
        let owner = create_account(store.pool(), "librestrict").await;
        let token = create_token(store.pool(), &owner, &["read", "write"]).await;
        let library_id = create_library(&app, &token, "changed", "public").await;
        let status = create_status(store.pool(), &owner, "one", "public", &[], &[]).await;
        add_items(&app, &token, &library_id, std::slice::from_ref(&status)).await;
        // The author edits the chapter private after it was shelved, which is the only
        // way a public library can hold a status a reader cannot see.
        sqlx::query("UPDATE status SET visibility = 'private' WHERE id = $1")
            .bind(&status)
            .execute(store.pool())
            .await
            .expect("make private");
        let account = store.account(&owner).await.unwrap().expect("account");

        let items = reader_items(&app, &account.id, "changed").await;
        assert_eq!(items.len(), 1, "the position stays in the book");
        assert_eq!(items[0]["reason"], "restricted");
        assert!(items[0]["status"].is_null());
        assert!(
            items[0].get("status_uri").is_none(),
            "an unnamed gap must not hand out the address: {}",
            items[0]
        );
    })
    .await;
}

#[tokio::test]
async fn a_soft_deleted_item_is_a_deleted_gap_that_keeps_its_uri() {
    run_db_test(|store, app| async move {
        let owner = create_account(store.pool(), "libsoftdel").await;
        let token = create_token(store.pool(), &owner, &["read", "write"]).await;
        let library_id = create_library(&app, &token, "authordeleted", "public").await;
        let status = create_status(store.pool(), &owner, "gone", "public", &[], &[]).await;
        add_items(&app, &token, &library_id, std::slice::from_ref(&status)).await;
        // Deletion is a flag: the item keeps `status_id`, so only the loaded flag can
        // tell this gap from a `restricted` one.
        sqlx::query("UPDATE status SET deleted_at = now() WHERE id = $1")
            .bind(&status)
            .execute(store.pool())
            .await
            .expect("soft delete");
        let account = store.account(&owner).await.unwrap().expect("account");

        let items = reader_items(&app, &account.id, "authordeleted").await;
        assert_eq!(items.len(), 1, "the position stays in the book");
        assert_eq!(items[0]["reason"], "deleted");
        assert!(items[0]["status"].is_null());
        assert_eq!(
            items[0]["status_uri"],
            format!("https://social.test/statuses/{status}"),
            "the snapshot names the missing page"
        );
    })
    .await;
}

#[tokio::test]
async fn a_tombstoned_item_is_a_deleted_gap_that_keeps_its_uri() {
    run_db_test(|store, app| async move {
        let owner = create_account(store.pool(), "libtomb").await;
        let token = create_token(store.pool(), &owner, &["read", "write"]).await;
        let library_id = create_library(&app, &token, "erased", "public").await;
        let status = create_status(store.pool(), &owner, "gone", "public", &[], &[]).await;
        add_items(&app, &token, &library_id, std::slice::from_ref(&status)).await;
        sqlx::query("DELETE FROM status WHERE id = $1")
            .bind(&status)
            .execute(store.pool())
            .await
            .expect("hard delete");
        let account = store.account(&owner).await.unwrap().expect("account");

        let items = reader_items(&app, &account.id, "erased").await;
        assert_eq!(items.len(), 1, "the position stays in the book");
        assert_eq!(items[0]["reason"], "deleted");
        assert!(items[0]["status"].is_null());
        assert_eq!(
            items[0]["status_uri"],
            format!("https://social.test/statuses/{status}"),
            "the snapshot survives the row"
        );
    })
    .await;
}

#[tokio::test]
async fn an_unlisted_library_is_served_and_a_private_one_is_not_even_to_its_owner() {
    run_db_test(|store, app| async move {
        let owner = create_account(store.pool(), "libvis").await;
        let token = create_token(store.pool(), &owner, &["read", "write"]).await;
        let library_id = create_library(&app, &token, "quiet", "private").await;
        let account = store.account(&owner).await.unwrap().expect("account");
        let path = format!("/users/{}/libraries/quiet", account.username);

        let (status, body) = send_anon(&app, "GET", &path).await;
        assert_eq!(status, 404, "private is not a peer document: {body}");
        let (status, body) = send(&app, &token, "GET", &path, None).await;
        assert_eq!(
            status, 404,
            "a token does not turn the peer document into an owner view: {body}"
        );

        let (status, body) = send(
            &app,
            &token,
            "PATCH",
            &format!("/api/v1/libraries/{library_id}"),
            Some(json!({ "visibility": "unlisted" })),
        )
        .await;
        assert_eq!(status, 200, "{body}");
        let (status, body) = send_anon(&app, "GET", &path).await;
        assert_eq!(status, 200, "unlisted is served by slug: {body}");
        let document: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(document["type"], "OrderedCollection");
    })
    .await;
}

#[tokio::test]
async fn the_ap_page_boundary_is_page_max_and_next_stops_at_the_end() {
    run_db_test(|store, app| async move {
        let owner = create_account(store.pool(), "libap").await;
        let token = create_token(store.pool(), &owner, &["read", "write"]).await;
        let library_id = create_library(&app, &token, "long", "public").await;
        let mut ids = Vec::new();
        for index in 0..45 {
            ids.push(
                create_status(
                    store.pool(),
                    &owner,
                    &format!("item {index}"),
                    "public",
                    &[],
                    &[],
                )
                .await,
            );
        }
        add_items(&app, &token, &library_id, &ids).await;

        let account = store.account(&owner).await.unwrap().expect("account");
        let path = format!("/users/{}/libraries/long", account.username);
        let (status, body) = send_anon(&app, "GET", &path).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["totalItems"],
            45
        );

        let (status, body) = send_anon(&app, "GET", &format!("{path}?page=true")).await;
        assert_eq!(status, 200, "{body}");
        let page: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(item_uris(&page).len(), 40);
        let next = page["next"].as_str().expect("next page").to_owned();
        assert!(next.contains("after_position=39"), "{next}");

        let (status, body) = send_anon(&app, "GET", &next).await;
        assert_eq!(status, 200, "{body}");
        let page: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(item_uris(&page).len(), 5);
        assert!(page.get("next").is_none(), "last page: {page}");
    })
    .await;
}

#[tokio::test]
async fn every_library_list_endpoint_honours_page_max() {
    run_db_test(|store, app| async move {
        let owner = create_account(store.pool(), "libpage").await;
        let token = create_token(store.pool(), &owner, &["read", "write"]).await;
        for index in 0..45 {
            create_library(&app, &token, &format!("shelf-{index}"), "public").await;
        }
        let library_id = create_library(&app, &token, "paged-items", "public").await;
        let mut ids = Vec::new();
        for index in 0..45 {
            ids.push(
                create_status(
                    store.pool(),
                    &owner,
                    &format!("p {index}"),
                    "public",
                    &[],
                    &[],
                )
                .await,
            );
        }
        add_items(&app, &token, &library_id, &ids).await;

        let account = store.account(&owner).await.unwrap().expect("account");

        for path in [
            "/api/v1/libraries?limit=500".to_owned(),
            format!("/api/v1/accounts/{}/libraries?limit=500", account.id),
            format!("/api/v1/libraries/{library_id}/items?limit=500"),
            format!(
                "/api/v1/accounts/{}/libraries/paged-items/items?limit=500",
                account.id
            ),
        ] {
            let (status, body) = send(&app, &token, "GET", &path, None).await;
            assert_eq!(status, 200, "{path}: {body}");
            let items: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(
                items.as_array().expect("array").len(),
                40,
                "{path} must clamp to PAGE_MAX"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn a_private_library_is_a_404_on_the_public_api_but_readable_to_its_owner() {
    run_db_test(|store, app| async move {
        let owner = create_account(store.pool(), "libauth").await;
        let stranger = create_account(store.pool(), "libstranger").await;
        let token = create_token(store.pool(), &owner, &["read", "write"]).await;
        let stranger_token = create_token(store.pool(), &stranger, &["read", "write"]).await;
        let library_id = create_library(&app, &token, "mine", "private").await;
        let account = store.account(&owner).await.unwrap().expect("account");

        for path in [
            format!("/api/v1/accounts/{}/libraries/mine", account.id),
            format!("/api/v1/accounts/{}/libraries/mine/items", account.id),
            format!("/api/v1/libraries/{library_id}/progress"),
        ] {
            let (status, body) = send(&app, &stranger_token, "GET", &path, None).await;
            assert_eq!(status, 404, "{path} to a stranger: {body}");
            let (status, body) = send(&app, &token, "GET", &path, None).await;
            if path.ends_with("/progress") {
                assert_eq!(status, 200, "the reader's own progress: {body}");
            } else {
                assert_eq!(status, 200, "the owner reads their own library: {body}");
            }
        }
    })
    .await;
}
